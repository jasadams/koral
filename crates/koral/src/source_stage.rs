//! The source side of a job: a source, its split coordinator, the reader operator and the
//! event plumbing between them, driven from the job loop.
//!
//! This is the production counterpart of the wiring the conformance tests build by hand. The
//! composition root registers, per connector, how to obtain the typed source from the created
//! [`DynamicTableSource`](koral_table_factory::connector::source::DynamicTableSource)
//! ([`crate::EngineBuilder::source_runtime`]); everything else is generic over the source's
//! split and enumerator checkpoint types.

use crate::block::block_on_with_timeout;
use crate::error::RunError;
use crate::time::{LoopExecutor, LoopProcessingTime};
use koral_connector_api::config::Configuration;
use koral_connector_api::eventtime::{TimestampAssigner, Watermark};
use koral_connector_api::source::{Source, SourceReaderContext, SourceSplit};
use koral_connector_api::{SimpleVersionedSerializer, SourceEvent};
use koral_runtime::checkpoint::OperatorSubtaskState;
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{
    AcknowledgeCheckpointEvent, Context, CoordinatorExecutor, ExecutionAttemptId, JobId,
    OperatorCoordinatorCheckpointContext, OperatorCoordinatorHolder, OperatorEvent, SubtaskAccess,
    SubtaskAccessFactory,
};
use koral_runtime::executor_notifier::{Executor, ScheduledExecutor};
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::source::coordinator::{SourceCoordinator, SourceCoordinatorContext};
use koral_runtime::source::event::{RequestSplitEvent, SourceEventWrapper};
use koral_runtime::source::operator::{DataInputStatus, OperatorEventGateway, SourceOperator};
use koral_runtime::source::output::{DataOutput, SharedDataOutput};
use koral_runtime::source::timestamps::NoOpTimestampsAndWatermarks;
use koral_runtime::source::tracker::SplitAssignmentTracker;
use koral_runtime::state::{CheckpointStreamFactory, StateInitializationContext};
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::watermarkstatus::WatermarkStatus;
use koral_types::Change;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What one step of the source did.
#[derive(Debug)]
pub enum SourceStep {
    /// The operator emitted one record (Flink's `emitNext` emits at most one per call), with
    /// the record's own timestamp if it has one.
    Record(Change, Option<i64>),
    /// The operator emitted nothing but more input is available: step again.
    More,
    /// Nothing is available now; wait with [`SourceStage::wait_for_data`].
    Idle,
    /// The bounded input ended.
    End,
}

/// What the source side of a job offers the loop.
pub trait SourceStage {
    /// The coordinator's participation in checkpoints.
    fn coordinator_context(&self) -> Arc<dyn OperatorCoordinatorCheckpointContext>;

    /// Registers the reader's state, restored from `context`. Call before [`Self::start`].
    fn initialize_state(&mut self, context: StateInitializationContext) -> Result<(), RunError>;

    /// Starts the coordinator, registers the reader and opens the operator.
    fn start(&mut self) -> Result<(), RunError>;

    /// Delivers every event the reader has sent to the coordinator, and the coordinator's
    /// replies, so a checkpoint cuts the coordinator after them.
    fn drain_events(&mut self) -> Result<(), RunError>;

    /// Moves events between the reader and its coordinator, then pulls once.
    fn step(&mut self) -> Result<SourceStep, RunError>;

    /// Waits up to `timeout` for the reader to have data. Returns whether it has.
    fn wait_for_data(&mut self, timeout: Duration) -> bool;

    /// The barrier: delivers the events the coordinator sent before it took its state,
    /// snapshots the reader and acknowledges to the coordinator.
    fn snapshot(
        &mut self,
        checkpoint_id: i64,
        factory: &dyn CheckpointStreamFactory,
    ) -> Result<OperatorSubtaskState, RunError>;

    /// The checkpoint is durable.
    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), RunError>;

    /// Closes the reader and the coordinator.
    fn close(&mut self);
}

/// What the loop gives a source stage at construction.
pub struct StageContext {
    pub job_id: JobId,
    pub operator_id: OperatorId,
    pub coordinator_executor: Arc<LoopExecutor>,
    pub worker_executor: Arc<LoopExecutor>,
    pub processing_time: LoopProcessingTime,
}

type EventQueue = Arc<Mutex<VecDeque<Box<dyn OperatorEvent>>>>;

struct JobContext {
    job_id: JobId,
    operator_id: OperatorId,
    failures: Arc<Mutex<Vec<String>>>,
}

impl Context for JobContext {
    fn job_id(&self) -> JobId {
        self.job_id
    }

    fn operator_id(&self) -> OperatorId {
        self.operator_id
    }

    fn fail_job(&self, cause: String) {
        self.failures.lock().expect("failures").push(cause);
    }

    fn current_parallelism(&self) -> usize {
        1
    }

    fn is_concurrent_execution_attempts_supported(&self) -> bool {
        false
    }
}

/// Operator to coordinator.
struct OperatorGateway {
    outbox: EventQueue,
}

impl OperatorEventGateway for OperatorGateway {
    fn send_event_to_coordinator(&self, event: Box<dyn OperatorEvent>) {
        self.outbox.lock().expect("outbox").push_back(event);
    }
}

/// Coordinator to operator.
struct OperatorAccess {
    inbox: EventQueue,
}

impl SubtaskAccess for OperatorAccess {
    fn attempt(&self) -> ExecutionAttemptId {
        ExecutionAttemptId::new(0, 0)
    }

    fn subtask(&self) -> usize {
        0
    }

    fn is_running(&self) -> bool {
        true
    }

    fn send_event(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()> {
        self.inbox.lock().expect("inbox").push_back(event);
        CompletableFuture::completed(())
    }
}

/// The subtask has an execution to talk to only once it is ready.
struct OperatorAccessFactory {
    access: Arc<OperatorAccess>,
    ready: Arc<AtomicBool>,
}

impl SubtaskAccessFactory for OperatorAccessFactory {
    fn accesses_for_subtask(&self, subtask: usize) -> Vec<Arc<dyn SubtaskAccess>> {
        if subtask == 0 && self.ready.load(Ordering::SeqCst) {
            vec![Arc::clone(&self.access) as Arc<dyn SubtaskAccess>]
        } else {
            Vec::new()
        }
    }
}

/// The reader's view of its task: a split request becomes a `RequestSplitEvent`.
struct ReaderContext {
    outbox: EventQueue,
}

impl SourceReaderContext for ReaderContext {
    fn local_host_name(&self) -> &str {
        "localhost"
    }

    fn index_of_subtask(&self) -> usize {
        0
    }

    fn send_split_request(&self) {
        self.outbox
            .lock()
            .expect("outbox")
            .push_back(Box::new(RequestSplitEvent::new(Some(
                "localhost".to_owned(),
            ))));
    }

    fn send_source_event_to_coordinator(&self, event: Box<dyn SourceEvent>) {
        self.outbox
            .lock()
            .expect("outbox")
            .push_back(Box::new(SourceEventWrapper::new(event)));
    }

    fn configuration(&self) -> Configuration {
        Configuration::new()
    }
}

struct SerializerAdapter<S>(Arc<dyn SimpleVersionedSerializer<S> + Send + Sync>);

impl<S> SimpleVersionedSerializer<S> for SerializerAdapter<S> {
    fn version(&self) -> i32 {
        self.0.version()
    }

    fn serialize(&self, value: &S) -> io::Result<Vec<u8>> {
        self.0.serialize(value)
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<S> {
        self.0.deserialize(version, bytes)
    }
}

/// Event time is the record's own; the engine adds none.
struct RecordTimestamps;

impl TimestampAssigner<Change> for RecordTimestamps {
    fn extract_timestamp(&mut self, _element: &Change, record_timestamp: i64) -> i64 {
        record_timestamp
    }
}

/// The one record of the current `emitNext` call, with its timestamp.
type EmittedSlot = Rc<RefCell<Option<(Change, Option<i64>)>>>;

/// The operator's output: the one record of the current `emitNext` call.
struct Collector {
    slot: EmittedSlot,
}

impl DataOutput<Change> for Collector {
    fn emit_record(&mut self, record: &StreamRecord<Change>) -> io::Result<()> {
        let mut slot = self.slot.borrow_mut();
        if slot.is_some() {
            return Err(io::Error::other(
                "the source emitted two records in one step",
            ));
        }
        let timestamp = record.has_timestamp().then(|| record.timestamp());
        *slot = Some((record.value().clone(), timestamp));
        Ok(())
    }

    fn emit_watermark(&mut self, _watermark: Watermark) -> io::Result<()> {
        Ok(())
    }

    fn emit_watermark_status(&mut self, _status: WatermarkStatus) -> io::Result<()> {
        Ok(())
    }
}

/// A source stage over a typed source of changes.
pub struct TypedSourceStage<S: Source<Record = Change> + 'static>
where
    S::Split: SourceSplit + Clone + PartialEq,
{
    coordinator_executor: Arc<LoopExecutor>,
    worker_executor: Arc<LoopExecutor>,
    subtask_ready: Arc<AtomicBool>,
    holder: Arc<OperatorCoordinatorHolder>,
    operator: SourceOperator<Change, S::Split>,
    output: SharedDataOutput<Change>,
    emitted: EmittedSlot,
    outbox: EventQueue,
    inbox: EventQueue,
    failures: Arc<Mutex<Vec<String>>>,
    state: Option<StateInitializationContext>,
    closed: bool,
}

impl<S> TypedSourceStage<S>
where
    S: Source<Record = Change> + 'static,
    S::Split: SourceSplit + Clone + PartialEq,
{
    /// Builds the coordinator and the reader of `source`. A reader that needs an async
    /// runtime is created here, so the caller must have entered it.
    pub fn new(source: Arc<S>, context: &StageContext) -> Result<Self, RunError> {
        let failures = Arc::new(Mutex::new(Vec::new()));
        let typed: Arc<
            dyn Source<Record = Change, Split = S::Split, EnumCheckpoint = S::EnumCheckpoint>,
        > = source;
        let coordinator_context = Arc::new(SourceCoordinatorContext::new(
            Arc::clone(&context.coordinator_executor) as Arc<dyn CoordinatorExecutor>,
            Arc::clone(&context.worker_executor) as Arc<dyn ScheduledExecutor>,
            Arc::new(JobContext {
                job_id: context.job_id,
                operator_id: context.operator_id,
                failures: Arc::clone(&failures),
            }),
            typed.split_serializer(),
            SplitAssignmentTracker::new(),
            false,
        ));
        let coordinator = SourceCoordinator::new("source", Arc::clone(&typed), coordinator_context);
        let outbox: EventQueue = Arc::new(Mutex::new(VecDeque::new()));
        let inbox: EventQueue = Arc::new(Mutex::new(VecDeque::new()));
        let subtask_ready = Arc::new(AtomicBool::new(false));
        let holder = OperatorCoordinatorHolder::create(
            context.operator_id,
            Box::new(coordinator),
            Arc::clone(&context.coordinator_executor) as Arc<dyn CoordinatorExecutor>,
            Arc::new(OperatorAccessFactory {
                access: Arc::new(OperatorAccess {
                    inbox: Arc::clone(&inbox),
                }),
                ready: Arc::clone(&subtask_ready),
            }),
            1,
            128,
        );
        let reader = typed
            .create_reader(Rc::new(ReaderContext {
                outbox: Arc::clone(&outbox),
            }) as Rc<dyn SourceReaderContext>)
            .map_err(|error| RunError::Source(error.to_string()))?;
        let operator = SourceOperator::new(
            reader,
            Rc::new(SerializerAdapter(typed.split_serializer())),
            Rc::new(OperatorGateway {
                outbox: Arc::clone(&outbox),
            }),
            Box::new(NoOpTimestampsAndWatermarks::new(Rc::new(RefCell::new(
                RecordTimestamps,
            )))),
            Rc::new(context.processing_time.clone()),
            0,
            "localhost".to_owned(),
            false,
        );
        let emitted = Rc::new(RefCell::new(None));
        let output: SharedDataOutput<Change> = Rc::new(RefCell::new(Collector {
            slot: Rc::clone(&emitted),
        }));
        Ok(Self {
            coordinator_executor: Arc::clone(&context.coordinator_executor),
            worker_executor: Arc::clone(&context.worker_executor),
            subtask_ready,
            holder,
            operator,
            output,
            emitted,
            outbox,
            inbox,
            failures,
            state: None,
            closed: false,
        })
    }

    fn check_failures(&self) -> Result<(), RunError> {
        let failures = self.failures.lock().expect("failures");
        match failures.first() {
            Some(cause) => Err(RunError::Source(cause.clone())),
            None => Ok(()),
        }
    }

    /// Moves events between the operator and the coordinator until nothing is left.
    fn pump(&mut self) -> Result<(), RunError> {
        loop {
            let mut progress = false;
            loop {
                let event = self.outbox.lock().expect("outbox").pop_front();
                let Some(event) = event else {
                    break;
                };
                progress = true;
                let holder = Arc::clone(&self.holder);
                self.coordinator_executor.execute(Box::new(move || {
                    holder.handle_event_from_operator(0, 0, event);
                }));
            }
            self.coordinator_executor.run_all();
            self.worker_executor.run_all();
            loop {
                let event = self.inbox.lock().expect("inbox").pop_front();
                let Some(event) = event else {
                    break;
                };
                progress = true;
                self.operator.handle_operator_event(event);
            }
            if !progress {
                break;
            }
        }
        self.check_failures()
    }
}

impl<S> SourceStage for TypedSourceStage<S>
where
    S: Source<Record = Change> + 'static,
    S::Split: SourceSplit + Clone + PartialEq,
{
    fn coordinator_context(&self) -> Arc<dyn OperatorCoordinatorCheckpointContext> {
        Arc::clone(&self.holder) as Arc<dyn OperatorCoordinatorCheckpointContext>
    }

    fn initialize_state(&mut self, context: StateInitializationContext) -> Result<(), RunError> {
        self.operator
            .initialize_state_from_context(&context)
            .map_err(|error| RunError::Restore(error.to_string()))?;
        self.state = Some(context);
        Ok(())
    }

    fn start(&mut self) -> Result<(), RunError> {
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .execute(Box::new(move || holder.start()));
        self.coordinator_executor.run_all();
        self.subtask_ready.store(true, Ordering::SeqCst);
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .execute(Box::new(move || holder.subtask_ready(0)));
        self.coordinator_executor.run_all();
        self.operator
            .open()
            .map_err(|error| RunError::Source(error.to_string()))?;
        self.pump()
    }

    fn drain_events(&mut self) -> Result<(), RunError> {
        self.pump()
    }

    fn step(&mut self) -> Result<SourceStep, RunError> {
        self.pump()?;
        let status = self
            .operator
            .emit_next(Rc::clone(&self.output))
            .map_err(|error| RunError::Source(error.to_string()))?;
        if let Some((change, timestamp)) = self.emitted.borrow_mut().take() {
            return Ok(SourceStep::Record(change, timestamp));
        }
        Ok(match status {
            DataInputStatus::MoreAvailable => SourceStep::More,
            DataInputStatus::NothingAvailable => SourceStep::Idle,
            DataInputStatus::EndOfData | DataInputStatus::EndOfInput => SourceStep::End,
            DataInputStatus::Stopped => {
                return Err(RunError::Internal("the source stopped without being asked"));
            }
        })
    }

    fn wait_for_data(&mut self, timeout: Duration) -> bool {
        let mut available = self.operator.is_available();
        block_on_with_timeout(pin!(&mut available), timeout)
    }

    fn snapshot(
        &mut self,
        checkpoint_id: i64,
        factory: &dyn CheckpointStreamFactory,
    ) -> Result<OperatorSubtaskState, RunError> {
        // The barrier reaches the reader after every event the coordinator sent before it took
        // its state; the event valve holds the later ones back until the acknowledgement.
        loop {
            let event = self.inbox.lock().expect("inbox").pop_front();
            let Some(event) = event else {
                break;
            };
            self.operator.handle_operator_event(event);
        }
        let checkpoint = u64::try_from(checkpoint_id)
            .map_err(|_| RunError::Internal("a negative checkpoint id"))?;
        self.operator
            .snapshot_state_to_context(checkpoint)
            .map_err(|error| RunError::Checkpoint {
                operation: "source snapshot",
                cause: error.to_string(),
            })?;
        let state = self
            .state
            .as_ref()
            .ok_or(RunError::Internal("the source state was not initialized"))?;
        let snapshot = state
            .operator_state_store()
            .snapshot(factory)
            .map_err(|error| RunError::Checkpoint {
                operation: "source state write",
                cause: error.to_string(),
            })?
            .ok_or(RunError::Internal("the source produced no state"))?;
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor.execute(Box::new(move || {
            holder.handle_event_from_operator(
                0,
                0,
                Box::new(AcknowledgeCheckpointEvent::new(checkpoint_id)),
            );
        }));
        self.coordinator_executor.run_all();
        self.check_failures()?;
        Ok(snapshot)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), RunError> {
        self.coordinator_executor.run_all();
        let checkpoint = u64::try_from(checkpoint_id)
            .map_err(|_| RunError::Internal("a negative checkpoint id"))?;
        self.operator.notify_checkpoint_complete(checkpoint);
        self.pump()
    }

    fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        let mut closing = self.operator.close();
        // The reader's close is asynchronous but completes without further input.
        block_on_with_timeout(pin!(&mut closing), Duration::from_secs(30));
        drop(closing);
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .execute(Box::new(move || holder.close()));
        self.coordinator_executor.run_all();
    }
}

impl<S> Drop for TypedSourceStage<S>
where
    S: Source<Record = Change> + 'static,
    S::Split: SourceSplit + Clone + PartialEq,
{
    /// A stage abandoned by an early failure still closes its reader and coordinator.
    fn drop(&mut self) {
        SourceStage::close(self);
    }
}
