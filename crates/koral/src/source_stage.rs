//! The head of a job's operator chain and the task-side plumbing around it: a source, its split
//! coordinator, the source operator, the event plumbing between them, and the chain that the
//! operators after it make with it.
//!
//! The stage does not drive an operator by hand. It builds the chain from the source operator
//! and the [`Downstream`] operators, initializes and opens it, pulls the source (whose output is
//! the chain's), and asks the chain to prepare, snapshot, notify, finish and close, in the
//! chain's orders. This is the production counterpart of the wiring the conformance tests build
//! by hand, and what the stream task replaces. The composition root registers, per connector, how
//! to obtain the typed source from the created
//! [`DynamicTableSource`](koral_table_factory::connector::source::DynamicTableSource)
//! ([`crate::EngineBuilder::source_runtime`]); everything else is generic over the source's
//! split and enumerator checkpoint types.

use crate::block::block_on_with_timeout;
use crate::error::{RunError, cause_chain, failed_in_chain};
use crate::sink_stage::Downstream;
use crate::time::{LoopExecutor, LoopProcessingTime};
use koral_connector_api::config::Configuration;
use koral_connector_api::eventtime::TimestampAssigner;
use koral_connector_api::source::{Source, SourceReader, SourceReaderContext, SourceSplit};
use koral_connector_api::{SimpleVersionedSerializer, SourceEvent};
use koral_runtime::chain::{
    OperatorEventDispatcher, OperatorServices, RegularOperatorChain, TaskOperatorEventGateway,
};
use koral_runtime::checkpointing::OperatorSnapshotFutures;
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{
    Context, CoordinatorExecutor, ExecutionAttemptId, JobId, OperatorCoordinatorCheckpointContext,
    OperatorCoordinatorHolder, OperatorEvent, SubtaskAccess, SubtaskAccessFactory,
};
use koral_runtime::executor_notifier::{Executor, ScheduledExecutor};
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    OperatorError, OperatorEventHandler, StopMode, StreamOperatorParameters,
    StreamTaskStateInitializer,
};
use koral_runtime::source::coordinator::{SourceCoordinator, SourceCoordinatorContext};
use koral_runtime::source::event::{RequestSplitEvent, SourceEventWrapper};
use koral_runtime::source::operator::{DataInputStatus, ReaderCloser, SourceOperator};
use koral_runtime::source::output::{AsyncDataOutputToOutput, SharedDataOutput};
use koral_runtime::source::timestamps::NoOpTimestampsAndWatermarks;
use koral_runtime::source::tracker::SplitAssignmentTracker;
use koral_runtime::state::CheckpointStreamFactory;
use koral_runtime::stream_task::{CheckpointBarrier, InputEvent};
use koral_runtime::tasks::TaskContext;
use koral_runtime::tasks::mailbox::{MailboxExecutor, TaskMailbox};
use koral_types::Change;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What one step of the source did.
#[derive(Debug)]
pub enum SourceStep {
    /// The operator emitted something (Flink's `emitNext` emits at most one record per call,
    /// through the chain) or nothing but more input is available: step again.
    More,
    /// Nothing is available now; wait with [`SourceStage::wait_for_data`].
    Idle,
    /// The bounded input ended.
    End,
}

/// What the head of the chain and its plumbing offer the job loop.
pub trait SourceStage {
    /// The coordinator's participation in checkpoints.
    fn coordinator_context(&self) -> Arc<dyn OperatorCoordinatorCheckpointContext>;

    /// Starts the coordinator, builds the chain that the source operator heads with the
    /// `downstream` operators, then initializes and opens every operator of the chain, from the
    /// last to the first, with the state `initializer` gives each.
    fn start(
        &mut self,
        downstream: Downstream,
        initializer: &dyn StreamTaskStateInitializer,
    ) -> Result<(), RunError>;

    /// Delivers every event the reader has sent to the coordinator, and the coordinator's
    /// replies, so a checkpoint cuts the coordinator after them.
    fn drain_events(&mut self) -> Result<(), RunError>;

    /// Moves events between the reader and its coordinator, then pulls once. What the source
    /// emits goes through the chain.
    fn step(&mut self) -> Result<SourceStep, RunError>;

    /// Waits up to `timeout` for the reader to have data. Returns whether it has.
    fn wait_for_data(&mut self, timeout: Duration) -> bool;

    /// The end of the bounded input: the operators after the source end their input and finish.
    fn end_of_input(&mut self) -> Result<(), RunError>;

    /// The barrier: delivers the events the coordinator sent before it took its state, then the
    /// chain prepares, broadcasts the barrier, snapshots every operator through `storage`, and
    /// acknowledges to the coordinator.
    fn snapshot(
        &mut self,
        checkpoint_id: i64,
        timestamp: i64,
        storage: &dyn CheckpointStreamFactory,
    ) -> Result<BTreeMap<OperatorId, OperatorSnapshotFutures>, RunError>;

    /// The checkpoint is durable: every operator is told, and the committer commits it.
    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), RunError>;

    /// Closes the operators of the chain and the coordinator.
    fn close(&mut self) -> Result<(), RunError>;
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

/// Operator to coordinator: what the chain's event dispatcher sends goes to the outbox, which the
/// stage moves to the coordinator. There is one coordinator, so the operator's id is not needed.
struct OperatorGateway {
    outbox: EventQueue,
}

impl TaskOperatorEventGateway for OperatorGateway {
    fn send_operator_event_to_coordinator(
        &self,
        _operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) {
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

/// The mails of a job that has no task yet: none carries anything for this context.
struct NoTaskContext;

impl TaskContext for NoTaskContext {
    fn invoke_processing_time_callback(&mut self, _timer_id: u64, _timestamp: i64) {}

    fn trigger_checkpoint_in_mailbox(
        &mut self,
        _metadata: koral_runtime::checkpoint::CheckpointMetaData,
    ) -> Result<bool, koral_runtime::operators::OperatorError> {
        Ok(false)
    }

    fn notify_checkpoint_complete_in_mailbox(
        &mut self,
        _checkpoint_id: i64,
    ) -> Result<(), koral_runtime::operators::OperatorError> {
        Ok(())
    }

    fn notify_checkpoint_aborted_in_mailbox(
        &mut self,
        _checkpoint_id: i64,
        _latest_completed_checkpoint_id: i64,
    ) -> Result<(), koral_runtime::operators::OperatorError> {
        Ok(())
    }

    fn dispatch_operator_event_in_mailbox(
        &mut self,
        _operator: koral_runtime::jobgraph::OperatorId,
        _event: Box<dyn koral_runtime::coordination::OperatorEvent>,
    ) -> Result<(), koral_runtime::operators::OperatorError> {
        Ok(())
    }

    fn process_input(
        &mut self,
        _controller: &koral_runtime::tasks::mailbox::MailboxController<dyn TaskContext>,
    ) -> Result<(), koral_runtime::operators::OperatorError> {
        Ok(())
    }
}

/// Drives the reader's asynchronous close to completion on the job thread. The reader's close
/// completes without further input.
fn reader_closer() -> ReaderCloser {
    Rc::new(|mut closing: Pin<Box<dyn Future<Output = ()> + '_>>| {
        block_on_with_timeout(closing.as_mut(), Duration::from_secs(30));
    })
}

/// A source stage over a typed source of changes.
pub struct TypedSourceStage<S: Source<Record = Change> + 'static>
where
    S::Split: SourceSplit + Clone + PartialEq,
{
    operator_id: OperatorId,
    processing_time: LoopProcessingTime,
    coordinator_executor: Arc<LoopExecutor>,
    worker_executor: Arc<LoopExecutor>,
    subtask_ready: Arc<AtomicBool>,
    holder: Arc<OperatorCoordinatorHolder>,
    /// The reader, until the source operator takes it at `start`.
    reader: Option<Box<dyn SourceReader<Change, S::Split>>>,
    split_serializer: Arc<dyn SimpleVersionedSerializer<S::Split> + Send + Sync>,
    /// Built at `start`, from the source operator and the downstream operators.
    chain: Option<RegularOperatorChain<Change, SourceOperator<Change, S::Split>>>,
    /// What the source operator's `emitNext` emits into: the chain's main operator output.
    data_output: Option<SharedDataOutput<Change>>,
    outbox: EventQueue,
    inbox: EventQueue,
    failures: Arc<Mutex<Vec<String>>>,
    mailbox: Arc<TaskMailbox<dyn TaskContext>>,
    closed: bool,
}

impl<S> TypedSourceStage<S>
where
    S: Source<Record = Change> + 'static,
    S::Split: SourceSplit + Clone + PartialEq,
{
    /// Builds the coordinator, the reader of `source` and the chain it heads. A reader that needs
    /// an async runtime is created here, so the caller must have entered it.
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

        Ok(Self {
            operator_id: context.operator_id,
            processing_time: context.processing_time.clone(),
            coordinator_executor: Arc::clone(&context.coordinator_executor),
            worker_executor: Arc::clone(&context.worker_executor),
            subtask_ready,
            holder,
            reader: Some(reader),
            split_serializer: typed.split_serializer(),
            chain: None,
            data_output: None,
            outbox,
            inbox,
            failures,
            mailbox: Arc::new(TaskMailbox::for_current_thread()),
            closed: false,
        })
    }

    fn chain(
        &mut self,
    ) -> Result<&mut RegularOperatorChain<Change, SourceOperator<Change, S::Split>>, RunError> {
        self.chain
            .as_mut()
            .ok_or(RunError::Internal("the source stage was not started"))
    }

    /// Builds the source operator and the chain it heads: the operator emits into the first of the
    /// `downstream` operators' chaining outputs, and the chain's event dispatcher routes the
    /// coordinator's events to it and its requests to the coordinator.
    fn build_chain(&mut self, downstream: Downstream) -> Result<(), RunError> {
        let reader = self
            .reader
            .take()
            .ok_or(RunError::Internal("the source stage was already started"))?;
        let dispatcher = Rc::new(OperatorEventDispatcher::new(Rc::new(OperatorGateway {
            outbox: Arc::clone(&self.outbox),
        })));
        let operator = Rc::new(RefCell::new(SourceOperator::new(
            StreamOperatorParameters::new(self.operator_id, Rc::clone(&downstream.output))
                .with_processing_time_service(Rc::new(self.processing_time.clone())),
            reader,
            Rc::new(SerializerAdapter(Arc::clone(&self.split_serializer))),
            dispatcher.get_operator_event_gateway(self.operator_id),
            Box::new(NoOpTimestampsAndWatermarks::new(Rc::new(RefCell::new(
                RecordTimestamps,
            )))),
            0,
            "localhost".to_owned(),
            false,
            reader_closer(),
        )));
        dispatcher.register_event_handler(
            self.operator_id,
            Rc::clone(&operator) as Rc<RefCell<dyn OperatorEventHandler>>,
        );
        let mailbox = Arc::clone(&self.mailbox);
        // Temporary: this stage is replaced by the stream task. Every operator shares the job's
        // one processing time service here, so the head's finish quiesces the others' timers;
        // the task gives each operator its own, as Flink does.
        let services = |index: usize| OperatorServices {
            processing_time_service: Some(Rc::new(self.processing_time.clone())),
            mailbox_executor: MailboxExecutor::new(
                Arc::clone(&mailbox),
                i32::try_from(index).unwrap_or(i32::MAX),
            ),
        };
        // The operators are listed from the last; the head is index 0.
        let count = downstream.operators.len();
        let chained = downstream
            .operators
            .into_iter()
            .enumerate()
            .map(|(position, operator)| (operator, services(count - position)))
            .collect();
        let chain = RegularOperatorChain::new(
            chained,
            operator,
            services(0),
            downstream.output,
            Vec::new(),
            dispatcher,
        );
        self.data_output = Some(Rc::new(RefCell::new(AsyncDataOutputToOutput::new(
            Rc::clone(chain.main_operator_output()),
        ))));
        self.chain = Some(chain);
        Ok(())
    }

    fn check_failures(&self) -> Result<(), RunError> {
        let failures = self.failures.lock().expect("failures");
        match failures.first() {
            Some(cause) => Err(RunError::Source(cause.clone())),
            None => Ok(()),
        }
    }

    /// Hands the events the coordinator sent to the operator they are for, through the chain.
    fn deliver_inbox(&mut self) -> Result<(), RunError> {
        loop {
            let event = self.inbox.lock().expect("inbox").pop_front();
            let Some(event) = event else {
                return Ok(());
            };
            let operator_id = self.operator_id;
            self.chain()?
                .dispatch_operator_event(operator_id, event)
                .map_err(|_| RunError::Internal("an event reached an operator with no handler"))?;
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
            if !self.inbox.lock().expect("inbox").is_empty() {
                progress = true;
                self.deliver_inbox()?;
            }
            if !progress {
                break;
            }
        }
        self.check_failures()
    }
}

/// A failure of an operator of the chain while the job is in `operation`.
fn operator_failed(operation: &'static str) -> impl FnOnce(OperatorError) -> RunError {
    move |error| RunError::Operator {
        operation,
        cause: cause_chain(error.as_ref()),
    }
}

/// A failure of the chain while it takes a checkpoint: the checkpoint fails.
fn checkpoint_failed(error: OperatorError) -> RunError {
    RunError::Checkpoint {
        operation: "snapshot",
        cause: cause_chain(error.as_ref()),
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

    fn start(
        &mut self,
        downstream: Downstream,
        initializer: &dyn StreamTaskStateInitializer,
    ) -> Result<(), RunError> {
        self.build_chain(downstream)?;
        // The coordinator runs before the task's operators, as in Flink: the job master starts
        // it, then the task initializes and opens its operators and the reader registers.
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .execute(Box::new(move || holder.start()));
        self.coordinator_executor.run_all();
        self.subtask_ready.store(true, Ordering::SeqCst);
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .execute(Box::new(move || holder.subtask_ready(0)));
        self.coordinator_executor.run_all();
        self.chain()?
            .initialize_state_and_open_operators(initializer)
            .map_err(|error| RunError::Restore(cause_chain(error.as_ref())))?;
        self.pump()
    }

    fn drain_events(&mut self) -> Result<(), RunError> {
        self.pump()
    }

    fn step(&mut self) -> Result<SourceStep, RunError> {
        self.pump()?;
        let output = self
            .data_output
            .clone()
            .ok_or(RunError::Internal("the source stage was not started"))?;
        let main = Rc::clone(self.chain()?.main_operator());
        let status = main.borrow_mut().emit_next(output).map_err(|error| {
            if failed_in_chain(error.as_ref()) {
                // The operators after the source failed on what it emitted.
                RunError::Operator {
                    operation: "emit",
                    cause: cause_chain(error.as_ref()),
                }
            } else {
                RunError::Source(cause_chain(error.as_ref()))
            }
        })?;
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
        let Some(chain) = self.chain.as_ref() else {
            return false;
        };
        let mut available = chain.main_operator().borrow_mut().is_available();
        block_on_with_timeout(pin!(&mut available), timeout)
    }

    fn end_of_input(&mut self) -> Result<(), RunError> {
        let chain = self.chain()?;
        chain
            .end_input(1)
            .and_then(|()| {
                chain.finish_operators(StopMode::Drain, &mut |executor| {
                    executor.try_yield_ignoring_deferrable(&mut NoTaskContext)
                })
            })
            .map_err(operator_failed("finish"))
    }

    fn snapshot(
        &mut self,
        checkpoint_id: i64,
        timestamp: i64,
        storage: &dyn CheckpointStreamFactory,
    ) -> Result<BTreeMap<OperatorId, OperatorSnapshotFutures>, RunError> {
        // The barrier reaches the reader after every event the coordinator sent before it took
        // its state; the event valve holds the later ones back until the acknowledgement.
        self.deliver_inbox()?;
        let chain = self.chain()?;
        chain
            .prepare_snapshot_pre_barrier(checkpoint_id)
            .and_then(|()| {
                chain.broadcast_event(InputEvent::Barrier(CheckpointBarrier::new(
                    checkpoint_id,
                    timestamp,
                )))
            })
            .map_err(checkpoint_failed)?;
        let mut snapshots = BTreeMap::new();
        chain
            .snapshot_state(checkpoint_id, timestamp, storage, &mut snapshots)
            .map_err(checkpoint_failed)?;
        // The chain told the coordinator that the task acknowledges the checkpoint; deliver it.
        self.pump()?;
        Ok(snapshots)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), RunError> {
        self.coordinator_executor.run_all();
        self.chain()?
            .notify_checkpoint_complete(checkpoint_id)
            .map_err(operator_failed("complete"))?;
        self.pump()
    }

    fn close(&mut self) -> Result<(), RunError> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let closed = match self.chain.as_mut() {
            Some(chain) => chain
                .close_all_operators()
                .map_err(operator_failed("close")),
            // Never started: the reader exists but no operator took it.
            None => {
                if let Some(mut reader) = self.reader.take() {
                    reader_closer()(reader.close());
                }
                Ok(())
            }
        };
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .execute(Box::new(move || holder.close()));
        self.coordinator_executor.run_all();
        closed
    }
}

impl<S> Drop for TypedSourceStage<S>
where
    S: Source<Record = Change> + 'static,
    S::Split: SourceSplit + Clone + PartialEq,
{
    /// A stage abandoned by an early failure still closes its operators and coordinator.
    fn drop(&mut self) {
        let _ = SourceStage::close(self);
    }
}
