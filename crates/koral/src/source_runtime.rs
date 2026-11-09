//! A connector's source as the job runs it: its coordinator (which lives on the coordinator
//! thread, as Flink's lives on the job master's main thread) and the task whose head operator
//! reads it.
//!
//! Registration knows the source's concrete type ([`crate::EngineBuilder::source_runtime`]); the
//! job does not. [`SourceRuntime`] is what the job sees: the coordinator, and the creation of the
//! task's invokable, which creates the reader and the chain on the task thread, because the
//! reader and the operators are not `Send`.

use crate::adapt::EdgeAdapter;
use crate::runner::{SOURCE_OPERATOR, StopGate, StopHandle};
use crate::sink_chain::create_downstream;
use crate::threads::{ExecutorThread, FailureHandler};
use koral_connector_api::config::Configuration;
use koral_connector_api::eventtime::TimestampAssigner;
use koral_connector_api::sink::{CommitterInit, Sink};
use koral_connector_api::source::{Source, SourceReaderContext, SourceSplit};
use koral_connector_api::{SimpleVersionedSerializer, SourceEvent};
use koral_runtime::chain::CountingOutput;
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{
    Context, CoordinatorExecutor, ExecutionAttemptId, JobId, OperatorCoordinatorCheckpointContext,
    OperatorCoordinatorHolder, OperatorEvent, SubtaskAccess, SubtaskAccessFactory,
};
use koral_runtime::executor_notifier::ScheduledExecutor;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{OperatorError, OperatorEventHandler, Output};
use koral_runtime::source::blocking::blocking_reader_closer;
use koral_runtime::source::coordinator::{SourceCoordinator, SourceCoordinatorContext};
use koral_runtime::source::event::{RequestSplitEvent, SourceEventWrapper};
use koral_runtime::source::operator::SourceOperator;
use koral_runtime::source::timestamps::NoOpTimestampsAndWatermarks;
use koral_runtime::source::tracker::SplitAssignmentTracker;
use koral_runtime::tasks::{
    ChainFactory, ChainParts, Environment, InvokableFactory, OperatorCoordinatorEventSender,
    SourceOperatorStreamTask, StreamTaskHandle, Task, TaskInvokable, TaskInvokableRemote,
    source_operator_stream_task,
};
use koral_types::Change;
use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

/// How long the task waits for a reader to close.
const READER_CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// What a source runtime is created with.
pub struct SourceContext {
    pub job_id: JobId,
    pub operator_id: OperatorId,
    pub coordinator_executor: Arc<ExecutorThread>,
    pub worker_executor: Arc<ExecutorThread>,
    /// Fails the job: a coordinator failure fails it, as in Flink.
    pub failure: FailureHandler,
}

/// The task of the job, set once it exists: the coordinator delivers events to it.
pub type TaskSlot = Arc<OnceLock<Weak<Task>>>;

/// What the job needs of the sink side to create the chain on the task thread.
pub struct JobChain {
    pub sink: Arc<dyn Sink>,
    pub adapter: EdgeAdapter,
    /// How many records the source emitted, written when the task is cleaned up.
    pub records: Arc<AtomicU64>,
    /// A stop request holds the source back until its checkpoint is taken.
    pub stop: StopHandle,
}

/// A source as the job runs it. See the [module documentation](self).
pub trait SourceRuntime: Send + Sync {
    /// The coordinator, for the checkpoint coordinator.
    fn coordinator_context(&self) -> Arc<dyn OperatorCoordinatorCheckpointContext>;

    /// Where the operators send events to the coordinator: the environment's sender.
    fn event_sender(&self) -> Arc<dyn OperatorCoordinatorEventSender>;

    /// Gives the coordinator the task it delivers events to.
    fn set_task(&self, task: &Arc<Task>);

    /// Starts the coordinator and tells it the subtask is ready: the job master's side of
    /// deploying the task. Waits for the coordinator thread.
    fn start_coordinator(&self);

    /// Closes the coordinator, on its thread, and waits.
    fn close_coordinator(&self);

    /// The task's invokable: creates the reader and the chain on the task thread.
    fn invokable(&self, chain: JobChain) -> InvokableFactory;
}

struct JobContext {
    job_id: JobId,
    operator_id: OperatorId,
    failure: FailureHandler,
}

impl Context for JobContext {
    fn job_id(&self) -> JobId {
        self.job_id
    }

    fn operator_id(&self) -> OperatorId {
        self.operator_id
    }

    fn fail_job(&self, cause: String) {
        (self.failure)(cause);
    }

    fn current_parallelism(&self) -> usize {
        1
    }

    fn is_concurrent_execution_attempts_supported(&self) -> bool {
        false
    }
}

/// How an operator's events reach the coordinator: in order, on the coordinator thread.
struct CoordinatorEventSender {
    holder: Arc<OperatorCoordinatorHolder>,
    executor: Arc<ExecutorThread>,
}

impl OperatorCoordinatorEventSender for CoordinatorEventSender {
    fn send_operator_event_to_coordinator(
        &self,
        _operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) {
        let holder = Arc::clone(&self.holder);
        koral_runtime::executor_notifier::Executor::execute(
            &*self.executor,
            Box::new(move || holder.handle_event_from_operator(0, 0, event)),
        );
    }
}

/// How the coordinator's events reach the task: through the task's mailbox.
struct OperatorAccess {
    operator_id: OperatorId,
    task: TaskSlot,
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
        let result = CompletableFuture::new();
        match self.task.get().and_then(Weak::upgrade) {
            Some(task) => match task.deliver_operator_event(self.operator_id, event) {
                Ok(()) => result.complete(()),
                Err(error) => result.complete_exceptionally(error.to_string()),
            },
            None => result.complete_exceptionally("the task does not exist"),
        }
        result
    }
}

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

/// What a reader may tell the coordinator, on the task thread.
struct ReaderContext {
    sender: Arc<dyn OperatorCoordinatorEventSender>,
}

impl SourceReaderContext for ReaderContext {
    fn local_host_name(&self) -> &str {
        "localhost"
    }

    fn index_of_subtask(&self) -> usize {
        0
    }

    fn send_split_request(&self) {
        self.sender.send_operator_event_to_coordinator(
            SOURCE_OPERATOR,
            Box::new(RequestSplitEvent::new(Some("localhost".to_owned()))),
        );
    }

    fn send_source_event_to_coordinator(&self, event: Box<dyn SourceEvent>) {
        self.sender.send_operator_event_to_coordinator(
            SOURCE_OPERATOR,
            Box::new(SourceEventWrapper::new(event)),
        );
    }

    fn configuration(&self) -> Configuration {
        Configuration::new()
    }
}

/// The split serializer of the source, as the operator takes it.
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

/// Event time is not used: a record keeps the timestamp it came with.
struct RecordTimestamps;

impl TimestampAssigner<Change> for RecordTimestamps {
    fn extract_timestamp(&mut self, _element: &Change, record_timestamp: i64) -> i64 {
        record_timestamp
    }
}

/// A source of type `S` and its coordinator.
pub struct TypedSourceRuntime<S: Source<Record = Change> + Send + Sync + 'static>
where
    S::Split: SourceSplit + Clone + PartialEq,
{
    operator_id: OperatorId,
    source: Arc<S>,
    coordinator_executor: Arc<ExecutorThread>,
    holder: Arc<OperatorCoordinatorHolder>,
    subtask_ready: Arc<AtomicBool>,
    task: TaskSlot,
}

impl<S> TypedSourceRuntime<S>
where
    S: Source<Record = Change> + Send + Sync + 'static,
    S::Split: SourceSplit + Clone + PartialEq,
{
    pub fn new(source: Arc<S>, context: &SourceContext) -> Self {
        let typed: Arc<
            dyn Source<Record = Change, Split = S::Split, EnumCheckpoint = S::EnumCheckpoint>,
        > = Arc::clone(&source) as _;
        let coordinator_context = Arc::new(SourceCoordinatorContext::new(
            Arc::clone(&context.coordinator_executor) as Arc<dyn CoordinatorExecutor>,
            Arc::clone(&context.worker_executor) as Arc<dyn ScheduledExecutor>,
            Arc::new(JobContext {
                job_id: context.job_id,
                operator_id: context.operator_id,
                failure: Arc::clone(&context.failure),
            }),
            typed.split_serializer(),
            SplitAssignmentTracker::new(),
            false,
        ));
        let coordinator = SourceCoordinator::new("source", typed, coordinator_context);
        let subtask_ready = Arc::new(AtomicBool::new(false));
        let task: TaskSlot = Arc::new(OnceLock::new());
        let holder = OperatorCoordinatorHolder::create(
            context.operator_id,
            Box::new(coordinator),
            Arc::clone(&context.coordinator_executor) as Arc<dyn CoordinatorExecutor>,
            Arc::new(OperatorAccessFactory {
                access: Arc::new(OperatorAccess {
                    operator_id: context.operator_id,
                    task: Arc::clone(&task),
                }),
                ready: Arc::clone(&subtask_ready),
            }),
            1,
            128,
        );
        Self {
            operator_id: context.operator_id,
            source,
            coordinator_executor: Arc::clone(&context.coordinator_executor),
            holder,
            subtask_ready,
            task,
        }
    }
}

/// The task's invokable: the stream task, and what the job reads from the chain when it ends.
struct JobInvokable<S: SourceSplit + Clone + 'static> {
    task: SourceOperatorStreamTask<Change, S>,
    records: Rc<Cell<u64>>,
    records_out: Arc<AtomicU64>,
    committer: Rc<RefCell<Option<Rc<RefCell<koral_runtime::committer::CommitterOperator>>>>>,
}

impl<S: SourceSplit + Clone + 'static> TaskInvokable for JobInvokable<S> {
    fn restore(&mut self) -> Result<(), OperatorError> {
        self.task.restore()
    }

    fn invoke(&mut self) -> Result<(), OperatorError> {
        self.task.invoke()
    }

    fn clean_up(&mut self, throwable: Option<&OperatorError>) -> Result<(), OperatorError> {
        self.records_out.store(self.records.get(), Ordering::SeqCst);
        self.task.clean_up(throwable)?;
        // The writer handed the committer the final committables under the id the coordinator
        // assigned to the final checkpoint: a checkpoint the committer still holds once the task
        // finished means the ids differed and the commit missed them.
        let held = throwable.is_none()
            && self.committer.borrow().as_ref().is_some_and(|committer| {
                !committer
                    .borrow()
                    .collector()
                    .checkpoints_up_to(u64::MAX)
                    .is_empty()
            });
        if held {
            return Err("the final committables were not assigned to the final checkpoint".into());
        }
        Ok(())
    }
}

/// `StreamTaskHandle` is the task's remote.
fn remote(handle: StreamTaskHandle) -> Arc<dyn TaskInvokableRemote> {
    Arc::new(handle)
}

impl<S> SourceRuntime for TypedSourceRuntime<S>
where
    S: Source<Record = Change> + Send + Sync + 'static,
    S::Split: SourceSplit + Clone + PartialEq,
{
    fn coordinator_context(&self) -> Arc<dyn OperatorCoordinatorCheckpointContext> {
        Arc::clone(&self.holder) as Arc<dyn OperatorCoordinatorCheckpointContext>
    }

    fn event_sender(&self) -> Arc<dyn OperatorCoordinatorEventSender> {
        Arc::new(CoordinatorEventSender {
            holder: Arc::clone(&self.holder),
            executor: Arc::clone(&self.coordinator_executor),
        })
    }

    fn set_task(&self, task: &Arc<Task>) {
        let _ = self.task.set(Arc::downgrade(task));
    }

    fn start_coordinator(&self) {
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor.call(move || holder.start());
        self.subtask_ready.store(true, Ordering::SeqCst);
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .call(move || holder.subtask_ready(0));
    }

    fn close_coordinator(&self) {
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor.call(move || holder.close());
    }

    fn invokable(&self, chain: JobChain) -> InvokableFactory {
        // The chain is the source, the projection, the writer and, if the sink has one, the
        // committer: the length is known when the sink is bound, before the task runs.
        let operator_id = self.operator_id;
        let source = Arc::clone(&self.source);
        let factory: InvokableFactory = Box::new(move |environment: Environment| {
            let typed: Arc<
                dyn Source<Record = Change, Split = S::Split, EnumCheckpoint = S::EnumCheckpoint>,
            > = source;
            let restored = environment
                .task_state_manager
                .restore_checkpoint_id()
                .and_then(|id| u64::try_from(id).ok());
            let committer = chain.sink.create_committer(CommitterInit {
                restored_checkpoint: restored,
            })?;
            let length = 3 + usize::from(committer.is_some());
            let reader = typed.create_reader(Rc::new(ReaderContext {
                sender: Arc::clone(&environment.operator_coordinator_event_sender),
            }) as Rc<dyn SourceReaderContext>)?;
            let split_serializer = typed.split_serializer();

            let records = Rc::new(Cell::new(0));
            let committer_slot = Rc::new(RefCell::new(None));
            let (counter, slot) = (Rc::clone(&records), Rc::clone(&committer_slot));
            let JobChain {
                sink,
                adapter,
                records: records_out,
                stop,
            } = chain;
            let chain_factory: ChainFactory<Change, SourceOperator<Change, S::Split>> =
                Box::new(move |setup| {
                    let downstream = create_downstream(setup, sink, committer, adapter);
                    *slot.borrow_mut() = downstream.committer;
                    // The head's output counts what it emits, as Flink's `CountingOutput` does
                    // for the main operator of a chain.
                    let output: Rc<RefCell<dyn Output<Change>>> = Rc::new(RefCell::new(
                        CountingOutput::new(downstream.output, counter),
                    ));
                    let gateway = setup.operator_event_gateway(operator_id);
                    let head = setup.head_operator(operator_id, Rc::clone(&output), |parameters| {
                        SourceOperator::new(
                            parameters,
                            reader,
                            Rc::new(SerializerAdapter(split_serializer)),
                            gateway,
                            Box::new(NoOpTimestampsAndWatermarks::new(Rc::new(RefCell::new(
                                RecordTimestamps,
                            )))),
                            0,
                            "localhost".to_owned(),
                            false,
                            blocking_reader_closer(READER_CLOSE_TIMEOUT),
                        )
                    });
                    setup.register_event_handler(
                        operator_id,
                        Rc::clone(&head) as Rc<RefCell<dyn OperatorEventHandler>>,
                    );
                    let mut parts = ChainParts::new(head, output);
                    parts.availability = Some(Box::new(StopGate(stop)));
                    Ok(parts)
                });
            let (task, handle) = source_operator_stream_task(environment, length, chain_factory);
            let invokable: Box<dyn TaskInvokable> = Box::new(JobInvokable::<S::Split> {
                task,
                records,
                records_out,
                committer: committer_slot,
            });
            Ok((invokable, remote(handle)))
        });
        factory
    }
}
