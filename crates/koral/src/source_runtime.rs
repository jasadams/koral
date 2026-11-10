//! A source as the job runs it: its coordinator (which lives on the coordinator thread, as
//! Flink's lives on the job master's main thread) and the task whose head operator reads it.
//!
//! Nothing here knows a connector. The head operator's factory (`SourceOperatorFactory`) creates
//! the coordinator (`CoordinatedOperatorFactory`) and, where the task runs, the reader and the
//! operator, because the reader and the operators are not `Send`.

use crate::runner::{StopGate, StopHandle};
use crate::threads::{ExecutorThread, FailureHandler};
use koral_connector_api::ErasedSplit;
use koral_runtime::committer::CommitterOperator;
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{
    CoordinatorExecutor, ExecutionAttemptId, JobId, OperatorCoordinatorCheckpointContext,
    OperatorCoordinatorHolder, OperatorEvent,
};
use koral_runtime::executor_notifier::ScheduledExecutor;
use koral_runtime::graph::StreamConfig;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::OperatorError;
use koral_runtime::source::operator_factory::{CoordinatedOperatorFactory, CoordinatorCreation};
use koral_runtime::source::wiring::{OperatorAccess, OperatorAccessFactory, SubtaskEventDelivery};
use koral_runtime::tasks::{
    Environment, InvokableFactory, OperatorCoordinatorEventSender, SourceOperatorStreamTask, Task,
    TaskInvokable, TaskInvokableRemote, source_operator_stream_task,
};
use koral_types::Change;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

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

/// What the job needs of the chain to create the task on the task thread.
pub struct JobChain {
    /// The config of the head operator, which holds the configs of the operators after it.
    pub head: StreamConfig,
    /// How many records the source emitted, written when the task is cleaned up.
    pub records: Arc<AtomicU64>,
    /// A stop request holds the source back until its checkpoint is taken.
    pub stop: StopHandle,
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
struct TaskDelivery {
    operator_id: OperatorId,
    task: TaskSlot,
}

impl SubtaskEventDelivery for TaskDelivery {
    fn deliver(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()> {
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

/// The source operator's coordinator, the way its events reach the task, and the task's
/// invokable. The coordinator is created by the head operator's factory
/// (`CoordinatedOperatorFactory`), so no connector is registered here.
pub struct SourceRuntime {
    operator_id: OperatorId,
    coordinator_executor: Arc<ExecutorThread>,
    holder: Arc<OperatorCoordinatorHolder>,
    subtask_ready: Arc<AtomicBool>,
    task: TaskSlot,
}

impl SourceRuntime {
    pub fn new(factory: &dyn CoordinatedOperatorFactory, context: &SourceContext) -> Self {
        let coordinator = factory.create_coordinator(
            "source",
            CoordinatorCreation {
                job_id: context.job_id,
                operator_id: context.operator_id,
                coordinator_executor: Arc::clone(&context.coordinator_executor)
                    as Arc<dyn CoordinatorExecutor>,
                worker_executor: Arc::clone(&context.worker_executor) as Arc<dyn ScheduledExecutor>,
                fail_job: Arc::clone(&context.failure),
            },
        );
        let subtask_ready = Arc::new(AtomicBool::new(false));
        let task: TaskSlot = Arc::new(OnceLock::new());
        let holder = OperatorCoordinatorHolder::create(
            context.operator_id,
            coordinator,
            Arc::clone(&context.coordinator_executor) as Arc<dyn CoordinatorExecutor>,
            Arc::new(OperatorAccessFactory::new(
                Arc::new(OperatorAccess::new(
                    ExecutionAttemptId::new(0, 0),
                    Arc::new(TaskDelivery {
                        operator_id: context.operator_id,
                        task: Arc::clone(&task),
                    }),
                )),
                Arc::clone(&subtask_ready),
            )),
            1,
            128,
        );
        Self {
            operator_id: context.operator_id,
            coordinator_executor: Arc::clone(&context.coordinator_executor),
            holder,
            subtask_ready,
            task,
        }
    }

    /// The coordinator, for the checkpoint coordinator.
    pub fn coordinator_context(&self) -> Arc<dyn OperatorCoordinatorCheckpointContext> {
        Arc::clone(&self.holder) as Arc<dyn OperatorCoordinatorCheckpointContext>
    }

    /// Where the operators send events to the coordinator: the environment's sender.
    pub fn event_sender(&self) -> Arc<dyn OperatorCoordinatorEventSender> {
        Arc::new(CoordinatorEventSender {
            holder: Arc::clone(&self.holder),
            executor: Arc::clone(&self.coordinator_executor),
        })
    }

    /// Gives the coordinator the task it delivers events to.
    pub fn set_task(&self, task: &Arc<Task>) {
        let _ = self.task.set(Arc::downgrade(task));
    }

    /// Starts the coordinator and tells it the subtask is ready: the job master's side of
    /// deploying the task. Waits for the coordinator thread.
    pub fn start_coordinator(&self) {
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor.call(move || holder.start());
        self.subtask_ready.store(true, Ordering::SeqCst);
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .call(move || holder.subtask_ready(0));
    }

    /// Closes the coordinator, on its thread, and waits.
    pub fn close_coordinator(&self) {
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor.call(move || holder.close());
    }

    /// The task's invokable: the stream task of the chain, created on the task thread because
    /// its operators are not `Send`.
    pub fn invokable(&self, chain: JobChain) -> InvokableFactory {
        Box::new(move |environment: Environment| {
            let JobChain {
                head,
                records,
                stop,
            } = chain;
            let head_id = head.vertex_id();
            let chained: Vec<i32> = std::iter::once(head_id)
                .chain(head.transitive_chained_task_configs().keys().copied())
                .collect();
            let (task, handle) = source_operator_stream_task::<Change, ErasedSplit>(
                environment,
                head,
                Some(Box::new(StopGate(stop))),
            );
            let invokable: Box<dyn TaskInvokable> = Box::new(JobInvokable {
                task,
                head_id,
                chained,
                records_out: records,
            });
            let remote: Arc<dyn TaskInvokableRemote> = Arc::new(handle);
            Ok((invokable, remote))
        })
    }

    pub fn operator_id(&self) -> OperatorId {
        self.operator_id
    }
}

/// The task's invokable: the stream task, and what the job reads from the chain when it ends.
struct JobInvokable {
    task: SourceOperatorStreamTask<Change, ErasedSplit>,
    head_id: i32,
    chained: Vec<i32>,
    records_out: Arc<AtomicU64>,
}

impl TaskInvokable for JobInvokable {
    fn restore(&mut self) -> Result<(), OperatorError> {
        self.task.restore()
    }

    fn invoke(&mut self) -> Result<(), OperatorError> {
        self.task.invoke()
    }

    fn clean_up(&mut self, throwable: Option<&OperatorError>) -> Result<(), OperatorError> {
        // The records the source emitted, which Flink's `CountingOutput` of the head counts.
        self.records_out.store(
            self.task.records_out(self.head_id).unwrap_or(0),
            Ordering::SeqCst,
        );
        self.task.clean_up(throwable)?;
        // The writer handed the committer the final committables under the id the coordinator
        // assigned to the final checkpoint: a checkpoint the committer still holds once the task
        // finished means the ids differed and the commit missed them.
        let held = throwable.is_none()
            && self.chained.iter().any(|id| {
                self.task
                    .chained_operator::<CommitterOperator>(*id)
                    .is_some_and(|committer| {
                        !committer
                            .borrow()
                            .collector()
                            .checkpoints_up_to(u64::MAX)
                            .is_empty()
                    })
            });
        if held {
            return Err("the final committables were not assigned to the final checkpoint".into());
        }
        Ok(())
    }
}
