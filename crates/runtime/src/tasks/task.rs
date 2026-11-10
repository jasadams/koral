// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-runtime taskmanager/Task.java and
// runtime/jobgraph/tasks/{TaskInvokable,CheckpointableTask,CoordinatedTask}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `Task`, reduced: one execution of a stream task, its state and what other threads do
//! to it.
//!
//! The thread that calls [`Task::run`] is the task thread: it creates the invokable (the stream
//! task, whose operators are not `Send`), restores it, invokes it and cleans it up, and the task's
//! execution state follows (`CREATED` to `DEPLOYING` to `INITIALIZING` to `RUNNING`, then
//! `FINISHED`, `CANCELED` or `FAILED`). Other threads ask the task to trigger a checkpoint,
//! notify a checkpoint, deliver an operator event, cancel or fail: those calls go to the
//! invokable through the remote the stream task gave when it was created, which puts a mail in
//! its mailbox.
//!
//! The task is the checkpoint coordinator's `CheckpointTask`: the coordinator triggers a
//! checkpoint on it, and it declines the checkpoint (to the checkpoint responder) when the stream
//! task cannot take it, as Flink's `Task.triggerCheckpointBarrier` does.
//!
//! How the Java maps:
//!
//! - `Task` is the task manager's class and has the network, the class loader, the file cache,
//!   the memory manager, the metrics and the distributed-cache machinery, none of which exists
//!   here. It runs on the thread of its caller; the composition root owns that thread.
//! - A panic of the invokable is a failure of the task, as an uncaught exception is in Java
//!   (it is also what a Flink `IllegalStateException` of the restore is).
//! - `TaskExecutionState` updates to the job master (`TaskManagerActions.updateTaskExecutionState`)
//!   are the caller's: [`Task::run`] returns the outcome and [`Task::execution_state`] is readable.
//! - The task's `CancelTaskException` is [`crate::tasks::CancelTaskException`], found anywhere in
//!   a failure's cause chain.

use crate::checkpoint::messages::{CheckpointResponder, DeclineCheckpoint};
use crate::checkpoint::plan::{CheckpointJobVertex, CheckpointTask};
use crate::checkpoint::restore::JobManagerTaskRestore;
use crate::checkpoint::value::{CheckpointException, CheckpointFailureReason, CheckpointMetaData};
use crate::concurrent::CompletableFuture;
use crate::coordination::{ExecutionAttemptId, JobId, OperatorEvent};
use crate::executor_notifier::Executor;
use crate::graph::OperatorIdPair;
use crate::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use crate::operators::{OperatorError, StreamOperator};
use crate::state::{CheckpointStorageAccess, TaskStateManagerImpl};
use crate::tasks::environment::{Environment, OperatorCoordinatorEventSender, TaskManagerActions};
use crate::tasks::mailbox::RejectedExecutionError;
use crate::tasks::scheduled_executor::ScheduledExecutorService;
use crate::tasks::stream_task::{CancelTaskException, StreamTask, StreamTaskHandle};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

/// Flink's `TaskInvokable`: what the task runs, on its own thread.
pub trait TaskInvokable {
    /// Flink `restore`.
    fn restore(&mut self) -> Result<(), OperatorError>;

    /// Flink `invoke`.
    fn invoke(&mut self) -> Result<(), OperatorError>;

    /// Flink `cleanUp(throwable)`.
    fn clean_up(&mut self, throwable: Option<&OperatorError>) -> Result<(), OperatorError>;
}

impl<OUT: 'static, OP: StreamOperator + 'static> TaskInvokable for StreamTask<OUT, OP> {
    fn restore(&mut self) -> Result<(), OperatorError> {
        StreamTask::restore(self)
    }

    fn invoke(&mut self) -> Result<(), OperatorError> {
        StreamTask::invoke(self)
    }

    fn clean_up(&mut self, throwable: Option<&OperatorError>) -> Result<(), OperatorError> {
        StreamTask::clean_up(self, throwable)
    }
}

/// What the task calls on its invokable from other threads: Flink's `CheckpointableTask` and
/// `CoordinatedTask` methods, and `cancel`. The invokable gives it at its creation.
pub trait TaskInvokableRemote: Send + Sync {
    /// Flink `triggerCheckpointAsync`.
    fn trigger_checkpoint_async(
        &self,
        metadata: CheckpointMetaData,
    ) -> Result<CompletableFuture<bool>, RejectedExecutionError>;

    /// Flink `notifyCheckpointCompleteAsync`.
    fn notify_checkpoint_complete_async(
        &self,
        checkpoint_id: i64,
    ) -> Result<CompletableFuture<()>, RejectedExecutionError>;

    /// Flink `notifyCheckpointAbortAsync`.
    fn notify_checkpoint_abort_async(
        &self,
        checkpoint_id: i64,
        latest_completed_checkpoint_id: i64,
    ) -> Result<CompletableFuture<()>, RejectedExecutionError>;

    /// Flink `dispatchOperatorEvent`.
    fn dispatch_operator_event(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), RejectedExecutionError>;

    /// Flink `cancel`.
    fn cancel(&self);
}

impl TaskInvokableRemote for StreamTaskHandle {
    fn trigger_checkpoint_async(
        &self,
        metadata: CheckpointMetaData,
    ) -> Result<CompletableFuture<bool>, RejectedExecutionError> {
        StreamTaskHandle::trigger_checkpoint_async(self, metadata)
    }

    fn notify_checkpoint_complete_async(
        &self,
        checkpoint_id: i64,
    ) -> Result<CompletableFuture<()>, RejectedExecutionError> {
        StreamTaskHandle::notify_checkpoint_complete_async(self, checkpoint_id)
    }

    fn notify_checkpoint_abort_async(
        &self,
        checkpoint_id: i64,
        latest_completed_checkpoint_id: i64,
    ) -> Result<CompletableFuture<()>, RejectedExecutionError> {
        StreamTaskHandle::notify_checkpoint_abort_async(
            self,
            checkpoint_id,
            latest_completed_checkpoint_id,
        )
    }

    fn dispatch_operator_event(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), RejectedExecutionError> {
        StreamTaskHandle::dispatch_operator_event(self, operator, event)
    }

    fn cancel(&self) {
        StreamTaskHandle::cancel(self);
    }
}

/// Creates the invokable on the task thread, from the task's environment, with its remote.
///
/// Flink loads and instantiates the invokable class in `Task.doRun`, on the task thread. The
/// invokable is not `Send`, so only this factory (which is) crosses threads.
pub type InvokableFactory = Box<
    dyn FnOnce(
            Environment,
        )
            -> Result<(Box<dyn TaskInvokable>, Arc<dyn TaskInvokableRemote>), OperatorError>
        + Send,
>;

/// Who a task is and where it reports: the part of Flink's `Task` constructor that is not the
/// invokable.
pub struct TaskConfiguration {
    pub job_id: JobId,
    pub execution_id: ExecutionAttemptId,
    pub vertex_id: JobVertexId,
    pub vertex_name: String,
    /// The operators of the task's chain: the operator ids of its job vertex
    /// (`ExecutionJobVertex.getOperatorIDs`).
    pub operator_ids: Vec<OperatorIdPair>,
    pub subtask_index: usize,
    pub parallelism: usize,
    pub max_parallelism: i32,
    /// Where the task's acknowledgements and declines go: the checkpoint coordinator.
    pub checkpoint_responder: Arc<dyn CheckpointResponder>,
    pub checkpoint_storage: Arc<dyn CheckpointStorageAccess>,
    pub operator_coordinator_event_sender: Arc<dyn OperatorCoordinatorEventSender>,
    pub task_manager_actions: Arc<dyn TaskManagerActions>,
    pub timer_executor: Arc<dyn ScheduledExecutorService>,
    pub async_operations_executor: Arc<dyn Executor>,
    pub max_concurrent_checkpoints: usize,
    pub enable_checkpoints_after_tasks_finish: bool,
}

/// How a task ended.
pub enum TaskOutcome {
    /// The invokable returned: the task finished.
    Finished,
    /// The task was cancelled.
    Canceled,
    /// The task failed with this cause.
    Failed(OperatorError),
}

impl fmt::Debug for TaskOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Finished => formatter.write_str("Finished"),
            Self::Canceled => formatter.write_str("Canceled"),
            Self::Failed(error) => write!(formatter, "Failed({error})"),
        }
    }
}

struct Shared {
    state: ExecutionState,
    failure_cause: Option<OperatorError>,
    restore: Option<JobManagerTaskRestore>,
}

/// Flink's `TaskNotRunningException`: an event came for a task that does not run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TaskNotRunning(pub ExecutionState);

impl fmt::Display for TaskNotRunning {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Task is not running, but in state {}", self.0)
    }
}

impl std::error::Error for TaskNotRunning {}

/// Flink's `Task`.
pub struct Task {
    me: Weak<Task>,
    configuration: TaskConfiguration,
    task_name_with_subtasks: String,
    shared: Mutex<Shared>,
    invokable_factory: Mutex<Option<InvokableFactory>>,
    remote: Mutex<Option<Arc<dyn TaskInvokableRemote>>>,
    invokable_has_been_canceled: AtomicBool,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether `error` or a cause of it is a [`CancelTaskException`]: Flink
/// `ExceptionUtils.findThrowable(t, CancelTaskException.class)`.
fn is_cancel(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(error) = current {
        if error.downcast_ref::<CancelTaskException>().is_some() {
            return true;
        }
        current = error.source();
    }
    false
}

#[derive(Debug)]
struct TaskPanic(String);

impl fmt::Display for TaskPanic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "the task panicked: {}", self.0)
    }
}

impl std::error::Error for TaskPanic {}

fn panic_to_error(payload: Box<dyn std::any::Any + Send>) -> OperatorError {
    let message = if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "a panic with no message".to_owned()
    };
    Box::new(TaskPanic(message))
}

/// Runs `action`, a panic of which is its failure.
fn catching<R>(action: impl FnOnce() -> Result<R, OperatorError>) -> Result<R, OperatorError> {
    match catch_unwind(AssertUnwindSafe(action)) {
        Ok(result) => result,
        Err(payload) => Err(panic_to_error(payload)),
    }
}

impl Task {
    pub fn new(configuration: TaskConfiguration, invokable_factory: InvokableFactory) -> Arc<Self> {
        let task_name_with_subtasks = format!(
            "{} ({}/{})#{}",
            configuration.vertex_name,
            configuration.subtask_index + 1,
            configuration.parallelism,
            configuration.execution_id.attempt_number()
        );
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            configuration,
            task_name_with_subtasks,
            shared: Mutex::new(Shared {
                state: ExecutionState::Created,
                failure_cause: None,
                restore: None,
            }),
            invokable_factory: Mutex::new(Some(invokable_factory)),
            remote: Mutex::new(None),
            invokable_has_been_canceled: AtomicBool::new(false),
        })
    }

    fn arc(&self) -> Arc<Task> {
        self.me
            .upgrade()
            .expect("a task is created behind an Arc and outlives the calls on it")
    }

    /// Flink `getTaskNameWithSubtask`.
    pub fn name(&self) -> &str {
        &self.task_name_with_subtasks
    }

    /// Flink `getExecutionState`.
    pub fn execution_state(&self) -> ExecutionState {
        lock(&self.shared).state
    }

    /// The failure that failed the task (taken: once), if it failed.
    pub fn take_failure_cause(&self) -> Option<OperatorError> {
        lock(&self.shared).failure_cause.take()
    }

    /// Flink `transitionState(current, new, cause)`: atomically, and only from `current`.
    fn transition_state(
        &self,
        current: ExecutionState,
        new: ExecutionState,
        cause: Option<OperatorError>,
    ) -> bool {
        let mut shared = lock(&self.shared);
        if shared.state == current {
            shared.state = new;
            if let Some(cause) = cause
                && shared.failure_cause.is_none()
            {
                shared.failure_cause = Some(cause);
            }
            true
        } else {
            false
        }
    }

    fn is_canceled_or_failed(&self) -> bool {
        matches!(
            self.execution_state(),
            ExecutionState::Canceling | ExecutionState::Canceled | ExecutionState::Failed
        )
    }

    /// Flink `cancelInvokable`: once.
    fn cancel_invokable(&self) {
        if !self
            .invokable_has_been_canceled
            .swap(true, Ordering::SeqCst)
            && let Some(remote) = lock(&self.remote).clone()
        {
            remote.cancel();
        }
    }

    /// Flink `run`/`doRun`: runs the task on the calling thread, which is the task thread, until
    /// it ends, and returns how it ended.
    pub fn run(&self) -> TaskOutcome {
        // The task may have been cancelled or failed before it started.
        loop {
            match self.execution_state() {
                ExecutionState::Created => {
                    if self.transition_state(
                        ExecutionState::Created,
                        ExecutionState::Deploying,
                        None,
                    ) {
                        break;
                    }
                }
                ExecutionState::Failed => {
                    return TaskOutcome::Failed(
                        self.take_failure_cause()
                            .unwrap_or_else(|| "the task failed before it started".into()),
                    );
                }
                ExecutionState::Canceling => {
                    if self.transition_state(
                        ExecutionState::Canceling,
                        ExecutionState::Canceled,
                        None,
                    ) {
                        return TaskOutcome::Canceled;
                    }
                }
                other => panic!(
                    "Invalid state for beginning of operation of task {}: {other}",
                    self.name()
                ),
            }
        }

        let mut invokable: Option<Box<dyn TaskInvokable>> = None;
        match self.run_invokable(&mut invokable) {
            Ok(()) => {
                if self.transition_state(ExecutionState::Running, ExecutionState::Finished, None) {
                    TaskOutcome::Finished
                } else {
                    // Cancelled or failed while it finished.
                    self.outcome_of_a_task_that_is_not_running()
                }
            }
            Err(error) => {
                let outcome = self.transition_state_on_failure(error);
                // Flink's post-failure registry: the invokable is cancelled, then cleaned up.
                self.cancel_invokable();
                if let Some(mut invokable) = invokable {
                    let cause: OperatorError = match &outcome {
                        TaskOutcome::Failed(error) => error.to_string().into(),
                        _ => Box::new(CancelTaskException),
                    };
                    let _ = catching(|| invokable.clean_up(Some(&cause)));
                }
                outcome
            }
        }
    }

    fn outcome_of_a_task_that_is_not_running(&self) -> TaskOutcome {
        match self.execution_state() {
            ExecutionState::Failed => TaskOutcome::Failed(
                self.take_failure_cause()
                    .unwrap_or_else(|| "the task failed".into()),
            ),
            _ => {
                let _ = self.transition_state(
                    ExecutionState::Canceling,
                    ExecutionState::Canceled,
                    None,
                );
                TaskOutcome::Canceled
            }
        }
    }

    /// Flink `transitionStateOnFailure`: the failure of the invokable decides the state, unless
    /// the task was failed or cancelled from outside first.
    fn transition_state_on_failure(&self, error: OperatorError) -> TaskOutcome {
        let cancelled = is_cancel(error.as_ref());
        let mut error = Some(error);
        loop {
            let current = self.execution_state();
            match current {
                ExecutionState::Running
                | ExecutionState::Initializing
                | ExecutionState::Deploying => {
                    if cancelled {
                        if self.transition_state(current, ExecutionState::Canceled, None) {
                            return TaskOutcome::Canceled;
                        }
                    } else if self.transition_state(current, ExecutionState::Failed, error.take()) {
                        return TaskOutcome::Failed(
                            self.take_failure_cause()
                                .expect("the transition recorded the failure"),
                        );
                    }
                }
                ExecutionState::Canceling => {
                    if self.transition_state(current, ExecutionState::Canceled, None) {
                        return TaskOutcome::Canceled;
                    }
                }
                // Failed from outside first: that failure is the task's.
                ExecutionState::Failed => {
                    return TaskOutcome::Failed(
                        self.take_failure_cause()
                            .or(error)
                            .unwrap_or_else(|| "the task failed".into()),
                    );
                }
                ExecutionState::Canceled | ExecutionState::Finished => {
                    return TaskOutcome::Canceled;
                }
                other => {
                    // Flink logs an unexpected state and fails the task.
                    if self.transition_state(other, ExecutionState::Failed, error.take()) {
                        return TaskOutcome::Failed(
                            self.take_failure_cause()
                                .expect("the transition recorded the failure"),
                        );
                    }
                }
            }
        }
    }

    /// Creates the invokable, restores it, invokes it and cleans it up, on this thread. A failed
    /// invokable is left in `invokable`, which the caller cleans up after it recorded the failure.
    fn run_invokable(
        &self,
        invokable: &mut Option<Box<dyn TaskInvokable>>,
    ) -> Result<(), OperatorError> {
        if self.is_canceled_or_failed() {
            return Err(Box::new(CancelTaskException));
        }
        let restore = lock(&self.shared).restore.clone();
        let failing_task = self.arc();
        let environment = Environment {
            job_id: self.configuration.job_id,
            execution_id: self.configuration.execution_id,
            task_name_with_subtasks: self.task_name_with_subtasks.clone(),
            subtask_index: self.configuration.subtask_index,
            parallelism: self.configuration.parallelism,
            max_parallelism: self.configuration.max_parallelism,
            task_state_manager: Arc::new(TaskStateManagerImpl::new(
                self.configuration.job_id,
                self.configuration.execution_id,
                Arc::clone(&self.configuration.checkpoint_responder),
                restore,
            )),
            checkpoint_storage: Arc::clone(&self.configuration.checkpoint_storage),
            operator_coordinator_event_sender: Arc::clone(
                &self.configuration.operator_coordinator_event_sender,
            ),
            task_manager_actions: Arc::clone(&self.configuration.task_manager_actions),
            timer_executor: Arc::clone(&self.configuration.timer_executor),
            async_operations_executor: Arc::clone(&self.configuration.async_operations_executor),
            max_concurrent_checkpoints: self.configuration.max_concurrent_checkpoints,
            enable_checkpoints_after_tasks_finish: self
                .configuration
                .enable_checkpoints_after_tasks_finish,
            task_failure: Arc::new(move |cause| failing_task.fail_externally(cause)),
        };

        let factory = lock(&self.invokable_factory)
            .take()
            .ok_or("the task was already run")?;
        let (created, remote) = catching(|| factory(environment))?;
        *lock(&self.remote) = Some(remote);
        let created = invokable.insert(created);

        self.restore_and_invoke(&mut **created)?;
        // Flink: `finalInvokable.cleanUp(null)`; its failure is the task's, and the invokable
        // is not cleaned up again with it.
        let mut finished = invokable.take().expect("the invokable was just created");
        catching(|| finished.clean_up(None))?;
        if self.is_canceled_or_failed() {
            return Err(Box::new(CancelTaskException));
        }
        Ok(())
    }

    /// Flink `restoreAndInvoke`.
    fn restore_and_invoke(&self, invokable: &mut dyn TaskInvokable) -> Result<(), OperatorError> {
        if !self.transition_state(
            ExecutionState::Deploying,
            ExecutionState::Initializing,
            None,
        ) {
            return Err(Box::new(CancelTaskException));
        }
        catching(|| invokable.restore())?;
        if !self.transition_state(ExecutionState::Initializing, ExecutionState::Running, None) {
            return Err(Box::new(CancelTaskException));
        }
        catching(|| invokable.invoke())
    }

    /// Flink `cancelExecution`.
    pub fn cancel_execution(&self) {
        self.cancel_or_fail_and_cancel_invokable(ExecutionState::Canceling, None);
    }

    /// Flink `failExternally`: fails the task from any thread; its invokable is cancelled.
    pub fn fail_externally(&self, cause: OperatorError) {
        self.cancel_or_fail_and_cancel_invokable(ExecutionState::Failed, Some(cause));
    }

    /// Flink `cancelOrFailAndCancelInvokable`.
    fn cancel_or_fail_and_cancel_invokable(
        &self,
        target: ExecutionState,
        cause: Option<OperatorError>,
    ) {
        let mut cause = cause;
        loop {
            let current = self.execution_state();
            match current {
                ExecutionState::Created
                | ExecutionState::Scheduled
                | ExecutionState::Deploying
                | ExecutionState::Running
                | ExecutionState::Initializing => {
                    if self.transition_state(current, target, cause.take()) {
                        self.cancel_invokable();
                        return;
                    }
                }
                // Already ending: nothing to cancel.
                _ => return,
            }
        }
    }

    /// The id of the checkpoint the coordinator restored for this task, if it did.
    pub fn initial_state_checkpoint_id(&self) -> Option<i64> {
        lock(&self.shared)
            .restore
            .as_ref()
            .map(JobManagerTaskRestore::checkpoint_id)
    }

    /// The state the coordinator restored for this task (`Execution.setInitialState`): the task
    /// restores it when it runs.
    pub fn set_initial_state(&self, restore: JobManagerTaskRestore) {
        lock(&self.shared).restore = Some(restore);
    }

    fn remote(&self) -> Option<Arc<dyn TaskInvokableRemote>> {
        lock(&self.remote).clone()
    }

    /// Flink `declineCheckpoint`: the task did not take the checkpoint.
    fn decline_checkpoint(
        &self,
        checkpoint_id: i64,
        reason: CheckpointFailureReason,
        cause: Option<String>,
    ) {
        let message = match cause {
            Some(cause) => format!(
                "Task name with subtask : {}. Cause: {cause}",
                self.task_name_with_subtasks
            ),
            None => format!("Task name with subtask : {}", self.task_name_with_subtasks),
        };
        self.configuration
            .checkpoint_responder
            .decline_checkpoint(DeclineCheckpoint::new(
                self.configuration.job_id,
                checkpoint_id,
                self.configuration.execution_id,
                CheckpointException::new_with_message(message, reason),
            ));
    }

    /// Flink `triggerCheckpointBarrier`: the checkpoint coordinator's trigger. A task that is not
    /// running, whose mailbox is closed, or whose stream task did not take the checkpoint
    /// declines it; a failure to take it fails the task (in its mailbox).
    pub fn trigger_checkpoint_barrier(&self, checkpoint_id: i64, checkpoint_timestamp: i64) {
        let metadata = CheckpointMetaData::new(checkpoint_id, checkpoint_timestamp);
        let remote = self.remote();
        let remote = match remote {
            Some(remote) if self.execution_state() == ExecutionState::Running => remote,
            _ => {
                // Send back a message that the task did not do the checkpoint.
                self.decline_checkpoint(
                    checkpoint_id,
                    CheckpointFailureReason::CheckpointDeclinedTaskNotReady,
                    None,
                );
                return;
            }
        };
        match remote.trigger_checkpoint_async(metadata) {
            Ok(future) => {
                let task = self.arc();
                future.when_complete(Box::new(move |result| match result {
                    Ok(true) => {}
                    Ok(false) => task.decline_checkpoint(
                        checkpoint_id,
                        CheckpointFailureReason::TaskFailure,
                        None,
                    ),
                    Err(error) => task.decline_checkpoint(
                        checkpoint_id,
                        CheckpointFailureReason::TaskFailure,
                        Some(error.to_string()),
                    ),
                }));
            }
            Err(_rejected) => {
                // The mailbox is closed: the task is shutting down.
                self.decline_checkpoint(
                    checkpoint_id,
                    CheckpointFailureReason::CheckpointDeclinedTaskClosing,
                    None,
                );
            }
        }
    }

    /// Flink `notifyCheckpointComplete`.
    pub fn notify_checkpoint_complete(&self, checkpoint_id: i64) {
        if self.execution_state() == ExecutionState::Running
            && let Some(remote) = self.remote()
        {
            self.notify(remote.notify_checkpoint_complete_async(checkpoint_id));
        }
    }

    /// Notifies the completion of `checkpoint_id` and waits until the task's mailbox ran the
    /// notification, so that the operators have committed. A notification of a checkpoint the
    /// task already was notified of is skipped by the task, and the wait ends when it was.
    pub fn notify_checkpoint_complete_and_wait(
        &self,
        checkpoint_id: i64,
        timeout: std::time::Duration,
    ) -> Result<(), String> {
        let remote = self
            .remote()
            .ok_or_else(|| "the task has no invokable".to_owned())?;
        remote
            .notify_checkpoint_complete_async(checkpoint_id)
            .map_err(|error| error.to_string())?
            .get_timeout(timeout)
            .map_err(|error| error.to_string())
    }

    /// Flink `notifyCheckpointAborted`.
    pub fn notify_checkpoint_aborted(&self, checkpoint_id: i64, latest_completed: i64) {
        if self.execution_state() == ExecutionState::Running
            && let Some(remote) = self.remote()
        {
            self.notify(remote.notify_checkpoint_abort_async(checkpoint_id, latest_completed));
        }
    }

    /// Flink `notifyCheckpoint`: a notification that cannot be delivered because the mailbox is
    /// closed is dropped (the task is shutting down); one that fails has already failed the
    /// task in its mailbox, and the task reports it.
    fn notify(&self, sent: Result<CompletableFuture<()>, RejectedExecutionError>) {
        if let Ok(future) = sent {
            let task = self.arc();
            future.when_complete(Box::new(move |result| {
                if let Err(error) = result {
                    task.fail_externally(Box::new(CheckpointNotificationFailed(error.to_string())));
                }
            }));
        }
    }

    /// Flink `deliverOperatorEvent`: an event of a coordinator, to its operator. Fails when the
    /// task is not running.
    pub fn deliver_operator_event(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), TaskNotRunning> {
        let state = self.execution_state();
        match self.remote() {
            Some(remote)
                if matches!(
                    state,
                    ExecutionState::Running | ExecutionState::Initializing
                ) =>
            {
                // A rejected event (the mailbox is closed) is ignored: the task is shutting down.
                let _ = remote.dispatch_operator_event(operator, event);
                Ok(())
            }
            _ => Err(TaskNotRunning(state)),
        }
    }

    /// This task as the checkpoint coordinator's vertex: a vertex of one subtask.
    pub fn vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(TaskVertex { task: self.arc() })
    }
}

impl fmt::Display for Task {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.task_name_with_subtasks)
    }
}

/// A notification of a checkpoint failed in the task's mailbox.
#[derive(Debug)]
struct CheckpointNotificationFailed(String);

impl fmt::Display for CheckpointNotificationFailed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "Error while notifying about a checkpoint: {}",
            self.0
        )
    }
}

impl std::error::Error for CheckpointNotificationFailed {}

/// The task's job vertex, for the checkpoint coordinator: Flink's `ExecutionJobVertex` of a
/// vertex with one subtask.
struct TaskVertex {
    task: Arc<Task>,
}

impl CheckpointJobVertex for TaskVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.task.configuration.vertex_id
    }

    fn name(&self) -> &str {
        &self.task.configuration.vertex_name
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        self.task.configuration.operator_ids.clone()
    }

    /// A vertex with no inputs: the task of a source chain.
    fn is_input_vertex(&self) -> bool {
        true
    }

    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
        vec![Arc::clone(&self.task) as Arc<dyn CheckpointTask>]
    }
}

impl CheckpointTask for Task {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.configuration.execution_id
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        self.vertex()
    }

    fn parallel_subtask_index(&self) -> usize {
        self.configuration.subtask_index
    }

    fn total_number_of_parallel_subtasks(&self) -> usize {
        self.configuration.parallelism
    }

    fn max_parallelism(&self) -> i32 {
        self.configuration.max_parallelism
    }

    fn state(&self) -> ExecutionState {
        self.execution_state()
    }

    /// Flink `Execution.triggerCheckpoint`: the request is accepted as soon as it is made.
    fn trigger_checkpoint(&self, checkpoint_id: i64, timestamp: i64) -> CompletableFuture<()> {
        self.trigger_checkpoint_barrier(checkpoint_id, timestamp);
        CompletableFuture::completed(())
    }

    fn notify_checkpoint_complete(
        &self,
        checkpoint_id: i64,
        _timestamp: i64,
        _last_subsumed_checkpoint_id: i64,
    ) {
        Task::notify_checkpoint_complete(self, checkpoint_id);
    }

    fn set_initial_state(&self, restore: JobManagerTaskRestore) {
        Task::set_initial_state(self, restore);
    }
}
