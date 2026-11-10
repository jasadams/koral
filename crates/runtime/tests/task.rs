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
// Modified for Koral from flink-runtime taskmanager/TaskTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Tests of the reduced `Task`: its execution state machine, outcomes, the declines of a
//! checkpoint trigger that cannot be taken, and the vertex adapter. The invokable is a script,
//! so these tests are about the `Task` alone; the stream task is in `tests/stream_task.rs`.
//!
//! Mapping from `TaskTest`: `testRegularExecution` -> `a_task_that_returns_finishes`;
//! `testCancelRightAway` -> `a_task_cancelled_before_it_runs_is_cancelled`;
//! `testFailExternallyRightAway` -> `a_task_failed_before_it_runs_fails_with_that_cause`;
//! `testFailingInvoke`/`testFailExternallyDuringInvoke` -> the failing and external-failure tests;
//! `testCancelDuringInvoke` -> `cancelling_a_running_task_cancels_its_invokable`.

use koral_runtime::checkpoint::messages::{
    AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint,
};
use koral_runtime::checkpoint::{CheckpointException, CheckpointFailureReason, CheckpointMetaData};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{ExecutionAttemptId, JobId, OperatorEvent};
use koral_runtime::executor_notifier::Executor;
use koral_runtime::graph::OperatorIdPair;
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::operators::OperatorError;
use koral_runtime::state::{CheckpointStorage, JobManagerCheckpointStorage};
use koral_runtime::tasks::mailbox::RejectedExecutionError;
use koral_runtime::tasks::{
    CancelTaskException, InvokableFactory, OperatorCoordinatorEventSender, Task, TaskConfiguration,
    TaskInvokable, TaskInvokableRemote, TaskManagerActions, TaskOutcome,
};
use koral_runtime::test_utils::ManualScheduledExecutor;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Default)]
struct Declines(Mutex<Vec<(i64, CheckpointFailureReason)>>);

struct Responder(Arc<Declines>);

impl CheckpointResponder for Responder {
    fn acknowledge_checkpoint(
        &self,
        _: AcknowledgeCheckpoint,
    ) -> Result<bool, CheckpointException> {
        Ok(true)
    }

    fn decline_checkpoint(&self, message: DeclineCheckpoint) {
        self.0.0.lock().unwrap().push((
            message.checkpoint_id(),
            message.checkpoint_exception().checkpoint_failure_reason(),
        ));
    }
}

struct NoEvents;
impl OperatorCoordinatorEventSender for NoEvents {
    fn send_operator_event_to_coordinator(&self, _: OperatorId, _: Box<dyn OperatorEvent>) {}
}

struct NoActions;
impl TaskManagerActions for NoActions {
    fn notify_end_of_data(&self, _: ExecutionAttemptId) {}
}

struct Inline;
impl Executor for Inline {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        task();
    }
}

/// What the scripted invokable does in `invoke`.
enum Script {
    Return,
    Fail(&'static str),
    Panic,
    /// Waits until cancelled, then returns the cancellation.
    WaitForCancel,
}

#[derive(Default)]
struct Observed {
    restored: AtomicBool,
    cancelled: AtomicBool,
    cleaned_up_with: Mutex<Option<Option<String>>>,
    triggers: AtomicUsize,
    events: AtomicUsize,
}

struct Invokable {
    script: Script,
    observed: Arc<Observed>,
    started: mpsc::Sender<()>,
}

impl TaskInvokable for Invokable {
    fn restore(&mut self) -> Result<(), OperatorError> {
        self.observed.restored.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn invoke(&mut self) -> Result<(), OperatorError> {
        let _ = self.started.send(());
        match self.script {
            Script::Return => Ok(()),
            Script::Fail(message) => Err(message.into()),
            Script::Panic => panic!("the invokable panicked"),
            Script::WaitForCancel => {
                while !self.observed.cancelled.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(1));
                }
                Ok(())
            }
        }
    }

    fn clean_up(&mut self, throwable: Option<&OperatorError>) -> Result<(), OperatorError> {
        *self.observed.cleaned_up_with.lock().unwrap() = Some(throwable.map(ToString::to_string));
        Ok(())
    }
}

struct Remote {
    observed: Arc<Observed>,
    trigger_result: Mutex<Option<Result<bool, &'static str>>>,
    reject: bool,
}

impl TaskInvokableRemote for Remote {
    fn trigger_checkpoint_async(
        &self,
        _: CheckpointMetaData,
    ) -> Result<CompletableFuture<bool>, RejectedExecutionError> {
        self.observed.triggers.fetch_add(1, Ordering::SeqCst);
        if self.reject {
            return Err(rejected());
        }
        let future = CompletableFuture::new();
        match self.trigger_result.lock().unwrap().take() {
            Some(Ok(value)) => future.complete(value),
            Some(Err(message)) => future.complete_exceptionally(message),
            None => future.complete(true),
        }
        Ok(future)
    }

    fn notify_checkpoint_complete_async(
        &self,
        _: i64,
    ) -> Result<CompletableFuture<()>, RejectedExecutionError> {
        Ok(CompletableFuture::completed(()))
    }

    fn notify_checkpoint_abort_async(
        &self,
        _: i64,
        _: i64,
    ) -> Result<CompletableFuture<()>, RejectedExecutionError> {
        Ok(CompletableFuture::completed(()))
    }

    fn dispatch_operator_event(
        &self,
        _: OperatorId,
        _: Box<dyn OperatorEvent>,
    ) -> Result<(), RejectedExecutionError> {
        self.observed.events.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn cancel(&self) {
        self.observed.cancelled.store(true, Ordering::SeqCst);
    }
}

/// A rejection is what a closed mailbox returns: made by closing a real one.
fn rejected() -> RejectedExecutionError {
    use koral_runtime::tasks::mailbox::{MailboxExecutor, MailboxProcessor};
    let processor = MailboxProcessor::<()>::for_current_thread();
    let executor: MailboxExecutor<()> = processor.get_main_mailbox_executor();
    processor.close();
    executor
        .execute_default(Box::new(|_| Ok(())), "rejected")
        .unwrap_err()
}

struct Fixture {
    task: Arc<Task>,
    observed: Arc<Observed>,
    declines: Arc<Declines>,
    started: mpsc::Receiver<()>,
}

fn fixture(
    script: Script,
    trigger_result: Option<Result<bool, &'static str>>,
    reject: bool,
) -> Fixture {
    let declines = Arc::new(Declines::default());
    let observed = Arc::new(Observed::default());
    let (started_sender, started) = mpsc::channel();
    let job = JobId::new(1);
    let configuration = TaskConfiguration {
        job_id: job,
        execution_id: ExecutionAttemptId::new(0, 0),
        vertex_id: JobVertexId::from_parts(1, 2),
        vertex_name: "source".to_owned(),
        operator_ids: vec![
            OperatorIdPair::generated_id_only(OperatorId::new(1)),
            OperatorIdPair::generated_id_only(OperatorId::new(2)),
        ],
        subtask_index: 0,
        parallelism: 1,
        max_parallelism: 128,
        checkpoint_responder: Arc::new(Responder(Arc::clone(&declines))),
        checkpoint_storage: JobManagerCheckpointStorage::new()
            .create_checkpoint_storage(job)
            .unwrap(),
        operator_coordinator_event_sender: Arc::new(NoEvents),
        task_manager_actions: Arc::new(NoActions),
        timer_executor: ManualScheduledExecutor::new(),
        async_operations_executor: Arc::new(Inline),
        max_concurrent_checkpoints: 1,
        enable_checkpoints_after_tasks_finish: false,
    };
    let for_factory = Arc::clone(&observed);
    let remote = Arc::new(Remote {
        observed: Arc::clone(&observed),
        trigger_result: Mutex::new(trigger_result),
        reject,
    });
    let factory: InvokableFactory = Box::new(move |_environment| {
        let invokable: Box<dyn TaskInvokable> = Box::new(Invokable {
            script,
            observed: for_factory,
            started: started_sender,
        });
        Ok((invokable, remote as Arc<dyn TaskInvokableRemote>))
    });
    Fixture {
        task: Task::new(configuration, factory),
        observed,
        declines,
        started,
    }
}

#[test]
fn a_task_that_returns_finishes() {
    let fixture = fixture(Script::Return, None, false);
    assert_eq!(fixture.task.execution_state(), ExecutionState::Created);
    assert!(matches!(fixture.task.run(), TaskOutcome::Finished));
    assert_eq!(fixture.task.execution_state(), ExecutionState::Finished);
    assert!(fixture.observed.restored.load(Ordering::SeqCst));
    // A task that finished is cleaned up without a cause.
    assert_eq!(
        *fixture.observed.cleaned_up_with.lock().unwrap(),
        Some(None)
    );
    assert_eq!(fixture.task.name(), "source (1/1)#0");
}

#[test]
fn a_task_cancelled_before_it_runs_is_cancelled() {
    let fixture = fixture(Script::Return, None, false);
    fixture.task.cancel_execution();
    assert!(matches!(fixture.task.run(), TaskOutcome::Canceled));
    assert_eq!(fixture.task.execution_state(), ExecutionState::Canceled);
    assert!(!fixture.observed.restored.load(Ordering::SeqCst));
}

#[test]
fn a_task_failed_before_it_runs_fails_with_that_cause() {
    let fixture = fixture(Script::Return, None, false);
    fixture.task.fail_externally("outside".into());
    match fixture.task.run() {
        TaskOutcome::Failed(error) => assert_eq!(error.to_string(), "outside"),
        other => panic!("{other:?}"),
    }
    assert_eq!(fixture.task.execution_state(), ExecutionState::Failed);
}

#[test]
fn a_failing_invoke_fails_the_task_with_its_cause_and_cleans_up_with_it() {
    let fixture = fixture(Script::Fail("invoke failed"), None, false);
    match fixture.task.run() {
        TaskOutcome::Failed(error) => assert_eq!(error.to_string(), "invoke failed"),
        other => panic!("{other:?}"),
    }
    assert_eq!(fixture.task.execution_state(), ExecutionState::Failed);
    assert!(fixture.observed.cancelled.load(Ordering::SeqCst));
    assert_eq!(
        *fixture.observed.cleaned_up_with.lock().unwrap(),
        Some(Some("invoke failed".to_owned()))
    );
}

#[test]
fn a_panic_of_the_invokable_is_a_failure_of_the_task() {
    let fixture = fixture(Script::Panic, None, false);
    match fixture.task.run() {
        TaskOutcome::Failed(error) => assert!(error.to_string().contains("the invokable panicked")),
        other => panic!("{other:?}"),
    }
    assert_eq!(fixture.task.execution_state(), ExecutionState::Failed);
}

#[test]
fn a_cancellation_raised_by_the_invokable_is_not_a_failure() {
    struct Cancelling;
    impl TaskInvokable for Cancelling {
        fn restore(&mut self) -> Result<(), OperatorError> {
            Ok(())
        }

        fn invoke(&mut self) -> Result<(), OperatorError> {
            Err(Box::new(CancelTaskException))
        }

        fn clean_up(&mut self, _: Option<&OperatorError>) -> Result<(), OperatorError> {
            Ok(())
        }
    }
    let base = fixture(Script::Return, None, false);
    let configuration_task = base.task;
    let _ = configuration_task;
    // Build a task whose invokable cancels itself.
    let observed = Arc::new(Observed::default());
    let remote = Arc::new(Remote {
        observed: Arc::clone(&observed),
        trigger_result: Mutex::new(None),
        reject: false,
    });
    let job = JobId::new(1);
    let task = Task::new(
        TaskConfiguration {
            job_id: job,
            execution_id: ExecutionAttemptId::new(0, 0),
            vertex_id: JobVertexId::from_parts(1, 2),
            vertex_name: "source".to_owned(),
            operator_ids: vec![],
            subtask_index: 0,
            parallelism: 1,
            max_parallelism: 128,
            checkpoint_responder: Arc::new(Responder(Arc::new(Declines::default()))),
            checkpoint_storage: JobManagerCheckpointStorage::new()
                .create_checkpoint_storage(job)
                .unwrap(),
            operator_coordinator_event_sender: Arc::new(NoEvents),
            task_manager_actions: Arc::new(NoActions),
            timer_executor: ManualScheduledExecutor::new(),
            async_operations_executor: Arc::new(Inline),
            max_concurrent_checkpoints: 1,
            enable_checkpoints_after_tasks_finish: false,
        },
        Box::new(move |_| {
            Ok((
                Box::new(Cancelling) as Box<dyn TaskInvokable>,
                remote as Arc<dyn TaskInvokableRemote>,
            ))
        }),
    );
    assert!(matches!(task.run(), TaskOutcome::Canceled));
    assert_eq!(task.execution_state(), ExecutionState::Canceled);
}

#[test]
fn cancelling_a_running_task_cancels_its_invokable() {
    let fixture = fixture(Script::WaitForCancel, None, false);
    let task = Arc::clone(&fixture.task);
    let runner = thread::spawn(move || task.run());
    fixture.started.recv().unwrap();
    assert_eq!(fixture.task.execution_state(), ExecutionState::Running);
    fixture.task.cancel_execution();
    assert!(fixture.observed.cancelled.load(Ordering::SeqCst));
    assert!(matches!(runner.join().unwrap(), TaskOutcome::Canceled));
    assert_eq!(fixture.task.execution_state(), ExecutionState::Canceled);
}

#[test]
fn failing_a_running_task_externally_fails_it_with_that_cause() {
    let fixture = fixture(Script::WaitForCancel, None, false);
    let task = Arc::clone(&fixture.task);
    let runner = thread::spawn(move || task.run());
    fixture.started.recv().unwrap();
    fixture.task.fail_externally("from outside".into());
    match runner.join().unwrap() {
        TaskOutcome::Failed(error) => assert_eq!(error.to_string(), "from outside"),
        other => panic!("{other:?}"),
    }
    assert_eq!(fixture.task.execution_state(), ExecutionState::Failed);
}

// ---- Checkpoint triggers ----

#[test]
fn a_trigger_on_a_task_that_is_not_running_is_declined_as_not_ready() {
    let fixture = fixture(Script::Return, None, false);
    fixture.task.trigger_checkpoint_barrier(5, 50);
    assert_eq!(
        *fixture.declines.0.lock().unwrap(),
        [(5, CheckpointFailureReason::CheckpointDeclinedTaskNotReady)]
    );
    assert_eq!(fixture.observed.triggers.load(Ordering::SeqCst), 0);
}

/// Runs the task on another thread until it is running, and returns what is needed to stop it.
fn running(fixture: &Fixture) -> thread::JoinHandle<TaskOutcome> {
    let task = Arc::clone(&fixture.task);
    let runner = thread::spawn(move || task.run());
    fixture.started.recv().unwrap();
    runner
}

#[test]
fn a_trigger_the_stream_task_did_not_take_is_declined_as_a_task_failure() {
    let fixture = fixture(Script::WaitForCancel, Some(Ok(false)), false);
    let runner = running(&fixture);
    fixture.task.trigger_checkpoint_barrier(6, 60);
    assert_eq!(
        *fixture.declines.0.lock().unwrap(),
        [(6, CheckpointFailureReason::TaskFailure)]
    );
    fixture.task.cancel_execution();
    runner.join().unwrap();
}

#[test]
fn a_trigger_that_failed_is_declined_with_the_failure_and_a_taken_one_is_not() {
    let fixture = fixture(Script::WaitForCancel, Some(Err("snapshot failed")), false);
    let runner = running(&fixture);
    fixture.task.trigger_checkpoint_barrier(7, 70);
    // The next trigger is taken: no decline.
    fixture.task.trigger_checkpoint_barrier(8, 80);
    assert_eq!(
        *fixture.declines.0.lock().unwrap(),
        [(7, CheckpointFailureReason::TaskFailure)]
    );
    fixture.task.cancel_execution();
    runner.join().unwrap();
}

#[test]
fn a_trigger_on_a_closed_mailbox_is_declined_as_closing() {
    let fixture = fixture(Script::WaitForCancel, None, true);
    let runner = running(&fixture);
    fixture.task.trigger_checkpoint_barrier(9, 90);
    assert_eq!(
        *fixture.declines.0.lock().unwrap(),
        [(9, CheckpointFailureReason::CheckpointDeclinedTaskClosing)]
    );
    fixture.task.cancel_execution();
    runner.join().unwrap();
}

// ---- Operator events ----

#[test]
fn an_operator_event_reaches_a_running_task_and_not_a_task_that_is_not() {
    let fixture = fixture(Script::WaitForCancel, None, false);
    assert!(
        fixture
            .task
            .deliver_operator_event(OperatorId::new(1), Box::new(()))
            .is_err()
    );
    let runner = running(&fixture);
    fixture
        .task
        .deliver_operator_event(OperatorId::new(1), Box::new(()))
        .unwrap();
    assert_eq!(fixture.observed.events.load(Ordering::SeqCst), 1);
    fixture.task.cancel_execution();
    runner.join().unwrap();
    let error = fixture
        .task
        .deliver_operator_event(OperatorId::new(1), Box::new(()))
        .unwrap_err();
    assert!(error.to_string().starts_with("Task is not running"));
}

// ---- The adapters of the checkpoint coordinator ----

#[test]
fn the_task_is_a_checkpoint_task_with_one_vertex_of_its_operators() {
    let fixture = fixture(Script::Return, None, false);
    let vertex = fixture.task.vertex();
    assert_eq!(vertex.name(), "source");
    assert_eq!(
        vertex.operator_ids(),
        [
            OperatorIdPair::generated_id_only(OperatorId::new(1)),
            OperatorIdPair::generated_id_only(OperatorId::new(2))
        ]
    );
    assert!(vertex.is_input_vertex());
    let tasks = vertex.task_vertices();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].attempt_id(), ExecutionAttemptId::new(0, 0));
    assert_eq!(tasks[0].parallel_subtask_index(), 0);
    assert_eq!(tasks[0].total_number_of_parallel_subtasks(), 1);
    assert_eq!(tasks[0].max_parallelism(), 128);
    assert_eq!(tasks[0].state(), ExecutionState::Created);
    // The coordinator's trigger goes through the task: declined while it is not running.
    assert!(tasks[0].trigger_checkpoint(3, 30).is_done());
    assert_eq!(
        *fixture.declines.0.lock().unwrap(),
        [(3, CheckpointFailureReason::CheckpointDeclinedTaskNotReady)]
    );
}
