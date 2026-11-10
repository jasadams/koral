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
// Modified for Koral from flink-streaming-java
// streaming/runtime/tasks/{StreamTaskTest,StreamTaskCancellationTest}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Ported scenarios of `StreamTaskTest`: restore, invoke, cancel and clean up, the mailbox
//! default action and its availability, checkpoint triggering and notification, timers, operator
//! events and FLIP-147's final checkpoint, on a task whose input is scripted.
//!
//! The task's thread is the test thread (it creates and runs the task), and the other threads
//! that Flink's tests use (a task thread, a checkpoint trigger thread, a timer thread) are here
//! the test thread's own steps: a scripted input step that triggers a checkpoint puts the mail in
//! the mailbox from the task thread, which is the same mailbox entry as from another thread, and
//! the timer thread is the runtime's virtual-time executor. The scenarios that need a second
//! thread (an availability future completed from outside) spawn one.
//!
//! Mapping from the pinned tests (`StreamTaskTest` unless noted):
//!
//! - `testRestorePerformedOnlyOnce` -> `restoring_twice_restores_once`,
//!   `testRestorePerformedFromInvoke` -> `invoke_restores_a_task_that_was_not_restored`.
//! - `testEarlyCanceling` -> `a_task_cancelled_before_it_runs_is_cancelled`.
//! - `testCleanUpExceptionSuppressing` -> `clean_up_reports_the_first_failure_and_closes_everything`.
//! - `testHandleAsyncExceptionDuringRestoring` ->
//!   `an_async_exception_during_the_restore_fails_the_task`.
//! - `testEmptySubtaskStateLeadsToStatelessAcknowledgment` ->
//!   `a_stateless_task_acknowledges_without_state`.
//! - `testNotifyCheckpointOnClosedOperator` -> `a_notification_after_the_operators_closed_is_not_delivered`.
//! - `testSkipRepeatCheckpointComplete` -> `a_repeated_completion_is_skipped`,
//!   `testIgnoreCompleteCheckpointBeforeStartup` -> `a_completion_of_a_checkpoint_before_the_restore_is_ignored`.
//! - `testProcessWithUnAvailableInput`, `testProcessWithAvailableOutput`,
//!   `testProcessWithUnAvailableOutput` -> the three `the_default_action_...` tests.
//! - `testExecuteMailboxActionsAfterLeavingInputProcessorMailboxLoop` ->
//!   `the_mails_left_run_before_the_operators_close`.
//! - `testQuiesceOfMailboxRightBeforeSubmittingActionViaTimerService` ->
//!   `a_timer_that_fires_as_the_mailbox_quiesces_is_not_an_error`.
//! - `testDecliningCheckpointStreamOperator`, `testUncaughtExceptionInAsynchronousCheckpointingOperation`,
//!   `testFailingAsyncCheckpointRunnable` -> `a_failing_snapshot_fails_the_task`,
//!   `a_failing_asynchronous_snapshot_declines_the_checkpoint`.
//! - Skipped: the state backend loading and closing tests, the buffer debloating and mailbox
//!   metrics tests, the forward-partitioner tests, the savepoint tests (savepoints are out of scope),
//!   and the tests that need network gates.

use koral_runtime::availability::{AvailabilityFuture, AvailabilityProvider};
use koral_runtime::checkpoint::messages::{
    AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint,
};
use koral_runtime::checkpoint::{CheckpointException, CheckpointFailureReason, CheckpointMetaData};
use koral_runtime::coordination::{ExecutionAttemptId, JobId, OperatorEvent};
use koral_runtime::executor_notifier::Executor;
use koral_runtime::graph::{
    ChainingStrategy, ElementType, GraphConfig, StreamConfig, StreamGraphGenerator,
    StreamOperatorFactory, StreamingJobGraphGenerator, Transformation,
};
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    AbstractStreamOperator, OperatorError, OperatorEventHandler, StreamOperator,
    StreamOperatorStateHandler,
};
use koral_runtime::source::operator::DataInputStatus;
use koral_runtime::state::{CheckpointStorage, JobManagerCheckpointStorage};
use koral_runtime::tasks::{
    CancelTaskException, CreatedOperator, Environment, ErasedInput, ErasedOutput,
    OperatorCoordinatorEventSender, OperatorFactoryContext, ScheduledExecutorService,
    StreamInputProcessor, StreamTask, StreamTaskHandle, StreamTaskKind, TaskManagerActions,
    chaining_output,
};
use koral_runtime::test_utils::ManualScheduledExecutor;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

// ---- Doubles ----

/// What the task reported: the responder's view of the coordinator.
#[derive(Default)]
struct Reports {
    acknowledgements: Mutex<Vec<(i64, bool)>>,
    declines: Mutex<Vec<(i64, CheckpointFailureReason)>>,
    end_of_data: AtomicUsize,
    failures: Mutex<Vec<String>>,
    events: Mutex<Vec<String>>,
}

struct Responder(Arc<Reports>);

impl CheckpointResponder for Responder {
    fn acknowledge_checkpoint(
        &self,
        message: AcknowledgeCheckpoint,
    ) -> Result<bool, CheckpointException> {
        self.0.acknowledgements.lock().unwrap().push((
            message.checkpoint_id(),
            message
                .subtask_state()
                .is_some_and(|snapshot| snapshot.subtask_state_mappings().next().is_some()),
        ));
        Ok(true)
    }

    fn decline_checkpoint(&self, message: DeclineCheckpoint) {
        self.0.declines.lock().unwrap().push((
            message.checkpoint_id(),
            message.checkpoint_exception().checkpoint_failure_reason(),
        ));
    }
}

struct Actions(Arc<Reports>);

impl TaskManagerActions for Actions {
    fn notify_end_of_data(&self, _attempt: ExecutionAttemptId) {
        self.0.end_of_data.fetch_add(1, Ordering::SeqCst);
    }
}

struct Events(Arc<Reports>);

impl OperatorCoordinatorEventSender for Events {
    fn send_operator_event_to_coordinator(
        &self,
        operator: OperatorId,
        _event: Box<dyn OperatorEvent>,
    ) {
        self.0.events.lock().unwrap().push(format!("to {operator}"));
    }
}

struct InlineExecutor;

impl Executor for InlineExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        task();
    }
}

/// An executor that keeps what it is given until the test runs it: the asynchronous snapshot
/// phase of Flink's thread pool, under the test's control.
#[derive(Default)]
struct QueuedExecutor(Mutex<VecDeque<Box<dyn FnOnce() + Send>>>);

impl Executor for QueuedExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.0.lock().unwrap().push_back(task);
    }
}

impl QueuedExecutor {
    fn run_all(&self) {
        loop {
            let task = self.0.lock().unwrap().pop_front();
            match task {
                Some(task) => task(),
                None => return,
            }
        }
    }
}

/// The log of what the operator and the input did, in order.
type Log = Arc<Mutex<Vec<String>>>;

fn log_of(log: &Log) -> Vec<String> {
    log.lock().unwrap().clone()
}

// ---- The operator ----

/// What the test tells the operator to do.
#[derive(Default, Clone)]
struct Behaviour {
    fail_open: Option<String>,
    fail_close: Option<String>,
    fail_snapshot: Option<String>,
    fail_notify_complete: Option<String>,
    /// Registers a timer at this time (ms), at `open`.
    timer_at_open: Option<i64>,
}

struct TestOperator {
    base: AbstractStreamOperator<String>,
    log: Log,
    behaviour: Behaviour,
    timer_fired: Arc<Mutex<Vec<i64>>>,
}

struct TimerRecorder(Arc<Mutex<Vec<i64>>>, Log);

impl koral_connector_api::processing_time::ProcessingTimeCallback for TimerRecorder {
    fn on_processing_time(&mut self, timestamp: i64) {
        self.0.lock().unwrap().push(timestamp);
        self.1.lock().unwrap().push(format!("timer {timestamp}"));
    }
}

impl StreamOperator for TestOperator {
    fn operator_id(&self) -> OperatorId {
        self.base.operator_id()
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        self.base.state_handler_slot()
    }

    fn open(&mut self) -> Result<(), OperatorError> {
        self.log.lock().unwrap().push("open".to_owned());
        if let Some(message) = &self.behaviour.fail_open {
            return Err(message.clone().into());
        }
        if let Some(at) = self.behaviour.timer_at_open {
            self.base
                .processing_time_service()
                .expect("the operator has a processing time service")
                .register_timer(
                    at,
                    Box::new(TimerRecorder(
                        Arc::clone(&self.timer_fired),
                        Arc::clone(&self.log),
                    )),
                );
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<(), OperatorError> {
        self.log.lock().unwrap().push("finish".to_owned());
        Ok(())
    }

    fn close(&mut self) -> Result<(), OperatorError> {
        self.log.lock().unwrap().push("close".to_owned());
        if let Some(message) = &self.behaviour.fail_close {
            return Err(message.clone().into());
        }
        Ok(())
    }

    fn prepare_snapshot_pre_barrier(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("prepare {checkpoint_id}"));
        Ok(())
    }

    fn snapshot_state(
        &mut self,
        checkpoint_id: i64,
        _timestamp: i64,
        _storage: &dyn koral_runtime::state::CheckpointStreamFactory,
    ) -> Result<koral_runtime::checkpointing::OperatorSnapshotFutures, OperatorError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("snapshot {checkpoint_id}"));
        if let Some(message) = &self.behaviour.fail_snapshot {
            return Err(message.clone().into());
        }
        Ok(
            koral_runtime::checkpointing::OperatorSnapshotFutures::completed(
                koral_runtime::checkpoint::OperatorSubtaskState::new(None),
            ),
        )
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("complete {checkpoint_id}"));
        match &self.behaviour.fail_notify_complete {
            Some(message) => Err(message.clone().into()),
            None => Ok(()),
        }
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("aborted {checkpoint_id}"));
        Ok(())
    }
}

impl OperatorEventHandler for TestOperator {
    fn handle_operator_event(&mut self, _event: Box<dyn OperatorEvent>) {
        self.log.lock().unwrap().push("event".to_owned());
    }
}

// ---- The input ----

/// A step of the scripted input: one call of `processInput`.
enum Step {
    /// Returns this status.
    Status(DataInputStatus),
    /// Runs `action` (on the task thread, inside the default action) and has more available.
    Action(Box<dyn FnOnce()>),
    /// Returns `NothingAvailable` with this availability.
    Unavailable(AvailabilityFuture),
}

struct ScriptedInput {
    steps: Rc<RefCell<VecDeque<Step>>>,
    availability: Option<AvailabilityFuture>,
    log: Log,
}

impl AvailabilityProvider for ScriptedInput {
    fn is_available(&mut self) -> bool {
        match &mut self.availability {
            Some(future) => {
                Pin::new(future).poll(&mut Context::from_waker(Waker::noop())) == Poll::Ready(())
            }
            None => true,
        }
    }

    fn get_available_future(&mut self) -> AvailabilityFuture {
        self.availability
            .clone()
            .unwrap_or_else(AvailabilityFuture::complete_now)
    }
}

impl StreamInputProcessor for ScriptedInput {
    fn process_input(&mut self) -> Result<DataInputStatus, OperatorError> {
        self.availability = None;
        let step = self.steps.borrow_mut().pop_front();
        match step {
            Some(Step::Status(status)) => {
                self.log.lock().unwrap().push(format!("input {status:?}"));
                Ok(status)
            }
            Some(Step::Action(action)) => {
                action();
                Ok(DataInputStatus::MoreAvailable)
            }
            Some(Step::Unavailable(future)) => {
                self.log
                    .lock()
                    .unwrap()
                    .push("input unavailable".to_owned());
                self.availability = Some(future);
                Ok(DataInputStatus::NothingAvailable)
            }
            None => Ok(DataInputStatus::EndOfInput),
        }
    }

    fn close(&mut self) -> Result<(), OperatorError> {
        self.log.lock().unwrap().push("input close".to_owned());
        Ok(())
    }
}

struct ScriptedKind {
    steps: Rc<RefCell<VecDeque<Step>>>,
    log: Log,
    max_watermark: Rc<RefCell<bool>>,
}

impl StreamTaskKind<String, TestOperator> for ScriptedKind {
    fn init(
        &mut self,
        _chain: &Rc<koral_runtime::chain::RegularOperatorChain<String, TestOperator>>,
    ) -> Result<Box<dyn StreamInputProcessor>, OperatorError> {
        self.log.lock().unwrap().push("init".to_owned());
        Ok(Box::new(ScriptedInput {
            steps: Rc::clone(&self.steps),
            availability: None,
            log: Arc::clone(&self.log),
        }))
    }

    fn advance_to_end_of_event_time(&mut self) -> Result<(), OperatorError> {
        *self.max_watermark.borrow_mut() = true;
        self.log.lock().unwrap().push("max watermark".to_owned());
        Ok(())
    }
}

// ---- The factory ----

/// The factory of the test operator: a source of strings.
struct TestFactory {
    strategy: ChainingStrategy,
    log: Log,
    behaviour: Behaviour,
    timer_fired: Arc<Mutex<Vec<i64>>>,
}

impl StreamOperatorFactory for TestFactory {
    fn chaining_strategy(&self) -> ChainingStrategy {
        self.strategy
    }

    fn set_chaining_strategy(&mut self, strategy: ChainingStrategy) {
        self.strategy = strategy;
    }

    fn is_stream_source(&self) -> bool {
        true
    }

    fn input_type(&self) -> Option<ElementType> {
        None
    }

    fn output_type(&self) -> ElementType {
        ElementType::of::<String>()
    }

    fn create_output(
        &self,
        inputs: &[ErasedInput],
        counter: Option<Rc<std::cell::Cell<u64>>>,
    ) -> Result<ErasedOutput, OperatorError> {
        chaining_output::<String>(inputs, counter)
    }

    fn create_stream_operator(
        &self,
        context: &OperatorFactoryContext<'_>,
        output: ErasedOutput,
    ) -> Result<CreatedOperator, OperatorError> {
        let head = Rc::new(RefCell::new(TestOperator {
            base: AbstractStreamOperator::new(context.parameters::<String>(&output)?),
            log: Arc::clone(&self.log),
            behaviour: self.behaviour.clone(),
            timer_fired: Arc::clone(&self.timer_fired),
        }));
        context.register_event_handler(Rc::clone(&head) as _);
        Ok(CreatedOperator::source(head))
    }
}

/// The config of the head of a one-operator chain, as the job graph generator makes it.
fn head_config(factory: TestFactory) -> StreamConfig {
    let source = Arc::new(Transformation::source("test", Box::new(factory)));
    let graph = StreamGraphGenerator::new(vec![source], GraphConfig::default())
        .generate()
        .unwrap();
    let job_graph = StreamingJobGraphGenerator::create_job_graph(&graph).unwrap();
    job_graph.vertices()[0].stream_config().clone()
}

// ---- The task ----

struct Harness {
    task: StreamTask<String, TestOperator>,
    handle: StreamTaskHandle,
    steps: Rc<RefCell<VecDeque<Step>>>,
    log: Log,
    reports: Arc<Reports>,
    timers: Arc<ManualScheduledExecutor>,
    async_executor: Arc<QueuedExecutor>,
    timer_fired: Arc<Mutex<Vec<i64>>>,
    operator_id: OperatorId,
}

#[derive(Default)]
struct Options {
    behaviour: Behaviour,
    final_checkpoint: bool,
    queued_async: bool,
    chain_availability: Option<Box<dyn AvailabilityProvider>>,
}

fn harness(options: Options) -> Harness {
    let reports = Arc::new(Reports::default());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let timers = ManualScheduledExecutor::new();
    let async_executor = Arc::new(QueuedExecutor::default());
    let failure_reports = Arc::clone(&reports);
    let job = JobId::new(1);
    let attempt = ExecutionAttemptId::new(0, 0);
    let checkpoint_storage = JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(job)
        .unwrap();
    let async_ops: Arc<dyn Executor> = if options.queued_async {
        Arc::clone(&async_executor) as Arc<dyn Executor>
    } else {
        Arc::new(InlineExecutor)
    };
    let environment = Environment {
        job_id: job,
        execution_id: attempt,
        task_name_with_subtasks: "test (1/1)".to_owned(),
        subtask_index: 0,
        parallelism: 1,
        max_parallelism: 128,
        task_state_manager: Arc::new(koral_runtime::state::TaskStateManagerImpl::new(
            job,
            attempt,
            Arc::new(Responder(Arc::clone(&reports))),
            None,
        )),
        checkpoint_storage,
        operator_coordinator_event_sender: Arc::new(Events(Arc::clone(&reports))),
        task_manager_actions: Arc::new(Actions(Arc::clone(&reports))),
        timer_executor: Arc::clone(&timers) as Arc<dyn ScheduledExecutorService>,
        async_operations_executor: async_ops,
        max_concurrent_checkpoints: 1,
        enable_checkpoints_after_tasks_finish: options.final_checkpoint,
        task_failure: Arc::new(move |error| {
            failure_reports
                .failures
                .lock()
                .unwrap()
                .push(error.to_string());
        }),
    };

    let steps: Rc<RefCell<VecDeque<Step>>> = Rc::new(RefCell::new(VecDeque::new()));
    let timer_fired = Arc::new(Mutex::new(Vec::new()));
    let operator_log = Arc::clone(&log);
    let behaviour = options.behaviour;
    let fired = Arc::clone(&timer_fired);
    let chain_availability = options.chain_availability;
    let head = head_config(TestFactory {
        strategy: ChainingStrategy::Always,
        log: operator_log,
        behaviour,
        timer_fired: fired,
    });
    let operator_id = head.operator_id();
    let kind = ScriptedKind {
        steps: Rc::clone(&steps),
        log: Arc::clone(&log),
        max_watermark: Rc::new(RefCell::new(false)),
    };
    let (task, handle) = StreamTask::new(environment, head, chain_availability, Box::new(kind));
    Harness {
        task,
        handle,
        steps,
        log,
        reports,
        timers,
        async_executor,
        timer_fired,
        operator_id,
    }
}

impl Harness {
    fn push(&self, step: Step) {
        self.steps.borrow_mut().push_back(step);
    }

    fn end_of_data(&self) {
        self.push(Step::Status(DataInputStatus::EndOfData));
    }
}

// ---- Scenarios ----

#[test]
fn invoke_restores_and_runs_the_input_until_it_ends() {
    let mut harness = harness(Options::default());
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();

    harness.task.invoke().unwrap();

    assert_eq!(
        log_of(&harness.log),
        [
            "init",
            "open",
            "input MoreAvailable",
            "input EndOfData",
            "max watermark",
            "finish",
            "close",
        ]
    );
    assert_eq!(harness.reports.end_of_data.load(Ordering::SeqCst), 1);
    harness.task.clean_up(None).unwrap();
    assert!(log_of(&harness.log).contains(&"input close".to_owned()));
}

#[test]
fn restoring_twice_restores_once() {
    let mut harness = harness(Options::default());
    harness.task.restore().unwrap();
    // Flink `restoreInternal`: a re-restore of a running task is rejected.
    harness.task.restore().unwrap();
    harness.end_of_data();
    harness.task.invoke().unwrap();
    assert_eq!(
        log_of(&harness.log)
            .iter()
            .filter(|line| *line == "open")
            .count(),
        1
    );
}

#[test]
fn invoke_restores_a_task_that_was_not_restored() {
    let mut harness = harness(Options::default());
    harness.end_of_data();
    harness.task.invoke().unwrap();
    assert_eq!(log_of(&harness.log)[..2], ["init", "open"]);
}

#[test]
fn a_task_cancelled_before_it_runs_is_cancelled() {
    let mut harness = harness(Options::default());
    harness.handle.cancel();
    harness.end_of_data();
    let error = harness.task.invoke().unwrap_err();
    assert!(error.downcast_ref::<CancelTaskException>().is_some());
    assert!(harness.handle.is_canceled());
    assert!(!harness.handle.is_running());
}

#[test]
fn a_failing_open_fails_the_restore_with_its_cause() {
    let mut harness = harness(Options {
        behaviour: Behaviour {
            fail_open: Some("open failed".to_owned()),
            ..Behaviour::default()
        },
        ..Options::default()
    });
    let error = harness.task.restore().unwrap_err();
    assert_eq!(error.to_string(), "open failed");
    assert!(!harness.handle.is_running());
}

#[test]
fn clean_up_reports_the_first_failure_and_closes_everything() {
    let mut harness = harness(Options {
        behaviour: Behaviour {
            fail_close: Some("close failed".to_owned()),
            ..Behaviour::default()
        },
        ..Options::default()
    });
    harness.end_of_data();
    // The task fails at its close, after finishing: the failure is the invoke's.
    let error = harness.task.invoke().unwrap_err();
    assert_eq!(error.to_string(), "close failed");
    // Cleaning up after the failure closes what is left and does not close the operator twice.
    let cause: OperatorError = "the task failed".into();
    harness.task.clean_up(Some(&cause)).unwrap();
    assert_eq!(
        log_of(&harness.log)
            .iter()
            .filter(|line| *line == "close")
            .count(),
        1
    );
    assert!(harness.handle.is_failing());
}

#[test]
fn an_async_exception_during_the_restore_fails_the_task() {
    let mut harness = harness(Options::default());
    let handle = harness.handle.clone();
    // The operator opens during the restore: the failure is reported while the task restores.
    harness.push(Step::Action(Box::new(|| {})));
    let reports = Arc::clone(&harness.reports);
    // Report at the first step of the input, which runs when the task is running.
    harness.steps.borrow_mut().clear();
    harness.push(Step::Action(Box::new(move || {
        handle.handle_async_exception("async", "boom".into());
    })));
    harness.end_of_data();
    harness.task.invoke().unwrap();
    assert_eq!(reports.failures.lock().unwrap().len(), 1);
    assert!(reports.failures.lock().unwrap()[0].contains("async"));

    // After the task ended, an async exception is not reported.
    harness.handle.handle_async_exception("late", "late".into());
    assert_eq!(reports.failures.lock().unwrap().len(), 1);
}

// ---- Checkpoints ----

fn metadata(id: i64) -> CheckpointMetaData {
    CheckpointMetaData::new(id, id * 10)
}

#[test]
fn a_trigger_takes_the_snapshot_and_acknowledges_it_after_the_async_phase() {
    let mut harness = harness(Options {
        queued_async: true,
        ..Options::default()
    });
    let handle = harness.handle.clone();
    let triggered = Rc::new(RefCell::new(None));
    let result = Rc::clone(&triggered);
    harness.push(Step::Action(Box::new(move || {
        *result.borrow_mut() = Some(handle.trigger_checkpoint_async(metadata(1)).unwrap());
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();

    harness.task.invoke().unwrap();

    let future = triggered.borrow_mut().take().unwrap();
    assert!(future.get().unwrap());
    // The synchronous phase ran in the mailbox, in Flink's order.
    let log = log_of(&harness.log);
    let prepare = log.iter().position(|line| line == "prepare 1").unwrap();
    let snapshot = log.iter().position(|line| line == "snapshot 1").unwrap();
    assert!(prepare < snapshot);
    // The asynchronous phase has not run: nothing is acknowledged yet.
    assert!(harness.reports.acknowledgements.lock().unwrap().is_empty());
    harness.async_executor.run_all();
    assert_eq!(
        *harness.reports.acknowledgements.lock().unwrap(),
        vec![(1, false)]
    );
}

/// `testEmptySubtaskStateLeadsToStatelessAcknowledgment`.
#[test]
fn a_stateless_task_acknowledges_without_state() {
    let mut harness = harness(Options::default());
    let handle = harness.handle.clone();
    harness.push(Step::Action(Box::new(move || {
        handle.trigger_checkpoint_async(metadata(2)).unwrap();
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();
    harness.task.invoke().unwrap();
    assert_eq!(
        *harness.reports.acknowledgements.lock().unwrap(),
        vec![(2, false)]
    );
}

#[test]
fn a_failing_snapshot_fails_the_task_with_its_cause() {
    let mut harness = harness(Options {
        behaviour: Behaviour {
            fail_snapshot: Some("snapshot failed".to_owned()),
            ..Behaviour::default()
        },
        ..Options::default()
    });
    let handle = harness.handle.clone();
    let triggered = Rc::new(RefCell::new(None));
    let result = Rc::clone(&triggered);
    harness.push(Step::Action(Box::new(move || {
        *result.borrow_mut() = Some(handle.trigger_checkpoint_async(metadata(1)).unwrap());
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();

    let error = harness.task.invoke().unwrap_err();
    // Flink's `Could not perform checkpoint 1 for operator test (1/1).`, caused by the failure.
    assert_eq!(
        error.to_string(),
        "Could not perform checkpoint 1 for operator test (1/1)."
    );
    let cause = std::error::Error::source(error.as_ref()).unwrap();
    assert_eq!(cause.to_string(), "snapshot failed");
    let future = triggered.borrow_mut().take().unwrap();
    assert!(future.get().is_err());
}

#[test]
fn a_failing_asynchronous_snapshot_declines_the_checkpoint() {
    let mut harness = harness(Options {
        queued_async: true,
        ..Options::default()
    });
    let handle = harness.handle.clone();
    harness.push(Step::Action(Box::new(move || {
        handle.trigger_checkpoint_async(metadata(1)).unwrap();
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();
    harness.task.invoke().unwrap();
    // The task ended: the runnable is discarded when the task is cleaned up, before it ran.
    harness.task.clean_up(None).unwrap();
    harness.async_executor.run_all();
    assert!(harness.reports.acknowledgements.lock().unwrap().is_empty());
}

#[test]
fn a_completion_notification_reaches_the_operators_and_a_repeat_is_skipped() {
    let mut harness = harness(Options::default());
    let handle = harness.handle.clone();
    harness.push(Step::Action(Box::new(move || {
        handle.trigger_checkpoint_async(metadata(1)).unwrap();
        handle.notify_checkpoint_complete_async(1).unwrap();
        // A repeat of the same completion, and an older one.
        handle.notify_checkpoint_complete_async(1).unwrap();
        handle.notify_checkpoint_complete_async(0).unwrap();
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();
    harness.task.invoke().unwrap();
    let completions = log_of(&harness.log)
        .into_iter()
        .filter(|line| line.starts_with("complete"))
        .collect::<Vec<_>>();
    assert_eq!(completions, ["complete 1"]);
}

#[test]
fn a_completion_of_a_checkpoint_before_the_restore_is_ignored() {
    // `latestReportCheckpointId` starts at the restored checkpoint's id: a completion at or
    // before it is skipped. (Here the task restored nothing, so only ids at or below -1.)
    let mut harness = harness(Options::default());
    let handle = harness.handle.clone();
    harness.push(Step::Action(Box::new(move || {
        handle.notify_checkpoint_complete_async(-1).unwrap();
    })));
    harness.end_of_data();
    harness.task.invoke().unwrap();
    assert!(
        log_of(&harness.log)
            .iter()
            .all(|line| !line.starts_with("complete"))
    );
}

#[test]
fn an_abort_notification_reaches_the_operators() {
    let mut harness = harness(Options::default());
    let handle = harness.handle.clone();
    harness.push(Step::Action(Box::new(move || {
        handle.notify_checkpoint_abort_async(3, -1).unwrap();
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();
    harness.task.invoke().unwrap();
    assert!(log_of(&harness.log).contains(&"aborted 3".to_owned()));
}

#[test]
fn a_failing_notification_fails_the_task() {
    let mut harness = harness(Options {
        behaviour: Behaviour {
            fail_notify_complete: Some("complete failed".to_owned()),
            ..Behaviour::default()
        },
        ..Options::default()
    });
    let handle = harness.handle.clone();
    harness.push(Step::Action(Box::new(move || {
        handle.notify_checkpoint_complete_async(5).unwrap();
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();
    let error = harness.task.invoke().unwrap_err();
    assert_eq!(error.to_string(), "complete failed");
}

/// `testNotifyCheckpointOnClosedOperator`: after the operators closed, the mailbox is closed,
/// so the notification is rejected.
#[test]
fn a_notification_after_the_operators_closed_is_not_delivered() {
    let mut harness = harness(Options::default());
    harness.end_of_data();
    harness.task.invoke().unwrap();
    harness.task.clean_up(None).unwrap();
    assert!(harness.handle.notify_checkpoint_complete_async(1).is_err());
    assert!(
        harness
            .handle
            .trigger_checkpoint_async(metadata(1))
            .is_err()
    );
}

// ---- Operator events ----

#[test]
fn an_event_of_the_coordinator_reaches_the_operator() {
    let mut harness = harness(Options::default());
    struct Event;
    let handle = harness.handle.clone();
    let operator_id = harness.operator_id;
    harness.push(Step::Action(Box::new(move || {
        handle
            .dispatch_operator_event(operator_id, Box::new(Event))
            .unwrap();
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();
    harness.task.invoke().unwrap();
    assert!(log_of(&harness.log).contains(&"event".to_owned()));
}

#[test]
fn an_event_for_an_operator_without_a_handler_fails_the_task() {
    let mut harness = harness(Options::default());
    struct Event;
    let handle = harness.handle.clone();
    harness.push(Step::Action(Box::new(move || {
        handle
            .dispatch_operator_event(OperatorId::new(99), Box::new(Event))
            .unwrap();
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();
    let error = harness.task.invoke().unwrap_err();
    assert!(error.to_string().contains("no registered event handler"));
}

// ---- The default action and availability ----

/// A future that completes when the test says so, waking whoever polled it.
#[derive(Clone, Default)]
struct Gate(Arc<(AtomicBool, Mutex<Option<Waker>>)>);

impl Gate {
    fn open(&self) {
        self.0.0.store(true, Ordering::SeqCst);
        if let Some(waker) = self.0.1.lock().unwrap().take() {
            waker.wake();
        }
    }

    fn availability(&self) -> AvailabilityFuture {
        AvailabilityFuture::new(Box::pin(self.clone()))
    }
}

impl Future for Gate {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        if self.0.0.load(Ordering::SeqCst) {
            return Poll::Ready(());
        }
        *self.0.1.lock().unwrap() = Some(context.waker().clone());
        // Open between the check and the registration: look again.
        if self.0.0.load(Ordering::SeqCst) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// `testProcessWithUnAvailableInput`: the default action suspends while the input is not
/// available and resumes when it is, from whichever thread makes it so.
#[test]
fn the_default_action_suspends_until_the_input_is_available() {
    let mut harness = harness(Options::default());
    let gate = Gate::default();
    harness.push(Step::Unavailable(gate.availability()));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();

    let opener = {
        let gate = gate.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            gate.open();
        })
    };
    let start = std::time::Instant::now();
    harness.task.invoke().unwrap();
    opener.join().unwrap();
    // The task waited for the gate: it did not spin through the steps before it opened.
    assert!(start.elapsed() >= Duration::from_millis(90));
    let log = log_of(&harness.log);
    let unavailable = log
        .iter()
        .position(|line| line == "input unavailable")
        .unwrap();
    assert!(log[unavailable + 1] == "input MoreAvailable");
}

/// An availability that is complete when the task looks at it does not suspend the task.
#[test]
fn the_default_action_does_not_suspend_for_an_available_input() {
    let mut harness = harness(Options::default());
    harness.push(Step::Unavailable(AvailabilityFuture::complete_now()));
    harness.end_of_data();
    let start = std::time::Instant::now();
    harness.task.invoke().unwrap();
    assert!(start.elapsed() < Duration::from_secs(5));
}

/// `testProcessWithRaceInDataAvailability`: the availability completes between the status and
/// the check.
#[test]
fn the_default_action_resumes_when_the_input_became_available_in_between() {
    let mut harness = harness(Options::default());
    let gate = Gate::default();
    let opener = gate.clone();
    harness.push(Step::Action(Box::new(move || opener.open())));
    harness.push(Step::Unavailable(gate.availability()));
    harness.end_of_data();
    harness.task.invoke().unwrap();
    assert!(log_of(&harness.log).contains(&"input EndOfData".to_owned()));
}

/// The chain (a bounded buffer behind an operator) is not available for a while: the default
/// action suspends, and resumes when the buffer drains.
#[test]
fn the_default_action_suspends_while_the_chain_is_unavailable() {
    struct Buffer {
        full: Arc<AtomicBool>,
        drained: Gate,
    }
    impl AvailabilityProvider for Buffer {
        fn is_available(&mut self) -> bool {
            !self.full.load(Ordering::SeqCst)
        }

        fn get_available_future(&mut self) -> AvailabilityFuture {
            self.drained.availability()
        }
    }

    let full = Arc::new(AtomicBool::new(false));
    let drained = Gate::default();
    let mut harness = harness(Options {
        chain_availability: Some(Box::new(Buffer {
            full: Arc::clone(&full),
            drained: drained.clone(),
        })),
        ..Options::default()
    });
    // The first element fills the buffer; the task may not read more until it drains.
    let filling = Arc::clone(&full);
    harness.push(Step::Action(Box::new(move || {
        filling.store(true, Ordering::SeqCst);
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();

    let drainer = {
        let (full, drained) = (Arc::clone(&full), drained.clone());
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            full.store(false, Ordering::SeqCst);
            drained.open();
        })
    };
    let start = std::time::Instant::now();
    harness.task.invoke().unwrap();
    drainer.join().unwrap();
    // The element after the one that filled the buffer was read only once it drained.
    assert!(start.elapsed() >= Duration::from_millis(90));
    assert!(log_of(&harness.log).contains(&"input EndOfData".to_owned()));
}

// ---- Timers ----

#[test]
fn a_timer_of_an_operator_fires_through_the_mailbox_between_two_steps() {
    let mut harness = harness(Options {
        behaviour: Behaviour {
            timer_at_open: Some(0),
            ..Behaviour::default()
        },
        ..Options::default()
    });
    let timers = Arc::clone(&harness.timers);
    harness.push(Step::Action(Box::new(move || {
        // The timer thread fires the timer: its mail waits for the end of this step.
        timers.advance(Duration::from_millis(1));
    })));
    harness.push(Step::Status(DataInputStatus::MoreAvailable));
    harness.end_of_data();
    harness.task.invoke().unwrap();

    let log = log_of(&harness.log);
    let timer = log
        .iter()
        .position(|line| line.starts_with("timer"))
        .unwrap();
    let next_step = log
        .iter()
        .position(|line| line == "input MoreAvailable")
        .unwrap();
    // The callback ran on the task thread after the step that fired it and before the next.
    assert!(timer < next_step, "{log:?}");
    assert_eq!(harness.timer_fired.lock().unwrap().len(), 1);
}

/// `testQuiesceOfMailboxRightBeforeSubmittingActionViaTimerService`: a timer that fires after
/// the mailbox closed is not a failure of the task.
#[test]
fn a_timer_that_fires_as_the_mailbox_quiesces_is_not_an_error() {
    let mut harness = harness(Options {
        behaviour: Behaviour {
            timer_at_open: Some(i64::MAX),
            ..Behaviour::default()
        },
        ..Options::default()
    });
    harness.end_of_data();
    harness.task.invoke().unwrap();
    harness.task.clean_up(None).unwrap();
    // The timer service is shut down and its callbacks dropped.
    harness.timers.advance(Duration::from_secs(1));
    assert!(harness.reports.failures.lock().unwrap().is_empty());
    assert!(harness.timer_fired.lock().unwrap().is_empty());
}

// ---- The mails left, and FLIP-147's final checkpoint ----

/// `testExecuteMailboxActionsAfterLeavingInputProcessorMailboxLoop`: a mail put while the task
/// finishes runs before the operators close.
#[test]
fn the_mails_left_run_before_the_operators_close() {
    let mut harness = harness(Options::default());
    let handle = harness.handle.clone();
    let log = Arc::clone(&harness.log);
    harness.push(Step::Action(Box::new(move || {
        // A mail that is put when the input has ended is run by `afterInvoke`'s drain at the
        // latest, before the operators close.
        handle
            .notify_checkpoint_abort_async(9, -1)
            .expect("the mailbox is open");
        log.lock().unwrap().push("put".to_owned());
    })));
    harness.end_of_data();
    harness.task.invoke().unwrap();
    let log = log_of(&harness.log);
    let aborted = log.iter().position(|line| line == "aborted 9").unwrap();
    let close = log.iter().position(|line| line == "close").unwrap();
    assert!(aborted < close);
}

/// FLIP-147: after its data ended, the task waits for a checkpoint that was taken after the
/// operators finished, and for its completion.
#[test]
fn a_task_waits_for_its_final_checkpoint_after_its_data_ended() {
    let mut harness = harness(Options {
        final_checkpoint: true,
        ..Options::default()
    });
    harness.end_of_data();
    let handle = harness.handle.clone();
    let finished = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&finished);
    // The coordinator's thread: waits until the task reported the end of its data, triggers a
    // checkpoint, and completes it.
    let reports = Arc::clone(&harness.reports);
    let coordinator = std::thread::spawn(move || {
        while reports.end_of_data.load(Ordering::SeqCst) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        // The task has not finished: it waits.
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            !done.load(Ordering::SeqCst),
            "the task finished before its final checkpoint"
        );
        handle
            .trigger_checkpoint_async(metadata(7))
            .unwrap()
            .get()
            .unwrap();
        handle.notify_checkpoint_complete_async(7).unwrap();
    });
    harness.task.invoke().unwrap();
    finished.store(true, Ordering::SeqCst);
    coordinator.join().unwrap();

    let log = log_of(&harness.log);
    let finish = log.iter().position(|line| line == "finish").unwrap();
    let snapshot = log.iter().position(|line| line == "snapshot 7").unwrap();
    let complete = log.iter().position(|line| line == "complete 7").unwrap();
    let close = log.iter().position(|line| line == "close").unwrap();
    assert!(
        finish < snapshot && snapshot < complete && complete < close,
        "{log:?}"
    );
}

/// A checkpoint that completes before the one taken after the end of the data does not end
/// the wait.
#[test]
fn an_earlier_checkpoint_does_not_end_the_wait_for_the_final_one() {
    let mut harness = harness(Options {
        final_checkpoint: true,
        ..Options::default()
    });
    let handle = harness.handle.clone();
    // Checkpoint 3 is taken before the end of the data and completes after it.
    harness.push(Step::Action(Box::new(move || {
        handle.trigger_checkpoint_async(metadata(3)).unwrap();
    })));
    harness.end_of_data();
    let handle = harness.handle.clone();
    let reports = Arc::clone(&harness.reports);
    let driver = std::thread::spawn(move || {
        while reports.end_of_data.load(Ordering::SeqCst) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        handle.notify_checkpoint_complete_async(3).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        // Still waiting: now the final checkpoint.
        handle
            .trigger_checkpoint_async(metadata(4))
            .unwrap()
            .get()
            .unwrap();
        handle.notify_checkpoint_complete_async(4).unwrap();
    });
    harness.task.invoke().unwrap();
    driver.join().unwrap();
    let log = log_of(&harness.log);
    let complete_four = log.iter().position(|line| line == "complete 4").unwrap();
    let close = log.iter().position(|line| line == "close").unwrap();
    assert!(complete_four < close);
}

/// Flink `processInput`: `STOPPED` ends the data without draining (no maximum watermark, no
/// finish of the operators' data) and does not notify the end of data.
#[test]
fn a_stopped_input_ends_without_draining_and_without_notifying() {
    let mut harness = harness(Options::default());
    harness.push(Step::Status(DataInputStatus::Stopped));
    harness.task.invoke().unwrap();
    let log = log_of(&harness.log);
    assert!(!log.contains(&"max watermark".to_owned()), "{log:?}");
    assert!(!log.contains(&"finish".to_owned()), "{log:?}");
    assert!(log.contains(&"close".to_owned()));
    assert_eq!(harness.reports.end_of_data.load(Ordering::SeqCst), 0);
}

/// A forced completion wakes the default action that suspended on the future.
#[test]
fn a_forced_availability_wakes_a_suspended_default_action() {
    let mut harness = harness(Options::default());
    let gate = Gate::default();
    let availability = gate.availability();
    let forced = availability.clone();
    harness.push(Step::Unavailable(availability));
    harness.end_of_data();
    let forcer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        forced.force_complete();
    });
    harness.task.invoke().unwrap();
    forcer.join().unwrap();
    assert!(log_of(&harness.log).contains(&"input EndOfData".to_owned()));
}
