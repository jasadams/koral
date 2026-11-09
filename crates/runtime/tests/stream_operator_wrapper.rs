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
// Modified for Koral from flink-runtime
// streaming/runtime/tasks/StreamOperatorWrapperTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Ported tests of `StreamOperatorWrapper.finish`: quiescing the operator's timers and finishing
//! it behind the mails that are in the mailbox.
//!
//! Differences from Flink's test:
//!
//! - The timer thread is the runtime's virtual-time executor, and an operator's `endInput` fires
//!   its timer by advancing it, in place of waiting on a latch that the timer thread triggers.
//! - `testReadIterator` is `the_chain_reads_operators_in_both_directions` in
//!   `tests/operator_chain.rs` (the wrappers are not linked).
//! - The operators put their output in a shared log, as the mails that record it must be `Send`.

use koral_connector_api::processing_time::{ProcessingTimeCallback, ProcessingTimeService as _};
use koral_runtime::chain::StreamOperatorWrapper;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    BoundedOneInput, OperatorError, StopMode, StreamOperator, StreamOperatorStateHandler,
};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::tasks::mailbox::MailOptions;
use koral_runtime::tasks::{
    ExceptionHandler, ProcessingTimeServiceImpl, ScheduledExecutorService,
    SystemProcessingTimeService, TaskMailboxExecutor, TimerService,
};
use koral_runtime::test_utils::{ManualScheduledExecutor, TestTask};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Output = Arc<Mutex<Vec<String>>>;

struct Callback {
    output: Output,
    text: String,
}

impl ProcessingTimeCallback for Callback {
    fn on_processing_time(&mut self, _: i64) {
        self.output.lock().unwrap().push(self.text.clone());
    }
}

struct TestOneInputOperator {
    name: String,
    id: OperatorId,
    output: Output,
    service: Rc<ProcessingTimeServiceImpl>,
    mailbox_executor: TaskMailboxExecutor,
    timer_thread: Arc<ManualScheduledExecutor>,
    handler: Option<StreamOperatorStateHandler>,
}

impl TestOneInputOperator {
    fn callback(&self, text: &str) -> Box<dyn ProcessingTimeCallback> {
        Box::new(Callback {
            output: Arc::clone(&self.output),
            text: format!("[{}]: {text}", self.name),
        })
    }
}

impl StreamOperator for TestOneInputOperator {
    fn operator_id(&self) -> OperatorId {
        self.id
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        &mut self.handler
    }

    fn finish(&mut self) -> Result<(), OperatorError> {
        // The service is quiesced: the timer is registered and never fires.
        let handle = self.service.register_timer(
            0,
            self.callback("Timer to put in mailbox when finishing operator"),
        );
        assert!(!handle.is_cancelled());

        let output = Arc::clone(&self.output);
        let name = self.name.clone();
        self.mailbox_executor.execute_default(
            Box::new(move |_| {
                output.lock().unwrap().push(format!(
                    "[{name}]: Mail to put in mailbox when finishing operator"
                ));
                Ok(())
            }),
            "",
        )?;
        self.output
            .lock()
            .unwrap()
            .push(format!("[{}]: Bye", self.name));
        Ok(())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.output
            .lock()
            .unwrap()
            .push(format!("[{}]: completed {checkpoint_id}", self.name));
        Ok(())
    }

    fn as_bounded_one_input(&mut self) -> Option<&mut dyn BoundedOneInput> {
        Some(self)
    }
}

impl BoundedOneInput for TestOneInputOperator {
    fn end_input(&mut self) -> Result<(), OperatorError> {
        self.output
            .lock()
            .unwrap()
            .push(format!("[{}]: End of input", self.name));
        // A timer that fires now is in the mailbox before the operator finishes.
        self.service.register_timer(
            0,
            self.callback("Timer that was in mailbox before closing operator"),
        );
        self.timer_thread.advance(Duration::from_millis(1));
        Ok(())
    }
}

const NUM_OPERATORS: usize = 3;

struct Fixture {
    task: TestTask,
    output: Output,
    wrappers: Vec<StreamOperatorWrapper>,
    operators: Vec<Rc<RefCell<TestOneInputOperator>>>,
    timer_thread: Arc<ManualScheduledExecutor>,
    errors: Arc<Mutex<Vec<String>>>,
}

fn fixture() -> Fixture {
    let task = TestTask::new();
    let output: Output = Arc::new(Mutex::new(Vec::new()));
    let timer_thread = ManualScheduledExecutor::new();
    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&errors);
    let handler: ExceptionHandler = Arc::new(move |error: OperatorError| {
        sink.lock().unwrap().push(error.to_string());
    });
    let timer_service = Arc::new(SystemProcessingTimeService::new(
        Arc::clone(&timer_thread) as Arc<dyn ScheduledExecutorService>,
        handler,
    ));

    let mut wrappers = Vec::new();
    let mut operators = Vec::new();
    for index in 0..NUM_OPERATORS {
        let priority = i32::try_from(index).unwrap();
        let service = Rc::new(ProcessingTimeServiceImpl::new(
            Arc::clone(&timer_service) as Arc<dyn TimerService>,
            Rc::clone(task.callbacks()),
            task.executor(priority),
        ));
        let name = format!("Operator{index}");
        let operator = Rc::new(RefCell::new(TestOneInputOperator {
            name: name.clone(),
            id: OperatorId::new(index as u128 + 1),
            output: Arc::clone(&output),
            service: Rc::clone(&service),
            mailbox_executor: task.executor(priority),
            timer_thread: Arc::clone(&timer_thread),
            handler: None,
        }));
        // A timer that is never triggered.
        let never = Callback {
            output: Arc::clone(&output),
            text: format!("[{name}]: Timer not triggered"),
        };
        service.register_timer(i64::MAX, Box::new(never));
        let services = task.services_with(priority, service as Rc<dyn ProcessingTimeService>);
        wrappers.push(StreamOperatorWrapper::new(
            Rc::clone(&operator) as Rc<RefCell<dyn StreamOperator>>,
            services.processing_time_service,
            services.mailbox_executor,
            index == 0,
        ));
        operators.push(operator);
    }
    Fixture {
        task,
        output,
        wrappers,
        operators,
        timer_thread,
        errors,
    }
}

impl Fixture {
    /// Flink's `ReadIterator`: finishing the head finishes the wrappers after it.
    fn finish_all(&mut self, stop_mode: StopMode) -> Result<(), OperatorError> {
        let mut yielder = self.task.yielder();
        for wrapper in &self.wrappers {
            wrapper.finish(stop_mode, &mut yielder)?;
        }
        Ok(())
    }

    fn output(&self) -> Vec<String> {
        self.output.lock().unwrap().clone()
    }
}

#[test]
fn finish_quiesces_the_timers_finishes_the_operator_and_runs_its_mails() {
    let mut fixture = fixture();
    fixture.finish_all(StopMode::Drain).unwrap();

    let mut expected = Vec::new();
    for index in 0..NUM_OPERATORS {
        let prefix = format!("[Operator{index}]");
        expected.extend([
            format!("{prefix}: End of input"),
            format!("{prefix}: Timer that was in mailbox before closing operator"),
            format!("{prefix}: Bye"),
            format!("{prefix}: Mail to put in mailbox when finishing operator"),
        ]);
    }
    // The head's end of input is the task's, so its first two lines are not here.
    assert_eq!(fixture.output(), expected[2..]);
    assert!(fixture.errors.lock().unwrap().is_empty());
    // The timer that was never triggered, and the ones registered after the quiesce, never ran.
    assert!(
        fixture
            .output()
            .iter()
            .all(|line| !line.contains("not triggered") && !line.contains("Timer to put"))
    );
}

#[test]
fn finishing_without_draining_still_quiesces_and_runs_the_mails() {
    let mut fixture = fixture();
    // The head ends its input (the task's call) and registers a timer that fires.
    fixture.operators[0].borrow_mut().end_input().unwrap();
    fixture.finish_all(StopMode::NoDrain).unwrap();

    // No operator finishes or ends its input, but the timer that fired still ran its callback
    // before the wrapper completed, in Flink as here.
    assert_eq!(
        fixture.output(),
        [
            "[Operator0]: End of input",
            "[Operator0]: Timer that was in mailbox before closing operator",
        ]
    );
}

/// FLINK-39481: a deferrable mail (for example a deferred watermark continuation) is executed
/// while the operator finishes, before the end of data is sent downstream.
#[test]
fn finish_executes_deferrable_mails() {
    let mut fixture = fixture();
    let executed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&executed);
    fixture
        .task
        .executor(0)
        .execute(
            MailOptions::deferrable(),
            Box::new(move |_| {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            }),
            "deferrable mail",
        )
        .unwrap();

    let mut yielder = fixture.task.yielder();
    fixture.wrappers[0]
        .finish(StopMode::Drain, &mut yielder)
        .unwrap();
    assert!(executed.load(Ordering::SeqCst));
}

#[test]
fn finishing_an_operator_with_an_exception_fails_the_wrapper() {
    struct Failing(Option<StreamOperatorStateHandler>);
    impl StreamOperator for Failing {
        fn operator_id(&self) -> OperatorId {
            OperatorId::new(1)
        }

        fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
            &mut self.0
        }

        fn finish(&mut self) -> Result<(), OperatorError> {
            Err("test exception at finishing".into())
        }
    }

    let mut task = TestTask::new();
    let wrapper = StreamOperatorWrapper::new(
        Rc::new(RefCell::new(Failing(None))),
        None,
        task.executor(i32::MAX - 1),
        true,
    );
    let error = wrapper
        .finish(StopMode::Drain, &mut task.yielder())
        .unwrap_err();
    assert!(error.to_string().contains("test exception at finishing"));
}

/// A mail that a finishing operator puts runs before the next operator finishes, and the mails
/// of the operators that follow stay in the mailbox until their turn (a higher priority hides
/// them from the operator's yield).
#[test]
fn an_operator_does_not_run_the_mails_of_the_operators_before_it() {
    let mut fixture = fixture();
    let log = Arc::clone(&fixture.output);
    // A mail of the head (priority 0) is hidden from the second operator's yield.
    let hidden = Arc::clone(&log);
    fixture
        .task
        .executor(0)
        .execute_default(
            Box::new(move |_| {
                hidden.lock().unwrap().push("head mail".to_owned());
                Ok(())
            }),
            "head mail",
        )
        .unwrap();
    let mut yielder = fixture.task.yielder();
    fixture.wrappers[1]
        .finish(StopMode::Drain, &mut yielder)
        .unwrap();
    assert!(!log.lock().unwrap().iter().any(|line| line == "head mail"));
    // The head's yield runs it.
    fixture.wrappers[0]
        .finish(StopMode::Drain, &mut yielder)
        .unwrap();
    assert!(log.lock().unwrap().iter().any(|line| line == "head mail"));
    let _ = &fixture.timer_thread;
}

/// Java's mailbox runs the finish mail at its position in the queue: a mail that was put behind
/// it runs after the finish, not before.
#[test]
fn a_mail_behind_the_finish_runs_after_the_finish() {
    let mut fixture = fixture();
    let log = Arc::clone(&fixture.output);
    let executor = fixture.task.executor(0);
    let mut inner = fixture.task.yielder();
    let mut put_behind = true;
    let mut yielder = |mailbox: &TaskMailboxExecutor| {
        // The first run of the finish step: the marker is in the mailbox already.
        if put_behind {
            put_behind = false;
            let behind = Arc::clone(&log);
            executor
                .execute_default(
                    Box::new(move |_| {
                        behind
                            .lock()
                            .unwrap()
                            .push("mail behind the finish".to_owned());
                        Ok(())
                    }),
                    "behind",
                )
                .unwrap();
        }
        inner(mailbox)
    };
    fixture.wrappers[0]
        .finish(StopMode::Drain, &mut yielder)
        .unwrap();
    assert_eq!(
        *log.lock().unwrap(),
        [
            "[Operator0]: Bye",
            "mail behind the finish",
            "[Operator0]: Mail to put in mailbox when finishing operator",
        ]
    );
}

/// A processing time service whose quiesce completes when the test says so, like a timer that is
/// still firing.
struct SlowQuiesce {
    quiesced: koral_runtime::concurrent::CompletableFuture<()>,
}

impl koral_connector_api::processing_time::ProcessingTimeService for SlowQuiesce {
    fn get_current_processing_time(&self) -> i64 {
        0
    }

    fn register_timer(
        &self,
        _timestamp: i64,
        _target: Box<dyn ProcessingTimeCallback>,
    ) -> Box<dyn koral_connector_api::processing_time::TimerHandle> {
        unreachable!("no timer is registered")
    }
}

impl ProcessingTimeService for SlowQuiesce {
    fn get_clock(&self) -> Arc<dyn koral_connector_api::util::clock::Clock> {
        unreachable!("the clock is not read")
    }

    fn schedule_at_fixed_rate(
        &self,
        _callback: Box<dyn ProcessingTimeCallback>,
        _initial_delay: i64,
        _period: i64,
    ) -> Box<dyn koral_connector_api::processing_time::TimerHandle> {
        unreachable!("no timer is scheduled")
    }

    fn schedule_with_fixed_delay(
        &self,
        _callback: Box<dyn ProcessingTimeCallback>,
        _initial_delay: i64,
        _period: i64,
    ) -> Box<dyn koral_connector_api::processing_time::TimerHandle> {
        unreachable!("no timer is scheduled")
    }

    fn quiesce(&self) -> koral_runtime::concurrent::CompletableFuture<()> {
        self.quiesced.clone()
    }
}

/// Step 1 waits for the timers that are firing, and the mailbox runs meanwhile; the operator
/// finishes only after they are done.
#[test]
fn finish_waits_for_the_timers_that_are_firing_and_runs_the_mails_meanwhile() {
    let mut task = TestTask::new();
    let log: Output = Arc::new(Mutex::new(Vec::new()));
    let quiesced = koral_runtime::concurrent::CompletableFuture::new();
    let service: Rc<dyn ProcessingTimeService> = Rc::new(SlowQuiesce {
        quiesced: quiesced.clone(),
    });
    let services = task.services_with(0, service);
    let operator = Rc::new(RefCell::new(RecordingOperator(Arc::clone(&log), None)));
    let wrapper = StreamOperatorWrapper::new(
        operator,
        services.processing_time_service,
        services.mailbox_executor,
        true,
    );

    // A mail that arrives while the wrapper waits runs before the finish: the quiesce completes
    // only after the mail ran.
    let ran = Arc::new(AtomicBool::new(false));
    let mail_log = Arc::clone(&log);
    let mail_ran = Arc::clone(&ran);
    let executor = task.executor(0);
    let releaser = std::thread::spawn(move || {
        executor
            .execute_default(
                Box::new(move |_| {
                    mail_log
                        .lock()
                        .unwrap()
                        .push("mail while waiting".to_owned());
                    mail_ran.store(true, Ordering::SeqCst);
                    Ok(())
                }),
                "while waiting",
            )
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !ran.load(Ordering::SeqCst) {
            assert!(std::time::Instant::now() < deadline, "the mail never ran");
            std::thread::sleep(Duration::from_millis(1));
        }
        quiesced.complete(());
    });
    wrapper
        .finish(StopMode::Drain, &mut task.yielder())
        .unwrap();
    releaser.join().unwrap();
    assert_eq!(*log.lock().unwrap(), ["mail while waiting", "finish"]);
}

struct RecordingOperator(Output, Option<StreamOperatorStateHandler>);

impl StreamOperator for RecordingOperator {
    fn operator_id(&self) -> OperatorId {
        OperatorId::new(1)
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        &mut self.1
    }

    fn finish(&mut self) -> Result<(), OperatorError> {
        self.0.lock().unwrap().push("finish".to_owned());
        Ok(())
    }
}

/// A closed mailbox cannot take the marker: the finish fails with the mailbox's error.
#[test]
fn finishing_on_a_closed_mailbox_fails() {
    let mut task = TestTask::new();
    let log: Output = Arc::new(Mutex::new(Vec::new()));
    let wrapper = StreamOperatorWrapper::new(
        Rc::new(RefCell::new(RecordingOperator(Arc::clone(&log), None))),
        None,
        task.executor(0),
        true,
    );
    task.mailbox().close();
    let error = wrapper
        .finish(StopMode::Drain, &mut task.yielder())
        .unwrap_err();
    assert!(
        error.to_string().contains("required to be in state OPEN"),
        "{error}"
    );
    assert!(log.lock().unwrap().is_empty());
}

/// A mail that runs while an operator finishes can call into the chain again: no borrow is held
/// across the yield.
#[test]
fn a_mail_that_runs_during_the_finish_can_notify_the_wrapper_again() {
    let mut fixture = fixture();
    let wrapper = Rc::new(fixture.wrappers.remove(0));
    // A timer of operator 0 whose callback notifies the same wrapper when it runs.
    struct Notifying(Rc<StreamOperatorWrapper>);
    impl ProcessingTimeCallback for Notifying {
        fn on_processing_time(&mut self, _: i64) {
            self.0.notify_checkpoint_complete(5).unwrap();
        }
    }
    fixture.operators[0]
        .borrow()
        .service
        .register_timer(0, Box::new(Notifying(Rc::clone(&wrapper))));
    fixture.timer_thread.advance(Duration::from_millis(1));

    let mut yielder = fixture.task.yielder();
    wrapper.finish(StopMode::Drain, &mut yielder).unwrap();
    drop(yielder);
    assert_eq!(
        fixture.output(),
        [
            "[Operator0]: completed 5",
            "[Operator0]: Bye",
            "[Operator0]: Mail to put in mailbox when finishing operator",
        ]
    );
}
