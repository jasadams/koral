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
// streaming/runtime/tasks/ProcessingTimeServiceImplTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Ported tests of `ProcessingTimeServiceImpl`, with the task's mailbox.
//!
//! Flink's test passes the identity as the callback wrapper, so a callback runs on the timer
//! thread and may block it. Here the callback is the operator's and runs on the task thread (the
//! test thread), through the mailbox, so the timer thread only puts a mail; the tests that keep
//! a timer thread busy to hold up `quiesce` (`testQuiesce`) therefore assert the same life cycle
//! from the mailbox's side: a mail that was put before the quiesce still runs, and a timer that
//! has not fired never does.

use koral_connector_api::processing_time::{ProcessingTimeCallback, ProcessingTimeService as _};
use koral_runtime::operators::OperatorError;
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::tasks::mailbox::{MailboxExecutor, TaskMailbox};
use koral_runtime::tasks::{
    ExceptionHandler, ProcessingTimeServiceImpl, ScheduledExecutorService,
    SystemProcessingTimeService, TaskContext, TimerCallbacks, TimerService,
};
use koral_runtime::test_utils::ManualScheduledExecutor;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

struct Context {
    callbacks: Rc<TimerCallbacks>,
}

impl TaskContext for Context {
    fn invoke_processing_time_callback(&mut self, timer_id: u64, timestamp: i64) {
        self.callbacks.fire(timer_id, timestamp);
    }

    fn trigger_checkpoint_in_mailbox(
        &mut self,
        _: koral_runtime::checkpoint::CheckpointMetaData,
    ) -> Result<bool, OperatorError> {
        unreachable!("no checkpoint")
    }

    fn notify_checkpoint_complete_in_mailbox(&mut self, _: i64) -> Result<(), OperatorError> {
        unreachable!("no checkpoint")
    }

    fn notify_checkpoint_aborted_in_mailbox(
        &mut self,
        _: i64,
        _: i64,
    ) -> Result<(), OperatorError> {
        unreachable!("no checkpoint")
    }

    fn dispatch_operator_event_in_mailbox(
        &mut self,
        _: koral_runtime::jobgraph::OperatorId,
        _: Box<dyn koral_runtime::coordination::OperatorEvent>,
    ) -> Result<(), OperatorError> {
        unreachable!("no coordinator")
    }

    fn process_input(
        &mut self,
        _: &koral_runtime::tasks::mailbox::MailboxController<dyn TaskContext>,
    ) -> Result<(), OperatorError> {
        unreachable!("no input")
    }
}

struct Fixture {
    manual: Arc<ManualScheduledExecutor>,
    timer_service: Arc<SystemProcessingTimeService>,
    errors: Arc<Mutex<Vec<String>>>,
    mailbox: Arc<TaskMailbox<dyn TaskContext>>,
    executor: MailboxExecutor<dyn TaskContext>,
    context: Context,
    service: ProcessingTimeServiceImpl,
}

fn fixture() -> Fixture {
    let manual = ManualScheduledExecutor::new();
    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&errors);
    let handler: ExceptionHandler = Arc::new(move |error: OperatorError| {
        sink.lock().unwrap().push(error.to_string());
    });
    let executor: Arc<dyn ScheduledExecutorService> = Arc::clone(&manual) as _;
    let timer_service = Arc::new(SystemProcessingTimeService::new(executor, handler));
    let mailbox = Arc::new(TaskMailbox::<dyn TaskContext>::for_current_thread());
    let mailbox_executor = MailboxExecutor::new(Arc::clone(&mailbox), 0);
    let callbacks = TimerCallbacks::new();
    Fixture {
        service: ProcessingTimeServiceImpl::new(
            Arc::clone(&timer_service) as Arc<dyn TimerService>,
            Rc::clone(&callbacks),
            mailbox_executor.clone(),
        ),
        manual,
        timer_service,
        errors,
        mailbox,
        executor: mailbox_executor,
        context: Context { callbacks },
    }
}

impl Fixture {
    /// Runs the mails the timer thread put, on this thread, as the task's mailbox loop does.
    fn run_mails(&mut self) -> usize {
        let mut ran = 0;
        while self
            .executor
            .try_yield(&mut self.context)
            .expect("a mail ran")
        {
            ran += 1;
        }
        ran
    }
}

/// The runs of a callback: the time it was called for and the thread that ran it.
type Runs = Rc<RefCell<Vec<(i64, thread::ThreadId)>>>;

/// A callback that counts, and records the thread that ran it.
struct Counting {
    runs: Runs,
}

impl ProcessingTimeCallback for Counting {
    fn on_processing_time(&mut self, timestamp: i64) {
        self.runs
            .borrow_mut()
            .push((timestamp, thread::current().id()));
    }
}

fn counting() -> (Counting, Runs) {
    let runs = Rc::new(RefCell::new(Vec::new()));
    (
        Counting {
            runs: Rc::clone(&runs),
        },
        runs,
    )
}

#[test]
fn timer_registration_and_cancellation() {
    let mut fixture = fixture();

    // registerTimer() and its cancellation.
    let (callback, runs) = counting();
    let never_fired = fixture.service.register_timer(i64::MAX, Box::new(callback));
    assert_eq!(fixture.timer_service.get_num_tasks_scheduled(), 1);
    assert!(never_fired.cancel());
    assert!(never_fired.is_cancelled());
    assert_eq!(fixture.timer_service.get_num_tasks_scheduled(), 0);
    assert!(runs.borrow().is_empty());

    let (callback, fired_runs) = counting();
    let fired = fixture.service.register_timer(0, Box::new(callback));
    fixture.manual.advance(Duration::from_millis(1));
    assert_eq!(fixture.run_mails(), 1);
    assert_eq!(fired_runs.borrow().len(), 1);
    assert!(!fired.is_cancelled());

    // scheduleAtFixedRate() and its cancellation.
    let (callback, periodic_runs) = counting();
    let periodic = fixture
        .service
        .schedule_at_fixed_rate(Box::new(callback), 0, i64::MAX);
    fixture.manual.advance(Duration::from_millis(1));
    fixture.run_mails();
    assert_eq!(periodic_runs.borrow().len(), 1);
    assert!(periodic.cancel());
    assert!(periodic.is_cancelled());
}

#[test]
fn a_callback_runs_on_the_task_thread_not_the_timer_thread() {
    let mut fixture = fixture();
    let (callback, runs) = counting();
    fixture.service.register_timer(0, Box::new(callback));

    // The timer thread fires it.
    let manual = Arc::clone(&fixture.manual);
    let timer_thread = thread::spawn(move || {
        manual.advance(Duration::from_millis(1));
        thread::current().id()
    })
    .join()
    .unwrap();
    // It has only put a mail: the callback has not run.
    assert!(runs.borrow().is_empty());
    assert!(fixture.mailbox.size() == 1);

    fixture.run_mails();
    let runs = runs.borrow();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].1, thread::current().id());
    assert_ne!(runs[0].1, timer_thread);
}

#[test]
fn quiesce_when_no_timers_run_completes_at_once() {
    let fixture = fixture();
    assert!(fixture.service.quiesce().is_done());
}

#[test]
fn a_quiesced_service_registers_nothing_and_its_pending_timers_do_not_fire() {
    let mut fixture = fixture();
    let (callback, runs) = counting();
    fixture.service.register_timer(10, Box::new(callback));

    let quiesced = fixture.service.quiesce();
    assert!(quiesced.is_done());

    // The registrations return handles that never fire, and nothing is queued for them.
    let (callback, late_runs) = counting();
    let late = fixture.service.register_timer(0, Box::new(callback));
    assert!(!late.is_cancelled());
    let (callback, late_periodic) = counting();
    let _periodic = fixture
        .service
        .schedule_at_fixed_rate(Box::new(callback), 0, 1);
    let (callback, late_delay) = counting();
    let _delayed = fixture
        .service
        .schedule_with_fixed_delay(Box::new(callback), 0, 1);

    // The timer registered before the quiesce was queued with the timer service, which the
    // task quiesces as well; the service's own quiesce prevents it from putting a mail.
    fixture.manual.advance(Duration::from_millis(100));
    assert_eq!(fixture.run_mails(), 0);
    assert!(runs.borrow().is_empty());
    assert!(late_runs.borrow().is_empty());
    assert!(late_periodic.borrow().is_empty());
    assert!(late_delay.borrow().is_empty());
    assert!(fixture.errors.lock().unwrap().is_empty());
}

#[test]
fn a_mail_put_before_the_quiesce_still_runs() {
    let mut fixture = fixture();
    let (callback, runs) = counting();
    fixture.service.register_timer(0, Box::new(callback));
    fixture.manual.advance(Duration::from_millis(1));
    // The timer fired and put its mail.
    assert_eq!(fixture.mailbox.size(), 1);

    assert!(fixture.service.quiesce().is_done());
    // Quiescing does not take the mail back: finishing an operator waits for the mails the
    // timers already put.
    fixture.run_mails();
    assert_eq!(runs.borrow().len(), 1);
}

#[test]
fn a_cancelled_timer_whose_mail_is_in_flight_still_runs_once_and_is_dropped() {
    let mut fixture = fixture();
    let (callback, runs) = counting();
    let handle = fixture
        .service
        .schedule_at_fixed_rate(Box::new(callback), 0, 10);
    fixture.manual.advance(Duration::from_millis(1));
    assert_eq!(fixture.mailbox.size(), 1);
    assert_eq!(fixture.context.callbacks.len(), 1);

    // As in Flink, cancelling does not take back the mail that is already in the mailbox.
    handle.cancel();
    assert_eq!(fixture.context.callbacks.len(), 1);
    fixture.run_mails();
    assert_eq!(runs.borrow().len(), 1);
    // No more mail is coming: the callback is dropped.
    assert!(fixture.context.callbacks.is_empty());

    fixture.manual.advance(Duration::from_millis(100));
    assert_eq!(fixture.run_mails(), 0);
    assert_eq!(runs.borrow().len(), 1);
}

#[test]
fn a_cancelled_timer_with_no_mail_in_flight_is_dropped_at_once() {
    let fixture = fixture();
    let (callback, _runs) = counting();
    let handle = fixture
        .service
        .schedule_at_fixed_rate(Box::new(callback), 1000, 10);
    assert_eq!(fixture.context.callbacks.len(), 1);
    assert!(handle.cancel());
    assert!(fixture.context.callbacks.is_empty());
}

#[test]
fn a_one_shot_timer_is_dropped_when_it_fires() {
    let mut fixture = fixture();
    let (callback, runs) = counting();
    fixture.service.register_timer(0, Box::new(callback));
    assert_eq!(fixture.context.callbacks.len(), 1);
    fixture.manual.advance(Duration::from_millis(1));
    fixture.run_mails();
    assert_eq!(runs.borrow().len(), 1);
    assert!(fixture.context.callbacks.is_empty());
}

#[test]
fn a_timer_fired_on_a_closed_mailbox_reports_the_rejection() {
    let fixture = fixture();
    let (callback, runs) = counting();
    fixture.service.register_timer(0, Box::new(callback));
    // The task closed its mailbox: the timer thread cannot put a mail.
    fixture.mailbox.close();
    fixture.manual.advance(Duration::from_millis(1));
    assert!(runs.borrow().is_empty());
    let errors = fixture.errors.lock().unwrap().clone();
    assert_eq!(errors.len(), 1);
    assert!(
        errors[0].contains("required to be in state OPEN"),
        "{errors:?}"
    );
}

#[test]
fn the_clock_and_the_current_time_are_the_timer_services() {
    let fixture = fixture();
    let first = fixture.service.get_current_processing_time();
    let clock_time = fixture.service.get_clock().absolute_time_millis();
    assert!(clock_time >= first);
    assert!(clock_time - first < 1000);
}

#[test]
fn timers_of_two_services_share_the_task_registry_without_mixing_up() {
    let mut fixture = fixture();
    let second = ProcessingTimeServiceImpl::new(
        Arc::clone(&fixture.timer_service) as Arc<dyn TimerService>,
        Rc::clone(&fixture.context.callbacks),
        fixture.executor.clone(),
    );
    let (first_callback, first_runs) = counting();
    let (second_callback, second_runs) = counting();
    fixture.service.register_timer(0, Box::new(first_callback));
    second.register_timer(0, Box::new(second_callback));

    // Quiescing one service does not stop the other's timers.
    assert!(second.quiesce().is_done());
    fixture.manual.advance(Duration::from_millis(1));
    fixture.run_mails();
    assert_eq!(first_runs.borrow().len(), 1);
    assert!(second_runs.borrow().is_empty());
}

#[test]
fn many_timers_fire_in_order_from_the_timer_thread() {
    let mut fixture = fixture();
    let order = Rc::new(RefCell::new(Vec::new()));
    struct Ordered(usize, Rc<RefCell<Vec<usize>>>);
    impl ProcessingTimeCallback for Ordered {
        fn on_processing_time(&mut self, _: i64) {
            self.1.borrow_mut().push(self.0);
        }
    }
    let base = fixture.service.get_current_processing_time();
    for index in (0..5).rev() {
        fixture.service.register_timer(
            base + 10 * i64::try_from(index).unwrap(),
            Box::new(Ordered(index, Rc::clone(&order))),
        );
    }
    let counter = Arc::new(AtomicUsize::new(0));
    let manual = Arc::clone(&fixture.manual);
    let seen = Arc::clone(&counter);
    thread::spawn(move || {
        manual.advance(Duration::from_millis(100));
        seen.fetch_add(1, Ordering::SeqCst);
    })
    .join()
    .unwrap();
    fixture.run_mails();
    assert_eq!(*order.borrow(), vec![0, 1, 2, 3, 4]);
}

/// Flink runs a mail that the timer thread puts after the cancel; here the registry no longer
/// holds the callback (the documented difference), and a mail for a timer it never knew is a
/// no-op, as is a second one.
#[test]
fn a_mail_for_a_dropped_callback_is_skipped() {
    let fixture = fixture();
    let (callback, runs) = counting();
    let handle = fixture
        .service
        .schedule_at_fixed_rate(Box::new(callback), 1000, 10);
    assert!(handle.cancel());
    assert!(fixture.context.callbacks.is_empty());
    // A mail of the cancelled timer that arrives anyway runs nothing.
    fixture.context.callbacks.fire(0, 5);
    fixture.context.callbacks.fire(0, 6);
    assert!(runs.borrow().is_empty());
}

#[test]
fn clearing_the_registry_drops_the_callbacks_that_nothing_else_would() {
    let fixture = fixture();
    let (callback, runs) = counting();
    let _periodic = fixture
        .service
        .schedule_at_fixed_rate(Box::new(callback), 1000, 10);
    let (callback, _more) = counting();
    fixture.service.register_timer(i64::MAX, Box::new(callback));
    assert_eq!(fixture.context.callbacks.len(), 2);

    // A quiesce drops the timers in the executor without a word, so the callbacks stay until the
    // task clears them.
    fixture.timer_service.quiesce().get().unwrap();
    assert_eq!(fixture.context.callbacks.len(), 2);

    fixture.context.callbacks.clear();
    assert!(fixture.context.callbacks.is_empty());
    assert!(runs.borrow().is_empty());
    // The runs list is the only owner of the counter now: the callback itself is gone.
    assert_eq!(Rc::strong_count(&runs), 1);
}
