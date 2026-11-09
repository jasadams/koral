//! The job's real threads: the executor thread the composition root injects through the
//! runtime's traits, and the runtime's timer service and mailbox running on real threads.

use koral::ExecutorThread;
use koral_connector_api::processing_time::{ProcessingTimeCallback, ProcessingTimeService as _};
use koral_runtime::coordination::{CoordinatorExecutor, Timer};
use koral_runtime::executor_notifier::{Executor, ScheduledExecutor};
use koral_runtime::operators::OperatorError;
use koral_runtime::processing_time::ProcessingTimeService as _;
use koral_runtime::tasks::mailbox::{MailboxExecutor, TaskMailbox};
use koral_runtime::tasks::{
    ExceptionHandler, ProcessingTimeServiceImpl, ScheduledExecutorService,
    SystemProcessingTimeService, TaskContext, TimerCallbacks, TimerService,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type Failures = Arc<Mutex<Vec<String>>>;

fn thread(name: &'static str) -> (Arc<ExecutorThread>, Failures) {
    let failures: Failures = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&failures);
    (
        ExecutorThread::spawn(
            name,
            Arc::new(move |cause| sink.lock().unwrap().push(cause)),
        ),
        failures,
    )
}

#[test]
fn work_runs_in_order_on_the_thread_and_nowhere_else() {
    let (executor, _) = thread("test");
    let seen = Arc::new(Mutex::new(Vec::new()));
    for n in 0..3 {
        let (seen, probe) = (Arc::clone(&seen), Arc::clone(&executor));
        Executor::execute(
            &*executor,
            Box::new(move || {
                assert!(probe.is_current_thread());
                seen.lock().unwrap().push(n);
            }),
        );
    }
    assert!(!executor.is_current_thread());
    let answer = executor.call(|| 7);
    assert_eq!(answer, Some(7));
    assert_eq!(*seen.lock().unwrap(), [0, 1, 2]);
    assert_eq!(executor.name(), "test");
    executor.shutdown_and_join();
    assert!(executor.is_terminated());
}

#[test]
fn a_periodic_task_repeats_until_the_thread_shuts_down() {
    let (executor, _) = thread("test");
    let runs = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&runs);
    ScheduledExecutor::schedule_at_fixed_rate(
        &*executor,
        Duration::from_millis(10),
        Duration::from_millis(10),
        Box::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while runs.load(Ordering::SeqCst) < 3 {
        assert!(Instant::now() < deadline, "the task did not repeat");
        std::thread::sleep(Duration::from_millis(5));
    }
    executor.shutdown_and_join();
    let after = runs.load(Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        runs.load(Ordering::SeqCst),
        after,
        "a stopped thread runs nothing"
    );
}

#[test]
fn a_one_shot_timer_fires_once_after_its_delay_and_a_cancelled_one_never() {
    let (executor, _) = thread("test");
    let fired = Arc::new(AtomicUsize::new(0));
    let (first, second) = (Arc::clone(&fired), Arc::clone(&fired));
    let start = Instant::now();
    Timer::schedule_once(
        &*executor,
        Duration::from_millis(40),
        Box::new(move || {
            first.fetch_add(1, Ordering::SeqCst);
        }),
    );
    let cancelled = ScheduledExecutorService::schedule(
        &*executor,
        Duration::from_millis(40),
        Box::new(move || {
            second.fetch_add(100, Ordering::SeqCst);
        }),
    )
    .unwrap();
    assert_eq!(executor.queue_size(), 2);
    assert!(cancelled.cancel());
    assert!(cancelled.is_cancelled());
    assert_eq!(executor.queue_size(), 1);
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(fired.load(Ordering::SeqCst), 1);
    assert!(start.elapsed() >= Duration::from_millis(40));
    executor.shutdown_and_join();
}

#[test]
fn a_panic_is_reported_as_the_failure_of_the_thread_and_the_thread_goes_on() {
    let (executor, failures) = thread("coordinator");
    Executor::execute(&*executor, Box::new(|| panic!("the coordinator failed")));
    assert_eq!(executor.call(|| 1), Some(1));
    let failures = failures.lock().unwrap().clone();
    assert_eq!(failures.len(), 1);
    assert!(failures[0].contains("coordinator"), "{failures:?}");
    assert!(
        failures[0].contains("the coordinator failed"),
        "{failures:?}"
    );
    executor.shutdown_and_join();
}

#[test]
fn shutdown_drops_the_timed_tasks_cancels_their_futures_and_completes_the_termination() {
    let (executor, _) = thread("test");
    let future = ScheduledExecutorService::schedule(
        &*executor,
        Duration::from_secs(3600),
        Box::new(|| unreachable!("the task is dropped")),
    )
    .unwrap();
    let termination = executor.termination();
    ScheduledExecutorService::shutdown(&*executor);
    assert!(future.is_cancelled());
    assert!(
        ScheduledExecutorService::schedule(&*executor, Duration::ZERO, Box::new(|| {})).is_err()
    );
    assert!(executor.await_termination(Duration::from_secs(10)));
    assert!(termination.is_done());
    executor.shutdown_and_join();
}

/// The timer service on a real timer thread, with a mailbox on this thread: a timer fires on the
/// timer thread, which only puts a mail; the callback runs here, in the mailbox.
#[test]
fn a_timer_fires_on_the_timer_thread_and_its_callback_runs_on_the_mailbox_thread() {
    struct Context(Rc<TimerCallbacks>);
    use std::rc::Rc;
    impl TaskContext for Context {
        fn invoke_processing_time_callback(&mut self, timer_id: u64, timestamp: i64) {
            self.0.fire(timer_id, timestamp);
        }

        fn trigger_checkpoint_in_mailbox(
            &mut self,
            _: koral_runtime::checkpoint::CheckpointMetaData,
        ) -> Result<bool, OperatorError> {
            unreachable!()
        }

        fn notify_checkpoint_complete_in_mailbox(&mut self, _: i64) -> Result<(), OperatorError> {
            unreachable!()
        }

        fn notify_checkpoint_aborted_in_mailbox(
            &mut self,
            _: i64,
            _: i64,
        ) -> Result<(), OperatorError> {
            unreachable!()
        }

        fn dispatch_operator_event_in_mailbox(
            &mut self,
            _: koral_runtime::jobgraph::OperatorId,
            _: Box<dyn koral_runtime::coordination::OperatorEvent>,
        ) -> Result<(), OperatorError> {
            unreachable!()
        }

        fn process_input(
            &mut self,
            _: &koral_runtime::tasks::mailbox::MailboxController<dyn TaskContext>,
        ) -> Result<(), OperatorError> {
            unreachable!()
        }
    }

    struct Recorder(Arc<Mutex<Vec<std::thread::ThreadId>>>);
    impl ProcessingTimeCallback for Recorder {
        fn on_processing_time(&mut self, _: i64) {
            self.0.lock().unwrap().push(std::thread::current().id());
        }
    }

    let (timer_thread, _) = thread("timer");
    let errors: Failures = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&errors);
    let handler: ExceptionHandler = Arc::new(move |error: OperatorError| {
        sink.lock().unwrap().push(error.to_string());
    });
    let timers = Arc::new(SystemProcessingTimeService::new(
        Arc::clone(&timer_thread) as Arc<dyn ScheduledExecutorService>,
        handler,
    ));
    let mailbox = Arc::new(TaskMailbox::<dyn TaskContext>::for_current_thread());
    let callbacks = TimerCallbacks::new();
    let service = ProcessingTimeServiceImpl::new(
        Arc::clone(&timers) as Arc<dyn TimerService>,
        Rc::clone(&callbacks),
        MailboxExecutor::new(Arc::clone(&mailbox), 0),
    );
    let ran_on = Arc::new(Mutex::new(Vec::new()));
    service.register_timer(
        timers.get_current_processing_time(),
        Box::new(Recorder(Arc::clone(&ran_on))),
    );

    // The timer thread puts the mail; this thread runs it.
    let mut context = Context(callbacks);
    let mail = mailbox.take(0).expect("the timer thread put a mail");
    mail.run(&mut context).unwrap();
    assert_eq!(*ran_on.lock().unwrap(), [std::thread::current().id()]);

    // Quiescing waits for the timer thread's running timers and completes.
    assert!(
        service
            .quiesce()
            .get_timeout(Duration::from_secs(10))
            .is_ok()
    );
    timers.shutdown_service();
    assert!(timers.is_terminated());
    timer_thread.shutdown_and_join();
    assert!(errors.lock().unwrap().is_empty());
}
