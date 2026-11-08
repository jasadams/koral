//! The loop-driven executors, timer and processing-time service.

use koral::{LoopExecutor, LoopProcessingTime, LoopTimer};
use koral_connector_api::processing_time::{ProcessingTimeCallback, ProcessingTimeService};
use koral_runtime::coordination::{CoordinatorExecutor, Timer};
use koral_runtime::executor_notifier::{Executor, ScheduledExecutor};
use koral_runtime::processing_time::ProcessingTimeService as RuntimeTime;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[test]
fn the_executor_runs_queued_work_in_order_as_its_own_thread_and_only_when_asked() {
    let executor = LoopExecutor::new("test");
    let seen = Arc::new(Mutex::new(Vec::new()));
    for n in 0..3 {
        let (seen, probe) = (Arc::clone(&seen), Arc::clone(&executor));
        executor.execute(Box::new(move || {
            assert!(probe.is_current_thread());
            seen.lock().unwrap().push(n);
        }));
    }
    assert!(seen.lock().unwrap().is_empty());
    assert!(!executor.is_current_thread());
    executor.run_all();
    assert_eq!(*seen.lock().unwrap(), [0, 1, 2]);
    assert_eq!(executor.name(), "test");
}

#[test]
fn a_periodic_task_runs_once_its_period_elapsed_and_not_before() {
    let executor = LoopExecutor::new("test");
    let runs = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&runs);
    executor.schedule_at_fixed_rate(
        Duration::from_millis(40),
        Duration::from_millis(40),
        Box::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }),
    );
    executor.run_due_periodic();
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    std::thread::sleep(Duration::from_millis(60));
    executor.run_due_periodic();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    executor.run_due_periodic();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[test]
fn the_timer_runs_a_task_only_after_its_delay() {
    let timer = LoopTimer::new();
    let ran = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&ran);
    timer.schedule_once(
        Duration::from_millis(40),
        Box::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }),
    );
    timer.run_due();
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    std::thread::sleep(Duration::from_millis(60));
    timer.run_due();
    timer.run_due();
    assert_eq!(ran.load(Ordering::SeqCst), 1);
}

struct Count(Arc<AtomicUsize>);

impl ProcessingTimeCallback for Count {
    fn on_processing_time(&mut self, _timestamp: i64) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn processing_time_timers_fire_when_due_cancel_and_stop_at_quiesce() {
    let service = LoopProcessingTime::new();
    let fired = Arc::new(AtomicUsize::new(0));
    let now = service.get_current_processing_time();

    service.register_timer(now - 1, Box::new(Count(Arc::clone(&fired))));
    let cancelled = service.register_timer(now - 1, Box::new(Count(Arc::clone(&fired))));
    assert!(cancelled.cancel());
    assert!(cancelled.is_cancelled());
    service.register_timer(now + 3_600_000, Box::new(Count(Arc::clone(&fired))));
    service.fire_due();
    assert_eq!(
        fired.load(Ordering::SeqCst),
        1,
        "only the due, uncancelled timer fires"
    );

    let periodic = service.schedule_at_fixed_rate(Box::new(Count(Arc::clone(&fired))), 0, 5);
    std::thread::sleep(Duration::from_millis(20));
    service.fire_due();
    let after_first = fired.load(Ordering::SeqCst);
    assert!(after_first >= 2);
    assert!(periodic.cancel());
    std::thread::sleep(Duration::from_millis(20));
    service.fire_due();
    assert_eq!(
        fired.load(Ordering::SeqCst),
        after_first,
        "a cancelled periodic timer stops"
    );

    service.quiesce();
    service.register_timer(now - 1, Box::new(Count(Arc::clone(&fired))));
    service.fire_due();
    assert_eq!(
        fired.load(Ordering::SeqCst),
        after_first,
        "nothing fires after quiesce"
    );
}
