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
// streaming/runtime/tasks/SystemProcessingTimeServiceTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Ported tests of `SystemProcessingTimeService`.
//!
//! The executor is the runtime's `ManualScheduledExecutor` (virtual time, tasks run by
//! `advance` on the calling thread), because this crate creates no thread: the real timer
//! thread is the composition root's, and its tests are in `koral`. The ported behaviours are
//! the service's: its life cycle, its status checks, the timestamps it passes and the failures it
//! reports. Differences from Flink's tests:
//!
//! - Wall-clock anchoring: the timestamps of the fixed-rate task are checked against the
//!   registration time and the period exactly, as virtual time makes them exact; the fixed-delay
//!   task is checked against the real time at the end of the previous run.
//! - `testImmediateShutdown` asserts that a running timer is interrupted. A Rust thread is not
//!   interrupted: the test asserts that the running timer keeps running and is reported nowhere.

use koral_connector_api::util::clock::{Clock, SystemClock};
use koral_runtime::operators::OperatorError;
use koral_runtime::tasks::{
    ExceptionHandler, NeverCompleteFuture, ScheduledExecutorService, ScheduledFuture,
    SystemProcessingTimeService, TimerService, get_processing_time_delay,
};
use koral_runtime::test_utils::ManualScheduledExecutor;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

type Errors = Arc<Mutex<Vec<String>>>;

struct Fixture {
    manual: Arc<ManualScheduledExecutor>,
    service: Arc<SystemProcessingTimeService>,
    errors: Errors,
}

fn fixture() -> Fixture {
    let manual = ManualScheduledExecutor::new();
    let errors: Errors = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&errors);
    let handler: ExceptionHandler = Arc::new(move |error: OperatorError| {
        sink.lock().unwrap().push(error.to_string());
    });
    let executor: Arc<dyn ScheduledExecutorService> = Arc::clone(&manual) as _;
    Fixture {
        service: Arc::new(SystemProcessingTimeService::new(executor, handler)),
        manual,
        errors,
    }
}

fn now() -> i64 {
    SystemClock::new().absolute_time_millis()
}

#[test]
fn schedule_at_fixed_rate_passes_the_expected_timestamps() {
    const INITIAL_DELAY: i64 = 10;
    const PERIOD: i64 = 10;
    let fixture = fixture();
    let timestamps = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&timestamps);
    let before = now();
    fixture.service.schedule_at_fixed_rate(
        Box::new(move |timestamp| {
            sink.lock().unwrap().push(timestamp);
            Ok(())
        }),
        INITIAL_DELAY,
        PERIOD,
    );
    let after = now();

    fixture.manual.advance(Duration::from_millis(10));
    fixture.manual.advance(Duration::from_millis(10));
    fixture.manual.advance(Duration::from_millis(10));

    let timestamps = timestamps.lock().unwrap().clone();
    assert_eq!(timestamps.len(), 3);
    // The first is the registration time plus the initial delay; each later one adds the period.
    assert!(timestamps[0] >= before + INITIAL_DELAY && timestamps[0] <= after + INITIAL_DELAY);
    assert_eq!(timestamps[1], timestamps[0] + PERIOD);
    assert_eq!(timestamps[2], timestamps[1] + PERIOD);
    assert!(fixture.errors.lock().unwrap().is_empty());
}

#[test]
fn schedule_with_fixed_delay_adds_the_period_to_the_end_of_the_previous_run() {
    const PERIOD: i64 = 10;
    let fixture = fixture();
    let runs = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&runs);
    fixture.service.schedule_with_fixed_delay(
        Box::new(move |timestamp| {
            sink.lock().unwrap().push((timestamp, now()));
            Ok(())
        }),
        10,
        PERIOD,
    );
    for _ in 0..3 {
        fixture.manual.advance(Duration::from_millis(10));
        // Real time passes between the runs, as the fixed delay is real time.
        thread::sleep(Duration::from_millis(15));
    }
    let runs = runs.lock().unwrap().clone();
    assert_eq!(runs.len(), 3);
    for pair in runs.windows(2) {
        let (_, previous_end) = pair[0];
        let (timestamp, _) = pair[1];
        // The next timestamp is the end of the previous run plus the period: never earlier, and
        // later only by the time the service takes between the callback's return and its own
        // clock read.
        assert!(
            timestamp >= previous_end + PERIOD && timestamp <= previous_end + PERIOD + 500,
            "timestamp {timestamp} is not about {previous_end} + {PERIOD}"
        );
    }
    assert!(fixture.errors.lock().unwrap().is_empty());
}

/// Quiescing, and awaiting the termination, cancels the future of a fixed-rate task.
#[test]
fn quiesce_cancels_a_scheduled_at_fixed_rate_future() {
    let fixture = fixture();
    let future = fixture
        .service
        .schedule_at_fixed_rate(Box::new(|_| Ok(())), 0, 10);
    assert!(!future.is_done());

    // This cancels the future.
    fixture
        .service
        .quiesce()
        .get_timeout(Duration::from_secs(10))
        .unwrap();
    assert!(future.is_cancelled());

    // A task scheduled while quiesced never runs, and is not an error.
    let after =
        fixture
            .service
            .schedule_at_fixed_rate(Box::new(|_| Err("Test exception.".into())), 0, 100);
    assert!(!after.is_done());
    assert_eq!(fixture.service.get_num_tasks_scheduled(), 0);
    fixture.manual.advance(Duration::from_millis(500));
    assert!(fixture.errors.lock().unwrap().is_empty());
}

/// A timer that runs is not interrupted by a shutdown; Flink interrupts it.
#[test]
fn shutdown_service_leaves_a_running_timer_running_and_rejects_new_timers() {
    let fixture = fixture();
    assert!(!fixture.service.is_terminated());
    let (started, started_receiver) = mpsc::channel();
    let (release, release_receiver) = mpsc::channel::<()>();
    let release_receiver = Mutex::new(release_receiver);
    let finished = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&finished);

    // The task fires at once and waits to be released.
    fixture.service.register_timer(
        now(),
        Box::new(move |_| {
            started.send(()).unwrap();
            release_receiver.lock().unwrap().recv().unwrap();
            done.store(true, Ordering::SeqCst);
            Ok(())
        }),
    );
    let manual = Arc::clone(&fixture.manual);
    let runner = thread::spawn(move || manual.advance(Duration::from_millis(5)));
    started_receiver.recv().unwrap();

    fixture.service.shutdown_service();
    assert!(fixture.service.is_terminated());
    assert_eq!(fixture.service.get_num_tasks_scheduled(), 0);

    let rejected = catch_unwind(AssertUnwindSafe(|| {
        fixture
            .service
            .register_timer(now() + 1000, Box::new(|_| panic!("should not be called")))
    }));
    assert_eq!(
        panic_message(rejected.err().expect("a registration is rejected")),
        "Timer service is shut down"
    );
    let rejected = catch_unwind(AssertUnwindSafe(|| {
        fixture
            .service
            .schedule_at_fixed_rate(Box::new(|_| panic!("should not be called")), 0, 100)
    }));
    assert_eq!(
        panic_message(rejected.err().expect("a registration is rejected")),
        "Timer service is shut down"
    );

    // The timer was not interrupted: it finishes when released, and nothing is reported.
    assert!(!finished.load(Ordering::SeqCst));
    release.send(()).unwrap();
    runner.join().unwrap();
    assert!(finished.load(Ordering::SeqCst));
    assert!(fixture.errors.lock().unwrap().is_empty());
}

#[test]
fn quiescing_waits_for_the_timer_that_runs_and_drops_the_others() {
    let fixture = fixture();
    let (started, started_receiver) = mpsc::channel();
    let lock = Arc::new(Mutex::new(()));
    let held = Arc::clone(&lock);
    fixture.service.register_timer(
        fixture.service.get_current_processing_time() + 20,
        Box::new(move |_| {
            let _scope = held.lock().unwrap();
            started.send(()).unwrap();
            // Delay a bit before leaving the method.
            thread::sleep(Duration::from_millis(5));
            Ok(())
        }),
    );
    let manual = Arc::clone(&fixture.manual);
    let runner = thread::spawn(move || manual.advance(Duration::from_millis(25)));

    // After the task triggered, the timer is shut down cleanly, waiting for the task to finish.
    started_receiver.recv().unwrap();
    fixture
        .service
        .quiesce()
        .get_timeout(Duration::from_secs(10))
        .unwrap();

    // The lock is free at once: the task must have left by now.
    assert!(lock.try_lock().is_ok());
    runner.join().unwrap();

    // More tasks can be scheduled; they never run.
    let future = fixture.service.register_timer(
        fixture.service.get_current_processing_time() - 5,
        Box::new(|_| Err("test".into())),
    );
    assert!(!future.is_done());
    assert_eq!(fixture.service.get_num_tasks_scheduled(), 0);

    // No asynchronous error was reported: the new timer did not run.
    fixture.manual.advance(Duration::from_millis(50));
    assert!(fixture.errors.lock().unwrap().is_empty());
}

#[test]
fn a_cancelled_future_leaves_the_queue() {
    let fixture = fixture();
    assert_eq!(fixture.service.get_num_tasks_scheduled(), 0);

    let future = fixture
        .service
        .register_timer(now() + 100_000_000, Box::new(|_| Ok(())));
    assert_eq!(fixture.service.get_num_tasks_scheduled(), 1);
    assert!(future.cancel());
    assert_eq!(fixture.service.get_num_tasks_scheduled(), 0);

    let future = fixture
        .service
        .schedule_at_fixed_rate(Box::new(|_| Ok(())), 10_000_000_000, 50);
    assert_eq!(fixture.service.get_num_tasks_scheduled(), 1);
    assert!(future.cancel());
    assert_eq!(fixture.service.get_num_tasks_scheduled(), 0);
    assert!(fixture.errors.lock().unwrap().is_empty());
}

#[test]
fn shutdown_and_await_pending_waits_for_the_timer_that_runs() {
    let (fixture, started_receiver, release, finished, runner) = blocking_service();
    assert!(!fixture.service.is_terminated());
    started_receiver.recv().unwrap();

    // The timer blocks, so waiting for the termination times out.
    assert!(
        !fixture
            .service
            .shutdown_and_await_pending(Duration::from_millis(200))
    );

    // Let the timer proceed: now the service terminates.
    release.send(()).unwrap();
    assert!(
        fixture
            .service
            .shutdown_and_await_pending(Duration::from_secs(60))
    );
    runner.join().unwrap();
    assert!(finished.load(Ordering::SeqCst));
    assert!(fixture.service.is_terminated());
}

#[test]
fn shutdown_service_uninterruptible_waits_until_the_timeout_for_the_timer() {
    let (fixture, started_receiver, release, finished, runner) = blocking_service();
    started_receiver.recv().unwrap();
    assert!(!fixture.service.is_terminated());

    let timeout_ms = 50;
    let start = Instant::now();
    // The shutdown did not complete, because the timer blocks.
    assert!(!fixture.service.shutdown_service_uninterruptible(timeout_ms));
    // The termination flag was set.
    assert!(fixture.service.is_terminated());
    // The blocked timer is still in flight, and the call waited until the timeout.
    assert!(!finished.load(Ordering::SeqCst));
    assert!(start.elapsed() >= Duration::from_millis(timeout_ms));

    release.send(()).unwrap();
    runner.join().unwrap();
    assert!(fixture.service.shutdown_service_uninterruptible(timeout_ms));
    assert!(finished.load(Ordering::SeqCst));
}

#[test]
fn a_failing_callback_is_reported_to_the_exception_handler() {
    let fixture = fixture();
    let runs = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&runs);
    fixture.service.schedule_at_fixed_rate(
        Box::new(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            Err("callback failed".into())
        }),
        0,
        10,
    );
    fixture.manual.advance(Duration::from_millis(25));
    // A failure does not stop a periodic timer.
    assert_eq!(runs.load(Ordering::SeqCst), 3);
    assert_eq!(
        fixture.errors.lock().unwrap().clone(),
        vec!["callback failed"; 3]
    );
}

#[test]
fn the_processing_time_delay_of_a_timer_is_one_millisecond_more_than_the_wait() {
    // `ProcessingTimeServiceUtil.getProcessingTimeDelay`: a timer for now or later waits 1 ms
    // more; a timer in the past does not wait.
    assert_eq!(get_processing_time_delay(100, 100), 1);
    assert_eq!(get_processing_time_delay(150, 100), 51);
    assert_eq!(get_processing_time_delay(99, 100), 0);
    assert_eq!(get_processing_time_delay(i64::MAX, 0), i64::MAX);
}

#[test]
fn a_quiesced_registration_returns_a_future_that_never_completes_and_is_cancelled_by_cancel() {
    let never = NeverCompleteFuture::new(Duration::from_millis(7));
    assert_eq!(never.delay(), Duration::from_millis(7));
    assert!(!never.is_done());
    assert!(!never.is_cancelled());
    assert!(!never.wait_done(Duration::from_millis(10)));
    assert!(never.cancel());
    assert!(never.is_cancelled());
    assert!(!never.is_done());
}

/// `createBlockingSystemProcessingTimeService`: a periodic timer that blocks on its first run.
#[allow(clippy::type_complexity)]
fn blocking_service() -> (
    Fixture,
    mpsc::Receiver<()>,
    mpsc::Sender<()>,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
) {
    let fixture = fixture();
    let (started, started_receiver) = mpsc::channel();
    let (release, release_receiver) = mpsc::channel::<()>();
    let release_receiver = Mutex::new(release_receiver);
    let finished = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&finished);
    fixture.service.schedule_at_fixed_rate(
        Box::new(move |_| {
            started.send(()).ok();
            // Waits for the release, whenever the shutdown comes.
            let _ = release_receiver.lock().unwrap().recv();
            done.store(true, Ordering::SeqCst);
            Ok(())
        }),
        0,
        10,
    );
    let manual = Arc::clone(&fixture.manual);
    let runner = thread::spawn(move || manual.advance(Duration::from_millis(5)));
    (fixture, started_receiver, release, finished, runner)
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        String::new()
    }
}
