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
// Modified for Koral from flink-runtime source/coordinator/ExecutorNotifierTest.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d. Real executors and latches are
// replaced by deterministic manual queues; no thread scheduling is assumed.

use koral_runtime::executor_notifier::{Executor, ExecutorNotifier, ScheduledExecutor};
use std::any::Any;
use std::collections::VecDeque;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Observed<T> = Arc<Mutex<Option<T>>>;
type Delivered<T> = Result<T, std::io::ErrorKind>;
type ErrorDelivery = Result<(), (std::io::ErrorKind, String)>;

/// Manual one-shot executor. The notify executor records panics so the test can
/// assert Java's uncaught-exception path; the worker executor deliberately does
/// not catch.
struct ManualExecutor {
    tasks: Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>,
    panics: Mutex<Vec<Box<dyn Any + Send + 'static>>>,
    catch_panics: bool,
}

impl ManualExecutor {
    fn worker() -> Self {
        Self {
            tasks: Mutex::new(VecDeque::new()),
            panics: Mutex::new(Vec::new()),
            catch_panics: false,
        }
    }

    fn notify() -> Self {
        Self {
            tasks: Mutex::new(VecDeque::new()),
            panics: Mutex::new(Vec::new()),
            catch_panics: true,
        }
    }

    fn pending(&self) -> usize {
        self.tasks.lock().unwrap().len()
    }

    fn run_next(&self) -> bool {
        let Some(task) = self.tasks.lock().unwrap().pop_front() else {
            return false;
        };
        if self.catch_panics {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(task)) {
                self.panics.lock().unwrap().push(payload);
            }
        } else {
            task();
        }
        true
    }

    fn run_all(&self) {
        while self.run_next() {}
    }

    fn take_panics(&self) -> Vec<Box<dyn Any + Send + 'static>> {
        std::mem::take(&mut *self.panics.lock().unwrap())
    }
}

impl Executor for ManualExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push_back(task);
    }
}

struct ScheduledTask {
    initial_delay: Duration,
    period: Duration,
    task: Box<dyn FnMut() + Send + 'static>,
}

/// Manual scheduled executor. A fixed-rate registration is stored until the test
/// calls `tick`; ticks for one registration never overlap.
struct ManualScheduledExecutor {
    immediate: ManualExecutor,
    scheduled: Mutex<Vec<ScheduledTask>>,
}

impl ManualScheduledExecutor {
    fn new() -> Self {
        Self {
            immediate: ManualExecutor::worker(),
            scheduled: Mutex::new(Vec::new()),
        }
    }

    fn pending(&self) -> usize {
        self.immediate.pending()
    }

    fn run_next(&self) -> bool {
        self.immediate.run_next()
    }

    fn registrations(&self) -> Vec<(Duration, Duration)> {
        self.scheduled
            .lock()
            .unwrap()
            .iter()
            .map(|task| (task.initial_delay, task.period))
            .collect()
    }

    fn tick(&self, index: usize) {
        let mut scheduled = self.scheduled.lock().unwrap();
        let task = &mut scheduled[index];
        (task.task)();
    }
}

impl Executor for ManualScheduledExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.immediate.execute(task);
    }
}

impl ScheduledExecutor for ManualScheduledExecutor {
    fn schedule_at_fixed_rate(
        &self,
        initial_delay: Duration,
        period: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) {
        assert!(
            period > Duration::ZERO,
            "a zero period must be rejected before registration"
        );
        self.scheduled.lock().unwrap().push(ScheduledTask {
            initial_delay,
            period,
            task,
        });
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "non-string panic payload".to_owned()
    }
}

// ExecutorNotifierTest.testBasic.
#[test]
fn flink_basic_result_runs_callable_on_worker_and_handler_on_notify() {
    let worker = Arc::new(ManualScheduledExecutor::new());
    let notify = Arc::new(ManualExecutor::notify());
    let notifier = ExecutorNotifier::new(worker.clone(), notify.clone());
    let observed: Observed<Delivered<i32>> = Arc::new(Mutex::new(None));
    let handler_observed = Arc::clone(&observed);

    notifier.notify_ready_async(
        || Ok::<_, io::Error>(1234),
        move |result| {
            *handler_observed.lock().unwrap() = Some(result.map_err(|error| error.kind()));
        },
    );

    assert_eq!(worker.pending(), 1, "the callable is a worker task");
    assert_eq!(
        notify.pending(),
        0,
        "the handler appears only after the callable"
    );
    assert!(observed.lock().unwrap().is_none());

    assert!(worker.run_next());
    assert_eq!(worker.pending(), 0);
    assert_eq!(notify.pending(), 1, "one notify task per result");
    assert!(
        observed.lock().unwrap().is_none(),
        "the handler must not run on the worker executor"
    );

    assert!(notify.run_next());
    assert_eq!(*observed.lock().unwrap(), Some(Ok(1234)));
    assert_eq!(notify.pending(), 0);
    assert!(notify.take_panics().is_empty());
}

// ExecutorNotifierTest.testExceptionInCallable, with Callable's checked
// exception represented by io::Error.
#[test]
fn flink_exception_in_callable_is_delivered_to_the_handler() {
    let worker = Arc::new(ManualScheduledExecutor::new());
    let notify = Arc::new(ManualExecutor::notify());
    let notifier = ExecutorNotifier::new(worker.clone(), notify.clone());
    let observed: Observed<ErrorDelivery> = Arc::new(Mutex::new(None));
    let handler_observed = Arc::clone(&observed);

    notifier.notify_ready_async(
        || {
            Err::<(), _>(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Expected exception.",
            ))
        },
        move |result| {
            *handler_observed.lock().unwrap() =
                Some(result.map_err(|error| (error.kind(), error.to_string())));
        },
    );

    assert!(worker.run_next());
    assert!(observed.lock().unwrap().is_none());
    notify.run_all();

    assert_eq!(
        *observed.lock().unwrap(),
        Some(Err((
            std::io::ErrorKind::InvalidInput,
            "Expected exception.".to_owned()
        )))
    );
    assert!(notify.take_panics().is_empty());
}

// ExecutorNotifierTest.testExceptionInHandlerWhenHandlingException: the notifier
// does not catch the handler panic; it reaches the notify executor's uncaught
// path, which the test executor records.
#[test]
fn flink_handler_panic_while_handling_an_error_reaches_the_notify_executor() {
    let worker = Arc::new(ManualScheduledExecutor::new());
    let notify = Arc::new(ManualExecutor::notify());
    let notifier = ExecutorNotifier::new(worker.clone(), notify.clone());

    notifier.notify_ready_async(
        || Err::<(), _>(io::Error::other("expected callable failure")),
        |_| panic!("handler panic while handling an error"),
    );

    assert!(worker.run_next());
    assert_eq!(notify.pending(), 1);
    notify.run_all();

    let panics = notify.take_panics();
    assert_eq!(panics.len(), 1);
    assert_eq!(
        panic_message(panics[0].as_ref()),
        "handler panic while handling an error"
    );
}

// ExecutorNotifierTest.testExceptionInHandlerWhenHandlingResult.
#[test]
fn flink_handler_panic_while_handling_a_result_reaches_the_notify_executor() {
    let worker = Arc::new(ManualScheduledExecutor::new());
    let notify = Arc::new(ManualExecutor::notify());
    let notifier = ExecutorNotifier::new(worker.clone(), notify.clone());

    notifier.notify_ready_async(
        || Ok::<_, io::Error>(1234),
        |_| panic!("handler panic while handling a result"),
    );

    assert!(worker.run_next());
    assert!(notify.run_next());

    let panics = notify.take_panics();
    assert_eq!(panics.len(), 1);
    assert_eq!(
        panic_message(panics[0].as_ref()),
        "handler panic while handling a result"
    );
}

// scheduleAtFixedRate receives the exact initial delay and period, and does not
// run the callable at registration time.
#[test]
fn flink_periodic_registration_preserves_initial_delay_and_period() {
    let worker = Arc::new(ManualScheduledExecutor::new());
    let notify = Arc::new(ManualExecutor::notify());
    let notifier = ExecutorNotifier::new(worker.clone(), notify.clone());
    let called = Arc::new(AtomicUsize::new(0));
    let callable_called = Arc::clone(&called);

    notifier.notify_ready_async_periodic(
        move || {
            callable_called.fetch_add(1, Ordering::SeqCst);
            Ok::<_, io::Error>(1)
        },
        |_| {},
        Duration::from_millis(5),
        Duration::from_millis(10),
    );

    assert_eq!(
        worker.registrations(),
        [(Duration::from_millis(5), Duration::from_millis(10))]
    );
    assert_eq!(called.load(Ordering::SeqCst), 0);
    assert_eq!(notify.pending(), 0);
}

// Repeated ticks each submit exactly one handler task; handlers observe results
// in callable-completion order.
#[test]
fn flink_periodic_ticks_deliver_one_result_in_order() {
    let worker = Arc::new(ManualScheduledExecutor::new());
    let notify = Arc::new(ManualExecutor::notify());
    let notifier = ExecutorNotifier::new(worker.clone(), notify.clone());
    let values = Arc::new(Mutex::new(Vec::new()));
    let tick = Arc::new(AtomicUsize::new(0));
    let callable_tick = Arc::clone(&tick);
    let result_values = Arc::clone(&values);

    notifier.notify_ready_async_periodic(
        move || Ok::<_, io::Error>(callable_tick.fetch_add(1, Ordering::SeqCst) as i32),
        move |result| result_values.lock().unwrap().push(result.unwrap()),
        Duration::from_millis(1),
        Duration::from_millis(5),
    );

    assert!(values.lock().unwrap().is_empty());
    worker.tick(0);
    assert_eq!(tick.load(Ordering::SeqCst), 1);
    assert_eq!(notify.pending(), 1);
    assert!(
        values.lock().unwrap().is_empty(),
        "the handler must not run on the worker executor"
    );

    assert!(notify.run_next());
    assert_eq!(*values.lock().unwrap(), [0]);

    worker.tick(0);
    worker.tick(0);
    assert_eq!(notify.pending(), 2, "one notify task per callable result");
    assert_eq!(*values.lock().unwrap(), [0]);

    notify.run_all();
    assert_eq!(*values.lock().unwrap(), [0, 1, 2]);
    assert_eq!(notify.pending(), 0);
}

// A failing tick delivers its error through the same path and does not suppress
// later ticks.
#[test]
fn flink_periodic_callable_errors_are_delivered_and_later_ticks_continue() {
    let worker = Arc::new(ManualScheduledExecutor::new());
    let notify = Arc::new(ManualExecutor::notify());
    let notifier = ExecutorNotifier::new(worker.clone(), notify.clone());
    let results: Arc<Mutex<Vec<Delivered<i32>>>> = Arc::new(Mutex::new(Vec::new()));
    let tick = Arc::new(AtomicUsize::new(0));
    let callable_tick = Arc::clone(&tick);
    let recorded = Arc::clone(&results);

    notifier.notify_ready_async_periodic(
        move || match callable_tick.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(7),
            1 => Err(io::Error::other("periodic callable failure")),
            _ => Ok(8),
        },
        move |result| {
            recorded
                .lock()
                .unwrap()
                .push(result.map_err(|error| error.kind()))
        },
        Duration::from_millis(1),
        Duration::from_millis(2),
    );

    worker.tick(0);
    notify.run_all();
    assert_eq!(*results.lock().unwrap(), [Ok(7)], "the first tick succeeds");

    worker.tick(0);
    notify.run_all();
    assert_eq!(
        *results.lock().unwrap(),
        [Ok(7), Err(std::io::ErrorKind::Other)],
        "the failing tick still reaches the handler"
    );

    worker.tick(0);
    notify.run_all();
    assert_eq!(
        *results.lock().unwrap(),
        [Ok(7), Err(std::io::ErrorKind::Other), Ok(8),],
        "a failing tick does not stop later ticks"
    );
}

// scheduleAtFixedRate rejects a non-positive period; a Rust Duration cannot be
// negative, so zero is the only invalid value. The notifier asserts before it
// touches the worker executor, so no registration or callable invocation occurs.
#[test]
#[should_panic(expected = "period must be positive")]
fn flink_zero_period_is_rejected_before_registration() {
    let worker = Arc::new(ManualScheduledExecutor::new());
    let notify = Arc::new(ManualExecutor::notify());
    let notifier = ExecutorNotifier::new(worker.clone(), notify.clone());

    notifier.notify_ready_async_periodic(
        || -> io::Result<()> {
            panic!("the callable must not run for a rejected period");
        },
        |_| {},
        Duration::ZERO,
        Duration::ZERO,
    );
}
