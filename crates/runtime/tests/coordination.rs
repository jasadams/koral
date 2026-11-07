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
// Modified for Koral: covers the hand-rolled future and the injected-executor
// closing helper used by the coordinator port.

use koral_runtime::concurrent::{CompletableFuture, FutureError};
use koral_runtime::coordination::ComponentClosingUtils;
use koral_runtime::test_utils::{TestExecutor, TestTimer};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[test]
fn completes_callbacks_registered_before_and_after() {
    let future = CompletableFuture::<u32>::new();
    let seen = Arc::new(Mutex::new(Vec::new()));

    let first = Arc::clone(&seen);
    future.when_complete(Box::new(move |result| {
        first.lock().unwrap().push(result.unwrap());
    }));
    assert!(!future.is_done());
    future.complete(7);

    let second = Arc::clone(&seen);
    future.when_complete(Box::new(move |result| {
        second.lock().unwrap().push(result.unwrap());
    }));

    assert!(future.is_done());
    assert_eq!(*seen.lock().unwrap(), [7, 7]);
    assert_eq!(future.get_timeout(Duration::ZERO).unwrap(), 7);
}

#[test]
fn a_second_completion_is_ignored() {
    let future = CompletableFuture::<u32>::new();
    future.complete(1);
    future.complete(2);
    future.complete_exceptionally("late failure");
    assert_eq!(future.get().unwrap(), 1);
}

#[test]
fn waits_before_completion_and_times_out() {
    let future = CompletableFuture::<u32>::new();
    let started = std::time::Instant::now();
    let error = future
        .get_timeout(Duration::from_millis(20))
        .expect_err("a pending future must time out");
    assert_eq!(error, FutureError::Timeout);
    assert!(started.elapsed() >= Duration::from_millis(15));

    future.complete(3);
    assert_eq!(future.get_timeout(Duration::ZERO).unwrap(), 3);
}

#[test]
fn exceptional_completion_is_visible_to_late_waiters() {
    let future = CompletableFuture::<u32>::new();
    future.complete_exceptionally("boom");
    assert_eq!(
        future.get().unwrap_err(),
        FutureError::Failed("boom".to_owned())
    );
}

#[test]
fn closing_sequence_runs_on_the_injected_executor() {
    let executor = TestExecutor::new();
    let timer = TestTimer::new();
    let closed = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&closed);

    let future = ComponentClosingUtils::close_async_with_timeout(
        &executor,
        &timer,
        "test component",
        Box::new(move || {
            *flag.lock().unwrap() = true;
            Ok(())
        }),
        Duration::from_secs(1),
    );

    assert_eq!(executor.pending(), 1);
    assert!(!future.is_done());
    executor.run_all();
    assert!(future.get_timeout(Duration::ZERO).is_ok());
    assert!(*closed.lock().unwrap());
}

#[test]
fn closing_failure_completes_the_future_exceptionally() {
    let executor = TestExecutor::new();
    let timer = TestTimer::new();
    let future = ComponentClosingUtils::close_async_with_timeout(
        &executor,
        &timer,
        "test component",
        Box::new(|| Err(Box::new(std::io::Error::other("close failed")))),
        Duration::from_secs(1),
    );

    executor.run_all();
    let error = future.get_timeout(Duration::ZERO).unwrap_err();
    assert!(error.to_string().contains("close failed"));
}

#[test]
fn a_hung_close_times_out_and_late_completion_is_ignored() {
    let executor = TestExecutor::new();
    let timer = TestTimer::new();
    let finished = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&finished);
    let future = ComponentClosingUtils::close_async_with_timeout(
        &executor,
        &timer,
        "hung component",
        Box::new(move || {
            *flag.lock().unwrap() = true;
            Ok(())
        }),
        Duration::from_millis(50),
    );

    timer.fire_all();
    let error = future.get_timeout(Duration::ZERO).unwrap_err();
    assert!(
        error.to_string().contains("hung component") && error.to_string().contains("timeout"),
        "unexpected error: {error}"
    );

    executor.run_all();
    assert!(*finished.lock().unwrap());
    assert_eq!(
        future.get_timeout(Duration::ZERO).unwrap_err().to_string(),
        "Failed to close the hung component before timeout of 50 ms",
        "the first completion wins"
    );
}

#[test]
fn a_blocked_waiter_is_woken_by_another_thread() {
    let future = CompletableFuture::<u32>::new();
    let waiter = future.clone();
    let (parked, is_parked) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        parked
            .send(())
            .expect("the test observes the parked waiter");
        waiter.get_timeout(Duration::from_secs(5))
    });
    is_parked
        .recv_timeout(Duration::from_secs(1))
        .expect("the waiter thread starts");
    future.complete(11);
    assert_eq!(handle.join().unwrap().unwrap(), 11);
}

#[test]
fn a_panicking_callback_does_not_stop_later_callbacks() {
    let future = CompletableFuture::<u32>::new();
    let seen = Arc::new(Mutex::new(false));
    future.when_complete(Box::new(|_| panic!("callback failure")));
    let flag = Arc::clone(&seen);
    future.when_complete(Box::new(move |_| *flag.lock().unwrap() = true));

    future.complete(1);
    assert!(*seen.lock().unwrap());
}

#[test]
fn a_panicking_late_callback_does_not_escape_registration() {
    let future = CompletableFuture::<u32>::new();
    future.complete(1);
    future.when_complete(Box::new(|_| panic!("late callback failure")));
    assert!(future.is_done());
}

#[test]
fn a_panicking_closing_sequence_completes_exceptionally() {
    let executor = TestExecutor::new();
    let timer = TestTimer::new();
    let future = ComponentClosingUtils::close_async_with_timeout(
        &executor,
        &timer,
        "panicking component",
        Box::new(|| panic!("close panic")),
        Duration::from_secs(1),
    );

    executor.run_all();
    let error = future.get_timeout(Duration::ZERO).unwrap_err();
    assert!(error.to_string().contains("panicked"));
}

#[test]
fn a_hung_close_times_out_before_the_executor_runs() {
    let executor = TestExecutor::new();
    let timer = TestTimer::new();
    let _future = ComponentClosingUtils::close_async_with_timeout(
        &executor,
        &timer,
        "hung component",
        Box::new(|| {
            std::thread::sleep(Duration::from_secs(60));
            Ok(())
        }),
        Duration::from_millis(1),
    );

    assert_eq!(executor.pending(), 1, "the close is queued, not run inline");
    timer.fire_all();
}
