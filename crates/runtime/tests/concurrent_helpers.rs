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
// Modified for Koral: continuation helpers for the hand-rolled future.

use koral_runtime::concurrent::{CompletableFuture, FutureError, all_of};
use koral_runtime::test_utils::TestExecutor;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn then_apply_maps_success_and_passes_errors_through() {
    let success = CompletableFuture::completed(2usize)
        .then_apply(|value| value * 10)
        .get_timeout(Duration::from_secs(1))
        .unwrap();
    assert_eq!(success, 20);

    let failed = CompletableFuture::<usize>::new();
    let chained = failed.then_apply(|value| value + 1);
    failed.complete_exceptionally("boom");
    assert_eq!(
        chained.get_timeout(Duration::from_secs(1)),
        Err(FutureError::Failed("boom".to_owned()))
    );
}

#[test]
fn then_apply_async_runs_on_the_injected_executor() {
    let executor = Arc::new(TestExecutor::new());
    let chained = CompletableFuture::completed(1usize)
        .then_apply_async_with_executor(executor.clone(), |value| value + 1);
    assert!(!chained.is_done());
    executor.run_all();
    assert_eq!(chained.get_timeout(Duration::from_secs(1)).unwrap(), 2);
}

#[test]
fn then_compose_chains_futures() {
    let chained = CompletableFuture::completed(3usize).then_compose(|value| {
        let inner = CompletableFuture::new();
        inner.complete(value * 2);
        inner
    });
    assert_eq!(chained.get_timeout(Duration::from_secs(1)).unwrap(), 6);
}

#[test]
fn then_accept_and_handle_observe_the_result() {
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed_for_consumer = Arc::clone(&observed);
    let accepted = CompletableFuture::completed(5usize).then_accept(move |value| {
        observed_for_consumer.lock().unwrap().push(value);
    });
    accepted.get_timeout(Duration::from_secs(1)).unwrap();
    assert_eq!(*observed.lock().unwrap(), vec![5]);

    let message = CompletableFuture::completed(5usize)
        .handle(|result| match result {
            Ok(value) => format!("ok {value}"),
            Err(error) => format!("error {error}"),
        })
        .get_timeout(Duration::from_secs(1))
        .unwrap();
    assert_eq!(message, "ok 5");
}

#[test]
fn all_of_preserves_input_order_and_fails_on_the_first_error() {
    let one = CompletableFuture::new();
    let two = CompletableFuture::new();
    let all = all_of(vec![one.clone(), two.clone()]);
    two.complete(2usize);
    one.complete(1usize);
    assert_eq!(all.get_timeout(Duration::from_secs(1)).unwrap(), vec![1, 2]);

    assert_eq!(
        all_of(Vec::<CompletableFuture<usize>>::new())
            .get_timeout(Duration::from_secs(1))
            .unwrap(),
        Vec::<usize>::new()
    );

    let failing = CompletableFuture::<usize>::new();
    let pending = CompletableFuture::<usize>::new();
    let all = all_of(vec![failing.clone(), pending]);
    failing.complete_exceptionally("failed");
    assert_eq!(
        all.get_timeout(Duration::from_secs(1)),
        Err(FutureError::Failed("failed".to_owned()))
    );
}

#[test]
fn a_panicking_then_apply_completes_the_derived_future_exceptionally() {
    // Register the panicking continuation first and a sibling second on a
    // pending future, then complete it: the sibling must run even though the
    // earlier continuation panicked.
    let sibling_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sibling = Arc::clone(&sibling_ran);
    let source = CompletableFuture::<usize>::new();
    let derived = source.then_apply(|_| -> usize { panic!("continuation panic") });
    source.when_complete(Box::new(move |_| {
        sibling.store(true, std::sync::atomic::Ordering::SeqCst);
    }));
    source.complete(1);
    assert!(sibling_ran.load(std::sync::atomic::Ordering::SeqCst));
    let error = derived
        .get_timeout(Duration::from_secs(1))
        .expect_err("the panic must complete the derived future");
    assert!(error.to_string().contains("continuation panic"), "{error}");
}

#[test]
fn a_panicking_async_and_compose_continuation_completes_exceptionally() {
    let executor = Arc::new(TestExecutor::new());
    let async_derived = CompletableFuture::completed(1usize)
        .then_apply_async_with_executor(executor.clone(), |_| -> usize { panic!("async panic") });
    executor.run_all();
    assert!(
        async_derived
            .get_timeout(Duration::from_secs(1))
            .expect_err("async panic")
            .to_string()
            .contains("async panic")
    );

    let compose_derived = CompletableFuture::completed(1usize)
        .then_compose(|_| -> CompletableFuture<usize> { panic!("compose panic") });
    assert!(
        compose_derived
            .get_timeout(Duration::from_secs(1))
            .expect_err("compose panic")
            .to_string()
            .contains("compose panic")
    );
}

#[test]
fn a_panicking_accept_or_handle_completes_exceptionally() {
    let accepted = CompletableFuture::completed(1usize).then_accept(|_| panic!("accept panic"));
    assert!(
        accepted
            .get_timeout(Duration::from_secs(1))
            .expect_err("accept panic")
            .to_string()
            .contains("accept panic")
    );

    let handled =
        CompletableFuture::completed(1usize).handle(|_| -> usize { panic!("handle panic") });
    assert!(
        handled
            .get_timeout(Duration::from_secs(1))
            .expect_err("handle panic")
            .to_string()
            .contains("handle panic")
    );
}

#[test]
fn handle_observes_the_exceptional_branch() {
    let source = CompletableFuture::<usize>::new();
    let handled = source.handle(|result| match result {
        Ok(value) => format!("ok {value}"),
        Err(error) => format!("error {error}"),
    });
    source.complete_exceptionally("failed");
    assert_eq!(
        handled.get_timeout(Duration::from_secs(1)).unwrap(),
        "error failed"
    );
}

#[test]
fn continuation_errors_pass_through_without_running_the_next_step() {
    let source = CompletableFuture::<usize>::new();
    let accepted = source.then_accept(|_| panic!("must not run"));
    source.complete_exceptionally("source failed");
    assert_eq!(
        accepted.get_timeout(Duration::from_secs(1)),
        Err(FutureError::Failed("source failed".to_owned()))
    );

    let executor = Arc::new(TestExecutor::new());
    let source = CompletableFuture::<usize>::new();
    let derived = source.then_apply_async_with_executor(executor.clone(), |value| value + 1);
    source.complete_exceptionally("async source failed");
    executor.run_all();
    assert_eq!(
        derived.get_timeout(Duration::from_secs(1)),
        Err(FutureError::Failed("async source failed".to_owned()))
    );

    let source = CompletableFuture::<usize>::new();
    let composed = source.then_compose(|value| CompletableFuture::completed(value + 1));
    source.complete_exceptionally("compose source failed");
    assert_eq!(
        composed.get_timeout(Duration::from_secs(1)),
        Err(FutureError::Failed("compose source failed".to_owned()))
    );

    let inner = CompletableFuture::<usize>::new();
    let inner_handle = inner.clone();
    let composed = CompletableFuture::completed(1usize).then_compose(move |_| inner_handle.clone());
    inner.complete_exceptionally("inner failed");
    assert_eq!(
        composed.get_timeout(Duration::from_secs(1)),
        Err(FutureError::Failed("inner failed".to_owned()))
    );
}

#[test]
fn all_of_fails_after_a_success_even_when_another_input_fails() {
    let completed = CompletableFuture::completed(1usize);
    let failing = CompletableFuture::<usize>::new();
    let pending = CompletableFuture::<usize>::new();
    let all = all_of(vec![completed, failing.clone(), pending]);
    failing.complete_exceptionally("late failure");
    assert_eq!(
        all.get_timeout(Duration::from_secs(1)),
        Err(FutureError::Failed("late failure".to_owned()))
    );
}
