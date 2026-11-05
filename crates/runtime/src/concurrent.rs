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
// Modified for Koral: hand-rolled Rust `CompletableFuture` using a mutex and a
// condition variable instead of JVM futures and executors.

//! A small hand-rolled `CompletableFuture` for the coordinator contracts.
//!
//! The connector runtime does not depend on Tokio or `futures`. Coordinators run
//! on caller-supplied executors, so this type only needs completion, callback
//! registration and a bounded blocking wait.

use crate::checkpoint::value::CheckpointException;
use crate::executor_notifier::Executor;
use std::any::Any;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// A future completion failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FutureError {
    /// The future was completed exceptionally with a message.
    Failed(String),
    /// The future failed with a typed checkpoint exception.
    CheckpointFailure(CheckpointException),
    /// The wait exceeded its deadline.
    Timeout,
}

impl fmt::Display for FutureError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed(message) => write!(formatter, "{message}"),
            Self::CheckpointFailure(error) => write!(formatter, "{error}"),
            Self::Timeout => write!(formatter, "the future did not complete before the timeout"),
        }
    }
}

impl std::error::Error for FutureError {}

type Callback<T> = Box<dyn FnOnce(Result<T, FutureError>) + Send + 'static>;

enum State<T> {
    Pending(Vec<Callback<T>>),
    Ready(Result<T, FutureError>),
}

struct Inner<T> {
    state: Mutex<State<T>>,
    completed: Condvar,
}

/// A single-assignment result that callers may wait on or observe.
pub struct CompletableFuture<T> {
    inner: Arc<Inner<T>>,
}

impl<T> Clone for CompletableFuture<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Clone + Send + 'static> Default for CompletableFuture<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone + Send + 'static> CompletableFuture<T> {
    /// Creates a pending future.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State::Pending(Vec::new())),
                completed: Condvar::new(),
            }),
        }
    }

    /// Creates a future that is already completed with `value`.
    pub fn completed(value: T) -> Self {
        let future = Self::new();
        future.complete(value);
        future
    }

    /// Completes the future. A second completion attempt is ignored.
    pub fn complete(&self, value: T) {
        self.finish(Ok(value));
    }

    /// Completes the future exceptionally with `message`.
    pub fn complete_exceptionally(&self, message: impl Into<String>) {
        self.finish(Err(FutureError::Failed(message.into())));
    }

    /// Completes the future with an existing error, preserving its variant.
    pub(crate) fn complete_error(&self, error: FutureError) {
        self.finish(Err(error));
    }

    /// Completes the future with a typed checkpoint failure.
    pub(crate) fn complete_checkpoint_failure(&self, error: CheckpointException) {
        self.finish(Err(FutureError::CheckpointFailure(error)));
    }

    /// Applies `function` to a successful value; an error passes through. A
    /// panicking function completes the derived future exceptionally, as Java's
    /// dependent stage does.
    pub fn then_apply<U, F>(&self, function: F) -> CompletableFuture<U>
    where
        U: Clone + Send + 'static,
        F: FnOnce(T) -> U + Send + 'static,
    {
        let next = CompletableFuture::new();
        let completion = next.clone();
        self.when_complete(Box::new(move |result| match result {
            Ok(value) => match catch_unwind(AssertUnwindSafe(|| function(value))) {
                Ok(value) => completion.complete(value),
                Err(payload) => {
                    completion.complete_error(FutureError::Failed(panic_message(payload)))
                }
            },
            Err(error) => completion.complete_error(error),
        }));
        next
    }

    /// Applies `function` on `executor` to a successful value; an error passes
    /// through. This is Flink's two-argument `thenApplyAsync(Function, Executor)`;
    /// the port has no default executor, so the executor is always explicit.
    pub fn then_apply_async_with_executor<U, F>(
        &self,
        executor: Arc<dyn Executor>,
        function: F,
    ) -> CompletableFuture<U>
    where
        U: Clone + Send + 'static,
        F: FnOnce(T) -> U + Send + 'static,
    {
        let next = CompletableFuture::new();
        let completion = next.clone();
        self.when_complete(Box::new(move |result| match result {
            Ok(value) => {
                let completion = completion.clone();
                executor.execute(Box::new(move || {
                    match catch_unwind(AssertUnwindSafe(|| function(value))) {
                        Ok(value) => completion.complete(value),
                        Err(payload) => {
                            completion.complete_error(FutureError::Failed(panic_message(payload)))
                        }
                    }
                }));
            }
            Err(error) => completion.complete_error(error),
        }));
        next
    }

    /// Chains a successful value into another future; an error passes through.
    /// A panicking function completes the derived future exceptionally.
    pub fn then_compose<U, F>(&self, function: F) -> CompletableFuture<U>
    where
        U: Clone + Send + 'static,
        F: FnOnce(T) -> CompletableFuture<U> + Send + 'static,
    {
        let next = CompletableFuture::new();
        let completion = next.clone();
        self.when_complete(Box::new(move |result| match result {
            Ok(value) => {
                let inner = match catch_unwind(AssertUnwindSafe(|| function(value))) {
                    Ok(inner) => inner,
                    Err(payload) => {
                        completion.complete_error(FutureError::Failed(panic_message(payload)));
                        return;
                    }
                };
                let completion = completion.clone();
                inner.when_complete(Box::new(move |result| match result {
                    Ok(value) => completion.complete(value),
                    Err(error) => completion.complete_error(error),
                }));
            }
            Err(error) => completion.complete_error(error),
        }));
        next
    }

    /// Runs `consumer` for a successful value, completing with `()`. A
    /// panicking consumer completes the derived future exceptionally.
    pub fn then_accept<F>(&self, consumer: F) -> CompletableFuture<()>
    where
        F: FnOnce(T) + Send + 'static,
    {
        let next = CompletableFuture::new();
        let completion = next.clone();
        self.when_complete(Box::new(move |result| match result {
            Ok(value) => match catch_unwind(AssertUnwindSafe(|| consumer(value))) {
                Ok(()) => completion.complete(()),
                Err(payload) => {
                    completion.complete_error(FutureError::Failed(panic_message(payload)))
                }
            },
            Err(error) => completion.complete_error(error),
        }));
        next
    }

    /// Applies `function` to the result, successful or exceptional. A panicking
    /// function completes the derived future exceptionally.
    pub fn handle<U, F>(&self, function: F) -> CompletableFuture<U>
    where
        U: Clone + Send + 'static,
        F: FnOnce(Result<T, FutureError>) -> U + Send + 'static,
    {
        let next = CompletableFuture::new();
        let completion = next.clone();
        self.when_complete(Box::new(move |result| {
            match catch_unwind(AssertUnwindSafe(|| function(result))) {
                Ok(value) => completion.complete(value),
                Err(payload) => {
                    completion.complete_error(FutureError::Failed(panic_message(payload)))
                }
            }
        }));
        next
    }

    fn finish(&self, result: Result<T, FutureError>) {
        let callbacks = {
            let mut state = self.inner.state.lock().expect("future state lock");
            match &*state {
                State::Ready(_) => return,
                State::Pending(_) => {}
            }
            let callbacks = match std::mem::replace(&mut *state, State::Ready(result.clone())) {
                State::Pending(callbacks) => callbacks,
                State::Ready(_) => unreachable!("state was checked"),
            };
            self.inner.completed.notify_all();
            callbacks
        };
        for callback in callbacks {
            // Java's `CompletableFuture` does not let one dependent action stop
            // the others; a panicking callback is isolated for the same reason.
            let result = result.clone();
            let _ =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || callback(result)));
        }
    }

    /// Whether the future already has a result.
    pub fn is_done(&self) -> bool {
        matches!(
            &*self.inner.state.lock().expect("future state lock"),
            State::Ready(_)
        )
    }

    /// Registers a callback. It runs immediately when already completed.
    pub fn when_complete(&self, callback: Callback<T>) {
        let mut callback = Some(callback);
        let ready = {
            let mut state = self.inner.state.lock().expect("future state lock");
            match &mut *state {
                State::Pending(callbacks) => {
                    callbacks.push(callback.take().expect("the callback is still owned"));
                    None
                }
                State::Ready(result) => Some(result.clone()),
            }
        };
        if let Some(result) = ready
            && let Some(callback) = callback
        {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| callback(result)));
        }
    }

    /// Waits up to `timeout` for the result.
    pub fn get_timeout(&self, timeout: Duration) -> Result<T, FutureError> {
        let deadline = Instant::now() + timeout;
        let mut state = self.inner.state.lock().expect("future state lock");
        loop {
            if let State::Ready(result) = &*state {
                return result.clone();
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(FutureError::Timeout);
            }
            let (next, _) = self
                .inner
                .completed
                .wait_timeout(state, remaining)
                .expect("future state lock");
            state = next;
        }
    }

    /// Waits for the result without a deadline.
    pub fn get(&self) -> Result<T, FutureError> {
        let mut state = self.inner.state.lock().expect("future state lock");
        loop {
            if let State::Ready(result) = &*state {
                return result.clone();
            }
            state = self.inner.completed.wait(state).expect("future state lock");
        }
    }
}

/// Completes when every future completed, in input order, or with the first
/// error. An empty input completes with an empty vector.
///
/// This is Flink's `FutureUtils.combineAll` (fail-fast, ordered values), not
/// Java `CompletableFuture.allOf`, which waits for every input and returns no
/// values. The recorded deviation names that difference.
pub fn all_of<T>(futures: Vec<CompletableFuture<T>>) -> CompletableFuture<Vec<T>>
where
    T: Clone + Send + 'static,
{
    let result = CompletableFuture::new();
    if futures.is_empty() {
        result.complete(Vec::new());
        return result;
    }
    let count = futures.len();
    let values: Arc<Mutex<Vec<Option<T>>>> = Arc::new(Mutex::new(vec![None; count]));
    let remaining = Arc::new(AtomicUsize::new(count));
    for (index, future) in futures.into_iter().enumerate() {
        let result = result.clone();
        let values = Arc::clone(&values);
        let remaining = Arc::clone(&remaining);
        future.when_complete(Box::new(move |outcome| match outcome {
            Ok(value) => {
                values.lock().expect("allOf slot lock")[index] = Some(value);
                if remaining.fetch_sub(1, Ordering::SeqCst) == 1 {
                    let values = values
                        .lock()
                        .expect("allOf slot lock")
                        .iter()
                        .map(|value| value.clone().expect("every allOf value is present"))
                        .collect();
                    result.complete(values);
                }
            }
            Err(error) => result.complete_error(error),
        }));
    }
    result
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "the continuation panicked".to_owned()
    }
}

impl<T: Clone + fmt::Debug + Send + 'static> fmt::Debug for CompletableFuture<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &*self.inner.state.lock().expect("future state lock") {
            State::Pending(_) => formatter.write_str("CompletableFuture(Pending)"),
            State::Ready(result) => write!(formatter, "CompletableFuture({result:?})"),
        }
    }
}
