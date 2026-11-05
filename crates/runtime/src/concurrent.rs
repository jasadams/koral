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

use std::fmt;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// A future completion failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FutureError {
    /// The future was completed exceptionally with a message.
    Failed(String),
    /// The wait exceeded its deadline.
    Timeout,
}

impl fmt::Display for FutureError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed(message) => write!(formatter, "{message}"),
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

impl<T: Clone + fmt::Debug + Send + 'static> fmt::Debug for CompletableFuture<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &*self.inner.state.lock().expect("future state lock") {
            State::Pending(_) => formatter.write_str("CompletableFuture(Pending)"),
            State::Ready(result) => write!(formatter, "CompletableFuture({result:?})"),
        }
    }
}
