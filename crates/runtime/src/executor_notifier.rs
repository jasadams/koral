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
// Modified for Koral from flink-runtime source/coordinator/ExecutorNotifier.java
// and its ExecutorNotifierTest at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Direct port of Flink's `ExecutorNotifier`.
//!
//! Upstream mapping:
//!
//! | Flink | Rust |
//! |---|---|
//! | `ScheduledExecutorService workerExecutor` | `Arc<dyn ScheduledExecutor>` |
//! | `Executor executorToNotify` | `Arc<dyn Executor>` |
//! | `notifyReadyAsync(Callable<T>, BiConsumer<T, Throwable>)` | [`ExecutorNotifier::notify_ready_async`] |
//! | `notifyReadyAsync(Callable<T>, BiConsumer<T, Throwable>, long, long)` | [`ExecutorNotifier::notify_ready_async_periodic`] |
//!
//! The worker executor runs the callable; the notify executor then runs the
//! handler exactly once with `Ok(value)` or `Err(error)`. The handler is always
//! submitted to the notify executor, so a notify executor that runs tasks inline
//! runs it on the calling worker thread. Each callable completion submits one
//! handler task, so handlers are delivered in callable-completion order.
//!
//! Rust-specific deviations:
//!
//! 1. `Callable.call()`'s checked exception is represented by [`std::io::Result`].
//!    Ordinary failures are delivered to the handler rather than thrown.
//! 2. Java's `catch (Throwable)` also catches panics and JVM errors. Rust does not
//!    catch panics: a panic in the callable or handler unwinds on the executor that
//!    ran it and poisons that attempt. A handler panic therefore surfaces through
//!    the notify executor's uncaught-panic path, exactly as Java's uncaught
//!    exception handler receives a panic thrown by `BiConsumer.accept`.
//! 3. Registration has no returned handle. Java ignores the `ScheduledFuture`
//!    returned by `scheduleAtFixedRate`; the executor owner owns shutdown instead
//!    of a notifier-local cancellation token.
//! 4. `Executor` and `ScheduledExecutor` return no rejection result. Java's
//!    `execute` can throw `RejectedExecutionException`, which the notifier catches
//!    and forwards as a handler error; a Rust executor must handle its own
//!    rejection instead (normally by panicking or refusing at shutdown). This is
//!    an executor-contract boundary, not a silent success path.
//!
//! A [`ScheduledExecutor`] must not run concurrent executions of the same
//! fixed-rate task, matching `ScheduledExecutorService#scheduleAtFixedRate`.
//! Different notifications may execute concurrently, as upstream documents.

use std::io;
use std::sync::Arc;
use std::time::Duration;

/// An executor that runs one owned one-shot task.
///
/// Java's `Executor.execute` offers no completion signal; an implementation may
/// run the task inline or queue it. The bounds let a notifier retain the executor
/// and submit work from any thread.
pub trait Executor: Send + Sync + 'static {
    /// Runs `task` on this executor.
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>);
}

/// An executor that can additionally register one fixed-rate task.
///
/// `schedule_at_fixed_rate` mirrors
/// `ScheduledExecutorService#scheduleAtFixedRate`: the first execution waits for
/// `initial_delay`, later executions follow `period`, and executions of this task
/// do not overlap. `period` must be positive.
pub trait ScheduledExecutor: Executor {
    /// Registers `task` for repeated execution after `initial_delay` and every
    /// `period` thereafter.
    fn schedule_at_fixed_rate(
        &self,
        initial_delay: Duration,
        period: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    );
}

/// Coordinates a worker executor and a mailbox-style notify executor.
///
/// See the [module documentation](self) for the upstream mapping and the
/// documented deviations.
pub struct ExecutorNotifier {
    worker: Arc<dyn ScheduledExecutor>,
    notify: Arc<dyn Executor>,
}

impl ExecutorNotifier {
    /// Creates a notifier from the executor that runs callables and the executor
    /// that runs handlers.
    pub fn new(worker: Arc<dyn ScheduledExecutor>, notify: Arc<dyn Executor>) -> Self {
        Self { worker, notify }
    }

    /// Runs `callable` once on the worker executor and submits one handler task
    /// with its result.
    ///
    /// The handler runs exactly once, on the notify executor, and is not called
    /// if the callable panics. Multiple notifications may run their callables and
    /// handlers concurrently, as upstream documents.
    pub fn notify_ready_async<T, F, H>(&self, callable: F, handler: H)
    where
        T: Send + 'static,
        F: FnOnce() -> io::Result<T> + Send + 'static,
        H: FnOnce(io::Result<T>) + Send + 'static,
    {
        let notify = Arc::clone(&self.notify);
        self.worker.execute(Box::new(move || {
            let result = callable();
            notify.execute(Box::new(move || handler(result)));
        }));
    }

    /// Registers `callable` on the worker executor at a fixed rate and submits
    /// one handler task with each invocation's result.
    ///
    /// The handler instance is shared across invocations because Java reuses the
    /// same `BiConsumer` instance. Each tick submits one notification task, so a
    /// handler that blocks delays later handler invocations but does not skip
    /// callable results.
    ///
    /// # Panics
    ///
    /// Panics if `period` is zero. `ScheduledExecutorService#scheduleAtFixedRate`
    /// rejects a non-positive period with `IllegalArgumentException`; a Rust
    /// [`Duration`] cannot be negative, so only zero needs to be rejected.
    pub fn notify_ready_async_periodic<T, F, H>(
        &self,
        callable: F,
        handler: H,
        initial_delay: Duration,
        period: Duration,
    ) where
        T: Send + 'static,
        F: FnMut() -> io::Result<T> + Send + 'static,
        H: Fn(io::Result<T>) + Send + Sync + 'static,
    {
        assert!(period > Duration::ZERO, "period must be positive");

        let notify = Arc::clone(&self.notify);
        let handler = Arc::new(handler);
        let mut callable = callable;
        self.worker.schedule_at_fixed_rate(
            initial_delay,
            period,
            Box::new(move || {
                let result = callable();
                let notify = Arc::clone(&notify);
                let handler = Arc::clone(&handler);
                notify.execute(Box::new(move || handler(result)));
            }),
        );
    }
}
