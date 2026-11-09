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
// streaming/runtime/tasks/{SystemProcessingTimeService,NeverCompleteFuture}.java (the
// `ScheduledThreadPoolExecutor` and `ScheduledFuture` they use) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The scheduled executor that [`crate::tasks::SystemProcessingTimeService`] runs its timers on:
//! Flink's `ScheduledThreadPoolExecutor` with one thread, and the `ScheduledFuture` it returns.
//!
//! This crate creates no thread. The composition root implements the trait over a thread it owns
//! and joins, and injects it, as it injects every other executor.
//!
//! How the Java maps:
//!
//! - `ScheduledThreadPoolExecutor` is a class that `SystemProcessingTimeService` subclasses to
//!   hook `terminated()`. An injected executor cannot be subclassed, so the hook is
//!   [`ScheduledExecutorService::termination`], a future the executor completes when it has
//!   terminated.
//! - `shutdownNow` interrupts the task that is running. A Rust thread cannot be interrupted: the
//!   task keeps running to its end, and `shutdown_now` drops what is queued.
//! - `RejectedExecutionException` is [`RejectedExecution`].

use crate::concurrent::CompletableFuture;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// Flink `RejectedExecutionException`: the executor was shut down.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RejectedExecution;

impl fmt::Display for RejectedExecution {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the scheduled executor does not accept tasks")
    }
}

impl std::error::Error for RejectedExecution {}

/// Flink's `ScheduledFuture`, as far as the timer service and its callers use it.
pub trait ScheduledFuture: Send + Sync {
    /// Flink `cancel(false)`: returns whether this call cancelled the task. A task that ran, or
    /// was cancelled before, is not cancelled again.
    fn cancel(&self) -> bool;

    /// Flink `isCancelled`.
    fn is_cancelled(&self) -> bool;

    /// Flink `isDone`: the task ran (a periodic task never does), or was cancelled.
    fn is_done(&self) -> bool;

    /// Waits up to `timeout` for [`Self::is_done`]. Returns whether it is.
    fn wait_done(&self, timeout: Duration) -> bool;
}

/// Flink's `ScheduledThreadPoolExecutor`, as far as `SystemProcessingTimeService` uses it, with
/// one thread and the policies the service sets: a cancelled task is removed, and a shutdown
/// drops the delayed and the periodic tasks that are queued.
pub trait ScheduledExecutorService: Send + Sync {
    /// Flink `schedule(task, delay, MILLISECONDS)`.
    fn schedule(
        &self,
        delay: Duration,
        task: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<Arc<dyn ScheduledFuture>, RejectedExecution>;

    /// Flink `scheduleAtFixedRate`.
    fn schedule_at_fixed_rate(
        &self,
        initial_delay: Duration,
        period: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) -> Result<Arc<dyn ScheduledFuture>, RejectedExecution>;

    /// Flink `scheduleWithFixedDelay`.
    fn schedule_with_fixed_delay(
        &self,
        initial_delay: Duration,
        delay: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) -> Result<Arc<dyn ScheduledFuture>, RejectedExecution>;

    /// Flink `shutdown`: no task is accepted, the queued delayed and periodic tasks are dropped,
    /// and the task that is running finishes.
    fn shutdown(&self);

    /// Flink `shutdownNow`: as [`Self::shutdown`]; a running task is not interrupted.
    fn shutdown_now(&self);

    /// Flink `isTerminated`: shut down, and no task is running.
    fn is_terminated(&self) -> bool;

    /// Flink `awaitTermination`: waits up to `timeout`, returns whether the executor terminated.
    fn await_termination(&self, timeout: Duration) -> bool;

    /// Completes when the executor has terminated: the hook Flink's `ScheduledTaskExecutor`
    /// overrides as `terminated()`.
    fn termination(&self) -> CompletableFuture<()>;

    /// Flink `getQueue().size()`: the tasks that wait to run.
    fn queue_size(&self) -> usize;
}

/// Flink `NeverCompleteFuture`: what a quiesced timer service returns in place of a timer that
/// will never fire. It is never done; only `cancel` changes it.
pub struct NeverCompleteFuture {
    delay: Duration,
    cancelled: std::sync::Mutex<bool>,
    changed: std::sync::Condvar,
}

impl NeverCompleteFuture {
    /// A future that reports `delay` and never completes.
    pub fn new(delay: Duration) -> Self {
        Self {
            delay,
            cancelled: std::sync::Mutex::new(false),
            changed: std::sync::Condvar::new(),
        }
    }

    /// Flink `getDelay`.
    pub fn delay(&self) -> Duration {
        self.delay
    }
}

impl ScheduledFuture for NeverCompleteFuture {
    fn cancel(&self) -> bool {
        let mut cancelled = self
            .cancelled
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *cancelled = true;
        self.changed.notify_all();
        true
    }

    fn is_cancelled(&self) -> bool {
        *self
            .cancelled
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn is_done(&self) -> bool {
        false
    }

    /// Never done: waits the whole `timeout`, or until `cancel` wakes it, and returns `false`.
    fn wait_done(&self, timeout: Duration) -> bool {
        let guard = self
            .cancelled
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = self
            .changed
            .wait_timeout_while(guard, timeout, |cancelled| !*cancelled)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        false
    }
}
