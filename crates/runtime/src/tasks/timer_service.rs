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
// streaming/runtime/tasks/{TimerService,SystemProcessingTimeService,
// ProcessingTimeServiceUtil}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `TimerService` and its system implementation, `SystemProcessingTimeService`: the
//! current processing time, and timers that fire on the timer thread.
//!
//! The timer thread is the injected [`ScheduledExecutorService`]. A timer's callback runs on it;
//! the task's [`crate::tasks::ProcessingTimeServiceImpl`] hands each firing to the task thread
//! through the mailbox.
//!
//! The life cycle has three phases, as in Flink: alive (timers are registered and fire);
//! quiesced, after [`TimerService::quiesce`] (a registration returns a future that never
//! completes, queued timers do not fire, and the ones that run finish); and shut down, after
//! [`TimerService::shutdown_service`] (a registration panics).
//!
//! How the Java maps:
//!
//! - The callback is a `Send` closure that returns a `Result` ([`TimerCallback`]). Java's
//!   `ProcessingTimeCallback` is a plain object; a Rust timer callback runs on the timer thread,
//!   and the operators' callbacks (which are not `Send`) stay on the task thread behind the
//!   task's registry (see [`crate::tasks::ProcessingTimeServiceImpl`]).
//! - A registration on a service that is shut down panics with Flink's `IllegalStateException`
//!   message, as no ported caller catches it.
//! - `shutdownServiceUninterruptible` does not defend against interruption, because a Rust thread
//!   is not interrupted: it shuts the service down and waits for the executor to terminate.
//! - `finalize` (the safety net that shuts the service down when it is garbage collected) is
//!   `Drop`.

use crate::concurrent::CompletableFuture;
use crate::operators::OperatorError;
use crate::tasks::scheduled_executor::{
    NeverCompleteFuture, RejectedExecution, ScheduledExecutorService, ScheduledFuture,
};
use koral_connector_api::util::clock::{Clock, SystemClock};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

/// A callback of a timer: called on the timer thread with the time it was registered for.
pub type TimerCallback = Box<dyn FnMut(i64) -> Result<(), OperatorError> + Send + 'static>;

/// What the service does with a failure of a callback: Flink's `ExceptionHandler`.
pub type ExceptionHandler = Arc<dyn Fn(OperatorError) + Send + Sync + 'static>;

/// Flink's `TimerService`, which extends `ProcessingTimeService` with `isTerminated` and the
/// shutdown methods.
pub trait TimerService: Send + Sync {
    /// Flink `getClock`.
    fn get_clock(&self) -> Arc<dyn Clock>;

    /// Flink `getCurrentProcessingTime`: the clock's absolute time in milliseconds.
    fn get_current_processing_time(&self) -> i64 {
        self.get_clock().absolute_time_millis()
    }

    /// Flink `registerTimer`: runs `callback` no sooner than `timestamp`, without strong
    /// guarantees of order. Always returns a future, even when the service is quiesced.
    fn register_timer(&self, timestamp: i64, callback: TimerCallback) -> Arc<dyn ScheduledFuture>;

    /// Flink `scheduleAtFixedRate`.
    fn schedule_at_fixed_rate(
        &self,
        callback: TimerCallback,
        initial_delay: i64,
        period: i64,
    ) -> Arc<dyn ScheduledFuture>;

    /// Flink `scheduleWithFixedDelay`.
    fn schedule_with_fixed_delay(
        &self,
        callback: TimerCallback,
        initial_delay: i64,
        period: i64,
    ) -> Arc<dyn ScheduledFuture>;

    /// Flink `quiesce`: stops new timers and the queued ones; the future completes when the
    /// timers that were running have finished.
    fn quiesce(&self) -> CompletableFuture<()>;

    /// Flink `isTerminated`: the service has been shut down.
    fn is_terminated(&self) -> bool;

    /// Flink `shutdownService`: no timer waits for any timer to complete, and a later
    /// registration panics.
    fn shutdown_service(&self);

    /// Flink `shutdownServiceUninterruptible`: shuts down and waits up to `timeout_ms` for the
    /// timers that were running. Returns whether the shutdown completed.
    fn shutdown_service_uninterruptible(&self, timeout_ms: u64) -> bool;
}

/// Flink `ProcessingTimeServiceUtil.getProcessingTimeDelay`: the remaining delay of a timer. A
/// timer for now or the future waits 1 ms more, to align with the watermark: a watermark T says
/// no element at T or before follows, so a timer for T must not fire in the millisecond T.
pub fn get_processing_time_delay(processing_timestamp: i64, current_timestamp: i64) -> i64 {
    if processing_timestamp >= current_timestamp {
        processing_timestamp
            .saturating_sub(current_timestamp)
            .saturating_add(1)
    } else {
        0
    }
}

const STATUS_ALIVE: u8 = 0;
const STATUS_QUIESCED: u8 = 1;
const STATUS_SHUTDOWN: u8 = 2;

/// Flink's `SystemProcessingTimeService`: the system clock, and timers on one executor thread.
pub struct SystemProcessingTimeService {
    executor: Arc<dyn ScheduledExecutorService>,
    exception_handler: ExceptionHandler,
    status: Arc<AtomicU8>,
    quiesce_completed: CompletableFuture<()>,
}

impl SystemProcessingTimeService {
    /// A service over `executor`, which must be a new one with one thread: the service shuts it
    /// down. `exception_handler` receives the failure of a callback.
    pub fn new(
        executor: Arc<dyn ScheduledExecutorService>,
        exception_handler: ExceptionHandler,
    ) -> Self {
        let quiesce_completed = CompletableFuture::new();
        // Flink's `ScheduledTaskExecutor.terminated()`.
        let completed = quiesce_completed.clone();
        executor
            .termination()
            .when_complete(Box::new(move |_| completed.complete(())));
        Self {
            executor,
            exception_handler,
            status: Arc::new(AtomicU8::new(STATUS_ALIVE)),
            quiesce_completed,
        }
    }

    /// Flink `isAlive`.
    pub fn is_alive(&self) -> bool {
        self.status.load(Ordering::SeqCst) == STATUS_ALIVE
    }

    /// Flink `getNumTasksScheduled`: the timers that wait to fire.
    pub fn get_num_tasks_scheduled(&self) -> usize {
        self.executor.queue_size()
    }

    /// Flink `shutdownAndAwaitPending`: shuts the service down and waits up to `timeout` for the
    /// executor to terminate.
    pub fn shutdown_and_await_pending(&self, timeout: Duration) -> bool {
        self.shutdown_service();
        self.executor.await_termination(timeout)
    }

    fn rejected(&self, delay: i64) -> Arc<dyn ScheduledFuture> {
        match self.status.load(Ordering::SeqCst) {
            STATUS_QUIESCED => Arc::new(NeverCompleteFuture::new(millis(delay))),
            STATUS_SHUTDOWN => panic!("Timer service is shut down"),
            // The executor refused a task while the service is alive: nothing else rejects.
            _ => panic!("the timer executor rejected a task"),
        }
    }

    fn scheduled_task(
        &self,
        callback: TimerCallback,
        next_timestamp: i64,
        period: i64,
        fixed_delay: bool,
    ) -> ScheduledTask {
        ScheduledTask {
            service_status: Arc::clone(&self.status),
            exception_handler: Arc::clone(&self.exception_handler),
            callback,
            next_timestamp,
            period,
            fixed_delay,
        }
    }

    fn schedule_repeatedly(
        &self,
        callback: TimerCallback,
        initial_delay: i64,
        period: i64,
        fixed_delay: bool,
    ) -> Arc<dyn ScheduledFuture> {
        let next_timestamp = self
            .get_current_processing_time()
            .saturating_add(initial_delay);
        let mut task = self.scheduled_task(callback, next_timestamp, period, fixed_delay);
        let run = Box::new(move || task.run());
        // Flink registers directly and reacts to the status only on a rejection, to save a
        // volatile read per timer.
        let scheduled = if fixed_delay {
            self.executor
                .schedule_with_fixed_delay(millis(initial_delay), millis(period), run)
        } else {
            self.executor
                .schedule_at_fixed_rate(millis(initial_delay), millis(period), run)
        };
        match scheduled {
            Ok(future) => future,
            Err(RejectedExecution) => self.rejected(initial_delay),
        }
    }
}

impl TimerService for SystemProcessingTimeService {
    fn get_clock(&self) -> Arc<dyn Clock> {
        Arc::new(SystemClock::new())
    }

    fn register_timer(&self, timestamp: i64, callback: TimerCallback) -> Arc<dyn ScheduledFuture> {
        let delay = get_processing_time_delay(timestamp, self.get_current_processing_time());
        let mut task = self.scheduled_task(callback, timestamp, 0, false);
        match self
            .executor
            .schedule(millis(delay), Box::new(move || task.run()))
        {
            Ok(future) => future,
            Err(RejectedExecution) => self.rejected(delay),
        }
    }

    fn schedule_at_fixed_rate(
        &self,
        callback: TimerCallback,
        initial_delay: i64,
        period: i64,
    ) -> Arc<dyn ScheduledFuture> {
        self.schedule_repeatedly(callback, initial_delay, period, false)
    }

    fn schedule_with_fixed_delay(
        &self,
        callback: TimerCallback,
        initial_delay: i64,
        period: i64,
    ) -> Arc<dyn ScheduledFuture> {
        self.schedule_repeatedly(callback, initial_delay, period, true)
    }

    fn quiesce(&self) -> CompletableFuture<()> {
        if self
            .status
            .compare_exchange(
                STATUS_ALIVE,
                STATUS_QUIESCED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
        {
            self.executor.shutdown();
        }
        self.quiesce_completed.clone()
    }

    fn is_terminated(&self) -> bool {
        self.status.load(Ordering::SeqCst) == STATUS_SHUTDOWN
    }

    fn shutdown_service(&self) {
        let moved = self
            .status
            .compare_exchange(
                STATUS_ALIVE,
                STATUS_SHUTDOWN,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
            || self
                .status
                .compare_exchange(
                    STATUS_QUIESCED,
                    STATUS_SHUTDOWN,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok();
        if moved {
            self.executor.shutdown_now();
        }
    }

    fn shutdown_service_uninterruptible(&self, timeout_ms: u64) -> bool {
        self.shutdown_and_await_pending(Duration::from_millis(timeout_ms))
    }
}

impl Drop for SystemProcessingTimeService {
    /// Flink's `finalize`: the safety net that destroys the executor.
    fn drop(&mut self) {
        self.executor.shutdown_now();
    }
}

fn millis(value: i64) -> Duration {
    Duration::from_millis(u64::try_from(value).unwrap_or(0))
}

/// Flink's `SystemProcessingTimeService.ScheduledTask`: runs the callback with the time it was
/// scheduled for while the service is alive, and reports a failure to the exception handler.
struct ScheduledTask {
    service_status: Arc<AtomicU8>,
    exception_handler: ExceptionHandler,
    callback: TimerCallback,
    next_timestamp: i64,
    period: i64,
    fixed_delay: bool,
}

impl ScheduledTask {
    fn run(&mut self) {
        if self.service_status.load(Ordering::SeqCst) != STATUS_ALIVE {
            return;
        }
        if let Err(error) = (self.callback)(self.next_timestamp) {
            (self.exception_handler)(error);
        }
        self.next_timestamp = if self.fixed_delay {
            SystemClock::new()
                .absolute_time_millis()
                .saturating_add(self.period)
        } else {
            self.next_timestamp.saturating_add(self.period)
        };
    }
}
