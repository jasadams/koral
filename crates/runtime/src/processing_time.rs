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
// Modified for Koral from flink-core
// api/common/operators/ProcessingTimeService.java and flink-runtime
// streaming/runtime/tasks/ProcessingTimeService.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `ProcessingTimeService`: current processing time, one-shot timers
//! and periodic callbacks.
//!
//! The service is injected. Koral creates no timer thread; an implementation
//! may be driven by the caller's task loop, as Flink's task-owned timer service
//! is. `quiesce` returns the hand-rolled [`CompletableFuture`].

use crate::concurrent::CompletableFuture;
use koral_connector_api::util::clock::Clock;
use std::sync::Arc;

/// A callback registered with [`ProcessingTimeService`].
///
/// Flink's callback declares checked exceptions. No ported caller handles them;
/// a failing callback therefore fails the task instead of returning a typed
/// error, matching the unchecked path through the source mailbox.
pub trait ProcessingTimeCallback: 'static {
    /// Invoked with the time the callback was registered for.
    fn on_processing_time(&mut self, timestamp: i64);
}

/// A handle to a registered timer.
///
/// Flink returns `ScheduledFuture`; this port keeps only the cancellation and
/// state queries the source operator uses.
pub trait TimerHandle {
    /// Cancels the timer. Returns whether a pending timer was cancelled.
    fn cancel(&self) -> bool;

    /// Whether the timer was cancelled.
    fn is_cancelled(&self) -> bool;
}

/// Defines the current processing time and schedules callbacks.
pub trait ProcessingTimeService {
    /// The clock associated with this service.
    ///
    /// Upstream `ProcessingTimeService extends
    /// org.apache.flink.api.common.operators.ProcessingTimeService` and adds
    /// `getClock()`; both are flattened here.
    fn get_clock(&self) -> Arc<dyn Clock>;

    /// The current processing time in milliseconds.
    ///
    /// Upstream's default reads the clock's absolute time; an implementation may
    /// override it.
    fn get_current_processing_time(&self) -> i64 {
        self.get_clock().absolute_time_millis()
    }

    /// Registers a one-shot callback for `timestamp`.
    fn register_timer(
        &self,
        timestamp: i64,
        target: Box<dyn ProcessingTimeCallback>,
    ) -> Box<dyn TimerHandle>;

    /// Registers a callback repeatedly at a fixed rate.
    fn schedule_at_fixed_rate(
        &self,
        callback: Box<dyn ProcessingTimeCallback>,
        initial_delay: i64,
        period: i64,
    ) -> Box<dyn TimerHandle>;

    /// Registers a callback repeatedly with a fixed delay.
    fn schedule_with_fixed_delay(
        &self,
        callback: Box<dyn ProcessingTimeCallback>,
        initial_delay: i64,
        period: i64,
    ) -> Box<dyn TimerHandle>;

    /// Prevents pending timers from firing and returns a never-firing mock
    /// handle for later registrations, as upstream's timer service does.
    ///
    /// Timers already running are allowed to finish; the returned future is
    /// completed when quiescing is done.
    fn quiesce(&self) -> CompletableFuture<()>;
}
