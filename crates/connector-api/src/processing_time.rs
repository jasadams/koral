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
// Modified for Koral from flink-core api/common/operators/ProcessingTimeService.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's public `ProcessingTimeService`: the current processing time and one-shot timers,
//! which a sink writer or a source reader may use. The runtime's `ProcessingTimeService`
//! extends it with the clock, the periodic schedules and `quiesce`, as Flink's
//! `streaming.runtime.tasks.ProcessingTimeService` extends this one.
//!
//! A service is single-threaded, as the task mailbox it belongs to is: it is shared with
//! `Rc`, and its callbacks are not `Send`.

/// A callback registered with [`ProcessingTimeService`].
///
/// Flink's callback declares checked exceptions. No ported caller handles them; a failing
/// callback therefore fails the task instead of returning a typed error.
pub trait ProcessingTimeCallback: 'static {
    /// Invoked with the time the callback was registered for.
    fn on_processing_time(&mut self, timestamp: i64);
}

/// A handle to a registered timer.
///
/// Flink returns `ScheduledFuture`; this port keeps only the cancellation and state queries
/// the ported callers use.
pub trait TimerHandle {
    /// Cancels the timer. Returns whether a pending timer was cancelled.
    fn cancel(&self) -> bool;

    /// Whether the timer was cancelled.
    fn is_cancelled(&self) -> bool;
}

/// Flink `ProcessingTimeService` of `flink-core`.
pub trait ProcessingTimeService {
    /// `getCurrentProcessingTime`: the current processing time in milliseconds.
    fn get_current_processing_time(&self) -> i64;

    /// `registerTimer`: registers a one-shot callback for `timestamp`.
    fn register_timer(
        &self,
        timestamp: i64,
        target: Box<dyn ProcessingTimeCallback>,
    ) -> Box<dyn TimerHandle>;
}
