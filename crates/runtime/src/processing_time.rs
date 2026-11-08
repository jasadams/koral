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

pub use koral_connector_api::processing_time::{ProcessingTimeCallback, TimerHandle};

/// Defines the current processing time and schedules callbacks.
///
/// Flink's `streaming.runtime.tasks.ProcessingTimeService` extends
/// `org.apache.flink.api.common.operators.ProcessingTimeService`, which has
/// `getCurrentProcessingTime` and `registerTimer`; those two are the
/// `koral_connector_api` supertrait, and this trait adds the rest.
///
/// Flink's `getCurrentProcessingTime` has a default here that reads the clock. A Rust trait
/// cannot give a default to a supertrait's method, so every implementation provides it;
/// [`clock_processing_time`] is the default's body.
pub trait ProcessingTimeService:
    koral_connector_api::processing_time::ProcessingTimeService
{
    /// The clock associated with this service.
    fn get_clock(&self) -> Arc<dyn Clock>;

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

    /// Prevents pending timers from firing. Later registrations return a
    /// never-firing mock handle, as upstream's timer service does.
    ///
    /// Timers already running are allowed to finish; the returned future is
    /// completed when quiescing is done.
    fn quiesce(&self) -> CompletableFuture<()>;
}

/// The body of Flink's default `getCurrentProcessingTime`: the clock's absolute time.
pub fn clock_processing_time(service: &dyn ProcessingTimeService) -> i64 {
    service.get_clock().absolute_time_millis()
}
