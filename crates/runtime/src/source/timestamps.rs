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
// streaming/api/operators/source/TimestampsAndWatermarks.java and
// flink-core api/common/eventtime/WatermarkGeneratorSupplier.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `TimestampsAndWatermarks`: timestamp extraction and watermark
//! generation logic for a source reader.
//!
//! The progressive and no-op implementations live with the source operator port;
//! this module holds the contracts they share.

use crate::source::output::SharedDataOutput;
use koral_connector_api::eventtime::WatermarkGenerator;
use koral_connector_api::source::ReaderOutput;
use std::cell::RefCell;
use std::rc::Rc;

/// Listener for watermark and idleness updates from the event-time logic.
///
/// Flink nests this interface in `TimestampsAndWatermarks`; the methods and
/// their order are unchanged.
pub trait WatermarkUpdateListener {
    /// Called when the effective idleness changes.
    fn update_idle(&mut self, is_idle: bool);

    /// Called when the effective watermark advances.
    fn update_current_effective_watermark(&mut self, watermark: i64);

    /// Called when a split's watermark advances.
    fn update_current_split_watermark(&mut self, split_id: &str, watermark: i64);

    /// Called when a split's idleness changes.
    fn update_current_split_idle(&mut self, split_id: &str, idle: bool);

    /// Called when a split is finished and its output is released.
    fn split_finished(&mut self, split_id: &str);
}

/// A listener that ignores every update.
pub struct NoOpWatermarkUpdateListener;

impl WatermarkUpdateListener for NoOpWatermarkUpdateListener {
    fn update_idle(&mut self, _is_idle: bool) {}

    fn update_current_effective_watermark(&mut self, _watermark: i64) {}

    fn update_current_split_watermark(&mut self, _split_id: &str, _watermark: i64) {}

    fn update_current_split_idle(&mut self, _split_id: &str, _idle: bool) {}

    fn split_finished(&mut self, _split_id: &str) {}
}

/// The event-time logic held by a source operator.
///
/// The listener is shared with the operator; `Rc<RefCell<...>>` is the
/// Rust-forced replacement for Java's shared object reference.
///
/// Step-8 implementation note: keep the listener state in a separate
/// `Rc<RefCell<...>>` owned by the operator rather than making the operator
/// itself the listener. A self-reference would need a cycle, and a re-entrant
/// callback while `emit_next` holds the same `RefCell` would panic.
pub trait TimestampsAndWatermarks<T> {
    /// Creates the main reader output over the given data output.
    fn create_main_output(
        &mut self,
        output: SharedDataOutput<T>,
        watermark_callback: Rc<RefCell<dyn WatermarkUpdateListener>>,
    ) -> Box<dyn ReaderOutput<T>>;

    /// Starts periodic watermark emission, if configured.
    fn start_periodic_watermark_emits(&mut self);

    /// Stops periodic watermark emission.
    fn stop_periodic_watermark_emits(&mut self);

    /// Emits a watermark immediately.
    fn emit_immediate_watermark(&mut self, wall_clock_timestamp: i64);
}

/// Creates a fresh watermark generator for one output.
///
/// Flink's `WatermarkStrategy` is both a timestamp assigner factory and a
/// watermark-generator factory. Koral keeps the assigner and generator
/// contracts separate; this factory supplies the per-split generator instances
/// the progressive implementation needs. The progressive implementation lands
/// with `SourceOperator`; the contract is kept here so step 8 consumes the
/// approved shape rather than inventing a second factory.
pub trait WatermarkGeneratorFactory<T> {
    fn create_watermark_generator(&self) -> Box<dyn WatermarkGenerator<T>>;
}

impl<T, F> WatermarkGeneratorFactory<T> for F
where
    F: Fn() -> Box<dyn WatermarkGenerator<T>>,
{
    fn create_watermark_generator(&self) -> Box<dyn WatermarkGenerator<T>> {
        self()
    }
}
