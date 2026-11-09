// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-runtime
// streaming.api.operators.source.SourceOutputWithWatermarks,
// streaming.api.operators.source.WatermarkToDataOutput,
// streaming.runtime.io.PushingAsyncDataInput.DataOutput and flink-core
// SourceOutput, and streaming.runtime.tasks.SourceOperatorStreamTask.AsyncDataOutputToOutput at the
// module pin.

//! Flink's source-side output stack: the record/watermark/status sink
//! (`DataOutput`), the `WatermarkOutput` adapter (`WatermarkToDataOutput`) and
//! `SourceOutputWithWatermarks`.
//!
//! The output is shared through `Rc<RefCell<...>>`, the Rust mapping for Java's
//! single reused `DataOutput` instance passed to `SourceOperator.emitNext`.

use crate::operators::Output;
use crate::source::timestamps::{NoOpWatermarkUpdateListener, WatermarkUpdateListener};
use crate::streamrecord::StreamRecord;
use crate::watermarkstatus::WatermarkStatus;
use koral_connector_api::eventtime::{
    NO_TIMESTAMP, TimestampAssigner, Watermark, WatermarkGenerator, WatermarkOutput,
};
use koral_connector_api::source::SourceOutput;
use std::cell::RefCell;
use std::io;
use std::rc::Rc;

/// A shared record/watermark/status sink.
pub type SharedDataOutput<T> = Rc<RefCell<dyn DataOutput<T>>>;

/// A shared watermark output.
pub type SharedWatermarkOutput = Rc<RefCell<dyn WatermarkOutput>>;

/// A shared timestamp assigner.
pub type SharedTimestampAssigner<T> = Rc<RefCell<dyn TimestampAssigner<T>>>;

/// Flink's `PushingAsyncDataInput.DataOutput`: the sink for one stream element.
///
/// Flink also has latency-marker, record-attribute and datastream-watermark
/// methods on this interface. Those carriers and their deferred features are not
/// ported; the source operator's three-element contract is complete here.
///
/// Record emission borrows the record because Flink reuses one `StreamRecord`
/// instance and the source output must feed the same value to the watermark
/// generator after emitting it.
pub trait DataOutput<T> {
    fn emit_record(&mut self, record: &StreamRecord<T>) -> io::Result<()>;

    fn emit_watermark(&mut self, watermark: Watermark) -> io::Result<()>;

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> io::Result<()>;
}

/// Flink's `SourceOperatorStreamTask.AsyncDataOutputToOutput`: what the source operator emits is
/// what the head of the chain emits. The operator's `emitNext` takes a [`DataOutput`]; this is the
/// one a source task gives it, in front of the chain's main operator output.
///
/// A failure of the chain reaches the reader that emitted the element as an `io::Error` whose
/// source is the chain's error; the metric group's `recordEmitted` is not ported.
pub struct AsyncDataOutputToOutput<T> {
    output: Rc<RefCell<dyn Output<T>>>,
}

impl<T> AsyncDataOutputToOutput<T> {
    pub fn new(output: Rc<RefCell<dyn Output<T>>>) -> Self {
        Self { output }
    }
}

impl<T> DataOutput<T> for AsyncDataOutputToOutput<T> {
    fn emit_record(&mut self, record: &StreamRecord<T>) -> io::Result<()> {
        self.output
            .borrow_mut()
            .collect(record)
            .map_err(io::Error::other)
    }

    fn emit_watermark(&mut self, watermark: Watermark) -> io::Result<()> {
        self.output
            .borrow_mut()
            .emit_watermark(watermark)
            .map_err(io::Error::other)
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> io::Result<()> {
        self.output
            .borrow_mut()
            .emit_watermark_status(status)
            .map_err(io::Error::other)
    }
}

/// An adapter from [`WatermarkOutput`] to a [`DataOutput`].
///
/// Watermark emission is monotonic: a watermark that does not advance the
/// maximum is dropped, but emitting any watermark still marks the output active,
/// as upstream does. A `DataOutput` failure is fatal because Flink rethrows it as
/// an unchecked `ExceptionInChainedOperatorException`; `WatermarkOutput` has no
/// error channel.
pub struct WatermarkToDataOutput<T> {
    output: SharedDataOutput<T>,
    watermark_emitted: Rc<RefCell<dyn WatermarkUpdateListener>>,
    max_watermark_so_far: i64,
    is_idle: bool,
}

impl<T> WatermarkToDataOutput<T> {
    /// Creates an output with a listener that ignores updates, as Flink's
    /// testing constructor does.
    pub fn new(output: SharedDataOutput<T>) -> Self {
        Self::with_listener(output, Rc::new(RefCell::new(NoOpWatermarkUpdateListener)))
    }

    /// Creates an output that reports updates to `watermark_emitted`.
    pub fn with_listener(
        output: SharedDataOutput<T>,
        watermark_emitted: Rc<RefCell<dyn WatermarkUpdateListener>>,
    ) -> Self {
        Self {
            output,
            watermark_emitted,
            max_watermark_so_far: i64::MIN,
            is_idle: false,
        }
    }

    fn emit_status(&mut self, status: WatermarkStatus) {
        self.output
            .borrow_mut()
            .emit_watermark_status(status)
            .unwrap_or_else(|error| panic!("failed to emit watermark status: {error}"));
    }

    fn mark_active_internally(&mut self) -> bool {
        if !self.is_idle {
            return true;
        }

        self.emit_status(WatermarkStatus::ACTIVE);
        self.watermark_emitted.borrow_mut().update_idle(false);
        self.is_idle = false;
        false
    }
}

impl<T> WatermarkOutput for WatermarkToDataOutput<T> {
    fn emit_watermark(&mut self, watermark: Watermark) {
        let new_watermark = watermark.timestamp();
        let watermark_advanced = new_watermark > self.max_watermark_so_far;
        if watermark_advanced {
            self.max_watermark_so_far = new_watermark;
            self.watermark_emitted
                .borrow_mut()
                .update_current_effective_watermark(self.max_watermark_so_far);
        }

        // Emitting a watermark implicitly marks this output active, independently
        // of whether the watermark advances the effective watermark. Otherwise a
        // source that resumes with watermarks that are not larger than the max
        // watermark so far would stay idle downstream.
        self.mark_active_internally();

        if !watermark_advanced {
            return;
        }

        self.output
            .borrow_mut()
            .emit_watermark(watermark)
            .unwrap_or_else(|error| panic!("failed to emit watermark: {error}"));
    }

    fn mark_idle(&mut self) {
        if self.is_idle {
            return;
        }

        self.emit_status(WatermarkStatus::IDLE);
        self.watermark_emitted.borrow_mut().update_idle(true);
        self.is_idle = true;
    }

    fn mark_active(&mut self) {
        self.mark_active_internally();
    }
}

/// Flink's `SourceOutputWithWatermarks`: records go to one output, event-time
/// watermarks to a (possibly different) watermark output.
///
/// This output does not emit periodic watermarks automatically;
/// [`Self::emit_periodic_watermark`] must be called by the owner of the periodic
/// clock.
pub struct SourceOutputWithWatermarks<T> {
    records_output: SharedDataOutput<T>,
    timestamp_assigner: SharedTimestampAssigner<T>,
    watermark_generator: Box<dyn WatermarkGenerator<T>>,
    on_event_watermark_output: SharedWatermarkOutput,
    periodic_watermark_output: SharedWatermarkOutput,
}

impl<T> SourceOutputWithWatermarks<T> {
    /// Creates an output with separate on-event and periodic watermark outputs.
    ///
    /// The main output passes the same `WatermarkToDataOutput` handle for both,
    /// as Flink does; split-local outputs pass the immediate and deferred
    /// multiplexer outputs.
    pub fn with_separate_outputs(
        records_output: SharedDataOutput<T>,
        on_event_watermark_output: SharedWatermarkOutput,
        periodic_watermark_output: SharedWatermarkOutput,
        timestamp_assigner: SharedTimestampAssigner<T>,
        watermark_generator: Box<dyn WatermarkGenerator<T>>,
    ) -> Self {
        Self {
            records_output,
            timestamp_assigner,
            watermark_generator,
            on_event_watermark_output,
            periodic_watermark_output,
        }
    }

    /// Emits a periodic watermark generated by the configured generator.
    pub fn emit_periodic_watermark(&mut self) {
        self.watermark_generator
            .on_periodic_emit(&mut *self.periodic_watermark_output.borrow_mut());
    }
}

impl<T> SourceOutput<T> for SourceOutputWithWatermarks<T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.collect_with_timestamp(record, NO_TIMESTAMP)
    }

    fn collect_with_timestamp(&mut self, record: T, timestamp: i64) -> io::Result<()> {
        let assigned_timestamp = self
            .timestamp_assigner
            .borrow_mut()
            .extract_timestamp(&record, timestamp);

        // IMPORTANT, as upstream: the event is emitted before the watermark
        // generator sees it, so a generated watermark never precedes its event.
        let record = StreamRecord::with_timestamp(record, assigned_timestamp);
        self.records_output.borrow_mut().emit_record(&record)?;
        self.watermark_generator.on_event(
            record.value(),
            assigned_timestamp,
            &mut *self.on_event_watermark_output.borrow_mut(),
        );
        Ok(())
    }
}

impl<T> WatermarkOutput for SourceOutputWithWatermarks<T> {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.on_event_watermark_output
            .borrow_mut()
            .emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.on_event_watermark_output.borrow_mut().mark_idle();
    }

    fn mark_active(&mut self) {
        self.on_event_watermark_output.borrow_mut().mark_active();
    }
}
