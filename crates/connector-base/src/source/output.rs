// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-core SourceOutput, ReaderOutput, Watermark,
// TimestampAssigner and WatermarkGenerator, and flink-runtime
// SourceOutputWithWatermarks at the module pin.

//! Reader-side output and watermark collaborators, ported from the pinned
//! Flink revision.
//!
//! Java hands a `SourceReader` an output object and lets it create per-split
//! views whose lifetime is owned by that output. Rust cannot retain a borrow of
//! a per-call output argument inside the reader, so `ReaderOutput` returns an
//! owned split output handle. Watermark state remains shared through
//! `Rc<RefCell<_>>`; this matches Flink's single-threaded output contract.

use std::io;

/// A progress indicator for an event-time stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Watermark {
    timestamp: i64,
}

impl Watermark {
    /// The watermark that signifies end-of-event-time.
    pub const MAX_WATERMARK: Self = Self {
        timestamp: i64::MAX,
    };

    pub const fn new(timestamp: i64) -> Self {
        Self { timestamp }
    }

    pub const fn timestamp(self) -> i64 {
        self.timestamp
    }
}

/// An output for watermarks and idleness, as in Flink's `WatermarkOutput`.
pub trait WatermarkOutput {
    /// Emitting a watermark also implicitly marks the output active.
    fn emit_watermark(&mut self, watermark: Watermark);

    fn mark_idle(&mut self);

    fn mark_active(&mut self);
}

/// A gateway for a source reader to emit records and watermarks.
///
/// Flink's single-threaded output contract maps to `&mut self`: the reader is
/// the only owner of a split output while it emits through it.
pub trait SourceOutput<T>: WatermarkOutput {
    fn collect(&mut self, record: T) -> io::Result<()>;

    fn collect_with_timestamp(&mut self, record: T, timestamp: i64) -> io::Result<()>;
}

/// The runtime-provided output for a source reader.
///
/// The Java interface extends `SourceOutput` and returns an existing split-local
/// output instance per split ID. Rust returns an owned handle, but implementations
/// must keep one shared split-local output state per ID: creating a handle again
/// must not reset a stateful watermark generator or timestamp assigner. The
/// implementation owns the shared state; the handle may be dropped and recreated.
pub trait ReaderOutput<T>: SourceOutput<T> {
    fn create_output_for_split(&mut self, split_id: &str) -> Box<dyn SourceOutput<T>>;

    fn release_output_for_split(&mut self, split_id: &str);
}

/// Assigns event-time timestamps, as in Flink's `TimestampAssigner`.
pub trait TimestampAssigner<T> {
    fn extract_timestamp(&mut self, element: &T, record_timestamp: i64) -> i64;
}

/// The value passed when no timestamp is attached to a record.
pub const NO_TIMESTAMP: i64 = i64::MIN;

/// Generates watermarks from events and periodic callbacks.
pub trait WatermarkGenerator<T> {
    fn on_event(&mut self, event: &T, event_timestamp: i64, output: &mut dyn WatermarkOutput);

    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkOutput);
}

/// The record side of `SourceOutputWithWatermarks`.
///
/// Flink writes a reused `StreamRecord` into `PushingAsyncDataInput.DataOutput`.
/// Koral has no stream-record carrier in this slice, so the smallest mapping is
/// a borrowed record plus its assigned timestamp. Borrowing keeps the event
/// available for the watermark generator after the record has been emitted,
/// exactly as the upstream ordering requires.
pub trait RecordOutput<T> {
    fn emit_record(&mut self, record: &T, timestamp: i64) -> io::Result<()>;
}

/// Flink's `SourceOutputWithWatermarks`: records go to one output, event-time
/// watermarks to a (possibly different) watermark output.
///
/// This output does not emit periodic watermarks automatically;
/// [`Self::emit_periodic_watermark`] must be called by the owner of the periodic
/// clock.
pub struct SourceOutputWithWatermarks<T> {
    records_output: Box<dyn RecordOutput<T>>,
    timestamp_assigner: Box<dyn TimestampAssigner<T>>,
    watermark_generator: Box<dyn WatermarkGenerator<T>>,
    on_event_watermark_output: Box<dyn WatermarkOutput>,
    periodic_watermark_output: Box<dyn WatermarkOutput>,
}

impl<T> SourceOutputWithWatermarks<T> {
    pub fn with_separate_outputs(
        records_output: Box<dyn RecordOutput<T>>,
        on_event_watermark_output: Box<dyn WatermarkOutput>,
        periodic_watermark_output: Box<dyn WatermarkOutput>,
        timestamp_assigner: Box<dyn TimestampAssigner<T>>,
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

    /// Emit a periodic watermark generated by the configured generator.
    pub fn emit_periodic_watermark(&mut self) {
        self.watermark_generator
            .on_periodic_emit(self.periodic_watermark_output.as_mut());
    }
}

impl<T> SourceOutput<T> for SourceOutputWithWatermarks<T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.collect_with_timestamp(record, NO_TIMESTAMP)
    }

    fn collect_with_timestamp(&mut self, record: T, timestamp: i64) -> io::Result<()> {
        let assigned_timestamp = self
            .timestamp_assigner
            .extract_timestamp(&record, timestamp);

        // IMPORTANT, as upstream: the event is emitted before the watermark
        // generator sees it, so a generated watermark never precedes its event.
        self.records_output
            .emit_record(&record, assigned_timestamp)?;
        self.watermark_generator.on_event(
            &record,
            assigned_timestamp,
            self.on_event_watermark_output.as_mut(),
        );
        Ok(())
    }
}

impl<T> WatermarkOutput for SourceOutputWithWatermarks<T> {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.on_event_watermark_output.emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.on_event_watermark_output.mark_idle();
    }

    fn mark_active(&mut self) {
        self.on_event_watermark_output.mark_active();
    }
}
