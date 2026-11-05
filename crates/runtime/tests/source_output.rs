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
// streaming/api/operators/source/SourceOutputWithWatermarksTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `SourceOutputWithWatermarksTest`: record/watermark ordering and the
//! no-timestamp value.

use koral_connector_api::eventtime::{
    AscendingTimestampsWatermarks, NO_TIMESTAMP, TimestampAssigner, Watermark, WatermarkGenerator,
    WatermarkOutput,
};
use koral_connector_api::source::SourceOutput;
use koral_runtime::source::SourceOutputWithWatermarks;
use koral_runtime::source::output::{DataOutput, SharedDataOutput, SharedWatermarkOutput};
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::test_utils::{RecordingDataOutput, RecordingWatermarkOutput};
use koral_runtime::watermarkstatus::WatermarkStatus;
use std::cell::RefCell;
use std::io;
use std::rc::Rc;

#[derive(Default)]
struct OutputSequence {
    events: Vec<&'static str>,
    records: Vec<(i64, i64)>,
    watermarks: Vec<i64>,
}

struct SequenceDataOutput {
    sequence: Rc<RefCell<OutputSequence>>,
}

impl DataOutput<i64> for SequenceDataOutput {
    fn emit_record(&mut self, record: &StreamRecord<i64>) -> io::Result<()> {
        let mut sequence = self.sequence.borrow_mut();
        sequence.events.push("record");
        sequence.records.push((*record.value(), record.timestamp()));
        Ok(())
    }

    fn emit_watermark(&mut self, _watermark: Watermark) -> io::Result<()> {
        Ok(())
    }

    fn emit_watermark_status(&mut self, _status: WatermarkStatus) -> io::Result<()> {
        Ok(())
    }
}

struct SequenceWatermarkOutput {
    sequence: Rc<RefCell<OutputSequence>>,
}

impl WatermarkOutput for SequenceWatermarkOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        let mut sequence = self.sequence.borrow_mut();
        sequence.events.push("watermark");
        sequence.watermarks.push(watermark.timestamp());
    }

    fn mark_idle(&mut self) {}

    fn mark_active(&mut self) {}
}

struct EmitEventTimestamp;

impl WatermarkGenerator<i64> for EmitEventTimestamp {
    fn on_event(&mut self, _event: &i64, event_timestamp: i64, output: &mut dyn WatermarkOutput) {
        output.emit_watermark(Watermark::new(event_timestamp));
    }

    fn on_periodic_emit(&mut self, _output: &mut dyn WatermarkOutput) {}
}

struct NoWatermarks;

impl WatermarkGenerator<i64> for NoWatermarks {
    fn on_event(&mut self, _event: &i64, _event_timestamp: i64, _output: &mut dyn WatermarkOutput) {
    }

    fn on_periodic_emit(&mut self, _output: &mut dyn WatermarkOutput) {}
}

/// Flink's `RecordTimestampAssigner`: keep the record's current timestamp.
struct RecordTimestampAssigner;

impl TimestampAssigner<i64> for RecordTimestampAssigner {
    fn extract_timestamp(&mut self, _element: &i64, record_timestamp: i64) -> i64 {
        record_timestamp
    }
}

fn shared<T: 'static>(value: T) -> Rc<RefCell<T>> {
    Rc::new(RefCell::new(value))
}

fn sequence_output(
    sequence: Rc<RefCell<OutputSequence>>,
    generator: Box<dyn WatermarkGenerator<i64>>,
) -> SourceOutputWithWatermarks<i64> {
    let records: SharedDataOutput<i64> = Rc::new(RefCell::new(SequenceDataOutput {
        sequence: sequence.clone(),
    }));
    let on_event: SharedWatermarkOutput = Rc::new(RefCell::new(SequenceWatermarkOutput {
        sequence: sequence.clone(),
    }));
    let periodic: SharedWatermarkOutput =
        Rc::new(RefCell::new(SequenceWatermarkOutput { sequence }));
    SourceOutputWithWatermarks::with_separate_outputs(
        records,
        on_event,
        periodic,
        shared(RecordTimestampAssigner),
        generator,
    )
}

#[test]
fn test_no_timestamp_value() {
    let sequence = Rc::new(RefCell::new(OutputSequence::default()));
    let mut output = sequence_output(sequence.clone(), Box::new(NoWatermarks));

    output.collect(17).unwrap();

    assert_eq!(sequence.borrow().records, [(17, NO_TIMESTAMP)]);
}

#[test]
fn events_are_before_watermarks() {
    let sequence = Rc::new(RefCell::new(OutputSequence::default()));
    let mut output = sequence_output(sequence.clone(), Box::new(EmitEventTimestamp));

    output.collect_with_timestamp(42, 12345).unwrap();

    assert_eq!(sequence.borrow().events, ["record", "watermark"]);
    assert_eq!(sequence.borrow().records, [(42, 12345)]);
    assert_eq!(sequence.borrow().watermarks, [12345]);
}

#[test]
fn delegates_watermarks_idleness_and_periodic_emission() {
    let on_event = RecordingWatermarkOutput::new();
    let periodic = RecordingWatermarkOutput::new();
    let records = RecordingDataOutput::<i64>::new();
    let on_event_log = on_event.watermarks.clone();
    let on_event_idle = on_event.idle.clone();
    let on_event_active = on_event.active.clone();
    let periodic_log = periodic.watermarks.clone();

    let mut output = SourceOutputWithWatermarks::with_separate_outputs(
        records.shared(),
        shared(on_event),
        shared(periodic),
        shared(RecordTimestampAssigner),
        Box::new(AscendingTimestampsWatermarks::<i64>::new()),
    );

    output.emit_watermark(Watermark::new(5));
    assert_eq!(*on_event_log.borrow(), [5]);

    output.mark_idle();
    output.mark_active();
    assert_eq!(on_event_idle.get(), 1);
    assert_eq!(on_event_active.get(), 1);

    output.collect_with_timestamp(1, 100).unwrap();
    output.emit_periodic_watermark();

    assert_eq!(*periodic_log.borrow(), [99]);
}
