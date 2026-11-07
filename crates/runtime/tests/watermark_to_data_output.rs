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
// streaming/api/operators/source/WatermarkToDataOutputTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `WatermarkToDataOutputTest`, plus the listener callbacks the upstream
//! test exercises indirectly through the source operator.

use koral_connector_api::eventtime::{Watermark, WatermarkOutput};
use koral_runtime::source::output::{DataOutput, WatermarkToDataOutput};
use koral_runtime::source::timestamps::WatermarkUpdateListener;
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::test_utils::{CollectingDataOutput, DataOutputEvent};
use koral_runtime::watermarkstatus::WatermarkStatus;
use std::cell::RefCell;
use std::io;
use std::rc::Rc;

type Events = Rc<RefCell<Vec<DataOutputEvent<i32>>>>;

fn collecting_output() -> (Events, WatermarkToDataOutput<i32>) {
    let collecting = CollectingDataOutput::<i32>::new();
    let events = collecting.events.clone();
    (events, WatermarkToDataOutput::new(collecting.shared()))
}

#[test]
fn test_initial_zero_watermark() {
    let (events, mut output) = collecting_output();

    output.emit_watermark(Watermark::new(0));

    assert_eq!(
        *events.borrow(),
        [DataOutputEvent::Watermark(Watermark::new(0))]
    );
}

#[test]
fn test_watermarks_do_not_regress() {
    let (events, mut output) = collecting_output();

    output.emit_watermark(Watermark::new(12));
    output.emit_watermark(Watermark::new(17));
    output.emit_watermark(Watermark::new(10));
    output.emit_watermark(Watermark::new(18));
    output.emit_watermark(Watermark::new(17));
    output.emit_watermark(Watermark::new(18));

    assert_eq!(
        *events.borrow(),
        [
            DataOutputEvent::Watermark(Watermark::new(12)),
            DataOutputEvent::Watermark(Watermark::new(17)),
            DataOutputEvent::Watermark(Watermark::new(18)),
        ]
    );
}

#[test]
fn becoming_active_emits_status() {
    let (events, mut output) = collecting_output();

    output.mark_idle();
    output.emit_watermark(Watermark::new(100));

    assert_eq!(
        *events.borrow(),
        [
            DataOutputEvent::WatermarkStatus(WatermarkStatus::IDLE),
            DataOutputEvent::WatermarkStatus(WatermarkStatus::ACTIVE),
            DataOutputEvent::Watermark(Watermark::new(100)),
        ]
    );
}

#[test]
fn becoming_active_emits_status_on_non_advancing_watermark() {
    let (events, mut output) = collecting_output();

    output.emit_watermark(Watermark::new(100));
    output.mark_idle();

    // the watermark does not advance, but the source is active again
    output.emit_watermark(Watermark::new(100));

    assert_eq!(
        *events.borrow(),
        [
            DataOutputEvent::Watermark(Watermark::new(100)),
            DataOutputEvent::WatermarkStatus(WatermarkStatus::IDLE),
            DataOutputEvent::WatermarkStatus(WatermarkStatus::ACTIVE),
        ]
    );
}

#[test]
fn duplicate_idle_and_active_transitions_are_no_ops() {
    let (events, mut output) = collecting_output();

    output.mark_idle();
    output.mark_idle();
    output.mark_active();
    output.mark_active();

    assert_eq!(
        *events.borrow(),
        [
            DataOutputEvent::WatermarkStatus(WatermarkStatus::IDLE),
            DataOutputEvent::WatermarkStatus(WatermarkStatus::ACTIVE),
        ]
    );
}

struct FailingDataOutput;

impl DataOutput<i32> for FailingDataOutput {
    fn emit_record(&mut self, _record: &StreamRecord<i32>) -> io::Result<()> {
        Ok(())
    }

    fn emit_watermark(&mut self, _watermark: Watermark) -> io::Result<()> {
        Err(io::Error::other("test watermark sink failure"))
    }

    fn emit_watermark_status(&mut self, _status: WatermarkStatus) -> io::Result<()> {
        Err(io::Error::other("test status sink failure"))
    }
}

#[test]
#[should_panic(expected = "failed to emit watermark")]
fn a_failing_watermark_sink_panics() {
    let mut output = WatermarkToDataOutput::new(Rc::new(RefCell::new(FailingDataOutput)));
    output.emit_watermark(Watermark::new(1));
}

#[test]
#[should_panic(expected = "failed to emit watermark status")]
fn a_failing_status_sink_panics() {
    let mut output = WatermarkToDataOutput::new(Rc::new(RefCell::new(FailingDataOutput)));
    output.mark_idle();
}

#[derive(Default)]
struct RecordingListener {
    effective_watermarks: Vec<i64>,
    idle_updates: Vec<bool>,
}

impl WatermarkUpdateListener for RecordingListener {
    fn update_idle(&mut self, is_idle: bool) {
        self.idle_updates.push(is_idle);
    }

    fn update_current_effective_watermark(&mut self, watermark: i64) {
        self.effective_watermarks.push(watermark);
    }

    fn update_current_split_watermark(&mut self, _split_id: &str, _watermark: i64) {}

    fn update_current_split_idle(&mut self, _split_id: &str, _idle: bool) {}

    fn split_finished(&mut self, _split_id: &str) {}
}

#[test]
fn listener_sees_advances_and_idleness_transitions() {
    let collecting = CollectingDataOutput::<i32>::new();
    let listener = Rc::new(RefCell::new(RecordingListener::default()));
    let mut output = WatermarkToDataOutput::with_listener(collecting.shared(), listener.clone());

    output.emit_watermark(Watermark::new(10));
    output.emit_watermark(Watermark::new(9));
    output.mark_idle();
    output.emit_watermark(Watermark::new(11));
    output.mark_idle();
    output.mark_active();

    let listener = listener.borrow();
    assert_eq!(listener.effective_watermarks, [10, 11]);
    assert_eq!(listener.idle_updates, [true, false, true, false]);
}
