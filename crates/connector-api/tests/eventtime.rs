// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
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
// Modified for Koral: ported from flink-core
// api/common/eventtime/{AscendingTimestampsWatermarksTest,
// BoundedOutOfOrdernessWatermarksTest}.java at c48b1f17.

//! Ports of Flink's watermark-generator tests.

use koral_connector_api::eventtime::{
    AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, Watermark, WatermarkGenerator,
    WatermarkOutput,
};
use std::time::Duration;

#[derive(Default)]
struct TestingWatermarkOutput {
    last_watermark: Option<Watermark>,
}

impl TestingWatermarkOutput {
    fn last_watermark(&self) -> Watermark {
        self.last_watermark
            .expect("a periodic emit always produces a watermark")
    }
}

impl WatermarkOutput for TestingWatermarkOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.last_watermark = Some(watermark);
    }

    fn mark_idle(&mut self) {}

    fn mark_active(&mut self) {}
}

#[test]
fn ascending_test_watermark_before_records() {
    let mut output = TestingWatermarkOutput::default();
    let mut watermarks = AscendingTimestampsWatermarks::<Object>::new();

    watermarks.on_periodic_emit(&mut output);

    assert_eq!(output.last_watermark().timestamp(), i64::MIN);
}

#[test]
fn ascending_test_watermark_after_event() {
    let mut output = TestingWatermarkOutput::default();
    let mut watermarks = AscendingTimestampsWatermarks::<Object>::new();

    watermarks.on_event(&Object, 1337, &mut output);
    watermarks.on_periodic_emit(&mut output);

    assert_eq!(output.last_watermark().timestamp(), 1336);
}

#[test]
fn ascending_test_watermark_after_event_with_lower_timestamp() {
    let mut output = TestingWatermarkOutput::default();
    let mut watermarks = AscendingTimestampsWatermarks::<Object>::new();

    watermarks.on_event(&Object, 12345, &mut output);
    watermarks.on_event(&Object, 12340, &mut output);
    watermarks.on_periodic_emit(&mut output);

    assert_eq!(output.last_watermark().timestamp(), 12344);
}

#[test]
fn bounded_out_of_orderness_test_watermark_before_records() {
    let mut output = TestingWatermarkOutput::default();
    let mut watermarks = BoundedOutOfOrdernessWatermarks::<Object>::new(Duration::from_millis(10));

    watermarks.on_periodic_emit(&mut output);

    assert_eq!(output.last_watermark().timestamp(), i64::MIN);
}

#[test]
fn bounded_out_of_orderness_test_watermark_after_event() {
    let mut output = TestingWatermarkOutput::default();
    let mut watermarks = BoundedOutOfOrdernessWatermarks::<Object>::new(Duration::from_millis(10));

    watermarks.on_event(&Object, 1337, &mut output);
    watermarks.on_periodic_emit(&mut output);

    assert_eq!(output.last_watermark().timestamp(), 1326);
}

#[test]
fn bounded_out_of_orderness_test_watermark_after_non_monotonous_events() {
    let mut output = TestingWatermarkOutput::default();
    let mut watermarks = BoundedOutOfOrdernessWatermarks::<Object>::new(Duration::from_millis(10));

    watermarks.on_event(&Object, 12345, &mut output);
    watermarks.on_event(&Object, 12300, &mut output);
    watermarks.on_event(&Object, 12340, &mut output);
    watermarks.on_event(&Object, 12280, &mut output);
    watermarks.on_periodic_emit(&mut output);

    assert_eq!(output.last_watermark().timestamp(), 12334);
}

#[test]
fn bounded_out_of_orderness_test_repeated_probe() {
    let mut output = TestingWatermarkOutput::default();
    let mut watermarks = BoundedOutOfOrdernessWatermarks::<Object>::new(Duration::from_millis(10));

    watermarks.on_event(&Object, 723456, &mut TestingWatermarkOutput::default());
    watermarks.on_periodic_emit(&mut TestingWatermarkOutput::default());

    watermarks.on_periodic_emit(&mut output);

    assert_eq!(output.last_watermark().timestamp(), 723445);
}

struct Object;
