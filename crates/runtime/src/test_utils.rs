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
// Modified for Koral: shared recording collaborators for runtime and
// cross-crate conformance tests.

//! Reusable recording collaborators. Enabled by the `test-utils` feature and by
//! this crate's own tests; it is never part of a production dependency closure.

use crate::source::RecordOutput;
use koral_connector_api::eventtime::{Watermark, WatermarkOutput};
use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;

/// Records every emitted record with its assigned timestamp.
pub struct RecordingRecordOutput<T> {
    pub records: Rc<RefCell<Vec<(T, i64)>>>,
}

impl<T> RecordingRecordOutput<T> {
    pub fn new() -> Self {
        Self {
            records: Rc::new(RefCell::new(Vec::new())),
        }
    }
}

impl<T> Default for RecordingRecordOutput<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone> RecordOutput<T> for RecordingRecordOutput<T> {
    fn emit_record(&mut self, record: &T, timestamp: i64) -> io::Result<()> {
        self.records.borrow_mut().push((record.clone(), timestamp));
        Ok(())
    }
}

/// Records watermarks and idleness transitions.
#[derive(Default)]
pub struct RecordingWatermarkOutput {
    pub watermarks: Rc<RefCell<Vec<i64>>>,
    pub idle: Rc<Cell<usize>>,
    pub active: Rc<Cell<usize>>,
}

impl RecordingWatermarkOutput {
    pub fn new() -> Self {
        Self::default()
    }
}

impl WatermarkOutput for RecordingWatermarkOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.watermarks.borrow_mut().push(watermark.timestamp());
    }

    fn mark_idle(&mut self) {
        self.idle.set(self.idle.get() + 1);
    }

    fn mark_active(&mut self) {
        self.active.set(self.active.get() + 1);
    }
}
