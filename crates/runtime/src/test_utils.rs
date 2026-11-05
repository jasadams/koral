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

/// A test split modelled on Flink's `MockSourceSplit`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TestSplit {
    pub id: String,
}

impl TestSplit {
    pub fn new(id: impl Into<String>) -> Self {
        Self { id: id.into() }
    }
}

impl koral_connector_api::SourceSplit for TestSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}

/// Flink's `MockSourceSplitSerializer`: the id is the payload.
#[derive(Default)]
pub struct TestSplitSerializer;

impl koral_connector_api::SimpleVersionedSerializer<TestSplit> for TestSplitSerializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, value: &TestSplit) -> io::Result<Vec<u8>> {
        Ok(value.id.as_bytes().to_vec())
    }

    fn deserialize(&self, _version: i32, bytes: &[u8]) -> io::Result<TestSplit> {
        Ok(TestSplit::new(String::from_utf8(bytes.to_vec()).map_err(
            |_| io::Error::other("the test split id is UTF-8"),
        )?))
    }
}

/// Flink's `CoordinatorTestUtils.getSplitsAssignment`: subtask `i` gets `i + 1`
/// splits, numbered consecutively from `starting_split_id`.
pub fn splits_assignment(
    num_subtasks: usize,
    starting_split_id: usize,
) -> koral_connector_api::SplitsAssignment<TestSplit> {
    let mut assignment = std::collections::BTreeMap::new();
    let mut split_id = starting_split_id;
    for subtask in 0..num_subtasks {
        let mut splits = Vec::new();
        for _ in 0..=subtask {
            splits.push(TestSplit::new(split_id.to_string()));
            split_id += 1;
        }
        assignment.insert(subtask, splits);
    }
    koral_connector_api::SplitsAssignment::new(assignment)
}

/// A manually fired timer, so tests decide when the deadline expires.
#[derive(Default)]
pub struct TestTimer {
    tasks: std::sync::Mutex<Vec<Box<dyn FnOnce() + Send + 'static>>>,
}

impl TestTimer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Fires every currently scheduled timer.
    pub fn fire_all(&self) {
        loop {
            let task = {
                let mut tasks = self.tasks.lock().unwrap();
                if tasks.is_empty() {
                    return;
                }
                tasks.remove(0)
            };
            task();
        }
    }
}

impl crate::coordination::Timer for TestTimer {
    fn schedule_once(&self, _delay: std::time::Duration, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push(task);
    }
}

/// A manually drained executor, so tests decide when submitted work runs.
#[derive(Default)]
pub struct TestExecutor {
    tasks: std::sync::Mutex<Vec<Box<dyn FnOnce() + Send + 'static>>>,
}

impl TestExecutor {
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs every currently queued task.
    pub fn run_all(&self) {
        loop {
            let task = {
                let mut tasks = self.tasks.lock().unwrap();
                if tasks.is_empty() {
                    return;
                }
                tasks.remove(0)
            };
            task();
        }
    }

    pub fn pending(&self) -> usize {
        self.tasks.lock().unwrap().len()
    }
}

impl crate::executor_notifier::Executor for TestExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push(task);
    }
}
