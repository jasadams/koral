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
//! A reader output that collects what is emitted.
#![allow(dead_code)]

use koral_connector_api::eventtime::{Watermark, WatermarkOutput};
use koral_connector_api::source::{ReaderOutput, SourceOutput};
use std::cell::RefCell;
use std::io;
use std::rc::Rc;

pub struct CollectingOutput<T> {
    pub records: Rc<RefCell<Vec<T>>>,
}

impl<T> CollectingOutput<T> {
    pub fn new() -> Self {
        Self {
            records: Rc::new(RefCell::new(Vec::new())),
        }
    }
}

impl<T> WatermarkOutput for CollectingOutput<T> {
    fn emit_watermark(&mut self, _watermark: Watermark) {}

    fn mark_idle(&mut self) {}

    fn mark_active(&mut self) {}
}

impl<T> SourceOutput<T> for CollectingOutput<T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.records.borrow_mut().push(record);
        Ok(())
    }

    fn collect_with_timestamp(&mut self, record: T, _timestamp: i64) -> io::Result<()> {
        self.collect(record)
    }
}

impl<T: 'static> ReaderOutput<T> for CollectingOutput<T> {
    fn create_output_for_split(&mut self, _split_id: &str) -> Box<dyn SourceOutput<T>> {
        Box::new(CollectingOutput {
            records: Rc::clone(&self.records),
        })
    }

    fn release_output_for_split(&mut self, _split_id: &str) {}
}
