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
// streaming/runtime/tasks/{ChainingOutput,BroadcastingOutputCollector,
// ExceptionInChainedOperatorException}.java and streaming/api/operators/CountingOutput.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The data path of an operator chain: an operator's output is the next operator's input.
//!
//! Not ported: `CopyingChainingOutput` and `CopyingBroadcastingOutputCollector` (Java copies a
//! record when object reuse is off because a Java record is mutable and shared by reference; a
//! Rust `Change` is immutable behind `Arc`s and a receiver borrows the record), the watermark
//! gauge and record counters (metrics are deferred), side outputs (`OutputTag`), latency markers,
//! record attributes, `collectAndCheckIfChained` (it only tells the broadcast which outputs count
//! a record as sent over the network, for metrics) and `OutputWithChainingCheck`.

use crate::operators::{Input, OperatorError, Output};
use crate::streamrecord::StreamRecord;
use crate::watermarkstatus::WatermarkStatus;
use koral_connector_api::eventtime::Watermark;
use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::Rc;

/// Flink's `ExceptionInChainedOperatorException`: an operator downstream failed, and this is how
/// the failure reaches the upstream operator that emitted the element.
#[derive(Debug)]
pub struct ExceptionInChainedOperatorException {
    cause: OperatorError,
}

impl ExceptionInChainedOperatorException {
    pub fn new(cause: OperatorError) -> Self {
        Self { cause }
    }

    /// The failure of the downstream operator.
    pub fn cause(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self.cause.as_ref()
    }
}

impl fmt::Display for ExceptionInChainedOperatorException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Could not forward element to next operator")
    }
}

impl std::error::Error for ExceptionInChainedOperatorException {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

fn chained(cause: OperatorError) -> OperatorError {
    Box::new(ExceptionInChainedOperatorException::new(cause))
}

/// Flink's `ChainingOutput`: hands every element to the next operator of the chain, in the same
/// thread and the same call.
///
/// It announces a watermark status only when the status changes, and while its status is idle it
/// drops watermarks, as the pinned `ChainingOutputIdleMaxWatermarkTest` requires: a downstream
/// operator has been told that this input emits none.
pub struct ChainingOutput<T> {
    input: Rc<RefCell<dyn Input<T>>>,
    announced_status: WatermarkStatus,
}

impl<T> ChainingOutput<T> {
    pub fn new(input: Rc<RefCell<dyn Input<T>>>) -> Self {
        Self {
            input,
            announced_status: WatermarkStatus::ACTIVE,
        }
    }
}

impl<T> Output<T> for ChainingOutput<T> {
    fn collect(&mut self, record: &StreamRecord<T>) -> Result<(), OperatorError> {
        self.input
            .borrow_mut()
            .process_element(record)
            .map_err(chained)
    }

    fn emit_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        if self.announced_status.is_idle() {
            return Ok(());
        }
        self.input
            .borrow_mut()
            .process_watermark(mark)
            .map_err(chained)
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        if self.announced_status != status {
            self.announced_status = status;
            self.input
                .borrow_mut()
                .process_watermark_status(status)
                .map_err(chained)?;
        }
        Ok(())
    }
}

/// Flink's `BroadcastingOutputCollector`: every element goes to every output, in order. The
/// output of an operator without a chained or a non-chained output is an empty one.
pub struct BroadcastingOutputCollector<T> {
    outputs: Vec<Rc<RefCell<dyn Output<T>>>>,
}

impl<T> BroadcastingOutputCollector<T> {
    pub fn new(outputs: Vec<Rc<RefCell<dyn Output<T>>>>) -> Self {
        Self { outputs }
    }
}

impl<T> Output<T> for BroadcastingOutputCollector<T> {
    fn collect(&mut self, record: &StreamRecord<T>) -> Result<(), OperatorError> {
        for output in &self.outputs {
            output.borrow_mut().collect(record)?;
        }
        Ok(())
    }

    fn emit_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        for output in &self.outputs {
            output.borrow_mut().emit_watermark(mark)?;
        }
        Ok(())
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        for output in &self.outputs {
            output.borrow_mut().emit_watermark_status(status)?;
        }
        Ok(())
    }
}

/// Flink's `CountingOutput`: counts the records an operator emits, and passes everything on.
///
/// Flink's counter is a metric (`Counter`, `numRecordsOut`); metrics are deferred, so the counter
/// is a shared cell that the task reads.
pub struct CountingOutput<T> {
    output: Rc<RefCell<dyn Output<T>>>,
    num_records_out: Rc<Cell<u64>>,
}

impl<T> CountingOutput<T> {
    pub fn new(output: Rc<RefCell<dyn Output<T>>>, num_records_out: Rc<Cell<u64>>) -> Self {
        Self {
            output,
            num_records_out,
        }
    }
}

impl<T> Output<T> for CountingOutput<T> {
    /// Counts the record before it is forwarded, as Flink does, so a record that a downstream
    /// operator then fails on is counted.
    fn collect(&mut self, record: &StreamRecord<T>) -> Result<(), OperatorError> {
        self.num_records_out.set(self.num_records_out.get() + 1);
        self.output.borrow_mut().collect(record)
    }

    fn emit_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.output.borrow_mut().emit_watermark(mark)
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.output.borrow_mut().emit_watermark_status(status)
    }
}
