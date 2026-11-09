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
// streaming/runtime/tasks/StreamOperatorWrapper.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamOperatorWrapper`: one operator of a chain with its position and whether it is
//! closed.
//!
//! The wrapper does not link to its neighbours: Java links them in a doubly linked list so that
//! `ReadIterator` can walk either way, and a Rust owner would need shared mutable links for no
//! gain, so the chain keeps the wrappers in one ordered vector (head first) and walks it in either
//! direction. The wrapper's processing time service and mailbox executor are not ported: the
//! quiescing of the service and the deferral of `finish` to the mailbox belong to the stream task
//! (the next ticket), and until then `finish` runs the operator's `finish` directly. Keyed state's
//! `notifyCheckpointSubsumed` is deferred with keyed state.

use crate::jobgraph::OperatorId;
use crate::operators::{OperatorError, StopMode, StreamOperator};
use std::cell::RefCell;
use std::rc::Rc;

/// Flink's `StreamOperatorWrapper`.
pub struct StreamOperatorWrapper {
    wrapped: Rc<RefCell<dyn StreamOperator>>,
    is_head: bool,
    closed: bool,
}

impl StreamOperatorWrapper {
    pub fn new(wrapped: Rc<RefCell<dyn StreamOperator>>, is_head: bool) -> Self {
        Self {
            wrapped,
            is_head,
            closed: false,
        }
    }

    /// Flink `isClosed`.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Flink `getStreamOperator`.
    pub fn stream_operator(&self) -> &Rc<RefCell<dyn StreamOperator>> {
        &self.wrapped
    }

    /// Flink `getStreamOperator().getOperatorID()`.
    pub fn operator_id(&self) -> OperatorId {
        self.wrapped.borrow().operator_id()
    }

    /// Flink `endOperatorInput`: the operator ends its input if it is a `BoundedOneInput`.
    /// `input_id` names the input for a multiple-input operator and is unused until one exists.
    pub fn end_operator_input(&self, _input_id: usize) -> Result<(), OperatorError> {
        let mut operator = self.wrapped.borrow_mut();
        match operator.as_bounded_one_input() {
            Some(bounded) => bounded.end_input(),
            None => Ok(()),
        }
    }

    /// Flink `notifyCheckpointComplete`: a closed operator is not notified.
    pub fn notify_checkpoint_complete(&self, checkpoint_id: i64) -> Result<(), OperatorError> {
        if self.closed {
            return Ok(());
        }
        self.wrapped
            .borrow_mut()
            .notify_checkpoint_complete(checkpoint_id)
    }

    /// Flink `finish(actionExecutor, stopMode)` for this operator alone: an operator that is not
    /// the head ends its input first when it drains (the head's input is ended by the task), and
    /// then it finishes. Without draining neither happens.
    pub fn finish(&self, stop_mode: StopMode) -> Result<(), OperatorError> {
        if !self.is_head && stop_mode == StopMode::Drain {
            self.end_operator_input(1)?;
        }
        if stop_mode == StopMode::Drain {
            self.wrapped.borrow_mut().finish()?;
        }
        Ok(())
    }

    /// Flink `close`: the wrapper is closed even when the operator's close fails.
    pub fn close(&mut self) -> Result<(), OperatorError> {
        self.closed = true;
        self.wrapped.borrow_mut().close()
    }
}
