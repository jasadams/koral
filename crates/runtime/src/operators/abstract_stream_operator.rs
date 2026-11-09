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
// streaming/api/operators/{AbstractStreamOperator,StreamOperatorParameters}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The fields of Flink's `AbstractStreamOperator`, and its watermark forwarding.
//!
//! The base's lifecycle behaviour is the default of [`StreamOperator`]'s methods; see the module
//! documentation of `stream_operator`. `InternalTimeServiceManager.advanceWatermark` (timers) is
//! not ported, so `processWatermark` only forwards. The containing task, stream config, runtime
//! context, metrics, latency statistics, mailbox executor and watermark processor have no
//! counterpart yet.

use crate::jobgraph::OperatorId;
use crate::operators::state_handler::StreamOperatorStateHandler;
use crate::operators::stream_operator::{OperatorError, Output};
use crate::processing_time::ProcessingTimeService;
use crate::watermarkstatus::WatermarkStatus;
use koral_connector_api::eventtime::Watermark;
use std::cell::RefCell;
use std::rc::Rc;

/// Flink's `StreamOperatorParameters`: what an operator is constructed with.
pub struct StreamOperatorParameters<OUT> {
    operator_id: OperatorId,
    output: Rc<RefCell<dyn Output<OUT>>>,
    processing_time_service: Option<Rc<dyn ProcessingTimeService>>,
}

impl<OUT> StreamOperatorParameters<OUT> {
    pub fn new(operator_id: OperatorId, output: Rc<RefCell<dyn Output<OUT>>>) -> Self {
        Self {
            operator_id,
            output,
            processing_time_service: None,
        }
    }

    /// Flink `getProcessingTimeService`.
    pub fn with_processing_time_service(
        mut self,
        processing_time_service: Rc<dyn ProcessingTimeService>,
    ) -> Self {
        self.processing_time_service = Some(processing_time_service);
        self
    }
}

/// The state of Flink's `AbstractStreamOperator`.
pub struct AbstractStreamOperator<OUT> {
    operator_id: OperatorId,
    output: Rc<RefCell<dyn Output<OUT>>>,
    processing_time_service: Option<Rc<dyn ProcessingTimeService>>,
    state_handler: Option<StreamOperatorStateHandler>,
}

impl<OUT> AbstractStreamOperator<OUT> {
    pub fn new(parameters: StreamOperatorParameters<OUT>) -> Self {
        Self {
            operator_id: parameters.operator_id,
            output: parameters.output,
            processing_time_service: parameters.processing_time_service,
            state_handler: None,
        }
    }

    /// Flink `getOperatorID`.
    pub fn operator_id(&self) -> OperatorId {
        self.operator_id
    }

    /// Flink's `output` field: the operator's output. It is the output the chain gave it, and
    /// nothing else.
    pub fn output(&self) -> &Rc<RefCell<dyn Output<OUT>>> {
        &self.output
    }

    /// Flink `getProcessingTimeService`.
    pub fn processing_time_service(&self) -> Option<&Rc<dyn ProcessingTimeService>> {
        self.processing_time_service.as_ref()
    }

    /// Flink's `stateHandler` field.
    pub fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        &mut self.state_handler
    }

    /// Flink `AbstractStreamOperator.processWatermark`: forwards the watermark.
    pub fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.output.borrow_mut().emit_watermark(mark)
    }

    /// Flink `AbstractStreamOperator.processWatermarkStatus`: forwards the status.
    pub fn process_watermark_status(
        &mut self,
        status: WatermarkStatus,
    ) -> Result<(), OperatorError> {
        self.output.borrow_mut().emit_watermark_status(status)
    }
}
