//! The plan's projection edge: select the projected columns of each change and present them
//! under the sink's schema.
//!
//! The plan has already checked that the projected columns match the sink's by position, type
//! and nullability, so this only moves arrays. Row identities, change order, clocks and
//! before/after references are those of the source change.

use crate::error::SinkFailure;
use arrow_array::RecordBatch;
use koral_connector_api::eventtime::Watermark;
use koral_plan::LinearPlan;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    AbstractStreamOperator, Input, OperatorError, StreamOperator, StreamOperatorParameters,
    StreamOperatorStateHandler,
};
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::watermarkstatus::WatermarkStatus;
use koral_types::{BoundSchema, Change};
use std::sync::Arc;

/// Projects changes of the source schema onto the sink schema.
pub struct EdgeAdapter {
    indices: Vec<usize>,
    sink: Arc<BoundSchema>,
}

impl EdgeAdapter {
    pub fn new(plan: &LinearPlan) -> Self {
        Self {
            indices: plan.projection().indices().to_vec(),
            sink: Arc::clone(plan.sink().schema()),
        }
    }

    /// Re-expresses `change` in the sink's columns.
    pub fn adapt(&self, change: &Change) -> Result<Change, String> {
        let columns = self
            .indices
            .iter()
            .map(|&index| {
                change
                    .values()
                    .columns()
                    .get(index)
                    .cloned()
                    .ok_or_else(|| "a projected column is missing from the change".to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let values = RecordBatch::try_new(Arc::clone(self.sink.arrow()), columns)
            .map_err(|_| "the projected columns do not fit the sink schema".to_owned())?;
        Change::new(Arc::clone(&self.sink), values, change.change().clone())
            .map_err(|error| format!("the projected change is invalid: {error}"))
    }
}

/// The projection as an operator of the chain, as Flink's `StreamMap` is for a map: one change
/// in, the projected change out, with the record's own timestamp, and watermarks passed on.
///
/// The Calc operator replaces this when it lands; until then the plan's projection is the only
/// work between the source and the sink.
pub struct ProjectionOperator {
    base: AbstractStreamOperator<Change>,
    adapter: EdgeAdapter,
}

impl ProjectionOperator {
    pub fn new(parameters: StreamOperatorParameters<Change>, adapter: EdgeAdapter) -> Self {
        Self {
            base: AbstractStreamOperator::new(parameters),
            adapter,
        }
    }
}

impl StreamOperator for ProjectionOperator {
    fn operator_id(&self) -> OperatorId {
        self.base.operator_id()
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        self.base.state_handler_slot()
    }
}

impl Input<Change> for ProjectionOperator {
    /// A projection that does not fit the sink is a sink failure, as it was when the job loop
    /// projected.
    fn process_element(&mut self, element: &StreamRecord<Change>) -> Result<(), OperatorError> {
        let projected = self
            .adapter
            .adapt(element.value())
            .map_err(|cause| -> OperatorError { Box::new(SinkFailure::Writer(cause.into())) })?;
        self.base
            .output()
            .borrow_mut()
            .collect(&element.copy(projected))
    }

    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.base.process_watermark(mark)
    }

    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.base.process_watermark_status(status)
    }
}
