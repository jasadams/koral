//! The plan's projection edge: select the projected columns of each change and present them
//! under the sink's schema.
//!
//! The plan has already checked that the projected columns match the sink's by position, type
//! and nullability, so this only moves arrays. Row identities, change order, clocks and
//! before/after references are those of the source change.

use arrow_array::RecordBatch;
use koral_plan::LinearPlan;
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
