//! The plan's projection edge: select the projected columns of each batch and present them
//! under the sink's schema.
//!
//! The plan has already checked that the projected columns match the sink's by position, type
//! and nullability, so this only moves arrays. Row identities, change order, clocks and
//! before/after references are those of the source batch.

use arrow_array::RecordBatch;
use koral_plan::LinearPlan;
use koral_types::{BoundSchema, ChangeBatch};
use std::sync::Arc;

/// Projects batches of the source schema onto the sink schema.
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

    /// Re-expresses `batch` in the sink's columns.
    pub fn adapt(&self, batch: &ChangeBatch) -> Result<ChangeBatch, String> {
        let values = batch
            .values()
            .iter()
            .map(|values| {
                let columns = self
                    .indices
                    .iter()
                    .map(|&index| {
                        values.columns().get(index).cloned().ok_or_else(|| {
                            "a projected column is missing from the batch".to_owned()
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                RecordBatch::try_new(Arc::clone(self.sink.arrow()), columns)
                    .map_err(|_| "the projected columns do not fit the sink schema".to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?;
        ChangeBatch::new(Arc::clone(&self.sink), values, batch.changes().to_vec())
            .map_err(|error| format!("the projected batch is invalid: {error}"))
    }
}
