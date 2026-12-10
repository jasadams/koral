//! A continuously updated `GROUP BY` (SQL.md "Relations, changes and native aggregation").
//!
//! Each input batch is processed as a whole:
//! - the key columns are converted to Arrow's row format and the rows are grouped in
//!   one pass, then every aggregate input is reordered so each group's rows are
//!   contiguous;
//! - each group's DataFusion accumulators are updated once, with its slice;
//! - each group the batch changed emits one row: its key and current aggregates. As
//!   in Flink's mini-batch mode, a group changed by several rows of one batch emits
//!   once; the final result is the same as emitting per row.
//!
//! Groups are kept in memory while in use and in the state store otherwise. A group
//! not in memory is loaded on first use (all of a batch's misses in one read). Changed
//! groups are written back at each checkpoint, and then, beyond the cache's size
//! ([`CACHE_GROUPS`] by default), the least recently used (all of them saved) are
//! dropped from memory. When a batch takes the groups in memory past the cache's
//! size, the job checkpoints early, so memory stays bounded by the cache plus one
//! batch's groups.

use crate::state::{self, StateStore};
use crate::window::Aggregates;
use anyhow::{Result, bail};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array};
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Accumulator;
use datafusion::physical_expr::PhysicalExpr;
use std::collections::HashMap;
use std::sync::Arc;

/// Groups kept in memory, by default.
pub const CACHE_GROUPS: usize = 1_000_000;

struct Slot {
    accumulators: Vec<Box<dyn Accumulator>>,
    /// The key as stored in the state store.
    stored_key: Vec<u8>,
    /// Changed since the last checkpoint.
    dirty: bool,
    /// The batch that last used it, for eviction.
    used: u64,
}

pub struct GroupAggregate {
    keys: Vec<Arc<dyn PhysicalExpr>>,
    aggregates: Aggregates,
    /// The output: the keys, then the aggregates.
    schema: SchemaRef,
    converter: RowConverter,
    state_types: Vec<DataType>,
    /// Groups in memory, by their key in Arrow's row format.
    groups: HashMap<Vec<u8>, Slot>,
    /// The groups changed since the last checkpoint.
    dirty: Vec<Vec<u8>>,
    batches: u64,
    capacity: usize,
}

impl GroupAggregate {
    pub fn new(
        keys: Vec<Arc<dyn PhysicalExpr>>,
        key_types: Vec<DataType>,
        aggregates: Aggregates,
        schema: SchemaRef,
        capacity: usize,
    ) -> Result<Self> {
        for t in &key_types {
            if !state::supported_type(t) {
                bail!("a GROUP BY key of type {t} cannot be stored yet");
            }
        }
        let state_types = aggregates.state_types()?;
        if let Some(t) = state_types.iter().find(|t| !state::encodable(t)) {
            bail!("an aggregate whose state is {t} cannot be stored yet");
        }
        Ok(GroupAggregate {
            keys,
            aggregates,
            schema,
            converter: RowConverter::new(key_types.into_iter().map(SortField::new).collect())?,
            state_types,
            groups: HashMap::new(),
            dirty: Vec::new(),
            batches: 0,
            capacity,
        })
    }

    pub fn next_arrival(&self) -> i64 {
        self.aggregates.next_arrival()
    }

    pub fn resume_arrivals(&mut self, next: i64) {
        self.aggregates.resume_arrivals(next);
    }

    /// Add a batch and return one row per group it changed. `eval` is the batch as the
    /// key expressions see it (with event times appended when it has them); `table` is
    /// where the groups are stored.
    pub fn process(
        &mut self,
        batch: &RecordBatch,
        eval: &RecordBatch,
        times: Option<&Int64Array>,
        store: &StateStore,
        table: &str,
    ) -> Result<RecordBatch> {
        let n = batch.num_rows();
        self.batches += 1;
        let keys = self
            .keys
            .iter()
            .map(|k| k.evaluate(eval)?.into_array(n))
            .collect::<datafusion::common::Result<Vec<ArrayRef>>>()?;
        let rows = self.converter.convert_columns(&keys)?;

        // Number the batch's groups in order of first appearance.
        let mut ids: HashMap<datafusion::arrow::row::Row<'_>, u32> = HashMap::new();
        let mut group_of = Vec::with_capacity(n);
        let mut first = Vec::new();
        for r in 0..n {
            let next = ids.len() as u32;
            let g = *ids.entry(rows.row(r)).or_insert_with(|| {
                first.push(r as u32);
                next
            });
            group_of.push(g);
        }
        let groups = first.len();
        // The rows grouped by group, in arrival order within each (a counting sort).
        let mut offsets = vec![0usize; groups + 1];
        for &g in &group_of {
            offsets[g as usize + 1] += 1;
        }
        for g in 0..groups {
            offsets[g + 1] += offsets[g];
        }
        let mut fill = offsets.clone();
        let mut order = vec![0u32; n];
        for (r, &g) in group_of.iter().enumerate() {
            order[fill[g as usize]] = r as u32;
            fill[g as usize] += 1;
        }
        let inputs = self.aggregates.evaluate_inputs(batch, times)?;
        let inputs = Aggregates::take_inputs(inputs, &UInt32Array::from(order))?;

        // Load the groups not in memory, in one read. Groups in memory are found by
        // borrowing the row bytes; only a newly loaded group's key is copied.
        let mut missing = Vec::new();
        for (g, &r) in first.iter().enumerate() {
            if !self.groups.contains_key(rows.row(r as usize).as_ref()) {
                let values = keys
                    .iter()
                    .map(|k| ScalarValue::try_from_array(k, r as usize))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                missing.push((g, state::encode(&values)?));
            }
        }
        if !missing.is_empty() {
            let stored_keys: Vec<Vec<u8>> = missing.iter().map(|(_, k)| k.clone()).collect();
            let stored = store.get_many(table, &stored_keys)?;
            for ((g, stored_key), bytes) in missing.into_iter().zip(stored) {
                let accumulators = match bytes {
                    Some(bytes) => self.aggregates.restore(&state::decode(&bytes, &self.state_types)?)?,
                    None => self.aggregates.accumulators()?,
                };
                let slot = Slot {
                    accumulators,
                    stored_key,
                    dirty: false,
                    used: 0,
                };
                self.groups.insert(rows.row(first[g] as usize).as_ref().to_vec(), slot);
            }
        }

        // Update each group once, and read its new values.
        let mut values: Vec<Vec<ScalarValue>> = vec![Vec::with_capacity(groups); self.aggregates_len()];
        for (g, &r) in first.iter().enumerate() {
            let key = rows.row(r as usize);
            let slot = self.groups.get_mut(key.as_ref()).expect("loaded above");
            Aggregates::update_range(&mut slot.accumulators, &inputs, offsets[g], offsets[g + 1] - offsets[g])?;
            if !slot.dirty {
                slot.dirty = true;
                self.dirty.push(key.as_ref().to_vec());
            }
            slot.used = self.batches;
            for (a, v) in Aggregates::values(&mut slot.accumulators)?.into_iter().enumerate() {
                values[a].push(v);
            }
        }

        // The output: each group's key (from its first row), then its aggregates.
        let firsts = UInt32Array::from(first);
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for k in &keys {
            columns.push(take(k, &firsts, None)?);
        }
        for v in values {
            columns.push(ScalarValue::iter_to_array(v)?);
        }
        let columns = columns
            .iter()
            .zip(self.schema.fields())
            .map(|(c, f)| Ok(cast(c, f.data_type())?))
            .collect::<Result<Vec<_>>>()?;
        let nullable = Arc::new(Schema::new(
            self.schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        let options = RecordBatchOptions::new().with_row_count(Some(groups));
        Ok(RecordBatch::try_new_with_options(nullable, columns, &options)?)
    }

    fn aggregates_len(&self) -> usize {
        self.schema.fields().len() - self.keys.len()
    }

    /// Write the groups changed since the last checkpoint into `store`, then trim the
    /// groups kept in memory to the cache's size.
    pub fn checkpoint(&mut self, store: &mut StateStore, table: &str) -> Result<()> {
        for key in std::mem::take(&mut self.dirty) {
            let slot = self.groups.get_mut(&key).expect("dirty groups stay in memory");
            let values = self.aggregates.state(&mut slot.accumulators)?;
            store.put(table, slot.stored_key.clone(), Some(state::encode(&values)?));
            slot.dirty = false;
        }
        if self.capacity == 0 {
            self.groups.clear();
        } else if self.groups.len() > self.capacity {
            // Keep the most recently used; every group is saved at this point.
            let mut used: Vec<u64> = self.groups.values().map(|s| s.used).collect();
            let cut = used.len() - self.capacity;
            let (_, threshold, _) = used.select_nth_unstable(cut);
            let threshold = *threshold;
            let mut over = self.groups.len() - self.capacity;
            self.groups.retain(|_, s| {
                if over > 0 && s.used <= threshold {
                    over -= 1;
                    false
                } else {
                    true
                }
            });
        }
        Ok(())
    }

    pub fn set_capacity(&mut self, groups: usize) {
        self.capacity = groups;
    }

    /// More groups are in memory than the cache holds: a checkpoint (which saves them,
    /// then trims the cache) is due.
    pub fn over_capacity(&self) -> bool {
        self.groups.len() > self.capacity
    }

    /// Groups currently in memory.
    pub fn in_memory(&self) -> usize {
        self.groups.len()
    }
}
