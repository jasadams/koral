//! A maintained LEFT/INNER join of continuously updated results on their shared key
//! (SQL.md "Relations, changes and native aggregation").
//!
//! Each side is a continuously updated GROUP BY (or a GROUP BY over changes), possibly
//! followed by projections and HAVING, run by a [`Stage`] of its own from the shared
//! source. After a step (a source batch, or a watermark advance) each side holds what it
//! changed: per key, the row it had before and the row it has now (or that it is not in
//! the result).
//!
//! The join stores nothing of its own beyond what this run sent (see the pipeline's
//! `join_step`): a combined row is a function of its key's current row on each side, and
//! each side keeps the row last in its result (in its GROUP BY's own state and
//! checkpoints). For each key any side touched or changed, the join takes each side's
//! rows before and after the step (from the change, or, for a side that did not change,
//! the row last in its result, read through its own cache and store), and builds the
//! combined row before and after.
//!
//! Combined rows are built in the order of their keys' bytes (Arrow's row format of the
//! first side's keys), so what is written does not depend on batching, the cache or
//! recovery.

use crate::group::{Key, KeyChange};
use crate::pipeline::Stage;
use crate::state::StateStore;
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, UInt32Array};
use datafusion::arrow::compute::{cast, kernels::zip::zip, take};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::row::{RowConverter, SortField};
use std::collections::BTreeMap;

/// Each side's change for a key, where its side reported it.
type ChangedRows<'a> = BTreeMap<Vec<u8>, Vec<Option<&'a KeyChange>>>;

pub struct Join {
    /// The sides, the first being the left of every join.
    pub(crate) sides: Vec<Stage>,
    /// For each side, the stages of its lane before `sides[s]`, which is the last stage of
    /// the lane (it holds the side's last GROUP BY, which the join reads).
    pub(crate) lanes: Vec<Vec<Stage>>,
    /// For each side after the first, whether it is INNER joined (otherwise LEFT). The
    /// first side's entry is unused.
    inner: Vec<bool>,
    /// For each side, where each join key (numbered as the first side's GROUP BY keys)
    /// is among its own GROUP BY keys.
    positions: Vec<Vec<usize>>,
    key_types: Vec<DataType>,
    /// The join key in Arrow's row format, which orders the combined rows.
    converter: RowConverter,
    /// For each join key, the column of the first side's output that holds it.
    left_columns: Vec<usize>,
    /// The columns of the combined row, each as a column among all the sides' columns in
    /// order (a join's output may leave some out).
    output: Vec<usize>,
    /// The combined row, every field nullable.
    schema: SchemaRef,
}

/// The combined rows of the keys a step touched, before and after it.
pub struct Images {
    /// Each combined row's key, in the join's row format, in the order of the rows.
    pub keys: Vec<Vec<u8>>,
    pub old: RecordBatch,
    /// Whether each combined row was in the result before the step.
    pub old_present: BooleanArray,
    /// The rows after the step. A row that is not in the result holds its key, and
    /// NULLs where its sides have no row.
    pub new: RecordBatch,
    pub new_present: BooleanArray,
}

impl Join {
    pub fn new(
        sides: Vec<Stage>,
        inner: Vec<bool>,
        positions: Vec<Vec<usize>>,
        left_columns: Vec<usize>,
        output: Vec<usize>,
        schema: SchemaRef,
    ) -> Result<Self> {
        let key_types = sides[0].group().key_types().to_vec();
        Ok(Join {
            lanes: sides.iter().map(|_| Vec::new()).collect(),
            converter: RowConverter::new(key_types.iter().cloned().map(SortField::new).collect())?,
            sides,
            inner,
            positions,
            key_types,
            left_columns,
            output,
            schema,
        })
    }

    /// Every stage of every lane.
    pub(crate) fn all_stages(&self) -> impl Iterator<Item = &Stage> {
        self.lanes.iter().flatten().chain(self.sides.iter())
    }

    pub(crate) fn all_stages_mut(&mut self) -> impl Iterator<Item = &mut Stage> {
        self.lanes.iter_mut().flatten().chain(self.sides.iter_mut())
    }

    /// The stages of side `s`'s lane, in order: those before its last stage, then it.
    pub(crate) fn lane_len(&self, s: usize) -> usize {
        self.lanes[s].len() + 1
    }

    /// Stage `depth` of side `s`'s lane.
    pub(crate) fn lane_stage(&self, s: usize, depth: usize) -> &Stage {
        if depth < self.lanes[s].len() {
            &self.lanes[s][depth]
        } else {
            &self.sides[s]
        }
    }

    /// Stage `depth` of side `s`'s lane.
    pub(crate) fn lane_stage_mut(&mut self, s: usize, depth: usize) -> &mut Stage {
        if depth < self.lanes[s].len() {
            &mut self.lanes[s][depth]
        } else {
            &mut self.sides[s]
        }
    }

    /// The depth in side `s`'s lane of the stage that runs operator `i`.
    pub(crate) fn lane_depth_of(&self, s: usize, i: usize) -> usize {
        (0..self.lanes[s].len())
            .find(|&d| i < self.lanes[s][d].stage_end())
            .unwrap_or(self.lanes[s].len())
    }

    /// The stage of side `s`'s lane that runs operator `i`.
    pub(crate) fn lane_owner_mut(&mut self, s: usize, i: usize) -> &mut Stage {
        let depth = self.lane_depth_of(s, i);
        self.lane_stage_mut(s, depth)
    }

    /// For side `s`, the side's own key index of each join key, in the join's key order.
    pub(crate) fn side_key_order(&self, side: usize) -> &[usize] {
        &self.positions[side]
    }

    /// The key types, in the join's key order.
    pub(crate) fn key_types(&self) -> &[DataType] {
        &self.key_types
    }

    /// Each key in `keys` (row format of side `s`'s own GROUP BY keys) as a join key, in
    /// the join's row format. A step takes all its sides' due keys
    /// in this order, so a key's rows from all sides are computed in one chunk where they
    /// are no more than a chunk.
    pub(crate) fn join_keys(&self, s: usize, keys: &[Key]) -> Result<Vec<Vec<u8>>> {
        // The first side's keys are the join's.
        if s == 0 {
            return Ok(keys.iter().map(|k| k.to_vec()).collect());
        }
        let own = self.sides[s].group().decode_keys(keys)?;
        let columns: Vec<ArrayRef> = self.positions[s].iter().map(|&p| own[p].clone()).collect();
        let rows = self.converter.convert_columns(&columns)?;
        Ok((0..rows.num_rows()).map(|r| rows.row(r).data().to_vec()).collect())
    }

    /// The combined rows of every key a side changed since the last call, before and
    /// after. `None` when nothing changed.
    pub fn images(&mut self, store: &StateStore) -> Result<Option<Images>> {
        let changed: Vec<BTreeMap<Key, KeyChange>> = self.sides.iter_mut().map(Stage::take_changed).collect();
        if changed.iter().all(BTreeMap::is_empty) {
            return Ok(None);
        }
        let sides = self.sides.len();
        // Every changed key, with the change each side made to it, in key order.
        let mut keyed: BTreeMap<Vec<u8>, Vec<Option<&KeyChange>>> = BTreeMap::new();
        for (s, changes) in changed.iter().enumerate() {
            let keys: Vec<Key> = changes.keys().cloned().collect();
            for (key, change) in self.join_keys(s, &keys)?.into_iter().zip(changes.values()) {
                keyed.entry(key).or_insert_with(|| vec![None; sides])[s] = Some(change);
            }
        }
        Ok(Some(self.build(keyed, store)?))
    }

    fn build(&mut self, keyed: ChangedRows, store: &StateStore) -> Result<Images> {
        let sides = self.sides.len();
        let rows = keyed.len();
        let parser = self.converter.parser();
        let keys: Vec<ArrayRef> = self
            .converter
            .convert_rows(keyed.keys().map(|k| parser.parse(k)))?
            .iter()
            .zip(&self.key_types)
            .map(|(c, t)| Ok(cast(c, t)?))
            .collect::<Result<_>>()?;
        // A NULL key matches nothing, as `=` with NULL is never true: such a key has no
        // row on any side after the first.
        let null_key: Vec<bool> = (0..rows).map(|r| keys.iter().any(|k| k.is_null(r))).collect();

        let mut old_columns: Vec<ArrayRef> = Vec::new();
        let mut new_columns: Vec<ArrayRef> = Vec::new();
        let mut old_present = Vec::new();
        let mut new_present = Vec::new();
        for s in 0..sides {
            let mut old: Vec<Option<Vec<u8>>> = vec![None; rows];
            let mut new: Vec<Option<Vec<u8>>> = vec![None; rows];
            // The keys this side did not change: its row is the one last in its result.
            let mut unchanged = Vec::new();
            for (r, changes) in keyed.values().enumerate() {
                if s > 0 && null_key[r] {
                    continue;
                }
                match changes[s] {
                    Some(change) => {
                        old[r] = change.old.clone();
                        new[r] = change.new.clone();
                    }
                    None => unchanged.push(r as u32),
                }
            }
            if !unchanged.is_empty() {
                let at = UInt32Array::from(unchanged.clone());
                let mut own: Vec<Option<ArrayRef>> = vec![None; self.key_types.len()];
                for (k, &p) in self.positions[s].iter().enumerate() {
                    own[p] = Some(take(&keys[k], &at, None)?);
                }
                let own: Vec<ArrayRef> = own.into_iter().map(|c| c.expect("every key has a position")).collect();
                let current = self.sides[s].last_rows(&own, store)?;
                for (&r, row) in unchanged.iter().zip(current) {
                    old[r as usize] = row.clone();
                    new[r as usize] = row;
                }
            }
            // The first side decides whether a row is in the result at all, and each
            // INNER side after it must have a row too.
            if s == 0 {
                old_present = old.iter().map(Option::is_some).collect();
                new_present = new.iter().map(Option::is_some).collect();
            } else if self.inner[s] {
                for r in 0..rows {
                    old_present[r] &= old[r].is_some();
                    new_present[r] &= new[r].is_some();
                }
            }
            let group = self.sides[s].group();
            old_columns.extend(group.decode_output(&old)?);
            new_columns.extend(group.decode_output(&new)?);
            if s == 0 {
                // A first-side row that is not there keeps its key, for the sink to
                // delete it by.
                for (columns, present) in [(&mut old_columns, &old), (&mut new_columns, &new)] {
                    let present = BooleanArray::from_iter(present.iter().map(|r| Some(r.is_some())));
                    for (k, &c) in self.left_columns.iter().enumerate() {
                        columns[c] = zip(&present, &columns[c], &keys[k])?;
                    }
                }
            }
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let output = |columns: Vec<ArrayRef>| {
            let columns = self.output.iter().map(|&c| columns[c].clone()).collect();
            RecordBatch::try_new_with_options(self.schema.clone(), columns, &options)
        };
        Ok(Images {
            keys: keyed.keys().cloned().collect(),
            old: output(old_columns)?,
            old_present: BooleanArray::from(old_present),
            new: output(new_columns)?,
            new_present: BooleanArray::from(new_present),
        })
    }
}
