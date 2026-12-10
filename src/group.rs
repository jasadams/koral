//! A continuously updated `GROUP BY` (SQL.md "Relations, changes and native aggregation"),
//! with calendar maintenance ("Calendar maintenance, expiry and retention").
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
//! **Rolling ranges.** An aggregate whose FILTER compares the row's own date or time with
//! `EVENT_DATE()`/`EVENT_TIMESTAMP()` ([`crate::clock`]) counts each row only during an
//! exact range of trigger times. Rows sharing a range share an accumulator (a bucket:
//! for day ranges, one per day). A key is evaluated as of its trigger: an event's own
//! time, or the watermark for an event behind it. The buckets whose range holds that
//! time are combined once and the combination is kept, so later events only update it;
//! it is rebuilt only when the set of buckets in range changes.
//!
//! **Quiet keys.** A key's result changes only when a bucket's range starts or ends, or a
//! comparison with the clock in the select list or HAVING flips. Each key records the
//! next such time in an index ordered by time; when the watermark passes it, the key is
//! re-evaluated as of its last change point (no wall clock, no synthetic input), and the
//! row is emitted only if it changed. Buckets no later trigger can count are dropped, and
//! a key left with nothing is dropped, unless it has lifetime aggregates.
//!
//! **Memory.** Groups are kept in memory while in use and in the state store otherwise. A
//! group not in memory is loaded on first use (all of a batch's misses in one read).
//! Changed groups are written back at each checkpoint, and then, beyond the cache's size
//! ([`CACHE_GROUPS`] by default), the least recently used (all of them saved) are dropped
//! from memory. When a batch takes the groups in memory past the cache's size, the job
//! checkpoints early, so memory stays bounded by the cache plus one batch's groups (and
//! the index of scheduled changes, one entry per key with a change to come).

use crate::clock::{self, Term};
use crate::state::{self, StateStore};
use crate::window::Aggregates;
use anyhow::{Result, anyhow, bail};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array,
};
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{DataType, Date32Type, Int64Type, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Accumulator;
use datafusion::physical_expr::PhysicalExpr;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// Groups kept in memory, by default.
pub const CACHE_GROUPS: usize = 1_000_000;

/// A comparison with the clock in an aggregate's FILTER: `value` is over the input row.
pub struct RangeTerm {
    pub value: Arc<dyn PhysicalExpr>,
    pub term: Term,
}

/// A comparison with the clock in the select list or HAVING: `value` is over the GROUP
/// BY's output (keys, then aggregates).
pub struct Watch {
    pub value: Arc<dyn PhysicalExpr>,
    pub term: Term,
}

type Range = (i64, i64);

/// Whether trigger time `t` is in `range`. `i64::MIN` and `i64::MAX` are open ends, so a
/// range with no end holds even at the end of input (the watermark at `i64::MAX`).
fn holds(range: &Range, t: i64) -> bool {
    range.0 <= t && (t < range.1 || range.1 == i64::MAX)
}

/// Whether `t` is a real change point (not an open end).
fn finite(t: &i64) -> bool {
    *t != i64::MIN && *t != i64::MAX
}

enum AggState {
    /// Every row counts, whenever the key is evaluated.
    Total(Box<dyn Accumulator>),
    /// Rows count during a range of trigger times.
    Ranged(Box<Ranged>),
}

#[derive(Default)]
struct Ranged {
    /// One accumulator per range, ordered by range.
    buckets: BTreeMap<Range, Box<dyn Accumulator>>,
    /// The combination of the buckets in range at the last evaluation.
    current: Option<Current>,
}

struct Current {
    /// The buckets combined.
    set: Vec<Range>,
    combined: Box<dyn Accumulator>,
    /// For trigger times in `[from, until)`, the buckets in range (among those that
    /// existed when it was built) are exactly `set`: evaluating there costs nothing,
    /// and `until` is the next change.
    from: i64,
    until: i64,
}

impl Ranged {
    /// The value as of trigger time `t`.
    fn evaluate(&mut self, aggregates: &Aggregates, a: usize, t: i64) -> Result<ScalarValue> {
        let valid = self.current.as_ref().is_some_and(|c| holds(&(c.from, c.until), t));
        if !valid {
            // Combine the buckets in range, and find the times around `t` where that
            // set changes.
            let mut set = Vec::new();
            let mut combined = aggregates.create(a)?;
            let (mut from, mut until) = (i64::MIN, i64::MAX);
            for (range, bucket) in self.buckets.iter_mut() {
                for boundary in [range.0, range.1].into_iter().filter(finite) {
                    if boundary <= t {
                        from = from.max(boundary);
                    } else {
                        until = until.min(boundary);
                    }
                }
                if holds(range, t) {
                    aggregates.merge_one(a, &mut combined, bucket)?;
                    set.push(*range);
                }
            }
            self.current = Some(Current {
                set,
                combined,
                from,
                until,
            });
        }
        Ok(self.current.as_mut().expect("set above").combined.evaluate()?)
    }

    /// Add rows `offset..offset + len` of `input` to the bucket for `range`, for a key
    /// about to be evaluated as of `at`. While the combination is valid at `at`, it is
    /// kept so: rows in range there are added to it too, and a new bucket narrows the
    /// times it is valid for, so no merge is needed.
    #[allow(clippy::too_many_arguments)]
    fn update(
        &mut self,
        aggregates: &Aggregates,
        a: usize,
        range: Range,
        at: i64,
        input: &crate::window::Inputs,
        offset: usize,
        len: usize,
    ) -> Result<()> {
        let (bucket, new) = match self.buckets.entry(range) {
            std::collections::btree_map::Entry::Occupied(e) => (e.into_mut(), false),
            std::collections::btree_map::Entry::Vacant(e) => (e.insert(aggregates.create(a)?), true),
        };
        Aggregates::update_one(bucket, input, offset, len)?;
        let Some(current) = &mut self.current else {
            return Ok(());
        };
        if !holds(&(current.from, current.until), at) {
            // Rebuilt when evaluated.
            self.current = None;
            return Ok(());
        }
        let in_range = holds(&range, at);
        if new {
            if in_range {
                current.set.push(range);
                current.from = current.from.max(range.0);
                if finite(&range.1) {
                    current.until = current.until.min(range.1);
                }
            } else if range.0 > at {
                current.until = current.until.min(range.0);
            } else if finite(&range.1) {
                current.from = current.from.max(range.1);
            }
        }
        if in_range {
            Aggregates::update_one(&mut current.combined, input, offset, len)?;
        }
        Ok(())
    }

    /// Drop every bucket whose range ended by `watermark` (at checkpoints: the hot path
    /// uses [`Self::prune`]).
    fn prune_all(&mut self, watermark: i64) {
        let before = self.buckets.len();
        self.buckets
            .retain(|range, _| range.1 > watermark || range.1 == i64::MAX);
        if self.buckets.len() != before
            && self
                .current
                .as_ref()
                .is_some_and(|c| c.set.iter().any(|r| !self.buckets.contains_key(r)))
        {
            self.current = None;
        }
    }

    /// Drop buckets whose range ended by `watermark`, oldest first (a bucket left behind
    /// a live one is never counted again, so it only waits for [`Self::prune_all`]).
    fn prune(&mut self, watermark: i64) {
        while let Some((range, _)) = self.buckets.first_key_value() {
            if range.1 > watermark || range.1 == i64::MAX {
                break;
            }
            let range = *range;
            self.buckets.remove(&range);
            if self.current.as_ref().is_some_and(|c| c.set.contains(&range)) {
                self.current = None;
            }
        }
    }
}

struct Slot {
    aggs: Vec<AggState>,
    /// The key as stored in the state store.
    stored_key: Vec<u8>,
    /// Changed since the last checkpoint.
    dirty: bool,
    /// The batch that last used it, for eviction.
    used: u64,
    /// The trigger time the key was last evaluated as of.
    as_of: i64,
    /// The row last sent for it (in Arrow's row format), or `None` while it is not in
    /// the result.
    emitted: Option<Vec<u8>>,
}

impl Slot {
    /// The times at which a bucket's range starts or ends.
    fn bucket_changes(&self) -> impl Iterator<Item = i64> + '_ {
        self.aggs
            .iter()
            .filter_map(|a| match a {
                AggState::Total(_) => None,
                AggState::Ranged(r) => Some(r.buckets.keys().flat_map(|(lo, hi)| [*lo, *hi])),
            })
            .flatten()
            .filter(finite)
    }

    /// The next time a bucket enters or leaves a range, after the last evaluation.
    fn next_bucket_change(&self) -> Option<i64> {
        self.aggs
            .iter()
            .filter_map(|a| match a {
                AggState::Total(_) => None,
                AggState::Ranged(r) => r.current.as_ref().map(|c| c.until),
            })
            .filter(finite)
            .min()
    }

    /// Nothing is left that any future evaluation could count.
    fn empty(&self) -> bool {
        self.aggs.iter().all(|a| match a {
            AggState::Total(_) => false,
            AggState::Ranged(r) => r.buckets.is_empty(),
        })
    }

    /// Drop the buckets no evaluation from `watermark` on can count.
    fn prune(&mut self, watermark: i64) {
        for a in &mut self.aggs {
            if let AggState::Ranged(r) = a {
                r.prune(watermark);
            }
        }
    }
}

/// What a batch or a watermark produced: rows for the post-GROUP BY operators, each
/// evaluated as of `times`.
pub struct Evaluated {
    pub batch: RecordBatch,
    pub times: Int64Array,
}

pub struct GroupAggregate {
    keys: Vec<Arc<dyn PhysicalExpr>>,
    key_types: Vec<DataType>,
    aggregates: Aggregates,
    /// Per aggregate: its FILTER's comparisons with the clock, when it has some.
    ranges: Vec<Option<Vec<RangeTerm>>>,
    watches: Vec<Watch>,
    /// The output: the keys, then the aggregates.
    schema: SchemaRef,
    converter: RowConverter,
    /// Groups in memory, by their key in Arrow's row format.
    groups: HashMap<Vec<u8>, Slot>,
    /// The groups changed since the last checkpoint.
    dirty: Vec<Vec<u8>>,
    batches: u64,
    capacity: usize,
    /// Scheduled changes: (time, stored key), and each stored key's time.
    index: BTreeSet<(i64, Vec<u8>)>,
    due_of: HashMap<Vec<u8>, i64>,
    /// Scheduled changes made since the last checkpoint (`None`: removed).
    index_changes: HashMap<Vec<u8>, Option<i64>>,
    /// The groups of the last rows returned, in order, until they are settled.
    pending: Vec<Vec<u8>>,
    /// Converts the rows sent to the sink, to compare them with what was sent before.
    sent: Option<RowConverter>,
    /// The watermark last seen: no later trigger falls before it.
    watermark: i64,
}

impl GroupAggregate {
    pub fn new(
        keys: Vec<Arc<dyn PhysicalExpr>>,
        key_types: Vec<DataType>,
        aggregates: Aggregates,
        ranges: Vec<Option<Vec<RangeTerm>>>,
        schema: SchemaRef,
        capacity: usize,
    ) -> Result<Self> {
        for t in &key_types {
            if !state::supported_type(t) {
                bail!("a GROUP BY key of type {t} cannot be stored yet");
            }
        }
        if let Some(t) = aggregates.state_types()?.iter().find(|t| !state::encodable(t)) {
            bail!("an aggregate whose state is {t} cannot be stored yet");
        }
        Ok(GroupAggregate {
            keys,
            converter: RowConverter::new(key_types.iter().cloned().map(SortField::new).collect())?,
            key_types,
            aggregates,
            ranges,
            watches: Vec::new(),
            schema,
            groups: HashMap::new(),
            dirty: Vec::new(),
            batches: 0,
            capacity,
            index: BTreeSet::new(),
            due_of: HashMap::new(),
            index_changes: HashMap::new(),
            pending: Vec::new(),
            sent: None,
            watermark: i64::MIN,
        })
    }

    /// A comparison with the clock in the select list or HAVING.
    pub fn watch(&mut self, watch: Watch) {
        self.watches.push(watch);
    }

    pub fn next_arrival(&self) -> i64 {
        self.aggregates.next_arrival()
    }

    pub fn resume_arrivals(&mut self, next: i64) {
        self.aggregates.resume_arrivals(next);
    }

    fn new_slot(&self, stored_key: Vec<u8>) -> Result<Slot> {
        let aggs = (0..self.aggregates.len())
            .map(|a| {
                Ok(match self.ranges[a] {
                    Some(_) => AggState::Ranged(Box::default()),
                    None => AggState::Total(self.aggregates.create(a)?),
                })
            })
            .collect::<Result<_>>()?;
        Ok(Slot {
            aggs,
            stored_key,
            dirty: false,
            used: 0,
            as_of: i64::MIN,
            emitted: None,
        })
    }

    /// Load the groups `keys` (row format, stored form) not in memory, in one read.
    fn load(&mut self, keys: Vec<(Vec<u8>, Vec<u8>)>, store: &StateStore, table: &str) -> Result<()> {
        let missing: Vec<(Vec<u8>, Vec<u8>)> = keys
            .into_iter()
            .filter(|(row, _)| !self.groups.contains_key(row))
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let stored_keys: Vec<Vec<u8>> = missing.iter().map(|(_, k)| k.clone()).collect();
        let stored = store.get_many(table, &stored_keys)?;
        for ((row, stored_key), bytes) in missing.into_iter().zip(stored) {
            let slot = match bytes {
                Some(bytes) => self.decode_slot(&bytes, stored_key)?,
                None => self.new_slot(stored_key)?,
            };
            self.groups.insert(row, slot);
        }
        Ok(())
    }

    /// Add a batch and return one row per group it changed, evaluated as of each group's
    /// trigger. `eval` is the batch as expressions see it (with event times appended when
    /// it has them); `watermarks` holds the watermark before each row; `watermark` is the
    /// pipeline's, below which no later trigger falls.
    #[allow(clippy::too_many_arguments)]
    pub fn process(
        &mut self,
        batch: &RecordBatch,
        eval: &RecordBatch,
        times: Option<&Int64Array>,
        watermarks: Option<&Int64Array>,
        watermark: i64,
        store: &StateStore,
        table: &str,
    ) -> Result<Evaluated> {
        let n = batch.num_rows();
        self.batches += 1;
        self.watermark = self.watermark.max(watermark);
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
        let order = UInt32Array::from(order);
        let inputs = self.aggregates.evaluate_inputs(batch, times)?;

        // Each group's trigger: its last row's event time, or the watermark before that
        // row if the row is behind it (owner decision: late events evaluate as of the
        // watermark).
        let trigger: Vec<i64> = (0..groups)
            .map(|g| {
                let last = order.value(offsets[g + 1] - 1) as usize;
                match (times, watermarks) {
                    (Some(t), Some(w)) => t.value(last).max(w.value(last)),
                    (Some(t), None) => t.value(last),
                    _ => 0,
                }
            })
            .collect();

        // Load the groups not in memory. Groups in memory are found by borrowing the row
        // bytes; only a newly met group's key is copied.
        let mut wanted = Vec::new();
        for &r in &first {
            let row = rows.row(r as usize);
            if !self.groups.contains_key(row.as_ref()) {
                let values = keys
                    .iter()
                    .map(|k| ScalarValue::try_from_array(k, r as usize))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                wanted.push((row.as_ref().to_vec(), state::encode(&values)?));
            }
        }
        self.load(wanted, store, table)?;

        // Lifetime aggregates: each group's rows in one call.
        for (a, input) in inputs.iter().enumerate() {
            if self.ranges[a].is_some() {
                continue;
            }
            let input = Aggregates::take_input(input, &order)?;
            for (g, &r) in first.iter().enumerate() {
                let slot = self
                    .groups
                    .get_mut(rows.row(r as usize).as_ref())
                    .expect("loaded above");
                let AggState::Total(acc) = &mut slot.aggs[a] else {
                    unreachable!()
                };
                Aggregates::update_one(acc, &input, offsets[g], offsets[g + 1] - offsets[g])?;
            }
        }
        // Rolling aggregates: each group's rows grouped again by the values their ranges
        // come from, so aggregates reading the same values share one sort.
        let mut signatures: Vec<(String, Vec<usize>)> = Vec::new();
        for a in 0..self.aggregates.len() {
            if let Some(terms) = &self.ranges[a] {
                let signature = terms
                    .iter()
                    .map(|t| format!("{}|{}", t.value, t.term.clock.in_days()))
                    .collect::<Vec<_>>()
                    .join(";");
                match signatures.iter_mut().find(|(s, _)| *s == signature) {
                    Some((_, aggs)) => aggs.push(a),
                    None => signatures.push((signature, vec![a])),
                }
            }
        }
        for (_, aggs) in &signatures {
            let terms = self.ranges[aggs[0]].as_ref().expect("ranged");
            let values = terms
                .iter()
                .map(|t| clock_values(&t.value, &t.term, eval))
                .collect::<Result<Vec<_>>>()?;
            // Rows whose values are all known, by group, then by values (row indexes,
            // compared in place).
            let mut sorted: Vec<u32> = (0..n as u32)
                .filter(|&r| values.iter().all(|v| v[r as usize].is_some()))
                .collect();
            let key = |r: u32| {
                (
                    group_of[r as usize],
                    values.iter().map(move |v| v[r as usize].expect("known")),
                )
            };
            sorted.sort_unstable_by(|&x, &y| {
                let (gx, vx) = key(x);
                let (gy, vy) = key(y);
                gx.cmp(&gy).then_with(|| vx.cmp(vy)).then(x.cmp(&y))
            });
            let same = |x: u32, y: u32| {
                group_of[x as usize] == group_of[y as usize] && values.iter().all(|v| v[x as usize] == v[y as usize])
            };
            let indices = UInt32Array::from(sorted.clone());
            for &a in aggs {
                let terms = self.ranges[a].as_ref().expect("ranged");
                let input = Aggregates::take_input(&inputs[a], &indices)?;
                let mut start = 0;
                while start < sorted.len() {
                    let r = sorted[start];
                    let g = group_of[r as usize];
                    let end = start + sorted[start..].iter().take_while(|&&x| same(x, r)).count();
                    let range = terms.iter().zip(&values).fold((i64::MIN, i64::MAX), |range, (t, v)| {
                        clock::intersect(range, t.term.holds(v[r as usize].expect("known")))
                    });
                    // Empty, or over before any later trigger.
                    if range.0 < range.1 && (range.1 > watermark || range.1 == i64::MAX) {
                        let slot = self
                            .groups
                            .get_mut(rows.row(first[g as usize] as usize).as_ref())
                            .expect("loaded above");
                        let AggState::Ranged(r) = &mut slot.aggs[a] else {
                            unreachable!()
                        };
                        r.update(
                            &self.aggregates,
                            a,
                            range,
                            trigger[g as usize],
                            &input,
                            start,
                            end - start,
                        )?;
                    }
                    start = end;
                }
            }
        }

        // Evaluate each group as of its trigger.
        let mut values: Vec<Vec<ScalarValue>> = vec![Vec::with_capacity(groups); self.aggregates.len()];
        for (g, &r) in first.iter().enumerate() {
            let key = rows.row(r as usize);
            let slot = self.groups.get_mut(key.as_ref()).expect("loaded above");
            slot.as_of = trigger[g];
            slot.used = self.batches;
            for (a, v) in evaluate(&self.aggregates, slot, trigger[g])?.into_iter().enumerate() {
                values[a].push(v);
            }
            if !slot.dirty {
                slot.dirty = true;
                self.dirty.push(key.as_ref().to_vec());
            }
        }
        let firsts = UInt32Array::from(first.clone());
        let key_columns = keys
            .iter()
            .map(|k| Ok(take(k, &firsts, None)?))
            .collect::<Result<Vec<_>>>()?;
        let out = self.output(key_columns, values)?;
        let row_keys: Vec<Vec<u8>> = first.iter().map(|&r| rows.row(r as usize).as_ref().to_vec()).collect();
        self.schedule(&row_keys, &out, &trigger)?;
        for key in &row_keys {
            self.groups.get_mut(key).expect("in memory").prune(watermark);
        }
        self.pending = row_keys;
        Ok(Evaluated {
            batch: out,
            times: Int64Array::from(trigger),
        })
    }

    /// Re-evaluate the keys whose result changes by `watermark`, each as of its last change
    /// point, and return their rows.
    pub fn maintain(&mut self, watermark: i64, store: &StateStore, table: &str) -> Result<Option<Evaluated>> {
        self.watermark = self.watermark.max(watermark);
        let mut due = Vec::new();
        while let Some(first) = self.index.first() {
            if first.0 > watermark {
                break;
            }
            let (_, stored_key) = self.index.pop_first().expect("checked");
            self.due_of.remove(&stored_key);
            self.index_changes.insert(stored_key.clone(), None);
            due.push(stored_key);
        }
        if due.is_empty() {
            return Ok(None);
        }
        // The keys' values, their row-format form, then their groups.
        let key_values = due
            .iter()
            .map(|k| state::decode(k, &self.key_types))
            .collect::<Result<Vec<_>>>()?;
        let key_columns = (0..self.key_types.len())
            .map(|c| {
                let array = ScalarValue::iter_to_array(key_values.iter().map(|v| v[c].clone()))?;
                Ok(cast(&array, &self.key_types[c])?)
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = self.converter.convert_columns(&key_columns)?;
        let row_keys: Vec<Vec<u8>> = (0..due.len()).map(|i| rows.row(i).as_ref().to_vec()).collect();
        self.load(
            row_keys.iter().cloned().zip(due.iter().cloned()).collect(),
            store,
            table,
        )?;

        // Evaluate each as of its last bucket change by `watermark`.
        let mut values: Vec<Vec<ScalarValue>> = vec![Vec::with_capacity(due.len()); self.aggregates.len()];
        let mut at = Vec::with_capacity(due.len());
        for key in &row_keys {
            let slot = self.groups.get_mut(key).expect("loaded above");
            let as_of = slot.as_of;
            let t = slot
                .bucket_changes()
                .filter(|c| *c > as_of && *c <= watermark)
                .max()
                .unwrap_or(as_of);
            for (a, v) in evaluate(&self.aggregates, slot, t)?.into_iter().enumerate() {
                values[a].push(v);
            }
            at.push(t);
        }
        let out = self.output(key_columns, values)?;
        // A comparison in the select list or HAVING that flips later, but by the
        // watermark, is the last change point: the values are the same, the time later.
        for (t, changes) in at.iter_mut().zip(self.watch_changes(&out)?) {
            for c in changes {
                if c > *t && c <= watermark {
                    *t = c;
                }
            }
        }
        for (key, t) in row_keys.iter().zip(&at) {
            let slot = self.groups.get_mut(key).expect("loaded above");
            slot.as_of = *t;
            slot.used = self.batches;
            if !slot.dirty {
                slot.dirty = true;
                self.dirty.push(key.clone());
            }
        }
        self.schedule(&row_keys, &out, &at)?;
        for key in &row_keys {
            self.groups.get_mut(key).expect("in memory").prune(watermark);
        }
        self.pending = row_keys;
        Ok(Some(Evaluated {
            batch: out,
            times: Int64Array::from(at),
        }))
    }

    /// Record, for each group just evaluated, its next change point after its trigger.
    fn schedule(&mut self, row_keys: &[Vec<u8>], out: &RecordBatch, at: &[i64]) -> Result<()> {
        let watched = self.watch_changes(out)?;
        for (i, key) in row_keys.iter().enumerate() {
            let t = at[i];
            let watch = watched[i].iter().copied();
            let slot = self.groups.get(key).expect("in memory");
            let next = slot
                .next_bucket_change()
                .into_iter()
                .chain(watch)
                .filter(|c| *c > t && *c < i64::MAX)
                .min();
            if self.due_of.get(&slot.stored_key) == next.as_ref() {
                continue;
            }
            let stored_key = slot.stored_key.clone();
            if let Some(old) = self.due_of.remove(&stored_key) {
                self.index.remove(&(old, stored_key.clone()));
            }
            match next {
                Some(next) => {
                    self.index.insert((next, stored_key.clone()));
                    self.due_of.insert(stored_key.clone(), next);
                    self.index_changes.insert(stored_key, Some(next));
                }
                None => {
                    self.index_changes.insert(stored_key, None);
                }
            }
        }
        Ok(())
    }

    /// For each output row, the times at which a comparison in the select list or HAVING
    /// may flip. Each comparison's value is evaluated once for the whole batch.
    fn watch_changes(&self, out: &RecordBatch) -> Result<Vec<Vec<i64>>> {
        let mut changes = vec![Vec::new(); out.num_rows()];
        for w in &self.watches {
            for (row, v) in clock_values(&w.value, &w.term, out)?.into_iter().enumerate() {
                if let Some(v) = v {
                    changes[row].extend(w.term.changes(v));
                }
            }
        }
        Ok(changes)
    }

    /// Build the output batch: keys, then aggregates.
    fn output(&self, key_columns: Vec<ArrayRef>, values: Vec<Vec<ScalarValue>>) -> Result<RecordBatch> {
        let rows = key_columns.first().map_or(0, |c| c.len());
        let mut columns = key_columns;
        for (a, v) in values.into_iter().enumerate() {
            columns.push(if v.is_empty() {
                datafusion::arrow::array::new_empty_array(self.schema.field(self.keys.len() + a).data_type())
            } else {
                ScalarValue::iter_to_array(v)?
            });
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
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        Ok(RecordBatch::try_new_with_options(nullable, columns, &options)?)
    }

    /// Settle the rows last returned, once the operators after the GROUP BY have made
    /// them `sent` (the sink's rows), with `present` false where HAVING left the key out.
    /// Returns the rows to write: (row indexes, whether each is a delete). A row the
    /// sink already holds unchanged is not written again; a key leaving the result is a
    /// delete; a key not in the result and still out is nothing.
    pub fn settle(
        &mut self,
        sent: &RecordBatch,
        present: Option<&BooleanArray>,
    ) -> Result<(UInt32Array, BooleanArray)> {
        let converter = match &self.sent {
            Some(c) => c,
            None => {
                let fields = sent
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| SortField::new(f.data_type().clone()))
                    .collect();
                self.sent.insert(RowConverter::new(fields)?)
            }
        };
        let encoded = converter.convert_columns(sent.columns())?;
        let mut indexes = Vec::new();
        let mut deletes = Vec::new();
        for (i, key) in std::mem::take(&mut self.pending).into_iter().enumerate() {
            let slot = self
                .groups
                .get_mut(&key)
                .ok_or_else(|| anyhow!("a settled group left memory"))?;
            let row = encoded.row(i);
            let now_present = present.is_none_or(|p| p.is_valid(i) && p.value(i));
            match (&slot.emitted, now_present) {
                (Some(before), true) if before.as_slice() == row.as_ref() => continue,
                (None, false) => continue,
                (_, true) => {
                    slot.emitted = Some(row.as_ref().to_vec());
                    indexes.push(i as u32);
                    deletes.push(false);
                }
                (Some(_), false) => {
                    slot.emitted = None;
                    indexes.push(i as u32);
                    deletes.push(true);
                }
            }
            if !slot.dirty {
                slot.dirty = true;
                self.dirty.push(key);
            }
        }
        Ok((UInt32Array::from(indexes), BooleanArray::from(deletes)))
    }

    /// The table holding the scheduled changes of the groups in `table`.
    fn due_table(table: &str) -> String {
        format!("{table}/due")
    }

    /// Load the scheduled changes stored by the last checkpoint.
    pub fn restore(&mut self, store: &StateStore, table: &str) -> Result<()> {
        for (key, time) in store.scan(&Self::due_table(table))? {
            let time = i64::from_be_bytes(time.as_slice().try_into().map_err(|_| anyhow!("damaged schedule"))?);
            self.index.insert((time, key.clone()));
            self.due_of.insert(key, time);
        }
        Ok(())
    }

    /// Write the groups changed since the last checkpoint and their scheduled changes
    /// into `store`, then trim the groups kept in memory to the cache's size.
    pub fn checkpoint(&mut self, store: &mut StateStore, table: &str) -> Result<()> {
        for key in std::mem::take(&mut self.dirty) {
            let Some(slot) = self.groups.get_mut(&key) else {
                continue;
            };
            slot.dirty = false;
            for a in &mut slot.aggs {
                if let AggState::Ranged(r) = a {
                    r.prune_all(self.watermark);
                }
            }
            // A key still in the result keeps its record of the row the sink holds.
            if slot.empty() && slot.emitted.is_none() && !self.due_of.contains_key(&slot.stored_key) {
                // Nothing left to count: the key is forgotten. Should it come back, it
                // starts again from nothing, as its result would be.
                store.put(table, slot.stored_key.clone(), None);
                self.groups.remove(&key);
                continue;
            }
            let bytes = encode_slot(&self.aggregates, slot)?;
            store.put(table, slot.stored_key.clone(), Some(bytes));
        }
        let due = Self::due_table(table);
        for (key, time) in std::mem::take(&mut self.index_changes) {
            store.put(&due, key, time.map(|t| t.to_be_bytes().to_vec()));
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

    fn decode_slot(&self, bytes: &[u8], stored_key: Vec<u8>) -> Result<Slot> {
        let mut rest = bytes;
        let as_of = match state::decode_one(&mut rest, &DataType::Int64)? {
            ScalarValue::Int64(Some(t)) => t,
            _ => bail!("damaged group"),
        };
        let emitted = match state::decode_one(&mut rest, &DataType::Binary)? {
            ScalarValue::Binary(b) => b,
            _ => bail!("damaged group"),
        };
        let mut aggs = Vec::with_capacity(self.aggregates.len());
        for a in 0..self.aggregates.len() {
            let types = self.aggregates.state_types_of(a)?;
            let read = |rest: &mut &[u8]| -> Result<Vec<ScalarValue>> {
                types.iter().map(|t| state::decode_one(rest, t)).collect()
            };
            aggs.push(match self.ranges[a] {
                None => AggState::Total(self.aggregates.restore_one(a, &read(&mut rest)?)?),
                Some(_) => {
                    let ScalarValue::UInt64(Some(n)) = state::decode_one(&mut rest, &DataType::UInt64)? else {
                        bail!("damaged group");
                    };
                    let mut buckets = BTreeMap::new();
                    for _ in 0..n {
                        let (ScalarValue::Int64(Some(lo)), ScalarValue::Int64(Some(hi))) = (
                            state::decode_one(&mut rest, &DataType::Int64)?,
                            state::decode_one(&mut rest, &DataType::Int64)?,
                        ) else {
                            bail!("damaged group");
                        };
                        buckets.insert((lo, hi), self.aggregates.restore_one(a, &read(&mut rest)?)?);
                    }
                    AggState::Ranged(Box::new(Ranged {
                        buckets,
                        ..Ranged::default()
                    }))
                }
            });
        }
        if !rest.is_empty() {
            bail!("damaged group");
        }
        Ok(Slot {
            aggs,
            stored_key,
            dirty: false,
            used: self.batches,
            as_of,
            emitted,
        })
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

/// Evaluate a group's aggregates as of trigger time `t`.
fn evaluate(aggregates: &Aggregates, slot: &mut Slot, t: i64) -> Result<Vec<ScalarValue>> {
    let mut out = Vec::with_capacity(slot.aggs.len());
    for (a, state) in slot.aggs.iter_mut().enumerate() {
        out.push(match state {
            AggState::Total(acc) => acc.evaluate()?,
            AggState::Ranged(r) => r.evaluate(aggregates, a, t)?,
        });
    }
    Ok(out)
}

fn encode_slot(aggregates: &Aggregates, slot: &mut Slot) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    state::encode_one(&mut out, &ScalarValue::Int64(Some(slot.as_of)))?;
    state::encode_one(&mut out, &ScalarValue::Binary(slot.emitted.clone()))?;
    for (a, state) in slot.aggs.iter_mut().enumerate() {
        match state {
            AggState::Total(acc) => {
                for v in aggregates.state_one(a, acc)? {
                    state::encode_one(&mut out, &v)?;
                }
            }
            AggState::Ranged(r) => {
                state::encode_one(&mut out, &ScalarValue::UInt64(Some(r.buckets.len() as u64)))?;
                for ((lo, hi), acc) in r.buckets.iter_mut() {
                    state::encode_one(&mut out, &ScalarValue::Int64(Some(*lo)))?;
                    state::encode_one(&mut out, &ScalarValue::Int64(Some(*hi)))?;
                    for v in aggregates.state_one(a, acc)? {
                        state::encode_one(&mut out, &v)?;
                    }
                }
            }
        }
    }
    Ok(out)
}

/// A comparison's value side for each row of `batch`, in the clock's unit (days for a
/// DATE, milliseconds for a timestamp); `None` where it is NULL.
fn clock_values(value: &Arc<dyn PhysicalExpr>, term: &Term, batch: &RecordBatch) -> Result<Vec<Option<i64>>> {
    let array = value.evaluate(batch)?.into_array(batch.num_rows())?;
    Ok(if term.clock.in_days() {
        let days = cast(&array, &DataType::Date32)?;
        days.as_primitive::<Date32Type>()
            .iter()
            .map(|d| d.map(i64::from))
            .collect()
    } else {
        let ms = cast(&array, &DataType::Timestamp(TimeUnit::Millisecond, None))?;
        let ms = cast(&ms, &DataType::Int64)?;
        ms.as_primitive::<Int64Type>().iter().collect()
    })
}
