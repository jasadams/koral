//! A continuously updated `GROUP BY` (SQL.md "Relations, changes and native aggregation"),
//! with calendar maintenance ("Calendar maintenance, expiry and retention").
//!
//! Each input batch is processed as a whole:
//! - the key columns are converted to Arrow's row format and the rows are grouped in
//!   one pass, then every aggregate input is reordered so each group's rows are
//!   contiguous;
//! - each group's aggregates are updated with its rows: in one call where the aggregate's
//!   result does not depend on how the rows are split into calls, one row at a time where
//!   it does (see `Aggregates::batchable`): `COUNT`, `SUM`, `MIN`, `MAX` and `AVG` with
//!   Koral's own state ([`crate::native`], two numbers updated in place), a `DISTINCT`
//!   float `SUM`, `AVG` or variance and `ARRAY_AGG(DISTINCT ...)`/`STRING_AGG(DISTINCT ...)`
//!   without an `ORDER BY` with Koral's fixed-order one
//!   ([`crate::distinct`]), the others with DataFusion's accumulators;
//! - each group the batch changed emits one row: its key and current aggregates. As
//!   in Flink's mini-batch mode, a group changed by several rows of one batch emits
//!   once; the final result is the same as emitting per row.
//!
//! **Rolling ranges.** An aggregate whose FILTER compares the row's own date or time with
//! `EVENT_DATE()`/`EVENT_TIMESTAMP()` ([`crate::clock`]) counts each row only during an
//! exact range of trigger times. Rows sharing a range share an accumulator (a bucket:
//! for day ranges, one per day). A key is evaluated as of its trigger: an event's own
//! time, or the watermark for an event behind it. The buckets whose range holds that
//! time are combined against the trigger and the combination is kept, so later events only
//! update it; it is rebuilt when the set of buckets in range changes, and, for an aggregate
//! whose value depends on the order its rows are added (a non-batchable one: a float `SUM`
//! or `AVG`, an approximate percentile; or an order-sensitive one: `ARRAY_AGG`,
//! `STRING_AGG`, `NTH_VALUE`), whenever a batch puts rows in a bucket in range: merging the
//! buckets in their own order is what makes its value independent of how the input was
//! batched.
//!
//! **Quiet keys.** A key's result changes only when a bucket's range starts or ends, or a
//! comparison with the clock in the select list or HAVING flips. Each key records the
//! next such time in an index ordered by time; when the watermark passes it, the key is
//! re-evaluated as of its last change point (no wall clock, no synthetic input), and the
//! row is emitted only if it changed. Buckets no later trigger can count are dropped, and
//! a key left with nothing is dropped, unless it has lifetime aggregates.
//!
//! **Over changes.** A GROUP BY may also read another GROUP BY's result, which changes
//! as its keys do (`GroupAggregate::over_changes`). Each change names the upstream key,
//! the row it had in the result (its old image, if any) and the row it has now (its new
//! image, if any). A group keeps its *members*, the current row of each upstream key in
//! it, instead of aggregate states: a change moves its key from the group of its old
//! image to the group of its new one, and every group a batch touched is evaluated again
//! from its members with fresh accumulators. That is exact for every aggregate, with no
//! retraction support. A group left with no members leaves the result.
//!
//! **Memory.** Groups are kept in memory while in use and in the state store otherwise. A
//! group not in memory is loaded on first use (all of a batch's misses in one read).
//! Changed groups are written back at each checkpoint, and then, beyond the cache's size
//! ([`CACHE_GROUPS`] by default), the least recently used (all of them saved) are dropped
//! from memory. When a batch takes the groups in memory past the cache's size, the job
//! checkpoints early. A step is one batch for this purpose: it can load more groups than
//! the cache before the next checkpoint (a step is not checkpointed part-way), so a step's
//! groups and the checkpoint's writes are not bounded by the cache alone. The index of
//! scheduled changes holds one entry per key with a change to come.

use crate::clock::{self, Term};
use crate::native::{self, Native};
use crate::state::{self, StateStore};
use crate::window::{Aggregates, Inputs};
use anyhow::{Result, anyhow, bail, ensure};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array,
};
use datafusion::arrow::compute::{cast, concat, take, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Date32Type, Int64Type, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Accumulator;
use datafusion::physical_expr::PhysicalExpr;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// The version of the stored group format, kept with the checkpoint: state in another
/// format is refused, not misread. 2: Koral's own state for the common aggregates. 3: the
/// native states, pane values and counts as fixed-width bytes (see [`encode_slot`]).
pub const STATE_FORMAT: &str = "3";

/// Groups kept in memory, by default.
pub const CACHE_GROUPS: usize = 1_000_000;

/// A comparison with the clock in an aggregate's FILTER: `value` is over the input row.
pub struct RangeTerm {
    pub value: Arc<dyn PhysicalExpr>,
    pub term: Term,
}

/// An aggregate counting rows during a range of trigger times: its FILTER's comparisons
/// with the clock, and what its state is (the aggregate without them, as SQL), which
/// tells which aggregates can share their per-value states.
pub struct Rolling {
    pub terms: Vec<RangeTerm>,
    pub state: String,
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

/// One aggregate's state: Koral's own for the common aggregates ([`crate::native`]),
/// DataFusion's accumulator for the rest.
enum Acc {
    Native(native::State),
    Df(Box<dyn Accumulator>),
}

/// A column of results being built.
enum Column {
    Native(Box<dyn ArrayBuilder>),
    Scalars(Vec<ScalarValue>),
}

/// The GROUP BY's aggregates, each Koral-native or DataFusion's.
struct Aggs {
    inner: Aggregates,
    natives: Vec<Option<Native>>,
}

impl Aggs {
    fn new(inner: Aggregates) -> Result<Self> {
        let natives = (0..inner.len()).map(|a| inner.native(a)).collect::<Result<_>>()?;
        Ok(Aggs { inner, natives })
    }

    fn len(&self) -> usize {
        self.natives.len()
    }

    /// Whether aggregate `a` gives the same result however its rows are split into update
    /// calls (see [`crate::window`]'s `BATCH_INVARIANT`).
    fn batchable(&self, a: usize) -> bool {
        self.inner.batchable(a)
    }

    /// Whether a rolling range may add rows to the combination it keeps for aggregate `a`
    /// as they arrive (see [`crate::window::Aggregates::combination_batchable`]).
    fn combination_batchable(&self, a: usize) -> bool {
        self.inner.combination_batchable(a)
    }

    /// The batch's inputs, with native aggregates' cast to the type they compute in.
    fn inputs(&mut self, batch: &RecordBatch, times: Option<&Int64Array>) -> Result<Vec<Inputs>> {
        let mut inputs = self.inner.evaluate_inputs(batch, times)?;
        for (input, native) in inputs.iter_mut().zip(&self.natives) {
            if let Some(native) = native {
                input.values[0] = native.prepare(&input.values[0])?;
            }
        }
        Ok(inputs)
    }

    fn create(&self, a: usize) -> Result<Acc> {
        Ok(match self.natives[a] {
            Some(_) => Acc::Native(native::State::default()),
            None => Acc::Df(self.inner.create(a)?),
        })
    }

    /// Add rows `offset..offset + len` of `input` (from [`Self::inputs`]), with the result
    /// of adding them one at a time where the aggregate is not batchable: the same rule
    /// windows use ([`crate::window`]), so a GROUP BY's result does not depend on where
    /// the input was cut into batches. An ordered `NTH_VALUE` is sorted and merged.
    fn update(&self, a: usize, acc: &mut Acc, input: &Inputs, offset: usize, len: usize) -> Result<()> {
        match (acc, self.natives[a]) {
            (Acc::Native(s), Some(native)) if self.batchable(a) => {
                native.update(s, &input.values[0], input.filter.as_ref(), offset, len)
            }
            (Acc::Native(s), Some(native)) => {
                for row in offset..offset + len {
                    native.update(s, &input.values[0], input.filter.as_ref(), row, 1)?;
                }
                Ok(())
            }
            (Acc::Df(acc), None) => crate::window::update_in_order(&self.inner, a, acc, input, offset, len),
            _ => unreachable!("an aggregate's state is always of its kind"),
        }
    }

    fn merge(&self, a: usize, into: &mut Acc, from: &mut Acc) -> Result<()> {
        match (into, from, self.natives[a]) {
            (Acc::Native(into), Acc::Native(from), Some(native)) => {
                native.merge(into, from);
                Ok(())
            }
            (Acc::Df(into), Acc::Df(from), None) => self.inner.merge_one(a, into, from),
            _ => unreachable!("an aggregate's state is always of its kind"),
        }
    }

    fn column(&self, a: usize, capacity: usize) -> Column {
        match self.natives[a] {
            Some(native) => Column::Native(native.column(capacity)),
            None => Column::Scalars(Vec::with_capacity(capacity)),
        }
    }

    /// Append the current result to a column from [`Self::column`].
    fn append(&self, a: usize, acc: &mut Acc, column: &mut Column) -> Result<()> {
        match (acc, column, self.natives[a]) {
            (Acc::Native(s), Column::Native(c), Some(native)) => native.append(s, c.as_mut()),
            (Acc::Df(acc), Column::Scalars(c), None) => c.push(acc.evaluate()?),
            _ => unreachable!("an aggregate's state is always of its kind"),
        }
        Ok(())
    }

    /// The types of a DataFusion accumulator's state, as stored; a native state has none
    /// (it is stored as bytes of its own).
    fn state_types(&self, a: usize) -> Result<Vec<DataType>> {
        Ok(match self.natives[a] {
            Some(_) => Vec::new(),
            None => self.inner.state_types_of(a)?,
        })
    }

    /// Append aggregate `a`'s state to `out`.
    fn write_state(&self, a: usize, acc: &mut Acc, out: &mut Vec<u8>) -> Result<()> {
        match acc {
            Acc::Native(s) => s.write(out),
            Acc::Df(acc) => {
                for v in self.inner.state_one(a, acc)? {
                    state::encode_one(out, &v)?;
                }
            }
        }
        Ok(())
    }

    /// Read aggregate `a`'s state from the front of `bytes`.
    fn read_state(&self, a: usize, bytes: &mut &[u8]) -> Result<Acc> {
        Ok(match self.natives[a] {
            Some(_) => Acc::Native(native::State::read(bytes).ok_or_else(|| anyhow!("damaged group"))?),
            None => {
                let state = self
                    .inner
                    .state_types_of(a)?
                    .iter()
                    .map(|t| state::decode_one(bytes, t))
                    .collect::<Result<Vec<_>>>()?;
                Acc::Df(self.inner.restore_one(a, &state)?)
            }
        })
    }
}

enum AggState {
    /// Every row counts, whenever the key is evaluated.
    Total(Acc),
    /// Rows count during a range of trigger times: the state is in its family's panes.
    Ranged(Option<Current>),
}

/// The combination of the panes in range for one rolling aggregate, as of its last
/// evaluation.
struct Current {
    combined: Acc,
    /// For trigger times in `[from, until)`, the panes in range (among those that
    /// existed when it was built) do not change: evaluating there costs nothing, and
    /// `until` is the next change.
    from: i64,
    until: i64,
}

/// Rolling aggregates that keep the same state over the same clock values share one
/// state per distinct value (a pane: for a day, the day's rows); each sees a pane only
/// during its own range of trigger times, which it derives from the pane's values. A
/// "today", "last 7 days" and "last 30 days" count share their days.
struct Family {
    /// The aggregate whose state the panes hold (the members' states are alike).
    owner: usize,
    members: Vec<usize>,
    /// The clock values the panes are keyed by (indexes into the GROUP BY's clocks).
    values: Vec<usize>,
}

/// A rolling aggregate's comparisons with the clock, each reading one of its family's
/// values.
struct RollingAgg {
    terms: Vec<(usize, Term)>,
}

impl RollingAgg {
    /// The trigger times during which it counts the pane with these values.
    fn range(&self, values: &[i64]) -> Range {
        self.terms.iter().fold((i64::MIN, i64::MAX), |range, (i, term)| {
            clock::intersect(range, term.holds(values[*i]))
        })
    }
}

/// Whether a range counts nothing at or after `watermark`: empty, or ended by it.
fn over(range: &Range, watermark: i64) -> bool {
    range.0 >= range.1 || (range.1 <= watermark && range.1 != i64::MAX)
}

struct Pane {
    values: Box<[i64]>,
    /// Each member's range for these values (fixed by them, so worked out once).
    ranges: Box<[Range]>,
    state: Acc,
}

impl Pane {
    /// Whether no member counts it at or after `watermark`.
    fn over(&self, watermark: i64) -> bool {
        self.ranges.iter().all(|range| over(range, watermark))
    }
}

/// Keep a rolling aggregate's combination current for a key about to be evaluated as
/// of `at`, as rows `offset..offset + len` of `input` reach a pane whose range is
/// `range` (`new`: the pane was just made). While the combination is valid at `at` it
/// stays so: rows in range there are added to it too, and a new pane narrows the times
/// it is valid for, so no merge is needed. A non-batchable or order-sensitive aggregate (a
/// float `SUM` or `AVG`, an approximate percentile, a collection or `NTH_VALUE`) is not
/// added to here (see below): it is rebuilt from its panes when the key is evaluated.
#[allow(clippy::too_many_arguments)]
fn keep_current(
    current: &mut Option<Current>,
    aggregates: &Aggs,
    a: usize,
    range: Range,
    new: bool,
    at: i64,
    input: &Inputs,
    offset: usize,
    len: usize,
) -> Result<()> {
    let Some(c) = current else {
        return Ok(());
    };
    if !holds(&(c.from, c.until), at) {
        // Rebuilt when evaluated.
        *current = None;
        return Ok(());
    }
    let in_range = holds(&range, at);
    if new {
        if in_range {
            c.from = c.from.max(range.0);
            if finite(&range.1) {
                c.until = c.until.min(range.1);
            }
        } else if range.0 > at {
            c.until = c.until.min(range.0);
        } else if finite(&range.1) {
            c.from = c.from.max(range.1);
        }
    }
    if in_range {
        if aggregates.combination_batchable(a) {
            aggregates.update(a, &mut c.combined, input, offset, len)?;
        } else {
            // A batch adds the rows of its panes in clock order, but across batches they
            // arrive in event order, so a sum added as they come would depend on the
            // split, and a collection's elements would be in a different order. Rebuild
            // the combination from the panes when the key is next evaluated: they are
            // merged in one order, whatever the batches.
            *current = None;
        }
    }
    Ok(())
}

/// Bring every rolling aggregate of one family up to trigger time `t`: each whose last
/// combination of the family's panes does not hold at `t` is rebuilt, all of them in one
/// walk over the panes. A combination covers the panes in range and the times around `t`
/// where that set does not change. `stale` is scratch space.
fn combine_family(
    aggregates: &Aggs,
    family: &Family,
    panes: &mut [Pane],
    aggs: &mut [AggState],
    t: i64,
    stale: &mut Vec<usize>,
) -> Result<()> {
    stale.clear();
    for (member, &a) in family.members.iter().enumerate() {
        let AggState::Ranged(current) = &mut aggs[a] else {
            unreachable!("a family's members are rolling aggregates");
        };
        if !current.as_ref().is_some_and(|c| holds(&(c.from, c.until), t)) {
            *current = Some(Current {
                combined: aggregates.create(a)?,
                from: i64::MIN,
                until: i64::MAX,
            });
            stale.push(member);
        }
    }
    if stale.is_empty() {
        return Ok(());
    }
    for pane in panes.iter_mut() {
        for &member in stale.iter() {
            let range = pane.ranges[member];
            if range.0 >= range.1 {
                continue;
            }
            let a = family.members[member];
            let AggState::Ranged(Some(c)) = &mut aggs[a] else {
                unreachable!("rebuilt above");
            };
            for boundary in [range.0, range.1].into_iter().filter(finite) {
                if boundary <= t {
                    c.from = c.from.max(boundary);
                } else {
                    c.until = c.until.min(boundary);
                }
            }
            if holds(&range, t) {
                aggregates.merge(a, &mut c.combined, &mut pane.state)?;
            }
        }
    }
    Ok(())
}

/// A group's key in Arrow's row format (or as stored), shared, not copied, between the
/// group and the schedule.
pub type Key = Arc<[u8]>;

/// A key [`GroupAggregate::take_due`] took for a step: its scheduled time, and whether the
/// group was out of memory (so the store still holds the time until the group is
/// checkpointed). [`GroupAggregate::give_back`] puts it back exactly as it was.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Due {
    pub key: Key,
    pub time: i64,
    pub held: bool,
}

/// Hash maps over keys the job itself produced (no untrusted input chooses the hashing).
type Map<K, V> = HashMap<K, V, foldhash::fast::RandomState>;

struct Slot {
    aggs: Vec<AggState>,
    /// Per family of rolling aggregates, its panes, ordered by their values.
    panes: Vec<Vec<Pane>>,
    /// The key in Arrow's row format.
    key: Key,
    /// The key as stored in the state store.
    stored_key: Key,
    /// Changed since the last checkpoint.
    dirty: bool,
    /// The batch that last used it, for eviction.
    used: u64,
    /// The trigger time the key was last evaluated as of.
    as_of: i64,
    /// The row last sent for it (in Arrow's row format), or `None` while it is not in
    /// the result.
    emitted: Option<Vec<u8>>,
    /// In a GROUP BY over changes: the current row (in Arrow's row format) of each
    /// upstream key in the group. Empty otherwise.
    members: BTreeMap<Key, Vec<u8>>,
    /// Its next change point, if one is scheduled, and the one the store holds.
    due: Option<i64>,
    saved_due: Option<i64>,
}

impl Slot {
    /// The last time a pane's range started or ended, after the last evaluation, as the
    /// combinations just built (or still valid) show: each holds from its last change.
    fn last_pane_change(&self) -> i64 {
        self.aggs
            .iter()
            .filter_map(|a| match a {
                AggState::Ranged(Some(c)) => Some(c.from),
                _ => None,
            })
            .fold(self.as_of, i64::max)
    }

    /// The next time a bucket enters or leaves a range, after the last evaluation.
    fn next_bucket_change(&self) -> Option<i64> {
        self.aggs
            .iter()
            .filter_map(|a| match a {
                AggState::Total(_) => None,
                AggState::Ranged(current) => current.as_ref().map(|c| c.until),
            })
            .filter(finite)
            .min()
    }

    /// Nothing is left that any future evaluation could count.
    fn empty(&self) -> bool {
        self.members.is_empty()
            && self.aggs.iter().all(|a| matches!(a, AggState::Ranged(_)))
            && self.panes.iter().all(Vec::is_empty)
    }

    /// Drop the panes no evaluation from `watermark` on can count, oldest first (a pane
    /// left behind a live one is never counted again, so it only waits for
    /// [`Self::prune_all`]). A combination stays valid: for the times it covers, a pane
    /// it holds is in range, whether or not the pane is still kept.
    fn prune(&mut self, watermark: i64) {
        for panes in &mut self.panes {
            let ended = panes.iter().take_while(|pane| pane.over(watermark)).count();
            panes.drain(..ended);
        }
    }

    /// Drop every pane no evaluation from `watermark` on can count (at checkpoints).
    fn prune_all(&mut self, watermark: i64) {
        for panes in &mut self.panes {
            panes.retain(|pane| !pane.over(watermark));
        }
    }
}

/// What a batch or a watermark produced: rows for the post-GROUP BY operators, each
/// evaluated as of `times`.
pub struct Evaluated {
    pub batch: RecordBatch,
    pub times: Int64Array,
    /// Where a row is not in the result (a group over changes left with no members).
    /// `None` when every row is.
    pub present: Option<BooleanArray>,
}

/// The rows [`GroupAggregate::settle`] decided to write, and, when a GROUP BY over
/// changes reads them ([`GroupAggregate::feed_changes`]), what each replaced.
pub struct Settled {
    /// The rows to write (indexes into the rows settled) and whether each is a delete.
    pub indexes: UInt32Array,
    pub deletes: BooleanArray,
    /// For each written row, its key (in Arrow's row format) and the row it had in the
    /// result before (`None` if it was not in it, in the row format of the rows sent).
    /// Empty unless a GROUP BY over changes reads them.
    keys: Vec<Key>,
    old: Vec<Option<Vec<u8>>>,
    /// For each written row, the row now in the result (`None` for a delete), in the same
    /// format as `old`. Empty unless something reads the changes.
    new: Vec<Option<Vec<u8>>>,
    /// The key (in Arrow's row format) of each written row, in the same order.
    written: Vec<Key>,
}

/// What a GROUP BY's result did to a key over several [`Settled`] writes: the row it
/// held before the first (`None` if it was not in the result) and the row it holds
/// after the last. A join reads these; the rows are in the format of the rows sent
/// ([`GroupAggregate::decode_output`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyChange {
    pub old: Option<Vec<u8>>,
    pub new: Option<Vec<u8>>,
}

impl Settled {
    /// The keys of the rows to write (in Arrow's row format), as `indexes` has them.
    pub fn written(&self) -> &[Key] {
        &self.written
    }

    /// Add these writes to `changed`, by key (row format). A key written more than once
    /// keeps its first old row and its last new one.
    pub fn record(self, changed: &mut BTreeMap<Key, KeyChange>) {
        for ((key, old), new) in self.keys.into_iter().zip(self.old).zip(self.new) {
            match changed.entry(key) {
                std::collections::btree_map::Entry::Vacant(v) => {
                    v.insert(KeyChange { old, new });
                }
                std::collections::btree_map::Entry::Occupied(mut o) => o.get_mut().new = new,
            }
        }
    }
}

/// Changes to a GROUP BY's result, as the GROUP BY over them reads them: one entry per
/// upstream key written.
pub struct Updates {
    keys: Vec<Key>,
    /// The new rows, where `deleted` is false (a deleted key has no new row, whatever
    /// its entry holds).
    new: RecordBatch,
    deleted: BooleanArray,
    /// The old rows, where `had_old` is true.
    old: RecordBatch,
    had_old: BooleanArray,
    /// The time each was evaluated as of.
    times: Int64Array,
}

impl Updates {
    /// The changes as bytes, which [`Self::decode`] reads back.
    pub fn encode(&self) -> Result<Vec<u8>> {
        use crate::codec::{put_batch, put_bools, put_bytes, put_i64s};
        let mut out = Vec::new();
        out.extend_from_slice(&(self.keys.len() as u64).to_le_bytes());
        for key in &self.keys {
            put_bytes(&mut out, key);
        }
        put_batch(&mut out, &self.new)?;
        put_bools(&mut out, &self.deleted)?;
        put_batch(&mut out, &self.old)?;
        put_bools(&mut out, &self.had_old)?;
        put_i64s(&mut out, Some(&self.times))?;
        Ok(out)
    }

    pub fn decode(mut bytes: &[u8]) -> Result<Updates> {
        use crate::codec::{get_batch, get_bools, get_bytes, get_i64s, take};
        let input = &mut bytes;
        let count = u64::from_le_bytes(take(input, 8)?.try_into()?) as usize;
        let mut keys = Vec::with_capacity(count);
        for _ in 0..count {
            keys.push(Key::from(get_bytes(input)?));
        }
        Ok(Updates {
            keys,
            new: get_batch(input)?,
            deleted: get_bools(input)?,
            old: get_batch(input)?,
            had_old: get_bools(input)?,
            times: get_i64s(input)?.ok_or_else(|| anyhow!("stored changes have no times"))?,
        })
    }

    /// Whether there are no changes.
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// How many changes there are.
    pub fn len(&self) -> usize {
        self.keys.len()
    }
}

/// Where rows (and a GROUP BY's changes) go: to the instance that owns the key group of
/// their key, the GROUP BY's own key evaluated on them and cast to its key types
/// ([`crate::keygroup`]).
#[derive(Clone)]
pub struct Router {
    keys: Vec<std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
    key_types: Vec<DataType>,
}

impl Router {
    /// A key router from the key expressions and the key's column types.
    pub(crate) fn new(
        keys: Vec<std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
        key_types: Vec<DataType>,
    ) -> Router {
        Router { keys, key_types }
    }

    /// The key columns of `batch`'s rows, in key order and the keys' types.
    pub fn columns_of(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        self.keys
            .iter()
            .zip(&self.key_types)
            .map(|(key, ty)| {
                let value = key.evaluate(batch)?;
                Ok(cast(&value.into_array(batch.num_rows())?, ty)?)
            })
            .collect()
    }

    /// The key group of each key held as columns of the key types.
    pub fn groups_of_keys(&self, columns: &[ArrayRef]) -> Result<Vec<usize>> {
        crate::keygroup::key_groups(columns)
    }

    /// Split changes between `owners` instances of a GROUP BY over changes, each owning a
    /// range of key groups. A change that moves an upstream key from a group of one owner
    /// to a group of another is sent as two halves: one removes the key from the group it
    /// leaves, for that group's owner, and one sets it in the group it joins, for that
    /// group's owner. Any other change goes whole to the owner of its group. Returns each
    /// owner's changes, how many changes were halved, and the nanoseconds spent computing
    /// the key groups for the changes.
    pub fn split_updates(&self, updates: Updates, owners: usize) -> Result<(Vec<Updates>, usize, u64)> {
        let new_columns = self.columns_of(&updates.new)?;
        let old_columns = self.columns_of(&updates.old)?;
        let started = std::time::Instant::now();
        let new_groups = self.groups_of_keys(&new_columns)?;
        let old_groups = self.groups_of_keys(&old_columns)?;
        let hash_nanos = started.elapsed().as_nanos() as u64;
        let new_owner: Vec<usize> = new_groups
            .into_iter()
            .map(|group| crate::keygroup::owner(group, owners))
            .collect();
        let old_owner: Vec<usize> = old_groups
            .into_iter()
            .map(|group| crate::keygroup::owner(group, owners))
            .collect();
        // Per owner: the changes it takes (index, deleted, had an old row).
        let mut parts: Vec<Vec<(usize, bool, bool)>> = vec![Vec::new(); owners];
        let mut halves = 0;
        for c in 0..updates.keys.len() {
            let (deleted, had_old) = (updates.deleted.value(c), updates.had_old.value(c));
            let new = (!deleted).then(|| new_owner[c]);
            let old = had_old.then(|| old_owner[c]);
            match (old, new) {
                (Some(o), Some(n)) if o != n => {
                    parts[o].push((c, true, true));
                    parts[n].push((c, false, false));
                    halves += 1;
                }
                (Some(o), _) | (None, Some(o)) => parts[o].push((c, deleted, had_old)),
                // A key with no row before and none after changes nothing.
                (None, None) => {}
            }
        }
        let mut out = Vec::with_capacity(owners);
        for part in parts {
            let at = UInt32Array::from_iter_values(part.iter().map(|&(c, _, _)| c as u32));
            out.push(Updates {
                keys: part.iter().map(|&(c, _, _)| updates.keys[c].clone()).collect(),
                new: take_record_batch(&updates.new, &at)?,
                deleted: BooleanArray::from_iter(part.iter().map(|&(_, d, _)| Some(d))),
                old: take_record_batch(&updates.old, &at)?,
                had_old: BooleanArray::from_iter(part.iter().map(|&(_, _, h)| Some(h))),
                times: take(&updates.times, &at, None)?.as_primitive::<Int64Type>().clone(),
            });
        }
        Ok((out, halves, hash_nanos))
    }
}

pub struct GroupAggregate {
    keys: Vec<Arc<dyn PhysicalExpr>>,
    key_types: Vec<DataType>,
    aggregates: Aggs,
    /// The clock values rolling aggregates read: (value over the input row, whether in
    /// days), each once.
    clocks: Vec<(Arc<dyn PhysicalExpr>, bool)>,
    families: Vec<Family>,
    /// Per aggregate: its family and comparisons with the clock, when it is rolling.
    rolling: Vec<Option<RollingAgg>>,
    watches: Vec<Watch>,
    /// The output: the keys, then the aggregates.
    schema: SchemaRef,
    converter: RowConverter,
    /// Groups in memory, numbered (a number is reused once its group leaves memory),
    /// and each one's number by its key in Arrow's row format. A batch looks each of
    /// its groups up once.
    slots: Vec<Option<Slot>>,
    free: Vec<u32>,
    groups: Map<Key, u32>,
    /// The groups changed since the last checkpoint.
    dirty: Vec<u32>,
    batches: u64,
    capacity: usize,
    /// Scheduled changes, by time: the keys (row format) due then. A key rescheduled
    /// leaves its old entry behind, which its one current time (in its group, or in
    /// `due_of` for a group not in memory) tells apart; the index is rebuilt when such
    /// entries outnumber the current ones (`scheduled`).
    index: BTreeMap<i64, Vec<Key>>,
    entries: usize,
    scheduled: usize,
    due_of: Map<Key, i64>,
    /// The groups of the last rows returned, in order, until they are settled.
    pending: Vec<u32>,
    /// Converts the rows sent to the sink, to compare them with what was sent before.
    sent: Option<RowConverter>,
    /// The watermark last seen: no later trigger falls before it.
    watermark: i64,
    /// It reads another GROUP BY's changes: groups keep members, not aggregate states.
    over_changes: bool,
    /// Another GROUP BY reads its changes: [`Self::settle`] keeps what each replaced.
    feeds: bool,
    /// Converts the rows it reads (over changes), to keep them as members.
    input: Option<RowConverter>,
}

impl GroupAggregate {
    pub fn new(
        keys: Vec<Arc<dyn PhysicalExpr>>,
        key_types: Vec<DataType>,
        aggregates: Aggregates,
        ranges: Vec<Option<Rolling>>,
        schema: SchemaRef,
        capacity: usize,
    ) -> Result<Self> {
        Self::create(keys, key_types, aggregates, ranges, schema, capacity, false)
    }

    /// A GROUP BY over another GROUP BY's changes. Its aggregates are evaluated from the
    /// members of each group, so their state is never stored and may be of any type.
    pub fn over_changes(
        keys: Vec<Arc<dyn PhysicalExpr>>,
        key_types: Vec<DataType>,
        aggregates: Aggregates,
        schema: SchemaRef,
        capacity: usize,
    ) -> Result<Self> {
        let ranges = (0..aggregates.len()).map(|_| None).collect();
        Self::create(keys, key_types, aggregates, ranges, schema, capacity, true)
    }

    fn create(
        keys: Vec<Arc<dyn PhysicalExpr>>,
        key_types: Vec<DataType>,
        aggregates: Aggregates,
        ranges: Vec<Option<Rolling>>,
        schema: SchemaRef,
        capacity: usize,
        over_changes: bool,
    ) -> Result<Self> {
        for t in &key_types {
            if !state::supported_type(t) {
                bail!("a GROUP BY key of type {t} cannot be stored yet");
            }
        }
        let aggregates = Aggs::new(aggregates)?;
        for a in 0..aggregates.len() {
            if over_changes {
                break;
            }
            if let Some(t) = aggregates.state_types(a)?.iter().find(|t| !state::encodable(t)) {
                bail!("an aggregate whose state is {t} cannot be stored yet");
            }
        }
        // The clock values read, each once; families of aggregates keeping the same state
        // over the same values.
        let mut clocks: Vec<(Arc<dyn PhysicalExpr>, bool)> = Vec::new();
        let mut clock_names: Vec<String> = Vec::new();
        let mut families: Vec<Family> = Vec::new();
        let mut family_names: Vec<(Vec<usize>, String)> = Vec::new();
        let mut rolling = Vec::with_capacity(ranges.len());
        for (a, ranged) in ranges.into_iter().enumerate() {
            let Some(Rolling { terms, state }) = ranged else {
                rolling.push(None);
                continue;
            };
            let mut read = Vec::with_capacity(terms.len());
            for t in &terms {
                let name = format!("{}|{}", t.value, t.term.clock.in_days());
                let i = match clock_names.iter().position(|n| *n == name) {
                    Some(i) => i,
                    None => {
                        clock_names.push(name);
                        clocks.push((t.value.clone(), t.term.clock.in_days()));
                        clocks.len() - 1
                    }
                };
                read.push(i);
            }
            let mut values = read.clone();
            values.sort_unstable();
            values.dedup();
            match family_names.iter().position(|(v, s)| *v == values && *s == state) {
                Some(f) => families[f].members.push(a),
                None => {
                    family_names.push((values.clone(), state));
                    families.push(Family {
                        owner: a,
                        members: vec![a],
                        values: values.clone(),
                    });
                }
            }
            let terms = terms
                .into_iter()
                .zip(read)
                .map(|(t, i)| (values.binary_search(&i).expect("listed above"), t.term))
                .collect();
            rolling.push(Some(RollingAgg { terms }));
        }
        Ok(GroupAggregate {
            keys,
            converter: RowConverter::new(key_types.iter().cloned().map(SortField::new).collect())?,
            key_types,
            aggregates,
            clocks,
            families,
            rolling,
            watches: Vec::new(),
            schema,
            slots: Vec::new(),
            free: Vec::new(),
            groups: Map::default(),
            dirty: Vec::new(),
            batches: 0,
            capacity,
            index: BTreeMap::new(),
            entries: 0,
            scheduled: 0,
            due_of: Map::default(),
            pending: Vec::new(),
            sent: None,
            watermark: i64::MIN,
            over_changes,
            feeds: false,
            input: None,
        })
    }

    /// Another GROUP BY reads this one's changes: [`Self::settle`] keeps each written
    /// key's old row for it.
    pub fn feed_changes(&mut self) {
        self.feeds = true;
    }

    pub fn reads_changes(&self) -> bool {
        self.over_changes
    }

    /// The types of the keys, in order.
    pub fn key_types(&self) -> &[DataType] {
        &self.key_types
    }

    /// Say what the rows this GROUP BY sends look like (its output after the operators
    /// that follow it), before the first is settled. A join reads the rows it last sent
    /// ([`Self::emitted`]), which after a restart exist before any new row is sent.
    pub fn expect_output(&mut self, schema: &Schema) -> Result<()> {
        let fields = schema.fields().iter().map(|f| SortField::new(f.data_type().clone()));
        self.sent = Some(RowConverter::new(fields.collect())?);
        Ok(())
    }

    /// Whether a watermark can make any of its keys due: a calendar range or a watched
    /// comparison can change a key's row with no input. A GROUP BY with neither only
    /// changes when rows reach it.
    pub fn can_be_due(&self) -> bool {
        !self.clocks.is_empty() || !self.watches.is_empty()
    }

    /// Its output schema: the keys, then the aggregates.
    pub fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef {
        &self.schema
    }

    /// Its key expressions, in key order.
    pub fn keys(&self) -> &[std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>] {
        &self.keys
    }

    /// A batch of its key values, evaluated on `batch`'s rows in its key order.
    pub fn key_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let columns = self
            .keys
            .iter()
            .zip(&self.key_types)
            .map(|(key, ty)| {
                let value = key.evaluate(batch)?;
                Ok(cast(&value.into_array(batch.num_rows())?, ty)?)
            })
            .collect::<Result<Vec<_>>>()?;
        let fields = self.schema.fields()[..self.key_types.len()].to_vec();
        Ok(RecordBatch::try_new(
            std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(fields)),
            columns,
        )?)
    }

    /// The column of the rows it sends that each of its keys is, when every key is one of
    /// their columns unchanged (`None` when a key is computed).
    pub fn key_columns(&self) -> Option<Vec<usize>> {
        self.keys.iter().map(crate::window::column_index).collect()
    }

    /// Rows of key values (in its key order) in Arrow's row format.
    pub fn encode_keys(&self, rows: &[Vec<ScalarValue>]) -> Result<Vec<Key>> {
        let columns = crate::window::key_columns(&self.key_types, rows)?;
        self.encode_columns(&columns)
    }

    /// The keys of `batch`'s rows, evaluating the GROUP BY's own key expressions on it: a
    /// step reads the key its rows are for from the rows themselves, computed or not.
    pub fn encode_batch_keys(&self, batch: &RecordBatch) -> Result<Vec<Key>> {
        self.encode_columns(&self.key_columns_of(batch)?)
    }

    /// The key columns of `batch`'s rows, in key order and the keys' types.
    fn key_columns_of(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        self.router().columns_of(batch)
    }

    /// How rows are routed to the instance that owns their key's group.
    pub fn router(&self) -> Router {
        Router {
            keys: self.keys.clone(),
            key_types: self.key_types.clone(),
        }
    }

    fn encode_columns(&self, columns: &[ArrayRef]) -> Result<Vec<Key>> {
        let encoded = self.converter.convert_columns(columns)?;
        Ok((0..encoded.num_rows())
            .map(|r| Key::from(encoded.row(r).data()))
            .collect())
    }

    /// Keys in row format as columns, of the key types.
    pub fn decode_keys(&self, keys: &[Key]) -> Result<Vec<ArrayRef>> {
        let parser = self.converter.parser();
        self.converter
            .convert_rows(keys.iter().map(|k| parser.parse(k)))?
            .iter()
            .zip(&self.key_types)
            .map(|(c, t)| Ok(cast(c, t)?))
            .collect()
    }

    /// The row last sent for each key (`key_columns`, of the key types), or `None` where
    /// the key is not in the result, reading a group that is not in memory from the store.
    pub fn emitted(
        &mut self,
        key_columns: &[ArrayRef],
        store: &StateStore,
        table: &str,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let rows = self.converter.convert_columns(key_columns)?;
        let keys: Vec<&[u8]> = (0..rows.num_rows()).map(|r| rows.row(r).data()).collect();
        let ids = self.resolve(&keys, key_columns, store, table)?;
        let batches = self.batches;
        Ok(ids
            .into_iter()
            .map(|id| {
                let slot = self.slot(id);
                slot.used = batches;
                slot.emitted.clone()
            })
            .collect())
    }

    /// Rows last sent (as [`Self::emitted`] and [`KeyChange`] hold them) as columns, with
    /// NULLs where there is none.
    pub fn decode_output(&self, rows: &[Option<Vec<u8>>]) -> Result<Vec<ArrayRef>> {
        let converter = self
            .sent
            .as_ref()
            .ok_or_else(|| anyhow!("the rows sent are read before their format is known"))?;
        let parser = converter.parser();
        let decoded = converter.convert_rows(rows.iter().flatten().map(|row| parser.parse(row)))?;
        // One row per entry: the rows decoded, and NULLs where there was none.
        let mut next = 0u32;
        let at = UInt32Array::from_iter(rows.iter().map(|row| {
            row.as_ref().map(|_| {
                next += 1;
                next - 1
            })
        }));
        decoded.iter().map(|c| Ok(take(c, &at, None)?)).collect()
    }

    /// A comparison with the clock in the select list or HAVING.
    pub fn watch(&mut self, watch: Watch) {
        self.watches.push(watch);
    }

    pub fn next_arrival(&self) -> i64 {
        self.aggregates.inner.next_arrival()
    }

    pub fn resume_arrivals(&mut self, next: i64) {
        self.aggregates.inner.resume_arrivals(next);
    }

    fn slot(&mut self, id: u32) -> &mut Slot {
        self.slots[id as usize].as_mut().expect("a group in memory")
    }

    fn new_slot(&self, key: Key, stored_key: Key) -> Result<Slot> {
        // A group over changes keeps members, not aggregate states.
        let aggregates = if self.over_changes { 0 } else { self.aggregates.len() };
        let aggs = (0..aggregates)
            .map(|a| {
                Ok(match self.rolling[a] {
                    Some(_) => AggState::Ranged(None),
                    None => AggState::Total(self.aggregates.create(a)?),
                })
            })
            .collect::<Result<_>>()?;
        Ok(Slot {
            aggs,
            panes: self.families.iter().map(|_| Vec::new()).collect(),
            key,
            stored_key,
            dirty: false,
            used: 0,
            as_of: i64::MIN,
            emitted: None,
            members: BTreeMap::new(),
            due: None,
            saved_due: None,
        })
    }

    /// The number of each group `rows` (row format) names, loading those not in memory
    /// in one read; `columns` holds the same keys as columns, to store new groups by.
    fn resolve(&mut self, rows: &[&[u8]], columns: &[ArrayRef], store: &StateStore, table: &str) -> Result<Vec<u32>> {
        let mut ids = Vec::with_capacity(rows.len());
        let mut missing = Vec::new();
        for (i, row) in rows.iter().enumerate() {
            match self.groups.get(*row) {
                Some(&id) => ids.push(id),
                None => {
                    ids.push(u32::MAX);
                    missing.push(i);
                }
            }
        }
        if missing.is_empty() {
            return Ok(ids);
        }
        let stored_keys = missing
            .iter()
            .map(|&i| {
                let values = columns
                    .iter()
                    .map(|c| ScalarValue::try_from_array(c, i))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                state::encode(&values)
            })
            .collect::<Result<Vec<Vec<u8>>>>()?;
        let stored = store.get_many(table, &stored_keys)?;
        for ((i, stored_key), bytes) in missing.into_iter().zip(stored_keys).zip(stored) {
            let key: Key = rows[i].into();
            let stored_key: Key = stored_key.into();
            let mut slot = match bytes {
                Some(bytes) => self.decode_slot(&bytes, key.clone(), stored_key)?,
                None => self.new_slot(key.clone(), stored_key)?,
            };
            slot.due = self.due_of.remove(&key);
            slot.saved_due = slot.due;
            let id = match self.free.pop() {
                Some(id) => {
                    self.slots[id as usize] = Some(slot);
                    id
                }
                None => {
                    self.slots.push(Some(slot));
                    (self.slots.len() - 1) as u32
                }
            };
            self.groups.insert(key, id);
            ids[i] = id;
        }
        Ok(ids)
    }

    /// Whether `key` is due at `time` (an index entry left behind by a rescheduled key
    /// is not); if so, it is no longer scheduled. `Some(held)` when due: `held` is true
    /// for a key out of memory, whose time the store still holds until the key's group,
    /// loaded to be evaluated, is checkpointed.
    fn take_scheduled(&mut self, key: &[u8], time: i64) -> Option<bool> {
        let current = match self.groups.get(key) {
            Some(&id) => &mut self.slots[id as usize].as_mut().expect("in memory").due,
            None => match self.due_of.get_mut(key) {
                Some(due) if *due == time => {
                    self.due_of.remove(key);
                    self.scheduled -= 1;
                    return Some(true);
                }
                _ => return None,
            },
        };
        if *current != Some(time) {
            return None;
        }
        *current = None;
        self.scheduled -= 1;
        Some(false)
    }

    /// Mark group `id` as changed since the last checkpoint.
    fn touch(&mut self, id: u32) {
        let batches = self.batches;
        let slot = self.slot(id);
        slot.used = batches;
        if !slot.dirty {
            slot.dirty = true;
            self.dirty.push(id);
        }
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

        // The batch's groups in order of first appearance, and its rows grouped by group,
        // in arrival order within each.
        let grouped = crate::window::group_rows(&rows, 0..n);
        let first: Vec<u32> = grouped.firsts.iter().map(|&r| r as u32).collect();
        let groups = first.len();
        let offsets = grouped.offsets;
        let group_of = grouped.group_of;
        let order = UInt32Array::from(grouped.order);
        let inputs = self.aggregates.inputs(batch, times)?;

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

        // Each group's number, loading the groups not in memory.
        let firsts = UInt32Array::from(first.clone());
        let key_columns = keys
            .iter()
            .map(|k| Ok(take(k, &firsts, None)?))
            .collect::<Result<Vec<_>>>()?;
        let group_rows: Vec<&[u8]> = first.iter().map(|&r| rows.row(r as usize).data()).collect();
        let ids = self.resolve(&group_rows, &key_columns, store, table)?;

        // Lifetime aggregates: each group's rows in one call.
        for (a, input) in inputs.iter().enumerate() {
            if self.rolling[a].is_some() {
                continue;
            }
            let input = Aggregates::take_input(input, &order)?;
            for (g, &id) in ids.iter().enumerate() {
                let slot = self.slots[id as usize].as_mut().expect("resolved above");
                let AggState::Total(acc) = &mut slot.aggs[a] else {
                    unreachable!()
                };
                self.aggregates
                    .update(a, acc, &input, offsets[g], offsets[g + 1] - offsets[g])?;
            }
        }
        // Rolling aggregates: each group's rows grouped again by the clock values their
        // panes are keyed by; families reading the same values share one sort.
        let clocks = self
            .clocks
            .iter()
            .map(|(value, days)| clock_values(value, *days, eval))
            .collect::<Result<Vec<_>>>()?;
        let mut sets: Vec<(&[usize], Vec<usize>)> = Vec::new();
        for (f, family) in self.families.iter().enumerate() {
            match sets.iter_mut().find(|(v, _)| *v == family.values.as_slice()) {
                Some((_, fs)) => fs.push(f),
                None => sets.push((&family.values, vec![f])),
            }
        }
        let mut at: Vec<i64> = Vec::new();
        for (read, fs) in &sets {
            let values: Vec<&Vec<Option<i64>>> = read.iter().map(|&i| &clocks[i]).collect();
            // Rows whose values are all known, by group (already in that order), then by
            // values: each group's few rows sorted on their own.
            let known = |r: &u32| values.iter().all(|v| v[*r as usize].is_some());
            let mut sorted: Vec<u32> = Vec::with_capacity(n);
            for g in 0..groups {
                let start = sorted.len();
                sorted.extend(order.values()[offsets[g]..offsets[g + 1]].iter().copied().filter(known));
                sorted[start..].sort_unstable_by(|&x, &y| {
                    let vx = values.iter().map(|v| v[x as usize].expect("known"));
                    let vy = values.iter().map(|v| v[y as usize].expect("known"));
                    vx.cmp(vy).then(x.cmp(&y))
                });
            }
            let same = |x: u32, y: u32| {
                group_of[x as usize] == group_of[y as usize] && values.iter().all(|v| v[x as usize] == v[y as usize])
            };
            // The runs of rows sharing a group and values: (group, start, length).
            let mut runs = Vec::new();
            let mut start = 0;
            while start < sorted.len() {
                let r = sorted[start];
                let end = start + sorted[start..].iter().take_while(|&&x| same(x, r)).count();
                runs.push((group_of[r as usize], start, end - start));
                start = end;
            }
            let indices = UInt32Array::from(sorted);
            let taken = fs
                .iter()
                .map(|&f| Aggregates::take_input(&inputs[self.families[f].owner], &indices))
                .collect::<Result<Vec<_>>>()?;
            // Run by run, every family of the group at once.
            for &(g, offset, len) in &runs {
                let r = indices.value(offset) as usize;
                at.clear();
                at.extend(values.iter().map(|v| v[r].expect("known")));
                let trigger = trigger[g as usize];
                let slot = self.slots[ids[g as usize] as usize].as_mut().expect("resolved above");
                for (&f, input) in fs.iter().zip(&taken) {
                    let family = &self.families[f];
                    let panes = &mut slot.panes[f];
                    let (p, new) = match panes.binary_search_by(|pane| pane.values.as_ref().cmp(&at)) {
                        Ok(p) => (p, false),
                        Err(p) => {
                            let ranges: Box<[Range]> = family
                                .members
                                .iter()
                                .map(|&m| self.rolling[m].as_ref().expect("rolling").range(&at))
                                .collect();
                            // Empty, or over before any later trigger, for every member.
                            // (A pane kept for some members also takes rows when other
                            // members' ranges are over. Those members never count them:
                            // every later trigger is at or after `watermark`, since a
                            // source's watermarks only rise and each row's trigger is at
                            // least its own watermark.)
                            if ranges.iter().all(|range| over(range, watermark)) {
                                continue;
                            }
                            let state = self.aggregates.create(family.owner)?;
                            panes.insert(
                                p,
                                Pane {
                                    values: at.as_slice().into(),
                                    ranges,
                                    state,
                                },
                            );
                            (p, true)
                        }
                    };
                    let pane = &mut panes[p];
                    if pane.over(watermark) {
                        continue;
                    }
                    self.aggregates
                        .update(family.owner, &mut pane.state, input, offset, len)?;
                    for (&m, &range) in family.members.iter().zip(pane.ranges.iter()) {
                        if over(&range, watermark) {
                            continue;
                        }
                        let AggState::Ranged(current) = &mut slot.aggs[m] else {
                            unreachable!()
                        };
                        keep_current(current, &self.aggregates, m, range, new, trigger, input, offset, len)?;
                    }
                }
            }
        }

        // Evaluate each group as of its trigger (in one pass: its next bucket change, then
        // the buckets no later trigger counts dropped).
        let mut values: Vec<Column> = (0..self.aggregates.len())
            .map(|a| self.aggregates.column(a, groups))
            .collect();
        let mut next_change = Vec::with_capacity(groups);
        let mut stale = Vec::new();
        for (g, &id) in ids.iter().enumerate() {
            let slot = self.slots[id as usize].as_mut().expect("resolved above");
            evaluate(
                &self.aggregates,
                &self.families,
                slot,
                trigger[g],
                &mut values,
                &mut stale,
            )?;
            next_change.push(slot.next_bucket_change());
            slot.prune(watermark);
        }
        let out = self.output(key_columns, values)?;
        let watched = self.watch_changes(&out)?;
        self.schedule(&ids, &next_change, &watched, &trigger);
        self.pending = ids;
        Ok(Evaluated {
            batch: out,
            times: Int64Array::from(trigger),
            present: None,
        })
    }

    /// The keys whose result changes by `watermark`, taken from the schedule. Empty when
    /// none are due. The keys are returned as they will be evaluated, so a caller may hand
    /// them back to [`Self::give_back`] or [`Self::maintain`]: no key is scheduled twice,
    /// and nothing is evaluated here.
    pub fn take_due(&mut self, watermark: i64) -> Vec<Due> {
        self.watermark = self.watermark.max(watermark);
        let mut due = Vec::new();
        while let Some(entry) = self.index.first_entry() {
            if *entry.key() > watermark {
                break;
            }
            let (time, keys) = entry.remove_entry();
            self.entries -= keys.len();
            for key in keys {
                if let Some(held) = self.take_scheduled(&key, time) {
                    due.push(Due { key, time, held });
                }
            }
        }
        due
    }

    /// Put keys [`Self::take_due`] returned back in the schedule exactly as they were
    /// before it took them, so a checkpoint stores them as due and a later `take_due`
    /// returns them again with the same times. The inverse of `take_due`; called between
    /// the chunks of a parked step.
    pub fn give_back(&mut self, due: Vec<Due>) -> Result<()> {
        for due in due {
            let time = due.time;
            match self.groups.get(&due.key) {
                Some(&id) => {
                    let slot = self.slots[id as usize].as_mut().expect("in memory");
                    ensure!(slot.due.is_none(), "a due key given back was already scheduled again");
                    slot.due = Some(time);
                    if due.held {
                        slot.saved_due = Some(time);
                    }
                    // A slot that was clean when it was taken had its due time written by
                    // that checkpoint, and one that was dirty is written by the next; the
                    // group itself is not rewritten by the give-back (the re-plan's
                    // maintain does that for the chunk it runs).
                }
                None => {
                    ensure!(
                        due.held,
                        "a due key whose group was in memory left memory while its step held it"
                    );
                    self.due_of.insert(due.key.clone(), time);
                }
            }
            self.index.entry(time).or_default().push(due.key);
            self.entries += 1;
            self.scheduled += 1;
        }
        Ok(())
    }

    /// Re-evaluate the keys [`Self::take_due`] returned, each as of its last change point,
    /// and return their rows: one per key, in the order `due` gave them.
    pub fn maintain(
        &mut self,
        due: &[Due],
        watermark: i64,
        store: &StateStore,
        table: &str,
    ) -> Result<Option<Evaluated>> {
        self.watermark = self.watermark.max(watermark);
        if due.is_empty() {
            return Ok(None);
        }
        // The keys as columns, then their groups.
        let parser = self.converter.parser();
        let key_columns = self
            .converter
            .convert_rows(due.iter().map(|d| parser.parse(&d.key)))?
            .iter()
            .zip(&self.key_types)
            .map(|(c, t)| Ok(cast(c, t)?))
            .collect::<Result<Vec<_>>>()?;
        let due_rows: Vec<&[u8]> = due.iter().map(|d| d.key.as_ref()).collect();
        let ids = self.resolve(&due_rows, &key_columns, store, table)?;
        // A group loaded for a change the store holds: its checkpoint removes it.
        for (&id, due) in ids.iter().zip(due) {
            if due.held {
                self.slot(id).saved_due = Some(due.time);
            }
        }
        // In the order the groups are held, so memory is read ahead of use.
        let mut order: Vec<u32> = (0..ids.len() as u32).collect();
        order.sort_unstable_by_key(|&i| ids[i as usize]);
        let ids: Vec<u32> = order.iter().map(|&i| ids[i as usize]).collect();
        let order = UInt32Array::from(order);
        let key_columns = key_columns
            .iter()
            .map(|c| Ok(take(c, &order, None)?))
            .collect::<Result<Vec<_>>>()?;

        // Evaluate each as of its last change point by `watermark`.
        let mut values: Vec<Column> = (0..self.aggregates.len())
            .map(|a| self.aggregates.column(a, due.len()))
            .collect();
        let mut at = Vec::with_capacity(due.len());
        let mut next_change = Vec::with_capacity(due.len());
        let mut stale = Vec::new();
        for &id in &ids {
            let slot = self.slots[id as usize].as_mut().expect("resolved above");
            // Nothing changes between the last change point and the watermark, so the
            // values there are the same; the time is that point.
            evaluate(
                &self.aggregates,
                &self.families,
                slot,
                watermark,
                &mut values,
                &mut stale,
            )?;
            let t = slot.last_pane_change();
            next_change.push(slot.next_bucket_change());
            slot.prune(watermark);
            at.push(t);
        }
        let out = self.output(key_columns, values)?;
        // A comparison in the select list or HAVING that flips later, but by the
        // watermark, is the last change point: the values are the same, the time later.
        let watched = self.watch_changes(&out)?;
        for (row, t) in at.iter_mut().enumerate() {
            for changes in &watched {
                for &c in changes[row].iter().flatten() {
                    if c > *t && c <= watermark {
                        *t = c;
                    }
                }
            }
        }
        self.schedule(&ids, &next_change, &watched, &at);
        self.pending = ids;
        Ok(Some(Evaluated {
            batch: out,
            times: Int64Array::from(at),
            present: None,
        }))
    }

    /// Record, for each group just evaluated as of `at`, that time and its next change
    /// point: the next bucket change (`next_change`) or flip of a comparison (`watched`).
    fn schedule(&mut self, ids: &[u32], next_change: &[Option<i64>], watched: &[Vec<Option<[i64; 2]>>], at: &[i64]) {
        for (row, &id) in ids.iter().enumerate() {
            let t = at[row];
            self.touch(id);
            let slot = self.slots[id as usize].as_mut().expect("in memory");
            slot.as_of = t;
            let watch = watched.iter().flat_map(|w| w[row].iter().flatten().copied());
            let next = next_change[row]
                .into_iter()
                .chain(watch)
                .filter(|c| *c > t && *c < i64::MAX)
                .min();
            if slot.due == next {
                continue;
            }
            match (slot.due, next) {
                (None, Some(_)) => self.scheduled += 1,
                (Some(_), None) => self.scheduled -= 1,
                _ => {}
            }
            slot.due = next;
            if let Some(next) = next {
                self.index.entry(next).or_default().push(slot.key.clone());
                self.entries += 1;
            }
        }
        // Entries left behind by rescheduled keys: rebuilt when they are the majority.
        if self.entries > 2 * self.scheduled + 1024 {
            self.index.clear();
            let in_memory = self.slots.iter().flatten().filter_map(|s| Some((&s.key, s.due?)));
            for (key, time) in in_memory.chain(self.due_of.iter().map(|(k, t)| (k, *t))) {
                self.index.entry(time).or_default().push(key.clone());
            }
            self.entries = self.scheduled;
        }
    }

    /// For each comparison in the select list or HAVING, and each output row, the times
    /// at which it may flip (`None` where its value is NULL). Each comparison's value is
    /// evaluated once for the whole batch.
    fn watch_changes(&self, out: &RecordBatch) -> Result<Vec<Vec<Option<[i64; 2]>>>> {
        self.watches
            .iter()
            .map(|w| {
                Ok(clock_values(&w.value, w.term.clock.in_days(), out)?
                    .into_iter()
                    .map(|v| v.map(|v| w.term.changes(v)))
                    .collect())
            })
            .collect()
    }

    /// The rows of keys (`key_columns`, of the key types) that have no aggregate values:
    /// the keys, then NULLs, in the format of the rows the GROUP BY returns. Run through
    /// the operators after it, they give a delete's row for the sink.
    pub fn absent_rows(&self, key_columns: Vec<ArrayRef>) -> Result<RecordBatch> {
        let rows = key_columns.first().map_or(0, |c| c.len());
        let mut columns = key_columns;
        for field in self.schema.fields().iter().skip(self.keys.len()) {
            columns.push(datafusion::arrow::array::new_null_array(field.data_type(), rows));
        }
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

    /// Build the output batch: keys, then aggregates.
    fn output(&self, key_columns: Vec<ArrayRef>, values: Vec<Column>) -> Result<RecordBatch> {
        let rows = key_columns.first().map_or(0, |c| c.len());
        let mut columns = key_columns;
        for (a, column) in values.into_iter().enumerate() {
            columns.push(match column {
                Column::Native(mut c) => c.finish(),
                Column::Scalars(v) if v.is_empty() => {
                    datafusion::arrow::array::new_empty_array(self.schema.field(self.keys.len() + a).data_type())
                }
                Column::Scalars(v) => ScalarValue::iter_to_array(v)?,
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
    /// them `sent` (the rows leaving it), with `present` false where HAVING left the key
    /// out. Returns the rows to write: (row indexes, whether each is a delete). A row the
    /// sink already holds unchanged is not written again; a key leaving the result is a
    /// delete; a key not in the result and still out is nothing.
    pub fn settle(&mut self, sent: &RecordBatch, present: Option<&BooleanArray>) -> Result<Settled> {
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
        let feeds = self.feeds;
        let encoded = converter.convert_columns(sent.columns())?;
        let mut indexes = Vec::new();
        let mut deletes = Vec::new();
        let mut keys = Vec::new();
        let mut old = Vec::new();
        let mut new = Vec::new();
        let mut written = Vec::new();
        for (i, id) in std::mem::take(&mut self.pending).into_iter().enumerate() {
            let slot = self.slots[id as usize]
                .as_mut()
                .ok_or_else(|| anyhow!("a settled group left memory"))?;
            let row = encoded.row(i);
            let now_present = present.is_none_or(|p| p.is_valid(i) && p.value(i));
            match (&slot.emitted, now_present) {
                (Some(before), true) if before.as_slice() == row.as_ref() => continue,
                (None, false) => continue,
                (_, true) => {
                    written.push(slot.key.clone());
                    if feeds {
                        keys.push(slot.key.clone());
                        old.push(slot.emitted.clone());
                        new.push(Some(row.as_ref().to_vec()));
                    }
                    match &mut slot.emitted {
                        Some(before) => {
                            before.clear();
                            before.extend_from_slice(row.as_ref());
                        }
                        None => slot.emitted = Some(row.as_ref().to_vec()),
                    }
                    indexes.push(i as u32);
                    deletes.push(false);
                }
                (Some(_), false) => {
                    written.push(slot.key.clone());
                    if feeds {
                        keys.push(slot.key.clone());
                        old.push(slot.emitted.take());
                        new.push(None);
                    }
                    slot.emitted = None;
                    indexes.push(i as u32);
                    deletes.push(true);
                }
            }
            self.touch(id);
        }
        Ok(Settled {
            indexes: UInt32Array::from(indexes),
            deletes: BooleanArray::from(deletes),
            keys,
            old,
            new,
            written,
        })
    }

    /// What `settled` (from [`Self::settle`], over the rows `sent` with these `times`)
    /// changed, for the GROUP BY over changes that reads it.
    pub fn updates(&self, settled: Settled, sent: &RecordBatch, times: &Int64Array) -> Result<Updates> {
        let columns = self.decode_output(&settled.old)?;
        let options = RecordBatchOptions::new().with_row_count(Some(settled.old.len()));
        let old = RecordBatch::try_new_with_options(nullable(&sent.schema()), columns, &options)?;
        Ok(Updates {
            keys: settled.keys,
            new: take_record_batch(sent, &settled.indexes)?,
            deleted: settled.deletes,
            old,
            had_old: BooleanArray::from_iter(settled.old.iter().map(|row| Some(row.is_some()))),
            times: take(times, &settled.indexes, None)?.as_primitive::<Int64Type>().clone(),
        })
    }

    /// Add changes to the GROUP BY's input: move each upstream key from the group of its
    /// old row to the group of its new one, then evaluate every group touched again from
    /// its members, as of the latest change that touched it. A group left with no
    /// members is not in the result.
    pub fn process_changes(&mut self, updates: &Updates, store: &StateStore, table: &str) -> Result<Evaluated> {
        assert!(self.over_changes, "only a GROUP BY over changes reads changes");
        self.batches += 1;
        let changes = updates.keys.len();
        let schema = nullable(&updates.new.schema());
        if self.input.is_none() {
            let fields = schema.fields().iter().map(|f| SortField::new(f.data_type().clone()));
            self.input = Some(RowConverter::new(fields.collect())?);
        }
        // The changes with a new row, and those with an old one: each row's group.
        let with_new: Vec<usize> = (0..changes).filter(|&c| !updates.deleted.value(c)).collect();
        let with_old: Vec<usize> = (0..changes).filter(|&c| updates.had_old.value(c)).collect();
        let rows_of = |batch: &RecordBatch, of: &[usize]| -> Result<RecordBatch> {
            let at = UInt32Array::from_iter_values(of.iter().map(|&c| c as u32));
            let columns = take_record_batch(batch, &at)?.columns().to_vec();
            let options = RecordBatchOptions::new().with_row_count(Some(of.len()));
            Ok(RecordBatch::try_new_with_options(schema.clone(), columns, &options)?)
        };
        let new = rows_of(&updates.new, &with_new)?;
        let old = rows_of(&updates.old, &with_old)?;
        let keys_of = |batch: &RecordBatch| -> Result<Vec<ArrayRef>> {
            Ok(self
                .keys
                .iter()
                .map(|k| k.evaluate(batch)?.into_array(batch.num_rows()))
                .collect::<datafusion::common::Result<_>>()?)
        };
        let (new_keys, old_keys) = (keys_of(&new)?, keys_of(&old)?);
        // The new rows' keys, then the old rows', as columns and in row format.
        let key_columns = new_keys
            .iter()
            .zip(&old_keys)
            .map(|(n, o)| Ok(concat(&[n.as_ref(), o.as_ref()])?))
            .collect::<Result<Vec<ArrayRef>>>()?;
        let key_rows = self.converter.convert_columns(&key_columns)?;
        let mut numbers: HashMap<&[u8], usize, foldhash::fast::RandomState> = HashMap::default();
        let mut first = Vec::new();
        let mut group_of = Vec::with_capacity(key_rows.num_rows());
        for r in 0..key_rows.num_rows() {
            let next = numbers.len();
            let g = *numbers.entry(key_rows.row(r).data()).or_insert_with(|| {
                first.push(r as u32);
                next
            });
            group_of.push(g);
        }
        drop(numbers);
        let groups = first.len();
        let firsts = UInt32Array::from(first.clone());
        let key_columns = key_columns
            .iter()
            .map(|c| Ok(take(c, &firsts, None)?))
            .collect::<Result<Vec<_>>>()?;
        let group_rows: Vec<&[u8]> = first.iter().map(|&r| key_rows.row(r as usize).data()).collect();
        let ids = self.resolve(&group_rows, &key_columns, store, table)?;

        // Move each key between the groups of its old and new rows.
        let members = self
            .input
            .as_ref()
            .expect("made above")
            .convert_columns(new.columns())?;
        let mut new_group = vec![None; changes];
        let mut old_group = vec![None; changes];
        for (r, &c) in with_new.iter().enumerate() {
            new_group[c] = Some((group_of[r], r));
        }
        for (r, &c) in with_old.iter().enumerate() {
            old_group[c] = Some(group_of[with_new.len() + r]);
        }
        let mut times = vec![i64::MIN; groups];
        for c in 0..changes {
            let key = &updates.keys[c];
            let at = updates.times.value(c);
            if let Some(g) = old_group[c]
                && new_group[c].is_none_or(|(n, _)| n != g)
            {
                let slot = self.slots[ids[g] as usize].as_mut().expect("resolved above");
                slot.members
                    .remove(key)
                    .ok_or_else(|| anyhow!("damaged group: a key is not among the members of its old group"))?;
                times[g] = times[g].max(at);
            }
            if let Some((g, r)) = new_group[c] {
                let slot = self.slots[ids[g] as usize].as_mut().expect("resolved above");
                slot.members.insert(key.clone(), members.row(r).as_ref().to_vec());
                times[g] = times[g].max(at);
            }
        }
        for &id in &ids {
            self.touch(id);
        }

        // Evaluate the groups touched: their members in one batch, each group's rows
        // contiguous, into fresh accumulators.
        let input = self.input.as_ref().expect("made above");
        let parser = input.parser();
        let mut offsets = vec![0usize];
        let mut rows = Vec::new();
        for &id in &ids {
            let slot = self.slots[id as usize].as_ref().expect("resolved above");
            rows.extend(slot.members.values().map(|row| parser.parse(row)));
            offsets.push(rows.len());
        }
        let total = rows.len();
        let columns = input.convert_rows(rows)?;
        let options = RecordBatchOptions::new().with_row_count(Some(total));
        let batch = RecordBatch::try_new_with_options(schema, columns, &options)?;
        let inputs = self.aggregates.inputs(&batch, None)?;
        let mut values: Vec<Column> = (0..self.aggregates.len())
            .map(|a| self.aggregates.column(a, groups))
            .collect();
        for (a, input) in inputs.iter().enumerate() {
            for g in 0..groups {
                let mut acc = self.aggregates.create(a)?;
                let len = offsets[g + 1] - offsets[g];
                if len > 0 {
                    self.aggregates.update(a, &mut acc, input, offsets[g], len)?;
                }
                self.aggregates.append(a, &mut acc, &mut values[a])?;
            }
        }
        let out = self.output(key_columns, values)?;
        self.pending = ids;
        Ok(Evaluated {
            batch: out,
            times: Int64Array::from(times),
            present: Some(BooleanArray::from_iter(offsets.windows(2).map(|w| Some(w[1] > w[0])))),
        })
    }

    /// The table holding the scheduled changes of the groups in `table`.
    fn due_table(table: &str) -> String {
        format!("{table}/due")
    }

    /// Load the scheduled changes stored by the last checkpoint that belong to this
    /// instance (`index` of `parallelism`): those of the keys in the key groups it owns.
    /// Every instance reads the whole schedule, whatever number of instances stored it.
    /// `order` maps the key's own columns to the stage's routing key order when they
    /// differ (a side of a join whose keys are listed in another order).
    pub fn restore(
        &mut self,
        store: &StateStore,
        table: &str,
        (index, parallelism): (usize, usize),
        order: Option<&[usize]>,
    ) -> Result<()> {
        let mine = crate::keygroup::range(index, parallelism);
        let mut stored = Vec::new();
        for (key, time) in store.scan(&Self::due_table(table))? {
            let group = match order {
                None => crate::keygroup::key_group_of_encoded(&key),
                Some(order) => {
                    let values = state::decode(&key, &self.key_types)?;
                    let ordered: Vec<ScalarValue> = order.iter().map(|&i| values[i].clone()).collect();
                    crate::keygroup::key_group(&ordered)?
                }
            };
            if mine.contains(&group) {
                stored.push((key, time));
            }
        }
        if stored.is_empty() {
            return Ok(());
        }
        let mut times = Vec::with_capacity(stored.len());
        let mut values = Vec::with_capacity(stored.len());
        for (key, time) in &stored {
            times.push(i64::from_be_bytes(
                time.as_slice().try_into().map_err(|_| anyhow!("damaged schedule"))?,
            ));
            values.push(state::decode(key, &self.key_types)?);
        }
        let columns = (0..self.key_types.len())
            .map(|c| {
                let array = ScalarValue::iter_to_array(values.iter().map(|v| v[c].clone()))?;
                Ok(cast(&array, &self.key_types[c])?)
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = self.converter.convert_columns(&columns)?;
        for (i, time) in times.into_iter().enumerate() {
            let key: Key = rows.row(i).data().into();
            self.index.entry(time).or_default().push(key.clone());
            self.due_of.insert(key, time);
            self.entries += 1;
            self.scheduled += 1;
        }
        Ok(())
    }

    /// Write the groups changed since the last checkpoint and their scheduled changes
    /// into `store`, then trim the groups kept in memory to the cache's size.
    pub fn checkpoint(&mut self, store: &mut StateStore, table: &str) -> Result<()> {
        // A key parked for a step is due at the earliest index time at or below the
        // watermark; pruning past that would drop a pane its evaluation needs (and the
        // trigger time it stores). Prune only where no parked key can still count.
        let pending = self
            .index
            .first_key_value()
            .map(|(time, _)| time.saturating_sub(1))
            .unwrap_or(i64::MAX);
        let prune_at = self.watermark.min(pending);
        for id in std::mem::take(&mut self.dirty) {
            let Some(slot) = self.slots[id as usize].as_mut() else {
                continue;
            };
            slot.dirty = false;
            slot.prune_all(prune_at);
            // A key still in the result keeps its record of the row the sink holds.
            let due = Self::due_table(table);
            if slot.due != slot.saved_due {
                store.put(
                    &due,
                    slot.stored_key.to_vec(),
                    slot.due.map(|t| t.to_be_bytes().to_vec()),
                );
                slot.saved_due = slot.due;
            }
            if slot.empty() && slot.emitted.is_none() && slot.due.is_none() {
                // Nothing left to count: the key is forgotten. Should it come back, it
                // starts again from nothing, as its result would be.
                store.put(table, slot.stored_key.to_vec(), None);
                let key = slot.key.clone();
                self.groups.remove(&key);
                self.slots[id as usize] = None;
                self.free.push(id);
                continue;
            }
            let bytes = encode_slot(&self.aggregates, &self.families, slot, self.over_changes)?;
            store.put(table, slot.stored_key.to_vec(), Some(bytes));
        }
        if self.capacity == 0 {
            for slot in self.slots.drain(..).flatten() {
                if let Some(due) = slot.due {
                    self.due_of.insert(slot.key, due);
                }
            }
            self.free.clear();
            self.groups.clear();
        } else if self.groups.len() > self.capacity {
            // Keep the most recently used; every group is saved at this point.
            let mut used: Vec<u64> = self.slots.iter().flatten().map(|s| s.used).collect();
            let cut = used.len() - self.capacity;
            let (_, threshold, _) = used.select_nth_unstable(cut);
            let threshold = *threshold;
            let mut over = self.groups.len() - self.capacity;
            for id in 0..self.slots.len() {
                if over == 0 {
                    break;
                }
                if self.slots[id].as_ref().is_some_and(|s| s.used <= threshold) {
                    let slot = self.slots[id].take().expect("checked");
                    self.groups.remove(&slot.key);
                    if let Some(due) = slot.due {
                        self.due_of.insert(slot.key, due);
                    }
                    self.free.push(id as u32);
                    over -= 1;
                }
            }
        }
        Ok(())
    }

    fn decode_slot(&self, bytes: &[u8], key: Key, stored_key: Key) -> Result<Slot> {
        let mut rest = bytes;
        let as_of = i64::from_be_bytes(read_fixed(&mut rest)?);
        let emitted = match read_fixed::<1>(&mut rest)?[0] {
            0 => None,
            1 => Some(read_bytes(&mut rest)?),
            _ => bail!("damaged group"),
        };
        // A group over changes stores members, not aggregate states.
        let stored = if self.over_changes { 0 } else { self.aggregates.len() };
        let mut aggs = Vec::with_capacity(stored);
        for a in 0..stored {
            aggs.push(match self.rolling[a] {
                None => AggState::Total(self.aggregates.read_state(a, &mut rest)?),
                Some(_) => AggState::Ranged(None),
            });
        }
        let mut families = Vec::with_capacity(self.families.len());
        for family in &self.families {
            let n = u64::from_be_bytes(read_fixed(&mut rest)?);
            let mut panes = Vec::with_capacity(n as usize);
            for _ in 0..n {
                let values = (0..family.values.len())
                    .map(|_| Ok(i64::from_be_bytes(read_fixed(&mut rest)?)))
                    .collect::<Result<Box<[i64]>>>()?;
                let ranges = family
                    .members
                    .iter()
                    .map(|&m| self.rolling[m].as_ref().expect("rolling").range(&values))
                    .collect();
                panes.push(Pane {
                    values,
                    ranges,
                    state: self.aggregates.read_state(family.owner, &mut rest)?,
                });
            }
            if !panes.is_sorted_by(|x, y| x.values < y.values) {
                bail!("damaged group");
            }
            families.push(panes);
        }
        let mut members = BTreeMap::new();
        if self.over_changes {
            let n = u64::from_be_bytes(read_fixed(&mut rest)?);
            for _ in 0..n {
                let member = read_bytes(&mut rest)?;
                members.insert(Key::from(member), read_bytes(&mut rest)?);
            }
        }
        if !rest.is_empty() {
            bail!("damaged group");
        }
        Ok(Slot {
            aggs,
            panes: families,
            key,
            stored_key,
            dirty: false,
            used: self.batches,
            as_of,
            emitted,
            members,
            due: None,
            saved_due: None,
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

/// `schema` with every field nullable.
fn nullable(schema: &Schema) -> SchemaRef {
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>(),
    ))
}

/// Append a group's aggregates, as of trigger time `t`, to `columns`.
fn evaluate(
    aggregates: &Aggs,
    families: &[Family],
    slot: &mut Slot,
    t: i64,
    columns: &mut [Column],
    stale: &mut Vec<usize>,
) -> Result<()> {
    for (family, panes) in families.iter().zip(&mut slot.panes) {
        combine_family(aggregates, family, panes, &mut slot.aggs, t, stale)?;
    }
    for ((a, state), column) in slot.aggs.iter_mut().enumerate().zip(columns) {
        match state {
            AggState::Total(acc) => aggregates.append(a, acc, column)?,
            AggState::Ranged(current) => {
                aggregates.append(a, &mut current.as_mut().expect("combined above").combined, column)?
            }
        }
    }
    Ok(())
}

/// A group's stored bytes.
///
/// A group is stored as: the time it was evaluated as of (`i64`), the row last sent
/// (a flag byte, then, if there is a row, its length as `u32` and its bytes), each
/// aggregate's state (rolling aggregates keep theirs in their family's panes), then per
/// family its pane count (`u64`) and each pane's clock values (`i64`s) and state, and for
/// a group over changes its member count (`u64`) and each member's key and row (each a
/// `u32` length and bytes). Numbers are big-endian. A native aggregate's state is two
/// `u64`s; another aggregate's is DataFusion's state values, each as [`state::encode_one`]
/// writes it.
fn encode_slot(aggregates: &Aggs, families: &[Family], slot: &mut Slot, over_changes: bool) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&slot.as_of.to_be_bytes());
    match &slot.emitted {
        None => out.push(0),
        Some(row) => {
            out.push(1);
            write_bytes(&mut out, row);
        }
    }
    for (a, state) in slot.aggs.iter_mut().enumerate() {
        match state {
            AggState::Total(acc) => aggregates.write_state(a, acc, &mut out)?,
            AggState::Ranged(_) => {}
        }
    }
    for (family, panes) in families.iter().zip(&mut slot.panes) {
        out.extend_from_slice(&(panes.len() as u64).to_be_bytes());
        for pane in panes.iter_mut() {
            for v in pane.values.iter() {
                out.extend_from_slice(&v.to_be_bytes());
            }
            aggregates.write_state(family.owner, &mut pane.state, &mut out)?;
        }
    }
    // A group over changes: its members (key, row), after nothing else.
    if over_changes {
        out.extend_from_slice(&(slot.members.len() as u64).to_be_bytes());
        for (key, row) in &slot.members {
            write_bytes(&mut out, key);
            write_bytes(&mut out, row);
        }
    }
    Ok(out)
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn read_fixed<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (head, rest) = bytes.split_at_checked(N).ok_or_else(|| anyhow!("damaged group"))?;
    *bytes = rest;
    Ok(head.try_into().expect("N bytes"))
}

fn read_bytes(bytes: &mut &[u8]) -> Result<Vec<u8>> {
    let len = u32::from_be_bytes(read_fixed(bytes)?) as usize;
    let (head, rest) = bytes.split_at_checked(len).ok_or_else(|| anyhow!("damaged group"))?;
    *bytes = rest;
    Ok(head.to_vec())
}

/// A comparison's value side for each row of `batch`, in the clock's unit (days for a
/// DATE, milliseconds for a timestamp); `None` where it is NULL.
fn clock_values(value: &Arc<dyn PhysicalExpr>, in_days: bool, batch: &RecordBatch) -> Result<Vec<Option<i64>>> {
    let array = value.evaluate(batch)?.into_array(batch.num_rows())?;
    Ok(if in_days {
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

#[cfg(test)]
mod tests {
    //! Koral's own aggregates against DataFusion's accumulators, on random inputs.
    use super::*;
    use datafusion::arrow::array::{
        BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array, Int64Array, TimestampMillisecondArray,
        UInt32Array, UInt64Array,
    };
    use datafusion::arrow::datatypes::Field;
    use datafusion::datasource::MemTable;
    use datafusion::logical_expr::LogicalPlan;
    use datafusion::prelude::SessionContext;

    /// A small deterministic generator (xorshift).
    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }

        /// NULL about one time in five.
        fn some<T>(&mut self, value: T) -> Option<T> {
            (self.below(5) != 0).then_some(value)
        }

        fn i64(&mut self) -> i64 {
            match self.below(6) {
                0 => i64::MAX - self.below(3) as i64,
                1 => i64::MIN + self.below(3) as i64,
                _ => self.below(2001) as i64 - 1000,
            }
        }

        fn f64(&mut self) -> f64 {
            match self.below(12) {
                0 => f64::NAN,
                1 => -f64::NAN,
                2 => f64::INFINITY,
                3 => f64::NEG_INFINITY,
                4 => 0.0,
                5 => -0.0,
                6 => 1e300,
                _ => (self.next() as i64 as f64) / 1e9,
            }
        }
    }

    fn batch(random: &mut Random, rows: usize) -> RecordBatch {
        let mut column = |f: &mut dyn FnMut(&mut Random) -> ArrayRef| f(random);
        let columns: Vec<ArrayRef> = vec![
            column(&mut |r| {
                Arc::new(Int32Array::from_iter((0..rows).map(|_| {
                    let v = r.below(2001) as i32 - 1000;
                    r.some(v)
                })))
            }),
            column(&mut |r| {
                Arc::new(Int64Array::from_iter((0..rows).map(|_| {
                    let v = r.i64();
                    r.some(v)
                })))
            }),
            column(&mut |r| {
                Arc::new(UInt32Array::from_iter((0..rows).map(|_| {
                    let v = r.next() as u32;
                    r.some(v)
                })))
            }),
            column(&mut |r| {
                Arc::new(UInt64Array::from_iter((0..rows).map(|_| {
                    let v = r.next();
                    r.some(v)
                })))
            }),
            column(&mut |r| {
                Arc::new(Float64Array::from_iter((0..rows).map(|_| {
                    let v = r.f64();
                    r.some(v)
                })))
            }),
            column(&mut |r| {
                Arc::new(Float32Array::from_iter((0..rows).map(|_| {
                    let v = r.f64() as f32;
                    r.some(v)
                })))
            }),
            column(&mut |r| {
                Arc::new(Date32Array::from_iter((0..rows).map(|_| {
                    let v = r.below(40000) as i32 - 20000;
                    r.some(v)
                })))
            }),
            column(&mut |r| {
                Arc::new(TimestampMillisecondArray::from_iter((0..rows).map(|_| {
                    let v = r.next() as i64 / 4;
                    r.some(v)
                })))
            }),
            column(&mut |r| {
                Arc::new(BooleanArray::from_iter((0..rows).map(|_| {
                    let v = r.below(2) == 0;
                    r.some(v)
                })))
            }),
        ];
        let schema = Schema::new(
            [
                ("i", DataType::Int32),
                ("b", DataType::Int64),
                ("u", DataType::UInt32),
                ("w", DataType::UInt64),
                ("f", DataType::Float64),
                ("g", DataType::Float32),
                ("d", DataType::Date32),
                ("ts", DataType::Timestamp(TimeUnit::Millisecond, None)),
                ("m", DataType::Boolean),
            ]
            .map(|(n, t)| Field::new(n, t, true))
            .to_vec(),
        );
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    /// The aggregates of `SELECT ... FROM t GROUP BY i`, compiled as a GROUP BY compiles them.
    async fn compile(select: &[&str], sample: &RecordBatch) -> Aggs {
        let context = SessionContext::new();
        let table = MemTable::try_new(sample.schema(), vec![vec![sample.clone()]]).unwrap();
        context.register_table("t", Arc::new(table)).unwrap();
        let sql = format!("SELECT {} FROM t GROUP BY i", select.join(", "));
        let mut plan = context.sql(&sql).await.unwrap().into_optimized_plan().unwrap();
        let aggregate = loop {
            match plan {
                LogicalPlan::Aggregate(a) => break a,
                other => plan = other.inputs()[0].clone(),
            }
        };
        let aggregates =
            Aggregates::compile(&context.state(), &aggregate.aggr_expr, aggregate.input.schema(), false).unwrap();
        Aggs::new(aggregates).unwrap()
    }

    const NATIVE: &[&str] = &[
        "count(*)",
        "count(f)",
        "count(ts) FILTER (WHERE m)",
        "sum(i)",
        "sum(b)",
        "sum(u)",
        "sum(w)",
        "sum(f)",
        "sum(g)",
        "sum(b) FILTER (WHERE m)",
        "sum(f) FILTER (WHERE m)",
        "avg(i)",
        "avg(f)",
        "avg(b) FILTER (WHERE m)",
        "min(i)",
        "max(b)",
        "min(u)",
        "max(w)",
        "min(f)",
        "max(f)",
        "min(d)",
        "max(ts)",
        "min(f) FILTER (WHERE m)",
        "max(i) FILTER (WHERE m)",
    ];

    /// The current result, cast to the aggregate's output type as the GROUP BY's output is.
    fn result(aggs: &Aggs, a: usize, acc: &mut Acc) -> String {
        let mut column = aggs.column(a, 1);
        aggs.append(a, acc, &mut column).unwrap();
        let array = match column {
            Column::Native(mut c) => c.finish(),
            Column::Scalars(v) => ScalarValue::iter_to_array(v).unwrap(),
        };
        let output = aggs.inner.output_type(a);
        let value = ScalarValue::try_from_array(&cast(&array, &output).unwrap(), 0).unwrap();
        exact(&value, computed(a))
    }

    /// Whether aggregate `a` computes its value with arithmetic (`SUM`, `AVG`), rather
    /// than choosing one of its inputs (`MIN`, `MAX`).
    fn computed(a: usize) -> bool {
        NATIVE[a].starts_with("sum") || NATIVE[a].starts_with("avg")
    }

    /// A value as text, floats by their exact bits (-0.0 included). A NaN that arithmetic
    /// produced is any NaN: Rust, like IEEE 754, leaves its sign and payload unspecified
    /// (the compiler may swap the operands of an addition, and on x86 the result's sign
    /// follows the operand order), so neither engine has a fixed one. A NaN that `MIN`
    /// or `MAX` chose is an input, compared bit for bit.
    fn exact(value: &ScalarValue, computed: bool) -> String {
        match value {
            ScalarValue::Float64(Some(f)) if computed && f.is_nan() => "Float64 NaN".to_string(),
            ScalarValue::Float64(Some(f)) => format!("Float64 bits {:#x}", f.to_bits()),
            ScalarValue::Float32(Some(f)) => format!("Float32 bits {:#x}", f.to_bits()),
            other => format!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn native_aggregates_match_datafusion() {
        let mut random = Random(0x9e37_79b9_7f4a_7c15);
        let sample = batch(&mut random, 1);
        let mut aggs = compile(NATIVE, &sample).await;
        for (a, sql) in NATIVE.iter().enumerate() {
            assert!(aggs.natives[a].is_some(), "{sql} is not native");
        }
        for trial in 0..200 {
            let rows = 1 + random.below(300) as usize;
            let batch = batch(&mut random, rows);
            let native_inputs = aggs.inputs(&batch, None).unwrap();
            let df_inputs = aggs.inner.evaluate_inputs(&batch, None).unwrap();
            // Contiguous slices of random length, as a batch's groups are.
            let mut slices = Vec::new();
            let mut start = 0;
            while start < rows {
                let len = (1 + random.below(100) as usize).min(rows - start);
                slices.push((start, len));
                start += len;
            }
            for a in 0..aggs.len() {
                let context = format!("{} (trial {trial})", NATIVE[a]);
                let df = |acc: Box<dyn Accumulator>| Acc::Df(acc);
                // Two buckets, each updated slice by slice, sometimes stored and restored.
                let mut native = [aggs.create(a).unwrap(), aggs.create(a).unwrap()];
                let mut reference = [df(aggs.inner.create(a).unwrap()), df(aggs.inner.create(a).unwrap())];
                for &(offset, len) in &slices {
                    let b = random.below(2) as usize;
                    // Koral's native update and DataFusion's accumulator get the same
                    // calls: the native side applies the one-row rule itself, and
                    // update_in_order gives DataFusion's the same one.
                    aggs.update(a, &mut native[b], &native_inputs[a], offset, len).unwrap();
                    let Acc::Df(acc) = &mut reference[b] else {
                        unreachable!()
                    };
                    crate::window::update_in_order(&aggs.inner, a, acc, &df_inputs[a], offset, len).unwrap();
                    if random.below(4) == 0 {
                        let mut stored = Vec::new();
                        aggs.write_state(a, &mut native[b], &mut stored).unwrap();
                        let mut rest = stored.as_slice();
                        native[b] = aggs.read_state(a, &mut rest).unwrap();
                        assert!(rest.is_empty(), "{context}");
                        let Acc::Df(acc) = &mut reference[b] else {
                            unreachable!()
                        };
                        let state = aggs.inner.state_one(a, acc).unwrap();
                        reference[b] = df(aggs.inner.restore_one(a, &state).unwrap());
                    }
                    let mine = result(&aggs, a, &mut native[b]);
                    let Acc::Df(acc) = &mut reference[b] else {
                        unreachable!()
                    };
                    assert_eq!(mine, exact(&acc.evaluate().unwrap(), computed(a)), "{context}");
                }
                // The buckets combined, as a rolling range combines them.
                let mut combined = aggs.create(a).unwrap();
                let mut expected = aggs.inner.create(a).unwrap();
                for b in 0..2 {
                    aggs.merge(a, &mut combined, &mut native[b]).unwrap();
                    let Acc::Df(acc) = &mut reference[b] else {
                        unreachable!()
                    };
                    aggs.inner.merge_one(a, &mut expected, acc).unwrap();
                }
                assert_eq!(
                    result(&aggs, a, &mut combined),
                    exact(&expected.evaluate().unwrap(), computed(a)),
                    "{context} combined"
                );
            }
        }
    }

    #[tokio::test]
    async fn other_aggregates_stay_with_datafusion() {
        let sample = batch(&mut Random(7), 1);
        let others = [
            "count(DISTINCT b)",
            "sum(DISTINCT b)",
            "min(g)",
            "max(CAST(b AS DECIMAL(20, 2)))",
            "sum(CAST(b AS DECIMAL(20, 2)))",
            "min(CAST(b AS VARCHAR))",
            "first_value(b ORDER BY f)",
            "string_agg(CAST(b AS VARCHAR), ',')",
        ];
        let aggs = compile(&others, &sample).await;
        for (a, sql) in others.iter().enumerate() {
            assert!(aggs.natives[a].is_none(), "{sql} should stay with DataFusion");
        }
    }
}
