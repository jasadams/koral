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
//! comparison with the clock in the select list or HAVING flips. Each key's next such time
//! is stored with its group and in a timer table ([`crate::timers`]); when the watermark
//! passes it, the key is
//! re-evaluated as of its last change point (no wall clock, no synthetic input), and the
//! row is emitted only if it changed. Buckets no later trigger can count are dropped, and
//! a key left with nothing is dropped, unless it has lifetime aggregates.
//!
//! **Over changes.** A GROUP BY may also read another GROUP BY's result, which changes
//! as its keys do (`GroupAggregate::over_changes`). Each change names the upstream key,
//! the row it had in the result (its old image, if any) and the row it has now (its new
//! image, if any). A change takes its key's old image from that image's group and adds the
//! new one to its own, as totals where every aggregate can take a row away, and otherwise
//! by keeping each group's members and evaluating it again from them ([`over`]). A group
//! left with no members leaves the result.
//!
//! **Memory.** Groups are kept in memory while in use and in the state store otherwise. A
//! group not in memory is loaded on first use (all of a batch's misses in one read).
//! Changed groups are written back at each checkpoint. Unchanged groups beyond the cache's
//! size ([`CACHE_GROUPS`] by default) are dropped, least recently used first, and the size
//! bounds the changed ones too ([`crate::cache`]): the job checkpoints early at half of it,
//! and an instance takes no more input at all of it. A step runs in chunks of bounded size,
//! between which the job may checkpoint, so a step's groups are bounded by a chunk and the
//! cache. Of the keys waiting, memory holds only the earliest timers ([`crate::timers`]).

mod over;

use crate::cache::KeyedCache;
use crate::clock::{self, Term};
use crate::event_time;
use crate::keygroup::key_group_of_encoded;
use crate::native::{self, Native};
use crate::pipeline::Rows as InputRows;
use crate::state::{self, StateStore};
use crate::timers::{OwnedTimers, Timed, Timer, Timers};
use crate::window::{Aggregates, Inputs};
use anyhow::{Result, anyhow, bail, ensure};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array,
};
use datafusion::arrow::compute::{cast, take, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, Int64Type, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Accumulator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::sync::Arc;

/// The version of the stored group format, kept with the checkpoint: state in another
/// format is refused, not misread. 2: Koral's own state for the common aggregates. 3: the
/// native states, pane values and counts as fixed-width bytes (see [`encode_slot`]). 4: a
/// group holds when it is next due. 5: timers are stored by block of key groups.
pub const STATE_FORMAT: &str = "5";

/// The same for the groups of a GROUP BY over changes. 6: totals where every aggregate
/// takes rows away, and a member count.
pub const OVER_CHANGES_STATE_FORMAT: &str = "6";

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

/// A key [`GroupAggregate::dues`] returned, and the
/// time it is due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Due {
    pub key: Key,
    pub time: i64,
}

struct Slot {
    aggs: Vec<AggState>,
    /// Per family of rolling aggregates, its panes, ordered by their values.
    panes: Vec<Vec<Pane>>,
    /// The key in Arrow's row format.
    key: Key,
    /// The key as stored in the state store.
    stored_key: Key,
    /// The trigger time the key was last evaluated as of.
    as_of: i64,
    /// The row last in its result (in Arrow's row format), or `None` while it is not in
    /// the result. Stored in the state store for the job's own steps: a GROUP BY over
    /// changes takes a key's old row away from its group, and a join builds each side's
    /// current row from it.
    last: Option<Vec<u8>>,
    /// Whether this run has sent a result for it, or (for a MERGE source) compared one
    /// with the stored result, known only in memory. False when the group is created or
    /// read from the store; after [`Self::settle`] it is true and [`Self::last`] holds
    /// the result settled.
    sent: bool,
    /// Whether this run has sent the combined row of a join this group is the first side
    /// of for the key, known only in memory: false when the group is created or read from
    /// the store.
    joined: bool,
    /// What it holds, in a GROUP BY over changes (which has no `aggs` or `panes`).
    over: Option<over::Grouping>,
    /// Its next change point, if one is scheduled: the due time of its timer (stored with
    /// the group, so it is known when the group is loaded).
    due: Option<i64>,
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
        if let Some(group) = &self.over {
            return group.count == 0;
        }
        self.aggs.iter().all(|a| matches!(a, AggState::Ranged(_))) && self.panes.iter().all(Vec::is_empty)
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

/// The rows [`GroupAggregate::settle`] decided to send to the sink, and, when another
/// GROUP BY over changes or a join's side reads them ([`GroupAggregate::feed_changes`]),
/// the result changes recorded.
pub struct Settled {
    /// The rows to write to the sink (indexes into the rows settled) and whether each is
    /// a delete: the key's first result in this run, or a result other than the one this
    /// run last sent for it.
    pub indexes: UInt32Array,
    pub deletes: BooleanArray,
    /// For each recorded change, its index among the rows settled and whether it is a
    /// delete.
    change_indexes: UInt32Array,
    change_deletes: BooleanArray,
    /// For each recorded change, its key (in Arrow's row format) and the row it had in the
    /// result before (`None` if it was not in it, in the output row format).
    keys: Vec<Key>,
    old: Vec<Option<Vec<u8>>>,
    /// For each recorded change, the row now in the result (`None` for a delete), in the
    /// same format as `old`.
    new: Vec<Option<Vec<u8>>>,
}

/// What a GROUP BY's result did to a key over several [`Settled`] writes: the row it
/// held before the first (`None` if it was not in the result) and the row it holds
/// after the last. A join reads these; the rows are in the format of the GROUP BY's
/// output rows ([`GroupAggregate::decode_output`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyChange {
    pub old: Option<Vec<u8>>,
    pub new: Option<Vec<u8>>,
}

impl Settled {
    /// Whether any result change was recorded for a GROUP BY over changes or a join.
    pub fn has_changes(&self) -> bool {
        !self.keys.is_empty()
    }

    /// Add these changes to `changed`, by key (row format). A key written more than once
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
    /// `len` of the changes, from `offset`.
    pub(crate) fn slice(&self, offset: usize, len: usize) -> Updates {
        Updates {
            keys: self.keys[offset..offset + len].to_vec(),
            new: self.new.slice(offset, len),
            deleted: self.deleted.slice(offset, len),
            old: self.old.slice(offset, len),
            had_old: self.had_old.slice(offset, len),
            times: self.times.slice(offset, len),
        }
    }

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
///
/// A key that is computed, not a column of the rows, is worked out here once, with the
/// event time, and goes with the rows ([`InputRows::keys`]): the receiving GROUP BY uses that
/// value. `random()` and `uuid()` would give it another, and so a row to a group this
/// instance does not own. A window stage's rows are routed the same way.
#[derive(Clone)]
pub struct Router {
    keys: Vec<std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
    key_types: Vec<DataType>,
    /// Which of the receiving GROUP BY's keys each of `keys` is.
    positions: Vec<usize>,
}

impl Router {
    /// A key router from the key expressions, the key's column types and, for each, which
    /// of the receiving GROUP BY's keys it is.
    pub(crate) fn new(
        keys: Vec<std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
        key_types: Vec<DataType>,
        positions: Vec<usize>,
    ) -> Router {
        Router {
            keys,
            key_types,
            positions,
        }
    }

    /// The key columns of `rows`, in key order and the keys' types, and the rows with
    /// those of computed keys.
    pub(crate) fn route(&self, mut rows: InputRows) -> Result<(Vec<ArrayRef>, InputRows)> {
        let eval = match &rows.times {
            Some(times) => event_time::batch_with(&rows.batch, times)?,
            None => rows.batch.clone(),
        };
        let columns = self.columns_of(&eval)?;
        let computed: Vec<(Field, ArrayRef)> = self
            .keys
            .iter()
            .zip(&self.positions)
            .zip(&columns)
            .filter(|((key, _), _)| crate::window::column_index(key).is_none())
            .map(|((_, at), column)| {
                let field = Field::new(at.to_string(), column.data_type().clone(), true);
                (field, column.clone())
            })
            .collect();
        rows.keys = if computed.is_empty() {
            None
        } else {
            let (fields, values): (Vec<_>, Vec<_>) = computed.into_iter().unzip();
            Some(RecordBatch::try_new(std::sync::Arc::new(Schema::new(fields)), values)?)
        };
        Ok((columns, rows))
    }

    /// [`Self::columns_of`] worked out only for the rows `of` selects; NULL for the rest.
    fn columns_where(&self, batch: &RecordBatch, of: &BooleanArray) -> Result<Vec<ArrayRef>> {
        self.keys
            .iter()
            .zip(&self.key_types)
            .map(|(key, ty)| {
                // Reading a column cannot fail, and a selection would copy the batch.
                let value = match crate::window::column_index(key) {
                    Some(_) => key.evaluate(batch)?,
                    None => key.evaluate_selection(batch, of)?,
                };
                Ok(cast(&value.into_array(batch.num_rows())?, ty)?)
            })
            .collect()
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
    /// owner's changes and how many changes were halved.
    pub fn split_updates(&self, updates: Updates, owners: usize) -> Result<(Vec<Updates>, usize)> {
        // Only the rows a change has: the new row of one that removes its key is the one a
        // condition refused, and the old row of a new key is nothing.
        let present = datafusion::arrow::compute::not(&updates.deleted)?;
        let new_columns = self.columns_where(&updates.new, &present)?;
        let old_columns = self.columns_where(&updates.old, &updates.had_old)?;
        let new_groups = self.groups_of_keys(&new_columns)?;
        let old_groups = self.groups_of_keys(&old_columns)?;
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
        Ok((out, halves))
    }
}

/// The key columns of the rows entering a keyed operator: those the rows carry, being
/// what its instance was chosen by ([`Router`]), and the others evaluated here. A volatile
/// key `chosen_by` names, one the instance was chosen by, must come with the rows: worked
/// out again it would be another value, and `without` is the error then.
pub(crate) fn carried_keys(
    keys: &[Arc<dyn PhysicalExpr>],
    eval: &RecordBatch,
    routed: Option<&RecordBatch>,
    chosen_by: impl Fn(usize) -> bool,
    without: &str,
) -> Result<Vec<ArrayRef>> {
    keys.iter()
        .enumerate()
        .map(|(i, key)| {
            if let Some(column) = routed.and_then(|r| r.column_by_name(&i.to_string())) {
                return Ok(column.clone());
            }
            if chosen_by(i) && is_volatile(key) {
                bail!("a row reached {without}; it needs a new state directory");
            }
            Ok(key.evaluate(eval)?.into_array(eval.num_rows())?)
        })
        .collect()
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
    cache: KeyedCache<Key, Slot>,
    /// The scheduled changes, in fjall: one timer per key with a change to come (made when
    /// first needed, for the table the groups are stored in).
    timers: OwnedTimers,
    /// The key's columns its stage is routed by, when not all of them in order.
    routing: Option<Vec<usize>>,
    /// Its stage runs at several instances, which rows are sent to by key.
    shared: bool,
    /// For a GROUP BY over changes: its keys that call `random()` or `uuid()`, which the GROUP BY below
    /// works out and keeps in its row ([`Self::drawn`]).
    drawn: Vec<Arc<dyn PhysicalExpr>>,
    /// The groups of the last rows returned, in order, until they are settled.
    pending: Vec<u32>,
    /// Converts the GROUP BY's output rows to and from their row format.
    output: Option<RowConverter>,
    /// The watermark last seen: no later trigger falls before it.
    watermark: i64,
    /// How it keeps its groups when it reads another GROUP BY's changes.
    over: Option<over::Over>,
    /// Another GROUP BY (over its changes) or a join's side reads its result: [`Self::settle`]
    /// keeps each key's old and new row for the first result worked out in a run and for
    /// every real change.
    feeds: bool,
    /// A MERGE of this result reads it: [`Self::settle`] writes only real changes
    /// (`last != now`), not a key's first result in a run that equals its stored last.
    real_changes_only: bool,
}

impl Timed for GroupAggregate {
    fn timers(&mut self, table: &str) -> &mut Timers {
        self.timers.of(table)
    }

    fn due_by(&mut self, watermark: i64) -> i64 {
        self.watermark = self.watermark.max(watermark);
        watermark
    }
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

    /// A GROUP BY over another GROUP BY's changes ([`over`]). It stores no accumulator's
    /// state, so an aggregate's may be of any type.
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
        let over = match over_changes {
            true => Some(over::Over::new(&aggregates)?),
            false => None,
        };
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
            cache: KeyedCache::new(capacity),
            timers: OwnedTimers::default(),
            routing: None,
            shared: false,
            drawn: Vec::new(),
            pending: Vec::new(),
            output: None,
            watermark: i64::MIN,
            over,
            feeds: false,
            real_changes_only: false,
        })
    }

    /// Another GROUP BY over changes or a join's side reads this one's result:
    /// [`Self::settle`] records each key's first result in a run (with its old and new row
    /// equal when it did not change, so a GROUP BY over changes counts it net zero) and
    /// every real change, with its old and new row.
    pub fn feed_changes(&mut self) {
        self.feeds = true;
    }

    /// A MERGE of this result reads it: only real changes are rows the MERGE gets.
    pub fn real_changes_only(&mut self) {
        self.real_changes_only = true;
    }

    pub fn reads_changes(&self) -> bool {
        self.over.is_some()
    }

    /// The types of the keys, in order.
    pub fn key_types(&self) -> &[DataType] {
        &self.key_types
    }

    /// Say what the rows this GROUP BY produces look like (its output after the operators
    /// that follow it), before the first is settled. A join reads the last rows in the
    /// sides' results ([`Self::last_rows`]), which after a restart exist before any new
    /// row is worked out.
    pub fn expect_output(&mut self, schema: &Schema) -> Result<()> {
        let fields = schema.fields().iter().map(|f| SortField::new(f.data_type().clone()));
        self.output = Some(RowConverter::new(fields.collect())?);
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

    /// Say which expressions over the rows of the GROUP BY below that one works out for
    /// this one: it appends their values to each row it produces, and keeps them in its
    /// last result row, so the row a change replaces is counted out of the group it was
    /// counted into. A value is drawn again when the GROUP BY below
    /// evaluates the row again, as for the same call in a view between the two.
    pub(crate) fn set_drawn(&mut self, drawn: Vec<Arc<dyn PhysicalExpr>>) {
        self.drawn = drawn;
    }

    /// See [`Self::set_drawn`].
    pub(crate) fn drawn(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.drawn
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
        Router::new(
            self.keys.clone(),
            self.key_types.clone(),
            (0..self.keys.len()).collect(),
        )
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

    /// The row last in each key's result (`key_columns`, of the key types), or `None`
    /// where the key is not in the result, reading a group that is not in memory from the
    /// store.
    pub fn last_rows(
        &mut self,
        key_columns: &[ArrayRef],
        store: &StateStore,
        table: &str,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let rows = self.converter.convert_columns(key_columns)?;
        let keys: Vec<&[u8]> = (0..rows.num_rows()).map(|r| rows.row(r).data()).collect();
        let ids = self.resolve(&keys, key_columns, store, table)?;
        Ok(ids
            .into_iter()
            .map(|id| {
                self.cache.used(id);
                self.cache.get(id).last.clone()
            })
            .collect())
    }

    /// For each key in `keys` (its key row format), whether this run has sent a combined
    /// row for it through a join this group is the first side of.
    pub fn join_sent(&mut self, keys: &[Vec<u8>], store: &StateStore, table: &str) -> Result<Vec<bool>> {
        let rows: Vec<Key> = keys.iter().map(|k| Key::from(k.as_slice())).collect();
        let key_columns = self.decode_keys(&rows)?;
        let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        let ids = self.resolve(&refs, &key_columns, store, table)?;
        Ok(ids
            .into_iter()
            .map(|id| {
                self.cache.used(id);
                self.cache.get(id).joined
            })
            .collect())
    }

    /// Record that this run has sent a combined row for each key in `keys` (its key row
    /// format) through a join this group is the first side of.
    pub fn set_join_sent(&mut self, keys: &[Vec<u8>], store: &StateStore, table: &str) -> Result<()> {
        let rows: Vec<Key> = keys.iter().map(|k| Key::from(k.as_slice())).collect();
        let key_columns = self.decode_keys(&rows)?;
        let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        let ids = self.resolve(&refs, &key_columns, store, table)?;
        for id in ids {
            self.cache.used(id);
            self.cache.get_mut(id).joined = true;
        }
        Ok(())
    }

    /// Rows last in the result as columns, with NULLs where there is none.
    pub fn decode_output(&self, rows: &[Option<Vec<u8>>]) -> Result<Vec<ArrayRef>> {
        let converter = self
            .output
            .as_ref()
            .ok_or_else(|| anyhow!("the result rows are read before their format is known"))?;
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

    fn new_slot(&self, key: Key, stored_key: Key) -> Result<Slot> {
        // A group over changes holds its own.
        let aggregates = if self.over.is_some() { 0 } else { self.aggregates.len() };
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
            as_of: i64::MIN,
            last: None,
            sent: false,
            joined: false,
            over: self.over.as_ref().map(over::Over::group),
            due: None,
        })
    }

    /// The number of each group `rows` (row format) names, loading those not in memory
    /// in one read; `columns` holds the same keys as columns, to store new groups by.
    fn resolve(&mut self, rows: &[&[u8]], columns: &[ArrayRef], store: &StateStore, table: &str) -> Result<Vec<u32>> {
        let mut ids = Vec::with_capacity(rows.len());
        let mut missing = Vec::new();
        for (i, row) in rows.iter().enumerate() {
            match self.cache.id_of(*row) {
                Some(id) => ids.push(id),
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
            let slot = match bytes {
                Some(bytes) => self.decode_slot(&bytes, key.clone(), stored_key)?,
                None => self.new_slot(key.clone(), stored_key)?,
            };
            ids[i] = self.cache.insert(key, slot);
        }
        Ok(ids)
    }

    /// The key columns of the rows entering: those the rows carry, being what this
    /// instance was chosen by, and the others evaluated here.
    fn row_keys(&self, eval: &RecordBatch, routed: Option<&RecordBatch>) -> Result<Vec<ArrayRef>> {
        let routes = |i| self.shared && self.routing.as_ref().is_none_or(|order| order.contains(&i));
        carried_keys(
            &self.keys,
            eval,
            routed,
            routes,
            "a GROUP BY without the random() or uuid() key value its instance was chosen by (input queued by an earlier version of Koral)",
        )
    }

    /// Mark group `id` as changed since the last checkpoint.
    fn touch(&mut self, id: u32) {
        self.cache.touch(id);
    }

    /// Add a batch and return its results. A result is worked out after each unit of the
    /// batch: with `each_row`, each row, as though the rows had come one at a time;
    /// otherwise each group's rows together (mini-batch mode). The rows returned are one
    /// per unit, evaluated as of the unit's trigger. `eval` is the batch as expressions see it (with event times appended when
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
        routed: Option<&RecordBatch>,
        store: &mut StateStore,
        table: &str,
        each_row: bool,
    ) -> Result<Evaluated> {
        let n = batch.num_rows();
        self.cache.begin_batch();
        self.watermark = self.watermark.max(watermark);
        let keys = self.row_keys(eval, routed)?;
        let rows = self.converter.convert_columns(&keys)?;

        // The batch's groups in order of first appearance, and its rows grouped by group,
        // in arrival order within each.
        let grouped = crate::window::group_rows(&rows, 0..n);
        let first: Vec<u32> = grouped.firsts.iter().map(|&r| r as u32).collect();

        // Each group's number, loading the groups not in memory.
        let firsts = UInt32Array::from(first.clone());
        let key_columns = keys
            .iter()
            .map(|k| Ok(take(k, &firsts, None)?))
            .collect::<Result<Vec<_>>>()?;
        let group_rows: Vec<&[u8]> = first.iter().map(|&r| rows.row(r as usize).data()).collect();
        let group_ids = self.resolve(&group_rows, &key_columns, store, table)?;

        // The units: unit `u`'s rows are `order[offsets[u]..offsets[u + 1]]`, `unit_of`
        // names each row's unit, `ids` each unit's group.
        let (offsets, order, unit_of, ids, key_columns) = if each_row {
            let ids: Vec<u32> = grouped.group_of.iter().map(|&g| group_ids[g as usize]).collect();
            let each: Vec<u32> = (0..n as u32).collect();
            ((0..=n).collect::<Vec<_>>(), each.clone(), each, ids, keys)
        } else {
            (grouped.offsets, grouped.order, grouped.group_of, group_ids, key_columns)
        };
        let units = ids.len();
        let order = UInt32Array::from(order);
        let inputs = self.aggregates.inputs(batch, times)?;

        // Each unit's trigger: its last row's event time, or the watermark before that
        // row if the row is behind it (owner decision: late events evaluate as of the
        // watermark).
        let trigger: Vec<i64> = (0..units)
            .map(|u| {
                let last = order.value(offsets[u + 1] - 1) as usize;
                match (times, watermarks) {
                    (Some(t), Some(w)) => t.value(last).max(w.value(last)),
                    (Some(t), None) => t.value(last),
                    _ => 0,
                }
            })
            .collect();

        // Lifetime aggregates take each unit's rows in one call.
        let lifetime = inputs
            .iter()
            .enumerate()
            .filter(|(a, _)| self.rolling[*a].is_none())
            .map(|(a, input)| Ok((a, Aggregates::take_input(input, &order)?)))
            .collect::<Result<Vec<_>>>()?;
        // Rolling aggregates: each unit's rows grouped again by the clock values their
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
        let mut prepared = Vec::with_capacity(sets.len());
        for (read, fs) in sets {
            let values: Vec<&Vec<Option<i64>>> = read.iter().map(|&i| &clocks[i]).collect();
            // Rows whose values are all known, by unit (already in that order), then by
            // values: each unit's few rows sorted on their own.
            let known = |r: &u32| values.iter().all(|v| v[*r as usize].is_some());
            let mut sorted: Vec<u32> = Vec::with_capacity(n);
            for u in 0..units {
                let start = sorted.len();
                sorted.extend(order.values()[offsets[u]..offsets[u + 1]].iter().copied().filter(known));
                sorted[start..].sort_unstable_by(|&x, &y| {
                    let vx = values.iter().map(|v| v[x as usize].expect("known"));
                    let vy = values.iter().map(|v| v[y as usize].expect("known"));
                    vx.cmp(vy).then(x.cmp(&y))
                });
            }
            let same = |x: u32, y: u32| {
                unit_of[x as usize] == unit_of[y as usize] && values.iter().all(|v| v[x as usize] == v[y as usize])
            };
            // The runs of rows sharing a unit and values, in unit order: (unit, start, length).
            let mut runs = Vec::new();
            let mut start = 0;
            while start < sorted.len() {
                let r = sorted[start];
                let end = start + sorted[start..].iter().take_while(|&&x| same(x, r)).count();
                runs.push((unit_of[r as usize] as usize, start, end - start));
                start = end;
            }
            let indices = UInt32Array::from(sorted);
            let taken = fs
                .iter()
                .map(|&f| Aggregates::take_input(&inputs[self.families[f].owner], &indices))
                .collect::<Result<Vec<_>>>()?;
            prepared.push((fs, values, indices, taken, runs));
        }

        // Unit by unit: add its rows, then evaluate its group as of its trigger (in one
        // pass: its next bucket change, then the buckets no later trigger counts dropped).
        let mut results: Vec<Column> = (0..self.aggregates.len())
            .map(|a| self.aggregates.column(a, units))
            .collect();
        let mut next_change = Vec::with_capacity(units);
        let mut stale = Vec::new();
        let mut at: Vec<i64> = Vec::new();
        let mut next_run = vec![0; prepared.len()];
        for (u, &id) in ids.iter().enumerate() {
            let slot = self.cache.get_mut(id);
            for (a, input) in &lifetime {
                let AggState::Total(acc) = &mut slot.aggs[*a] else {
                    unreachable!()
                };
                self.aggregates
                    .update(*a, acc, input, offsets[u], offsets[u + 1] - offsets[u])?;
            }
            // Run by run, every family of the group at once.
            for ((fs, values, indices, taken, runs), next) in prepared.iter().zip(&mut next_run) {
                let of_unit = runs[*next..].iter().take_while(|run| run.0 == u).count();
                let unit_runs = &runs[*next..*next + of_unit];
                *next += of_unit;
                for &(_, offset, len) in unit_runs {
                    let r = indices.value(offset) as usize;
                    at.clear();
                    at.extend(values.iter().map(|v| v[r].expect("known")));
                    let trigger = trigger[u];
                    let slot = self.cache.get_mut(id);
                    for (&f, input) in fs.iter().zip(taken) {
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
            let slot = self.cache.get_mut(id);
            evaluate(
                &self.aggregates,
                &self.families,
                slot,
                trigger[u],
                &mut results,
                &mut stale,
            )?;
            next_change.push(slot.next_bucket_change());
            slot.prune(watermark);
        }
        let out = self.output(key_columns, results)?;
        let watched = self.watch_changes(&out)?;
        self.schedule(&ids, &next_change, &watched, &trigger, store, table)?;
        self.pending = ids;
        Ok(Evaluated {
            batch: out,
            times: Int64Array::from(trigger),
            present: None,
        })
    }

    /// The keys of due `timers` as [`Due`], in their order. They stay scheduled until
    /// [`Self::maintain`] evaluates them.
    pub(crate) fn dues(&self, timers: Vec<Timer>) -> Result<Vec<Due>> {
        if timers.is_empty() {
            return Ok(Vec::new());
        }
        // The keys' values by column, each moved into its column's array.
        let mut values: Vec<Vec<ScalarValue>> = self
            .key_types
            .iter()
            .map(|_| Vec::with_capacity(timers.len()))
            .collect();
        for timer in &timers {
            for (column, value) in values.iter_mut().zip(state::decode(&timer.key, &self.key_types)?) {
                column.push(value);
            }
        }
        let columns = values
            .into_iter()
            .zip(&self.key_types)
            .map(|(values, key_type)| Ok(cast(&ScalarValue::iter_to_array(values)?, key_type)?))
            .collect::<Result<Vec<_>>>()?;
        let rows = self.converter.convert_columns(&columns)?;
        Ok(timers
            .into_iter()
            .enumerate()
            .map(|(i, timer)| Due {
                key: rows.row(i).data().into(),
                time: timer.due,
            })
            .collect())
    }

    /// Re-evaluate the keys whose timers came due ([`Self::dues`]), each as of its last change point,
    /// and return their rows: one per key, in the order `due` gave them.
    pub fn maintain(
        &mut self,
        due: &[Due],
        watermark: i64,
        store: &mut StateStore,
        table: &str,
    ) -> Result<Option<Evaluated>> {
        self.watermark = self.watermark.max(watermark);
        if due.is_empty() {
            return Ok(None);
        }
        self.cache.begin_batch();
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
        // Evaluate each as of its last change point by `watermark`.
        let mut values: Vec<Column> = (0..self.aggregates.len())
            .map(|a| self.aggregates.column(a, due.len()))
            .collect();
        let mut at = Vec::with_capacity(due.len());
        let mut next_change = Vec::with_capacity(due.len());
        let mut stale = Vec::new();
        for &id in &ids {
            let slot = self.cache.get_mut(id);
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
        self.schedule(&ids, &next_change, &watched, &at, store, table)?;
        for &id in &ids {
            if let Some(time) = self.cache.get(id).due {
                ensure!(
                    time > watermark,
                    "a key evaluated at {watermark} is still due at {time}"
                );
            }
        }
        self.pending = ids;
        Ok(Some(Evaluated {
            batch: out,
            times: Int64Array::from(at),
            present: None,
        }))
    }

    /// Record, for each group just evaluated as of `at`, that time and its next change
    /// point: the next bucket change (`next_change`) or flip of a comparison (`watched`).
    fn schedule(
        &mut self,
        ids: &[u32],
        next_change: &[Option<i64>],
        watched: &[Vec<Option<[i64; 2]>>],
        at: &[i64],
        store: &mut StateStore,
        table: &str,
    ) -> Result<()> {
        for (row, &id) in ids.iter().enumerate() {
            let t = at[row];
            self.touch(id);
            let slot = self.cache.get_mut(id);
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
            let old = std::mem::replace(&mut slot.due, next);
            let stored = slot.stored_key.clone();
            let group = self.routing_group(&stored)?;
            self.timers(table).reschedule(store, group, &stored, old, next);
        }
        Ok(())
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

    /// Build the output batch: keys, then aggregates.
    fn output(&self, key_columns: Vec<ArrayRef>, values: Vec<Column>) -> Result<RecordBatch> {
        self.assemble(key_columns, self.finish(values)?)
    }

    /// The aggregates' columns, built.
    fn finish(&self, values: Vec<Column>) -> Result<Vec<ArrayRef>> {
        let mut columns = Vec::with_capacity(values.len());
        for (a, column) in values.into_iter().enumerate() {
            columns.push(match column {
                Column::Native(mut c) => c.finish(),
                Column::Scalars(v) if v.is_empty() => {
                    datafusion::arrow::array::new_empty_array(self.schema.field(self.keys.len() + a).data_type())
                }
                Column::Scalars(v) => ScalarValue::iter_to_array(v)?,
            });
        }
        Ok(columns)
    }

    /// The output batch of these key and aggregate columns, cast to the output's types.
    fn assemble(&self, key_columns: Vec<ArrayRef>, values: Vec<ArrayRef>) -> Result<RecordBatch> {
        let rows = key_columns.first().map_or(0, |c| c.len());
        let mut columns = key_columns;
        columns.extend(values);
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
    /// them its output rows `out`, with `present` false where HAVING left the key out.
    ///
    /// Every run starts by assuming it has sent nothing: the first time a key's result is
    /// worked out in a run, its row is sent, or a delete if it is not in the result. Later
    /// in the same run a result equal to the one this run last sent for the key is
    /// skipped. What was sent is kept only in memory (`sent`); nothing stored says so.
    /// The row last in the result is kept in the state store for the job's own steps. A
    /// MERGE of this result gets only real changes (`last != now`), not the first-in-run
    /// rule: repeating an unchanged row would apply it twice to Koral's own table.
    pub fn settle(&mut self, out: &RecordBatch, present: Option<&BooleanArray>) -> Result<Settled> {
        let converter = match &self.output {
            Some(c) => c,
            None => {
                let fields = out
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| SortField::new(f.data_type().clone()))
                    .collect();
                self.output.insert(RowConverter::new(fields)?)
            }
        };
        let feeds = self.feeds;
        let real_changes_only = self.real_changes_only;
        let encoded = converter.convert_columns(out.columns())?;
        let columns = out.num_columns();
        let mut indexes = Vec::new();
        let mut deletes = Vec::new();
        let mut change_indexes = Vec::new();
        let mut change_deletes = Vec::new();
        let mut keys = Vec::new();
        let mut old = Vec::new();
        let mut new = Vec::new();
        for (i, id) in std::mem::take(&mut self.pending).into_iter().enumerate() {
            let slot = self.cache.get_mut(id);
            let row = row_bytes(&encoded, columns, i);
            let now_present = present.is_none_or(|p| p.is_valid(i) && p.value(i));
            let now = now_present.then(|| row.to_vec());
            let changed = slot.last != now;
            let first = !slot.sent;
            let send = if real_changes_only { changed } else { first || changed };
            if send {
                indexes.push(i as u32);
                deletes.push(!now_present);
            }
            let report = feeds && (first || changed);
            if report {
                keys.push(slot.key.clone());
                old.push(slot.last.clone());
                new.push(now.clone());
                change_indexes.push(i as u32);
                change_deletes.push(!now_present);
            }
            slot.sent = true;
            slot.last = now;
            self.touch(id);
        }
        Ok(Settled {
            indexes: UInt32Array::from(indexes),
            deletes: BooleanArray::from(deletes),
            change_indexes: UInt32Array::from(change_indexes),
            change_deletes: BooleanArray::from(change_deletes),
            keys,
            old,
            new,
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
            new: take_record_batch(sent, &settled.change_indexes)?,
            deleted: settled.change_deletes,
            old,
            had_old: BooleanArray::from_iter(settled.old.iter().map(|row| Some(row.is_some()))),
            times: take(times, &settled.change_indexes, None)?
                .as_primitive::<Int64Type>()
                .clone(),
        })
    }

    /// The key group a key's timers are stored under: the group of the key its stage is
    /// routed by, which is this GROUP BY's own key unless [`Self::set_routing`] says the
    /// routing key is part of it.
    fn routing_group(&self, stored: &[u8]) -> Result<usize> {
        match &self.routing {
            None => Ok(key_group_of_encoded(stored)),
            Some(order) => {
                let values = state::decode(stored, &self.key_types)?;
                let ordered: Vec<ScalarValue> = order.iter().map(|&i| values[i].clone()).collect();
                crate::keygroup::key_group(&ordered)
            }
        }
    }

    /// Say which of the key's columns, in order, its stage is routed by when that is not
    /// the key itself (a side of a join). Set before any change is scheduled.
    pub fn set_routing(&mut self, order: Vec<usize>) {
        self.routing = Some(order);
    }

    /// See [`OwnedTimers::set_key_groups`].
    pub fn set_key_groups(&mut self, groups: RangeInclusive<usize>) {
        self.shared = crate::keygroup::owns_part(&groups);
        self.timers.set_key_groups(groups);
    }

    /// Read where the scheduled changes are: only the earliest timers of the owned key
    /// groups, into the bounded timer buffer.
    pub fn restore(&mut self, store: &StateStore, table: &str) -> Result<()> {
        self.timers.restore(store, table)?;
        Ok(())
    }

    /// Write the groups changed since the last checkpoint into `store` (each with its
    /// scheduled change, whose timer was written when it was scheduled), then trim the
    /// groups kept in memory to the cache's size.
    pub fn checkpoint(&mut self, store: &mut StateStore, table: &str) -> Result<()> {
        // A key parked for a step is due at the earliest timer; pruning past that would
        // drop a pane its evaluation needs (and the trigger time it stores). Prune only
        // where no parked key can still count.
        // A lower bound on the earliest is enough: it prunes no more than the exact time would.
        let timers = self.timers(table);
        let pending = timers.next().map(|time| time.saturating_sub(1)).unwrap_or(i64::MAX);
        let prune_at = self.watermark.min(pending);
        for id in self.cache.take_dirty() {
            let slot = self.cache.get_mut(id);
            slot.prune_all(prune_at);
            if slot.empty() && slot.last.is_none() && slot.due.is_none() {
                // Nothing left to count: the key is forgotten. Should it come back, it
                // starts again from nothing, as its result would be.
                store.put(table, slot.stored_key.to_vec(), None);
                self.cache.remove(id);
                continue;
            }
            let bytes = encode_slot(&self.aggregates, &self.families, slot, self.over.as_ref())?;
            store.put(table, slot.stored_key.to_vec(), Some(bytes));
        }
        // Every group is saved at this point.
        // Saved entries beyond the capacity leave.
        self.cache.begin_batch();
        Ok(())
    }

    fn decode_slot(&self, bytes: &[u8], key: Key, stored_key: Key) -> Result<Slot> {
        let mut rest = bytes;
        let as_of = i64::from_be_bytes(read_fixed(&mut rest)?);
        let due = match read_fixed::<1>(&mut rest)?[0] {
            0 => None,
            1 => Some(i64::from_be_bytes(read_fixed(&mut rest)?)),
            _ => bail!("damaged group"),
        };
        let last = match read_fixed::<1>(&mut rest)?[0] {
            0 => None,
            1 => Some(read_bytes(&mut rest)?),
            _ => bail!("damaged group"),
        };
        // A group over changes stores its own, after this.
        let stored = if self.over.is_some() { 0 } else { self.aggregates.len() };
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
        let over = self.over.as_ref().map(|over| over.read(&mut rest)).transpose()?;
        if !rest.is_empty() {
            bail!("damaged group");
        }
        Ok(Slot {
            aggs,
            panes: families,
            key,
            stored_key,
            as_of,
            last,
            sent: false,
            joined: false,
            over,
            due,
        })
    }

    pub fn set_capacity(&mut self, groups: usize) {
        self.cache.set_capacity(groups);
    }

    /// Changed groups are at half the cache or more: a checkpoint is due.
    pub fn over_capacity(&self) -> bool {
        self.cache.over_capacity()
    }

    /// Changed entries are at the capacity: no more input until a checkpoint.
    pub fn full(&self) -> bool {
        self.cache.full()
    }

    /// Groups currently in memory.
    pub fn in_memory(&self) -> usize {
        self.cache.len()
    }

    /// The timers held in memory; exists only in tests.
    #[cfg(test)]
    pub(crate) fn timers_buffered(&self) -> usize {
        self.timers.made().map_or(0, Timers::buffered)
    }
}

/// Row `r` of `rows`, converted from a batch of `columns` columns. A batch may have none:
/// a GROUP BY over changes on a constant, counting, reads nothing of the rows below it. The
/// row format then holds no rows, and each is empty.
fn row_bytes(rows: &Rows, columns: usize, r: usize) -> &[u8] {
    if columns == 0 { &[] } else { rows.row(r).data() }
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
/// A group is stored as: the time it was evaluated as of (`i64`), when it is next due (a
/// flag byte, then, if it is, the time as `i64`), the row last in its result
/// (a flag byte, then, if there is a row, its length as `u32` and its bytes), each
/// aggregate's state (rolling aggregates keep theirs in their family's panes), then per
/// family its pane count (`u64`) and each pane's clock values (`i64`s) and state, and for a
/// group over changes what [`over::Over::write`] writes. Numbers are big-endian. A native aggregate's state is two
/// `u64`s; another aggregate's is DataFusion's state values, each as [`state::encode_one`]
/// writes it.
fn encode_slot(aggregates: &Aggs, families: &[Family], slot: &mut Slot, over: Option<&over::Over>) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&slot.as_of.to_be_bytes());
    match slot.due {
        None => out.push(0),
        Some(due) => {
            out.push(1);
            out.extend_from_slice(&due.to_be_bytes());
        }
    }
    match &slot.last {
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
    if let (Some(over), Some(group)) = (over, &slot.over) {
        over.write(group, &mut out);
    }
    Ok(out)
}

pub(crate) fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

pub(crate) fn read_fixed<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (head, rest) = bytes.split_at_checked(N).ok_or_else(|| anyhow!("damaged group"))?;
    *bytes = rest;
    Ok(head.try_into().expect("N bytes"))
}

pub(crate) fn read_bytes(bytes: &mut &[u8]) -> Result<Vec<u8>> {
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
    use datafusion::datasource::MemTable;
    use datafusion::logical_expr::LogicalPlan;
    use datafusion::prelude::SessionContext;

    /// A change's key is worked out only on the rows the change has: not on the row a
    /// condition removed, nor on the missing old row of a new key.
    #[test]
    fn a_split_change_works_out_no_key_for_a_row_it_does_not_have() {
        use datafusion::physical_expr::expressions::{binary, col, lit};
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
        // 100 / (n - 2), where the removed row and the missing old one have n = 2.
        let divisor = binary(
            col("n", &schema).unwrap(),
            datafusion::logical_expr::Operator::Minus,
            lit(2_i64),
            &schema,
        )
        .unwrap();
        let key = binary(
            lit(100_i64),
            datafusion::logical_expr::Operator::Divide,
            divisor,
            &schema,
        )
        .unwrap();
        let router = Router::new(vec![key], vec![DataType::Int64], vec![0]);
        let rows = |values: Vec<Option<i64>>| {
            RecordBatch::try_new(
                std::sync::Arc::new(schema.clone()),
                vec![std::sync::Arc::new(Int64Array::from(values)) as ArrayRef],
            )
            .unwrap()
        };
        // One key removed (its new row is the one the condition refused), one new.
        let updates = Updates {
            keys: vec![Key::from(b"a".as_slice()), Key::from(b"b".as_slice())],
            new: rows(vec![Some(2), Some(7)]),
            deleted: BooleanArray::from(vec![true, false]),
            old: rows(vec![Some(3), Some(2)]),
            had_old: BooleanArray::from(vec![true, false]),
            times: Int64Array::from(vec![0, 0]),
        };
        let (split, _) = router.split_updates(updates, 4).unwrap();
        assert_eq!(split.iter().map(Updates::len).sum::<usize>(), 2);
    }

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
