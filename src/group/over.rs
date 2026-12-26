//! A `GROUP BY` over another GROUP BY's changes ([`super`], "Over changes").
//!
//! How a group is kept depends on its aggregates:
//! - **totals**, when every aggregate can take a row away again ([`crate::retract`]):
//!   a change subtracts the row the key had and adds the one it has now, and no member
//!   is stored. A `MIN` or `MAX` also keeps, in a ranged table of the store, one row per
//!   distinct value of the group with how many of its members have it, ordered so the
//!   extreme is the first: the group holds the current one, and reads the table again
//!   only when the last member having it leaves.
//! - **members**, for any other aggregate: the current row of each upstream key, from
//!   which every group a batch touched is evaluated again with fresh accumulators. A
//!   small group holds its members itself. One whose members pass [`SMALL_GROUP_BYTES`]
//!   moves every member to a row of its own in a ranged table of the store, keeps them so
//!   until it empties, and is read from there [`READ_ROWS`] rows at a time, so it is never held whole (though an
//!   aggregate such as `ARRAY_AGG` still gathers what it gathers).
//!
//! Either way a group counts its members, and one left with none leaves the result and
//! the store.

use super::{
    Acc, Aggs, Column, Evaluated, GroupAggregate, Key, Updates, nullable, read_bytes, read_fixed, row_bytes,
    write_bytes,
};
use crate::retract::{self, Retract, Total};
use crate::state::{self, StateStore};
use crate::window::Aggregates;
use anyhow::{Result, anyhow, bail};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array};
use datafusion::arrow::compute::{concat, take, take_record_batch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::row::{RowConverter, SortField};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

/// The longest value or member key held whole in a store key (which is at most 64 KiB). A
/// longer one is keyed by its first bytes and a hash of it ([`ordered`]) and kept whole in
/// the row, and those sharing those bytes are put in their own order as they are read.
const LONG_VALUE: usize = 32 * 1024;

/// How many bytes of long members sharing their first [`LONG_VALUE`] are sorted at a time.
const LONG_SORTED_BYTES: usize = 1024 * 1024;

/// The most a group's members may take, as they are stored, while the group holds them.
const SMALL_GROUP_BYTES: usize = 8 * 1024;

/// How many members' rows are converted and added to accumulators at a time.
const READ_ROWS: usize = 10_000;

/// How the groups of a GROUP BY over changes are kept.
pub(super) enum Over {
    /// Every aggregate takes rows away: one [`Retract`] per aggregate.
    Totals(Vec<Retract>),
    /// Each group is evaluated again from its members.
    Members {
        /// Converts the rows read, to keep them.
        input: Option<RowConverter>,
    },
}

/// One group over changes.
pub(super) struct Grouping {
    /// How many upstream keys are in it.
    pub(super) count: u64,
    kept: Kept,
}

enum Kept {
    Totals(Vec<Total>),
    Members(Members),
}

/// The members of one group: the current row (in Arrow's row format) of each upstream key.
#[derive(Default)]
struct Members {
    /// Those the group holds, by upstream key: all of them, or none once they are rows of
    /// their own.
    held: BTreeMap<Key, Vec<u8>>,
    /// What `held` takes as stored.
    bytes: usize,
    /// Each is a row of the members table.
    in_rows: bool,
}

/// What one member takes as a group stores it.
fn stored_size(key: &[u8], row: &[u8]) -> usize {
    8 + key.len() + row.len()
}

/// A change's rows, old and new: each change's group, and its place in the batch of
/// old or new rows.
struct Moves {
    old: Vec<Option<(usize, usize)>>,
    new: Vec<Option<(usize, usize)>>,
}

impl Over {
    pub(super) fn new(aggregates: &Aggregates) -> Result<Over> {
        let mut retracting = Vec::with_capacity(aggregates.len());
        for a in 0..aggregates.len() {
            match Retract::of(aggregates, a)? {
                Some(retract) => retracting.push(retract),
                None => return Ok(Over::Members { input: None }),
            }
        }
        Ok(Over::Totals(retracting))
    }

    /// A group with no members.
    pub(super) fn group(&self) -> Grouping {
        Grouping {
            count: 0,
            kept: match self {
                Over::Totals(retracting) => Kept::Totals(retracting.iter().map(Retract::empty).collect()),
                Over::Members { .. } => Kept::Members(Members::default()),
            },
        }
    }

    /// Append a group to its stored bytes: its member count (`u64`), then each
    /// aggregate's total ([`Retract::write`]), or whether its members are rows of their
    /// own (a flag byte) and, if not, each member's key and row (each a `u32` length and
    /// bytes).
    pub(super) fn write(&self, group: &Grouping, out: &mut Vec<u8>) {
        out.extend_from_slice(&group.count.to_be_bytes());
        match (self, &group.kept) {
            (Over::Totals(retracting), Kept::Totals(totals)) => {
                for (retract, total) in retracting.iter().zip(totals) {
                    retract.write(total, out);
                }
            }
            (Over::Members { .. }, Kept::Members(members)) => {
                out.push(u8::from(members.in_rows));
                for (key, row) in &members.held {
                    write_bytes(out, key);
                    write_bytes(out, row);
                }
            }
            _ => unreachable!("a group is kept as its GROUP BY keeps them"),
        }
    }

    pub(super) fn read(&self, bytes: &mut &[u8]) -> Result<Grouping> {
        let count = u64::from_be_bytes(read_fixed(bytes)?);
        let kept = match self {
            Over::Totals(retracting) => Kept::Totals(
                retracting
                    .iter()
                    .map(|retract| retract.read(bytes))
                    .collect::<Result<_>>()?,
            ),
            Over::Members { .. } => {
                let mut members = Members {
                    in_rows: match read_fixed::<1>(bytes)?[0] {
                        0 => false,
                        1 => true,
                        _ => bail!("damaged group"),
                    },
                    ..Members::default()
                };
                if !members.in_rows {
                    for _ in 0..count {
                        let key = read_bytes(bytes)?;
                        let row = read_bytes(bytes)?;
                        members.bytes += stored_size(&key, &row);
                        members.held.insert(Key::from(key), row);
                    }
                    if members.held.len() as u64 != count {
                        bail!("damaged group");
                    }
                }
                Kept::Members(members)
            }
        };
        Ok(Grouping { count, kept })
    }
}

impl GroupAggregate {
    /// Add changes to the GROUP BY's input: move each upstream key from the group of its
    /// old row to the group of its new one, and return the row of every group touched, as
    /// of the latest change that touched it. A group left with no members is not in the
    /// result.
    pub fn process_changes(&mut self, updates: &Updates, store: &mut StateStore, table: &str) -> Result<Evaluated> {
        assert!(self.over.is_some(), "only a GROUP BY over changes reads changes");
        self.cache.begin_batch();
        let changes = updates.keys.len();
        let schema = nullable(&updates.new.schema());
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
        let firsts = UInt32Array::from(first.clone());
        let key_columns = key_columns
            .iter()
            .map(|c| Ok(take(c, &firsts, None)?))
            .collect::<Result<Vec<_>>>()?;
        let group_rows: Vec<&[u8]> = first.iter().map(|&r| key_rows.row(r as usize).data()).collect();
        let ids = self.resolve(&group_rows, &key_columns, store, table)?;

        let mut moves = Moves {
            old: vec![None; changes],
            new: vec![None; changes],
        };
        for (r, &c) in with_new.iter().enumerate() {
            moves.new[c] = Some((group_of[r], r));
        }
        for (r, &c) in with_old.iter().enumerate() {
            moves.old[c] = Some((group_of[with_new.len() + r], r));
        }
        let mut times = vec![i64::MIN; ids.len()];
        for c in 0..changes {
            let at = updates.times.value(c);
            for (g, _) in [moves.old[c], moves.new[c]].into_iter().flatten() {
                times[g] = times[g].max(at);
            }
        }
        for &id in &ids {
            self.touch(id);
        }
        let values = match self.over.as_ref().expect("over changes") {
            Over::Totals(_) => self.move_totals(&moves, (&old, &new), &ids, store, table)?,
            Over::Members { .. } => self.move_members(updates, &moves, &new, schema, &ids, store, table)?,
        };
        let present = ids.iter().map(|&id| Some(self.grouping(id).count > 0)).collect();
        let out = self.assemble(key_columns, values)?;
        self.pending = ids;
        Ok(Evaluated {
            batch: out,
            times: Int64Array::from(times),
            present: Some(present),
        })
    }

    fn grouping(&self, id: u32) -> &Grouping {
        self.cache.get(id).over.as_ref().expect("a group over changes")
    }

    /// Take each change's old row from its group's totals and add its new one, then the
    /// aggregates' results for the groups `ids`.
    fn move_totals(
        &mut self,
        moves: &Moves,
        (old, new): (&RecordBatch, &RecordBatch),
        ids: &[u32],
        store: &mut StateStore,
        table: &str,
    ) -> Result<Vec<ArrayRef>> {
        let Some(Over::Totals(retracting)) = &self.over else {
            unreachable!("kept as totals")
        };
        let old_inputs = self.aggregates.inner.evaluate_inputs(old, None)?;
        let new_inputs = self.aggregates.inner.evaluate_inputs(new, None)?;
        let columns = retracting
            .iter()
            .enumerate()
            .map(|(a, retract)| Ok((retract.column(&old_inputs[a])?, retract.column(&new_inputs[a])?)))
            .collect::<Result<Vec<_>>>()?;
        for (old, new) in moves.old.iter().zip(&moves.new) {
            for (side, add) in [(old, false), (new, true)] {
                let &Some((g, r)) = side else {
                    continue;
                };
                let group = self.cache.get_mut(ids[g]).over.as_mut().expect("over changes");
                group.count = if add {
                    group.count + 1
                } else {
                    group.count.checked_sub(1).ok_or_else(retract::damaged)?
                };
                let Kept::Totals(totals) = &mut group.kept else {
                    unreachable!("kept as totals")
                };
                for ((retract, total), (old, new)) in retracting.iter().zip(totals).zip(&columns) {
                    if !matches!(retract, Retract::Extreme(_)) {
                        retract.apply(total, if add { new } else { old }, r, add)?;
                    }
                }
            }
        }
        for (a, (retract, (old, new))) in retracting.iter().zip(&columns).enumerate() {
            if !matches!(retract, Retract::Extreme(_)) {
                continue;
            }
            // How each group's count of each value changes.
            let mut deltas: HashMap<(usize, &[u8]), i64, foldhash::fast::RandomState> = HashMap::default();
            for (sides, column, delta) in [(&moves.old, old, -1), (&moves.new, new, 1)] {
                for &(g, r) in sides.iter().flatten() {
                    if column.counted[r] {
                        *deltas.entry((g, column.row(r))).or_insert(0) += delta;
                    }
                }
            }
            let prefixes = ids
                .iter()
                .map(|&id| {
                    let mut prefix = self.group_prefix(id)?;
                    prefix.extend_from_slice(&(a as u16).to_be_bytes());
                    Ok(prefix)
                })
                .collect::<Result<Vec<_>>>()?;
            let extremes = update_values(store, &format!("{table}/values"), &prefixes, deltas, |g| {
                let Kept::Totals(totals) = &self.grouping(ids[g]).kept else {
                    unreachable!("kept as totals")
                };
                match &totals[a] {
                    Total::Extreme(value) => value.as_deref(),
                    _ => unreachable!("a MIN or MAX"),
                }
            })?;
            for (g, extreme) in extremes {
                let group = self.cache.get_mut(ids[g]).over.as_mut().expect("over changes");
                let Kept::Totals(totals) = &mut group.kept else {
                    unreachable!("kept as totals")
                };
                totals[a] = Total::Extreme(extreme);
            }
        }
        retracting
            .iter()
            .enumerate()
            .map(|(a, retract)| {
                let totals = ids.iter().map(|&id| match &self.grouping(id).kept {
                    Kept::Totals(totals) => &totals[a],
                    Kept::Members(_) => unreachable!("kept as totals"),
                });
                retract.results(&self.aggregates.inner, a, totals)
            })
            .collect()
    }

    /// What the rows a group keeps in the store's ranged tables start with: the key group
    /// its stage reads it by, then a hash of its key.
    fn group_prefix(&self, id: u32) -> Result<Vec<u8>> {
        let stored = &self.cache.get(id).stored_key;
        let mut prefix = (self.routing_group(stored)? as u16).to_be_bytes().to_vec();
        prefix.extend_from_slice(&state::key_hash(stored));
        Ok(prefix)
    }

    /// Move each change's key between the members of its old and new groups, then
    /// evaluate the groups `ids` from their members, into fresh accumulators.
    #[allow(clippy::too_many_arguments)]
    fn move_members(
        &mut self,
        updates: &Updates,
        moves: &Moves,
        new: &RecordBatch,
        schema: SchemaRef,
        ids: &[u32],
        store: &mut StateStore,
        table: &str,
    ) -> Result<Vec<ArrayRef>> {
        let Some(Over::Members { input }) = &mut self.over else {
            unreachable!("kept as members")
        };
        if input.is_none() {
            let fields = schema.fields().iter().map(|f| SortField::new(f.data_type().clone()));
            *input = Some(RowConverter::new(fields.collect())?);
        }
        let rows = input.as_ref().expect("made above").convert_columns(new.columns())?;
        let columns = new.num_columns();
        let table = format!("{table}/members");
        let prefixes = ids
            .iter()
            .map(|&id| self.group_prefix(id))
            .collect::<Result<Vec<_>>>()?;
        for (c, (old, new)) in moves.old.iter().zip(&moves.new).enumerate() {
            let key = &updates.keys[c];
            if let &Some((g, _)) = old
                && new.is_none_or(|(n, _)| n != g)
            {
                let group = self.cache.get_mut(ids[g]).over.as_mut().expect("over changes");
                let Kept::Members(members) = &mut group.kept else {
                    unreachable!("kept as members")
                };
                if members.in_rows {
                    store.put_ranged(&table, value_key(&prefixes[g], key), None);
                } else {
                    let row = members
                        .held
                        .remove(key)
                        .ok_or_else(|| anyhow!("damaged group: a key is not among the members of its old group"))?;
                    members.bytes -= stored_size(key, &row);
                }
                group.count = group.count.checked_sub(1).ok_or_else(retract::damaged)?;
                if group.count == 0 {
                    // It starts again as a small group.
                    members.in_rows = false;
                }
            }
            let &Some((g, r)) = new else {
                continue;
            };
            let joins = old.is_none_or(|(o, _)| o != g);
            let group = self.cache.get_mut(ids[g]).over.as_mut().expect("over changes");
            let Kept::Members(members) = &mut group.kept else {
                unreachable!("kept as members")
            };
            let row = row_bytes(&rows, columns, r).to_vec();
            if members.in_rows {
                let at = value_key(&prefixes[g], key);
                let row = member_row(key, row);
                if joins {
                    store.insert_ranged(&table, at, row);
                    group.count += 1;
                } else {
                    store.put_ranged(&table, at, Some(row));
                }
                continue;
            }
            members.bytes += stored_size(key, &row);
            match members.held.insert(key.clone(), row) {
                Some(before) => members.bytes -= stored_size(key, &before),
                None => group.count += 1,
            }
            if members.bytes > SMALL_GROUP_BYTES {
                for (key, row) in std::mem::take(&mut members.held) {
                    store.insert_ranged(&table, value_key(&prefixes[g], &key), member_row(&key, row));
                }
                members.bytes = 0;
                members.in_rows = true;
            }
        }
        self.read_members(schema, ids, &prefixes, store, &table)
    }

    /// The aggregates' results for the groups `ids`, each over its members in their keys'
    /// order.
    fn read_members(
        &mut self,
        schema: SchemaRef,
        ids: &[u32],
        prefixes: &[Vec<u8>],
        store: &StateStore,
        table: &str,
    ) -> Result<Vec<ArrayRef>> {
        let Some(Over::Members { input: Some(input) }) = &self.over else {
            unreachable!("kept as members, and their converter made")
        };
        let values = (0..self.aggregates.len())
            .map(|a| self.aggregates.column(a, ids.len()))
            .collect();
        let mut reading = Reading {
            aggregates: &mut self.aggregates,
            converter: input,
            schema,
            values,
            rows: Vec::new(),
            runs: Vec::new(),
            accumulators: Vec::new(),
        };
        for (g, &id) in ids.iter().enumerate() {
            let group = self.cache.get(id).over.as_ref().expect("over changes");
            let Kept::Members(members) = &group.kept else {
                unreachable!("kept as members")
            };
            let mut read = 0;
            if members.in_rows {
                read = read_rows(store, table, &prefixes[g], |row| reading.push(g, Cow::Owned(row)))?;
            } else {
                for row in members.held.values() {
                    reading.push(g, Cow::Borrowed(row))?;
                    read += 1;
                }
            }
            if read != group.count {
                bail!("damaged group: it has {read} members where it counts {}", group.count);
            }
            reading.end(g);
        }
        reading.add()?;
        let values = reading.values;
        self.finish(values)
    }
}

/// The row of the members table holding `row` for upstream key `key`: the row, after the
/// whole key (its length as `u32` and its bytes) when the store key holds only part of it.
fn member_row(key: &[u8], row: Vec<u8>) -> Vec<u8> {
    if key.len() <= LONG_VALUE {
        return row;
    }
    let mut out = Vec::with_capacity(4 + key.len() + row.len());
    write_bytes(&mut out, key);
    out.extend_from_slice(&row);
    out
}

/// Give `add` each row of the group whose members' rows start with `prefix`, in upstream
/// key order, and return how many there are.
fn read_rows(
    store: &StateStore,
    table: &str,
    prefix: &[u8],
    mut add: impl FnMut(Vec<u8>) -> Result<()>,
) -> Result<u64> {
    let end = after(prefix);
    let mut from = prefix.to_vec();
    let mut read = 0;
    loop {
        // Up to the next long key, the store's order is the keys' own.
        let mut long = None;
        for row in store.cursor_ranged(table, &from, Some(&end))? {
            let (key, row) = row?;
            if key.len() - prefix.len() > LONG_VALUE {
                long = Some(key[..prefix.len() + LONG_VALUE].to_vec());
                break;
            }
            add(row)?;
            read += 1;
        }
        let Some(shared) = long else {
            return Ok(read);
        };
        read += read_long_rows(store, table, &shared, &mut add)?;
        from = after(&shared);
    }
}

/// [`read_rows`] for the long keys under `shared`, the bytes of a store key they have in
/// common: there they are in the order of their hashes. Each pass over them takes the next
/// [`LONG_SORTED_BYTES`] in their own order, so however many there are, that much of them
/// is held.
fn read_long_rows(
    store: &StateStore,
    table: &str,
    shared: &[u8],
    add: &mut impl FnMut(Vec<u8>) -> Result<()>,
) -> Result<u64> {
    let end = after(shared);
    let mut read = 0;
    // The last key given.
    let mut given: Option<Vec<u8>> = None;
    loop {
        // The smallest keys after it, and their rows.
        let mut next = BTreeMap::new();
        let mut bytes = 0;
        // The smallest key this pass has had no room for: it takes none from there on.
        let mut left: Option<Vec<u8>> = None;
        for row in store.cursor_ranged(table, shared, Some(&end))? {
            let (at, row) = row?;
            // A short key that is those bytes and no more comes before them all.
            if at.len() == shared.len() {
                continue;
            }
            let mut rest = row.as_slice();
            let key = read_bytes(&mut rest)?;
            if given.as_ref().is_some_and(|given| key <= *given) || left.as_ref().is_some_and(|left| key >= *left) {
                continue;
            }
            bytes += stored_size(&key, rest);
            next.insert(key, rest.to_vec());
            while bytes > LONG_SORTED_BYTES && next.len() > 1 {
                let (key, row) = next.pop_last().expect("more than one");
                bytes -= stored_size(&key, &row);
                left = Some(key);
            }
        }
        let Some((last, _)) = next.last_key_value() else {
            return Ok(read);
        };
        given = Some(last.clone());
        read += next.len() as u64;
        next.into_values().try_for_each(&mut *add)?;
    }
}

/// Groups being evaluated from their members. Rows of one group after another gather until
/// there are [`READ_ROWS`] of them, so many small groups are converted together and a large
/// one a part at a time.
struct Reading<'a> {
    aggregates: &'a mut Aggs,
    converter: &'a RowConverter,
    schema: SchemaRef,
    values: Vec<Column>,
    rows: Vec<Cow<'a, [u8]>>,
    /// Per run of one group's rows: the group, where the run ends, and whether the group's
    /// rows do.
    runs: Vec<(usize, usize, bool)>,
    /// The accumulators of the group whose rows are being added.
    accumulators: Vec<Acc>,
}

impl<'a> Reading<'a> {
    /// The next row of group `g`.
    fn push(&mut self, g: usize, row: Cow<'a, [u8]>) -> Result<()> {
        self.rows.push(row);
        match self.runs.last_mut() {
            Some(run) if run.0 == g => run.1 = self.rows.len(),
            _ => self.runs.push((g, self.rows.len(), false)),
        }
        if self.rows.len() == READ_ROWS {
            self.add()?;
        }
        Ok(())
    }

    /// Group `g` has no more rows.
    fn end(&mut self, g: usize) {
        match self.runs.last_mut() {
            Some(run) if run.0 == g => run.2 = true,
            // Its last rows are added already, or it has none.
            _ => self.runs.push((g, self.rows.len(), true)),
        }
    }

    /// Add the rows gathered to their groups' accumulators, and append the results of the
    /// groups that have had all theirs (in the groups' order).
    fn add(&mut self) -> Result<()> {
        let parser = self.converter.parser();
        let columns = self
            .converter
            .convert_rows(self.rows.iter().map(|row| parser.parse(row)))?;
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows.len()));
        let batch = RecordBatch::try_new_with_options(self.schema.clone(), columns, &options)?;
        let inputs = self.aggregates.inputs(&batch, None)?;
        let mut start = 0;
        for &(_, end, last) in &self.runs {
            if self.accumulators.is_empty() {
                self.accumulators = (0..self.aggregates.len())
                    .map(|a| self.aggregates.create(a))
                    .collect::<Result<_>>()?;
            }
            if end > start {
                for (a, input) in inputs.iter().enumerate() {
                    self.aggregates
                        .update(a, &mut self.accumulators[a], input, start, end - start)?;
                }
            }
            if last {
                for (a, acc) in self.accumulators.iter_mut().enumerate() {
                    self.aggregates.append(a, acc, &mut self.values[a])?;
                }
                self.accumulators.clear();
            }
            start = end;
        }
        self.rows.clear();
        self.runs.clear();
        Ok(())
    }
}

/// The bytes a value, or a member's upstream key, has in a store key: itself, or, when it
/// is long, its first [`LONG_VALUE`] bytes and a hash of it, which keeps the order of
/// those that differ within those bytes.
fn ordered(value: &[u8]) -> Vec<u8> {
    if value.len() <= LONG_VALUE {
        value.to_vec()
    } else {
        [&value[..LONG_VALUE], &state::key_hash(value)].concat()
    }
}

/// The store key of `value` in the group whose rows start with `prefix`.
fn value_key(prefix: &[u8], value: &[u8]) -> Vec<u8> {
    [prefix, &ordered(value)].concat()
}

/// The first key past every key starting with `prefix`.
fn after(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while end.pop_if(|byte| *byte == u8::MAX).is_some() {}
    *end.last_mut().expect("a key group is below the last there is") += 1;
    end
}

/// Per group, its new extreme.
type Extremes = Vec<(usize, Option<Box<[u8]>>)>;

/// Apply `deltas` (by group and value) to the values table, whose rows hold the number of
/// members having the value (`u64`), then the value when it is long. `prefixes` holds each
/// group's key prefix and `current` its extreme so far; returns the new extreme of each
/// group whose extreme changed.
fn update_values<'a>(
    store: &mut StateStore,
    table: &str,
    prefixes: &[Vec<u8>],
    deltas: HashMap<(usize, &[u8]), i64, foldhash::fast::RandomState>,
    current: impl Fn(usize) -> Option<&'a [u8]>,
) -> Result<Extremes> {
    let deltas: Vec<_> = deltas.into_iter().filter(|&(_, delta)| delta != 0).collect();
    let keys: Vec<Vec<u8>> = deltas
        .iter()
        .map(|&((g, value), _)| value_key(&prefixes[g], value))
        .collect();
    let counts = store.get_ranged_many(table, &keys)?;
    // Per group: the smallest value added, and whether its extreme is gone.
    let mut touched: HashMap<usize, (Option<&[u8]>, bool), foldhash::fast::RandomState> = HashMap::default();
    for ((((g, value), delta), key), held) in deltas.into_iter().zip(keys).zip(counts) {
        let before = match &held {
            Some(bytes) => u64::from_be_bytes(read_fixed(&mut bytes.as_slice())?),
            None => 0,
        };
        let now = before.checked_add_signed(delta).ok_or_else(retract::damaged)?;
        let (added, gone) = touched.entry(g).or_default();
        if delta > 0 && added.is_none_or(|a| value < a) {
            *added = Some(value);
        }
        if now == 0 {
            *gone |= current(g) == Some(value);
            store.put_ranged(table, key, None);
            continue;
        }
        let mut row = now.to_be_bytes().to_vec();
        if value.len() > LONG_VALUE {
            row.extend_from_slice(value);
        }
        if held.is_none() {
            store.insert_ranged(table, key, row);
        } else {
            store.put_ranged(table, key, Some(row));
        }
    }
    let mut extremes = Vec::new();
    for (g, (added, gone)) in touched {
        let old = current(g);
        // With the old extreme gone, the next is at or after where it was (reading from
        // there passes none of the rows deleted before it), or is one added before that.
        let held: Option<Box<[u8]>> = match old {
            Some(old) if gone => first_value(store, table, &prefixes[g], old)?,
            _ => old.map(Into::into),
        };
        let new = match (held, added) {
            (Some(held), Some(added)) if added < &held[..] => Some(added.into()),
            (None, added) => added.map(Into::into),
            (held, _) => held,
        };
        if new.as_deref() != old {
            extremes.push((g, new));
        }
    }
    Ok(extremes)
}

/// A group's smallest value at or after `from`.
fn first_value(store: &StateStore, table: &str, prefix: &[u8], from: &[u8]) -> Result<Option<Box<[u8]>>> {
    let start = [prefix, &from[..from.len().min(LONG_VALUE)]].concat();
    let Some(row) = store.cursor_ranged(table, &start, Some(&after(prefix)))?.next() else {
        return Ok(None);
    };
    let (key, _) = row?;
    let suffix = &key[prefix.len()..];
    if suffix.len() <= LONG_VALUE {
        return Ok(Some(suffix.into()));
    }
    // Long values sharing their first bytes are in the order of their hashes: the
    // smallest is found by looking at each.
    let shared = &key[..prefix.len() + LONG_VALUE];
    let mut smallest: Option<Vec<u8>> = None;
    for row in store.cursor_ranged(table, shared, Some(&after(shared)))? {
        let (key, held) = row?;
        let value = if key.len() == shared.len() {
            key[prefix.len()..].to_vec()
        } else {
            held.get(8..).ok_or_else(|| anyhow!("damaged group"))?.to_vec()
        };
        if smallest.as_ref().is_none_or(|s| value < *s) {
            smallest = Some(value);
        }
    }
    Ok(smallest.map(Into::into))
}
