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
//!   which every group a batch touched is evaluated again with fresh accumulators.
//!
//! Either way a group counts its members, and one left with none leaves the result and
//! the store.

use super::{Column, Evaluated, GroupAggregate, Key, Updates, nullable, read_bytes, read_fixed, write_bytes};
use crate::retract::{self, Retract, Total};
use crate::state::{self, StateStore};
use crate::window::Aggregates;
use anyhow::{Result, anyhow, bail};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array};
use datafusion::arrow::compute::{concat, take, take_record_batch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::row::{RowConverter, SortField};
use std::collections::{BTreeMap, HashMap};

/// The longest value held whole in a key of the values table (a store key is at most
/// 64 KiB): a longer one is keyed by its first bytes and a hash of it.
const LONG_VALUE: usize = 1024;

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
    /// The current row (in Arrow's row format) of each upstream key.
    Members(BTreeMap<Key, Vec<u8>>),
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
                Over::Members { .. } => Kept::Members(BTreeMap::new()),
            },
        }
    }

    /// Append a group to its stored bytes: its member count (`u64`), then each
    /// aggregate's total ([`Retract::write`]), or each member's key and row (each a
    /// `u32` length and bytes).
    pub(super) fn write(&self, group: &Grouping, out: &mut Vec<u8>) {
        out.extend_from_slice(&group.count.to_be_bytes());
        match (self, &group.kept) {
            (Over::Totals(retracting), Kept::Totals(totals)) => {
                for (retract, total) in retracting.iter().zip(totals) {
                    retract.write(total, out);
                }
            }
            (Over::Members { .. }, Kept::Members(members)) => {
                for (key, row) in members {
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
                let mut members = BTreeMap::new();
                for _ in 0..count {
                    let member = read_bytes(bytes)?;
                    members.insert(Key::from(member), read_bytes(bytes)?);
                }
                if members.len() as u64 != count {
                    bail!("damaged group");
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
            Over::Members { .. } => self.move_members(updates, &moves, &new, schema, &ids)?,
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
                    let stored = &self.cache.get(id).stored_key;
                    let mut prefix = (self.routing_group(stored)? as u16).to_be_bytes().to_vec();
                    prefix.extend_from_slice(&state::key_hash(stored));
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

    /// Move each change's key between the members of its old and new groups, then
    /// evaluate the groups `ids`: their members in one batch, each group's rows
    /// contiguous, into fresh accumulators.
    fn move_members(
        &mut self,
        updates: &Updates,
        moves: &Moves,
        new: &RecordBatch,
        schema: SchemaRef,
        ids: &[u32],
    ) -> Result<Vec<ArrayRef>> {
        let Some(Over::Members { input }) = &mut self.over else {
            unreachable!("kept as members")
        };
        if input.is_none() {
            let fields = schema.fields().iter().map(|f| SortField::new(f.data_type().clone()));
            *input = Some(RowConverter::new(fields.collect())?);
        }
        let input = input.as_ref().expect("made above");
        let rows = input.convert_columns(new.columns())?;
        for (c, (old, new)) in moves.old.iter().zip(&moves.new).enumerate() {
            let key = &updates.keys[c];
            if let &Some((g, _)) = old
                && new.is_none_or(|(n, _)| n != g)
            {
                let group = self.cache.get_mut(ids[g]).over.as_mut().expect("over changes");
                let Kept::Members(members) = &mut group.kept else {
                    unreachable!("kept as members")
                };
                members
                    .remove(key)
                    .ok_or_else(|| anyhow!("damaged group: a key is not among the members of its old group"))?;
                group.count -= 1;
            }
            if let &Some((g, r)) = new {
                let group = self.cache.get_mut(ids[g]).over.as_mut().expect("over changes");
                let Kept::Members(members) = &mut group.kept else {
                    unreachable!("kept as members")
                };
                if members.insert(key.clone(), rows.row(r).as_ref().to_vec()).is_none() {
                    group.count += 1;
                }
            }
        }

        let parser = input.parser();
        let mut offsets = vec![0usize];
        let mut all = Vec::new();
        for &id in ids {
            let Kept::Members(members) = &self.cache.get(id).over.as_ref().expect("over changes").kept else {
                unreachable!("kept as members")
            };
            all.extend(members.values().map(|row| parser.parse(row)));
            offsets.push(all.len());
        }
        let total = all.len();
        let columns = input.convert_rows(all)?;
        let options = RecordBatchOptions::new().with_row_count(Some(total));
        let batch = RecordBatch::try_new_with_options(schema, columns, &options)?;
        let inputs = self.aggregates.inputs(&batch, None)?;
        let mut values: Vec<Column> = (0..self.aggregates.len())
            .map(|a| self.aggregates.column(a, ids.len()))
            .collect();
        for (a, input) in inputs.iter().enumerate() {
            for g in 0..ids.len() {
                let mut acc = self.aggregates.create(a)?;
                let len = offsets[g + 1] - offsets[g];
                if len > 0 {
                    self.aggregates.update(a, &mut acc, input, offsets[g], len)?;
                }
                self.aggregates.append(a, &mut acc, &mut values[a])?;
            }
        }
        self.finish(values)
    }
}

/// The key of `value` among a group's values: the value, or, when it is long, its first
/// [`LONG_VALUE`] bytes and a hash of it, which keeps the order of values that differ
/// within those bytes.
fn value_key(prefix: &[u8], value: &[u8]) -> Vec<u8> {
    let mut key = prefix.to_vec();
    if value.len() <= LONG_VALUE {
        key.extend_from_slice(value);
    } else {
        key.extend_from_slice(&value[..LONG_VALUE]);
        key.extend_from_slice(&state::key_hash(value));
    }
    key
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
