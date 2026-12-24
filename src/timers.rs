//! The timer service: when each key next has work, kept in fjall.
//!
//! An operator's timers are one ranged table, `<operator>/timers`, whose rows are
//!
//! ```text
//! key   = [block: 2 bytes][due time: 8 bytes, sign bit flipped][key group: 2 bytes][encoded key]
//! value = empty
//! ```
//!
//! all big-endian, where the block is the key group's top bits: the key groups are cut into
//! [`BLOCKS`] blocks of neighbours, and within a block timers are in due-time order. The
//! block count is part of the stored format.
//!
//! An encoded key too long for a store key ([`MAX_ORDERED`]) is cut there and followed by
//! its 16-byte XXH3 hash, with the whole key as the value: keys of any length are timed, and
//! only keys that share their first [`MAX_ORDERED`] bytes come out in the order of their
//! hashes instead of their bytes. A key has at most one timer per due time. The rows are
//! written through the store's ranged overlay, so they commit with the rest of a checkpoint
//! and a read sees what is pending. The store is the only complete copy of the timers.
//!
//! Memory holds the earliest timers, at most [`BUFFERED`] of them however many keys there
//! are: every timer up to a horizon. A timer set at or before the horizon joins them and a
//! removed one leaves, so what is due is found without a read until a watermark reaches
//! past the horizon. The buffer is then filled again by merging the blocks, each read only
//! as far as the merge goes; restoring fills it the same way.
//!
//! Timers come out in (due time, key group, key) order, which is the same on every run and
//! after any restart.

use crate::keygroup::MAX_KEY_GROUPS;
use crate::state::StateStore;
use anyhow::{Result, ensure};
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};
use std::ops::RangeInclusive;

/// The most timers an operator holds in memory.
pub const BUFFERED: usize = 10_000;

/// The blocks of key groups timers are stored under. Stored: a change to it is a change of
/// format.
pub const BLOCKS: usize = 16;

/// The key groups of one block.
const BLOCK_GROUPS: usize = MAX_KEY_GROUPS / BLOCKS;

/// One timer: a key (as [`crate::state::encode`] writes it) due at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Timer {
    pub due: i64,
    pub group: usize,
    pub key: Vec<u8>,
}

/// The name of the timers table of the operator whose state is `table`.
pub fn table_of(table: &str) -> String {
    format!("{table}/timers")
}

pub(crate) fn flip(due: i64) -> [u8; 8] {
    (due as u64 ^ (1 << 63)).to_be_bytes()
}

pub(crate) fn unflip(bytes: [u8; 8]) -> i64 {
    (u64::from_be_bytes(bytes) ^ (1 << 63)) as i64
}

/// The most bytes of an encoded key a timer's store key holds as they are: within fjall's longest
/// key with the block, the due time, the key group, the hash of a longer key and a range bound
/// just after it.
const MAX_ORDERED: usize = 65_000;

/// The store key of the timer of `key` due at `due`, and the row's value: the key is the
/// block, then the timer's *rank*, `[due][key group][key]`, which is its place among all
/// timers. One allocation, as every timer set or removed makes it.
fn store_row(group: usize, due: i64, key: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let cut = &key[..key.len().min(MAX_ORDERED)];
    let long = cut.len() < key.len();
    let mut row = Vec::with_capacity(12 + cut.len() + if long { 16 } else { 0 });
    row.extend_from_slice(&((group / BLOCK_GROUPS) as u16).to_be_bytes());
    row.extend_from_slice(&flip(due));
    row.extend_from_slice(&(group as u16).to_be_bytes());
    row.extend_from_slice(cut);
    if !long {
        return (row, Vec::new());
    }
    row.extend_from_slice(&crate::state::key_hash(key));
    (row, key.to_vec())
}

/// The store key of the timer of rank `rank` in block `block`.
fn stored_in(block: usize, rank: &[u8]) -> Vec<u8> {
    let mut row = Vec::with_capacity(2 + rank.len());
    row.extend_from_slice(&(block as u16).to_be_bytes());
    row.extend_from_slice(rank);
    row
}

fn due_of(rank: &[u8]) -> i64 {
    unflip(rank[..8].try_into().expect("a rank starts with its due time"))
}

fn group_of(rank: &[u8]) -> usize {
    u16::from_be_bytes([rank[8], rank[9]]) as usize
}

fn decode(rank: &[u8], value: &[u8]) -> Timer {
    Timer {
        due: due_of(rank),
        group: group_of(rank),
        key: if value.is_empty() {
            rank[10..].to_vec()
        } else {
            value.to_vec()
        },
    }
}

/// An operator's timers: the earliest of them in memory, over the timers table.
pub struct Timers {
    table: String,
    groups: RangeInclusive<usize>,
    /// Every timer whose rank is at or before the horizon, by rank.
    buffer: BTreeMap<Vec<u8>, Vec<u8>>,
    /// How far the buffer goes; `None` when it holds every timer.
    horizon: Option<Vec<u8>>,
    /// [`BUFFERED`], or less in tests.
    capacity: usize,
    /// How many times the stored timers have been read; counted only in tests.
    #[cfg(test)]
    store_reads: std::sync::atomic::AtomicU64,
}

impl Timers {
    /// The timers of the operator whose state is `table`, for the key groups `groups`, of a
    /// table that has none. [`Self::seed`] reads those of a table that has.
    pub fn new(table: &str, groups: RangeInclusive<usize>) -> Self {
        Timers {
            table: table_of(table),
            groups,
            buffer: BTreeMap::new(),
            horizon: None,
            capacity: BUFFERED,
            #[cfg(test)]
            store_reads: Default::default(),
        }
    }

    /// The timers of the operator whose state is `table`, with the buffer filled
    /// ([`Self::seed`]).
    pub fn seeded(table: &str, groups: RangeInclusive<usize>, store: &StateStore) -> Result<Self> {
        let mut timers = Timers::new(table, groups);
        timers.seed(store)?;
        Ok(timers)
    }

    /// Fill the buffer with the earliest stored timers of the owned key groups.
    pub fn seed(&mut self, store: &StateStore) -> Result<()> {
        self.buffer.clear();
        self.fill(store, None)
    }

    /// Add to the buffer the stored timers after `after` (all of them for `None`), as many
    /// as there is room for.
    fn fill(&mut self, store: &StateStore, after: Option<&[u8]>) -> Result<()> {
        let room = self.capacity - self.buffer.len();
        let rows = self.stored(store, after, i64::MAX, room)?;
        self.horizon = (rows.len() == room)
            .then(|| rows.last().map(|(rank, _)| rank.clone()))
            .flatten();
        // They are in order and after all that is held: built and joined in one pass.
        self.buffer.append(&mut BTreeMap::from_iter(rows));
        Ok(())
    }

    /// The first `limit` stored timers of the owned key groups after the rank `after` that
    /// are due at `until` or before, as ranks and values: a merge of the blocks, each read
    /// only as far as the merge takes it.
    fn stored(
        &self,
        store: &StateStore,
        after: Option<&[u8]>,
        until: i64,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        if limit == 0 {
            return Ok(out);
        }
        #[cfg(test)]
        self.store_reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut blocks = Vec::new();
        for block in self.groups.start() / BLOCK_GROUPS..=self.groups.end() / BLOCK_GROUPS {
            let mut from = stored_in(block, after.unwrap_or_default());
            if after.is_some() {
                // The first key after it.
                from.push(0);
            }
            let to = match until.checked_add(1) {
                Some(next) => stored_in(block, &flip(next)),
                None => stored_in(block + 1, &[]),
            };
            let owned = &self.groups;
            let rows = store
                .cursor_ranged(&self.table, &from, Some(&to))?
                .filter(move |row| match row {
                    Ok((key, _)) => key.len() < 12 || owned.contains(&group_of(&key[2..])),
                    Err(_) => true,
                });
            blocks.push(rows);
        }
        // Each block's next timer, taken from it and not yet given out.
        let mut heads = Vec::with_capacity(blocks.len());
        for rows in &mut blocks {
            heads.push(rows.next().transpose()?);
        }
        while out.len() < limit {
            // The block whose next timer is the earliest.
            let mut first: Option<(usize, &[u8])> = None;
            for (i, head) in heads.iter().enumerate() {
                if let Some((key, _)) = head {
                    // A block, a rank's due time and key group, and a key that may be empty.
                    ensure!(key.len() >= 12, "a stored timer is too short");
                    if first.is_none_or(|(_, best)| key[2..] < *best) {
                        first = Some((i, &key[2..]));
                    }
                }
            }
            let Some((i, _)) = first else {
                break;
            };
            let next = blocks[i].next().transpose()?;
            let (mut key, value) = std::mem::replace(&mut heads[i], next).expect("a head was seen");
            key.drain(..2);
            out.push((key, value));
        }
        Ok(out)
    }

    /// How many times the stored timers have been read; exists only in tests.
    #[cfg(test)]
    pub(crate) fn store_reads(&self) -> u64 {
        self.store_reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The timers held in memory.
    pub fn buffered(&self) -> usize {
        self.buffer.len()
    }

    /// A time no timer is due before, `None` when there is none: enough to say nothing
    /// is due, or to cut a batch no later than a close. It is the earliest due time, when
    /// that is at or before `by`, after [`Self::refresh_until`]`(by)`.
    pub fn next(&self) -> Option<i64> {
        self.buffer
            .first_key_value()
            .map(|(rank, _)| due_of(rank))
            .or_else(|| self.horizon.as_deref().map(due_of))
    }

    /// How many timers are due at `by` or before, counting no further than `limit`: from
    /// the buffer, and past its horizon from the store. Call [`Self::refresh_until`] with
    /// `by` first.
    pub fn due_count(&self, store: &StateStore, by: i64, limit: usize) -> Result<usize> {
        let buffered = self
            .buffer
            .keys()
            .take_while(|rank| due_of(rank) <= by)
            .take(limit)
            .count();
        match &self.horizon {
            Some(horizon) if buffered < limit && due_of(horizon) <= by => {
                Ok(buffered + self.stored(store, Some(horizon), by, limit - buffered)?.len())
            }
            _ => Ok(buffered),
        }
    }

    /// Set a timer for `key` at `due`. The key group is `key`'s.
    pub fn put(&mut self, store: &mut StateStore, group: usize, key: &[u8], due: i64) {
        debug_assert!(
            self.groups.contains(&group),
            "a timer of a key group this operator does not own"
        );
        let (row, value) = store_row(group, due, key);
        // A timer past the horizon stays in the store alone, and takes no copy.
        let buffered = self.horizon.as_ref().is_none_or(|horizon| row[2..] <= horizon[..]);
        if !buffered {
            store.insert_ranged(&self.table, row, value);
            return;
        }
        self.buffer.insert(row[2..].to_vec(), value.clone());
        store.insert_ranged(&self.table, row, value);
        if self.buffer.len() > self.capacity {
            self.buffer.pop_last();
            self.horizon = self.buffer.last_key_value().map(|(rank, _)| rank.clone());
        }
    }

    /// Remove the timer of `key` due at `due`.
    pub fn remove(&mut self, store: &mut StateStore, group: usize, key: &[u8], due: i64) {
        let (row, _) = store_row(group, due, key);
        self.buffer.remove(&row[2..]);
        store.put_ranged(&self.table, row, None);
    }

    /// Move a key's timer from `old` to `new` (either may be absent).
    pub fn reschedule(&mut self, store: &mut StateStore, group: usize, key: &[u8], old: Option<i64>, new: Option<i64>) {
        if old == new {
            return;
        }
        if let Some(old) = old {
            self.remove(store, group, key, old);
        }
        if let Some(new) = new {
            self.put(store, group, key, new);
        }
    }

    /// Fill the buffer again when `by` reaches past what it holds, so that what is due by
    /// then is exact. Call it before anything is emitted, left for later or reported not
    /// due at `by`.
    pub fn refresh_until(&mut self, store: &StateStore, by: i64) -> Result<()> {
        // A horizon at or before `by` means everything buffered is due by it too. A buffer
        // that is full has its earliest timers already.
        if let Some(horizon) = &self.horizon
            && due_of(horizon) <= by
            && self.buffer.len() < self.capacity
        {
            let horizon = horizon.clone();
            self.fill(store, Some(&horizon))?;
        }
        Ok(())
    }

    /// A reader of the timers due at `watermark` or before, from the first. Call
    /// [`Self::refresh_until`] with it first.
    pub fn reader(&self, watermark: i64) -> DueReader {
        DueReader { watermark, after: None }
    }
}

/// An operator instance's timers: made when first needed, for the key groups the instance
/// owns.
pub(crate) struct OwnedTimers {
    timers: Option<Timers>,
    /// The key groups this instance owns, whose timers are its own.
    key_groups: RangeInclusive<usize>,
}

impl Default for OwnedTimers {
    /// The only instance, which owns every key group.
    fn default() -> Self {
        OwnedTimers {
            timers: None,
            key_groups: 0..=MAX_KEY_GROUPS - 1,
        }
    }
}

impl OwnedTimers {
    /// Own the key groups `groups`: the timers of others in the table are not this
    /// instance's. Set before any row or restore.
    pub fn set_key_groups(&mut self, groups: RangeInclusive<usize>) {
        self.key_groups = groups;
    }

    /// Fill the timer buffer with the earliest stored timers of the owned key groups.
    pub fn restore(&mut self, store: &StateStore, table: &str) -> Result<()> {
        self.timers = Some(Timers::seeded(table, self.key_groups.clone(), store)?);
        Ok(())
    }

    /// The timers of the operator whose state is `table`.
    pub fn of(&mut self, table: &str) -> &mut Timers {
        self.timers
            .get_or_insert_with(|| Timers::new(table, self.key_groups.clone()))
    }

    /// The timers, when any has been needed.
    pub fn made(&self) -> Option<&Timers> {
        self.timers.as_ref()
    }
}

/// An operator whose work comes due by timers.
pub(crate) trait Timed {
    /// Its timers, for the table `table` holds its state in.
    fn timers(&mut self, table: &str) -> &mut Timers;

    /// The latest due time of the timers `watermark` reaches.
    fn due_by(&mut self, watermark: i64) -> i64;

    /// A reader over every timer `watermark` reaches, from the first.
    fn due_reader(&mut self, watermark: i64, store: &StateStore, table: &str) -> Result<DueReader> {
        let by = self.due_by(watermark);
        let timers = self.timers(table);
        timers.refresh_until(store, by)?;
        Ok(timers.reader(by))
    }

    /// Make what `watermark` reaches exact (see [`Timers::refresh_until`]), for a decision
    /// taken on [`Timers::next`].
    fn refresh_due(&mut self, watermark: i64, store: &StateStore, table: &str) -> Result<()> {
        let by = self.due_by(watermark);
        self.timers(table).refresh_until(store, by)
    }

    /// The next `max` timers of a [`Self::due_reader`].
    fn read_due(&mut self, reader: &mut DueReader, max: usize, store: &StateStore, table: &str) -> Result<Vec<Timer>> {
        reader.next(self.timers(table), store, max)
    }

    /// The first `max` timers `watermark` reaches, in (due time, key group, key) order.
    /// They stay scheduled.
    fn next_timers(&mut self, watermark: i64, max: usize, store: &StateStore, table: &str) -> Result<Vec<Timer>> {
        let mut reader = self.due_reader(watermark, store, table)?;
        self.read_due(&mut reader, max, store, table)
    }
}

/// A read of the timers due by a watermark, in (due time, key group, key) order, a bounded
/// number at a time: from the buffer, and past its horizon from the store. It holds the
/// place it has reached and no timer. The timers must not change while it is read; a reader
/// of the timers left after a change is made again from [`Timers::reader`].
pub struct DueReader {
    watermark: i64,
    /// The rank of the last timer read.
    after: Option<Vec<u8>>,
}

impl DueReader {
    /// The next `max` timers (fewer when the rest are fewer).
    pub fn next(&mut self, timers: &Timers, store: &StateStore, max: usize) -> Result<Vec<Timer>> {
        let from = self.after.clone().map_or(Unbounded, Excluded);
        let mut out = Vec::new();
        let mut last = None;
        for (rank, value) in timers
            .buffer
            .range((from, Unbounded))
            .take_while(|(rank, _)| due_of(rank) <= self.watermark)
            .take(max)
        {
            out.push(decode(rank, value));
            last = Some(rank);
        }
        let mut last = last.cloned();
        if out.len() < max
            && let Some(horizon) = &timers.horizon
            && due_of(horizon) <= self.watermark
        {
            let beyond = self.after.as_ref().map_or(horizon, |after| after.max(horizon));
            for (rank, value) in timers.stored(store, Some(beyond), self.watermark, max - out.len())? {
                out.push(decode(&rank, &value));
                last = Some(rank);
            }
        }
        if last.is_some() {
            self.after = last;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Offsets;
    use std::collections::BTreeSet;

    fn store() -> (tempfile::TempDir, StateStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(dir.path()).unwrap();
        (dir, store)
    }

    fn small(groups: RangeInclusive<usize>, capacity: usize) -> Timers {
        let mut timers = Timers::new("t", groups);
        timers.capacity = capacity;
        timers
    }

    /// The timers due at `watermark`, read `chunk` at a time without removing any.
    fn all(timers: &mut Timers, store: &StateStore, watermark: i64, chunk: usize) -> Vec<Timer> {
        timers.refresh_until(store, watermark).unwrap();
        let mut reader = timers.reader(watermark);
        let mut out = Vec::new();
        loop {
            let next = reader.next(timers, store, chunk).unwrap();
            if next.is_empty() {
                return out;
            }
            out.extend(next);
        }
    }

    fn timer(group: usize, due: i64, key: u8) -> Timer {
        Timer {
            due,
            group,
            key: vec![key],
        }
    }

    #[test]
    fn timers_come_out_in_due_time_then_key_group_then_key_order_across_blocks() {
        // Both sides of block edges, and the first and last key groups.
        let rows = [
            (2048, 10, 2),
            (2048, 10, 1),
            (2047, 10, 9),
            (32_767, 4, 1),
            (2047, 12, 1),
            (0, -5, 3),
            (4096, 30, 1),
        ];
        let want = vec![
            timer(0, -5, 3),
            timer(32_767, 4, 1),
            timer(2047, 10, 9),
            timer(2048, 10, 1),
            timer(2048, 10, 2),
            timer(2047, 12, 1),
        ];
        for capacity in [1, 2, 3, 100] {
            let (_dir, mut store) = store();
            let mut timers = small(0..=MAX_KEY_GROUPS - 1, capacity);
            for (group, due, key) in rows {
                timers.put(&mut store, group, &[key], due);
            }
            for chunk in [1, 2, 3, 100] {
                assert_eq!(all(&mut timers, &store, 20, chunk), want, "{capacity}/{chunk}");
            }
            assert_eq!(timers.next(), Some(-5));
            // Committed or pending makes no difference, and nor does a restart.
            store.checkpoint(&Offsets::new(), &[]).unwrap();
            assert_eq!(all(&mut timers, &store, 20, 2), want);
            let mut fresh = small(0..=MAX_KEY_GROUPS - 1, capacity);
            fresh.seed(&store).unwrap();
            assert_eq!(fresh.next(), Some(-5));
            assert_eq!(fresh.buffered(), capacity.min(7));
            assert_eq!(all(&mut fresh, &store, 20, 2), want);
        }
    }

    #[test]
    fn instances_that_share_blocks_each_get_their_own_timers() {
        // Three instances do not divide 16 blocks, and forty share them.
        for instances in [3, 40] {
            let (_dir, mut store) = store();
            let mut whole = Timers::new("t", 0..=MAX_KEY_GROUPS - 1);
            for n in 0..2_000usize {
                let group = n * 7919 % MAX_KEY_GROUPS;
                whole.put(&mut store, group, &(n as u32).to_be_bytes(), (n % 13) as i64);
            }
            store.checkpoint(&Offsets::new(), &[]).unwrap();
            let mut got = Vec::new();
            for i in 0..instances {
                let owned = crate::keygroup::range(i, instances);
                let mut one = small(owned.clone(), 16);
                one.seed(&store).unwrap();
                let timers = all(&mut one, &store, 100, 7);
                assert!(timers.iter().all(|t| owned.contains(&t.group)));
                got.extend(timers);
            }
            got.sort_by_key(|t| (t.due, t.group, t.key.clone()));
            assert_eq!(got, all(&mut whole, &store, 100, 1_000), "{instances} instances");
        }
    }

    /// Random adds, moves and removals on both sides of the horizon, checkpoints, crashes
    /// and restores, against a plain set of what there should be.
    #[test]
    fn the_buffer_stays_right_and_within_its_size() {
        let (dir, mut store) = store();
        let mut timers = small(0..=MAX_KEY_GROUPS - 1, 8);
        let (mut model, mut saved) = (BTreeSet::new(), BTreeSet::new());
        let mut state = 11u64;
        let mut random = move |below: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % below
        };
        let mut watermark = 0i64;
        for step in 0..20_000 {
            let (group, key) = (random(5) as usize * 7000, random(30) as u32);
            let due = watermark + random(50) as i64 - 3;
            let old = model
                .iter()
                .find(|(_, g, k)| (*g, *k) == (group, key))
                .map(|&(d, _, _)| d);
            let new = (random(4) != 0).then_some(due);
            timers.reschedule(&mut store, group, &key.to_be_bytes(), old, new);
            if let Some(old) = old {
                model.remove(&(old, group, key));
            }
            if let Some(new) = new {
                model.insert((new, group, key));
            }
            assert!(timers.buffered() <= 8);
            match random(40) {
                // What is due is taken, a few at a time.
                0..6 => {
                    watermark += random(4) as i64;
                    let max = 1 + random(12) as usize;
                    timers.refresh_until(&store, watermark).unwrap();
                    let got = timers.reader(watermark).next(&timers, &store, max).unwrap();
                    let want: Vec<_> = model
                        .iter()
                        .take_while(|t| t.0 <= watermark)
                        .take(max)
                        .copied()
                        .collect();
                    let got: Vec<_> = got
                        .iter()
                        .map(|t| (t.due, t.group, u32::from_be_bytes(t.key[..].try_into().unwrap())))
                        .collect();
                    assert_eq!(got, want, "step {step}");
                    for (due, group, key) in want {
                        timers.remove(&mut store, group, &key.to_be_bytes(), due);
                        model.remove(&(due, group, key));
                    }
                }
                6 => {
                    store.checkpoint(&Offsets::new(), &[]).unwrap();
                    saved = model.clone();
                }
                // A crash: what was pending is gone, and the buffer is filled from the store.
                7 if step % 5 == 0 => {
                    drop(store);
                    store = StateStore::open(dir.path()).unwrap();
                    model = saved.clone();
                    timers.seed(&store).unwrap();
                }
                _ => {}
            }
            let first = model.first().map(|t| t.0);
            assert!(
                timers
                    .next()
                    .is_none_or(|next| first.is_some_and(|first| next <= first) || first.is_none()),
                "step {step}: {:?} is past {first:?}",
                timers.next()
            );
            assert!(
                first.is_none() || timers.next().is_some(),
                "step {step}: a timer is lost"
            );
        }
    }

    #[test]
    fn what_the_buffer_holds_is_found_due_without_a_read() {
        let (_dir, mut store) = store();
        let mut timers = small(0..=MAX_KEY_GROUPS - 1, 100);
        for n in 0..1_000u32 {
            timers.put(&mut store, n as usize * 31 % MAX_KEY_GROUPS, &n.to_be_bytes(), n as i64);
        }
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        assert_eq!(timers.buffered(), 100);
        let mut taken = Vec::new();
        let mut reads = 0;
        for watermark in 0..1_000 {
            let before = store.committed_reads();
            timers.refresh_until(&store, watermark).unwrap();
            let due = timers.reader(watermark).next(&timers, &store, 10).unwrap();
            reads += store.committed_reads() - before;
            for t in due {
                timers.remove(&mut store, t.group, &t.key, t.due);
                taken.push(t.due);
            }
        }
        assert_eq!(taken, (0..1_000).collect::<Vec<_>>());
        // Nine refills of one read a block, not one at each of the thousand close points.
        assert!(reads <= 10 * BLOCKS as u64, "{reads} reads");
    }

    #[test]
    fn due_timers_are_counted_past_the_buffer_and_no_further_than_asked() {
        let (_dir, mut store) = store();
        let mut timers = small(0..=MAX_KEY_GROUPS - 1, 4);
        for n in 0..20u32 {
            timers.put(
                &mut store,
                n as usize * 2048 % MAX_KEY_GROUPS,
                &n.to_be_bytes(),
                n as i64,
            );
        }
        assert_eq!(timers.due_count(&store, -1, 100).unwrap(), 0);
        assert_eq!(timers.due_count(&store, 2, 100).unwrap(), 3);
        assert_eq!(timers.due_count(&store, 11, 100).unwrap(), 12, "past the buffer");
        assert_eq!(timers.due_count(&store, 100, 7).unwrap(), 7);
        assert_eq!(timers.due_count(&store, 100, 3).unwrap(), 3);
    }

    #[test]
    fn a_refill_reads_each_block_only_as_far_as_it_merges() {
        let (_dir, mut store) = store();
        let mut timers = small(0..=MAX_KEY_GROUPS - 1, 4);
        for block in 0..BLOCKS {
            for n in 0..10u8 {
                timers.put(&mut store, block * BLOCK_GROUPS, &[n], (block * 100) as i64 + n as i64);
            }
        }
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        timers.seed(&store).unwrap();
        assert_eq!(timers.buffered(), 4);
        assert_eq!(timers.next(), Some(0));
        let due: Vec<i64> = all(&mut timers, &store, i64::MAX, 7).iter().map(|t| t.due).collect();
        let want: Vec<i64> = (0..BLOCKS as i64)
            .flat_map(|b| (0..10).map(move |n| b * 100 + n))
            .collect();
        assert_eq!(due, want);
    }

    #[test]
    fn the_empty_key_of_a_window_with_no_key_is_timed_and_read_back() {
        let (_dir, mut store) = store();
        let mut timers = small(0..=MAX_KEY_GROUPS - 1, 1);
        timers.put(&mut store, 7, &[], 5);
        timers.put(&mut store, 7, &[], 9);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        timers.seed(&store).unwrap();
        let got = all(&mut timers, &store, 10, 1);
        assert_eq!(
            got.iter().map(|t| (t.due, t.key.len())).collect::<Vec<_>>(),
            [(5, 0), (9, 0)]
        );
    }

    #[test]
    fn a_key_longer_than_a_store_key_is_timed_and_removed() {
        let (_dir, mut store) = store();
        let mut timers = small(0..=3, 2);
        let long = vec![7; 100_000];
        let mut longer = long.clone();
        longer.push(1);
        timers.put(&mut store, 1, &long, 5);
        timers.put(&mut store, 1, &longer, 5);
        timers.put(&mut store, 1, &long[..10], 5);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        let got = all(&mut timers, &store, 10, 1);
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].key, long[..10]);
        assert!(got[1..].iter().any(|t| t.key == long) && got[1..].iter().any(|t| t.key == longer));
        timers.remove(&mut store, 1, &long, 5);
        assert_eq!(all(&mut timers, &store, 10, 10).len(), 2);
    }

    #[test]
    fn the_extreme_due_times_are_stored_in_order() {
        let (_dir, mut store) = store();
        let mut timers = small(0..=3, 1);
        for due in [i64::MAX, i64::MAX - 1, i64::MIN, 0, -1] {
            timers.put(&mut store, 2, b"k", due);
        }
        let dues: Vec<i64> = all(&mut timers, &store, i64::MAX, 3).iter().map(|t| t.due).collect();
        assert_eq!(dues, vec![i64::MIN, -1, 0, i64::MAX - 1, i64::MAX]);
    }
}
