//! The timer service: when each key next has work, kept in fjall.
//!
//! An operator's timers are one ranged table, `<operator>/timers`, whose rows are
//!
//! ```text
//! key   = [key group: 2 bytes, big-endian][due time: 8 bytes, big-endian, sign bit flipped][encoded key]
//! value = empty
//! ```
//!
//! An encoded key too long for a store key ([`MAX_ORDERED`]) is cut there and followed by
//! its 16-byte XXH3 hash, with the whole key as the value: keys of any length are timed, and
//! only keys that share their first [`MAX_ORDERED`] bytes come out in the order of their
//! hashes instead of their bytes.
//!
//! so a key group's timers are in due-time order and a range of them is one read served by
//! fjall's cache. A key has at most one timer per due time. The rows are written through
//! the store's ranged overlay, so they commit with the rest of a checkpoint and a read
//! sees what is pending.
//!
//! Memory holds one number per key group: the earliest due time of the key group's timers
//! (its head), at most [`MAX_KEY_GROUPS`] of them, however many keys there are. A watermark
//! advance reads only the key groups whose head it has reached ([`DueReader`]); restoring
//! seeds the heads with one seek per owned key group and loads no timer.
//!
//! Timers come out in (due time, key group, key) order, which is the same on every run and
//! after any restart.

use crate::keygroup::MAX_KEY_GROUPS;
use crate::state::StateStore;
use anyhow::{Result, ensure};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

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

fn flip(due: i64) -> [u8; 8] {
    (due as u64 ^ (1 << 63)).to_be_bytes()
}

fn unflip(bytes: [u8; 8]) -> i64 {
    (u64::from_be_bytes(bytes) ^ (1 << 63)) as i64
}

/// The most bytes of an encoded key a timer's store key holds as they are: within fjall's longest
/// key with the key group, the due time, the hash of a longer key and a range bound just after it.
const MAX_ORDERED: usize = 65_000;

/// The stored row of a timer: its key, and its value.
fn row(group: usize, due: i64, key: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let cut = &key[..key.len().min(MAX_ORDERED)];
    let mut row = Vec::with_capacity(10 + cut.len());
    row.extend_from_slice(&(group as u16).to_be_bytes());
    row.extend_from_slice(&flip(due));
    row.extend_from_slice(cut);
    if cut.len() == key.len() {
        return (row, Vec::new());
    }
    row.extend_from_slice(&crate::state::key_hash(key));
    (row, key.to_vec())
}

fn decode(row: &[u8], value: &[u8]) -> Result<Timer> {
    ensure!(row.len() > 10, "a stored timer is too short");
    let group = u16::from_be_bytes([row[0], row[1]]) as usize;
    ensure!(group < MAX_KEY_GROUPS, "a stored timer is not under a key group");
    Ok(Timer {
        due: unflip(row[2..10].try_into().expect("eight bytes")),
        group,
        key: if value.is_empty() {
            row[10..].to_vec()
        } else {
            value.to_vec()
        },
    })
}

/// The first key after every key that starts with `prefix` (`None` when there is none).
fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// The first key of the key group after `group`.
fn group_end(group: usize) -> Option<[u8; 2]> {
    u16::try_from(group + 1).ok().map(u16::to_be_bytes)
}

/// An operator's timers: the head of each owned key group, over the timers table.
pub struct Timers {
    table: String,
    groups: RangeInclusive<usize>,
    /// The earliest due time of each key group that has a timer. For a group in `stale`
    /// it is the time of the timer removed, which no timer left is before: the group's
    /// next read starts there, past the delete markers of the timers removed before it.
    heads: BTreeMap<usize, i64>,
    /// The same heads, by time then key group.
    order: BTreeSet<(i64, usize)>,
    /// Key groups that lost the timer their head names, by that time then key group. Their
    /// head is a lower bound until a watermark reaches it and [`Self::refresh_until`]
    /// reads it again: nothing is read for a group no watermark is near.
    stale: BTreeSet<(i64, usize)>,
}

impl Timers {
    /// The timers of the operator whose state is `table`, for the key groups `groups`.
    /// Nothing is read until [`Self::seed`].
    pub fn new(table: &str, groups: RangeInclusive<usize>) -> Self {
        Timers {
            table: table_of(table),
            groups,
            heads: BTreeMap::new(),
            order: BTreeSet::new(),
            stale: BTreeSet::new(),
        }
    }

    /// The timers of the operator whose state is `table`, with each key group's head read
    /// ([`Self::seed`]).
    pub fn seeded(table: &str, groups: RangeInclusive<usize>, store: &StateStore) -> Result<Self> {
        let mut timers = Timers::new(table, groups);
        timers.seed(store)?;
        Ok(timers)
    }

    /// Read each owned key group's first timer: one seek per key group, and no timer is
    /// kept.
    pub fn seed(&mut self, store: &StateStore) -> Result<()> {
        self.heads.clear();
        self.order.clear();
        self.stale.clear();
        for group in self.groups.clone() {
            self.read_head(store, group, None)?;
        }
        Ok(())
    }

    /// Read the first timer of `group`, from the time `floor` on when none is before it.
    fn read_head(&mut self, store: &StateStore, group: usize, floor: Option<i64>) -> Result<()> {
        let mut from = (group as u16).to_be_bytes().to_vec();
        if let Some(floor) = floor {
            from.extend_from_slice(&flip(floor));
        }
        let first = store.range_ranged(&self.table, &from, group_end(group).as_ref().map(|e| &e[..]), 1)?;
        if let Some(old) = self.heads.remove(&group) {
            self.order.remove(&(old, group));
        }
        if let Some((row, value)) = first.first() {
            let timer = decode(row, value)?;
            self.heads.insert(group, timer.due);
            self.order.insert((timer.due, group));
        }
        Ok(())
    }

    /// Key groups that have a timer.
    pub fn groups_with_timers(&self) -> usize {
        self.heads.len()
    }

    /// A time no timer is due before, `None` when there is none: enough to say nothing
    /// is due, or to cut a batch no later than a close. It is the earliest due time, when
    /// that is at or before `by`, after [`Self::refresh_until`]`(by)`.
    pub fn next(&self) -> Option<i64> {
        self.order.first().map(|(due, _)| *due)
    }

    /// Set a timer for `key` at `due`. The key group is `key`'s.
    pub fn put(&mut self, store: &mut StateStore, group: usize, key: &[u8], due: i64) {
        debug_assert!(
            self.groups.contains(&group),
            "a timer of a key group this operator does not own"
        );
        let (row, value) = row(group, due, key);
        store.put_ranged(&self.table, row, Some(value));
        match self.heads.get(&group) {
            Some(&head) if head < due => {}
            // A timer at the head's time, or before it: the head is exact again.
            old => {
                if let Some(&head) = old {
                    self.order.remove(&(head, group));
                }
                if let Some(&head) = old {
                    self.stale.remove(&(head, group));
                }
                self.heads.insert(group, due);
                self.order.insert((due, group));
            }
        }
    }

    /// Remove the timer of `key` due at `due`.
    pub fn remove(&mut self, store: &mut StateStore, group: usize, key: &[u8], due: i64) {
        store.put_ranged(&self.table, row(group, due, key).0, None);
        if self.heads.get(&group) == Some(&due) {
            self.stale.insert((due, group));
        }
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

    /// Read again the head of every key group that lost its head timer and whose head is at
    /// or before `by`, so that what is due by then is exact. One seek per such key group.
    /// Call it before anything is emitted, left for later or reported not due at `by`.
    pub fn refresh_until(&mut self, store: &StateStore, by: i64) -> Result<()> {
        // A head read again is exact, so a key group is read here once.
        while let Some(&(floor, group)) = self.stale.first()
            && floor <= by
        {
            self.stale.pop_first();
            self.read_head(store, group, Some(floor))?;
        }
        Ok(())
    }

    /// A reader of the timers due at `watermark` or before, from the first. Call
    /// [`Self::refresh_until`] with it first.
    pub fn reader(&self, watermark: i64) -> DueReader {
        debug_assert!(
            self.stale.first().is_none_or(|&(floor, _)| floor > watermark),
            "timers were read before their heads were refreshed"
        );
        DueReader {
            watermark,
            frontier: self.order.range(..=(watermark, usize::MAX)).copied().collect(),
            resume: None,
        }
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
/// number at a time. It holds one entry per key group still to read and no timer. The
/// timers must not change while it is read; a reader of the timers left after a change is
/// made again from [`Timers::reader`].
pub struct DueReader {
    watermark: i64,
    /// The next due time of each key group still to read, which is at or before the
    /// watermark.
    frontier: BTreeSet<(i64, usize)>,
    /// Where the first frontier entry's rows go on, when a read stopped in the middle.
    resume: Option<Vec<u8>>,
}

impl DueReader {
    /// The next `max` timers (fewer when the rest are fewer).
    pub fn next(&mut self, timers: &Timers, store: &StateStore, max: usize) -> Result<Vec<Timer>> {
        let mut out = Vec::new();
        while out.len() < max {
            let Some(&(due, group)) = self.frontier.first() else {
                break;
            };
            // All of one key group's timers due at one time are contiguous.
            let mut prefix = (group as u16).to_be_bytes().to_vec();
            prefix.extend_from_slice(&flip(due));
            let to = prefix_end(&prefix);
            let from = self.resume.take().unwrap_or_else(|| prefix.clone());
            let want = max - out.len();
            let rows = store.range_ranged(&timers.table, &from, to.as_deref(), want)?;
            for (row, value) in &rows {
                out.push(decode(row, value)?);
            }
            if rows.len() == want {
                let mut next = rows.last().expect("a full read has rows").0.clone();
                next.push(0);
                self.resume = Some(next);
                break;
            }
            self.frontier.pop_first();
            // The key group's next time, after this one.
            let beyond = to.unwrap_or_else(|| (group as u16 + 1).to_be_bytes().to_vec());
            let end = group_end(group);
            if let Some((row, value)) = store
                .range_ranged(&timers.table, &beyond, end.as_ref().map(|e| &e[..]), 1)?
                .first()
            {
                let next = decode(row, value)?;
                if next.due <= self.watermark {
                    self.frontier.insert((next.due, group));
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Offsets;

    fn store() -> (tempfile::TempDir, StateStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(dir.path()).unwrap();
        (dir, store)
    }

    fn all(timers: &Timers, store: &StateStore, watermark: i64, chunk: usize) -> Vec<Timer> {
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
    fn timers_come_out_in_due_time_then_key_group_then_key_order_however_they_are_read() {
        let (_dir, mut store) = store();
        let mut timers = Timers::new("t", 0..=MAX_KEY_GROUPS - 1);
        let rows = [
            (5, 10, 2),
            (5, 10, 1),
            (3, 10, 9),
            (7, 4, 1),
            (3, 12, 1),
            (0, -5, 3),
            (9, 30, 1),
        ];
        for (group, due, key) in rows {
            timers.put(&mut store, group, &[key], due);
        }
        let want = vec![
            timer(0, -5, 3),
            timer(7, 4, 1),
            timer(3, 10, 9),
            timer(5, 10, 1),
            timer(5, 10, 2),
            timer(3, 12, 1),
        ];
        for chunk in [1, 2, 3, 100] {
            assert_eq!(all(&timers, &store, 20, chunk), want, "chunk {chunk}");
        }
        assert_eq!(timers.next(), Some(-5));
        // Committed or pending makes no difference, and nor does a restart.
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        assert_eq!(all(&timers, &store, 20, 2), want);
        let mut fresh = Timers::new("t", 0..=MAX_KEY_GROUPS - 1);
        fresh.seed(&store).unwrap();
        assert_eq!(fresh.next(), Some(-5));
        assert_eq!(fresh.groups_with_timers(), 5);
        assert_eq!(all(&fresh, &store, 20, 2), want);
    }

    #[test]
    fn rescheduling_and_removing_keep_the_heads_exact() {
        let (_dir, mut store) = store();
        let mut timers = Timers::new("t", 0..=9);
        timers.put(&mut store, 1, b"a", 5);
        timers.put(&mut store, 1, b"b", 8);
        timers.put(&mut store, 2, b"c", 6);
        assert_eq!(timers.next(), Some(5));
        timers.reschedule(&mut store, 1, b"a", Some(5), Some(9));
        timers.refresh_until(&store, i64::MAX).unwrap();
        assert_eq!(timers.next(), Some(6), "group 2's head is now the earliest");
        timers.reschedule(&mut store, 2, b"c", Some(6), None);
        timers.refresh_until(&store, i64::MAX).unwrap();
        assert_eq!(timers.next(), Some(8));
        assert_eq!(timers.groups_with_timers(), 1);
        assert_eq!(
            all(&timers, &store, 100, 10),
            vec![
                Timer {
                    due: 8,
                    group: 1,
                    key: b"b".to_vec()
                },
                Timer {
                    due: 9,
                    group: 1,
                    key: b"a".to_vec()
                },
            ]
        );
        // A timer set after a head was lost and before the refresh is not lost.
        timers.remove(&mut store, 1, b"b", 8);
        timers.put(&mut store, 1, b"d", 7);
        assert_eq!(timers.next(), Some(7), "a timer below the removed head is the head");
        timers.refresh_until(&store, i64::MAX).unwrap();
        assert_eq!(timers.next(), Some(7));
    }

    #[test]
    fn a_read_holds_no_timer_and_reads_only_key_groups_whose_head_it_reached() {
        let (_dir, mut store) = store();
        let mut timers = Timers::new("t", 0..=MAX_KEY_GROUPS - 1);
        for group in 0..2000 {
            for key in 0..20u8 {
                timers.put(&mut store, group, &[key], 1000 + group as i64);
            }
        }
        // A far-off group's timers are never read for an earlier watermark.
        timers.put(&mut store, 5000, b"late", 1_000_000);
        let reader = timers.reader(1999);
        assert_eq!(reader.frontier.len(), 1000, "one entry per key group whose head is due");
        assert_eq!(all(&timers, &store, 1999, 7).len(), 1000 * 20);
    }

    #[test]
    fn a_key_longer_than_a_store_key_is_timed_and_removed() {
        let (_dir, mut store) = store();
        let mut timers = Timers::new("t", 0..=3);
        let long = vec![7; 100_000];
        let mut longer = long.clone();
        longer.push(1);
        timers.put(&mut store, 1, &long, 5);
        timers.put(&mut store, 1, &longer, 5);
        timers.put(&mut store, 1, &long[..10], 5);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        let got = all(&timers, &store, 10, 1);
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].key, long[..10]);
        assert!(got[1..].iter().any(|t| t.key == long) && got[1..].iter().any(|t| t.key == longer));
        timers.remove(&mut store, 1, &long, 5);
        timers.refresh_until(&store, i64::MAX).unwrap();
        assert_eq!(all(&timers, &store, 10, 10).len(), 2);
    }

    #[test]
    fn a_removed_head_is_a_lower_bound_until_a_watermark_reaches_it() {
        let (_dir, mut store) = store();
        let mut timers = Timers::new("t", 0..=3);
        timers.put(&mut store, 1, b"a", 5);
        timers.put(&mut store, 1, b"b", 20);
        timers.remove(&mut store, 1, b"a", 5);
        assert_eq!(timers.next(), Some(5), "nothing is read on a removal");
        // A watermark short of the bound reads nothing and finds nothing due.
        timers.refresh_until(&store, 4).unwrap();
        assert_eq!(all(&timers, &store, 4, 10), vec![]);
        assert_eq!(timers.next(), Some(5));
        // One that reaches it reads the head before anything is said to be due.
        timers.refresh_until(&store, 10).unwrap();
        assert_eq!(timers.next(), Some(20));
        assert_eq!(all(&timers, &store, 10, 10), vec![]);
        // A timer set below a bound lowers it.
        timers.remove(&mut store, 1, b"b", 20);
        timers.put(&mut store, 1, b"c", 7);
        assert_eq!(timers.next(), Some(7));
        timers.refresh_until(&store, 100).unwrap();
        assert_eq!(timers.next(), Some(7));
    }

    #[test]
    fn a_head_read_after_many_removals_is_one_read_of_the_store() {
        let (_dir, mut store) = store();
        let mut timers = Timers::new("t", 0..=3);
        for n in 0..1_000u32 {
            timers.put(&mut store, 1, &n.to_be_bytes(), 5);
        }
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        for n in 0..900u32 {
            timers.remove(&mut store, 1, &n.to_be_bytes(), 5);
        }
        let before = store.committed_reads();
        timers.refresh_until(&store, i64::MAX).unwrap();
        assert_eq!(store.committed_reads() - before, 1);
        assert_eq!(all(&timers, &store, 10, 7).len(), 100);
    }

    #[test]
    fn the_extreme_due_times_are_stored_in_order() {
        let (_dir, mut store) = store();
        let mut timers = Timers::new("t", 0..=3);
        for due in [i64::MAX - 1, i64::MIN, 0, -1] {
            timers.put(&mut store, 2, b"k", due);
        }
        let dues: Vec<i64> = all(&timers, &store, i64::MAX, 3).iter().map(|t| t.due).collect();
        assert_eq!(dues, vec![i64::MIN, -1, 0, i64::MAX - 1]);
    }
}
