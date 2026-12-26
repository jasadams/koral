//! A step's sort through the store: due timers put in the order of the result keys their
//! rows end in, so that a step's chunks are cut by result key without holding every due
//! key in memory.
//! A sort of at most 10,000 timers, about one chunk's work, stays in memory; only a larger
//! one goes through the store.
//!
//! The scratch table holds one row per due timer:
//!
//! ```text
//! key   = [result key, escaped][tag: 4 bytes][due time: 8 bytes, sign bit flipped][key group: 2 bytes][encoded key]
//! value = empty
//! ```
//!
//! The result key is written with each `0x00` as `0x00 0xFF` and ends with `0x00 0x01`,
//! which keeps the order of result keys and lets no key be a prefix of another. The tag says
//! which operator's timer it is (a join's step sorts the timers of all its sides together).
//! Rows of one result key therefore sort together, by operator and then in (due time, key
//! group, key) order, the order their timers have. A result key or encoded key too long for a store key is cut and followed by
//! its 16-byte XXH3 hash (the result key then ends with `0x00 0x02` and the hash), with the
//! whole encoded key as the value: rows of one result key stay together, and only keys that
//! share their first bytes come out in the order of their hashes. The table is not part of a
//! checkpoint: the timers table stays the only record of what is due.

use crate::state::{StateStore, key_hash};
use crate::timers::{Timer, flip, unflip};
use anyhow::{Result, anyhow, ensure};

/// How many scratch keys one read takes.
const PAGE: usize = 1_000;

/// How many rows a sort holds in memory before it goes through the store: about one
/// chunk's work, so a small sort costs no store I/O.
const HELD: usize = 10_000;

/// One step's sort: its rows, and where it has read to.
pub(crate) struct StepSort {
    table: String,
    /// The rows of a sort of at most `limit`, sorted before the first is handed out.
    held: Vec<(Vec<u8>, Vec<u8>)>,
    sorted: bool,
    limit: usize,
    /// The sort outgrew memory: all its rows are in the scratch table.
    spilled: bool,
    /// The first key not yet handed out.
    from: Vec<u8>,
}

/// The most bytes of an escaped result key, and of an encoded key, a row's key holds as they
/// are: together, with their hashes, the due time and the key group, within fjall's longest
/// key.
const MAX_ORDERED: usize = 32_000;

fn escape(out: &mut Vec<u8>, key: &[u8]) {
    let start = out.len();
    for &byte in key {
        let width = if byte == 0 { 2 } else { 1 };
        if out.len() - start + width > MAX_ORDERED {
            out.extend_from_slice(&[0, 2]);
            out.extend_from_slice(&key_hash(key));
            return;
        }
        out.push(byte);
        if byte == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0, 1]);
}

/// How many bytes of `row` are its escaped result key and what ends it.
fn result_len(row: &[u8]) -> Result<usize> {
    let mut at = 0;
    while at + 1 < row.len() {
        match (row[at], row[at + 1]) {
            (0, 1) => return Ok(at + 2),
            (0, 2) if at + 18 <= row.len() => return Ok(at + 18),
            (0, _) => at += 2,
            _ => at += 1,
        }
    }
    Err(anyhow!("a scratch row has no end of its result key"))
}

/// The row of the timer of operator `tag` whose rows end in the result `result`.
fn row_of(result: &[u8], tag: u32, timer: &Timer) -> (Vec<u8>, Vec<u8>) {
    let cut = &timer.key[..timer.key.len().min(MAX_ORDERED)];
    let mut key = Vec::with_capacity(result.len() + cut.len() + 12);
    escape(&mut key, result);
    key.extend_from_slice(&tag.to_be_bytes());
    key.extend_from_slice(&flip(timer.due));
    key.extend_from_slice(&(timer.group as u16).to_be_bytes());
    key.extend_from_slice(cut);
    if cut.len() == timer.key.len() {
        return (key, Vec::new());
    }
    key.extend_from_slice(&key_hash(&timer.key));
    (key, timer.key.clone())
}

fn timer_of(row: &[u8], value: &[u8]) -> Result<(u32, Timer)> {
    let rest = &row[result_len(row)?..];
    // A tag, a due time, a key group, and a key that may be empty.
    ensure!(rest.len() >= 14, "a scratch row is too short");
    let tag = u32::from_be_bytes(rest[..4].try_into().expect("four bytes"));
    let rest = &rest[4..];
    let due = unflip(rest[..8].try_into().expect("eight bytes"));
    let timer = Timer {
        due,
        group: u16::from_be_bytes([rest[8], rest[9]]) as usize,
        key: if value.is_empty() {
            rest[10..].to_vec()
        } else {
            value.to_vec()
        },
    };
    Ok((tag, timer))
}

impl StepSort {
    /// An empty sort, which uses the scratch table `table` if it outgrows memory.
    pub(crate) fn begin(table: String) -> StepSort {
        StepSort::holding(table, HELD)
    }

    /// An empty sort that holds at most `limit` rows in memory.
    fn holding(table: String, limit: usize) -> StepSort {
        StepSort {
            table,
            held: Vec::new(),
            sorted: false,
            limit,
            spilled: false,
            from: Vec::new(),
        }
    }

    /// Add due timers, each with the key of the result its rows end in. All are added
    /// before the first is handed out.
    pub(crate) fn add<'a>(
        &mut self,
        store: &StateStore,
        tag: u32,
        rows: impl Iterator<Item = (&'a [u8], &'a Timer)>,
    ) -> Result<()> {
        let mut rows: Vec<_> = rows.map(|(result, timer)| row_of(result, tag, timer)).collect();
        if !self.spilled {
            if self.held.len() + rows.len() <= self.limit {
                self.held.append(&mut rows);
                return Ok(());
            }
            // What an earlier step left under this name goes first.
            store.clear_scratch(&self.table)?;
            store.put_scratch(&self.table, &std::mem::take(&mut self.held))?;
            self.spilled = true;
        }
        store.put_scratch(&self.table, &rows)
    }

    /// The next rows from `from` on, in key order.
    fn page(&self, store: &StateStore) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if self.spilled {
            return store.scan_scratch(&self.table, &self.from, PAGE);
        }
        let at = self.held.partition_point(|(key, _)| key < &self.from);
        Ok(self.held[at..].iter().take(PAGE).cloned().collect())
    }

    /// The next at most `limit` timers, in the order of their result keys and ending where
    /// a result key ends. Only a result key with more than `limit` of them is split, and it
    /// comes out `limit` at a time. Empty when all have been handed out.
    pub(crate) fn next(&mut self, store: &StateStore, limit: usize) -> Result<Vec<(u32, Timer)>> {
        if !self.spilled && !self.sorted {
            self.held.sort_unstable();
            self.sorted = true;
        }
        let mut out = Vec::new();
        // The result key the last row taken belongs to, where its rows start in `out` and
        // the first of them.
        let mut current: Vec<u8> = Vec::new();
        let mut start = 0;
        let mut first: Vec<u8> = Vec::new();
        loop {
            let page = self.page(store)?;
            if page.is_empty() {
                return Ok(out);
            }
            for (row, value) in &page {
                let result = &row[..result_len(row)?];
                let new_key = result != current.as_slice();
                if out.len() >= limit {
                    // A result key that did not fit goes to the next chunk whole, unless it
                    // alone fills this one.
                    if new_key || start == 0 {
                        self.from = row.clone();
                    } else {
                        self.from = first;
                        out.truncate(start);
                    }
                    return Ok(out);
                }
                if new_key {
                    current.clear();
                    current.extend_from_slice(result);
                    start = out.len();
                    first.clear();
                    first.extend_from_slice(row);
                }
                out.push(timer_of(row, value)?);
            }
            self.from = page.last().expect("a page with rows").0.clone();
            self.from.push(0);
        }
    }

    /// Drop the sort's rows.
    pub(crate) fn finish(self, store: &StateStore) -> Result<()> {
        if self.spilled {
            store.clear_scratch(&self.table)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn untagged(rows: Result<Vec<(u32, Timer)>>) -> Vec<Timer> {
        rows.unwrap().into_iter().map(|(_, timer)| timer).collect()
    }

    fn timer(due: i64, group: usize, key: &[u8]) -> Timer {
        Timer {
            due,
            group,
            key: key.to_vec(),
        }
    }

    #[test]
    fn timers_come_out_by_result_key_and_in_timer_order_within_one() {
        // Through the store, and held in memory.
        for limit in [0, HELD] {
            let dir = tempfile::tempdir().unwrap();
            let store = StateStore::open(dir.path()).unwrap();
            let mut sort = StepSort::holding("t".to_string(), limit);
            // Result keys that are prefixes of each other and hold the escaped bytes.
            let rows: Vec<(&[u8], Timer)> = vec![
                (b"b", timer(1, 0, b"z")),
                (b"a\0\x01", timer(9, 1, b"c")),
                (b"a", timer(5, 7, b"y")),
                (b"a\0", timer(2, 3, b"x")),
                (b"a", timer(-5, 9, b"w")),
                (b"a", timer(5, 2, b"v")),
            ];
            sort.add(&store, 0, rows.iter().map(|(result, timer)| (*result, timer)))
                .unwrap();
            // "a" has more than a chunk, so it is split; the rest keep their keys whole.
            assert_eq!(
                untagged(sort.next(&store, 2)),
                vec![timer(-5, 9, b"w"), timer(5, 2, b"v")]
            );
            assert_eq!(
                untagged(sort.next(&store, 2)),
                vec![timer(5, 7, b"y"), timer(2, 3, b"x")]
            );
            assert_eq!(
                untagged(sort.next(&store, 2)),
                vec![timer(9, 1, b"c"), timer(1, 0, b"z")]
            );
            assert_eq!(untagged(sort.next(&store, 2)), vec![]);
            // A result key with more rows than a page is whole where it fits a chunk, and
            // comes out a chunk at a time where it does not.
            let many: Vec<Timer> = (0..PAGE as i64 * 2 + 3).map(|due| timer(due, 0, b"k")).collect();
            for (chunk, sizes) in [(many.len(), vec![many.len()]), (PAGE, vec![PAGE, PAGE, 3])] {
                let mut sort = StepSort::holding("t".to_string(), limit);
                sort.add(&store, 0, many.iter().map(|t| (&b"r"[..], t))).unwrap();
                let mut got = Vec::new();
                for size in sizes {
                    let next = untagged(sort.next(&store, chunk));
                    assert_eq!(next.len(), size);
                    got.extend(next);
                }
                assert_eq!(got, many);
                assert_eq!(untagged(sort.next(&store, chunk)), vec![]);
                sort.finish(&store).unwrap();
                assert!(store.scan_scratch("t", &[], 10).unwrap().is_empty());
            }
        }
    }

    #[test]
    fn a_chunk_takes_at_most_its_limit_and_splits_only_a_key_that_does_not_fit_one() {
        const CHUNK: usize = 10;
        // Keys of uneven size, in key order, with one that does not fit a chunk.
        let sizes = [3, 4, 5, 10, 1, 25, 2, 9, 10, 11, 1];
        for limit in [0, HELD] {
            let dir = tempfile::tempdir().unwrap();
            let store = StateStore::open(dir.path()).unwrap();
            let mut sort = StepSort::holding("t".to_string(), limit);
            let rows: Vec<([u8; 1], Timer)> = sizes
                .iter()
                .enumerate()
                .flat_map(|(key, &n)| (0..n).map(move |due| ([key as u8], timer(due, 0, &[key as u8]))))
                .collect();
            sort.add(&store, 0, rows.iter().map(|(result, timer)| (&result[..], timer)))
                .unwrap();
            let mut chunks = Vec::new();
            loop {
                let next = untagged(sort.next(&store, CHUNK));
                if next.is_empty() {
                    break;
                }
                assert!(next.len() <= CHUNK, "a chunk of {}", next.len());
                chunks.push(next);
            }
            for (key, &n) in sizes.iter().enumerate() {
                let holding = chunks
                    .iter()
                    .filter(|chunk| chunk.iter().any(|t| t.key == [key as u8]))
                    .count();
                if n as usize <= CHUNK {
                    assert_eq!(holding, 1, "key {key} of {n} timers is split");
                }
            }
            let got: Vec<Timer> = chunks.into_iter().flatten().collect();
            assert_eq!(got, rows.into_iter().map(|(_, t)| t).collect::<Vec<_>>());
        }
    }

    #[test]
    fn the_empty_key_of_a_window_with_no_key_sorts_held_and_through_the_store() {
        for limit in [0, HELD] {
            let dir = tempfile::tempdir().unwrap();
            let store = StateStore::open(dir.path()).unwrap();
            let mut sort = StepSort::holding("t".to_string(), limit);
            let rows = [timer(5, 7, b""), timer(3, 7, b"")];
            sort.add(&store, 0, rows.iter().map(|t| (&b"r"[..], t))).unwrap();
            assert_eq!(untagged(sort.next(&store, 2)), vec![timer(3, 7, b""), timer(5, 7, b"")]);
            sort.finish(&store).unwrap();
        }
    }

    #[test]
    fn keys_longer_than_a_store_key_stay_whole_and_together() {
        // Through the store, and held in memory.
        for limit in [0, HELD] {
            let dir = tempfile::tempdir().unwrap();
            let store = StateStore::open(dir.path()).unwrap();
            let mut sort = StepSort::holding("t".to_string(), limit);
            let result = vec![0; 100_000];
            let mut other = result.clone();
            other.push(3);
            let long = vec![5; 100_000];
            let rows = [
                (&result[..], timer(1, 0, &long)),
                (&other[..], timer(1, 0, b"a")),
                (&result[..], timer(2, 0, b"b")),
                (&b"z"[..], timer(1, 0, b"c")),
            ];
            sort.add(&store, 0, rows.iter().map(|(result, timer)| (*result, timer)))
                .unwrap();
            let mut got = Vec::new();
            loop {
                let next = untagged(sort.next(&store, 2));
                if next.is_empty() {
                    break;
                }
                got.push(next);
            }
            // The longer result key sorts first (its hash stands for what a store key cannot
            // hold); the key of two timers does not fit beside it and keeps to a chunk of
            // its own.
            assert_eq!(
                got,
                vec![
                    vec![timer(1, 0, b"a")],
                    vec![timer(1, 0, &long), timer(2, 0, b"b")],
                    vec![timer(1, 0, b"c")],
                ]
            );
        }
    }

    #[test]
    fn rows_held_in_memory_move_to_the_store_when_a_later_add_outgrows_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(dir.path()).unwrap();
        let mut sort = StepSort::holding("t".to_string(), 2);
        for rows in [
            vec![(&b"c"[..], timer(1, 0, b"k3")), (&b"a"[..], timer(1, 0, b"k1"))],
            vec![(&b"b"[..], timer(1, 0, b"k2")), (&b"a"[..], timer(2, 0, b"k0"))],
        ] {
            sort.add(&store, 0, rows.iter().map(|(result, timer)| (*result, timer)))
                .unwrap();
        }
        assert_eq!(store.scan_scratch("t", &[], 10).unwrap().len(), 4);
        assert_eq!(
            untagged(sort.next(&store, 10)),
            vec![
                timer(1, 0, b"k1"),
                timer(2, 0, b"k0"),
                timer(1, 0, b"k2"),
                timer(1, 0, b"k3")
            ]
        );
        sort.finish(&store).unwrap();
    }

    #[test]
    fn a_sort_that_fits_in_memory_writes_nothing_to_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(dir.path()).unwrap();
        let mut sort = StepSort::begin("t".to_string());
        let rows = [(&b"a"[..], timer(1, 0, b"k"))];
        sort.add(&store, 0, rows.iter().map(|(result, timer)| (*result, timer)))
            .unwrap();
        assert!(store.scan_scratch("t", &[], 10).unwrap().is_empty());
        assert_eq!(untagged(sort.next(&store, 2)), vec![timer(1, 0, b"k")]);
        sort.finish(&store).unwrap();
    }

    #[test]
    fn opening_the_store_drops_the_scratch_tables() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(dir.path()).unwrap();
        store.put_scratch("t", &[(b"k".to_vec(), Vec::new())]).unwrap();
        drop(store);
        let store = StateStore::open(dir.path()).unwrap();
        assert!(store.scan_scratch("t", &[], 10).unwrap().is_empty());
    }
}
