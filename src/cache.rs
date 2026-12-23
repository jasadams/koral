//! The keyed cache of an operator's state: the entries (one per key) held in memory while
//! in use, with the rest in the state store. Used by GROUP BY and by the window operators.
//!
//! An entry is loaded on first use and numbered (a number is reused once its entry leaves
//! memory). An entry is *changed* from its first change until the operator writes it at a
//! checkpoint, and only unchanged entries can be dropped: the least recently used of them
//! leave as a new batch begins while the cache holds more than its capacity.
//!
//! The capacity bounds the changed entries too. At half of it a checkpoint is asked for
//! ([`KeyedCache::over_capacity`]); at all of it the instance takes no more input until a
//! checkpoint has written them ([`KeyedCache::full`]). The capacity is checked between
//! batches, so the cache holds at most the capacity and one batch's keys.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;

/// No entry.
const NONE: u32 = u32::MAX;

struct Entry<K, V> {
    key: K,
    value: V,
    /// Changed since the last checkpoint.
    dirty: bool,
    /// The batch that last used it: the batch in progress drops none it uses.
    used: u64,
    /// Its neighbours among the unchanged entries, least recently used first.
    before: u32,
    after: u32,
}

/// Entries by key, numbered, with a capacity.
pub struct KeyedCache<K, V> {
    entries: Vec<Option<Entry<K, V>>>,
    free: Vec<u32>,
    ids: HashMap<K, u32, foldhash::fast::RandomState>,
    /// The entries changed since the last checkpoint. A number may be in it whose entry
    /// has left memory since.
    dirty: Vec<u32>,
    /// By number: whether it is in `dirty`, which lists each once however often its
    /// entry leaves and another takes the number.
    listed: Vec<bool>,
    /// How many entries in memory are changed.
    changed: usize,
    /// The unchanged entries' list: the least and most recently used.
    oldest: u32,
    newest: u32,
    batches: u64,
    capacity: usize,
}

impl<K: Hash + Eq + Clone, V> KeyedCache<K, V> {
    pub fn new(capacity: usize) -> Self {
        KeyedCache {
            entries: Vec::new(),
            free: Vec::new(),
            ids: HashMap::default(),
            dirty: Vec::new(),
            listed: Vec::new(),
            changed: 0,
            oldest: NONE,
            newest: NONE,
            batches: 0,
            capacity,
        }
    }

    pub fn set_capacity(&mut self, capacity: usize) {
        self.capacity = capacity;
    }

    /// A new batch begins: entries it uses are the most recently used, and unchanged
    /// entries beyond the capacity leave.
    pub fn begin_batch(&mut self) {
        self.batches += 1;
        self.trim();
    }

    /// The number of the entry for `key`, if it is in memory.
    pub fn id_of<Q>(&self, key: &Q) -> Option<u32>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.ids.get(key).copied()
    }

    /// Put an entry in memory, unchanged and as used by the batch in progress.
    pub fn insert(&mut self, key: K, value: V) -> u32 {
        let entry = Entry {
            key: key.clone(),
            value,
            dirty: false,
            used: self.batches,
            before: NONE,
            after: NONE,
        };
        let id = match self.free.pop() {
            Some(id) => {
                self.entries[id as usize] = Some(entry);
                id
            }
            None => {
                self.entries.push(Some(entry));
                self.listed.push(false);
                (self.entries.len() - 1) as u32
            }
        };
        self.link(id);
        let old = self.ids.insert(key, id);
        debug_assert!(old.is_none(), "an entry was inserted twice");
        id
    }

    fn entry(&mut self, id: u32) -> &mut Entry<K, V> {
        self.entries[id as usize].as_mut().expect("an entry in memory")
    }

    /// Add an unchanged entry to the list as the most recently used.
    fn link(&mut self, id: u32) {
        let newest = self.newest;
        let entry = self.entry(id);
        (entry.before, entry.after) = (newest, NONE);
        match newest {
            NONE => self.oldest = id,
            newest => self.entry(newest).after = id,
        }
        self.newest = id;
    }

    /// Take an unchanged entry out of the list.
    fn unlink(&mut self, id: u32) {
        let entry = self.entry(id);
        let (before, after) = (entry.before, entry.after);
        match before {
            NONE => self.oldest = after,
            before => self.entry(before).after = after,
        }
        match after {
            NONE => self.newest = before,
            after => self.entry(after).before = before,
        }
    }

    pub fn get(&self, id: u32) -> &V {
        &self.entries[id as usize].as_ref().expect("an entry in memory").value
    }

    /// The entry for editing. Call [`Self::touch`] if it changed: an unchanged entry may
    /// be dropped, and is read back from the store.
    pub fn get_mut(&mut self, id: u32) -> &mut V {
        &mut self.entry(id).value
    }

    /// Mark an entry as used by this batch.
    pub fn used(&mut self, id: u32) {
        let batches = self.batches;
        let entry = self.entry(id);
        entry.used = batches;
        if !entry.dirty && self.newest != id {
            self.unlink(id);
            self.link(id);
        }
    }

    /// Mark an entry as used by this batch and changed since the last checkpoint.
    pub fn touch(&mut self, id: u32) {
        let batches = self.batches;
        let entry = self.entry(id);
        entry.used = batches;
        if !entry.dirty {
            self.unlink(id);
            self.entry(id).dirty = true;
            self.changed += 1;
            if !std::mem::replace(&mut self.listed[id as usize], true) {
                self.dirty.push(id);
            }
        }
    }

    /// The entries changed since the last checkpoint (those still in memory), which are no
    /// longer marked as changed: the caller writes them all.
    pub fn take_dirty(&mut self) -> Vec<u32> {
        let mut dirty = std::mem::take(&mut self.dirty);
        for &id in &dirty {
            self.listed[id as usize] = false;
        }
        dirty.retain(|&id| match self.entries[id as usize].as_mut() {
            Some(entry) if entry.dirty => {
                entry.dirty = false;
                self.link(id);
                true
            }
            _ => false,
        });
        self.changed = 0;
        dirty
    }

    /// Drop an entry from memory (it is saved, or has nothing to save).
    pub fn remove(&mut self, id: u32) -> V {
        if self.entry(id).dirty {
            self.changed -= 1;
        } else {
            self.unlink(id);
        }
        let entry = self.entries[id as usize].take().expect("an entry in memory");
        self.ids.remove(&entry.key);
        self.free.push(id);
        entry.value
    }

    /// Drop the least recently used unchanged entries beyond the capacity, keeping those
    /// the batch in progress has used.
    fn trim(&mut self) {
        while self.ids.len() > self.capacity && self.oldest != NONE {
            let oldest = self.oldest;
            if self.entry(oldest).used == self.batches {
                break;
            }
            self.remove(oldest);
        }
    }

    /// Changed entries are at half the capacity or more: a checkpoint is due.
    pub fn over_capacity(&self) -> bool {
        self.changed > 0 && self.changed >= self.capacity / 2
    }

    /// Changed entries are at the capacity: no more input until a checkpoint.
    pub fn full(&self) -> bool {
        self.changed > 0 && self.changed >= self.capacity
    }

    /// Entries in memory.
    pub fn len(&self) -> usize {
        self.ids.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(cache: &KeyedCache<u32, &str>) -> Vec<u32> {
        (0..100).filter(|key| cache.id_of(key).is_some()).collect()
    }

    #[test]
    fn unchanged_entries_beyond_the_capacity_leave_least_recently_used_first_as_a_batch_begins() {
        let mut cache: KeyedCache<u32, &str> = KeyedCache::new(2);
        cache.begin_batch();
        let a = cache.insert(1, "a");
        let b = cache.insert(2, "b");
        cache.begin_batch();
        cache.insert(3, "c");
        cache.used(a);
        assert_eq!(held(&cache), vec![1, 2, 3], "nothing leaves inside a batch");
        cache.begin_batch();
        assert_eq!(held(&cache), vec![1, 3]);
        assert_eq!(cache.insert(4, "d"), b, "the dropped entry's number is reused");
        cache.set_capacity(0);
        cache.begin_batch();
        assert_eq!((cache.len(), held(&cache)), (0, vec![]));
    }

    #[test]
    fn changed_entries_stay_until_they_are_taken_and_are_what_the_capacity_bounds() {
        let mut cache: KeyedCache<u32, &str> = KeyedCache::new(4);
        cache.begin_batch();
        let ids: Vec<u32> = (0..6).map(|key| cache.insert(key, "x")).collect();
        cache.touch(ids[0]);
        assert!(!cache.over_capacity() && !cache.full());
        cache.touch(ids[1]);
        cache.touch(ids[1]);
        assert!(cache.over_capacity() && !cache.full());
        cache.touch(ids[2]);
        cache.touch(ids[3]);
        assert!(cache.full());
        cache.begin_batch();
        assert_eq!(held(&cache), vec![0, 1, 2, 3], "only unchanged entries left");
        // A changed entry that is removed is no longer counted, and its number's next
        // entry is taken once.
        cache.remove(ids[3]);
        assert!(!cache.full());
        let again = cache.insert(9, "y");
        assert_eq!(again, ids[3]);
        cache.touch(again);
        cache.insert(10, "z");
        assert_eq!(cache.take_dirty(), vec![ids[0], ids[1], ids[2], again]);
        assert!(!cache.over_capacity() && !cache.full());
        assert!(cache.take_dirty().is_empty());
        cache.begin_batch();
        assert_eq!(cache.len(), 4);
    }

    /// Entries that are changed, removed and replaced again and again between two
    /// checkpoints take no more room than the entries there are at once.
    #[test]
    fn a_number_reused_many_times_is_listed_once() {
        let mut cache: KeyedCache<u32, &str> = KeyedCache::new(4);
        cache.begin_batch();
        for key in 0..1_000 {
            let id = cache.insert(key, "x");
            cache.touch(id);
            cache.remove(id);
        }
        assert_eq!(cache.dirty.len(), 1);
        let id = cache.insert(1_000, "y");
        cache.touch(id);
        assert_eq!(cache.take_dirty(), vec![id]);
        cache.touch(id);
        assert_eq!(cache.take_dirty(), vec![id], "it is listed again after a checkpoint");
    }
}
