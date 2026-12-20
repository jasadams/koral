//! The keyed cache of an operator's state: the entries (one per key) held in memory while
//! in use, with the rest in the state store. Used by GROUP BY and by the window operators.
//!
//! An entry is loaded on first use and numbered (a number is reused once its entry leaves
//! memory). Entries changed since the last checkpoint are written by the operator at the
//! checkpoint, and then, beyond the cache's capacity, the least recently used are dropped
//! ([`KeyedCache::trim`]). When more entries are in memory than the capacity
//! ([`KeyedCache::over_capacity`]), the job checkpoints early.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;

struct Entry<K, V> {
    key: K,
    value: V,
    /// Changed since the last checkpoint.
    dirty: bool,
    /// The batch that last used it, for eviction.
    used: u64,
}

/// Entries by key, numbered, with a capacity.
pub struct KeyedCache<K, V> {
    entries: Vec<Option<Entry<K, V>>>,
    free: Vec<u32>,
    ids: HashMap<K, u32, foldhash::fast::RandomState>,
    /// The entries changed since the last checkpoint.
    dirty: Vec<u32>,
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
            batches: 0,
            capacity,
        }
    }

    pub fn set_capacity(&mut self, capacity: usize) {
        self.capacity = capacity;
    }

    /// A new batch begins: entries it uses are the most recently used.
    pub fn begin_batch(&mut self) {
        self.batches += 1;
    }

    /// The number of the batch in progress.
    pub fn batch(&self) -> u64 {
        self.batches
    }

    /// The number of the entry for `key`, if it is in memory.
    pub fn id_of<Q>(&self, key: &Q) -> Option<u32>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.ids.get(key).copied()
    }

    /// Put an entry in memory, as used by the batch in progress.
    pub fn insert(&mut self, key: K, value: V) -> u32 {
        let entry = Entry {
            key: key.clone(),
            value,
            dirty: false,
            used: self.batches,
        };
        let id = match self.free.pop() {
            Some(id) => {
                self.entries[id as usize] = Some(entry);
                id
            }
            None => {
                self.entries.push(Some(entry));
                (self.entries.len() - 1) as u32
            }
        };
        let old = self.ids.insert(key, id);
        debug_assert!(old.is_none(), "an entry was inserted twice");
        id
    }

    pub fn get(&self, id: u32) -> &V {
        &self.entries[id as usize].as_ref().expect("an entry in memory").value
    }

    /// The entry for editing. Call [`Self::touch`] if it changed.
    pub fn get_mut(&mut self, id: u32) -> &mut V {
        &mut self.entries[id as usize].as_mut().expect("an entry in memory").value
    }

    pub fn key(&self, id: u32) -> &K {
        &self.entries[id as usize].as_ref().expect("an entry in memory").key
    }

    /// Mark an entry as used by this batch.
    pub fn used(&mut self, id: u32) {
        let batches = self.batches;
        self.entries[id as usize].as_mut().expect("an entry in memory").used = batches;
    }

    /// Mark an entry as used by this batch and changed since the last checkpoint.
    pub fn touch(&mut self, id: u32) {
        let batches = self.batches;
        let entry = self.entries[id as usize].as_mut().expect("an entry in memory");
        entry.used = batches;
        if !entry.dirty {
            entry.dirty = true;
            self.dirty.push(id);
        }
    }

    /// The entries changed since the last checkpoint, which are no longer marked as changed.
    pub fn take_dirty(&mut self) -> Vec<u32> {
        let dirty = std::mem::take(&mut self.dirty);
        for &id in &dirty {
            if let Some(entry) = self.entries[id as usize].as_mut() {
                entry.dirty = false;
            }
        }
        dirty
    }

    /// Drop an entry from memory (it is saved, or has nothing to save).
    pub fn remove(&mut self, id: u32) -> V {
        let entry = self.entries[id as usize].take().expect("an entry in memory");
        self.ids.remove(&entry.key);
        self.free.push(id);
        entry.value
    }

    /// Drop the least recently used entries beyond the capacity; every entry is saved at
    /// this point. Returns the entries dropped.
    pub fn trim(&mut self) -> Vec<(K, V)> {
        let mut dropped = Vec::new();
        if self.capacity == 0 {
            for entry in self.entries.drain(..).flatten() {
                dropped.push((entry.key, entry.value));
            }
            self.free.clear();
            self.ids.clear();
        } else if self.ids.len() > self.capacity {
            let mut used: Vec<u64> = self.entries.iter().flatten().map(|e| e.used).collect();
            let cut = used.len() - self.capacity;
            let (_, threshold, _) = used.select_nth_unstable(cut);
            let threshold = *threshold;
            let mut over = self.ids.len() - self.capacity;
            for id in 0..self.entries.len() {
                if over == 0 {
                    break;
                }
                if self.entries[id].as_ref().is_some_and(|e| e.used <= threshold) {
                    let entry = self.entries[id].take().expect("checked");
                    self.ids.remove(&entry.key);
                    self.free.push(id as u32);
                    dropped.push((entry.key, entry.value));
                    over -= 1;
                }
            }
        }
        dropped
    }

    /// More entries are in memory than the capacity: a checkpoint is due.
    pub fn over_capacity(&self) -> bool {
        self.ids.len() > self.capacity
    }

    /// Entries in memory.
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    /// Every entry in memory.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.entries.iter().flatten().map(|e| (&e.key, &e.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_least_recently_used_entries_beyond_the_capacity_are_dropped_and_numbers_are_reused() {
        let mut cache: KeyedCache<u32, &str> = KeyedCache::new(2);
        cache.begin_batch();
        let a = cache.insert(1, "a");
        let b = cache.insert(2, "b");
        cache.begin_batch();
        let c = cache.insert(3, "c");
        cache.begin_batch();
        cache.touch(a);
        assert!(cache.over_capacity());
        assert_eq!(cache.take_dirty(), vec![a]);
        assert!(cache.take_dirty().is_empty());
        let dropped = cache.trim();
        assert_eq!(dropped, vec![(2, "b")]);
        assert_eq!(cache.id_of(&2), None);
        assert_eq!((cache.id_of(&1), cache.id_of(&3)), (Some(a), Some(c)));
        assert_eq!(cache.insert(4, "d"), b, "the dropped entry's number is reused");
        assert_eq!(cache.len(), 3);
        cache.set_capacity(0);
        assert_eq!(cache.trim().len(), 3);
        assert_eq!(cache.len(), 0);
    }
}
