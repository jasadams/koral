#![forbid(unsafe_code)]
use koral_state_api::{Capture, State};
use koral_types::Result;
use rocksdb::{BlockBasedOptions, Cache, DB, Options, WriteBufferManager, checkpoint::Checkpoint};
use serde::{Deserialize, Serialize};
use std::path::Path;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    pub cache_bytes: usize,
    pub write_buffer_bytes: usize,
    pub max_open_files: i32,
    pub background_jobs: i32,
    pub request_bytes: usize,
}
impl Default for Budget {
    fn default() -> Self {
        Self {
            cache_bytes: 8 * 1024 * 1024,
            write_buffer_bytes: 8 * 1024 * 1024,
            max_open_files: 64,
            background_jobs: 2,
            request_bytes: 131072,
        }
    }
}
pub struct Rocks {
    db: DB,
    _cache: Cache,
    _write_buffers: WriteBufferManager,
    budget: Budget,
}
impl Rocks {
    pub fn open(path: &Path, budget: Budget) -> Result<Self> {
        if budget.cache_bytes < 1024 * 1024
            || budget.write_buffer_bytes < 2 * 1024 * 1024
            || budget.max_open_files < 16
            || !(1..=4).contains(&budget.background_jobs)
            || budget.request_bytes == 0
        {
            return Err("invalid backend budget".into());
        }
        let cache = Cache::new_lru_cache(budget.cache_bytes);
        let mut table = BlockBasedOptions::default();
        table.set_block_cache(&cache);
        table.set_cache_index_and_filter_blocks(true);
        let mut options = Options::default();
        options.create_if_missing(true);
        options.set_block_based_table_factory(&table);
        options.set_write_buffer_size(budget.write_buffer_bytes / 2);
        options.set_max_write_buffer_number(2);
        options.set_max_open_files(budget.max_open_files);
        options.set_max_background_jobs(budget.background_jobs);
        let write_buffers =
            WriteBufferManager::new_write_buffer_manager(budget.write_buffer_bytes, true);
        options.set_write_buffer_manager(&write_buffers);
        let db = DB::open(&options, path)?;
        Ok(Self {
            db,
            _cache: cache,
            _write_buffers: write_buffers,
            budget,
        })
    }
    pub fn restore(snapshot: &Path, destination: &Path, budget: Budget) -> Result<Self> {
        if destination.exists() {
            return Err("fresh restore directory required".into());
        }
        std::fs::create_dir(destination)?;
        for entry in std::fs::read_dir(snapshot)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                return Err("unexpected snapshot entry".into());
            }
            if entry.file_name() == "manifest.json" {
                continue;
            }
            std::fs::copy(entry.path(), destination.join(entry.file_name()))?;
        }
        Self::open(destination, budget)
    }
}
impl State for Rocks {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if key.len() > self.budget.request_bytes {
            return Err("state read request bound exceeded".into());
        }
        let value = self.db.get_pinned(key)?;
        if value
            .as_ref()
            .is_some_and(|v| v.len() > self.budget.request_bytes)
        {
            return Err("stored value bound exceeded".into());
        }
        Ok(value.map(|v| v.to_vec()))
    }
    fn replace(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if key
            .len()
            .checked_add(value.len())
            .ok_or("state request overflow")?
            > self.budget.request_bytes
        {
            return Err("state write request bound exceeded".into());
        }
        self.db.put(key, value)?;
        Ok(())
    }
}
impl Capture for Rocks {
    fn capture(&mut self, path: &Path) -> Result<()> {
        self.db.flush()?;
        Checkpoint::new(&self.db)?.create_checkpoint(path)?;
        Ok(())
    }
}
