//! The state store's storage engine: every fjall call lives here.
//!
//! Each state table `T` is two keyspaces: `state/T` holds rows under the 16-byte
//! XXH3-128 hash of their encoded key, and `keys/T` holds each hash to its encoded key
//! exactly while the row exists. Rows are therefore stored in hash order; the real key
//! order `scan` returns comes from sorting in memory. A ranged table `T` is one keyspace,
//! `ranged/T`, holding each row under the key it is given, in key order, so a key-group
//! range reads and writes only that range.
//!
//! A scratch table `T` is one keyspace, `scratch/T`, that a step sorts through: it holds
//! nothing a restart needs, is written outside checkpoints without a sync, and every
//! scratch table is dropped when the store is opened.
//!
//! A checkpoint writes each changed row and its saved real key in one atomic
//! cross-keyspace batch, synced before it returns; the key is written unconditionally like
//! the row, since a blind write is cheaper than probing whether it already exists.

use anyhow::{Context, Result, anyhow, bail};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, OwnedWriteBatch, PersistMode, Readable};
use std::collections::HashMap;
use std::fmt::Display;
use std::fs::File;
use std::path::Path;
use std::sync::Mutex;
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};

use super::options::StateStoreOptions;
use super::{Offsets, key_hash};

pub(super) type Hash = [u8; 16];

/// Whether `name` is a state, key or ranged keyspace.
fn holds_state(name: &str) -> bool {
    [STATE_PREFIX, KEYS_PREFIX, RANGED_PREFIX]
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// The configuration fjall stored with an existing keyspace and uses for it.
///
/// This reads `KeyspaceInner::config`, a `#[doc(hidden)]` public field that is fjall's
/// internal state, at the pinned fjall 3.1.13 (`keyspace/mod.rs`); it is the only such
/// access, so an upgrade that moves it fails to compile here.
fn stored_options(keyspace: &Keyspace) -> &KeyspaceCreateOptions {
    &keyspace.config
}

/// What a checkpoint writes. Rows are real encoded keys: `None` deletes.
pub(super) struct Changes<'a> {
    /// The rows of every writer: one overlay per instance, which never share a key.
    pub rows: Vec<&'a super::Rows>,
    /// The rows of the ranged tables, one set per writer, which never share a key.
    pub ranged: Vec<&'a super::RangedRows>,
    pub offsets: &'a Offsets,
    pub layouts: &'a HashMap<String, String>,
    pub meta: &'a [(String, Vec<u8>)],
    /// Meta keys to delete: what an earlier checkpoint stored and no longer needs.
    pub meta_removed: &'a [String],
}

/// The store database; in tests, every read through it is counted.
#[cfg(test)]
struct Db {
    inner: Database,
    reads: AtomicU64,
}

#[cfg(test)]
impl Db {
    fn keyspace_exists(&self, name: &str) -> bool {
        self.inner.keyspace_exists(name)
    }

    fn keyspace(&self, name: &str, create_options: impl FnOnce() -> KeyspaceCreateOptions) -> fjall::Result<Keyspace> {
        self.inner.keyspace(name, create_options)
    }

    fn list_keyspace_names(&self) -> Vec<String> {
        self.inner
            .list_keyspace_names()
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    fn snapshot(&self) -> fjall::Snapshot {
        self.note_read();
        self.inner.snapshot()
    }

    fn batch(&self) -> OwnedWriteBatch {
        self.inner.batch()
    }

    fn delete_keyspace(&self, keyspace: Keyspace) -> fjall::Result<()> {
        self.inner.delete_keyspace(keyspace)
    }

    fn persist(&self, mode: PersistMode) -> fjall::Result<()> {
        self.inner.persist(mode)
    }

    fn note_read(&self) {
        self.reads.fetch_add(1, Ordering::Relaxed);
    }

    fn reads(&self) -> u64 {
        self.reads.load(Ordering::Relaxed)
    }
}

#[cfg(not(test))]
type Db = Database;

#[cfg(test)]
fn wrap_db(db: Database) -> Db {
    Db {
        inner: db,
        reads: AtomicU64::new(0),
    }
}

pub(super) struct Engine {
    db: Db,
    /// The per-keyspace settings new keyspaces are created with.
    options: StateStoreOptions,
    /// What commits remember. Instances read the engine from their own threads while the
    /// coordinator commits, one commit at a time.
    commits: Mutex<Commits>,
}

#[derive(Default)]
struct Commits {
    /// Bytes written per keyspace since its last memtable rotation, so a keyspace's
    /// active memtable stays about [`ROTATE_BYTES`] (see its doc for the approximation).
    pending: HashMap<String, u64>,
}

/// About how many bytes a keyspace may take between memtable rotations. fjall's
/// defaults (a 64 MiB memtable per keyspace and no total write-buffer cap) let a job with
/// many keyspaces hold a gigabyte or more; an Arcstream profile job's store grew by
/// ~0.3 GiB after warm-up that way. Rotating a keyspace's memtable once its writes since
/// the last rotation reach this bound seals it, so each one holds a bounded amount of
/// unflushed data; rotating every checkpoint regardless is unnecessarily expensive (a
/// small L0 file and syncs per keyspace per checkpoint). The rotation runs after the
/// commit that crosses the bound, so an active memtable holds about this much plus that
/// commit's writes (and a recovered one after a restart); the state count adds the
/// logical key where the store keeps the 16-byte hash, so it over-counts, and it can be
/// a little low only if the fixed 16 bytes does not cover fjall's per-entry overhead.
/// The bound is approximate, not exact. About 20 keyspaces
/// hold a few hundred MiB of active memtables; sealed ones flush asynchronously. fjall
/// 3.1.13's total write-buffer cap is deprecated and unimplemented, so this rotation is
/// the bound the store applies. `Keyspace::rotate_memtable` is marked test-only in
/// fjall's docs (though it is public and the flush machinery's own path); re-check it on
/// an upgrade.
const ROTATE_BYTES: u64 = 16 * 1024 * 1024;

const STATE_PREFIX: &str = "state/";
const KEYS_PREFIX: &str = "keys/";
const RANGED_PREFIX: &str = "ranged/";
const OFFSETS: &str = "koral/offsets";
const LAYOUTS: &str = "koral/layouts";
const META: &str = "koral/meta";
/// fjall refuses a keyspace name longer than this, so a table name plus `state/` may
/// not exceed it.
const MAX_NAME: usize = 255;
/// fjall refuses a key longer than this.
const MAX_KEY: usize = 65_535;
/// fjall refuses a value this large or larger.
const MAX_VALUE: usize = u32::MAX as usize;

const STORE: &str = "store";
const STORE_NEW: &str = "store.new";
const REDB: &str = "state.redb";

fn state_name(table: &str) -> String {
    format!("{STATE_PREFIX}{table}")
}

fn keys_name(table: &str) -> String {
    format!("{KEYS_PREFIX}{table}")
}

/// A ranged table `T` is one keyspace, `ranged/T`, holding rows under their real keys.
fn ranged_name(table: &str) -> String {
    format!("{RANGED_PREFIX}{table}")
}

fn scratch_name(table: &str) -> String {
    format!("{SCRATCH}{table}")
}

const SCRATCH: &str = "scratch/";

/// Refuse a state table name the store cannot use: empty, or too long for a keyspace
/// name (255 bytes, less `state/`).
pub(super) fn check_table_name(table: &str) -> Result<()> {
    if table.is_empty() {
        bail!("a state table's name is empty; the state store needs a name");
    }
    let max = MAX_NAME - "state/".len();
    if table.len() > max {
        bail!(
            "state table {table}: its name is {} bytes, and the state store allows at most {max}",
            table.len()
        );
    }
    Ok(())
}

fn check_len(what: &dyn Display, len: usize, max: usize) -> Result<()> {
    if len > max {
        bail!("{what} is {len} bytes; the state store allows at most {max}");
    }
    Ok(())
}

/// One row of a checkpoint: its hash, its real key and its value (`None` deletes).
type Entry<'a> = (Hash, &'a Vec<u8>, &'a Option<Vec<u8>>);

impl Engine {
    pub fn open(dir: &Path, options: &StateStoreOptions) -> Result<Engine> {
        options.validate()?;
        tracing::info!("state store options: {options}");
        for warning in options.pinning_warnings() {
            tracing::warn!("{warning}");
        }
        let redb = dir.join(REDB);
        if redb
            .try_exists()
            .with_context(|| format!("check for {}", redb.display()))?
        {
            bail!(
                "{} holds state written by an older version of Koral (state.redb), \
                 which this version cannot read; run the job with a new --state-dir",
                dir.display()
            );
        }
        let path = dir.join(STORE);
        if !path
            .try_exists()
            .with_context(|| format!("check for {}", path.display()))?
        {
            let fresh = dir.join(STORE_NEW);
            if fresh
                .try_exists()
                .with_context(|| format!("check for {}", fresh.display()))?
            {
                // An earlier creation that did not finish; Koral never writes state into
                // it, it only creates and renames it.
                std::fs::remove_dir_all(&fresh)
                    .with_context(|| format!("remove the unfinished state store {}", fresh.display()))?;
            }
            // This database only creates the store and is dropped before the rename; the
            // real open below sets the journal bound.
            drop(
                Database::builder(&fresh)
                    .open()
                    .with_context(|| format!("create the state store {}", fresh.display()))?,
            );
            std::fs::rename(&fresh, &path)
                .with_context(|| format!("move the new state store to {}", path.display()))?;
            // The rename must be durable before any checkpoint is written into `store/`,
            // or a power loss could bring back `store.new`, which the next start would
            // delete.
            File::open(dir)
                .with_context(|| format!("open the state directory {}", dir.display()))?
                .sync_all()
                .with_context(|| format!("sync the state directory {}", dir.display()))?;
        }
        let db = options
            .database_builder(&path)
            .open()
            .with_context(|| format!("open the state store {}", path.display()))?;
        #[cfg(test)]
        let db = wrap_db(db);
        let engine = Engine {
            db,
            options: options.clone(),
            commits: Mutex::new(Commits::default()),
        };
        engine.check_stored_options()?;
        engine.drop_scratch()?;
        Ok(engine)
    }

    /// Refuse a per-keyspace setting that was given and differs from the one stored with
    /// an existing state, key or ranged keyspace. Runs once at start-up, before the job
    /// does anything, never at a keyspace's creation mid-run.
    fn check_stored_options(&self) -> Result<()> {
        for name in self.db.list_keyspace_names() {
            let name = name.to_string();
            let name = name.as_str();
            if holds_state(name) {
                let keyspace = self.db.keyspace(name, KeyspaceCreateOptions::default)?;
                self.options.check_stored(name, stored_options(&keyspace))?;
            }
        }
        Ok(())
    }

    /// Drop every scratch table: none means anything in a new process.
    fn drop_scratch(&self) -> Result<()> {
        for name in self.db.list_keyspace_names() {
            let name: &str = &name;
            if name.starts_with(SCRATCH)
                && let Some(keyspace) = self.existing(name)?
            {
                self.db
                    .delete_keyspace(keyspace)
                    .with_context(|| format!("drop the scratch keyspace {name}"))?;
            }
        }
        Ok(())
    }

    /// Empty the scratch table `table`, by dropping its keyspace (a later write makes it
    /// again). A keyspace cleared in place instead would keep fjall from deleting the
    /// journals sealed while it held rows, until it is written and flushed again.
    pub fn clear_scratch(&self, table: &str) -> Result<()> {
        let name = scratch_name(table);
        if let Some(keyspace) = self.existing(&name)? {
            self.db
                .delete_keyspace(keyspace)
                .with_context(|| format!("drop the scratch keyspace {name}"))?;
            let mut commits = self.commits.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            commits.pending.remove(&name);
        }
        Ok(())
    }

    /// Write rows (key and value) to the scratch table `table`. Nothing is
    /// synced: the table is rebuilt from the state after a restart.
    pub fn put_scratch(&self, table: &str, rows: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let name = scratch_name(table);
        check_len(&format_args!("the name of scratch table {table}"), name.len(), MAX_NAME)?;
        let keyspace = self.create(&name)?;
        let mut batch = self.db.batch();
        let mut bytes = 0;
        for (key, value) in rows {
            check_len(&format_args!("a key of scratch table {table}"), key.len(), MAX_KEY)?;
            check_len(
                &format_args!("a value of scratch table {table}"),
                value.len(),
                MAX_VALUE - 1,
            )?;
            bytes += (key.len() + value.len()) as u64;
            batch.insert(&keyspace, key.as_slice(), value.as_slice());
        }
        batch.commit().with_context(|| format!("write keyspace {name}"))?;
        // Sealed memtables flush to disk, so a large sort is not held in memory.
        let mut commits = self.commits.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        self.note_written(&mut commits, name, bytes)
    }

    /// Count `bytes` written to keyspace `name`, and rotate its memtable once those since
    /// its last rotation reach [`ROTATE_BYTES`].
    fn note_written(&self, commits: &mut Commits, name: String, bytes: u64) -> Result<()> {
        let pending = commits.pending.get(&name).copied().unwrap_or(0) + bytes;
        if pending < ROTATE_BYTES {
            commits.pending.insert(name, pending);
            return Ok(());
        }
        let keyspace = self
            .existing(&name)
            .with_context(|| format!("open keyspace {name} to rotate its memtable"))?
            .ok_or_else(|| anyhow!("keyspace {name} is missing while rotating its memtable"))?;
        keyspace
            .rotate_memtable()
            .with_context(|| format!("rotate the memtable of keyspace {name}"))?;
        commits.pending.insert(name, 0);
        Ok(())
    }

    /// At most `limit` rows of the scratch table `table` from `from` on, in key order.
    pub fn scan_scratch(&self, table: &str, from: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let Some(keyspace) = self.existing(&scratch_name(table))? else {
            return Ok(Vec::new());
        };
        let snapshot = self.db.snapshot();
        let mut out = Vec::new();
        for row in snapshot.range(&keyspace, from.to_vec()..).take(limit) {
            let (key, value) = row.into_inner()?;
            out.push((key.to_vec(), value.to_vec()));
        }
        Ok(out)
    }

    /// Count one read of a committed keyspace; exists only in tests.
    #[cfg(test)]
    fn note_read(&self) {
        self.db.note_read();
    }

    /// How many committed-store reads this engine has made; exists only in tests.
    #[cfg(test)]
    pub(super) fn reads(&self) -> u64 {
        self.db.reads()
    }

    /// What the keyspace `name` is created with: the per-keyspace settings are for the
    /// state, key and ranged keyspaces; Koral's own bookkeeping keeps fjall's defaults.
    fn options_for(&self, name: &str) -> KeyspaceCreateOptions {
        if holds_state(name) {
            self.options.keyspace_options()
        } else {
            KeyspaceCreateOptions::default()
        }
    }

    /// The keyspace `name` if it exists; never creates one.
    fn existing(&self, name: &str) -> Result<Option<Keyspace>> {
        if self.db.keyspace_exists(name) {
            Ok(Some(
                self.db
                    .keyspace(name, || self.options_for(name))
                    .with_context(|| format!("open keyspace {name}"))?,
            ))
        } else {
            Ok(None)
        }
    }

    fn create(&self, name: &str) -> Result<Keyspace> {
        self.db
            .keyspace(name, || self.options_for(name))
            .with_context(|| format!("create keyspace {name}"))
    }

    pub fn offsets(&self) -> Result<Offsets> {
        let Some(ks) = self.existing(OFFSETS)? else {
            return Ok(Offsets::new());
        };
        let snapshot = self.db.snapshot();
        let mut offsets = Offsets::new();
        for entry in snapshot.iter(&ks) {
            let (source, value) = entry.into_inner()?;
            offsets.insert(String::from_utf8(source.to_vec())?, serde_json::from_slice(&value)?);
        }
        Ok(offsets)
    }

    pub fn layout(&self, table: &str) -> Result<Option<String>> {
        let Some(ks) = self.existing(LAYOUTS)? else {
            return Ok(None);
        };
        #[cfg(test)]
        self.note_read();
        match ks.get(table)? {
            Some(layout) => Ok(Some(String::from_utf8(layout.to_vec())?)),
            None => Ok(None),
        }
    }

    pub fn meta(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let Some(ks) = self.existing(META)? else {
            return Ok(None);
        };
        #[cfg(test)]
        self.note_read();
        Ok(ks.get(key)?.map(|value| value.to_vec()))
    }

    /// The keys of committed `meta` values that start with `prefix`, in bytewise order.
    pub fn meta_keys(&self, prefix: &str) -> Result<Vec<String>> {
        let Some(ks) = self.existing(META)? else {
            return Ok(Vec::new());
        };
        let snapshot = self.db.snapshot();
        let mut out = Vec::new();
        for entry in snapshot.prefix(&ks, prefix) {
            out.push(String::from_utf8(entry.key()?.to_vec())?);
        }
        Ok(out)
    }

    pub fn get(&self, table: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(ks) = self.existing(&state_name(table))? else {
            return Ok(None);
        };
        #[cfg(test)]
        self.note_read();
        Ok(ks.get(key_hash(key))?.map(|value| value.to_vec()))
    }

    /// One consistent view for all keys, with the results in the caller's order.
    pub fn get_many(&self, table: &str, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>> {
        let Some(ks) = self.existing(&state_name(table))? else {
            return Ok(keys.iter().map(|_| None).collect());
        };
        let snapshot = self.db.snapshot();
        // Hash once, probe in hash order (the key table's order), and answer in input
        // order. Sorted probes walk the key table forwards instead of seeking at random.
        let mut entries: Vec<(Hash, usize)> = keys.iter().enumerate().map(|(i, key)| (key_hash(key), i)).collect();
        entries.sort_unstable_by_key(|entry| entry.0);
        let mut values: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
        for (hash, i) in entries {
            values[i] = snapshot.get(&ks, hash)?.map(|value| value.to_vec());
        }
        Ok(values)
    }

    /// Committed rows with their real keys, sorted by real key.
    pub fn scan(&self, table: &str) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let snapshot = self.db.snapshot();
        let state = self.existing(&state_name(table))?;
        let keys = self.existing(&keys_name(table))?;
        let mut rows = state.iter().flat_map(|ks| snapshot.iter(ks));
        let mut saved = keys.iter().flat_map(|ks| snapshot.iter(ks));
        let mut out = Vec::new();
        loop {
            match (rows.next(), saved.next()) {
                (None, None) => break,
                (Some(row), Some(key)) => {
                    let (h, value) = row.into_inner()?;
                    let (saved_hash, key) = key.into_inner()?;
                    if h != saved_hash {
                        bail!("the state of table {table} is damaged: a row and its key do not match");
                    }
                    out.push((key.to_vec(), value.to_vec()));
                }
                _ => bail!("the state of table {table} is damaged: a row and its key do not match"),
            }
        }
        out.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    /// The committed rows of ranged table `table` under these keys, in one read, in the
    /// caller's order. Probing in key order walks the keyspace forwards.
    pub fn get_ranged_many(&self, table: &str, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>> {
        let Some(ks) = self.existing(&ranged_name(table))? else {
            return Ok(keys.iter().map(|_| None).collect());
        };
        let snapshot = self.db.snapshot();
        let mut order: Vec<usize> = (0..keys.len()).collect();
        order.sort_unstable_by_key(|&i| keys[i]);
        let mut values: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
        for i in order {
            values[i] = snapshot.get(&ks, keys[i])?.map(|value| value.to_vec());
        }
        Ok(values)
    }

    /// Visit the committed rows of ranged table `table` whose key is at least `from` and
    /// below `to` (no upper bound for `None`), in key order, in one read, until `visit`
    /// says to stop. It reads nothing outside the range or past where it stops.
    pub fn walk_ranged(
        &self,
        table: &str,
        from: &[u8],
        to: Option<&[u8]>,
        mut visit: impl FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<()> {
        let Some(ks) = self.existing(&ranged_name(table))? else {
            return Ok(());
        };
        let snapshot = self.db.snapshot();
        let rows = match to {
            Some(to) => snapshot.range(&ks, from.to_vec()..to.to_vec()),
            None => snapshot.range(&ks, from.to_vec()..),
        };
        for row in rows {
            let (key, value) = row.into_inner()?;
            if !visit(&key, &value) {
                break;
            }
        }
        Ok(())
    }

    /// The batch a checkpoint of `changes` writes. Changes nothing in the engine (it may
    /// create empty key spaces). Both the row and its saved key are written for every
    /// value; a delete removes both.
    pub fn checkpoint_batch(&self, changes: &Changes) -> Result<OwnedWriteBatch> {
        let mut batch = self.db.batch();
        for (table, rows) in changes.rows.iter().copied().flatten() {
            if rows.is_empty() {
                continue;
            }
            check_table_name(table)?;
            let state = self.create(&state_name(table))?;
            let keys = self.create(&keys_name(table))?;
            // Each key is hashed once, and rows are written in hash order.
            let mut entries: Vec<Entry> = rows.iter().map(|(key, value)| (key_hash(key), key, value)).collect();
            entries.sort_unstable_by_key(|entry| entry.0);
            for (h, key, value) in entries {
                match value {
                    None => {
                        batch.remove(&state, &h[..]);
                        batch.remove(&keys, &h[..]);
                    }
                    Some(value) => {
                        check_len(&format_args!("a row of state table {table}"), value.len(), MAX_VALUE)?;
                        batch.insert(&state, &h[..], value.as_slice());
                        // The real key is a value of `keys/T`, so it may be as long as any
                        // value, not limited to fjall's key length.
                        check_len(&format_args!("a key of state table {table}"), key.len(), MAX_VALUE)?;
                        batch.insert(&keys, &h[..], key.as_slice());
                    }
                }
            }
        }
        for (table, rows) in changes.ranged.iter().copied().flatten() {
            if rows.is_empty() {
                continue;
            }
            check_table_name(table)?;
            let ranged = self.create(&ranged_name(table))?;
            for (key, value) in rows {
                // No key may be empty: fjall refuses one.
                if key.is_empty() {
                    bail!("a key of ranged state table {table} is empty; the state store needs a key");
                }
                check_len(&format_args!("a key of ranged state table {table}"), key.len(), MAX_KEY)?;
                match &value.value {
                    None => batch.remove(&ranged, key.as_slice()),
                    Some(value) => {
                        check_len(
                            &format_args!("a row of ranged state table {table}"),
                            value.len(),
                            MAX_VALUE,
                        )?;
                        batch.insert(&ranged, key.as_slice(), value.as_slice());
                    }
                }
            }
        }
        if !changes.offsets.is_empty() {
            let ks = self.create(OFFSETS)?;
            for (source, partitions) in changes.offsets {
                // No key may be empty: fjall refuses one.
                if source.is_empty() {
                    bail!("a source table's name is empty; the state store needs a name");
                }
                check_len(&format_args!("a source name"), source.len(), MAX_KEY)?;
                batch.insert(&ks, source.as_bytes(), serde_json::to_vec(partitions)?);
            }
        }
        if !changes.layouts.is_empty() {
            let ks = self.create(LAYOUTS)?;
            for (table, layout) in changes.layouts {
                check_len(&format_args!("a state table's name"), table.len(), MAX_KEY)?;
                batch.insert(&ks, table.as_bytes(), layout.as_bytes());
            }
        }
        if !changes.meta.is_empty() {
            let ks = self.create(META)?;
            for (key, value) in changes.meta {
                // No key may be empty: fjall refuses one.
                if key.is_empty() {
                    bail!("a meta key is empty; the state store needs a key");
                }
                check_len(&format_args!("a meta key"), key.len(), MAX_KEY)?;
                check_len(&format_args!("a meta value"), value.len(), MAX_VALUE)?;
                batch.insert(&ks, key.as_bytes(), value.as_slice());
            }
        }
        if !changes.meta_removed.is_empty() {
            let ks = self.create(META)?;
            for key in changes.meta_removed {
                batch.remove(&ks, key.as_bytes());
            }
        }
        Ok(batch)
    }

    /// Write `changes` atomically and durably: the batch, its commit and a full sync,
    /// then rotate a keyspace's memtable once the writes it has taken since its last
    /// rotation reach [`ROTATE_BYTES`] (the memory bound).
    pub fn commit(&self, changes: &Changes) -> Result<()> {
        let batch = self.checkpoint_batch(changes)?;
        batch.commit().context("commit the checkpoint to the state store")?;
        self.db
            .persist(PersistMode::SyncAll)
            .context("sync the checkpoint to disk")?;
        let mut commits = self.commits.lock().expect("the commit bookkeeping lock");
        for (name, bytes) in self.written_bytes(changes) {
            self.note_written(&mut commits, name, bytes)
                .context("the checkpoint was committed and synced, but rotating a memtable failed")?;
        }
        Ok(())
    }

    /// The bytes each keyspace of `changes` takes, to bound its memtable. An estimate is
    /// enough: the state table takes a 16-byte hash and its value, and the keys table
    /// takes the row's saved key on every write; the count includes both, with slack for
    /// fjall's per-entry overhead, so it rotates a little early rather than late.
    fn written_bytes(&self, changes: &Changes) -> HashMap<String, u64> {
        let mut bytes: HashMap<String, u64> = HashMap::new();
        for (table, rows) in changes.rows.iter().copied().flatten() {
            if rows.is_empty() {
                continue;
            }
            let state: u64 = rows
                .iter()
                .map(|(key, value)| (key.len() + value.as_ref().map_or(0, |value| value.len()) + 16) as u64)
                .sum();
            let keys: u64 = rows.keys().map(|key| key.len() as u64 + 16).sum();
            *bytes.entry(state_name(table)).or_default() += state;
            *bytes.entry(keys_name(table)).or_default() += keys;
        }
        for (table, rows) in changes.ranged.iter().copied().flatten() {
            let ranged: u64 = rows
                .iter()
                .map(|(key, value)| (key.len() + value.value.as_ref().map_or(0, |value| value.len())) as u64)
                .sum();
            *bytes.entry(ranged_name(table)).or_default() += ranged;
        }
        if !changes.offsets.is_empty() {
            let offsets: u64 = changes
                .offsets
                .iter()
                .map(|(source, partitions)| source.len() as u64 + 16 * partitions.len() as u64)
                .sum();
            *bytes.entry(OFFSETS.to_string()).or_default() += offsets;
        }
        if !changes.layouts.is_empty() {
            let layouts: u64 = changes
                .layouts
                .iter()
                .map(|(table, layout)| table.len() as u64 + layout.len() as u64)
                .sum();
            *bytes.entry(LAYOUTS.to_string()).or_default() += layouts;
        }
        if !changes.meta.is_empty() {
            let meta: u64 = changes
                .meta
                .iter()
                .map(|(key, value)| key.len() as u64 + value.len() as u64)
                .sum();
            *bytes.entry(META.to_string()).or_default() += meta;
        }
        bytes
    }

    /// The number of entries the checkpoint batch of `changes` would hold.
    #[cfg(test)]
    pub(super) fn batch_len(&self, changes: &Changes) -> Result<usize> {
        Ok(self.checkpoint_batch(changes)?.len())
    }
}

#[cfg(test)]
mod options_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::ops::RangeInclusive;
    use std::path::Path;

    use crate::state::Rows;

    fn changes<'a>(
        rows: &'a Rows,
        offsets: &'a Offsets,
        layouts: &'a HashMap<String, String>,
        meta: &'a [(String, Vec<u8>)],
    ) -> Changes<'a> {
        Changes {
            rows: vec![rows],
            ranged: vec![],
            offsets,
            layouts,
            meta,
            meta_removed: &[],
        }
    }

    pub(super) fn commit(engine: &Engine, rows: &Rows) {
        let offsets = Offsets::new();
        let layouts = HashMap::new();
        engine.commit(&changes(rows, &offsets, &layouts, &[])).unwrap();
    }

    pub(super) fn one_row(table: &str, key: &[u8], value: &[u8]) -> Rows {
        HashMap::from([(table.to_string(), HashMap::from([(key.to_vec(), Some(value.to_vec()))]))])
    }

    fn reopen(dir: &Path) -> Engine {
        Engine::open(dir, &StateStoreOptions::default()).unwrap()
    }

    /// A keyspace's memtable is sealed only once its writes since the last rotation
    /// reach the threshold: two half-threshold commits leave it active after the first
    /// and rotate it on the second, so a count reset at every commit would fail.
    #[test]
    fn a_commit_rotates_a_keyspace_s_memtable_once_its_writes_reach_the_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        // Two commits of about half the threshold each: the first leaves the memtable
        // active, the second takes the pending count past the threshold and rotates it.
        // Neither commit alone is larger than the threshold, so a count reset at every
        // commit would leave the memtable active and fail the second assertion.
        let value = vec![7u8; (ROTATE_BYTES / 2) as usize];
        let name = state_name("t");
        commit(&engine, &one_row("t", b"k1", &value));
        let pending = |engine: &Engine| engine.commits.lock().unwrap().pending.get(&name).copied().unwrap_or(0);
        let first = pending(&engine);
        assert!(
            first > 0 && first < ROTATE_BYTES,
            "the first commit is under the threshold: {first}"
        );
        commit(&engine, &one_row("t", b"k2", &value));
        assert_eq!(
            pending(&engine),
            0,
            "the second commit crossed the threshold and rotated the memtable"
        );
        let state = engine.existing(&name).unwrap().unwrap();
        assert!(
            !state.rotate_memtable().unwrap(),
            "the crossing commit sealed the memtable"
        );
    }

    #[test]
    fn a_checkpoint_makes_no_store_reads() {
        let dir = tempfile::tempdir().unwrap();
        let mut rows = Rows::new();
        rows.insert(
            "t".to_string(),
            HashMap::from([
                (b"k".to_vec(), Some(b"v".to_vec())),
                (b"gone".to_vec(), Some(b"old".to_vec())),
            ]),
        );
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        commit(&engine, &rows);
        drop(engine);
        // Reopened, no checkpoint remembers the table's keys, so an update would probe the
        // committed key table before writing unless the write is blind.
        let engine = reopen(dir.path());
        let changed = Rows::from([(
            "t".to_string(),
            HashMap::from([
                (b"k".to_vec(), Some(b"v2".to_vec())),
                (b"gone".to_vec(), None),
                (b"new".to_vec(), Some(b"v3".to_vec())),
            ]),
        )]);
        let before = engine.reads();
        commit(&engine, &changed);
        assert_eq!(
            engine.reads() - before,
            0,
            "a checkpoint read committed keys back from the store"
        );
        let before_get = engine.reads();
        assert_eq!(engine.get("t", b"k").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(engine.reads() - before_get, 1, "a point read is counted");
    }

    #[test]
    fn the_key_hash_is_xxh3_128() {
        assert_eq!(key_hash(b""), 0x99aa06d3014798d86001c324468d497f_u128.to_be_bytes());
        assert_eq!(
            key_hash(&[3, 0, 0, 0, 0, 0, 0, 0, 42]),
            0xdd27f3cf9f9bfb0f1b3ab5a5c638d317_u128.to_be_bytes()
        );
    }

    #[test]
    fn a_ranged_table_reads_back_only_the_key_groups_asked_for() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        let key = |group: u16, rest: u8| {
            let mut key = group.to_be_bytes().to_vec();
            key.push(rest);
            key
        };
        let written: crate::state::RangedRows = HashMap::from([(
            "w".to_string(),
            [(0, 1), (0, 2), (5, 1), (6, 1), (32_767, 9)]
                .into_iter()
                .map(|(group, rest)| (key(group, rest), Some(vec![rest]).into()))
                .collect(),
        )]);
        let (offsets, layouts, rows) = (Offsets::new(), HashMap::new(), Rows::new());
        let commit = |engine: &Engine, ranged: &crate::state::RangedRows| {
            engine
                .commit(&Changes {
                    rows: vec![&rows],
                    ranged: vec![ranged],
                    offsets: &offsets,
                    layouts: &layouts,
                    meta: &[],
                    meta_removed: &[],
                })
                .unwrap()
        };
        commit(&engine, &written);
        drop(engine);
        let engine = reopen(dir.path());
        let rows = |engine: &Engine, groups: RangeInclusive<usize>| {
            let from = (*groups.start() as u16).to_be_bytes();
            let to = u16::try_from(*groups.end() + 1).ok().map(u16::to_be_bytes);
            let mut out = Vec::new();
            engine
                .walk_ranged("w", &from, to.as_ref().map(|to| &to[..]), |key, value| {
                    out.push((key.to_vec(), value.to_vec()));
                    true
                })
                .unwrap();
            out
        };
        let keys = |groups| {
            rows(&engine, groups)
                .into_iter()
                .map(|(key, _)| key)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            keys(0..=32_767),
            vec![key(0, 1), key(0, 2), key(5, 1), key(6, 1), key(32_767, 9)]
        );
        assert_eq!(keys(0..=4), vec![key(0, 1), key(0, 2)]);
        assert_eq!(keys(5..=5), vec![key(5, 1)]);
        assert_eq!(keys(6..=32_767), vec![key(6, 1), key(32_767, 9)]);
        assert_eq!(keys(7..=32_766), Vec::<Vec<u8>>::new());
        assert_eq!(keys(65_535..=65_535), Vec::<Vec<u8>>::new());
        engine
            .walk_ranged("never", &[], None, |_, _| panic!("a table with no rows"))
            .unwrap();
        assert!(!engine.db.keyspace_exists("ranged/never"));
        // A delete removes the row and another write replaces one.
        let changed: crate::state::RangedRows = HashMap::from([(
            "w".to_string(),
            std::collections::BTreeMap::from([(key(5, 1), None.into()), (key(0, 1), Some(vec![42]).into())]),
        )]);
        commit(&engine, &changed);
        assert_eq!(rows(&engine, 0..=5), vec![(key(0, 1), vec![42]), (key(0, 2), vec![2])]);
    }

    #[test]
    fn a_dropped_sort_does_not_keep_the_journals_it_was_written_in() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &Default::default()).unwrap();
        let other = engine.create("state/other").unwrap();
        // fjall seals a journal at a flush once 64 MB have been written to it, and it
        // compresses large values, so these must not compress.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut write = |n: u32| {
            for i in 0..65 {
                let value: Vec<u8> = (0..1 << 17)
                    .flat_map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        state.to_le_bytes()
                    })
                    .collect();
                other.insert((n * 100 + i).to_be_bytes(), value).unwrap();
            }
            other.rotate_memtable_and_wait().unwrap();
        };
        engine.put_scratch("sort", &[(b"k".to_vec(), Vec::new())]).unwrap();
        // The journal holding the sort's rows is sealed while they are in memory.
        write(0);
        engine.clear_scratch("sort").unwrap();
        for n in 1..6 {
            write(n);
        }
        // Journals are removed by fjall's own workers.
        let journals = || engine.db.inner.journal_count();
        for _ in 0..100 {
            if journals() <= 2 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert!(journals() <= 2, "{} journals are kept", journals());
    }

    #[test]
    fn scan_returns_one_tables_real_keys_in_key_order() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        let rows: Rows = [
            ("t", vec![0x80]),
            ("t/due", vec![0x01, 0xff]),
            ("group/0.0/1", vec![0x01]),
            ("My Table/é", vec![0x02]),
        ]
        .into_iter()
        .map(|(table, key)| (table.to_string(), HashMap::from([(key.clone(), Some(key))])))
        .collect();
        commit(&engine, &rows);
        drop(engine);
        let engine = reopen(dir.path());
        assert_eq!(engine.scan("t").unwrap(), vec![(vec![0x80], vec![0x80])]);
        assert_eq!(
            engine.scan("t/due").unwrap(),
            vec![(vec![0x01, 0xff], vec![0x01, 0xff])]
        );
        assert_eq!(engine.scan("group/0.0/1").unwrap(), vec![(vec![0x01], vec![0x01])]);
        assert_eq!(engine.scan("My Table/é").unwrap(), vec![(vec![0x02], vec![0x02])]);
        assert!(engine.scan("never").unwrap().is_empty());
        assert!(!engine.db.keyspace_exists("state/never"));
        assert!(!engine.db.keyspace_exists("keys/never"));
    }

    #[test]
    fn get_many_returns_results_in_input_order() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        // Ask in the reverse of hash order, so the probes run in a different order from the
        // caller's keys and the results must still come back in the caller's order.
        let mut keys: Vec<Vec<u8>> = (0..8u8).map(|i| vec![i]).collect();
        keys.sort_unstable_by_key(|key| key_hash(key));
        let rows: Rows = HashMap::from([(
            "t".to_string(),
            keys.iter().map(|key| (key.clone(), Some(key.clone()))).collect(),
        )]);
        commit(&engine, &rows);
        let mut asked = keys;
        asked.reverse();
        let refs: Vec<&[u8]> = asked.iter().map(|key| key.as_slice()).collect();
        let expected: Vec<Option<Vec<u8>>> = asked.iter().map(|key| Some(key.clone())).collect();
        assert_eq!(engine.get_many("t", &refs).unwrap(), expected);
    }

    #[test]
    fn an_empty_source_or_meta_key_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        let rows = Rows::new();
        let layouts = HashMap::new();
        let offsets = Offsets::from([(String::new(), BTreeMap::from([(0, 1)]))]);
        let err = engine.commit(&changes(&rows, &offsets, &layouts, &[])).unwrap_err();
        assert!(format!("{err:#}").contains("source table's name is empty"), "{err:#}");
        let meta = [(String::new(), b"v".to_vec())];
        let err = engine
            .commit(&changes(&rows, &Offsets::new(), &layouts, &meta))
            .unwrap_err();
        assert!(format!("{err:#}").contains("meta key is empty"), "{err:#}");
    }

    #[test]
    fn a_commit_removes_the_meta_keys_it_is_told_to() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        let (rows, offsets, layouts) = (Rows::new(), Offsets::new(), HashMap::new());
        let meta = [("a".to_string(), b"1".to_vec()), ("b".to_string(), b"2".to_vec())];
        engine.commit(&changes(&rows, &offsets, &layouts, &meta)).unwrap();
        let mut removal = changes(&rows, &offsets, &layouts, &[]);
        let removed = ["a".to_string()];
        removal.meta_removed = &removed;
        engine.commit(&removal).unwrap();
        assert_eq!(engine.meta("a").unwrap(), None);
        assert_eq!(engine.meta("b").unwrap(), Some(b"2".to_vec()));
        assert_eq!(engine.meta_keys("").unwrap(), vec!["b".to_string()]);
    }

    #[test]
    fn meta_keys_offsets_and_layouts_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        let meta: Vec<(String, Vec<u8>)> = [
            "window/0.0/1",
            "window/0.0/1/definition",
            "window/0.0/10",
            "watermarks/events",
            "windo",
        ]
        .into_iter()
        .map(|key| (key.to_string(), key.as_bytes().to_vec()))
        .collect();
        let offsets = Offsets::from([("events".to_string(), BTreeMap::from([(0, 7)]))]);
        let layouts = HashMap::from([("t".to_string(), "L".to_string())]);
        let rows = Rows::new();
        engine.commit(&changes(&rows, &offsets, &layouts, &meta)).unwrap();
        drop(engine);
        let engine = reopen(dir.path());
        assert_eq!(
            engine.meta_keys("window/").unwrap(),
            vec!["window/0.0/1", "window/0.0/1/definition", "window/0.0/10"]
        );
        assert_eq!(engine.meta_keys("watermarks/").unwrap(), vec!["watermarks/events"]);
        assert_eq!(engine.offsets().unwrap(), offsets);
        assert_eq!(engine.layout("t").unwrap(), Some("L".to_string()));
    }

    #[test]
    fn a_row_without_its_key_is_reported_as_damaged() {
        let h = key_hash(b"k");
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        engine
            .db
            .keyspace(&state_name("t"), KeyspaceCreateOptions::default)
            .unwrap()
            .insert(&h[..], b"v")
            .unwrap();
        let err = engine.scan("t").unwrap_err();
        assert!(format!("{err:#}").contains("damaged"), "{err:#}");
        drop(engine);

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        engine
            .db
            .keyspace(&keys_name("t"), KeyspaceCreateOptions::default)
            .unwrap()
            .insert(&h[..], b"k")
            .unwrap();
        let err = engine.scan("t").unwrap_err();
        assert!(format!("{err:#}").contains("damaged"), "{err:#}");
    }

    #[test]
    fn a_key_longer_than_65535_bytes_is_stored() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        let key = vec![7u8; 100_000];
        let value = b"v".to_vec();
        commit(&engine, &one_row("t", &key, &value));
        drop(engine);
        let engine = reopen(dir.path());
        assert_eq!(engine.get("t", &key).unwrap(), Some(value.clone()));
        assert_eq!(engine.get_many("t", &[&key[..]]).unwrap(), vec![Some(value.clone())]);
        assert_eq!(engine.scan("t").unwrap(), vec![(key.clone(), value)]);
        let delete: Rows = HashMap::from([("t".to_string(), HashMap::from([(key, None)]))]);
        commit(&engine, &delete);
        assert!(engine.scan("t").unwrap().is_empty());
    }

    #[test]
    fn a_value_too_large_for_the_store_is_an_error() {
        let err = check_len(&"a value", MAX_VALUE + 1, MAX_VALUE).unwrap_err();
        assert!(err.to_string().contains("4294967295"), "{err}");
        assert!(check_len(&"a value", MAX_VALUE, MAX_VALUE).is_ok());
    }

    #[test]
    fn a_state_directory_written_by_redb_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(REDB), b"redb").unwrap();
        let err = match Engine::open(dir.path(), &StateStoreOptions::default()) {
            Ok(_) => panic!("a redb state directory was opened"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(text.contains("older version of Koral"), "{text}");
        assert!(text.contains("--state-dir"), "{text}");
        assert_eq!(std::fs::read(dir.path().join(REDB)).unwrap(), b"redb");
        assert!(!dir.path().join(STORE).exists());
        assert!(!dir.path().join(STORE_NEW).exists());
    }

    #[test]
    fn a_store_that_fails_to_open_names_its_path() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        let err = match Engine::open(dir.path(), &StateStoreOptions::default()) {
            Ok(_) => panic!("the store was opened twice"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(text.contains(&format!("{}/{STORE}", dir.path().display())), "{text}");
        assert!(text.contains("Locked"), "{text}");
        commit(&engine, &one_row("t", b"k", b"v"));
        drop(engine);
        let engine = reopen(dir.path());
        assert_eq!(engine.get("t", b"k").unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn fjall_cannot_open_a_half_created_store() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("keyspaces")).unwrap();
        std::fs::write(dir.path().join("lock"), b"").unwrap();
        std::fs::write(dir.path().join("0.jnl"), b"").unwrap();
        // No `version` marker: an earlier creation that never finished. fjall sees the
        // existing files and fails rather than finishing it. If a future fjall makes this
        // pass, the staging in `Engine::open` is no longer needed and this test says so.
        let err = match Database::builder(dir.path()).open() {
            Ok(_) => panic!("fjall opened a half-created store"),
            Err(err) => err,
        };
        let fjall::Error::Io(err) = err else {
            panic!("expected an I/O error, got {err:?}");
        };
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists, "{err}");
    }

    #[test]
    fn a_leftover_store_new_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let fresh = dir.path().join(STORE_NEW);
        std::fs::create_dir_all(fresh.join("keyspaces")).unwrap();
        std::fs::write(fresh.join("lock"), b"").unwrap();
        std::fs::write(fresh.join("0.jnl"), b"").unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        assert!(!fresh.exists());
        commit(&engine, &one_row("t", b"k", b"v"));
        drop(engine);
        let engine = reopen(dir.path());
        assert_eq!(engine.get("t", b"k").unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn a_table_name_too_long_for_the_store_is_refused() {
        let err = check_table_name(&"t".repeat(250)).unwrap_err();
        assert!(err.to_string().contains("at most 249"), "{err}");
        // No key may be empty: fjall refuses one, so an empty name is refused first.
        let err = check_table_name("").unwrap_err();
        assert!(err.to_string().contains("empty"), "{err}");
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), &StateStoreOptions::default()).unwrap();
        let name = "t".repeat(249);
        commit(&engine, &one_row(&name, b"k", b"v"));
        assert_eq!(engine.scan(&name).unwrap(), vec![(b"k".to_vec(), b"v".to_vec())]);
    }
}
