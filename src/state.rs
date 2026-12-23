//! Durable job state: state-table rows, window state, source offsets and watermarks
//! in one state store.
//!
//! Writes between checkpoints stay in an in-memory overlay that reads see first.
//! A checkpoint writes the overlay (state-table rows and windows' changed keys) and the
//! source positions as one atomic, synced batch in the state store, so after a crash the
//! state always matches the offsets the job resumes from. [`engine`] is the storage layer;
//! this module keeps everything above it: the overlay, the wave journal, the written-key
//! logs and the checkpoint order.

mod engine;
pub mod options;

use anyhow::{Context, Result, anyhow, bail, ensure};
use datafusion::arrow::array::Array as _;
use datafusion::arrow::datatypes::{
    DataType, IntervalDayTime, IntervalMonthDayNano, IntervalUnit, Schema, TimeUnit, i256,
};
use datafusion::common::ScalarValue;
use engine::{Changes, Engine};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Next offset per source table and partition.
pub type Offsets = BTreeMap<String, BTreeMap<i32, i64>>;

/// A write recorded by the journal: its table and key, and what the overlay held for the
/// key before it (`None`: nothing).
type Written = (String, Vec<u8>, Option<Option<Vec<u8>>>);

/// Rows written since the last checkpoint, per table: `None` is a delete.
pub type Rows = HashMap<String, HashMap<Vec<u8>, Option<Vec<u8>>>>;

/// Rows of the ranged tables written since the last checkpoint, per table, in key order
/// so a range of them is read without visiting the rest.
pub type RangedRows = HashMap<String, BTreeMap<Vec<u8>, Pending>>;

/// One row's write waiting for a checkpoint.
#[derive(Debug, Clone, PartialEq)]
pub struct Pending {
    /// The row's value; `None` deletes it.
    pub value: Option<Vec<u8>>,
    /// The row is new: neither the frozen epoch nor the committed store has it, so
    /// deleting it leaves nothing to write (see [`StateStore::insert_ranged`]).
    inserted: bool,
}

impl From<Option<Vec<u8>>> for Pending {
    fn from(value: Option<Vec<u8>>) -> Self {
        Pending { value, inserted: false }
    }
}

/// The pending rows of the ranged table `table`, made with its first: the name is copied
/// only then, not for every row.
fn ranged_of<'a>(ranged: &'a mut RangedRows, table: &str) -> &'a mut BTreeMap<Vec<u8>, Pending> {
    if !ranged.contains_key(table) {
        ranged.insert(table.to_string(), BTreeMap::new());
    }
    ranged.get_mut(table).expect("made above")
}

/// The values of `keys` as the next checkpoint would leave them, in the caller's order:
/// what `pending` says of a key (`Some(None)` for a delete), and `committed` for the keys
/// it says nothing of, read at once.
fn layered(
    keys: &[Vec<u8>],
    pending: impl Fn(&Vec<u8>) -> Option<Option<Vec<u8>>>,
    committed: impl FnOnce(&[&[u8]]) -> Result<Vec<Option<Vec<u8>>>>,
) -> Result<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::with_capacity(keys.len());
    let mut missing: Vec<&[u8]> = Vec::new();
    let mut missing_at = Vec::new();
    for (i, key) in keys.iter().enumerate() {
        match pending(key) {
            Some(value) => out.push(value),
            None => {
                out.push(None);
                missing.push(key);
                missing_at.push(i);
            }
        }
    }
    for (i, value) in missing_at.into_iter().zip(committed(&missing)?) {
        out[i] = value;
    }
    Ok(out)
}

/// What an instance has written since its last checkpoint: ordinary state-table rows
/// and the rows of its ranged tables (whose leading bytes are a key group, so a range of
/// them is read back without reading the rest; see [`StateStore::cursor_ranged`]).
#[derive(Default)]
pub struct Overlay {
    rows: Rows,
    ranged: RangedRows,
}

/// The 16-byte XXH3-128 hash under which a state table's row is stored, and a ranged
/// window key's key hash is kept after its key group. It is a fixed published hash, so
/// stored state never depends on a library's version. Two keys with one hash would share
/// a row; with n keys the chance is about n²/2^129 (1.5e-21 for a billion keys), so no
/// read checks for it (owner's decision, the same for GROUP BY and windows).
pub(crate) fn key_hash(key: &[u8]) -> [u8; 16] {
    xxhash_rust::xxh3::xxh3_128(key).to_be_bytes()
}

/// The job's whole store: the storage engine every instance reads, the layouts new tables
/// are stored with, and the one commit of a checkpoint. An instance holds a
/// [`StateStore`] made by [`Store::part`] and writes only into that.
pub struct Store {
    engine: Arc<Engine>,
    /// Layouts of state tables seen for the first time, stored at the next checkpoint.
    new_layouts: Mutex<HashMap<String, String>>,
    dir: PathBuf,
}

impl Store {
    pub fn open(dir: &Path, options: &options::StateStoreOptions) -> Result<Self> {
        Ok(Store {
            engine: Arc::new(Engine::open(dir, options)?),
            new_layouts: Mutex::new(HashMap::new()),
            dir: dir.to_path_buf(),
        })
    }

    /// The part of the store one instance writes through, named `owner` (which names its
    /// logs): its own overlay, journal and written-key logs over the shared engine.
    pub fn part(&self, owner: &str) -> StateStore {
        StateStore::attach(self.engine.clone(), &self.dir, owner)
    }

    /// The source offsets of the last checkpoint, if there is one.
    pub fn offsets(&self) -> Result<Offsets> {
        self.engine.offsets()
    }

    /// See [`StateStore::check_layout`].
    pub fn check_layout(&self, table: &str, schema: &Schema, primary_key: &[usize]) -> Result<()> {
        check_layout(
            &self.engine,
            &mut self.new_layouts.lock().expect("the layouts lock"),
            table,
            schema,
            primary_key,
        )
    }

    /// A value stored by the last checkpoint's `meta`.
    pub fn meta(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.engine.meta(key)
    }

    /// The keys stored by checkpoints' `meta` that start with `prefix`.
    pub fn meta_keys(&self, prefix: &str) -> Result<Vec<String>> {
        self.engine.meta_keys(prefix)
    }

    /// The INSERTs that have logged keys since the last checkpoint, each with the query its
    /// keys belong to.
    pub fn written_queries(&self) -> Result<BTreeMap<String, String>> {
        Ok(read_logs(&self.dir)?
            .into_iter()
            .map(|(insert, (query, _))| (insert, query))
            .collect())
    }

    /// The keys logged for `insert` by every instance and epoch, each once, in key order.
    pub fn written(&self, insert: &str) -> Result<Vec<Vec<u8>>> {
        Ok(read_logs(&self.dir)?
            .remove(insert)
            .map(|(_, keys)| keys)
            .unwrap_or_default())
    }

    /// Commit the frozen overlays of every instance, the new layouts, the source offsets
    /// and `meta` values in one atomic, durable batch. The overlays never share a key (each
    /// state table, MERGE view and operator's state belongs to one instance). A failure
    /// fails the job, so nothing is given back.
    pub fn commit(
        &self,
        frozen: &[Arc<Overlay>],
        offsets: &Offsets,
        meta: &[(String, Vec<u8>)],
        meta_removed: &[String],
    ) -> Result<()> {
        #[cfg(debug_assertions)]
        {
            let mut seen = std::collections::HashSet::new();
            for overlay in frozen {
                let tables = overlay
                    .rows
                    .iter()
                    .flat_map(|(table, rows)| rows.keys().map(move |key| (table, key)))
                    .chain(
                        overlay
                            .ranged
                            .iter()
                            .flat_map(|(table, rows)| rows.keys().map(move |key| (table, key))),
                    );
                for (table, key) in tables {
                    assert!(
                        seen.insert((table.clone(), key.clone())),
                        "two instances wrote the same key of state table {table}"
                    );
                }
            }
        }
        let layouts = self.new_layouts.lock().expect("the layouts lock").clone();
        self.engine.commit(&Changes {
            rows: frozen.iter().map(|overlay| &overlay.rows).collect(),
            ranged: frozen.iter().map(|overlay| &overlay.ranged).collect(),
            offsets,
            layouts: &layouts,
            meta,
            meta_removed,
        })?;
        let mut new_layouts = self.new_layouts.lock().expect("the layouts lock");
        for table in layouts.keys() {
            new_layouts.remove(table);
        }
        Ok(())
    }

    /// Forget every logged key, durably (see [`StateStore::clear_written`]). The caller
    /// guarantees that no instance appends to a log meanwhile: the start-up calls it before
    /// any instance runs.
    pub fn clear_written(&self) -> Result<()> {
        clear_log_dir(&self.dir)
    }
}

/// One instance's part of the job's state: rows written since the last checkpoint (which
/// its reads see first), the rows its last checkpoint froze while that commits (seen
/// next, then the engine's), the journal, and the logs of written keys of the INSERTs it
/// runs. Instances never write the same row: a state table, a MERGE view and an
/// operator's state belong to one INSERT, and an INSERT's keyed stage to one instance.
///
/// [`StateStore::open`] makes a store alone, which also commits its own writes
/// ([`StateStore::checkpoint`]); a job gets its parts from [`Store::part`] and the
/// coordinator commits for all of them.
pub struct StateStore {
    /// How many ranged rows [`Self::get_ranged_many`] has been asked for, each of which
    /// comes back as a copy; counted only in tests.
    #[cfg(test)]
    rows_asked: std::sync::atomic::AtomicU64,
    /// The storage engine: the only part that knows about fjall and hashed keys.
    engine: Arc<Engine>,
    /// Rows written since the last checkpoint: `None` is a delete.
    /// Per table, written key -> value.
    overlay: Overlay,
    /// The overlay [`Self::freeze`] set aside, until [`Self::complete`] of its epoch.
    frozen: Option<Arc<Overlay>>,
    /// Layouts of state tables seen for the first time (a store alone), stored at its next
    /// checkpoint.
    new_layouts: HashMap<String, String>,
    /// The state directory, which holds the logs of written keys.
    dir: PathBuf,
    /// Names this instance's logs.
    owner: String,
    /// The epoch the next [`Self::freeze`] names, and the one logs now go to.
    epoch: u64,
    /// The open log of each INSERT that has logged keys in this epoch.
    logs: HashMap<String, File>,
    /// The logs this instance has made, by epoch, until [`Self::complete`] removes them.
    log_files: Vec<(u64, PathBuf)>,
    /// While recording ([`Self::start_journal`]): the writes made since.
    journal: Option<Vec<Written>>,
}

impl StateStore {
    /// A store used alone, with its own engine.
    pub fn open(dir: &Path) -> Result<Self> {
        Ok(Self::attach(
            Arc::new(Engine::open(dir, &options::StateStoreOptions::default())?),
            dir,
            "alone",
        ))
    }

    fn attach(engine: Arc<Engine>, dir: &Path, owner: &str) -> Self {
        StateStore {
            #[cfg(test)]
            rows_asked: Default::default(),
            engine,
            overlay: Overlay::default(),
            frozen: None,
            new_layouts: HashMap::new(),
            dir: dir.to_path_buf(),
            owner: owner.to_string(),
            epoch: 1,
            logs: HashMap::new(),
            log_files: Vec::new(),
            journal: None,
        }
    }

    /// The source offsets of the last checkpoint, if there is one.
    pub fn offsets(&self) -> Result<Offsets> {
        self.engine.offsets()
    }

    /// Check a state table's declared layout against the one its stored rows were written
    /// with. Rows are stored by position, so any change would misread them.
    pub fn check_layout(&mut self, table: &str, schema: &Schema, primary_key: &[usize]) -> Result<()> {
        check_layout(&self.engine, &mut self.new_layouts, table, schema, primary_key)
    }

    /// A value stored by the last checkpoint's `meta`.
    pub fn meta(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.engine.meta(key)
    }

    /// The keys stored by checkpoints' `meta` that start with `prefix`.
    pub fn meta_keys(&self, prefix: &str) -> Result<Vec<String>> {
        self.engine.meta_keys(prefix)
    }

    pub fn get(&self, table: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(value) = self.overlay.rows.get(table).and_then(|t| t.get(key)) {
            return Ok(value.clone());
        }
        if let Some(value) = self
            .frozen
            .as_ref()
            .and_then(|f| f.rows.get(table))
            .and_then(|t| t.get(key))
        {
            return Ok(value.clone());
        }
        self.engine.get(table, key)
    }

    /// Every committed row of a table, in key order.
    pub fn scan(&self, table: &str) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.engine.scan(table)
    }

    /// Read several keys of one table in a single read transaction.
    pub fn get_many(&self, table: &str, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        let written = self.overlay.rows.get(table);
        let frozen = self.frozen.as_ref().and_then(|f| f.rows.get(table));
        layered(
            keys,
            |key| {
                written
                    .and_then(|t| t.get(key))
                    .or_else(|| frozen.and_then(|t| t.get(key)))
                    .cloned()
            },
            |missing| self.engine.get_many(table, missing),
        )
    }

    /// Start recording `put` writes, so that [`Self::undo_journal`] can take them back,
    /// until [`Self::keep_journal`] or [`Self::undo_journal`].
    pub fn start_journal(&mut self) {
        debug_assert!(self.journal.is_none(), "a journal is already recording");
        self.journal = Some(Vec::new());
    }

    /// Stop recording and keep the writes.
    pub fn keep_journal(&mut self) {
        self.journal = None;
    }

    /// Stop recording and take back every `put` write since [`Self::start_journal`],
    /// leaving the store as it was then. Ranged writes are not journaled.
    pub fn undo_journal(&mut self) {
        for (table, key, before) in self.journal.take().expect("a journal is recording").into_iter().rev() {
            match before {
                Some(value) => {
                    self.overlay.rows.entry(table).or_default().insert(key, value);
                }
                None => {
                    if let Some(rows) = self.overlay.rows.get_mut(&table) {
                        rows.remove(&key);
                    }
                }
            }
        }
    }

    pub fn put(&mut self, table: &str, key: Vec<u8>, value: Option<Vec<u8>>) {
        if let Some(journal) = &mut self.journal {
            let before = self.overlay.rows.get(table).and_then(|rows| rows.get(&key)).cloned();
            journal.push((table.to_string(), key.clone(), before));
        }
        match self.overlay.rows.get_mut(table) {
            Some(rows) => {
                rows.insert(key, value);
            }
            None => {
                self.overlay
                    .rows
                    .insert(table.to_string(), HashMap::from([(key, value)]));
            }
        }
    }

    /// Write one row of a ranged table at the next checkpoint (`None` deletes it). The key
    /// is stored as it is, so its leading bytes decide where it sorts: a ranged table's
    /// keys start with a key group (see [`Self::cursor_ranged`]).
    pub fn put_ranged(&mut self, table: &str, key: Vec<u8>, value: Option<Vec<u8>>) {
        let rows = ranged_of(&mut self.overlay.ranged, table);
        match rows.get_mut(&key) {
            // A row no checkpoint has seen is deleted by forgetting it: a delete marker
            // for it would be written, and every later read of its range would pass it.
            Some(pending) if pending.inserted && value.is_none() => {
                rows.remove(&key);
            }
            Some(pending) => pending.value = value,
            None => {
                rows.insert(key, value.into());
            }
        }
    }

    /// Write a row the committed store does not have, unless a write of it is waiting for
    /// a checkpoint: the caller never writes a row that is already there, as a timer is
    /// only set when a key's due time changes. A row with nothing waiting, in this epoch
    /// or the frozen one, is then known to be new, and deleting it before the next
    /// checkpoint leaves nothing behind. A row written over a waiting delete is not: the
    /// delete still has a committed row to remove.
    pub fn insert_ranged(&mut self, table: &str, key: Vec<u8>, value: Vec<u8>) {
        let frozen = self
            .frozen
            .as_ref()
            .and_then(|f| f.ranged.get(table))
            .is_some_and(|rows| rows.contains_key(&key));
        let rows = ranged_of(&mut self.overlay.ranged, table);
        match rows.get_mut(&key) {
            Some(pending) => pending.value = Some(value),
            None => {
                debug_assert!(
                    frozen
                        || self
                            .engine
                            .get_ranged_many(table, &[&key])
                            .is_ok_and(|rows| rows[0].is_none()),
                    "a row inserted into {table} is already committed"
                );
                rows.insert(
                    key,
                    Pending {
                        value: Some(value),
                        inserted: !frozen,
                    },
                );
            }
        }
    }

    /// Empty the scratch table `table` (see [`Self::put_scratch`]).
    pub fn clear_scratch(&self, table: &str) -> Result<()> {
        self.engine.clear_scratch(table)
    }

    /// Write rows to the scratch table `table`, which a step sorts through. It is not part
    /// of a checkpoint, and opening the store drops it.
    pub fn put_scratch(&self, table: &str, rows: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        self.engine.put_scratch(table, rows)
    }

    /// At most `limit` rows of the scratch table `table` from `from` on, in key order.
    pub fn scan_scratch(&self, table: &str, from: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.engine.scan_scratch(table, from, limit)
    }

    /// The rows of a ranged table under these keys as the next checkpoint would leave
    /// them, in one read, in the caller's order.
    pub fn get_ranged_many(&self, table: &str, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        #[cfg(test)]
        self.rows_asked
            .fetch_add(keys.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let written = self.overlay.ranged.get(table);
        let frozen = self.frozen.as_ref().and_then(|f| f.ranged.get(table));
        layered(
            keys,
            |key| {
                written
                    .and_then(|t| t.get(key))
                    .or_else(|| frozen.and_then(|t| t.get(key)))
                    .map(|pending| pending.value.clone())
            },
            |missing| self.engine.get_ranged_many(table, missing),
        )
    }

    /// The rows of a ranged table whose key is at least `from` and below `to` (no upper
    /// bound for `None`), in key order, as the next checkpoint would leave them: the
    /// committed rows with the frozen epoch's and this epoch's writes applied (a delete
    /// hides a row). It is one read of the committed rows, made as the rows are asked for:
    /// nothing outside the range or past the last row taken is read, so several ranges can
    /// be merged while each is read only as far as the merge goes.
    pub fn cursor_ranged<'a>(
        &'a self,
        table: &str,
        from: &[u8],
        to: Option<&[u8]>,
    ) -> Result<impl Iterator<Item = Result<(Vec<u8>, Vec<u8>)>> + use<'a>> {
        let to = to.map(|to| to.max(from));
        let range = (
            Bound::Included(from.to_vec()),
            to.map_or(Bound::Unbounded, |to| Bound::Excluded(to.to_vec())),
        );
        let written = self.overlay.ranged.get(table);
        let frozen = self.frozen.as_ref().and_then(|f| f.ranged.get(table));
        let mut written = written
            .map(|rows| rows.range::<Vec<u8>, _>(range.clone()))
            .into_iter()
            .flatten()
            .peekable();
        let mut frozen = frozen
            .map(|rows| rows.range::<Vec<u8>, _>(range))
            .into_iter()
            .flatten()
            .peekable();
        // The writes of both epochs in key order, this epoch's over the frozen one's.
        let mut pending = std::iter::from_fn(move || match (frozen.peek(), written.peek()) {
            (Some((old, _)), Some((new, _))) => match old.cmp(new) {
                Ordering::Less => frozen.next(),
                Ordering::Greater => written.next(),
                Ordering::Equal => {
                    frozen.next();
                    written.next()
                }
            },
            (Some(_), None) => frozen.next(),
            (None, _) => written.next(),
        })
        .peekable();
        let mut committed = self.engine.ranged_rows(table, from, to)?.peekable();
        Ok(std::iter::from_fn(move || {
            loop {
                // Where the next write sits against the next committed row.
                let order = match (committed.peek(), pending.peek()) {
                    (None, None) => return None,
                    (Some(Err(_)), _) | (Some(_), None) => Ordering::Greater,
                    (None, Some(_)) => Ordering::Less,
                    (Some(Ok((key, _))), Some((new, _))) => new.as_slice().cmp(key),
                };
                if order == Ordering::Greater {
                    return committed
                        .next()
                        .map(|row| row.map(|(key, value)| (key.to_vec(), value.to_vec())));
                }
                if order == Ordering::Equal {
                    committed.next();
                }
                let (key, written) = pending.next()?;
                if let Some(value) = &written.value {
                    return Some(Ok((key.clone(), value.clone())));
                }
            }
        }))
    }

    /// The log of `insert`'s keys for this instance and epoch: `written/<insert>/<owner>.<epoch>.log`.
    fn log_path(&self, insert: &str, epoch: u64) -> PathBuf {
        log_dir(&self.dir)
            .join(insert)
            .join(format!("{}.{epoch}.log", self.owner))
    }

    /// Record, durably and at once, the keys of `insert` the sink is about to be sent. A
    /// checkpoint forgets them (what the sink holds is then what the checkpoint holds);
    /// after a crash they are the keys whose rows in the sink may differ from the
    /// checkpoint's.
    ///
    /// The keys go to a file of their own per instance and epoch, `written/<insert>/<owner>.<epoch>.log`
    /// (the epoch is that of the next barrier): a header record holding `query` (the
    /// INSERT's query, so that keys are never read back under a query they do not belong
    /// to), then one record per call holding its keys. Each record carries its length and
    /// a checksum, so a damaged tail is recognised. It is appended to in one write and
    /// synced before this returns. An append-only list that is removed wholesale needs
    /// no index.
    pub fn log_written(&mut self, insert: &str, query: &str, keys: &[Vec<u8>]) -> Result<()> {
        let mut bytes = Vec::new();
        let created = !self.logs.contains_key(insert);
        if created {
            let path = self.log_path(insert, self.epoch);
            // The first log since the logs were last removed: make sure the directories
            // that hold the logs survive a crash, whether or not this process made them
            // (an earlier one may have died before syncing them).
            let parent = path.parent().expect("a log has a directory").to_path_buf();
            std::fs::create_dir_all(&parent)?;
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .with_context(|| format!("open the log of written keys of INSERT {insert}"))?;
            // A restart removes every log, so a file here is new: every run starts its
            // logs afresh and never appends after a bad tail.
            push_record(&mut bytes, query.as_bytes());
            self.logs.insert(insert.to_string(), file);
            self.log_files.push((self.epoch, path));
            File::open(&parent)?.sync_all()?;
            File::open(log_dir(&self.dir))?.sync_all()?;
            File::open(&self.dir)?.sync_all()?;
        }
        let mut append = Vec::new();
        append.extend_from_slice(&(keys.len() as u32).to_le_bytes());
        for key in keys {
            append.extend_from_slice(&(key.len() as u32).to_le_bytes());
            append.extend_from_slice(key);
        }
        push_record(&mut bytes, &append);
        let file = self.logs.get_mut(insert).expect("opened above");
        file.write_all(&bytes)?;
        file.sync_data()?;
        Ok(())
    }

    /// The INSERTs that have logged keys since the last checkpoint, each with the query its
    /// keys belong to.
    pub fn written_queries(&self) -> Result<BTreeMap<String, String>> {
        Ok(read_logs(&self.dir)?
            .into_iter()
            .map(|(insert, (query, _))| (insert, query))
            .collect())
    }

    /// The keys logged for `insert` since the last checkpoint, by every instance and epoch,
    /// each once, in key order.
    pub fn written(&self, insert: &str) -> Result<Vec<Vec<u8>>> {
        Ok(read_logs(&self.dir)?
            .remove(insert)
            .map(|(_, keys)| keys)
            .unwrap_or_default())
    }

    /// Forget every logged key, durably: each log is truncated to empty, removed, and the
    /// directory synced. A checkpoint does so after the engine has committed and synced
    /// the batch. A crash between the commit and this leaves keys whose re-emit sends the
    /// checkpoint's own rows, which is harmless and correct.
    pub fn clear_written(&mut self) -> Result<()> {
        self.logs.clear();
        self.log_files.clear();
        clear_log_dir(&self.dir)
    }

    /// How many reads of the committed store have been made; exists only in tests.
    #[cfg(test)]
    pub(crate) fn committed_reads(&self) -> u64 {
        self.engine.reads()
    }

    /// How many ranged rows have been asked for by key; exists only in tests.
    #[cfg(test)]
    pub(crate) fn ranged_rows_asked(&self) -> u64 {
        self.rows_asked.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The number of writes waiting for the next checkpoint.
    pub fn pending_writes(&self) -> usize {
        let rows: usize = self.overlay.rows.values().map(HashMap::len).sum();
        let ranged: usize = self.overlay.ranged.values().map(BTreeMap::len).sum();
        rows + ranged
    }

    /// A barrier's cut: set the pending writes aside as epoch `epoch`, to be committed by
    /// the coordinator, and close this epoch's logs; later writes and logs belong to the
    /// next epoch. Reads still see the frozen rows, until [`Self::complete`].
    pub fn freeze(&mut self, epoch: u64) -> Arc<Overlay> {
        assert_eq!(epoch, self.epoch, "checkpoints are numbered in order");
        assert!(
            self.frozen.is_none(),
            "epoch {epoch} was frozen before the last one completed"
        );
        let frozen = Arc::new(std::mem::take(&mut self.overlay));
        self.frozen = Some(frozen.clone());
        self.logs.clear();
        self.epoch += 1;
        frozen
    }

    /// The commit of epoch `epoch` succeeded: drop its frozen rows (the engine has them
    /// now) and remove this instance's logs of epochs up to it, durably. Never called
    /// after a failed commit, so nothing is removed then.
    pub fn complete(&mut self, epoch: u64) -> Result<()> {
        self.frozen = None;
        let (done, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.log_files)
            .into_iter()
            .partition(|(logged, _)| *logged <= epoch);
        self.log_files = kept;
        if done.is_empty() {
            return Ok(());
        }
        for (_, path) in &done {
            remove_log(path)?;
            if let Some(parent) = path.parent() {
                File::open(parent)?.sync_all()?;
            }
        }
        Ok(())
    }

    /// Commit the pending writes, the source offsets and `meta` values atomically and
    /// durably (a store used alone).
    pub fn checkpoint(&mut self, offsets: &Offsets, meta: &[(String, Vec<u8>)]) -> Result<()> {
        self.engine.commit(&Changes {
            rows: vec![&self.overlay.rows],
            ranged: vec![&self.overlay.ranged],
            offsets,
            layouts: &self.new_layouts,
            meta,
            meta_removed: &[],
        })?;
        self.overlay = Overlay::default();
        self.new_layouts.clear();
        self.clear_written()
    }

    /// The number of entries a checkpoint of the pending writes would write.
    #[cfg(test)]
    fn batch_len(&self) -> usize {
        let empty = Offsets::new();
        self.engine
            .batch_len(&Changes {
                rows: vec![&self.overlay.rows],
                ranged: vec![&self.overlay.ranged],
                offsets: &empty,
                layouts: &self.new_layouts,
                meta: &[],
                meta_removed: &[],
            })
            .unwrap()
    }
}

fn check_layout(
    engine: &Engine,
    new_layouts: &mut HashMap<String, String>,
    table: &str,
    schema: &Schema,
    primary_key: &[usize],
) -> Result<()> {
    engine::check_table_name(table)?;
    let layout = serde_json::to_string(&(
        schema
            .fields()
            .iter()
            .map(|f| (f.name(), f.data_type().to_string(), f.is_nullable()))
            .collect::<Vec<_>>(),
        primary_key,
    ))?;
    match engine.layout(table)? {
        Some(stored) if stored != layout => bail!(
            "state table {table} is declared differently from when its state was stored \
             (stored: {stored}; declared: {layout}). Changing a state table's columns needs a new state directory"
        ),
        Some(_) => {}
        None => {
            new_layouts.insert(table.to_string(), layout);
        }
    }
    Ok(())
}

fn log_dir(dir: &Path) -> PathBuf {
    dir.join("written")
}

/// Every INSERT's keys, from every instance's and epoch's log: INSERT -> (query, keys).
fn read_logs(dir: &Path) -> Result<BTreeMap<String, Log>> {
    let mut out: BTreeMap<String, (String, std::collections::BTreeSet<Vec<u8>>)> = BTreeMap::new();
    let inserts = match std::fs::read_dir(log_dir(dir)) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(e.into()),
    };
    for insert in inserts {
        let insert = insert?.path();
        refuse_an_old_log(&insert)?;
        let Some(name) = insert.file_name().and_then(|n| n.to_str()).map(str::to_string) else {
            continue;
        };
        for entry in std::fs::read_dir(&insert)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) != Some("log") {
                continue;
            }
            if let Some((query, keys)) = read_log(&path)? {
                let entry = out
                    .entry(name.clone())
                    .or_insert_with(|| (query.clone(), Default::default()));
                // One INSERT's logs all carry its query: a log of another query is a
                // changed job, which the caller refuses.
                if entry.0 != query {
                    bail!(
                        "the logs of INSERT {name} hold keys of two different queries; the job needs a new state directory"
                    );
                }
                entry.1.extend(keys);
            }
        }
    }
    Ok(out
        .into_iter()
        .map(|(insert, (query, keys))| (insert, (query, keys.into_iter().collect())))
        .collect())
}

/// The logs of an earlier version were files of their own in `written/`, one per INSERT;
/// now each INSERT has a directory of logs.
fn refuse_an_old_log(path: &Path) -> Result<()> {
    if path.is_file() {
        bail!(
            "the state directory holds {}, a log of written keys in the layout of an earlier version; it needs a new state directory",
            path.display()
        );
    }
    Ok(())
}

/// Truncate and remove one log (so no filesystem keeps its bytes past a crash).
fn remove_log(path: &Path) -> Result<()> {
    match OpenOptions::new().write(true).open(path) {
        Ok(file) => file.set_len(0)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    }
    std::fs::remove_file(path)?;
    Ok(())
}

/// Truncate and remove every log, then sync the directory.
fn clear_log_dir(dir: &Path) -> Result<()> {
    let inserts = match std::fs::read_dir(log_dir(dir)) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    for insert in inserts {
        let insert = insert?.path();
        refuse_an_old_log(&insert)?;
        for entry in std::fs::read_dir(&insert)? {
            remove_log(&entry?.path())?;
        }
        std::fs::remove_dir(&insert)?;
    }
    File::open(log_dir(dir))?.sync_all()?;
    Ok(())
}

/// Column types a state table may hold.
pub fn supported_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Timestamp(_, _)
    )
}

/// Whether [`encode`] can store values of this type: what state tables hold, plus every
/// scalar, list, struct, map, union, run-end-encoded and dictionary type aggregate states
/// and window keys use. A direct dictionary of dictionary is refused, as main's Arrow IPC
/// snapshot could not store one.
pub fn encodable(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null
        | DataType::Float16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => encodable(f.data_type()),
        DataType::Struct(fields) => fields.iter().all(|f| encodable(f.data_type())),
        DataType::Map(field, _) => match field.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => fields.iter().all(|f| encodable(f.data_type())),
            _ => false,
        },
        // A direct dictionary-of-dictionary failed to store on main (Arrow IPC refuses
        // it), so it stays refused; every other dictionary is stored as its value.
        DataType::Dictionary(index, value) => {
            !matches!(value.as_ref(), DataType::Dictionary(_, _)) && encodable(index) && encodable(value)
        }
        DataType::Union(fields, _) => fields.iter().all(|(_, f)| encodable(f.data_type())),
        DataType::RunEndEncoded(run_ends, values) => {
            matches!(
                run_ends.data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64
            ) && encodable(values.data_type())
        }
        other => supported_type(other),
    }
}

/// Encode values as bytes. The encoding is deterministic, so encoded keys compare equal
/// exactly when the values are equal. It is Koral's own, so stored state does not depend
/// on any library's internal format.
pub fn encode(values: &[ScalarValue]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for value in values {
        encode_one(&mut out, value)?;
    }
    Ok(out)
}

/// Append one value's encoding to `out`.
pub fn encode_one(out: &mut Vec<u8>, value: &ScalarValue) -> Result<()> {
    // A union whose selected branch is NULL still names its branch: keep that before the
    // null tag, which would otherwise lose the type id (and make two null branches equal).
    if let ScalarValue::Union(Some((type_id, value)), _, _) = value {
        out.push(19);
        out.push(*type_id as u8);
        return encode_one(out, value);
    }
    if value.is_null() {
        out.push(0);
        return Ok(());
    }
    match value {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => {
            out.push(1);
            push_bytes(out, s.as_bytes());
        }
        ScalarValue::Boolean(Some(b)) => out.extend_from_slice(&[2, *b as u8]),
        ScalarValue::Int8(Some(v)) => push_int(out, *v as i64),
        ScalarValue::Int16(Some(v)) => push_int(out, *v as i64),
        ScalarValue::Int32(Some(v)) => push_int(out, *v as i64),
        ScalarValue::Int64(Some(v)) => push_int(out, *v),
        ScalarValue::Float32(Some(v)) => push_float(out, *v as f64),
        ScalarValue::Float64(Some(v)) => push_float(out, *v),
        ScalarValue::Date32(Some(v)) => push_int(out, *v as i64),
        ScalarValue::Date64(Some(v))
        | ScalarValue::Time64Microsecond(Some(v))
        | ScalarValue::Time64Nanosecond(Some(v))
        | ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _)
        | ScalarValue::DurationSecond(Some(v))
        | ScalarValue::DurationMillisecond(Some(v))
        | ScalarValue::DurationMicrosecond(Some(v))
        | ScalarValue::DurationNanosecond(Some(v)) => push_int(out, *v),
        ScalarValue::Time32Second(Some(v))
        | ScalarValue::Time32Millisecond(Some(v))
        | ScalarValue::IntervalYearMonth(Some(v)) => push_int(out, *v as i64),
        ScalarValue::List(list) => push_list(out, list.value(0))?,
        ScalarValue::LargeList(list) => push_list(out, list.value(0))?,
        ScalarValue::Struct(s) => {
            out.push(6);
            for column in s.columns() {
                encode_one(out, &ScalarValue::try_from_array(column, 0)?)?;
            }
        }
        ScalarValue::UInt8(Some(v)) => push_uint(out, *v as u64),
        ScalarValue::UInt16(Some(v)) => push_uint(out, *v as u64),
        ScalarValue::UInt32(Some(v)) => push_uint(out, *v as u64),
        ScalarValue::UInt64(Some(v)) => push_uint(out, *v),
        ScalarValue::Decimal32(Some(v), _, _) => {
            out.push(10);
            out.extend_from_slice(&v.to_be_bytes());
        }
        ScalarValue::Decimal64(Some(v), _, _) => {
            out.push(11);
            out.extend_from_slice(&v.to_be_bytes());
        }
        ScalarValue::Decimal128(Some(v), _, _) => {
            out.push(8);
            out.extend_from_slice(&v.to_be_bytes());
        }
        ScalarValue::Decimal256(Some(v), _, _) => {
            out.push(12);
            out.extend_from_slice(&v.to_be_bytes());
        }
        ScalarValue::IntervalDayTime(Some(v)) => {
            out.push(13);
            out.extend_from_slice(&v.days.to_be_bytes());
            out.extend_from_slice(&v.milliseconds.to_be_bytes());
        }
        ScalarValue::IntervalMonthDayNano(Some(v)) => {
            out.push(14);
            out.extend_from_slice(&v.months.to_be_bytes());
            out.extend_from_slice(&v.days.to_be_bytes());
            out.extend_from_slice(&v.nanoseconds.to_be_bytes());
        }
        ScalarValue::Binary(Some(b))
        | ScalarValue::LargeBinary(Some(b))
        | ScalarValue::BinaryView(Some(b))
        | ScalarValue::FixedSizeBinary(_, Some(b)) => {
            out.push(9);
            push_bytes(out, b);
        }
        ScalarValue::Float16(Some(v)) => {
            out.push(15);
            out.extend_from_slice(&v.to_bits().to_be_bytes());
        }
        ScalarValue::Dictionary(_, value) | ScalarValue::RunEndEncoded(_, _, value) => encode_one(out, value)?,
        ScalarValue::Map(map) => {
            out.push(16);
            let entries = map.value(0);
            out.extend_from_slice(&(entries.len() as u32).to_be_bytes());
            for i in 0..entries.len() {
                encode_one(out, &ScalarValue::try_from_array(entries.column(0), i)?)?;
                encode_one(out, &ScalarValue::try_from_array(entries.column(1), i)?)?;
            }
        }
        ScalarValue::FixedSizeList(list) => {
            out.push(17);
            let elements = list.value(0);
            for i in 0..elements.len() {
                encode_one(out, &ScalarValue::try_from_array(&elements, i)?)?;
            }
        }
        ScalarValue::ListView(list) => {
            out.push(18);
            let elements = list.value(0);
            out.extend_from_slice(&(elements.len() as u32).to_be_bytes());
            for i in 0..elements.len() {
                encode_one(out, &ScalarValue::try_from_array(&elements, i)?)?;
            }
        }
        ScalarValue::LargeListView(list) => {
            out.push(18);
            let elements = list.value(0);
            out.extend_from_slice(&(elements.len() as u32).to_be_bytes());
            for i in 0..elements.len() {
                encode_one(out, &ScalarValue::try_from_array(&elements, i)?)?;
            }
        }
        other => bail!("Koral cannot store {} values yet", other.data_type()),
    }
    Ok(())
}

/// Append the encoding ([`encode_one`]) of row `row` of `array`. The common types are
/// written straight from the array; any other goes through its [`ScalarValue`].
pub fn encode_row(out: &mut Vec<u8>, array: &dyn datafusion::arrow::array::Array, row: usize) -> Result<()> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::{Int8Type, Int16Type, Int32Type, Int64Type};
    if array.is_null(row) {
        out.push(0);
        return Ok(());
    }
    match array.data_type() {
        DataType::Utf8 => {
            out.push(1);
            push_bytes(out, array.as_string::<i32>().value(row).as_bytes());
        }
        DataType::LargeUtf8 => {
            out.push(1);
            push_bytes(out, array.as_string::<i64>().value(row).as_bytes());
        }
        DataType::Int8 => push_int(out, array.as_primitive::<Int8Type>().value(row) as i64),
        DataType::Int16 => push_int(out, array.as_primitive::<Int16Type>().value(row) as i64),
        DataType::Int32 => push_int(out, array.as_primitive::<Int32Type>().value(row) as i64),
        DataType::Int64 => push_int(out, array.as_primitive::<Int64Type>().value(row)),
        _ => encode_one(out, &ScalarValue::try_from_array(array, row)?)?,
    }
    Ok(())
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn push_list(out: &mut Vec<u8>, elements: datafusion::arrow::array::ArrayRef) -> Result<()> {
    out.push(5);
    out.extend_from_slice(&(elements.len() as u32).to_be_bytes());
    for i in 0..elements.len() {
        encode_one(out, &ScalarValue::try_from_array(&elements, i)?)?;
    }
    Ok(())
}

fn push_int(out: &mut Vec<u8>, v: i64) {
    out.push(3);
    out.extend_from_slice(&v.to_be_bytes());
}

fn push_uint(out: &mut Vec<u8>, v: u64) {
    out.push(7);
    out.extend_from_slice(&v.to_be_bytes());
}

fn push_float(out: &mut Vec<u8>, v: f64) {
    out.push(4);
    out.extend_from_slice(&v.to_bits().to_be_bytes());
}

/// Decode values encoded by [`encode`] as the given types.
pub fn decode(mut bytes: &[u8], types: &[DataType]) -> Result<Vec<ScalarValue>> {
    let mut out = Vec::with_capacity(types.len());
    for data_type in types {
        out.push(decode_one(&mut bytes, data_type)?);
    }
    if !bytes.is_empty() {
        bail!("state row is longer than its table");
    }
    Ok(out)
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if bytes.len() < n {
        bail!("state row is truncated");
    }
    let (head, rest) = bytes.split_at(n);
    *bytes = rest;
    Ok(head)
}

/// Read one value of type `data_type` from the front of `bytes`.
pub fn decode_one(bytes: &mut &[u8], data_type: &DataType) -> Result<ScalarValue> {
    use datafusion::arrow::array::{ArrayRef, LargeListArray, ListArray, MapArray, StructArray, new_empty_array};
    use datafusion::arrow::buffer::OffsetBuffer;
    use std::sync::Arc;
    if let DataType::Dictionary(key_type, value_type) = data_type {
        let value = decode_one(bytes, value_type)?;
        return Ok(ScalarValue::Dictionary(key_type.clone(), Box::new(value)));
    }
    if let DataType::RunEndEncoded(run_ends_field, values_field) = data_type {
        let value = decode_one(bytes, values_field.data_type())?;
        return Ok(ScalarValue::RunEndEncoded(
            run_ends_field.clone(),
            values_field.clone(),
            Box::new(value),
        ));
    }
    let Some((&tag, rest)) = bytes.split_first() else {
        bail!("state row is shorter than its table");
    };
    *bytes = rest;
    if tag == 0 {
        return Ok(ScalarValue::try_from(data_type)?);
    }
    Ok(match (tag, data_type) {
        (1, _) => {
            let len = u32::from_be_bytes(take(bytes, 4)?.try_into()?) as usize;
            let s = String::from_utf8(take(bytes, len)?.to_vec())?;
            ScalarValue::try_from(data_type)?.with_string(s)?
        }
        (2, DataType::Boolean) => ScalarValue::Boolean(Some(take(bytes, 1)?[0] != 0)),
        (3, _) => {
            let v = i64::from_be_bytes(take(bytes, 8)?.try_into()?);
            match data_type {
                DataType::Int8 => ScalarValue::Int8(Some(v as i8)),
                DataType::Int16 => ScalarValue::Int16(Some(v as i16)),
                DataType::Int32 => ScalarValue::Int32(Some(v as i32)),
                DataType::Int64 => ScalarValue::Int64(Some(v)),
                DataType::Date32 => ScalarValue::Date32(Some(v as i32)),
                DataType::Date64 => ScalarValue::Date64(Some(v)),
                DataType::Time32(TimeUnit::Second) => ScalarValue::Time32Second(Some(v as i32)),
                DataType::Time32(TimeUnit::Millisecond) => ScalarValue::Time32Millisecond(Some(v as i32)),
                DataType::Time64(TimeUnit::Microsecond) => ScalarValue::Time64Microsecond(Some(v)),
                DataType::Time64(TimeUnit::Nanosecond) => ScalarValue::Time64Nanosecond(Some(v)),
                DataType::Duration(TimeUnit::Second) => ScalarValue::DurationSecond(Some(v)),
                DataType::Duration(TimeUnit::Millisecond) => ScalarValue::DurationMillisecond(Some(v)),
                DataType::Duration(TimeUnit::Microsecond) => ScalarValue::DurationMicrosecond(Some(v)),
                DataType::Duration(TimeUnit::Nanosecond) => ScalarValue::DurationNanosecond(Some(v)),
                DataType::Interval(IntervalUnit::YearMonth) => ScalarValue::IntervalYearMonth(Some(v as i32)),
                DataType::Timestamp(TimeUnit::Second, tz) => ScalarValue::TimestampSecond(Some(v), tz.clone()),
                DataType::Timestamp(TimeUnit::Millisecond, tz) => {
                    ScalarValue::TimestampMillisecond(Some(v), tz.clone())
                }
                DataType::Timestamp(TimeUnit::Microsecond, tz) => {
                    ScalarValue::TimestampMicrosecond(Some(v), tz.clone())
                }
                DataType::Timestamp(TimeUnit::Nanosecond, tz) => ScalarValue::TimestampNanosecond(Some(v), tz.clone()),
                other => bail!("state row holds an integer where {other} was expected"),
            }
        }
        (4, DataType::Float32) => ScalarValue::Float32(Some(f64::from_bits(u64::from_be_bytes(
            take(bytes, 8)?.try_into()?,
        )) as f32)),
        (4, DataType::Float64) => {
            ScalarValue::Float64(Some(f64::from_bits(u64::from_be_bytes(take(bytes, 8)?.try_into()?))))
        }
        (5, DataType::List(field) | DataType::LargeList(field)) => {
            let n = u32::from_be_bytes(take(bytes, 4)?.try_into()?) as usize;
            let mut values = Vec::with_capacity(n);
            for _ in 0..n {
                values.push(decode_one(bytes, field.data_type())?);
            }
            let elements: ArrayRef = if values.is_empty() {
                new_empty_array(field.data_type())
            } else {
                ScalarValue::iter_to_array(values)?
            };
            // The stored element type, exactly (iter_to_array may widen nullability).
            let elements = datafusion::arrow::compute::cast(&elements, field.data_type())?;
            match data_type {
                DataType::List(_) => ScalarValue::List(Arc::new(ListArray::try_new(
                    field.clone(),
                    OffsetBuffer::from_lengths([n]),
                    elements,
                    None,
                )?)),
                _ => ScalarValue::LargeList(Arc::new(LargeListArray::try_new(
                    field.clone(),
                    OffsetBuffer::from_lengths([n]),
                    elements,
                    None,
                )?)),
            }
        }
        (6, DataType::Struct(fields)) => {
            let mut columns = Vec::with_capacity(fields.len());
            for f in fields {
                columns.push(decode_one(bytes, f.data_type())?.to_array()?);
            }
            ScalarValue::Struct(Arc::new(StructArray::try_new(fields.clone(), columns, None)?))
        }
        (7, _) => {
            let v = u64::from_be_bytes(take(bytes, 8)?.try_into()?);
            match data_type {
                DataType::UInt8 => ScalarValue::UInt8(Some(v as u8)),
                DataType::UInt16 => ScalarValue::UInt16(Some(v as u16)),
                DataType::UInt32 => ScalarValue::UInt32(Some(v as u32)),
                DataType::UInt64 => ScalarValue::UInt64(Some(v)),
                other => bail!("state row holds an unsigned integer where {other} was expected"),
            }
        }
        (8, DataType::Decimal128(p, s)) => {
            ScalarValue::Decimal128(Some(i128::from_be_bytes(take(bytes, 16)?.try_into()?)), *p, *s)
        }
        (9, _) => {
            let len = u32::from_be_bytes(take(bytes, 4)?.try_into()?) as usize;
            let b = take(bytes, len)?.to_vec();
            match data_type {
                DataType::Binary => ScalarValue::Binary(Some(b)),
                DataType::LargeBinary => ScalarValue::LargeBinary(Some(b)),
                DataType::BinaryView => ScalarValue::BinaryView(Some(b)),
                DataType::FixedSizeBinary(size) if b.len() == *size as usize => {
                    ScalarValue::FixedSizeBinary(*size, Some(b))
                }
                DataType::FixedSizeBinary(_) => bail!("state row holds the wrong number of fixed-size bytes"),
                other => bail!("state row holds bytes where {other} was expected"),
            }
        }
        (15, DataType::Float16) => {
            let bits = u16::from_be_bytes(take(bytes, 2)?.try_into()?);
            let buffer = datafusion::arrow::buffer::Buffer::from_vec(bits.to_le_bytes().to_vec());
            let data = datafusion::arrow::array::ArrayDataBuilder::new(DataType::Float16)
                .len(1)
                .add_buffer(buffer)
                .build()?;
            let array = datafusion::arrow::array::make_array(data);
            ScalarValue::try_from_array(&array, 0)?
        }
        (16, DataType::Map(field, ordered)) => {
            let n = u32::from_be_bytes(take(bytes, 4)?.try_into()?) as usize;
            let DataType::Struct(fields) = field.data_type() else {
                bail!("a MAP field is not a struct of keys and values");
            };
            ensure!(fields.len() == 2, "a MAP field has {} entries, not two", fields.len());
            let mut keys = Vec::with_capacity(n);
            let mut values = Vec::with_capacity(n);
            for _ in 0..n {
                keys.push(decode_one(bytes, fields[0].data_type())?);
                values.push(decode_one(bytes, fields[1].data_type())?);
            }
            let key_array: ArrayRef = if n == 0 {
                new_empty_array(fields[0].data_type())
            } else {
                ScalarValue::iter_to_array(keys)?
            };
            let key_array = datafusion::arrow::compute::cast(&key_array, fields[0].data_type())?;
            let value_array: ArrayRef = if n == 0 {
                new_empty_array(fields[1].data_type())
            } else {
                ScalarValue::iter_to_array(values)?
            };
            let value_array = datafusion::arrow::compute::cast(&value_array, fields[1].data_type())?;
            let entries = StructArray::try_new(fields.clone(), vec![key_array, value_array], None)?;
            let map = MapArray::try_new(field.clone(), OffsetBuffer::from_lengths([n]), entries, None, *ordered)?;
            ScalarValue::Map(Arc::new(map))
        }
        (17, DataType::FixedSizeList(field, size)) => {
            let mut values = Vec::with_capacity(*size as usize);
            for _ in 0..*size {
                values.push(decode_one(bytes, field.data_type())?);
            }
            let elements: ArrayRef = if values.is_empty() {
                new_empty_array(field.data_type())
            } else {
                ScalarValue::iter_to_array(values)?
            };
            let elements = datafusion::arrow::compute::cast(&elements, field.data_type())?;
            let list = datafusion::common::utils::SingleRowListArrayBuilder::new(elements)
                .with_field(field.as_ref())
                .build_fixed_size_list_array(*size as usize);
            ScalarValue::FixedSizeList(Arc::new(list))
        }
        (18, DataType::ListView(field) | DataType::LargeListView(field)) => {
            let n = u32::from_be_bytes(take(bytes, 4)?.try_into()?) as usize;
            let mut values = Vec::with_capacity(n);
            for _ in 0..n {
                values.push(decode_one(bytes, field.data_type())?);
            }
            let elements: ArrayRef = if n == 0 {
                new_empty_array(field.data_type())
            } else {
                ScalarValue::iter_to_array(values)?
            };
            let elements = datafusion::arrow::compute::cast(&elements, field.data_type())?;
            let builder =
                datafusion::common::utils::SingleRowListArrayBuilder::new(elements).with_field(field.as_ref());
            match data_type {
                DataType::ListView(_) => ScalarValue::ListView(Arc::new(builder.build_list_view_array())),
                _ => ScalarValue::LargeListView(Arc::new(builder.build_large_list_view_array())),
            }
        }
        (19, DataType::Union(fields, mode)) => {
            let type_id = take(bytes, 1)?[0] as i8;
            let (_, field) = fields
                .iter()
                .find(|(id, _)| *id == type_id)
                .ok_or_else(|| anyhow!("state row holds union type {type_id}, which the field does not have"))?;
            let value = decode_one(bytes, field.data_type())?;
            ScalarValue::Union(Some((type_id, Box::new(value))), fields.clone(), *mode)
        }
        (10, DataType::Decimal32(p, s)) => {
            ScalarValue::Decimal32(Some(i32::from_be_bytes(take(bytes, 4)?.try_into()?)), *p, *s)
        }
        (11, DataType::Decimal64(p, s)) => {
            ScalarValue::Decimal64(Some(i64::from_be_bytes(take(bytes, 8)?.try_into()?)), *p, *s)
        }
        (12, DataType::Decimal256(p, s)) => {
            ScalarValue::Decimal256(Some(i256::from_be_bytes(take(bytes, 32)?.try_into()?)), *p, *s)
        }
        (13, DataType::Interval(IntervalUnit::DayTime)) => {
            let bytes = take(bytes, 8)?;
            let days = i32::from_be_bytes(bytes[..4].try_into()?);
            let milliseconds = i32::from_be_bytes(bytes[4..].try_into()?);
            ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(days, milliseconds)))
        }
        (14, DataType::Interval(IntervalUnit::MonthDayNano)) => {
            let bytes = take(bytes, 16)?;
            let months = i32::from_be_bytes(bytes[..4].try_into()?);
            let days = i32::from_be_bytes(bytes[4..8].try_into()?);
            let nanoseconds = i64::from_be_bytes(bytes[8..].try_into()?);
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(months, days, nanoseconds)))
        }
        (tag, data_type) => bail!("state row value tag {tag} does not match type {data_type}"),
    })
}

/// Set a string scalar's value while keeping its exact string type.
trait WithString {
    fn with_string(self, s: String) -> Result<ScalarValue>;
}

impl WithString for ScalarValue {
    fn with_string(self, s: String) -> Result<ScalarValue> {
        Ok(match self {
            ScalarValue::Utf8(_) => ScalarValue::Utf8(Some(s)),
            ScalarValue::LargeUtf8(_) => ScalarValue::LargeUtf8(Some(s)),
            ScalarValue::Utf8View(_) => ScalarValue::Utf8View(Some(s)),
            other => bail!("state row holds a string where {} was expected", other.data_type()),
        })
    }
}

/// A log's query and its keys.
type Log = (String, Vec<Vec<u8>>);

/// One record: the payload's length, a CRC32C over that length and the payload, the
/// payload. A header's payload is the query; an append's is a key count and, for each
/// key, its length and bytes. One append is one record, so it is whole or not there.
fn push_record(out: &mut Vec<u8>, payload: &[u8]) {
    let len = (payload.len() as u32).to_le_bytes();
    out.extend_from_slice(&len);
    out.extend_from_slice(&crc32c::crc32c_append(crc32c::crc32c(&len), payload).to_le_bytes());
    out.extend_from_slice(payload);
}

/// The next whole record of `rest` (advancing it), or `None` where one is cut short,
/// empty (the zeros some filesystems leave where an unsynced append was) or fails its
/// checksum.
fn next_record<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
    let (head, tail) = rest.split_first_chunk::<8>()?;
    let len_bytes: [u8; 4] = head[..4].try_into().ok()?;
    let len = u32::from_le_bytes(len_bytes) as usize;
    let crc = u32::from_le_bytes(head[4..].try_into().ok()?);
    let payload = tail.get(..len)?;
    if len == 0 || crc32c::crc32c_append(crc32c::crc32c(&len_bytes), payload) != crc {
        return None;
    }
    *rest = &tail[len..];
    Some(payload)
}

/// A log's query and its keys, each once and in key order, from the records before the
/// first that is cut short or fails its checksum. `None` if the header is not whole:
/// nothing was sent after the first append's sync without a valid header, so such a log
/// holds no keys whose rows could be in the sink. Dropping a bad tail is right for the
/// same reason: only appends that were synced were followed by sends.
fn read_log(path: &Path) -> Result<Option<Log>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut rest = bytes.as_slice();
    let Some(header) = next_record(&mut rest) else {
        return Ok(None);
    };
    let Ok(query) = String::from_utf8(header.to_vec()) else {
        return Ok(None);
    };
    let mut keys = std::collections::BTreeSet::new();
    while let Some(mut append) = next_record(&mut rest) {
        // A record whose contents do not parse is as bad as a failed checksum.
        let Some((count, tail)) = append.split_first_chunk::<4>() else {
            break;
        };
        append = tail;
        let mut batch = Vec::new();
        let mut whole = true;
        for _ in 0..u32::from_le_bytes(*count) {
            let Some((len, tail)) = append.split_first_chunk::<4>() else {
                whole = false;
                break;
            };
            let Some(key) = tail.get(..u32::from_le_bytes(*len) as usize) else {
                whole = false;
                break;
            };
            append = &tail[key.len()..];
            batch.push(key.to_vec());
        }
        if !whole || !append.is_empty() {
            break;
        }
        keys.extend(batch);
    }
    Ok(Some((query, keys.into_iter().collect())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_round_trip() {
        let values = vec![
            ScalarValue::Utf8(Some("tenant".into())),
            ScalarValue::Utf8(None),
            ScalarValue::Int64(Some(-42)),
            ScalarValue::Boolean(Some(true)),
            ScalarValue::Float64(Some(1.5)),
            ScalarValue::TimestampMillisecond(Some(1_700_000_000_000), Some("UTC".into())),
        ];
        let types: Vec<DataType> = values.iter().map(|v| v.data_type()).collect();
        assert_eq!(decode(&encode(&values).unwrap(), &types).unwrap(), values);
        assert!(decode(&encode(&values).unwrap()[..5], &types).is_err());
    }

    #[test]
    fn aggregate_states_round_trip() {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray, StructArray};
        use datafusion::arrow::datatypes::Field;
        use std::sync::Arc;
        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("c")]));
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let empty: ArrayRef = Arc::new(StringArray::from(Vec::<Option<&str>>::new()));
        let pair = StructArray::try_new(
            vec![
                Field::new("n", DataType::Int64, true),
                Field::new("s", DataType::Utf8, true),
            ]
            .into(),
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["x"])),
            ],
            None,
        )
        .unwrap();
        let values = vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&[], &DataType::Utf8)),
            ScalarValue::List(Arc::new(
                datafusion::common::utils::SingleRowListArrayBuilder::new(strings).build_list_array(),
            )),
            ScalarValue::List(Arc::new(
                datafusion::common::utils::SingleRowListArrayBuilder::new(ints).build_list_array(),
            )),
            ScalarValue::List(Arc::new(
                datafusion::common::utils::SingleRowListArrayBuilder::new(empty).build_list_array(),
            )),
            ScalarValue::Struct(Arc::new(pair)),
            ScalarValue::UInt64(Some(u64::MAX)),
            ScalarValue::Decimal32(Some(-123), 8, 2),
            ScalarValue::Decimal64(Some(-12345), 15, 2),
            ScalarValue::Decimal128(Some(-12345), 10, 2),
            ScalarValue::Decimal256(Some(i256::from_i128(-12345)), 40, 2),
            ScalarValue::Date64(Some(1_700_000_000_000)),
            ScalarValue::Time32Second(Some(3600)),
            ScalarValue::Time32Millisecond(Some(3_600_000)),
            ScalarValue::Time64Microsecond(Some(3_600_000_000)),
            ScalarValue::Time64Nanosecond(Some(3_600_000_000_000)),
            ScalarValue::DurationSecond(Some(-5)),
            ScalarValue::DurationMillisecond(Some(-5_000)),
            ScalarValue::DurationMicrosecond(Some(-5_000_000)),
            ScalarValue::DurationNanosecond(Some(-5_000_000_000)),
            ScalarValue::IntervalYearMonth(Some(14)),
            ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(2, 3_600_000))),
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(1, 2, 3))),
            ScalarValue::FixedSizeBinary(4, Some(vec![1, 2, 3, 4])),
            ScalarValue::Binary(Some(vec![0, 255])),
            ScalarValue::UInt64(None),
        ];
        let types: Vec<DataType> = values.iter().map(|v| v.data_type()).collect();
        assert!(types.iter().all(encodable));
        assert_eq!(decode(&encode(&values).unwrap(), &types).unwrap(), values);
    }

    fn assert_round_trip(values: Vec<ScalarValue>) {
        let types: Vec<DataType> = values.iter().map(|v| v.data_type()).collect();
        assert!(types.iter().all(encodable), "not encodable: {types:?}");
        assert_eq!(decode(&encode(&values).unwrap(), &types).unwrap(), values);
    }

    #[test]
    fn float16_values_round_trip() {
        let value = ScalarValue::Float32(Some(1.5)).cast_to(&DataType::Float16).unwrap();
        assert!(matches!(value, ScalarValue::Float16(Some(_))), "{value:?}");
        assert_round_trip(vec![value, ScalarValue::Float16(None)]);
    }

    #[test]
    fn dictionary_values_round_trip_as_their_value() {
        assert_round_trip(vec![
            ScalarValue::Dictionary(
                Box::new(DataType::Int32),
                Box::new(ScalarValue::Utf8(Some("value".into()))),
            ),
            ScalarValue::Dictionary(Box::new(DataType::Int32), Box::new(ScalarValue::Utf8(None))),
        ]);
    }

    #[test]
    fn map_values_round_trip_as_their_entries() {
        use datafusion::arrow::array::{Int32Array, MapArray, StringArray};
        let map = MapArray::from_vec_of_maps::<StringArray, Int32Array, _, _>(
            vec![Some(vec![("a", Some(1)), ("b", None)]), None, Some(vec![])],
            false,
        );
        let mut values = Vec::new();
        for row in 0..map.len() {
            let array = map.slice(row, 1);
            values.push(ScalarValue::try_from_array(&array, 0).unwrap());
        }
        assert_round_trip(values);
    }

    #[test]
    fn a_null_union_branch_keeps_its_type_id() {
        use datafusion::arrow::datatypes::{Field, UnionFields, UnionMode};
        let fields = UnionFields::try_new(
            vec![0i8, 1i8],
            vec![
                Field::new("n", DataType::Int32, true),
                Field::new("s", DataType::Utf8, true),
            ],
        )
        .unwrap();
        let null_int = ScalarValue::Union(
            Some((0, Box::new(ScalarValue::Int32(None)))),
            fields.clone(),
            UnionMode::Sparse,
        );
        let null_string = ScalarValue::Union(
            Some((1, Box::new(ScalarValue::Utf8(None)))),
            fields.clone(),
            UnionMode::Dense,
        );
        let no_branch = ScalarValue::Union(None, fields, UnionMode::Sparse);
        assert_round_trip(vec![null_int.clone(), null_string.clone(), no_branch]);
        assert_ne!(
            encode(&[null_int]).unwrap(),
            encode(&[null_string]).unwrap(),
            "null union branches with different type ids must not encode the same"
        );
    }

    #[test]
    fn fixed_and_view_lists_unions_and_run_ends_round_trip() {
        use datafusion::arrow::array::{ArrayRef, Int32Array};
        use datafusion::arrow::datatypes::{Field, UnionFields, UnionMode};
        use datafusion::common::utils::SingleRowListArrayBuilder;
        let elements: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let fixed = SingleRowListArrayBuilder::new(elements.clone()).build_fixed_size_list_scalar(2);
        let list_view = SingleRowListArrayBuilder::new(elements.clone()).build_list_view_scalar();
        let large_list_view = SingleRowListArrayBuilder::new(elements).build_large_list_view_scalar();
        let fields = UnionFields::try_new(vec![0i8], vec![Field::new("a", DataType::Int32, true)]).unwrap();
        let sparse = ScalarValue::Union(
            Some((0, Box::new(ScalarValue::Int32(Some(7))))),
            fields.clone(),
            UnionMode::Sparse,
        );
        let dense = ScalarValue::Union(
            Some((0, Box::new(ScalarValue::Int32(Some(9))))),
            fields,
            UnionMode::Dense,
        );
        let run_ends = Arc::new(Field::new("run_ends", DataType::Int32, false));
        let values = Arc::new(Field::new("values", DataType::Int32, true));
        let run_end = ScalarValue::RunEndEncoded(run_ends, values, Box::new(ScalarValue::Int32(Some(5))));
        assert_round_trip(vec![fixed, list_view, large_list_view, sparse, dense, run_end]);
    }

    #[test]
    fn a_direct_dictionary_of_dictionary_is_refused() {
        let direct = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let nested = DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Utf8),
            )),
        );
        assert!(encodable(&direct));
        assert!(
            !encodable(&nested),
            "a direct dictionary of dictionary failed on main's snapshot"
        );
    }

    #[test]
    fn writes_are_visible_before_and_durable_after_a_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v1".to_vec()));
        assert_eq!(store.get("t", b"k").unwrap(), Some(b"v1".to_vec()));
        let offsets = Offsets::from([("events".to_string(), BTreeMap::from([(0, 7)]))]);
        store.checkpoint(&offsets, &[]).unwrap();
        store.put("t", b"k".to_vec(), None);
        store.put("t", b"other".to_vec(), Some(b"x".to_vec()));
        drop(store);
        // Writes after the checkpoint are lost with the process; the checkpoint is not.
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(store.get("t", b"k").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(store.get("t", b"other").unwrap(), None);
        assert_eq!(store.offsets().unwrap(), offsets);
    }

    #[test]
    fn ranged_writes_are_durable_only_after_a_checkpoint_and_a_range_reads_its_groups() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let key = |group: u16| group.to_be_bytes().to_vec();
        store.put_ranged("w", key(3), Some(b"a".to_vec()));
        store.put_ranged("w", key(9), Some(b"b".to_vec()));
        assert_eq!(store.pending_writes(), 2, "ranged writes wait for the checkpoint");
        drop(store);
        let mut store = StateStore::open(dir.path()).unwrap();
        let read = |store: &StateStore, from: u16, to: u16| {
            store
                .cursor_ranged("w", &key(from), Some(&key(to)))
                .unwrap()
                .map(|row| row.unwrap())
                .collect::<Vec<_>>()
        };
        assert!(read(&store, 0, 101).is_empty(), "nothing was committed");
        store.put_ranged("w", key(3), Some(b"a".to_vec()));
        store.put_ranged("w", key(9), Some(b"b".to_vec()));
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        store.put_ranged("w", key(3), None);
        drop(store);
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(read(&store, 0, 6), vec![(key(3), b"a".to_vec())]);
        assert_eq!(read(&store, 6, 10), vec![(key(9), b"b".to_vec())]);
    }

    /// The rows the next checkpoint would leave in table `t`.
    fn ranged(store: &StateStore) -> Vec<(Vec<u8>, Vec<u8>)> {
        store
            .cursor_ranged("t", &[], None)
            .unwrap()
            .map(|row| row.unwrap())
            .collect::<Vec<_>>()
    }

    #[test]
    fn a_row_inserted_and_deleted_before_a_checkpoint_leaves_nothing_to_write() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.insert_ranged("t", vec![1], vec![1]);
        store.put_ranged("t", vec![1], None);
        assert_eq!(store.pending_writes(), 0);
        // Over a waiting delete of a committed row, the delete stays.
        store.insert_ranged("t", vec![2], vec![2]);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        store.put_ranged("t", vec![2], None);
        store.insert_ranged("t", vec![2], vec![3]);
        store.put_ranged("t", vec![2], None);
        assert_eq!(
            store.pending_writes(),
            1,
            "the committed row still has a delete to make"
        );
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        assert_eq!(ranged(&store), vec![]);
    }

    #[test]
    fn a_row_the_frozen_epoch_holds_is_deleted_by_a_marker() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), &Default::default()).unwrap();
        let mut part = store.part("s@0");
        // Inserted before the cut, deleted after it: the commit writes the row, so the
        // delete must reach the store too.
        part.insert_ranged("t", vec![1], vec![1]);
        let frozen = [part.freeze(1)];
        part.put_ranged("t", vec![1], None);
        assert_eq!(part.pending_writes(), 1);
        assert_eq!(ranged(&part), vec![]);
        store.commit(&frozen, &Offsets::new(), &[], &[]).unwrap();
        part.complete(1).unwrap();
        assert_eq!(ranged(&part), vec![], "the marker hides the committed row");
        let frozen = [part.freeze(2)];
        // A row the frozen epoch deletes, inserted again and deleted again.
        part.insert_ranged("t", vec![1], vec![2]);
        part.put_ranged("t", vec![1], None);
        store.commit(&frozen, &Offsets::new(), &[], &[]).unwrap();
        part.complete(2).unwrap();
        assert_eq!(ranged(&part), vec![]);
    }

    /// A frozen epoch still to commit: its number, its writes and the rows it leaves.
    type Cut = (u64, [Arc<Overlay>; 1], BTreeMap<Vec<u8>, Vec<u8>>);

    #[test]
    fn inserts_and_deletes_across_checkpoints_and_crashes_leave_exactly_the_live_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut committed = BTreeMap::new();
        let mut random = 7u64;
        let mut next = |m: u64| {
            random = random
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (random >> 33) % m
        };
        for round in 0..40 {
            let store = Store::open(dir.path(), &Default::default()).unwrap();
            let mut part = store.part("s@0");
            let mut live: BTreeMap<Vec<u8>, Vec<u8>> = committed.clone();
            let mut frozen: Option<Cut> = None;
            let mut epoch = 1;
            for step in 0..next(200) {
                let key = vec![next(12) as u8];
                if live.remove(&key).is_some() {
                    part.put_ranged("t", key, None);
                } else {
                    let value = vec![round as u8, step as u8];
                    live.insert(key.clone(), value.clone());
                    part.insert_ranged("t", key, value);
                }
                if next(9) == 0 {
                    match frozen.take() {
                        None => frozen = Some((epoch, [part.freeze(epoch)], live.clone())),
                        Some((at, overlays, rows)) => {
                            store.commit(&overlays, &Offsets::new(), &[], &[]).unwrap();
                            part.complete(at).unwrap();
                            committed = rows;
                            epoch = at + 1;
                        }
                    }
                }
                let want: Vec<_> = live.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                assert_eq!(ranged(&part), want, "round {round} step {step}");
            }
            // Dropped without a checkpoint: a crash keeps what was committed.
            drop((part, store));
            let store = StateStore::open(dir.path()).unwrap();
            let want: Vec<_> = committed.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            assert_eq!(ranged(&store), want, "after the crash of round {round}");
        }
    }

    #[test]
    fn a_range_read_returns_the_next_rows_with_the_frozen_and_pending_writes_applied() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let key = |n: u8| vec![0, 1, n];
        for n in [1, 2, 3, 4, 5, 6] {
            store.put_ranged("t", key(n), Some(vec![n]));
        }
        store.put_ranged("t", vec![0, 2, 1], Some(vec![99]));
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        let read = |store: &StateStore, from: &[u8], to: Option<&[u8]>, limit| {
            store
                .cursor_ranged("t", from, to)
                .unwrap()
                .take(limit)
                .map(|row| row.unwrap())
                .collect::<Vec<_>>()
                .into_iter()
                .map(|(key, _)| key)
                .collect::<Vec<_>>()
        };
        assert_eq!(read(&store, &[0, 1], Some(&[0, 2]), 3), vec![key(1), key(2), key(3)]);
        assert_eq!(read(&store, &key(4), Some(&[0, 2]), 10), vec![key(4), key(5), key(6)]);
        assert!(read(&store, &key(4), Some(&[0, 2]), 0).is_empty());
        // A delete hides a committed row, even where it fills a whole page, and a new row
        // sorts in among the committed ones.
        store.put_ranged("t", key(1), None);
        store.put_ranged("t", key(2), None);
        store.put_ranged("t", vec![0, 1, 3, 5], Some(vec![7]));
        assert_eq!(
            read(&store, &[0, 1], Some(&[0, 2]), 3),
            vec![key(3), vec![0, 1, 3, 5], key(4)]
        );
        // The frozen epoch's writes are seen too, and a pending write overrides them.
        let _frozen = store.freeze(1);
        store.put_ranged("t", key(4), None);
        assert_eq!(
            read(&store, &[0, 1], None, 10),
            vec![key(3), vec![0, 1, 3, 5], key(5), key(6), vec![0, 2, 1]]
        );
        assert_eq!(read(&store, &[0, 2], None, 10), vec![vec![0, 2, 1]]);
    }

    #[test]
    fn a_changed_layout_is_refused() {
        use datafusion::arrow::datatypes::Field;
        let dir = tempfile::tempdir().unwrap();
        let original = Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let mut store = StateStore::open(dir.path()).unwrap();
        store.check_layout("t", &original, &[0]).unwrap();
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        drop(store);
        let mut store = StateStore::open(dir.path()).unwrap();
        store.check_layout("t", &original, &[0]).unwrap();
        let swapped = Schema::new(vec![
            original.field(0).clone(),
            original.field(2).clone(),
            original.field(1).clone(),
        ]);
        let err = store.check_layout("t", &swapped, &[0]).unwrap_err();
        assert!(err.to_string().contains("declared differently"), "{err}");
        assert!(
            store.check_layout("t", &original, &[0, 1]).is_err(),
            "a changed key is refused too"
        );
    }

    #[test]
    fn undoing_a_journal_restores_every_write_since_it_started() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"a".to_vec(), Some(b"1".to_vec()));
        store.start_journal();
        store.put("t", b"a".to_vec(), Some(b"2".to_vec()));
        store.put("t", b"a".to_vec(), None);
        store.put("t", b"b".to_vec(), Some(b"3".to_vec()));
        store.put("u", b"c".to_vec(), Some(b"4".to_vec()));
        store.undo_journal();
        assert_eq!(store.get("t", b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(store.get("t", b"b").unwrap(), None);
        assert_eq!(store.get("u", b"c").unwrap(), None);
        // Kept writes stay.
        store.start_journal();
        store.put("t", b"a".to_vec(), Some(b"5".to_vec()));
        store.keep_journal();
        assert_eq!(store.get("t", b"a").unwrap(), Some(b"5".to_vec()));
        // A delete the overlay held comes back as a delete, not as the stored row.
        store.checkpoint(&Default::default(), &[]).unwrap();
        store.put("t", b"a".to_vec(), None);
        store.start_journal();
        store.put("t", b"a".to_vec(), Some(b"6".to_vec()));
        store.undo_journal();
        assert_eq!(store.get("t", b"a").unwrap(), None);
    }

    #[test]
    fn a_new_key_writes_its_key() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        assert_eq!(store.batch_len(), 2);
    }

    #[test]
    fn an_update_writes_its_row_and_key_blindly_and_keeps_the_stored_key() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v2".to_vec()));
        assert_eq!(store.batch_len(), 2);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        drop(store);
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(store.get("t", b"k").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(store.scan("t").unwrap(), vec![(b"k".to_vec(), b"v2".to_vec())]);
    }

    #[test]
    fn an_update_after_a_reopen_blindly_rewrites_the_key_and_restarts_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        drop(store);
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v2".to_vec()));
        assert_eq!(store.batch_len(), 2);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        drop(store);
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(store.get("t", b"k").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(store.scan("t").unwrap(), vec![(b"k".to_vec(), b"v2".to_vec())]);
    }

    #[test]
    fn a_blind_put_of_a_never_read_key_writes_its_key() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        assert_eq!(store.batch_len(), 2);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        drop(store);
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(store.scan("t").unwrap(), vec![(b"k".to_vec(), b"v".to_vec())]);
    }

    #[test]
    fn a_stored_key_deleted_and_put_again_in_one_interval_rewrites_the_row_and_key() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        store.put("t", b"k".to_vec(), None);
        store.put("t", b"k".to_vec(), Some(b"v2".to_vec()));
        assert_eq!(store.batch_len(), 2);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        drop(store);
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(store.scan("t").unwrap(), vec![(b"k".to_vec(), b"v2".to_vec())]);
    }

    #[test]
    fn a_delete_then_an_insert_at_the_next_checkpoint_writes_the_key_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        store.put("t", b"k".to_vec(), None);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v2".to_vec()));
        assert_eq!(store.batch_len(), 2);
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        drop(store);
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(store.scan("t").unwrap(), vec![(b"k".to_vec(), b"v2".to_vec())]);
    }

    #[test]
    fn an_undone_journal_write_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.start_journal();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        store.undo_journal();
        assert_eq!(store.batch_len(), 0);
    }

    #[test]
    fn deletes_are_applied_at_a_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        for key in [b"a", b"b", b"c"] {
            store.put("t", key.to_vec(), Some(key.to_vec()));
        }
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        store.put("t", b"b".to_vec(), None);
        store.put("t", b"d".to_vec(), Some(b"d".to_vec()));
        store.put("t", b"z".to_vec(), None);
        let keys = [
            b"a".to_vec(),
            b"b".to_vec(),
            b"c".to_vec(),
            b"d".to_vec(),
            b"z".to_vec(),
        ];
        assert_eq!(
            store.get_many("t", &keys).unwrap(),
            vec![
                Some(b"a".to_vec()),
                None,
                Some(b"c".to_vec()),
                Some(b"d".to_vec()),
                None,
            ]
        );
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        drop(store);
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(
            store.scan("t").unwrap(),
            vec![
                (b"a".to_vec(), b"a".to_vec()),
                (b"c".to_vec(), b"c".to_vec()),
                (b"d".to_vec(), b"d".to_vec()),
            ]
        );
        assert_eq!(store.get("t", b"b").unwrap(), None);
    }

    #[test]
    fn a_failed_checkpoint_keeps_the_overlay_and_the_written_logs() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.log_written("0.0", "q", &[b"k".to_vec()]).unwrap();
        let table = "x".repeat(250);
        store.put(&table, b"k".to_vec(), Some(b"v".to_vec()));
        assert!(store.checkpoint(&Offsets::new(), &[]).is_err());
        assert_eq!(store.get(&table, b"k").unwrap(), Some(b"v".to_vec()));
        assert_eq!(store.written("0.0").unwrap(), vec![b"k".to_vec()]);
    }

    #[test]
    fn an_empty_state_table_name_is_refused_not_a_panic() {
        use datafusion::arrow::datatypes::Field;
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let err = store.check_layout("", &schema, &[0]).unwrap_err();
        assert!(err.to_string().contains("empty"), "{err}");
        // The refused layout was not recorded, so the checkpoint has no empty key to write.
        store.checkpoint(&Offsets::new(), &[]).unwrap();
    }

    fn logs_in(dir: &Path) -> Vec<String> {
        let mut out = Vec::new();
        if let Ok(inserts) = std::fs::read_dir(log_dir(dir)) {
            for insert in inserts {
                let insert = insert.unwrap().path();
                for file in std::fs::read_dir(&insert).unwrap() {
                    out.push(format!(
                        "{}/{}",
                        insert.file_name().unwrap().to_str().unwrap(),
                        file.unwrap().file_name().to_str().unwrap()
                    ));
                }
            }
        }
        out.sort();
        out
    }

    #[test]
    fn a_frozen_epoch_is_read_until_it_completes_and_its_commit_makes_it_durable() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), &Default::default()).unwrap();
        let mut a = store.part("s1@0");
        let mut b = store.part("s2@0");
        a.put("t1", b"k".to_vec(), Some(b"1".to_vec()));
        b.put("t2", b"k".to_vec(), Some(b"2".to_vec()));
        let frozen = [a.freeze(1), b.freeze(1)];
        // Rows written after the cut belong to the next epoch; reads see both layers.
        a.put("t1", b"j".to_vec(), Some(b"3".to_vec()));
        a.put("t1", b"k".to_vec(), None);
        assert_eq!(a.get("t1", b"j").unwrap(), Some(b"3".to_vec()));
        assert_eq!(a.get("t1", b"k").unwrap(), None, "a live delete hides a frozen row");
        assert_eq!(b.get("t2", b"k").unwrap(), Some(b"2".to_vec()), "a frozen row is read");
        assert_eq!(b.get_many("t2", &[b"k".to_vec()]).unwrap(), vec![Some(b"2".to_vec())]);
        assert_eq!(a.pending_writes(), 2, "the frozen rows are no longer pending");
        let offsets = Offsets::from([("src".to_string(), BTreeMap::from([(0, 5)]))]);
        store
            .commit(&frozen, &offsets, &[("m".to_string(), b"v".to_vec())], &[])
            .unwrap();
        a.complete(1).unwrap();
        b.complete(1).unwrap();
        assert_eq!(
            b.get("t2", b"k").unwrap(),
            Some(b"2".to_vec()),
            "now read from the engine"
        );
        drop((a, b, store));
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(store.get("t1", b"k").unwrap(), Some(b"1".to_vec()));
        assert_eq!(store.get("t2", b"k").unwrap(), Some(b"2".to_vec()));
        assert_eq!(
            store.get("t1", b"j").unwrap(),
            None,
            "the next epoch was never committed"
        );
        assert_eq!(store.offsets().unwrap(), offsets);
        assert_eq!(store.meta("m").unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn an_instance_removes_its_logs_of_an_epoch_only_when_it_completes() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), &Default::default()).unwrap();
        let mut a = store.part("s1@0");
        let mut b = store.part("s1@1");
        a.log_written("0.0", "q", &[b"a".to_vec()]).unwrap();
        b.log_written("0.0", "q", &[b"b".to_vec()]).unwrap();
        a.freeze(1);
        // Keys logged after the cut are in epoch 2 and survive epoch 1's completion.
        a.log_written("0.0", "q", &[b"c".to_vec()]).unwrap();
        assert_eq!(
            logs_in(dir.path()),
            ["0.0/s1@0.1.log", "0.0/s1@0.2.log", "0.0/s1@1.1.log"]
        );
        // Nothing is removed before Complete: a failed commit leaves every key.
        assert_eq!(
            store.written("0.0").unwrap(),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
        );
        a.complete(1).unwrap();
        assert_eq!(
            logs_in(dir.path()),
            ["0.0/s1@0.2.log", "0.0/s1@1.1.log"],
            "only its own, only <= 1"
        );
        assert_eq!(
            store.written_queries().unwrap(),
            BTreeMap::from([("0.0".to_string(), "q".to_string())])
        );
        b.freeze(1);
        b.complete(1).unwrap();
        assert_eq!(logs_in(dir.path()), ["0.0/s1@0.2.log"]);
        store.clear_written().unwrap();
        assert!(logs_in(dir.path()).is_empty());
    }

    #[test]
    #[should_panic(expected = "two instances wrote the same key")]
    fn two_instances_writing_one_key_is_refused_in_debug_builds() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), &Default::default()).unwrap();
        let mut a = store.part("a@0");
        let mut b = store.part("b@0");
        a.put("t", b"k".to_vec(), Some(b"1".to_vec()));
        b.put("t", b"k".to_vec(), Some(b"2".to_vec()));
        store
            .commit(&[a.freeze(1), b.freeze(1)], &Offsets::new(), &[], &[])
            .unwrap();
    }

    #[test]
    fn a_log_in_the_layout_of_an_earlier_version_is_refused_not_misread() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("written")).unwrap();
        std::fs::write(dir.path().join("written").join("0.0.log"), b"old").unwrap();
        let store = Store::open(dir.path(), &Default::default()).unwrap();
        let error = store.written("0.0").unwrap_err().to_string();
        assert!(error.contains("earlier version"), "{error}");
        assert!(
            store
                .clear_written()
                .unwrap_err()
                .to_string()
                .contains("earlier version")
        );
    }
}
