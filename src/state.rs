//! Durable job state: state-table rows, window state, source offsets and watermarks
//! in one state store.
//!
//! Writes between checkpoints stay in an in-memory overlay that reads see first.
//! A checkpoint writes the overlay, the window state and the source positions as one
//! atomic, synced batch in the state store, so after a crash the state always matches
//! the offsets the job resumes from. [`engine`] is the storage layer; this module keeps
//! everything above it: the overlay, the wave journal, the written-key logs and the
//! checkpoint order.

mod engine;

use anyhow::{Context, Result, bail};
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::common::ScalarValue;
use engine::{Changes, Engine};
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Next offset per source table and partition.
pub type Offsets = BTreeMap<String, BTreeMap<i32, i64>>;

/// A write recorded by the journal: its table and key, and what the overlay held for the
/// key before it (`None`: nothing).
type Written = (String, Vec<u8>, Option<Option<Vec<u8>>>);

/// Rows written since the last checkpoint, per table: `None` is a delete.
pub type Overlay = HashMap<String, HashMap<Vec<u8>, Option<Vec<u8>>>>;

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
    pub fn open(dir: &Path) -> Result<Self> {
        Ok(Store {
            engine: Arc::new(Engine::open(dir)?),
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
                for (table, rows) in overlay.iter() {
                    for key in rows.keys() {
                        assert!(
                            seen.insert((table.clone(), key.clone())),
                            "two instances wrote the same key of state table {table}"
                        );
                    }
                }
            }
        }
        let layouts = self.new_layouts.lock().expect("the layouts lock").clone();
        self.engine.commit(&Changes {
            rows: frozen.iter().map(|overlay| overlay.as_ref()).collect(),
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
        Ok(Self::attach(Arc::new(Engine::open(dir)?), dir, "alone"))
    }

    fn attach(engine: Arc<Engine>, dir: &Path, owner: &str) -> Self {
        StateStore {
            engine,
            overlay: HashMap::new(),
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
        if let Some(value) = self.overlay.get(table).and_then(|t| t.get(key)) {
            return Ok(value.clone());
        }
        if let Some(value) = self.frozen.as_ref().and_then(|f| f.get(table)).and_then(|t| t.get(key)) {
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
        let written = self.overlay.get(table);
        let frozen = self.frozen.as_ref().and_then(|f| f.get(table));
        let mut out = Vec::with_capacity(keys.len());
        let mut missing: Vec<&[u8]> = Vec::new();
        let mut missing_at = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            match written
                .and_then(|t| t.get(key))
                .or_else(|| frozen.and_then(|t| t.get(key)))
            {
                Some(value) => out.push(value.clone()),
                None => {
                    out.push(None);
                    missing.push(key);
                    missing_at.push(i);
                }
            }
        }
        for (i, value) in missing_at.into_iter().zip(self.engine.get_many(table, &missing)?) {
            out[i] = value;
        }
        Ok(out)
    }

    /// Start recording writes, so that [`Self::undo_journal`] can take them back, until
    /// [`Self::keep_journal`] or [`Self::undo_journal`].
    pub fn start_journal(&mut self) {
        debug_assert!(self.journal.is_none(), "a journal is already recording");
        self.journal = Some(Vec::new());
    }

    /// Stop recording and keep the writes.
    pub fn keep_journal(&mut self) {
        self.journal = None;
    }

    /// Stop recording and take back every write since [`Self::start_journal`], leaving
    /// the store as it was then.
    pub fn undo_journal(&mut self) {
        for (table, key, before) in self.journal.take().expect("a journal is recording").into_iter().rev() {
            match before {
                Some(value) => {
                    self.overlay.entry(table).or_default().insert(key, value);
                }
                None => {
                    if let Some(rows) = self.overlay.get_mut(&table) {
                        rows.remove(&key);
                    }
                }
            }
        }
    }

    pub fn put(&mut self, table: &str, key: Vec<u8>, value: Option<Vec<u8>>) {
        if let Some(journal) = &mut self.journal {
            let before = self.overlay.get(table).and_then(|rows| rows.get(&key)).cloned();
            journal.push((table.to_string(), key.clone(), before));
        }
        match self.overlay.get_mut(table) {
            Some(rows) => {
                rows.insert(key, value);
            }
            None => {
                self.overlay.insert(table.to_string(), HashMap::from([(key, value)]));
            }
        }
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

    /// The number of writes waiting for the next checkpoint.
    pub fn pending_writes(&self) -> usize {
        self.overlay.values().map(std::collections::HashMap::len).sum()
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
            rows: vec![&self.overlay],
            offsets,
            layouts: &self.new_layouts,
            meta,
            meta_removed: &[],
        })?;
        self.overlay.clear();
        self.new_layouts.clear();
        self.clear_written()
    }

    /// The number of entries a checkpoint of the pending writes would write.
    #[cfg(test)]
    fn batch_len(&self) -> usize {
        let empty = Offsets::new();
        self.engine
            .batch_len(&Changes {
                rows: vec![&self.overlay],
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

/// Whether [`encode`] can store values of this type: what state tables hold, plus the
/// lists, structs, unsigned integers, decimals and binary values aggregate states use.
pub fn encodable(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Decimal128(_, _)
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => true,
        DataType::List(f) | DataType::LargeList(f) => encodable(f.data_type()),
        DataType::Struct(fields) => fields.iter().all(|f| encodable(f.data_type())),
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
        ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _) => push_int(out, *v),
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
        ScalarValue::Decimal128(Some(v), _, _) => {
            out.push(8);
            out.extend_from_slice(&v.to_be_bytes());
        }
        ScalarValue::Binary(Some(b)) | ScalarValue::LargeBinary(Some(b)) | ScalarValue::BinaryView(Some(b)) => {
            out.push(9);
            push_bytes(out, b);
        }
        other => bail!("Koral cannot store {} values yet", other.data_type()),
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
    use datafusion::arrow::array::{ArrayRef, LargeListArray, ListArray, StructArray, new_empty_array};
    use datafusion::arrow::buffer::OffsetBuffer;
    use std::sync::Arc;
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
                other => bail!("state row holds bytes where {other} was expected"),
            }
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
            ScalarValue::Decimal128(Some(-12345), 10, 2),
            ScalarValue::Binary(Some(vec![0, 255])),
            ScalarValue::UInt64(None),
        ];
        let types: Vec<DataType> = values.iter().map(|v| v.data_type()).collect();
        assert!(types.iter().all(encodable));
        assert_eq!(decode(&encode(&values).unwrap(), &types).unwrap(), values);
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
    fn an_update_of_a_key_the_last_checkpoint_wrote_writes_the_row_only() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v2".to_vec()));
        assert_eq!(store.batch_len(), 1);
    }

    #[test]
    fn an_update_after_a_reopen_writes_the_row_only() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        drop(store);
        // `stored_last` is empty after open, so this probes the committed key table.
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v2".to_vec()));
        assert_eq!(store.batch_len(), 1);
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
    fn a_stored_key_deleted_and_put_again_in_one_interval_writes_the_row_only() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        store.put("t", b"k".to_vec(), Some(b"v".to_vec()));
        store.checkpoint(&Offsets::new(), &[]).unwrap();
        store.put("t", b"k".to_vec(), None);
        store.put("t", b"k".to_vec(), Some(b"v2".to_vec()));
        assert_eq!(store.batch_len(), 1);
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
        let store = Store::open(dir.path()).unwrap();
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
        let store = Store::open(dir.path()).unwrap();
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
        let store = Store::open(dir.path()).unwrap();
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
        let store = Store::open(dir.path()).unwrap();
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
