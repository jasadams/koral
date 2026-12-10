//! Durable job state: state-table rows, window state, source offsets and watermarks
//! in one `redb` file.
//!
//! Writes between checkpoints stay in an in-memory overlay that reads see first.
//! A checkpoint commits the overlay, the window state and the source positions in
//! one transaction, so after a crash the state always matches the offsets the job
//! resumes from.

use anyhow::{Context, Result, bail};
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::common::ScalarValue;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

/// Next offset per source table and partition.
pub type Offsets = BTreeMap<String, BTreeMap<i32, i64>>;

const OFFSETS: TableDefinition<&str, &[u8]> = TableDefinition::new("koral/offsets");
/// Each state table's column layout, so a changed declaration is caught, not misread.
const LAYOUTS: TableDefinition<&str, &str> = TableDefinition::new("koral/layouts");
/// Whole values replaced at each checkpoint: window state and source watermarks.
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("koral/meta");

pub struct StateStore {
    db: Database,
    /// Rows written since the last checkpoint: `None` is a delete.
    overlay: HashMap<(String, Vec<u8>), Option<Vec<u8>>>,
    /// Layouts of state tables seen for the first time, stored at the next checkpoint.
    new_layouts: HashMap<String, String>,
}

fn table_name(table: &str) -> String {
    format!("state/{table}")
}

impl StateStore {
    pub fn open(dir: &Path) -> Result<Self> {
        let path = dir.join("state.redb");
        let db = Database::create(&path).with_context(|| format!("open {}", path.display()))?;
        Ok(StateStore {
            db,
            overlay: HashMap::new(),
            new_layouts: HashMap::new(),
        })
    }

    /// The source offsets of the last checkpoint, if there is one.
    pub fn offsets(&self) -> Result<Offsets> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(OFFSETS) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Offsets::new()),
            Err(e) => return Err(e.into()),
        };
        let mut offsets = Offsets::new();
        for entry in table.iter()? {
            let (source, value) = entry?;
            offsets.insert(source.value().to_string(), serde_json::from_slice(value.value())?);
        }
        Ok(offsets)
    }

    /// Check a state table's declared layout against the one its stored rows were written
    /// with. Rows are stored by position, so any change would misread them.
    pub fn check_layout(&mut self, table: &str, schema: &Schema, primary_key: &[usize]) -> Result<()> {
        let layout = serde_json::to_string(&(
            schema
                .fields()
                .iter()
                .map(|f| (f.name(), f.data_type().to_string(), f.is_nullable()))
                .collect::<Vec<_>>(),
            primary_key,
        ))?;
        let txn = self.db.begin_read()?;
        let stored = match txn.open_table(LAYOUTS) {
            Ok(t) => t.get(table)?.map(|v| v.value().to_string()),
            Err(redb::TableError::TableDoesNotExist(_)) => None,
            Err(e) => return Err(e.into()),
        };
        match stored {
            Some(stored) if stored != layout => bail!(
                "state table {table} is declared differently from when its state was stored \
                 (stored: {stored}; declared: {layout}). Changing a state table's columns needs a new state directory"
            ),
            Some(_) => {}
            None => {
                self.new_layouts.insert(table.to_string(), layout);
            }
        }
        Ok(())
    }

    /// A value stored by the last checkpoint's `meta`.
    pub fn meta(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let txn = self.db.begin_read()?;
        match txn.open_table(META) {
            Ok(t) => Ok(t.get(key)?.map(|v| v.value().to_vec())),
            Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn get(&self, table: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(value) = self.overlay.get(&(table.to_string(), key.to_vec())) {
            return Ok(value.clone());
        }
        let txn = self.db.begin_read()?;
        let name = table_name(table);
        let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(&name);
        match txn.open_table(definition) {
            Ok(t) => Ok(t.get(key)?.map(|v| v.value().to_vec())),
            Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn put(&mut self, table: &str, key: Vec<u8>, value: Option<Vec<u8>>) {
        self.overlay.insert((table.to_string(), key), value);
    }

    /// Commit the pending writes, the source offsets and `meta` values atomically and
    /// durably.
    pub fn checkpoint(&mut self, offsets: &Offsets, meta: &[(String, Vec<u8>)]) -> Result<()> {
        let txn = self.db.begin_write()?;
        {
            for ((table, key), value) in &self.overlay {
                let name = table_name(table);
                let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(&name);
                let mut t = txn.open_table(definition)?;
                match value {
                    Some(v) => t.insert(key.as_slice(), v.as_slice())?,
                    None => t.remove(key.as_slice())?,
                };
            }
            let mut t = txn.open_table(OFFSETS)?;
            for (source, partitions) in offsets {
                t.insert(source.as_str(), serde_json::to_vec(partitions)?.as_slice())?;
            }
            let mut t = txn.open_table(LAYOUTS)?;
            for (table, layout) in &self.new_layouts {
                t.insert(table.as_str(), layout.as_str())?;
            }
            let mut t = txn.open_table(META)?;
            for (key, value) in meta {
                t.insert(key.as_str(), value.as_slice())?;
            }
        }
        txn.commit()?;
        self.overlay.clear();
        self.new_layouts.clear();
        Ok(())
    }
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

/// Encode values as bytes. The encoding is deterministic, so encoded keys compare equal
/// exactly when the values are equal.
pub fn encode(values: &[ScalarValue]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for value in values {
        if value.is_null() {
            out.push(0);
            continue;
        }
        match value {
            ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => {
                out.push(1);
                out.extend_from_slice(&(s.len() as u32).to_be_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            ScalarValue::Boolean(Some(b)) => out.extend_from_slice(&[2, *b as u8]),
            ScalarValue::Int8(Some(v)) => push_int(&mut out, *v as i64),
            ScalarValue::Int16(Some(v)) => push_int(&mut out, *v as i64),
            ScalarValue::Int32(Some(v)) => push_int(&mut out, *v as i64),
            ScalarValue::Int64(Some(v)) => push_int(&mut out, *v),
            ScalarValue::Float32(Some(v)) => push_float(&mut out, *v as f64),
            ScalarValue::Float64(Some(v)) => push_float(&mut out, *v),
            ScalarValue::Date32(Some(v)) => push_int(&mut out, *v as i64),
            ScalarValue::TimestampSecond(Some(v), _)
            | ScalarValue::TimestampMillisecond(Some(v), _)
            | ScalarValue::TimestampMicrosecond(Some(v), _)
            | ScalarValue::TimestampNanosecond(Some(v), _) => push_int(&mut out, *v),
            other => bail!("state tables cannot store {} values yet", other.data_type()),
        }
    }
    Ok(out)
}

fn push_int(out: &mut Vec<u8>, v: i64) {
    out.push(3);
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
        let Some((&tag, rest)) = bytes.split_first() else {
            bail!("state row is shorter than its table");
        };
        bytes = rest;
        if tag == 0 {
            out.push(ScalarValue::try_from(data_type)?);
            continue;
        }
        let mut take = |n: usize| -> Result<&[u8]> {
            if bytes.len() < n {
                bail!("state row is truncated");
            }
            let (head, rest) = bytes.split_at(n);
            bytes = rest;
            Ok(head)
        };
        let value = match (tag, data_type) {
            (1, _) => {
                let len = u32::from_be_bytes(take(4)?.try_into()?) as usize;
                let s = String::from_utf8(take(len)?.to_vec())?;
                ScalarValue::try_from(data_type)?.with_string(s)?
            }
            (2, DataType::Boolean) => ScalarValue::Boolean(Some(take(1)?[0] != 0)),
            (3, _) => {
                let v = i64::from_be_bytes(take(8)?.try_into()?);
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
                    DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
                        ScalarValue::TimestampNanosecond(Some(v), tz.clone())
                    }
                    other => bail!("state row holds an integer where {other} was expected"),
                }
            }
            (4, DataType::Float32) => {
                ScalarValue::Float32(Some(f64::from_bits(u64::from_be_bytes(take(8)?.try_into()?)) as f32))
            }
            (4, DataType::Float64) => {
                ScalarValue::Float64(Some(f64::from_bits(u64::from_be_bytes(take(8)?.try_into()?))))
            }
            (tag, data_type) => bail!("state row value tag {tag} does not match type {data_type}"),
        };
        out.push(value);
    }
    if !bytes.is_empty() {
        bail!("state row is longer than its table");
    }
    Ok(out)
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
}
