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

/// The keys each INSERT is about to write to its sink, per INSERT, since the last
/// checkpoint (see [`StateStore::log_written`]): `insert \0 key`.
const WRITTEN: TableDefinition<&[u8], &[u8]> = TableDefinition::new("koral/written");

/// The query each INSERT's logged keys belong to, by INSERT.
const WRITTEN_QUERIES: TableDefinition<&str, &str> = TableDefinition::new("koral/written_queries");

pub struct StateStore {
    db: Database,
    /// Rows written since the last checkpoint: `None` is a delete.
    /// Per table, written key -> value.
    overlay: HashMap<String, HashMap<Vec<u8>, Option<Vec<u8>>>>,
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

    /// The keys stored by checkpoints' `meta` that start with `prefix`.
    pub fn meta_keys(&self, prefix: &str) -> Result<Vec<String>> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(META) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut out = Vec::new();
        for entry in table.range(prefix..)? {
            let (key, _) = entry?;
            let key = key.value();
            if !key.starts_with(prefix) {
                break;
            }
            out.push(key.to_string());
        }
        Ok(out)
    }

    pub fn get(&self, table: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(value) = self.overlay.get(table).and_then(|t| t.get(key)) {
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

    /// Every committed row of a table, in key order.
    pub fn scan(&self, table: &str) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let txn = self.db.begin_read()?;
        let name = table_name(table);
        let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(&name);
        let t = match txn.open_table(definition) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut out = Vec::new();
        for entry in t.iter()? {
            let (k, v) = entry?;
            out.push((k.value().to_vec(), v.value().to_vec()));
        }
        Ok(out)
    }

    /// Read several keys of one table in a single read transaction.
    pub fn get_many(&self, table: &str, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        let txn = self.db.begin_read()?;
        let name = table_name(table);
        let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(&name);
        let stored = match txn.open_table(definition) {
            Ok(t) => Some(t),
            Err(redb::TableError::TableDoesNotExist(_)) => None,
            Err(e) => return Err(e.into()),
        };
        let written = self.overlay.get(table);
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(value) = written.and_then(|t| t.get(key)) {
                out.push(value.clone());
                continue;
            }
            out.push(match &stored {
                Some(t) => t.get(key.as_slice())?.map(|v| v.value().to_vec()),
                None => None,
            });
        }
        Ok(out)
    }

    pub fn put(&mut self, table: &str, key: Vec<u8>, value: Option<Vec<u8>>) {
        match self.overlay.get_mut(table) {
            Some(rows) => {
                rows.insert(key, value);
            }
            None => {
                self.overlay.insert(table.to_string(), HashMap::from([(key, value)]));
            }
        }
    }

    /// Record, durably and at once, the keys of `insert` the sink is about to be sent. A
    /// checkpoint forgets them (what the sink holds is then what the checkpoint holds);
    /// after a crash they are the keys whose rows in the sink may differ from the
    /// checkpoint's.
    ///
    /// `query` describes the INSERT's query, stored with its keys in the same commit, so
    /// that keys are never read back under a query they do not belong to.
    pub fn log_written(&mut self, insert: &str, query: &str, keys: &[Vec<u8>]) -> Result<()> {
        let txn = self.db.begin_write()?;
        {
            txn.open_table(WRITTEN_QUERIES)?.insert(insert, query)?;
            let mut t = txn.open_table(WRITTEN)?;
            for key in keys {
                t.insert(Self::written_key(insert, key).as_slice(), [].as_slice())?;
            }
        }
        txn.commit()?;
        Ok(())
    }

    fn written_key(insert: &str, key: &[u8]) -> Vec<u8> {
        let mut out = insert.as_bytes().to_vec();
        out.push(0);
        out.extend_from_slice(key);
        out
    }

    /// The INSERTs that have logged keys since the last checkpoint, each with the query its
    /// keys belong to.
    pub fn written_queries(&self) -> Result<BTreeMap<String, String>> {
        let txn = self.db.begin_read()?;
        let t = match txn.open_table(WRITTEN_QUERIES) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(BTreeMap::new()),
            Err(e) => return Err(e.into()),
        };
        let mut out = BTreeMap::new();
        for entry in t.iter()? {
            let (insert, query) = entry?;
            out.insert(insert.value().to_string(), query.value().to_string());
        }
        Ok(out)
    }

    /// The keys logged for `insert` since the last checkpoint, in key order.
    pub fn written(&self, insert: &str) -> Result<Vec<Vec<u8>>> {
        let txn = self.db.begin_read()?;
        let t = match txn.open_table(WRITTEN) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let prefix = Self::written_key(insert, &[]);
        let mut out = Vec::new();
        for entry in t.range(prefix.as_slice()..)? {
            let (key, _) = entry?;
            let key = key.value();
            if !key.starts_with(&prefix) {
                break;
            }
            out.push(key[prefix.len()..].to_vec());
        }
        Ok(out)
    }

    /// Forget every logged key, durably (a checkpoint does so too, in its transaction).
    pub fn clear_written(&mut self) -> Result<()> {
        let txn = self.db.begin_write()?;
        txn.delete_table(WRITTEN)?;
        txn.delete_table(WRITTEN_QUERIES)?;
        txn.commit()?;
        Ok(())
    }

    /// Commit the pending writes, the source offsets and `meta` values atomically and
    /// durably.
    pub fn checkpoint(&mut self, offsets: &Offsets, meta: &[(String, Vec<u8>)]) -> Result<()> {
        let txn = self.db.begin_write()?;
        {
            for (table, rows) in &self.overlay {
                let name = table_name(table);
                let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(&name);
                let mut t = txn.open_table(definition)?;
                for (key, value) in rows {
                    match value {
                        Some(v) => t.insert(key.as_slice(), v.as_slice())?,
                        None => t.remove(key.as_slice())?,
                    };
                }
            }
            let mut t = txn.open_table(OFFSETS)?;
            for (source, partitions) in offsets {
                t.insert(source.as_str(), serde_json::to_vec(partitions)?.as_slice())?;
            }
            let mut t = txn.open_table(LAYOUTS)?;
            for (table, layout) in &self.new_layouts {
                t.insert(table.as_str(), layout.as_str())?;
            }
            txn.delete_table(WRITTEN)?;
            txn.delete_table(WRITTEN_QUERIES)?;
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
}
