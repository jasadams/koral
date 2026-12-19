//! Encoding of record batches and small values into bytes, for what a checkpoint stores
//! besides state rows: the input a parked step's instance read ahead (see
//! [`crate::runtime`]).
//!
//! A batch is an Arrow IPC stream of one batch, so every type, a column's nullability
//! and its metadata round-trip. Every part is written with its length, and a reader
//! takes parts off the front of a slice.

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use std::sync::Arc;

pub fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
}

pub fn get_bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = u64::from_le_bytes(take(input, 8)?.try_into()?) as usize;
    take(input, len)
}

pub fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if input.len() < len {
        bail!("stored input is cut short: {len} bytes wanted, {} left", input.len());
    }
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}

pub fn put_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub fn get_i64(input: &mut &[u8]) -> Result<i64> {
    Ok(i64::from_le_bytes(take(input, 8)?.try_into()?))
}

pub fn put_batch(out: &mut Vec<u8>, batch: &RecordBatch) -> Result<()> {
    let mut bytes = Vec::new();
    let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema())?;
    writer.write(batch)?;
    writer.finish()?;
    drop(writer);
    put_bytes(out, &bytes);
    Ok(())
}

pub fn get_batch(input: &mut &[u8]) -> Result<RecordBatch> {
    let bytes = get_bytes(input)?;
    let mut reader = datafusion::arrow::ipc::reader::StreamReader::try_new(bytes, None).context("read stored input")?;
    reader
        .next()
        .context("stored input holds no batch")?
        .context("read a stored batch")
}

fn one_column(array: ArrayRef) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![Field::new("v", array.data_type().clone(), true)]));
    Ok(RecordBatch::try_new(schema, vec![array])?)
}

pub fn put_i64s(out: &mut Vec<u8>, values: Option<&Int64Array>) -> Result<()> {
    match values {
        None => out.push(0),
        Some(values) => {
            out.push(1);
            put_batch(out, &one_column(Arc::new(values.clone()))?)?;
        }
    }
    Ok(())
}

pub fn get_i64s(input: &mut &[u8]) -> Result<Option<Int64Array>> {
    match take(input, 1)?[0] {
        0 => Ok(None),
        _ => {
            let batch = get_batch(input)?;
            match batch.column(0).data_type() {
                DataType::Int64 => Ok(Some(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("an Int64 column")
                        .clone(),
                )),
                other => bail!("stored input holds {other} where times were expected"),
            }
        }
    }
}

pub fn put_bools(out: &mut Vec<u8>, values: &BooleanArray) -> Result<()> {
    put_batch(out, &one_column(Arc::new(values.clone()))?)
}

pub fn get_bools(input: &mut &[u8]) -> Result<BooleanArray> {
    let batch = get_batch(input)?;
    batch
        .column(0)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .cloned()
        .context("stored input holds a column that is not booleans")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batches_and_arrays_round_trip_with_nulls_and_no_columns() {
        let ids = Int64Array::from(vec![Some(1), None, Some(3)]);
        let batch = one_column(Arc::new(ids.clone())).unwrap();
        let empty = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(4)),
        )
        .unwrap();
        let bools = BooleanArray::from(vec![true, false]);
        let mut out = Vec::new();
        put_batch(&mut out, &batch).unwrap();
        put_batch(&mut out, &empty).unwrap();
        put_i64s(&mut out, Some(&ids)).unwrap();
        put_i64s(&mut out, None).unwrap();
        put_bools(&mut out, &bools).unwrap();
        put_i64(&mut out, -7);
        let mut input = out.as_slice();
        assert_eq!(get_batch(&mut input).unwrap(), batch);
        assert_eq!(get_batch(&mut input).unwrap().num_rows(), 4);
        assert_eq!(get_i64s(&mut input).unwrap(), Some(ids));
        assert_eq!(get_i64s(&mut input).unwrap(), None);
        assert_eq!(get_bools(&mut input).unwrap(), bools);
        assert_eq!(get_i64(&mut input).unwrap(), -7);
        assert!(input.is_empty());
        assert!(
            get_i64(&mut input).is_err(),
            "a cut-short input is an error, not a panic"
        );
    }
}
