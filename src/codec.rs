//! Encoding of record batches and small values into bytes, for what a checkpoint stores
//! besides state rows: the input a parked step's instance read ahead (see
//! [`crate::runtime`]).
//!
//! A batch is an Arrow IPC stream of one batch, so every type, a column's nullability
//! and its metadata round-trip. Every part is written with its length, and a reader
//! takes parts off the front of a slice.
//!
//! A stored batch holds only what its own rows use. Arrow's IPC writer writes every data
//! buffer a view column refers to, and every value of a dictionary, and a part or slice
//! of a batch refers to those of the whole, so each batch is compacted as it is encoded.
//! Rows that share a text of a view column, as UNNEST's repeated columns do, store it once.

use anyhow::{Context, Result, bail};
use arrow_select::dictionary::garbage_collect_any_dictionary;
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, BinaryViewBuilder, BooleanArray, Int64Array, MutableArrayData, RecordBatch,
    RecordBatchOptions, StringViewBuilder, make_array,
};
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
    let columns = batch
        .columns()
        .iter()
        .map(|column| compact(column))
        .collect::<Result<Vec<_>>>()?;
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let batch = &RecordBatch::try_new_with_options(batch.schema(), columns, &rows)?;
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

/// `array`'s rows in buffers holding nothing else, and each text of a view column once.
fn compact(array: &ArrayRef) -> Result<ArrayRef> {
    // A dictionary's unused values go first: a copy refuses more values than its keys
    // can name. A deep copy then takes of each child only what the rows refer to, at any
    // depth, and leaves a view's data buffers and a dictionary's values whole.
    let data = drop_unused_values(array.to_data())?;
    let mut copy = MutableArrayData::try_new(vec![&data], false, data.len())?;
    copy.try_extend(0, 0, data.len())?;
    Ok(make_array(drop_unused_text(copy.freeze())?))
}

/// `data` without the dictionary values no key in it names.
fn drop_unused_values(data: ArrayData) -> Result<ArrayData> {
    // Children first: collecting a dictionary copies the values it keeps, dictionaries
    // among them.
    let data = map_children(data, drop_unused_values)?;
    Ok(match data.data_type() {
        DataType::Dictionary(_, _) => garbage_collect_any_dictionary(make_array(data).as_any_dictionary())?.to_data(),
        _ => data,
    })
}

/// A copied array without the view text its rows do not use.
fn drop_unused_text(data: ArrayData) -> Result<ArrayData> {
    match data.data_type() {
        DataType::Utf8View => {
            let mut views = StringViewBuilder::with_capacity(data.len()).with_deduplicate_strings();
            make_array(data)
                .as_string_view()
                .iter()
                .for_each(|v| views.append_option(v));
            Ok(views.finish().into_data())
        }
        DataType::BinaryView => {
            let mut views = BinaryViewBuilder::with_capacity(data.len()).with_deduplicate_strings();
            make_array(data)
                .as_binary_view()
                .iter()
                .for_each(|v| views.append_option(v));
            Ok(views.finish().into_data())
        }
        // The copy took the values whole, slices and all, and under a parent it has cut,
        // values that no key still names.
        DataType::Dictionary(_, _) => map_children(drop_unused_values(data)?, |values| {
            Ok(compact(&make_array(values))?.to_data())
        }),
        _ => map_children(data, drop_unused_text),
    }
}

/// `data` with each of its child arrays replaced by `map`'s, of the same length.
fn map_children(data: ArrayData, map: impl Fn(ArrayData) -> Result<ArrayData>) -> Result<ArrayData> {
    if data.child_data().is_empty() {
        return Ok(data);
    }
    let children = data
        .child_data()
        .iter()
        .map(|child| map(child.clone()))
        .collect::<Result<Vec<_>>>()?;
    Ok(data.into_builder().child_data(children).build()?)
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
    use datafusion::arrow::array::{
        BinaryViewArray, DictionaryArray, FixedSizeListArray, Int8Array, Int32Array, LargeListArray, ListArray,
        ListViewArray, MapArray, RunArray, StringArray, StringViewArray, StructArray, UInt32Array, UnionArray,
    };
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::compute::{take, take_record_batch};
    use datafusion::arrow::datatypes::{Fields, Int32Type, UnionFields};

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

    /// Text too long for a view to hold itself, so it lives in the array's data buffers.
    fn long_text(n: usize) -> StringViewArray {
        (0..n)
            .map(|i| (i % 13 != 0).then(|| format!("a-page-path-longer-than-twelve-bytes/{i:060}")))
            .collect()
    }

    /// One column of every shape that can hold such text, `n` rows each.
    fn text_columns(n: usize) -> Vec<(&'static str, ArrayRef)> {
        let text: ArrayRef = Arc::new(long_text(n));
        let item = Arc::new(Field::new("item", DataType::Utf8View, true));
        let each = || OffsetBuffer::from_lengths(vec![1; n]);
        let list = ListArray::new(item.clone(), each(), text.clone(), None);
        let large = LargeListArray::new(item.clone(), OffsetBuffer::from_lengths(vec![1; n]), text.clone(), None);
        let fixed = FixedSizeListArray::new(item.clone(), 1, text.clone(), None);
        let fields = Fields::from(vec![Field::new("s", DataType::Utf8View, true)]);
        let structs = StructArray::new(fields, vec![text.clone()], None);
        let entry_fields = Fields::from(vec![
            Field::new("keys", DataType::Utf8View, false),
            Field::new("values", DataType::Utf8View, true),
        ]);
        let keys: ArrayRef = Arc::new(StringViewArray::from_iter_values(
            (0..n).map(|i| format!("a-map-key-longer-than-twelve-bytes/{i:060}")),
        ));
        let entries = StructArray::new(entry_fields.clone(), vec![keys, text.clone()], None);
        let entry = Arc::new(Field::new("entries", DataType::Struct(entry_fields), false));
        let map = MapArray::new(entry, each(), entries, None, false);
        let keys = Int32Array::from_iter_values(0..n as i32);
        let dictionary = DictionaryArray::new(keys, text.clone());
        let list_of_structs = ListArray::new(
            Arc::new(Field::new("item", structs.data_type().clone(), true)),
            each(),
            Arc::new(structs.clone()),
            None,
        );
        let binary: BinaryViewArray = long_text(n).iter().map(|s| s.map(str::as_bytes)).collect();
        let views = ListViewArray::new(
            item.clone(),
            ScalarBuffer::from_iter(0..n as i32),
            ScalarBuffer::from(vec![1i32; n]),
            text.clone(),
            None,
        );
        let member = Arc::new(Field::new("t", DataType::Utf8View, true));
        let union_fields: UnionFields = [(0i8, member)].into_iter().collect();
        let type_ids = ScalarBuffer::from(vec![0i8; n]);
        let sparse = UnionArray::try_new(union_fields.clone(), type_ids.clone(), None, vec![text.clone()]).unwrap();
        let offsets = ScalarBuffer::from_iter(0..n as i32);
        let dense = UnionArray::try_new(union_fields, type_ids, Some(offsets), vec![text.clone()]).unwrap();
        let ends = Int32Array::from_iter_values(1..=n as i32);
        let runs = RunArray::<Int32Type>::try_new(&ends, &text).unwrap();
        vec![
            ("view", text),
            ("binary view", Arc::new(binary)),
            ("list", Arc::new(list)),
            ("large list", Arc::new(large)),
            ("fixed-size list", Arc::new(fixed)),
            ("struct", Arc::new(structs)),
            ("map", Arc::new(map)),
            ("dictionary", Arc::new(dictionary)),
            ("list of structs", Arc::new(list_of_structs)),
            ("list view", Arc::new(views)),
            ("sparse union", Arc::new(sparse)),
            ("dense union", Arc::new(dense)),
            ("run-end encoded", Arc::new(runs)),
        ]
    }

    #[test]
    fn a_part_of_a_batch_is_stored_with_only_its_own_text() {
        let rows = 4_000;
        for (name, array) in text_columns(rows) {
            let batch = one_column(array).unwrap();
            let stored = |b: &RecordBatch| {
                let mut out = Vec::new();
                put_batch(&mut out, b).unwrap();
                assert_eq!(&get_batch(&mut out.as_slice()).unwrap(), b, "{name} round-trips");
                out.len()
            };
            let whole = stored(&batch);
            let parts: usize = (0..8u32)
                .map(|p| {
                    let at = UInt32Array::from_iter_values((0..rows as u32).filter(|i| i % 8 == p));
                    stored(&take_record_batch(&batch, &at).unwrap())
                })
                .sum();
            let slices: usize = (0..10).map(|i| stored(&batch.slice(i * rows / 10, rows / 10))).sum();
            // Each piece repeats the schema and the message framing, and no text.
            assert!(
                parts < whole * 11 / 10,
                "{name}: eight parts take {parts} bytes, the whole {whole}"
            );
            assert!(
                slices < whole * 11 / 10,
                "{name}: ten slices take {slices} bytes, the whole {whole}"
            );
        }
    }

    fn stored_len(array: ArrayRef) -> usize {
        let batch = one_column(array).unwrap();
        let mut out = Vec::new();
        put_batch(&mut out, &batch).unwrap();
        assert_eq!(get_batch(&mut out.as_slice()).unwrap(), batch);
        out.len()
    }

    #[test]
    fn a_dictionary_with_more_values_than_its_keys_can_name_is_stored() {
        let keys = Int8Array::from(vec![0i8, 5, 127]);
        stored_len(Arc::new(DictionaryArray::new(keys, Arc::new(long_text(200)))));
    }

    /// Rows that share one text, as UNNEST repeats its parent's columns.
    #[test]
    fn text_shared_between_rows_is_stored_once() {
        let text = StringViewArray::from_iter_values(["x".repeat(10_000)]);
        let repeated = take(&text, &UInt32Array::from(vec![0; 1_000]), None).unwrap();
        let bytes: ArrayRef = Arc::new(BinaryViewArray::from_iter_values(["y".repeat(10_000).as_bytes()]));
        let bytes = take(&bytes, &UInt32Array::from(vec![0; 1_000]), None).unwrap();
        for array in [repeated, bytes] {
            let len = stored_len(array);
            assert!(len < 30_000, "one text of 10000 bytes and 1000 views take {len} bytes");
        }
    }

    #[test]
    fn a_dictionary_s_values_are_stored_without_what_was_sliced_away() {
        let item = Arc::new(Field::new("item", DataType::Utf8View, true));
        let lists = ListArray::new(
            item,
            OffsetBuffer::from_lengths(vec![1; 1_000]),
            Arc::new(long_text(1_000)),
            None,
        );
        let keys = Int32Array::from(vec![0]);
        let len = stored_len(Arc::new(DictionaryArray::new(keys, Arc::new(lists.slice(1, 1)))));
        assert!(len < 2_000, "one list of one text takes {len} bytes");
    }

    /// A dictionary under a parent that slicing leaves whole: a list's child.
    #[test]
    fn a_dictionary_in_a_sliced_list_is_stored_with_only_the_values_it_names() {
        for values in [
            Arc::new(long_text(1_000)) as ArrayRef,
            Arc::new(StringArray::from_iter_values((0..1_000).map(|i| format!("{i:060}")))),
        ] {
            let dictionary = DictionaryArray::new(Int32Array::from_iter_values(0..1_000), values);
            let item = Arc::new(Field::new("item", dictionary.data_type().clone(), true));
            let lists = ListArray::new(
                item,
                OffsetBuffer::from_lengths(vec![1; 1_000]),
                Arc::new(dictionary),
                None,
            );
            let len = stored_len(Arc::new(lists.slice(1, 1)));
            assert!(len < 2_000, "one list of one text takes {len} bytes");
        }
    }

    /// The values of the outer dictionary hold a dictionary that names fewer values
    /// than it has, more than its keys could: that one is collected before the outer.
    #[test]
    fn an_over_full_dictionary_inside_a_dictionary_s_values_is_stored() {
        let inner = DictionaryArray::new(Int8Array::from(vec![0i8, 5]), Arc::new(long_text(200)));
        let item = Arc::new(Field::new("item", inner.data_type().clone(), true));
        let lists = ListArray::new(item, OffsetBuffer::from_lengths(vec![1; 2]), Arc::new(inner), None);
        stored_len(Arc::new(DictionaryArray::new(
            Int32Array::from(vec![1]),
            Arc::new(lists),
        )));
    }
}
