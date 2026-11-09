//! The row/Arrow codec and the Change record bridge of the Kafka table connector.
//!
//! These tests have no Flink counterpart (Flink exchanges `RowData`); the expectations are
//! written down here, independently of the code: the packing of a record position, the
//! transition a row kind makes, and the rows a transition makes on the sink side.

mod table_support;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, TimeUnit};
use koral_connector_api::RowKind;
use koral_connector_kafka::table::{
    OffsetIdentity, RecordIdentity, RecordIdentityMapper, RowCodec, change_of_row,
    check_topic_hashes, rows_of_change, topic_hash,
};
use koral_table_factory::data::{DecimalData, GenericRowData, StringData, TimestampData, Value};
use koral_types::{
    AcceptedChange, Change, LogicalChangeId, LogicalOrder, LogicalRowId, RowImage, RowRef,
    RowTransition, TriggerContext,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use table_support::{schema, string_row, strings, timestamp_type};

fn every_type() -> koral_table_factory::DataType {
    schema(&[
        ("b", DataType::Boolean, true),
        ("i8", DataType::Int8, true),
        ("i16", DataType::Int16, true),
        ("i32", DataType::Int32, true),
        ("i64", DataType::Int64, true),
        ("f32", DataType::Float32, true),
        ("f64", DataType::Float64, true),
        ("s", DataType::Utf8, true),
        ("bin", DataType::Binary, true),
        ("dec", DataType::Decimal128(10, 3), true),
        ("d", DataType::Date32, true),
        ("t", DataType::Time32(TimeUnit::Millisecond), true),
        ("ts_s", timestamp_type(TimeUnit::Second), true),
        ("ts_ms", timestamp_type(TimeUnit::Millisecond), true),
        ("ts_us", timestamp_type(TimeUnit::Microsecond), true),
        ("ts_ns", timestamp_type(TimeUnit::Nanosecond), true),
        (
            "ltz",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        ),
    ])
}

fn full_row(kind: RowKind) -> GenericRowData {
    GenericRowData::of_kind(kind, 17).tap(|row| {
        row.set_field(0, Some(Value::Boolean(true)));
        row.set_field(1, Some(Value::TinyInt(-8)));
        row.set_field(2, Some(Value::SmallInt(-16)));
        row.set_field(3, Some(Value::Int(-32)));
        row.set_field(4, Some(Value::BigInt(i64::MIN)));
        row.set_field(5, Some(Value::Float(1.5)));
        row.set_field(6, Some(Value::Double(-0.0)));
        row.set_field(
            7,
            Some(Value::String(StringData::from_string("héllo \u{1F600}"))),
        );
        row.set_field(8, Some(Value::Binary(vec![0, 255, 7])));
        row.set_field(
            9,
            Some(Value::Decimal(
                DecimalData::from_unscaled(-12345, 10, 3).unwrap(),
            )),
        );
        row.set_field(10, Some(Value::Date(-1)));
        row.set_field(11, Some(Value::Time(86_399_999)));
        row.set_field(
            12,
            Some(Value::Timestamp(
                TimestampData::from_epoch_millis(-5_000, 0).unwrap(),
            )),
        );
        row.set_field(
            13,
            Some(Value::Timestamp(
                TimestampData::from_epoch_millis(-1, 0).unwrap(),
            )),
        );
        row.set_field(
            14,
            Some(Value::Timestamp(
                TimestampData::from_epoch_millis(-1, 999_000).unwrap(),
            )),
        );
        row.set_field(
            15,
            Some(Value::Timestamp(
                TimestampData::from_epoch_millis(-1, 999_999).unwrap(),
            )),
        );
        row.set_field(
            16,
            Some(Value::Timestamp(
                TimestampData::from_epoch_millis(1_700_000_000_123, 0).unwrap(),
            )),
        );
    })
}

trait Tap: Sized {
    fn tap(mut self, f: impl FnOnce(&mut Self)) -> Self {
        f(&mut self);
        self
    }
}
impl<T> Tap for T {}

#[test]
fn the_codec_round_trips_every_supported_type_and_null() {
    let data_type = every_type();
    let codec = RowCodec::new(&data_type).unwrap();
    let full = full_row(RowKind::Insert);
    let nulls = GenericRowData::of_kind(RowKind::Insert, 17);
    let batch = codec.rows_to_batch(&[full.clone(), nulls.clone()]).unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.schema(), *data_type.arrow());
    assert_eq!(codec.row_at(&batch, 0, RowKind::Insert).unwrap(), full);
    assert_eq!(codec.row_at(&batch, 1, RowKind::Insert).unwrap(), nulls);
    // The kind is not stored in the batch; the caller says which kind a row has.
    assert_eq!(
        codec.row_at(&batch, 0, RowKind::Delete).unwrap().row_kind(),
        RowKind::Delete
    );
}

#[test]
fn an_empty_batch_has_the_table_schema_and_no_rows() {
    let data_type = every_type();
    let codec = RowCodec::new(&data_type).unwrap();
    let batch = codec.rows_to_batch(&[]).unwrap();
    assert_eq!(batch.num_rows(), 0);
    assert_eq!(batch.schema(), *data_type.arrow());
}

#[test]
fn the_codec_keeps_exact_values_in_arrow() {
    let data_type = every_type();
    let codec = RowCodec::new(&data_type).unwrap();
    let batch = codec.rows_to_batch(&[full_row(RowKind::Insert)]).unwrap();
    let i64s = batch
        .column(4)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(i64s.value(0), i64::MIN);
    let dec = batch
        .column(9)
        .as_any()
        .downcast_ref::<arrow_array::Decimal128Array>()
        .unwrap();
    assert_eq!(dec.value(0), -12345);
    assert_eq!(dec.value_as_string(0), "-12.345");
    // -1 ms and 999 us before the epoch is -1 ms * 1000 + 999 us.
    let micros = batch
        .column(14)
        .as_any()
        .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(micros.value(0), -1000 + 999);
    let nanos = batch
        .column(15)
        .as_any()
        .downcast_ref::<arrow_array::TimestampNanosecondArray>()
        .unwrap();
    assert_eq!(nanos.value(0), -1_000_000 + 999_999);
    let secs = batch
        .column(12)
        .as_any()
        .downcast_ref::<arrow_array::TimestampSecondArray>()
        .unwrap();
    assert_eq!(secs.value(0), -5);
    let ltz = batch
        .column(16)
        .as_any()
        .downcast_ref::<arrow_array::TimestampMillisecondArray>()
        .unwrap();
    assert_eq!(ltz.value(0), 1_700_000_000_123);
    assert_eq!(
        ltz.data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
    );
    let d = batch
        .column(6)
        .as_any()
        .downcast_ref::<arrow_array::Float64Array>()
        .unwrap();
    assert!(d.value(0).is_sign_negative(), "negative zero is kept");
}

#[test]
fn the_codec_refuses_a_column_it_cannot_convert_and_names_it() {
    for (data_type, name) in [
        (
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            "xs",
        ),
        (
            DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()),
            "rec",
        ),
        (DataType::Time64(TimeUnit::Microsecond), "t64"),
        (DataType::LargeUtf8, "big"),
        (DataType::Decimal256(40, 2), "wide"),
        (DataType::Decimal128(10, -2), "negscale"),
        (DataType::Decimal128(10, -1), "negscale1"),
    ] {
        let data_type = schema(&[("ok", DataType::Int32, true), (name, data_type, true)]);
        let error = RowCodec::new(&data_type).unwrap_err().to_string();
        assert!(error.contains(&format!("Column '{name}'")), "{error}");
        assert!(!error.contains("'ok'"), "{error}");
    }
}

#[test]
fn the_codec_rejects_values_that_do_not_fit_the_column_without_echoing_them() {
    let data_type = schema(&[
        ("n", DataType::Int32, true),
        ("dec", DataType::Decimal128(10, 2), true),
        ("ts", timestamp_type(TimeUnit::Millisecond), true),
        ("tus", timestamp_type(TimeUnit::Microsecond), true),
        ("tsec", timestamp_type(TimeUnit::Second), true),
    ]);
    let codec = RowCodec::new(&data_type).unwrap();
    let row = |position: usize, value: Value| {
        let mut row = GenericRowData::of_kind(RowKind::Insert, 5);
        row.set_field(position, Some(value));
        row
    };
    let secret = "SECRET-VALUE";
    // A string in an integer column.
    let error = codec
        .rows_to_batch(&[row(0, Value::String(StringData::from_string(secret)))])
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("Column 'n'") && !error.contains(secret),
        "{error}"
    );
    // A decimal of another scale.
    assert!(
        codec
            .rows_to_batch(&[row(
                1,
                Value::Decimal(DecimalData::from_unscaled(1, 10, 3).unwrap())
            )])
            .unwrap_err()
            .to_string()
            .contains("scale")
    );
    // A timestamp finer than the unit is refused, not rounded.
    for (column, value) in [
        (2, TimestampData::from_epoch_millis(1, 1).unwrap()),
        (3, TimestampData::from_epoch_millis(1, 1).unwrap()),
        (4, TimestampData::from_epoch_millis(1_500, 0).unwrap()),
    ] {
        assert!(
            codec
                .rows_to_batch(&[row(column, Value::Timestamp(value))])
                .unwrap_err()
                .to_string()
                .contains("finer than the unit"),
            "column {column}"
        );
    }
    // A timestamp out of the range of its unit.
    let ns = schema(&[("ns", timestamp_type(TimeUnit::Nanosecond), true)]);
    let codec = RowCodec::new(&ns).unwrap();
    let mut huge = GenericRowData::of_kind(RowKind::Insert, 1);
    huge.set_field(
        0,
        Some(Value::Timestamp(
            TimestampData::from_epoch_millis(i64::MAX / 1000, 0).unwrap(),
        )),
    );
    assert!(
        codec
            .rows_to_batch(&[huge])
            .unwrap_err()
            .to_string()
            .contains("out of the range")
    );
    // The wrong number of fields.
    assert!(
        codec
            .rows_to_batch(&[GenericRowData::of_kind(RowKind::Insert, 2)])
            .unwrap_err()
            .to_string()
            .contains("2 fields")
    );
}

#[test]
fn a_null_in_a_not_null_column_is_refused_by_the_change() {
    let data_type = schema(&[("id", DataType::Int64, false)]);
    let codec = RowCodec::new(&data_type).unwrap();
    let null_row = GenericRowData::of_kind(RowKind::Insert, 1);
    // The record batch itself cannot hold a null in a NOT NULL column.
    let error = change_of_row(&codec, &null_row, identity("t", 0, 0)).unwrap_err();
    assert!(!error.to_string().is_empty());
}

fn identity(topic: &str, partition: i32, offset: i64) -> RecordIdentity {
    OffsetIdentity.identify(topic, partition, offset).unwrap()
}

#[test]
fn offset_identity_packs_the_position_as_documented() {
    // bits 127..96 topic hash, 95..64 partition, 63..0 offset.
    let hash = topic_hash("orders");
    let id = identity("orders", 3, 0x0102_0304_0506_0708);
    let expected: u128 = (u128::from(hash) << 96) | (3u128 << 64) | 0x0102_0304_0506_0708u128;
    assert_eq!(id.row_id, LogicalRowId(expected));
    assert_eq!(id.change_id, LogicalChangeId(expected));
    assert_eq!(id.order, LogicalOrder(expected));
    // The extremes.
    let max = identity("orders", i32::MAX, i64::MAX);
    assert_eq!(
        max.row_id.0,
        (u128::from(hash) << 96)
            | (u128::from(i32::MAX as u32) << 64)
            | u128::from(i64::MAX as u64)
    );
}

#[test]
fn topic_hash_is_fnv1a_32_of_the_utf8_bytes() {
    // Published FNV-1a 32 test vectors.
    assert_eq!(topic_hash(""), 0x811c_9dc5);
    assert_eq!(topic_hash("a"), 0xe40c_292c);
    assert_eq!(topic_hash("foobar"), 0xbf9c_f968);
}

#[test]
fn offset_identity_is_stable_unique_and_ordered_within_a_partition() {
    let topics = ["orders", "payments", "t", "a-topic", "Ünï"];
    let mut seen = BTreeSet::new();
    for topic in topics {
        for partition in [0, 1, 2, 17, i32::MAX] {
            for offset in [0, 1, 2, 255, 256, 65_535, 1 << 40, i64::MAX - 1, i64::MAX] {
                let first = identity(topic, partition, offset);
                // Replaying the record gives the same identity.
                assert_eq!(first, identity(topic, partition, offset));
                assert!(seen.insert(first.row_id.0), "{topic} {partition} {offset}");
            }
        }
    }
    assert_eq!(seen.len(), topics.len() * 5 * 9);
    // Within a partition the order is the offset order.
    let mut previous = identity("orders", 4, 0).order;
    for offset in 1..200 {
        let next = identity("orders", 4, offset).order;
        assert!(previous < next);
        previous = next;
    }
    // Neighbouring partitions and offsets never collide: offset 2^64-1 cannot exist, so a
    // partition bit never leaks into the offset bits.
    assert_ne!(
        identity("orders", 1, 0).row_id,
        identity("orders", 0, i64::MAX).row_id
    );
}

#[test]
fn a_negative_partition_or_offset_has_no_identity() {
    assert!(OffsetIdentity.identify("t", -1, 0).is_err());
    assert!(OffsetIdentity.identify("t", 0, -1).is_err());
}

#[test]
fn topics_with_the_same_hash_are_refused() {
    // Find two names with one FNV-1a 32 hash by birthday search.
    let mut by_hash = std::collections::HashMap::new();
    let mut pair = None;
    for n in 0u32.. {
        let name = format!("topic-{n}");
        if let Some(other) = by_hash.insert(topic_hash(&name), name.clone()) {
            pair = Some((other, name));
            break;
        }
    }
    let (a, b) = pair.unwrap();
    assert_eq!(topic_hash(&a), topic_hash(&b));
    let error = check_topic_hashes(&[a.clone(), "other".to_owned(), b.clone()]).unwrap_err();
    assert!(error.contains(&a) && error.contains(&b), "{error}");
    // The same topic twice is not a collision; different hashes pass.
    assert!(check_topic_hashes(&[a.clone(), a.clone()]).is_ok());
    assert!(check_topic_hashes(&["x".to_owned(), "y".to_owned()]).is_ok());
}

fn kv() -> (koral_table_factory::DataType, RowCodec) {
    let data_type = strings(&["k", "v"]);
    let codec = RowCodec::new(&data_type).unwrap();
    (data_type, codec)
}

#[test]
fn a_source_row_becomes_one_change_by_its_kind() {
    let (data_type, codec) = kv();
    let id = identity("t", 2, 41);
    for (kind, has_before, has_after) in [
        (RowKind::Insert, false, true),
        (RowKind::UpdateAfter, false, true),
        (RowKind::UpdateBefore, true, false),
        (RowKind::Delete, true, false),
    ] {
        let element = change_of_row(&codec, &string_row(kind, &[Some("a"), None]), id).unwrap();
        assert_eq!(element.rows(), 1);
        assert!(Arc::ptr_eq(element.schema(), &data_type));
        let change = element.change();
        assert_eq!(change.id, id.change_id);
        assert_eq!(change.order, id.order);
        assert_eq!(change.trigger, TriggerContext::None);
        let [transition] = change.transitions.as_slice() else {
            panic!("one transition")
        };
        assert_eq!(transition.row_id, id.row_id);
        assert_eq!(transition.before.is_some(), has_before, "{kind:?}");
        assert_eq!(transition.after.is_some(), has_after, "{kind:?}");
        let image = transition.before.or(transition.after).unwrap();
        assert_eq!(image.value, RowRef { row: 0 });
        assert_eq!(image.order, id.order);
        assert!(image.original_clock.is_none(), "no event clock is invented");
    }
}

#[test]
fn the_row_values_of_a_change_are_the_row_that_was_read() {
    let (_, codec) = kv();
    let change = change_of_row(
        &codec,
        &string_row(RowKind::Insert, &[Some("key"), Some("value")]),
        identity("t", 0, 0),
    )
    .unwrap();
    let values: &RecordBatch = change.values();
    let k = values
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let v = values
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!((k.value(0), v.value(0)), ("key", "value"));
    assert!(!k.is_null(0));
}

type Fields<'a> = Option<&'a [Option<&'a str>]>;

/// One change per tuple, each its own element with its own images.
fn transition_changes(codec: &RowCodec, transitions: &[(Fields<'_>, Fields<'_>)]) -> Vec<Change> {
    let mut elements = Vec::new();
    for (index, (before, after)) in transitions.iter().enumerate() {
        let mut rows = Vec::new();
        let mut image = |fields: &[Option<&str>]| {
            rows.push(string_row(RowKind::Insert, fields));
            RowImage {
                value: RowRef {
                    row: rows.len() - 1,
                },
                original_clock: None,
                order: LogicalOrder(index as u128),
            }
        };
        let before = before.map(&mut image);
        let after = after.map(&mut image);
        elements.push(
            Change::new(
                Arc::clone(codec.schema()),
                codec.rows_to_batch(&rows).unwrap(),
                AcceptedChange {
                    id: LogicalChangeId(index as u128),
                    trigger: TriggerContext::None,
                    order: LogicalOrder(index as u128),
                    transitions: vec![RowTransition {
                        row_id: LogicalRowId(index as u128),
                        before,
                        after,
                    }],
                },
            )
            .unwrap(),
        );
    }
    elements
}

fn texts(rows: &[GenericRowData]) -> Vec<String> {
    rows.iter().map(table_support::row_text).collect()
}

#[test]
fn a_sink_writes_each_change_in_stream_order_with_the_kind_it_implies() {
    let (_, codec) = kv();
    let changes = transition_changes(
        &codec,
        &[
            (None, Some(&[Some("a"), Some("1")])),
            (Some(&[Some("a"), Some("1")]), Some(&[Some("a"), Some("2")])),
            (Some(&[Some("a"), Some("2")]), None),
        ],
    );
    let rows = |upsert| -> Vec<GenericRowData> {
        changes
            .iter()
            .flat_map(|change| rows_of_change(&codec, change, upsert).unwrap())
            .collect()
    };
    assert_eq!(
        texts(&rows(false)),
        ["+I|a|1", "-U|a|1", "+U|a|2", "-D|a|2"]
    );
    // An upsert changelog has no UPDATE_BEFORE.
    assert_eq!(texts(&rows(true)), ["+I|a|1", "+U|a|2", "-D|a|2"]);
    // An update is one change whose images travel together.
    assert_eq!(
        texts(&rows_of_change(&codec, &changes[1], false).unwrap()),
        ["-U|a|1", "+U|a|2"]
    );
}

#[test]
fn a_transition_without_images_is_refused_by_the_change_so_the_sink_never_sees_one() {
    let (_, codec) = kv();
    let values = codec
        .rows_to_batch(&[string_row(RowKind::Insert, &[Some("a"), None])])
        .unwrap();
    let invalid = Change::new(
        Arc::clone(codec.schema()),
        values,
        AcceptedChange {
            id: LogicalChangeId(1),
            trigger: TriggerContext::None,
            order: LogicalOrder(1),
            transitions: vec![RowTransition {
                row_id: LogicalRowId(1),
                before: None,
                after: None,
            }],
        },
    );
    assert!(invalid.is_err());
}

#[test]
fn rows_survive_a_trip_through_a_change_except_the_update_split() {
    let (_, codec) = kv();
    for (kind, back) in [
        (RowKind::Insert, RowKind::Insert),
        (RowKind::Delete, RowKind::Delete),
        // An update-after is the new state of a row (an after image alone), and an
        // update-before is a retraction (a before image alone): a changelog read from Kafka
        // and written to Kafka turns -U/+U into -D/+I. The values are exact.
        (RowKind::UpdateAfter, RowKind::Insert),
        (RowKind::UpdateBefore, RowKind::Delete),
    ] {
        let row = string_row(kind, &[Some("k"), None]);
        let change = change_of_row(&codec, &row, identity("t", 0, 7)).unwrap();
        let [out] = rows_of_change(&codec, &change, false)
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(out.row_kind(), back, "{kind:?}");
        assert_eq!(out.fields(), row.fields());
    }
}
