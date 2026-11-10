//! The recorded output of Flink's Calc (`fixtures/expr_eval_<group>.txt`, made by
//! `fixtures/ExprEvalDiffGen.java`): parsing its canonical values into Arrow rows and printing
//! the evaluator's result in the same form.
#![allow(dead_code)]

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder, TimestampMillisecondBuilder, TimestampSecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use koral_table_runtime::Value;
use std::sync::Arc;

/// The Arrow type of a type name of the fixture.
pub fn data_type(name: &str) -> DataType {
    match name {
        "TINYINT" => DataType::Int8,
        "SMALLINT" => DataType::Int16,
        "INT" => DataType::Int32,
        "BIGINT" => DataType::Int64,
        "FLOAT" => DataType::Float32,
        "DOUBLE" => DataType::Float64,
        "STRING" => DataType::Utf8,
        "BYTES" => DataType::Binary,
        "BOOLEAN" => DataType::Boolean,
        "DATE" => DataType::Date32,
        "TIMESTAMP(0)" => DataType::Timestamp(TimeUnit::Second, None),
        "TIMESTAMP(3)" => DataType::Timestamp(TimeUnit::Millisecond, None),
        "TIMESTAMP(6)" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "-" => DataType::Int32,
        decimal => {
            let inner = &decimal[8..decimal.len() - 1];
            let (p, s) = inner.split_once(", ").unwrap();
            DataType::Decimal128(p.parse().unwrap(), s.parse().unwrap())
        }
    }
}

fn from_hex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

/// Days since 1970-01-01 of a proleptic Gregorian date.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn parse_date(text: &str) -> i64 {
    // yyyy-MM-dd, with a possible leading '-' ignored (the fixture has years 1 to 9999).
    let mut parts = text.split('-');
    let (y, m, d) = (
        parts.next().unwrap(),
        parts.next().unwrap(),
        parts.next().unwrap(),
    );
    days_from_civil(y.parse().unwrap(), m.parse().unwrap(), d.parse().unwrap())
}

/// The seconds since the epoch and the nanoseconds of a canonical timestamp.
fn parse_timestamp(text: &str) -> (i64, i64) {
    let (date, time) = text.split_once('T').unwrap();
    let (clock, nanos) = time.split_once('.').unwrap();
    let mut parts = clock.split(':');
    let (h, m, s): (i64, i64, i64) = (
        parts.next().unwrap().parse().unwrap(),
        parts.next().unwrap().parse().unwrap(),
        parts.next().unwrap().parse().unwrap(),
    );
    (
        parse_date(date) * 86_400 + h * 3600 + m * 60 + s,
        nanos.parse::<i64>().unwrap(),
    )
}

fn decimal_unscaled(text: &str, scale: i8) -> i128 {
    let negative = text.starts_with('-');
    let digits: String = text.chars().filter(|c| c.is_ascii_digit()).collect();
    let fraction = text.split_once('.').map_or(0, |(_, f)| f.len());
    assert_eq!(fraction, scale as usize, "{text}");
    let value: i128 = digits.parse().unwrap();
    if negative { -value } else { value }
}

/// A one-column array of one value (`text` of the fixture) of `data_type`.
pub fn column(data_type: &DataType, text: &str) -> ArrayRef {
    let null = text == "NULL";
    macro_rules! one {
        ($builder:expr, $value:expr) => {{
            let mut builder = $builder;
            if null {
                builder.append_null();
            } else {
                builder.append_value($value);
            }
            Arc::new(builder.finish()) as ArrayRef
        }};
    }
    let float = |hex: &str| u64::from_str_radix(hex, 16).unwrap();
    match data_type {
        DataType::Boolean => one!(BooleanBuilder::new(), text == "true"),
        DataType::Int8 => one!(Int8Builder::new(), text.parse().unwrap_or(0)),
        DataType::Int16 => one!(Int16Builder::new(), text.parse().unwrap_or(0)),
        DataType::Int32 => one!(Int32Builder::new(), text.parse().unwrap_or(0)),
        DataType::Int64 => one!(Int64Builder::new(), text.parse().unwrap_or(0)),
        DataType::Float32 => one!(
            Float32Builder::new(),
            if text == "NaN" {
                f32::NAN
            } else {
                text.strip_prefix("f:")
                    .map_or(0.0, |h| f32::from_bits(float(h) as u32))
            }
        ),
        DataType::Float64 => one!(
            Float64Builder::new(),
            if text == "NaN" {
                f64::NAN
            } else {
                text.strip_prefix("d:")
                    .map_or(0.0, |h| f64::from_bits(float(h)))
            }
        ),
        DataType::Decimal128(p, s) => one!(
            Decimal128Builder::new()
                .with_precision_and_scale(*p, *s)
                .unwrap(),
            if null { 0 } else { decimal_unscaled(text, *s) }
        ),
        DataType::Utf8 => one!(
            StringBuilder::new(),
            text.strip_prefix("s:")
                .map_or(String::new(), |h| String::from_utf8(from_hex(h)).unwrap())
        ),
        DataType::Binary => one!(
            BinaryBuilder::new(),
            text.strip_prefix("x:").map_or(Vec::new(), from_hex)
        ),
        DataType::Date32 => one!(
            Date32Builder::new(),
            if null { 0 } else { parse_date(text) as i32 }
        ),
        DataType::Timestamp(TimeUnit::Second, None) => one!(
            TimestampSecondBuilder::new(),
            if null { 0 } else { parse_timestamp(text).0 }
        ),
        DataType::Timestamp(TimeUnit::Millisecond, None) => one!(
            TimestampMillisecondBuilder::new(),
            if null {
                0
            } else {
                {
                    let (s, n) = parse_timestamp(text);
                    s * 1_000 + n / 1_000_000
                }
            }
        ),
        DataType::Timestamp(TimeUnit::Microsecond, None) => one!(
            TimestampMicrosecondBuilder::new(),
            if null {
                0
            } else {
                {
                    let (s, n) = parse_timestamp(text);
                    s * 1_000_000 + n / 1_000
                }
            }
        ),
        other => panic!("{other}"),
    }
}

/// The schema `a, b`, both columns nullable.
pub fn schema(type_a: &str, type_b: &str) -> Arc<koral_types::BoundSchema> {
    let arrow = Arc::new(Schema::new(vec![
        Field::new("a", data_type(type_a), true),
        Field::new("b", data_type(type_b), true),
    ]));
    Arc::new(
        koral_types::BoundSchema::new(
            arrow,
            vec![koral_types::FieldId(1), koral_types::FieldId(2)],
        )
        .unwrap(),
    )
}

/// The batch `a, b` of one row, both columns nullable.
pub fn row(type_a: &str, type_b: &str, a: &str, b: &str) -> (Arc<Schema>, RecordBatch) {
    let (ta, tb) = (data_type(type_a), data_type(type_b));
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", ta.clone(), true),
        Field::new("b", tb.clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            column(&ta, a),
            column(&tb, if b == "-" { "NULL" } else { b }),
        ],
    )
    .unwrap();
    (schema, batch)
}

/// Java's `uuuu`: the proleptic year with four digits, a minus sign below zero and a plus sign
/// above 9999.
fn year(y: i64) -> String {
    match y {
        0..=9999 => format!("{y:04}"),
        10_000.. => format!("+{y}"),
        _ => format!("-{:04}", -y),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// The canonical text of a value of the result type `ty` (a type name of the fixture).
pub fn canonical(value: &Value, ty: &DataType) -> String {
    match value {
        Value::Null => "NULL".into(),
        Value::Boolean(v) => v.to_string(),
        Value::Int8(v) => v.to_string(),
        Value::Int16(v) => v.to_string(),
        Value::Int32(v) => v.to_string(),
        Value::Int64(v) => v.to_string(),
        Value::Float32(v) if v.is_nan() => "NaN".into(),
        Value::Float32(v) => format!("f:{:08x}", v.to_bits()),
        Value::Float64(v) if v.is_nan() => "NaN".into(),
        Value::Float64(v) => format!("d:{:016x}", v.to_bits()),
        Value::Decimal(v) => {
            let DataType::Decimal128(_, scale) = ty else {
                panic!("{ty}")
            };
            let digits = v.unsigned_abs().to_string();
            let scale = *scale as usize;
            let padded = format!("{digits:0>width$}", width = scale + 1);
            let (int, frac) = padded.split_at(padded.len() - scale);
            let sign = if *v < 0 { "-" } else { "" };
            if scale == 0 {
                format!("{sign}{int}")
            } else {
                format!("{sign}{int}.{frac}")
            }
        }
        Value::Utf8(v) => format!("s:{}", hex(v.as_bytes())),
        Value::Binary(v) => format!("x:{}", hex(v)),
        Value::Date32(v) => {
            let (y, m, d) = civil_from_days(i64::from(*v));
            format!("{}-{m:02}-{d:02}", year(y))
        }
        Value::Timestamp(v) => {
            let DataType::Timestamp(unit, _) = ty else {
                panic!("{ty}")
            };
            let nanos_per = match unit {
                TimeUnit::Second => 1_000_000_000,
                TimeUnit::Millisecond => 1_000_000,
                TimeUnit::Microsecond => 1_000,
                TimeUnit::Nanosecond => 1,
            };
            let total = i128::from(*v) * nanos_per;
            let seconds = total.div_euclid(1_000_000_000) as i64;
            let nanos = total.rem_euclid(1_000_000_000);
            let (y, m, d) = civil_from_days(seconds.div_euclid(86_400));
            let rest = seconds.rem_euclid(86_400);
            format!(
                "{}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{nanos:09}",
                year(y),
                rest / 3600,
                rest % 3600 / 60,
                rest % 60
            )
        }
        Value::IntervalMillis(v) => format!("i:{v}"),
    }
}
