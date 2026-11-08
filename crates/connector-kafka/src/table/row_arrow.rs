// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the
// License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied. See the License for the specific language governing permissions
// and limitations under the License.
// Koral code: no Flink counterpart. Flink hands `RowData` to its sink and takes it from its
// source; Koral's engine boundary is a `ChangeBatch` of Arrow arrays, so the table connector
// converts between the two here.

//! Conversion between the table-factory row model ([`GenericRowData`], what a record format
//! reads and writes) and the Arrow arrays of a [`ChangeBatch`].
//!
//! A [`RowCodec`] is built from a table schema once, and refuses a schema holding a column
//! type it cannot convert exactly, so an unsupported column is found when the table is
//! created rather than when a record arrives.

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
    Time32MillisecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use koral_connector_api::RowKind;
use koral_table_factory::data::{DecimalData, GenericRowData, StringData, TimestampData, Value};
use koral_types::BoundSchema;
use std::fmt;
use std::sync::Arc;

/// A value or schema the codec cannot convert. The text never contains a row value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowCodecError(String);

impl RowCodecError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for RowCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RowCodecError {}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Column {
    Boolean,
    TinyInt,
    SmallInt,
    Int,
    BigInt,
    Float,
    Double,
    Utf8,
    Binary,
    Decimal { precision: u8, scale: i8 },
    Date,
    Time,
    Timestamp(TimeUnit, Option<Arc<str>>),
}

/// Converts the rows of one table schema to and from Arrow.
///
/// Supported column types: `Boolean`, `Int8`, `Int16`, `Int32`, `Int64`, `Float32`,
/// `Float64`, `Utf8`, `Binary`, `Decimal128`, `Date32`, `Time32(Millisecond)` and
/// `Timestamp` of any unit with or without a time zone. Nested types are refused.
#[derive(Clone, Debug)]
pub struct RowCodec {
    schema: Arc<BoundSchema>,
    columns: Vec<Column>,
}

fn column_of(data_type: &DataType) -> Result<Column, String> {
    Ok(match data_type {
        DataType::Boolean => Column::Boolean,
        DataType::Int8 => Column::TinyInt,
        DataType::Int16 => Column::SmallInt,
        DataType::Int32 => Column::Int,
        DataType::Int64 => Column::BigInt,
        DataType::Float32 => Column::Float,
        DataType::Float64 => Column::Double,
        DataType::Utf8 => Column::Utf8,
        DataType::Binary => Column::Binary,
        DataType::Decimal128(_, scale) if *scale < 0 => {
            return Err(format!("{data_type} (a negative scale)"));
        }
        DataType::Decimal128(precision, scale) => Column::Decimal {
            precision: *precision,
            scale: *scale,
        },
        DataType::Date32 => Column::Date,
        DataType::Time32(TimeUnit::Millisecond) => Column::Time,
        DataType::Timestamp(unit, zone) => Column::Timestamp(*unit, zone.clone()),
        other => return Err(format!("{other}")),
    })
}

impl RowCodec {
    /// The codec of `schema`; the error names the first column it cannot convert.
    pub fn new(schema: &Arc<BoundSchema>) -> Result<Self, RowCodecError> {
        let mut columns = Vec::new();
        for field in schema.arrow().fields() {
            columns.push(column_of(field.data_type()).map_err(|type_name| {
                RowCodecError::new(format!(
                    "Column '{}' has the type {type_name}, which the Kafka table connector cannot convert between records and change batches.",
                    field.name()
                ))
            })?);
        }
        Ok(Self {
            schema: Arc::clone(schema),
            columns,
        })
    }

    pub fn schema(&self) -> &Arc<BoundSchema> {
        &self.schema
    }

    pub fn arity(&self) -> usize {
        self.columns.len()
    }

    /// The rows as one record batch of the table schema. A row's `RowKind` is not stored.
    pub fn rows_to_batch(&self, rows: &[GenericRowData]) -> Result<RecordBatch, RowCodecError> {
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for (position, column) in self.columns.iter().enumerate() {
            let name = self.schema.arrow().field(position).name();
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                if row.arity() != self.columns.len() {
                    return Err(RowCodecError::new(format!(
                        "A row has {} fields but the table has {} columns.",
                        row.arity(),
                        self.columns.len()
                    )));
                }
                values.push(row.field(position));
            }
            arrays.push(
                build(column, &values)
                    .map_err(|why| RowCodecError::new(format!("Column '{name}': {why}")))?,
            );
        }
        RecordBatch::try_new(Arc::clone(self.schema.arrow()), arrays)
            .map_err(|_| RowCodecError::new("The rows do not match the table schema."))
    }

    /// The row at `index` of `batch`, with `kind`.
    pub fn row_at(
        &self,
        batch: &RecordBatch,
        index: usize,
        kind: RowKind,
    ) -> Result<GenericRowData, RowCodecError> {
        if batch.num_columns() != self.columns.len() || index >= batch.num_rows() {
            return Err(RowCodecError::new(
                "The record batch does not match the table schema.",
            ));
        }
        let mut row = GenericRowData::of_kind(kind, self.columns.len());
        for (position, column) in self.columns.iter().enumerate() {
            let array = batch.column(position);
            if array.is_null(index) {
                continue;
            }
            let name = self.schema.arrow().field(position).name();
            row.set_field(
                position,
                Some(
                    read(column, array.as_ref(), index)
                        .map_err(|why| RowCodecError::new(format!("Column '{name}': {why}")))?,
                ),
            );
        }
        Ok(row)
    }
}

fn mismatch(expected: &str) -> String {
    format!("expected a {expected} value")
}

fn build(column: &Column, values: &[Option<&Value>]) -> Result<ArrayRef, String> {
    macro_rules! primitive {
        ($array:ty, $variant:ident, $expected:literal) => {{
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    None => None,
                    Some(Value::$variant(v)) => Some(*v),
                    Some(_) => return Err(mismatch($expected)),
                });
            }
            Arc::new(<$array>::from(out)) as ArrayRef
        }};
    }
    Ok(match column {
        Column::Boolean => primitive!(BooleanArray, Boolean, "BOOLEAN"),
        Column::TinyInt => primitive!(Int8Array, TinyInt, "TINYINT"),
        Column::SmallInt => primitive!(Int16Array, SmallInt, "SMALLINT"),
        Column::Int => primitive!(Int32Array, Int, "INTEGER"),
        Column::BigInt => primitive!(Int64Array, BigInt, "BIGINT"),
        Column::Float => primitive!(Float32Array, Float, "FLOAT"),
        Column::Double => primitive!(Float64Array, Double, "DOUBLE"),
        Column::Date => primitive!(Date32Array, Date, "DATE"),
        Column::Time => primitive!(Time32MillisecondArray, Time, "TIME"),
        Column::Utf8 => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    None => None,
                    Some(Value::String(s)) => Some(s.as_str().to_owned()),
                    Some(_) => return Err(mismatch("STRING")),
                });
            }
            Arc::new(StringArray::from(out))
        }
        Column::Binary => {
            let mut out: Vec<Option<&[u8]>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    None => None,
                    Some(Value::Binary(b)) => Some(b.as_slice()),
                    Some(_) => return Err(mismatch("BINARY")),
                });
            }
            Arc::new(BinaryArray::from_opt_vec(out))
        }
        Column::Decimal { precision, scale } => {
            let (precision, scale) = (*precision, *scale);
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    None => None,
                    Some(Value::Decimal(d)) => {
                        if i16::from(d.scale()) != i16::from(scale) {
                            return Err(format!(
                                "a DECIMAL of scale {} for a column of scale {scale}",
                                d.scale()
                            ));
                        }
                        Some(d.unscaled())
                    }
                    Some(_) => return Err(mismatch("DECIMAL")),
                });
            }
            Arc::new(
                Decimal128Array::from(out)
                    .with_precision_and_scale(precision, scale)
                    .map_err(|_| "the DECIMAL type is invalid".to_owned())?,
            )
        }
        Column::Timestamp(unit, zone) => {
            let unit = *unit;
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    None => None,
                    Some(Value::Timestamp(t)) => Some(timestamp_to_unit(t, unit)?),
                    Some(_) => return Err(mismatch("TIMESTAMP")),
                });
            }
            match unit {
                TimeUnit::Second => {
                    Arc::new(TimestampSecondArray::from(out).with_timezone_opt(zone.clone()))
                        as ArrayRef
                }
                TimeUnit::Millisecond => {
                    Arc::new(TimestampMillisecondArray::from(out).with_timezone_opt(zone.clone()))
                }
                TimeUnit::Microsecond => {
                    Arc::new(TimestampMicrosecondArray::from(out).with_timezone_opt(zone.clone()))
                }
                TimeUnit::Nanosecond => {
                    Arc::new(TimestampNanosecondArray::from(out).with_timezone_opt(zone.clone()))
                }
            }
        }
    })
}

/// The Arrow value of a timestamp in `unit`. A precision finer than the unit, or a value out
/// of the `i64` range of the unit, is refused rather than rounded.
fn timestamp_to_unit(t: &TimestampData, unit: TimeUnit) -> Result<i64, String> {
    let millis = t.millisecond();
    let nanos = i64::from(t.nano_of_millisecond());
    let overflow = || "a TIMESTAMP out of the range of the column".to_owned();
    let lossy = || "a TIMESTAMP finer than the unit of the column".to_owned();
    match unit {
        TimeUnit::Second => {
            if nanos != 0 || millis.rem_euclid(1000) != 0 {
                return Err(lossy());
            }
            Ok(millis.div_euclid(1000))
        }
        TimeUnit::Millisecond => {
            if nanos != 0 {
                return Err(lossy());
            }
            Ok(millis)
        }
        TimeUnit::Microsecond => {
            if nanos % 1000 != 0 {
                return Err(lossy());
            }
            millis
                .checked_mul(1000)
                .and_then(|m| m.checked_add(nanos / 1000))
                .ok_or_else(overflow)
        }
        TimeUnit::Nanosecond => millis
            .checked_mul(1_000_000)
            .and_then(|m| m.checked_add(nanos))
            .ok_or_else(overflow),
    }
}

fn timestamp_from_unit(value: i64, unit: TimeUnit) -> Result<TimestampData, String> {
    let (millis, nanos) = match unit {
        TimeUnit::Second => (
            value.checked_mul(1000).ok_or("a TIMESTAMP out of range")?,
            0,
        ),
        TimeUnit::Millisecond => (value, 0),
        TimeUnit::Microsecond => (
            value.div_euclid(1000),
            (value.rem_euclid(1000) * 1000) as i32,
        ),
        TimeUnit::Nanosecond => (
            value.div_euclid(1_000_000),
            value.rem_euclid(1_000_000) as i32,
        ),
    };
    TimestampData::from_epoch_millis(millis, nanos)
        .ok_or_else(|| "a TIMESTAMP out of range".to_owned())
}

fn read(column: &Column, array: &dyn Array, i: usize) -> Result<Value, String> {
    macro_rules! typed {
        ($array:ty) => {
            array
                .as_any()
                .downcast_ref::<$array>()
                .ok_or_else(|| "the array does not match the column type".to_owned())?
        };
    }
    Ok(match column {
        Column::Boolean => Value::Boolean(typed!(BooleanArray).value(i)),
        Column::TinyInt => Value::TinyInt(typed!(Int8Array).value(i)),
        Column::SmallInt => Value::SmallInt(typed!(Int16Array).value(i)),
        Column::Int => Value::Int(typed!(Int32Array).value(i)),
        Column::BigInt => Value::BigInt(typed!(Int64Array).value(i)),
        Column::Float => Value::Float(typed!(Float32Array).value(i)),
        Column::Double => Value::Double(typed!(Float64Array).value(i)),
        Column::Date => Value::Date(typed!(Date32Array).value(i)),
        Column::Time => Value::Time(typed!(Time32MillisecondArray).value(i)),
        Column::Utf8 => Value::String(StringData::from_string(typed!(StringArray).value(i))),
        Column::Binary => Value::Binary(typed!(BinaryArray).value(i).to_vec()),
        Column::Decimal { precision, scale } => {
            let (precision, scale) = (*precision, *scale);
            let scale = u8::try_from(scale).map_err(|_| "a negative DECIMAL scale".to_owned())?;
            Value::Decimal(
                DecimalData::from_unscaled(typed!(Decimal128Array).value(i), precision, scale)
                    .ok_or_else(|| "a DECIMAL out of its precision".to_owned())?,
            )
        }
        Column::Timestamp(unit, _) => Value::Timestamp(timestamp_from_unit(
            match *unit {
                TimeUnit::Second => typed!(TimestampSecondArray).value(i),
                TimeUnit::Millisecond => typed!(TimestampMillisecondArray).value(i),
                TimeUnit::Microsecond => typed!(TimestampMicrosecondArray).value(i),
                TimeUnit::Nanosecond => typed!(TimestampNanosecondArray).value(i),
            },
            *unit,
        )?),
    })
}
