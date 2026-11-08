// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-table-common table/data/{RowData,GenericRowData,ArrayData,
// GenericArrayData,StringData,DecimalData,TimestampData}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The runtime row representation every record format reads into and writes from: Flink's
//! `RowData`, as `GenericRowData`, with the internal data structures a field can hold.
//!
//! A field is a [`Value`], the typed counterpart of the `Object` a `GenericRowData` field
//! holds; `None` is a SQL `NULL`. Not ported: `BinaryRowData` and the binary
//! `StringData`/`DecimalData` layouts (one in-memory representation exists), `MapData`,
//! `RawValueData`, and the `RowData`/`ArrayData` interfaces with their typed getters.

use crate::big_decimal::{ArithmeticError, BigDecimal};
use koral_connector_api::RowKind;

/// Flink `StringData`: a SQL string. It orders by UTF-16 code units, as the materialized
/// `StringData` Flink creates with `fromString` does (`String.compareTo`), so `U+FF5E` sorts
/// after `U+1F600`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StringData(String);

impl PartialOrd for StringData {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for StringData {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.encode_utf16().cmp(other.0.encode_utf16())
    }
}

impl StringData {
    /// Flink `StringData.fromString`.
    pub fn from_string(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Flink `StringData.fromBytes`: `None` when the bytes are not UTF-8. Flink decodes
    /// lazily and substitutes the replacement character; a record format here has the text
    /// already, so this is only a convenience for byte producers.
    pub fn from_utf8(bytes: &[u8]) -> Option<Self> {
        std::str::from_utf8(bytes).ok().map(|s| Self(s.to_owned()))
    }

    /// Flink `toString`.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Flink `DecimalData`: an unscaled value with its precision and scale. The unscaled value
/// is an `i128`, which holds every precision up to 38. Equality and ordering are numeric
/// (`compareTo`): `1.0` and `1.00` are equal.
#[derive(Clone, Copy, Debug)]
pub struct DecimalData {
    precision: u8,
    scale: u8,
    unscaled: i128,
}

impl PartialEq for DecimalData {
    fn eq(&self, other: &Self) -> bool {
        self.to_big_decimal()
            .compare(&other.to_big_decimal())
            .is_eq()
    }
}

impl Eq for DecimalData {}

impl PartialOrd for DecimalData {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DecimalData {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.to_big_decimal().compare(&other.to_big_decimal())
    }
}

impl std::hash::Hash for DecimalData {
    /// Hashes the numeric value, so it agrees with the numeric equality. (Flink's
    /// `hashCode` is `BigDecimal.hashCode`, which hashes `1.0` and `1.00` differently
    /// although `equals` makes them equal; the hash values are not used for partitioning here.)
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.to_big_decimal().normal_form().hash(state);
    }
}

impl DecimalData {
    /// Flink `DecimalData.MAX_PRECISION` of the representable range.
    pub const MAX_PRECISION: u8 = 38;

    /// Flink `fromUnscaledLong`: no check of the value against the precision or of the scale
    /// against the precision, as in Flink; `None` for a precision outside `1..=38`, the range
    /// of a `DecimalType`. (Flink's own method accepts precisions up to 18 only, and
    /// `fromBigDecimal` accepts any precision; a valid type never has a larger one.)
    pub fn from_unscaled(unscaled: i128, precision: u8, scale: u8) -> Option<Self> {
        (1..=Self::MAX_PRECISION)
            .contains(&precision)
            .then_some(Self {
                precision,
                scale,
                unscaled,
            })
    }

    /// Flink `DecimalData.fromBigDecimal`: rounds half up to `scale`; `Ok(None)` (Flink's
    /// `null`) when the result needs more than `precision` digits, and `Err` for the
    /// `ArithmeticException` of an out-of-range scale change. `precision` is that of a
    /// `DecimalType`, 1 to 38: for a larger one Flink returns a `DecimalData` and this returns
    /// `Ok(None)`.
    pub fn from_big_decimal(
        value: &BigDecimal,
        precision: u8,
        scale: u8,
    ) -> Result<Option<Self>, ArithmeticError> {
        let Some(rounded) = value.set_scale_half_up(i32::from(scale))? else {
            return Ok(None);
        };
        if rounded.precision() > u32::from(precision) {
            return Ok(None);
        }
        let Some(unscaled) = rounded.unscaled_i128() else {
            return Ok(None);
        };
        Ok(Self::from_unscaled(unscaled, precision, scale))
    }

    /// Flink `precision`.
    pub fn precision(&self) -> u8 {
        self.precision
    }

    /// Flink `scale`.
    pub fn scale(&self) -> u8 {
        self.scale
    }

    /// Flink `toUnscaledLong` is only valid for compact values; the full unscaled value.
    pub fn unscaled(&self) -> i128 {
        self.unscaled
    }

    /// Flink `toBigDecimal`.
    pub fn to_big_decimal(&self) -> BigDecimal {
        BigDecimal::from_i128(self.unscaled, i32::from(self.scale))
    }
}

/// Flink `TimestampData`: milliseconds since the epoch plus the nanoseconds within the
/// millisecond.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimestampData {
    millisecond: i64,
    nano_of_millisecond: i32,
}

const MILLIS_PER_DAY: i64 = 86_400_000;

impl TimestampData {
    /// Flink `fromEpochMillis(long, int)`: `None` where Flink throws for a nano-of-millisecond
    /// outside `0..=999_999`.
    pub fn from_epoch_millis(millisecond: i64, nano_of_millisecond: i32) -> Option<Self> {
        (0..=999_999)
            .contains(&nano_of_millisecond)
            .then_some(Self {
                millisecond,
                nano_of_millisecond,
            })
    }

    /// Flink `fromLocalDateTime`, from the fields of the date-time. `None` where
    /// `LocalDateTime.of` would throw: a year outside ±999,999,999, a month, day, hour, minute
    /// or second out of range, or a nano of a second of 1,000,000,000 or more. The epoch
    /// millisecond wraps in 64 bits like Flink's `long` arithmetic.
    pub fn from_local_date_time(
        year: i64,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
        second: u32,
        nano: u32,
    ) -> Option<Self> {
        let valid = (-999_999_999..=999_999_999).contains(&year)
            && (1..=12).contains(&month)
            && day >= 1
            && day <= days_in_month(year, month)
            && hour < 24
            && minute < 60
            && second < 60
            && nano < 1_000_000_000;
        if !valid {
            return None;
        }
        let epoch_day = days_from_civil(year, month, day);
        let nano_of_day = (i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second))
            * 1_000_000_000
            + i64::from(nano);
        let millisecond = epoch_day
            .wrapping_mul(MILLIS_PER_DAY)
            .wrapping_add(nano_of_day / 1_000_000);
        let nano_of_millisecond = (nano_of_day % 1_000_000) as i32;
        Some(Self {
            millisecond,
            nano_of_millisecond,
        })
    }

    /// Flink `getMillisecond`.
    pub fn millisecond(&self) -> i64 {
        self.millisecond
    }

    /// Flink `getNanoOfMillisecond`.
    pub fn nano_of_millisecond(&self) -> i32 {
        self.nano_of_millisecond
    }
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
    }
}

/// The epoch day of a proleptic Gregorian date (`LocalDate.toEpochDay`).
pub fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = (i64::from(month) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// A field of a [`GenericRowData`] or element of a [`GenericArrayData`]: the value in
/// Flink's internal data structure for its logical type.
#[derive(Clone, Debug)]
pub enum Value {
    /// `BOOLEAN`.
    Boolean(bool),
    /// `TINYINT`.
    TinyInt(i8),
    /// `SMALLINT`.
    SmallInt(i16),
    /// `INTEGER`, and `INTERVAL YEAR TO MONTH` in months.
    Int(i32),
    /// `BIGINT`, and `INTERVAL DAY TO SECOND` in milliseconds.
    BigInt(i64),
    /// `FLOAT`.
    Float(f32),
    /// `DOUBLE`.
    Double(f64),
    /// `CHAR`/`VARCHAR`.
    String(StringData),
    /// `BINARY`/`VARBINARY`.
    Binary(Vec<u8>),
    /// `DECIMAL`.
    Decimal(DecimalData),
    /// `DATE`: days since the epoch.
    Date(i32),
    /// `TIME`: milliseconds of the day.
    Time(i32),
    /// `TIMESTAMP` and `TIMESTAMP_LTZ`.
    Timestamp(TimestampData),
    /// `ARRAY`.
    Array(GenericArrayData),
    /// `ROW`.
    Row(GenericRowData),
}

fn float_bits(f: f32) -> u32 {
    // `Float.floatToIntBits`: every NaN is one value; the sign of zero is kept.
    if f.is_nan() { 0x7fc0_0000 } else { f.to_bits() }
}

fn double_bits(d: f64) -> u64 {
    if d.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        d.to_bits()
    }
}

impl PartialEq for Value {
    /// `Objects.equals` of the boxed values: `Float.equals` and `Double.equals` compare bit
    /// patterns (`NaN` equals `NaN`, `+0.0` differs from `-0.0`), `DecimalData` is numeric.
    fn eq(&self, other: &Self) -> bool {
        use Value::*;
        match (self, other) {
            (Boolean(a), Boolean(b)) => a == b,
            (TinyInt(a), TinyInt(b)) => a == b,
            (SmallInt(a), SmallInt(b)) => a == b,
            (Int(a), Int(b)) | (Date(a), Date(b)) | (Time(a), Time(b)) => a == b,
            (BigInt(a), BigInt(b)) => a == b,
            (Float(a), Float(b)) => float_bits(*a) == float_bits(*b),
            (Double(a), Double(b)) => double_bits(*a) == double_bits(*b),
            (String(a), String(b)) => a == b,
            (Binary(a), Binary(b)) => a == b,
            (Decimal(a), Decimal(b)) => a == b,
            (Timestamp(a), Timestamp(b)) => a == b,
            (Array(a), Array(b)) => a == b,
            (Row(a), Row(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl std::hash::Hash for Value {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        use Value::*;
        std::mem::discriminant(self).hash(state);
        match self {
            Boolean(v) => v.hash(state),
            TinyInt(v) => v.hash(state),
            SmallInt(v) => v.hash(state),
            Int(v) | Date(v) | Time(v) => v.hash(state),
            BigInt(v) => v.hash(state),
            Float(v) => float_bits(*v).hash(state),
            Double(v) => double_bits(*v).hash(state),
            String(v) => v.hash(state),
            Binary(v) => v.hash(state),
            Decimal(v) => v.hash(state),
            Timestamp(v) => v.hash(state),
            Array(v) => v.hash(state),
            Row(v) => v.hash(state),
        }
    }
}

/// Flink `GenericArrayData`: an array whose elements may be `NULL`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct GenericArrayData {
    elements: Vec<Option<Value>>,
}

impl GenericArrayData {
    /// Flink `new GenericArrayData(Object[])`.
    pub fn new(elements: Vec<Option<Value>>) -> Self {
        Self { elements }
    }

    /// Flink `size`.
    pub fn size(&self) -> usize {
        self.elements.len()
    }

    /// Flink `isNullAt`: panics for an index out of range, as the Java array access throws.
    pub fn is_null_at(&self, pos: usize) -> bool {
        self.elements[pos].is_none()
    }

    /// The element at `pos`.
    pub fn get(&self, pos: usize) -> Option<&Value> {
        self.elements[pos].as_ref()
    }

    /// The elements in order.
    pub fn elements(&self) -> &[Option<Value>] {
        &self.elements
    }
}

/// Flink `GenericRowData`: a row of a fixed arity with a [`RowKind`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GenericRowData {
    kind: RowKind,
    fields: Vec<Option<Value>>,
}

impl GenericRowData {
    /// Flink `new GenericRowData(int arity)`: an `INSERT` row of `NULL`s.
    pub fn new(arity: usize) -> Self {
        Self::of_kind(RowKind::Insert, arity)
    }

    /// Flink `new GenericRowData(RowKind, int)`.
    pub fn of_kind(kind: RowKind, arity: usize) -> Self {
        Self {
            kind,
            fields: vec![None; arity],
        }
    }

    /// Flink `GenericRowData.of(Object...)`.
    pub fn of(fields: Vec<Option<Value>>) -> Self {
        Self {
            kind: RowKind::Insert,
            fields,
        }
    }

    /// Flink `getArity`.
    pub fn arity(&self) -> usize {
        self.fields.len()
    }

    /// Flink `getRowKind`.
    pub fn row_kind(&self) -> RowKind {
        self.kind
    }

    /// Flink `setRowKind`.
    pub fn set_row_kind(&mut self, kind: RowKind) {
        self.kind = kind;
    }

    /// Flink `setField`: panics for a position out of range, as the Java array store throws.
    pub fn set_field(&mut self, pos: usize, value: Option<Value>) {
        self.fields[pos] = value;
    }

    /// Flink `getField`.
    pub fn field(&self, pos: usize) -> Option<&Value> {
        self.fields[pos].as_ref()
    }

    /// Flink `isNullAt`.
    pub fn is_null_at(&self, pos: usize) -> bool {
        self.fields[pos].is_none()
    }

    /// The fields in order.
    pub fn fields(&self) -> &[Option<Value>] {
        &self.fields
    }
}
