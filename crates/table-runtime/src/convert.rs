//! The implicit casts of a type merge: what `COALESCE`, `NULLIF` and `CASE` do to a value whose
//! type is narrower than the result's (Flink's `generateCast` for the numeric and temporal
//! widenings that `LogicalTypeMerging.findCommonType` produces).
//!
//! - an integer to a wider integer is exact; to `FLOAT` or `DOUBLE` it rounds to the nearest
//!   floating-point number (`(float) l`); to a decimal it is exact (`DecimalDataUtils.castFrom`);
//! - a decimal to `FLOAT` or `DOUBLE` goes through `DecimalDataUtils.doubleValue`; to another
//!   decimal it is rounded half up to the new scale (`fromBigDecimal`), and is NULL when it needs
//!   more digits than the new precision;
//! - `FLOAT` to `DOUBLE` widens and `DOUBLE` to `FLOAT` narrows;
//! - a timestamp to a higher precision multiplies by the ratio of the units.

use crate::decimal;
use crate::eval::EvalError;
use crate::value::Value;
use arrow_schema::{DataType, TimeUnit};

/// How to turn a value of one type into the merged type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cast {
    /// The same type.
    Same,
    /// An integer to an integer of this width in bits.
    Integer(u8),
    ToFloat32,
    ToFloat64,
    /// A decimal of this precision and scale to `FLOAT`/`DOUBLE`.
    DecimalToFloat32 {
        precision: u8,
        scale: i8,
    },
    DecimalToFloat64 {
        precision: u8,
        scale: i8,
    },
    /// An integer or a decimal (of this scale) to a decimal of the given precision and scale.
    ToDecimal {
        from_scale: i8,
        precision: u8,
        scale: i8,
    },
    /// A timestamp's value multiplied by this factor.
    TimestampScale(i64),
}

fn integer_bits(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 => Some(8),
        DataType::Int16 => Some(16),
        DataType::Int32 => Some(32),
        DataType::Int64 => Some(64),
        _ => None,
    }
}

fn unit_nanos(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

/// The cast from `from` to `to`, `None` for a pair a type merge never produces.
pub(crate) fn between(from: &DataType, to: &DataType) -> Option<Cast> {
    if from == to {
        return Some(Cast::Same);
    }
    Some(match (from, to) {
        (f, t) if integer_bits(f).is_some() && integer_bits(t).is_some() => {
            Cast::Integer(integer_bits(t)?)
        }
        (f, DataType::Float32) if integer_bits(f).is_some() => Cast::ToFloat32,
        (f, DataType::Float64) if integer_bits(f).is_some() => Cast::ToFloat64,
        (DataType::Float32, DataType::Float64) => Cast::ToFloat64,
        (DataType::Float64, DataType::Float32) => Cast::ToFloat32,
        (DataType::Decimal128(p, s), DataType::Float32) => Cast::DecimalToFloat32 {
            precision: *p,
            scale: *s,
        },
        (DataType::Decimal128(p, s), DataType::Float64) => Cast::DecimalToFloat64 {
            precision: *p,
            scale: *s,
        },
        (f, DataType::Decimal128(p, s)) if integer_bits(f).is_some() => Cast::ToDecimal {
            from_scale: 0,
            precision: *p,
            scale: *s,
        },
        (DataType::Decimal128(_, from), DataType::Decimal128(p, s)) => Cast::ToDecimal {
            from_scale: *from,
            precision: *p,
            scale: *s,
        },
        (DataType::Timestamp(a, None), DataType::Timestamp(b, None)) => {
            let (from, to) = (unit_nanos(*a), unit_nanos(*b));
            if from < to {
                return None;
            }
            Cast::TimestampScale(from / to)
        }
        _ => return None,
    })
}

impl Cast {
    /// The value in the merged type; NULL stays NULL, and a decimal that does not fit becomes NULL.
    pub(crate) fn apply<'a>(self, value: Value<'a>) -> Result<Value<'a>, EvalError> {
        if value.is_null() {
            return Ok(value);
        }
        let wrong = || EvalError::Internal("a merged value does not have its type".into());
        Ok(match self {
            Cast::Same => value,
            Cast::Integer(bits) => {
                let v = value.as_i64().ok_or_else(wrong)?;
                match bits {
                    8 => Value::Int8(v as i8),
                    16 => Value::Int16(v as i16),
                    32 => Value::Int32(v as i32),
                    _ => Value::Int64(v),
                }
            }
            Cast::ToFloat32 => Value::Float32(value.as_f32().ok_or_else(wrong)?),
            Cast::ToFloat64 => Value::Float64(value.as_f64().ok_or_else(wrong)?),
            Cast::DecimalToFloat32 { precision, scale } => match value {
                Value::Decimal(v) => Value::Float32(decimal::to_f64(v, precision, scale) as f32),
                _ => return Err(wrong()),
            },
            Cast::DecimalToFloat64 { precision, scale } => match value {
                Value::Decimal(v) => Value::Float64(decimal::to_f64(v, precision, scale)),
                _ => return Err(wrong()),
            },
            Cast::ToDecimal {
                from_scale,
                precision,
                scale,
            } => {
                let unscaled = value.as_i128().ok_or_else(wrong)?;
                match decimal::rescale(unscaled, from_scale, scale) {
                    Some(v) if v.unsigned_abs() < 10u128.pow(u32::from(precision)) => {
                        Value::Decimal(v)
                    }
                    _ => Value::Null,
                }
            }
            Cast::TimestampScale(factor) => match value {
                Value::Timestamp(v) => Value::Timestamp(
                    v.checked_mul(factor)
                        .ok_or_else(|| EvalError::Arithmetic("timestamp out of range".into()))?,
                ),
                _ => return Err(wrong()),
            },
        })
    }
}
