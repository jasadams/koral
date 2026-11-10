//! Arithmetic: `+ - * / %` and unary minus, as Flink's `ScalarOperatorGens.generateBinaryArithmeticOperator`
//! and `generateUnaryArithmeticOperator` generate them.
//!
//! - Integers of any width compute as Java does: a `byte`, `short` or `int` operation is done in
//!   `int` and cast back, so the result wraps at the result type's width (`127 + 1` is `-128` as
//!   a TINYINT); `/` and `%` by zero throw `ArithmeticException: / by zero`; `MIN / -1` wraps. The
//!   remainder has the divisor's type (Calcite's `NULLABLE_MOD`).
//! - `FLOAT` and `DOUBLE` are IEEE: a division by zero is infinity or NaN and nothing throws. An
//!   operand is cast to the result type first (an `INT` to `FLOAT` rounds to the nearest float, a
//!   `DOUBLE` to a `FLOAT` result narrows, a decimal is its `doubleValue`).
//! - `DECIMAL` goes through `DecimalDataUtils`: the operation is exact, then rounded half up to
//!   the result type's scale, and NULL when it needs more digits than the result's precision; a
//!   division or remainder by zero throws `ArithmeticException: Division by zero`.
//! - A timestamp plus or minus a day-time interval adds the interval's milliseconds.

use crate::decimal;
use crate::decimal_ops;
use crate::eval::EvalError;
use crate::value::Value;
use koral_plan::Function;

/// Which operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

impl Op {
    pub(crate) fn of(function: Function) -> Option<Self> {
        Some(match function {
            Function::Add => Self::Add,
            Function::Subtract => Self::Subtract,
            Function::Multiply => Self::Multiply,
            Function::Divide => Self::Divide,
            Function::Modulo => Self::Remainder,
            _ => return None,
        })
    }
}

/// The precision and scale of an exact operand of a decimal operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Shape {
    pub precision: u8,
    pub scale: i8,
}

/// The type an operation computes in.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Kind {
    /// An integer result of the given width in bits (8, 16, 32 or 64).
    Integer(u8),
    Float32,
    /// `DOUBLE`; the operands' shapes are for a decimal operand's `doubleValue`.
    Float64 {
        left: Option<Shape>,
        right: Option<Shape>,
    },
    Decimal {
        left: Shape,
        right: Shape,
        precision: u8,
        scale: i8,
    },
}

/// An operand of an integer-typed operation as a `long`: an integer, or the scale-0 decimal that the
/// remainder `DECIMAL(38, 0) % INT` takes (`%` has the divisor's type, an `INT`), cut to its low 64
/// bits as `DecimalDataUtils.castToIntegral` does (`BigDecimal.longValue`).
fn float64(value: &Value, shape: Option<Shape>) -> Option<f64> {
    match (value, shape) {
        (Value::Decimal(v), Some(shape)) => Some(decimal::to_f64(*v, shape.precision, shape.scale)),
        (Value::Decimal(_), None) => None,
        (other, _) => other.as_f64(),
    }
}

fn integral(value: &Value) -> Option<i64> {
    match value {
        Value::Decimal(v) => Some(*v as i64),
        other => other.as_i64(),
    }
}

fn narrow(bits: u8, value: i64) -> Value<'static> {
    match bits {
        8 => Value::Int8(value as i8),
        16 => Value::Int16(value as i16),
        32 => Value::Int32(value as i32),
        _ => Value::Int64(value),
    }
}

/// Evaluates `l op r` (neither is NULL).
pub(crate) fn binary(
    op: Op,
    kind: Kind,
    l: &Value,
    r: &Value,
) -> Result<Value<'static>, EvalError> {
    let wrong = || EvalError::Internal("operands do not have the types the plan gave them".into());
    Ok(match kind {
        Kind::Integer(bits) => {
            let (a, b) = (
                integral(l).ok_or_else(wrong)?,
                integral(r).ok_or_else(wrong)?,
            );
            let result = match op {
                Op::Add => a.wrapping_add(b),
                Op::Subtract => a.wrapping_sub(b),
                Op::Multiply => a.wrapping_mul(b),
                Op::Divide => {
                    if b == 0 {
                        return Err(EvalError::DivisionByZero);
                    }
                    a.wrapping_div(b)
                }
                Op::Remainder => {
                    if b == 0 {
                        return Err(EvalError::DivisionByZero);
                    }
                    a.wrapping_rem(b)
                }
            };
            narrow(bits, result)
        }
        Kind::Float32 => {
            let (a, b) = (l.as_f32().ok_or_else(wrong)?, r.as_f32().ok_or_else(wrong)?);
            Value::Float32(match op {
                Op::Add => a + b,
                Op::Subtract => a - b,
                Op::Multiply => a * b,
                Op::Divide => a / b,
                Op::Remainder => return Err(wrong()),
            })
        }
        Kind::Float64 { left, right } => {
            let (a, b) = (
                float64(l, left).ok_or_else(wrong)?,
                float64(r, right).ok_or_else(wrong)?,
            );
            Value::Float64(match op {
                Op::Add => a + b,
                Op::Subtract => a - b,
                Op::Multiply => a * b,
                Op::Divide => a / b,
                Op::Remainder => return Err(wrong()),
            })
        }
        Kind::Decimal {
            left,
            right,
            precision,
            scale,
        } => {
            let (a, b) = (
                l.as_i128().ok_or_else(wrong)?,
                r.as_i128().ok_or_else(wrong)?,
            );
            let outcome = match op {
                Op::Add | Op::Subtract => Ok(decimal_ops::add_sub(
                    a,
                    left.scale,
                    b,
                    right.scale,
                    op == Op::Subtract,
                    precision,
                    scale,
                )),
                Op::Multiply => Ok(decimal_ops::multiply(
                    a,
                    left.scale,
                    b,
                    right.scale,
                    precision,
                    scale,
                )),
                Op::Divide => decimal_ops::divide(a, left.scale, b, right.scale, precision, scale),
                Op::Remainder => {
                    decimal_ops::remainder(a, left.scale, b, right.scale, precision, scale)
                }
            };
            match outcome {
                Ok(Some(value)) => Value::Decimal(value),
                // The value does not fit the result's precision: NULL (`fromBigDecimal`).
                Ok(None) => Value::Null,
                Err(decimal_ops::DecimalError::DivisionByZero) => {
                    return Err(EvalError::DivisionByZero);
                }
                Err(decimal_ops::DecimalError::DivisionImpossible) => {
                    return Err(EvalError::Arithmetic("Division impossible".into()));
                }
            }
        }
    })
}

/// Unary minus: integers wrap (`-(-128)` is `-128` as a TINYINT), floats flip the sign, a decimal
/// negates exactly.
pub(crate) fn negate(value: &Value) -> Result<Value<'static>, EvalError> {
    Ok(match value {
        Value::Int8(v) => Value::Int8(v.wrapping_neg()),
        Value::Int16(v) => Value::Int16(v.wrapping_neg()),
        Value::Int32(v) => Value::Int32(v.wrapping_neg()),
        Value::Int64(v) => Value::Int64(v.wrapping_neg()),
        Value::Float32(v) => Value::Float32(-v),
        Value::Float64(v) => Value::Float64(-v),
        Value::Decimal(v) => Value::Decimal(-v),
        _ => {
            return Err(EvalError::Internal(
                "a negated value is not a number".into(),
            ));
        }
    })
}
