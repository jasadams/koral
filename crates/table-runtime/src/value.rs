//! The scalar value an expression computes.

use std::borrow::Cow;

/// One SQL value. Its type is the static type of the expression that produced it, so a value
/// carries no type of its own: a `Decimal` has the precision and scale of its expression, a
/// `Timestamp` the unit of its column.
///
/// A string or byte string read from a column borrows the column's bytes (`'a` is the life of the
/// batch it was read from); one that a function builds owns them.
#[derive(Clone, Debug, PartialEq)]
pub enum Value<'a> {
    Null,
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    /// The unscaled value of a `DECIMAL(p, s)`.
    Decimal(i128),
    Utf8(Cow<'a, str>),
    Binary(Cow<'a, [u8]>),
    /// Days since the epoch.
    Date32(i32),
    /// Seconds, milliseconds, microseconds or nanoseconds since the epoch, by the column's unit.
    Timestamp(i64),
    /// A day-time interval in milliseconds.
    IntervalMillis(i64),
}

impl Value<'_> {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// The value of an integer of any width as a `long`, as Java widens it.
    pub(crate) fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int8(v) => Some(i64::from(*v)),
            Value::Int16(v) => Some(i64::from(*v)),
            Value::Int32(v) => Some(i64::from(*v)),
            Value::Int64(v) => Some(*v),
            _ => None,
        }
    }
}
