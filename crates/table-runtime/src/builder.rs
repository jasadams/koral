//! Builds the arrays of the output batch of a Calc from the values its expressions computed.

use crate::eval::{CompileError, EvalError};
use crate::value::Value;
use arrow_array::ArrayRef;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder, TimestampMillisecondBuilder, TimestampNanosecondBuilder,
    TimestampSecondBuilder,
};
use arrow_schema::{DataType, TimeUnit};
use std::sync::Arc;

/// One typed column under construction.
pub(crate) enum ColumnBuilder {
    Boolean(BooleanBuilder),
    Int8(Int8Builder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Decimal(Decimal128Builder),
    Utf8(StringBuilder),
    Binary(BinaryBuilder),
    Date32(Date32Builder),
    TimestampSecond(TimestampSecondBuilder),
    TimestampMillisecond(TimestampMillisecondBuilder),
    TimestampMicrosecond(TimestampMicrosecondBuilder),
    TimestampNanosecond(TimestampNanosecondBuilder),
}

impl ColumnBuilder {
    pub(crate) fn new(data_type: &DataType, capacity: usize) -> Result<Self, CompileError> {
        Ok(match data_type {
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
            DataType::Int8 => Self::Int8(Int8Builder::with_capacity(capacity)),
            DataType::Int16 => Self::Int16(Int16Builder::with_capacity(capacity)),
            DataType::Int32 => Self::Int32(Int32Builder::with_capacity(capacity)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            DataType::Float32 => Self::Float32(Float32Builder::with_capacity(capacity)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
            DataType::Decimal128(precision, scale) => Self::Decimal(
                Decimal128Builder::with_capacity(capacity)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|error| CompileError(error.to_string()))?,
            ),
            DataType::Utf8 => Self::Utf8(StringBuilder::with_capacity(capacity, capacity * 8)),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(capacity, capacity * 8)),
            DataType::Date32 => Self::Date32(Date32Builder::with_capacity(capacity)),
            DataType::Timestamp(TimeUnit::Second, None) => {
                Self::TimestampSecond(TimestampSecondBuilder::with_capacity(capacity))
            }
            DataType::Timestamp(TimeUnit::Millisecond, None) => {
                Self::TimestampMillisecond(TimestampMillisecondBuilder::with_capacity(capacity))
            }
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                Self::TimestampMicrosecond(TimestampMicrosecondBuilder::with_capacity(capacity))
            }
            DataType::Timestamp(TimeUnit::Nanosecond, None) => {
                Self::TimestampNanosecond(TimestampNanosecondBuilder::with_capacity(capacity))
            }
            other => return Err(CompileError(format!("an output column of type {other}"))),
        })
    }

    /// Appends a value; its variant must be the one of the column's type (the plan's typing
    /// guarantees it).
    pub(crate) fn push(&mut self, value: &Value) -> Result<(), EvalError> {
        let wrong = || EvalError::Internal("a value does not have its column's type".into());
        match (self, value) {
            (Self::Boolean(b), Value::Null) => b.append_null(),
            (Self::Int8(b), Value::Null) => b.append_null(),
            (Self::Int16(b), Value::Null) => b.append_null(),
            (Self::Int32(b), Value::Null) => b.append_null(),
            (Self::Int64(b), Value::Null) => b.append_null(),
            (Self::Float32(b), Value::Null) => b.append_null(),
            (Self::Float64(b), Value::Null) => b.append_null(),
            (Self::Decimal(b), Value::Null) => b.append_null(),
            (Self::Utf8(b), Value::Null) => b.append_null(),
            (Self::Binary(b), Value::Null) => b.append_null(),
            (Self::Date32(b), Value::Null) => b.append_null(),
            (Self::TimestampSecond(b), Value::Null) => b.append_null(),
            (Self::TimestampMillisecond(b), Value::Null) => b.append_null(),
            (Self::TimestampMicrosecond(b), Value::Null) => b.append_null(),
            (Self::TimestampNanosecond(b), Value::Null) => b.append_null(),
            (Self::Boolean(b), Value::Boolean(v)) => b.append_value(*v),
            (Self::Int8(b), Value::Int8(v)) => b.append_value(*v),
            (Self::Int16(b), Value::Int16(v)) => b.append_value(*v),
            (Self::Int32(b), Value::Int32(v)) => b.append_value(*v),
            (Self::Int64(b), Value::Int64(v)) => b.append_value(*v),
            (Self::Float32(b), Value::Float32(v)) => b.append_value(*v),
            (Self::Float64(b), Value::Float64(v)) => b.append_value(*v),
            (Self::Decimal(b), Value::Decimal(v)) => b.append_value(*v),
            (Self::Utf8(b), Value::Utf8(v)) => b.append_value(v),
            (Self::Binary(b), Value::Binary(v)) => b.append_value(v),
            (Self::Date32(b), Value::Date32(v)) => b.append_value(*v),
            (Self::TimestampSecond(b), Value::Timestamp(v)) => b.append_value(*v),
            (Self::TimestampMillisecond(b), Value::Timestamp(v)) => b.append_value(*v),
            (Self::TimestampMicrosecond(b), Value::Timestamp(v)) => b.append_value(*v),
            (Self::TimestampNanosecond(b), Value::Timestamp(v)) => b.append_value(*v),
            _ => return Err(wrong()),
        }
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::Int8(b) => Arc::new(b.finish()),
            Self::Int16(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float32(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Decimal(b) => Arc::new(b.finish()),
            Self::Utf8(b) => Arc::new(b.finish()),
            Self::Binary(b) => Arc::new(b.finish()),
            Self::Date32(b) => Arc::new(b.finish()),
            Self::TimestampSecond(b) => Arc::new(b.finish()),
            Self::TimestampMillisecond(b) => Arc::new(b.finish()),
            Self::TimestampMicrosecond(b) => Arc::new(b.finish()),
            Self::TimestampNanosecond(b) => Arc::new(b.finish()),
        }
    }
}
