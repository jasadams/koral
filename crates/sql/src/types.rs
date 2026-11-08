//! SQL column types and the Arrow types they are stored as.
//!
//! A type is accepted only when the Arrow type says the same thing: nothing is rounded
//! or widened. `VARCHAR(n)`, `CHAR(n)` and fractional-second precisions Arrow has no
//! unit for would be bounds the value model does not enforce, so they are refused.

use crate::error::SqlError;
use arrow_schema::{DataType, TimeUnit};
use sqlparser::ast::{
    BinaryLength, CharacterLength, DataType as Sql, ExactNumberInfo, TimezoneInfo,
};

/// Flink's `STRING` and `BYTES` are the types of this length.
const UNBOUNDED: u64 = 2_147_483_647;

fn refuse<T>(sql: &Sql, reason: &str) -> Result<T, SqlError> {
    Err(SqlError::UnsupportedType {
        sql: sql.to_string(),
        reason: reason.to_owned(),
    })
}

pub(crate) fn arrow_type(sql: &Sql) -> Result<DataType, SqlError> {
    Ok(match sql {
        Sql::Boolean => DataType::Boolean,
        Sql::TinyInt(None) => DataType::Int8,
        Sql::SmallInt(None) => DataType::Int16,
        Sql::Int(None) | Sql::Integer(None) => DataType::Int32,
        Sql::BigInt(None) => DataType::Int64,
        Sql::Float(ExactNumberInfo::None) => DataType::Float32,
        Sql::Double(ExactNumberInfo::None) | Sql::DoublePrecision => DataType::Float64,
        Sql::Decimal(info) | Sql::Dec(info) | Sql::Numeric(info) => decimal(sql, info)?,
        Sql::String(None) => DataType::Utf8,
        Sql::Varchar(Some(CharacterLength::IntegerLength { length, unit: None }))
            if *length == UNBOUNDED =>
        {
            DataType::Utf8
        }
        Sql::Varchar(_) | Sql::Char(_) | Sql::String(Some(_)) => {
            return refuse(sql, "a length bound is not enforced; use STRING");
        }
        Sql::Bytes(None) => DataType::Binary,
        Sql::Varbinary(Some(BinaryLength::IntegerLength { length })) if *length == UNBOUNDED => {
            DataType::Binary
        }
        Sql::Varbinary(_) | Sql::Binary(_) | Sql::Bytes(Some(_)) => {
            return refuse(sql, "a length bound is not enforced; use BYTES");
        }
        Sql::Date => DataType::Date32,
        Sql::Timestamp(precision, TimezoneInfo::None) => {
            let unit = match precision.unwrap_or(6) {
                0 => TimeUnit::Second,
                3 => TimeUnit::Millisecond,
                6 => TimeUnit::Microsecond,
                9 => TimeUnit::Nanosecond,
                _ => return refuse(sql, "the precision must be 0, 3, 6 or 9"),
            };
            DataType::Timestamp(unit, None)
        }
        Sql::Timestamp(..) => return refuse(sql, "time zones are not supported"),
        _ => {
            return refuse(
                sql,
                "no exact Arrow counterpart in the supported type vocabulary",
            );
        }
    })
}

fn decimal(sql: &Sql, info: &ExactNumberInfo) -> Result<DataType, SqlError> {
    let (precision, scale) = match info {
        ExactNumberInfo::None => (10, 0),
        ExactNumberInfo::Precision(p) => (*p, 0),
        ExactNumberInfo::PrecisionAndScale(p, s) => (*p, *s),
    };
    if !(1..=38).contains(&precision) || scale < 0 || scale as u64 > precision {
        return refuse(
            sql,
            "precision must be 1 to 38 and scale 0 to the precision",
        );
    }
    Ok(DataType::Decimal128(precision as u8, scale as i8))
}
