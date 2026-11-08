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
// Modified for Koral from flink-table-common table/types/logical/{LogicalType,LogicalTypeRoot,
// RowType,ArrayType,DecimalType,TimeType,TimestampType,LocalZonedTimestampType}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's logical types, derived from the Arrow schema a table is bound to.
//!
//! A record format reads the logical type of each field to choose a converter. The mapping
//! from Arrow is fixed here so every format agrees on it. An Arrow type with no Flink
//! counterpart is an error. Not ported: the type-system operations (`copy`, `asSerializableString`,
//! `supportsInputConversion`, the visitor), `MULTISET`, `RAW`, `STRUCTURED`, `DISTINCT`,
//! `SYMBOL`, `VARIANT` and the `TIMESTAMP WITH TIME ZONE` type, none of which a format reads.

use arrow_schema::{DataType, Field, TimeUnit};
use std::fmt;

/// The failure to express an Arrow type as a Flink logical type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsupportedArrowType(pub String);

impl fmt::Display for UnsupportedArrowType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Unsupported type '{}'.", self.0)
    }
}

impl std::error::Error for UnsupportedArrowType {}

/// Flink `LogicalTypeRoot`, for the types a format reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LogicalTypeRoot {
    /// `CHAR`; an Arrow schema has no fixed-length string, so a type read from one is
    /// `VARCHAR`.
    Char,
    /// `VARCHAR`.
    Varchar,
    /// `BOOLEAN`.
    Boolean,
    /// `BINARY`.
    Binary,
    /// `VARBINARY`.
    Varbinary,
    /// `DECIMAL`.
    Decimal,
    /// `TINYINT`.
    Tinyint,
    /// `SMALLINT`.
    Smallint,
    /// `INTEGER`.
    Integer,
    /// `BIGINT`.
    Bigint,
    /// `FLOAT`.
    Float,
    /// `DOUBLE`.
    Double,
    /// `DATE`.
    Date,
    /// `TIME_WITHOUT_TIME_ZONE`.
    TimeWithoutTimeZone,
    /// `TIMESTAMP_WITHOUT_TIME_ZONE`.
    TimestampWithoutTimeZone,
    /// `TIMESTAMP_WITH_LOCAL_TIME_ZONE`.
    TimestampWithLocalTimeZone,
    /// `INTERVAL_YEAR_MONTH`.
    IntervalYearMonth,
    /// `INTERVAL_DAY_TIME`.
    IntervalDayTime,
    /// `ARRAY`.
    Array,
    /// `MAP`.
    Map,
    /// `ROW`.
    Row,
    /// `NULL`.
    Null,
}

/// A field of a `ROW`: Flink `RowType.RowField`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowField {
    /// The field name.
    pub name: String,
    /// The field type.
    pub data_type: LogicalType,
}

/// Flink `LogicalType`: a type root with its parameters and nullability.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogicalType {
    nullable: bool,
    kind: Kind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Kind {
    Varchar,
    Boolean,
    Binary,
    Varbinary,
    Decimal { precision: u8, scale: u8 },
    Tinyint,
    Smallint,
    Integer,
    Bigint,
    Float,
    Double,
    Date,
    Time { precision: u8 },
    Timestamp { precision: u8 },
    TimestampLtz { precision: u8 },
    IntervalYearMonth,
    IntervalDayTime,
    Array(Box<LogicalType>),
    Map(Box<LogicalType>, Box<LogicalType>),
    Row(Vec<RowField>),
    Null,
}

impl LogicalType {
    fn of(kind: Kind, nullable: bool) -> Self {
        Self { nullable, kind }
    }

    /// Flink `isNullable`.
    pub fn is_nullable(&self) -> bool {
        self.nullable
    }

    /// Flink `getTypeRoot`.
    pub fn type_root(&self) -> LogicalTypeRoot {
        match &self.kind {
            Kind::Varchar => LogicalTypeRoot::Varchar,
            Kind::Boolean => LogicalTypeRoot::Boolean,
            Kind::Binary => LogicalTypeRoot::Binary,
            Kind::Varbinary => LogicalTypeRoot::Varbinary,
            Kind::Decimal { .. } => LogicalTypeRoot::Decimal,
            Kind::Tinyint => LogicalTypeRoot::Tinyint,
            Kind::Smallint => LogicalTypeRoot::Smallint,
            Kind::Integer => LogicalTypeRoot::Integer,
            Kind::Bigint => LogicalTypeRoot::Bigint,
            Kind::Float => LogicalTypeRoot::Float,
            Kind::Double => LogicalTypeRoot::Double,
            Kind::Date => LogicalTypeRoot::Date,
            Kind::Time { .. } => LogicalTypeRoot::TimeWithoutTimeZone,
            Kind::Timestamp { .. } => LogicalTypeRoot::TimestampWithoutTimeZone,
            Kind::TimestampLtz { .. } => LogicalTypeRoot::TimestampWithLocalTimeZone,
            Kind::IntervalYearMonth => LogicalTypeRoot::IntervalYearMonth,
            Kind::IntervalDayTime => LogicalTypeRoot::IntervalDayTime,
            Kind::Array(_) => LogicalTypeRoot::Array,
            Kind::Map(..) => LogicalTypeRoot::Map,
            Kind::Row(_) => LogicalTypeRoot::Row,
            Kind::Null => LogicalTypeRoot::Null,
        }
    }

    /// `DecimalType.getPrecision`, `TimeType.getPrecision` or `TimestampType.getPrecision`;
    /// `None` for a type without one.
    pub fn precision(&self) -> Option<u8> {
        match self.kind {
            Kind::Decimal { precision, .. }
            | Kind::Time { precision }
            | Kind::Timestamp { precision }
            | Kind::TimestampLtz { precision } => Some(precision),
            _ => None,
        }
    }

    /// `DecimalType.getScale`.
    pub fn scale(&self) -> Option<u8> {
        match self.kind {
            Kind::Decimal { scale, .. } => Some(scale),
            _ => None,
        }
    }

    /// `ArrayType.getElementType`.
    pub fn element_type(&self) -> Option<&LogicalType> {
        match &self.kind {
            Kind::Array(element) => Some(element),
            _ => None,
        }
    }

    /// `RowType.getFields`.
    pub fn fields(&self) -> Option<&[RowField]> {
        match &self.kind {
            Kind::Row(fields) => Some(fields),
            _ => None,
        }
    }

    /// `LogicalType.asSummaryString`, for the kinds a format reports in a message.
    pub fn summary_string(&self) -> String {
        let base = match &self.kind {
            Kind::Varchar => "STRING".to_owned(),
            Kind::Boolean => "BOOLEAN".to_owned(),
            Kind::Binary => "BINARY".to_owned(),
            Kind::Varbinary => "BYTES".to_owned(),
            Kind::Decimal { precision, scale } => format!("DECIMAL({precision}, {scale})"),
            Kind::Tinyint => "TINYINT".to_owned(),
            Kind::Smallint => "SMALLINT".to_owned(),
            Kind::Integer => "INT".to_owned(),
            Kind::Bigint => "BIGINT".to_owned(),
            Kind::Float => "FLOAT".to_owned(),
            Kind::Double => "DOUBLE".to_owned(),
            Kind::Date => "DATE".to_owned(),
            Kind::Time { precision } => format!("TIME({precision})"),
            Kind::Timestamp { precision } => format!("TIMESTAMP({precision})"),
            Kind::TimestampLtz { precision } => format!("TIMESTAMP_LTZ({precision})"),
            Kind::IntervalYearMonth => "INTERVAL YEAR TO MONTH".to_owned(),
            Kind::IntervalDayTime => "INTERVAL DAY TO SECOND".to_owned(),
            Kind::Array(element) => format!("ARRAY<{}>", element.summary_string()),
            Kind::Map(k, v) => format!("MAP<{}, {}>", k.summary_string(), v.summary_string()),
            Kind::Row(fields) => format!(
                "ROW<{}>",
                fields
                    .iter()
                    .map(|f| {
                        format!(
                            "{} {}",
                            crate::identifier::escape_identifier(&f.name),
                            f.data_type.summary_string()
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Kind::Null => "NULL".to_owned(),
        };
        if self.nullable || matches!(self.kind, Kind::Null) {
            base
        } else {
            format!("{base} NOT NULL")
        }
    }

    /// Flink `TimeType(nullable, precision)`. Arrow expresses only the precisions 0, 3, 6 and 9
    /// (its four `TimeUnit`s), so a type read from an Arrow schema never has another.
    pub fn time(precision: u8, nullable: bool) -> Self {
        Self::of(Kind::Time { precision }, nullable)
    }

    /// Flink `TimestampType(nullable, precision)`.
    pub fn timestamp(precision: u8, nullable: bool) -> Self {
        Self::of(Kind::Timestamp { precision }, nullable)
    }

    /// Flink `LocalZonedTimestampType(nullable, precision)`.
    pub fn timestamp_ltz(precision: u8, nullable: bool) -> Self {
        Self::of(Kind::TimestampLtz { precision }, nullable)
    }

    /// Flink `RowType(nullable, fields)`.
    pub fn row(fields: Vec<RowField>, nullable: bool) -> Self {
        Self::of(Kind::Row(fields), nullable)
    }

    /// Flink `ArrayType(nullable, element)`.
    pub fn array(element: LogicalType, nullable: bool) -> Self {
        Self::of(Kind::Array(Box::new(element)), nullable)
    }

    /// The row type of an Arrow schema (the physical row of a table).
    pub fn row_of_schema(schema: &arrow_schema::Schema) -> Result<Self, UnsupportedArrowType> {
        let fields = schema
            .fields()
            .iter()
            .map(|f| {
                Ok(RowField {
                    name: f.name().clone(),
                    data_type: Self::from_field(f)?,
                })
            })
            .collect::<Result<Vec<_>, UnsupportedArrowType>>()?;
        Ok(Self::row(fields, false))
    }

    /// The logical type of an Arrow field.
    pub fn from_field(field: &Field) -> Result<Self, UnsupportedArrowType> {
        Self::from_arrow(field.data_type(), field.is_nullable())
    }

    /// The logical type of an Arrow data type.
    ///
    /// `Utf8` is `VARCHAR` and `Binary` is `VARBINARY`; Arrow has no fixed-length string, so
    /// there is no `CHAR`. `FixedSizeBinary(n)` is `BINARY`, and `LogicalType` does not keep the
    /// length `n`. `Duration` is `INTERVAL DAY TO SECOND` only in milliseconds (the unit of that
    /// type's internal value); other `Duration` units are rejected. A `Timestamp` with a
    /// time zone is `TIMESTAMP_LTZ`; the precision of a time or timestamp is that of its
    /// Arrow unit (0, 3, 6 or 9).
    pub fn from_arrow(data_type: &DataType, nullable: bool) -> Result<Self, UnsupportedArrowType> {
        let kind = match data_type {
            DataType::Null => Kind::Null,
            DataType::Boolean => Kind::Boolean,
            DataType::Int8 => Kind::Tinyint,
            DataType::Int16 => Kind::Smallint,
            DataType::Int32 => Kind::Integer,
            DataType::Int64 => Kind::Bigint,
            DataType::Float32 => Kind::Float,
            DataType::Float64 => Kind::Double,
            DataType::Utf8 | DataType::LargeUtf8 => Kind::Varchar,
            DataType::Binary | DataType::LargeBinary => Kind::Varbinary,
            DataType::FixedSizeBinary(_) => Kind::Binary,
            DataType::Decimal128(p, s) if *s >= 0 => Kind::Decimal {
                precision: *p,
                scale: *s as u8,
            },
            DataType::Date32 => Kind::Date,
            DataType::Time32(unit) | DataType::Time64(unit) => Kind::Time {
                precision: unit_precision(unit),
            },
            DataType::Timestamp(unit, None) => Kind::Timestamp {
                precision: unit_precision(unit),
            },
            DataType::Timestamp(unit, Some(_)) => Kind::TimestampLtz {
                precision: unit_precision(unit),
            },
            DataType::Interval(arrow_schema::IntervalUnit::YearMonth) => Kind::IntervalYearMonth,
            DataType::Interval(arrow_schema::IntervalUnit::DayTime)
            | DataType::Duration(TimeUnit::Millisecond) => Kind::IntervalDayTime,
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => Kind::Array(Box::new(Self::from_field(field)?)),
            DataType::Struct(fields) => Kind::Row(
                fields
                    .iter()
                    .map(|f| {
                        Ok(RowField {
                            name: f.name().clone(),
                            data_type: Self::from_field(f)?,
                        })
                    })
                    .collect::<Result<_, UnsupportedArrowType>>()?,
            ),
            DataType::Map(entry, _) => {
                let DataType::Struct(fields) = entry.data_type() else {
                    return Err(UnsupportedArrowType(format!("{data_type:?}")));
                };
                if fields.len() != 2 {
                    return Err(UnsupportedArrowType(format!("{data_type:?}")));
                }
                Kind::Map(
                    Box::new(Self::from_field(&fields[0])?),
                    Box::new(Self::from_field(&fields[1])?),
                )
            }
            other => return Err(UnsupportedArrowType(format!("{other:?}"))),
        };
        Ok(Self::of(kind, nullable))
    }
}

fn unit_precision(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}
