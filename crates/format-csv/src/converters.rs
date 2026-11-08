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
// Modified for Koral from flink-csv CsvToRowDataConverters.java and CsvRowSchemaConverter.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Conversion of the parsed CSV tree to rows (`CsvToRowDataConverters`) and the derivation of
//! the CSV schema from a row type (`CsvRowSchemaConverter`).

use crate::jackson::parser::{Node, java_trim};
use crate::jackson::schema::{Column, ColumnType, CsvSchema, CsvSchemaBuilder};
use crate::java_text::{self, JavaError};
use koral_table_factory::big_decimal::BigDecimal;
use koral_table_factory::data::{
    DecimalData, GenericArrayData, GenericRowData, StringData, TimestampData, Value,
};
use koral_table_factory::logical_type::{LogicalType, LogicalTypeRoot, RowField};

fn illegal_argument(message: String) -> JavaError {
    JavaError::new("java.lang.IllegalArgumentException", message)
}

fn is_number(root: LogicalTypeRoot) -> bool {
    use LogicalTypeRoot::*;
    matches!(
        root,
        Tinyint | Smallint | Integer | Bigint | Double | Float | Decimal
    )
}

fn is_string(root: LogicalTypeRoot) -> bool {
    use LogicalTypeRoot::*;
    matches!(
        root,
        Char | Varchar
            | Binary
            | Varbinary
            | Date
            | TimeWithoutTimeZone
            | TimestampWithoutTimeZone
            | TimestampWithLocalTimeZone
    )
}

fn is_boolean(root: LogicalTypeRoot) -> bool {
    matches!(root, LogicalTypeRoot::Boolean | LogicalTypeRoot::Null)
}

fn validate_nested_field(field_name: &str, ty: &LogicalType) -> Result<(), JavaError> {
    let root = ty.type_root();
    if !is_number(root) && !is_string(root) && !is_boolean(root) {
        return Err(illegal_argument(format!(
            "Only simple types are supported in the second level nesting of fields '{field_name}' but was: {}",
            ty.summary_string()
        )));
    }
    Ok(())
}

fn convert_type(field_name: &str, ty: &LogicalType) -> Result<ColumnType, JavaError> {
    let root = ty.type_root();
    if is_string(root) {
        Ok(ColumnType::String)
    } else if is_number(root) {
        Ok(ColumnType::Number)
    } else if is_boolean(root) {
        Ok(ColumnType::Boolean)
    } else if root == LogicalTypeRoot::Array {
        validate_nested_field(field_name, ty.element_type().expect("array"))?;
        Ok(ColumnType::Array)
    } else if root == LogicalTypeRoot::Row {
        for field in ty.fields().expect("row") {
            validate_nested_field(field_name, &field.data_type)?;
        }
        Ok(ColumnType::Array)
    } else {
        Err(illegal_argument(format!(
            "Unsupported type '{}' for field '{field_name}'.",
            ty.summary_string()
        )))
    }
}

/// `CsvRowSchemaConverter.convert(RowType)`.
pub fn convert_row_type(row_type: &LogicalType) -> Result<CsvSchema, JavaError> {
    let mut builder = CsvSchemaBuilder::new();
    for (i, field) in row_type.fields().expect("a row type").iter().enumerate() {
        let column_type = convert_type(&field.name, &field.data_type)?;
        builder = builder.add_column(Column::new(i, &field.name, column_type, ""));
    }
    Ok(builder.build())
}

/// A converter from a parsed node to a field value; `None` is a SQL `NULL`.
pub type NodeConverter =
    std::sync::Arc<dyn Fn(&Node) -> Result<Option<Value>, JavaError> + Send + Sync>;

fn as_text(node: &Node) -> String {
    match node {
        Node::Text(t) => t.clone(),
        Node::Null => "null".to_owned(),
        _ => String::new(),
    }
}

fn is_null(node: &Node) -> bool {
    matches!(node, Node::Null)
}

/// `CsvToRowDataConverters`.
#[derive(Clone, Copy, Debug)]
pub struct CsvToRowDataConverters {
    ignore_parse_errors: bool,
}

impl CsvToRowDataConverters {
    /// `new CsvToRowDataConverters(ignoreParseErrors)`.
    pub fn new(ignore_parse_errors: bool) -> Self {
        Self {
            ignore_parse_errors,
        }
    }

    /// `createRowConverter(rowType, isTopLevel)`.
    pub fn create_row_converter(
        &self,
        row_type: &LogicalType,
        is_top_level: bool,
    ) -> Result<NodeConverter, JavaError> {
        let fields: Vec<RowField> = row_type.fields().expect("a row type").to_vec();
        let mut converters = Vec::with_capacity(fields.len());
        for field in &fields {
            converters.push(self.create_nullable_converter(&field.data_type)?);
        }
        let names: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
        let arity = names.len();
        let ignore = self.ignore_parse_errors;
        Ok(std::sync::Arc::new(move |node: &Node| {
            let node_size = node.size();
            if node_size != 0 {
                validate_arity(arity, node_size, ignore)?;
            } else {
                return Ok(None);
            }
            let mut row = GenericRowData::new(arity);
            for i in 0..arity {
                let field = if is_top_level {
                    node.get_field(&names[i])
                } else {
                    node.get_index(i)
                };
                let converted = match field {
                    None => None,
                    Some(field) => converters[i](field).map_err(|t| {
                        JavaError::with_cause(
                            "java.lang.RuntimeException",
                            format!("Fail to deserialize at field: {}.", names[i]),
                            t,
                        )
                    })?,
                };
                row.set_field(i, converted);
            }
            Ok(Some(Value::Row(row)))
        }))
    }

    fn create_nullable_converter(&self, ty: &LogicalType) -> Result<NodeConverter, JavaError> {
        let converter = self.create_converter(ty)?;
        let ignore = self.ignore_parse_errors;
        Ok(std::sync::Arc::new(move |node: &Node| {
            if is_null(node) {
                return Ok(None);
            }
            match converter(node) {
                Ok(v) => Ok(v),
                Err(t) => {
                    if !ignore {
                        Err(t)
                    } else {
                        Ok(None)
                    }
                }
            }
        }))
    }

    fn create_converter(&self, ty: &LogicalType) -> Result<NodeConverter, JavaError> {
        use LogicalTypeRoot::*;
        let c: NodeConverter = match ty.type_root() {
            Null => std::sync::Arc::new(|_| Ok(None)),
            Boolean => std::sync::Arc::new(|n| {
                Ok(Some(Value::Boolean(java_text::parse_boolean(java_trim(
                    &as_text(n),
                )))))
            }),
            Tinyint => std::sync::Arc::new(|n| {
                Ok(Some(Value::TinyInt(java_text::parse_byte(java_trim(
                    &as_text(n),
                ))?)))
            }),
            Smallint => std::sync::Arc::new(|n| {
                Ok(Some(Value::SmallInt(java_text::parse_short(java_trim(
                    &as_text(n),
                ))?)))
            }),
            Integer | IntervalYearMonth => std::sync::Arc::new(|n| {
                Ok(Some(Value::Int(java_text::parse_int(java_trim(
                    &as_text(n),
                ))?)))
            }),
            Bigint | IntervalDayTime => std::sync::Arc::new(|n| {
                Ok(Some(Value::BigInt(java_text::parse_long(java_trim(
                    &as_text(n),
                ))?)))
            }),
            Date => std::sync::Arc::new(|n| {
                let day = java_text::sql_date_epoch_day(&as_text(n))?;
                Ok(Some(Value::Date(day as i32)))
            }),
            TimeWithoutTimeZone => {
                let precision = ty.precision().unwrap_or(0);
                // TODO(FLINK-17525) in Flink: milliseconds and nanoseconds.
                if precision > 3 {
                    return Err(illegal_argument(format!(
                        "Csv does not support TIME type with precision: {precision}, it only supports precision 0 ~ 3."
                    )));
                }
                std::sync::Arc::new(move |n| {
                    let nano_of_day = java_text::parse_local_time(&as_text(n))?;
                    let mut mills = (nano_of_day / 1_000_000) as i32;
                    match precision {
                        2 => mills = mills / 10 * 10,
                        1 => mills = mills / 100 * 100,
                        0 => mills = mills / 1000 * 1000,
                        _ => {}
                    }
                    Ok(Some(Value::Time(mills)))
                })
            }
            TimestampWithoutTimeZone => std::sync::Arc::new(|n| convert_timestamp(n, false)),
            TimestampWithLocalTimeZone => std::sync::Arc::new(|n| convert_timestamp(n, true)),
            Float => std::sync::Arc::new(|n| {
                Ok(Some(Value::Float(java_text::parse_float(java_trim(
                    &as_text(n),
                ))?)))
            }),
            Double => std::sync::Arc::new(|n| {
                Ok(Some(Value::Double(java_text::parse_double(java_trim(
                    &as_text(n),
                ))?)))
            }),
            Char | Varchar => std::sync::Arc::new(|n| {
                Ok(Some(Value::String(StringData::from_string(as_text(n)))))
            }),
            Binary | Varbinary => std::sync::Arc::new(|n| {
                java_text::decode_base64_text(&as_text(n))
                    .map(|b| Some(Value::Binary(b)))
                    .map_err(|e| {
                        JavaError::with_cause(
                            "org.apache.flink.formats.csv.CsvToRowDataConverters$CsvParseException",
                            "Unable to deserialize byte array.",
                            e,
                        )
                    })
            }),
            Decimal => {
                let precision = ty.precision().expect("decimal");
                let scale = ty.scale().expect("decimal");
                std::sync::Arc::new(move |n| {
                    let big = BigDecimal::parse(&as_text(n)).map_err(|e| {
                        let cause = e.cause_message.map(|m| {
                            Box::new(JavaError::new(
                                "java.lang.ArrayIndexOutOfBoundsException",
                                m,
                            ))
                        });
                        JavaError {
                            class: "java.lang.NumberFormatException".to_owned(),
                            message: e.message,
                            cause,
                        }
                    })?;
                    let d = DecimalData::from_big_decimal(&big, precision, scale)
                        .map_err(|e| JavaError::new("java.lang.ArithmeticException", e.0))?;
                    Ok(d.map(Value::Decimal))
                })
            }
            Array => {
                let element = self.create_nullable_converter(ty.element_type().expect("array"))?;
                std::sync::Arc::new(move |n| {
                    let size = n.size();
                    let mut items = Vec::with_capacity(size);
                    for i in 0..size {
                        let inner = n.get_index(i).expect("index in range");
                        items.push(element(inner)?);
                    }
                    Ok(Some(Value::Array(GenericArrayData::new(items))))
                })
            }
            Row => self.create_row_converter(ty, false)?,
            Map => {
                return Err(JavaError::new(
                    "java.lang.UnsupportedOperationException",
                    format!("Unsupported type: {}", ty.summary_string()),
                ));
            }
        };
        Ok(c)
    }
}

fn convert_timestamp(node: &Node, local_zone: bool) -> Result<Option<Value>, JavaError> {
    let text = as_text(node);
    let (epoch_day, nano_of_day) = java_text::parse_sql_timestamp(java_trim(&text), local_zone)?;
    let millisecond = epoch_day
        .wrapping_mul(86_400_000)
        .wrapping_add(nano_of_day / 1_000_000);
    let nano_of_millisecond = (nano_of_day % 1_000_000) as i32;
    Ok(TimestampData::from_epoch_millis(millisecond, nano_of_millisecond).map(Value::Timestamp))
}

fn validate_arity(
    expected: usize,
    actual: usize,
    ignore_parse_errors: bool,
) -> Result<(), JavaError> {
    if expected > actual && !ignore_parse_errors {
        return Err(JavaError::new(
            "java.lang.RuntimeException",
            format!("Row length mismatch. {expected} fields expected but was {actual}."),
        ));
    }
    Ok(())
}
