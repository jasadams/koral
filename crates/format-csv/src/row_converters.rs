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
// Modified for Koral from flink-csv RowDataToCsvConverters.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! `RowDataToCsvConverters`: a row as the tree Jackson's CSV generator writes.

use crate::jackson::generator::WriteNode;
use crate::java_format::{iso_local_date, iso_local_time, sql_timestamp};
use crate::java_text::JavaError;
use koral_table_factory::data::{GenericArrayData, GenericRowData, Value};
use koral_table_factory::logical_type::{LogicalType, LogicalTypeRoot};
use std::sync::Arc;

/// Converts one row to the fields of the root object.
pub type RowToCsvConverter =
    Arc<dyn Fn(&GenericRowData, bool) -> Result<Vec<(String, WriteNode)>, JavaError> + Send + Sync>;

type Getter = Arc<dyn Fn(&Option<Value>) -> Result<WriteNode, JavaError> + Send + Sync>;

fn class_cast(value: &Value, expected: &str) -> JavaError {
    let actual = match value {
        Value::Boolean(_) => "java.lang.Boolean",
        Value::TinyInt(_) => "java.lang.Byte",
        Value::SmallInt(_) => "java.lang.Short",
        Value::Int(_) | Value::Date(_) | Value::Time(_) => "java.lang.Integer",
        Value::BigInt(_) => "java.lang.Long",
        Value::Float(_) => "java.lang.Float",
        Value::Double(_) => "java.lang.Double",
        Value::String(_) => "org.apache.flink.table.data.binary.BinaryStringData",
        Value::Binary(_) => "[B",
        Value::Decimal(_) => "org.apache.flink.table.data.DecimalData",
        Value::Timestamp(_) => "org.apache.flink.table.data.TimestampData",
        Value::Array(_) => "org.apache.flink.table.data.GenericArrayData",
        Value::Row(_) => "org.apache.flink.table.data.GenericRowData",
    };
    JavaError::new(
        "java.lang.ClassCastException",
        format!("class {actual} cannot be cast to class {expected}"),
    )
}

/// `isNullAt(pos)` of a row with fewer fields than its type: an `ArrayIndexOutOfBoundsException`.
fn field_at(fields: &[Option<Value>], pos: usize) -> Result<&Option<Value>, JavaError> {
    fields.get(pos).ok_or_else(|| {
        JavaError::new(
            "java.lang.ArrayIndexOutOfBoundsException",
            format!("Index {pos} out of bounds for length {}", fields.len()),
        )
    })
}

fn unsupported(ty: &LogicalType) -> JavaError {
    JavaError::new(
        "java.lang.UnsupportedOperationException",
        format!("Unsupported type: {}", ty.summary_string()),
    )
}

fn scalar_getter(ty: &LogicalType, plain_decimal: bool) -> Result<Getter, JavaError> {
    use LogicalTypeRoot::*;
    let getter: Getter = match ty.type_root() {
        Null => Arc::new(|_| Ok(WriteNode::Null)),
        Boolean => Arc::new(|v| match v {
            Some(Value::Boolean(b)) => Ok(WriteNode::Bool(*b)),
            Some(other) => Err(class_cast(other, "java.lang.Boolean")),
            None => Ok(WriteNode::Null),
        }),
        Tinyint => Arc::new(|v| match v {
            Some(Value::TinyInt(i)) => Ok(WriteNode::Int(i32::from(*i))),
            Some(other) => Err(class_cast(other, "java.lang.Byte")),
            None => Ok(WriteNode::Null),
        }),
        Smallint => Arc::new(|v| match v {
            Some(Value::SmallInt(i)) => Ok(WriteNode::Int(i32::from(*i))),
            Some(other) => Err(class_cast(other, "java.lang.Short")),
            None => Ok(WriteNode::Null),
        }),
        Integer | IntervalYearMonth => Arc::new(|v| match v {
            Some(Value::Int(i) | Value::Date(i) | Value::Time(i)) => Ok(WriteNode::Int(*i)),
            Some(other) => Err(class_cast(other, "java.lang.Integer")),
            None => Ok(WriteNode::Null),
        }),
        Bigint | IntervalDayTime => Arc::new(|v| match v {
            Some(Value::BigInt(i)) => Ok(WriteNode::Long(*i)),
            Some(other) => Err(class_cast(other, "java.lang.Long")),
            None => Ok(WriteNode::Null),
        }),
        Float => Arc::new(|v| match v {
            Some(Value::Float(f)) => Ok(WriteNode::Float(*f)),
            Some(other) => Err(class_cast(other, "java.lang.Float")),
            None => Ok(WriteNode::Null),
        }),
        Double => Arc::new(|v| match v {
            Some(Value::Double(d)) => Ok(WriteNode::Double(*d)),
            Some(other) => Err(class_cast(other, "java.lang.Double")),
            None => Ok(WriteNode::Null),
        }),
        Char | Varchar => Arc::new(|v| match v {
            Some(Value::String(s)) => Ok(WriteNode::Text(s.as_str().to_owned())),
            Some(other) => Err(class_cast(other, "org.apache.flink.table.data.StringData")),
            None => Ok(WriteNode::Null),
        }),
        Binary | Varbinary => Arc::new(|v| match v {
            Some(Value::Binary(b)) => Ok(WriteNode::Binary(b.clone())),
            Some(other) => Err(class_cast(other, "[B")),
            None => Ok(WriteNode::Null),
        }),
        Date => Arc::new(|v| match v {
            Some(Value::Int(d) | Value::Date(d) | Value::Time(d)) => {
                iso_local_date(i64::from(*d)).map(WriteNode::Text)
            }
            Some(other) => Err(class_cast(other, "java.lang.Integer")),
            None => Ok(WriteNode::Null),
        }),
        TimeWithoutTimeZone => Arc::new(|v| match v {
            Some(Value::Int(t) | Value::Date(t) | Value::Time(t)) => {
                iso_local_time(i64::from(*t) * 1_000_000).map(WriteNode::Text)
            }
            Some(other) => Err(class_cast(other, "java.lang.Integer")),
            None => Ok(WriteNode::Null),
        }),
        TimestampWithoutTimeZone | TimestampWithLocalTimeZone => {
            let zone = ty.type_root() == TimestampWithLocalTimeZone;
            Arc::new(move |v| match v {
                Some(Value::Timestamp(t)) => {
                    sql_timestamp(t.millisecond(), t.nano_of_millisecond(), zone)
                        .map(WriteNode::Text)
                }
                Some(other) => Err(class_cast(
                    other,
                    "org.apache.flink.table.data.TimestampData",
                )),
                None => Ok(WriteNode::Null),
            })
        }
        Decimal => Arc::new(move |v| match v {
            Some(Value::Decimal(d)) => {
                let big = d.to_big_decimal();
                Ok(WriteNode::Decimal(if plain_decimal {
                    big
                } else {
                    big.strip_trailing_zeros()
                        .expect("the scale of a DecimalData is 0 to 255")
                }))
            }
            Some(other) => Err(class_cast(other, "org.apache.flink.table.data.DecimalData")),
            None => Ok(WriteNode::Null),
        }),
        _ => return Err(unsupported(ty)),
    };
    Ok(getter)
}

/// The converter of an array element: a scalar, never an array, row or map.
fn element_getter(ty: &LogicalType, plain_decimal: bool) -> Result<Getter, JavaError> {
    use LogicalTypeRoot::*;
    match ty.type_root() {
        Array | Row | Map => Err(unsupported(ty)),
        _ => scalar_getter(ty, plain_decimal),
    }
}

fn row_field_getter(ty: &LogicalType, plain_decimal: bool) -> Result<Getter, JavaError> {
    use LogicalTypeRoot::*;
    match ty.type_root() {
        Array => {
            let element = element_getter(ty.element_type().expect("array"), plain_decimal)?;
            Ok(Arc::new(move |v| match v {
                Some(Value::Array(a)) => array_node(a, &element),
                Some(other) => Err(class_cast(other, "org.apache.flink.table.data.ArrayData")),
                None => Ok(WriteNode::Null),
            }))
        }
        Row => {
            let fields = row_field_getters(ty, plain_decimal)?;
            let arity = fields.len();
            Ok(Arc::new(move |v| match v {
                Some(Value::Row(r)) => {
                    let mut items = Vec::with_capacity(arity);
                    for (i, getter) in fields.iter().enumerate() {
                        items.push(getter(field_at(r.fields(), i)?)?);
                    }
                    Ok(WriteNode::Array(items))
                }
                Some(other) => Err(class_cast(other, "org.apache.flink.table.data.RowData")),
                None => Ok(WriteNode::Null),
            }))
        }
        _ => scalar_getter(ty, plain_decimal),
    }
}

fn array_node(array: &GenericArrayData, element: &Getter) -> Result<WriteNode, JavaError> {
    let mut items = Vec::with_capacity(array.size());
    for item in array.elements() {
        items.push(element(item)?);
    }
    Ok(WriteNode::Array(items))
}

fn row_field_getters(
    row_type: &LogicalType,
    plain_decimal: bool,
) -> Result<Vec<Getter>, JavaError> {
    row_type
        .fields()
        .expect("a row type")
        .iter()
        .map(|f| row_field_getter(&f.data_type, plain_decimal))
        .collect()
}

/// `RowDataToCsvConverters.createRowConverter(rowType)`; `plain_decimal` is the generator's
/// `WRITE_BIGDECIMAL_AS_PLAIN` setting.
pub fn create_row_converter(row_type: &LogicalType) -> Result<RowToCsvConverter, JavaError> {
    create_row_converter_with(row_type)
}

fn create_row_converter_with(row_type: &LogicalType) -> Result<RowToCsvConverter, JavaError> {
    // The two decimal behaviours are built once and chosen per call.
    let plain = row_field_getters(row_type, true)?;
    let scientific = row_field_getters(row_type, false)?;
    let names: Vec<String> = row_type
        .fields()
        .expect("a row type")
        .iter()
        .map(|f| f.name.clone())
        .collect();
    Ok(Arc::new(
        move |row: &GenericRowData, plain_decimal: bool| {
            let getters = if plain_decimal { &plain } else { &scientific };
            let mut fields: Vec<(String, WriteNode)> = Vec::with_capacity(names.len());
            for (i, name) in names.iter().enumerate() {
                let node = field_at(row.fields(), i)
                    .and_then(|v| getters[i](v))
                    .map_err(|t| {
                        JavaError::with_cause(
                            "java.lang.RuntimeException",
                            format!("Fail to serialize at field: {name}."),
                            t,
                        )
                    })?;
                WriteNode::set(&mut fields, name, node);
            }
            Ok(fields)
        },
    ))
}
