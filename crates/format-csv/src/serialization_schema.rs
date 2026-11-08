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
// Modified for Koral from flink-csv CsvRowDataSerializationSchema.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! `CsvRowDataSerializationSchema`: a row as one CSV record, without a line terminator.

use crate::converters::convert_row_type;
use crate::jackson::generator::{CsvGenerator, GeneratorError};
use crate::jackson::schema::CsvSchema;
use crate::java_format::{double_to_string, float_to_string, local_date_time_string};
use crate::java_text::JavaError;
use crate::row_converters::{RowToCsvConverter, create_row_converter};
use koral_table_factory::data::{GenericRowData, Value};
use koral_table_factory::logical_type::LogicalType;

/// `CsvRowDataSerializationSchema`.
#[derive(Clone)]
pub struct CsvRowDataSerializationSchema {
    row_type: LogicalType,
    converter: RowToCsvConverter,
    csv_schema: CsvSchema,
    plain_big_decimal: bool,
}

/// `CsvRowDataSerializationSchema.Builder`.
pub struct CsvRowDataSerializationSchemaBuilder {
    row_type: LogicalType,
    csv_schema: CsvSchema,
    is_scientific_notation: bool,
}

impl CsvRowDataSerializationSchemaBuilder {
    /// `new Builder(rowType)`.
    pub fn new(row_type: &LogicalType) -> Result<Self, JavaError> {
        Ok(Self {
            row_type: row_type.clone(),
            csv_schema: convert_row_type(row_type)?,
            is_scientific_notation: false,
        })
    }

    /// `setFieldDelimiter`.
    pub fn set_field_delimiter(mut self, c: u16) -> Self {
        self.csv_schema = self.csv_schema.rebuild().set_column_separator(c).build();
        self
    }

    /// `setArrayElementDelimiter`.
    pub fn set_array_element_delimiter(mut self, delimiter: &str) -> Self {
        self.csv_schema = self
            .csv_schema
            .rebuild()
            .set_array_element_separator(delimiter)
            .build();
        self
    }

    /// `disableQuoteCharacter`.
    pub fn disable_quote_character(mut self) -> Self {
        self.csv_schema = self.csv_schema.rebuild().disable_quote_char().build();
        self
    }

    /// `setQuoteCharacter`.
    pub fn set_quote_character(mut self, c: u16) -> Self {
        self.csv_schema = self.csv_schema.rebuild().set_quote_char(c).build();
        self
    }

    /// `setEscapeCharacter`.
    pub fn set_escape_character(mut self, c: u16) -> Self {
        self.csv_schema = self.csv_schema.rebuild().set_escape_char(c).build();
        self
    }

    /// `setNullLiteral`.
    pub fn set_null_literal(mut self, null_literal: &str) -> Self {
        self.csv_schema = self
            .csv_schema
            .rebuild()
            .set_null_value(Some(null_literal))
            .build();
        self
    }

    /// `setWriteBigDecimalInScientificNotation`.
    pub fn set_write_big_decimal_in_scientific_notation(mut self, scientific: bool) -> Self {
        self.is_scientific_notation = scientific;
        self
    }

    /// `build`.
    pub fn build(self) -> Result<CsvRowDataSerializationSchema, JavaError> {
        Ok(CsvRowDataSerializationSchema {
            converter: create_row_converter(&self.row_type)?,
            row_type: self.row_type,
            csv_schema: self.csv_schema.with_line_separator(""),
            plain_big_decimal: !self.is_scientific_notation,
        })
    }
}

/// `ObjectMapper.writeValueAsBytes` wraps an `IOException` of the generator.
fn generator_error(e: GeneratorError) -> JavaError {
    match e {
        GeneratorError::Java(j) => j,
        GeneratorError::Io(io) => JavaError::new(
            "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonMappingException",
            format!("Unexpected IOException (of type java.io.IOException): {io}"),
        ),
    }
}

/// `StringUtils.arrayAwareToString` of a field.
fn field_string(value: &Option<Value>) -> Result<String, JavaError> {
    Ok(match value {
        None => "null".to_owned(),
        Some(Value::Boolean(v)) => v.to_string(),
        Some(Value::TinyInt(v)) => v.to_string(),
        Some(Value::SmallInt(v)) => v.to_string(),
        Some(Value::Int(v) | Value::Date(v) | Value::Time(v)) => v.to_string(),
        Some(Value::BigInt(v)) => v.to_string(),
        Some(Value::Float(v)) => float_to_string(*v),
        Some(Value::Double(v)) => double_to_string(*v),
        Some(Value::String(v)) => v.as_str().to_owned(),
        Some(Value::Binary(v)) => format!(
            "[{}]",
            v.iter()
                .map(|b| (*b as i8).to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Some(Value::Decimal(v)) => v.to_big_decimal().to_plain_string(),
        Some(Value::Timestamp(v)) => {
            local_date_time_string(v.millisecond(), v.nano_of_millisecond())?
        }
        Some(Value::Array(_)) => "org.apache.flink.table.data.GenericArrayData@0".to_owned(),
        Some(Value::Row(r)) => row_string(r)?,
    })
}

/// `GenericRowData.toString`.
fn row_string(row: &GenericRowData) -> Result<String, JavaError> {
    let mut out = format!("{}(", row.row_kind().short_string());
    for (i, field) in row.fields().iter().enumerate() {
        if i != 0 {
            out.push(',');
        }
        out.push_str(&field_string(field)?);
    }
    out.push(')');
    Ok(out)
}

impl CsvRowDataSerializationSchema {
    /// `serialize(row)`.
    pub fn serialize(&self, row: &GenericRowData) -> Result<Vec<u8>, JavaError> {
        let outcome = (self.converter)(row, self.plain_big_decimal).and_then(|fields| {
            let mut generator = CsvGenerator::new(
                Vec::<u8>::new(),
                self.csv_schema.clone(),
                self.plain_big_decimal,
            );
            generator.write_row(&fields).map_err(generator_error)?;
            generator.close_target().map_err(generator_error)?;
            Ok(generator.into_inner())
        });
        outcome.map_err(|cause| {
            // `String.format("..'%s'..", row)` runs `row.toString()`, which can itself throw.
            match row_string(row) {
                Ok(text) => JavaError::with_cause(
                    "java.lang.RuntimeException",
                    format!("Could not serialize row '{text}'."),
                    cause,
                ),
                Err(e) => e,
            }
        })
    }

    /// The row type this schema writes.
    pub fn row_type(&self) -> &LogicalType {
        &self.row_type
    }
}

impl PartialEq for CsvRowDataSerializationSchema {
    fn eq(&self, other: &Self) -> bool {
        let (a, b) = (&self.csv_schema, &other.csv_schema);
        self.row_type == other.row_type
            && a.column_separator() == b.column_separator()
            && a.line_separator() == b.line_separator()
            && a.array_element_separator() == b.array_element_separator()
            && a.quote_char() == b.quote_char()
            && a.escape_char() == b.escape_char()
            && a.null_value() == b.null_value()
    }
}

impl std::fmt::Debug for CsvRowDataSerializationSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CsvRowDataSerializationSchema")
            .field("row_type", &self.row_type)
            .finish_non_exhaustive()
    }
}
