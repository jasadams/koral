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
// Modified for Koral from flink-csv CsvRowDataDeserializationSchema.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! `CsvRowDataDeserializationSchema`: one CSV record as a row.

use crate::converters::{CsvToRowDataConverters, NodeConverter, convert_row_type};
use crate::jackson::bootstrap::open_bytes;
use crate::jackson::error::CsvError;
use crate::jackson::parser::{CsvParserFeatures, read_first_value};
use crate::jackson::schema::CsvSchema;
use crate::java_text::JavaError;
use koral_connector_files::decode_utf8_like_java;
use koral_table_factory::data::{GenericRowData, Value};
use koral_table_factory::logical_type::LogicalType;
use std::collections::BTreeSet;

/// The `CsvParser.Feature`s the builder can set explicitly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Feature {
    TrimSpaces,
    IgnoreTrailingUnmappable,
    AllowTrailingComma,
    FailOnMissingColumns,
    EmptyStringAsNull,
}

/// `CsvRowDataDeserializationSchema`.
#[derive(Clone)]
pub struct CsvRowDataDeserializationSchema {
    result_type: LogicalType,
    converter: NodeConverter,
    csv_schema: CsvSchema,
    ignore_parse_errors: bool,
    features: CsvParserFeatures,
    enabled: BTreeSet<Feature>,
    disabled: BTreeSet<Feature>,
}

/// `CsvRowDataDeserializationSchema.Builder`.
pub struct CsvRowDataDeserializationSchemaBuilder {
    row_result_type: LogicalType,
    csv_schema: CsvSchema,
    ignore_parse_errors: bool,
    features: CsvParserFeatures,
    enabled: BTreeSet<Feature>,
    disabled: BTreeSet<Feature>,
}

impl CsvRowDataDeserializationSchemaBuilder {
    /// `new Builder(rowReadType, rowResultType, ..)`: the CSV schema comes from the read type;
    /// the converters from the result type.
    pub fn with_result_type(
        row_read_type: &LogicalType,
        row_result_type: &LogicalType,
    ) -> Result<Self, JavaError> {
        Ok(Self {
            row_result_type: row_result_type.clone(),
            csv_schema: convert_row_type(row_read_type)?,
            ignore_parse_errors: false,
            features: CsvParserFeatures::default(),
            enabled: BTreeSet::new(),
            disabled: BTreeSet::new(),
        })
    }

    /// `new Builder(rowType, ..)`.
    pub fn new(row_type: &LogicalType) -> Result<Self, JavaError> {
        Self::with_result_type(row_type, row_type)
    }

    /// `setFieldDelimiter`.
    pub fn set_field_delimiter(mut self, delimiter: u16) -> Self {
        self.csv_schema = self
            .csv_schema
            .rebuild()
            .set_column_separator(delimiter)
            .build();
        self
    }

    /// `setAllowComments`.
    pub fn set_allow_comments(mut self, allow: bool) -> Self {
        self.csv_schema = self.csv_schema.rebuild().set_allow_comments(allow).build();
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

    /// `setIgnoreParseErrors`.
    pub fn set_ignore_parse_errors(mut self, ignore: bool) -> Self {
        self.ignore_parse_errors = ignore;
        self
    }

    /// `setTrimSpaces`.
    pub fn set_trim_spaces(mut self, trim: bool) -> Self {
        self.features.trim_spaces = trim;
        self.set_feature(Feature::TrimSpaces, trim);
        self
    }

    /// `setIgnoreTrailingUnmappable`.
    pub fn set_ignore_trailing_unmappable(mut self, ignore: bool) -> Self {
        self.features.ignore_trailing_unmappable = ignore;
        self.set_feature(Feature::IgnoreTrailingUnmappable, ignore);
        self
    }

    /// `setAllowTrailingComma`.
    pub fn set_allow_trailing_comma(mut self, allow: bool) -> Self {
        self.features.allow_trailing_comma = allow;
        self.set_feature(Feature::AllowTrailingComma, allow);
        self
    }

    /// `setFailOnMissingColumns`.
    pub fn set_fail_on_missing_columns(mut self, fail: bool) -> Self {
        self.features.fail_on_missing_columns = fail;
        self.set_feature(Feature::FailOnMissingColumns, fail);
        self
    }

    /// `setEmptyStringAsNull`.
    pub fn set_empty_string_as_null(mut self, empty_as_null: bool) -> Self {
        self.features.empty_string_as_null = empty_as_null;
        self.set_feature(Feature::EmptyStringAsNull, empty_as_null);
        self
    }

    fn set_feature(&mut self, feature: Feature, enabled: bool) {
        if enabled {
            self.enabled.insert(feature);
            self.disabled.remove(&feature);
        } else {
            self.disabled.insert(feature);
            self.enabled.remove(&feature);
        }
    }

    /// `build`.
    pub fn build(self) -> Result<CsvRowDataDeserializationSchema, JavaError> {
        let converter = CsvToRowDataConverters::new(self.ignore_parse_errors)
            .create_row_converter(&self.row_result_type, true)?;
        Ok(CsvRowDataDeserializationSchema {
            result_type: self.row_result_type,
            converter,
            csv_schema: self.csv_schema,
            ignore_parse_errors: self.ignore_parse_errors,
            features: self.features,
            enabled: self.enabled,
            disabled: self.disabled,
        })
    }
}

/// Jackson's `[Source: ...]` description of a `byte[]` source.
fn byte_source_description(message: &[u8]) -> String {
    const MAX: usize = 500;
    let shown = &message[..message.len().min(MAX)];
    // `ContentReference._append`: ISO control characters other than CR and LF are written as
    // `\uXXXX` (upper-case hexadecimal).
    let mut quoted = String::new();
    for c in decode_utf8_like_java(shown).chars() {
        if (c.is_control() && (c as u32) < 0x100) && c != '\r' && c != '\n' {
            quoted.push_str(&format!("\\u{:04X}", c as u32));
        } else {
            quoted.push(c);
        }
    }
    let mut desc = format!("(byte[])\"{quoted}\"");
    if message.len() > MAX {
        desc.push_str(&format!("[truncated {} bytes]", message.len() - MAX));
    }
    desc
}

/// The Java exception a [`CsvError`] is, with Jackson's class names (as shaded in Flink) and
/// location text.
pub(crate) fn csv_error_to_java(e: &CsvError, source: &str) -> JavaError {
    const SHADED: &str = "org.apache.flink.shaded.jackson2.com.fasterxml.jackson";
    let located = |message: &str, loc: &crate::jackson::error::Location| {
        format!(
            "{message}\n at [Source: {source}; line: {}, column: {}]",
            loc.line, loc.column
        )
    };
    match e {
        CsvError::Io(io) => JavaError::new("java.io.CharConversionException", io.to_string()),
        CsvError::Parse { message, location } => JavaError::new(
            &format!("{SHADED}.core.JsonParseException"),
            located(message, location),
        ),
        CsvError::Mapping { message, location } => JavaError::new(
            &format!("{SHADED}.dataformat.csv.CsvReadException"),
            located(message, location),
        ),
    }
}

impl CsvRowDataDeserializationSchema {
    /// `deserialize(byte[])`: `Ok(None)` for a `null` message, a skipped record when parse
    /// errors are ignored, and a record with no fields.
    pub fn deserialize(&self, message: Option<&[u8]>) -> Result<Option<GenericRowData>, JavaError> {
        let Some(message) = message else {
            return Ok(None);
        };
        match self.deserialize_inner(message) {
            Ok(row) => Ok(row),
            Err(t) => {
                if self.ignore_parse_errors {
                    return Ok(None);
                }
                Err(JavaError::with_cause(
                    "java.io.IOException",
                    format!(
                        "Failed to deserialize CSV row '{}'.",
                        decode_utf8_like_java(message)
                    ),
                    t,
                ))
            }
        }
    }

    fn deserialize_inner(&self, message: &[u8]) -> Result<Option<GenericRowData>, JavaError> {
        let source = byte_source_description(message);
        let reader = open_bytes(message.to_vec())
            .map_err(|e| csv_error_to_java(&CsvError::Io(e), &source))?;
        let root = read_first_value(reader, self.csv_schema.clone(), self.features)
            .map_err(|e| csv_error_to_java(&e, &source))?;
        let Some(root) = root else {
            return Err(JavaError::new(
                "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.exc.MismatchedInputException",
                format!(
                    "No content to map due to end-of-input\n at [Source: {source}; line: UNKNOWN, column: UNKNOWN]"
                ),
            ));
        };
        match (self.converter)(&root)? {
            None => Ok(None),
            Some(Value::Row(row)) => Ok(Some(row)),
            Some(_) => unreachable!("the row converter produces rows"),
        }
    }
}

impl PartialEq for CsvRowDataDeserializationSchema {
    /// `equals`: the result type, the parse-error flag, the dialect of the CSV schema and the
    /// parser features.
    fn eq(&self, other: &Self) -> bool {
        let (a, b) = (&self.csv_schema, &other.csv_schema);
        self.result_type == other.result_type
            && self.ignore_parse_errors == other.ignore_parse_errors
            && a.column_separator() == b.column_separator()
            && a.allows_comments() == b.allows_comments()
            && a.array_element_separator() == b.array_element_separator()
            && a.quote_char() == b.quote_char()
            && a.escape_char() == b.escape_char()
            && a.null_value() == b.null_value()
            && self.enabled == other.enabled
            && self.disabled == other.disabled
    }
}

impl std::fmt::Debug for CsvRowDataDeserializationSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CsvRowDataDeserializationSchema")
            .field("result_type", &self.result_type.summary_string())
            .field("ignore_parse_errors", &self.ignore_parse_errors)
            .field("features", &self.features)
            .finish()
    }
}
