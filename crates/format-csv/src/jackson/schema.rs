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
// Modified for Koral from jackson-dataformat-csv CsvSchema.java (2.22.2).

//! Jackson's `CsvSchema`: the columns and the dialect of a CSV document.

use std::collections::HashMap;

/// `CsvSchema.ColumnType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    /// `STRING`.
    String,
    /// `STRING_OR_LITERAL`.
    StringOrLiteral,
    /// `NUMBER`.
    Number,
    /// `NUMBER_OR_STRING`.
    NumberOrString,
    /// `BOOLEAN`.
    Boolean,
    /// `ARRAY`.
    Array,
}

/// `CsvSchema.Column`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    index: usize,
    name: String,
    column_type: ColumnType,
    array_element_separator: String,
}

impl Column {
    /// `new Column(index, name, type, arrayElementSeparator)`: an empty separator means none.
    pub fn new(
        index: usize,
        name: &str,
        column_type: ColumnType,
        array_element_separator: &str,
    ) -> Self {
        Self {
            index,
            name: name.to_owned(),
            column_type,
            array_element_separator: array_element_separator.to_owned(),
        }
    }

    /// `new Column(index, name)`: a string column.
    pub fn string(index: usize, name: &str) -> Self {
        Self::new(index, name, ColumnType::String, "")
    }

    /// `getIndex`.
    pub fn index(&self) -> usize {
        self.index
    }

    /// `getName`.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// `getType`.
    pub fn column_type(&self) -> ColumnType {
        self.column_type
    }

    /// `getArrayElementSeparator`.
    pub fn array_element_separator(&self) -> &str {
        &self.array_element_separator
    }

    /// `isArray`.
    pub fn is_array(&self) -> bool {
        self.column_type == ColumnType::Array
    }
}

const FEATURE_USE_HEADER: u32 = 0x0001;
const FEATURE_SKIP_FIRST_DATA_ROW: u32 = 0x0002;
const FEATURE_ALLOW_COMMENTS: u32 = 0x0004;
const FEATURE_REORDER_COLUMNS: u32 = 0x0008;
const FEATURE_STRICT_HEADERS: u32 = 0x0010;

/// Jackson's default column separator.
pub const DEFAULT_COLUMN_SEPARATOR: u16 = b',' as u16;
/// Jackson's default array element separator.
pub const DEFAULT_ARRAY_ELEMENT_SEPARATOR: &str = ";";
/// Jackson's default quote character.
pub const DEFAULT_QUOTE_CHAR: i32 = b'"' as i32;

/// `CsvSchema`: immutable; changed through `rebuild` and the `with_*` methods.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CsvSchema {
    columns: Vec<Column>,
    by_name: HashMap<String, usize>,
    features: u32,
    column_separator: u16,
    array_element_separator: String,
    /// A quote character, or -1 for none.
    quote_char: i32,
    /// An escape character, or -1 for none.
    escape_char: i32,
    line_separator: Vec<u16>,
    null_value: Option<Vec<u16>>,
    any_property_name: Option<String>,
}

impl CsvSchema {
    /// `CsvSchema.emptySchema()`.
    pub fn empty() -> Self {
        CsvSchemaBuilder::new().build()
    }

    /// `rebuild`.
    pub fn rebuild(&self) -> CsvSchemaBuilder {
        CsvSchemaBuilder {
            columns: self.columns.clone(),
            features: self.features,
            column_separator: self.column_separator,
            array_element_separator: self.array_element_separator.clone(),
            any_property_name: self.any_property_name.clone(),
            quote_char: self.quote_char,
            escape_char: self.escape_char,
            line_separator: self.line_separator.clone(),
            null_value: self.null_value.clone(),
        }
    }

    /// `withLineSeparator`.
    pub fn with_line_separator(&self, separator: &str) -> Self {
        let mut schema = self.clone();
        schema.line_separator = separator.encode_utf16().collect();
        schema
    }

    /// `withoutQuoteChar`.
    pub fn without_quote_char(&self) -> Self {
        let mut schema = self.clone();
        schema.quote_char = -1;
        schema
    }

    /// `withColumnReordering`.
    pub fn with_column_reordering(&self, state: bool) -> Self {
        let mut schema = self.clone();
        schema.set_feature(FEATURE_REORDER_COLUMNS, state);
        schema
    }

    /// `withStrictHeaders`.
    pub fn with_strict_headers(&self, state: bool) -> Self {
        let mut schema = self.clone();
        schema.set_feature(FEATURE_STRICT_HEADERS, state);
        schema
    }

    fn set_feature(&mut self, feature: u32, state: bool) {
        if state {
            self.features |= feature;
        } else {
            self.features &= !feature;
        }
    }

    /// `withHeader`.
    pub fn with_header(&self) -> Self {
        let mut schema = self.clone();
        schema.features |= FEATURE_USE_HEADER;
        schema
    }

    /// `usesHeader`.
    pub fn uses_header(&self) -> bool {
        self.features & FEATURE_USE_HEADER != 0
    }

    /// `reordersColumns`.
    pub fn reorders_columns(&self) -> bool {
        self.features & FEATURE_REORDER_COLUMNS != 0
    }

    /// `skipsFirstDataRow`.
    pub fn skips_first_data_row(&self) -> bool {
        self.features & FEATURE_SKIP_FIRST_DATA_ROW != 0
    }

    /// `allowsComments`.
    pub fn allows_comments(&self) -> bool {
        self.features & FEATURE_ALLOW_COMMENTS != 0
    }

    /// `strictHeaders`.
    pub fn strict_headers(&self) -> bool {
        self.features & FEATURE_STRICT_HEADERS != 0
    }

    /// `getColumnSeparator`.
    pub fn column_separator(&self) -> u16 {
        self.column_separator
    }

    /// `getArrayElementSeparator`.
    pub fn array_element_separator(&self) -> &str {
        &self.array_element_separator
    }

    /// `getQuoteChar`: -1 for none.
    pub fn quote_char(&self) -> i32 {
        self.quote_char
    }

    /// `getEscapeChar`: -1 for none.
    pub fn escape_char(&self) -> i32 {
        self.escape_char
    }

    /// `getLineSeparator`.
    pub fn line_separator(&self) -> &[u16] {
        &self.line_separator
    }

    /// `getNullValue`.
    pub fn null_value(&self) -> Option<&[u16]> {
        self.null_value.as_deref()
    }

    /// `getNullValueString`.
    pub fn null_value_string(&self) -> Option<String> {
        self.null_value
            .as_ref()
            .map(|units| String::from_utf16_lossy(units))
    }

    /// `getAnyPropertyName`.
    pub fn any_property_name(&self) -> Option<&str> {
        self.any_property_name.as_deref()
    }

    /// `usesQuoteChar`.
    pub fn uses_quote_char(&self) -> bool {
        self.quote_char >= 0
    }

    /// `usesEscapeChar`.
    pub fn uses_escape_char(&self) -> bool {
        self.escape_char >= 0
    }

    /// `hasArrayElementSeparator`.
    pub fn has_array_element_separator(&self) -> bool {
        !self.array_element_separator.is_empty()
    }

    /// `size`.
    pub fn size(&self) -> usize {
        self.columns.len()
    }

    /// `column(int)`.
    pub fn column(&self, index: usize) -> &Column {
        &self.columns[index]
    }

    /// `column(String)`.
    pub fn column_by_name(&self, name: &str) -> Option<&Column> {
        self.by_name.get(name).map(|&index| &self.columns[index])
    }

    /// `columnIndex`: -1 for an unknown name.
    pub fn column_index(&self, name: &str) -> i32 {
        self.column_by_name(name)
            .map_or(-1, |column| column.index() as i32)
    }

    /// `columnName`.
    pub fn column_name(&self, index: usize) -> &str {
        self.columns[index].name()
    }

    /// `getColumnNames`.
    pub fn column_names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name().to_owned()).collect()
    }

    /// The columns in order.
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }
}

/// `CsvSchema.Builder`.
#[derive(Clone, Debug)]
pub struct CsvSchemaBuilder {
    columns: Vec<Column>,
    features: u32,
    column_separator: u16,
    array_element_separator: String,
    any_property_name: Option<String>,
    quote_char: i32,
    escape_char: i32,
    line_separator: Vec<u16>,
    null_value: Option<Vec<u16>>,
}

impl Default for CsvSchemaBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl CsvSchemaBuilder {
    /// `new Builder()`.
    pub fn new() -> Self {
        Self {
            columns: Vec::new(),
            features: 0,
            column_separator: DEFAULT_COLUMN_SEPARATOR,
            array_element_separator: DEFAULT_ARRAY_ELEMENT_SEPARATOR.to_owned(),
            any_property_name: None,
            quote_char: DEFAULT_QUOTE_CHAR,
            escape_char: -1,
            line_separator: vec![u16::from(b'\n')],
            null_value: None,
        }
    }

    /// `addColumn(Column)`.
    pub fn add_column(mut self, column: Column) -> Self {
        self.columns.push(column);
        self
    }

    /// `addColumn(String)`: a string column at the next index.
    pub fn add_column_named(self, name: &str) -> Self {
        let index = self.columns.len();
        self.add_column(Column::string(index, name))
    }

    /// `addColumn(String, ColumnType)`.
    pub fn add_column_typed(self, name: &str, column_type: ColumnType) -> Self {
        let index = self.columns.len();
        self.add_column(Column::new(index, name, column_type, ""))
    }

    /// `clearColumns`.
    pub fn clear_columns(mut self) -> Self {
        self.columns.clear();
        self
    }

    /// `size`.
    pub fn size(&self) -> usize {
        self.columns.len()
    }

    /// `dropLastColumnIfEmpty`.
    pub fn drop_last_column_if_empty(mut self) -> Self {
        if self.columns.last().is_some_and(|c| c.name().is_empty()) {
            self.columns.pop();
        }
        self
    }

    /// `setAllowComments`.
    pub fn set_allow_comments(mut self, state: bool) -> Self {
        self.set_feature(FEATURE_ALLOW_COMMENTS, state);
        self
    }

    /// `setSkipFirstDataRow`.
    pub fn set_skip_first_data_row(mut self, state: bool) -> Self {
        self.set_feature(FEATURE_SKIP_FIRST_DATA_ROW, state);
        self
    }

    /// `setUseHeader`.
    pub fn set_use_header(mut self, state: bool) -> Self {
        self.set_feature(FEATURE_USE_HEADER, state);
        self
    }

    fn set_feature(&mut self, feature: u32, state: bool) {
        if state {
            self.features |= feature;
        } else {
            self.features &= !feature;
        }
    }

    /// `setColumnSeparator`.
    pub fn set_column_separator(mut self, separator: u16) -> Self {
        self.column_separator = separator;
        self
    }

    /// `setArrayElementSeparator`: an empty separator means none.
    pub fn set_array_element_separator(mut self, separator: &str) -> Self {
        self.array_element_separator = separator.to_owned();
        self
    }

    /// `setQuoteChar`.
    pub fn set_quote_char(mut self, quote: u16) -> Self {
        self.quote_char = i32::from(quote);
        self
    }

    /// `disableQuoteChar`.
    pub fn disable_quote_char(mut self) -> Self {
        self.quote_char = -1;
        self
    }

    /// `setEscapeChar`.
    pub fn set_escape_char(mut self, escape: u16) -> Self {
        self.escape_char = i32::from(escape);
        self
    }

    /// `setLineSeparator(String)`.
    pub fn set_line_separator(mut self, separator: &str) -> Self {
        self.line_separator = separator.encode_utf16().collect();
        self
    }

    /// `setAnyPropertyName`.
    pub fn set_any_property_name(mut self, name: Option<&str>) -> Self {
        self.any_property_name = name.map(str::to_owned);
        self
    }

    /// `setNullValue(String)`.
    pub fn set_null_value(mut self, value: Option<&str>) -> Self {
        self.null_value = value.map(|v| v.encode_utf16().collect());
        self
    }

    /// `build`.
    pub fn build(self) -> CsvSchema {
        let mut by_name = HashMap::new();
        let mut columns = Vec::with_capacity(self.columns.len());
        for (index, column) in self.columns.into_iter().enumerate() {
            // `_link` re-indexes every column by its position.
            let column = Column { index, ..column };
            columns.push(column);
        }
        for (index, column) in columns.iter().enumerate() {
            // The last column of a name wins, as in a `LinkedHashMap` filled in order.
            by_name.insert(column.name().to_owned(), index);
        }
        CsvSchema {
            columns,
            by_name,
            features: self.features,
            column_separator: self.column_separator,
            array_element_separator: self.array_element_separator,
            quote_char: self.quote_char,
            escape_char: self.escape_char,
            line_separator: self.line_separator,
            null_value: self.null_value,
            any_property_name: self.any_property_name,
        }
    }
}
