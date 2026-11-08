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
// Modified for Koral from jackson-dataformat-csv 2.22.2 CsvParser.java, jackson-databind
// 2.22.2 MappingIterator.java and JsonNodeDeserializer.java.

//! Jackson's `CsvParser` token state machine, the `JsonNode` tree it is read into, and
//! `MappingIterator`'s sequence handling (including its resynchronisation after a failed row).

use super::decoder::{CharSource, CsvDecoder, DecoderFeatures};
use super::error::CsvError;
use super::schema::CsvSchema;
use std::collections::HashSet;

const MAX_COLUMNS: usize = 99999;

/// `CsvParser.Feature`: the ones Flink's CSV mapper can set, with Jackson's defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CsvParserFeatures {
    /// `TRIM_SPACES` (default off).
    pub trim_spaces: bool,
    /// `TRIM_HEADER_SPACES` (default on).
    pub trim_header_spaces: bool,
    /// `WRAP_AS_ARRAY` (default off).
    pub wrap_as_array: bool,
    /// `IGNORE_TRAILING_UNMAPPABLE` (default off).
    pub ignore_trailing_unmappable: bool,
    /// `SKIP_EMPTY_LINES` (default off).
    pub skip_empty_lines: bool,
    /// `ALLOW_TRAILING_COMMA` (default on).
    pub allow_trailing_comma: bool,
    /// `ALLOW_COMMENTS` (default off).
    pub allow_comments: bool,
    /// `FAIL_ON_MISSING_COLUMNS` (default off).
    pub fail_on_missing_columns: bool,
    /// `FAIL_ON_MISSING_HEADER_COLUMNS` (default on).
    pub fail_on_missing_header_columns: bool,
    /// `INSERT_NULLS_FOR_MISSING_COLUMNS` (default off).
    pub insert_nulls_for_missing_columns: bool,
    /// `EMPTY_STRING_AS_NULL` (default off).
    pub empty_string_as_null: bool,
    /// `EMPTY_UNQUOTED_STRING_AS_NULL` (default off).
    pub empty_unquoted_string_as_null: bool,
    /// `ONLY_UNQUOTED_NULL_VALUES_AS_NULL` (default off).
    pub only_unquoted_null_values_as_null: bool,
}

impl Default for CsvParserFeatures {
    fn default() -> Self {
        Self {
            trim_spaces: false,
            trim_header_spaces: true,
            wrap_as_array: false,
            ignore_trailing_unmappable: false,
            skip_empty_lines: false,
            allow_trailing_comma: true,
            allow_comments: false,
            fail_on_missing_columns: false,
            fail_on_missing_header_columns: true,
            insert_nulls_for_missing_columns: false,
            empty_string_as_null: false,
            empty_unquoted_string_as_null: false,
            only_unquoted_null_values_as_null: false,
        }
    }
}

impl CsvParserFeatures {
    fn decoder(&self) -> DecoderFeatures {
        DecoderFeatures {
            trim_spaces: self.trim_spaces,
            allow_comments: self.allow_comments,
            skip_empty_lines: self.skip_empty_lines,
        }
    }
}

/// Jackson's `JsonNode`, as far as CSV produces it: strings, nulls, arrays and objects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Node {
    /// `NullNode`.
    Null,
    /// `TextNode`.
    Text(String),
    /// `ArrayNode`.
    Array(Vec<Node>),
    /// `ObjectNode`: names in first-insertion order; a repeated name replaces the value in place.
    Object(Vec<(String, Node)>),
}

impl Node {
    /// `JsonNode.size()`.
    pub fn size(&self) -> usize {
        match self {
            Node::Array(a) => a.len(),
            Node::Object(o) => o.len(),
            _ => 0,
        }
    }

    /// `ObjectNode.get(String)`.
    pub fn get_field(&self, name: &str) -> Option<&Node> {
        match self {
            Node::Object(o) => o.iter().find(|(n, _)| n == name).map(|(_, v)| v),
            _ => None,
        }
    }

    /// `ArrayNode.get(int)`.
    pub fn get_index(&self, index: usize) -> Option<&Node> {
        match self {
            Node::Array(a) => a.get(index),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Token {
    StartObject,
    EndObject,
    StartArray,
    EndArray,
    FieldName,
    ValueString,
    ValueNull,
}

impl Token {
    /// `JsonToken.name()`.
    fn name(self) -> &'static str {
        match self {
            Token::StartObject => "START_OBJECT",
            Token::EndObject => "END_OBJECT",
            Token::StartArray => "START_ARRAY",
            Token::EndArray => "END_ARRAY",
            Token::FieldName => "FIELD_NAME",
            Token::ValueString => "VALUE_STRING",
            Token::ValueNull => "VALUE_NULL",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    DocStart,
    RecordStart,
    NextEntry,
    NamedValue,
    UnnamedValue,
    InArray,
    SkipExtraColumns,
    MissingName,
    MissingValue,
    DocEnd,
}

/// `java.lang.String.trim()`: drops leading and trailing characters up to U+0020.
pub(crate) fn java_trim(s: &str) -> &str {
    s.trim_matches(|c: char| c <= ' ')
}

/// `CsvParser`.
pub(crate) struct CsvParser {
    reader: CsvDecoder,
    schema: CsvSchema,
    features: CsvParserFeatures,
    column_count: usize,
    column_index: usize,
    state: State,
    current_name: Option<String>,
    current_value: Option<String>,
    array_value_start: i64,
    array_value: String,
    array_separator: String,
    null_value: Option<String>,
    /// The open parsing contexts (id, is-array), outermost first; the root is id 0.
    contexts: Vec<(u64, bool)>,
    next_context_id: u64,
    current_token: Option<Token>,
}

impl CsvParser {
    pub(crate) fn new(
        source: Box<dyn CharSource>,
        schema: CsvSchema,
        features: CsvParserFeatures,
    ) -> Self {
        let mut parser = CsvParser {
            reader: CsvDecoder::new(source, features.decoder()),
            schema: CsvSchema::empty(),
            features,
            column_count: 0,
            column_index: 0,
            state: State::DocStart,
            current_name: None,
            current_value: None,
            array_value_start: 0,
            array_value: String::new(),
            array_separator: String::new(),
            null_value: None,
            contexts: vec![(0, false)],
            next_context_id: 1,
            current_token: None,
        };
        parser.set_schema(schema);
        parser
    }

    fn set_schema(&mut self, schema: CsvSchema) {
        self.null_value = schema.null_value_string();
        self.column_count = schema.size();
        self.reader.set_dialect(
            i32::from(schema.column_separator()),
            schema.quote_char(),
            schema.escape_char(),
            schema.allows_comments(),
        );
        self.schema = schema;
    }

    fn current_context(&self) -> u64 {
        self.contexts
            .last()
            .expect("the root context is never popped")
            .0
    }

    fn push_context(&mut self, is_array: bool) {
        let id = self.next_context_id;
        self.next_context_id += 1;
        self.contexts.push((id, is_array));
    }

    fn pop_context(&mut self) {
        if self.contexts.len() > 1 {
            self.contexts.pop();
        }
    }

    fn in_root(&self) -> bool {
        self.contexts.len() == 1
    }

    pub(crate) fn current_token(&self) -> Option<Token> {
        self.current_token
    }

    pub(crate) fn clear_current_token(&mut self) {
        self.current_token = None;
    }

    fn update(&mut self, token: Option<Token>) -> Option<Token> {
        self.current_token = token;
        token
    }

    fn parse_error(&self, message: String) -> CsvError {
        CsvError::Parse {
            message,
            location: self.reader.current_location(),
        }
    }

    fn mapping_error<T>(&self, message: String) -> Result<T, CsvError> {
        Err(CsvError::Mapping {
            message,
            location: self.reader.token_location(),
        })
    }

    /// `nextToken`.
    pub(crate) fn next_token(&mut self) -> Result<Option<Token>, CsvError> {
        match self.state {
            State::DocStart => {
                let t = self.handle_start_doc()?;
                Ok(self.update(t))
            }
            State::RecordStart => {
                let t = self.handle_record_start();
                Ok(self.update(Some(t)))
            }
            State::NextEntry => {
                let t = self.handle_next_entry()?;
                Ok(self.update(Some(t)))
            }
            State::NamedValue => {
                let t = self.handle_named_value();
                Ok(self.update(Some(t)))
            }
            State::UnnamedValue => {
                let t = self.handle_unnamed_value()?;
                Ok(self.update(Some(t)))
            }
            State::InArray => {
                let t = self.handle_array_value();
                Ok(self.update(Some(t)))
            }
            State::SkipExtraColumns => self.skip_until_end_of_line().map(Some),
            State::MissingName => {
                let t = self.handle_missing_name()?;
                Ok(self.update(Some(t)))
            }
            State::MissingValue => {
                let t = self.handle_missing_value();
                Ok(self.update(Some(t)))
            }
            State::DocEnd => {
                self.reader.close();
                if self.in_root() {
                    return Ok(None);
                }
                // Not wrapped in `_updateToken`, as in Jackson.
                let in_array = self.contexts.last().is_some_and(|c| c.1);
                self.pop_context();
                Ok(Some(if in_array {
                    Token::EndArray
                } else {
                    Token::EndObject
                }))
            }
        }
    }

    fn read_header_line(&mut self) -> Result<(), CsvError> {
        let schema_column_count = self.schema.size();
        if schema_column_count > 0 && !self.schema.reorders_columns() {
            if self.schema.strict_headers() {
                let columns: Vec<_> = self.schema.columns().to_vec();
                for (ix, column) in columns.iter().enumerate() {
                    match self.reader.next_string()? {
                        None => {
                            return Err(self.parse_error(format!(
                                "Missing header column #{}, expecting \"{}\"",
                                ix + 1,
                                column.name()
                            )));
                        }
                        Some(name) if column.name() != name => {
                            return Err(self.parse_error(format!(
                                "Mismatched header column #{}: expected \"{}\", actual \"{name}\"",
                                ix + 1,
                                column.name()
                            )));
                        }
                        Some(_) => {}
                    }
                }
                if let Some(name) = self.reader.next_string()? {
                    return Err(self.parse_error(format!("Extra header column \"{name}\"")));
                }
            } else {
                let mut allowed = MAX_COLUMNS as i64;
                while self.reader.next_string()?.is_some() {
                    allowed -= 1;
                    if allowed < 0 {
                        return Err(self.parse_error(format!(
                            "Internal error: skipped {MAX_COLUMNS} header columns"
                        )));
                    }
                }
            }
            return Ok(());
        }

        let mut builder = self.schema.rebuild().clear_columns();
        let mut count = 0usize;
        let trim_header_names = self.features.trim_header_spaces;
        while let Some(name) = self.reader.next_string()? {
            let name = if trim_header_names {
                java_trim(&name).to_owned()
            } else {
                name
            };
            builder = match self.schema.column_by_name(&name) {
                Some(prev) => builder.add_column_typed(&name, prev.column_type()),
                None => builder.add_column_named(&name),
            };
            count += 1;
            if count > MAX_COLUMNS {
                return Err(self.parse_error(format!(
                    "Internal error: reached maximum of {MAX_COLUMNS} header columns"
                )));
            }
        }

        if self.features.allow_trailing_comma {
            builder = builder.drop_last_column_if_empty();
        }

        let new_schema = builder.clone().build();
        let new_column_count = new_schema.size();
        if new_column_count < 2 {
            let first = if new_column_count == 0 {
                ""
            } else {
                java_trim(new_schema.column_name(0))
            };
            if first.is_empty() {
                return self.mapping_error("Empty header line: can not bind data".to_owned());
            }
        }
        let diff = schema_column_count as i64 - new_column_count as i64;
        if diff > 0 && self.features.fail_on_missing_header_columns {
            let new_names: HashSet<String> = new_schema.column_names().into_iter().collect();
            let mut seen = HashSet::new();
            let old_names: Vec<String> = self
                .schema
                .column_names()
                .into_iter()
                .filter(|n| seen.insert(n.clone()))
                .filter(|n| !new_names.contains(n))
                .collect();
            return self.mapping_error(format!(
                "Missing {diff} header column{}: [\"{}\"]",
                if diff == 1 { "" } else { "s" },
                old_names.join("\",\"")
            ));
        }

        self.set_schema(builder.build());
        Ok(())
    }

    fn handle_start_doc(&mut self) -> Result<Option<Token>, CsvError> {
        self.reader.skip_lines_when_needed()?;
        if self.schema.uses_header() {
            self.read_header_line()?;
            self.reader.skip_lines_when_needed()?;
        }
        if self.schema.skips_first_data_row() {
            self.reader.skip_line()?;
            self.reader.skip_lines_when_needed()?;
        }
        let wrap = self.features.wrap_as_array;
        if !self.reader.has_more_input()? {
            self.state = State::DocEnd;
            if wrap {
                self.push_context(true);
                return Ok(Some(Token::StartArray));
            }
            return Ok(None);
        }
        if wrap {
            self.push_context(true);
            self.state = State::RecordStart;
            return Ok(Some(Token::StartArray));
        }
        Ok(Some(self.handle_record_start()))
    }

    fn handle_record_start(&mut self) -> Token {
        self.column_index = 0;
        if self.column_count == 0 {
            self.state = State::UnnamedValue;
            self.push_context(true);
            return Token::StartArray;
        }
        self.push_context(false);
        self.state = State::NextEntry;
        Token::StartObject
    }

    fn handle_next_entry(&mut self) -> Result<Token, CsvError> {
        let next = match self.reader.next_string() {
            Ok(next) => next,
            Err(e) => {
                self.state = State::SkipExtraColumns;
                return Err(e);
            }
        };
        let Some(next) = next else {
            if self.column_index < self.column_count {
                return self.handle_missing_columns();
            }
            return self.handle_object_row_end();
        };
        if self.column_index >= self.column_count {
            self.current_value = Some(next.clone());
            return self.handle_extra_column(next);
        }
        let column = self.schema.column(self.column_index);
        self.state = State::NamedValue;
        self.current_name = Some(column.name().to_owned());
        self.current_value = Some(next);
        Ok(Token::FieldName)
    }

    fn handle_named_value(&mut self) -> Token {
        if self.column_index < self.column_count {
            let column = self.schema.column(self.column_index).clone();
            self.column_index += 1;
            if column.is_array() {
                self.start_array(column.array_element_separator());
                return Token::StartArray;
            }
        }
        self.state = State::NextEntry;
        let value = self.current_value.clone().unwrap_or_default();
        if self.is_null_value(&value) {
            return Token::ValueNull;
        }
        Token::ValueString
    }

    fn handle_unnamed_value(&mut self) -> Result<Token, CsvError> {
        let Some(next) = self.reader.next_string()? else {
            self.pop_context();
            if !self.reader.start_new_line()? {
                self.state = State::DocEnd;
            } else {
                self.state = State::RecordStart;
            }
            return Ok(Token::EndArray);
        };
        self.current_value = Some(next.clone());
        self.column_index += 1;
        if self.is_null_value(&next) {
            return Ok(Token::ValueNull);
        }
        Ok(Token::ValueString)
    }

    fn handle_array_value(&mut self) -> Token {
        let offset = self.array_value_start;
        if offset < 0 {
            self.pop_context();
            self.state = State::NextEntry;
            return Token::EndArray;
        }
        let offset = offset as usize;
        let found = java_index_of(&self.array_value, &self.array_separator, offset);
        let value: String;
        match found {
            None => {
                self.array_value_start = -1;
                if offset == 0 {
                    if self.array_value.is_empty() || java_trim(&self.array_value).is_empty() {
                        self.pop_context();
                        self.state = State::NextEntry;
                        return Token::EndArray;
                    }
                    value = self.array_value.clone();
                } else {
                    value = java_substring_from(&self.array_value, offset);
                }
            }
            Some(end) => {
                value = java_substring(&self.array_value, offset, end);
                self.array_value_start = (end + self.array_separator.encode_utf16().count()) as i64;
            }
        }
        let value = if self.features.trim_spaces {
            java_trim(&value).to_owned()
        } else {
            value
        };
        self.current_value = Some(value.clone());
        if self.is_null_value(&value) {
            return Token::ValueNull;
        }
        Token::ValueString
    }

    fn handle_extra_column(&mut self, value: String) -> Result<Token, CsvError> {
        if let Some(any) = self.schema.any_property_name() {
            self.current_name = Some(any.to_owned());
            self.state = State::NamedValue;
            return Ok(Token::FieldName);
        }
        self.current_name = None;
        if self.features.ignore_trailing_unmappable {
            self.state = State::SkipExtraColumns;
            return self.skip_until_end_of_line();
        }
        self.state = State::SkipExtraColumns;
        let mut value = value;
        if self.column_index == self.column_count && self.features.allow_trailing_comma {
            // `value = value.trim()`: the error message below reports the trimmed value.
            value = java_trim(&value).to_owned();
            if value.is_empty() && self.reader.next_string()?.is_none() {
                return self.handle_object_row_end();
            }
        }
        self.mapping_error(format!(
            "Too many entries: expected at most {} (value #{} ({} chars) \"{}\")",
            self.column_count,
            self.column_index,
            value.encode_utf16().count(),
            value
        ))
    }

    fn handle_missing_columns(&mut self) -> Result<Token, CsvError> {
        if self.features.fail_on_missing_columns {
            self.handle_object_row_end()?;
            return self.mapping_error(format!(
                "Not enough column values: expected {}, found {}",
                self.column_count, self.column_index
            ));
        }
        if self.features.insert_nulls_for_missing_columns {
            self.state = State::MissingValue;
            self.current_name = Some(self.schema.column_name(self.column_index).to_owned());
            self.current_value = None;
            return Ok(Token::FieldName);
        }
        self.handle_object_row_end()
    }

    fn handle_missing_name(&mut self) -> Result<Token, CsvError> {
        self.column_index += 1;
        if self.column_index < self.column_count {
            self.state = State::MissingValue;
            self.current_name = Some(self.schema.column_name(self.column_index).to_owned());
            return Ok(Token::FieldName);
        }
        self.handle_object_row_end()
    }

    fn handle_missing_value(&mut self) -> Token {
        self.state = State::MissingName;
        Token::ValueNull
    }

    fn handle_object_row_end(&mut self) -> Result<Token, CsvError> {
        self.pop_context();
        if self.reader.start_new_line()? {
            self.state = State::RecordStart;
        } else {
            self.state = State::DocEnd;
        }
        Ok(Token::EndObject)
    }

    fn skip_until_end_of_line(&mut self) -> Result<Token, CsvError> {
        while self.reader.next_string()?.is_some() {}
        self.pop_context();
        self.state = if self.reader.start_new_line()? {
            State::RecordStart
        } else {
            State::DocEnd
        };
        // `_parsingContext.inArray()` of the context just returned to.
        let t = if self.contexts.last().is_some_and(|c| c.1) {
            Token::EndArray
        } else {
            Token::EndObject
        };
        self.update(Some(t));
        Ok(t)
    }

    fn start_array(&mut self, column_separator: &str) {
        self.current_token = Some(Token::StartArray);
        self.push_context(true);
        self.state = State::InArray;
        self.array_value_start = 0;
        self.array_value = self.current_value.clone().unwrap_or_default();
        let sep = if column_separator.is_empty() {
            self.schema.array_element_separator()
        } else {
            column_separator
        };
        self.array_separator = sep.to_owned();
    }

    fn is_null_value(&self, value: &str) -> bool {
        if let Some(null_value) = &self.null_value
            && null_value == value
        {
            return !self.features.only_unquoted_null_values_as_null
                || !self.reader.is_current_token_quoted();
        }
        if value.is_empty() {
            return self.features.empty_string_as_null
                || (self.features.empty_unquoted_string_as_null
                    && !self.reader.is_current_token_quoted());
        }
        false
    }

    /// `JsonParser.skipChildren`.
    fn skip_children(&mut self) -> Result<(), CsvError> {
        if !matches!(
            self.current_token,
            Some(Token::StartObject | Token::StartArray)
        ) {
            return Ok(());
        }
        let mut open = 1;
        loop {
            match self.next_token()? {
                None => return Ok(()),
                Some(Token::StartObject | Token::StartArray) => open += 1,
                Some(Token::EndObject | Token::EndArray) => {
                    open -= 1;
                    if open == 0 {
                        return Ok(());
                    }
                }
                Some(_) => {}
            }
        }
    }

    /// `JsonNodeDeserializer.deserialize`, starting at the current token.
    fn deserialize_node(&mut self) -> Result<Node, CsvError> {
        match self.current_token {
            Some(Token::StartObject) => self.read_object(),
            Some(Token::StartArray) => self.read_array(),
            Some(Token::EndObject) => Ok(Node::Object(Vec::new())),
            Some(Token::FieldName) => {
                let mut fields = Vec::new();
                self.read_object_fields(&mut fields)?;
                Ok(Node::Object(fields))
            }
            Some(Token::ValueString) => {
                Ok(Node::Text(self.current_value.clone().unwrap_or_default()))
            }
            Some(Token::ValueNull) => Ok(Node::Null),
            Some(Token::EndArray) | None => Err(self.mapping_unexpected_token()),
        }
    }

    fn mapping_unexpected_token(&self) -> CsvError {
        CsvError::Mapping {
            message: format!(
                "Unexpected token ({}), expected a value",
                self.current_token.map_or("NOT_AVAILABLE", Token::name)
            ),
            location: self.reader.token_location(),
        }
    }

    fn read_object(&mut self) -> Result<Node, CsvError> {
        let mut fields: Vec<(String, Node)> = Vec::new();
        // Move to the first field name (or the end).
        let mut token = self.next_token()?;
        loop {
            match token {
                Some(Token::FieldName) => {
                    self.read_object_field(&mut fields)?;
                    token = self.next_token()?;
                }
                // Jackson's object loop (`nextFieldName`) ends on any token that is not a field
                // name: `END_OBJECT`, and `END_ARRAY` when the document is wrapped in an array.
                _ => return Ok(Node::Object(fields)),
            }
        }
    }

    /// Reads fields starting at a current `FIELD_NAME` until `END_OBJECT`.
    fn read_object_fields(&mut self, fields: &mut Vec<(String, Node)>) -> Result<(), CsvError> {
        loop {
            match self.current_token {
                Some(Token::FieldName) => {
                    self.read_object_field(fields)?;
                    self.next_token()?;
                }
                _ => return Ok(()),
            }
        }
    }

    fn read_object_field(&mut self, fields: &mut Vec<(String, Node)>) -> Result<(), CsvError> {
        let name = self.current_name.clone().unwrap_or_default();
        let value_token = self.next_token()?;
        let value = match value_token {
            Some(Token::StartObject) => self.read_object()?,
            Some(Token::StartArray) => self.read_array()?,
            Some(Token::ValueString) => Node::Text(self.current_value.clone().unwrap_or_default()),
            Some(Token::ValueNull) => Node::Null,
            _ => return Err(self.mapping_unexpected_token()),
        };
        // `ObjectNode.replace`: a repeated name keeps its position and takes the new value.
        if let Some(slot) = fields.iter_mut().find(|(n, _)| *n == name) {
            slot.1 = value;
        } else {
            fields.push((name, value));
        }
        Ok(())
    }

    fn read_array(&mut self) -> Result<Node, CsvError> {
        let mut items = Vec::new();
        loop {
            match self.next_token()? {
                Some(Token::EndArray) => return Ok(Node::Array(items)),
                Some(Token::StartObject) => items.push(self.read_object()?),
                Some(Token::StartArray) => items.push(self.read_array()?),
                Some(Token::ValueString) => {
                    items.push(Node::Text(self.current_value.clone().unwrap_or_default()))
                }
                Some(Token::ValueNull) => items.push(Node::Null),
                _ => return Err(self.mapping_unexpected_token()),
            }
        }
    }
}

fn java_index_of(haystack: &str, needle: &str, from: usize) -> Option<usize> {
    let h: Vec<u16> = haystack.encode_utf16().collect();
    let n: Vec<u16> = needle.encode_utf16().collect();
    if n.is_empty() {
        return Some(from.min(h.len()));
    }
    if h.len() < n.len() {
        return None;
    }
    (from..=h.len() - n.len()).find(|&i| h[i..i + n.len()] == n[..])
}

fn java_substring(s: &str, begin: usize, end: usize) -> String {
    let units: Vec<u16> = s.encode_utf16().collect();
    String::from_utf16_lossy(&units[begin..end])
}

fn java_substring_from(s: &str, begin: usize) -> String {
    let units: Vec<u16> = s.encode_utf16().collect();
    String::from_utf16_lossy(&units[begin..])
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IterState {
    Closed,
    NeedResync,
    MayHaveValue,
    HasValue,
}

/// Jackson's `MappingIterator<JsonNode>`, as `ObjectReader.readValues` builds it.
pub(crate) struct NodeIterator {
    parser: CsvParser,
    seq_context: u64,
    state: IterState,
}

impl NodeIterator {
    /// `ObjectReader.readValues`: reads the first token eagerly, as Jackson does, so a
    /// failure in the first row is raised here.
    pub(crate) fn new(
        source: Box<dyn CharSource>,
        schema: CsvSchema,
        features: CsvParserFeatures,
    ) -> Result<Self, CsvError> {
        let mut parser = CsvParser::new(source, schema, features);
        parser.next_token()?;
        let mut seq_context = parser.current_context();
        if parser.current_token() == Some(Token::StartArray) {
            // `isExpectedStartArrayToken`: the array start is dropped; its context stays.
            parser.clear_current_token();
        } else if matches!(
            parser.current_token(),
            Some(Token::StartObject | Token::StartArray)
        ) {
            // The context above the container.
            seq_context = parser.contexts[parser.contexts.len() - 2].0;
        }
        Ok(NodeIterator {
            parser,
            seq_context,
            state: IterState::MayHaveValue,
        })
    }

    fn resync(&mut self) -> Result<(), CsvError> {
        let p = &mut self.parser;
        if p.current_context() == self.seq_context {
            return Ok(());
        }
        loop {
            let t = p.next_token()?;
            match t {
                Some(Token::EndArray | Token::EndObject) => {
                    if p.current_context() == self.seq_context {
                        p.clear_current_token();
                        return Ok(());
                    }
                }
                Some(Token::StartArray | Token::StartObject) => p.skip_children()?,
                None => return Ok(()),
                Some(_) => {}
            }
        }
    }

    /// `MappingIterator.hasNextValue`.
    pub(crate) fn has_next_value(&mut self) -> Result<bool, CsvError> {
        match self.state {
            IterState::Closed => Ok(false),
            IterState::NeedResync | IterState::MayHaveValue => {
                if self.state == IterState::NeedResync {
                    self.resync()?;
                }
                let mut t = self.parser.current_token();
                if t.is_none() {
                    t = self.parser.next_token()?;
                    if t.is_none() || t == Some(Token::EndArray) {
                        self.state = IterState::Closed;
                        self.parser.reader.close();
                        return Ok(false);
                    }
                }
                self.state = IterState::HasValue;
                Ok(true)
            }
            IterState::HasValue => Ok(true),
        }
    }

    /// `MappingIterator.nextValue`.
    pub(crate) fn next_value(&mut self) -> Result<Option<Node>, CsvError> {
        match self.state {
            IterState::Closed => return Ok(None),
            IterState::NeedResync | IterState::MayHaveValue => {
                if !self.has_next_value()? {
                    return Ok(None);
                }
            }
            IterState::HasValue => {}
        }
        let mut next_state = IterState::NeedResync;
        let result = self.parser.deserialize_node();
        if result.is_ok() {
            next_state = IterState::MayHaveValue;
        }
        self.state = next_state;
        self.parser.clear_current_token();
        result.map(Some)
    }

    /// `MappingIterator.close`.
    pub(crate) fn close(&mut self) {
        self.state = IterState::Closed;
        self.parser.reader.close();
    }
}

/// `ObjectReader.readValue(byte[])` for `JsonNode`: reads the first value of the document.
/// `Ok(None)` is an empty document, which Jackson reports as a mismatched-input failure.
pub(crate) fn read_first_value(
    source: Box<dyn CharSource>,
    schema: CsvSchema,
    features: CsvParserFeatures,
) -> Result<Option<Node>, CsvError> {
    let mut parser = CsvParser::new(source, schema, features);
    let token = parser.next_token()?;
    let result = match token {
        None => Ok(None),
        Some(Token::EndArray | Token::EndObject) => Ok(Some(Node::Null)),
        Some(_) => parser.deserialize_node().map(Some),
    };
    parser.reader.close();
    result
}
