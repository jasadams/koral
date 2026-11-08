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
// Modified for Koral from jackson-dataformat-csv 2.22.2 CsvGenerator.java and impl/CsvEncoder.java
// and impl/UTF8Writer.java.

//! Jackson's CSV generator, encoder and UTF-8 writer, for what Flink's CSV writer drives: an
//! object whose fields are scalars or flat arrays, written as a row by a `CsvSchema` with default
//! generator features (minimal quoting, no escape of control characters, a line feed after
//! every row). The encoder's 4000-character buffer and the writer's 8000-byte buffer decide when
//! the stream receives bytes, so they are ported with their thresholds.

use super::schema::CsvSchema;
use crate::java_format::{base64_encode, double_to_string, float_to_string};
use crate::java_text::JavaError;
use koral_table_factory::big_decimal::BigDecimal;
use std::io::{self, Write};

/// The tree Flink's row converters build and Jackson serializes: the `JsonNode`s the writer sees.
#[derive(Clone, Debug)]
pub enum WriteNode {
    /// `NullNode`.
    Null,
    /// `BooleanNode`.
    Bool(bool),
    /// `ByteNode`/`ShortNode`/`IntNode`: written through `writeNumber(int)`.
    Int(i32),
    /// `LongNode`: written through `writeNumber(long)`.
    Long(i64),
    /// `FloatNode`.
    Float(f32),
    /// `DoubleNode`.
    Double(f64),
    /// `DecimalNode`.
    Decimal(BigDecimal),
    /// `TextNode`.
    Text(String),
    /// `BinaryNode`.
    Binary(Vec<u8>),
    /// `ArrayNode`.
    Array(Vec<WriteNode>),
}

impl WriteNode {
    /// `ObjectNode.set`: a repeated name keeps its position and takes the new value.
    pub fn set(fields: &mut Vec<(String, WriteNode)>, name: &str, value: WriteNode) {
        if let Some(slot) = fields.iter_mut().find(|(n, _)| n == name) {
            slot.1 = value;
        } else {
            fields.push((name.to_owned(), value));
        }
    }
}

/// A failure of the generator: the stream's `IOException`, or one of Jackson's
/// `JsonProcessingException`s, which are `IOException`s too.
#[derive(Debug)]
pub enum GeneratorError {
    /// An `IOException`.
    Io(io::Error),
    /// A Jackson exception (`JsonGenerationException`, `JsonMappingException`,
    /// `CsvWriteException`).
    Java(JavaError),
}

impl From<io::Error> for GeneratorError {
    fn from(e: io::Error) -> Self {
        GeneratorError::Io(e)
    }
}

type Result<T> = std::result::Result<T, GeneratorError>;

const MAX_QUOTE_CHECK: usize = 24;
/// `BufferRecycler.CHAR_CONCAT_BUFFER` length.
const CHAR_BUFFER: usize = 4000;
/// `BufferRecycler.BYTE_WRITE_ENCODING_BUFFER` length.
const BYTE_BUFFER: usize = 8000;

fn units(s: &str) -> Vec<u16> {
    s.encode_utf16().collect()
}

fn hex(code: u32) -> String {
    format!("{code:x}")
}

fn illegal_surrogate(code: u32) -> io::Error {
    let desc = if code > 0x10_FFFF {
        format!(
            "Illegal character point (0x{}) to output; max is 0x10FFFF as per RFC 4627",
            hex(code)
        )
    } else if code >= 0xD800 {
        if code <= 0xDBFF {
            format!("Unmatched first part of surrogate pair (0x{})", hex(code))
        } else {
            format!("Unmatched second part of surrogate pair (0x{})", hex(code))
        }
    } else {
        format!("Illegal character point (0x{}) to output", hex(code))
    };
    io::Error::other(desc)
}

/// Jackson's `UTF8Writer`.
struct Utf8Writer<W: Write> {
    out: W,
    buf: Vec<u8>,
    ptr: usize,
    last: usize,
    surrogate: u32,
}

impl<W: Write> Utf8Writer<W> {
    fn new(out: W) -> Self {
        Self {
            out,
            buf: vec![0; BYTE_BUFFER],
            ptr: 0,
            last: BYTE_BUFFER - 4,
            surrogate: 0,
        }
    }

    fn drain(&mut self) -> io::Result<()> {
        let n = self.ptr;
        self.ptr = 0;
        self.out.write_all(&self.buf[..n])
    }

    fn convert_surrogate(&mut self, second: u32) -> io::Result<u32> {
        let first = self.surrogate;
        self.surrogate = 0;
        if !(0xDC00..=0xDFFF).contains(&second) {
            return Err(io::Error::other(format!(
                "Broken surrogate pair: first char 0x{}, second 0x{}; illegal combination",
                hex(first),
                hex(second)
            )));
        }
        Ok((first << 10)
            .wrapping_add(second)
            .wrapping_add((0x10000u32).wrapping_sub(0xDC00).wrapping_sub(0xD800 << 10)))
    }

    /// `write(int)`.
    fn write_one(&mut self, mut c: u32) -> io::Result<()> {
        if self.surrogate > 0 {
            c = self.convert_surrogate(c)?;
        } else if (0xD800..=0xDFFF).contains(&c) {
            if c > 0xDBFF {
                return Err(illegal_surrogate(c));
            }
            self.surrogate = c;
            return Ok(());
        }
        if self.ptr >= self.last {
            self.drain()?;
        }
        if c < 0x80 {
            self.buf[self.ptr] = c as u8;
            self.ptr += 1;
        } else {
            let mut p = self.ptr;
            if c < 0x800 {
                self.buf[p] = (0xc0 | (c >> 6)) as u8;
                self.buf[p + 1] = (0x80 | (c & 0x3f)) as u8;
                p += 2;
            } else if c <= 0xFFFF {
                self.buf[p] = (0xe0 | (c >> 12)) as u8;
                self.buf[p + 1] = (0x80 | ((c >> 6) & 0x3f)) as u8;
                self.buf[p + 2] = (0x80 | (c & 0x3f)) as u8;
                p += 3;
            } else {
                if c > 0x10_FFFF {
                    return Err(illegal_surrogate(c));
                }
                self.buf[p] = (0xf0 | (c >> 18)) as u8;
                self.buf[p + 1] = (0x80 | ((c >> 12) & 0x3f)) as u8;
                self.buf[p + 2] = (0x80 | ((c >> 6) & 0x3f)) as u8;
                self.buf[p + 3] = (0x80 | (c & 0x3f)) as u8;
                p += 4;
            }
            self.ptr = p;
        }
        Ok(())
    }

    /// `write(char[], int, int)`.
    fn write_chars(&mut self, cbuf: &[u16]) -> io::Result<()> {
        let mut off = 0usize;
        let mut len = cbuf.len();
        if len < 2 {
            if len == 1 {
                self.write_one(u32::from(cbuf[0]))?;
            }
            return Ok(());
        }
        if self.surrogate > 0 {
            let second = u32::from(cbuf[off]);
            off += 1;
            len -= 1;
            let c = self.convert_surrogate(second)?;
            self.write_one(c)?;
        }
        let end = off + len;
        'outer: while off < end {
            if self.ptr >= self.last {
                self.drain()?;
            }
            let mut c = u32::from(cbuf[off]);
            off += 1;
            if c < 0x80 {
                self.buf[self.ptr] = c as u8;
                self.ptr += 1;
                let mut max_in = end - off;
                let max_out = self.last - self.ptr;
                if max_in > max_out {
                    max_in = max_out;
                }
                max_in += off;
                loop {
                    if off >= max_in {
                        continue 'outer;
                    }
                    c = u32::from(cbuf[off]);
                    off += 1;
                    if c >= 0x80 {
                        break;
                    }
                    self.buf[self.ptr] = c as u8;
                    self.ptr += 1;
                }
            }
            let p = self.ptr;
            if c < 0x800 {
                self.buf[p] = (0xc0 | (c >> 6)) as u8;
                self.buf[p + 1] = (0x80 | (c & 0x3f)) as u8;
                self.ptr += 2;
            } else {
                if !(0xD800..=0xDFFF).contains(&c) {
                    self.buf[p] = (0xe0 | (c >> 12)) as u8;
                    self.buf[p + 1] = (0x80 | ((c >> 6) & 0x3f)) as u8;
                    self.buf[p + 2] = (0x80 | (c & 0x3f)) as u8;
                    self.ptr += 3;
                    continue;
                }
                if c > 0xDBFF {
                    return Err(illegal_surrogate(c));
                }
                self.surrogate = c;
                if off >= end {
                    break;
                }
                c = self.convert_surrogate(u32::from(cbuf[off]))?;
                off += 1;
                if c > 0x10_FFFF {
                    return Err(illegal_surrogate(c));
                }
                self.buf[p] = (0xf0 | (c >> 18)) as u8;
                self.buf[p + 1] = (0x80 | ((c >> 12) & 0x3f)) as u8;
                self.buf[p + 2] = (0x80 | ((c >> 6) & 0x3f)) as u8;
                self.buf[p + 3] = (0x80 | (c & 0x3f)) as u8;
                self.ptr += 4;
            }
        }
        Ok(())
    }

    /// `close()`: the pending bytes, the end of the stream, and an error for a pending half of a
    /// surrogate pair. The stream is not closed here: a `Write` closes when it is dropped.
    fn close(&mut self) -> io::Result<()> {
        if self.ptr > 0 {
            self.drain()?;
        }
        self.out.flush()?;
        let code = self.surrogate;
        self.surrogate = 0;
        if code > 0 {
            return Err(illegal_surrogate(code));
        }
        Ok(())
    }

    /// `flush()`: the pending bytes, then the stream's flush.
    fn flush(&mut self) -> io::Result<()> {
        if self.ptr > 0 {
            self.drain()?;
        }
        self.out.flush()
    }
}

/// A value that arrived for a column ahead of its turn (`CsvEncoder.BufferedValue`).
enum Buffered {
    Text(String),
    Number(String),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Bool(bool),
    Null,
}

/// `CsvGenerator` over `CsvEncoder` and `UTF8Writer`, writing to `out`.
pub struct CsvGenerator<W: Write> {
    writer: Utf8Writer<W>,
    schema: CsvSchema,
    plain_big_decimal: bool,
    column_separator: u16,
    quote_char: i32,
    escape_char: i32,
    line_separator: Vec<u16>,
    null_value: Vec<u16>,
    column_count: usize,
    min_safe_char: i32,
    quote_char_escape_char: u16,
    control_char_escape_char: u16,
    next_column_to_write: usize,
    buffered: Vec<Option<Buffered>>,
    last_buffered: i64,
    buf: Vec<u16>,
    tail: usize,
}

impl<W: Write> CsvGenerator<W> {
    /// `new CsvGenerator(.., schema)` with the default features; `plain_big_decimal` is
    /// `JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN`.
    pub fn new(out: W, schema: CsvSchema, plain_big_decimal: bool) -> Self {
        let column_separator = schema.column_separator();
        let quote_char = schema.quote_char();
        let escape_char = schema.escape_char();
        let line_separator = schema.line_separator().to_vec();
        let null_value = schema.null_value().map(<[u16]>::to_vec).unwrap_or_default();
        let mut min = i32::from(column_separator).max(quote_char);
        for &c in &line_separator {
            min = min.max(i32::from(c));
        }
        let quote_char_escape_char = if quote_char > 0 {
            quote_char as u16
        } else {
            u16::from(b'\\')
        };
        let control_char_escape_char = if escape_char > 0 {
            escape_char as u16
        } else {
            u16::from(b'\\')
        };
        let column_count = schema.size();
        CsvGenerator {
            writer: Utf8Writer::new(out),
            schema,
            plain_big_decimal,
            column_separator,
            quote_char,
            escape_char,
            line_separator,
            null_value,
            column_count,
            min_safe_char: min + 1,
            quote_char_escape_char,
            control_char_escape_char,
            next_column_to_write: 0,
            buffered: Vec::new(),
            last_buffered: -1,
            buf: vec![0; CHAR_BUFFER],
            tail: 0,
        }
    }

    /// `writeObject(node)` for a root `ObjectNode`: one row.
    pub fn write_row(&mut self, fields: &[(String, WriteNode)]) -> Result<()> {
        let mut next_by_name: i64 = -1;
        for (name, value) in fields {
            let index = self
                .column_of(name, (next_by_name + 1) as usize)
                .ok_or_else(|| self.unknown_column(name))?;
            next_by_name = index as i64;
            self.write_value(index, value)?;
        }
        self.end_row()
    }

    /// `_reportMappingError("Unrecognized column ..")`: a `CsvWriteException`.
    fn unknown_column(&self, name: &str) -> GeneratorError {
        let known: Vec<String> = self
            .schema
            .column_names()
            .iter()
            .map(|n| format!("\"{n}\""))
            .collect();
        GeneratorError::Java(JavaError::new(
            "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvWriteException",
            format!(
                "Unrecognized column '{name}': known columns: [{}]",
                known.join(",")
            ),
        ))
    }

    /// `CsvSchema.column(name, probeIndex)`.
    fn column_of(&self, name: &str, probe: usize) -> Option<usize> {
        if probe < self.schema.size() && self.schema.column(probe).name() == name {
            return Some(probe);
        }
        self.schema.column_by_name(name).map(|c| c.index())
    }

    fn write_value(&mut self, column: usize, value: &WriteNode) -> Result<()> {
        match value {
            WriteNode::Array(items) => self.write_array(column, items),
            WriteNode::Null => self.write_null(column),
            WriteNode::Bool(b) => {
                if column == self.next_column_to_write {
                    self.append_bool(*b)?;
                    self.next_column_to_write += 1;
                    Ok(())
                } else {
                    self.buffer(column, Buffered::Bool(*b));
                    Ok(())
                }
            }
            WriteNode::Int(v) => {
                if column == self.next_column_to_write {
                    self.append_int(*v)?;
                    self.next_column_to_write += 1;
                } else {
                    self.buffer(column, Buffered::Int(*v));
                }
                Ok(())
            }
            WriteNode::Long(v) => {
                // `writeNumber(long)`: a value that fits 32 bits is written as an `int`.
                if let Ok(narrow) = i32::try_from(*v) {
                    return self.write_value(column, &WriteNode::Int(narrow));
                }
                if column == self.next_column_to_write {
                    self.append_long(*v)?;
                    self.next_column_to_write += 1;
                } else {
                    self.buffer(column, Buffered::Long(*v));
                }
                Ok(())
            }
            WriteNode::Float(v) => {
                if column == self.next_column_to_write {
                    self.append_float(*v)?;
                    self.next_column_to_write += 1;
                } else {
                    self.buffer(column, Buffered::Float(*v));
                }
                Ok(())
            }
            WriteNode::Double(v) => {
                if column == self.next_column_to_write {
                    self.append_double(*v)?;
                    self.next_column_to_write += 1;
                } else {
                    self.buffer(column, Buffered::Double(*v));
                }
                Ok(())
            }
            WriteNode::Decimal(d) => {
                let text = if self.plain_big_decimal {
                    d.to_plain_string()
                } else {
                    d.to_java_string()
                };
                if column == self.next_column_to_write {
                    self.append_number_value(&text)?;
                    self.next_column_to_write += 1;
                } else {
                    self.buffer(column, Buffered::Number(text));
                }
                Ok(())
            }
            WriteNode::Text(t) => self.write_string(column, t),
            WriteNode::Binary(b) => self.write_string(column, &base64_encode(b)),
        }
    }

    fn write_array(&mut self, column: usize, items: &[WriteNode]) -> Result<()> {
        let col = self.schema.column(column);
        let mut separator = if col.is_array() {
            col.array_element_separator().to_owned()
        } else {
            String::new()
        };
        if separator.is_empty() {
            if !self.schema.has_array_element_separator() {
                return Err(GeneratorError::Java(JavaError::new(
                    "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerationException",
                    "CSV generator does not support Array values for properties without setting 'arrayElementSeparator' in schema",
                )));
            }
            separator = self.schema.array_element_separator().to_owned();
        }
        let null_text = String::from_utf16_lossy(&self.null_value);
        let mut contents = String::new();
        for (i, item) in items.iter().enumerate() {
            let text = match item {
                // The converters never nest an array in an array.
                WriteNode::Array(_) => unreachable!("an array element is a scalar"),
                WriteNode::Null => null_text.clone(),
                WriteNode::Bool(b) => if *b { "true" } else { "false" }.to_owned(),
                WriteNode::Text(t) => t.clone(),
                WriteNode::Binary(b) => base64_encode(b),
                WriteNode::Int(v) => v.to_string(),
                WriteNode::Long(v) => v.to_string(),
                WriteNode::Float(f) => float_to_string(*f),
                WriteNode::Double(d) => double_to_string(*d),
                WriteNode::Decimal(d) => {
                    if self.plain_big_decimal {
                        d.to_plain_string()
                    } else {
                        d.to_java_string()
                    }
                }
            };
            if i > 0 {
                contents.push_str(&separator);
            }
            contents.push_str(&text);
        }
        self.write_string(column, &contents)
    }

    // --- CsvEncoder ---------------------------------------------------------------------

    fn end(&self) -> usize {
        CHAR_BUFFER
    }

    fn flush_buffer(&mut self) -> Result<()> {
        if self.tail > 0 {
            let amount = self.tail;
            self.tail = 0;
            let chars = self.buf[..amount].to_vec();
            self.writer.write_chars(&chars)?;
        }
        Ok(())
    }

    fn put(&mut self, unit: u16) {
        self.buf[self.tail] = unit;
        self.tail += 1;
    }

    fn put_all(&mut self, text: &[u16]) {
        self.buf[self.tail..self.tail + text.len()].copy_from_slice(text);
        self.tail += text.len();
    }

    fn buffer(&mut self, column: usize, value: Buffered) {
        self.last_buffered = self.last_buffered.max(column as i64);
        if column >= self.buffered.len() {
            let len = (column + 1).max(self.column_count);
            self.buffered.resize_with(len, || None);
        }
        self.buffered[column] = Some(value);
    }

    fn write_string(&mut self, column: usize, value: &str) -> Result<()> {
        if column == self.next_column_to_write {
            if self.tail >= self.end() {
                self.flush_buffer()?;
            }
            if self.next_column_to_write > 0 {
                self.append_column_separator()?;
            }
            self.write_text(&units(value), column)?;
            self.next_column_to_write += 1;
        } else {
            self.buffer(column, Buffered::Text(value.to_owned()));
        }
        Ok(())
    }

    fn write_null(&mut self, column: usize) -> Result<()> {
        if column == self.next_column_to_write {
            self.append_null()?;
            self.next_column_to_write += 1;
        } else {
            self.buffer(column, Buffered::Null);
        }
        Ok(())
    }

    /// The quoting decision and the write of a string value.
    fn write_text(&mut self, value: &[u16], column: usize) -> Result<()> {
        if self.may_need_quotes(value, column) {
            if self.escape_char > 0 {
                self.write_quoted_and_escaped(value, self.escape_char as u16)
            } else {
                self.write_quoted(value)
            }
        } else {
            self.write_raw(value)
        }
    }

    fn append_value_text(&mut self, value: &str) -> Result<()> {
        if self.tail >= self.end() {
            self.flush_buffer()?;
        }
        if self.next_column_to_write > 0 {
            self.append_column_separator()?;
        }
        let column = self.next_column_to_write;
        self.write_text(&units(value), column)
    }

    fn append_number_value(&mut self, text: &str) -> Result<()> {
        if self.tail >= self.end() {
            self.flush_buffer()?;
        }
        if self.next_column_to_write > 0 {
            self.append_column_separator()?;
        }
        self.write_number_text(&units(text))
    }

    fn append_int(&mut self, value: i32) -> Result<()> {
        if self.tail + 14 > self.end() {
            self.flush_buffer()?;
        }
        if self.next_column_to_write > 0 {
            let sep = self.column_separator;
            self.put(sep);
        }
        self.put_all(&units(&value.to_string()));
        Ok(())
    }

    fn append_long(&mut self, value: i64) -> Result<()> {
        if self.tail + 24 > self.end() {
            self.flush_buffer()?;
        }
        if self.next_column_to_write > 0 {
            let sep = self.column_separator;
            self.put(sep);
        }
        self.put_all(&units(&value.to_string()));
        Ok(())
    }

    fn append_floating(&mut self, text: String) -> Result<()> {
        let text = units(&text);
        if self.tail + text.len() >= self.end() {
            self.flush_buffer()?;
        }
        if self.next_column_to_write > 0 {
            let sep = self.column_separator;
            self.put(sep);
        }
        self.write_number_text(&text)
    }

    fn append_float(&mut self, value: f32) -> Result<()> {
        self.append_floating(float_to_string(value))
    }

    fn append_double(&mut self, value: f64) -> Result<()> {
        self.append_floating(double_to_string(value))
    }

    fn append_bool(&mut self, value: bool) -> Result<()> {
        self.append_chars(&units(if value { "true" } else { "false" }))
    }

    fn append_null(&mut self) -> Result<()> {
        let null = self.null_value.clone();
        self.append_chars(&null)
    }

    /// `_append(char[])`.
    fn append_chars(&mut self, ch: &[u16]) -> Result<()> {
        if self.tail + ch.len() >= self.end() {
            self.flush_buffer()?;
        }
        if self.next_column_to_write > 0 {
            let sep = self.column_separator;
            self.put(sep);
        }
        if !ch.is_empty() {
            if self.tail + ch.len() > self.end() {
                // `ObjectMapper` wraps the runtime exception of `System.arraycopy`.
                let message = format!(
                    "arraycopy: last destination index {} out of bounds for char[{}]",
                    self.tail + ch.len(),
                    self.end()
                );
                return Err(GeneratorError::Java(JavaError::with_cause(
                    "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonMappingException",
                    message.clone(),
                    JavaError::new("java.lang.ArrayIndexOutOfBoundsException", message),
                )));
            }
            self.put_all(ch);
        }
        Ok(())
    }

    fn append_column_separator(&mut self) -> Result<()> {
        if self.tail >= self.end() {
            self.flush_buffer()?;
        }
        let sep = self.column_separator;
        self.put(sep);
        Ok(())
    }

    /// `writeNumber(String)`: a number never needs quotes.
    fn write_number_text(&mut self, text: &[u16]) -> Result<()> {
        if self.tail + text.len() + 2 > self.end() {
            self.flush_buffer()?;
        }
        self.put_all(text);
        Ok(())
    }

    /// `writeRaw(String)`.
    fn write_raw(&mut self, text: &[u16]) -> Result<()> {
        let mut room = self.end() - self.tail;
        if room == 0 {
            self.flush_buffer()?;
            room = self.end() - self.tail;
        }
        if room >= text.len() {
            self.put_all(text);
            Ok(())
        } else {
            self.write_raw_long(text)
        }
    }

    fn write_raw_long(&mut self, text: &[u16]) -> Result<()> {
        let room = self.end() - self.tail;
        self.put_all(&text[..room]);
        self.flush_buffer()?;
        let mut offset = room;
        let mut len = text.len() - room;
        while len > self.end() {
            let amount = self.end();
            self.buf[..amount].copy_from_slice(&text[offset..offset + amount]);
            self.tail = amount;
            self.flush_buffer()?;
            offset += amount;
            len -= amount;
        }
        self.buf[..len].copy_from_slice(&text[offset..offset + len]);
        self.tail = len;
        Ok(())
    }

    fn may_need_quotes(&self, value: &[u16], _column: usize) -> bool {
        if self.quote_char < 0 {
            return false;
        }
        if value.len() > MAX_QUOTE_CHECK {
            return true;
        }
        let min_safe = self.min_safe_char;
        if self.escape_char > 0 {
            return value
                .iter()
                .any(|&c| i32::from(c) < min_safe || i32::from(c) == self.escape_char);
        }
        value.iter().any(|&c| {
            i32::from(c) < min_safe
                || c == self.quote_char_escape_char
                || c == self.control_char_escape_char
        })
    }

    /// `_writeQuoted(String)`.
    fn write_quoted(&mut self, text: &[u16]) -> Result<()> {
        if self.tail >= self.end() {
            self.flush_buffer()?;
        }
        let q = self.quote_char as u16;
        self.put(q);
        let len = text.len();
        if self.tail + len + len >= self.end() {
            return self.write_long_quoted(text, q, None);
        }
        match text.iter().position(|&c| c == q) {
            None => {
                self.put_all(text);
                self.put(q);
                Ok(())
            }
            Some(i) => {
                self.put_all(&text[..i]);
                self.write_quoted_tail(text, q, None, i)
            }
        }
    }

    /// `_writeQuotedAndEscaped(String, char)`.
    fn write_quoted_and_escaped(&mut self, text: &[u16], esc: u16) -> Result<()> {
        if self.tail >= self.end() {
            self.flush_buffer()?;
        }
        let q = self.quote_char as u16;
        self.put(q);
        let len = text.len();
        if self.tail + len + len >= self.end() {
            return self.write_long_quoted(text, q, Some(esc));
        }
        match text.iter().position(|&c| c == q || c == esc) {
            None => {
                self.put_all(text);
                self.put(q);
                Ok(())
            }
            Some(i) => {
                self.put_all(&text[..i]);
                self.write_quoted_tail(text, q, Some(esc), i)
            }
        }
    }

    /// `_writeQuoted(String, char, int)` and `_writeQuotedAndEscaped(String, char, char, int)`:
    /// the characters from `i` on, with a check for a full buffer before every one.
    fn write_quoted_tail(
        &mut self,
        text: &[u16],
        q: u16,
        esc: Option<u16>,
        from: usize,
    ) -> Result<()> {
        for &c in &text[from..] {
            if c == q {
                if self.tail >= self.end() {
                    self.flush_buffer()?;
                }
                let e = self.quote_char_escape_char;
                self.put(e);
            } else if esc == Some(c) {
                if self.tail >= self.end() {
                    self.flush_buffer()?;
                }
                let e = self.control_char_escape_char;
                self.put(e);
            }
            if self.tail >= self.end() {
                self.flush_buffer()?;
            }
            self.put(c);
        }
        if self.tail >= self.end() {
            self.flush_buffer()?;
        }
        self.put(q);
        Ok(())
    }

    /// `_writeLongQuoted` and `_writeLongQuotedAndEscaped`: the check for a full buffer comes
    /// before every character and after every doubled one.
    fn write_long_quoted(&mut self, text: &[u16], q: u16, esc: Option<u16>) -> Result<()> {
        for &c in text {
            if self.tail >= self.end() {
                self.flush_buffer()?;
            }
            if c == q {
                let e = self.quote_char_escape_char;
                self.put(e);
                if self.tail >= self.end() {
                    self.flush_buffer()?;
                }
            } else if esc == Some(c) {
                let e = self.control_char_escape_char;
                self.put(e);
                if self.tail >= self.end() {
                    self.flush_buffer()?;
                }
            }
            self.put(c);
        }
        if self.tail >= self.end() {
            self.flush_buffer()?;
        }
        self.put(q);
        Ok(())
    }

    fn end_row(&mut self) -> Result<()> {
        if self.last_buffered >= 0 {
            let last = self.last_buffered as usize;
            self.last_buffered = -1;
            while self.next_column_to_write <= last {
                let value = self
                    .buffered
                    .get_mut(self.next_column_to_write)
                    .and_then(Option::take);
                match value {
                    Some(Buffered::Text(t)) => self.append_value_text(&t)?,
                    Some(Buffered::Number(n)) => self.append_number_value(&n)?,
                    Some(Buffered::Int(v)) => self.append_int(v)?,
                    Some(Buffered::Long(v)) => self.append_long(v)?,
                    Some(Buffered::Float(v)) => self.append_float(v)?,
                    Some(Buffered::Double(v)) => self.append_double(v)?,
                    Some(Buffered::Bool(v)) => self.append_bool(v)?,
                    Some(Buffered::Null) => self.append_null()?,
                    None => {
                        if self.next_column_to_write > 0 {
                            self.append_column_separator()?;
                        }
                    }
                }
                self.next_column_to_write += 1;
            }
        } else if self.next_column_to_write == 0 {
            return Ok(());
        }
        while self.next_column_to_write < self.column_count {
            self.append_column_separator()?;
            self.next_column_to_write += 1;
        }
        self.next_column_to_write = 0;
        if self.tail + self.line_separator.len() > self.end() {
            self.flush_buffer()?;
        }
        let line = self.line_separator.clone();
        self.put_all(&line);
        Ok(())
    }

    /// `flush()`: the characters to the writer, its bytes to the stream, then the stream's flush.
    pub fn flush(&mut self) -> Result<()> {
        self.flush_buffer()?;
        self.writer.flush()?;
        Ok(())
    }

    /// `close()`: a pending row ends, everything is written; the stream stays open.
    pub fn close(&mut self) -> Result<()> {
        self.end_row()?;
        self.flush_buffer()?;
        self.writer.flush()?;
        Ok(())
    }

    /// `close()` of a generator that closes its target (`AUTO_CLOSE_TARGET`, the default of a
    /// generator that `ObjectMapper.writeValueAsBytes` creates): a pending half of a surrogate
    /// pair is an error.
    pub fn close_target(&mut self) -> Result<()> {
        self.end_row()?;
        self.flush_buffer()?;
        self.writer.close()?;
        Ok(())
    }

    /// The underlying stream.
    pub fn into_inner(self) -> W {
        self.writer.out
    }
}
