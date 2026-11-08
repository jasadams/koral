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
// Modified for Koral from jackson-dataformat-csv 2.22.2 impl/CsvDecoder.java.

//! Jackson's `CsvDecoder`: the CSV tokenizer. It works on UTF-16 code units, like Jackson,
//! so quoting, escaping, comment and blank-line handling, trimming and the row/column
//! positions it reports match.

use super::error::{CsvError, Location};
use super::utf8_reader::Utf8Reader;

const TOKEN_BUFFER_LEN: usize = 4000;
const INT_SPACE: i32 = 0x20;
const INT_CR: i32 = '\r' as i32;
const INT_LF: i32 = '\n' as i32;

/// The decoder's character source: Jackson's `Reader`.
pub(crate) trait CharSource: Send {
    /// Reads into `buf`; the count of units, or -1 at the end of input.
    fn read(&mut self, buf: &mut [u16]) -> std::io::Result<i32>;
    /// Releases the source.
    fn close(&mut self);
}

impl CharSource for Utf8Reader {
    fn read(&mut self, buf: &mut [u16]) -> std::io::Result<i32> {
        let len = buf.len();
        Utf8Reader::read(self, buf, 0, len)
    }

    fn close(&mut self) {
        Utf8Reader::close(self);
    }
}

/// The parser features the decoder consults.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DecoderFeatures {
    pub trim_spaces: bool,
    pub allow_comments: bool,
    pub skip_empty_lines: bool,
}

/// `CsvDecoder`.
pub(crate) struct CsvDecoder {
    reader: Option<Box<dyn CharSource>>,
    trim_spaces: bool,
    allow_comments: bool,
    skip_blank_lines: bool,
    max_special_char: i32,
    separator_char: i32,
    quote_char: i32,
    escape_char: i32,
    input_buffer: Vec<u16>,
    input_ptr: usize,
    input_end: usize,
    /// Jackson's `_inputEnd`, which is -1 after the end of input; position arithmetic uses it.
    input_end_signed: i64,
    pending_lf: i32,
    closed: bool,
    curr_input_row: i32,
    curr_input_row_start: i64,
    curr_input_quoted: bool,
    token_input_row: i32,
    token_input_col: i64,
}

impl CsvDecoder {
    /// `new CsvDecoder(...)`: the schema's dialect is supplied through `set_dialect`.
    pub(crate) fn new(reader: Box<dyn CharSource>, features: DecoderFeatures) -> Self {
        CsvDecoder {
            reader: Some(reader),
            trim_spaces: features.trim_spaces,
            allow_comments: features.allow_comments,
            skip_blank_lines: features.skip_empty_lines,
            max_special_char: 0,
            separator_char: 0,
            quote_char: -1,
            escape_char: -1,
            input_buffer: vec![0; TOKEN_BUFFER_LEN],
            input_ptr: 0,
            input_end: 0,
            input_end_signed: 0,
            pending_lf: 0,
            closed: false,
            curr_input_row: 1,
            curr_input_row_start: 0,
            curr_input_quoted: false,
            token_input_row: -1,
            token_input_col: -1,
        }
    }

    /// `setSchema`: the dialect characters, and the schema's `allowsComments`.
    pub(crate) fn set_dialect(
        &mut self,
        separator: i32,
        quote: i32,
        escape: i32,
        schema_allows_comments: bool,
    ) {
        self.separator_char = separator;
        self.quote_char = quote;
        self.escape_char = escape;
        if !self.allow_comments {
            self.allow_comments = schema_allows_comments;
        }
        let mut max = separator.max(quote);
        max = max.max(escape);
        max = max.max(INT_CR);
        max = max.max(INT_LF);
        self.max_special_char = max;
    }

    /// `close`.
    pub(crate) fn close(&mut self) {
        self.pending_lf = 1;
        if !self.closed {
            self.closed = true;
            self.close_input();
        }
    }

    fn close_input(&mut self) {
        self.pending_lf = 1;
        if let Some(mut reader) = self.reader.take() {
            reader.close();
        }
    }

    /// `getCurrentLocation`.
    pub(crate) fn current_location(&self) -> Location {
        let mut ptr = self.input_ptr as i64;
        if self.pending_lf > 1 {
            ptr -= 1;
        }
        Location {
            line: self.curr_input_row,
            column: (ptr - self.curr_input_row_start + 1) as i32,
        }
    }

    /// `getTokenLocation`.
    pub(crate) fn token_location(&self) -> Location {
        let col = self.token_input_col;
        Location {
            line: self.token_input_row,
            column: (if col < 0 { col } else { col + 1 }) as i32,
        }
    }

    /// `isCurrentTokenQuoted`.
    pub(crate) fn is_current_token_quoted(&self) -> bool {
        self.curr_input_quoted
    }

    fn load_more(&mut self) -> Result<bool, CsvError> {
        self.curr_input_row_start -= self.input_end_signed;
        if let Some(reader) = self.reader.as_mut() {
            let count = reader.read(&mut self.input_buffer[..])?;
            self.input_end_signed = i64::from(count);
            self.input_end = count.max(0) as usize;
            self.input_ptr = 0;
            if count > 0 {
                return Ok(true);
            }
            self.close_input();
            if count == 0 {
                return Err(CsvError::Io(std::io::Error::other(format!(
                    "InputStream.read() returned 0 characters when trying to read {} bytes",
                    TOKEN_BUFFER_LEN
                ))));
            }
        }
        Ok(false)
    }

    /// `hasMoreInput`.
    pub(crate) fn has_more_input(&mut self) -> Result<bool, CsvError> {
        if self.input_ptr < self.input_end {
            return Ok(true);
        }
        self.load_more()
    }

    /// `startNewLine`.
    pub(crate) fn start_new_line(&mut self) -> Result<bool, CsvError> {
        if self.pending_lf != 0 {
            if self.reader.is_none() {
                return Ok(false);
            }
            self.handle_lf()?;
        }
        self.skip_lines_when_needed()
    }

    /// `skipLinesWhenNeeded`.
    pub(crate) fn skip_lines_when_needed(&mut self) -> Result<bool, CsvError> {
        if self.allow_comments {
            return self.skip_comment_lines();
        }
        if !self.skip_blank_lines {
            return self.has_more_input();
        }
        while self.has_more_input()? {
            let ch = self.input_buffer[self.input_ptr];
            if ch == INT_CR as u16 || ch == INT_LF as u16 {
                self.input_ptr += 1;
                self.pending_lf = i32::from(ch);
                self.handle_lf()?;
                continue;
            }
            if ch != b' ' as u16 {
                return Ok(true);
            }
            self.input_ptr += 1;
        }
        Ok(false)
    }

    fn skip_comment_lines(&mut self) -> Result<bool, CsvError> {
        while self.input_ptr < self.input_end || self.load_more()? {
            let ch = self.input_buffer[self.input_ptr];
            match ch {
                0x23 => {
                    self.input_ptr += 1;
                    self.skip_comment_contents()?;
                }
                0x0D | 0x0A => {
                    self.input_ptr += 1;
                    self.pending_lf = i32::from(ch);
                    self.handle_lf()?;
                }
                0x20 => {
                    self.input_ptr += 1;
                }
                _ => return Ok(true),
            }
        }
        Ok(false)
    }

    fn skip_comment_contents(&mut self) -> Result<(), CsvError> {
        while self.input_ptr < self.input_end || self.load_more()? {
            let ch = self.input_buffer[self.input_ptr];
            self.input_ptr += 1;
            if ch == INT_CR as u16 || ch == INT_LF as u16 {
                self.pending_lf = i32::from(ch);
                self.handle_lf()?;
                break;
            }
        }
        Ok(())
    }

    /// `skipLine`.
    pub(crate) fn skip_line(&mut self) -> Result<bool, CsvError> {
        if self.pending_lf != 0 {
            if self.reader.is_none() {
                return Ok(false);
            }
            self.handle_lf()?;
        }
        while self.input_ptr < self.input_end || self.load_more()? {
            let c = self.input_buffer[self.input_ptr];
            self.input_ptr += 1;
            if c == INT_CR as u16 || c == INT_LF as u16 {
                self.pending_lf = i32::from(c);
                self.handle_lf()?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `nextString`: the next value of the current row, or `None` at the end of the row or
    /// input.
    pub(crate) fn next_string(&mut self) -> Result<Option<String>, CsvError> {
        self.curr_input_quoted = false;
        if self.pending_lf > 0 {
            if self.reader.is_some() {
                self.handle_lf()?;
            }
            return Ok(None);
        }

        let i = if self.trim_spaces {
            self.skip_leading_space()?
        } else {
            self.next_char()?
        };

        self.token_input_row = self.curr_input_row;
        self.token_input_col = self.input_ptr as i64 - self.curr_input_row_start - 1;

        if i < 0 {
            return Ok(Some(String::new()));
        }
        if i == INT_CR || i == INT_LF {
            self.pending_lf = i;
            return Ok(Some(String::new()));
        }

        self.curr_input_quoted = i == self.quote_char;
        if self.curr_input_quoted {
            return self.next_quoted_string().map(Some);
        }
        if i == self.separator_char {
            return Ok(Some(String::new()));
        }

        let mut out: Vec<u16> = Vec::new();
        if i == self.escape_char {
            out.push(self.unescape()?);
        } else {
            out.push(i as u16);
            // Jackson's fast path loads here itself, and unlike `_nextUnquotedString` it does
            // not put the pre-load position back at the end of input.
            if self.input_ptr >= self.input_end && !self.load_more()? {
                return Ok(Some(finish(out, self.trim_spaces)));
            }
        }
        self.next_unquoted_string(out).map(Some)
    }

    fn next_unquoted_string(&mut self, mut out: Vec<u16>) -> Result<String, CsvError> {
        loop {
            if self.input_ptr >= self.input_end {
                let before = self.input_ptr;
                if !self.load_more()? {
                    // `_inputPtr = ptr` with the position from before the load.
                    self.input_ptr = before;
                    break;
                }
            }
            let c = i32::from(self.input_buffer[self.input_ptr]);
            self.input_ptr += 1;
            if c <= self.max_special_char {
                if c == self.separator_char {
                    break;
                }
                if c == INT_CR || c == INT_LF {
                    self.pending_lf = c;
                    break;
                }
                if c == self.escape_char {
                    let unescaped = self.unescape()?;
                    out.push(unescaped);
                    continue;
                }
            }
            out.push(c as u16);
        }
        Ok(finish(out, self.trim_spaces))
    }

    fn next_quoted_string(&mut self) -> Result<String, CsvError> {
        let mut out: Vec<u16> = Vec::new();
        let mut check_lf = false;

        'main: loop {
            let mut ptr = self.input_ptr;
            if ptr >= self.input_end {
                if !self.load_more()? {
                    return Err(self.parse_error("Missing closing quote for value"));
                }
                ptr = self.input_ptr;
                if check_lf {
                    check_lf = false;
                    if self.input_buffer[ptr] == INT_LF as u16 {
                        self.curr_input_row -= 1;
                    }
                }
            }
            let max = self.input_end;

            loop {
                let c = self.input_buffer[ptr];
                ptr += 1;
                let ci = i32::from(c);
                if ci <= self.max_special_char {
                    if ci == self.quote_char {
                        self.input_ptr = ptr;
                        break;
                    }
                    if ci == INT_CR {
                        if ptr >= max {
                            check_lf = true;
                            self.curr_input_row += 1;
                            self.curr_input_row_start = ptr as i64;
                        } else if self.input_buffer[ptr] != INT_LF as u16 {
                            self.curr_input_row += 1;
                            self.curr_input_row_start = ptr as i64;
                        }
                    } else if ci == INT_LF {
                        self.curr_input_row += 1;
                        self.curr_input_row_start = ptr as i64;
                    } else if ci == self.escape_char {
                        self.input_ptr = ptr;
                        let unescaped = self.unescape()?;
                        out.push(unescaped);
                        continue 'main;
                    }
                }
                out.push(c);
                if ptr >= max {
                    self.input_ptr = ptr;
                    continue 'main;
                }
            }

            // A quote: doubled up, or the end of the value.
            if (self.input_ptr < self.input_end || self.load_more()?)
                && i32::from(self.input_buffer[self.input_ptr]) == self.quote_char
            {
                out.push(self.quote_char as u16);
                self.input_ptr += 1;
                continue 'main;
            }
            break;
        }

        let result = finish(out, false);
        while self.input_ptr < self.input_end || self.load_more()? {
            let ch = i32::from(self.input_buffer[self.input_ptr]);
            self.input_ptr += 1;
            if ch == self.separator_char {
                break;
            }
            if ch <= INT_SPACE {
                if ch == INT_CR || ch == INT_LF {
                    self.pending_lf = ch;
                    break;
                }
                continue;
            }
            return Err(self.parse_error(&format!(
                "Unexpected character ({}): Expected column separator character ({}) or end-of-line",
                char_desc(ch),
                char_desc(self.separator_char)
            )));
        }
        Ok(result)
    }

    fn handle_lf(&mut self) -> Result<(), CsvError> {
        if self.pending_lf == INT_CR
            && (self.input_ptr < self.input_end || self.load_more()?)
            && self.input_buffer[self.input_ptr] == INT_LF as u16
        {
            self.input_ptr += 1;
        }
        self.pending_lf = 0;
        self.curr_input_row += 1;
        self.curr_input_row_start = self.input_ptr as i64;
        Ok(())
    }

    fn unescape(&mut self) -> Result<u16, CsvError> {
        if self.input_ptr >= self.input_end && !self.load_more()? {
            return Err(self.parse_error("Unexpected EOF in escaped character"));
        }
        let c = self.input_buffer[self.input_ptr];
        self.input_ptr += 1;
        Ok(match c {
            0x30 => 0,
            0x6E => 0x0A,
            0x72 => 0x0D,
            0x74 => 0x09,
            other => other,
        })
    }

    fn next_char(&mut self) -> Result<i32, CsvError> {
        if self.input_ptr >= self.input_end && !self.load_more()? {
            return Ok(-1);
        }
        let c = self.input_buffer[self.input_ptr];
        self.input_ptr += 1;
        Ok(i32::from(c))
    }

    fn skip_leading_space(&mut self) -> Result<i32, CsvError> {
        let sep = self.separator_char;
        loop {
            if self.input_ptr >= self.input_end && !self.load_more()? {
                return Ok(-1);
            }
            let ch = i32::from(self.input_buffer[self.input_ptr]);
            self.input_ptr += 1;
            if ch > INT_SPACE || ch == sep {
                return Ok(ch);
            }
            if ch == INT_CR || ch == INT_LF {
                return Ok(ch);
            }
        }
    }

    fn parse_error(&self, message: &str) -> CsvError {
        CsvError::Parse {
            message: message.to_owned(),
            location: self.current_location(),
        }
    }
}

/// `TextBuffer.finishAndReturn`: the value, with trailing characters up to U+0020 dropped
/// when `trim` is set.
fn finish(mut units: Vec<u16>, trim: bool) -> String {
    if trim {
        while units.last().is_some_and(|&u| u <= 0x20) {
            units.pop();
        }
    }
    String::from_utf16_lossy(&units)
}

/// Jackson's `_getCharDesc`.
pub(crate) fn char_desc(ch: i32) -> String {
    let c = char::from_u32(ch as u32).unwrap_or('\u{FFFD}');
    if is_iso_control(ch) {
        return format!("(CTRL-CHAR, code {ch})");
    }
    if ch > 255 {
        return format!("'{c}' (code {ch} / 0x{ch:x})");
    }
    format!("'{c}' (code {ch})")
}

fn is_iso_control(ch: i32) -> bool {
    (0..=0x1F).contains(&ch) || (0x7F..=0x9F).contains(&ch)
}
