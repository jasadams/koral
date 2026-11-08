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
// Modified for Koral from jackson-dataformat-csv 2.22.2 impl/CsvParserBootstrapper.java and
// jackson-core 2.22.2 io/UTF32Reader.java.

//! Encoding detection (BOMs, UTF-8, UTF-16, UTF-32) and the readers it selects.

use super::decoder::CharSource;
use super::utf8_reader::{READ_BUFFER_LEN, Utf8Reader, read_java};
use std::io::{self, Read};

fn conversion_error(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Utf8,
    Utf16 { big_endian: bool },
    Utf32 { big_endian: bool },
}

struct Bootstrapper {
    input: Option<Box<dyn Read + Send>>,
    buffer: Vec<u8>,
    ptr: usize,
    end: usize,
    big_endian: bool,
    bytes_per_char: u8,
}

/// Opens a character source over a byte stream, as `CsvFactory.createParser(InputStream)`.
pub(crate) fn open_stream(input: Box<dyn Read + Send>) -> io::Result<Box<dyn CharSource>> {
    Bootstrapper {
        input: Some(input),
        buffer: vec![0; READ_BUFFER_LEN],
        ptr: 0,
        end: 0,
        big_endian: true,
        bytes_per_char: 0,
    }
    .construct()
}

/// Opens a character source over a byte array, as `CsvFactory.createParser(byte[])`.
pub(crate) fn open_bytes(bytes: Vec<u8>) -> io::Result<Box<dyn CharSource>> {
    let end = bytes.len();
    Bootstrapper {
        input: None,
        buffer: bytes,
        ptr: 0,
        end,
        big_endian: true,
        bytes_per_char: 0,
    }
    .construct()
}

impl Bootstrapper {
    fn construct(mut self) -> io::Result<Box<dyn CharSource>> {
        let mut found = false;
        if self.ensure_loaded(4)? {
            let b = &self.buffer;
            let p = self.ptr;
            let quad: i32 = ((b[p] as i8 as i32) << 24)
                | (i32::from(b[p + 1]) << 16)
                | (i32::from(b[p + 2]) << 8)
                | i32::from(b[p + 3]);
            found = self.handle_bom(quad)?
                || self.check_utf32(quad)?
                || self.check_utf16(((quad as u32) >> 16) as i32);
        } else if self.ensure_loaded(2)? {
            let i16 =
                (i32::from(self.buffer[self.ptr]) << 8) | i32::from(self.buffer[self.ptr + 1]);
            if self.check_utf16(i16) {
                found = true;
            }
        }

        let encoding = if !found || self.bytes_per_char == 1 {
            Encoding::Utf8
        } else if self.bytes_per_char == 2 {
            Encoding::Utf16 {
                big_endian: self.big_endian,
            }
        } else {
            Encoding::Utf32 {
                big_endian: self.big_endian,
            }
        };
        self.create_reader(encoding)
    }

    fn create_reader(self, encoding: Encoding) -> io::Result<Box<dyn CharSource>> {
        match encoding {
            Encoding::Utf8 => Ok(Box::new(Utf8Reader::new(
                self.input,
                self.buffer,
                self.ptr,
                self.end - self.ptr,
            ))),
            Encoding::Utf16 { big_endian } => {
                // The unread prefix is merged in front of the rest of the stream.
                let merged: Box<dyn Read + Send> = match self.input {
                    Some(input) => {
                        let prefix = self.buffer[self.ptr..self.end].to_vec();
                        Box::new(io::Cursor::new(prefix).chain(input))
                    }
                    None => Box::new(io::Cursor::new(self.buffer[self.ptr..self.end].to_vec())),
                };
                Ok(Box::new(Utf16Reader::new(merged, big_endian)))
            }
            // Jackson passes the buffer's end offset, not a length, as the second bound.
            Encoding::Utf32 { big_endian } => Ok(Box::new(Utf32Reader::new(
                self.input,
                self.buffer,
                self.ptr,
                self.end,
                big_endian,
            ))),
        }
    }

    fn handle_bom(&mut self, quad: i32) -> io::Result<bool> {
        match quad as u32 {
            0x0000_FEFF => {
                self.big_endian = true;
                self.ptr += 4;
                self.bytes_per_char = 4;
                return Ok(true);
            }
            0xFFFE_0000 => {
                self.ptr += 4;
                self.bytes_per_char = 4;
                self.big_endian = false;
                return Ok(true);
            }
            0x0000_FFFE => return Err(weird_ucs4("2143")),
            0xFEFF_0000 => return Err(weird_ucs4("3412")),
            _ => {}
        }
        let msw = (quad as u32) >> 16;
        if msw == 0xFEFF {
            self.ptr += 2;
            self.bytes_per_char = 2;
            self.big_endian = true;
            return Ok(true);
        }
        if msw == 0xFFFE {
            self.ptr += 2;
            self.bytes_per_char = 2;
            self.big_endian = false;
            return Ok(true);
        }
        if ((quad as u32) >> 8) == 0x00EF_BBBF {
            self.ptr += 3;
            self.bytes_per_char = 1;
            self.big_endian = true;
            return Ok(true);
        }
        Ok(false)
    }

    fn check_utf32(&mut self, quad: i32) -> io::Result<bool> {
        if (quad >> 8) == 0 {
            self.big_endian = true;
        } else if (quad & 0x00FF_FFFF) == 0 {
            self.big_endian = false;
        } else if (quad & !0x00FF_0000) == 0 {
            return Err(weird_ucs4("3412"));
        } else if (quad & !0x0000_FF00) == 0 {
            return Err(weird_ucs4("2143"));
        } else {
            return Ok(false);
        }
        self.bytes_per_char = 4;
        Ok(true)
    }

    fn check_utf16(&mut self, i16: i32) -> bool {
        if (i16 & 0xFF00) == 0 {
            self.big_endian = true;
        } else if (i16 & 0x00FF) == 0 {
            self.big_endian = false;
        } else {
            return false;
        }
        self.bytes_per_char = 2;
        true
    }

    fn ensure_loaded(&mut self, minimum: usize) -> io::Result<bool> {
        let mut gotten = self.end - self.ptr;
        while gotten < minimum {
            let count = match self.input.as_mut() {
                None => -1,
                Some(input) => {
                    let end = self.end;
                    read_java(input.as_mut(), &mut self.buffer[end..])?
                }
            };
            if count < 1 {
                return Ok(false);
            }
            self.end += count as usize;
            gotten += count as usize;
        }
        Ok(true)
    }
}

fn weird_ucs4(kind: &str) -> io::Error {
    conversion_error(format!("Unsupported UCS-4 endianness ({kind}) detected"))
}

/// Java's `InputStreamReader` over `UTF-16BE`/`UTF-16LE`: malformed input becomes U+FFFD.
struct Utf16Reader {
    input: Option<Box<dyn Read + Send>>,
    big_endian: bool,
    pending: Vec<u8>,
    ready: std::collections::VecDeque<u16>,
    eof: bool,
}

impl Utf16Reader {
    fn new(input: Box<dyn Read + Send>, big_endian: bool) -> Self {
        Self {
            input: Some(input),
            big_endian,
            pending: Vec::new(),
            ready: std::collections::VecDeque::new(),
            eof: false,
        }
    }

    fn unit(&self, i: usize) -> u16 {
        let pair = [self.pending[i], self.pending[i + 1]];
        if self.big_endian {
            u16::from_be_bytes(pair)
        } else {
            u16::from_le_bytes(pair)
        }
    }

    /// `UnicodeDecoder.decodeLoop`: decodes whole units; a surrogate pair needs four bytes.
    fn decode_pending(&mut self) {
        let mut i = 0usize;
        while self.pending.len() - i >= 2 {
            let u = self.unit(i);
            if (0xD800..0xE000).contains(&u) {
                if u < 0xDC00 {
                    if self.pending.len() - i < 4 {
                        break;
                    }
                    let u2 = self.unit(i + 2);
                    if (0xDC00..0xE000).contains(&u2) {
                        self.ready.push_back(u);
                        self.ready.push_back(u2);
                    } else {
                        // malformedForLength(4): both units become one replacement.
                        self.ready.push_back(0xFFFD);
                    }
                    i += 4;
                } else {
                    self.ready.push_back(0xFFFD);
                    i += 2;
                }
            } else {
                self.ready.push_back(u);
                i += 2;
            }
        }
        self.pending.drain(..i);
    }
}

impl CharSource for Utf16Reader {
    fn read(&mut self, buf: &mut [u16]) -> io::Result<i32> {
        loop {
            if !self.ready.is_empty() {
                let n = buf.len().min(self.ready.len());
                for slot in buf.iter_mut().take(n) {
                    *slot = self.ready.pop_front().expect("length checked");
                }
                return Ok(n as i32);
            }
            if self.eof {
                if !self.pending.is_empty() {
                    self.pending.clear();
                    self.ready.push_back(0xFFFD);
                    continue;
                }
                return Ok(-1);
            }
            let Some(input) = self.input.as_mut() else {
                self.eof = true;
                continue;
            };
            let mut chunk = [0u8; 8192];
            let n = read_java(input.as_mut(), &mut chunk)?;
            if n < 0 {
                self.eof = true;
            } else {
                self.pending.extend_from_slice(&chunk[..n as usize]);
            }
            self.decode_pending();
        }
    }

    fn close(&mut self) {
        self.input = None;
    }
}

/// Jackson's `UTF32Reader`.
struct Utf32Reader {
    input: Option<Box<dyn Read + Send>>,
    buffer: Option<Vec<u8>>,
    ptr: usize,
    length: usize,
    big_endian: bool,
    surrogate: u16,
    char_count: i32,
    byte_count: i32,
    managed: bool,
}

impl Utf32Reader {
    fn new(
        input: Option<Box<dyn Read + Send>>,
        buffer: Vec<u8>,
        ptr: usize,
        len: usize,
        big_endian: bool,
    ) -> Self {
        let managed = input.is_some();
        Self {
            input,
            buffer: Some(buffer),
            ptr,
            length: len,
            big_endian,
            surrogate: 0,
            char_count: 0,
            byte_count: 0,
            managed,
        }
    }

    fn report_unexpected_eof(&self, got: i32, needed: i32) -> io::Error {
        let byte_pos = self.byte_count + got;
        let char_pos = self.char_count;
        conversion_error(format!(
            "Unexpected EOF in the middle of a 4-byte UTF-32 char: got {got}, needed {needed}, at char #{char_pos}, byte #{byte_pos})"
        ))
    }

    fn report_invalid(&self, value: i32, offset: i32, msg: &str) -> io::Error {
        let byte_pos = self.byte_count + self.ptr as i32 - 1;
        let char_pos = self.char_count + offset;
        conversion_error(format!(
            "Invalid UTF-32 character 0x{value:x}{msg} at char #{char_pos}, byte #{byte_pos})"
        ))
    }

    fn load_more(&mut self, available: usize) -> io::Result<bool> {
        if self.input.is_none() || self.buffer.is_none() {
            return Ok(false);
        }
        self.byte_count += (self.length - available) as i32;
        if available > 0 {
            if self.ptr > 0 {
                let ptr = self.ptr;
                let buffer = self.buffer.as_mut().expect("checked above");
                buffer.copy_within(ptr..ptr + available, 0);
                self.ptr = 0;
            }
            self.length = available;
        } else {
            self.ptr = 0;
            let input = self.input.as_mut().expect("checked above");
            let buffer = self.buffer.as_mut().expect("checked above");
            let count = read_java(input.as_mut(), &mut buffer[..])?;
            if count < 1 {
                self.length = 0;
                if count < 0 {
                    if self.managed {
                        self.buffer = None;
                    }
                    return Ok(false);
                }
                return Err(io::Error::other(
                    "Strange I/O stream, returned 0 bytes on read",
                ));
            }
            self.length = count as usize;
        }
        while self.length < 4 {
            let input = self.input.as_mut().expect("checked above");
            let Some(buffer) = self.buffer.as_mut() else {
                return Ok(false);
            };
            let length = self.length;
            let count = read_java(input.as_mut(), &mut buffer[length..])?;
            if count < 1 {
                if count < 0 {
                    if self.managed {
                        self.buffer = None;
                    }
                    return Err(self.report_unexpected_eof(self.length as i32, 4));
                }
                return Err(io::Error::other(
                    "Strange I/O stream, returned 0 bytes on read",
                ));
            }
            self.length += count as usize;
        }
        Ok(true)
    }
}

impl CharSource for Utf32Reader {
    fn read(&mut self, cbuf: &mut [u16]) -> io::Result<i32> {
        if self.buffer.is_none() {
            return Ok(-1);
        }
        let len = cbuf.len();
        if len < 1 {
            return Ok(len as i32);
        }
        let start = 0usize;
        let mut out = start;
        let out_end = len + start;

        if self.surrogate != 0 {
            cbuf[out] = self.surrogate;
            out += 1;
            self.surrogate = 0;
        } else {
            let left = self.length - self.ptr;
            if left < 4 && !self.load_more(left)? {
                if left == 0 {
                    return Ok(-1);
                }
                return Err(self.report_unexpected_eof((self.length - self.ptr) as i32, 4));
            }
        }

        let last_valid_input_start = self.length as i64 - 4;
        while out < out_end && (self.ptr as i64) <= last_valid_input_start {
            let ptr = self.ptr;
            let buffer = self.buffer.as_ref().expect("checked above");
            let (mut hi, mut lo): (i32, i32);
            if self.big_endian {
                hi = ((buffer[ptr] as i8 as i32) << 8) | i32::from(buffer[ptr + 1]);
                lo = (i32::from(buffer[ptr + 2]) << 8) | i32::from(buffer[ptr + 3]);
            } else {
                lo = i32::from(buffer[ptr]) | (i32::from(buffer[ptr + 1]) << 8);
                hi = i32::from(buffer[ptr + 2]) | ((buffer[ptr + 3] as i8 as i32) << 8);
            }
            self.ptr += 4;

            if hi != 0 {
                hi &= 0xFFFF;
                let ch = ((hi - 1) << 16) | lo;
                if hi > 0x10 {
                    return Err(self.report_invalid(
                        ch,
                        (out - start) as i32,
                        &format!(" (above 0x{:08x})", 0x10FFFF),
                    ));
                }
                cbuf[out] = (0xD800 + (ch >> 10)) as u16;
                out += 1;
                lo = 0xDC00 | (ch & 0x03FF);
                if out >= out_end {
                    // Jackson stores `(char) ch` here, not the low half; kept as is.
                    self.surrogate = ch as u16;
                    break;
                }
            }
            cbuf[out] = lo as u16;
            out += 1;
        }
        let actual = (out - start) as i32;
        self.char_count += actual;
        Ok(actual)
    }

    fn close(&mut self) {
        if self.input.take().is_some() {
            self.buffer = None;
        }
    }
}
