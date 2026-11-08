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
// Modified for Koral from jackson-dataformat-csv 2.22.2 impl/UTF8Reader.java.

//! Jackson's own lenient UTF-8 decoder: bytes to UTF-16 code units, with its error
//! messages and its deferred error reporting.

use std::io::{self, Read};

/// The size of Jackson's recycled byte read buffer.
pub(crate) const READ_BUFFER_LEN: usize = 8000;

fn conversion_error(message: String) -> io::Error {
    // Jackson throws `CharConversionException`, an `IOException`.
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Jackson's `UTF8Reader`: reads UTF-16 code units from a UTF-8 byte source.
pub(crate) struct Utf8Reader {
    source: Option<Box<dyn Read + Send>>,
    buf: Vec<u8>,
    read_only: bool,
    freed: bool,
    ptr: usize,
    end: usize,
    surrogate: i32,
    char_count: i32,
    byte_count: i32,
    decode_error_offset: i32,
}

impl Utf8Reader {
    /// Builds a reader over `source` whose first `len` bytes (from `ptr`) are already in `buf`.
    pub(crate) fn new(
        source: Option<Box<dyn Read + Send>>,
        buf: Vec<u8>,
        ptr: usize,
        len: usize,
    ) -> Self {
        let read_only = source.is_none();
        Utf8Reader {
            source,
            buf,
            read_only,
            freed: false,
            ptr,
            end: ptr + len,
            surrogate: -1,
            char_count: 0,
            byte_count: 0,
            decode_error_offset: 0,
        }
    }

    /// Releases the byte source.
    pub(crate) fn close(&mut self) {
        self.source = None;
        self.free_buffers();
    }

    fn free_buffers(&mut self) {
        // Only an owned (stream-backed) buffer is recycled by Jackson; a byte-array
        // source keeps answering from its exhausted buffer, which also reads as end of input.
        if !self.read_only {
            self.freed = true;
        }
    }

    /// Jackson's `read(char[], start, len)`: the number of units written, or -1 at end of input.
    pub(crate) fn read(&mut self, cbuf: &mut [u16], start: usize, len: usize) -> io::Result<i32> {
        if self.freed {
            return Ok(-1);
        }
        let len = len + start;
        let mut out_ptr = start;

        if self.surrogate >= 0 {
            cbuf[out_ptr] = self.surrogate as u16;
            out_ptr += 1;
            self.surrogate = -1;
            if self.ptr >= self.end {
                self.char_count += 1;
                return Ok(1);
            }
        } else {
            if self.decode_error_offset != 0 {
                self.report_deferred_invalid()?;
            }
            let left = self.end - self.ptr;
            if left < 4 && (left < 1 || (self.buf[self.ptr] as i8) < 0) && !self.load_more(left)? {
                return Ok(-1);
            }
        }

        let mut in_ptr = self.ptr;
        let in_buf_len = self.end;

        'main: while out_ptr < len {
            let mut c = self.buf[in_ptr] as i8 as i32;
            in_ptr += 1;

            if c >= 0 {
                cbuf[out_ptr] = c as u16;
                out_ptr += 1;
                let out_max = len - out_ptr;
                let in_max = in_buf_len - in_ptr;
                let in_end = in_ptr + in_max.min(out_max);
                loop {
                    if in_ptr >= in_end {
                        break 'main;
                    }
                    c = self.buf[in_ptr] as i8 as i32;
                    in_ptr += 1;
                    if c < 0 {
                        break;
                    }
                    cbuf[out_ptr] = c as u16;
                    out_ptr += 1;
                }
            }

            let needed;
            if (c & 0xE0) == 0xC0 {
                c &= 0x1F;
                needed = 1;
            } else if (c & 0xF0) == 0xE0 {
                c &= 0x0F;
                needed = 2;
            } else if (c & 0xF8) == 0xF0 {
                c &= 0x0F;
                needed = 3;
            } else {
                self.report_invalid_initial(c & 0xFF, (out_ptr - start) as i32)?;
                in_ptr -= 1;
                break 'main;
            }

            if (in_buf_len - in_ptr) < needed {
                in_ptr -= 1;
                break 'main;
            }

            let mut d = self.buf[in_ptr] as i8 as i32;
            if (d & 0xC0) != 0x80 {
                self.report_invalid_other(d & 0xFF, (out_ptr - start) as i32, 2)?;
                break 'main;
            }
            in_ptr += 1;
            c = (c << 6) | (d & 0x3F);

            if needed > 1 {
                d = self.buf[in_ptr] as i8 as i32;
                if (d & 0xC0) != 0x80 {
                    self.report_invalid_other(d & 0xFF, (out_ptr - start) as i32, 3)?;
                    break 'main;
                }
                in_ptr += 1;
                c = (c << 6) | (d & 0x3F);
                if needed > 2 {
                    d = self.buf[in_ptr] as i8 as i32;
                    if (d & 0xC0) != 0x80 {
                        self.report_invalid_other(d & 0xFF, (out_ptr - start) as i32, 4)?;
                        break 'main;
                    }
                    in_ptr += 1;
                    c = (c << 6) | (d & 0x3F);
                    c -= 0x10000;
                    cbuf[out_ptr] = (0xD800 + (c >> 10)) as u16;
                    out_ptr += 1;
                    c = 0xDC00 | (c & 0x03FF);
                    if out_ptr >= len {
                        self.surrogate = c;
                        break 'main;
                    }
                }
            }
            cbuf[out_ptr] = c as u16;
            out_ptr += 1;
            if in_ptr >= in_buf_len {
                break 'main;
            }
        }

        self.ptr = in_ptr;
        let actual = (out_ptr - start) as i32;
        self.char_count += actual;
        Ok(actual)
    }

    fn read_bytes(&mut self) -> io::Result<i32> {
        self.ptr = 0;
        self.end = 0;
        if let Some(source) = self.source.as_mut() {
            let count = read_java(source.as_mut(), &mut self.buf[..])?;
            if count > 0 {
                self.end = count as usize;
            }
            return Ok(count);
        }
        Ok(-1)
    }

    fn read_bytes_at(&mut self, offset: usize) -> io::Result<i32> {
        if let Some(source) = self.source.as_mut() {
            let count = read_java(source.as_mut(), &mut self.buf[offset..])?;
            if count > 0 {
                self.end += count as usize;
            }
            return Ok(count);
        }
        Ok(-1)
    }

    fn load_more(&mut self, available: usize) -> io::Result<bool> {
        self.byte_count += (self.end - available) as i32;

        if available > 0 {
            if self.ptr > 0 && !self.read_only {
                self.buf.copy_within(self.ptr..self.ptr + available, 0);
                self.ptr = 0;
                self.end = available;
            }
        } else {
            let count = self.read_bytes()?;
            if count < 1 {
                self.free_buffers();
                if count < 0 {
                    return Ok(false);
                }
                return Err(io::Error::other(
                    "Strange I/O stream, returned 0 bytes on read",
                ));
            }
        }

        let c = self.buf[self.ptr] as i8 as i32;
        if c >= 0 {
            return Ok(true);
        }
        let needed: usize = if (c & 0xE0) == 0xC0 {
            2
        } else if (c & 0xF0) == 0xE0 {
            3
        } else if (c & 0xF8) == 0xF0 {
            4
        } else {
            return Ok(true);
        };

        while self.ptr + needed > self.end {
            let count = self.read_bytes_at(self.end)?;
            if count < 1 {
                if count < 0 {
                    self.free_buffers();
                    return self.report_unexpected_eof((self.end - self.ptr) as i32, needed as i32);
                }
                return Err(io::Error::other(
                    "Strange I/O stream, returned 0 bytes on read",
                ));
            }
        }
        Ok(true)
    }

    fn report_invalid_initial(&mut self, mask: i32, output_decoded: i32) -> io::Result<()> {
        if self.decode_error_offset == 0 && output_decoded > 0 {
            self.decode_error_offset = 1;
            return Ok(());
        }
        let byte_pos = self.byte_count + self.ptr as i32 - 1;
        let char_pos = self.char_count + output_decoded + 1;
        Err(conversion_error(format!(
            "Invalid UTF-8 start byte 0x{mask:x} (at char #{char_pos}, byte #{byte_pos}): check content encoding, does not look like UTF-8"
        )))
    }

    fn report_invalid_other(
        &mut self,
        mask: i32,
        output_decoded: i32,
        error_position: i32,
    ) -> io::Result<()> {
        if self.decode_error_offset == 0 && output_decoded > 0 {
            self.decode_error_offset = error_position;
            return Ok(());
        }
        let byte_pos = self.byte_count + self.ptr as i32 - 1;
        let char_pos = self.char_count + output_decoded + 1;
        Err(conversion_error(format!(
            "Invalid UTF-8 middle byte 0x{mask:x} (at char #{char_pos}, byte #{byte_pos}): check content encoding, does not look like UTF-8"
        )))
    }

    fn report_deferred_invalid(&mut self) -> io::Result<()> {
        let ch = i32::from(self.buf[self.ptr]);
        if self.decode_error_offset == 1 {
            self.report_invalid_initial(ch, 0)
        } else {
            let offset = self.decode_error_offset;
            self.report_invalid_other(ch, 0, offset)
        }
    }

    fn report_unexpected_eof(&self, got_bytes: i32, needed: i32) -> io::Result<bool> {
        let byte_pos = self.byte_count + got_bytes;
        let char_pos = self.char_count;
        Err(conversion_error(format!(
            "Unexpected EOF in the middle of a multi-byte UTF-8 character: got {got_bytes}, needed {needed}, at char #{char_pos}, byte #{byte_pos})"
        )))
    }
}

/// Java's `InputStream.read(byte[], int, int)`: the count read, or -1 at end of input.
pub(crate) fn read_java(source: &mut dyn Read, buf: &mut [u8]) -> io::Result<i32> {
    loop {
        match source.read(buf) {
            Ok(0) if !buf.is_empty() => return Ok(-1),
            Ok(n) => return Ok(n as i32),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
}
