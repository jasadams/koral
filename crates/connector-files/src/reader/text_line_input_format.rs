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
// Modified for Koral from flink-connector-files reader/TextLineInputFormat.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use super::{SimpleStreamFormat, StreamFormatReader};
use crate::charset::Charset;
use crate::util::Closeable;
use koral_connector_api::config::Configuration;
use koral_connector_api::fs::FsDataInputStream;
use std::io;

/// The number of bytes requested from the stream by one fill of the reader, the size of
/// the buffer of Java's `InputStreamReader` decoder.
const READ_SIZE: usize = 8192;

/// Flink `TextLineInputFormat`: reads the lines of a text file as strings.
///
/// Lines end with `\n`, `\r` or `\r\n`, as Java's `BufferedReader.readLine`. The reader
/// does not track offsets, so a restored reader reads and discards the lines processed
/// before the checkpoint.
#[derive(Clone, Debug)]
pub struct TextLineInputFormat {
    charset_name: String,
}

impl TextLineInputFormat {
    /// `DEFAULT_CHARSET_NAME`.
    pub const DEFAULT_CHARSET_NAME: &'static str = "UTF-8";

    /// A format decoding UTF-8.
    pub fn new() -> Self {
        Self::with_charset(Self::DEFAULT_CHARSET_NAME)
    }

    /// A format decoding the named character set. UTF-8, US-ASCII and ISO-8859-1 are
    /// supported; a reader for another name fails to be created.
    pub fn with_charset(charset_name: impl Into<String>) -> Self {
        Self {
            charset_name: charset_name.into(),
        }
    }
}

impl Default for TextLineInputFormat {
    fn default() -> Self {
        Self::new()
    }
}

impl SimpleStreamFormat<String> for TextLineInputFormat {
    fn create_reader(
        &self,
        _config: &Configuration,
        stream: Box<dyn FsDataInputStream>,
    ) -> io::Result<Box<dyn StreamFormatReader<String>>> {
        let charset = Charset::for_name(&self.charset_name).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, self.charset_name.clone())
        })?;
        Ok(Box::new(TextLineReader::new(stream, charset)))
    }
}

/// Flink `TextLineInputFormat.Reader`: `BufferedReader.readLine` over an `InputStreamReader`.
pub struct TextLineReader {
    stream: Option<Box<dyn FsDataInputStream>>,
    charset: Charset,
    /// Bytes read but not decoded: the start of a character that continues in the next read.
    raw: Vec<u8>,
    /// Decoded characters; `start` is the first one not returned yet.
    text: String,
    start: usize,
    skip_lf: bool,
    end_of_stream: bool,
}

impl TextLineReader {
    fn new(stream: Box<dyn FsDataInputStream>, charset: Charset) -> Self {
        Self {
            stream: Some(stream),
            charset,
            raw: Vec::new(),
            text: String::new(),
            start: 0,
            skip_lf: false,
            end_of_stream: false,
        }
    }

    /// Reads more bytes and decodes them. Returns whether any text was added or bytes were
    /// read (false only at the end of the stream with nothing left to decode). Characters
    /// before `start` are discarded; the number of bytes dropped is returned through `shift`.
    fn fill(&mut self, shift: &mut usize) -> io::Result<bool> {
        if self.end_of_stream {
            return Ok(false);
        }
        if self.start > 0 {
            self.text.drain(..self.start);
            *shift += self.start;
            self.start = 0;
        }
        let Some(stream) = self.stream.as_mut() else {
            return Err(io::Error::other("Stream closed"));
        };
        let mut chunk = [0_u8; READ_SIZE];
        let read = loop {
            match stream.read(&mut chunk) {
                Ok(read) => break read,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        };
        self.raw.extend_from_slice(&chunk[..read]);
        self.end_of_stream = read == 0;
        let before = self.text.len();
        let consumed = self
            .charset
            .decode(&self.raw, self.end_of_stream, &mut self.text);
        self.raw.drain(..consumed);
        Ok(read > 0 || self.text.len() > before)
    }
}

impl StreamFormatReader<String> for TextLineReader {
    /// `BufferedReader.readLine`.
    fn read(&mut self) -> io::Result<Option<String>> {
        if self.stream.is_none() {
            return Err(io::Error::other("Stream closed"));
        }
        let mut shift = 0;
        if self.skip_lf {
            while self.start == self.text.len() {
                if !self.fill(&mut shift)? {
                    return Ok(None);
                }
            }
            if self.text.as_bytes()[self.start] == b'\n' {
                self.start += 1;
            }
            self.skip_lf = false;
        }
        let mut scanned = self.start;
        loop {
            if let Some(offset) = self.text.as_bytes()[scanned..]
                .iter()
                .position(|&byte| byte == b'\n' || byte == b'\r')
            {
                let end = scanned + offset;
                let line = self.text[self.start..end].to_owned();
                self.skip_lf = self.text.as_bytes()[end] == b'\r';
                self.start = end + 1;
                return Ok(Some(line));
            }
            scanned = self.text.len();
            let mut shift = 0;
            let progressed = self.fill(&mut shift)?;
            scanned -= shift;
            if !progressed {
                if self.start == self.text.len() {
                    return Ok(None);
                }
                let line = self.text[self.start..].to_owned();
                self.start = self.text.len();
                return Ok(Some(line));
            }
        }
    }
}

impl Closeable for TextLineReader {
    /// Closes the stream, as `BufferedReader.close` does; a read afterwards fails.
    fn close(&mut self) -> io::Result<()> {
        self.stream = None;
        Ok(())
    }
}
