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
// Ported from flink-connector-files src/test/.../FileSourceTextLinesITCase.java (the line reading) at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! `TextLineInputFormat` and the final methods of `SimpleStreamFormat`.
//!
//! Flink has no unit test for the line reader; its integration test reads lines through
//! the whole source. The expectations here are the behaviour of Java's
//! `BufferedReader.readLine` over an `InputStreamReader`.

mod support;

use koral_connector_api::config::Configuration;
use koral_connector_api::config::MemorySize;
use koral_connector_api::fs::{FileSystem, FsDataInputStream, Path};
use koral_connector_files::{
    BulkFormat, FETCH_IO_SIZE, FileSourceSplit, StreamFormat, StreamFormatAdapter,
    StreamFormatReader, TextLineInputFormat,
};
use std::io;
use std::sync::Arc;
use support::TempDir;

fn open(dir: &TempDir, content: &[u8]) -> (Box<dyn FsDataInputStream>, i64) {
    let file = dir.join("input");
    std::fs::write(&file, content).unwrap();
    let path = Path::from_local_file(&file).unwrap();
    let fs = <dyn FileSystem>::get_local_file_system();
    (fs.open(&path).unwrap(), content.len() as i64)
}

fn reader_for(
    format: &TextLineInputFormat,
    dir: &TempDir,
    content: &[u8],
) -> io::Result<Box<dyn StreamFormatReader<String>>> {
    let (stream, len) = open(dir, content);
    StreamFormat::create_reader(format, &Configuration::new(), stream, len, len)
}

fn read_lines_with(format: &TextLineInputFormat, content: &[u8]) -> Vec<String> {
    let dir = TempDir::new("lines");
    let mut reader = reader_for(format, &dir, content).unwrap();
    let mut lines = Vec::new();
    while let Some(line) = reader.read().unwrap() {
        lines.push(line);
    }
    // Once ended, the reader keeps reporting the end.
    assert_eq!(reader.read().unwrap(), None);
    lines
}

fn read_lines(content: &[u8]) -> Vec<String> {
    read_lines_with(&TextLineInputFormat::new(), content)
}

#[test]
fn lines_end_with_line_feed_carriage_return_or_both() {
    assert_eq!(read_lines(b"a\nb\rc\r\nd"), ["a", "b", "c", "d"]);
    assert_eq!(read_lines(b"a\n\nb"), ["a", "", "b"]);
    assert_eq!(read_lines(b"a\r\rb"), ["a", "", "b"]);
    assert_eq!(read_lines(b"a\n\rb"), ["a", "", "b"]);
    assert_eq!(read_lines(b"a\r\n\r\nb"), ["a", "", "b"]);
}

#[test]
fn the_last_line_needs_no_terminator_and_an_empty_tail_is_not_a_line() {
    assert_eq!(read_lines(b"a\nb"), ["a", "b"]);
    assert_eq!(read_lines(b"a\nb\n"), ["a", "b"]);
    assert_eq!(read_lines(b"a\nb\r\n"), ["a", "b"]);
    assert_eq!(read_lines(b"a\n\n"), ["a", ""]);
}

#[test]
fn an_empty_file_and_a_lone_terminator() {
    assert!(read_lines(b"").is_empty());
    assert_eq!(read_lines(b"\n"), [""]);
    assert_eq!(read_lines(b"\r"), [""]);
    assert_eq!(read_lines(b"\r\n"), [""]);
}

#[test]
fn multi_byte_characters_survive_the_decoding() {
    assert_eq!(
        read_lines("h\u{e9}llo\n\u{4e2d}\u{6587}\n\u{1f600}".as_bytes()),
        ["h\u{e9}llo", "\u{4e2d}\u{6587}", "\u{1f600}"]
    );
}

#[test]
fn malformed_utf8_is_replaced() {
    assert_eq!(
        read_lines(b"ok\xff\nbad\xc3"),
        ["ok\u{FFFD}", "bad\u{FFFD}"]
    );
}

#[test]
fn lines_across_the_read_size_are_not_split() {
    // The reader fills 8192 bytes at a time.
    let long = "x".repeat(20_000);
    let content = format!("{long}\nshort\n{long}");
    assert_eq!(
        read_lines(content.as_bytes()),
        [long.clone(), "short".to_owned(), long]
    );
}

#[test]
fn a_carriage_return_line_feed_pair_across_the_read_size_is_one_terminator() {
    for padding in [8190, 8191, 8192] {
        let mut content = "a".repeat(padding - 1).into_bytes();
        content.extend_from_slice(b"\r\nnext\r\nlast");
        let lines = read_lines(&content);
        assert_eq!(lines.len(), 3, "{padding}");
        assert_eq!(lines[1], "next", "{padding}");
        assert_eq!(lines[2], "last", "{padding}");
    }
}

#[test]
fn a_multi_byte_character_across_the_read_size_is_decoded_whole() {
    for padding in [8190, 8191, 8192] {
        let content = format!("{}\u{4e2d}\u{6587}\nend", "a".repeat(padding - 1));
        let lines = read_lines(content.as_bytes());
        assert_eq!(
            lines,
            [
                format!("{}\u{4e2d}\u{6587}", "a".repeat(padding - 1)),
                "end".to_owned()
            ],
            "{padding}"
        );
    }
}

#[test]
fn other_character_sets_are_decoded() {
    let latin1 = TextLineInputFormat::with_charset("ISO-8859-1");
    assert_eq!(
        read_lines_with(&latin1, b"caf\xe9\nna\xefve"),
        ["caf\u{e9}", "na\u{ef}ve"]
    );
    for name in ["latin1", "iso8859_1", "ISO_8859-1"] {
        assert_eq!(
            read_lines_with(&TextLineInputFormat::with_charset(name), b"\xe9"),
            ["\u{e9}"],
            "{name}"
        );
    }
    let ascii = TextLineInputFormat::with_charset("us-ascii");
    assert_eq!(read_lines_with(&ascii, b"ab\xe9c"), ["ab\u{FFFD}c"]);
    let utf8 = TextLineInputFormat::with_charset("utf8");
    assert_eq!(read_lines_with(&utf8, "\u{e9}".as_bytes()), ["\u{e9}"]);
    assert_eq!(TextLineInputFormat::DEFAULT_CHARSET_NAME, "UTF-8");
}

#[test]
fn an_unknown_character_set_fails_when_the_reader_is_created() {
    let dir = TempDir::new("charset");
    let format = TextLineInputFormat::with_charset("EBCDIC-NOPE");
    let error = reader_for(&format, &dir, b"x").err().unwrap();
    assert_eq!(error.to_string(), "EBCDIC-NOPE");
}

// ---- SimpleStreamFormat ----

#[test]
fn the_text_format_is_not_splittable() {
    assert!(!StreamFormat::<String>::is_splittable(
        &TextLineInputFormat::new()
    ));
}

#[test]
fn a_simple_format_refuses_a_split_that_is_not_the_whole_file() {
    let dir = TempDir::new("split");
    let (stream, len) = open(&dir, b"abc\ndef\n");
    let error = StreamFormat::create_reader(
        &TextLineInputFormat::new(),
        &Configuration::new(),
        stream,
        len,
        len - 1,
    )
    .err()
    .unwrap();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(
        error.to_string(),
        "SimpleStreamFormat is not splittable, but found split end (7) different from file length (8)"
    );
}

#[test]
fn a_simple_format_refuses_a_stream_that_does_not_start_at_zero() {
    let dir = TempDir::new("pos");
    let (mut stream, len) = open(&dir, b"abc\ndef\n");
    stream.seek(3).unwrap();
    let error = StreamFormat::create_reader(
        &TextLineInputFormat::new(),
        &Configuration::new(),
        stream,
        len,
        len,
    )
    .err()
    .unwrap();
    assert_eq!(
        error.to_string(),
        "SimpleStreamFormat is not splittable, but found non-zero stream position (3)"
    );
}

#[test]
fn a_restored_simple_format_reads_from_the_restored_offset() {
    let dir = TempDir::new("restore");
    let (stream, len) = open(&dir, b"abc\ndef\nghi\n");
    let mut reader = StreamFormat::restore_reader(
        &TextLineInputFormat::new(),
        &Configuration::new(),
        stream,
        4,
        len,
        len,
    )
    .unwrap();
    assert_eq!(reader.read().unwrap().as_deref(), Some("def"));
    assert_eq!(reader.get_checkpointed_position(), None);

    let (stream, len) = open(&dir, b"abc\n");
    let error = StreamFormat::restore_reader(
        &TextLineInputFormat::new(),
        &Configuration::new(),
        stream,
        0,
        len,
        len + 1,
    )
    .err()
    .unwrap();
    assert!(error.to_string().contains("different from file length"));
}

#[test]
fn batches_follow_the_bytes_requested_of_the_stream() {
    // The adapter ends a batch once the stream was asked for the fetch size, and the line
    // reader asks for 8192 bytes at a time, so the records of a batch are the lines of the
    // reads it caused. 3000 lines of eight bytes: the first batch spans two reads (the line
    // after the second read ends it), the second the rest.
    let dir = TempDir::new("batches");
    let file = dir.join("lines");
    std::fs::write(&file, "0123456\n".repeat(3000)).unwrap();
    let mut config = Configuration::new();
    config.set(&FETCH_IO_SIZE, MemorySize::new(10_000)).unwrap();
    let adapter = StreamFormatAdapter::new(Arc::new(TextLineInputFormat::new()));
    let split = FileSourceSplit::new(
        "s",
        Path::from_local_file(&file).unwrap(),
        0,
        24_000,
        0,
        24_000,
    );
    let mut reader = adapter.create_reader(&config, &split).unwrap();
    let mut batch_sizes = Vec::new();
    while let Some(mut batch) = reader.read_batch().unwrap() {
        let mut count = 0;
        while batch.next().is_some() {
            count += 1;
        }
        batch_sizes.push(count);
    }
    assert_eq!(batch_sizes, [1025, 1975]);
}

// ---------------------------------------------------------------------------
// Against Java's decoders
// ---------------------------------------------------------------------------

/// `charset<TAB>hex of a file<TAB>[lines]`, the lines `BufferedReader.readLine` returns over
/// an `InputStreamReader` of that charset on OpenJDK 25, each as the hex of its UTF-16 units.
const TEXT_LINES: &str = include_str!("fixtures/text_lines.txt");
const TEXT_LINE_CASES: usize = 1811;

/// A stream that returns at most `limit` bytes per read.
struct ShortReads {
    bytes: Vec<u8>,
    position: usize,
    limit: usize,
}

impl std::io::Read for ShortReads {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = buffer
            .len()
            .min(self.limit)
            .min(self.bytes.len() - self.position);
        buffer[..count].copy_from_slice(&self.bytes[self.position..self.position + count]);
        self.position += count;
        Ok(count)
    }
}

impl FsDataInputStream for ShortReads {
    fn seek(&mut self, desired: u64) -> io::Result<()> {
        self.position = desired as usize;
        Ok(())
    }

    fn get_pos(&mut self) -> io::Result<u64> {
        Ok(self.position as u64)
    }
}

fn lines_of(format: &TextLineInputFormat, bytes: &[u8], limit: usize) -> io::Result<String> {
    let stream = Box::new(ShortReads {
        bytes: bytes.to_vec(),
        position: 0,
        limit,
    });
    let len = bytes.len() as i64;
    let mut reader = StreamFormat::create_reader(format, &Configuration::new(), stream, len, len)?;
    let mut out = Vec::new();
    while let Some(line) = reader.read()? {
        out.push(
            line.encode_utf16()
                .map(|unit| format!("{unit:04x}"))
                .collect::<String>(),
        );
    }
    Ok(format!("[{}]", out.join(",")))
}

#[test]
fn lines_agree_with_java_decoders_however_the_reads_are_cut() {
    let mut count = 0;
    for line in TEXT_LINES.lines() {
        let fields: Vec<&str> = line.split('\t').collect();
        let bytes: Vec<u8> = (0..fields[1].len() / 2)
            .map(|i| u8::from_str_radix(&fields[1][2 * i..2 * i + 2], 16).unwrap())
            .collect();
        let format = TextLineInputFormat::with_charset(fields[0]);
        for limit in [8192, 3, 1] {
            assert_eq!(
                lines_of(&format, &bytes, limit).unwrap(),
                fields[2],
                "{} {} read {limit} at a time",
                fields[0],
                fields[1]
            );
        }
        count += 1;
    }
    assert_eq!(count, TEXT_LINE_CASES);
}

#[test]
fn a_malformed_surrogate_sequence_is_one_replacement_like_java() {
    let format = TextLineInputFormat::new();
    // ED A0 80 encodes a surrogate: one malformed sequence of three bytes in the JDK.
    assert_eq!(
        lines_of(&format, &[0xED, 0xA0, 0x80], 8192).unwrap(),
        "[fffd]"
    );
    assert_eq!(lines_of(&format, &[0xED, 0xA0], 8192).unwrap(), "[fffd]");
    // A truncated character at the end of the file is one replacement.
    assert_eq!(
        lines_of(&format, &[0x41, 0xE4, 0xB8], 8192).unwrap(),
        "[0041fffd]"
    );
    // F5 to F7 never start a character: each such byte at the end is one replacement.
    assert_eq!(
        lines_of(&format, &[0xF7, 0x98], 8192).unwrap(),
        "[fffdfffd]"
    );
    // The decoder looks past a line end: F5 80 80 0A is three one-byte sequences.
    assert_eq!(
        lines_of(&format, &[0xF5, 0x80, 0x80, 0x0A], 8192).unwrap(),
        "[fffdfffdfffd]"
    );
}

#[test]
fn every_alias_java_knows_for_the_three_charsets_is_accepted_in_any_case() {
    // `Charset.aliases()` and `name()` on OpenJDK 25.
    let sets: [(&[&str], &str); 3] = [
        (
            &[
                "US-ASCII",
                "646",
                "ANSI_X3.4-1968",
                "ANSI_X3.4-1986",
                "ASCII",
                "IBM367",
                "ISO646-US",
                "ISO_646.irv:1991",
                "ascii7",
                "cp367",
                "csASCII",
                "iso-ir-6",
                "iso_646.irv:1983",
                "us",
            ],
            "[0041fffd]",
        ),
        (&["UTF-8", "UTF8", "unicode-1-1-utf-8"], "[0041fffd]"),
        (
            &[
                "ISO-8859-1",
                "819",
                "8859_1",
                "IBM-819",
                "IBM819",
                "ISO8859-1",
                "ISO8859_1",
                "ISO_8859-1",
                "ISO_8859-1:1987",
                "ISO_8859_1",
                "cp819",
                "csISOLatin1",
                "iso-ir-100",
                "l1",
                "latin1",
            ],
            "[004100e9]",
        ),
    ];
    for (names, expected) in sets {
        for name in names {
            for variant in [name.to_string(), name.to_uppercase(), name.to_lowercase()] {
                let format = TextLineInputFormat::with_charset(variant.clone());
                assert_eq!(
                    lines_of(&format, &[0x41, 0xE9], 8192).unwrap(),
                    expected,
                    "{variant}"
                );
            }
        }
    }
}

#[test]
fn a_charset_name_that_is_not_supported_fails_with_the_name_as_java_does() {
    // Java's `InputStreamReader` throws `UnsupportedEncodingException(name)` for a name it does
    // not know, one that is not a legal charset name and an empty one. These sets exist in
    // Java but not here.
    for name in [
        "nope",
        "ab cd",
        "",
        "UTF_8",
        "UTF-16",
        "windows-1252",
        "ISO-8859-15",
        "é",
    ] {
        let format = TextLineInputFormat::with_charset(name);
        let error = lines_of(&format, b"x", 8192).unwrap_err();
        assert_eq!(error.to_string(), name, "{name:?}");
    }
}

#[test]
fn a_closed_reader_releases_its_stream_and_cannot_read() {
    let dir = TempDir::new("closed");
    let mut reader = reader_for(&TextLineInputFormat::new(), &dir, b"a\nb\n").unwrap();
    assert_eq!(reader.read().unwrap().as_deref(), Some("a"));
    reader.close().unwrap();
    assert_eq!(reader.read().unwrap_err().to_string(), "Stream closed");
    reader.close().unwrap();
}
