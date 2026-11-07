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

//! `DataOutputSerializer` / `DataInputDeserializer` against the bytes of the JDK's
//! `DataOutputStream.writeUTF` and Flink's `StringValue.writeString` (OpenJDK 25).

use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use std::io::ErrorKind;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// (string, writeUTF bytes, StringValue.writeString bytes)
const STRINGS: &[(&str, &str, &str)] = &[
    ("", "0000", "01"),
    ("a", "000161", "0261"),
    ("hello", "000568656c6c6f", "0668656c6c6f"),
    ("\u{e9}", "0002c3a9", "02e901"),
    ("\u{4e2d}\u{6587}", "0006e4b8ade69687", "03ad9c0187cb01"),
    ("\0x", "0003c08078", "030078"),
    ("\u{1f600}", "0006eda0bdedb880", "03bdb00380bc03"),
    (
        "/data/in.txt",
        "000c2f646174612f696e2e747874",
        "0d2f646174612f696e2e747874",
    ),
];

#[test]
fn write_utf_matches_the_jdk_and_reads_back() {
    for (text, utf, _) in STRINGS {
        let mut out = DataOutputSerializer::new();
        out.write_utf(text).unwrap();
        assert_eq!(hex(out.as_slice()), *utf, "{text:?}");
        let mut input = DataInputDeserializer::new(out.as_slice());
        assert_eq!(input.read_utf().unwrap(), *text);
        assert_eq!(input.available(), 0);
    }
}

#[test]
fn write_string_matches_string_value_and_reads_back() {
    for (text, _, string) in STRINGS {
        let mut out = DataOutputSerializer::new();
        out.write_string(text);
        assert_eq!(hex(out.as_slice()), *string, "{text:?}");
        let mut input = DataInputDeserializer::new(out.as_slice());
        assert_eq!(input.read_string().unwrap(), *text);
        assert_eq!(input.available(), 0);
    }
    let long = "x".repeat(200);
    let mut out = DataOutputSerializer::new();
    out.write_string(&long);
    assert_eq!(&hex(out.as_slice())[..6], "c90178");
    assert_eq!(
        DataInputDeserializer::new(out.as_slice())
            .read_string()
            .unwrap(),
        long
    );
}

#[test]
fn nullable_strings_carry_a_presence_flag() {
    let mut out = DataOutputSerializer::new();
    out.write_nullable_string(Some("ab"));
    out.write_nullable_string(None);
    assert_eq!(hex(out.as_slice()), "010361620".to_owned() + "0");
    let mut input = DataInputDeserializer::new(out.as_slice());
    assert_eq!(input.read_nullable_string().unwrap().as_deref(), Some("ab"));
    assert_eq!(input.read_nullable_string().unwrap(), None);
}

#[test]
fn primitives_are_big_endian() {
    let mut out = DataOutputSerializer::new();
    out.write_boolean(true);
    out.write_byte(0xFE);
    out.write_short(-2);
    out.write_int(0x0102_0304);
    out.write_long(-3);
    out.write(&[9, 8]);
    assert_eq!(out.length(), 1 + 1 + 2 + 4 + 8 + 2);
    assert_eq!(hex(out.as_slice()), "01fefffe01020304fffffffffffffffd0908");
    let mut input = DataInputDeserializer::new(out.as_slice());
    assert!(input.read_boolean().unwrap());
    assert_eq!(input.read_byte().unwrap(), -2);
    assert_eq!(input.read_short().unwrap(), -2);
    assert_eq!(input.read_int().unwrap(), 0x0102_0304);
    assert_eq!(input.read_long().unwrap(), -3);
    assert_eq!(input.read_fully(2).unwrap(), vec![9, 8]);
    assert_eq!(input.available(), 0);
    out.clear();
    assert_eq!(out.length(), 0);
}

#[test]
fn unsigned_reads_do_not_sign_extend() {
    let mut input = DataInputDeserializer::new(&[0xFF, 0xFF, 0xFF]);
    assert_eq!(input.read_unsigned_byte().unwrap(), 255);
    assert_eq!(input.read_unsigned_short().unwrap(), 65535);
}

#[test]
fn write_utf_rejects_an_encoding_over_65535_bytes() {
    let mut out = DataOutputSerializer::new();
    out.write_utf(&"x".repeat(65535)).unwrap();
    assert_eq!(out.length(), 2 + 65535);
    let mut out = DataOutputSerializer::new();
    let error = out.write_utf(&"x".repeat(65536)).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert!(
        error
            .to_string()
            .contains("Encoded string is too long: 65536")
    );
    assert_eq!(out.length(), 0);
}

#[test]
fn reading_past_the_end_is_an_end_of_file() {
    for read in [
        |input: &mut DataInputDeserializer<'_>| input.read_int().map(drop),
        |input: &mut DataInputDeserializer<'_>| input.read_long().map(drop),
        |input: &mut DataInputDeserializer<'_>| input.read_utf().map(drop),
        |input: &mut DataInputDeserializer<'_>| input.read_string().map(drop),
        |input: &mut DataInputDeserializer<'_>| input.read_fully(5).map(drop),
    ] {
        let mut input = DataInputDeserializer::new(&[5, 3, 1]);
        assert_eq!(
            read(&mut input).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    }
    assert_eq!(
        DataInputDeserializer::new(&[])
            .read_boolean()
            .unwrap_err()
            .kind(),
        ErrorKind::UnexpectedEof
    );
}

#[test]
fn malformed_utf_is_rejected() {
    for bytes in [
        vec![0, 1, 0x80],             // a continuation byte alone
        vec![0, 1, 0xC3],             // a two byte form cut off
        vec![0, 2, 0xC3, 0x41],       // a bad continuation byte
        vec![0, 2, 0xE4, 0xB8],       // a three byte form cut off
        vec![0, 3, 0xE4, 0x41, 0x80], // a bad continuation byte
    ] {
        let error = DataInputDeserializer::new(&bytes).read_utf().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{bytes:?}");
        assert!(error.to_string().contains("UTFDataFormatException"));
    }
}

#[test]
fn an_unpaired_surrogate_cannot_become_a_rust_string() {
    // A lone high surrogate U+D83D in modified UTF-8.
    let bytes = [0, 3, 0xED, 0xA0, 0xBD];
    assert_eq!(
        DataInputDeserializer::new(&bytes)
            .read_utf()
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn a_null_string_value_is_refused_where_a_string_is_required() {
    assert_eq!(
        DataInputDeserializer::new(&[0])
            .read_string()
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
}

/// Payloads of `readUTF` and what the logic of Flink's `DataInputDeserializer.readString`
/// does with them on OpenJDK 25: `hex<TAB>OK<TAB>code units`, `hex<TAB>ERR<TAB>message` or
/// `hex<TAB>SURROGATE` (an unpaired surrogate, which a Rust string cannot hold).
const UTF_CASES: &str = include_str!("fixtures/utf_cases.txt");
const UTF_CASE_COUNT: usize = 1209;

#[test]
fn read_utf_agrees_with_flink_on_valid_and_malformed_input() {
    let mut count = 0;
    for line in UTF_CASES.lines() {
        let fields: Vec<&str> = line.split('\t').collect();
        let payload: Vec<u8> = (0..fields[0].len() / 2)
            .map(|i| u8::from_str_radix(&fields[0][2 * i..2 * i + 2], 16).unwrap())
            .collect();
        let mut bytes = (payload.len() as u16).to_be_bytes().to_vec();
        bytes.extend_from_slice(&payload);
        let result = DataInputDeserializer::new(&bytes).read_utf();
        match fields[1] {
            "OK" => {
                let text = result.unwrap_or_else(|error| panic!("{}: {error}", fields[0]));
                let units: String = text
                    .encode_utf16()
                    .map(|unit| format!("{unit:04x}"))
                    .collect();
                assert_eq!(units, fields[2], "{}", fields[0]);
            }
            "ERR" => {
                let error = result.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::InvalidData, "{}", fields[0]);
                assert_eq!(
                    error.to_string(),
                    format!("UTFDataFormatException: {}", fields[2]),
                    "{}",
                    fields[0]
                );
            }
            _ => assert_eq!(
                result.unwrap_err().kind(),
                ErrorKind::InvalidData,
                "{}",
                fields[0]
            ),
        }
        count += 1;
    }
    assert_eq!(count, UTF_CASE_COUNT);
}

#[test]
fn malformed_utf_reports_the_byte_flink_reports() {
    for (payload, message) in [
        (vec![0xC3, 0x41], "malformed input around byte 2"),
        (vec![0x41, 0xC3, 0x41], "malformed input around byte 3"),
        (vec![0xE4, 0x41, 0x80], "malformed input around byte 2"),
        (
            vec![0x41, 0xE4, 0xB8, 0x41],
            "malformed input around byte 3",
        ),
        (vec![0x41, 0x80], "malformed input around byte 1"),
        (vec![0xF0], "malformed input around byte 0"),
        (vec![0xC3], "malformed input: partial character at end"),
        (
            vec![0xE4, 0xB8],
            "malformed input: partial character at end",
        ),
    ] {
        let mut bytes = (payload.len() as u16).to_be_bytes().to_vec();
        bytes.extend_from_slice(&payload);
        let error = DataInputDeserializer::new(&bytes).read_utf().unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("UTFDataFormatException: {message}"),
            "{payload:?}"
        );
    }
}

/// (string, length of the writeUTF bytes, head of them, length of the StringValue bytes,
/// head of them), from the JDK's `writeUTF` and Flink's `StringValue.writeString`.
#[test]
fn encodings_change_width_at_the_boundaries() {
    let cases: [(String, usize, &str, usize, &str); 12] = [
        ("\u{7f}".into(), 3, "00017f", 2, "027f"),
        ("\u{80}".into(), 4, "0002c280", 3, "028001"),
        ("\u{7ff}".into(), 4, "0002dfbf", 3, "02ff0f"),
        ("\u{800}".into(), 5, "0003e0a080", 3, "028010"),
        ("\u{ffff}".into(), 5, "0003efbfbf", 4, "02ffff03"),
        (
            "x".repeat(126),
            128,
            "007e787878787878",
            127,
            "7f78787878787878",
        ),
        (
            "x".repeat(127),
            129,
            "007f787878787878",
            129,
            "8001787878787878",
        ),
        (
            "x".repeat(128),
            130,
            "0080787878787878",
            130,
            "8101787878787878",
        ),
        (
            "x".repeat(16382),
            16384,
            "3ffe787878787878",
            16384,
            "ff7f787878787878",
        ),
        (
            "x".repeat(16383),
            16385,
            "3fff787878787878",
            16386,
            "8080017878787878",
        ),
        (
            "x".repeat(16384),
            16386,
            "4000787878787878",
            16387,
            "8180017878787878",
        ),
        (
            "\u{800}".repeat(200),
            602,
            "0258e0a080e0a080",
            402,
            "c901801080108010",
        ),
    ];
    for (text, utf_len, utf_head, value_len, value_head) in cases {
        let mut utf = DataOutputSerializer::new();
        utf.write_utf(&text).unwrap();
        assert_eq!(utf.length(), utf_len);
        assert_eq!(&hex(utf.as_slice())[..utf_head.len()], utf_head);
        assert_eq!(
            DataInputDeserializer::new(utf.as_slice())
                .read_utf()
                .unwrap(),
            text
        );
        let mut value = DataOutputSerializer::new();
        value.write_string(&text);
        assert_eq!(value.length(), value_len);
        assert_eq!(&hex(value.as_slice())[..value_head.len()], value_head);
        assert_eq!(
            DataInputDeserializer::new(value.as_slice())
                .read_string()
                .unwrap(),
            text
        );
    }
}

#[test]
fn a_variable_length_integer_wider_than_32_bits_shifts_modulo_32_like_java() {
    // Java shifts an int by the distance modulo 32: the last byte (1) lands at bit 42 % 32 = 10,
    // so the length is 1025 - 1 = 1024 units, far more than the input holds.
    let bytes = [0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01];
    let error = DataInputDeserializer::new(&bytes)
        .read_string()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
    // A continuation byte at bit 35 contributes (0x41 << 3): length 520.
    let bytes = [0x81, 0x80, 0x80, 0x80, 0x80, 0xC1, 0x00];
    let error = DataInputDeserializer::new(&bytes)
        .read_string()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
}

/// Streams handed to the logic of `StringValue.readString` on OpenJDK 25 and what it did:
/// `hex<TAB>OK<TAB>code units`, `NULL`, `EOF`, `SIOOBE` (a negative length) or `SURROGATE`.
const STRING_CASES: &str = include_str!("fixtures/string_cases.txt");
const STRING_CASE_COUNT: usize = 1432;

#[test]
fn read_string_agrees_with_flink_on_odd_lengths() {
    let mut count = 0;
    for line in STRING_CASES.lines() {
        let fields: Vec<&str> = line.split('\t').collect();
        let bytes: Vec<u8> = (0..fields[0].len() / 2)
            .map(|i| u8::from_str_radix(&fields[0][2 * i..2 * i + 2], 16).unwrap())
            .collect();
        let result = DataInputDeserializer::new(&bytes).read_string();
        match fields[1] {
            "OK" => {
                let text = result.unwrap_or_else(|error| panic!("{}: {error}", fields[0]));
                let units: String = text
                    .encode_utf16()
                    .map(|unit| format!("{unit:04x}"))
                    .collect();
                assert_eq!(units, fields[2], "{}", fields[0]);
            }
            "EOF" => assert_eq!(
                result.unwrap_err().kind(),
                ErrorKind::UnexpectedEof,
                "{}",
                fields[0]
            ),
            other => {
                let error = result.unwrap_err();
                assert_eq!(
                    error.kind(),
                    ErrorKind::InvalidData,
                    "{} {other}",
                    fields[0]
                );
                if other == "SIOOBE" {
                    assert!(
                        error
                            .to_string()
                            .starts_with("StringIndexOutOfBoundsException"),
                        "{}",
                        fields[0]
                    );
                }
                if other == "NULL" {
                    assert!(error.to_string().contains("null string"), "{}", fields[0]);
                }
            }
        }
        count += 1;
    }
    assert_eq!(count, STRING_CASE_COUNT);
}

#[test]
fn a_length_beyond_the_input_is_an_end_of_file() {
    // The varint 0x81 0x80 0x40 is 1 + (0x40 << 14): a million units, with none following.
    let error = DataInputDeserializer::new(&[0x81, 0x80, 0x40])
        .read_string()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
}
