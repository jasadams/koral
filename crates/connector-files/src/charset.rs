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
// Modified for Koral from flink-connector-files reader/TextLineInputFormat.java and the
// OpenJDK 25 charset decoders at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The character sets of the text formats, with Java's `Charset.forName` names and the decoder
//! rules of OpenJDK 25.

/// The character sets the text formats of this crate support: UTF-8, US-ASCII and ISO-8859-1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Charset {
    Utf8,
    UsAscii,
    Iso8859_1,
}

impl Charset {
    /// `Charset.forName` for the three supported sets: the canonical name and every alias of
    /// OpenJDK 25, compared ignoring ASCII case.
    pub(crate) fn for_name(name: &str) -> Option<Self> {
        const UTF8: [&str; 3] = ["utf-8", "utf8", "unicode-1-1-utf-8"];
        const ASCII: [&str; 14] = [
            "us-ascii",
            "646",
            "ansi_x3.4-1968",
            "ansi_x3.4-1986",
            "ascii",
            "ibm367",
            "iso646-us",
            "iso_646.irv:1991",
            "ascii7",
            "cp367",
            "csascii",
            "iso-ir-6",
            "iso_646.irv:1983",
            "us",
        ];
        const LATIN1: [&str; 15] = [
            "iso-8859-1",
            "819",
            "8859_1",
            "ibm-819",
            "ibm819",
            "iso8859-1",
            "iso8859_1",
            "iso_8859-1",
            "iso_8859-1:1987",
            "iso_8859_1",
            "cp819",
            "csisolatin1",
            "iso-ir-100",
            "l1",
            "latin1",
        ];
        let lower = name.to_ascii_lowercase();
        if UTF8.contains(&lower.as_str()) {
            Some(Self::Utf8)
        } else if ASCII.contains(&lower.as_str()) {
            Some(Self::UsAscii)
        } else if LATIN1.contains(&lower.as_str()) {
            Some(Self::Iso8859_1)
        } else {
            None
        }
    }

    /// `String.getBytes(charset)`: a character the set cannot hold, which for a supplementary
    /// character is its surrogate pair, becomes the replacement byte `?`.
    pub(crate) fn encode(self, text: &str) -> Vec<u8> {
        match self {
            Self::Utf8 => text.as_bytes().to_vec(),
            Self::UsAscii => text
                .chars()
                .map(|c| {
                    u8::try_from(u32::from(c))
                        .ok()
                        .filter(u8::is_ascii)
                        .unwrap_or(b'?')
                })
                .collect(),
            Self::Iso8859_1 => text
                .chars()
                .map(|c| u8::try_from(u32::from(c)).unwrap_or(b'?'))
                .collect(),
        }
    }

    /// Decodes as many complete characters of `bytes` as the character set's decoder would,
    /// appending them to `out`, and returns the number of bytes consumed. Malformed input is
    /// replaced with U+FFFD. Bytes at the end that may still be the start of a character are
    /// left unconsumed unless `end_of_input`, when they are one malformed sequence, as
    /// `CharsetDecoder.decode` treats them.
    pub(crate) fn decode(self, bytes: &[u8], end_of_input: bool, out: &mut String) -> usize {
        match self {
            Self::UsAscii => {
                out.extend(bytes.iter().map(|&byte| {
                    if byte < 0x80 {
                        char::from(byte)
                    } else {
                        '\u{FFFD}'
                    }
                }));
                bytes.len()
            }
            Self::Iso8859_1 => {
                out.extend(bytes.iter().map(|&byte| char::from(byte)));
                bytes.len()
            }
            Self::Utf8 => decode_utf8(bytes, end_of_input, out),
        }
    }
}

fn is_not_continuation(byte: u8) -> bool {
    byte & 0xC0 != 0x80
}

/// The UTF-8 decoder of OpenJDK (`sun.nio.cs.UTF_8`), with its rules for how many bytes one
/// malformed sequence spans.
/// `new String(bytes, StandardCharsets.UTF_8)`: the text of a whole byte array, malformed input
/// replaced by U+FFFD with the JDK decoder's rules (a CESU-8 surrogate is one replacement, not
/// three).
pub fn decode_utf8_like_java(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    decode_utf8(bytes, true, &mut out);
    out
}

fn decode_utf8(bytes: &[u8], end_of_input: bool, out: &mut String) -> usize {
    let mut position = 0;
    while position < bytes.len() {
        let remaining = bytes.len() - position;
        let b1 = bytes[position];
        // Ok(bytes consumed by a character) or Err(Some(bytes of a malformed sequence)), or
        // Err(None) for a sequence that needs more input.
        let outcome: Result<(char, usize), Option<usize>> = if b1 < 0x80 {
            Ok((char::from(b1), 1))
        } else if (0xC2..=0xDF).contains(&b1) {
            if remaining < 2 {
                Err(None)
            } else {
                let b2 = bytes[position + 1];
                if is_not_continuation(b2) {
                    Err(Some(1))
                } else {
                    let code = (u32::from(b1 & 0x1F) << 6) | u32::from(b2 & 0x3F);
                    Ok((char::from_u32(code).unwrap_or('\u{FFFD}'), 2))
                }
            }
        } else if (0xE0..=0xEF).contains(&b1) {
            let malformed_3_2 =
                |b2: u8| (b1 == 0xE0 && (b2 & 0xE0) == 0x80) || is_not_continuation(b2);
            if remaining < 3 {
                if remaining > 1 && malformed_3_2(bytes[position + 1]) {
                    Err(Some(1))
                } else {
                    Err(None)
                }
            } else {
                let (b2, b3) = (bytes[position + 1], bytes[position + 2]);
                if malformed_3_2(b2) || is_not_continuation(b3) {
                    // malformedN(3)
                    Err(Some(
                        if (b1 == 0xE0 && (b2 & 0xE0) == 0x80) || is_not_continuation(b2) {
                            1
                        } else {
                            2
                        },
                    ))
                } else {
                    let code = (u32::from(b1 & 0x0F) << 12)
                        | (u32::from(b2 & 0x3F) << 6)
                        | u32::from(b3 & 0x3F);
                    // A surrogate is malformed, three bytes long.
                    char::from_u32(code).map_or(Err(Some(3)), |c| Ok((c, 3)))
                }
            }
        } else if (0xF0..=0xF7).contains(&b1) {
            let malformed_4_2 = |b2: u8| {
                (b1 == 0xF0 && !(0x90..=0xBF).contains(&b2))
                    || (b1 == 0xF4 && (b2 & 0xF0) != 0x80)
                    || is_not_continuation(b2)
            };
            if remaining < 4 {
                if b1 > 0xF4 || (remaining > 1 && malformed_4_2(bytes[position + 1])) {
                    Err(Some(1))
                } else if remaining > 2 && is_not_continuation(bytes[position + 2]) {
                    Err(Some(2))
                } else {
                    Err(None)
                }
            } else {
                let (b2, b3, b4) = (
                    bytes[position + 1],
                    bytes[position + 2],
                    bytes[position + 3],
                );
                let code = (u32::from(b1 & 0x07) << 18)
                    | (u32::from(b2 & 0x3F) << 12)
                    | (u32::from(b3 & 0x3F) << 6)
                    | u32::from(b4 & 0x3F);
                let malformed = is_not_continuation(b2)
                    || is_not_continuation(b3)
                    || is_not_continuation(b4)
                    || !(0x1_0000..=0x10_FFFF).contains(&code);
                if malformed {
                    // malformedN(4)
                    Err(Some(
                        if b1 > 0xF4
                            || (b1 == 0xF0 && !(0x90..=0xBF).contains(&b2))
                            || (b1 == 0xF4 && (b2 & 0xF0) != 0x80)
                            || is_not_continuation(b2)
                        {
                            1
                        } else if is_not_continuation(b3) {
                            2
                        } else {
                            3
                        },
                    ))
                } else {
                    Ok((char::from_u32(code).unwrap_or('\u{FFFD}'), 4))
                }
            }
        } else {
            Err(Some(1))
        };
        match outcome {
            Ok((character, length)) => {
                out.push(character);
                position += length;
            }
            Err(Some(length)) => {
                out.push('\u{FFFD}');
                position += length;
            }
            Err(None) => {
                if end_of_input {
                    out.push('\u{FFFD}');
                    position = bytes.len();
                }
                break;
            }
        }
    }
    position
}
