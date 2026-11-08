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
// Modified for Koral from Apache Commons Text StringEscapeUtils.unescapeJava (1.13.0), which
// flink-csv calls on the field delimiter.

//! `StringEscapeUtils.unescapeJava`: octal, unicode, control-character and quote escapes.

use crate::java_text::JavaError;
use koral_table_factory::big_decimal::character_digit;

fn illegal_argument(message: String) -> JavaError {
    JavaError::new("java.lang.IllegalArgumentException", message)
}

/// `Character.digit(char, 16)`.
fn digit16(unit: u16) -> Option<u32> {
    if let Some(d) = character_digit(unit) {
        return Some(d);
    }
    match unit {
        0x41..=0x46 => Some(u32::from(unit) - 0x41 + 10),
        0x61..=0x66 => Some(u32::from(unit) - 0x61 + 10),
        0xFF21..=0xFF26 => Some(u32::from(unit) - 0xFF21 + 10),
        0xFF41..=0xFF46 => Some(u32::from(unit) - 0xFF41 + 10),
        _ => None,
    }
}

/// `Integer.parseInt(s, 16)` over four units; `None` where Java throws.
fn parse_hex4(units: &[u16]) -> Option<i32> {
    let mut i = 0;
    let mut negative = false;
    if units[0] == u16::from(b'-') || units[0] == u16::from(b'+') {
        negative = units[0] == u16::from(b'-');
        i = 1;
        if units.len() == 1 {
            return None;
        }
    }
    let mut value: i64 = 0;
    while i < units.len() {
        value = value * 16 + i64::from(digit16(units[i])?);
        i += 1;
    }
    Some(if negative { -value } else { value } as i32)
}

fn is_octal(u: u16) -> bool {
    (u16::from(b'0')..=u16::from(b'7')).contains(&u)
}

/// `StringEscapeUtils.unescapeJava`.
pub fn unescape_java(input: &str) -> Result<String, JavaError> {
    let u: Vec<u16> = input.encode_utf16().collect();
    let len = u.len();
    let mut out: Vec<u16> = Vec::with_capacity(len);
    let mut pos = 0usize;
    let backslash = u16::from(b'\\');
    while pos < len {
        // OctalUnescaper
        if u[pos] == backslash && pos + 1 < len && is_octal(u[pos + 1]) {
            let start = pos + 1;
            let mut end = pos + 2;
            if end < len && is_octal(u[end]) {
                end += 1;
                if u[start] <= u16::from(b'3') && end < len && is_octal(u[end]) {
                    end += 1;
                }
            }
            let text: String = String::from_utf16_lossy(&u[start..end]);
            out.push(u16::from_str_radix(&text, 8).expect("octal digits"));
            pos = end;
            continue;
        }
        // UnicodeUnescaper
        if u[pos] == backslash && pos + 1 < len && u[pos + 1] == u16::from(b'u') {
            let mut i = pos + 2;
            while i < len && u[i] == u16::from(b'u') {
                i += 1;
            }
            if i < len && u[i] == u16::from(b'+') {
                i += 1;
            }
            if i + 4 <= len {
                let unit = &u[i..i + 4];
                match parse_hex4(unit) {
                    Some(v) => out.push(v as u16),
                    None => {
                        return Err(illegal_argument(format!(
                            "Unable to parse unicode value: {}",
                            String::from_utf16_lossy(unit)
                        )));
                    }
                }
                pos = i + 4;
                continue;
            }
            return Err(illegal_argument(format!(
                "Less than 4 hex digits in unicode value: '{}' due to end of CharSequence",
                String::from_utf16_lossy(&u[pos..])
            )));
        }
        // LookupTranslator: control characters, then backslash, quotes
        if u[pos] == backslash && pos + 1 < len {
            let replacement = match u[pos + 1] {
                0x62 => Some(0x08u16),
                0x6E => Some(0x0A),
                0x74 => Some(0x09),
                0x66 => Some(0x0C),
                0x72 => Some(0x0D),
                0x5C => Some(0x5C),
                0x22 => Some(0x22),
                0x27 => Some(0x27),
                _ => None,
            };
            if let Some(r) = replacement {
                out.push(r);
                pos += 2;
                continue;
            }
        }
        if u[pos] == backslash {
            // The lookup also maps a lone backslash to nothing.
            pos += 1;
            continue;
        }
        out.push(u[pos]);
        pos += 1;
    }
    Ok(String::from_utf16_lossy(&out))
}
