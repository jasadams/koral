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
// Modified for Koral from flink-core configuration/
// StructuredOptionsSplitter.java and its tests StructuredOptionsSplitterTest.java
// and StructuredOptionsSplitterEscapeTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `StructuredOptionsSplitter`: quote-aware list splitting and escaping.

// Kept crate-private like Flink's package-private helper. The configuration
// model consumes it; unit tests cover it until that caller exists.
#![allow(dead_code)]

use super::{ConfigError, is_java_whitespace, java_trim};

/// Helper for splitting a string on a delimiter with quoting logic.
pub(crate) struct StructuredOptionsSplitter;

impl StructuredOptionsSplitter {
    /// Flink `splitEscaped`.
    pub fn split_escaped(string: &str, delimiter: char) -> Result<Vec<String>, ConfigError> {
        let tokens = tokenize(string, delimiter)?;
        process_tokens(tokens)
    }

    /// Flink `escapeWithSingleQuote`.
    pub fn escape_with_single_quote(string: &str, chars_to_escape: &[&str]) -> String {
        let escape = chars_to_escape.iter().any(|chars| string.contains(chars))
            || string.contains('"')
            || string.contains('\'');
        if escape {
            format!("'{}'", string.replace('\'', "''"))
        } else {
            string.to_owned()
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TokenType {
    DoubleQuoted,
    SingleQuoted,
    Unquoted,
    Delimiter,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Token {
    token_type: TokenType,
    string: String,
    position: usize,
}

fn process_tokens(tokens: Vec<Token>) -> Result<Vec<String>, ConfigError> {
    let mut splits = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        match token.token_type {
            TokenType::DoubleQuoted | TokenType::SingleQuoted => {
                if let Some(next) = tokens.get(index + 1)
                    && next.token_type != TokenType::Delimiter
                {
                    let illegal_position = next.position.saturating_sub(1);
                    return Err(ConfigError::new(format!(
                        "Could not split string. Illegal quoting at position: {illegal_position}"
                    )));
                }
                splits.push(token.string.clone());
            }
            TokenType::Unquoted => splits.push(token.string.clone()),
            TokenType::Delimiter => {
                if let Some(next) = tokens.get(index + 1)
                    && next.token_type == TokenType::Delimiter
                {
                    splits.push(String::new());
                }
            }
        }
    }
    Ok(splits)
}

fn tokenize(string: &str, delimiter: char) -> Result<Vec<Token>, ConfigError> {
    let chars: Vec<char> = string.chars().collect();
    // Java reports positions as UTF-16 code-unit indexes: an astral character counts
    // twice.
    let mut unit_offsets = Vec::with_capacity(chars.len());
    let mut units = 0;
    for character in &chars {
        unit_offsets.push(units);
        units += character.len_utf16();
    }
    let mut tokens = Vec::new();
    let mut cursor = 0;
    while cursor < chars.len() {
        let current = chars[cursor];
        let mut next = cursor + 1;
        let mut builder = String::new();
        if current == '\'' || current == '"' {
            let quote = current;
            let token_type = if quote == '\'' {
                TokenType::SingleQuoted
            } else {
                TokenType::DoubleQuoted
            };
            next = consume_in_quotes(&chars, quote, cursor, &mut builder)?;
            tokens.push(Token {
                token_type,
                string: builder,
                position: unit_offsets[cursor],
            });
        } else if current == delimiter {
            tokens.push(Token {
                token_type: TokenType::Delimiter,
                string: current.to_string(),
                position: unit_offsets[cursor],
            });
        } else if !is_java_whitespace(current) {
            next = consume_unquoted(&chars, delimiter, cursor, &mut builder);
            tokens.push(Token {
                token_type: TokenType::Unquoted,
                string: java_trim(&builder).to_owned(),
                position: unit_offsets[cursor],
            });
        }
        cursor = next;
    }
    Ok(tokens)
}

fn consume_in_quotes(
    chars: &[char],
    quote: char,
    cursor: usize,
    builder: &mut String,
) -> Result<usize, ConfigError> {
    let mut index = cursor + 1;
    while index < chars.len() {
        let character = chars[index];
        if character == quote {
            if index + 1 < chars.len() && chars[index + 1] == quote {
                builder.push(character);
                index += 2;
            } else {
                return Ok(index + 1);
            }
        } else {
            builder.push(character);
            index += 1;
        }
    }
    Err(ConfigError::new(
        "Could not split string. Quoting was not closed properly.",
    ))
}

fn consume_unquoted(chars: &[char], delimiter: char, cursor: usize, builder: &mut String) -> usize {
    let mut index = cursor;
    while index < chars.len() {
        let character = chars[index];
        if character == delimiter {
            return index;
        }
        builder.push(character);
        index += 1;
    }
    index
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structured_options_splitter_table() {
        let success = [
            ("'A;B';C", ';', vec!["A;B", "C"]),
            ("'A;B';'C'", ';', vec!["A;B", "C"]),
            ("A;B;C", ';', vec!["A", "B", "C"]),
            ("A;;B", ';', vec!["A", "", "B"]),
            ("A;;;B", ';', vec!["A", "", "", "B"]),
            (";A", ';', vec!["A"]),
            ("A;", ';', vec!["A"]),
            (";", ';', vec![]),
            (";;", ';', vec![""]),
            ("", ';', vec![]),
            ("'AB''D;B';C", ';', vec!["AB'D;B", "C"]),
            ("A'BD;B';C", ';', vec!["A'BD", "B'", "C"]),
            ("\"A;B\";C", ';', vec!["A;B", "C"]),
            ("\"A;B\";\"C\"", ';', vec!["A;B", "C"]),
            ("\"AB\"\"D;B\";C", ';', vec!["AB\"D;B", "C"]),
            ("A\"BD;B\";C", ';', vec!["A\"BD", "B\"", "C"]),
            ("'AB\"D';B;C", ';', vec!["AB\"D", "B", "C"]),
            ("'AB\"D;B';C", ';', vec!["AB\"D;B", "C"]),
            ("'AB\"''D;B';C", ';', vec!["AB\"'D;B", "C"]),
            ("\"AB'D\";B;C", ';', vec!["AB'D", "B", "C"]),
            ("\"AB'D;B\";C", ';', vec!["AB'D;B", "C"]),
            ("\"AB'\"\"D;B\";C", ';', vec!["AB'\"D;B", "C"]),
            ("'A,B',C", ',', vec!["A,B", "C"]),
            ("A,B,C", ',', vec!["A", "B", "C"]),
            ("   'A;B'    ;   C   ", ';', vec!["A;B", "C"]),
            ("   A;B    ;   C   ", ';', vec!["A", "B", "C"]),
            ("'A;B'    ;C A", ';', vec!["A;B", "C A"]),
            ("' A    ;B'    ;'   C'", ';', vec![" A    ;B", "   C"]),
            ("A  B ; C", ';', vec!["A  B", "C"]),
            ("\0;x", ';', vec!["", "x"]),
            ("\u{a0}'x';y", ';', vec!["\u{a0}'x'", "y"]),
            ("\u{2003}'x';y", ';', vec!["x", "y"]),
            ("\u{0085}'x';y", ';', vec!["\u{0085}'x'", "y"]),
            ("\u{001c}'x';y", ';', vec!["x", "y"]),
            ("'\u{a0}';y", ';', vec!["\u{a0}", "y"]),
        ];
        for (text, delimiter, expected) in success {
            assert_eq!(
                StructuredOptionsSplitter::split_escaped(text, delimiter).unwrap(),
                expected,
                "unexpected split for {text:?}"
            );
        }
        for (text, delimiter, message) in [
            (
                "'AB'D;B;C",
                ';',
                "Could not split string. Illegal quoting at position: 3",
            ),
            (
                "\"AB\"D;B;C",
                ';',
                "Could not split string. Illegal quoting at position: 3",
            ),
            (
                "'😀'x;y",
                ';',
                "Could not split string. Illegal quoting at position: 3",
            ),
            // The position counts UTF-16 units when the token after the quoted one is
            // itself quoted, and after a delimiter, not only inside one token.
            (
                "'😀' 'y';z",
                ';',
                "Could not split string. Illegal quoting at position: 4",
            ),
            (
                "😀;'x'y",
                ';',
                "Could not split string. Illegal quoting at position: 5",
            ),
            (
                "'A",
                ';',
                "Could not split string. Quoting was not closed properly.",
            ),
            (
                "C;'",
                ';',
                "Could not split string. Quoting was not closed properly.",
            ),
            (
                "\"A",
                ';',
                "Could not split string. Quoting was not closed properly.",
            ),
            (
                "C;\"",
                ';',
                "Could not split string. Quoting was not closed properly.",
            ),
        ] {
            let error = StructuredOptionsSplitter::split_escaped(text, delimiter).unwrap_err();
            assert_eq!(error.to_string(), message, "unexpected error for {text:?}");
        }
    }

    #[test]
    fn structured_options_escape_table() {
        for (text, escape_chars, expected) in [
            ("", &[";"][..], ""),
            ("A,B,C,D", &[";"][..], "A,B,C,D"),
            ("A;BCD", &[";"][..], "'A;BCD'"),
            ("A'B'C'D", &[";"][..], "'A''B''C''D'"),
            ("AB\"C\"D", &[";"][..], "'AB\"C\"D'"),
            ("AB'\"D:B", &[";"][..], "'AB''\"D:B'"),
            ("A,B,C,D", &[","][..], "'A,B,C,D'"),
            ("A;BCD", &[","][..], "A;BCD"),
            ("AB\"C\"D", &[","][..], "'AB\"C\"D'"),
            ("AB'\"D:B", &[","][..], "'AB''\"D:B'"),
            ("A;B;C;D", &[",", ":"][..], "A;B;C;D"),
            ("A;B;C:D", &[",", ":"][..], "'A;B;C:D'"),
        ] {
            assert_eq!(
                StructuredOptionsSplitter::escape_with_single_quote(text, escape_chars),
                expected
            );
        }
    }

    #[test]
    fn hostile_splitter_inputs_do_not_panic() {
        const ALPHABET: &[char] = &[
            '0', '1', 'P', 'T', 'D', 'H', 'M', 'S', '.', ',', '+', '-', 'é', 'µ', '😀', '\u{a0}',
            '\u{2003}', '\u{0085}', '\0', '\u{001c}', '\'', '"', ';', ',', 'a', ' ', '\u{7f}',
        ];
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..25_000 {
            let length = (next() % 24) as usize;
            let text: String = (0..length)
                .map(|_| ALPHABET[(next() as usize) % ALPHABET.len()])
                .collect();
            let outcome = std::panic::catch_unwind(|| {
                let _ = StructuredOptionsSplitter::split_escaped(&text, ';');
                let _ = StructuredOptionsSplitter::split_escaped(&text, ',');
                let _ = StructuredOptionsSplitter::escape_with_single_quote(&text, &[";", ","]);
            });
            assert!(outcome.is_ok(), "panic on input {text:?}");
        }
    }
}
