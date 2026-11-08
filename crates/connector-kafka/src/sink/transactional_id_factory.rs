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
// Modified for Koral from sink/internal/TransactionalIdFactory.java and its tests
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The names of Kafka transactions: `transactionalIdPrefix-subtaskId-checkpointOffset`.

const TRANSACTIONAL_ID_DELIMITER: &str = "-";

/// Constructs a transactional id of the form `transactionalIdPrefix-subtaskId-checkpointOffset`.
/// The offset is an always incrementing number, usually the number of checkpoints the subtask
/// has taken.
pub fn build_transactional_id(
    transactional_id_prefix: &str,
    subtask_id: i32,
    checkpoint_offset: i64,
) -> String {
    format!(
        "{transactional_id_prefix}{TRANSACTIONAL_ID_DELIMITER}{subtask_id}{TRANSACTIONAL_ID_DELIMITER}{checkpoint_offset}"
    )
}

/// The positions Java's `lastIndexOf("-")` and `lastIndexOf("-", lastSep - 1)` find, counted in
/// UTF-16 code units like Java's string indices (`-1` when there is none).
fn separators(units: &[u16]) -> (isize, isize) {
    let dash = u16::from(b'-');
    let last = units
        .iter()
        .rposition(|&u| u == dash)
        .map_or(-1, |i| i as isize);
    // `lastIndexOf(str, fromIndex)` looks for a match that starts at `fromIndex` or before; a
    // negative `fromIndex` finds nothing.
    let from = last - 1;
    let second_last = if from < 0 {
        -1
    } else {
        units[..=from as usize]
            .iter()
            .rposition(|&u| u == dash)
            .map_or(-1, |i| i as isize)
    };
    (last, second_last)
}

/// `String.substring(begin, end)` over UTF-16 code units, with the JDK's message for bounds
/// it rejects (a `StringIndexOutOfBoundsException`, which nothing in the port catches).
fn substring(units: &[u16], begin: isize, end: isize) -> String {
    assert!(
        begin >= 0 && begin <= end && end <= units.len() as isize,
        "Range [{begin}, {end}) out of bounds for length {}",
        units.len()
    );
    String::from_utf16_lossy(&units[begin as usize..end as usize])
}

/// `Integer.parseInt(s)` for the digits a transactional id holds; anything else is a
/// `NumberFormatException`, which nothing in the port catches.
fn parse_int(text: &str) -> i32 {
    let fail = || -> ! { panic!("For input string: \"{text}\"") };
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        fail();
    }
    text.strip_prefix('+')
        .unwrap_or(text)
        .parse::<i32>()
        .unwrap_or_else(|_| fail())
}

/// The subtask id inside a transactional id: the text between its last two `-`.
pub fn extract_subtask_id(name: &str) -> i32 {
    let units: Vec<u16> = name.encode_utf16().collect();
    let (last_sep, second_last_sep) = separators(&units);
    parse_int(&substring(&units, second_last_sep + 1, last_sep))
}

/// [`extract_subtask_id`] for an id that may not have the form: `None` where it would fail.
pub fn try_extract_subtask_id(name: &str) -> Option<i32> {
    let units: Vec<u16> = name.encode_utf16().collect();
    let (last_sep, second_last_sep) = separators(&units);
    if second_last_sep < 0 || last_sep <= second_last_sep {
        return None;
    }
    String::from_utf16_lossy(&units[(second_last_sep + 1) as usize..last_sep as usize])
        .parse::<i32>()
        .ok()
}

/// The prefix of a transactional id: everything before its last two `-`.
pub fn extract_prefix(name: &str) -> String {
    let units: Vec<u16> = name.encode_utf16().collect();
    let (_, second_last_sep) = separators(&units);
    substring(&units, 0, second_last_sep)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `TransactionIdFactoryTest.testBuildTransactionalId` (both copies).
    #[test]
    fn test_build_transactional_id() {
        assert_eq!(build_transactional_id("prefix", 0, 2), "prefix-0-2");
        assert_eq!(build_transactional_id("prefix", 1, 2), "prefix-1-2");
    }

    /// `internal.TransactionIdFactoryTest.testExtractSubtaskId`.
    #[test]
    fn test_extract_subtask_id() {
        assert_eq!(extract_subtask_id("prefix-1-2"), 1);
    }

    /// `internal.TransactionIdFactoryTest.testExtractPrefix`.
    #[test]
    fn test_extract_prefix() {
        assert_eq!(extract_prefix("prefix-1-2"), "prefix");
    }

    #[test]
    fn try_extract_subtask_id_is_none_where_extract_fails() {
        assert_eq!(try_extract_subtask_id("prefix-1-2"), Some(1));
        assert_eq!(try_extract_subtask_id("abc"), None);
        assert_eq!(try_extract_subtask_id("p-x-2"), None);
        assert_eq!(try_extract_subtask_id("transactionalId"), None);
    }

    #[test]
    fn a_prefix_with_dashes_is_kept_whole() {
        assert_eq!(extract_prefix("my-app-sink-3-17"), "my-app-sink");
        assert_eq!(extract_subtask_id("my-app-sink-3-17"), 3);
    }

    #[test]
    #[should_panic(expected = "Range [0, -1) out of bounds for length 3")]
    fn a_name_without_dashes_is_a_string_index_error() {
        extract_prefix("abc");
    }

    #[test]
    #[should_panic(expected = "For input string: \"x\"")]
    fn a_subtask_that_is_not_a_number_is_a_number_format_error() {
        extract_subtask_id("p-x-2");
    }
}
