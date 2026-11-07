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
// Modified for Koral from flink-core util/TimeUtils.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `TimeUtils` duration parsing and formatting.

use super::{ConfigError, java_trim};
use std::time::Duration;

/// Collection of utilities for parsing and formatting time intervals.
pub struct TimeUtils;

const NANOS_PER_SECOND: u128 = 1_000_000_000;

impl TimeUtils {
    /// Flink `parseDuration`.
    pub fn parse_duration(text: &str) -> Result<Duration, ConfigError> {
        let trimmed = java_trim(text);
        if trimmed.is_empty() {
            return Err(ConfigError::new(
                "argument is an empty- or whitespace-only string",
            ));
        }

        let bytes = trimmed.as_bytes();
        let mut position = 0;
        while position < bytes.len() && bytes[position].is_ascii_digit() {
            position += 1;
        }
        let number = &trimmed[..position];
        let unit_label = java_trim(&trimmed[position..]).to_lowercase();

        if number.is_empty() {
            return parse_iso_duration(trimmed);
        }

        let unit = match parse_unit(&unit_label) {
            Some(unit) => unit,
            None if unit_label.is_empty() => Unit::Milliseconds,
            None => {
                return Err(ConfigError::new(format!(
                    "Time interval unit label '{}' does not match any of the recognized units: {}",
                    unit_label,
                    all_units()
                )));
            }
        };
        let value: u128 = number.parse().map_err(|_| duration_overflow(number))?;
        let nanos = value
            .checked_mul(nanos_per_unit(unit))
            .ok_or_else(|| duration_overflow(number))?;
        let seconds = nanos / NANOS_PER_SECOND;
        let remainder = (nanos % NANOS_PER_SECOND) as u32;
        let seconds = i64::try_from(seconds).map_err(|_| duration_overflow(number))?;
        Ok(Duration::new(seconds as u64, remainder))
    }

    /// Flink `getStringInMillis`. Java throws `ArithmeticException` when the
    /// duration does not fit into a `long` number of milliseconds.
    pub fn get_string_in_millis(duration: Duration) -> String {
        let millis = duration.as_millis();
        assert!(millis <= i64::MAX as u128, "long overflow");
        format!("{millis}ms")
    }

    /// Flink `formatWithHighestUnit`.
    pub fn format_with_highest_unit(duration: Duration) -> String {
        let nanos = duration.as_nanos();
        if nanos == 0 {
            return "0 ms".to_owned();
        }
        let units = [
            ("ns", 1u128),
            ("µs", 1_000),
            ("ms", 1_000_000),
            ("s", 1_000_000_000),
            ("min", 60 * 1_000_000_000),
            ("h", 60 * 60 * 1_000_000_000),
            ("d", 24 * 60 * 60 * 1_000_000_000),
        ];
        let mut highest = None;
        for (label, value) in units {
            if !nanos.is_multiple_of(value) {
                break;
            }
            highest = Some((label, value));
        }
        let (label, value) = highest.unwrap_or(("ms", 1_000_000));
        format!("{} {label}", nanos / value)
    }
}

fn duration_overflow(number: &str) -> ConfigError {
    ConfigError::new(format!(
        "The value '{number}' cannot be represented as Duration (numeric overflow)."
    ))
}

#[derive(Clone, Copy)]
enum Unit {
    Days,
    Hours,
    Minutes,
    Seconds,
    Milliseconds,
    Microseconds,
    Nanoseconds,
}

fn parse_unit(label: &str) -> Option<Unit> {
    match label {
        "d" | "day" | "days" => Some(Unit::Days),
        "h" | "hour" | "hours" => Some(Unit::Hours),
        "m" | "min" | "minute" | "minutes" => Some(Unit::Minutes),
        "s" | "sec" | "secs" | "second" | "seconds" => Some(Unit::Seconds),
        "ms" | "milli" | "millis" | "millisecond" | "milliseconds" => Some(Unit::Milliseconds),
        "µs" | "micro" | "micros" | "microsecond" | "microseconds" => Some(Unit::Microseconds),
        "ns" | "nano" | "nanos" | "nanosecond" | "nanoseconds" => Some(Unit::Nanoseconds),
        _ => None,
    }
}

fn nanos_per_unit(unit: Unit) -> u128 {
    match unit {
        Unit::Days => 86_400 * NANOS_PER_SECOND,
        Unit::Hours => 3_600 * NANOS_PER_SECOND,
        Unit::Minutes => 60 * NANOS_PER_SECOND,
        Unit::Seconds => NANOS_PER_SECOND,
        Unit::Milliseconds => 1_000_000,
        Unit::Microseconds => 1_000,
        Unit::Nanoseconds => 1,
    }
}

fn all_units() -> &'static str {
    "DAYS: (d | day | days), HOURS: (h | hour | hours), MINUTES: (min | m | minute | minutes), SECONDS: (s | sec | secs | second | seconds), MILLISECONDS: (ms | milli | millis | millisecond | milliseconds), MICROSECONDS: (µs | micro | micros | microsecond | microseconds), NANOSECONDS: (ns | nano | nanos | nanosecond | nanoseconds)"
}

/// Java `Duration.parse` grammar, case-insensitive:
/// `[-+]?P(?:[-+]?[0-9]+D)?(?:T(?:[-+]?[0-9]+H)?(?:[-+]?[0-9]+M)?(?:[-+]?[0-9]+(?:[.,][0-9]{0,9})?S)?)?`
/// with at least one component and at least one time component after `T`.
/// Returns the signed total in nanoseconds; `None` covers invalid text and
/// arithmetic overflow.
fn parse_iso_total_nanos(text: &str) -> Option<i128> {
    let bytes = text.as_bytes();
    let mut position = 0;
    let negative = match bytes.first() {
        Some(b'-') => {
            position = 1;
            true
        }
        Some(b'+') => {
            position = 1;
            false
        }
        _ => false,
    };
    if !matches!(bytes.get(position), Some(b'P' | b'p')) {
        return None;
    }
    position += 1;

    let mut days_seconds = 0i64;
    let mut hours_seconds = 0i64;
    let mut minutes_seconds = 0i64;
    let mut seconds = 0i64;
    let mut nanos = 0i32;
    let mut any_component = false;

    if starts_iso_number(bytes, position) {
        let value = parse_iso_number(bytes, &mut position)?;
        if !matches!(bytes.get(position), Some(b'D' | b'd')) {
            return None;
        }
        position += 1;
        days_seconds = value.checked_mul(86_400)?;
        any_component = true;
    }

    if matches!(bytes.get(position), Some(b'T' | b't')) {
        let uppercase_t = bytes.get(position) == Some(&b'T');
        position += 1;
        let mut stage = 0;
        while starts_iso_number(bytes, position) {
            let (value, fraction, unit) = parse_iso_component(bytes, &mut position)?;
            match (stage, unit) {
                (0, b'h') => {
                    hours_seconds = value.checked_mul(3_600)?;
                    stage = 1;
                }
                (0, b'm') => {
                    minutes_seconds = value.checked_mul(60)?;
                    stage = 2;
                }
                (0..=2, b's') => {
                    seconds = value;
                    nanos = fraction;
                    stage = 3;
                }
                (1, b'm') => {
                    minutes_seconds = value.checked_mul(60)?;
                    stage = 2;
                }
                _ => return None,
            }
            if stage == 3 {
                break;
            }
        }
        if stage == 0 && (uppercase_t || !any_component) {
            // Java compares the whole time section with the upper-case literal
            // "T", so a lone lower-case `t` after a date component is accepted.
            return None;
        }
        any_component = true;
    }

    if position != bytes.len() || !any_component {
        return None;
    }

    let total_seconds = days_seconds
        .checked_add(hours_seconds)?
        .checked_add(minutes_seconds)?
        .checked_add(seconds)?;
    let mut total_nanos = total_seconds as i128 * NANOS_PER_SECOND as i128 + nanos as i128;
    if negative {
        total_nanos = -total_nanos;
    }

    const MIN_DURATION_NANOS: i128 = (i64::MIN as i128) * NANOS_PER_SECOND as i128;
    const MAX_DURATION_NANOS: i128 =
        (i64::MAX as i128) * NANOS_PER_SECOND as i128 + (NANOS_PER_SECOND as i128 - 1);
    (MIN_DURATION_NANOS..=MAX_DURATION_NANOS)
        .contains(&total_nanos)
        .then_some(total_nanos)
}

fn starts_iso_number(bytes: &[u8], position: usize) -> bool {
    matches!(bytes.get(position), Some(b'0'..=b'9' | b'+' | b'-'))
}

fn parse_iso_number(bytes: &[u8], position: &mut usize) -> Option<i64> {
    let negative = match bytes.get(*position) {
        Some(b'-') => {
            *position += 1;
            true
        }
        Some(b'+') => {
            *position += 1;
            false
        }
        _ => false,
    };
    let digits_start = *position;
    let mut value: i128 = 0;
    while let Some(digit @ b'0'..=b'9') = bytes.get(*position).copied() {
        value = value
            .checked_mul(10)?
            .checked_add(i128::from(digit - b'0'))?;
        *position += 1;
    }
    if *position == digits_start {
        return None;
    }
    if negative {
        value = -value;
    }
    i64::try_from(value).ok()
}

/// Parses one time component, returning its value, a signed nanosecond
/// fraction (seconds only) and its lower-case unit byte.
fn parse_iso_component(bytes: &[u8], position: &mut usize) -> Option<(i64, i32, u8)> {
    let negative_sign = matches!(bytes.get(*position), Some(b'-'));
    let value = parse_iso_number(bytes, position)?;
    let mut fraction = 0i32;
    let mut has_fraction = false;
    if matches!(bytes.get(*position), Some(b'.' | b',')) {
        has_fraction = true;
        *position += 1;
        let digits_start = *position;
        let mut digits = 0;
        while let Some(digit @ b'0'..=b'9') = bytes.get(*position).copied() {
            if digits == 9 {
                return None;
            }
            fraction = fraction * 10 + i32::from(digit - b'0');
            digits += 1;
            *position += 1;
        }
        for _ in digits..9 {
            fraction *= 10;
        }
        if *position == digits_start {
            // Java's grammar allows an empty fraction, e.g. `PT1.S`.
            fraction = 0;
        }
    }
    let unit = bytes.get(*position)?.to_ascii_lowercase();
    *position += 1;
    if has_fraction && unit != b's' {
        return None;
    }
    let nanos = if unit == b's' && (negative_sign || value < 0) {
        -fraction
    } else {
        fraction
    };
    Some((value, nanos, unit))
}

fn parse_iso_duration(text: &str) -> Result<Duration, ConfigError> {
    match parse_iso_total_nanos(text) {
        Some(total) if total < 0 => Err(ConfigError::new("negative duration is not supported")),
        Some(total) => {
            let seconds = (total / NANOS_PER_SECOND as i128) as u64;
            let nanos = (total % NANOS_PER_SECOND as i128) as u32;
            Ok(Duration::new(seconds, nanos))
        }
        None => Err(ConfigError::new(format!(
            "text does not start with a number, and is not a valid ISO-8601 duration format: {text}"
        ))),
    }
}
