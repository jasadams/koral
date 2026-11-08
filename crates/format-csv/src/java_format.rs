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
// Modified for Koral from the JDK's java.lang.Double/Float.toString, java.time formatters and
// jackson-core 2.22.2 Base64Variants.

//! The Java library output Flink's CSV writer relies on, reproduced exactly: `Double.toString`
//! and `Float.toString`, the ISO date and time formatters, and Jackson's base64 encoding of a
//! binary node.

use crate::java_text::JavaError;

/// The digits and decimal exponent of the shortest decimal that identifies a value, as Java's
/// `Double.toString` and `Float.toString` choose them: the shortest, and with only one digit the
/// two-digit decimal nearest to the exact value that still identifies it.
fn java_digits(
    scientific: &str,
    nearest_of_length: impl Fn(usize) -> Option<String>,
) -> (String, i32) {
    let parse = |s: &str| -> (String, i32) {
        let (mantissa, exponent) = s.split_once('e').expect("scientific form");
        (
            mantissa.replace('.', ""),
            exponent.parse().expect("exponent"),
        )
    };
    let (digits, exp) = parse(scientific);
    // Java takes, among the shortest decimals that identify the value, the one nearest to it,
    // the even one when two are equally near; with a single digit it takes two digits.
    let length = digits.len().max(2);
    match nearest_of_length(length) {
        Some(nearest) => parse(&nearest),
        None => (digits, exp),
    }
}

fn render(negative: bool, digits: &str, exp: i32) -> String {
    let digits = digits.trim_end_matches('0');
    let digits = if digits.is_empty() { "0" } else { digits };
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if (-3..7).contains(&exp) {
        if exp >= 0 {
            let int_len = exp as usize + 1;
            let mut int = String::from(&digits[..digits.len().min(int_len)]);
            while int.len() < int_len {
                int.push('0');
            }
            let frac = if digits.len() > int_len {
                &digits[int_len..]
            } else {
                "0"
            };
            out.push_str(&int);
            out.push('.');
            out.push_str(frac);
        } else {
            out.push_str("0.");
            out.push_str(&"0".repeat((-exp - 1) as usize));
            out.push_str(digits);
        }
    } else {
        out.push_str(&digits[..1]);
        out.push('.');
        out.push_str(if digits.len() > 1 { &digits[1..] } else { "0" });
        out.push('E');
        out.push_str(&exp.to_string());
    }
    out
}

/// `Double.toString(d)`.
pub fn double_to_string(d: f64) -> String {
    if d.is_nan() {
        return "NaN".to_owned();
    }
    if d.is_infinite() {
        return if d > 0.0 { "Infinity" } else { "-Infinity" }.to_owned();
    }
    if d == 0.0 {
        return if d.is_sign_negative() { "-0.0" } else { "0.0" }.to_owned();
    }
    let negative = d < 0.0;
    let a = d.abs();
    let shortest = format!("{a:e}");
    let nearest = |n: usize| {
        let text = format!("{a:.*e}", n - 1);
        (text.parse::<f64>().ok() == Some(a)).then_some(text)
    };
    let (digits, exp) = java_digits(&shortest, nearest);
    render(negative, &digits, exp)
}

/// `Float.toString(f)`.
pub fn float_to_string(f: f32) -> String {
    if f.is_nan() {
        return "NaN".to_owned();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Infinity" } else { "-Infinity" }.to_owned();
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0" } else { "0.0" }.to_owned();
    }
    let negative = f < 0.0;
    let a = f.abs();
    let shortest = format!("{a:e}");
    let nearest = |n: usize| {
        let text = format!("{a:.*e}", n - 1);
        (text.parse::<f32>().ok() == Some(a)).then_some(text)
    };
    let (digits, exp) = java_digits(&shortest, nearest);
    render(negative, &digits, exp)
}

/// The proleptic ISO date of an epoch day: (year, month, day).
fn civil_from_days(epoch_day: i64) -> (i64, u32, u32) {
    let z = epoch_day + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn date_time_exception(field: &str, lo: i64, hi: i64, value: i64) -> JavaError {
    JavaError::new(
        "java.time.DateTimeException",
        format!("Invalid value for {field} (valid values {lo} - {hi}): {value}"),
    )
}

/// `ISO_LOCAL_DATE.format(LocalDate.ofEpochDay(days))`.
pub fn iso_local_date(epoch_day: i64) -> Result<String, JavaError> {
    const MIN: i64 = -365_243_219_162;
    const MAX: i64 = 365_241_780_471;
    if !(MIN..=MAX).contains(&epoch_day) {
        return Err(date_time_exception("EpochDay", MIN, MAX, epoch_day));
    }
    let (year, month, day) = civil_from_days(epoch_day);
    let year_text = if year.abs() < 1000 {
        format!("{}{:04}", if year < 0 { "-" } else { "" }, year.abs())
    } else if year > 9999 {
        format!("+{year}")
    } else {
        year.to_string()
    };
    Ok(format!("{year_text}-{month:02}-{day:02}"))
}

/// The `HH:mm:ss` and fraction of a nano of day, as the SQL and ISO local time formatters print
/// it: the fraction is the nanoseconds without trailing zeros, absent when zero.
fn time_text(nano_of_day: i64) -> String {
    let seconds = nano_of_day / 1_000_000_000;
    let nano = nano_of_day % 1_000_000_000;
    let mut text = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if nano != 0 {
        let fraction = format!("{nano:09}");
        text.push('.');
        text.push_str(fraction.trim_end_matches('0'));
    }
    text
}

fn check_nano_of_day(nano_of_day: i64) -> Result<(), JavaError> {
    if !(0..=86_399_999_999_999).contains(&nano_of_day) {
        return Err(date_time_exception(
            "NanoOfDay",
            0,
            86_399_999_999_999,
            nano_of_day,
        ));
    }
    Ok(())
}

/// `ISO_LOCAL_TIME.format(LocalTime.ofNanoOfDay(nano_of_day))`.
pub fn iso_local_time(nano_of_day: i64) -> Result<String, JavaError> {
    check_nano_of_day(nano_of_day)?;
    Ok(time_text(nano_of_day))
}

/// `timestamp.toLocalDateTime().toString()`: `date T HH:mm`, then `:ss` and a fraction of 3, 6 or
/// 9 digits when they are not zero.
pub fn local_date_time_string(
    millisecond: i64,
    nano_of_millisecond: i32,
) -> Result<String, JavaError> {
    const MILLIS_PER_DAY: i64 = 86_400_000;
    let mut date = (millisecond / MILLIS_PER_DAY) as i32;
    let mut time = (millisecond % MILLIS_PER_DAY) as i32;
    if time < 0 {
        date = date.wrapping_sub(1);
        time = time.wrapping_add(MILLIS_PER_DAY as i32);
    }
    let nano_of_day = i64::from(time) * 1_000_000 + i64::from(nano_of_millisecond);
    let date_text = iso_local_date(i64::from(date))?;
    check_nano_of_day(nano_of_day)?;
    let seconds = nano_of_day / 1_000_000_000;
    let nano = nano_of_day % 1_000_000_000;
    let mut text = format!("{date_text}T{:02}:{:02}", seconds / 3600, seconds / 60 % 60);
    if seconds % 60 > 0 || nano > 0 {
        text.push_str(&format!(":{:02}", seconds % 60));
        if nano > 0 {
            if nano % 1_000_000 == 0 {
                text.push_str(&format!(".{:03}", nano / 1_000_000));
            } else if nano % 1000 == 0 {
                text.push_str(&format!(".{:06}", nano / 1000));
            } else {
                text.push_str(&format!(".{nano:09}"));
            }
        }
    }
    Ok(text)
}

/// `formatter.format(timestamp.toLocalDateTime())` for the SQL timestamp formats (a trailing
/// `Z` for the local-time-zone variant).
pub fn sql_timestamp(
    millisecond: i64,
    nano_of_millisecond: i32,
    zone_literal: bool,
) -> Result<String, JavaError> {
    const MILLIS_PER_DAY: i64 = 86_400_000;
    // `TimestampData.toLocalDateTime`: the day count is an `int` cast.
    let mut date = (millisecond / MILLIS_PER_DAY) as i32;
    let mut time = (millisecond % MILLIS_PER_DAY) as i32;
    if time < 0 {
        date = date.wrapping_sub(1);
        time = time.wrapping_add(MILLIS_PER_DAY as i32);
    }
    let nano_of_day = i64::from(time) * 1_000_000 + i64::from(nano_of_millisecond);
    let date_text = iso_local_date(i64::from(date))?;
    check_nano_of_day(nano_of_day)?;
    Ok(format!(
        "{date_text} {}{}",
        time_text(nano_of_day),
        if zone_literal { "Z" } else { "" }
    ))
}

/// `Base64Variants.getDefaultVariant().encode(bytes)`: standard alphabet, padded, no line breaks.
pub fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        out.push(char::from(ALPHABET[(n >> 18) as usize & 63]));
        out.push(char::from(ALPHABET[(n >> 12) as usize & 63]));
        out.push(if chunk.len() > 1 {
            char::from(ALPHABET[(n >> 6) as usize & 63])
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            char::from(ALPHABET[n as usize & 63])
        } else {
            '='
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex_units(s: &str) -> String {
        s.encode_utf16().map(|u| format!("{u:04x}")).collect()
    }

    fn result(r: Result<String, JavaError>) -> String {
        match r {
            Ok(s) => s,
            Err(e) => format!(
                "ERR:{}:{}",
                e.class,
                hex_units(e.message.as_deref().unwrap_or("null"))
            ),
        }
    }

    /// Results of the JDK, Flink and Jackson code (`tests/fixtures/flink/format.txt`, generated by
    /// `FormatRun.java`).
    #[test]
    fn formatting_matches_java() {
        let mut total = 0;
        let mut failures = Vec::new();
        for line in include_str!("../tests/fixtures/flink/format.txt").lines() {
            total += 1;
            let mut parts = line.splitn(3, '|');
            let (kind, arg, expected) = (
                parts.next().unwrap(),
                parts.next().unwrap(),
                parts.next().unwrap(),
            );
            let actual = match kind {
                "D" => double_to_string(f64::from_bits(u64::from_str_radix(arg, 16).unwrap())),
                "F" => float_to_string(f32::from_bits(u32::from_str_radix(arg, 16).unwrap())),
                "DATE" => result(iso_local_date(arg.parse().unwrap())),
                "TIME" => result(iso_local_time(arg.parse::<i64>().unwrap() * 1_000_000)),
                "TSS" => {
                    let (ms, nano) = arg.split_once('.').unwrap();
                    result(local_date_time_string(
                        ms.parse().unwrap(),
                        nano.parse().unwrap(),
                    ))
                }
                "TS3" | "TSL" => {
                    let (ms, nano) = arg.split_once('.').unwrap();
                    result(sql_timestamp(
                        ms.parse().unwrap(),
                        nano.parse().unwrap(),
                        kind == "TSL",
                    ))
                }
                "B" => {
                    let bytes: Vec<u8> = (0..arg.len() / 2)
                        .map(|i| u8::from_str_radix(&arg[2 * i..2 * i + 2], 16).unwrap())
                        .collect();
                    base64_encode(&bytes)
                }
                other => panic!("{other}"),
            };
            if actual != expected {
                failures.push(format!(
                    "{kind}|{arg}: expected {expected}, actual {actual}"
                ));
            }
        }
        assert!(total > 32000);
        assert!(
            failures.is_empty(),
            "{} differ; first: {:#?}",
            failures.len(),
            &failures[..failures.len().min(8)]
        );
    }
}
