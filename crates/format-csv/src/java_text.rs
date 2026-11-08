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

//! The Java library behaviour Flink's CSV converters rely on, reproduced with its messages:
//! `Integer.parseInt` and the other integral parsers, `Float.parseFloat`/`Double.parseDouble`,
//! `java.sql.Date.valueOf`, `LocalTime.parse`, `LocalDateTime.parse` with the SQL timestamp
//! formats, and Jackson's base64 decoding of a `TextNode`.

use crate::jackson::parser::java_trim;
use koral_table_factory::big_decimal::character_digit;
use koral_table_factory::data::days_from_civil;

/// A Java `Throwable` as far as Flink's CSV code and its tests see it: a class, a message
/// and a cause chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JavaError {
    /// The fully qualified class name.
    pub class: String,
    /// `getMessage()`; `None` is Java's `null`.
    pub message: Option<String>,
    /// `getCause()`.
    pub cause: Option<Box<JavaError>>,
}

impl JavaError {
    /// An error with a message and no cause.
    pub fn new(class: &str, message: impl Into<String>) -> Self {
        Self {
            class: class.to_owned(),
            message: Some(message.into()),
            cause: None,
        }
    }

    /// An error with the given cause.
    pub fn with_cause(class: &str, message: impl Into<String>, cause: JavaError) -> Self {
        Self {
            class: class.to_owned(),
            message: Some(message.into()),
            cause: Some(Box::new(cause)),
        }
    }

    pub(crate) fn nfe(message: impl Into<String>) -> Self {
        Self::new("java.lang.NumberFormatException", message)
    }
}

impl std::fmt::Display for JavaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.message {
            Some(m) => write!(f, "{}: {m}", self.class),
            None => write!(f, "{}", self.class),
        }
    }
}

impl std::error::Error for JavaError {
    /// `getCause()`.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|c| c as &(dyn std::error::Error + 'static))
    }
}

fn for_input_string(s: &str) -> JavaError {
    JavaError::nfe(format!("For input string: \"{s}\""))
}

fn parse_signed(s: &str, min: i64, max: i64) -> Result<i64, JavaError> {
    let units: Vec<u16> = s.encode_utf16().collect();
    if units.is_empty() {
        return Err(for_input_string(s));
    }
    let mut i = 0usize;
    let mut negative = false;
    if units[0] < u16::from(b'0') {
        if units[0] == u16::from(b'-') {
            negative = true;
        } else if units[0] != u16::from(b'+') {
            return Err(for_input_string(s));
        }
        if units.len() == 1 {
            return Err(for_input_string(s));
        }
        i = 1;
    }
    // Accumulate negatively, as Java does, so the minimum value parses.
    let limit: i128 = if negative {
        i128::from(min)
    } else {
        -i128::from(max)
    };
    let mut result: i128 = 0;
    while i < units.len() {
        let Some(digit) = character_digit(units[i]) else {
            return Err(for_input_string(s));
        };
        result = result * 10 - i128::from(digit);
        if result < limit {
            return Err(for_input_string(s));
        }
        i += 1;
    }
    let value = if negative { result } else { -result };
    Ok(value as i64)
}

/// `Integer.parseInt(s)`.
pub fn parse_int(s: &str) -> Result<i32, JavaError> {
    parse_signed(s, i64::from(i32::MIN), i64::from(i32::MAX)).map(|v| v as i32)
}

/// `Integer.parseInt(CharSequence, begin, end, 10)` over a substring, as `Date.valueOf` calls it:
/// its failures say where in the substring the digits stop.
fn parse_int_in(sub: &str) -> Result<i32, JavaError> {
    let units: Vec<u16> = sub.encode_utf16().collect();
    let error = |index: usize| JavaError::nfe(format!("Error at index {index} in: \"{sub}\""));
    let mut i = 0usize;
    let mut negative = false;
    if let Some(&first) = units.first()
        && (first == u16::from(b'-') || first == u16::from(b'+'))
    {
        negative = first == u16::from(b'-');
        if units.len() == 1 {
            return Err(error(1));
        }
        i = 1;
    }
    let mut value: i64 = 0;
    while i < units.len() {
        let Some(d) = character_digit(units[i]) else {
            return Err(error(i));
        };
        value = value * 10 + i64::from(d);
        if value > i64::from(i32::MAX) + 1 {
            return Err(error(i));
        }
        i += 1;
    }
    let value = if negative { -value } else { value };
    i32::try_from(value).map_err(|_| error(units.len()))
}

/// `Long.parseLong(s)`.
pub fn parse_long(s: &str) -> Result<i64, JavaError> {
    parse_signed(s, i64::MIN, i64::MAX)
}

/// `Short.parseShort(s)`.
pub fn parse_short(s: &str) -> Result<i16, JavaError> {
    let i = parse_int(s)?;
    i16::try_from(i)
        .map_err(|_| JavaError::nfe(format!("Value out of range. Value:\"{s}\" Radix:10")))
}

/// `Byte.parseByte(s)`.
pub fn parse_byte(s: &str) -> Result<i8, JavaError> {
    let i = parse_int(s)?;
    i8::try_from(i)
        .map_err(|_| JavaError::nfe(format!("Value out of range. Value:\"{s}\" Radix:10")))
}

/// `Boolean.parseBoolean(s)`.
pub fn parse_boolean(s: &str) -> bool {
    s.eq_ignore_ascii_case("true")
}

// ---------------------------------------------------------------------------------------------
// Floating point
// ---------------------------------------------------------------------------------------------

enum FloatKind {
    F32,
    F64,
}

fn parse_floating(text: &str, kind: FloatKind) -> Result<f64, JavaError> {
    let trimmed = java_trim(text);
    if trimmed.is_empty() {
        return Err(JavaError::nfe("empty String"));
    }
    let fail = || for_input_string(trimmed);
    let bytes = trimmed.as_bytes();
    let mut i = 0usize;
    let mut negative = false;
    if bytes[0] == b'-' || bytes[0] == b'+' {
        negative = bytes[0] == b'-';
        i = 1;
    }
    let rest = &trimmed[i..];
    let signed = |v: f64| if negative { -v } else { v };
    if rest == "NaN" {
        return Ok(f64::NAN);
    }
    if rest == "Infinity" {
        return Ok(signed(f64::INFINITY));
    }
    if rest.starts_with("0x") || rest.starts_with("0X") {
        return parse_hex_float(&rest[2..], &kind)
            .map(signed)
            .ok_or_else(fail);
    }
    // [digits][.digits][(e|E)[sign]digits][fFdD], ASCII only, with at least one digit.
    let r = rest.as_bytes();
    let mut p = 0usize;
    let mut int_digits = 0;
    while p < r.len() && r[p].is_ascii_digit() {
        p += 1;
        int_digits += 1;
    }
    let mut frac_digits = 0;
    if p < r.len() && r[p] == b'.' {
        p += 1;
        while p < r.len() && r[p].is_ascii_digit() {
            p += 1;
            frac_digits += 1;
        }
        if p < r.len() && r[p] == b'.' {
            return Err(JavaError::nfe("multiple points"));
        }
    }
    if int_digits + frac_digits == 0 {
        return Err(fail());
    }
    let mantissa_end = p;
    let mut exp_part = "";
    if p < r.len() && (r[p] == b'e' || r[p] == b'E') {
        let start = p;
        p += 1;
        if p < r.len() && (r[p] == b'-' || r[p] == b'+') {
            p += 1;
        }
        let digits_start = p;
        while p < r.len() && r[p].is_ascii_digit() {
            p += 1;
        }
        if p == digits_start {
            return Err(fail());
        }
        exp_part = &rest[start..p];
    }
    if p < r.len() && matches!(r[p], b'f' | b'F' | b'd' | b'D') {
        p += 1;
    }
    if p != r.len() {
        return Err(fail());
    }
    let cleaned = format!("{}{}", &rest[..mantissa_end], exp_part);
    let value = match kind {
        FloatKind::F64 => cleaned.parse::<f64>().map_err(|_| fail())?,
        FloatKind::F32 => f64::from(cleaned.parse::<f32>().map_err(|_| fail())?),
    };
    Ok(signed(value))
}

/// `Double.parseDouble(s)`.
pub fn parse_double(s: &str) -> Result<f64, JavaError> {
    parse_floating(s, FloatKind::F64)
}

/// `Float.parseFloat(s)`.
pub fn parse_float(s: &str) -> Result<f32, JavaError> {
    parse_floating(s, FloatKind::F32).map(|v| v as f32)
}

fn parse_hex_float(s: &str, kind: &FloatKind) -> Option<f64> {
    // hexdigits [. hexdigits] p [sign] digits [fFdD]
    let b = s.as_bytes();
    let mut p = 0;
    let mut mant: u128 = 0;
    let mut sticky = false;
    let mut exp2: i64 = 0;
    let mut count = 0;
    let push = |d: u32, frac: bool, mant: &mut u128, exp2: &mut i64, sticky: &mut bool| {
        if *mant >> 120 == 0 {
            *mant = (*mant << 4) | u128::from(d);
            if frac {
                *exp2 -= 4;
            }
        } else {
            if d != 0 {
                *sticky = true;
            }
            if !frac {
                *exp2 += 4;
            }
        }
    };
    while p < b.len() && b[p].is_ascii_hexdigit() {
        push(
            (b[p] as char).to_digit(16)?,
            false,
            &mut mant,
            &mut exp2,
            &mut sticky,
        );
        p += 1;
        count += 1;
    }
    if p < b.len() && b[p] == b'.' {
        p += 1;
        while p < b.len() && b[p].is_ascii_hexdigit() {
            push(
                (b[p] as char).to_digit(16)?,
                true,
                &mut mant,
                &mut exp2,
                &mut sticky,
            );
            p += 1;
            count += 1;
        }
    }
    if count == 0 || p >= b.len() || !(b[p] == b'p' || b[p] == b'P') {
        return None;
    }
    p += 1;
    let mut neg = false;
    if p < b.len() && (b[p] == b'-' || b[p] == b'+') {
        neg = b[p] == b'-';
        p += 1;
    }
    let start = p;
    let mut e: i64 = 0;
    while p < b.len() && b[p].is_ascii_digit() {
        e = (e * 10 + i64::from(b[p] - b'0')).min(1 << 40);
        p += 1;
    }
    if p == start {
        return None;
    }
    if p < b.len() && matches!(b[p], b'f' | b'F' | b'd' | b'D') {
        p += 1;
    }
    if p != b.len() {
        return None;
    }
    exp2 += if neg { -e } else { e };
    if mant == 0 {
        return Some(0.0);
    }
    let (mbits, emin, emax) = match kind {
        FloatKind::F64 => (53i64, -1022i64, 1023i64),
        FloatKind::F32 => (24i64, -126i64, 127i64),
    };
    let bits = i64::from(128 - mant.leading_zeros());
    let top = exp2 + bits - 1; // exponent of the leading bit
    let avail = if top < emin {
        mbits - (emin - top)
    } else {
        mbits
    };
    let shift = bits - avail;
    let (q, exp) = if shift <= 0 {
        (mant, exp2)
    } else if shift >= 128 {
        // Everything is below the rounding position.
        let round_up =
            shift == 128 && (mant > (1u128 << 127) || (mant == (1u128 << 127) && sticky));
        (u128::from(round_up), exp2 + shift)
    } else {
        let s = shift as u32;
        let mut q = mant >> s;
        let rem = mant & ((1u128 << s) - 1);
        let half = 1u128 << (s - 1);
        if rem > half || (rem == half && (sticky || q & 1 == 1)) {
            q += 1;
        }
        (q, exp2 + shift)
    };
    let mut v = q as f64;
    let mut e = exp;
    while e > 0 {
        let step = e.min(1000);
        v *= 2f64.powi(step as i32);
        e -= step;
        if v.is_infinite() {
            break;
        }
    }
    while e < 0 {
        let step = (-e).min(1000);
        v *= 2f64.powi(-(step as i32));
        e += step;
        if v == 0.0 {
            break;
        }
    }
    let largest = match kind {
        FloatKind::F64 => f64::MAX,
        FloatKind::F32 => f64::from(f32::MAX),
    };
    let _ = emax;
    if v > largest {
        return Some(f64::INFINITY);
    }
    Some(v)
}

// ---------------------------------------------------------------------------------------------
// Dates and times
// ---------------------------------------------------------------------------------------------

/// `java.sql.Date.valueOf(s).toLocalDate().toEpochDay()`.
///
/// `Date.valueOf` accepts `yyyy-[m]m-[d]d` and builds the date leniently, so a day past the
/// end of the month rolls into the next month.
pub fn sql_date_epoch_day(s: &str) -> Result<i64, JavaError> {
    let illegal = || JavaError {
        class: "java.lang.IllegalArgumentException".to_owned(),
        message: None,
        cause: None,
    };
    let units: Vec<u16> = s.encode_utf16().collect();
    let len = units.len();
    let dash = u16::from(b'-');
    let first = units.iter().position(|&u| u == dash);
    let second = first.and_then(|f| {
        units[f + 1..]
            .iter()
            .position(|&u| u == dash)
            .map(|p| p + f + 1)
    });
    let (Some(first), Some(second)) = (first, second) else {
        return Err(illegal());
    };
    if !(first > 0 && second > 0 && second < len - 1) {
        return Err(illegal());
    }
    if !(first == 4
        && second - first > 1
        && second - first <= 3
        && len - second > 1
        && len - second <= 3)
    {
        return Err(illegal());
    }
    let sub = |a: usize, b: usize| String::from_utf16_lossy(&units[a..b]);
    let year = parse_int_in(&sub(0, first))?;
    let month = parse_int_in(&sub(first + 1, second))?;
    let day = parse_int_in(&sub(second + 1, len))?;
    if !((1..=12).contains(&month) && (1..=31).contains(&day)) {
        return Err(illegal());
    }
    hybrid_to_local_date_epoch_day(i64::from(year), i64::from(month), i64::from(day))
}

fn julian_jdn(y: i64, m: i64, d: i64) -> i64 {
    let a = (14 - m) / 12;
    let y2 = y + 4800 - a;
    let m2 = m + 12 * a - 3;
    d + (153 * m2 + 2) / 5 + 365 * y2 + y2.div_euclid(4) - 32083
}

fn gregorian_jdn(y: i64, m: i64, d: i64) -> i64 {
    let a = (14 - m) / 12;
    let y2 = y + 4800 - a;
    let m2 = m + 12 * a - 3;
    d + (153 * m2 + 2) / 5 + 365 * y2 + y2.div_euclid(4) - y2.div_euclid(100) + y2.div_euclid(400)
        - 32045
}

fn julian_fields(n: i64) -> (i64, i64, i64) {
    let c = n + 32082;
    let d = (4 * c + 3).div_euclid(1461);
    let e = c - (1461 * d).div_euclid(4);
    let m = (5 * e + 2).div_euclid(153);
    (
        d - 4800 + m.div_euclid(10),
        m + 3 - 12 * m.div_euclid(10),
        e - (153 * m + 2).div_euclid(5) + 1,
    )
}

fn gregorian_fields(n: i64) -> (i64, i64, i64) {
    let a = n + 32044;
    let b = (4 * a + 3).div_euclid(146_097);
    let c = a - (146_097 * b).div_euclid(4);
    let d = (4 * c + 3).div_euclid(1461);
    let e = c - (1461 * d).div_euclid(4);
    let m = (5 * e + 2).div_euclid(153);
    (
        100 * b + d - 4800 + m.div_euclid(10),
        m + 3 - 12 * m.div_euclid(10),
        e - (153 * m + 2).div_euclid(5) + 1,
    )
}

/// `new java.sql.Date(year - 1900, month - 1, day).toLocalDate().toEpochDay()`. The legacy
/// `Date` constructor is lenient and works in the Julian calendar before 1582-10-15 and the
/// Gregorian one after it; `toLocalDate` then reads the fields as ISO fields, which fails for
/// a Julian 29 February of a year that is not an ISO leap year.
fn hybrid_to_local_date_epoch_day(year: i64, month: i64, day: i64) -> Result<i64, JavaError> {
    let cutover = gregorian_jdn(1582, 10, 15);
    // In October 1582 the labels 15 and up are Gregorian ones and 5 to 14 are the skipped
    // Julian days, which land on 15 to 24.
    let n = if year == 1582 && month == 10 {
        if day >= 15 {
            gregorian_jdn(1582, 10, day)
        } else {
            julian_jdn(1582, 10, day)
        }
    } else if year < 1582 || (year == 1582 && month < 10) {
        julian_jdn(year, month, 1) + day - 1
    } else {
        gregorian_jdn(year, month, 1) + day - 1
    };
    let (mut y, m, d) = if n < cutover {
        julian_fields(n)
    } else {
        gregorian_fields(n)
    };
    if y <= 0 {
        // BC years: the year of the era.
        y = 1 - y;
    }
    if d > i64::from(days_in_month(y, m as u32)) {
        let name = [
            "January",
            "February",
            "March",
            "April",
            "May",
            "June",
            "July",
            "August",
            "September",
            "October",
            "November",
            "December",
        ][(m - 1) as usize];
        let message = if m == 2 && d == 29 {
            format!("Invalid date 'February 29' as '{y}' is not a leap year")
        } else {
            format!("Invalid date '{} {d}'", name.to_uppercase())
        };
        return Err(JavaError::new("java.time.DateTimeException", message));
    }
    Ok(days_from_civil(y, m as u32, d as u32))
}

fn abbreviate(text: &str) -> String {
    let units: Vec<u16> = text.encode_utf16().collect();
    if units.len() > 64 {
        format!("{}...", String::from_utf16_lossy(&units[..64]))
    } else {
        text.to_owned()
    }
}

fn parse_exception(text: &str, detail: String, cause: Option<JavaError>) -> JavaError {
    let message = format!("Text '{}' could not be parsed{detail}", abbreviate(text));
    JavaError {
        class: "java.time.format.DateTimeParseException".to_owned(),
        message: Some(message),
        cause: cause.map(Box::new),
    }
}

fn at_index(text: &str, index: usize) -> JavaError {
    parse_exception(text, format!(" at index {index}"), None)
}

fn unparsed(text: &str, index: usize) -> JavaError {
    parse_exception(
        text,
        format!(", unparsed text found at index {index}"),
        None,
    )
}

fn range_error(field: &str, lo: i64, hi: i64, value: i64) -> JavaError {
    JavaError::new(
        "java.time.DateTimeException",
        format!("Invalid value for {field} (valid values {lo} - {hi}): {value}"),
    )
}

fn range_error_text(field: &str, range: &str, value: i64) -> JavaError {
    JavaError::new(
        "java.time.DateTimeException",
        format!("Invalid value for {field} (valid values {range}): {value}"),
    )
}

fn resolve_error(text: &str, cause: JavaError) -> JavaError {
    let detail = format!(": {}", cause.message.clone().unwrap_or_default());
    parse_exception(text, detail, Some(cause))
}

/// A parsed local time of day.
#[derive(Clone, Copy, Debug)]
struct TimeFields {
    hour: i64,
    minute: i64,
    second: i64,
    nano: i64,
}

/// `DateTimeFormatter` reads only the ASCII digits `0` to `9`, unlike `Integer.parseInt`.
fn ascii_digit(unit: Option<u16>) -> Option<u32> {
    unit.filter(|u| (u16::from(b'0')..=u16::from(b'9')).contains(u))
        .map(|u| u32::from(u - u16::from(b'0')))
}

fn fixed_digits(u: &[u16], pos: usize, n: usize) -> Option<i64> {
    let mut v = 0i64;
    for k in 0..n {
        let d = ascii_digit(u.get(pos + k).copied())?;
        v = v * 10 + i64::from(d);
    }
    Some(v)
}

/// The fraction `appendFraction(NANO_OF_SECOND, 0, 9, true)`: returns (nanos, next position),
/// or the index where parsing failed.
fn parse_fraction(u: &[u16], pos: usize) -> Result<(i64, usize), usize> {
    let _ = pos;
    if u.get(pos) != Some(&u16::from(b'.')) {
        return Ok((0, pos));
    }
    let mut p = pos + 1;
    let mut nanos = 0i64;
    let mut count = 0;
    while count < 9 {
        match ascii_digit(u.get(p).copied()) {
            Some(d) => {
                nanos = nanos * 10 + i64::from(d);
                p += 1;
                count += 1;
            }
            None => break,
        }
    }
    // A decimal point with no digits after it is consumed, with a zero fraction.
    for _ in count..9 {
        nanos *= 10;
    }
    Ok((nanos, p))
}

/// `LocalTime.parse(text)` (ISO_LOCAL_TIME, strict): the nano of day.
pub fn parse_local_time(text: &str) -> Result<i64, JavaError> {
    let u: Vec<u16> = text.encode_utf16().collect();
    let colon = u16::from(b':');
    let hour = fixed_digits(&u, 0, 2).ok_or_else(|| at_index(text, 0))?;
    if u.get(2) != Some(&colon) {
        return Err(at_index(text, 2));
    }
    let minute = fixed_digits(&u, 3, 2).ok_or_else(|| at_index(text, 3))?;
    let mut pos = 5;
    let mut second = 0;
    let mut nano = 0;
    // The optional seconds section.
    if u.get(pos) == Some(&colon)
        && let Some(s) = fixed_digits(&u, pos + 1, 2)
    {
        second = s;
        pos += 3;
        match parse_fraction(&u, pos) {
            Ok((n, p)) => {
                nano = n;
                pos = p;
            }
            Err(at) => return Err(at_index(text, at)),
        }
    }
    if pos < u.len() {
        return Err(unparsed(text, pos));
    }
    let f = TimeFields {
        hour,
        minute,
        second,
        nano,
    };
    if !(0..=23).contains(&f.hour) {
        return Err(resolve_error(text, range_error("HourOfDay", 0, 23, f.hour)));
    }
    if !(0..=59).contains(&f.minute) {
        return Err(resolve_error(
            text,
            range_error("MinuteOfHour", 0, 59, f.minute),
        ));
    }
    if !(0..=59).contains(&f.second) {
        return Err(resolve_error(
            text,
            range_error("SecondOfMinute", 0, 59, f.second),
        ));
    }
    Ok((f.hour * 3600 + f.minute * 60 + f.second) * 1_000_000_000 + f.nano)
}

/// `LocalDateTime.parse(text, SQL_TIMESTAMP_FORMAT)` (or the local-time-zone variant with a
/// trailing `Z`): (epoch day, nano of day). The formatter is smart: a day past the end of
/// the month is clamped and `24:00:00` is the start of the next day.
pub fn parse_sql_timestamp(text: &str, with_zone_literal: bool) -> Result<(i64, i64), JavaError> {
    let u: Vec<u16> = text.encode_utf16().collect();
    let dash = u16::from(b'-');
    let mut pos = 0usize;
    // ISO_LOCAL_DATE: year (4 to 10 digits, a sign allowed), '-', MM, '-', dd.
    let mut year_negative = false;
    let mut sign_len = 0;
    if let Some(&c) = u.first() {
        if c == u16::from(b'-') {
            year_negative = true;
            sign_len = 1;
        } else if c == u16::from(b'+') {
            sign_len = 1;
        }
    }
    pos += sign_len;
    let mut year = 0i64;
    let mut digits = 0;
    while digits < 10 {
        match ascii_digit(u.get(pos + digits).copied()) {
            Some(d) => {
                year = year * 10 + i64::from(d);
                digits += 1;
            }
            None => break,
        }
    }
    // EXCEEDS_PAD: a sign is required when more than 4 digits, and not allowed for 4 or fewer
    // in the positive form.
    if digits < 4 {
        return Err(at_index(text, sign_len));
    }
    if sign_len == 1 && !year_negative && digits == 4 {
        return Err(at_index(text, 0));
    }
    if sign_len == 0 && digits > 4 {
        return Err(at_index(text, 0));
    }
    if year_negative && year == 0 {
        // A negative sign on a zero year is refused.
        return Err(at_index(text, 0));
    }
    pos += digits;
    if year_negative {
        year = -year;
    }
    if u.get(pos) != Some(&dash) {
        return Err(at_index(text, pos));
    }
    pos += 1;
    let month = fixed_digits(&u, pos, 2).ok_or_else(|| at_index(text, pos))?;
    pos += 2;
    if u.get(pos) != Some(&dash) {
        return Err(at_index(text, pos));
    }
    pos += 1;
    let day = fixed_digits(&u, pos, 2).ok_or_else(|| at_index(text, pos))?;
    pos += 2;
    if u.get(pos) != Some(&u16::from(b' ')) {
        return Err(at_index(text, pos));
    }
    pos += 1;
    let colon = u16::from(b':');
    let hour = fixed_digits(&u, pos, 2).ok_or_else(|| at_index(text, pos))?;
    pos += 2;
    if u.get(pos) != Some(&colon) {
        return Err(at_index(text, pos));
    }
    pos += 1;
    let minute = fixed_digits(&u, pos, 2).ok_or_else(|| at_index(text, pos))?;
    pos += 2;
    if u.get(pos) != Some(&colon) {
        return Err(at_index(text, pos));
    }
    pos += 1;
    let second = fixed_digits(&u, pos, 2).ok_or_else(|| at_index(text, pos))?;
    pos += 2;
    let (nano, p) = parse_fraction(&u, pos).map_err(|at| at_index(text, at))?;
    pos = p;
    if with_zone_literal {
        if u.get(pos) != Some(&u16::from(b'Z')) {
            return Err(at_index(text, pos));
        }
        pos += 1;
    }
    if pos < u.len() {
        return Err(unparsed(text, pos));
    }
    // Resolution (smart).
    if !(-999_999_999..=999_999_999).contains(&year) {
        return Err(resolve_error(
            text,
            range_error("Year", -999_999_999, 999_999_999, year),
        ));
    }
    if !(1..=12).contains(&month) {
        return Err(resolve_error(
            text,
            range_error("MonthOfYear", 1, 12, month),
        ));
    }
    if !(1..=31).contains(&day) {
        return Err(resolve_error(
            text,
            range_error_text("DayOfMonth", "1 - 28/31", day),
        ));
    }
    if hour > 23 && !(hour == 24 && minute == 0 && second == 0 && nano == 0) {
        return Err(resolve_error(text, range_error("HourOfDay", 0, 23, hour)));
    }
    if !(0..=59).contains(&minute) {
        return Err(resolve_error(
            text,
            range_error("MinuteOfHour", 0, 59, minute),
        ));
    }
    if !(0..=59).contains(&second) {
        return Err(resolve_error(
            text,
            range_error("SecondOfMinute", 0, 59, second),
        ));
    }
    let dim = days_in_month(year, month as u32);
    let day = day.min(i64::from(dim));
    let mut epoch_day = days_from_civil(year, month as u32, day as u32);
    let mut nano_of_day = (hour * 3600 + minute * 60 + second) * 1_000_000_000 + nano;
    if hour == 24 {
        epoch_day += 1;
        nano_of_day = 0;
    }
    Ok((epoch_day, nano_of_day))
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Base64
// ---------------------------------------------------------------------------------------------

const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_value(ch: u16) -> Option<u32> {
    if ch > 127 {
        return None;
    }
    BASE64_ALPHABET
        .iter()
        .position(|&b| u16::from(b) == ch)
        .map(|p| p as u32)
}

/// `TextNode.binaryValue()`: Jackson's default (MIME, no line feeds, padding required) base64
/// decoding of the trimmed text. The error is the `InvalidFormatException` Flink wraps.
pub fn decode_base64_text(text: &str) -> Result<Vec<u8>, JavaError> {
    let trimmed = java_trim(text);
    let u: Vec<u16> = trimmed.encode_utf16().collect();
    let broken = |msg: String| {
        JavaError::new(
            "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.exc.InvalidFormatException",
            format!(
                "Cannot access contents of TextNode as binary due to broken Base64 encoding: {msg}"
            ),
        )
    };
    let report = |ch: u16, index: usize, extra: Option<&str>| -> JavaError {
        let c = String::from_utf16_lossy(&[ch]);
        let mut base = if ch <= 0x20 {
            format!(
                "Illegal white space character (code 0x{ch:x}) as character #{} of 4-char base64 unit: can only used between units",
                index + 1
            )
        } else if ch == u16::from(b'=') {
            format!(
                "Unexpected padding character ('=') as character #{} of 4-char base64 unit: padding only legal as 3rd or 4th character",
                index + 1
            )
        } else if (0x7F..=0x9F).contains(&ch) {
            format!("Illegal character (code 0x{ch:x}) in base64 content")
        } else {
            format!("Illegal character '{c}' (code 0x{ch:x}) in base64 content")
        };
        if let Some(extra) = extra {
            base = format!("{base}: {extra}");
        }
        broken(base)
    };
    let eof = || {
        broken("Unexpected end of base64-encoded String: base64 variant 'MIME-NO-LINEFEEDS' expects padding (one or more '=' characters) at the end. This Base64Variant might have been incorrectly configured".to_owned())
    };
    let mut out = Vec::new();
    let mut ptr = 0usize;
    let len = u.len();
    'main: loop {
        let mut ch;
        loop {
            if ptr >= len {
                break 'main;
            }
            ch = u[ptr];
            ptr += 1;
            if ch > 0x20 {
                break;
            }
        }
        let Some(bits) = base64_value(ch) else {
            return Err(report(ch, 0, None));
        };
        let mut data = bits;
        if ptr >= len {
            return Err(eof());
        }
        ch = u[ptr];
        ptr += 1;
        let Some(bits) = base64_value(ch) else {
            return Err(report(ch, 1, None));
        };
        data = (data << 6) | bits;
        if ptr >= len {
            return Err(eof());
        }
        ch = u[ptr];
        ptr += 1;
        match base64_value(ch) {
            None => {
                if ch != u16::from(b'=') {
                    return Err(report(ch, 2, None));
                }
                if ptr >= len {
                    return Err(eof());
                }
                ch = u[ptr];
                ptr += 1;
                if ch != u16::from(b'=') {
                    return Err(report(ch, 3, Some("expected padding character '='")));
                }
                data >>= 4;
                out.push(data as u8);
                continue;
            }
            Some(bits) => data = (data << 6) | bits,
        }
        if ptr >= len {
            return Err(eof());
        }
        ch = u[ptr];
        ptr += 1;
        match base64_value(ch) {
            None => {
                if ch != u16::from(b'=') {
                    return Err(report(ch, 3, None));
                }
                data >>= 2;
                out.push((data >> 8) as u8);
                out.push(data as u8);
            }
            Some(bits) => {
                data = (data << 6) | bits;
                out.push((data >> 16) as u8);
                out.push((data >> 8) as u8);
                out.push(data as u8);
            }
        }
    }
    Ok(out)
}
