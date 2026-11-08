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
// Modified for Koral from the behaviour of OpenJDK 25 java.time.format.DateTimeFormatter
// (`ofPattern` and `format`) at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! `DateTimeFormatter.ofPattern(pattern).withZone(zone).format(Instant.ofEpochMilli(...))` for
//! the pattern letters that do not depend on a locale.

use super::ZoneId;

/// The error of [`DateTimeFormatter::of_pattern`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PatternError {
    /// The `IllegalArgumentException` Java throws, as its message.
    Illegal(String),
    /// A pattern letter whose output Java takes from the default locale or a week definition,
    /// which this crate does not have.
    Unsupported(char),
}

impl std::fmt::Display for PatternError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Illegal(message) => {
                write!(formatter, "java.lang.IllegalArgumentException: {message}")
            }
            Self::Unsupported(letter) => write!(
                formatter,
                "the pattern letter '{letter}' is not supported: Java takes its text or week definition from the default locale"
            ),
        }
    }
}

impl std::error::Error for PatternError {}

fn illegal(message: impl Into<String>) -> PatternError {
    PatternError::Illegal(message.into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Field {
    Year,
    YearOfEra,
    MonthOfYear,
    DayOfMonth,
    DayOfYear,
    QuarterOfYear,
    ClockHourOfDay,
    HourOfAmPm,
    ClockHourOfAmPm,
    HourOfDay,
    MinuteOfHour,
    SecondOfMinute,
    NanoOfSecond,
    NanoOfDay,
    MilliOfDay,
    /// `F`: the aligned week of the month, which is the occurrence of the weekday in it.
    AlignedWeekOfMonth,
    /// `g`: `JulianFields.MODIFIED_JULIAN_DAY`.
    ModifiedJulianDay,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SignStyle {
    Normal,
    ExceedsPad,
    NotNegative,
}

#[derive(Clone, Debug)]
enum Item {
    Literal(String),
    Value {
        field: Field,
        min: usize,
        max: usize,
        sign: SignStyle,
    },
    /// `appendValueReduced(field, 2, 2, 2000)`.
    ReducedYear(Field),
    Fraction(usize),
    /// An `OffsetIdPrinterParser`: its pattern index and the text of a zero offset.
    Offset(usize, &'static str),
    ZoneId,
    Optional(Vec<Item>),
    /// A `PadPrinterParserDecorator`: the width, and the item padded with spaces on the left.
    Pad(usize, Box<Item>),
}

/// `OffsetIdPrinterParser.PATTERNS`.
const OFFSET_PATTERNS: [&str; 22] = [
    "+HH",
    "+HHmm",
    "+HH:mm",
    "+HHMM",
    "+HH:MM",
    "+HHMMss",
    "+HH:MM:ss",
    "+HHMMSS",
    "+HH:MM:SS",
    "+HHmmss",
    "+HH:mm:ss",
    "+H",
    "+Hmm",
    "+H:mm",
    "+HMM",
    "+H:MM",
    "+HMMss",
    "+H:MM:ss",
    "+HMMSS",
    "+H:MM:SS",
    "+Hmmss",
    "+H:mm:ss",
];

/// A `DateTimeFormatter` with a zone, for formatting an `Instant`.
#[derive(Clone, Debug)]
pub struct DateTimeFormatter {
    items: Vec<Item>,
    zone: ZoneId,
}

impl DateTimeFormatter {
    /// `DateTimeFormatter.ofPattern(pattern)` with the zone UTC; see [`Self::with_zone`].
    pub fn of_pattern(pattern: &str) -> Result<Self, PatternError> {
        let units: Vec<char> = pattern.chars().collect();
        let (items, _) = parse(&units, 0, false, pattern)?;
        Ok(Self {
            items,
            zone: ZoneId::utc_offset(),
        })
    }

    /// `withZone`.
    pub fn with_zone(mut self, zone: ZoneId) -> Self {
        self.zone = zone;
        self
    }

    /// `format(Instant.ofEpochMilli(millis))`.
    pub fn format_epoch_millis(&self, millis: i64) -> String {
        let moment = Moment::new(millis, self.zone.offset_seconds_at(millis));
        let mut out = String::new();
        format_items(&self.items, &moment, &self.zone, &mut out);
        out
    }
}

/// `DateTimeFormatterBuilder.parsePattern`; returns the items and the position after them.
fn parse(
    pattern: &[char],
    mut position: usize,
    optional: bool,
    text: &str,
) -> Result<(Vec<Item>, usize), PatternError> {
    let mut items = Vec::new();
    while position < pattern.len() {
        let current = pattern[position];
        if current.is_ascii_alphabetic() {
            let start = position;
            position += 1;
            while position < pattern.len() && pattern[position] == current {
                position += 1;
            }
            let (letter, count, pad) = if current == 'p' {
                // `p` pads the item of the letters that follow it, by its own count.
                match pattern.get(position) {
                    Some(&next) if next.is_ascii_alphabetic() => {
                        let width = position - start;
                        let next_start = position;
                        position += 1;
                        while position < pattern.len() && pattern[position] == next {
                            position += 1;
                        }
                        (next, position - next_start, width)
                    }
                    _ => {
                        return Err(illegal(format!(
                            "Pad letter 'p' must be followed by valid pad pattern: {text}"
                        )));
                    }
                }
            } else {
                (current, position - start, 0)
            };
            let item = parse_letter(letter, count)?;
            items.push(if pad > 0 {
                Item::Pad(pad, Box::new(item))
            } else {
                item
            });
        } else if current == '\'' {
            let start = position;
            position += 1;
            while position < pattern.len() {
                if pattern[position] == '\'' {
                    if position + 1 < pattern.len() && pattern[position + 1] == '\'' {
                        position += 1;
                    } else {
                        break;
                    }
                }
                position += 1;
            }
            if position >= pattern.len() {
                return Err(illegal(format!(
                    "Pattern ends with an incomplete string literal: {text}"
                )));
            }
            let literal: String = pattern[start + 1..position].iter().collect();
            items.push(Item::Literal(if literal.is_empty() {
                "'".to_owned()
            } else {
                literal.replace("\'\'", "'")
            }));
            position += 1;
        } else if current == '[' {
            let (inner, next) = parse(pattern, position + 1, true, text)?;
            items.push(Item::Optional(inner));
            position = next;
        } else if current == ']' {
            if !optional {
                return Err(illegal(
                    "Pattern invalid as it contains ] without previous [",
                ));
            }
            return Ok((items, position + 1));
        } else if matches!(current, '{' | '}' | '#') {
            return Err(illegal(format!(
                "Pattern includes reserved character: '{current}'"
            )));
        } else {
            items.push(Item::Literal(current.to_string()));
            position += 1;
        }
    }
    Ok((items, position))
}

fn value(field: Field, min: usize, max: usize, sign: SignStyle) -> Result<Item, PatternError> {
    if !(1..=19).contains(&min) {
        return Err(illegal(format!(
            "The minimum width must be from 1 to 19 inclusive but was {min}"
        )));
    }
    Ok(Item::Value {
        field,
        min,
        max,
        sign,
    })
}

/// `DateTimeFormatterBuilder.parseField` and the zone and offset letters of `parsePattern`.
fn parse_letter(letter: char, count: usize) -> Result<Item, PatternError> {
    let too_many = || illegal(format!("Too many pattern letters: {letter}"));
    let field = match letter {
        'u' => Some(Field::Year),
        'y' => Some(Field::YearOfEra),
        'M' | 'L' => Some(Field::MonthOfYear),
        'd' => Some(Field::DayOfMonth),
        'D' => Some(Field::DayOfYear),
        'Q' | 'q' => Some(Field::QuarterOfYear),
        'k' => Some(Field::ClockHourOfDay),
        'K' => Some(Field::HourOfAmPm),
        'h' => Some(Field::ClockHourOfAmPm),
        'H' => Some(Field::HourOfDay),
        'm' => Some(Field::MinuteOfHour),
        's' => Some(Field::SecondOfMinute),
        'S' => Some(Field::NanoOfSecond),
        'n' => Some(Field::NanoOfDay).map(|_| Field::NanoOfSecond),
        'N' => Some(Field::NanoOfDay),
        'A' => Some(Field::MilliOfDay),
        'F' => Some(Field::AlignedWeekOfMonth),
        'g' => Some(Field::ModifiedJulianDay),
        _ => None,
    };
    if let Some(field) = field {
        return match letter {
            'u' | 'y' => {
                if count == 2 {
                    Ok(Item::ReducedYear(field))
                } else if count < 4 {
                    value(field, count, 19, SignStyle::Normal)
                } else {
                    value(field, count, 19, SignStyle::ExceedsPad)
                }
            }
            'M' | 'L' | 'Q' | 'q' => match count {
                1 => value(field, 1, 19, SignStyle::Normal),
                2 => value(field, 2, 2, SignStyle::NotNegative),
                3..=5 => Err(PatternError::Unsupported(letter)),
                _ => Err(too_many()),
            },
            'S' => {
                if count > 9 {
                    Err(illegal(format!(
                        "Minimum width must be from 0 to 9 inclusive but was {count}"
                    )))
                } else {
                    Ok(Item::Fraction(count))
                }
            }
            'd' | 'h' | 'H' | 'k' | 'K' | 'm' | 's' => match count {
                1 => value(field, 1, 19, SignStyle::Normal),
                2 => value(field, 2, 2, SignStyle::NotNegative),
                _ => Err(too_many()),
            },
            'D' => match count {
                1 => value(field, 1, 19, SignStyle::Normal),
                2 | 3 => value(field, count, 3, SignStyle::NotNegative),
                _ => Err(too_many()),
            },
            'F' => {
                if count == 1 {
                    value(field, 1, 19, SignStyle::Normal)
                } else {
                    Err(too_many())
                }
            }
            'g' => value(field, count, 19, SignStyle::Normal),
            _ => value(field, count, 19, SignStyle::NotNegative),
        };
    }
    match letter {
        'V' => {
            if count == 2 {
                Ok(Item::ZoneId)
            } else {
                Err(illegal(format!("Pattern letter count must be 2: {letter}")))
            }
        }
        'Z' => match count {
            1..=3 => Ok(Item::Offset(3, "+0000")),
            5 => Ok(Item::Offset(6, "Z")),
            4 => Err(PatternError::Unsupported(letter)),
            _ => Err(too_many()),
        },
        'X' | 'x' => {
            if count > 5 {
                return Err(too_many());
            }
            let index = count + usize::from(count != 1);
            let zero = if letter == 'X' {
                "Z"
            } else if count == 1 {
                "+00"
            } else if count.is_multiple_of(2) {
                "+0000"
            } else {
                "+00:00"
            };
            Ok(Item::Offset(index, zero))
        }
        'O' => match count {
            1 | 4 => Err(PatternError::Unsupported(letter)),
            _ => Err(illegal(format!(
                "Pattern letter count must be 1 or 4: {letter}"
            ))),
        },
        'G' | 'E' | 'a' | 'e' | 'c' | 'Y' | 'w' | 'W' | 'B' | 'z' | 'v' => {
            Err(PatternError::Unsupported(letter))
        }
        _ => Err(illegal(format!("Unknown pattern letter: {letter}"))),
    }
}

/// The fields of an instant in a zone.
struct Moment {
    year: i64,
    month: i64,
    day: i64,
    day_of_year: i64,
    hour: i64,
    minute: i64,
    second: i64,
    nano: i64,
    offset_seconds: i32,
}

impl Moment {
    fn new(epoch_millis: i64, offset_seconds: i32) -> Self {
        let local_millis = i128::from(epoch_millis) + i128::from(offset_seconds) * 1000;
        let days = local_millis.div_euclid(86_400_000);
        let millis_of_day = local_millis.rem_euclid(86_400_000) as i64;
        let (year, month, day) = civil_from_days(days as i64);
        let day_of_year = days as i64 - days_from_civil(year, 1, 1) + 1;
        Self {
            year,
            month,
            day,
            day_of_year,
            hour: millis_of_day / 3_600_000,
            minute: millis_of_day / 60_000 % 60,
            second: millis_of_day / 1000 % 60,
            nano: millis_of_day % 1000 * 1_000_000,
            offset_seconds,
        }
    }

    fn get(&self, field: Field) -> i64 {
        match field {
            Field::Year => self.year,
            Field::YearOfEra => {
                if self.year >= 1 {
                    self.year
                } else {
                    1 - self.year
                }
            }
            Field::MonthOfYear => self.month,
            Field::DayOfMonth => self.day,
            Field::DayOfYear => self.day_of_year,
            Field::QuarterOfYear => (self.month - 1) / 3 + 1,
            Field::ClockHourOfDay => {
                if self.hour == 0 {
                    24
                } else {
                    self.hour
                }
            }
            Field::HourOfAmPm => self.hour % 12,
            Field::ClockHourOfAmPm => {
                let hour = self.hour % 12;
                if hour == 0 { 12 } else { hour }
            }
            Field::HourOfDay => self.hour,
            Field::MinuteOfHour => self.minute,
            Field::SecondOfMinute => self.second,
            Field::NanoOfSecond => self.nano,
            Field::NanoOfDay => {
                ((self.hour * 60 + self.minute) * 60 + self.second) * 1_000_000_000 + self.nano
            }
            Field::AlignedWeekOfMonth => (self.day - 1) / 7 + 1,
            Field::ModifiedJulianDay => days_from_civil(self.year, self.month, self.day) + 40_587,
            Field::MilliOfDay => {
                ((self.hour * 60 + self.minute) * 60 + self.second) * 1000 + self.nano / 1_000_000
            }
        }
    }
}

/// Howard Hinnant's `civil_from_days`: days since 1970-01-01 to the proleptic Gregorian date.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    (if month <= 2 { year + 1 } else { year }, month, day)
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let shifted_month = if month > 2 { month - 3 } else { month + 9 };
    let day_of_year = (153 * shifted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn format_items(items: &[Item], moment: &Moment, zone: &ZoneId, out: &mut String) {
    for item in items {
        match item {
            Item::Literal(text) => out.push_str(text),
            Item::Value {
                field,
                min,
                max,
                sign,
            } => {
                format_value(moment.get(*field), *min, *max, *sign, out);
            }
            Item::ReducedYear(field) => {
                // `abs(value) % 100`, two digits.
                let reduced = moment.get(*field).unsigned_abs() % 100;
                out.push_str(&format!("{reduced:02}"));
            }
            Item::Fraction(width) => {
                let digits = format!("{:09}", moment.nano);
                out.push_str(&digits[..*width]);
            }
            Item::Offset(index, zero) => format_offset(moment.offset_seconds, *index, zero, out),
            Item::ZoneId => out.push_str(zone.get_id()),
            Item::Optional(inner) => format_items(inner, moment, zone, out),
            Item::Pad(width, inner) => {
                let mark = out.len();
                format_items(std::slice::from_ref(inner), moment, zone, out);
                let length = out[mark..].encode_utf16().count();
                assert!(
                    length <= *width,
                    "java.time.DateTimeException: Cannot print as output of {length} characters exceeds pad width of {width}"
                );
                out.insert_str(mark, &" ".repeat(width - length));
            }
        }
    }
}

/// `NumberPrinterParser.format`.
fn format_value(value: i64, min: usize, max: usize, sign: SignStyle, out: &mut String) {
    let digits = value.unsigned_abs().to_string();
    assert!(
        digits.len() <= max,
        "java.time.DateTimeException: the value {value} exceeds the maximum print width of {max}"
    );
    if value >= 0 {
        if sign == SignStyle::ExceedsPad && min < 19 && value >= 10_i64.pow(min as u32) {
            out.push('+');
        }
    } else {
        assert!(
            sign != SignStyle::NotNegative,
            "java.time.DateTimeException: the value {value} cannot be negative according to the SignStyle"
        );
        out.push('-');
    }
    for _ in digits.len()..min {
        out.push('0');
    }
    out.push_str(&digits);
}

/// `OffsetIdPrinterParser.format`.
fn format_offset(total_seconds: i32, index: usize, zero: &str, out: &mut String) {
    if total_seconds == 0 {
        out.push_str(zero);
        return;
    }
    let pattern = OFFSET_PATTERNS[index];
    let absolute_hours = (total_seconds / 3600 % 100).unsigned_abs();
    let absolute_minutes = (total_seconds / 60 % 60).unsigned_abs();
    let absolute_seconds = (total_seconds % 60).unsigned_abs();
    let padded_hour = pattern.starts_with("+HH");
    let colon = pattern.contains(':');
    // The index of the pattern is its type: 0 hours, 1 optional minutes, 2 minutes, ...
    let kind = index % 11;
    let mark = out.len();
    let mut output = absolute_hours;
    out.push(if total_seconds < 0 { '-' } else { '+' });
    if padded_hour || absolute_hours >= 10 {
        out.push_str(&format!("{absolute_hours:02}"));
    } else {
        out.push_str(&absolute_hours.to_string());
    }
    if (3..=8).contains(&kind)
        || (kind >= 9 && absolute_seconds > 0)
        || (kind >= 1 && absolute_minutes > 0)
    {
        if colon {
            out.push(':');
        }
        out.push_str(&format!("{absolute_minutes:02}"));
        output += absolute_minutes;
        if kind == 7 || kind == 8 || (kind >= 5 && absolute_seconds > 0) {
            if colon {
                out.push(':');
            }
            out.push_str(&format!("{absolute_seconds:02}"));
            output += absolute_seconds;
        }
    }
    if output == 0 {
        out.truncate(mark);
        out.push_str(zero);
    }
}
