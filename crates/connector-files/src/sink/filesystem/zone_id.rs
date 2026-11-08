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
// Modified for Koral from OpenJDK 25 java.time.{ZoneId,ZoneOffset} at the behaviour of
// OpenJDK 25.

//! `java.time.ZoneId`: `Z`, offsets, `UTC`, `GMT` and `UT` with an optional offset, and the
//! region ids of the time zone database, whose rules come from `jiff`.

use jiff::Timestamp;
use jiff::tz::TimeZone;
use std::fmt;

/// A `java.time.ZoneId`: a `ZoneOffset`, a region id (`UTC`, `GMT`, `UT`, each with an optional
/// offset) that always has one offset, or a region of the time zone database.
#[derive(Clone, Debug)]
pub struct ZoneId {
    id: String,
    rules: Rules,
}

#[derive(Clone, Debug)]
enum Rules {
    Fixed(i32),
    Region(TimeZone),
}

impl PartialEq for ZoneId {
    /// `ZoneRegion.equals` and `ZoneOffset.equals`: the id (an offset's id is its total).
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for ZoneId {}

/// The error of [`ZoneId::of`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZoneIdError {
    /// The exception Java throws, as `class: message`.
    Java(String),
}

impl fmt::Display for ZoneIdError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Java(text) => formatter.write_str(text),
        }
    }
}

impl std::error::Error for ZoneIdError {}

fn date_time_exception(message: impl AsRef<str>) -> ZoneIdError {
    ZoneIdError::Java(format!("java.time.DateTimeException: {}", message.as_ref()))
}

/// The names of `jiff`'s time zone database that Java's `ZoneId.of` rejects with an unknown
/// time-zone ID error (Java's database lacks them; `EST`, `MST` and `HST` are only in its
/// `ZoneId.SHORT_IDS`). `GMT+0` and `GMT-0` are not here because `ZoneId.of` reads them as an
/// offset before it looks for a region.
const NOT_IN_JAVA: [&str; 5] = ["EST", "MST", "HST", "ROC", "Factory"];

impl ZoneId {
    /// `ZoneOffset.UTC`.
    pub fn utc_offset() -> Self {
        Self {
            id: "Z".to_owned(),
            rules: Rules::Fixed(0),
        }
    }

    /// `ZoneId.systemDefault`: the zone `jiff` finds for the system (`TZ`, `/etc/localtime`), or
    /// `GMT` when it has none that is named, as `TimeZone.getDefault` falls back to `GMT`.
    pub fn system_default() -> Self {
        jiff::tz::TimeZone::system()
            .iana_name()
            .and_then(|name| Self::of(name).ok())
            .unwrap_or_else(|| Self {
                id: "GMT".to_owned(),
                rules: Rules::Fixed(0),
            })
    }

    /// `ZoneOffset.ofTotalSeconds`.
    pub fn of_offset_seconds(seconds: i32) -> Result<Self, ZoneIdError> {
        if !(-18 * 3600..=18 * 3600).contains(&seconds) {
            return Err(date_time_exception(
                "Zone offset not in valid range: -18:00 to +18:00",
            ));
        }
        Ok(Self {
            id: offset_id(seconds),
            rules: Rules::Fixed(seconds),
        })
    }

    /// `ZoneId.of`.
    pub fn of(zone_id: &str) -> Result<Self, ZoneIdError> {
        let units: Vec<u16> = zone_id.encode_utf16().collect();
        if units.len() <= 1 || zone_id.starts_with(['+', '-']) {
            return Self::offset_from_id(zone_id);
        }
        for prefix in ["UTC", "GMT", "UT"] {
            if zone_id.starts_with(prefix) {
                return Self::with_prefix(zone_id, prefix);
            }
        }
        Self::region(zone_id)
    }

    /// `ZoneRegion.ofId`: a region id of the time zone database. The names are compared as
    /// written; `jiff` looks them up without regard to case, Java does not.
    fn region(zone_id: &str) -> Result<Self, ZoneIdError> {
        // `ZoneRegion.checkName`: letters, and from the second character digits and `/ ~ . _ + -`.
        let units: Vec<u16> = zone_id.encode_utf16().collect();
        let valid = units.len() >= 2
            && units.iter().enumerate().all(|(index, &unit)| {
                let c = char::from_u32(u32::from(unit)).unwrap_or('\u{0}');
                c.is_ascii_alphabetic()
                    || (index > 0
                        && (c.is_ascii_digit() || matches!(c, '/' | '~' | '.' | '_' | '+' | '-')))
            });
        if !valid {
            return Err(date_time_exception(format!(
                "Invalid ID for region-based ZoneId, invalid format: {zone_id}"
            )));
        }
        let known = !NOT_IN_JAVA.contains(&zone_id)
            && jiff::tz::db()
                .available()
                .any(|name| name.as_str() == zone_id);
        match jiff::tz::db().get(zone_id) {
            Ok(zone) if known => Ok(Self {
                id: zone_id.to_owned(),
                rules: Rules::Region(zone),
            }),
            _ => Err(ZoneIdError::Java(format!(
                "java.time.zone.ZoneRulesException: Unknown time-zone ID: {zone_id}"
            ))),
        }
    }

    /// `ZoneId.ofWithPrefix`.
    fn with_prefix(zone_id: &str, prefix: &str) -> Result<Self, ZoneIdError> {
        if zone_id.len() == prefix.len() {
            return Ok(Self {
                id: prefix.to_owned(),
                rules: Rules::Fixed(0),
            });
        }
        if !zone_id[prefix.len()..].starts_with(['+', '-']) {
            return Self::region(zone_id);
        }
        match Self::offset_from_id(&zone_id[prefix.len()..]) {
            Ok(offset) if offset.offset_seconds_at(0) == 0 => Ok(Self {
                id: prefix.to_owned(),
                rules: Rules::Fixed(0),
            }),
            Ok(offset) => Ok(Self {
                id: format!("{prefix}{}", offset.id),
                rules: offset.rules,
            }),
            Err(_) => Err(date_time_exception(format!(
                "Invalid ID for offset-based ZoneId: {zone_id}"
            ))),
        }
    }

    /// `ZoneOffset.of`: `Z`, `+h`, `+hh`, `+hhmm`, `+hh:mm`, `+hhmmss` or `+hh:mm:ss`.
    fn offset_from_id(offset_id: &str) -> Result<Self, ZoneIdError> {
        if offset_id == "Z" {
            return Ok(Self::utc_offset());
        }
        let mut units: Vec<u16> = offset_id.encode_utf16().collect();
        if units.len() == 2 {
            units.insert(1, u16::from(b'0'));
        }
        let text = String::from_utf16_lossy(&units);
        let number = |position: usize, preceded_by_colon: bool| -> Result<i32, ZoneIdError> {
            if preceded_by_colon && units[position - 1] != u16::from(b':') {
                return Err(date_time_exception(format!(
                    "Invalid ID for ZoneOffset, colon not found when expected: {text}"
                )));
            }
            let digit = |unit: u16| (u16::from(b'0')..=u16::from(b'9')).contains(&unit);
            let (first, second) = (units[position], units[position + 1]);
            if !digit(first) || !digit(second) {
                return Err(date_time_exception(format!(
                    "Invalid ID for ZoneOffset, non numeric characters found: {text}"
                )));
            }
            Ok(i32::from(first - u16::from(b'0')) * 10 + i32::from(second - u16::from(b'0')))
        };
        let (hours, minutes, seconds) = match units.len() {
            3 => (number(1, false)?, 0, 0),
            5 => (number(1, false)?, number(3, false)?, 0),
            6 => (number(1, false)?, number(4, true)?, 0),
            7 => (number(1, false)?, number(3, false)?, number(5, false)?),
            9 => (number(1, false)?, number(4, true)?, number(7, true)?),
            _ => {
                return Err(date_time_exception(format!(
                    "Invalid ID for ZoneOffset, invalid format: {text}"
                )));
            }
        };
        match units[0] {
            first if first == u16::from(b'-') => {
                Self::of_hours_minutes_seconds(-hours, -minutes, -seconds)
            }
            first if first == u16::from(b'+') => {
                Self::of_hours_minutes_seconds(hours, minutes, seconds)
            }
            _ => Err(date_time_exception(format!(
                "Invalid ID for ZoneOffset, plus/minus not found when expected: {text}"
            ))),
        }
    }

    /// `ZoneOffset.ofHoursMinutesSeconds`.
    fn of_hours_minutes_seconds(
        hours: i32,
        minutes: i32,
        seconds: i32,
    ) -> Result<Self, ZoneIdError> {
        if !(-18..=18).contains(&hours) {
            return Err(date_time_exception(format!(
                "Zone offset hours not in valid range: value {hours} is not in the range -18 to 18"
            )));
        }
        if hours > 0 {
            if minutes < 0 || seconds < 0 {
                return Err(date_time_exception(
                    "Zone offset minutes and seconds must be positive because hours is positive",
                ));
            }
        } else if hours < 0 {
            if minutes > 0 || seconds > 0 {
                return Err(date_time_exception(
                    "Zone offset minutes and seconds must be negative because hours is negative",
                ));
            }
        } else if (minutes > 0 && seconds < 0) || (minutes < 0 && seconds > 0) {
            return Err(date_time_exception(
                "Zone offset minutes and seconds must have the same sign",
            ));
        }
        if !(-59..=59).contains(&minutes) {
            return Err(date_time_exception(format!(
                "Zone offset minutes not in valid range: value {minutes} is not in the range -59 to 59"
            )));
        }
        if !(-59..=59).contains(&seconds) {
            return Err(date_time_exception(format!(
                "Zone offset seconds not in valid range: value {seconds} is not in the range -59 to 59"
            )));
        }
        if hours.abs() == 18 && (minutes | seconds) != 0 {
            return Err(date_time_exception(
                "Zone offset not in valid range: -18:00 to +18:00",
            ));
        }
        Self::of_offset_seconds(hours * 3600 + minutes * 60 + seconds)
    }

    /// `getId`.
    pub fn get_id(&self) -> &str {
        &self.id
    }

    /// `ZoneRules.getOffset(Instant.ofEpochMilli(epoch_millis))`, in seconds.
    ///
    /// `jiff` handles the years -9999 to 9999. An instant before them is before every rule, so it
    /// takes the offset at the start of that range, as Java takes the first offset. An instant
    /// after them is moved back by whole 400-year Gregorian cycles (the calendar, with its weeks,
    /// repeats exactly), which is how the rules after the last transition repeat in both
    /// libraries.
    pub fn offset_seconds_at(&self, epoch_millis: i64) -> i32 {
        match &self.rules {
            Rules::Fixed(seconds) => *seconds,
            Rules::Region(zone) => {
                const CYCLE_SECONDS: i64 = 146_097 * 86_400;
                const LATEST_SECOND: i64 = 253_402_207_200; // 9999-12-30T22:00:00Z, jiff's last.
                let mut seconds = epoch_millis.div_euclid(1000);
                if seconds > LATEST_SECOND {
                    let cycles = (seconds - LATEST_SECOND) / CYCLE_SECONDS + 1;
                    seconds -= cycles * CYCLE_SECONDS;
                }
                let instant = Timestamp::from_second(seconds).unwrap_or(Timestamp::MIN);
                zone.to_offset(instant).seconds()
            }
        }
    }
}

/// `ZoneOffset.getId`.
fn offset_id(total_seconds: i32) -> String {
    if total_seconds == 0 {
        return "Z".to_owned();
    }
    let absolute = total_seconds.abs();
    let hours = absolute / 3600;
    let minutes = absolute / 60 % 60;
    let seconds = absolute % 60;
    let mut text = format!(
        "{}{hours:02}:{minutes:02}",
        if total_seconds < 0 { '-' } else { '+' }
    );
    if seconds != 0 {
        text.push_str(&format!(":{seconds:02}"));
    }
    text
}

impl fmt::Display for ZoneId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.id)
    }
}
