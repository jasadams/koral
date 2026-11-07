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
// Modified for Koral from flink-core-api configuration/MemorySize.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `MemorySize`: a non-negative byte count with parsing and formatting.

use super::{ConfigError, java_trim};
use std::cmp::Ordering;
use std::fmt;

const ORDERED_UNITS: [MemoryUnit; 5] = [
    MemoryUnit::Bytes,
    MemoryUnit::KiloBytes,
    MemoryUnit::MegaBytes,
    MemoryUnit::GigaBytes,
    MemoryUnit::TeraBytes,
];

/// Flink `MemorySize`.
#[derive(Clone, Copy, Debug, Default, Hash, PartialEq, Eq)]
pub struct MemorySize {
    bytes: i64,
}

impl MemorySize {
    pub const ZERO: Self = Self { bytes: 0 };
    pub const MAX_VALUE: Self = Self { bytes: i64::MAX };

    /// Flink's constructor rejects negative input.
    pub const fn new(bytes: i64) -> Self {
        assert!(bytes >= 0, "bytes must be >= 0");
        Self { bytes }
    }

    /// Flink `ofMebiBytes`, including the Java `<< 20` shift semantics.
    pub const fn of_mebi_bytes(mebi_bytes: i64) -> Self {
        Self::new(((mebi_bytes as u64) << 20) as i64)
    }

    pub const fn get_bytes(self) -> i64 {
        self.bytes
    }

    pub const fn get_kibi_bytes(self) -> i64 {
        self.bytes >> 10
    }

    /// Flink returns a Java `int` here.
    pub const fn get_mebi_bytes(self) -> i32 {
        (self.bytes >> 20) as i32
    }

    pub const fn get_gibi_bytes(self) -> i64 {
        self.bytes >> 30
    }

    pub const fn get_tebi_bytes(self) -> i64 {
        self.bytes >> 40
    }

    pub fn to_human_readable_string(self) -> String {
        let highest = ORDERED_UNITS
            .into_iter()
            .rfind(|unit| self.bytes > unit.multiplier())
            .unwrap_or(MemoryUnit::Bytes);
        if highest == MemoryUnit::Bytes {
            format!("{} bytes", self.bytes)
        } else {
            let approximate = self.bytes as f64 / highest.multiplier() as f64;
            format!(
                "{}{} ({} bytes)",
                format_fixed_three(approximate),
                highest.units()[1],
                self.bytes
            )
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn add(self, other: Self) -> Self {
        Self::new(self.bytes.checked_add(other.bytes).expect("long overflow"))
    }

    pub fn subtract(self, other: Self) -> Self {
        Self::new(self.bytes.checked_sub(other.bytes).expect("long overflow"))
    }

    pub fn multiply(self, multiplier: f64) -> Self {
        if multiplier < 0.0 {
            panic!("multiplier must be >= 0");
        }
        if multiplier.is_nan() {
            panic!(
                "Character N is neither a decimal digit number, decimal point, nor \"e\" notation exponential mark."
            );
        }
        if multiplier == f64::INFINITY {
            panic!(
                "Character I is neither a decimal digit number, decimal point, nor \"e\" notation exponential mark."
            );
        }
        if multiplier == 0.0 {
            return Self::ZERO;
        }

        // `BigDecimal.valueOf(bytes).multiply(BigDecimal.valueOf(multiplier))`
        // multiplied as exact decimal digits, then truncated by `longValue`.
        let (multiplier_digits, scale) = decimal_digits(multiplier);
        let product =
            multiply_decimal_digits(self.bytes.to_string().as_bytes(), &multiplier_digits);
        let (integer_digits, has_fraction) = truncate_decimal_product(&product, scale);
        let integer = std::str::from_utf8(&integer_digits).expect("ASCII digits");
        let integer = integer.trim_start_matches('0');
        let integer = if integer.is_empty() { "0" } else { integer };
        let maximum = i64::MAX.to_string();
        if integer.len() > maximum.len()
            || (integer.len() == maximum.len() && integer > maximum.as_str())
            || (integer == maximum.as_str() && has_fraction)
        {
            panic!("long overflow");
        }
        Self::new(integer.parse().expect("fits into i64"))
    }

    pub fn divide(self, divisor: i64) -> Self {
        assert!(divisor >= 0, "divisor must be != 0");
        assert!(divisor != 0, "/ by zero");
        Self::new(self.bytes / divisor)
    }

    /// Flink `MemorySize.parse`.
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        Self::parse_bytes(text).map(Self::new)
    }

    /// Flink `MemorySize.parse` with a default unit. The suffix-less overload
    /// keeps the name `parse`; this one follows the `<name>_with_<param>` rule.
    pub fn parse_with_default_unit(text: &str, default: MemoryUnit) -> Result<Self, ConfigError> {
        if !MemoryUnit::has_unit(text)? {
            return Self::parse(&format!("{}{}", text, default.units()[0]));
        }
        Self::parse(text)
    }

    /// Flink `MemorySize.parseBytes`.
    pub fn parse_bytes(text: &str) -> Result<i64, ConfigError> {
        let trimmed = java_trim(text);
        if trimmed.is_empty() {
            return Err(ConfigError::new(
                "argument is an empty- or whitespace-only string",
            ));
        }
        let position = leading_ascii_digits(trimmed);
        let number = &trimmed[..position];
        let unit = java_trim(&trimmed[position..]).to_lowercase();
        if number.is_empty() {
            return Err(ConfigError::new("text does not start with a number"));
        }
        let value: i64 = number.parse().map_err(|_| {
            ConfigError::new(format!(
                "The value '{number}' cannot be re represented as 64bit number (numeric overflow)."
            ))
        })?;
        let multiplier = MemoryUnit::parse(&unit)?.map_or(1, MemoryUnit::multiplier);
        value.checked_mul(multiplier).ok_or_else(|| {
            ConfigError::new(format!(
                "The value '{text}' cannot be re represented as 64bit number of bytes (numeric overflow)."
            ))
        })
    }
}

impl Ord for MemorySize {
    fn cmp(&self, other: &Self) -> Ordering {
        self.bytes.cmp(&other.bytes)
    }
}

impl PartialOrd for MemorySize {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for MemorySize {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut highest = MemoryUnit::Bytes;
        for (index, unit) in ORDERED_UNITS.into_iter().enumerate() {
            #[allow(clippy::manual_is_multiple_of)]
            if self.bytes % unit.multiplier() != 0 {
                highest = if index == 0 {
                    MemoryUnit::Bytes
                } else {
                    ORDERED_UNITS[index - 1]
                };
                break;
            }
        }
        write!(
            formatter,
            "{} {}",
            self.bytes / highest.multiplier(),
            highest.units()[1]
        )
    }
}

/// Flink `MemorySize.MemoryUnit`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum MemoryUnit {
    Bytes,
    KiloBytes,
    MegaBytes,
    GigaBytes,
    TeraBytes,
}

impl MemoryUnit {
    pub const fn units(self) -> &'static [&'static str] {
        match self {
            Self::Bytes => &["b", "bytes"],
            Self::KiloBytes => &["k", "kb", "kibibytes"],
            Self::MegaBytes => &["m", "mb", "mebibytes"],
            Self::GigaBytes => &["g", "gb", "gibibytes"],
            Self::TeraBytes => &["t", "tb", "tebibytes"],
        }
    }

    pub const fn multiplier(self) -> i64 {
        match self {
            Self::Bytes => 1,
            Self::KiloBytes => 1024,
            Self::MegaBytes => 1024 * 1024,
            Self::GigaBytes => 1024 * 1024 * 1024,
            Self::TeraBytes => 1024 * 1024 * 1024 * 1024,
        }
    }

    pub fn parse(unit: &str) -> Result<Option<Self>, ConfigError> {
        for candidate in ORDERED_UNITS {
            if candidate.units().contains(&unit) {
                return Ok(Some(candidate));
            }
        }
        if unit.is_empty() {
            Ok(None)
        } else {
            Err(ConfigError::new(format!(
                "Memory size unit '{}' does not match any of the recognized units: {}",
                unit,
                Self::get_all_units()
            )))
        }
    }

    pub fn has_unit(text: &str) -> Result<bool, ConfigError> {
        let trimmed = java_trim(text);
        if trimmed.is_empty() {
            return Err(ConfigError::new(
                "argument is an empty- or whitespace-only string",
            ));
        }
        let unit = java_trim(&trimmed[leading_ascii_digits(trimmed)..]).to_lowercase();
        Ok(!unit.is_empty())
    }

    pub fn get_all_units() -> String {
        "(b | bytes) / (k | kb | kibibytes) / (m | mb | mebibytes) / (g | gb | gibibytes) / (t | tb | tebibytes)".to_owned()
    }
}

fn leading_ascii_digits(text: &str) -> usize {
    text.as_bytes()
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count()
}

/// Splits a positive finite double into its shortest round-trip decimal digits
/// and scale: value = digits * 10^-scale.
fn decimal_digits(value: f64) -> (Vec<u8>, i32) {
    let text = format!("{value}");
    let (integer, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let mut digits: Vec<u8> = integer.bytes().chain(fraction.bytes()).collect();
    let mut scale = fraction.len() as i32;
    let Some(first_non_zero) = digits.iter().position(|digit| *digit != b'0') else {
        return (vec![b'0'], 0);
    };
    digits.drain(..first_non_zero);
    while digits.len() > 1 && digits.last() == Some(&b'0') {
        digits.pop();
        scale -= 1;
    }
    (digits, scale)
}

fn multiply_decimal_digits(left: &[u8], right: &[u8]) -> Vec<u8> {
    let mut columns = vec![0u32; left.len() + right.len()];
    for (left_index, left_digit) in left.iter().rev().enumerate() {
        for (right_index, right_digit) in right.iter().rev().enumerate() {
            columns[left_index + right_index] +=
                u32::from(left_digit - b'0') * u32::from(right_digit - b'0');
        }
    }
    let mut carry = 0u32;
    for column in &mut columns {
        let value = *column + carry;
        *column = value % 10;
        carry = value / 10;
    }
    while carry > 0 {
        columns.push(carry % 10);
        carry /= 10;
    }
    while columns.len() > 1 && columns.last() == Some(&0) {
        columns.pop();
    }
    columns
        .iter()
        .rev()
        .map(|digit| *digit as u8 + b'0')
        .collect()
}

fn truncate_decimal_product(product: &[u8], scale: i32) -> (Vec<u8>, bool) {
    if scale <= 0 {
        let mut integer = product.to_vec();
        integer.extend(std::iter::repeat_n(b'0', (-scale) as usize));
        (integer, false)
    } else {
        let scale = scale as usize;
        if product.len() <= scale {
            (vec![b'0'], product.iter().any(|digit| *digit != b'0'))
        } else {
            let split = product.len() - scale;
            (
                product[..split].to_vec(),
                product[split..].iter().any(|digit| *digit != b'0'),
            )
        }
    }
}

/// Formats a non-negative finite value like Java's `String.format("%.3f")`:
/// the shortest round-trip decimal is rounded half up to three places.
fn format_fixed_three(value: f64) -> String {
    let text = format!("{value}");
    let (integer, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let mut fraction_digits: Vec<u8> = fraction.bytes().collect();
    while fraction_digits.len() < 4 {
        fraction_digits.push(b'0');
    }
    let round_up = fraction_digits[3] >= b'5';
    let mut digits: Vec<u8> = integer
        .bytes()
        .chain(fraction_digits[..3].iter().copied())
        .collect();
    if round_up {
        let mut index = digits.len();
        loop {
            if index == 0 {
                digits.insert(0, b'1');
                break;
            }
            index -= 1;
            if digits[index] == b'9' {
                digits[index] = b'0';
            } else {
                digits[index] += 1;
                break;
            }
        }
    }
    let split = digits.len() - 3;
    format!(
        "{}.{}",
        std::str::from_utf8(&digits[..split]).expect("ASCII digits"),
        std::str::from_utf8(&digits[split..]).expect("ASCII digits")
    )
}
