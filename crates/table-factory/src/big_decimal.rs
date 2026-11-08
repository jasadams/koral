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

//! The part of `java.math.BigDecimal` that `DecimalData.fromBigDecimal` needs: parsing a
//! string as `new BigDecimal(String)` does, the precision, and rounding to a scale
//! (`HALF_UP`), with Java's messages. The unscaled value is kept as decimal digits, so a
//! value is exact however long it is.

use std::fmt;

/// Start code points of the Basic Multilingual Plane decimal-digit blocks (`Nd`) of Java 25's
/// `Character.digit(char, 10)`; each block holds the digits 0 to 9 in order. Java's
/// `char`-based parsers see a supplementary-plane digit as two surrogates, never a digit.
const DIGIT_BLOCKS: [u32; 37] = [
    0x30, 0x660, 0x6F0, 0x7C0, 0x966, 0x9E6, 0xA66, 0xAE6, 0xB66, 0xBE6, 0xC66, 0xCE6, 0xD66,
    0xDE6, 0xE50, 0xED0, 0xF20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90,
    0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

/// Java `Character.digit(char, 10)` for a UTF-16 unit: the value of a decimal digit of any
/// Basic Multilingual Plane script.
pub fn character_digit(unit: u16) -> Option<u32> {
    let cp = u32::from(unit);
    let block = DIGIT_BLOCKS.partition_point(|&start| start <= cp);
    if block == 0 {
        return None;
    }
    let start = DIGIT_BLOCKS[block - 1];
    (cp < start + 10).then(|| cp - start)
}

/// A `java.lang.NumberFormatException`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NumberFormatError {
    /// The exception message, `None` for Java's `null` message.
    pub message: Option<String>,
    /// The message of the `ArrayIndexOutOfBoundsException` Java attaches as the cause, if any.
    pub cause_message: Option<String>,
}

impl NumberFormatError {
    fn new(message: &str) -> Self {
        Self {
            message: Some(message.to_owned()),
            cause_message: None,
        }
    }

    fn out_of_bounds(index: usize, length: usize) -> Self {
        Self {
            message: None,
            cause_message: Some(format!("Index {index} out of bounds for length {length}")),
        }
    }
}

impl fmt::Display for NumberFormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.message {
            Some(m) => write!(f, "{m}"),
            None => write!(f, "null"),
        }
    }
}

impl std::error::Error for NumberFormatError {}

/// `java.math.BigDecimal`: `unscaled * 10^-scale`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BigDecimal {
    negative: bool,
    /// Decimal digits of the magnitude with no leading zero; `"0"` for zero.
    digits: String,
    scale: i32,
}

impl BigDecimal {
    /// `new BigDecimal(String)`: Java's `BigDecimal(char[], int, int, MathContext)` over the
    /// UTF-16 units of `text`, with its two code paths (up to 18 characters after the sign, and
    /// longer) and its messages.
    pub fn parse(text: &str) -> Result<Self, NumberFormatError> {
        let units: Vec<u16> = text.encode_utf16().collect();
        let total = units.len();
        // Java's `in[offset]` on an empty array.
        let at = |i: usize| -> Result<u16, NumberFormatError> {
            units
                .get(i)
                .copied()
                .ok_or_else(|| NumberFormatError::out_of_bounds(i, total))
        };
        let mut offset = 0usize;
        let mut len = total;
        let first = at(0)?;
        let mut negative = false;
        if first == u16::from(b'-') {
            negative = true;
            offset += 1;
            len -= 1;
        } else if first == u16::from(b'+') {
            offset += 1;
            len -= 1;
        }

        let compact = len <= 18;
        let mut dot = false;
        let mut exp: i64 = 0;
        let mut scl: i64 = 0;
        let mut digits = String::new();
        while len > 0 {
            let c = units[offset];
            if let Some(d) = character_digit(c) {
                digits.push(char::from(b'0' + d as u8));
                if dot {
                    scl += 1;
                }
            } else if c == u16::from(b'.') {
                if dot {
                    return Err(NumberFormatError::new(
                        "Character array contains more than one decimal point.",
                    ));
                }
                dot = true;
            } else if c == u16::from(b'e') || c == u16::from(b'E') {
                // Java's own int-range test of the exponent is applied to the adjusted scale
                // below: `1e2147483648` parses, with scale -2147483648.
                exp = parse_exponent(&units, offset, len)?;
                break;
            } else if compact {
                let shown = String::from_utf16_lossy(&[c]);
                return Err(NumberFormatError::new(&format!(
                    "Character {shown} is neither a decimal digit number, decimal point, nor \"e\" notation exponential mark."
                )));
            } else {
                return Err(NumberFormatError::new(
                    "Character array is missing \"e\" notation exponential mark.",
                ));
            }
            offset += 1;
            len -= 1;
        }
        if digits.is_empty() {
            return Err(NumberFormatError::new("No digits found."));
        }
        let scale = scl - exp;
        if scale > i64::from(i32::MAX) || scale < i64::from(i32::MIN) {
            return Err(NumberFormatError::new("Exponent overflow."));
        }
        Ok(Self::normalize(negative, digits, scale as i32))
    }

    fn normalize(negative: bool, digits: String, scale: i32) -> Self {
        let trimmed = digits.trim_start_matches('0');
        if trimmed.is_empty() {
            return Self {
                negative: false,
                digits: "0".to_owned(),
                scale,
            };
        }
        Self {
            negative,
            digits: trimmed.to_owned(),
            scale,
        }
    }

    /// `BigDecimal.valueOf(unscaled, scale)`.
    pub fn from_i128(unscaled: i128, scale: i32) -> Self {
        Self::normalize(unscaled < 0, unscaled.unsigned_abs().to_string(), scale)
    }

    /// `compareTo`: the numeric order, whatever the scales.
    pub(crate) fn compare(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        let (a_zero, b_zero) = (self.digits == "0", other.digits == "0");
        if a_zero || b_zero {
            return match (a_zero, b_zero) {
                (true, true) => Ordering::Equal,
                (true, false) => {
                    if other.negative {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                _ => {
                    if self.negative {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
            };
        }
        if self.negative != other.negative {
            return if self.negative {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        let magnitude = {
            // Align both to the larger scale by appending zeros to the less precise one.
            let scale = self.scale.max(other.scale);
            let pad = |d: &BigDecimal| {
                let extra = (i64::from(scale) - i64::from(d.scale)) as usize;
                format!("{}{}", d.digits, "0".repeat(extra))
            };
            let (a, b) = (pad(self), pad(other));
            a.len().cmp(&b.len()).then_with(|| a.cmp(&b))
        };
        if self.negative {
            magnitude.reverse()
        } else {
            magnitude
        }
    }

    /// The digits and scale with trailing zeros of the unscaled value removed (zero is `"0"`
    /// at scale 0): equal numbers have equal normal forms.
    pub(crate) fn normal_form(&self) -> (bool, String, i64) {
        if self.digits == "0" {
            return (false, "0".to_owned(), 0);
        }
        let trimmed = self.digits.trim_end_matches('0');
        let removed = (self.digits.len() - trimmed.len()) as i64;
        (
            self.negative,
            trimmed.to_owned(),
            i64::from(self.scale) - removed,
        )
    }

    /// `toString()`: scientific notation when the scale is negative or the adjusted exponent is
    /// below -6.
    pub fn to_java_string(&self) -> String {
        let sign = if self.negative { "-" } else { "" };
        if self.scale == 0 {
            return format!("{sign}{}", self.digits);
        }
        let adjusted = -i64::from(self.scale) + (self.digits.len() as i64 - 1);
        if self.scale > 0 && adjusted >= -6 {
            let point = self.digits.len() as i64 - i64::from(self.scale);
            if point > 0 {
                let (int, frac) = self.digits.split_at(point as usize);
                return format!("{sign}{int}.{frac}");
            }
            return format!("{sign}0.{}{}", "0".repeat((-point) as usize), self.digits);
        }
        let mut out = String::from(sign);
        out.push_str(&self.digits[..1]);
        if self.digits.len() > 1 {
            out.push('.');
            out.push_str(&self.digits[1..]);
        }
        if adjusted != 0 {
            out.push('E');
            if adjusted > 0 {
                out.push('+');
            }
            out.push_str(&adjusted.to_string());
        }
        out
    }

    /// `toPlainString()`.
    pub fn to_plain_string(&self) -> String {
        let sign = if self.negative { "-" } else { "" };
        if self.scale == 0 {
            return format!("{sign}{}", self.digits);
        }
        if self.scale < 0 {
            if self.digits == "0" {
                return "0".to_owned();
            }
            return format!(
                "{sign}{}{}",
                self.digits,
                "0".repeat((-i64::from(self.scale)) as usize)
            );
        }
        let point = self.digits.len() as i64 - i64::from(self.scale);
        if point > 0 {
            let (int, frac) = self.digits.split_at(point as usize);
            format!("{sign}{int}.{frac}")
        } else {
            format!("{sign}0.{}{}", "0".repeat((-point) as usize), self.digits)
        }
    }

    /// `stripTrailingZeros()`: zero is `BigDecimal.ZERO`. `ArithmeticException: Overflow` when the
    /// stripped scale would be below `Integer.MIN_VALUE`.
    pub fn strip_trailing_zeros(&self) -> Result<Self, ArithmeticError> {
        if self.digits == "0" {
            return Ok(Self {
                negative: false,
                digits: "0".to_owned(),
                scale: 0,
            });
        }
        let trimmed = self.digits.trim_end_matches('0');
        let removed = (self.digits.len() - trimmed.len()) as i64;
        let scale = i32::try_from(i64::from(self.scale) - removed)
            .map_err(|_| ArithmeticError("Overflow".to_owned()))?;
        Ok(Self {
            negative: self.negative,
            digits: trimmed.to_owned(),
            scale,
        })
    }

    /// `precision()`: the number of digits of the unscaled value (1 for zero).
    pub fn precision(&self) -> u32 {
        self.digits.len() as u32
    }

    /// `scale()`.
    pub fn scale(&self) -> i32 {
        self.scale
    }

    /// `signum() < 0`.
    pub fn is_negative(&self) -> bool {
        self.negative
    }

    /// `unscaledValue()` as a decimal digit string of the magnitude.
    pub fn digits(&self) -> &str {
        &self.digits
    }

    /// The unscaled value when it fits an `i128`.
    pub fn unscaled_i128(&self) -> Option<i128> {
        let magnitude: u128 = self.digits.parse().ok()?;
        if self.negative {
            (magnitude <= i128::MAX as u128 + 1).then(|| (magnitude as i128).wrapping_neg())
        } else {
            i128::try_from(magnitude).ok()
        }
    }

    /// `setScale(newScale, RoundingMode.HALF_UP)`.
    ///
    /// `Ok(None)` is a result with so many digits (more than 4096 added zeros) that it cannot
    /// fit any `DecimalData` precision; the caller rejects it as Java's precision check would,
    /// without building it. `Err` is Java's `ArithmeticException`.
    pub fn set_scale_half_up(&self, new_scale: i32) -> Result<Option<Self>, ArithmeticError> {
        if new_scale == self.scale {
            return Ok(Some(self.clone()));
        }
        // A zero is zero at any scale, before the scale arithmetic is checked.
        if self.digits == "0" {
            return Ok(Some(Self {
                negative: false,
                digits: "0".to_owned(),
                scale: new_scale,
            }));
        }
        // `checkScale(long)` of the difference.
        let raise = i64::from(new_scale) - i64::from(self.scale);
        let drop = -raise;
        // `checkScale(long)` of `scale - newScale`.
        if drop > i64::from(i32::MAX) {
            return Err(ArithmeticError("Overflow".to_owned()));
        }
        if raise > i64::from(i32::MAX) {
            return Err(ArithmeticError("Underflow".to_owned()));
        }
        if raise > 0 {
            // Multiply by 10^raise.
            if raise >= BIG_INTEGER_MAX_POWER_TEN {
                return Err(ArithmeticError(
                    "BigInteger would overflow supported range".to_owned(),
                ));
            }
            if raise > 4096 {
                return Ok(None);
            }
            let mut digits = self.digits.clone();
            digits.push_str(&"0".repeat(raise as usize));
            return Ok(Some(Self {
                negative: self.negative,
                digits,
                scale: new_scale,
            }));
        }
        // Divide by 10^drop, rounding half away from zero.
        if drop >= BIG_INTEGER_MAX_POWER_TEN {
            return Err(ArithmeticError(
                "BigInteger would overflow supported range".to_owned(),
            ));
        }
        let drop = drop as usize;
        if drop > self.digits.len() {
            return Ok(Some(Self {
                negative: false,
                digits: "0".to_owned(),
                scale: new_scale,
            }));
        }
        let keep = self.digits.len() - drop;
        let (head, tail) = self.digits.split_at(keep);
        let round_up = tail.as_bytes().first().is_some_and(|&b| b >= b'5');
        let mut kept = if head.is_empty() {
            "0".to_owned()
        } else {
            head.to_owned()
        };
        if round_up {
            kept = increment(&kept);
        }
        Ok(Some(Self::normalize(self.negative, kept, new_scale)))
    }
}

/// The smallest power of ten `BigDecimal.setScale` refuses to build (`BigInteger would overflow
/// supported range`), found by running it: 715,827,882 is built (in seconds, a number of that many
/// digits) and 715,827,883 is refused. The tests exercise the refused side only; building the
/// other side in Java takes that long and memory.
const BIG_INTEGER_MAX_POWER_TEN: i64 = 715_827_883;

/// A `java.lang.ArithmeticException`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArithmeticError(pub String);

impl fmt::Display for ArithmeticError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ArithmeticError {}

fn increment(digits: &str) -> String {
    let mut bytes: Vec<u8> = digits.bytes().collect();
    let mut i = bytes.len();
    loop {
        if i == 0 {
            bytes.insert(0, b'1');
            break;
        }
        i -= 1;
        if bytes[i] == b'9' {
            bytes[i] = b'0';
        } else {
            bytes[i] += 1;
            break;
        }
    }
    String::from_utf8(bytes).expect("ASCII digits")
}

/// `BigDecimal.parseExp`: `units[offset]` is the `e`/`E`; `len` counts from it.
fn parse_exponent(units: &[u16], offset: usize, len: usize) -> Result<i64, NumberFormatError> {
    let total = units.len();
    let at = |i: usize| -> Result<u16, NumberFormatError> {
        units
            .get(i)
            .copied()
            .ok_or_else(|| NumberFormatError::out_of_bounds(i, total))
    };
    let mut offset = offset + 1;
    let mut c = at(offset)?;
    let mut len = len as i64 - 1;
    let negative = c == u16::from(b'-');
    if negative || c == u16::from(b'+') {
        offset += 1;
        c = at(offset)?;
        len -= 1;
    }
    if len <= 0 {
        return Err(NumberFormatError::new("No digits found."));
    }
    while len > 10 && character_digit(c) == Some(0) {
        offset += 1;
        c = at(offset)?;
        len -= 1;
    }
    if len > 10 {
        return Err(NumberFormatError::new("Too many nonzero exponent digits."));
    }
    let mut exp: i64 = 0;
    loop {
        let Some(v) = character_digit(c) else {
            return Err(NumberFormatError::new("Not a digit."));
        };
        exp = exp * 10 + i64::from(v);
        if len == 1 {
            break;
        }
        offset += 1;
        c = at(offset)?;
        len -= 1;
    }
    Ok(if negative { -exp } else { exp })
}
