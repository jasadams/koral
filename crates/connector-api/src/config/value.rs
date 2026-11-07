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
// Modified for Koral from flink-core configuration value conversion at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Configuration value kinds, conversions and legacy list/map serialization.

use super::splitter::StructuredOptionsSplitter;
use super::{ConfigError, MemorySize, TimeUtils, is_java_whitespace, java_trim};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::time::Duration;

/// Origin kind of a configuration string, used to reproduce Flink's
/// object-typed conversion rules while storing values as strings.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ValueKind {
    Boolean,
    Int,
    Long,
    Float,
    Double,
    String,
    Duration,
    MemorySize,
    Enum,
    List,
    Map,
}

/// A raw configuration value: either one canonical string with its origin kind
/// and Java `toString` text, or a map assembled from prefix keys.
#[derive(Clone, PartialEq, Eq)]
pub enum ConfigValue {
    Scalar {
        text: String,
        kind: ValueKind,
        display: String,
    },
    Map(BTreeMap<String, String>),
}

impl ConfigValue {
    pub fn scalar(text: impl Into<String>, kind: ValueKind) -> Self {
        let text = text.into();
        Self::Scalar {
            display: text.clone(),
            text,
            kind,
        }
    }

    pub(crate) fn scalar_with_display(
        text: impl Into<String>,
        kind: ValueKind,
        display: impl Into<String>,
    ) -> Self {
        Self::Scalar {
            text: text.into(),
            kind,
            display: display.into(),
        }
    }

    pub fn kind(&self) -> ValueKind {
        match self {
            Self::Scalar { kind, .. } => *kind,
            Self::Map(_) => ValueKind::Map,
        }
    }

    pub fn text(&self) -> String {
        match self {
            Self::Scalar { text, .. } => text.clone(),
            Self::Map(map) => serialize_string_map(
                &map.iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            ),
        }
    }

    /// Java `toString` of the raw object: `PT3H` for a duration, `[a, b]` for a
    /// list and `{k=v}` for a map.
    pub(crate) fn display_text(&self) -> String {
        match self {
            Self::Scalar { display, .. } => display.clone(),
            Self::Map(map) => display_map(
                &map.iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            ),
        }
    }
}

impl fmt::Debug for ConfigValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConfigValue")
            .field("kind", &self.kind())
            .field("value", &"******")
            .finish()
    }
}

/// Enumeration of a fixed set of string names, matching Java enum constants and
/// their `toString` values.
pub trait ConfigEnum: Clone + PartialEq + Sized + 'static {
    const VARIANTS: &'static [Self];
    fn name(&self) -> &'static str;
    fn type_name() -> &'static str {
        std::any::type_name::<Self>()
    }
}

pub(crate) fn parse_enum<E: ConfigEnum>(text: &str) -> Result<E, ConfigError> {
    let upper = text.to_uppercase();
    E::VARIANTS
        .iter()
        .find(|variant| variant.name().to_uppercase() == upper)
        .cloned()
        .ok_or_else(|| {
            ConfigError::new(format!(
                "Could not parse value for enum {}. Expected one of: [[{}]]",
                E::type_name(),
                enum_variants_string::<E>()
            ))
        })
}

pub(crate) fn format_enum<E: ConfigEnum>(value: &E) -> String {
    value.name().to_owned()
}

pub(crate) fn enum_variants_string<E: ConfigEnum>() -> String {
    E::VARIANTS
        .iter()
        .map(ConfigEnum::name)
        .collect::<Vec<_>>()
        .join(", ")
}

/// A value that has a canonical configuration string representation.
pub trait ToConfigString {
    fn to_config_string(&self) -> String;
}

impl ToConfigString for String {
    fn to_config_string(&self) -> String {
        self.clone()
    }
}

impl ToConfigString for str {
    fn to_config_string(&self) -> String {
        self.to_owned()
    }
}

impl ToConfigString for bool {
    fn to_config_string(&self) -> String {
        self.to_string()
    }
}

impl ToConfigString for i32 {
    fn to_config_string(&self) -> String {
        self.to_string()
    }
}

impl ToConfigString for i64 {
    fn to_config_string(&self) -> String {
        self.to_string()
    }
}

impl ToConfigString for f32 {
    fn to_config_string(&self) -> String {
        java_float_to_string(*self)
    }
}

impl ToConfigString for f64 {
    fn to_config_string(&self) -> String {
        java_double_to_string(*self)
    }
}

impl ToConfigString for Duration {
    fn to_config_string(&self) -> String {
        TimeUtils::format_with_highest_unit(*self)
    }
}

impl ToConfigString for MemorySize {
    fn to_config_string(&self) -> String {
        self.to_string()
    }
}

impl<T: ToConfigString> ToConfigString for Vec<T> {
    fn to_config_string(&self) -> String {
        serialize_list(self, &|value: &T| value.to_config_string())
    }
}

impl ToConfigString for HashMap<String, String> {
    fn to_config_string(&self) -> String {
        serialize_string_map(self)
    }
}

pub(crate) fn convert_to_string<T: ToConfigString + ?Sized>(value: &T) -> String {
    value.to_config_string()
}

fn edge_needs_quote(character: char) -> bool {
    character <= ' ' || is_java_whitespace(character)
}

/// Quotes elements the legacy splitter would otherwise lose: empty text and text
/// with leading or trailing whitespace, in addition to Flink's own rule.
fn escape_element(text: &str, chars_to_escape: &[&str]) -> String {
    let force = text.is_empty()
        || text.chars().next().is_some_and(edge_needs_quote)
        || text.chars().next_back().is_some_and(edge_needs_quote);
    if force {
        format!("'{}'", text.replace('\'', "''"))
    } else {
        StructuredOptionsSplitter::escape_with_single_quote(text, chars_to_escape)
    }
}

pub(crate) fn serialize_list<T>(values: &[T], format: &dyn Fn(&T) -> String) -> String {
    let elements: Vec<String> = values.iter().map(format).collect();
    join_list(&elements)
}

fn join_list(elements: &[String]) -> String {
    elements
        .iter()
        .map(|element| escape_element(element, &[";"]))
        .collect::<Vec<_>>()
        .join(";")
}

/// Serializes a list and rejects elements the legacy syntax cannot read back.
pub(crate) fn serialize_list_checked<T>(
    values: &[T],
    format: &dyn Fn(&T) -> Result<String, ConfigError>,
) -> Result<String, ConfigError> {
    let elements = values
        .iter()
        .map(format)
        .collect::<Result<Vec<String>, _>>()?;
    let text = join_list(&elements);
    if StructuredOptionsSplitter::split_escaped(&text, ';')? == elements {
        Ok(text)
    } else {
        Err(ConfigError::new(
            "The list cannot be represented in the legacy list syntax.",
        ))
    }
}

pub(crate) fn serialize_string_map(map: &HashMap<String, String>) -> String {
    let mut entries: Vec<(&String, &String)> = map.iter().collect();
    entries.sort_by(|left, right| left.0.cmp(right.0));
    entries
        .into_iter()
        .map(|(key, value)| format!("{key}:{}", escape_element(value, &[":"])))
        .collect::<Vec<_>>()
        .join(",")
}

/// Serializes a map and rejects keys and values the legacy syntax cannot read
/// back: keys containing `,` or `:`, keys with edge whitespace or an empty key,
/// and values containing `,`.
pub(crate) fn serialize_string_map_checked(
    map: &HashMap<String, String>,
) -> Result<String, ConfigError> {
    let text = serialize_string_map(map);
    match parse_string_map(&text) {
        Ok(parsed) if parsed == *map => Ok(text),
        _ => Err(ConfigError::new(
            "The map cannot be represented in the legacy map syntax.",
        )),
    }
}

pub(crate) fn display_list(items: &[String]) -> String {
    format!("[{}]", items.join(", "))
}

pub(crate) fn display_map(map: &HashMap<String, String>) -> String {
    let mut entries: Vec<(&String, &String)> = map.iter().collect();
    entries.sort_by(|left, right| left.0.cmp(right.0));
    let rendered: Vec<String> = entries
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect();
    format!("{{{}}}", rendered.join(", "))
}

/// Java `Duration.toString`.
pub(crate) fn java_duration_to_string(duration: Duration) -> String {
    let total = duration.as_secs();
    let nanos = duration.subsec_nanos();
    if total == 0 && nanos == 0 {
        return "PT0S".to_owned();
    }
    let hours = total / 3600;
    let minutes = (total % 3600) / 60;
    let seconds = total % 60;
    let mut text = String::from("PT");
    if hours != 0 {
        text.push_str(&format!("{hours}H"));
    }
    if minutes != 0 {
        text.push_str(&format!("{minutes}M"));
    }
    if seconds == 0 && nanos == 0 && text.len() > 2 {
        return text;
    }
    text.push_str(&seconds.to_string());
    if nanos > 0 {
        text.push('.');
        text.push_str(format!("{nanos:09}").trim_end_matches('0'));
    }
    text.push('S');
    text
}

pub(crate) fn parse_list_with<E>(
    text: &str,
    parse: &dyn Fn(&str) -> Result<E, ConfigError>,
) -> Result<Vec<E>, ConfigError> {
    StructuredOptionsSplitter::split_escaped(text, ';')?
        .into_iter()
        .map(|element| parse(&element))
        .collect()
}

pub(crate) fn parse_string_map(text: &str) -> Result<HashMap<String, String>, ConfigError> {
    let mut map = HashMap::new();
    for entry in StructuredOptionsSplitter::split_escaped(text, ',')? {
        let pair = StructuredOptionsSplitter::split_escaped(&entry, ':')?;
        if pair.len() != 2 {
            return Err(ConfigError::new(
                "Map item is not a key-value pair (missing ':'?)",
            ));
        }
        if let Some(previous) = map.insert(pair[0].clone(), pair[1].clone()) {
            return Err(ConfigError::new(format!(
                "Duplicate key {} (attempted merging values {} and {})",
                pair[0], previous, pair[1]
            )));
        }
    }
    Ok(map)
}

pub(crate) fn parse_boolean(text: &str) -> Result<bool, ConfigError> {
    match text.to_uppercase().as_str() {
        "TRUE" => Ok(true),
        "FALSE" => Ok(false),
        _ => Err(ConfigError::new(format!(
            "Unrecognized option for boolean: {text}. Expected either true or false(case insensitive)"
        ))),
    }
}

pub(crate) fn parse_int(text: &str, source: ValueKind) -> Result<i32, ConfigError> {
    if source == ValueKind::Long {
        let value = parse_i64(text, ValueKind::Long)?;
        if i32::try_from(value).is_ok() {
            return Ok(value as i32);
        }
        return Err(ConfigError::new(format!(
            "Configuration value {value} overflows/underflows the integer type."
        )));
    }
    text.parse::<i32>()
        .map_err(|_| ConfigError::new(format!("Could not parse value '{text}' as an integer.")))
}

pub(crate) fn parse_i64(text: &str, source: ValueKind) -> Result<i64, ConfigError> {
    if source == ValueKind::Int {
        return text
            .parse::<i32>()
            .map(i64::from)
            .map_err(|_| ConfigError::new(format!("Could not parse value '{text}' as a long.")));
    }
    text.parse::<i64>()
        .map_err(|_| ConfigError::new(format!("Could not parse value '{text}' as a long.")))
}

pub(crate) fn parse_float(text: &str, source: ValueKind) -> Result<f32, ConfigError> {
    if source == ValueKind::Double {
        let value = parse_double(text, ValueKind::Double)?;
        let smallest = f32::from_bits(1) as f64;
        let largest = f32::MAX as f64;
        if value == 0.0
            || (value >= smallest && value <= largest)
            || (value >= -largest && value <= -smallest)
        {
            return Ok(value as f32);
        }
        return Err(ConfigError::new(format!(
            "Configuration value {} overflows/underflows the float type.",
            java_double_to_string(value)
        )));
    }
    parse_java_float(text)
}

pub(crate) fn parse_double(text: &str, source: ValueKind) -> Result<f64, ConfigError> {
    if source == ValueKind::Float {
        return parse_java_float(text).map(f64::from);
    }
    parse_java_double(text)
}

pub(crate) fn parse_java_float(text: &str) -> Result<f32, ConfigError> {
    let text = java_trim(text);
    if text.is_empty() {
        return Err(ConfigError::new("empty floating-point value"));
    }
    if let Some(special) = parse_special_float(text) {
        return Ok(special as f32);
    }
    let normalized = strip_float_suffix(text);
    if is_special_like(normalized) {
        return Err(ConfigError::new(format!(
            "Could not parse value '{text}' as a float."
        )));
    }
    normalized
        .parse::<f32>()
        .map_err(|_| ConfigError::new(format!("Could not parse value '{text}' as a float.")))
}

pub(crate) fn parse_java_double(text: &str) -> Result<f64, ConfigError> {
    let text = java_trim(text);
    if text.is_empty() {
        return Err(ConfigError::new("empty floating-point value"));
    }
    if let Some(special) = parse_special_float(text) {
        return Ok(special);
    }
    let normalized = strip_float_suffix(text);
    if is_special_like(normalized) {
        return Err(ConfigError::new(format!(
            "Could not parse value '{text}' as a double."
        )));
    }
    normalized
        .parse::<f64>()
        .map_err(|_| ConfigError::new(format!("Could not parse value '{text}' as a double.")))
}

fn strip_float_suffix(text: &str) -> &str {
    text.strip_suffix('f')
        .or_else(|| text.strip_suffix('F'))
        .or_else(|| text.strip_suffix('d'))
        .or_else(|| text.strip_suffix('D'))
        .unwrap_or(text)
}

fn parse_special_float(text: &str) -> Option<f64> {
    let (sign, rest) = match text.as_bytes().first() {
        Some(b'+') => (Some(false), &text[1..]),
        Some(b'-') => (Some(true), &text[1..]),
        _ => (None, text),
    };
    if rest == "NaN" {
        return Some(f64::NAN);
    }
    if rest == "Infinity" {
        return Some(if sign == Some(true) {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        });
    }
    None
}

fn is_special_like(text: &str) -> bool {
    let rest = text
        .strip_prefix('+')
        .or_else(|| text.strip_prefix('-'))
        .unwrap_or(text);
    rest.eq_ignore_ascii_case("nan")
        || rest.eq_ignore_ascii_case("infinity")
        || rest.eq_ignore_ascii_case("inf")
}

/// Java `Float.toString`.
pub(crate) fn java_float_to_string(value: f32) -> String {
    if value.is_nan() {
        return "NaN".to_owned();
    }
    if value == f32::INFINITY {
        return "Infinity".to_owned();
    }
    if value == f32::NEG_INFINITY {
        return "-Infinity".to_owned();
    }
    let scientific = format!("{:e}", value.abs());
    let scientific = nearest_float_decimal(value.abs(), &scientific);
    format_java_number(value.is_sign_negative(), value.abs() as f64, &scientific)
}

/// Java's float printer resolves decimal ties toward the even final digit. Rust's
/// shortest representation can choose the odd neighbour when both round-trip.
fn nearest_float_decimal(value: f32, scientific: &str) -> String {
    let (mantissa, exponent) = scientific.split_once('e').expect("scientific format");
    let exponent: i32 = exponent.parse().expect("scientific exponent");
    let digits: String = mantissa
        .chars()
        .filter(|character| *character != '.')
        .collect();
    if digits.len() < 2 {
        return scientific.to_owned();
    }
    let mut last = digits.as_bytes()[digits.len() - 1];
    if last <= b'1' {
        return scientific.to_owned();
    }
    last -= 1;
    let mut candidate_digits = digits[..digits.len() - 1].to_owned();
    candidate_digits.push(char::from(last));
    let scale = exponent - (digits.len() as i32 - 1);
    let candidate_text = format!("{candidate_digits}e{scale}");
    let Ok(candidate_value) = candidate_text.parse::<f32>() else {
        return scientific.to_owned();
    };
    if candidate_value != value {
        return scientific.to_owned();
    }
    let Ok(current_value) = format!("{digits}e{scale}").parse::<f64>() else {
        return scientific.to_owned();
    };
    let Ok(candidate_value) = candidate_text.parse::<f64>() else {
        return scientific.to_owned();
    };
    let exact = f64::from(value);
    let current_distance = (current_value - exact).abs();
    let candidate_distance = (candidate_value - exact).abs();
    let even = last.is_multiple_of(2);
    if candidate_distance < current_distance || (candidate_distance == current_distance && even) {
        let mut result = candidate_digits;
        let mut result_exponent = exponent;
        while result.len() > 1 && result.ends_with('0') {
            result.pop();
            result_exponent += 1;
        }
        if result.len() == 1 {
            format!("{result}e{result_exponent}")
        } else {
            format!("{}.{}e{result_exponent}", &result[..1], &result[1..])
        }
    } else {
        scientific.to_owned()
    }
}

/// Java `Double.toString` shape using Rust's shortest round-trip digits, which
/// match JDK 19+ for the values checked; the smallest subnormals can differ
/// (for example `f32::from_bits(1)` prints `1.0E-45` where JDK 25 prints `1.4E-45`).
pub(crate) fn java_double_to_string(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_owned();
    }
    if value == f64::INFINITY {
        return "Infinity".to_owned();
    }
    if value == f64::NEG_INFINITY {
        return "-Infinity".to_owned();
    }
    format_java_number(
        value.is_sign_negative(),
        value.abs(),
        &format!("{:e}", value.abs()),
    )
}

fn format_java_number(negative: bool, absolute: f64, scientific: &str) -> String {
    if absolute == 0.0 {
        return if negative {
            "-0.0".to_owned()
        } else {
            "0.0".to_owned()
        };
    }
    let (mantissa, exponent) = scientific.split_once('e').expect("scientific format");
    let exponent: i32 = exponent.parse().expect("scientific exponent");
    let digits: String = mantissa
        .chars()
        .filter(|character| *character != '.')
        .collect();
    let mut output = String::new();
    if (-3..7).contains(&exponent) {
        if exponent >= 0 {
            let integer_length = (exponent + 1) as usize;
            if digits.len() <= integer_length {
                output.push_str(&digits);
                for _ in digits.len()..integer_length {
                    output.push('0');
                }
                output.push_str(".0");
            } else {
                output.push_str(&digits[..integer_length]);
                output.push('.');
                output.push_str(&digits[integer_length..]);
            }
        } else {
            output.push_str("0.");
            for _ in 0..(-exponent - 1) {
                output.push('0');
            }
            output.push_str(&digits);
        }
    } else {
        output.push_str(&digits[..1]);
        output.push('.');
        if digits.len() > 1 {
            output.push_str(&digits[1..]);
        } else {
            output.push('0');
        }
        output.push('E');
        output.push_str(&exponent.to_string());
    }
    if negative {
        format!("-{output}")
    } else {
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversion_messages_match_flink() {
        assert_eq!(
            parse_boolean("notbool").unwrap_err().to_string(),
            "Unrecognized option for boolean: notbool. Expected either true or false(case insensitive)"
        );
        assert_eq!(
            parse_int("2147483657", ValueKind::Long)
                .unwrap_err()
                .to_string(),
            "Configuration value 2147483657 overflows/underflows the integer type."
        );
        assert_eq!(
            parse_float("1.7976931348623157E308", ValueKind::Double)
                .unwrap_err()
                .to_string(),
            "Configuration value 1.7976931348623157E308 overflows/underflows the float type."
        );
    }

    #[test]
    fn enum_message_lists_variants() {
        #[derive(Clone, Debug, PartialEq)]
        enum Sample {
            First,
            Second,
        }

        impl ConfigEnum for Sample {
            const VARIANTS: &'static [Self] = &[Self::First, Self::Second];

            fn name(&self) -> &'static str {
                match self {
                    Self::First => "FIRST",
                    Self::Second => "SECOND",
                }
            }
        }

        assert_eq!(
            parse_enum::<Sample>("third").unwrap_err().to_string(),
            format!(
                "Could not parse value for enum {}. Expected one of: [[FIRST, SECOND]]",
                Sample::type_name()
            )
        );
    }
}
