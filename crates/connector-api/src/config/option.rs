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
// {ConfigOption,ConfigOptions,FallbackKey}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink-shaped typed configuration options and their builders.

use super::value::{
    ConfigEnum, ConfigValue, ValueKind, display_list, display_map, format_enum,
    java_duration_to_string, parse_boolean, parse_double, parse_enum, parse_float, parse_i64,
    parse_int, parse_list_with, parse_string_map, serialize_list_checked,
    serialize_string_map_checked,
};
use super::{ConfigError, MemorySize, TimeUtils};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

type ScalarParse<T> = Arc<dyn Fn(&str, ValueKind) -> Result<T, ConfigError> + Send + Sync>;
type ParseValue<T> = Arc<dyn Fn(&ConfigValue) -> Result<T, ConfigError> + Send + Sync>;
type ElementParse<T> = Arc<dyn Fn(&str) -> Result<T, ConfigError> + Send + Sync>;
type FormatValue<T> = Arc<dyn Fn(&T) -> String + Send + Sync>;
type CheckedFormat<T> = Arc<dyn Fn(&T) -> Result<String, ConfigError> + Send + Sync>;

/// A key that is checked when the option's own key is absent.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FallbackKey {
    key: String,
    is_deprecated: bool,
}

impl FallbackKey {
    pub(crate) fn fallback(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            is_deprecated: false,
        }
    }

    pub(crate) fn deprecated(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            is_deprecated: true,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn is_deprecated(&self) -> bool {
        self.is_deprecated
    }

    pub(crate) fn with_prefix(&self, prefix: &str) -> Self {
        Self {
            key: format!("{prefix}{}", self.key),
            is_deprecated: true,
        }
    }
}

impl std::fmt::Display for FallbackKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{{key={}, isDeprecated={}}}",
            self.key, self.is_deprecated
        )
    }
}

/// A typed configuration option. The fewest-parameter Java overload keeps the
/// base name; extra overloads use `_with_<param>`.
pub struct ConfigOption<T> {
    key: String,
    fallback_keys: Vec<FallbackKey>,
    default_value: Option<T>,
    parse: ParseValue<T>,
    format: CheckedFormat<T>,
    display: FormatValue<T>,
    kind: ValueKind,
    is_list: bool,
    is_map: bool,
}

impl<T: Clone> Clone for ConfigOption<T> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            fallback_keys: self.fallback_keys.clone(),
            default_value: self.default_value.clone(),
            parse: Arc::clone(&self.parse),
            format: Arc::clone(&self.format),
            display: Arc::clone(&self.display),
            kind: self.kind,
            is_list: self.is_list,
            is_map: self.is_map,
        }
    }
}

impl<T> ConfigOption<T> {
    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn has_default_value(&self) -> bool {
        self.default_value.is_some()
    }

    pub fn default_value(&self) -> Option<&T> {
        self.default_value.as_ref()
    }

    pub fn has_fallback_keys(&self) -> bool {
        !self.fallback_keys.is_empty()
    }

    pub fn fallback_keys(&self) -> &[FallbackKey] {
        &self.fallback_keys
    }

    pub(crate) fn kind(&self) -> ValueKind {
        self.kind
    }

    pub(crate) fn is_list(&self) -> bool {
        self.is_list
    }

    pub(crate) fn is_map(&self) -> bool {
        self.is_map
    }

    /// Flink `canBePrefixMap`: a map option that is not a list of maps, whose entries
    /// may be set as `<key>.<entry>` keys.
    pub fn can_be_prefix_map(&self) -> bool {
        self.is_map && !self.is_list
    }

    pub(crate) fn parse_value(&self, value: &ConfigValue) -> Result<T, ConfigError> {
        (self.parse)(value)
    }

    pub(crate) fn format_value(&self, value: &T) -> Result<String, ConfigError> {
        (self.format)(value)
    }

    /// Java `toString` of a value of this option.
    pub(crate) fn display_value(&self, value: &T) -> String {
        (self.display)(value)
    }

    pub(crate) fn with_prefix(&self, prefix: &str) -> Self
    where
        T: Clone,
    {
        Self {
            key: format!("{prefix}{}", self.key),
            fallback_keys: self
                .fallback_keys
                .iter()
                .map(|fallback| fallback.with_prefix(prefix))
                .collect(),
            default_value: self.default_value.clone(),
            parse: Arc::clone(&self.parse),
            format: Arc::clone(&self.format),
            display: Arc::clone(&self.display),
            kind: self.kind,
            is_list: self.is_list,
            is_map: self.is_map,
        }
    }
}

impl<T: Clone> ConfigOption<T> {
    pub fn with_fallback_keys<I, S>(self, fallback_keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut merged: Vec<FallbackKey> = fallback_keys
            .into_iter()
            .map(FallbackKey::fallback)
            .collect();
        merged.extend(self.fallback_keys);
        Self {
            fallback_keys: merged,
            ..self
        }
    }

    pub fn with_deprecated_keys<I, S>(self, deprecated_keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut merged = self.fallback_keys;
        merged.extend(deprecated_keys.into_iter().map(FallbackKey::deprecated));
        Self {
            fallback_keys: merged,
            ..self
        }
    }
}

/// Entry point for building a [`ConfigOption`].
pub struct ConfigOptions(());

impl ConfigOptions {
    pub fn key(key: impl Into<String>) -> OptionBuilder {
        OptionBuilder { key: key.into() }
    }
}

pub struct OptionBuilder {
    key: String,
}

impl OptionBuilder {
    pub fn boolean_type(self) -> TypedConfigOptionBuilder<bool> {
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::Boolean,
            Arc::new(|text, _| parse_boolean(text)),
            Arc::new(|value: &bool| value.to_string()),
        )
    }

    pub fn int_type(self) -> TypedConfigOptionBuilder<i32> {
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::Int,
            Arc::new(parse_int),
            Arc::new(|value: &i32| value.to_string()),
        )
    }

    pub fn long_type(self) -> TypedConfigOptionBuilder<i64> {
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::Long,
            Arc::new(parse_i64),
            Arc::new(|value: &i64| value.to_string()),
        )
    }

    pub fn float_type(self) -> TypedConfigOptionBuilder<f32> {
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::Float,
            Arc::new(parse_float),
            Arc::new(|value: &f32| super::value::java_float_to_string(*value)),
        )
    }

    pub fn double_type(self) -> TypedConfigOptionBuilder<f64> {
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::Double,
            Arc::new(parse_double),
            Arc::new(|value: &f64| super::value::java_double_to_string(*value)),
        )
    }

    pub fn string_type(self) -> TypedConfigOptionBuilder<String> {
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::String,
            Arc::new(|text, _| Ok(text.to_owned())),
            Arc::new(|value: &String| value.clone()),
        )
    }

    pub fn duration_type(self) -> TypedConfigOptionBuilder<Duration> {
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::Duration,
            Arc::new(|text, _| TimeUtils::parse_duration(text)),
            Arc::new(|value: &Duration| TimeUtils::format_with_highest_unit(*value)),
        )
        .with_display(Arc::new(|value: &Duration| java_duration_to_string(*value)))
    }

    pub fn memory_type(self) -> TypedConfigOptionBuilder<MemorySize> {
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::MemorySize,
            Arc::new(|text, _| MemorySize::parse(text)),
            Arc::new(|value: &MemorySize| value.to_string()),
        )
    }

    pub fn enum_type<E: ConfigEnum>(self) -> TypedConfigOptionBuilder<E> {
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::Enum,
            Arc::new(|text, _| parse_enum::<E>(text)),
            Arc::new(format_enum::<E>),
        )
    }

    pub fn map_type(self) -> TypedConfigOptionBuilder<HashMap<String, String>> {
        let parse_config_value: ParseValue<HashMap<String, String>> = Arc::new(|raw| match raw {
            ConfigValue::Map(map) => Ok(map
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()),
            ConfigValue::Scalar { text, .. } => parse_string_map(text),
        });
        TypedConfigOptionBuilder::new(
            self.key,
            ValueKind::Map,
            Arc::new(|text, _| parse_string_map(text)),
            Arc::new(|map: &HashMap<String, String>| super::value::serialize_string_map(map)),
        )
        .with_config_value_parser(parse_config_value)
        .with_checked_format(Arc::new(serialize_string_map_checked))
        .with_display(Arc::new(display_map))
    }
}

pub struct TypedConfigOptionBuilder<T> {
    key: String,
    kind: ValueKind,
    parse_scalar: ScalarParse<T>,
    format_scalar: FormatValue<T>,
    display_scalar: FormatValue<T>,
    parse_config_value: Option<ParseValue<T>>,
    checked_format: Option<CheckedFormat<T>>,
}

impl<T: 'static> TypedConfigOptionBuilder<T> {
    fn new(
        key: String,
        kind: ValueKind,
        parse_scalar: ScalarParse<T>,
        format_scalar: FormatValue<T>,
    ) -> Self {
        Self {
            key,
            kind,
            parse_scalar,
            display_scalar: Arc::clone(&format_scalar),
            format_scalar,
            parse_config_value: None,
            checked_format: None,
        }
    }

    fn with_display(mut self, display: FormatValue<T>) -> Self {
        self.display_scalar = display;
        self
    }

    fn with_checked_format(mut self, format: CheckedFormat<T>) -> Self {
        self.checked_format = Some(format);
        self
    }

    fn with_config_value_parser(mut self, parse: ParseValue<T>) -> Self {
        self.parse_config_value = Some(parse);
        self
    }

    fn parse_value(&self) -> ParseValue<T> {
        if let Some(parse) = &self.parse_config_value {
            return Arc::clone(parse);
        }
        let parse = Arc::clone(&self.parse_scalar);
        Arc::new(move |raw: &ConfigValue| match raw {
            ConfigValue::Scalar { text, kind, .. } => parse(text, *kind),
            ConfigValue::Map(_) => Err(ConfigError::new("Expected a scalar configuration value.")),
        })
    }

    pub fn default_value(self, value: T) -> ConfigOption<T> {
        self.build(Some(value))
    }

    pub fn no_default_value(self) -> ConfigOption<T> {
        self.build(None)
    }

    fn build(self, default_value: Option<T>) -> ConfigOption<T> {
        let parse = self.parse_value();
        let format: CheckedFormat<T> = match self.checked_format {
            Some(format) => format,
            None => {
                let format = self.format_scalar;
                Arc::new(move |value: &T| Ok(format(value)))
            }
        };
        ConfigOption {
            key: self.key,
            fallback_keys: Vec::new(),
            default_value,
            parse,
            format,
            display: self.display_scalar,
            kind: self.kind,
            is_list: false,
            is_map: self.kind == ValueKind::Map,
        }
    }

    pub fn as_list(self) -> ListConfigOptionBuilder<T> {
        let parse_scalar = Arc::clone(&self.parse_scalar);
        let element_parse: ElementParse<T> = Arc::new(move |text| parse_scalar(text, self.kind));
        let element_format: CheckedFormat<T> = match self.checked_format {
            Some(format) => format,
            None => {
                let format = self.format_scalar;
                Arc::new(move |value: &T| Ok(format(value)))
            }
        };
        ListConfigOptionBuilder {
            key: self.key,
            element_parse,
            element_format,
            element_display: self.display_scalar,
        }
    }
}

pub struct ListConfigOptionBuilder<E> {
    key: String,
    element_parse: ElementParse<E>,
    element_format: CheckedFormat<E>,
    element_display: FormatValue<E>,
}

impl<E: Clone + 'static> ListConfigOptionBuilder<E> {
    pub fn default_values<I>(self, values: I) -> ConfigOption<Vec<E>>
    where
        I: IntoIterator<Item = E>,
    {
        let values: Vec<E> = values.into_iter().collect();
        self.build(Some(values))
    }

    pub fn no_default_value(self) -> ConfigOption<Vec<E>> {
        self.build(None)
    }

    fn build(self, default_value: Option<Vec<E>>) -> ConfigOption<Vec<E>> {
        let element_parse = self.element_parse;
        let parse: ParseValue<Vec<E>> = Arc::new(move |raw: &ConfigValue| match raw {
            ConfigValue::Scalar { text, .. } => parse_list_with(text, &*element_parse),
            ConfigValue::Map(_) => Err(ConfigError::new("Expected a list configuration value.")),
        });
        let element_format = self.element_format;
        let format: CheckedFormat<Vec<E>> =
            Arc::new(move |values: &Vec<E>| serialize_list_checked(values, &*element_format));
        let element_display = self.element_display;
        let display: FormatValue<Vec<E>> = Arc::new(move |values: &Vec<E>| {
            let items: Vec<String> = values.iter().map(|value| element_display(value)).collect();
            display_list(&items)
        });
        ConfigOption {
            key: self.key,
            fallback_keys: Vec::new(),
            default_value,
            parse,
            format,
            display,
            kind: ValueKind::List,
            is_list: true,
            is_map: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixed_fallback_keys_are_deprecated() {
        let option = ConfigOptions::key("new")
            .int_type()
            .default_value(-1)
            .with_fallback_keys(["old"]);
        assert!(!option.fallback_keys()[0].is_deprecated());
        let prefixed = option.with_prefix("p.");
        assert_eq!(prefixed.key(), "p.new");
        assert_eq!(prefixed.fallback_keys()[0].key(), "p.old");
        assert!(prefixed.fallback_keys()[0].is_deprecated());
    }
}
