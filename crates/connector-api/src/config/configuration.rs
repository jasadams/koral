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
// {Configuration,DelegatingConfiguration,ReadableConfig}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! String-backed configuration objects and the object-safe read traits.

use super::option::ConfigOption;
use super::value::{ConfigEnum, ConfigValue, ValueKind, enum_variants_string, parse_enum};
use super::{ConfigError, ConfigurationUtils, GlobalConfiguration};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};

#[derive(Clone, PartialEq, Eq)]
struct StoredValue {
    text: String,
    kind: ValueKind,
    display: String,
}

/// Object-safe read access to a configuration.
pub trait ReadableConfig {
    fn raw_value(&self, key: &str, can_be_prefix_map: bool) -> Option<ConfigValue>;
    fn contains_key(&self, key: &str) -> bool;
    fn key_set(&self) -> HashSet<String>;
    fn to_map(&self) -> HashMap<String, String>;
    /// Flink's `get(SecurityOptions.ADDITIONAL_SENSITIVE_KEYS)`. It fails for a
    /// malformed `security.redaction.additional-keys` value with the parse error; in
    /// Flink the same read inside the failure handler recurses until the stack
    /// overflows, which has no Rust counterpart.
    fn additional_sensitive_keys(&self) -> Result<Vec<String>, ConfigError> {
        Ok(Vec::new())
    }

    /// Prefix prepended to every option key before lookup; error texts and the
    /// sensitive-key check use the effective key.
    fn key_prefix(&self) -> &str {
        ""
    }

    fn get_string(&self, key: &str, default: &str) -> String {
        self.raw_value(key, false)
            .map(|value| value.text())
            .unwrap_or_else(|| default.to_owned())
    }
}

/// Generic option access layered over the object-safe core trait.
pub trait ReadableConfigOptions: ReadableConfig {
    fn get<T: Clone>(&self, option: &ConfigOption<T>) -> Result<Option<T>, ConfigError> {
        Ok(self
            .get_optional(option)?
            .or_else(|| option.default_value().cloned()))
    }

    fn get_optional<T>(&self, option: &ConfigOption<T>) -> Result<Option<T>, ConfigError> {
        let raw = match raw_value_from_option(self, option) {
            Some(raw) => raw,
            None => return Ok(None),
        };
        let display = raw.display_text();
        let key = format!("{}{}", self.key_prefix(), option.key());
        match option.parse_value(&raw) {
            Ok(value) => Ok(Some(value)),
            // Flink reads the additional keys only here, in the failure handler, so a
            // malformed value replaces the failure being reported (in Flink with a
            // stack overflow, here with the parse error).
            Err(cause) => {
                let sensitive =
                    GlobalConfiguration::is_sensitive(&key, &self.additional_sensitive_keys()?);
                if sensitive {
                    // The cause of a sensitive key is dropped: Flink's keeps it, but its
                    // text can quote the hidden value.
                    Err(ConfigError::new(format!(
                        "Could not parse value for key '{key}'."
                    )))
                } else {
                    Err(ConfigError::with_cause(
                        format!("Could not parse value '{display}' for key '{key}'."),
                        cause,
                    ))
                }
            }
        }
    }

    fn get_with_override_default<T: Clone>(
        &self,
        option: &ConfigOption<T>,
        override_default: T,
    ) -> Result<T, ConfigError> {
        Ok(self.get_optional(option)?.unwrap_or(override_default))
    }

    fn get_value<T>(&self, option: &ConfigOption<T>) -> Option<String> {
        raw_value_from_option(self, option)
            .map(|value| value.display_text())
            .or_else(|| {
                option
                    .default_value()
                    .map(|value| option.display_value(value))
            })
    }

    fn contains<T>(&self, option: &ConfigOption<T>) -> bool {
        raw_value_from_option(self, option).is_some()
    }

    fn get_enum<E: ConfigEnum>(&self, option: &ConfigOption<String>) -> Result<E, ConfigError> {
        let key = format!("{}{}", self.key_prefix(), option.key());
        let text = raw_value_from_option(self, option)
            .map(|value| value.display_text())
            .or_else(|| option.default_value().cloned());
        let Some(text) = text else {
            return Err(ConfigError::new(format!(
                "Value for config option {key} must be one of [{}] (was null)",
                enum_variants_string::<E>()
            )));
        };
        parse_enum::<E>(&text).map_err(|_| {
            ConfigError::new(format!(
                "Value for config option {key} must be one of [{}] (was {})",
                enum_variants_string::<E>(),
                text
            ))
        })
    }
}

impl<R: ReadableConfig + ?Sized> ReadableConfigOptions for R {}

fn raw_value_from_option<R: ReadableConfig + ?Sized, T>(
    config: &R,
    option: &ConfigOption<T>,
) -> Option<ConfigValue> {
    let can_be_prefix_map = option.is_map() && !option.is_list();
    if let Some(value) = config.raw_value(option.key(), can_be_prefix_map) {
        return Some(value);
    }
    for fallback in option.fallback_keys() {
        if let Some(value) = config.raw_value(fallback.key(), can_be_prefix_map) {
            return Some(value);
        }
    }
    None
}

/// Lightweight configuration object storing canonical strings.
#[derive(Clone, Default)]
pub struct Configuration {
    data: BTreeMap<String, StoredValue>,
}

impl Configuration {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_map<I, K, V>(map: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let mut configuration = Self::new();
        for (key, value) in map {
            configuration.set_string(key.into(), value.into());
        }
        configuration
    }

    pub fn get_string(&self, key: &str, default: &str) -> String {
        ReadableConfig::get_string(self, key, default)
    }

    pub fn set_string(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.data.insert(key.into(), {
            let text = value.into();
            StoredValue {
                display: text.clone(),
                text,
                kind: ValueKind::String,
            }
        });
    }

    /// Flink's `getBytes`. Binary values are deferred with the binary
    /// configuration serialization format, so any present value is an error.
    pub fn get_bytes(&self, key: &str, default: &[u8]) -> Result<Vec<u8>, ConfigError> {
        match self.data.get(key) {
            Some(value) => Err(ConfigError::new(format!(
                "Configuration cannot evaluate value {} as a byte[] value",
                value.display
            ))),
            None => Ok(default.to_vec()),
        }
    }

    pub fn key_set(&self) -> HashSet<String> {
        self.data.keys().cloned().collect()
    }

    /// Flink's `Configuration.equals`: every entry of `self` is present in `other` with
    /// an equal value, and `other` may hold more. It is asymmetric (a configuration
    /// equals any superset of itself), which Rust's `PartialEq`/`Eq` contract does not
    /// allow, so `==` compares both key sets instead.
    pub fn equals(&self, other: &Self) -> bool {
        self.data.iter().all(|(key, value)| {
            other
                .data
                .get(key)
                .is_some_and(|other_value| other_value.text == value.text)
        })
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.data.contains_key(key)
    }

    pub fn add_all(&mut self, other: &Configuration) {
        self.add_all_with_prefix(other, "");
    }

    pub fn add_all_with_prefix(&mut self, other: &Configuration, prefix: &str) {
        for (key, value) in &other.data {
            self.data.insert(format!("{prefix}{key}"), value.clone());
        }
    }

    /// Stores `value` for the option. Lists and maps that the legacy syntax cannot
    /// read back unchanged are rejected instead of being stored lossily.
    pub fn set<T: Clone>(
        &mut self,
        option: &ConfigOption<T>,
        value: T,
    ) -> Result<&mut Self, ConfigError> {
        let text = option.format_value(&value).map_err(|error| {
            ConfigError::new(format!(
                "Cannot store value for key '{}'. {}",
                option.key(),
                error.message()
            ))
        })?;
        let display = option.display_value(&value);
        if option.is_map() && !option.is_list() {
            remove_prefix_map(&mut self.data, option.key());
        }
        self.data.insert(
            option.key().to_owned(),
            StoredValue {
                text,
                kind: option.kind(),
                display,
            },
        );
        Ok(self)
    }

    pub fn contains<T>(&self, option: &ConfigOption<T>) -> bool {
        <Self as ReadableConfigOptions>::contains(self, option)
    }

    pub fn get<T: Clone>(&self, option: &ConfigOption<T>) -> Result<Option<T>, ConfigError> {
        <Self as ReadableConfigOptions>::get(self, option)
    }

    pub fn get_optional<T>(&self, option: &ConfigOption<T>) -> Result<Option<T>, ConfigError> {
        <Self as ReadableConfigOptions>::get_optional(self, option)
    }

    pub fn get_with_override_default<T: Clone>(
        &self,
        option: &ConfigOption<T>,
        override_default: T,
    ) -> Result<T, ConfigError> {
        <Self as ReadableConfigOptions>::get_with_override_default(self, option, override_default)
    }

    pub fn get_value<T>(&self, option: &ConfigOption<T>) -> Option<String> {
        <Self as ReadableConfigOptions>::get_value(self, option)
    }

    pub fn get_enum<E: ConfigEnum>(&self, option: &ConfigOption<String>) -> Result<E, ConfigError> {
        <Self as ReadableConfigOptions>::get_enum(self, option)
    }

    pub fn remove_config<T: Clone>(&mut self, option: &ConfigOption<T>) -> bool {
        let can_be_prefix_map = option.is_map() && !option.is_list();
        if remove_option_key(&mut self.data, option.key(), can_be_prefix_map) {
            return true;
        }
        for fallback in option.fallback_keys() {
            if remove_option_key(&mut self.data, fallback.key(), can_be_prefix_map) {
                return true;
            }
        }
        false
    }

    pub fn remove_key(&mut self, key: &str) -> bool {
        let removed = self.data.remove(key).is_some();
        let removed_prefix = remove_prefix_map(&mut self.data, key);
        removed || removed_prefix
    }

    pub fn to_map(&self) -> HashMap<String, String> {
        self.data
            .iter()
            .map(|(key, value)| (key.clone(), value.text.clone()))
            .collect()
    }

    /// Values of `security.redaction.additional-keys`; a malformed value is the parse
    /// error (Flink's own read of the option recurses until the stack overflows).
    pub(crate) fn additional_sensitive_keys(&self) -> Result<Vec<String>, ConfigError> {
        let Some(value) = self.raw_value("security.redaction.additional-keys", false) else {
            return Ok(Vec::new());
        };
        super::splitter::StructuredOptionsSplitter::split_escaped(&value.text(), ';').map_err(
            |_| {
                ConfigError::new(format!(
                    "Could not parse value '{}' for key 'security.redaction.additional-keys'.",
                    value.display_text()
                ))
            },
        )
    }

    /// Flink's `toString`: the entries sorted, with sensitive values hidden. It fails
    /// when `security.redaction.additional-keys` is malformed, as Flink's does.
    pub fn to_display_string(&self) -> Result<String, ConfigError> {
        Ok(self.render(self.additional_sensitive_keys()?))
    }

    fn render(&self, additional_sensitive_keys: Vec<String>) -> String {
        let hidden = ConfigurationUtils::hide_sensitive_values(
            self.display_map(),
            additional_sensitive_keys,
        );
        let mut entries: Vec<(String, String)> = hidden.into_iter().collect();
        entries.sort();
        let rendered: Vec<String> = entries
            .into_iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        format!("{{{}}}", rendered.join(", "))
    }

    fn display_map(&self) -> HashMap<String, String> {
        self.data
            .iter()
            .map(|(key, value)| (key.clone(), value.display.clone()))
            .collect()
    }
}

impl ReadableConfig for Configuration {
    fn raw_value(&self, key: &str, can_be_prefix_map: bool) -> Option<ConfigValue> {
        if let Some(value) = self.data.get(key) {
            return Some(ConfigValue::scalar_with_display(
                value.text.clone(),
                value.kind,
                value.display.clone(),
            ));
        }
        if can_be_prefix_map {
            let prefix = format!("{key}.");
            let map: BTreeMap<String, String> = self
                .data
                .iter()
                .filter(|(candidate, _)| candidate.starts_with(&prefix))
                .map(|(candidate, value)| {
                    (candidate[prefix.len()..].to_owned(), value.text.clone())
                })
                .collect();
            if !map.is_empty() {
                return Some(ConfigValue::Map(map));
            }
        }
        None
    }

    fn contains_key(&self, key: &str) -> bool {
        self.data.contains_key(key)
    }

    fn key_set(&self) -> HashSet<String> {
        self.data.keys().cloned().collect()
    }

    fn to_map(&self) -> HashMap<String, String> {
        self.data
            .iter()
            .map(|(key, value)| (key.clone(), value.text.clone()))
            .collect()
    }

    fn additional_sensitive_keys(&self) -> Result<Vec<String>, ConfigError> {
        Configuration::additional_sensitive_keys(self)
    }
}

/// Fails with `fmt::Error` where Flink's `toString` fails (see
/// [`Configuration::to_display_string`]).
impl fmt::Display for Configuration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.to_display_string() {
            Ok(text) => formatter.write_str(&text),
            Err(_) => Err(fmt::Error),
        }
    }
}

/// `Debug` has no Flink counterpart: it redacts with the built-in keys plus any
/// additional keys that parse, and never fails.
impl fmt::Debug for Configuration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = self.render(self.additional_sensitive_keys().unwrap_or_default());
        formatter
            .debug_struct("Configuration")
            .field("data", &format_args!("{text}"))
            .finish()
    }
}

impl fmt::Debug for DelegatingConfiguration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DelegatingConfiguration")
            .field("prefix", &self.prefix)
            .field("backing", &self.backing)
            .finish()
    }
}

impl PartialEq for Configuration {
    fn eq(&self, other: &Self) -> bool {
        self.data.len() == other.data.len()
            && self.data.iter().zip(other.data.iter()).all(
                |((left_key, left), (right_key, right))| {
                    left_key == right_key && left.text == right.text
                },
            )
    }
}

impl Eq for Configuration {}

impl Hash for Configuration {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let mut combined = 0u64;
        for key in self.data.keys() {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            key.hash(&mut hasher);
            combined ^= hasher.finish();
        }
        combined.hash(state);
    }
}

fn remove_option_key(
    data: &mut BTreeMap<String, StoredValue>,
    key: &str,
    can_be_prefix_map: bool,
) -> bool {
    let removed_prefix = can_be_prefix_map && remove_prefix_map(data, key);
    if removed_prefix {
        return true;
    }
    data.remove(key).is_some()
}

fn remove_prefix_map(data: &mut BTreeMap<String, StoredValue>, key: &str) -> bool {
    let prefix = format!("{key}.");
    let candidates: Vec<String> = data
        .keys()
        .filter(|candidate| candidate.starts_with(&prefix))
        .cloned()
        .collect();
    for candidate in &candidates {
        data.remove(candidate);
    }
    !candidates.is_empty()
}

/// A configuration view that prefixes every key before delegating.
#[derive(Clone, Default)]
pub struct DelegatingConfiguration {
    backing: Configuration,
    prefix: String,
}

impl DelegatingConfiguration {
    pub fn new(backing: Configuration, prefix: impl Into<String>) -> Self {
        Self {
            backing,
            prefix: prefix.into(),
        }
    }

    pub fn get_string(&self, key: &str, default: &str) -> String {
        ReadableConfig::get_string(self, key, default)
    }

    pub fn set_string(&mut self, key: &str, value: &str) {
        self.backing
            .set_string(format!("{}{key}", self.prefix), value.to_owned());
    }

    pub fn get_bytes(&self, key: &str, default: &[u8]) -> Result<Vec<u8>, ConfigError> {
        self.backing
            .get_bytes(&format!("{}{key}", self.prefix), default)
    }

    pub fn key_set(&self) -> HashSet<String> {
        ReadableConfig::key_set(self)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.backing.contains_key(&format!("{}{key}", self.prefix))
    }

    pub fn set<T: Clone>(
        &mut self,
        option: &ConfigOption<T>,
        value: T,
    ) -> Result<&mut Self, ConfigError> {
        self.backing.set(&option.with_prefix(&self.prefix), value)?;
        Ok(self)
    }

    pub fn contains<T>(&self, option: &ConfigOption<T>) -> bool {
        <Self as ReadableConfigOptions>::contains(self, option)
    }

    pub fn get<T: Clone>(&self, option: &ConfigOption<T>) -> Result<Option<T>, ConfigError> {
        <Self as ReadableConfigOptions>::get(self, option)
    }

    pub fn get_optional<T>(&self, option: &ConfigOption<T>) -> Result<Option<T>, ConfigError> {
        <Self as ReadableConfigOptions>::get_optional(self, option)
    }

    pub fn get_with_override_default<T: Clone>(
        &self,
        option: &ConfigOption<T>,
        override_default: T,
    ) -> Result<T, ConfigError> {
        <Self as ReadableConfigOptions>::get_with_override_default(self, option, override_default)
    }

    pub fn get_value<T>(&self, option: &ConfigOption<T>) -> Option<String> {
        <Self as ReadableConfigOptions>::get_value(self, option)
    }

    pub fn get_enum<E: ConfigEnum>(&self, option: &ConfigOption<String>) -> Result<E, ConfigError> {
        <Self as ReadableConfigOptions>::get_enum(self, option)
    }

    pub fn remove_config<T: Clone>(&mut self, option: &ConfigOption<T>) -> bool {
        self.backing
            .remove_config(&option.with_prefix(&self.prefix))
    }

    pub fn remove_key(&mut self, key: &str) -> bool {
        self.backing.remove_key(&format!("{}{key}", self.prefix))
    }

    pub fn add_all(&mut self, other: &Configuration) {
        self.add_all_with_prefix(other, "");
    }

    pub fn add_all_with_prefix(&mut self, other: &Configuration, prefix: &str) {
        self.backing
            .add_all_with_prefix(other, &format!("{}{prefix}", self.prefix));
    }

    pub fn to_map(&self) -> HashMap<String, String> {
        ReadableConfig::to_map(self)
    }
}

impl ReadableConfig for DelegatingConfiguration {
    fn raw_value(&self, key: &str, can_be_prefix_map: bool) -> Option<ConfigValue> {
        self.backing
            .raw_value(&format!("{}{key}", self.prefix), can_be_prefix_map)
    }

    fn contains_key(&self, key: &str) -> bool {
        self.backing.contains_key(&format!("{}{key}", self.prefix))
    }

    fn key_set(&self) -> HashSet<String> {
        if self.prefix.is_empty() {
            return self.backing.key_set();
        }
        self.backing
            .key_set()
            .into_iter()
            .filter(|key| key.starts_with(&self.prefix))
            .map(|key| key[self.prefix.len()..].to_owned())
            .collect()
    }

    fn to_map(&self) -> HashMap<String, String> {
        self.backing
            .to_map()
            .into_iter()
            .filter(|(key, _)| key.starts_with(&self.prefix))
            .map(|(key, value)| (key[self.prefix.len()..].to_owned(), value))
            .collect()
    }

    fn additional_sensitive_keys(&self) -> Result<Vec<String>, ConfigError> {
        self.backing.additional_sensitive_keys()
    }

    fn key_prefix(&self) -> &str {
        &self.prefix
    }
}

impl fmt::Display for DelegatingConfiguration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.backing.fmt(formatter)
    }
}

impl PartialEq for DelegatingConfiguration {
    fn eq(&self, other: &Self) -> bool {
        self.prefix == other.prefix && self.backing == other.backing
    }
}

impl Eq for DelegatingConfiguration {}

impl Hash for DelegatingConfiguration {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.prefix.hash(state);
        self.backing.hash(state);
    }
}
