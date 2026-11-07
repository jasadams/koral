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
// {ConfigurationUtils,GlobalConfiguration}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Configuration conversion helpers and sensitive-key redaction.

use super::Configuration;
use super::option::{ConfigOption, ConfigOptions};
use super::value::{ToConfigString, convert_to_string as value_to_string, parse_string_map};
use std::collections::HashMap;

/// Helpers for configuration conversion and map/list syntax.
pub struct ConfigurationUtils;

impl ConfigurationUtils {
    pub fn parse_string_to_map(text: &str) -> Result<HashMap<String, String>, super::ConfigError> {
        parse_string_map(text)
    }

    /// Serializes a map in the legacy syntax, failing for keys and values the syntax
    /// cannot read back unchanged. `convert_to_string` is the unchecked,
    /// display-oriented form.
    pub fn parse_map_to_string(
        map: &HashMap<String, String>,
    ) -> Result<String, super::ConfigError> {
        super::value::serialize_string_map_checked(map)
    }

    pub fn create_configuration(map: HashMap<String, String>) -> Configuration {
        Configuration::from_map(map)
    }

    pub fn hide_sensitive_values(
        key_value_pairs: HashMap<String, String>,
        additional_sensitive_keys: Vec<String>,
    ) -> HashMap<String, String> {
        key_value_pairs
            .into_iter()
            .map(|(key, value)| {
                let value = if GlobalConfiguration::is_sensitive(&key, &additional_sensitive_keys) {
                    GlobalConfiguration::HIDDEN_CONTENT.to_owned()
                } else {
                    value
                };
                (key, value)
            })
            .collect()
    }

    pub fn get_prefixed_key_value_pairs(
        prefix: &str,
        configuration: &Configuration,
    ) -> HashMap<String, String> {
        configuration
            .to_map()
            .into_iter()
            .filter(|(key, _)| key.starts_with(prefix) && key.len() > prefix.len())
            .map(|(key, value)| (key[prefix.len()..].to_owned(), value))
            .collect()
    }

    pub fn convert_to_string<T: ToConfigString + ?Sized>(value: &T) -> String {
        value_to_string(value)
    }

    pub fn can_be_prefix_map<T>(option: &ConfigOption<T>) -> bool {
        option.is_map() && !option.is_list()
    }

    pub fn filter_prefix_map_key(key: &str, candidate: &str) -> bool {
        candidate.starts_with(&format!("{key}."))
    }

    pub fn get_boolean_config_option(key: impl Into<String>) -> ConfigOption<bool> {
        ConfigOptions::key(key).boolean_type().no_default_value()
    }

    pub fn get_double_config_option(key: impl Into<String>) -> ConfigOption<f64> {
        ConfigOptions::key(key).double_type().no_default_value()
    }

    pub fn get_float_config_option(key: impl Into<String>) -> ConfigOption<f32> {
        ConfigOptions::key(key).float_type().no_default_value()
    }

    pub fn get_int_config_option(key: impl Into<String>) -> ConfigOption<i32> {
        ConfigOptions::key(key).int_type().no_default_value()
    }

    pub fn get_long_config_option(key: impl Into<String>) -> ConfigOption<i64> {
        ConfigOptions::key(key).long_type().no_default_value()
    }
}

/// Flink's global sensitive-key policy and hidden placeholder.
pub struct GlobalConfiguration;

impl GlobalConfiguration {
    pub const HIDDEN_CONTENT: &'static str = "******";

    const SENSITIVE_KEYS: &'static [&'static str] = &[
        "password",
        "secret",
        "fs.azure.account.key",
        "apikey",
        "api-key",
        "auth-params",
        "service-key",
        "token",
        "basic-auth",
        "jaas.config",
        "http-headers",
        "access-key",
        "access.key",
        "accesskey",
    ];

    pub fn is_sensitive(key: &str, additional_sensitive_keys: &[String]) -> bool {
        let key_in_lower = key.to_lowercase();
        for hide_key in Self::SENSITIVE_KEYS {
            if key_in_lower.len() >= hide_key.len() && key_in_lower.contains(hide_key) {
                return true;
            }
        }
        for hide_key in additional_sensitive_keys {
            let hide_key_lower = hide_key.to_lowercase();
            if key_in_lower.len() >= hide_key_lower.len() && key_in_lower.contains(&hide_key_lower)
            {
                return true;
            }
        }
        false
    }
}
