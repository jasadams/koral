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
// Modified for Koral from flink-core configuration/ConfigOption.java usage in
// flink-table-common table/factories/Factory.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! A type-erased view of a [`ConfigOption`], standing in for Java's
//! `ConfigOption<?>` in the option sets a factory declares.

use koral_connector_api::config::{
    ConfigError, ConfigOption, FallbackKey, ReadableConfig, ReadableConfigOptions,
};
use std::sync::Arc;

/// The parts of a `ConfigOption<?>` the factory helpers use.
pub trait OptionHandle: Send + Sync {
    /// Flink `key`.
    fn key(&self) -> &str;

    /// Flink `fallbackKeys`.
    fn fallback_keys(&self) -> &[FallbackKey];

    /// Flink `hasDefaultValue`.
    fn has_default_value(&self) -> bool;

    /// Flink `canBePrefixMap`.
    fn can_be_prefix_map(&self) -> bool;

    /// Whether `config.get(option)` yields a value, the configured one or the default:
    /// the null check of `FactoryUtil.validateFactoryOptions`. A value that cannot be
    /// parsed is an error.
    fn is_present(&self, config: &dyn ReadableConfig) -> Result<bool, ConfigError>;

    /// Reads and parses the option from `config`, failing as `ReadableConfig.get`
    /// does when the value cannot be parsed. An option that is not set is not an
    /// error: whether a required option is present is a separate check made with
    /// `key`, `fallback_keys` and `can_be_prefix_map` against the configured keys.
    fn validate_value(&self, config: &dyn ReadableConfig) -> Result<(), ConfigError>;
}

impl<T: Clone + Send + Sync> OptionHandle for ConfigOption<T> {
    fn key(&self) -> &str {
        ConfigOption::key(self)
    }

    fn fallback_keys(&self) -> &[FallbackKey] {
        ConfigOption::fallback_keys(self)
    }

    fn has_default_value(&self) -> bool {
        ConfigOption::has_default_value(self)
    }

    fn can_be_prefix_map(&self) -> bool {
        ConfigOption::can_be_prefix_map(self)
    }

    fn is_present(&self, config: &dyn ReadableConfig) -> Result<bool, ConfigError> {
        config.get(self).map(|value| value.is_some())
    }

    fn validate_value(&self, config: &dyn ReadableConfig) -> Result<(), ConfigError> {
        config.get(self).map(|_| ())
    }
}

/// A shared, type-erased option.
pub type OptionRef = Arc<dyn OptionHandle>;

/// Erases the value type of `option`.
pub fn erase<T: Clone + Send + Sync + 'static>(option: ConfigOption<T>) -> OptionRef {
    Arc::new(option)
}
