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
// Modified for Koral from flink-core configuration utilities at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink configuration value parsing utilities shared by connector contracts.

use std::fmt;

mod configuration;
mod memory_size;
mod option;
mod splitter;
mod time;
mod utils;
mod value;

pub use configuration::{
    Configuration, DelegatingConfiguration, ReadableConfig, ReadableConfigOptions,
};
pub use memory_size::{MemorySize, MemoryUnit};
pub use option::{
    ConfigOption, ConfigOptions, FallbackKey, ListConfigOptionBuilder, OptionBuilder,
    TypedConfigOptionBuilder,
};
pub use time::TimeUtils;
pub use utils::{ConfigurationUtils, GlobalConfiguration};
pub use value::{ConfigEnum, ConfigValue, ToConfigString, ValueKind};

/// A configuration parsing error. Flink throws checked/unchecked exceptions with
/// these messages; the Rust boundary carries the same text in one error type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
    cause: Option<Box<ConfigError>>,
}

impl ConfigError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            cause: None,
        }
    }

    /// An error with the error that caused it, as Java's exception cause chain.
    pub fn with_cause(message: impl Into<String>, cause: ConfigError) -> Self {
        Self {
            message: message.into(),
            cause: Some(Box::new(cause)),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn std::error::Error + 'static))
    }
}

/// Java `String.trim`: removes every leading and trailing code point at or
/// below U+0020. Unlike Rust's `str::trim`, this keeps non-breaking spaces and
/// removes ASCII control characters such as NUL.
pub(crate) fn java_trim(text: &str) -> &str {
    text.trim_matches(|character: char| character <= '\u{20}')
}

#[allow(dead_code)]
/// Java `Character.isWhitespace`: Unicode space separators except the
/// non-breaking variants, plus tab, line feed, vertical tab, form feed,
/// carriage return and the U+001C..U+001F separators.
pub(crate) fn is_java_whitespace(character: char) -> bool {
    match character {
        '\u{0009}'
        | '\u{000A}'
        | '\u{000B}'
        | '\u{000C}'
        | '\u{000D}'
        | '\u{001C}'..='\u{001F}' => true,
        '\u{0085}' | '\u{00A0}' | '\u{2007}' | '\u{202F}' => false,
        _ => character.is_whitespace(),
    }
}
