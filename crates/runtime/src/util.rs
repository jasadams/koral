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
// Modified for Koral from flink-core util/TernaryBoolean.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Small value types shared by the configuration layer.

use koral_connector_api::config::{
    ConfigError, ConfigOption, ReadableConfig, ReadableConfigOptions,
};

/// Flink `TernaryBoolean`: `true`, `false` or `undefined`, for switches that may be
/// unconfigured so that a default (or a deployment-wide value) applies.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TernaryBoolean {
    True,
    False,
    Undefined,
}

impl TernaryBoolean {
    /// Flink `getOrDefault`.
    pub const fn get_or_default(self, default_value: bool) -> bool {
        match self {
            Self::Undefined => default_value,
            Self::True => true,
            Self::False => false,
        }
    }

    /// Flink `resolveUndefined`.
    pub const fn resolve_undefined(self, value_for_undefined: bool) -> Self {
        match self {
            Self::Undefined => Self::from_boolean(value_for_undefined),
            resolved => resolved,
        }
    }

    /// Flink `getAsBoolean`: `None` for `Undefined`.
    pub const fn as_boolean(self) -> Option<bool> {
        match self {
            Self::Undefined => None,
            Self::True => Some(true),
            Self::False => Some(false),
        }
    }

    /// Flink `fromBoolean`.
    pub const fn from_boolean(value: bool) -> Self {
        if value { Self::True } else { Self::False }
    }

    /// Flink `fromBoxedBoolean`.
    pub const fn from_boxed_boolean(value: Option<bool>) -> Self {
        match value {
            Some(value) => Self::from_boolean(value),
            None => Self::Undefined,
        }
    }

    /// Flink `mergeTernaryBooleanWithConfig`: the configured value is accepted only
    /// when `original` is undefined. A configured value that cannot be parsed is an
    /// error (Flink propagates the `IllegalArgumentException`).
    pub fn merge_with_config(
        original: Self,
        config_option: &ConfigOption<bool>,
        config: &(impl ReadableConfig + ?Sized),
    ) -> Result<Self, ConfigError> {
        if original != Self::Undefined {
            return Ok(original);
        }
        Ok(Self::from_boxed_boolean(
            config.get_optional(config_option)?,
        ))
    }
}

impl std::fmt::Display for TernaryBoolean {
    /// The Java enum constant names.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::True => "TRUE",
            Self::False => "FALSE",
            Self::Undefined => "UNDEFINED",
        })
    }
}
