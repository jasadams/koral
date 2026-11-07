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
//! Flink `TestFormatFactory`.

use crate::catalog::DataType;
use crate::changelog::{ChangelogMode, ChangelogModeBuilder};
use crate::connector::format::{DecodingFormat, EncodingFormat, Format};
use crate::connector::sink::DynamicTableSinkContext;
use crate::connector::source::DynamicTableSourceContext;
use crate::error::ValidationException;
use crate::factories::{
    DecodingFormatFactory, DynamicTableFactoryContext, EncodingFormatFactory, Factory,
    FormatFactory,
};
use crate::factory_util::validate_factory_options;
use crate::options::{OptionRef, erase};
use koral_connector_api::RowKind;
use koral_connector_api::config::{
    ConfigOption, ConfigOptions, ReadableConfig, ReadableConfigOptions,
};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

pub const IDENTIFIER: &str = "test-format";

pub static DELIMITER: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("delimiter")
        .string_type()
        .no_default_value()
        .with_deprecated_keys(["deprecated-delimiter"])
});

pub static FAIL_ON_MISSING: LazyLock<ConfigOption<bool>> = LazyLock::new(|| {
    ConfigOptions::key("fail-on-missing")
        .boolean_type()
        .default_value(false)
        .with_fallback_keys(["fallback-fail-on-missing"])
});

pub static CHANGELOG_MODE: LazyLock<ConfigOption<Vec<String>>> = LazyLock::new(|| {
    ConfigOptions::key("changelog-mode")
        .string_type()
        .as_list()
        .no_default_value()
});

pub static READABLE_METADATA: LazyLock<ConfigOption<HashMap<String, String>>> =
    LazyLock::new(|| {
        ConfigOptions::key("readable-metadata")
            .map_type()
            .default_value(HashMap::new())
    });

/// The runtime decoder the test decoding format creates.
#[derive(Clone, Debug)]
pub struct TestDecoder {
    pub produced_data_type: DataType,
}

/// The runtime encoder the test encoding format creates.
#[derive(Clone, Debug)]
pub struct TestEncoder;

fn same_type(left: &Option<DataType>, right: &Option<DataType>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => left.arrow() == right.arrow(),
        _ => false,
    }
}

/// Flink `DecodingFormatMock`.
#[derive(Debug)]
pub struct DecodingFormatMock {
    pub delimiter: String,
    pub fail_on_missing: bool,
    changelog_mode: ChangelogMode,
    pub produced_data_type: Mutex<Option<DataType>>,
}

impl DecodingFormatMock {
    pub fn new(delimiter: impl Into<String>, fail_on_missing: bool) -> Self {
        Self::with_changelog_mode(delimiter, fail_on_missing, ChangelogMode::insert_only())
    }

    pub fn with_changelog_mode(
        delimiter: impl Into<String>,
        fail_on_missing: bool,
        changelog_mode: ChangelogMode,
    ) -> Self {
        Self {
            delimiter: delimiter.into(),
            fail_on_missing,
            changelog_mode,
            produced_data_type: Mutex::new(None),
        }
    }
}

impl PartialEq for DecodingFormatMock {
    fn eq(&self, other: &Self) -> bool {
        self.delimiter == other.delimiter
            && self.fail_on_missing == other.fail_on_missing
            && self.changelog_mode == other.changelog_mode
            && same_type(
                &self.produced_data_type.lock().unwrap(),
                &other.produced_data_type.lock().unwrap(),
            )
    }
}

impl Format for DecodingFormatMock {
    fn changelog_mode(&self) -> ChangelogMode {
        self.changelog_mode.clone()
    }
}

impl DecodingFormat<TestDecoder> for DecodingFormatMock {
    fn create_runtime_decoder(
        &self,
        _context: &dyn DynamicTableSourceContext,
        physical_data_type: &DataType,
    ) -> TestDecoder {
        *self.produced_data_type.lock().unwrap() = Some(physical_data_type.clone());
        TestDecoder {
            produced_data_type: physical_data_type.clone(),
        }
    }
}

/// Flink `EncodingFormatMock`.
#[derive(Debug)]
pub struct EncodingFormatMock {
    pub delimiter: String,
    changelog_mode: ChangelogMode,
    pub consumed_data_type: Mutex<Option<DataType>>,
}

impl EncodingFormatMock {
    pub fn new(delimiter: impl Into<String>) -> Self {
        Self::with_changelog_mode(delimiter, ChangelogMode::insert_only())
    }

    pub fn with_changelog_mode(
        delimiter: impl Into<String>,
        changelog_mode: ChangelogMode,
    ) -> Self {
        Self {
            delimiter: delimiter.into(),
            changelog_mode,
            consumed_data_type: Mutex::new(None),
        }
    }
}

impl PartialEq for EncodingFormatMock {
    fn eq(&self, other: &Self) -> bool {
        self.delimiter == other.delimiter
            && self.changelog_mode == other.changelog_mode
            && same_type(
                &self.consumed_data_type.lock().unwrap(),
                &other.consumed_data_type.lock().unwrap(),
            )
    }
}

impl Format for EncodingFormatMock {
    fn changelog_mode(&self) -> ChangelogMode {
        self.changelog_mode.clone()
    }
}

impl EncodingFormat<TestEncoder> for EncodingFormatMock {
    fn create_runtime_encoder(
        &self,
        _context: &dyn DynamicTableSinkContext,
        physical_data_type: &DataType,
    ) -> TestEncoder {
        *self.consumed_data_type.lock().unwrap() = Some(physical_data_type.clone());
        TestEncoder
    }
}

/// Flink `TestFormatFactory`.
#[derive(Default)]
pub struct TestFormatFactory;

impl Factory for TestFormatFactory {
    fn factory_identifier(&self) -> &str {
        IDENTIFIER
    }

    fn required_options(&self) -> Vec<OptionRef> {
        vec![erase(DELIMITER.clone())]
    }

    fn optional_options(&self) -> Vec<OptionRef> {
        vec![
            erase(FAIL_ON_MISSING.clone()),
            erase(CHANGELOG_MODE.clone()),
            erase(READABLE_METADATA.clone()),
        ]
    }
}

impl FormatFactory for TestFormatFactory {
    fn forward_options(&self) -> Vec<OptionRef> {
        vec![erase(DELIMITER.clone())]
    }
}

fn required_delimiter(config: &dyn ReadableConfig) -> Result<String, ValidationException> {
    config
        .get(&DELIMITER)
        .map_err(|error| ValidationException::new(error.to_string()))?
        .ok_or_else(|| ValidationException::new("The delimiter option is missing."))
}

fn parse_changelog_mode(config: &dyn ReadableConfig) -> Result<ChangelogMode, ValidationException> {
    let modes = config
        .get_optional(&CHANGELOG_MODE)
        .map_err(|error| ValidationException::new(error.to_string()))?;
    let Some(modes) = modes else {
        return Ok(ChangelogMode::insert_only());
    };
    let mut builder: ChangelogModeBuilder = ChangelogMode::new_builder();
    for mode in modes {
        let kind = match mode.as_str() {
            "I" => RowKind::Insert,
            "UA" => RowKind::UpdateAfter,
            "UB" => RowKind::UpdateBefore,
            "D" => RowKind::Delete,
            other => {
                return Err(ValidationException::new(format!(
                    "Unrecognized type {other} for config {}",
                    CHANGELOG_MODE.key()
                )));
            }
        };
        builder = builder.add_contained_kind(kind);
    }
    Ok(builder.build())
}

impl DecodingFormatFactory<TestDecoder> for TestFormatFactory {
    fn create_decoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<std::sync::Arc<dyn DecodingFormat<TestDecoder>>, ValidationException> {
        validate_factory_options(self, format_options)?;
        let metadata = format_options
            .get(&READABLE_METADATA)
            .map_err(|error| ValidationException::new(error.to_string()))?
            .unwrap_or_default();
        if !metadata.is_empty() {
            return Err(ValidationException::new(
                "Readable metadata is not supported by the test format.",
            ));
        }
        let changelog_mode = parse_changelog_mode(format_options)?;
        let fail_on_missing = format_options
            .get(&FAIL_ON_MISSING)
            .map_err(|error| ValidationException::new(error.to_string()))?
            .unwrap_or(false);
        Ok(std::sync::Arc::new(
            DecodingFormatMock::with_changelog_mode(
                required_delimiter(format_options)?,
                fail_on_missing,
                changelog_mode,
            ),
        ))
    }
}

impl EncodingFormatFactory<TestEncoder> for TestFormatFactory {
    fn create_encoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<std::sync::Arc<dyn EncodingFormat<TestEncoder>>, ValidationException> {
        validate_factory_options(self, format_options)?;
        let changelog_mode = parse_changelog_mode(format_options)?;
        Ok(std::sync::Arc::new(
            EncodingFormatMock::with_changelog_mode(
                required_delimiter(format_options)?,
                changelog_mode,
            ),
        ))
    }
}
