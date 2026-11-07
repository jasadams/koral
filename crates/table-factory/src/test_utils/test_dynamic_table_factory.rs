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
//! Flink `TestDynamicTableFactory` and its source and sink mocks.

use crate::changelog::ChangelogMode;
use crate::connector::format::{DecodingFormat, EncodingFormat};
use crate::connector::sink::{DynamicTableSink, DynamicTableSinkContext, SinkRuntimeProvider};
use crate::connector::source::{
    DynamicTableSource, ScanContext, ScanRuntimeProvider, ScanTableSource,
};
use crate::error::ValidationException;
use crate::factories::{
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory, Factory,
};
use crate::factory_util::{FORMAT, FORMAT_SUFFIX, create_table_factory_helper};
use crate::options::{OptionRef, erase};
use crate::test_utils::test_format_factory::{TestDecoder, TestEncoder};
use koral_connector_api::config::{ConfigOption, ConfigOptions};
use std::any::Any;
use std::sync::{Arc, LazyLock};

pub const IDENTIFIER: &str = "test-connector";

pub static TARGET: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("target")
        .string_type()
        .no_default_value()
        .with_deprecated_keys(["deprecated-target"])
});

pub static BUFFER_SIZE: LazyLock<ConfigOption<i64>> = LazyLock::new(|| {
    ConfigOptions::key("buffer-size")
        .long_type()
        .default_value(100)
        .with_fallback_keys(["fallback-buffer-size"])
});

pub static PASSWORD: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("password")
        .string_type()
        .no_default_value()
});

pub static KEY_FORMAT: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key(format!("key{FORMAT_SUFFIX}"))
        .string_type()
        .no_default_value()
});

pub static VALUE_FORMAT: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key(format!("value{FORMAT_SUFFIX}"))
        .string_type()
        .no_default_value()
});

type Decoding = Arc<dyn DecodingFormat<TestDecoder>>;
type Encoding = Arc<dyn EncodingFormat<TestEncoder>>;

fn same_decoding(left: &Option<Decoding>, right: &Option<Decoding>) -> bool {
    use crate::test_utils::test_format_factory::DecodingFormatMock;
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            let (left, right): (&dyn Any, &dyn Any) = (&**left, &**right);
            matches!(
                (left.downcast_ref::<DecodingFormatMock>(), right.downcast_ref::<DecodingFormatMock>()),
                (Some(left), Some(right)) if left == right
            )
        }
        _ => false,
    }
}

fn same_encoding(left: &Option<Encoding>, right: &Option<Encoding>) -> bool {
    use crate::test_utils::test_format_factory::EncodingFormatMock;
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            let (left, right): (&dyn Any, &dyn Any) = (&**left, &**right);
            matches!(
                (left.downcast_ref::<EncodingFormatMock>(), right.downcast_ref::<EncodingFormatMock>()),
                (Some(left), Some(right)) if left == right
            )
        }
        _ => false,
    }
}

struct Bounded;

impl ScanRuntimeProvider for Bounded {
    fn is_bounded(&self) -> bool {
        true
    }
}

struct PlainSinkProvider;

impl SinkRuntimeProvider for PlainSinkProvider {}

/// Flink `DynamicTableSourceMock`. Like Flink's, equality ignores the password.
pub struct DynamicTableSourceMock {
    pub target: String,
    pub password: Option<String>,
    pub key_format: Option<Decoding>,
    pub value_format: Decoding,
}

impl PartialEq for DynamicTableSourceMock {
    fn eq(&self, other: &Self) -> bool {
        self.target == other.target
            && same_decoding(&self.key_format, &other.key_format)
            && same_decoding(
                &Some(self.value_format.clone()),
                &Some(other.value_format.clone()),
            )
    }
}

impl DynamicTableSource for DynamicTableSourceMock {
    fn copy(&self) -> Box<dyn DynamicTableSource> {
        Box::new(DynamicTableSourceMock {
            target: self.target.clone(),
            password: self.password.clone(),
            key_format: self.key_format.clone(),
            value_format: self.value_format.clone(),
        })
    }

    fn as_summary_string(&self) -> String {
        format!("TestSource({})", self.target)
    }

    fn as_scan_table_source(&self) -> Option<&dyn ScanTableSource> {
        Some(self)
    }
}

impl ScanTableSource for DynamicTableSourceMock {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }

    fn scan_runtime_provider(&self, _context: &dyn ScanContext) -> Box<dyn ScanRuntimeProvider> {
        Box::new(Bounded)
    }
}

/// Flink `DynamicTableSinkMock`.
pub struct DynamicTableSinkMock {
    pub target: String,
    pub buffer_size: i64,
    pub key_format: Option<Encoding>,
    pub value_format: Encoding,
}

impl PartialEq for DynamicTableSinkMock {
    fn eq(&self, other: &Self) -> bool {
        self.target == other.target
            && self.buffer_size == other.buffer_size
            && same_encoding(&self.key_format, &other.key_format)
            && same_encoding(
                &Some(self.value_format.clone()),
                &Some(other.value_format.clone()),
            )
    }
}

impl DynamicTableSink for DynamicTableSinkMock {
    fn changelog_mode(&self, requested_mode: &ChangelogMode) -> ChangelogMode {
        requested_mode.clone()
    }

    fn sink_runtime_provider(
        &self,
        _context: &dyn DynamicTableSinkContext,
    ) -> Box<dyn SinkRuntimeProvider> {
        Box::new(PlainSinkProvider)
    }

    fn copy(&self) -> Box<dyn DynamicTableSink> {
        Box::new(DynamicTableSinkMock {
            target: self.target.clone(),
            buffer_size: self.buffer_size,
            key_format: self.key_format.clone(),
            value_format: self.value_format.clone(),
        })
    }

    fn as_summary_string(&self) -> String {
        format!("TestSink({})", self.target)
    }
}

/// Flink `TestDynamicTableFactory`: a source and sink factory with a key format and a
/// value format.
#[derive(Default)]
pub struct TestDynamicTableFactory;

impl TestDynamicTableFactory {
    pub fn new() -> Self {
        Self
    }
}

fn config_error(error: koral_connector_api::config::ConfigError) -> ValidationException {
    ValidationException::new(error.to_string())
}

impl DynamicTableSourceFactory for TestDynamicTableFactory {
    fn create_dynamic_table_source(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
        let mut helper = create_table_factory_helper(self, context);
        let key_format = helper.discover_optional_decoding_format::<TestDecoder>(&KEY_FORMAT)?;
        let value_format = match helper.discover_optional_decoding_format::<TestDecoder>(&FORMAT)? {
            Some(format) => format,
            None => helper.discover_decoding_format::<TestDecoder>(&VALUE_FORMAT)?,
        };
        helper.validate()?;
        let target = helper
            .options()
            .get(&TARGET)
            .map_err(config_error)?
            .ok_or_else(|| ValidationException::new("The target option is missing."))?;
        let password = helper
            .options()
            .get_optional(&PASSWORD)
            .map_err(config_error)?;
        Ok(Box::new(DynamicTableSourceMock {
            target,
            password,
            key_format,
            value_format,
        }))
    }
}

impl DynamicTableSinkFactory for TestDynamicTableFactory {
    fn create_dynamic_table_sink(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
        let mut helper = create_table_factory_helper(self, context);
        let key_format = helper.discover_optional_encoding_format::<TestEncoder>(&KEY_FORMAT)?;
        let value_format = match helper.discover_optional_encoding_format::<TestEncoder>(&FORMAT)? {
            Some(format) => format,
            None => helper.discover_encoding_format::<TestEncoder>(&VALUE_FORMAT)?,
        };
        helper.validate()?;
        let target = helper
            .options()
            .get(&TARGET)
            .map_err(config_error)?
            .ok_or_else(|| ValidationException::new("The target option is missing."))?;
        let buffer_size = helper
            .options()
            .get(&BUFFER_SIZE)
            .map_err(config_error)?
            .unwrap_or(100);
        Ok(Box::new(DynamicTableSinkMock {
            target,
            buffer_size,
            key_format,
            value_format,
        }))
    }
}

impl Factory for TestDynamicTableFactory {
    fn factory_identifier(&self) -> &str {
        IDENTIFIER
    }

    fn required_options(&self) -> Vec<OptionRef> {
        vec![erase(TARGET.clone())]
    }

    fn optional_options(&self) -> Vec<OptionRef> {
        vec![
            erase(BUFFER_SIZE.clone()),
            erase(KEY_FORMAT.clone()),
            erase(FORMAT.clone()),
            erase(VALUE_FORMAT.clone()),
            erase(PASSWORD.clone()),
        ]
    }
}

impl DynamicTableFactory for TestDynamicTableFactory {
    fn forward_options(&self) -> Vec<OptionRef> {
        vec![erase(BUFFER_SIZE.clone()), erase(PASSWORD.clone())]
    }
}
