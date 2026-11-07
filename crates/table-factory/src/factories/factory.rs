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
// Modified for Koral from flink-table-common table/factories/{Factory,FormatFactory,
// DecodingFormatFactory,EncodingFormatFactory}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `Factory` and the format-factory interfaces.

use crate::connector::format::{DecodingFormat, EncodingFormat};
use crate::error::ValidationException;
use crate::factories::DynamicTableFactoryContext;
use crate::options::OptionRef;
use koral_connector_api::config::ReadableConfig;
use std::sync::Arc;

/// Flink `Factory`: a base interface for all kinds of factories. Java's option sets
/// are returned as vectors in declaration order.
pub trait Factory: Send + Sync {
    /// Flink `factoryIdentifier`.
    fn factory_identifier(&self) -> &str;

    /// Flink `requiredOptions`.
    fn required_options(&self) -> Vec<OptionRef>;

    /// Flink `optionalOptions`.
    fn optional_options(&self) -> Vec<OptionRef>;
}

/// Flink `FormatFactory`.
pub trait FormatFactory: Factory {
    /// Flink `forwardOptions`.
    fn forward_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
}

/// Flink `DecodingFormatFactory<I>`.
pub trait DecodingFormatFactory<I>: FormatFactory {
    /// Flink `createDecodingFormat`. The failure is a `ValidationException`, which
    /// the table creation helpers catch and wrap.
    fn create_decoding_format(
        &self,
        context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn DecodingFormat<I>>, ValidationException>;
}

/// Flink `EncodingFormatFactory<I>`.
pub trait EncodingFormatFactory<I>: FormatFactory {
    /// Flink `createEncodingFormat`.
    fn create_encoding_format(
        &self,
        context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn EncodingFormat<I>>, ValidationException>;
}
