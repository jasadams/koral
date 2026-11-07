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
// Modified for Koral from flink-table-common table/connector/format/{Format,
// DecodingFormat,EncodingFormat}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `Format`, `DecodingFormat` and `EncodingFormat`: interfaces only. The runtime
//! decoder and encoder type `I` is chosen by the concrete format; concrete formats and
//! the serialization schemas are not ported, and neither are `listReadableMetadata`,
//! `applyReadableMetadata`, `listWritableMetadata` and `applyWritableMetadata`.

use crate::catalog::DataType;
use crate::changelog::ChangelogMode;
use crate::connector::sink::DynamicTableSinkContext;
use crate::connector::source::DynamicTableSourceContext;
use std::any::Any;

/// Flink `Format`.
/// `Any` is a supertrait so a consumer can downcast to the concrete format.
pub trait Format: Any + Send + Sync {
    /// Flink `getChangelogMode`.
    fn changelog_mode(&self) -> ChangelogMode;
}

/// Flink `DecodingFormat<I>`.
pub trait DecodingFormat<I>: Format {
    /// Flink `createRuntimeDecoder`.
    fn create_runtime_decoder(
        &self,
        context: &dyn DynamicTableSourceContext,
        physical_data_type: &DataType,
    ) -> I;
}

/// Flink `EncodingFormat<I>`.
pub trait EncodingFormat<I>: Format {
    /// Flink `createRuntimeEncoder`.
    fn create_runtime_encoder(
        &self,
        context: &dyn DynamicTableSinkContext,
        physical_data_type: &DataType,
    ) -> I;
}
