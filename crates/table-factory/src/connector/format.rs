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
use crate::data::GenericRowData;
use std::any::Any;
use std::sync::Arc;

/// The failure of a [`RowDataDeserializationSchema`] or [`RowDataSerializationSchema`]:
/// Flink throws `IOException` or an unchecked exception from `deserialize`/`serialize`, and
/// both fail the record's task.
pub type SchemaError = Box<dyn std::error::Error + Send + Sync>;

/// Flink `flink-core`'s `DeserializationSchema<RowData>`, byte level only: the runtime
/// decoder `I` of a decoding format that turns the value (or key) bytes of one external
/// message into one row.
///
/// Additive Koral interface: Flink discovers formats through
/// `DeserializationFormatFactory`, whose `I` is this schema. A connector registers and
/// discovers `DecodingFormatFactory<Arc<dyn RowDataDeserializationSchema>>`, so it needs no
/// dependency on a concrete format. `open`, `getProducedType`, `isEndOfStream` and the
/// `Collector` overload are not part of it: a message is one row, and `None` is the
/// result Flink's schemas return as `null` (a skipped record, for example a
/// parse error under `ignore-parse-errors`).
pub trait RowDataDeserializationSchema: Send + Sync {
    /// `deserialize(byte[] message)`. `message` is `None` for a message with no payload
    /// (a Kafka tombstone); a schema that cannot read one returns `Ok(None)` or an error,
    /// as the format does in Flink.
    fn deserialize(&self, message: Option<&[u8]>) -> Result<Option<GenericRowData>, SchemaError>;
}

/// Flink `flink-core`'s `SerializationSchema<RowData>`, byte level only: the runtime
/// encoder `I` of an encoding format that turns one row into the bytes of one external
/// message. See [`RowDataDeserializationSchema`] for how it is discovered.
///
/// The schema serializes the row it is given and, like Flink's insert-only formats (the CSV
/// format, for one), does not look at the `RowKind`: the planner keeps other kinds away by
/// asking the format for its [`ChangelogMode`] (`Format::changelog_mode`) and the sink
/// returns that mode from `DynamicTableSink::changelog_mode`. Changelog handling such as
/// an upsert tombstone belongs to the connector that wraps the schema, not to the format.
pub trait RowDataSerializationSchema: Send + Sync {
    /// `serialize(RowData element)`.
    fn serialize(&self, row: &GenericRowData) -> Result<Vec<u8>, SchemaError>;
}

/// The decoding format factories of connectors that read one message as one row are
/// registered for this decoder type.
pub type RowDeserializer = Arc<dyn RowDataDeserializationSchema>;

/// The encoding format factories of connectors that write one row as one message are
/// registered for this encoder type.
pub type RowSerializer = Arc<dyn RowDataSerializationSchema>;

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
