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
// Modified for Koral from streaming/connectors/kafka/table/KafkaDynamicSource.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `KafkaDynamicSource`: the table source of the Kafka connector.
//!
//! Not ported: metadata columns, watermark push-down, projection push-down, the topic pattern,
//! the parallelism (the engine runs one subtask) and `DataStreamScanProvider` (the provider is
//! a [`SourceProvider`] of change batches).

use super::bridge::RecordIdentityMapper;
use super::deserialization::{ChangeBatchDeserializationSchema, DynamicKafkaDeserializationSchema};
use super::options::{BoundedMode, BoundedOptions, StartupMode, StartupOptions, project_schema};
use super::row_arrow::RowCodec;
use crate::enumerator::initializer::{self, NoStoppingOffsetsInitializer};
use crate::source::KafkaSource;
use crate::types::{OffsetResetStrategy, Properties, TopicPartition};
use koral_table_factory::DataType;
use koral_table_factory::changelog::ChangelogMode;
use koral_table_factory::connector::format::{DecodingFormat, RowDeserializer};
use koral_table_factory::connector::source::{
    DynamicTableSource, DynamicTableSourceContext, ScanContext, ScanRuntimeProvider,
    ScanTableSource, SourceProvider,
};
use koral_types::ChangeBatch;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::runtime::Handle;

type Decoding = Arc<dyn DecodingFormat<RowDeserializer>>;

/// Flink's `KafkaDynamicSource`.
#[derive(Clone)]
pub struct KafkaDynamicSource {
    pub(crate) physical_data_type: DataType,
    pub(crate) key_decoding_format: Option<Decoding>,
    pub(crate) value_decoding_format: Decoding,
    pub(crate) key_projection: Vec<usize>,
    pub(crate) value_projection: Vec<usize>,
    pub(crate) key_prefix: Option<String>,
    pub(crate) topics: Vec<String>,
    pub(crate) properties: Properties,
    pub(crate) startup: StartupOptions,
    pub(crate) bounded: BoundedOptions,
    pub(crate) table_identifier: String,
    pub(crate) identity: Arc<dyn RecordIdentityMapper>,
    pub(crate) runtime_handle: Option<Handle>,
}

impl KafkaDynamicSource {
    pub fn topics(&self) -> &[String] {
        &self.topics
    }

    pub fn properties(&self) -> &Properties {
        &self.properties
    }

    pub fn table_identifier(&self) -> &str {
        &self.table_identifier
    }

    pub fn startup_options(&self) -> &StartupOptions {
        &self.startup
    }

    pub fn bounded_options(&self) -> &BoundedOptions {
        &self.bounded
    }

    pub fn key_projection(&self) -> &[usize] {
        &self.key_projection
    }

    pub fn value_projection(&self) -> &[usize] {
        &self.value_projection
    }

    /// `createDeserialization`.
    fn create_deserialization(
        &self,
        context: &dyn DynamicTableSourceContext,
        format: &Option<Decoding>,
        projection: &[usize],
        prefix: Option<&str>,
    ) -> Result<Option<RowDeserializer>, String> {
        let Some(format) = format else {
            return Ok(None);
        };
        let schema = project_schema(&self.physical_data_type, projection, prefix)
            .map_err(|e| e.to_string())?;
        Ok(Some(format.create_runtime_decoder(context, &schema)))
    }

    /// `createKafkaSource`. Like Flink's builder it panics on an invalid configuration
    /// (`Property group.id is required when offset commit is enabled`, for one); the factory
    /// builds one source when it creates the table and returns that failure as a
    /// `ValidationException`.
    pub(crate) fn build_source(
        &self,
        context: &dyn DynamicTableSourceContext,
    ) -> Result<KafkaSource<ChangeBatch>, String> {
        let key_deserialization = self.create_deserialization(
            context,
            &self.key_decoding_format,
            &self.key_projection,
            self.key_prefix.as_deref(),
        )?;
        let value_deserialization = self
            .create_deserialization(
                context,
                &Some(Arc::clone(&self.value_decoding_format)),
                &self.value_projection,
                None,
            )?
            .expect("a value format is always set");
        let rows = DynamicKafkaDeserializationSchema::new(
            self.physical_data_type.arrow().fields().len(),
            key_deserialization,
            self.key_projection.clone(),
            value_deserialization,
            self.value_projection.clone(),
            false,
        )?;
        let codec = RowCodec::new(&self.physical_data_type).map_err(|e| e.to_string())?;
        let deserializer = Arc::new(ChangeBatchDeserializationSchema::new(
            rows,
            codec,
            Arc::clone(&self.identity),
        ));

        let mut builder = KafkaSource::<ChangeBatch>::builder().set_topics(self.topics.clone());
        builder = match self.startup.startup_mode {
            StartupMode::Earliest => builder.set_starting_offsets(initializer::earliest()),
            StartupMode::Latest => builder.set_starting_offsets(initializer::latest()),
            StartupMode::GroupOffsets => {
                let reset = self
                    .properties
                    .get_property("auto.offset.reset")
                    .unwrap_or("NONE");
                builder.set_starting_offsets(initializer::committed_offsets_with(reset_strategy(
                    reset,
                )?))
            }
            StartupMode::SpecificOffsets => builder.set_starting_offsets(initializer::offsets(
                offsets_map(&self.startup.specific_offsets),
            )),
            StartupMode::Timestamp => builder.set_starting_offsets(initializer::timestamp(
                self.startup.startup_timestamp_millis,
            )),
        };
        builder = match self.bounded.bounded_mode {
            BoundedMode::Unbounded => builder.set_unbounded(Box::new(NoStoppingOffsetsInitializer)),
            BoundedMode::Latest => builder.set_bounded(initializer::latest()),
            BoundedMode::GroupOffsets => builder.set_bounded(initializer::committed_offsets()),
            BoundedMode::SpecificOffsets => builder.set_bounded(initializer::offsets(offsets_map(
                &self.bounded.specific_offsets,
            ))),
            BoundedMode::Timestamp => builder.set_bounded(initializer::timestamp(
                self.bounded.bounded_timestamp_millis,
            )),
        };
        builder = builder
            .set_properties(&self.properties)
            .set_deserializer(deserializer);
        if let Some(handle) = &self.runtime_handle {
            builder = builder.set_runtime_handle(handle.clone());
        }
        Ok(builder.build())
    }
}

fn offsets_map(
    offsets: &std::collections::BTreeMap<TopicPartition, i64>,
) -> HashMap<TopicPartition, i64> {
    offsets.iter().map(|(tp, o)| (tp.clone(), *o)).collect()
}

/// `getResetStrategy`.
fn reset_strategy(config: &str) -> Result<OffsetResetStrategy, String> {
    match config.to_uppercase().as_str() {
        "LATEST" => Ok(OffsetResetStrategy::Latest),
        "EARLIEST" => Ok(OffsetResetStrategy::Earliest),
        "NONE" => Ok(OffsetResetStrategy::None),
        _ => Err(format!(
            "auto.offset.reset can not be set to {config}. Valid values: [latest,earliest,none]"
        )),
    }
}

impl DynamicTableSource for KafkaDynamicSource {
    fn copy(&self) -> Box<dyn DynamicTableSource> {
        Box::new(self.clone())
    }

    fn as_summary_string(&self) -> String {
        "Kafka table source".to_owned()
    }

    fn as_scan_table_source(&self) -> Option<&dyn ScanTableSource> {
        Some(self)
    }
}

impl ScanTableSource for KafkaDynamicSource {
    fn changelog_mode(&self) -> ChangelogMode {
        self.value_decoding_format.changelog_mode()
    }

    /// The provider wraps a [`KafkaSource`] of change batches; a runtime recovers it with
    /// `typed_source::<KafkaSource<ChangeBatch>>()`.
    fn scan_runtime_provider(&self, context: &dyn ScanContext) -> Box<dyn ScanRuntimeProvider> {
        let source = self
            .build_source(context)
            .unwrap_or_else(|message| panic!("{message}"));
        Box::new(<dyn SourceProvider>::of(source))
    }
}
