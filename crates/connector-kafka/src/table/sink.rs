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
// Modified for Koral from streaming/connectors/kafka/table/KafkaDynamicSink.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `KafkaDynamicSink`: the table sink of the Kafka connector.
//!
//! Not ported: writable metadata, the buffered upsert sink (`ReducingUpsertSink`), the
//! parallelism and `DataStreamSinkProvider`; the provider is a [`SinkV2Provider`] of a sink of
//! changes.

use super::bridge::rows_of_change;
use super::options::project_schema;
use super::row_arrow::RowCodec;
use super::serialization::{DynamicKafkaRecordSerializationSchema, FlinkFixedPartitioner};
use crate::sink::{DeliveryGuarantee, KafkaPartitioner, KafkaSink, TransactionNamingStrategy};
use crate::types::Properties;
use koral_connector_api::Sink;
use koral_connector_api::processing_time::ProcessingTimeService;
use koral_connector_api::sink::{Committer, CommitterInit, SinkError, SinkWriter, WriterInit};
use koral_table_factory::DataType;
use koral_table_factory::changelog::ChangelogMode;
use koral_table_factory::connector::format::{EncodingFormat, RowSerializer};
use koral_table_factory::connector::sink::{
    DynamicTableSink, DynamicTableSinkContext, SinkRuntimeProvider, SinkV2Provider,
};
use koral_table_factory::data::GenericRowData;
use koral_types::Change;
use std::rc::Rc;
use std::sync::Arc;

type Encoding = Arc<dyn EncodingFormat<RowSerializer>>;

/// Flink's `KafkaDynamicSink`.
#[derive(Clone)]
pub struct KafkaDynamicSink {
    pub(crate) physical_data_type: DataType,
    pub(crate) key_encoding_format: Option<Encoding>,
    pub(crate) value_encoding_format: Encoding,
    pub(crate) key_projection: Vec<usize>,
    pub(crate) value_projection: Vec<usize>,
    pub(crate) key_prefix: Option<String>,
    pub(crate) topic: String,
    pub(crate) properties: Properties,
    pub(crate) fixed_partitioner: bool,
    pub(crate) delivery_guarantee: DeliveryGuarantee,
    pub(crate) transactional_id_prefix: Option<String>,
    pub(crate) transaction_naming_strategy: TransactionNamingStrategy,
    pub(crate) upsert_mode: bool,
}

/// Refuses a row whose kind the sink's changelog mode does not contain: a format that does not look
/// at the `RowKind` (CSV) would write a delete as an ordinary row if a runtime bypassed the plan's
/// sink acceptance check.
fn check_kinds(mode: &ChangelogMode, rows: &[GenericRowData]) -> Result<(), SinkError> {
    for row in rows {
        if !mode.contains(row.row_kind()) {
            return Err(format!(
                "The Kafka sink's changelog mode {mode} does not contain {}.",
                row.row_kind()
            )
            .into());
        }
    }
    Ok(())
}

impl KafkaDynamicSink {
    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn properties(&self) -> &Properties {
        &self.properties
    }

    pub fn delivery_guarantee(&self) -> DeliveryGuarantee {
        self.delivery_guarantee
    }

    pub fn transactional_id_prefix(&self) -> Option<&str> {
        self.transactional_id_prefix.as_deref()
    }

    pub fn upsert_mode(&self) -> bool {
        self.upsert_mode
    }

    pub fn uses_fixed_partitioner(&self) -> bool {
        self.fixed_partitioner
    }

    pub fn key_projection(&self) -> &[usize] {
        &self.key_projection
    }

    pub fn value_projection(&self) -> &[usize] {
        &self.value_projection
    }

    pub fn transaction_naming_strategy(&self) -> TransactionNamingStrategy {
        self.transaction_naming_strategy
    }

    /// `createSerialization`.
    fn create_serialization(
        &self,
        context: &dyn DynamicTableSinkContext,
        format: &Option<Encoding>,
        projection: &[usize],
        prefix: Option<&str>,
    ) -> Result<Option<RowSerializer>, String> {
        let Some(format) = format else {
            return Ok(None);
        };
        let schema = project_schema(&self.physical_data_type, projection, prefix)
            .map_err(|e| e.to_string())?;
        Ok(Some(format.create_runtime_encoder(context, &schema)))
    }

    /// `getSinkRuntimeProvider`'s sink. Like Flink's builders it panics on an invalid
    /// configuration; the factory builds one sink when it creates the table and returns that
    /// failure as a `ValidationException`.
    pub(crate) fn build_sink(
        &self,
        context: &dyn DynamicTableSinkContext,
    ) -> Result<KafkaTableSink, String> {
        let key_serialization = self.create_serialization(
            context,
            &self.key_encoding_format,
            &self.key_projection,
            self.key_prefix.as_deref(),
        )?;
        let value_serialization = self
            .create_serialization(
                context,
                &Some(Arc::clone(&self.value_encoding_format)),
                &self.value_projection,
                None,
            )?
            .expect("a value format is always set");
        let partitioner: Option<Arc<dyn KafkaPartitioner<GenericRowData>>> = self
            .fixed_partitioner
            .then(|| Arc::new(FlinkFixedPartitioner::new()) as _);
        let serializer = DynamicKafkaRecordSerializationSchema::new(
            self.topic.clone(),
            partitioner,
            key_serialization,
            value_serialization,
            self.key_projection.clone(),
            self.value_projection.clone(),
            self.upsert_mode,
        )?;
        let mut builder = KafkaSink::<GenericRowData>::builder();
        if let Some(prefix) = &self.transactional_id_prefix {
            builder = builder.set_transactional_id_prefix(prefix.clone());
        }
        let bootstrap = self
            .properties
            .get_property("bootstrap.servers")
            .ok_or("Property bootstrap.servers is required but not provided")?
            .to_owned();
        let sink = builder
            .set_delivery_guarantee(self.delivery_guarantee)
            .set_bootstrap_servers(&bootstrap)
            .set_kafka_producer_config(&self.properties)
            .set_record_serializer(Arc::new(serializer))
            .set_transaction_naming_strategy(self.transaction_naming_strategy)
            .build();
        Ok(KafkaTableSink {
            sink,
            codec: RowCodec::new(&self.physical_data_type).map_err(|e| e.to_string())?,
            upsert: self.upsert_mode,
            mode: self.value_encoding_format.changelog_mode(),
        })
    }
}

impl DynamicTableSink for KafkaDynamicSink {
    fn changelog_mode(&self, _requested_mode: &ChangelogMode) -> ChangelogMode {
        self.value_encoding_format.changelog_mode()
    }

    /// The provider wraps a [`KafkaTableSink`], a [`Sink`] of changes.
    fn sink_runtime_provider(
        &self,
        context: &dyn DynamicTableSinkContext,
    ) -> Box<dyn SinkRuntimeProvider> {
        let sink = self
            .build_sink(context)
            .unwrap_or_else(|message| panic!("{message}"));
        Box::new(<dyn SinkV2Provider>::of(Arc::new(sink)))
    }

    fn copy(&self) -> Box<dyn DynamicTableSink> {
        Box::new(self.clone())
    }

    fn as_summary_string(&self) -> String {
        "Kafka table sink".to_owned()
    }
}

/// The sink of changes the table sink provides: a [`KafkaSink`] of rows whose writer
/// first turns each change into rows (see the module `bridge`).
pub struct KafkaTableSink {
    sink: KafkaSink<GenericRowData>,
    codec: RowCodec,
    upsert: bool,
    mode: ChangelogMode,
}

impl KafkaTableSink {
    /// The Kafka sink of rows underneath.
    pub fn kafka_sink(&self) -> &KafkaSink<GenericRowData> {
        &self.sink
    }
}

impl Sink for KafkaTableSink {
    fn create_writer(
        &self,
        init: WriterInit,
        _processing_time_service: Rc<dyn ProcessingTimeService>,
    ) -> Result<Box<dyn SinkWriter>, SinkError> {
        let codec = self.codec.clone();
        let upsert = self.upsert;
        let mode = self.mode.clone();
        self.sink.create_change_writer(
            init,
            Arc::new(move |change: &Change| {
                let rows = rows_of_change(&codec, change, upsert)?;
                check_kinds(&mode, &rows)?;
                Ok(rows)
            }),
        )
    }

    fn create_committer(
        &self,
        _init: CommitterInit,
    ) -> Result<Option<Box<dyn Committer>>, SinkError> {
        Ok(Some(self.sink.create_kafka_committer()?))
    }

    fn as_supports_committer(&self) -> Option<&dyn koral_connector_api::SupportsCommitter> {
        Some(self)
    }
}

impl koral_connector_api::SupportsCommitter for KafkaTableSink {}
