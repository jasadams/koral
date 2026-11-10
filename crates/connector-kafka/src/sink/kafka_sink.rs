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
// Modified for Koral from sink/KafkaSink.java and its tests
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! A sink that writes records to a Kafka topic.

use super::IllegalStateException;
use super::delivery_guarantee::DeliveryGuarantee;
use super::exactly_once_kafka_writer::ExactlyOnceKafkaWriter;
use super::kafka_committable::{KafkaCommittable, KafkaCommittableSerializer};
use super::kafka_committer::{KafkaCommitter, NoopCommitter};
use super::kafka_sink_builder::KafkaSinkBuilder;
use super::kafka_writer::{KafkaWriter, PrecommittingStatefulSinkWriter};
use super::kafka_writer_state::{KafkaWriterState, KafkaWriterStateSerializer};
use super::record_serialization_schema::KafkaRecordSerializationSchema;
use super::transaction_coordinator_client::TransactionCoordinatorClient;
use super::transaction_naming_strategy::TransactionNamingStrategy;
use crate::types::Properties;
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use koral_connector_api::processing_time::ProcessingTimeService;
use koral_connector_api::sink::{
    Committer, CommitterInit, Sink, SinkError, SinkWriter, SinkWriterContext, WriterInit,
};
use koral_types::Change;
use std::rc::Rc;
use std::sync::Arc;

/// Sink to produce data into a Kafka topic. The sink supports all delivery guarantees described
/// by [`DeliveryGuarantee`]:
///
/// - `None` does not provide any guarantees: messages may be lost in case of issues on the
///   Kafka broker and messages may be duplicated in case of a failure.
/// - `AtLeastOnce`: the sink waits for all outstanding records in the Kafka buffers to be
///   acknowledged by the Kafka producer on a checkpoint. No messages are lost in case of any issue
///   with the Kafka brokers but messages may be duplicated when the job restarts.
/// - `ExactlyOnce`: the sink writes all messages in a Kafka transaction that is committed to Kafka
///   on a checkpoint. If the consumer reads only committed data (`isolation.level`), no duplicates
///   are seen after a restart. This delays record writing effectively until a checkpoint is
///   written. Use unique transactional id prefixes across applications running on the same Kafka
///   cluster, and set the Kafka transaction timeout well above the maximum checkpoint duration plus
///   the maximum restart duration, or data may be lost when Kafka expires an uncommitted
///   transaction.
///
/// See [`KafkaSinkBuilder`] on how to construct a `KafkaSink`.
pub struct KafkaSink<IN> {
    delivery_guarantee: DeliveryGuarantee,
    kafka_producer_config: Properties,
    transactional_id_prefix: Option<String>,
    record_serializer: Arc<dyn KafkaRecordSerializationSchema<IN>>,
    transaction_naming_strategy: TransactionNamingStrategy,
}

impl<IN: 'static> KafkaSink<IN> {
    pub(super) fn new(
        delivery_guarantee: DeliveryGuarantee,
        kafka_producer_config: Properties,
        transactional_id_prefix: Option<String>,
        record_serializer: Arc<dyn KafkaRecordSerializationSchema<IN>>,
        transaction_naming_strategy: TransactionNamingStrategy,
    ) -> Self {
        Self {
            delivery_guarantee,
            kafka_producer_config,
            transactional_id_prefix,
            record_serializer,
            transaction_naming_strategy,
        }
    }

    /// `KafkaSink.builder()`.
    pub fn builder() -> KafkaSinkBuilder<IN> {
        KafkaSinkBuilder::new()
    }

    /// `createCommitter`: a committer that commits transactions for `ExactlyOnce` and nothing
    /// otherwise.
    pub fn create_kafka_committer(&self) -> Result<Box<dyn Committer>, SinkError> {
        if self.delivery_guarantee == DeliveryGuarantee::ExactlyOnce {
            let prefix = self
                .transactional_id_prefix
                .clone()
                .ok_or_else(|| IllegalStateException::new("transactionalIdPrefix is not set"))?;
            return Ok(Box::new(KafkaCommitter::new(
                self.kafka_producer_config.clone(),
                prefix,
                self.transaction_naming_strategy == TransactionNamingStrategy::Pooling,
                Box::new(TransactionCoordinatorClient::new(
                    &self.kafka_producer_config,
                )?),
            )));
        }
        Ok(Box::new(NoopCommitter))
    }

    /// `getCommittableSerializer`.
    pub fn get_committable_serializer(&self) -> KafkaCommittableSerializer {
        KafkaCommittableSerializer
    }

    /// `getWriterStateSerializer`.
    pub fn get_writer_state_serializer(&self) -> KafkaWriterStateSerializer {
        KafkaWriterStateSerializer
    }

    /// `createWriter`.
    pub fn create_kafka_writer(
        &self,
        subtask: i32,
        parallelism: i32,
    ) -> Result<Box<dyn PrecommittingStatefulSinkWriter<IN>>, SinkError> {
        self.restore_kafka_writer(subtask, parallelism, None, Vec::new())
    }

    /// `restoreWriter`: a writer that continues from `recovered_state`, which a checkpoint with id
    /// `restored_checkpoint_id` took.
    pub fn restore_kafka_writer(
        &self,
        subtask: i32,
        parallelism: i32,
        restored_checkpoint_id: Option<i64>,
        recovered_state: Vec<KafkaWriterState>,
    ) -> Result<Box<dyn PrecommittingStatefulSinkWriter<IN>>, SinkError> {
        if self.delivery_guarantee == DeliveryGuarantee::ExactlyOnce {
            if self.transaction_naming_strategy == TransactionNamingStrategy::Pooling {
                return Err(Box::new(IllegalStateException::new(
                    "The POOLING transaction naming strategy needs to list the open transactions of the target topics, which this Kafka client cannot; use INCREMENTING",
                )));
            }
            let prefix = self
                .transactional_id_prefix
                .clone()
                .ok_or_else(|| IllegalStateException::new("transactionalIdPrefix is not set"))?;
            let mut writer = ExactlyOnceKafkaWriter::new(
                self.delivery_guarantee,
                self.kafka_producer_config.clone(),
                prefix,
                subtask,
                parallelism,
                restored_checkpoint_id,
                self.record_serializer.clone(),
                self.transaction_naming_strategy.get_abort_impl(),
                self.transaction_naming_strategy.get_impl(),
                recovered_state,
            )?;
            writer.initialize()?;
            Ok(Box::new(writer))
        } else {
            let mut writer = KafkaWriter::new(
                self.delivery_guarantee,
                self.kafka_producer_config.clone(),
                subtask,
                parallelism,
                self.record_serializer.clone(),
            )?;
            writer.initialize()?;
            Ok(Box::new(writer))
        }
    }

    /// `getKafkaProducerConfig`.
    pub fn get_kafka_producer_config(&self) -> &Properties {
        &self.kafka_producer_config
    }

    pub fn get_delivery_guarantee(&self) -> DeliveryGuarantee {
        self.delivery_guarantee
    }

    pub fn get_transactional_id_prefix(&self) -> Option<&str> {
        self.transactional_id_prefix.as_deref()
    }

    pub fn get_transaction_naming_strategy(&self) -> TransactionNamingStrategy {
        self.transaction_naming_strategy
    }
}

/// How a change becomes the elements a writer takes (Flink's record serialization of a row: an
/// update pair is two rows because one `RowData` has one `RowKind`).
pub type ChangeConverter<IN> = Arc<dyn Fn(&Change) -> Result<Vec<IN>, SinkError> + Send + Sync>;

impl<IN: 'static> KafkaSink<IN> {
    /// The Koral [`SinkWriter`] of this sink: `convert` turns each change into the elements
    /// the Kafka writer takes, and writer states and committables are written as bytes with
    /// their serializer's version.
    pub fn create_change_writer(
        &self,
        init: WriterInit,
        convert: ChangeConverter<IN>,
    ) -> Result<Box<dyn SinkWriter>, SinkError> {
        let state_serializer = self.get_writer_state_serializer();
        let mut recovered = Vec::with_capacity(init.restored.len());
        for bytes in &init.restored {
            recovered.push(SimpleVersionedSerialization::read_version_and_deserialize(
                &state_serializer,
                bytes,
            )?);
        }
        let restored_checkpoint = init.restored_checkpoint.map(i64::try_from).transpose()?;
        let writer = self.restore_kafka_writer(
            i32::try_from(init.subtask)?,
            i32::try_from(init.parallelism)?,
            restored_checkpoint,
            recovered,
        )?;
        Ok(Box::new(ChangeKafkaWriter {
            writer,
            convert,
            state_serializer,
            committable_serializer: self.get_committable_serializer(),
            poisoned: false,
        }))
    }
}

/// The Koral sink contract for a Kafka sink of changes: an element is one change, which the
/// record serialization schema turns into at most one record.
impl Sink for KafkaSink<Change> {
    fn create_writer(
        &self,
        init: WriterInit,
        _processing_time_service: Rc<dyn ProcessingTimeService>,
    ) -> Result<Box<dyn SinkWriter>, SinkError> {
        self.create_change_writer(init, Arc::new(|change| Ok(vec![change.clone()])))
    }

    fn create_committer(
        &self,
        _init: CommitterInit,
    ) -> Result<Option<Box<dyn Committer>>, SinkError> {
        Ok(Some(self.create_kafka_committer()?))
    }

    fn as_supports_committer(&self) -> Option<&dyn koral_connector_api::SupportsCommitter> {
        Some(self)
    }
}

impl koral_connector_api::SupportsCommitter for KafkaSink<Change> {}

/// The [`SinkWriter`] of a Kafka writer fed from changes: states and committables are
/// written as bytes with their serializer's version.
struct ChangeKafkaWriter<IN> {
    writer: Box<dyn PrecommittingStatefulSinkWriter<IN>>,
    convert: ChangeConverter<IN>,
    state_serializer: KafkaWriterStateSerializer,
    committable_serializer: KafkaCommittableSerializer,
    /// Set when a write failed after earlier elements of its change may have been sent: the change
    /// is then partly written, so the writer refuses everything after it (the attempt fails).
    poisoned: bool,
}

impl<IN> ChangeKafkaWriter<IN> {
    fn check_not_poisoned(&self) -> Result<(), SinkError> {
        if self.poisoned {
            return Err("The writer failed in the middle of a change.".into());
        }
        Ok(())
    }
}

impl<IN: 'static> SinkWriter for ChangeKafkaWriter<IN> {
    fn write(&mut self, change: &Change, context: &dyn SinkWriterContext) -> Result<(), SinkError> {
        self.check_not_poisoned()?;
        let elements = (self.convert)(change)?;
        for element in elements {
            if let Err(error) = self.writer.write(&element, context) {
                self.poisoned = true;
                return Err(error);
            }
        }
        Ok(())
    }

    fn flush(&mut self, end_of_input: bool) -> Result<(), SinkError> {
        self.check_not_poisoned()?;
        self.writer.flush(end_of_input)
    }

    fn snapshot_state(&mut self, checkpoint: u64) -> Result<Vec<Vec<u8>>, SinkError> {
        self.check_not_poisoned()?;
        let states = self.writer.snapshot_state(i64::try_from(checkpoint)?)?;
        let mut serialized = Vec::with_capacity(states.len());
        for state in &states {
            serialized.push(SimpleVersionedSerialization::write_version_and_serialize(
                &self.state_serializer as &dyn SimpleVersionedSerializer<KafkaWriterState>,
                state,
            )?);
        }
        Ok(serialized)
    }

    fn prepare_commit(&mut self) -> Result<Vec<Vec<u8>>, SinkError> {
        self.check_not_poisoned()?;
        let committables = self.writer.prepare_commit()?;
        let mut serialized = Vec::with_capacity(committables.len());
        for committable in &committables {
            serialized.push(SimpleVersionedSerialization::write_version_and_serialize(
                &self.committable_serializer as &dyn SimpleVersionedSerializer<KafkaCommittable>,
                committable,
            )?);
        }
        Ok(serialized)
    }

    fn close(mut self: Box<Self>) -> Result<(), SinkError> {
        self.writer.close()
    }
}
