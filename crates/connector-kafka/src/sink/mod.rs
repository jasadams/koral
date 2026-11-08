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
// Modified for Koral from the sink package of flink-connector-kafka
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The sink side of the Kafka connector.

use std::fmt;

mod backchannel;
mod checkpoint_transaction;
mod delivery_guarantee;
mod exactly_once_kafka_writer;
mod flink_kafka_internal_producer;
mod kafka_committable;
mod kafka_committer;
mod kafka_sink;
mod kafka_sink_builder;
mod kafka_writer;
mod kafka_writer_state;
mod producer_pool;
mod record_serialization_schema;
mod record_serialization_schema_builder;
mod transaction_abort_strategy;
mod transaction_coordinator_client;
mod transaction_naming_strategy;
mod transaction_ownership;
mod transactional_id_factory;

pub use backchannel::{
    BackchannelFactory, ReadableBackchannel, TransactionFinished, WritableBackchannel,
};
pub use checkpoint_transaction::CheckpointTransaction;
pub use delivery_guarantee::DeliveryGuarantee;
pub use exactly_once_kafka_writer::ExactlyOnceKafkaWriter;
pub use flink_kafka_internal_producer::{
    DeliveryCallback, DeliveryFailure, FlinkKafkaInternalProducer, ProducerIdAndEpoch,
    TransactionState,
};
pub use kafka_committable::{KafkaCommittable, KafkaCommittableSerializer};
pub use kafka_committer::{
    KafkaCommitter, NoopCommitter, TransactionEnder, UNKNOWN_PRODUCER_ID_ERROR_MESSAGE,
};
pub use kafka_sink::KafkaSink;
pub use kafka_sink_builder::KafkaSinkBuilder;
pub use kafka_writer::{
    CausedError, DefaultKafkaSinkContext, KafkaWriter, PrecommittingStatefulSinkWriter,
    WriterCallbackState,
};
pub use kafka_writer_state::{KafkaWriterState, KafkaWriterStateSerializer, UNKNOWN};
pub use producer_pool::ProducerPool;
pub use record_serialization_schema::{
    HeaderProvider, KafkaPartitioner, KafkaRecordSerializationSchema, KafkaSinkContext,
    ProducerRecord, SerializationSchema, SimpleStringSchema, TopicSelector,
};
pub use record_serialization_schema_builder::KafkaRecordSerializationSchemaBuilder;
pub use transaction_abort_strategy::{
    TransactionAbortStrategyContext, TransactionAbortStrategyImpl,
};
pub use transaction_coordinator_client::{EndTransactionError, TransactionCoordinatorClient};
pub use transaction_naming_strategy::{
    TransactionNamingStrategy, TransactionNamingStrategyContext, TransactionNamingStrategyImpl,
};
pub use transaction_ownership::TransactionOwnership;
pub use transactional_id_factory::{
    build_transactional_id, extract_prefix, extract_subtask_id, try_extract_subtask_id,
};

/// Flink's `IllegalStateException`, which `checkState` throws. Nothing in the port catches it;
/// where it escapes a sink contract method it is that method's `Err`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IllegalStateException(String);

impl IllegalStateException {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for IllegalStateException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for IllegalStateException {}
