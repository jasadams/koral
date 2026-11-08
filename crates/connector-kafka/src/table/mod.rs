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
// Modified for Koral from streaming/connectors/kafka/table/ at flink-connector-kafka v5.0.0
// (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The table integration of Flink's Kafka connector (`streaming.connectors.kafka.table`): the
//! `kafka` table factory, the table source and sink, their options, and the ChangeBatch record
//! bridge between Kafka records and the engine's typed changes.
//!
//! See the crate README for what is ported and what is not.

pub mod bridge;
pub mod deserialization;
pub mod factory;
pub mod options;
pub mod row_arrow;
pub mod serialization;
pub mod sink;
pub mod source;

pub use bridge::{
    BridgeError, OffsetIdentity, RecordIdentity, RecordIdentityMapper, change_batch_of_row,
    check_topic_hashes, rows_of_change_batch, topic_hash,
};
pub use deserialization::{ChangeBatchDeserializationSchema, DynamicKafkaDeserializationSchema};
pub use factory::KafkaDynamicTableFactory;
pub use row_arrow::{RowCodec, RowCodecError};
pub use serialization::{DynamicKafkaRecordSerializationSchema, FlinkFixedPartitioner};
pub use sink::{KafkaDynamicSink, KafkaTableSink};
pub use source::KafkaDynamicSource;
