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
// Modified for Koral from sink/KafkaRecordSerializationSchema.java, sink/KafkaPartitioner.java, sink/TopicSelector.java and sink/HeaderProvider.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! How an element becomes a Kafka record.

use crate::types::Header;
use koral_connector_api::SinkError;

/// Kafka's `ProducerRecord<byte[], byte[]>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerRecord {
    pub topic: String,
    /// The partition to write to; `None` leaves the choice to the producer.
    pub partition: Option<i32>,
    /// The timestamp of the record; `None` lets the producer use the current time.
    pub timestamp: Option<i64>,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<Header>,
}

impl ProducerRecord {
    /// `new ProducerRecord<>(topic, value)`.
    pub fn new(topic: impl Into<String>, value: Vec<u8>) -> Self {
        Self {
            topic: topic.into(),
            partition: None,
            timestamp: None,
            key: None,
            value: Some(value),
            headers: Vec::new(),
        }
    }
}

/// Flink's `KafkaSinkContext`: what a serializer may know about the sink it serializes for.
pub trait KafkaSinkContext {
    fn get_parallel_instance_id(&self) -> i32;

    fn get_number_of_parallel_instances(&self) -> i32;

    /// The ids of the partitions of the topic, ascending.
    fn get_partitions_for_topic(&self, topic: &str) -> Result<Vec<i32>, SinkError>;
}

/// `KafkaRecordSerializationSchema<T>`: transforms an element into a [`ProducerRecord`].
///
/// A schema is shared by the writers of one sink, so it is `Send + Sync` and takes `&self`.
pub trait KafkaRecordSerializationSchema<T>: Send + Sync {
    /// Initializes the schema; called once before the first element. The initialization
    /// context of Flink's `open` holds a metric group and a class loader, which Koral has not.
    fn open(&self, _sink_context: &dyn KafkaSinkContext) -> Result<(), SinkError> {
        Ok(())
    }

    /// Serializes `element`; `None` writes nothing for it. `timestamp` is the timestamp of the
    /// element, if it has one.
    fn serialize(
        &self,
        element: &T,
        context: &dyn KafkaSinkContext,
        timestamp: Option<i64>,
    ) -> Result<Option<ProducerRecord>, SinkError>;

    /// Whether the schema is a `KafkaDatasetFacetProvider`: whether it can say which topics it
    /// writes to.
    fn is_kafka_dataset_facet_provider(&self) -> bool {
        false
    }

    /// The topics of the dataset facet; `None` when the schema cannot name them.
    fn get_topic_names(&self) -> Option<Vec<String>> {
        None
    }
}

/// `SerializationSchema<T>` of `flink-core`, for a key or a value.
pub trait SerializationSchema<T>: Send + Sync {
    fn open(&self) -> Result<(), SinkError> {
        Ok(())
    }

    fn serialize(&self, element: &T) -> Result<Vec<u8>, SinkError>;
}

/// `SimpleStringSchema` with the UTF-8 character set.
#[derive(Clone, Copy, Debug, Default)]
pub struct SimpleStringSchema;

impl SerializationSchema<String> for SimpleStringSchema {
    fn serialize(&self, element: &String) -> Result<Vec<u8>, SinkError> {
        Ok(element.as_bytes().to_vec())
    }
}

/// `KafkaPartitioner<T>`: decides which partition of the target topic gets a record.
pub trait KafkaPartitioner<T>: Send + Sync {
    /// Initializer for the partitioner.
    fn open(&self, _parallel_instance_id: i32, _parallel_instances: i32) {}

    /// Determines the partition id for the given record.
    fn partition(
        &self,
        record: &T,
        key: Option<&[u8]>,
        value: &[u8],
        target_topic: &str,
        partitions: &[i32],
    ) -> i32;
}

/// `TopicSelector<IN>`: the topic an element is written to.
pub trait TopicSelector<IN>: Send + Sync {
    fn apply(&self, element: &IN) -> String;
}

impl<IN, F> TopicSelector<IN> for F
where
    F: Fn(&IN) -> String + Send + Sync,
{
    fn apply(&self, element: &IN) -> String {
        self(element)
    }
}

/// `HeaderProvider<IN>`: the headers of the record of an element.
pub trait HeaderProvider<IN>: Send + Sync {
    fn get_headers(&self, input: &IN) -> Vec<Header>;
}

impl<IN, F> HeaderProvider<IN> for F
where
    F: Fn(&IN) -> Vec<Header> + Send + Sync,
{
    fn get_headers(&self, input: &IN) -> Vec<Header> {
        self(input)
    }
}
