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
// Ported from src/test/.../sink/{IntegerRecordSerializer,KafkaWriterTestBase}.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! Test collaborators of the Kafka sink: the integer record serializer, the writer context and
//! the writer factory of `KafkaWriterTestBase`.

#![allow(dead_code)]

use koral_connector_api::sink::{SinkError, SinkWriterContext};
use koral_connector_kafka::sink::{
    KafkaRecordSerializationSchema, KafkaSink, KafkaSinkBuilder, KafkaSinkContext, ProducerRecord,
};
use koral_connector_kafka::types::Properties;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// `IntegerRecordSerializer`: the record's key and value are the four bytes of the integer; a
/// `None` element is skipped.
pub struct IntegerRecordSerializer {
    pub topic: String,
}

pub fn int_bytes(value: i32) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

pub fn bytes_int(bytes: &[u8]) -> i32 {
    i32::from_be_bytes(bytes.try_into().expect("four bytes"))
}

impl KafkaRecordSerializationSchema<Option<i32>> for IntegerRecordSerializer {
    fn serialize(
        &self,
        element: &Option<i32>,
        _context: &dyn KafkaSinkContext,
        _timestamp: Option<i64>,
    ) -> Result<Option<ProducerRecord>, SinkError> {
        // in general, serializers should be allowed to skip invalid elements
        let Some(element) = element else {
            return Ok(None);
        };
        let bytes = int_bytes(*element);
        Ok(Some(ProducerRecord {
            topic: self.topic.clone(),
            partition: None,
            timestamp: None,
            key: Some(bytes.clone()),
            value: Some(bytes),
            headers: Vec::new(),
        }))
    }

    fn is_kafka_dataset_facet_provider(&self) -> bool {
        true
    }

    fn get_topic_names(&self) -> Option<Vec<String>> {
        Some(vec![self.topic.clone()])
    }
}

/// `DummySinkWriterContext`.
pub struct DummySinkWriterContext;

impl SinkWriterContext for DummySinkWriterContext {
    fn current_watermark(&self) -> i64 {
        0
    }

    fn timestamp(&self) -> Option<i64> {
        None
    }
}

/// `getKafkaClientConfiguration`.
pub fn kafka_client_configuration(bootstrap_servers: &str) -> Properties {
    let mut properties = Properties::new();
    properties.set_property("bootstrap.servers", bootstrap_servers);
    properties.set_property("group.id", "kafkaWriter-tests");
    properties.set_property("enable.auto.commit", "false");
    properties.set_property(
        "key.serializer",
        "org.apache.kafka.common.serialization.ByteArraySerializer",
    );
    properties.set_property(
        "value.serializer",
        "org.apache.kafka.common.serialization.ByteArraySerializer",
    );
    properties.set_property("auto.offset.reset", "earliest");
    properties
}

static WRITER_INDEX: AtomicUsize = AtomicUsize::new(0);

/// `createSink`: a sink of integers into `topic`, with a transactional id prefix of its own.
pub fn create_sink(
    bootstrap_servers: &str,
    topic: &str,
    adjust: impl FnOnce(KafkaSinkBuilder<Option<i32>>) -> KafkaSinkBuilder<Option<i32>>,
) -> KafkaSink<Option<i32>> {
    create_sink_with(kafka_client_configuration(bootstrap_servers), topic, adjust)
}

pub fn create_sink_with(
    properties: Properties,
    topic: &str,
    adjust: impl FnOnce(KafkaSinkBuilder<Option<i32>>) -> KafkaSinkBuilder<Option<i32>>,
) -> KafkaSink<Option<i32>> {
    let prefix = format!(
        "test-prefix-{}-{}",
        std::process::id(),
        WRITER_INDEX.fetch_add(1, Ordering::SeqCst)
    );
    adjust(
        KafkaSink::<Option<i32>>::builder()
            .set_kafka_producer_config(&properties)
            .set_transactional_id_prefix(prefix)
            .set_record_serializer(Arc::new(IntegerRecordSerializer {
                topic: topic.to_owned(),
            })),
    )
    .build()
}
