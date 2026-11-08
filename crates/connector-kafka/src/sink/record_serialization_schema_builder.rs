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
// Modified for Koral from sink/KafkaRecordSerializationSchemaBuilder.java and its test
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `KafkaRecordSerializationSchemaBuilder`.

use super::record_serialization_schema::{
    HeaderProvider, KafkaPartitioner, KafkaRecordSerializationSchema, KafkaSinkContext,
    ProducerRecord, SerializationSchema, TopicSelector,
};
use koral_connector_api::SinkError;
use std::sync::Arc;

/// Builder to construct a [`KafkaRecordSerializationSchema`].
///
/// A key and a value serialization schema, a topic or a topic selector, a partitioner and a
/// header provider can be set once each. It is necessary to configure exactly one serialization
/// method for the value and a topic. Calling a setter a second time, or `build` without a value
/// schema or a topic, panics with Flink's `IllegalStateException` message: nothing in the port
/// catches those.
pub struct KafkaRecordSerializationSchemaBuilder<IN> {
    topic_selector: Option<Arc<dyn TopicSelector<IN>>>,
    topics: Option<Vec<String>>,
    value_serialization_schema: Option<Arc<dyn SerializationSchema<IN>>>,
    partitioner: Option<Arc<dyn KafkaPartitioner<IN>>>,
    key_serialization_schema: Option<Arc<dyn SerializationSchema<IN>>>,
    header_provider: Option<Arc<dyn HeaderProvider<IN>>>,
}

impl<IN: 'static> Default for KafkaRecordSerializationSchemaBuilder<IN> {
    fn default() -> Self {
        Self::new()
    }
}

impl<IN: 'static> KafkaRecordSerializationSchemaBuilder<IN> {
    /// `KafkaRecordSerializationSchema.builder()`.
    pub fn new() -> Self {
        Self {
            topic_selector: None,
            topics: None,
            value_serialization_schema: None,
            partitioner: None,
            key_serialization_schema: None,
            header_provider: None,
        }
    }

    /// Sets a custom partitioner determining the target partition of the target topic.
    pub fn set_partitioner(mut self, partitioner: Arc<dyn KafkaPartitioner<IN>>) -> Self {
        self.partitioner = Some(partitioner);
        self
    }

    /// Sets a fixed topic which is used as destination for all records.
    pub fn set_topic(mut self, topic: impl Into<String>) -> Self {
        assert!(self.topic_selector.is_none(), "Topic selector already set.");
        let topic = topic.into();
        self.topics = Some(vec![topic.clone()]);
        self.topic_selector = Some(Arc::new(move |_: &IN| topic.clone()));
        self
    }

    /// Sets a topic selector which computes the target topic for every incoming record.
    ///
    /// Flink wraps the selector in a cache keyed by the element, but evaluates the selector
    /// as the default of the cache lookup, so the cache never saves a call; it is not ported.
    pub fn set_topic_selector(mut self, topic_selector: Arc<dyn TopicSelector<IN>>) -> Self {
        assert!(self.topic_selector.is_none(), "Topic selector already set.");
        self.topic_selector = Some(topic_selector);
        self
    }

    /// Sets a [`SerializationSchema`] which is used to serialize the incoming element to the key
    /// of the record.
    pub fn set_key_serialization_schema(
        mut self,
        key_serialization_schema: Arc<dyn SerializationSchema<IN>>,
    ) -> Self {
        assert!(
            self.key_serialization_schema.is_none(),
            "Key serializer already set."
        );
        self.key_serialization_schema = Some(key_serialization_schema);
        self
    }

    /// Sets a [`SerializationSchema`] which is used to serialize the incoming element to the
    /// value of the record.
    pub fn set_value_serialization_schema(
        mut self,
        value_serialization_schema: Arc<dyn SerializationSchema<IN>>,
    ) -> Self {
        assert!(
            self.value_serialization_schema.is_none(),
            "Value serializer already set."
        );
        self.value_serialization_schema = Some(value_serialization_schema);
        self
    }

    /// Sets a [`HeaderProvider`] which is used to add headers to the record of the element.
    pub fn set_header_provider(mut self, header_provider: Arc<dyn HeaderProvider<IN>>) -> Self {
        self.header_provider = Some(header_provider);
        self
    }

    /// Constructs the [`KafkaRecordSerializationSchema`] with the configured properties.
    pub fn build(self) -> Arc<dyn KafkaRecordSerializationSchema<IN>> {
        assert!(
            self.value_serialization_schema.is_some(),
            "No value serializer is configured."
        );
        assert!(
            self.topic_selector.is_some(),
            "No topic selector is configured."
        );
        Arc::new(KafkaRecordSerializationSchemaWrapper {
            topic_selector: self.topic_selector.unwrap_or_else(|| unreachable!()),
            topics: self.topics,
            value_serialization_schema: self
                .value_serialization_schema
                .unwrap_or_else(|| unreachable!()),
            key_serialization_schema: self.key_serialization_schema,
            partitioner: self.partitioner,
            header_provider: self.header_provider,
        })
    }
}

struct KafkaRecordSerializationSchemaWrapper<IN> {
    topic_selector: Arc<dyn TopicSelector<IN>>,
    topics: Option<Vec<String>>,
    value_serialization_schema: Arc<dyn SerializationSchema<IN>>,
    key_serialization_schema: Option<Arc<dyn SerializationSchema<IN>>>,
    partitioner: Option<Arc<dyn KafkaPartitioner<IN>>>,
    header_provider: Option<Arc<dyn HeaderProvider<IN>>>,
}

impl<IN: 'static> KafkaRecordSerializationSchema<IN> for KafkaRecordSerializationSchemaWrapper<IN> {
    fn open(&self, sink_context: &dyn KafkaSinkContext) -> Result<(), SinkError> {
        self.value_serialization_schema.open()?;
        if let Some(key) = &self.key_serialization_schema {
            key.open()?;
        }
        if let Some(partitioner) = &self.partitioner {
            partitioner.open(
                sink_context.get_parallel_instance_id(),
                sink_context.get_number_of_parallel_instances(),
            );
        }
        Ok(())
    }

    fn serialize(
        &self,
        element: &IN,
        context: &dyn KafkaSinkContext,
        timestamp: Option<i64>,
    ) -> Result<Option<ProducerRecord>, SinkError> {
        let target_topic = self.topic_selector.apply(element);
        let value = self.value_serialization_schema.serialize(element)?;
        let key = match &self.key_serialization_schema {
            Some(schema) => Some(schema.serialize(element)?),
            None => None,
        };
        let partition = match &self.partitioner {
            Some(partitioner) => Some(partitioner.partition(
                element,
                key.as_deref(),
                &value,
                &target_topic,
                &context.get_partitions_for_topic(&target_topic)?,
            )),
            None => None,
        };
        Ok(Some(ProducerRecord {
            topic: target_topic,
            partition,
            timestamp: timestamp.filter(|&timestamp| timestamp >= 0),
            key,
            value: Some(value),
            headers: self
                .header_provider
                .as_ref()
                .map(|provider| provider.get_headers(element))
                .unwrap_or_default(),
        }))
    }

    fn is_kafka_dataset_facet_provider(&self) -> bool {
        true
    }

    fn get_topic_names(&self) -> Option<Vec<String>> {
        self.topics.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::super::record_serialization_schema::SimpleStringSchema;
    use super::*;
    use crate::types::Header;
    use std::sync::atomic::{AtomicBool, Ordering};

    const DEFAULT_TOPIC: &str = "test";

    struct TestSinkContext;

    impl KafkaSinkContext for TestSinkContext {
        fn get_parallel_instance_id(&self) -> i32 {
            0
        }
        fn get_number_of_parallel_instances(&self) -> i32 {
            1
        }
        fn get_partitions_for_topic(&self, _topic: &str) -> Result<Vec<i32>, SinkError> {
            Ok(vec![0, 1, 2, 3, 4, 5, 6, 7])
        }
    }

    fn builder() -> KafkaRecordSerializationSchemaBuilder<String> {
        KafkaRecordSerializationSchemaBuilder::new()
    }

    fn string_schema() -> Arc<dyn SerializationSchema<String>> {
        Arc::new(SimpleStringSchema)
    }

    fn serialize(
        schema: &Arc<dyn KafkaRecordSerializationSchema<String>>,
        element: &str,
        timestamp: Option<i64>,
    ) -> ProducerRecord {
        schema
            .serialize(&element.to_owned(), &TestSinkContext, timestamp)
            .unwrap()
            .unwrap()
    }

    /// `testDoNotAllowMultipleKeySerializer`.
    #[test]
    #[should_panic(expected = "Key serializer already set.")]
    fn test_do_not_allow_multiple_key_serializer() {
        builder()
            .set_key_serialization_schema(string_schema())
            .set_key_serialization_schema(string_schema());
    }

    /// `testDoNotAllowMultipleValueSerializer`.
    #[test]
    #[should_panic(expected = "Value serializer already set.")]
    fn test_do_not_allow_multiple_value_serializer() {
        builder()
            .set_value_serialization_schema(string_schema())
            .set_value_serialization_schema(string_schema());
    }

    /// `testDoNotAllowMultipleTopicSelector`, selector first.
    #[test]
    #[should_panic(expected = "Topic selector already set.")]
    fn test_do_not_allow_a_topic_after_a_topic_selector() {
        builder()
            .set_topic_selector(Arc::new(|_: &String| DEFAULT_TOPIC.to_owned()))
            .set_topic(DEFAULT_TOPIC);
    }

    /// `testDoNotAllowMultipleTopicSelector`, topic first.
    #[test]
    #[should_panic(expected = "Topic selector already set.")]
    fn test_do_not_allow_a_topic_selector_after_a_topic() {
        builder()
            .set_topic(DEFAULT_TOPIC)
            .set_topic_selector(Arc::new(|_: &String| DEFAULT_TOPIC.to_owned()));
    }

    /// `testExpectTopicSelector`.
    #[test]
    #[should_panic(expected = "No topic selector is configured.")]
    fn test_expect_topic_selector() {
        builder()
            .set_value_serialization_schema(string_schema())
            .build();
    }

    /// `testExpectValueSerializer`.
    #[test]
    #[should_panic(expected = "No value serializer is configured.")]
    fn test_expect_value_serializer() {
        builder().set_topic(DEFAULT_TOPIC).build();
    }

    /// `testSerializeRecordWithTopicSelector`.
    #[test]
    fn test_serialize_record_with_topic_selector() {
        let schema = builder()
            .set_topic_selector(Arc::new(|e: &String| {
                if e == "a" { "topic-a" } else { "topic-b" }.to_owned()
            }))
            .set_value_serialization_schema(string_schema())
            .build();
        let record = serialize(&schema, "a", None);
        assert_eq!(record.topic, "topic-a");
        assert_eq!(record.key, None);
        assert_eq!(record.value, Some(b"a".to_vec()));
        let record2 = serialize(&schema, "b", None);
        assert_eq!(record2.topic, "topic-b");
        assert_eq!(record2.key, None);
        assert_eq!(record2.value, Some(b"b".to_vec()));
    }

    struct ConstantPartitioner {
        opened: Arc<AtomicBool>,
        partition: i32,
    }

    impl KafkaPartitioner<String> for ConstantPartitioner {
        fn open(&self, _: i32, _: i32) {
            self.opened.store(true, Ordering::SeqCst);
        }
        fn partition(&self, _: &String, _: Option<&[u8]>, _: &[u8], _: &str, _: &[i32]) -> i32 {
            self.partition
        }
    }

    /// `testSerializeRecordWithPartitioner`.
    #[test]
    fn test_serialize_record_with_partitioner() {
        let opened = Arc::new(AtomicBool::new(false));
        let schema = builder()
            .set_topic(DEFAULT_TOPIC)
            .set_value_serialization_schema(string_schema())
            .set_partitioner(Arc::new(ConstantPartitioner {
                opened: opened.clone(),
                partition: 5,
            }))
            .build();
        schema.open(&TestSinkContext).unwrap();
        let record = serialize(&schema, "a", None);
        assert_eq!(record.partition, Some(5));
        assert!(opened.load(Ordering::SeqCst));
    }

    /// `testSerializeRecordWithHeaderProvider`.
    #[test]
    fn test_serialize_record_with_header_provider() {
        let schema = builder()
            .set_topic(DEFAULT_TOPIC)
            .set_value_serialization_schema(string_schema())
            .set_header_provider(Arc::new(|_: &String| {
                vec![Header {
                    key: "a".to_owned(),
                    value: Some(b"a".to_vec()),
                }]
            }))
            .build();
        let record = serialize(&schema, "a", None);
        assert_eq!(
            record.headers,
            vec![Header {
                key: "a".to_owned(),
                value: Some(b"a".to_vec())
            }]
        );
    }

    /// `testSerializeRecordWithKey`.
    #[test]
    fn test_serialize_record_with_key() {
        let schema = builder()
            .set_topic(DEFAULT_TOPIC)
            .set_value_serialization_schema(string_schema())
            .set_key_serialization_schema(string_schema())
            .build();
        let record = serialize(&schema, "a", None);
        assert_eq!(record.key, Some(b"a".to_vec()));
        assert_eq!(record.key, record.value);
    }

    /// `testSerializeRecordWithTimestamp`: a negative timestamp is no timestamp.
    #[test]
    fn test_serialize_record_with_timestamp() {
        let schema = builder()
            .set_topic(DEFAULT_TOPIC)
            .set_value_serialization_schema(string_schema())
            .build();
        assert_eq!(serialize(&schema, "a", None).timestamp, None);
        assert_eq!(serialize(&schema, "a", Some(-1)).timestamp, None);
        assert_eq!(serialize(&schema, "a", Some(0)).timestamp, Some(0));
        assert_eq!(serialize(&schema, "a", Some(10)).timestamp, Some(10));
    }

    #[test]
    fn the_partitioner_sees_the_key_the_value_the_topic_and_the_partitions() {
        struct Capture(std::sync::Mutex<Vec<String>>);
        impl KafkaPartitioner<String> for Arc<Capture> {
            fn partition(
                &self,
                record: &String,
                key: Option<&[u8]>,
                value: &[u8],
                topic: &str,
                partitions: &[i32],
            ) -> i32 {
                self.0
                    .lock()
                    .unwrap()
                    .push(format!("{record}|{key:?}|{value:?}|{topic}|{partitions:?}"));
                0
            }
        }
        let capture = Arc::new(Capture(Default::default()));
        let schema = builder()
            .set_topic("t")
            .set_value_serialization_schema(string_schema())
            .set_key_serialization_schema(string_schema())
            .set_partitioner(Arc::new(capture.clone()))
            .build();
        serialize(&schema, "a", None);
        assert_eq!(
            capture.0.lock().unwrap().clone(),
            vec!["a|Some([97])|[97]|t|[0, 1, 2, 3, 4, 5, 6, 7]"]
        );
    }

    #[test]
    fn the_schema_exposes_a_constant_topic_as_its_dataset() {
        let schema = builder()
            .set_topic("t")
            .set_value_serialization_schema(string_schema())
            .build();
        assert!(schema.is_kafka_dataset_facet_provider());
        assert_eq!(schema.get_topic_names(), Some(vec!["t".to_owned()]));
        let schema = builder()
            .set_topic_selector(Arc::new(|_: &String| "x".to_owned()))
            .set_value_serialization_schema(string_schema())
            .build();
        assert!(schema.is_kafka_dataset_facet_provider());
        assert_eq!(schema.get_topic_names(), None);
    }
}
