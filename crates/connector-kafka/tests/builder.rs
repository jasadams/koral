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
// Ported from flink-connector-kafka src/test/.../source/KafkaSourceBuilderTest.java,
// split/KafkaPartitionSplitSerializerTest.java and reader/deserializer/
// KafkaRecordDeserializationSchemaTest.java at v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The builder's validation and defaults, the split serializer round trip and the
//! deserialization schema wrapper.
//!
//! `KafkaSourceBuilderTest`'s custom-deserializer cases load Java classes by name. Rust cannot,
//! so `testSettingCustomDeserializer` runs with the only class that reads `byte[]` and the
//! invalid-class cases run with the `kafka-clients` and JDK class names that can be judged;
//! `testSettingCustomKafkaSubscriber`'s topic-pattern case has no counterpart because
//! `setTopicPattern` is not ported.
//! `KafkaRecordDeserializationSchemaTest`'s JSON and `Deserializer`-class cases need the JSON
//! format and class loading and are not ported; the wrapper cases run with a plain schema.

use koral_connector_api::config::{ConfigOptions, Configuration};
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::source::Boundedness;
use koral_connector_kafka::admin::Admin;
use koral_connector_kafka::enumerator::initializer;
use koral_connector_kafka::enumerator::subscriber::KafkaSubscriber;
use koral_connector_kafka::reader::{
    Collector, DeserializationSchema, KafkaRecordDeserializationSchema, value_only,
};
use koral_connector_kafka::source::{
    COMMIT_OFFSETS_ON_CHECKPOINT, KafkaSource, KafkaSourceBuilder, PARTITION_DISCOVERY_INTERVAL_MS,
};
use koral_connector_kafka::split::{
    COMMITTED_OFFSET, KafkaPartitionSplit, KafkaPartitionSplitSerializer,
};
use koral_connector_kafka::types::{ConsumerRecord, TimestampType, TopicPartition};
use std::collections::{HashMap, HashSet};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

struct StringSchema;

impl DeserializationSchema<String> for StringSchema {
    fn deserialize(&self, message: Option<&[u8]>) -> io::Result<Option<String>> {
        Ok(message.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
    }
}

fn get_basic_builder() -> KafkaSourceBuilder<String> {
    KafkaSource::<String>::builder()
        .set_bootstrap_servers("testServer")
        .set_topics(vec!["topic".to_owned()])
        .set_deserializer(value_only(Arc::new(StringSchema)))
}

/// `assertThatThrownBy(...).hasMessageContaining(...)`.
fn panic_message(build: impl FnOnce()) -> String {
    let payload = catch_unwind(AssertUnwindSafe(build)).expect_err("the call panics");
    match payload.downcast::<String>() {
        Ok(text) => *text,
        Err(other) => (*other.downcast::<&str>().expect("a text payload")).to_owned(),
    }
}

fn boolean_property(config: &Configuration, key: &str) -> bool {
    config
        .get(&ConfigOptions::key(key).boolean_type().no_default_value())
        .unwrap()
        .unwrap()
}

fn string_property(config: &Configuration, key: &str) -> Option<String> {
    config
        .get(&ConfigOptions::key(key).string_type().no_default_value())
        .unwrap()
}

#[test]
fn test_build_source_with_group_id() {
    let kafka_source = get_basic_builder().set_group_id("groupId").build();
    let config = kafka_source.get_configuration();
    // Commit on checkpoint should be enabled by default
    assert!(config.get(&COMMIT_OFFSETS_ON_CHECKPOINT).unwrap().unwrap());
    // Auto commit should be disabled by default
    assert!(!boolean_property(&config, "enable.auto.commit"));
}

#[test]
fn test_build_source_without_group_id() {
    let kafka_source = get_basic_builder().build();
    let config = kafka_source.get_configuration();
    // Commit on checkpoint and auto commit should be disabled because group.id is not specified
    assert!(!config.get(&COMMIT_OFFSETS_ON_CHECKPOINT).unwrap().unwrap());
    assert!(!boolean_property(&config, "enable.auto.commit"));
}

#[test]
fn test_enable_commit_on_checkpoint_without_group_id() {
    let message = panic_message(|| {
        get_basic_builder()
            .set_property(COMMIT_OFFSETS_ON_CHECKPOINT.key(), "true")
            .build();
    });
    assert!(
        message.contains("Property group.id is required when offset commit is enabled"),
        "{message}"
    );
}

#[test]
fn test_enable_auto_commit_without_group_id() {
    let message = panic_message(|| {
        get_basic_builder()
            .set_property("enable.auto.commit", "true")
            .build();
    });
    assert!(
        message.contains("Property group.id is required when offset commit is enabled"),
        "{message}"
    );
}

#[test]
fn test_disable_offset_commit_without_group_id() {
    get_basic_builder()
        .set_property(COMMIT_OFFSETS_ON_CHECKPOINT.key(), "false")
        .build();
    get_basic_builder()
        .set_property("enable.auto.commit", "false")
        .build();
}

#[test]
fn test_using_committed_offsets_initializer_without_group_id() {
    // Using OffsetsInitializer#committedOffsets as starting offsets
    let expected =
        "Property group.id is required when using committed offset for offsets initializer";
    let message = panic_message(|| {
        get_basic_builder()
            .set_starting_offsets(initializer::committed_offsets())
            .build();
    });
    assert!(message.contains(expected), "{message}");
    // Using OffsetsInitializer#committedOffsets as stopping offsets
    let message = panic_message(|| {
        get_basic_builder()
            .set_bounded(initializer::committed_offsets())
            .build();
    });
    assert!(message.contains(expected), "{message}");
    // Using OffsetsInitializer#offsets to manually specify committed offset as starting offset
    let message = panic_message(|| {
        let mut offset_map = HashMap::new();
        offset_map.insert(TopicPartition::new("topic", 0), COMMITTED_OFFSET);
        get_basic_builder()
            .set_starting_offsets(initializer::offsets(offset_map))
            .build();
    });
    assert!(
        message.contains(
            "Property group.id is required because partition topic-0 is initialized with committed offset"
        ),
        "{message}"
    );
}

struct ExampleCustomSubscriber;

impl KafkaSubscriber for ExampleCustomSubscriber {
    fn get_subscribed_topic_partitions(
        &self,
        _admin_client: &dyn Admin,
    ) -> io::Result<HashSet<TopicPartition>> {
        Ok([TopicPartition::new("topic", 0)].into())
    }

    fn simple_name(&self) -> &'static str {
        "ExampleCustomSubscriber"
    }
}

#[test]
fn test_setting_custom_kafka_subscriber() {
    let example_custom_subscriber: Arc<dyn KafkaSubscriber> = Arc::new(ExampleCustomSubscriber);
    let custom_builder = || {
        KafkaSource::<String>::builder()
            .set_bootstrap_servers("testServer")
            .set_kafka_subscriber(Arc::clone(&example_custom_subscriber))
            .set_deserializer(value_only(Arc::new(StringSchema)))
    };
    let source = custom_builder().build();
    assert!(Arc::ptr_eq(
        source.get_kafka_subscriber(),
        &example_custom_subscriber
    ));

    let message = panic_message(|| {
        custom_builder().set_topics(vec!["topic".to_owned()]);
    });
    assert!(
        message.contains(
            "Cannot use topics for consumption because a ExampleCustomSubscriber is already set for consumption."
        ),
        "{message}"
    );
    let message = panic_message(|| {
        custom_builder().set_partitions([TopicPartition::new("topic", 0)].into());
    });
    assert!(
        message.contains(
            "Cannot use partitions for consumption because a ExampleCustomSubscriber is already set for consumption."
        ),
        "{message}"
    );
}

#[test]
fn test_setting_custom_deserializer() {
    for key in ["key.deserializer", "value.deserializer"] {
        let value = "org.apache.kafka.common.serialization.ByteArrayDeserializer";
        let kafka_source = get_basic_builder().set_property(key, value).build();
        assert_eq!(
            string_property(&kafka_source.get_configuration(), key).as_deref(),
            Some(value)
        );
    }
}

#[test]
fn test_default_deserializers_are_byte_array_deserializers() {
    let config = get_basic_builder().build().get_configuration();
    for key in ["key.deserializer", "value.deserializer"] {
        assert_eq!(
            string_property(&config, key).as_deref(),
            Some("org.apache.kafka.common.serialization.ByteArrayDeserializer")
        );
    }
}

#[test]
fn test_setting_invalid_custom_deserializers() {
    let cases = [
        (
            "value.deserializer",
            "java.lang.String",
            "Deserializer class java.lang.String is not a subclass of org.apache.kafka.common.serialization.Deserializer",
        ),
        (
            "value.deserializer",
            "NoneExistentClass",
            "Deserializer class NoneExistentClass not found",
        ),
        (
            "value.deserializer",
            "org.apache.kafka.common.serialization.StringDeserializer",
            "Deserializer class org.apache.kafka.common.serialization.StringDeserializer does not deserialize byte[]",
        ),
        (
            "key.deserializer",
            "org.apache.kafka.common.serialization.StringDeserializer",
            "Deserializer class org.apache.kafka.common.serialization.StringDeserializer does not deserialize byte[]",
        ),
    ];
    for (key, value, expected) in cases {
        let message = panic_message(|| {
            get_basic_builder().set_property(key, value).build();
        });
        assert!(message.contains(expected), "{message}");
    }
}

#[test]
fn test_default_partition_discovery() {
    let kafka_source = get_basic_builder().build();
    assert_eq!(
        kafka_source
            .get_configuration()
            .get(&PARTITION_DISCOVERY_INTERVAL_MS)
            .unwrap(),
        PARTITION_DISCOVERY_INTERVAL_MS.default_value().copied()
    );
}

#[test]
fn test_period_partition_discovery() {
    let kafka_source = get_basic_builder()
        .set_bounded(initializer::latest())
        .build();
    assert_eq!(
        kafka_source
            .get_configuration()
            .get(&PARTITION_DISCOVERY_INTERVAL_MS)
            .unwrap(),
        Some(-1)
    );
}

#[test]
fn test_required_settings_are_checked() {
    let message = panic_message(|| {
        KafkaSource::<String>::builder()
            .set_topics(vec!["t".to_owned()])
            .set_deserializer(value_only(Arc::new(StringSchema)))
            .build();
    });
    assert_eq!(
        message,
        "Property bootstrap.servers is required but not provided"
    );
    let message = panic_message(|| {
        KafkaSource::<String>::builder()
            .set_bootstrap_servers("s")
            .set_deserializer(value_only(Arc::new(StringSchema)))
            .build();
    });
    assert_eq!(
        message,
        "No subscribe mode is specified, should be one of topics, topic pattern and partition set."
    );
    let message = panic_message(|| {
        KafkaSource::<String>::builder()
            .set_bootstrap_servers("s")
            .set_topics(vec!["t".to_owned()])
            .build();
    });
    assert_eq!(
        message,
        "Deserialization schema is required but not provided."
    );
}

#[test]
fn test_builder_defaults_match_flink() {
    let source = get_basic_builder().build();
    assert_eq!(
        koral_connector_api::source::Source::boundedness(&source),
        Boundedness::ContinuousUnbounded
    );
    let config = source.get_configuration();
    // the starting offsets initializer is earliest, so the reset strategy is earliest
    assert_eq!(
        string_property(&config, "auto.offset.reset").as_deref(),
        Some("earliest")
    );
    let prefix = string_property(&config, "client.id.prefix").unwrap();
    assert!(prefix.starts_with("KafkaSource-"), "{prefix}");
    let with_group = get_basic_builder()
        .set_group_id("g")
        .build()
        .get_configuration();
    assert_eq!(
        string_property(&with_group, "client.id.prefix").as_deref(),
        Some("g")
    );
    // a user value survives where Flink does not override it, and is overridden where it does
    let user = get_basic_builder()
        .set_client_id_prefix("mine")
        .set_property("auto.offset.reset", "latest")
        .build()
        .get_configuration();
    assert_eq!(
        string_property(&user, "client.id.prefix").as_deref(),
        Some("mine")
    );
    assert_eq!(
        string_property(&user, "auto.offset.reset").as_deref(),
        Some("earliest")
    );
}

// ------------------------------------------------------------ KafkaPartitionSplitSerializerTest

#[test]
fn test_serializer() {
    let topic = "topic";
    let topic_partition = TopicPartition::new(topic, 1);
    let split_serializer = KafkaPartitionSplitSerializer;
    for stopping_offset in [COMMITTED_OFFSET, 0, 1] {
        let kafka_partition_split =
            KafkaPartitionSplit::with_stopping_offset(topic_partition.clone(), 0, stopping_offset)
                .unwrap();
        let serialize = split_serializer.serialize(&kafka_partition_split).unwrap();
        let deserialize_split = split_serializer
            .deserialize(split_serializer.version(), &serialize)
            .unwrap();
        assert_eq!(deserialize_split, kafka_partition_split);
    }
}

// ----------------------------------------------------- KafkaRecordDeserializationSchemaTest

struct SimpleCollector<T>(Vec<T>);

impl<T> Collector<T> for SimpleCollector<T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.0.push(record);
        Ok(())
    }
}

fn consumer_record(key: &[u8], value: &[u8]) -> ConsumerRecord {
    ConsumerRecord {
        topic: "topic#1".to_owned(),
        partition: 3,
        offset: 4,
        timestamp: -1,
        timestamp_type: TimestampType::NoTimestampType,
        key: Some(key.to_vec()),
        value: Some(value.to_vec()),
        headers: Vec::new(),
        leader_epoch: None,
    }
}

#[test]
fn test_kafka_value_deserialization_schema_wrapper() {
    let schema = value_only(Arc::new(StringSchema));
    schema.open().unwrap();
    let mut collector = SimpleCollector(Vec::new());
    schema
        .deserialize(
            &consumer_record(br#"{"index":4}"#, br#"{"word":"world"}"#),
            &mut collector,
        )
        .unwrap();
    // only the value reaches the wrapped schema
    assert_eq!(collector.0, vec![r#"{"word":"world"}"#.to_owned()]);
}

#[test]
fn test_value_only_wrapper_passes_a_missing_value_and_skips_a_null_result() {
    struct SkipEmpty;
    impl DeserializationSchema<String> for SkipEmpty {
        fn deserialize(&self, message: Option<&[u8]>) -> io::Result<Option<String>> {
            Ok(message
                .filter(|bytes| !bytes.is_empty())
                .map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
        }
    }
    let schema: Arc<dyn KafkaRecordDeserializationSchema<String>> = value_only(Arc::new(SkipEmpty));
    let mut collector = SimpleCollector(Vec::new());
    let mut tombstone = consumer_record(b"k", b"");
    tombstone.value = None;
    schema.deserialize(&tombstone, &mut collector).unwrap();
    schema
        .deserialize(&consumer_record(b"k", b""), &mut collector)
        .unwrap();
    schema
        .deserialize(&consumer_record(b"k", b"v"), &mut collector)
        .unwrap();
    assert_eq!(collector.0, vec!["v".to_owned()]);
}

#[test]
fn the_partition_discovery_interval_defaults_to_five_minutes() {
    assert_eq!(
        PARTITION_DISCOVERY_INTERVAL_MS.default_value(),
        Some(&300_000)
    );
    assert_eq!(
        PARTITION_DISCOVERY_INTERVAL_MS.key(),
        "partition.discovery.interval.ms"
    );
    assert_eq!(COMMIT_OFFSETS_ON_CHECKPOINT.default_value(), Some(&true));
    assert_eq!(
        COMMIT_OFFSETS_ON_CHECKPOINT.key(),
        "commit.offsets.on.checkpoint"
    );
    assert_eq!(
        koral_connector_kafka::source::CLIENT_ID_PREFIX.key(),
        "client.id.prefix"
    );
    assert_eq!(
        koral_connector_kafka::source::REGISTER_KAFKA_CONSUMER_METRICS.default_value(),
        Some(&true)
    );
}
