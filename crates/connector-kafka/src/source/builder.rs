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
// Modified for Koral from source/KafkaSourceBuilder.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use super::kafka_source::{KafkaSource, RackIdSupplier};
use super::options::{
    CLIENT_ID_PREFIX, COMMIT_OFFSETS_ON_CHECKPOINT, PARTITION_DISCOVERY_INTERVAL_MS,
};
use crate::enumerator::initializer::{self, NoStoppingOffsetsInitializer, OffsetsInitializer};
use crate::enumerator::subscriber::{self, KafkaSubscriber};
use crate::reader::{DeserializationSchema, KafkaRecordDeserializationSchema, value_only};
use crate::types::{Properties, TopicPartition};
use koral_connector_api::source::Boundedness;
use std::collections::HashSet;
use std::sync::Arc;

const REQUIRED_CONFIGS: [&str; 1] = ["bootstrap.servers"];
const BYTE_ARRAY_DESERIALIZER: &str = "org.apache.kafka.common.serialization.ByteArrayDeserializer";
const DESERIALIZER: &str = "org.apache.kafka.common.serialization.Deserializer";

/// The deserializers `kafka-clients` ships that read something other than `byte[]`.
const OTHER_KAFKA_DESERIALIZERS: [&str; 10] = [
    "org.apache.kafka.common.serialization.StringDeserializer",
    "org.apache.kafka.common.serialization.IntegerDeserializer",
    "org.apache.kafka.common.serialization.LongDeserializer",
    "org.apache.kafka.common.serialization.DoubleDeserializer",
    "org.apache.kafka.common.serialization.FloatDeserializer",
    "org.apache.kafka.common.serialization.ShortDeserializer",
    "org.apache.kafka.common.serialization.UUIDDeserializer",
    "org.apache.kafka.common.serialization.ByteBufferDeserializer",
    "org.apache.kafka.common.serialization.BytesDeserializer",
    "org.apache.kafka.common.serialization.VoidDeserializer",
];

/// Flink `KafkaSourceBuilder`.
///
/// Flink throws from the builder: `IllegalStateException` for a conflicting subscriber, an
/// offset commit without a group id or an initializer that needs one, `NullPointerException`
/// for a missing required value, and `IllegalArgumentException` for an invalid deserializer. The
/// caller of `build` is user code, nothing ported catches them, and each is a panic with
/// Flink's message.
pub struct KafkaSourceBuilder<OUT> {
    // The subscriber specifies the partitions to subscribe to.
    subscriber: Option<Arc<dyn KafkaSubscriber>>,
    // Users can specify the starting / stopping offset initializer.
    starting_offsets_initializer: Arc<dyn OffsetsInitializer>,
    stopping_offsets_initializer: Arc<dyn OffsetsInitializer>,
    // Boundedness
    boundedness: Boundedness,
    deserialization_schema: Option<Arc<dyn KafkaRecordDeserializationSchema<OUT>>>,
    // The configurations.
    props: Properties,
    // Client rackId supplier
    rack_id_supplier: Option<RackIdSupplier>,
    runtime_handle: Option<tokio::runtime::Handle>,
}

impl<OUT: Send + 'static> KafkaSourceBuilder<OUT> {
    pub(super) fn new() -> Self {
        Self {
            subscriber: None,
            starting_offsets_initializer: Arc::from(initializer::earliest()),
            stopping_offsets_initializer: Arc::new(NoStoppingOffsetsInitializer),
            boundedness: Boundedness::ContinuousUnbounded,
            deserialization_schema: None,
            props: Properties::new(),
            rack_id_supplier: None,
            runtime_handle: None,
        }
    }

    /// `setBootstrapServers`.
    pub fn set_bootstrap_servers(self, bootstrap_servers: &str) -> Self {
        self.set_property("bootstrap.servers", bootstrap_servers)
    }

    /// `setGroupId`.
    pub fn set_group_id(self, group_id: &str) -> Self {
        self.set_property("group.id", group_id)
    }

    /// `setTopics(List)`.
    pub fn set_topics(mut self, topics: Vec<String>) -> Self {
        self.ensure_subscriber_is_null("topics");
        self.subscriber = Some(Arc::from(subscriber::get_topic_list_subscriber(topics)));
        self
    }

    /// `setPartitions`.
    pub fn set_partitions(mut self, partitions: HashSet<TopicPartition>) -> Self {
        self.ensure_subscriber_is_null("partitions");
        self.subscriber = Some(Arc::from(subscriber::get_partition_set_subscriber(
            partitions,
        )));
        self
    }

    /// `setKafkaSubscriber`.
    pub fn set_kafka_subscriber(mut self, kafka_subscriber: Arc<dyn KafkaSubscriber>) -> Self {
        self.ensure_subscriber_is_null("custom");
        self.subscriber = Some(kafka_subscriber);
        self
    }

    /// `setStartingOffsets`.
    pub fn set_starting_offsets(
        mut self,
        starting_offsets_initializer: Box<dyn OffsetsInitializer>,
    ) -> Self {
        self.starting_offsets_initializer = Arc::from(starting_offsets_initializer);
        self
    }

    /// `setUnbounded`.
    pub fn set_unbounded(
        mut self,
        stopping_offsets_initializer: Box<dyn OffsetsInitializer>,
    ) -> Self {
        self.boundedness = Boundedness::ContinuousUnbounded;
        self.stopping_offsets_initializer = Arc::from(stopping_offsets_initializer);
        self
    }

    /// `setBounded`.
    pub fn set_bounded(
        mut self,
        stopping_offsets_initializer: Box<dyn OffsetsInitializer>,
    ) -> Self {
        self.boundedness = Boundedness::Bounded;
        self.stopping_offsets_initializer = Arc::from(stopping_offsets_initializer);
        self
    }

    /// `setDeserializer`.
    pub fn set_deserializer(
        mut self,
        record_deserializer: Arc<dyn KafkaRecordDeserializationSchema<OUT>>,
    ) -> Self {
        self.deserialization_schema = Some(record_deserializer);
        self
    }

    /// `setValueOnlyDeserializer`.
    pub fn set_value_only_deserializer(
        mut self,
        deserialization_schema: Arc<dyn DeserializationSchema<OUT>>,
    ) -> Self {
        self.deserialization_schema = Some(value_only(deserialization_schema));
        self
    }

    /// `setClientIdPrefix`.
    pub fn set_client_id_prefix(self, prefix: &str) -> Self {
        self.set_property(CLIENT_ID_PREFIX.key(), prefix)
    }

    /// `setRackIdSupplier`.
    pub fn set_rack_id_supplier(mut self, rack_id_callback: RackIdSupplier) -> Self {
        self.rack_id_supplier = Some(rack_id_callback);
        self
    }

    /// `setProperty`.
    pub fn set_property(mut self, key: &str, value: &str) -> Self {
        self.props.set_property(key, value);
        self
    }

    /// `setProperties`.
    pub fn set_properties(mut self, props: &Properties) -> Self {
        self.props.put_all(props);
        self
    }

    /// Supplies the Tokio runtime for the source's readers.
    pub fn set_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// `build`.
    pub fn build(mut self) -> KafkaSource<OUT> {
        self.sanity_check();
        self.parse_and_set_required_properties();
        KafkaSource {
            subscriber: self.subscriber.expect("checked by the sanity check"),
            starting_offsets_initializer: self.starting_offsets_initializer,
            stopping_offsets_initializer: self.stopping_offsets_initializer,
            boundedness: self.boundedness,
            deserialization_schema: self
                .deserialization_schema
                .expect("checked by the sanity check"),
            props: self.props,
            rack_id_supplier: self.rack_id_supplier,
            runtime_handle: self.runtime_handle,
        }
    }

    // ------------- private helpers  --------------

    fn ensure_subscriber_is_null(&self, attempting_subscribe_mode: &str) {
        if let Some(subscriber) = &self.subscriber {
            panic!(
                "Cannot use {attempting_subscribe_mode} for consumption because a {} is already set for consumption.",
                subscriber.simple_name()
            );
        }
    }

    fn parse_and_set_required_properties(&mut self) {
        self.maybe_override("key.deserializer", BYTE_ARRAY_DESERIALIZER, false);
        self.maybe_override("value.deserializer", BYTE_ARRAY_DESERIALIZER, false);
        if !self.props.contains_key("group.id") {
            // Offset commit on checkpoint is disabled because group.id is not specified
            self.maybe_override(COMMIT_OFFSETS_ON_CHECKPOINT.key(), "false", false);
        }
        self.maybe_override("enable.auto.commit", "false", false);
        let reset = self
            .starting_offsets_initializer
            .get_auto_offset_reset_strategy()
            .name()
            .to_lowercase();
        self.maybe_override("auto.offset.reset", &reset, true);
        // If the source is bounded, do not run periodic partition discovery.
        if self.boundedness == Boundedness::Bounded {
            self.maybe_override(PARTITION_DISCOVERY_INTERVAL_MS.key(), "-1", true);
        }
        // If the client id prefix is not set, reuse the consumer group id as the client id
        // prefix, or generate a random string if consumer group id is not specified.
        let default_prefix = match self.props.get_property("group.id") {
            Some(group_id) => group_id.to_owned(),
            None => format!("KafkaSource-{}", random_long()),
        };
        self.maybe_override(CLIENT_ID_PREFIX.key(), &default_prefix, false);
    }

    fn maybe_override(&mut self, key: &str, value: &str, override_value: bool) -> bool {
        if self.props.get_property(key).is_some() {
            if override_value {
                // Flink warns that the property "is provided but will be overridden".
                self.props.set_property(key, value);
                return true;
            }
        } else {
            self.props.set_property(key, value);
        }
        false
    }

    fn sanity_check(&self) {
        // Check required configs.
        for required_config in REQUIRED_CONFIGS {
            assert!(
                self.props.get_property(required_config).is_some(),
                "Property {required_config} is required but not provided"
            );
        }
        // Check required settings.
        assert!(
            self.subscriber.is_some(),
            "No subscribe mode is specified, should be one of topics, topic pattern and partition set."
        );
        assert!(
            self.deserialization_schema.is_some(),
            "Deserialization schema is required but not provided."
        );
        // Check consumer group ID
        assert!(
            self.props.contains_key("group.id") || !self.offset_commit_enabled_manually(),
            "Property group.id is required when offset commit is enabled"
        );
        // Check offsets initializers
        if let Err(message) = self.starting_offsets_initializer.validate(&self.props) {
            panic!("{message}");
        }
        if let Err(message) = self.stopping_offsets_initializer.validate(&self.props) {
            panic!("{message}");
        }
        for key in ["key.deserializer", "value.deserializer"] {
            if let Some(deserializer) = self.props.get_property(key) {
                check_deserializer(deserializer);
            }
        }
    }

    fn offset_commit_enabled_manually(&self) -> bool {
        let is_true = |key: &str| {
            self.props
                .get_property(key)
                .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        };
        is_true("enable.auto.commit") || is_true(COMMIT_OFFSETS_ON_CHECKPOINT.key())
    }
}

/// `checkDeserializer`.
///
/// Flink loads the class by name and inspects its generic interfaces. Rust cannot load a class,
/// so the names it can judge are those of the `kafka-clients` deserializers and the JDK classes
/// that are not deserializers; any other name is a class that cannot be found.
fn check_deserializer(deserializer: &str) {
    if deserializer == BYTE_ARRAY_DESERIALIZER {
        return;
    }
    if OTHER_KAFKA_DESERIALIZERS.contains(&deserializer) {
        panic!("Deserializer class {deserializer} does not deserialize byte[]");
    }
    if deserializer.starts_with("java.lang.") || deserializer.starts_with("java.util.") {
        panic!("Deserializer class {deserializer} is not a subclass of {DESERIALIZER}");
    }
    panic!("Deserializer class {deserializer} not found");
}

/// `new Random().nextLong()`.
fn random_long() -> i64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    RandomState::new().build_hasher().finish() as i64
}
