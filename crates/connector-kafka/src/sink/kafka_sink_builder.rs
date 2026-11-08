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
// Modified for Koral from sink/KafkaSinkBuilder.java and KafkaSinkBuilderTest.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `KafkaSinkBuilder`.

use super::delivery_guarantee::DeliveryGuarantee;
use super::kafka_sink::KafkaSink;
use super::record_serialization_schema::KafkaRecordSerializationSchema;
use super::transaction_naming_strategy::TransactionNamingStrategy;
use crate::types::Properties;
use std::sync::Arc;

const DEFAULT_KAFKA_TRANSACTION_TIMEOUT_MS: i32 = 60 * 60 * 1000;
const MAXIMUM_PREFIX_BYTES: usize = 64_000;
const BYTE_ARRAY_SERIALIZER: &str = "org.apache.kafka.common.serialization.ByteArraySerializer";

/// Builder to construct a [`KafkaSink`].
///
/// The minimum setup is the bootstrap servers and a record serializer. A different
/// [`DeliveryGuarantee`] can be set; with `ExactlyOnce` the transactional id prefix must be set.
///
/// The checks of Flink's `checkNotNull` and `checkState` are panics here: nothing in the port
/// catches them.
pub struct KafkaSinkBuilder<IN> {
    delivery_guarantee: DeliveryGuarantee,
    transactional_id_prefix: Option<String>,
    kafka_producer_config: Properties,
    record_serializer: Option<Arc<dyn KafkaRecordSerializationSchema<IN>>>,
    transaction_naming_strategy: TransactionNamingStrategy,
}

impl<IN: 'static> Default for KafkaSinkBuilder<IN> {
    fn default() -> Self {
        Self::new()
    }
}

impl<IN: 'static> KafkaSinkBuilder<IN> {
    pub fn new() -> Self {
        let mut kafka_producer_config = Properties::new();
        kafka_producer_config.set_property("key.serializer", BYTE_ARRAY_SERIALIZER);
        kafka_producer_config.set_property("value.serializer", BYTE_ARRAY_SERIALIZER);
        kafka_producer_config.set_property(
            "transaction.timeout.ms",
            DEFAULT_KAFKA_TRANSACTION_TIMEOUT_MS.to_string(),
        );
        Self {
            delivery_guarantee: DeliveryGuarantee::None,
            transactional_id_prefix: None,
            kafka_producer_config,
            record_serializer: None,
            transaction_naming_strategy: TransactionNamingStrategy::DEFAULT,
        }
    }

    /// Sets the wanted [`DeliveryGuarantee`]. The default is [`DeliveryGuarantee::None`].
    pub fn set_delivery_guarantee(mut self, delivery_guarantee: DeliveryGuarantee) -> Self {
        self.delivery_guarantee = delivery_guarantee;
        self
    }

    /// Sets the configuration which is used to instantiate all used producers.
    pub fn set_kafka_producer_config(mut self, props: &Properties) -> Self {
        // Flink warns about overwriting the serializers; there is no log to warn in.
        self.kafka_producer_config.put_all(props);
        self
    }

    pub fn set_property(mut self, key: &str, value: &str) -> Self {
        self.kafka_producer_config.set_property(key, value);
        self
    }

    /// Sets the [`TransactionNamingStrategy`] that is used to name the transactions. By default
    /// [`TransactionNamingStrategy::DEFAULT`] is used. It is recommended to change the strategy
    /// only if specific issues occur.
    pub fn set_transaction_naming_strategy(
        mut self,
        transaction_naming_strategy: TransactionNamingStrategy,
    ) -> Self {
        self.transaction_naming_strategy = transaction_naming_strategy;
        self
    }

    /// Sets the [`KafkaRecordSerializationSchema`] that transforms incoming records to
    /// [`ProducerRecord`](super::ProducerRecord)s.
    pub fn set_record_serializer(
        mut self,
        record_serializer: Arc<dyn KafkaRecordSerializationSchema<IN>>,
    ) -> Self {
        self.record_serializer = Some(record_serializer);
        self
    }

    /// Sets the prefix for all created transactional ids if [`DeliveryGuarantee::ExactlyOnce`] is
    /// configured.
    ///
    /// It is mandatory to always set this value with `ExactlyOnce` to prevent corrupted
    /// transactions if multiple jobs using the `KafkaSink` run against the same Kafka cluster. The
    /// size of the prefix is capped at 64000 bytes in UTF-8.
    ///
    /// It is important to keep the prefix stable across application restarts. If the prefix
    /// changes it might happen that lingering transactions are not correctly aborted and newly
    /// written messages are not immediately consumable until the transactions time out.
    pub fn set_transactional_id_prefix(
        mut self,
        transactional_id_prefix: impl Into<String>,
    ) -> Self {
        let prefix = transactional_id_prefix.into();
        assert!(
            prefix.len() <= MAXIMUM_PREFIX_BYTES,
            "The configured prefix is too long and the resulting transactionalIdPrefix might exceed Kafka's transactionalIdPrefix size."
        );
        self.transactional_id_prefix = Some(prefix);
        self
    }

    /// Sets the Kafka bootstrap servers: a comma separated list of valid URIs to reach the Kafka
    /// brokers.
    pub fn set_bootstrap_servers(self, bootstrap_servers: &str) -> Self {
        self.set_property("bootstrap.servers", bootstrap_servers)
    }

    fn sanity_check(&self) {
        assert!(
            self.kafka_producer_config
                .get_property("bootstrap.servers")
                .is_some(),
            "bootstrapServers"
        );
        let record_serializer = self.record_serializer.as_ref().expect("recordSerializer");
        if self.delivery_guarantee == DeliveryGuarantee::ExactlyOnce {
            assert!(
                self.transactional_id_prefix.is_some(),
                "EXACTLY_ONCE delivery guarantee requires a transactionalIdPrefix to be set to provide unique transaction names across multiple KafkaSinks writing to the same Kafka cluster."
            );
            if self
                .transaction_naming_strategy
                .get_impl()
                .requires_known_topics()
            {
                assert!(
                    record_serializer.is_kafka_dataset_facet_provider(),
                    "For {} naming strategy, the recordSerializer needs to expose the target topics though implementing KafkaDatasetFacetProvider.",
                    self.transaction_naming_strategy.name()
                );
            }
        }
    }

    /// Constructs the [`KafkaSink`] with the configured properties.
    pub fn build(self) -> KafkaSink<IN> {
        self.sanity_check();
        KafkaSink::new(
            self.delivery_guarantee,
            self.kafka_producer_config,
            self.transactional_id_prefix,
            self.record_serializer.expect("recordSerializer"),
            self.transaction_naming_strategy,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::super::record_serialization_schema::SimpleStringSchema;
    use super::super::record_serialization_schema_builder::KafkaRecordSerializationSchemaBuilder;
    use super::*;

    const DEFAULT_KEYS: [&str; 4] = [
        "bootstrap.servers",
        "key.serializer",
        "value.serializer",
        "transaction.timeout.ms",
    ];

    fn serializer() -> Arc<dyn KafkaRecordSerializationSchema<String>> {
        KafkaRecordSerializationSchemaBuilder::new()
            .set_topic("topic")
            .set_value_serialization_schema(Arc::new(SimpleStringSchema))
            .build()
    }

    fn basic_builder() -> KafkaSinkBuilder<String> {
        KafkaSinkBuilder::new()
            .set_bootstrap_servers("testServer")
            .set_record_serializer(serializer())
    }

    fn no_server_builder() -> KafkaSinkBuilder<String> {
        KafkaSinkBuilder::new().set_record_serializer(serializer())
    }

    fn config(builder: KafkaSinkBuilder<String>) -> Properties {
        builder.build().get_kafka_producer_config().clone()
    }

    fn assert_default_keys(p: &Properties) {
        for key in DEFAULT_KEYS {
            assert!(p.contains_key(key), "{key}");
        }
    }

    /// `KafkaSinkBuilderTest.testPropertyHandling`.
    #[test]
    fn test_property_handling() {
        assert_default_keys(&config(basic_builder()));
        assert_default_keys(&config(basic_builder().set_property("k1", "v1")));

        let mut test_conf = Properties::new();
        test_conf.set_property("k1", "v1");
        test_conf.set_property("k2", "v2");
        let p = config(basic_builder().set_kafka_producer_config(&test_conf));
        assert_default_keys(&p);
        assert_eq!(p.get_property("k1"), Some("v1"));
        assert_eq!(p.get_property("k2"), Some("v2"));

        let p = config(
            basic_builder()
                .set_property("k1", "incorrect")
                .set_kafka_producer_config(&test_conf)
                .set_property("k2", "correct"),
        );
        assert_default_keys(&p);
        assert_eq!(p.get_property("k1"), Some("v1"));
        assert_eq!(p.get_property("k2"), Some("correct"));
    }

    /// `KafkaSinkBuilderTest.testBootstrapServerSetting`.
    #[test]
    fn test_bootstrap_server_setting() {
        let mut test_conf1 = Properties::new();
        test_conf1.set_property("bootstrap.servers", "testServer");
        assert_default_keys(&config(
            no_server_builder().set_kafka_producer_config(&test_conf1),
        ));
    }

    /// `KafkaSinkBuilderTest.testTransactionalIdSanityCheck`.
    #[test]
    #[should_panic(
        expected = "EXACTLY_ONCE delivery guarantee requires a transactionalIdPrefix to be set to provide unique transaction names across multiple KafkaSinks writing to the same Kafka cluster."
    )]
    fn test_transactional_id_sanity_check() {
        basic_builder()
            .set_delivery_guarantee(DeliveryGuarantee::ExactlyOnce)
            .build();
    }

    #[test]
    #[should_panic(expected = "bootstrapServers")]
    fn the_bootstrap_servers_are_required() {
        no_server_builder().build();
    }

    #[test]
    #[should_panic(expected = "recordSerializer")]
    fn the_record_serializer_is_required() {
        KafkaSinkBuilder::<String>::new()
            .set_bootstrap_servers("s")
            .build();
    }

    #[test]
    #[should_panic(expected = "The configured prefix is too long")]
    fn a_prefix_of_more_than_64000_bytes_is_too_long() {
        basic_builder().set_transactional_id_prefix("x".repeat(64_001));
    }

    #[test]
    fn a_prefix_of_64000_bytes_is_accepted() {
        let sink = basic_builder()
            .set_transactional_id_prefix("é".repeat(32_000))
            .build();
        assert_eq!(
            sink.get_transactional_id_prefix().map(str::len),
            Some(64_000)
        );
    }

    #[test]
    fn the_defaults_are_flinks() {
        let sink = basic_builder().build();
        assert_eq!(sink.get_delivery_guarantee(), DeliveryGuarantee::None);
        assert_eq!(
            sink.get_transaction_naming_strategy(),
            TransactionNamingStrategy::Incrementing
        );
        assert_eq!(
            sink.get_kafka_producer_config()
                .get_property("transaction.timeout.ms"),
            Some("3600000")
        );
        assert_eq!(
            sink.get_kafka_producer_config()
                .get_property("key.serializer"),
            Some("org.apache.kafka.common.serialization.ByteArraySerializer")
        );
    }

    #[test]
    #[should_panic(
        expected = "For POOLING naming strategy, the recordSerializer needs to expose the target topics"
    )]
    fn pooling_needs_a_serializer_that_exposes_its_topics() {
        struct Opaque;
        impl KafkaRecordSerializationSchema<String> for Opaque {
            fn serialize(
                &self,
                _: &String,
                _: &dyn super::super::record_serialization_schema::KafkaSinkContext,
                _: Option<i64>,
            ) -> Result<
                Option<super::super::record_serialization_schema::ProducerRecord>,
                koral_connector_api::SinkError,
            > {
                Ok(None)
            }
        }
        KafkaSinkBuilder::<String>::new()
            .set_bootstrap_servers("s")
            .set_record_serializer(Arc::new(Opaque))
            .set_delivery_guarantee(DeliveryGuarantee::ExactlyOnce)
            .set_transactional_id_prefix("p")
            .set_transaction_naming_strategy(TransactionNamingStrategy::Pooling)
            .build();
    }

    #[test]
    fn pooling_builds_with_a_serializer_that_exposes_its_topics() {
        basic_builder()
            .set_delivery_guarantee(DeliveryGuarantee::ExactlyOnce)
            .set_transactional_id_prefix("p")
            .set_transaction_naming_strategy(TransactionNamingStrategy::Pooling)
            .build();
    }
}
