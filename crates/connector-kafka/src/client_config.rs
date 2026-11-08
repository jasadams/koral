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
// Modified for Koral from the consumer and admin client configuration the Flink connector hands to kafka-clients (KafkaPropertiesUtil, KafkaSourceBuilder, KafkaPartitionSplitReader)
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! Translation of the source's Java-style properties into a `librdkafka` configuration.

use crate::types::Properties;
use rdkafka::ClientConfig;

/// The properties only Flink or `kafka-clients` read. `librdkafka` rejects unknown keys, so they
/// never reach it.
const NOT_FOR_LIBRDKAFKA: &[&str] = &[
    "key.deserializer",
    "value.deserializer",
    "client.id.prefix",
    "partition.discovery.interval.ms",
    "register.consumer.metrics",
    "commit.offsets.on.checkpoint",
    "max.poll.records",
];

pub(crate) fn to_client_config(properties: &Properties) -> ClientConfig {
    let mut config = ClientConfig::new();
    for key in properties.string_property_names() {
        if NOT_FOR_LIBRDKAFKA.contains(&key) {
            continue;
        }
        let value = properties.get_property(key).unwrap_or_default();
        // `kafka-clients` spells "do not reset" `none`; `librdkafka` spells it `error`.
        if key == "auto.offset.reset" && value == "none" {
            config.set(key, "error");
        } else {
            config.set(key, value);
        }
    }
    config
}

/// The configuration of the consumers the source creates.
///
/// `kafka-clients`' consumer reads uncommitted records unless `isolation.level` says otherwise,
/// where `librdkafka` defaults to committed reads; the source keeps the client's default. The
/// cooperative assignment strategy lets the reader add and remove assigned partitions
/// incrementally, as `KafkaConsumer.assign` keeps the positions of the partitions it already
/// has.
pub(crate) fn to_consumer_config(
    properties: &Properties,
    client_id: &str,
    client_rack: Option<&str>,
) -> ClientConfig {
    let mut config = to_client_config(properties);
    if !properties.contains_key("isolation.level") {
        config.set("isolation.level", "read_uncommitted");
    }
    config.set("partition.assignment.strategy", "cooperative-sticky");
    config.set("client.id", client_id);
    if !properties.contains_key("group.id") {
        // `KafkaConsumer.assign` works without a group; `librdkafka` assigns and fetches only
        // with a group id. This consumer never subscribes, so it never joins the group, and
        // it never commits, so the placeholder names nothing on the cluster.
        config.set("group.id", format!("koral-unnamed-{client_id}"));
    }
    if let Some(rack) = client_rack.filter(|rack| !rack.is_empty()) {
        config.set("client.rack", rack);
    }
    config
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `KafkaPartitionSplitReaderTest.testConsumerClientRackSupplier`.
    #[test]
    fn test_consumer_client_rack_supplier() {
        let config = to_consumer_config(&Properties::new(), "client", Some("use1-az1"));
        assert_eq!(config.get("client.rack"), Some("use1-az1"));
    }

    /// `KafkaPartitionSplitReaderTest.testSetConsumerClientRackIgnoresNullAndEmpty`.
    #[test]
    fn test_set_consumer_client_rack_ignores_null_and_empty() {
        for rack_id in [None, Some("")] {
            let config = to_consumer_config(&Properties::new(), "client", rack_id);
            assert_eq!(config.get("client.rack"), None);
        }
    }

    #[test]
    fn the_client_default_isolation_level_is_read_uncommitted() {
        let config = to_consumer_config(&Properties::new(), "client", None);
        assert_eq!(config.get("isolation.level"), Some("read_uncommitted"));
        let mut committed = Properties::new();
        committed.set_property("isolation.level", "read_committed");
        let config = to_consumer_config(&committed, "client", None);
        assert_eq!(config.get("isolation.level"), Some("read_committed"));
    }

    #[test]
    fn java_only_properties_do_not_reach_librdkafka_and_none_becomes_error() {
        let mut props = Properties::new();
        props.set_property("key.deserializer", "x");
        props.set_property("value.deserializer", "y");
        props.set_property("client.id.prefix", "p");
        props.set_property("partition.discovery.interval.ms", "1");
        props.set_property("register.consumer.metrics", "true");
        props.set_property("commit.offsets.on.checkpoint", "true");
        props.set_property("max.poll.records", "1");
        props.set_property("auto.offset.reset", "none");
        props.set_property("group.id", "g");
        let config = to_client_config(&props);
        assert_eq!(config.get("auto.offset.reset"), Some("error"));
        assert_eq!(config.get("group.id"), Some("g"));
        for key in NOT_FOR_LIBRDKAFKA {
            assert_eq!(config.get(key), None, "{key}");
        }
    }
}
