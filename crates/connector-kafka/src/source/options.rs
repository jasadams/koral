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
// Modified for Koral from source/KafkaSourceOptions.java and KafkaPropertiesUtil.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use crate::types::Properties;
use koral_connector_api::config::{ConfigOption, ConfigOptions};
use std::sync::LazyLock;

/// `KafkaSourceOptions.CLIENT_ID_PREFIX`.
pub static CLIENT_ID_PREFIX: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("client.id.prefix")
        .string_type()
        .no_default_value()
});

/// `KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS`: a non-positive value disables the
/// partition discovery. The default, five minutes, is the default of Kafka's
/// `metadata.max.age.ms`.
pub static PARTITION_DISCOVERY_INTERVAL_MS: LazyLock<ConfigOption<i64>> = LazyLock::new(|| {
    ConfigOptions::key("partition.discovery.interval.ms")
        .long_type()
        .default_value(5 * 60 * 1000)
});

/// `KafkaSourceOptions.REGISTER_KAFKA_CONSUMER_METRICS`.
pub static REGISTER_KAFKA_CONSUMER_METRICS: LazyLock<ConfigOption<bool>> = LazyLock::new(|| {
    ConfigOptions::key("register.consumer.metrics")
        .boolean_type()
        .default_value(true)
});

/// `KafkaSourceOptions.COMMIT_OFFSETS_ON_CHECKPOINT`: whether to commit the consuming offset
/// on checkpoint.
pub static COMMIT_OFFSETS_ON_CHECKPOINT: LazyLock<ConfigOption<bool>> = LazyLock::new(|| {
    ConfigOptions::key("commit.offsets.on.checkpoint")
        .boolean_type()
        .default_value(true)
});

/// `KafkaSourceOptions.getOption(props, option, Long::parseLong)`.
///
/// `Long.parseLong` accepts an optional sign followed by decimal digits; a failure throws
/// `NumberFormatException`, reached from constructors that return `Result`.
pub fn get_long_option(
    props: &Properties,
    config_option: &ConfigOption<i64>,
) -> Result<i64, NumberFormatError> {
    match props.get_property(config_option.key()) {
        None => Ok(*config_option
            .default_value()
            .expect("the option has a default")),
        Some(value) => value.parse::<i64>().map_err(|_| NumberFormatError {
            input: value.to_owned(),
        }),
    }
}

/// `NumberFormatException`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NumberFormatError {
    input: String,
}

impl std::fmt::Display for NumberFormatError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "For input string: \"{}\"", self.input)
    }
}

impl std::error::Error for NumberFormatError {}

/// `KafkaPropertiesUtil.copyProperties`.
pub fn copy_properties(from: &Properties, to: &mut Properties) {
    to.put_all(from);
}

/// `KafkaPropertiesUtil.setClientIdPrefix`.
pub fn set_client_id_prefix(properties: &mut Properties, kafka_cluster_id: &str) {
    let user_client_id_prefix = properties
        .get_property(CLIENT_ID_PREFIX.key())
        .map_or_else(|| "null".to_owned(), str::to_owned);
    properties.set_property(
        CLIENT_ID_PREFIX.key(),
        format!("{user_client_id_prefix}-{kafka_cluster_id}"),
    );
}

/// `config.get(KafkaSourceOptions.COMMIT_OFFSETS_ON_CHECKPOINT)` on the configuration the source
/// builds from its properties.
pub fn get_boolean_option_from_configuration(
    config: &koral_connector_api::config::Configuration,
    config_option: &ConfigOption<bool>,
) -> Result<bool, koral_connector_api::config::ConfigError> {
    Ok(config.get(config_option)?.unwrap_or_else(|| {
        *config_option
            .default_value()
            .expect("the option has a default")
    }))
}
