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
// Modified for Koral from source/KafkaSource.java, KafkaSourceBuilder.java, KafkaSourceOptions.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The source, its builder and its options.

mod builder;
mod kafka_source;
mod options;

pub use builder::KafkaSourceBuilder;
pub use kafka_source::{KafkaSource, RackIdSupplier};

pub use options::{
    CLIENT_ID_PREFIX, COMMIT_OFFSETS_ON_CHECKPOINT, NumberFormatError,
    PARTITION_DISCOVERY_INTERVAL_MS, REGISTER_KAFKA_CONSUMER_METRICS, copy_properties,
    get_boolean_option_from_configuration, get_long_option, set_client_id_prefix,
};

/// `KafkaSourceOptions`.
pub struct KafkaSourceOptions;

impl KafkaSourceOptions {
    /// `getOption(props, PARTITION_DISCOVERY_INTERVAL_MS, Long::parseLong)`.
    pub fn get_partition_discovery_interval_ms(
        props: &crate::types::Properties,
    ) -> Result<i64, NumberFormatError> {
        get_long_option(props, &PARTITION_DISCOVERY_INTERVAL_MS)
    }
}
