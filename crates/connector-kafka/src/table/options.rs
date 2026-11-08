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
// Modified for Koral from streaming/connectors/kafka/table/{KafkaConnectorOptions,
// KafkaConnectorOptionsUtil}.java at flink-connector-kafka v5.0.0
// (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The options of the Kafka table connector and the helpers that read them.
//!
//! Not ported: `topic-pattern` (the workspace has no regular-expression engine; the option is
//! declared so a table that sets it is refused with a message instead of an unknown key),
//! `sink.buffer-flush.*` and `sink.semantic` (the upsert and deprecated paths), custom
//! partitioner classes and the schema registry subject completion.

use crate::sink::DeliveryGuarantee;
use crate::types::TopicPartition;
use koral_connector_api::config::{
    ConfigEnum, ConfigOption, ConfigOptions, ReadableConfig, ReadableConfigOptions,
};
use koral_table_factory::ValidationException;
use koral_table_factory::factory_util::FORMAT_SUFFIX;
use koral_types::BoundSchema;
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

pub const IDENTIFIER: &str = "kafka";
pub const PROPERTIES_PREFIX: &str = "properties.";

macro_rules! config_enum {
    ($(#[$doc:meta])* $name:ident, $class:literal, { $($variant:ident => $text:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum $name { $($variant),+ }

        impl ConfigEnum for $name {
            const VARIANTS: &'static [Self] = &[$(Self::$variant),+];

            fn name(&self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }

            fn type_name() -> &'static str {
                $class
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(ConfigEnum::name(self))
            }
        }
    };
}

config_enum!(
    /// `KafkaConnectorOptions.ScanStartupMode`: its values are the enum's `toString`.
    ScanStartupMode,
    "class org.apache.flink.streaming.connectors.kafka.table.KafkaConnectorOptions$ScanStartupMode",
    {
        EarliestOffset => "earliest-offset",
        LatestOffset => "latest-offset",
        GroupOffsets => "group-offsets",
        Timestamp => "timestamp",
        SpecificOffsets => "specific-offsets",
    }
);

config_enum!(
    /// `KafkaConnectorOptions.ScanBoundedMode`.
    ScanBoundedMode,
    "class org.apache.flink.streaming.connectors.kafka.table.KafkaConnectorOptions$ScanBoundedMode",
    {
        Unbounded => "unbounded",
        LatestOffset => "latest-offset",
        GroupOffsets => "group-offsets",
        Timestamp => "timestamp",
        SpecificOffsets => "specific-offsets",
    }
);

config_enum!(
    /// `KafkaConnectorOptions.ValueFieldsStrategy`: it names its constants, `ALL` and
    /// `EXCEPT_KEY`, and prints them.
    ValueFieldsStrategy,
    "class org.apache.flink.streaming.connectors.kafka.table.KafkaConnectorOptions$ValueFieldsStrategy",
    {
        All => "ALL",
        ExceptKey => "EXCEPT_KEY",
    }
);

config_enum!(
    /// `DeliveryGuarantee` of `flink-connector-base`: its `toString` values.
    DeliveryGuaranteeOption,
    "class org.apache.flink.connector.base.DeliveryGuarantee",
    {
        ExactlyOnce => "exactly-once",
        AtLeastOnce => "at-least-once",
        None => "none",
    }
);

config_enum!(
    /// `TransactionNamingStrategy`: `DEFAULT` is a static alias in Flink, not a constant, so it is not a value.
    TransactionNamingStrategyOption,
    "class org.apache.flink.connector.kafka.sink.TransactionNamingStrategy",
    {
        Incrementing => "INCREMENTING",
        Pooling => "POOLING",
    }
);

impl DeliveryGuaranteeOption {
    pub fn guarantee(self) -> DeliveryGuarantee {
        match self {
            Self::ExactlyOnce => DeliveryGuarantee::ExactlyOnce,
            Self::AtLeastOnce => DeliveryGuarantee::AtLeastOnce,
            Self::None => DeliveryGuarantee::None,
        }
    }
}

pub static KEY_FORMAT: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key(format!("key{FORMAT_SUFFIX}"))
        .string_type()
        .no_default_value()
});

pub static VALUE_FORMAT: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key(format!("value{FORMAT_SUFFIX}"))
        .string_type()
        .no_default_value()
});

pub static KEY_FIELDS: LazyLock<ConfigOption<Vec<String>>> = LazyLock::new(|| {
    ConfigOptions::key("key.fields")
        .string_type()
        .as_list()
        .default_values(Vec::<String>::new())
});

pub static VALUE_FIELDS_INCLUDE: LazyLock<ConfigOption<ValueFieldsStrategy>> =
    LazyLock::new(|| {
        ConfigOptions::key("value.fields-include")
            .enum_type::<ValueFieldsStrategy>()
            .default_value(ValueFieldsStrategy::All)
    });

pub static KEY_FIELDS_PREFIX: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("key.fields-prefix")
        .string_type()
        .no_default_value()
});

/// `FactoryUtil.SOURCE_PARALLELISM` (`scan.parallelism`). The engine runs one subtask, so any
/// other value is refused.
pub static SCAN_PARALLELISM: LazyLock<ConfigOption<i32>> = LazyLock::new(|| {
    ConfigOptions::key("scan.parallelism")
        .int_type()
        .no_default_value()
});

/// `FactoryUtil.SINK_PARALLELISM` (`sink.parallelism`).
pub static SINK_PARALLELISM: LazyLock<ConfigOption<i32>> = LazyLock::new(|| {
    ConfigOptions::key("sink.parallelism")
        .int_type()
        .no_default_value()
});

pub static TOPIC: LazyLock<ConfigOption<Vec<String>>> = LazyLock::new(|| {
    ConfigOptions::key("topic")
        .string_type()
        .as_list()
        .no_default_value()
});

pub static TOPIC_PATTERN: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("topic-pattern")
        .string_type()
        .no_default_value()
});

pub static PROPS_BOOTSTRAP_SERVERS: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("properties.bootstrap.servers")
        .string_type()
        .no_default_value()
});

pub static PROPS_GROUP_ID: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("properties.group.id")
        .string_type()
        .no_default_value()
});

pub static SCAN_STARTUP_MODE: LazyLock<ConfigOption<ScanStartupMode>> = LazyLock::new(|| {
    ConfigOptions::key("scan.startup.mode")
        .enum_type::<ScanStartupMode>()
        .default_value(ScanStartupMode::GroupOffsets)
});

pub static SCAN_BOUNDED_MODE: LazyLock<ConfigOption<ScanBoundedMode>> = LazyLock::new(|| {
    ConfigOptions::key("scan.bounded.mode")
        .enum_type::<ScanBoundedMode>()
        .default_value(ScanBoundedMode::Unbounded)
});

pub static SCAN_STARTUP_SPECIFIC_OFFSETS: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("scan.startup.specific-offsets")
        .string_type()
        .no_default_value()
});

pub static SCAN_BOUNDED_SPECIFIC_OFFSETS: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("scan.bounded.specific-offsets")
        .string_type()
        .no_default_value()
});

pub static SCAN_STARTUP_TIMESTAMP_MILLIS: LazyLock<ConfigOption<i64>> = LazyLock::new(|| {
    ConfigOptions::key("scan.startup.timestamp-millis")
        .long_type()
        .no_default_value()
});

pub static SCAN_BOUNDED_TIMESTAMP_MILLIS: LazyLock<ConfigOption<i64>> = LazyLock::new(|| {
    ConfigOptions::key("scan.bounded.timestamp-millis")
        .long_type()
        .no_default_value()
});

pub static SCAN_TOPIC_PARTITION_DISCOVERY: LazyLock<ConfigOption<Duration>> = LazyLock::new(|| {
    ConfigOptions::key("scan.topic-partition-discovery.interval")
        .duration_type()
        .default_value(Duration::from_secs(5 * 60))
});

pub static SINK_PARTITIONER: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("sink.partitioner")
        .string_type()
        .default_value("default".to_owned())
});

pub static DELIVERY_GUARANTEE: LazyLock<ConfigOption<DeliveryGuaranteeOption>> =
    LazyLock::new(|| {
        ConfigOptions::key("sink.delivery-guarantee")
            .enum_type::<DeliveryGuaranteeOption>()
            .default_value(DeliveryGuaranteeOption::AtLeastOnce)
    });

pub static TRANSACTIONAL_ID_PREFIX: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("sink.transactional-id-prefix")
        .string_type()
        .no_default_value()
});

pub static TRANSACTION_NAMING_STRATEGY: LazyLock<ConfigOption<TransactionNamingStrategyOption>> =
    LazyLock::new(|| {
        ConfigOptions::key("sink.transaction-naming-strategy")
            .enum_type::<TransactionNamingStrategyOption>()
            .default_value(TransactionNamingStrategyOption::Incrementing)
    });

fn config_error(error: koral_connector_api::config::ConfigError) -> ValidationException {
    ValidationException::new(error.to_string())
}

/// `config.getOptional(option)`.
pub fn get_optional<T: Clone>(
    config: &dyn ReadableConfig,
    option: &ConfigOption<T>,
) -> Result<Option<T>, ValidationException> {
    config.get_optional(option).map_err(config_error)
}

/// `config.get(option)`: the configured value or the default.
pub fn get<T: Clone>(
    config: &dyn ReadableConfig,
    option: &ConfigOption<T>,
) -> Result<T, ValidationException> {
    config
        .get(option)
        .map_err(config_error)?
        .ok_or_else(|| ValidationException::new(format!("Option '{}' is not set.", option.key())))
}

// ----------------------------------------------------------------------------------------

/// `StartupMode` of the table source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartupMode {
    Earliest,
    Latest,
    GroupOffsets,
    SpecificOffsets,
    Timestamp,
}

/// `KafkaConnectorOptionsUtil.StartupOptions`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartupOptions {
    pub startup_mode: StartupMode,
    pub specific_offsets: BTreeMap<TopicPartition, i64>,
    pub startup_timestamp_millis: i64,
}

/// `BoundedMode`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BoundedMode {
    Unbounded,
    Latest,
    GroupOffsets,
    SpecificOffsets,
    Timestamp,
}

/// `KafkaConnectorOptionsUtil.BoundedOptions`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundedOptions {
    pub bounded_mode: BoundedMode,
    pub specific_offsets: BTreeMap<TopicPartition, i64>,
    pub bounded_timestamp_millis: i64,
}

/// `validateTableSourceOptions`.
pub fn validate_table_source_options(
    options: &dyn ReadableConfig,
) -> Result<(), ValidationException> {
    validate_topic(options)?;
    validate_scan_startup_mode(options)?;
    validate_scan_bounded_mode(options)
}

/// `validateTableSinkOptions`.
pub fn validate_table_sink_options(
    options: &dyn ReadableConfig,
) -> Result<(), ValidationException> {
    validate_topic(options)?;
    validate_sink_partitioner(options)
}

/// `validateTopic`, with the refusal of `topic-pattern` first: a pattern needs a regular
/// expression engine, which the workspace does not have.
pub fn validate_topic(options: &dyn ReadableConfig) -> Result<(), ValidationException> {
    let topic = get_optional(options, &TOPIC)?;
    let pattern = get_optional(options, &TOPIC_PATTERN)?;
    if topic.is_some() && pattern.is_some() {
        return Err(ValidationException::new(
            "Option 'topic' and 'topic-pattern' shouldn't be set together.",
        ));
    }
    if topic.is_none() && pattern.is_none() {
        return Err(ValidationException::new(
            "Either 'topic' or 'topic-pattern' must be set.",
        ));
    }
    if pattern.is_some() {
        return Err(ValidationException::new(
            "Option 'topic-pattern' is not supported by this Kafka connector; use 'topic'.",
        ));
    }
    Ok(())
}

fn is_single_topic(options: &dyn ReadableConfig) -> Result<bool, ValidationException> {
    Ok(get_optional(options, &TOPIC)?.is_some_and(|t| t.len() == 1))
}

fn validate_scan_startup_mode(options: &dyn ReadableConfig) -> Result<(), ValidationException> {
    let Some(mode) = get_optional(options, &SCAN_STARTUP_MODE)? else {
        return Ok(());
    };
    match mode {
        ScanStartupMode::Timestamp => {
            if get_optional(options, &SCAN_STARTUP_TIMESTAMP_MILLIS)?.is_none() {
                return Err(ValidationException::new(format!(
                    "'{}' is required in '{}' startup mode but missing.",
                    SCAN_STARTUP_TIMESTAMP_MILLIS.key(),
                    ScanStartupMode::Timestamp
                )));
            }
        }
        ScanStartupMode::SpecificOffsets => {
            let Some(offsets) = get_optional(options, &SCAN_STARTUP_SPECIFIC_OFFSETS)? else {
                return Err(ValidationException::new(format!(
                    "'{}' is required in '{}' startup mode but missing.",
                    SCAN_STARTUP_SPECIFIC_OFFSETS.key(),
                    ScanStartupMode::SpecificOffsets
                )));
            };
            if !is_single_topic(options)? {
                return Err(ValidationException::new(
                    "Currently Kafka source only supports specific offset for single topic.",
                ));
            }
            parse_specific_offsets(&offsets, SCAN_STARTUP_SPECIFIC_OFFSETS.key())?;
        }
        _ => {}
    }
    Ok(())
}

fn validate_scan_bounded_mode(options: &dyn ReadableConfig) -> Result<(), ValidationException> {
    let Some(mode) = get_optional(options, &SCAN_BOUNDED_MODE)? else {
        return Ok(());
    };
    match mode {
        ScanBoundedMode::Timestamp => {
            if get_optional(options, &SCAN_BOUNDED_TIMESTAMP_MILLIS)?.is_none() {
                return Err(ValidationException::new(format!(
                    "'{}' is required in '{}' bounded mode but missing.",
                    SCAN_BOUNDED_TIMESTAMP_MILLIS.key(),
                    ScanBoundedMode::Timestamp
                )));
            }
        }
        ScanBoundedMode::SpecificOffsets => {
            let Some(offsets) = get_optional(options, &SCAN_BOUNDED_SPECIFIC_OFFSETS)? else {
                return Err(ValidationException::new(format!(
                    "'{}' is required in '{}' bounded mode but missing.",
                    SCAN_BOUNDED_SPECIFIC_OFFSETS.key(),
                    ScanBoundedMode::SpecificOffsets
                )));
            };
            if !is_single_topic(options)? {
                return Err(ValidationException::new(
                    "Currently Kafka source only supports specific offset for single topic.",
                ));
            }
            parse_specific_offsets(&offsets, SCAN_BOUNDED_SPECIFIC_OFFSETS.key())?;
        }
        _ => {}
    }
    Ok(())
}

fn validate_sink_partitioner(options: &dyn ReadableConfig) -> Result<(), ValidationException> {
    let Some(partitioner) = get_optional(options, &SINK_PARTITIONER)? else {
        return Ok(());
    };
    if partitioner == "round-robin" && get_optional(options, &KEY_FIELDS)?.is_some() {
        return Err(ValidationException::new(
            "Currently 'round-robin' partitioner only works when option 'key.fields' is not specified.",
        ));
    }
    if partitioner.is_empty() {
        return Err(ValidationException::new(format!(
            "Option '{}' should be a non-empty string.",
            SINK_PARTITIONER.key()
        )));
    }
    Ok(())
}

/// `validateDeliveryGuarantee`.
pub fn validate_delivery_guarantee(
    options: &dyn ReadableConfig,
) -> Result<(), ValidationException> {
    if get(options, &DELIVERY_GUARANTEE)? == DeliveryGuaranteeOption::ExactlyOnce
        && get_optional(options, &TRANSACTIONAL_ID_PREFIX)?.is_none()
    {
        return Err(ValidationException::new(format!(
            "{} must be specified when using DeliveryGuarantee.EXACTLY_ONCE.",
            TRANSACTIONAL_ID_PREFIX.key()
        )));
    }
    Ok(())
}

/// `getTopics`.
pub fn get_topics(
    options: &dyn ReadableConfig,
) -> Result<Option<Vec<String>>, ValidationException> {
    get_optional(options, &TOPIC)
}

/// `getStartupOptions`.
pub fn get_startup_options(
    options: &dyn ReadableConfig,
) -> Result<StartupOptions, ValidationException> {
    let mode = get_optional(options, &SCAN_STARTUP_MODE)?.unwrap_or(ScanStartupMode::GroupOffsets);
    let startup_mode = match mode {
        ScanStartupMode::EarliestOffset => StartupMode::Earliest,
        ScanStartupMode::LatestOffset => StartupMode::Latest,
        ScanStartupMode::GroupOffsets => StartupMode::GroupOffsets,
        ScanStartupMode::SpecificOffsets => StartupMode::SpecificOffsets,
        ScanStartupMode::Timestamp => StartupMode::Timestamp,
    };
    let mut specific_offsets = BTreeMap::new();
    if startup_mode == StartupMode::SpecificOffsets {
        let topic = first_topic(options)?;
        let text = get(options, &SCAN_STARTUP_SPECIFIC_OFFSETS)?;
        for (partition, offset) in
            parse_specific_offsets(&text, SCAN_STARTUP_SPECIFIC_OFFSETS.key())?
        {
            specific_offsets.insert(TopicPartition::new(topic.clone(), partition), offset);
        }
    }
    let startup_timestamp_millis = if startup_mode == StartupMode::Timestamp {
        get(options, &SCAN_STARTUP_TIMESTAMP_MILLIS)?
    } else {
        0
    };
    Ok(StartupOptions {
        startup_mode,
        specific_offsets,
        startup_timestamp_millis,
    })
}

/// `getBoundedOptions`.
pub fn get_bounded_options(
    options: &dyn ReadableConfig,
) -> Result<BoundedOptions, ValidationException> {
    let mode = get(options, &SCAN_BOUNDED_MODE)?;
    let bounded_mode = match mode {
        ScanBoundedMode::Unbounded => BoundedMode::Unbounded,
        ScanBoundedMode::LatestOffset => BoundedMode::Latest,
        ScanBoundedMode::GroupOffsets => BoundedMode::GroupOffsets,
        ScanBoundedMode::SpecificOffsets => BoundedMode::SpecificOffsets,
        ScanBoundedMode::Timestamp => BoundedMode::Timestamp,
    };
    let mut specific_offsets = BTreeMap::new();
    if bounded_mode == BoundedMode::SpecificOffsets {
        let topic = first_topic(options)?;
        let text = get(options, &SCAN_BOUNDED_SPECIFIC_OFFSETS)?;
        for (partition, offset) in
            parse_specific_offsets(&text, SCAN_BOUNDED_SPECIFIC_OFFSETS.key())?
        {
            specific_offsets.insert(TopicPartition::new(topic.clone(), partition), offset);
        }
    }
    let bounded_timestamp_millis = if bounded_mode == BoundedMode::Timestamp {
        get(options, &SCAN_BOUNDED_TIMESTAMP_MILLIS)?
    } else {
        0
    };
    Ok(BoundedOptions {
        bounded_mode,
        specific_offsets,
        bounded_timestamp_millis,
    })
}

fn first_topic(options: &dyn ReadableConfig) -> Result<String, ValidationException> {
    get(options, &TOPIC)?
        .into_iter()
        .next()
        .ok_or_else(|| ValidationException::new("Either 'topic' or 'topic-pattern' must be set."))
}

/// `parseSpecificOffsets`: `partition:0,offset:42;partition:1,offset:300`. Java's
/// `String.split` drops trailing empty strings, which is kept.
pub fn parse_specific_offsets(
    specific_offsets: &str,
    option_key: &str,
) -> Result<BTreeMap<i32, i64>, ValidationException> {
    let message = || {
        ValidationException::new(format!(
            "Invalid properties '{option_key}' should follow the format 'partition:0,offset:42;partition:1,offset:300', but is '{specific_offsets}'."
        ))
    };
    let mut pairs: Vec<&str> = specific_offsets.split(';').collect();
    while pairs.last() == Some(&"") && !pairs.is_empty() {
        pairs.pop();
    }
    if pairs.is_empty() {
        return Err(message());
    }
    let mut map = BTreeMap::new();
    for pair in pairs {
        if pair.is_empty() || !pair.contains(',') {
            return Err(message());
        }
        let mut kv: Vec<&str> = pair.split(',').collect();
        while kv.last() == Some(&"") && !kv.is_empty() {
            kv.pop();
        }
        if kv.len() != 2 || !kv[0].starts_with("partition:") || !kv[1].starts_with("offset:") {
            return Err(message());
        }
        let partition_value = &kv[0][kv[0].find(':').map_or(0, |i| i + 1)..];
        let offset_value = &kv[1][kv[1].find(':').map_or(0, |i| i + 1)..];
        let partition = java_parse_int(partition_value).ok_or_else(message)?;
        let offset = java_parse_long(offset_value).ok_or_else(message)?;
        map.insert(partition, offset);
    }
    Ok(map)
}

/// `Long.parseLong(String)` (radix 10): an optional sign and one or more digits, where a digit is
/// what `Character.digit(char, 10)` accepts for a UTF-16 unit (so Unicode decimal digits count),
/// within the range of a `long`.
fn java_parse_long(text: &str) -> Option<i64> {
    let units: Vec<u16> = text.encode_utf16().collect();
    let (negative, digits) = match units.first()? {
        0x2d => (true, &units[1..]),
        0x2b => (false, &units[1..]),
        _ => (false, &units[..]),
    };
    if digits.is_empty() {
        return None;
    }
    let mut value: i128 = 0;
    for unit in digits {
        let digit = koral_table_factory::big_decimal::character_digit(*unit)?;
        value = value * 10 + i128::from(digit);
        if value > i128::from(i64::MAX) + 1 {
            return None;
        }
    }
    i64::try_from(if negative { -value } else { value }).ok()
}

/// `Integer.valueOf(String)`.
fn java_parse_int(text: &str) -> Option<i32> {
    java_parse_long(text).and_then(|v| i32::try_from(v).ok())
}

/// `getKafkaProperties`: the options under `properties.`, with the prefix removed.
pub fn get_kafka_properties(table_options: &BTreeMap<String, String>) -> crate::types::Properties {
    let mut properties = crate::types::Properties::new();
    for (key, value) in table_options {
        if let Some(sub_key) = key.strip_prefix(PROPERTIES_PREFIX) {
            properties.set_property(sub_key, value.clone());
        }
    }
    properties
}

/// `createKeyFormatProjection`: the positions of the key fields in the physical row.
pub fn create_key_format_projection(
    options: &dyn ReadableConfig,
    physical: &BoundSchema,
) -> Result<Vec<usize>, ValidationException> {
    let key_format = get_optional(options, &KEY_FORMAT)?;
    let key_fields = get_optional(options, &KEY_FIELDS)?;
    let physical_fields: Vec<String> = physical
        .arrow()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    match (&key_format, &key_fields) {
        (None, Some(_)) => {
            return Err(ValidationException::new(format!(
                "The option '{}' can only be declared if a key format is defined using '{}'.",
                KEY_FIELDS.key(),
                KEY_FORMAT.key()
            )));
        }
        (Some(_), None) => {
            return Err(ValidationException::new(format!(
                "A key format '{}' requires the declaration of one or more of key fields using '{}'.",
                KEY_FORMAT.key(),
                KEY_FIELDS.key()
            )));
        }
        (Some(_), Some(fields)) if fields.is_empty() => {
            return Err(ValidationException::new(format!(
                "A key format '{}' requires the declaration of one or more of key fields using '{}'.",
                KEY_FORMAT.key(),
                KEY_FIELDS.key()
            )));
        }
        _ => {}
    }
    let (Some(_), Some(key_fields)) = (key_format, key_fields) else {
        return Ok(Vec::new());
    };
    let key_prefix = get_optional(options, &KEY_FIELDS_PREFIX)?.unwrap_or_default();
    let mut projection = Vec::with_capacity(key_fields.len());
    for key_field in &key_fields {
        let Some(position) = physical_fields.iter().position(|f| f == key_field) else {
            return Err(ValidationException::new(format!(
                "Could not find the field '{key_field}' in the table schema for usage in the key format. A key field must be a regular, physical column. The following columns can be selected in the '{}' option:\n[{}]",
                KEY_FIELDS.key(),
                physical_fields.join(", ")
            )));
        };
        if !key_field.starts_with(&key_prefix) {
            return Err(ValidationException::new(format!(
                "All fields in '{}' must be prefixed with '{key_prefix}' when option '{}' is set but field '{key_field}' is not prefixed.",
                KEY_FIELDS.key(),
                KEY_FIELDS_PREFIX.key()
            )));
        }
        projection.push(position);
    }
    Ok(projection)
}

/// `createValueFormatProjection`.
pub fn create_value_format_projection(
    options: &dyn ReadableConfig,
    physical: &BoundSchema,
) -> Result<Vec<usize>, ValidationException> {
    let count = physical.arrow().fields().len();
    let key_prefix = get_optional(options, &KEY_FIELDS_PREFIX)?.unwrap_or_default();
    match get(options, &VALUE_FIELDS_INCLUDE)? {
        ValueFieldsStrategy::All => {
            if !key_prefix.is_empty() {
                return Err(ValidationException::new(format!(
                    "A key prefix is not allowed when option '{}' is set to '{}'. Set it to '{}' instead to avoid field overlaps.",
                    VALUE_FIELDS_INCLUDE.key(),
                    ValueFieldsStrategy::All,
                    ValueFieldsStrategy::ExceptKey
                )));
            }
            Ok((0..count).collect())
        }
        ValueFieldsStrategy::ExceptKey => {
            let key = create_key_format_projection(options, physical)?;
            Ok((0..count).filter(|p| !key.contains(p)).collect())
        }
    }
}

/// `Projection.of(projection).project(type)` followed by `stripRowPrefix` when a prefix is
/// given: the sub-schema a format reads or writes, with the ids of the columns it keeps.
pub fn project_schema(
    physical: &BoundSchema,
    projection: &[usize],
    strip_prefix: Option<&str>,
) -> Result<Arc<BoundSchema>, ValidationException> {
    let mut fields = Vec::with_capacity(projection.len());
    let mut ids = Vec::with_capacity(projection.len());
    for position in projection {
        let field = physical.arrow().field(*position);
        let mut field = field.clone();
        if let Some(prefix) = strip_prefix {
            let Some(stripped) = field.name().strip_prefix(prefix).map(str::to_owned) else {
                return Err(ValidationException::new(format!(
                    "Field '{}' does not start with the prefix '{prefix}'.",
                    field.name()
                )));
            };
            field = field.with_name(stripped);
        }
        fields.push(Arc::new(field));
        ids.push(physical.fields()[*position]);
    }
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    BoundSchema::new(schema, ids)
        .map(Arc::new)
        .map_err(|e| ValidationException::new(format!("The projected schema is invalid: {e}.")))
}
