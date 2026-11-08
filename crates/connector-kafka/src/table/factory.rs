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
// Modified for Koral from streaming/connectors/kafka/table/KafkaDynamicTableFactory.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `KafkaDynamicTableFactory`: creates the Kafka table source and sink from DDL options.

use super::bridge::{OffsetIdentity, RecordIdentityMapper, check_topic_hashes};
use super::options::*;
use super::sink::KafkaDynamicSink;
use super::source::KafkaDynamicSource;
use crate::sink::TransactionNamingStrategy;
use koral_connector_api::RowKind;
use koral_connector_api::config::ReadableConfig;
use koral_table_factory::connector::format::{
    DecodingFormat, EncodingFormat, Format, RowDeserializer, RowSerializer,
};
use koral_table_factory::connector::sink::{DynamicTableSink, DynamicTableSinkContext};
use koral_table_factory::connector::source::{DynamicTableSource, DynamicTableSourceContext};
use koral_table_factory::factories::{
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory, Factory,
};
use koral_table_factory::factory_util::{FORMAT, TableFactoryHelper, create_table_factory_helper};
use koral_table_factory::{OptionRef, ValidationException, erase};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use tokio::runtime::Handle;

type Decoding = Arc<dyn DecodingFormat<RowDeserializer>>;
type Encoding = Arc<dyn EncodingFormat<RowSerializer>>;

struct NoSourceContext;
impl DynamicTableSourceContext for NoSourceContext {}

struct NoSinkContext;
impl DynamicTableSinkContext for NoSinkContext {
    fn is_bounded(&self) -> bool {
        false
    }
}

/// Flink's `KafkaDynamicTableFactory`, registered under the identifier `kafka` as a source and
/// as a sink factory.
///
/// Formats are discovered through the registry as decoders of
/// [`RowDeserializer`] and encoders of [`RowSerializer`], so the factory names no concrete
/// format.
#[derive(Clone)]
pub struct KafkaDynamicTableFactory {
    identity: Arc<dyn RecordIdentityMapper>,
    runtime_handle: Option<Handle>,
}

impl Default for KafkaDynamicTableFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl KafkaDynamicTableFactory {
    /// A factory whose sources use [`OffsetIdentity`] and run on the runtime of the thread that
    /// drives them.
    pub fn new() -> Self {
        Self {
            identity: Arc::new(OffsetIdentity),
            runtime_handle: None,
        }
    }

    /// The Tokio runtime the sources' readers run on.
    pub fn with_runtime_handle(mut self, handle: Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// The mapping from the position of a record to its change identity.
    pub fn with_identity_mapper(mut self, identity: Arc<dyn RecordIdentityMapper>) -> Self {
        self.identity = identity;
        self
    }
}

fn key_decoding_format(
    helper: &mut TableFactoryHelper<'_>,
) -> Result<Option<Decoding>, ValidationException> {
    let format = helper.discover_optional_decoding_format::<RowDeserializer>(&KEY_FORMAT)?;
    if let Some(format) = &format {
        check_key_format(format.as_ref(), helper)?;
    }
    Ok(format)
}

fn key_encoding_format(
    helper: &mut TableFactoryHelper<'_>,
) -> Result<Option<Encoding>, ValidationException> {
    let format = helper.discover_optional_encoding_format::<RowSerializer>(&KEY_FORMAT)?;
    if let Some(format) = &format {
        check_key_format(format.as_ref(), helper)?;
    }
    Ok(format)
}

fn check_key_format(
    format: &dyn Format,
    helper: &TableFactoryHelper<'_>,
) -> Result<(), ValidationException> {
    if !format.changelog_mode().contains_only(RowKind::Insert) {
        return Err(ValidationException::new(format!(
            "A key format should only deal with INSERT-only records. But {} has a changelog mode of {}.",
            get(helper.options(), &KEY_FORMAT)?,
            format.changelog_mode()
        )));
    }
    Ok(())
}

fn value_decoding_format(
    helper: &mut TableFactoryHelper<'_>,
) -> Result<Decoding, ValidationException> {
    match helper.discover_optional_decoding_format::<RowDeserializer>(&FORMAT)? {
        Some(format) => Ok(format),
        None => helper.discover_decoding_format::<RowDeserializer>(&VALUE_FORMAT),
    }
}

fn value_encoding_format(
    helper: &mut TableFactoryHelper<'_>,
) -> Result<Encoding, ValidationException> {
    match helper.discover_optional_encoding_format::<RowSerializer>(&FORMAT)? {
        Some(format) => Ok(format),
        None => helper.discover_encoding_format::<RowSerializer>(&VALUE_FORMAT),
    }
}

/// `validatePKConstraints`.
fn validate_pk_constraints(
    context: &dyn DynamicTableFactoryContext,
    format: &dyn Format,
) -> Result<(), ValidationException> {
    if !context.primary_key_indexes().is_empty()
        && format.changelog_mode().contains_only(RowKind::Insert)
    {
        let options = koral_connector_api::config::Configuration::from_map(
            context.catalog_table().options().clone(),
        );
        let format_name = get_optional(&options, &FORMAT)?
            .or(get_optional(&options, &VALUE_FORMAT)?)
            .unwrap_or_default();
        return Err(ValidationException::new(format!(
            "The Kafka table '{}' with '{format_name}' format doesn't support defining PRIMARY KEY constraint on the table, because it can't guarantee the semantic of primary key.",
            context.object_identifier().as_summary_string()
        )));
    }
    Ok(())
}

fn validate_parallelism(
    options: &dyn ReadableConfig,
    option: &koral_connector_api::config::ConfigOption<i32>,
) -> Result<(), ValidationException> {
    match get_optional(options, option)? {
        None | Some(1) => Ok(()),
        Some(parallelism) => Err(ValidationException::new(format!(
            "Option '{}' is {parallelism}, but the engine runs one subtask.",
            option.key()
        ))),
    }
}

/// Runs a builder that panics on an invalid configuration, as Flink's throw, and returns the
/// panic message as a `ValidationException`.
fn catch<T>(build: impl FnOnce() -> Result<T, String>) -> Result<T, ValidationException> {
    match catch_unwind(AssertUnwindSafe(build)) {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(message)) => Err(ValidationException::new(message)),
        Err(payload) => {
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "The Kafka table could not be created.".to_owned());
            Err(ValidationException::new(message))
        }
    }
}

impl Factory for KafkaDynamicTableFactory {
    fn factory_identifier(&self) -> &str {
        IDENTIFIER
    }

    fn required_options(&self) -> Vec<OptionRef> {
        vec![erase(PROPS_BOOTSTRAP_SERVERS.clone())]
    }

    fn optional_options(&self) -> Vec<OptionRef> {
        vec![
            erase(FORMAT.clone()),
            erase(KEY_FORMAT.clone()),
            erase(KEY_FIELDS.clone()),
            erase(KEY_FIELDS_PREFIX.clone()),
            erase(VALUE_FORMAT.clone()),
            erase(VALUE_FIELDS_INCLUDE.clone()),
            erase(TOPIC.clone()),
            erase(TOPIC_PATTERN.clone()),
            erase(PROPS_GROUP_ID.clone()),
            erase(SCAN_STARTUP_MODE.clone()),
            erase(SCAN_STARTUP_SPECIFIC_OFFSETS.clone()),
            erase(SCAN_TOPIC_PARTITION_DISCOVERY.clone()),
            erase(SCAN_STARTUP_TIMESTAMP_MILLIS.clone()),
            erase(SINK_PARTITIONER.clone()),
            erase(SINK_PARALLELISM.clone()),
            erase(DELIVERY_GUARANTEE.clone()),
            erase(TRANSACTIONAL_ID_PREFIX.clone()),
            erase(SCAN_BOUNDED_MODE.clone()),
            erase(SCAN_BOUNDED_SPECIFIC_OFFSETS.clone()),
            erase(SCAN_BOUNDED_TIMESTAMP_MILLIS.clone()),
            erase(SCAN_PARALLELISM.clone()),
            erase(TRANSACTION_NAMING_STRATEGY.clone()),
        ]
    }
}

impl DynamicTableFactory for KafkaDynamicTableFactory {
    fn forward_options(&self) -> Vec<OptionRef> {
        vec![
            erase(PROPS_BOOTSTRAP_SERVERS.clone()),
            erase(PROPS_GROUP_ID.clone()),
            erase(TOPIC.clone()),
            erase(TOPIC_PATTERN.clone()),
            erase(SCAN_STARTUP_MODE.clone()),
            erase(SCAN_STARTUP_SPECIFIC_OFFSETS.clone()),
            erase(SCAN_TOPIC_PARTITION_DISCOVERY.clone()),
            erase(SCAN_STARTUP_TIMESTAMP_MILLIS.clone()),
            erase(SCAN_PARALLELISM.clone()),
            erase(SINK_PARTITIONER.clone()),
            erase(SINK_PARALLELISM.clone()),
            erase(TRANSACTIONAL_ID_PREFIX.clone()),
            erase(TRANSACTION_NAMING_STRATEGY.clone()),
        ]
    }
}

impl DynamicTableSourceFactory for KafkaDynamicTableFactory {
    fn create_dynamic_table_source(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
        let mut helper = create_table_factory_helper(self, context);
        let key_decoding = key_decoding_format(&mut helper)?;
        let value_decoding = value_decoding_format(&mut helper)?;
        helper.validate_except(&[PROPERTIES_PREFIX])?;
        let table_options = helper.options().clone();

        validate_table_source_options(&table_options)?;
        validate_pk_constraints(context, value_decoding.as_ref())?;
        validate_parallelism(&table_options, &SCAN_PARALLELISM)?;

        let startup = get_startup_options(&table_options)?;
        let bounded = get_bounded_options(&table_options)?;
        let mut properties = get_kafka_properties(context.catalog_table().options());
        // Add topic-partition discovery.
        let discovery = get(&table_options, &SCAN_TOPIC_PARTITION_DISCOVERY)?;
        properties.set_property(
            "partition.discovery.interval.ms",
            discovery.as_millis().to_string(),
        );

        let physical = context.physical_row_data_type();
        let key_projection = create_key_format_projection(&table_options, &physical)?;
        let value_projection = create_value_format_projection(&table_options, &physical)?;
        let key_prefix = get_optional(&table_options, &KEY_FIELDS_PREFIX)?;
        let topics = get_topics(&table_options)?.unwrap_or_default();
        check_topic_hashes(&topics).map_err(ValidationException::new)?;

        let source = KafkaDynamicSource {
            physical_data_type: physical,
            key_decoding_format: key_decoding,
            value_decoding_format: value_decoding,
            key_projection,
            value_projection,
            key_prefix,
            topics,
            properties,
            startup,
            bounded,
            table_identifier: context.object_identifier().as_summary_string(),
            identity: Arc::clone(&self.identity),
            runtime_handle: self.runtime_handle.clone(),
        };
        // Flink fails when the runtime provider is built; the factory builds one source now, so
        // an invalid combination (a column type no conversion exists for, a committed-offset
        // start without a group id) is a ValidationException of the table.
        catch(|| source.build_source(&NoSourceContext).map(|_| ()))?;
        Ok(Box::new(source))
    }
}

impl DynamicTableSinkFactory for KafkaDynamicTableFactory {
    fn create_dynamic_table_sink(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
        let mut helper = create_table_factory_helper(self, context);
        let key_encoding = key_encoding_format(&mut helper)?;
        let value_encoding = value_encoding_format(&mut helper)?;
        helper.validate_except(&[PROPERTIES_PREFIX])?;
        let table_options = helper.options().clone();

        let delivery_guarantee = get(&table_options, &DELIVERY_GUARANTEE)?.guarantee();
        validate_table_sink_options(&table_options)?;
        validate_delivery_guarantee(&table_options)?;
        validate_pk_constraints(context, value_encoding.as_ref())?;
        validate_parallelism(&table_options, &SINK_PARALLELISM)?;

        let physical = context.physical_row_data_type();
        let key_projection = create_key_format_projection(&table_options, &physical)?;
        let value_projection = create_value_format_projection(&table_options, &physical)?;
        let key_prefix = get_optional(&table_options, &KEY_FIELDS_PREFIX)?;

        let topics = get_topics(&table_options)?.unwrap_or_default();
        let [topic] = <[String; 1]>::try_from(topics).map_err(|_| {
            ValidationException::new(
                "The Kafka sink writes one topic: option 'topic' must name exactly one topic.",
            )
        })?;
        let fixed_partitioner = match get_optional(&table_options, &SINK_PARTITIONER)?
            .unwrap_or_else(|| "default".to_owned())
            .as_str()
        {
            "fixed" => true,
            // As in Flink, 'round-robin' installs no connector partitioner: it is the default.
            "default" | "round-robin" => false,
            other => {
                return Err(ValidationException::new(format!(
                    "Sink partitioner '{other}' is not supported; use 'default', 'fixed' or 'round-robin'."
                )));
            }
        };
        let transaction_naming_strategy = match get(&table_options, &TRANSACTION_NAMING_STRATEGY)? {
            TransactionNamingStrategyOption::Incrementing => {
                TransactionNamingStrategy::Incrementing
            }
            // The naming strategy is inert for a writer without transactions.
            TransactionNamingStrategyOption::Pooling
                if delivery_guarantee != crate::sink::DeliveryGuarantee::ExactlyOnce =>
            {
                TransactionNamingStrategy::Pooling
            }
            TransactionNamingStrategyOption::Pooling => {
                return Err(ValidationException::new(
                    "The POOLING transaction naming strategy needs to list the open transactions of the target topics, which this Kafka client cannot; use INCREMENTING (POOLING is accepted only without exactly-once).",
                ));
            }
        };

        let sink = KafkaDynamicSink {
            physical_data_type: physical,
            key_encoding_format: key_encoding,
            value_encoding_format: value_encoding,
            key_projection,
            value_projection,
            key_prefix,
            topic,
            properties: get_kafka_properties(context.catalog_table().options()),
            fixed_partitioner,
            delivery_guarantee,
            transactional_id_prefix: get_optional(&table_options, &TRANSACTIONAL_ID_PREFIX)?,
            transaction_naming_strategy,
            upsert_mode: false,
        };
        catch(|| sink.build_sink(&NoSinkContext).map(|_| ()))?;
        Ok(Box::new(sink))
    }
}
