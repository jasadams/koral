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
// Modified for Koral from flink-table-common table/factories/FactoryUtil.java and
// table/watermark/WatermarkEmitStrategy.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `FactoryUtil`: discovery of factories in a [`FactoryRegistry`], option
//! validation, and the helper that creates a table source or sink from its options.
//!
//! Differences that follow from the port (the full list is in the crate README):
//! messages say "factory registry" where Flink says "classpath"; the interface named in
//! a message is the Koral trait path; the class names listed for ambiguous factories
//! are the registered Rust type names, which are meant for diagnostics only; Java's
//! unordered sets are iterated in declaration order.

use crate::catalog::ResolvedCatalogTable;
use crate::connector::format::{DecodingFormat, EncodingFormat};
use crate::connector::sink::DynamicTableSink;
use crate::connector::source::DynamicTableSource;
use crate::error::ValidationException;
use crate::factories::{
    DecodingFormatFactory, DynamicTableFactory, DynamicTableFactoryContext,
    DynamicTableSinkFactory, DynamicTableSourceFactory, EncodingFormatFactory, Factory,
};
use crate::identifier::ObjectIdentifier;
use crate::options::{OptionHandle, OptionRef, erase};
use crate::registry::{FactoryKind, FactoryRegistry};
use koral_connector_api::config::{
    ConfigEnum, ConfigOption, ConfigOptions, Configuration, ConfigurationUtils,
    DelegatingConfiguration, GlobalConfiguration, ReadableConfig, ReadableConfigOptions,
};
use std::collections::HashSet;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

/// Flink `FORMAT_SUFFIX`.
pub const FORMAT_SUFFIX: &str = ".format";

/// Flink `PLACEHOLDER_SYMBOL`.
pub const PLACEHOLDER_SYMBOL: &str = "#";

/// Flink `WatermarkEmitStrategy`; the configuration text is the alias.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatermarkEmitStrategy {
    OnEvent,
    OnPeriodic,
}

impl WatermarkEmitStrategy {
    /// Flink `getAlias`.
    pub const fn alias(self) -> &'static str {
        match self {
            Self::OnEvent => "on-event",
            Self::OnPeriodic => "on-periodic",
        }
    }

    pub const fn is_on_event(self) -> bool {
        matches!(self, Self::OnEvent)
    }

    pub const fn is_on_periodic(self) -> bool {
        matches!(self, Self::OnPeriodic)
    }
}

impl ConfigEnum for WatermarkEmitStrategy {
    const VARIANTS: &'static [Self] = &[Self::OnEvent, Self::OnPeriodic];

    fn name(&self) -> &'static str {
        self.alias()
    }

    fn type_name() -> &'static str {
        "class org.apache.flink.table.watermark.WatermarkEmitStrategy"
    }
}

impl std::fmt::Display for WatermarkEmitStrategy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.alias())
    }
}

/// Flink `PROPERTY_VERSION`.
pub static PROPERTY_VERSION: LazyLock<ConfigOption<i32>> = LazyLock::new(|| {
    ConfigOptions::key("property-version")
        .int_type()
        .default_value(1)
});

/// Flink `CONNECTOR`.
pub static CONNECTOR: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("connector")
        .string_type()
        .no_default_value()
});

/// Flink `FORMAT`.
pub static FORMAT: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("format")
        .string_type()
        .no_default_value()
});

/// Flink `WATERMARK_EMIT_STRATEGY`.
pub static WATERMARK_EMIT_STRATEGY: LazyLock<ConfigOption<WatermarkEmitStrategy>> =
    LazyLock::new(|| {
        ConfigOptions::key("scan.watermark.emit.strategy")
            .enum_type::<WatermarkEmitStrategy>()
            .default_value(WatermarkEmitStrategy::OnPeriodic)
    });

/// Flink `WATERMARK_ALIGNMENT_GROUP`.
pub static WATERMARK_ALIGNMENT_GROUP: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("scan.watermark.alignment.group")
        .string_type()
        .no_default_value()
});

/// Flink `WATERMARK_ALIGNMENT_MAX_DRIFT`.
pub static WATERMARK_ALIGNMENT_MAX_DRIFT: LazyLock<ConfigOption<Duration>> = LazyLock::new(|| {
    ConfigOptions::key("scan.watermark.alignment.max-drift")
        .duration_type()
        .no_default_value()
});

/// Flink `WATERMARK_ALIGNMENT_UPDATE_INTERVAL`.
pub static WATERMARK_ALIGNMENT_UPDATE_INTERVAL: LazyLock<ConfigOption<Duration>> =
    LazyLock::new(|| {
        ConfigOptions::key("scan.watermark.alignment.update-interval")
            .duration_type()
            .default_value(Duration::from_millis(1000))
    });

/// Flink `SOURCE_IDLE_TIMEOUT`.
pub static SOURCE_IDLE_TIMEOUT: LazyLock<ConfigOption<Duration>> = LazyLock::new(|| {
    ConfigOptions::key("scan.watermark.idle-timeout")
        .duration_type()
        .no_default_value()
});

/// Flink's `watermarkOptionSet`, in a fixed order (Java uses a `HashSet`).
fn watermark_options() -> Vec<OptionRef> {
    vec![
        erase(WATERMARK_EMIT_STRATEGY.clone()),
        erase(WATERMARK_ALIGNMENT_GROUP.clone()),
        erase(WATERMARK_ALIGNMENT_MAX_DRIFT.clone()),
        erase(WATERMARK_ALIGNMENT_UPDATE_INTERVAL.clone()),
        erase(SOURCE_IDLE_TIMEOUT.clone()),
    ]
}

/// Sorts like Java's `String.compareTo`: by UTF-16 code unit.
fn java_sorted(mut items: Vec<String>) -> Vec<String> {
    items.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
    items
}

fn java_sorted_distinct(items: Vec<String>) -> Vec<String> {
    let mut items = java_sorted(items);
    items.dedup();
    items
}

// ---------------------------------------------------------------------------
// Discovery
// ---------------------------------------------------------------------------

/// A factory interface that can be discovered in a registry.
pub trait FactoryInterface {
    /// The interface name printed in discovery messages.
    const NAME: &'static str;

    /// The registered factories of this interface: identifier, registered type name
    /// and the factory.
    fn candidates(registry: &FactoryRegistry) -> Vec<(String, &'static str, Arc<Self>)>;
}

macro_rules! table_interface {
    ($trait_name:ident, $getter:ident) => {
        impl FactoryInterface for dyn $trait_name {
            const NAME: &'static str =
                concat!("koral_table_factory::factories::", stringify!($trait_name));

            fn candidates(registry: &FactoryRegistry) -> Vec<(String, &'static str, Arc<Self>)> {
                registry
                    .$getter()
                    .into_iter()
                    .map(|found| {
                        (
                            found.factory().factory_identifier().to_owned(),
                            found.type_name(),
                            Arc::clone(found.factory()),
                        )
                    })
                    .collect()
            }
        }
    };
}

table_interface!(DynamicTableSourceFactory, source_factories);
table_interface!(DynamicTableSinkFactory, sink_factories);

impl<I: 'static> FactoryInterface for dyn DecodingFormatFactory<I> {
    const NAME: &'static str = "koral_table_factory::factories::DecodingFormatFactory";

    fn candidates(registry: &FactoryRegistry) -> Vec<(String, &'static str, Arc<Self>)> {
        registry
            .decoding_format_factories::<I>()
            .into_iter()
            .map(|found| {
                (
                    found.factory().factory_identifier().to_owned(),
                    found.type_name(),
                    Arc::clone(found.factory()),
                )
            })
            .collect()
    }
}

impl<I: 'static> FactoryInterface for dyn EncodingFormatFactory<I> {
    const NAME: &'static str = "koral_table_factory::factories::EncodingFormatFactory";

    fn candidates(registry: &FactoryRegistry) -> Vec<(String, &'static str, Arc<Self>)> {
        registry
            .encoding_format_factories::<I>()
            .into_iter()
            .map(|found| {
                (
                    found.factory().factory_identifier().to_owned(),
                    found.type_name(),
                    Arc::clone(found.factory()),
                )
            })
            .collect()
    }
}

const DYNAMIC_TABLE_FACTORY_NAME: &str = "koral_table_factory::factories::DynamicTableFactory";

/// Flink's `discoverFactory` over a candidate list of identifier, registered type name
/// and factory; `interface` is the name printed. The typed lookups share it; it is public
/// so the messages can be tested against arbitrary names.
pub fn discover_among<T: Clone>(
    interface: &str,
    factory_identifier: &str,
    found: Vec<(String, &'static str, T)>,
) -> Result<T, ValidationException> {
    if found.is_empty() {
        return Err(ValidationException::new(format!(
            "Could not find any factories that implement '{interface}' in the factory registry."
        )));
    }
    let matching: Vec<&(String, &'static str, T)> = found
        .iter()
        .filter(|(identifier, _, _)| identifier == factory_identifier)
        .collect();
    if matching.is_empty() {
        return Err(ValidationException::new(format!(
            "Could not find any factory for identifier '{factory_identifier}' that implements '{interface}' in the factory registry.\n\n\
             Available factory identifiers are:\n\n{}",
            java_sorted_distinct(
                found
                    .iter()
                    .map(|(identifier, _, _)| identifier.clone())
                    .collect()
            )
            .join("\n")
        )));
    }
    if matching.len() > 1 {
        return Err(ValidationException::new(format!(
            "Multiple factories for identifier '{factory_identifier}' that implement '{interface}' found in the factory registry.\n\n\
             Ambiguous factory classes are:\n\n{}",
            java_sorted(
                matching
                    .iter()
                    .map(|(_, name, _)| (*name).to_owned())
                    .collect()
            )
            .join("\n")
        )));
    }
    Ok(matching[0].2.clone())
}

/// Flink `discoverFactory(classLoader, factoryClass, factoryIdentifier)`.
pub fn discover_factory<T: FactoryInterface + ?Sized>(
    registry: &FactoryRegistry,
    factory_identifier: &str,
) -> Result<Arc<T>, ValidationException> {
    discover_among(T::NAME, factory_identifier, T::candidates(registry))
}

/// The table factories (source and sink kinds) of the registry; a factory registered as
/// both is one factory. Each is returned with whether it is a source and a sink factory.
fn table_factory_candidates(
    registry: &FactoryRegistry,
) -> Vec<(String, &'static str, (bool, bool))> {
    let mut found: Vec<(*const (), String, &'static str, bool, bool)> = Vec::new();
    for entry in registry.entries() {
        let is_source = entry.kind() == FactoryKind::DynamicTableSource;
        let is_sink = entry.kind() == FactoryKind::DynamicTableSink;
        if !is_source && !is_sink {
            continue;
        }
        let pointer = Arc::as_ptr(entry.factory()).cast::<()>();
        if let Some(existing) = found.iter_mut().find(|candidate| candidate.0 == pointer) {
            existing.3 |= is_source;
            existing.4 |= is_sink;
        } else {
            found.push((
                pointer,
                entry.identifier().to_owned(),
                entry.type_name(),
                is_source,
                is_sink,
            ));
        }
    }
    found
        .into_iter()
        .map(|(_, identifier, name, source, sink)| (identifier, name, (source, sink)))
        .collect()
}

// ---------------------------------------------------------------------------
// Option helpers
// ---------------------------------------------------------------------------

fn all_keys(option: &dyn OptionHandle) -> Vec<String> {
    std::iter::once(option.key().to_owned())
        .chain(
            option
                .fallback_keys()
                .iter()
                .map(|fallback| fallback.key().to_owned()),
        )
        .collect()
}

fn deprecated_keys(option: &dyn OptionHandle) -> Vec<String> {
    option
        .fallback_keys()
        .iter()
        .filter(|fallback| fallback.is_deprecated())
        .map(|fallback| fallback.key().to_owned())
        .collect()
}

fn all_keys_expanded(
    prefix: &str,
    option: &dyn OptionHandle,
    actual_keys: &HashSet<String>,
) -> HashSet<String> {
    let static_keys: HashSet<String> = all_keys(option)
        .into_iter()
        .map(|key| format!("{prefix}{key}"))
        .collect();
    if !option.can_be_prefix_map() {
        return static_keys;
    }
    let mut keys = static_keys.clone();
    for key in &static_keys {
        keys.extend(
            actual_keys
                .iter()
                .filter(|candidate| ConfigurationUtils::filter_prefix_map_key(key, candidate))
                .cloned(),
        );
    }
    keys
}

/// Flink `readOption`: a value that cannot be parsed is an invalid-value error.
fn read_option(
    options: &dyn ReadableConfig,
    option: &dyn OptionHandle,
) -> Result<bool, ValidationException> {
    option.is_present(options).map_err(|cause| {
        ValidationException::with_cause(
            format!("Invalid value for option '{}'.", option.key()),
            cause,
        )
    })
}

/// Flink `stringifyOption`: `'key'='value'` with single quotes doubled and the value
/// of a sensitive key hidden.
pub fn stringify_option(key: &str, value: &str, additional_sensitive_keys: &[String]) -> String {
    let value = if GlobalConfiguration::is_sensitive(key, additional_sensitive_keys) {
        GlobalConfiguration::HIDDEN_CONTENT
    } else {
        value
    };
    format!(
        "'{}'='{}'",
        key.replace('\'', "''"),
        value.replace('\'', "''")
    )
}

/// Flink `validateFactoryOptions(Factory, ReadableConfig)`.
pub fn validate_factory_options(
    factory: &dyn Factory,
    options: &dyn ReadableConfig,
) -> Result<(), ValidationException> {
    validate_factory_options_with_option_sets(
        &factory.required_options(),
        &factory.optional_options(),
        options,
    )
}

/// Flink `validateFactoryOptions(Set, Set, ReadableConfig)`: the required options that
/// are neither set nor defaulted are reported together; every optional option must parse.
pub fn validate_factory_options_with_option_sets(
    required_options: &[OptionRef],
    optional_options: &[OptionRef],
    options: &dyn ReadableConfig,
) -> Result<(), ValidationException> {
    let mut missing = Vec::new();
    for option in required_options {
        if all_keys(option.as_ref())
            .iter()
            .any(|key| key.contains(PLACEHOLDER_SYMBOL))
        {
            continue;
        }
        if !read_option(options, option.as_ref())? {
            missing.push(option.key().to_owned());
        }
    }
    if !missing.is_empty() {
        return Err(ValidationException::new(format!(
            "One or more required options are missing.\n\nMissing required options are:\n\n{}",
            java_sorted(missing).join("\n")
        )));
    }
    for option in optional_options {
        read_option(options, option.as_ref())?;
    }
    Ok(())
}

/// Flink `validateUnconsumedKeys(String, Set, Set)`.
pub fn validate_unconsumed_keys(
    factory_identifier: &str,
    all_option_keys: &HashSet<String>,
    consumed_option_keys: &HashSet<String>,
) -> Result<(), ValidationException> {
    validate_unconsumed_keys_with_deprecated_option_keys(
        factory_identifier,
        all_option_keys,
        consumed_option_keys,
        &HashSet::new(),
    )
}

/// Flink `validateUnconsumedKeys(String, Set, Set, Set)`.
pub fn validate_unconsumed_keys_with_deprecated_option_keys(
    factory_identifier: &str,
    all_option_keys: &HashSet<String>,
    consumed_option_keys: &HashSet<String>,
    deprecated_option_keys: &HashSet<String>,
) -> Result<(), ValidationException> {
    let remaining: Vec<String> = all_option_keys
        .difference(consumed_option_keys)
        .cloned()
        .collect();
    if remaining.is_empty() {
        return Ok(());
    }
    let supported: Vec<String> = consumed_option_keys
        .iter()
        .map(|key| {
            if deprecated_option_keys.contains(key) {
                format!("{key} (deprecated)")
            } else {
                key.clone()
            }
        })
        .collect();
    Err(ValidationException::new(format!(
        "Unsupported options found for '{factory_identifier}'.\n\nUnsupported options:\n\n{}\n\nSupported options:\n\n{}",
        java_sorted(remaining).join("\n"),
        java_sorted(supported).join("\n")
    )))
}

/// Flink `getFormatPrefix`.
pub fn get_format_prefix(
    format_option: &ConfigOption<String>,
    format_identifier: &str,
) -> Result<String, ValidationException> {
    let key = format_option.key();
    if key == FORMAT.key() {
        Ok(format!("{format_identifier}."))
    } else if let Some(prefix) = key.strip_suffix(FORMAT_SUFFIX) {
        Ok(format!("{prefix}.{format_identifier}."))
    } else {
        Err(ValidationException::new(format!(
            "Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '{key}'."
        )))
    }
}

/// Flink `validateWatermarkOptions`.
pub fn validate_watermark_options(
    factory_identifier: &str,
    conf: &dyn ReadableConfig,
) -> Result<(), ValidationException> {
    match check_watermark_options(conf)? {
        Some(message) => Err(ValidationException::new(format!(
            "Error configuring watermark for '{factory_identifier}', {message}"
        ))),
        None => Ok(()),
    }
}

/// Flink `checkWatermarkOptions`: every watermark option must parse, and alignment needs
/// both a group and a maximum drift as soon as any alignment option is set.
pub fn check_watermark_options(
    conf: &dyn ReadableConfig,
) -> Result<Option<String>, ValidationException> {
    for option in watermark_options() {
        read_option(conf, option.as_ref())?;
    }
    let is_set = |result: Result<bool, koral_connector_api::config::ConfigError>| -> bool {
        result.unwrap_or(false)
    };
    let group = is_set(
        conf.get_optional(&WATERMARK_ALIGNMENT_GROUP)
            .map(|v| v.is_some()),
    );
    let max_drift = is_set(
        conf.get_optional(&WATERMARK_ALIGNMENT_MAX_DRIFT)
            .map(|v| v.is_some()),
    );
    let update_interval = is_set(
        conf.get_optional(&WATERMARK_ALIGNMENT_UPDATE_INTERVAL)
            .map(|v| v.is_some()),
    );
    if (group || max_drift || update_interval) && (!group || !max_drift) {
        return Ok(Some(format!(
            "'{}' and '{}' must be set when configuring watermark alignment",
            WATERMARK_ALIGNMENT_GROUP.key(),
            WATERMARK_ALIGNMENT_MAX_DRIFT.key()
        )));
    }
    Ok(None)
}

// ---------------------------------------------------------------------------
// Creating tables
// ---------------------------------------------------------------------------

/// Flink `DefaultDynamicTableContext`. The enrichment options are not ported, and the
/// registry replaces the class loader.
pub struct DefaultDynamicTableContext {
    object_identifier: ObjectIdentifier,
    catalog_table: ResolvedCatalogTable,
    configuration: Arc<dyn ReadableConfig + Send + Sync>,
    registry: Arc<FactoryRegistry>,
    is_temporary: bool,
}

impl DefaultDynamicTableContext {
    pub fn new(
        object_identifier: ObjectIdentifier,
        catalog_table: ResolvedCatalogTable,
        configuration: Arc<dyn ReadableConfig + Send + Sync>,
        registry: Arc<FactoryRegistry>,
        is_temporary: bool,
    ) -> Self {
        Self {
            object_identifier,
            catalog_table,
            configuration,
            registry,
            is_temporary,
        }
    }
}

impl DynamicTableFactoryContext for DefaultDynamicTableContext {
    fn object_identifier(&self) -> &ObjectIdentifier {
        &self.object_identifier
    }

    fn catalog_table(&self) -> &ResolvedCatalogTable {
        &self.catalog_table
    }

    fn configuration(&self) -> &dyn ReadableConfig {
        &*self.configuration
    }

    fn factory_registry(&self) -> &FactoryRegistry {
        &self.registry
    }

    fn is_temporary(&self) -> bool {
        self.is_temporary
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TableRole {
    Source,
    Sink,
}

/// Flink `discoverTableFactory`.
fn discover_table_factory<T: FactoryInterface + ?Sized>(
    requested: TableRole,
    context: &dyn DynamicTableFactoryContext,
) -> Result<Arc<T>, ValidationException> {
    let connector = context
        .catalog_table()
        .options()
        .get(CONNECTOR.key())
        .ok_or_else(|| {
            ValidationException::new(format!(
                "Table options do not contain an option key '{}' for discovering a connector.",
                CONNECTOR.key()
            ))
        })?;
    discover_factory::<T>(context.factory_registry(), connector)
        .map_err(|_| enrich_no_matching_connector_error(requested, context, connector))
}

/// Flink `enrichNoMatchingConnectorError`.
fn enrich_no_matching_connector_error(
    requested: TableRole,
    context: &dyn DynamicTableFactoryContext,
    connector: &str,
) -> ValidationException {
    let found = discover_among(
        DYNAMIC_TABLE_FACTORY_NAME,
        connector,
        table_factory_candidates(context.factory_registry()),
    );
    let (is_source, is_sink) = match found {
        Ok(roles) => roles,
        Err(cause) => {
            // Flink reads the additional sensitive keys while building this message,
            // so a malformed value replaces the error.
            let sensitive = match context.configuration().additional_sensitive_keys() {
                Ok(sensitive) => sensitive,
                Err(error) => return ValidationException::new(error.to_string()),
            };
            return ValidationException::with_cause(
                format!(
                    "Cannot discover a connector using option: {}",
                    stringify_option(CONNECTOR.key(), connector, &sensitive)
                ),
                cause,
            );
        }
    };
    if requested == TableRole::Source && is_sink {
        ValidationException::new(format!(
            "Connector '{connector}' can only be used as a sink. It cannot be used as a source."
        ))
    } else if requested == TableRole::Sink && is_source {
        ValidationException::new(format!(
            "Connector '{connector}' can only be used as a source. It cannot be used as a sink."
        ))
    } else {
        ValidationException::new(format!(
            "Connector '{connector}' does neither implement the '{}' nor the '{}' interface.",
            <dyn DynamicTableSourceFactory as FactoryInterface>::NAME,
            <dyn DynamicTableSinkFactory as FactoryInterface>::NAME
        ))
    }
}

fn unable_to_create(
    verb: &str,
    object_identifier: &ObjectIdentifier,
    catalog_table: &ResolvedCatalogTable,
    configuration: &dyn ReadableConfig,
    cause: ValidationException,
) -> ValidationException {
    let sensitive = match configuration.additional_sensitive_keys() {
        Ok(sensitive) => sensitive,
        Err(error) => return ValidationException::new(error.to_string()),
    };
    let options = java_sorted(
        catalog_table
            .options()
            .iter()
            .map(|(key, value)| stringify_option(key, value, &sensitive))
            .collect(),
    );
    ValidationException::with_cause(
        format!(
            "Unable to create a {} for {verb} table '{}'.\n\nTable options are:\n\n{}",
            if verb == "reading" { "source" } else { "sink" },
            object_identifier.as_summary_string(),
            options.join("\n")
        ),
        cause,
    )
}

/// Flink `createDynamicTableSource`. Failures of the factory, including a failed
/// discovery, are wrapped in an "Unable to create a source" error that lists the table
/// options with sensitive values hidden. A factory that panics is not caught.
pub fn create_dynamic_table_source(
    preferred_factory: Option<&dyn DynamicTableSourceFactory>,
    object_identifier: ObjectIdentifier,
    catalog_table: ResolvedCatalogTable,
    configuration: Arc<dyn ReadableConfig + Send + Sync>,
    registry: Arc<FactoryRegistry>,
    is_temporary: bool,
) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
    let context = DefaultDynamicTableContext::new(
        object_identifier,
        catalog_table,
        configuration,
        registry,
        is_temporary,
    );
    let created = match preferred_factory {
        Some(factory) => factory.create_dynamic_table_source(&context),
        None => {
            discover_table_factory::<dyn DynamicTableSourceFactory>(TableRole::Source, &context)
                .and_then(|factory| factory.create_dynamic_table_source(&context))
        }
    };
    created.map_err(|cause| {
        unable_to_create(
            "reading",
            context.object_identifier(),
            context.catalog_table(),
            context.configuration(),
            cause,
        )
    })
}

/// Flink `createDynamicTableSink`; see [`create_dynamic_table_source`].
pub fn create_dynamic_table_sink(
    preferred_factory: Option<&dyn DynamicTableSinkFactory>,
    object_identifier: ObjectIdentifier,
    catalog_table: ResolvedCatalogTable,
    configuration: Arc<dyn ReadableConfig + Send + Sync>,
    registry: Arc<FactoryRegistry>,
    is_temporary: bool,
) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
    let context = DefaultDynamicTableContext::new(
        object_identifier,
        catalog_table,
        configuration,
        registry,
        is_temporary,
    );
    let created = match preferred_factory {
        Some(factory) => factory.create_dynamic_table_sink(&context),
        None => discover_table_factory::<dyn DynamicTableSinkFactory>(TableRole::Sink, &context)
            .and_then(|factory| factory.create_dynamic_table_sink(&context)),
    };
    created.map_err(|cause| {
        unable_to_create(
            "writing",
            context.object_identifier(),
            context.catalog_table(),
            context.configuration(),
            cause,
        )
    })
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Flink `FactoryUtil.FactoryHelper`: validates the options of one factory against the
/// options it consumes.
pub struct FactoryHelper<'a> {
    factory: &'a dyn Factory,
    all_options: Configuration,
    consumed_option_keys: HashSet<String>,
    deprecated_option_keys: HashSet<String>,
}

impl<'a> FactoryHelper<'a> {
    /// Flink's constructor: `implicit_options` are consumed in addition to the factory's
    /// required and optional options.
    pub fn new<I, K, V>(
        factory: &'a dyn Factory,
        configuration: I,
        implicit_options: Vec<OptionRef>,
    ) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let all_options = Configuration::from_map(configuration);
        let mut consumed = implicit_options;
        consumed.extend(factory.required_options());
        consumed.extend(factory.optional_options());
        let actual = all_options.key_set();
        let consumed_option_keys = consumed
            .iter()
            .flat_map(|option| all_keys_expanded("", option.as_ref(), &actual))
            .collect();
        let deprecated_option_keys = consumed
            .iter()
            .flat_map(|option| deprecated_keys(option.as_ref()))
            .collect();
        Self {
            factory,
            all_options,
            consumed_option_keys,
            deprecated_option_keys,
        }
    }

    /// Flink `validate`: required and optional options, then unconsumed keys, then the
    /// watermark options.
    pub fn validate(&self) -> Result<(), ValidationException> {
        validate_factory_options(self.factory, &self.all_options)?;
        validate_unconsumed_keys_with_deprecated_option_keys(
            self.factory.factory_identifier(),
            &self.all_options.key_set(),
            &self.consumed_option_keys,
            &self.deprecated_option_keys,
        )?;
        validate_watermark_options(self.factory.factory_identifier(), &self.all_options)
    }

    /// Flink `validateExcept`: keys starting with one of the prefixes count as consumed.
    /// An empty list is an uncaught `IllegalArgumentException` in Flink and panics.
    pub fn validate_except(
        &mut self,
        prefixes_to_skip: &[&str],
    ) -> Result<(), ValidationException> {
        assert!(
            !prefixes_to_skip.is_empty(),
            "Prefixes to skip can not be empty."
        );
        let skipped: Vec<String> = self
            .all_options
            .key_set()
            .into_iter()
            .filter(|key| {
                prefixes_to_skip
                    .iter()
                    .any(|prefix| key.starts_with(prefix))
            })
            .collect();
        self.consumed_option_keys.extend(skipped);
        self.validate()
    }

    /// Flink `getOptions`.
    pub fn options(&self) -> &Configuration {
        &self.all_options
    }
}

/// Flink `FactoryUtil.TableFactoryHelper`.
pub struct TableFactoryHelper<'a> {
    helper: FactoryHelper<'a>,
    context: &'a dyn DynamicTableFactoryContext,
}

impl<'a> Deref for TableFactoryHelper<'a> {
    type Target = FactoryHelper<'a>;

    fn deref(&self) -> &Self::Target {
        &self.helper
    }
}

impl DerefMut for TableFactoryHelper<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.helper
    }
}

/// Flink `createTableFactoryHelper`. The enrichment options, and so the merging of
/// forwarded options, are not ported. The `property-version` and `connector` options
/// and the watermark options are consumed implicitly.
pub fn create_table_factory_helper<'a>(
    factory: &'a dyn DynamicTableFactory,
    context: &'a dyn DynamicTableFactoryContext,
) -> TableFactoryHelper<'a> {
    let mut helper = FactoryHelper::new(
        factory,
        context.catalog_table().options().clone(),
        vec![erase(PROPERTY_VERSION.clone()), erase(CONNECTOR.clone())],
    );
    helper.consumed_option_keys.extend(
        watermark_options()
            .iter()
            .map(|option| option.key().to_owned()),
    );
    TableFactoryHelper { helper, context }
}

impl TableFactoryHelper<'_> {
    /// Flink `discoverDecodingFormat`.
    pub fn discover_decoding_format<I: 'static>(
        &mut self,
        format_option: &ConfigOption<String>,
    ) -> Result<Arc<dyn DecodingFormat<I>>, ValidationException> {
        self.discover_optional_decoding_format::<I>(format_option)?
            .ok_or_else(|| {
                ValidationException::new(format!(
                    "Could not find required scan format '{}'.",
                    format_option.key()
                ))
            })
    }

    /// Flink `discoverOptionalDecodingFormat`.
    pub fn discover_optional_decoding_format<I: 'static>(
        &mut self,
        format_option: &ConfigOption<String>,
    ) -> Result<Option<Arc<dyn DecodingFormat<I>>>, ValidationException> {
        let Some(factory) =
            self.discover_optional_format_factory::<dyn DecodingFormatFactory<I>>(format_option)?
        else {
            return Ok(None);
        };
        let prefix = get_format_prefix(format_option, factory.factory_identifier())?;
        let options = DelegatingConfiguration::new(self.helper.all_options.clone(), prefix.clone());
        factory
            .create_decoding_format(self.context, &options)
            .map(Some)
            .map_err(|cause| {
                ValidationException::with_cause(
                    format!(
                        "Error creating scan format '{}' in option space '{prefix}'.",
                        factory.factory_identifier()
                    ),
                    cause,
                )
            })
    }

    /// Flink `discoverEncodingFormat`.
    pub fn discover_encoding_format<I: 'static>(
        &mut self,
        format_option: &ConfigOption<String>,
    ) -> Result<Arc<dyn EncodingFormat<I>>, ValidationException> {
        self.discover_optional_encoding_format::<I>(format_option)?
            .ok_or_else(|| {
                ValidationException::new(format!(
                    "Could not find required sink format '{}'.",
                    format_option.key()
                ))
            })
    }

    /// Flink `discoverOptionalEncodingFormat`.
    pub fn discover_optional_encoding_format<I: 'static>(
        &mut self,
        format_option: &ConfigOption<String>,
    ) -> Result<Option<Arc<dyn EncodingFormat<I>>>, ValidationException> {
        let Some(factory) =
            self.discover_optional_format_factory::<dyn EncodingFormatFactory<I>>(format_option)?
        else {
            return Ok(None);
        };
        let prefix = get_format_prefix(format_option, factory.factory_identifier())?;
        let options = DelegatingConfiguration::new(self.helper.all_options.clone(), prefix.clone());
        factory
            .create_encoding_format(self.context, &options)
            .map(Some)
            .map_err(|cause| {
                ValidationException::with_cause(
                    format!(
                        "Error creating sink format '{}' in option space '{prefix}'.",
                        factory.factory_identifier()
                    ),
                    cause,
                )
            })
    }

    /// Flink `discoverOptionalFormatFactory`: looks the identifier up, then marks the
    /// format's options, under the format prefix, as consumed.
    fn discover_optional_format_factory<T: FactoryInterface + ?Sized>(
        &mut self,
        format_option: &ConfigOption<String>,
    ) -> Result<Option<Arc<T>>, ValidationException>
    where
        Arc<T>: AsFactory,
    {
        let identifier = self
            .helper
            .all_options
            .get(format_option)
            .map_err(|error| ValidationException::new(error.to_string()))?;
        let Some(identifier) = identifier else {
            return Ok(None);
        };
        let factory = discover_factory::<T>(self.context.factory_registry(), &identifier)?;
        let format_factory: &dyn Factory = factory.as_factory();
        let prefix = get_format_prefix(format_option, format_factory.factory_identifier())?;
        let mut consumed = format_factory.required_options();
        consumed.extend(format_factory.optional_options());
        let actual = self.helper.all_options.key_set();
        for option in &consumed {
            self.helper.consumed_option_keys.extend(all_keys_expanded(
                &prefix,
                option.as_ref(),
                &actual,
            ));
        }
        for option in &consumed {
            self.helper.deprecated_option_keys.extend(
                deprecated_keys(option.as_ref())
                    .into_iter()
                    .map(|key| format!("{prefix}{key}")),
            );
        }
        Ok(Some(factory))
    }
}

/// Views a discovered factory as a [`Factory`].
pub trait AsFactory {
    fn as_factory(&self) -> &dyn Factory;
}

impl<I: 'static> AsFactory for Arc<dyn DecodingFormatFactory<I>> {
    fn as_factory(&self) -> &dyn Factory {
        &**self
    }
}

impl<I: 'static> AsFactory for Arc<dyn EncodingFormatFactory<I>> {
    fn as_factory(&self) -> &dyn Factory {
        &**self
    }
}
