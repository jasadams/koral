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
// Modified for Koral from flink-table-common table/factories/FactoryUtilTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Mapping (the pinned test class has 40 tests: 23 ported, 17 skipped):
//   testMissingConnector -> missing_connector
//   testInvalidConnector -> invalid_connector
//   testConflictingConnector -> conflicting_connector
//   testMissingConnectorOption -> missing_connector_option
//   testInvalidConnectorOption -> invalid_connector_option
//   testMissingFormat -> missing_format
//   testInvalidFormat -> invalid_format
//   testMissingFormatOption -> missing_format_option
//   testInvalidFormatOption -> invalid_format_option
//   testSecretOption -> secret_option
//   testUnconsumedOption -> unconsumed_option
//   testWatermarkEmitOptions -> watermark_emit_options
//   testWatermarkAlignmentOptions -> watermark_alignment_options
//   testAllOptions -> all_options_create_the_source_and_the_sink
//   testDiscoveryForSeparateSourceSinkFactory -> discovery_for_separate_source_sink_factory
//   testOptionalFormat -> optional_format
//   testAlternativeValueFormat -> alternative_value_format
//   testConnectorErrorHint -> connector_error_hint
//   testRequiredPlaceholderOption -> required_placeholder_option
//   testFactoryHelperWithDeprecatedOptions -> factory_helper_with_deprecated_options
//   testFactoryHelperWithEmptyEnrichmentOptions -> factory_helper_with_empty_enrichment_options
//   testFactoryHelperWithMapOption -> factory_helper_with_map_option
//   testInvalidFactoryHelperWithMapOption -> invalid_factory_helper_with_map_option
// Skipped, each with its reason (17):
//   testCreateCatalog, testCatalogFactoryHelper, testCreateCatalogStore: catalog and
//     catalog-store factories are not ported.
//   testFactoryHelperWithEnrichmentOptions, ...AndFormat, ...MissingFormatIdentifier,
//     ...FormatMismatch: they set non-empty enrichment options, which are not ported.
//     (The empty-enrichment case is a direct port.)
//   testDiscoverFactoryBadClass, testDiscoverFactoryFromClosedClassLoader: they load
//     service files through class loaders, which the explicit registry replaces.
//   testMissingModelProvider, testInvalidModelProvider, testMissingModelProviderOption,
//     testInvalidModelProviderOption, testUnconsumedModelOption, testAllModelOptions,
//     testModelProviderFactoryHelper, testConflictingModelProvider: model providers
//     are not ported.
// The checks below the mapped tests cover what Flink leaves to its callers.

use arrow_schema::{DataType as ArrowType, Field, Schema};
use koral_connector_api::config::{ConfigOption, ConfigOptions, Configuration};
use koral_table_factory::catalog::DataType;
use koral_table_factory::connector::source::DynamicTableSource;
use koral_table_factory::factories::{
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory, Factory,
};
use koral_table_factory::factory_util::{
    self, FORMAT, create_dynamic_table_sink, create_dynamic_table_source,
    create_table_factory_helper, get_format_prefix, validate_factory_options_with_option_sets,
    validate_unconsumed_keys,
};
use koral_table_factory::test_utils::factory_mocks::{
    self, create_table_context, create_table_sink, create_table_sink_with_partition_keys,
    create_table_source, create_table_source_with_config,
};
use koral_table_factory::test_utils::other_factories::{
    TestConflictingDynamicTableFactory1, TestConflictingDynamicTableFactory2,
};
use koral_table_factory::test_utils::test_dynamic_table_factory::{
    DynamicTableSinkMock, DynamicTableSourceMock, TestDynamicTableFactory, VALUE_FORMAT,
};
use koral_table_factory::test_utils::test_format_factory::{
    DecodingFormatMock, EncodingFormatMock,
};
use koral_table_factory::{
    ObjectIdentifier, OptionRef, ResolvedCatalogTable, ValidationException, erase,
};
use koral_types::{BoundSchema, FieldId};
use std::any::Any;
use std::collections::{BTreeMap, HashSet};
use std::error::Error;
use std::sync::{Arc, Mutex};

fn schema() -> DataType {
    let arrow = Arc::new(Schema::new(vec![
        Field::new("a", ArrowType::Utf8, true),
        Field::new("b", ArrowType::Int32, true),
        Field::new("c", ArrowType::Boolean, true),
    ]));
    Arc::new(BoundSchema::new(arrow, vec![FieldId(1), FieldId(2), FieldId(3)]).unwrap())
}

fn all_options() -> BTreeMap<String, String> {
    [
        ("property-version", "1"),
        ("connector", "test-connector"),
        ("target", "MyTarget"),
        ("buffer-size", "1000"),
        ("key.format", "test-format"),
        ("key.test-format.delimiter", ","),
        ("value.format", "test-format"),
        ("value.test-format.delimiter", "|"),
        ("value.test-format.fail-on-missing", "true"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect()
}

fn watermark_options() -> BTreeMap<String, String> {
    [
        ("scan.watermark.emit.strategy", "on-event"),
        ("scan.watermark.alignment.group", "group1"),
        ("scan.watermark.alignment.max-drift", "1min"),
        ("scan.watermark.alignment.update-interval", "1s"),
        ("scan.watermark.idle-timeout", "1min"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect()
}

/// Flink `anyCauseMatches(ValidationException.class, message)`: some exception in the
/// cause chain is a validation exception whose message contains `text`.
fn any_cause_contains(error: &(dyn Error + 'static), text: &str) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(validation) = error.downcast_ref::<ValidationException>()
            && validation.message().contains(text)
        {
            return true;
        }
        if let Some(config) = error.downcast_ref::<koral_connector_api::config::ConfigError>()
            && config.message().contains(text)
        {
            return true;
        }
        current = error.source();
    }
    false
}

fn assert_source_fails(modify: impl FnOnce(&mut BTreeMap<String, String>), messages: &[&str]) {
    let mut options = all_options();
    modify(&mut options);
    let error = create_table_source(&schema(), options)
        .err()
        .expect("creation must fail");
    for message in messages {
        assert!(
            any_cause_contains(&error, message),
            "{message:?} not found in {error:#?}"
        );
    }
}

fn source_mock(source: &dyn DynamicTableSource) -> &DynamicTableSourceMock {
    let any: &dyn Any = source;
    any.downcast_ref::<DynamicTableSourceMock>()
        .expect("a test source mock")
}

fn sink_mock(
    sink: &dyn koral_table_factory::connector::sink::DynamicTableSink,
) -> &DynamicTableSinkMock {
    let any: &dyn Any = sink;
    any.downcast_ref::<DynamicTableSinkMock>()
        .expect("a test sink mock")
}

#[test]
fn missing_connector() {
    assert_source_fails(
        |options| {
            options.remove("connector");
        },
        &["Table options do not contain an option key 'connector' for discovering a connector."],
    );
}

const TABLE_FACTORY: &str = "koral_table_factory::factories::DynamicTableFactory";

#[test]
fn invalid_connector() {
    assert_source_fails(
        |options| {
            options.insert("connector".into(), "FAIL".into());
        },
        &[&format!(
            "Could not find any factory for identifier 'FAIL' that implements '{TABLE_FACTORY}' in the factory registry.\n\n\
             Available factory identifiers are:\n\nconflicting\nsink-only\nsource-only\ntest\ntest-connector"
        )],
    );
}

#[test]
fn conflicting_connector() {
    let first = std::any::type_name::<TestConflictingDynamicTableFactory1>();
    let second = std::any::type_name::<TestConflictingDynamicTableFactory2>();
    assert_source_fails(
        |options| {
            options.insert("connector".into(), "conflicting".into());
        },
        &[&format!(
            "Multiple factories for identifier 'conflicting' that implement '{TABLE_FACTORY}' found in the factory registry.\n\n\
             Ambiguous factory classes are:\n\n{first}\n{second}"
        )],
    );
    assert!(first.ends_with("::TestConflictingDynamicTableFactory1"));
}

#[test]
fn missing_connector_option() {
    assert_source_fails(
        |options| {
            options.remove("target");
        },
        &["One or more required options are missing.\n\nMissing required options are:\n\ntarget"],
    );
}

#[test]
fn invalid_connector_option() {
    assert_source_fails(
        |options| {
            options.insert("buffer-size".into(), "FAIL".into());
        },
        &["Invalid value for option 'buffer-size'."],
    );
}

#[test]
fn missing_format() {
    assert_source_fails(
        |options| {
            options.remove("value.format");
        },
        &["Could not find required scan format 'value.format'."],
    );
}

#[test]
fn invalid_format() {
    assert_source_fails(
        |options| {
            options.insert("value.format".into(), "FAIL".into());
        },
        &[
            "Could not find any factory for identifier 'FAIL' that implements 'koral_table_factory::factories::DecodingFormatFactory' in the factory registry.\n\n\
           Available factory identifiers are:\n\ntest-format",
        ],
    );
}

#[test]
fn missing_format_option() {
    assert_source_fails(
        |options| {
            options.remove("key.test-format.delimiter");
        },
        &[
            "One or more required options are missing.\n\nMissing required options are:\n\ndelimiter",
            "Error creating scan format 'test-format' in option space 'key.test-format.'.",
        ],
    );
}

#[test]
fn invalid_format_option() {
    assert_source_fails(
        |options| {
            options.insert("key.test-format.fail-on-missing".into(), "FAIL".into());
        },
        &["Invalid value for option 'fail-on-missing'."],
    );
}

#[test]
fn secret_option() {
    assert_source_fails(
        |options| {
            options.remove("target");
            options.insert("password".into(), "123".into());
        },
        &["Table options are:\n\n\
           'buffer-size'='1000'\n\
           'connector'='test-connector'\n\
           'key.format'='test-format'\n\
           'key.test-format.delimiter'=','\n\
           'password'='******'\n\
           'property-version'='1'\n\
           'value.format'='test-format'\n\
           'value.test-format.delimiter'='|'\n\
           'value.test-format.fail-on-missing'='true'"],
    );
}

#[test]
fn unconsumed_option() {
    assert_source_fails(
        |options| {
            options.insert("this-is-not-consumed".into(), "42".into());
            options.insert("this-is-also-not-consumed".into(), "true".into());
        },
        &["Unsupported options found for 'test-connector'.\n\n\
           Unsupported options:\n\n\
           this-is-also-not-consumed\n\
           this-is-not-consumed\n\n\
           Supported options:\n\n\
           buffer-size\n\
           connector\n\
           deprecated-target (deprecated)\n\
           fallback-buffer-size\n\
           format\n\
           key.format\n\
           key.test-format.changelog-mode\n\
           key.test-format.delimiter\n\
           key.test-format.deprecated-delimiter (deprecated)\n\
           key.test-format.fail-on-missing\n\
           key.test-format.fallback-fail-on-missing\n\
           key.test-format.readable-metadata\n\
           password\n\
           property-version\n\
           scan.watermark.alignment.group\n\
           scan.watermark.alignment.max-drift\n\
           scan.watermark.alignment.update-interval\n\
           scan.watermark.emit.strategy\n\
           scan.watermark.idle-timeout\n\
           target\n\
           value.format\n\
           value.test-format.changelog-mode\n\
           value.test-format.delimiter\n\
           value.test-format.deprecated-delimiter (deprecated)\n\
           value.test-format.fail-on-missing\n\
           value.test-format.fallback-fail-on-missing\n\
           value.test-format.readable-metadata"],
    );
}

#[test]
fn watermark_emit_options() {
    assert_source_fails(
        |options| {
            options.extend(watermark_options());
            options.insert(
                "scan.watermark.emit.strategy".into(),
                "test_strategy".into(),
            );
        },
        &[
            "Invalid value for option 'scan.watermark.emit.strategy'.",
            // Flink's `ConfigurationUtils.convertToEnum` prints the enum class and the
            // `toString` of each constant (the aliases for this enum).
            "Could not parse value for enum class org.apache.flink.table.watermark.WatermarkEmitStrategy. Expected one of: [[on-event, on-periodic]]",
        ],
    );
}

#[test]
fn watermark_alignment_options() {
    for removed in [
        "scan.watermark.alignment.group",
        "scan.watermark.alignment.max-drift",
    ] {
        assert_source_fails(
            |options| {
                options.extend(watermark_options());
                options.remove(removed);
            },
            &[
                "Error configuring watermark for 'test-connector', 'scan.watermark.alignment.group' and 'scan.watermark.alignment.max-drift' must be set when configuring watermark alignment",
            ],
        );
    }
    // The complete set of watermark options creates the source.
    let mut options = all_options();
    options.extend(watermark_options());
    assert!(create_table_source(&schema(), options).is_ok());
}

fn expected_source(
    key: Option<DecodingFormatMock>,
    value: DecodingFormatMock,
) -> DynamicTableSourceMock {
    DynamicTableSourceMock {
        target: "MyTarget".to_owned(),
        password: None,
        key_format: key.map(|format| Arc::new(format) as _),
        value_format: Arc::new(value),
    }
}

fn expected_sink(
    key: Option<EncodingFormatMock>,
    value: EncodingFormatMock,
) -> DynamicTableSinkMock {
    DynamicTableSinkMock {
        target: "MyTarget".to_owned(),
        buffer_size: 1000,
        key_format: key.map(|format| Arc::new(format) as _),
        value_format: Arc::new(value),
    }
}

fn assert_creates(
    options: BTreeMap<String, String>,
    source: DynamicTableSourceMock,
    sink: DynamicTableSinkMock,
) {
    let actual_source = create_table_source(&schema(), options.clone()).unwrap();
    assert!(source_mock(&*actual_source) == &source, "source differs");
    let actual_sink = create_table_sink(&schema(), options).unwrap();
    assert!(sink_mock(&*actual_sink) == &sink, "sink differs");
}

#[test]
fn all_options_create_the_source_and_the_sink() {
    assert_creates(
        all_options(),
        expected_source(
            Some(DecodingFormatMock::new(",", false)),
            DecodingFormatMock::new("|", true),
        ),
        expected_sink(
            Some(EncodingFormatMock::new(",")),
            EncodingFormatMock::new("|"),
        ),
    );
}

#[test]
fn discovery_for_separate_source_sink_factory() {
    let mut options = all_options();
    options.insert("connector".into(), "test".into());
    assert_creates(
        options,
        expected_source(
            Some(DecodingFormatMock::new(",", false)),
            DecodingFormatMock::new("|", true),
        ),
        expected_sink(
            Some(EncodingFormatMock::new(",")),
            EncodingFormatMock::new("|"),
        ),
    );
}

#[test]
fn optional_format() {
    let mut options = all_options();
    options.remove("key.format");
    options.remove("key.test-format.delimiter");
    assert_creates(
        options,
        expected_source(None, DecodingFormatMock::new("|", true)),
        expected_sink(None, EncodingFormatMock::new("|")),
    );
}

#[test]
fn alternative_value_format() {
    let mut options = all_options();
    options.remove("value.format");
    options.remove("value.test-format.delimiter");
    options.remove("value.test-format.fail-on-missing");
    options.insert("format".into(), "test-format".into());
    options.insert("test-format.delimiter".into(), ";".into());
    options.insert("test-format.fail-on-missing".into(), "true".into());
    assert_creates(
        options,
        expected_source(
            Some(DecodingFormatMock::new(",", false)),
            DecodingFormatMock::new(";", true),
        ),
        expected_sink(
            Some(EncodingFormatMock::new(",")),
            EncodingFormatMock::new(";"),
        ),
    );
}

#[test]
fn connector_error_hint() {
    let only = |connector: &str| BTreeMap::from([("connector".to_owned(), connector.to_owned())]);
    let error = create_table_source(&schema(), only("sink-only"))
        .err()
        .unwrap();
    assert!(any_cause_contains(
        &error,
        "Connector 'sink-only' can only be used as a sink. It cannot be used as a source."
    ));
    let error = create_table_sink(&schema(), only("source-only"))
        .err()
        .unwrap();
    assert!(any_cause_contains(
        &error,
        "Connector 'source-only' can only be used as a source. It cannot be used as a sink."
    ));
}

#[test]
fn required_placeholder_option() {
    let required: Vec<OptionRef> = vec![
        erase(
            ConfigOptions::key("fields.#.min")
                .int_type()
                .no_default_value(),
        ),
        erase(
            ConfigOptions::key("no.placeholder.anymore")
                .int_type()
                .no_default_value()
                .with_fallback_keys(["old.fields.#.min"]),
        ),
    ];
    validate_factory_options_with_option_sets(&required, &[], &Configuration::new()).unwrap();
    // Without the placeholder the option is required.
    let plain: Vec<OptionRef> = vec![erase(
        ConfigOptions::key("plain").int_type().no_default_value(),
    )];
    assert_eq!(
        validate_factory_options_with_option_sets(&plain, &[], &Configuration::new())
            .unwrap_err()
            .to_string(),
        "One or more required options are missing.\n\nMissing required options are:\n\nplain"
    );
}

#[test]
fn factory_helper_with_deprecated_options() {
    let options: BTreeMap<String, String> = [
        ("deprecated-target", "MyTarget"),
        ("fallback-buffer-size", "1000"),
        ("value.format", "test-format"),
        ("value.test-format.deprecated-delimiter", "|"),
        ("value.test-format.fallback-fail-on-missing", "true"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    let context = create_table_context(&schema(), options);
    let factory = TestDynamicTableFactory::new();
    let mut helper = create_table_factory_helper(&factory, &context);
    helper
        .discover_decoding_format::<koral_table_factory::test_utils::test_format_factory::TestDecoder>(&VALUE_FORMAT)
        .unwrap();
    helper.validate().unwrap();
}

struct FactoryWithMap;

fn properties() -> ConfigOption<std::collections::HashMap<String, String>> {
    ConfigOptions::key("properties")
        .map_type()
        .no_default_value()
}

impl Factory for FactoryWithMap {
    fn factory_identifier(&self) -> &str {
        "test-factory-with-map"
    }
    fn required_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
    fn optional_options(&self) -> Vec<OptionRef> {
        vec![erase(properties())]
    }
}

impl DynamicTableFactory for FactoryWithMap {}

#[test]
fn factory_helper_with_empty_enrichment_options() {
    use koral_table_factory::test_utils::test_dynamic_table_factory::{BUFFER_SIZE, TARGET};
    let options = BTreeMap::from([
        ("target".to_owned(), "abc".to_owned()),
        ("buffer-size".to_owned(), "1000".to_owned()),
    ]);
    let context = create_table_context(&schema(), options);
    let factory = TestDynamicTableFactory::new();
    let helper = create_table_factory_helper(&factory, &context);
    helper.validate().unwrap();
    assert_eq!(
        helper.options().get(&TARGET).unwrap().as_deref(),
        Some("abc")
    );
    assert_eq!(helper.options().get(&BUFFER_SIZE).unwrap(), Some(1000));
}

#[test]
fn factory_helper_with_map_option() {
    let options = BTreeMap::from([
        ("properties.prop-1".to_owned(), "value-1".to_owned()),
        ("properties.prop-2".to_owned(), "value-2".to_owned()),
    ]);
    let context = create_table_context(&schema(), options);
    create_table_factory_helper(&FactoryWithMap, &context)
        .validate()
        .unwrap();
}

#[test]
fn invalid_factory_helper_with_map_option() {
    let options = BTreeMap::from([
        ("properties.prop-1".to_owned(), "value-1".to_owned()),
        ("properties.prop-2".to_owned(), "value-2".to_owned()),
        ("unknown".to_owned(), "value-3".to_owned()),
    ]);
    let context = create_table_context(&schema(), options);
    let error = create_table_factory_helper(&FactoryWithMap, &context)
        .validate()
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Unsupported options found for 'test-factory-with-map'.\n\n\
         Unsupported options:\n\nunknown\n\n\
         Supported options:\n\n\
         connector\nproperties\nproperties.prop-1\nproperties.prop-2\nproperty-version\n\
         scan.watermark.alignment.group\nscan.watermark.alignment.max-drift\n\
         scan.watermark.alignment.update-interval\nscan.watermark.emit.strategy\n\
         scan.watermark.idle-timeout"
    );
}

// ---- behaviour Flink leaves to its callers ----

#[test]
fn the_failure_message_lists_the_table_for_a_sink_too() {
    let mut options = all_options();
    options.remove("target");
    let error = create_table_sink(&schema(), options).err().unwrap();
    assert!(
        error.to_string().starts_with(
            "Unable to create a sink for writing table 'default.default.t1'.\n\nTable options are:\n\n"
        ),
        "{error}"
    );
    let source_error = create_table_source(&schema(), BTreeMap::new())
        .err()
        .unwrap();
    assert!(source_error
        .to_string()
        .starts_with("Unable to create a source for reading table 'default.default.t1'.\n\nTable options are:\n\n"));
    assert!(source_error.source().is_some());
}

#[test]
fn the_configuration_adds_sensitive_keys_to_the_hidden_options() {
    let mut configuration = Configuration::new();
    configuration.set_string("security.redaction.additional-keys", "buffer");
    let mut options = all_options();
    options.remove("target");
    let error = create_table_source_with_config(&schema(), options, Arc::new(configuration))
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("'buffer-size'='******'"),
        "{error}"
    );
}

/// The identifier, table options, temporary flag and `marker` value a factory saw.
type SeenContext = (String, BTreeMap<String, String>, bool, String);

struct RecordingFactory {
    seen: Mutex<Vec<SeenContext>>,
    partition_keys: Mutex<Vec<Vec<String>>>,
}

impl Factory for RecordingFactory {
    fn factory_identifier(&self) -> &str {
        "recording"
    }
    fn required_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
    fn optional_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
}

impl DynamicTableFactory for RecordingFactory {}

impl DynamicTableSourceFactory for RecordingFactory {
    fn create_dynamic_table_source(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
        self.seen.lock().unwrap().push((
            context.object_identifier().to_string(),
            context.catalog_table().options().clone(),
            context.is_temporary(),
            context.configuration().get_string("marker", "unset"),
        ));
        Err(ValidationException::new("recorded"))
    }
}

impl DynamicTableSinkFactory for RecordingFactory {
    fn create_dynamic_table_sink(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn koral_table_factory::connector::sink::DynamicTableSink>, ValidationException>
    {
        self.partition_keys
            .lock()
            .unwrap()
            .push(context.catalog_table().partition_keys().to_vec());
        self.seen.lock().unwrap().push((
            context.object_identifier().to_string(),
            context.catalog_table().options().clone(),
            context.is_temporary(),
            context.configuration().get_string("marker", "unset"),
        ));
        Err(ValidationException::new("recorded"))
    }
}

#[test]
fn a_preferred_factory_skips_discovery_and_receives_the_context() {
    let factory = RecordingFactory {
        seen: Mutex::new(Vec::new()),
        partition_keys: Mutex::new(Vec::new()),
    };
    let mut configuration = Configuration::new();
    configuration.set_string("marker", "m1");
    let options = BTreeMap::from([("x".to_owned(), "y".to_owned())]);
    let table = ResolvedCatalogTable::new(schema(), options.clone());
    let error = create_dynamic_table_source(
        Some(&factory),
        ObjectIdentifier::of("c", "d", "t"),
        table.clone(),
        Arc::new(configuration.clone()),
        factory_mocks::registry(),
        true,
    )
    .err()
    .unwrap();
    // There is no connector option, and discovery was skipped.
    assert!(
        error
            .to_string()
            .contains("Unable to create a source for reading table 'c.d.t'.")
    );
    assert_eq!(error.source().unwrap().to_string(), "recorded");
    let error = create_dynamic_table_sink(
        Some(&factory),
        ObjectIdentifier::of("c", "d", "t"),
        table,
        Arc::new(configuration),
        factory_mocks::registry(),
        false,
    )
    .err()
    .unwrap();
    assert!(
        error
            .to_string()
            .starts_with("Unable to create a sink for writing table 'c.d.t'.")
    );
    assert_eq!(
        *factory.seen.lock().unwrap(),
        [
            (
                "`c`.`d`.`t`".to_owned(),
                options.clone(),
                true,
                "m1".to_owned()
            ),
            ("`c`.`d`.`t`".to_owned(), options, false, "m1".to_owned()),
        ]
    );
}

#[test]
fn partition_keys_reach_the_sink_factory_context() {
    let sink =
        create_table_sink_with_partition_keys(&schema(), vec!["a".to_owned()], all_options())
            .unwrap();
    assert_eq!(sink_mock(&*sink).target, "MyTarget");
    // The recording factory sees the keys the table was created with.
    let factory = RecordingFactory {
        seen: Mutex::new(Vec::new()),
        partition_keys: Mutex::new(Vec::new()),
    };
    let table =
        ResolvedCatalogTable::new(schema(), BTreeMap::new()).with_partition_keys(["a", "b"]);
    let _ = create_dynamic_table_sink(
        Some(&factory),
        factory_mocks::identifier(),
        table,
        Arc::new(Configuration::new()),
        factory_mocks::registry(),
        false,
    );
    assert_eq!(
        *factory.partition_keys.lock().unwrap(),
        [vec!["a".to_owned(), "b".to_owned()]]
    );
}

#[test]
fn format_prefixes_follow_the_option_key() {
    let option = |key: &str| {
        ConfigOptions::key(key.to_owned())
            .string_type()
            .no_default_value()
    };
    assert_eq!(get_format_prefix(&FORMAT, "json").unwrap(), "json.");
    assert_eq!(
        get_format_prefix(&option("key.format"), "json").unwrap(),
        "key.json."
    );
    assert_eq!(
        get_format_prefix(&option("a.b.format"), "json").unwrap(),
        "a.b.json."
    );
    assert_eq!(
        get_format_prefix(&option("formats"), "json")
            .unwrap_err()
            .to_string(),
        "Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'formats'."
    );
}

#[test]
fn validate_except_treats_skipped_prefixes_as_consumed() {
    let options = BTreeMap::from([
        ("connector".to_owned(), "test".to_owned()),
        ("properties.x".to_owned(), "1".to_owned()),
        ("extra.a".to_owned(), "1".to_owned()),
        ("extra.b".to_owned(), "2".to_owned()),
    ]);
    let context = create_table_context(&schema(), options);
    let mut helper = create_table_factory_helper(&FactoryWithMap, &context);
    let error = helper.validate().unwrap_err().to_string();
    assert!(error.contains("extra.a\nextra.b"), "{error}");
    helper.validate_except(&["extra."]).unwrap();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = helper.validate_except(&[]);
    }))
    .unwrap_err();
    let text = panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned());
    assert_eq!(text.as_deref(), Some("Prefixes to skip can not be empty."));
}

#[test]
fn unconsumed_keys_are_compared_as_sets() {
    let set = |items: &[&str]| {
        items
            .iter()
            .map(|s| (*s).to_owned())
            .collect::<HashSet<String>>()
    };
    validate_unconsumed_keys("f", &set(&["a"]), &set(&["a", "b"])).unwrap();
    assert_eq!(
        validate_unconsumed_keys("f", &set(&["z", "a"]), &set(&["b"]))
            .unwrap_err()
            .to_string(),
        "Unsupported options found for 'f'.\n\nUnsupported options:\n\na\nz\n\nSupported options:\n\nb"
    );
}

#[test]
fn creation_never_panics_on_hostile_options() {
    let alphabet: Vec<&str> = vec![
        "connector",
        "format",
        "key.format",
        "value.format",
        "target",
        "buffer-size",
        "password",
        "test-connector",
        "test-format",
        "test",
        "FAIL",
        "",
        ".",
        "'",
        "é",
        "😀",
        "#",
        "scan.watermark.alignment.group",
        "scan.watermark.idle-timeout",
        "1min",
        "-1",
        "key.test-format.delimiter",
        "value.test-format.delimiter",
        "properties.a",
        "conflicting",
        "sink-only",
        "source-only",
        "99999999999999999999",
    ];
    let registry = factory_mocks::registry();
    let schema = schema();
    let mut state = 0x0123_4567_89ab_cdef_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as usize
    };
    for _ in 0..20_000 {
        let mut options = BTreeMap::new();
        for _ in 0..(next() % 8) {
            options.insert(
                alphabet[next() % alphabet.len()].to_owned(),
                alphabet[next() % alphabet.len()].to_owned(),
            );
        }
        let table = ResolvedCatalogTable::new(schema.clone(), options);
        let _ = create_dynamic_table_source(
            None,
            factory_util_identifier(),
            table.clone(),
            Arc::new(Configuration::new()),
            registry.clone(),
            false,
        );
        let _ = create_dynamic_table_sink(
            None,
            factory_util_identifier(),
            table,
            Arc::new(Configuration::new()),
            registry.clone(),
            false,
        );
    }
}

fn factory_util_identifier() -> ObjectIdentifier {
    let _ = factory_util::PROPERTY_VERSION.key();
    factory_mocks::identifier()
}

#[test]
fn an_update_interval_alone_requires_the_alignment_group_and_drift() {
    let mut options = all_options();
    options.insert(
        "scan.watermark.alignment.update-interval".into(),
        "5s".into(),
    );
    let error = create_table_source(&schema(), options).err().unwrap();
    assert!(
        any_cause_contains(
            &error,
            "Error configuring watermark for 'test-connector', 'scan.watermark.alignment.group' and 'scan.watermark.alignment.max-drift' must be set when configuring watermark alignment"
        ),
        "{error:#?}"
    );
}

#[test]
fn the_listed_table_options_are_sorted_like_java_strings() {
    // U+FFFF sorts before U+1F600 in UTF-8 but after it in UTF-16.
    let mut options = BTreeMap::new();
    options.insert("\u{ffff}".to_owned(), "1".to_owned());
    options.insert("\u{1F600}".to_owned(), "2".to_owned());
    options.insert("a'b".to_owned(), "it's".to_owned());
    let error = create_table_source(&schema(), options).err().unwrap();
    assert!(
        error
            .to_string()
            .ends_with("'a''b'='it''s'\n'\u{1F600}'='2'\n'\u{ffff}'='1'"),
        "{error}"
    );
}

#[test]
fn an_unknown_connector_reports_the_discovery_failure() {
    let error = create_table_source(
        &schema(),
        BTreeMap::from([("connector".to_owned(), "no-such-connector".to_owned())]),
    )
    .err()
    .unwrap();
    assert_eq!(
        error.source().unwrap().to_string(),
        "Cannot discover a connector using option: 'connector'='no-such-connector'"
    );
}

#[test]
fn identifiers_match_exactly() {
    let found = |names: &[&str]| -> Vec<(String, &'static str, usize)> {
        names
            .iter()
            .enumerate()
            .map(|(i, n)| ((*n).to_owned(), "t", i))
            .collect()
    };
    assert_eq!(
        factory_util::discover_among("I", "test", found(&["Test", "TEST", "test "]))
            .unwrap_err()
            .to_string(),
        "Could not find any factory for identifier 'test' that implements 'I' in the factory registry.\n\n\
         Available factory identifiers are:\n\nTEST\nTest\ntest "
    );
    assert_eq!(
        factory_util::discover_among("I", "Test", found(&["Test", "test"])).unwrap(),
        0
    );
    let named = vec![
        ("x".to_owned(), "zeta", 0),
        ("x".to_owned(), "alpha", 1),
        ("y".to_owned(), "other", 2),
    ];
    assert_eq!(
        factory_util::discover_among("I", "x", named)
            .unwrap_err()
            .to_string(),
        "Multiple factories for identifier 'x' that implement 'I' found in the factory registry.\n\n\
         Ambiguous factory classes are:\n\nalpha\nzeta"
    );
    assert_eq!(
        factory_util::discover_among("I", "x", Vec::<(String, &'static str, usize)>::new())
            .unwrap_err()
            .to_string(),
        "Could not find any factories that implement 'I' in the factory registry."
    );
}
