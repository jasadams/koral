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
// Modified for Koral from the flink-table-common factory, source, sink and format
// interfaces at c48b1f1746dfd8d38858fd35468f5ab90797513d. Their fixtures record the
// arguments they receive and the tests assert them.

use arrow_schema::{DataType as ArrowType, Field, Schema};
use koral_connector_api::config::{Configuration, ReadableConfig};
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::source::{
    Boundedness, Source, SourceError, SourceReader, SourceReaderContext, SourceSplit,
    SplitEnumerator, SplitEnumeratorContext,
};
use koral_connector_api::{RowKind, Sink};
use koral_table_factory::catalog::DataType;
use koral_table_factory::connector::format::{DecodingFormat, EncodingFormat, Format};
use koral_table_factory::connector::sink::{
    DynamicTableSink, DynamicTableSinkContext, SinkRuntimeProvider, SinkV2Provider,
};
use koral_table_factory::connector::source::{
    DynamicTableSource, DynamicTableSourceContext, ErasedSource, ScanContext, ScanRuntimeProvider,
    ScanTableSource, SourceProvider,
};
use koral_table_factory::factories::{
    DecodingFormatFactory, DynamicTableFactory, DynamicTableFactoryContext,
    DynamicTableSinkFactory, DynamicTableSourceFactory, EncodingFormatFactory, Factory,
    FormatFactory,
};
use koral_table_factory::{
    ChangelogMode, FactoryKind, FactoryRegistry, ObjectIdentifier, OptionRef, ResolvedCatalogTable,
    ValidationException, erase,
};
use koral_types::{BoundSchema, ChangeBatch, FieldId};
use std::any::Any;
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

fn schema() -> DataType {
    let arrow = Arc::new(Schema::new(vec![
        Field::new("a", ArrowType::Int32, false),
        Field::new("b", ArrowType::Utf8, true),
    ]));
    Arc::new(BoundSchema::new(arrow, vec![FieldId(1), FieldId(2)]).unwrap())
}

fn table() -> ResolvedCatalogTable {
    ResolvedCatalogTable::new(
        schema(),
        BTreeMap::from([("connector".to_owned(), "test".to_owned())]),
    )
}

struct FakeContext {
    identifier: ObjectIdentifier,
    table: ResolvedCatalogTable,
    configuration: Configuration,
    registry: FactoryRegistry,
}

impl DynamicTableFactoryContext for FakeContext {
    fn object_identifier(&self) -> &ObjectIdentifier {
        &self.identifier
    }
    fn catalog_table(&self) -> &ResolvedCatalogTable {
        &self.table
    }
    fn configuration(&self) -> &dyn ReadableConfig {
        &self.configuration
    }
    fn factory_registry(&self) -> &FactoryRegistry {
        &self.registry
    }
    fn is_temporary(&self) -> bool {
        true
    }
}

fn context(table: ResolvedCatalogTable, registry: FactoryRegistry) -> FakeContext {
    FakeContext {
        identifier: ObjectIdentifier::of("c", "d", "t"),
        table,
        configuration: Configuration::new(),
        registry,
    }
}

// ---- a source and a sink ----

#[derive(Debug)]
struct Seen {
    identifier: String,
    options: BTreeMap<String, String>,
    temporary: bool,
}

struct TestSource {
    mode: ChangelogMode,
}

impl DynamicTableSource for TestSource {
    fn copy(&self) -> Box<dyn DynamicTableSource> {
        Box::new(TestSource {
            mode: self.mode.clone(),
        })
    }
    fn as_summary_string(&self) -> String {
        "TestSource".to_owned()
    }
    fn as_scan_table_source(&self) -> Option<&dyn ScanTableSource> {
        Some(self)
    }
}

struct Bounded(bool);

impl ScanRuntimeProvider for Bounded {
    fn is_bounded(&self) -> bool {
        self.0
    }
}

impl ScanTableSource for TestSource {
    fn changelog_mode(&self) -> ChangelogMode {
        self.mode.clone()
    }
    fn scan_runtime_provider(&self, _context: &dyn ScanContext) -> Box<dyn ScanRuntimeProvider> {
        Box::new(Bounded(true))
    }
}

struct TestSink;

impl DynamicTableSink for TestSink {
    fn changelog_mode(&self, requested_mode: &ChangelogMode) -> ChangelogMode {
        requested_mode.clone()
    }
    fn sink_runtime_provider(
        &self,
        context: &dyn DynamicTableSinkContext,
    ) -> Box<dyn SinkRuntimeProvider> {
        assert!(context.is_bounded());
        struct Plain;
        impl SinkRuntimeProvider for Plain {}
        Box::new(Plain)
    }
    fn copy(&self) -> Box<dyn DynamicTableSink> {
        Box::new(TestSink)
    }
    fn as_summary_string(&self) -> String {
        "TestSink".to_owned()
    }
}

struct Contexts;
impl DynamicTableSourceContext for Contexts {}
impl ScanContext for Contexts {}
impl DynamicTableSinkContext for Contexts {
    fn is_bounded(&self) -> bool {
        true
    }
}

// ---- a table factory implementing both the source and the sink interface ----

struct TableFactory {
    seen: Mutex<Vec<Seen>>,
}

impl Factory for TableFactory {
    fn factory_identifier(&self) -> &str {
        "test"
    }
    fn required_options(&self) -> Vec<OptionRef> {
        use koral_connector_api::config::ConfigOptions;
        vec![erase(
            ConfigOptions::key("target")
                .string_type()
                .no_default_value(),
        )]
    }
    fn optional_options(&self) -> Vec<OptionRef> {
        use koral_connector_api::config::ConfigOptions;
        vec![erase(
            ConfigOptions::key("buffer").int_type().default_value(4),
        )]
    }
}

impl DynamicTableFactory for TableFactory {}

impl DynamicTableSourceFactory for TableFactory {
    fn create_dynamic_table_source(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
        self.seen.lock().unwrap().push(Seen {
            identifier: context.object_identifier().to_string(),
            options: context.catalog_table().options().clone(),
            temporary: context.is_temporary(),
        });
        Ok(Box::new(TestSource {
            mode: ChangelogMode::insert_only(),
        }))
    }
}

impl DynamicTableSinkFactory for TableFactory {
    fn create_dynamic_table_sink(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
        self.seen.lock().unwrap().push(Seen {
            identifier: format!("sink:{}", context.object_identifier()),
            options: context.catalog_table().options().clone(),
            temporary: context.is_temporary(),
        });
        Err(ValidationException::new("sink creation failed"))
    }
}

#[test]
fn the_factory_receives_the_context_and_options_are_declared() {
    let factory = Arc::new(TableFactory {
        seen: Mutex::new(Vec::new()),
    });
    let ctx = context(table(), FactoryRegistry::new());
    let source = factory.create_dynamic_table_source(&ctx).unwrap();
    assert_eq!(source.as_summary_string(), "TestSource");
    {
        let seen = factory.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].identifier, "`c`.`d`.`t`");
        assert_eq!(
            seen[0].options,
            BTreeMap::from([("connector".to_owned(), "test".to_owned())])
        );
        assert!(seen[0].temporary);
    }
    assert_eq!(factory.factory_identifier(), "test");
    let required: Vec<String> = factory
        .required_options()
        .iter()
        .map(|o| o.key().to_owned())
        .collect();
    let optional: Vec<String> = factory
        .optional_options()
        .iter()
        .map(|o| o.key().to_owned())
        .collect();
    assert_eq!(
        (required, optional),
        (vec!["target".to_owned()], vec!["buffer".to_owned()])
    );
    assert!(!factory.required_options()[0].has_default_value());
    assert!(factory.optional_options()[0].has_default_value());
    assert!(DynamicTableFactory::forward_options(&*factory).is_empty());
    assert_eq!(
        factory
            .create_dynamic_table_sink(&ctx)
            .err()
            .unwrap()
            .to_string(),
        "sink creation failed"
    );
    let seen = factory.seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1].identifier, "sink:`c`.`d`.`t`");
    assert!(seen[1].temporary);
}

#[test]
fn option_handles_validate_values_like_get() {
    let factory = TableFactory {
        seen: Mutex::new(Vec::new()),
    };
    let buffer = &factory.optional_options()[0];
    let mut configuration = Configuration::new();
    assert!(buffer.validate_value(&configuration).is_ok());
    configuration.set_string("buffer", "many");
    assert_eq!(
        buffer
            .validate_value(&configuration)
            .unwrap_err()
            .to_string(),
        "Could not parse value 'many' for key 'buffer'."
    );
    configuration.set_string("buffer", "12");
    assert!(buffer.validate_value(&configuration).is_ok());
}

#[test]
fn context_defaults_derive_from_the_catalog_table() {
    let with_key = table()
        .with_primary_key(["b", "missing", "a"])
        .with_partition_keys(["a"]);
    let ctx = context(with_key, FactoryRegistry::new());
    assert!(Arc::ptr_eq(
        &ctx.physical_row_data_type(),
        ctx.catalog_table().schema()
    ));
    assert_eq!(ctx.primary_key_indexes(), [1, -1, 0]);
    assert_eq!(ctx.catalog_table().primary_key(), ["b", "missing", "a"]);
    assert_eq!(ctx.catalog_table().partition_keys(), ["a"]);
    assert!(
        context(table(), FactoryRegistry::new())
            .primary_key_indexes()
            .is_empty()
    );
}

#[test]
fn scan_source_declares_changelog_mode_and_provider() {
    let source = TestSource {
        mode: ChangelogMode::upsert(),
    };
    let scan = source.as_scan_table_source().unwrap();
    assert_eq!(scan.changelog_mode(), ChangelogMode::upsert());
    assert!(scan.scan_runtime_provider(&Contexts).is_bounded());
    assert!(
        scan.scan_runtime_provider(&Contexts)
            .as_source_provider()
            .is_none()
    );
    let copy = source.copy();
    assert_eq!(
        copy.as_scan_table_source().unwrap().changelog_mode(),
        ChangelogMode::upsert()
    );
    let sink = TestSink;
    assert_eq!(
        sink.changelog_mode(&ChangelogMode::all()),
        ChangelogMode::all()
    );
    assert!(
        sink.sink_runtime_provider(&Contexts)
            .as_sink_v2_provider()
            .is_none()
    );
    assert_eq!(sink.copy().as_summary_string(), "TestSink");
}

// ---- SourceProvider over a Source of change batches ----

#[derive(Clone)]
struct Split;
impl SourceSplit for Split {
    fn split_id(&self) -> &str {
        "s"
    }
}

struct Serializer;
impl SimpleVersionedSerializer<Split> for Serializer {
    fn version(&self) -> i32 {
        1
    }
    fn serialize(&self, _value: &Split) -> io::Result<Vec<u8>> {
        Ok(Vec::new())
    }
    fn deserialize(&self, _version: i32, _bytes: &[u8]) -> io::Result<Split> {
        Ok(Split)
    }
}
impl SimpleVersionedSerializer<()> for Serializer {
    fn version(&self) -> i32 {
        1
    }
    fn serialize(&self, _value: &()) -> io::Result<Vec<u8>> {
        Ok(Vec::new())
    }
    fn deserialize(&self, _version: i32, _bytes: &[u8]) -> io::Result<()> {
        Ok(())
    }
}

struct Enumerator;
impl SplitEnumerator<Split, ()> for Enumerator {
    fn handle_split_request(&mut self, _subtask_id: usize, _requester_hostname: Option<&str>) {}
    fn add_splits_back(&mut self, _splits: Vec<Split>, _subtask_id: usize) {}
    fn add_reader(&mut self, _subtask_id: usize) {}
    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Result<(), SourceError> {
        Ok(())
    }
    fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct BatchSource {
    boundedness: Boundedness,
    name: &'static str,
}

impl Source for BatchSource {
    type Record = ChangeBatch;
    type Split = Split;
    type EnumCheckpoint = ();

    fn boundedness(&self) -> Boundedness {
        self.boundedness
    }
    fn create_enumerator(
        &self,
        _context: Arc<dyn SplitEnumeratorContext<Split>>,
    ) -> Result<Box<dyn SplitEnumerator<Split, ()>>, SourceError> {
        Ok(Box::new(Enumerator))
    }
    fn restore_enumerator(
        &self,
        _context: Arc<dyn SplitEnumeratorContext<Split>>,
        _checkpoint: (),
    ) -> Result<Box<dyn SplitEnumerator<Split, ()>>, SourceError> {
        Ok(Box::new(Enumerator))
    }
    fn create_reader(
        &self,
        _context: Rc<dyn SourceReaderContext>,
    ) -> Result<Box<dyn SourceReader<ChangeBatch, Split>>, SourceError> {
        Err(io::Error::other("no reader").into())
    }
    fn split_serializer(&self) -> Arc<dyn SimpleVersionedSerializer<Split> + Send + Sync> {
        Arc::new(Serializer)
    }
    fn enumerator_checkpoint_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<()> + Send + Sync> {
        Arc::new(Serializer)
    }
}

#[test]
fn source_provider_wraps_the_source_and_reports_boundedness() {
    for (boundedness, bounded) in [
        (Boundedness::Bounded, true),
        (Boundedness::ContinuousUnbounded, false),
    ] {
        let provider = <dyn SourceProvider>::of(BatchSource {
            boundedness,
            name: "wrapped",
        });
        assert_eq!(provider.is_bounded(), bounded);
        assert!(provider.as_source_provider().is_some());
        let source = provider.create_source();
        assert_eq!(source.boundedness(), boundedness);
        let concrete = source.as_any().downcast_ref::<BatchSource>().unwrap();
        assert_eq!(concrete.name, "wrapped");
        // Every call returns the same source.
        assert!(Arc::ptr_eq(&source, &provider.create_source()));
        let erased: &dyn ErasedSource = &*source;
        assert!(erased.as_any().is::<BatchSource>());
        assert!(!(erased.as_any() as &dyn Any).is::<u8>());
    }
}

#[test]
fn typed_source_accessor_recovers_the_shared_concrete_source() {
    let provider = <dyn SourceProvider>::of(BatchSource {
        boundedness: Boundedness::Bounded,
        name: "typed",
    });
    let erased = provider.create_source();
    let typed: Arc<BatchSource> = <dyn ErasedSource>::downcast::<BatchSource>(Arc::clone(&erased))
        .expect("the concrete source");
    assert_eq!(typed.name, "typed");
    // The same allocation as the provider's source, not a copy.
    assert!(std::ptr::eq(
        Arc::as_ptr(&typed) as *const u8,
        Arc::as_ptr(&provider.create_source()) as *const u8
    ));
    // The typed handle is one more owner of the source.
    assert_eq!(Arc::strong_count(&typed), 3);
    // A different type is refused and leaves the caller's handle untouched.
    assert!(<dyn ErasedSource>::downcast::<u8>(Arc::clone(&erased)).is_none());
    assert_eq!(erased.boundedness(), Boundedness::Bounded);
    // The provider's own convenience accessor.
    let via_provider = provider.typed_source::<BatchSource>().unwrap();
    assert!(Arc::ptr_eq(&via_provider, &typed));
    assert!(provider.typed_source::<u8>().is_none());
    // The borrowed view a scan runtime provider hands out has the accessor too.
    let scan: Box<dyn ScanRuntimeProvider> = Box::new(Arc::clone(&provider));
    let view = scan.as_source_provider().unwrap();
    assert!(Arc::ptr_eq(
        &view.typed_source::<BatchSource>().unwrap(),
        &typed
    ));
    assert!(view.typed_source::<u8>().is_none());
}

// ---- SinkV2Provider ----

struct NoopSink;
impl Sink for NoopSink {
    fn create_writer(
        &self,
        _init: koral_connector_api::WriterInit,
        _processing_time_service: std::rc::Rc<dyn koral_connector_api::ProcessingTimeService>,
    ) -> Result<Box<dyn koral_connector_api::SinkWriter>, koral_connector_api::SinkError> {
        Err(io::Error::other("no writer").into())
    }
    fn create_committer(
        &self,
        _init: koral_connector_api::CommitterInit,
    ) -> Result<Option<Box<dyn koral_connector_api::Committer>>, koral_connector_api::SinkError>
    {
        Ok(None)
    }
}

#[test]
fn sink_provider_wraps_the_sink() {
    let sink: Arc<dyn Sink> = Arc::new(NoopSink);
    let provider = <dyn SinkV2Provider>::of(Arc::clone(&sink));
    assert!(Arc::ptr_eq(&provider.create_sink(), &sink));
    assert!(provider.additional_metric_variables().is_empty());
    assert!(provider.as_sink_v2_provider().is_some());
}

// ---- formats ----

struct TestFormat {
    mode: ChangelogMode,
    decoded: Mutex<Vec<usize>>,
}

impl Format for TestFormat {
    fn changelog_mode(&self) -> ChangelogMode {
        self.mode.clone()
    }
}

impl DecodingFormat<String> for TestFormat {
    fn create_runtime_decoder(
        &self,
        _context: &dyn DynamicTableSourceContext,
        physical_data_type: &DataType,
    ) -> String {
        self.decoded
            .lock()
            .unwrap()
            .push(physical_data_type.arrow().fields().len());
        "decoder".to_owned()
    }
}

impl EncodingFormat<String> for TestFormat {
    fn create_runtime_encoder(
        &self,
        context: &dyn DynamicTableSinkContext,
        _physical_data_type: &DataType,
    ) -> String {
        format!("encoder:{}", context.is_bounded())
    }
}

struct FormatFactoryFixture {
    options: Mutex<Vec<BTreeMap<String, String>>>,
    encoding_options: Mutex<Vec<BTreeMap<String, String>>>,
}

impl Factory for FormatFactoryFixture {
    fn factory_identifier(&self) -> &str {
        "fmt"
    }
    fn required_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
    fn optional_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
}

impl FormatFactory for FormatFactoryFixture {}

impl DecodingFormatFactory<String> for FormatFactoryFixture {
    fn create_decoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn DecodingFormat<String>>, ValidationException> {
        self.options
            .lock()
            .unwrap()
            .push(format_options.to_map().into_iter().collect());
        Ok(Arc::new(TestFormat {
            mode: ChangelogMode::insert_only(),
            decoded: Mutex::new(Vec::new()),
        }))
    }
}

impl EncodingFormatFactory<String> for FormatFactoryFixture {
    fn create_encoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn EncodingFormat<String>>, ValidationException> {
        self.encoding_options
            .lock()
            .unwrap()
            .push(format_options.to_map().into_iter().collect());
        Err(ValidationException::new("no encoder"))
    }
}

#[test]
fn format_factories_pass_the_format_options_and_formats_get_the_row_type() {
    let factory = FormatFactoryFixture {
        options: Mutex::new(Vec::new()),
        encoding_options: Mutex::new(Vec::new()),
    };
    let ctx = context(table(), FactoryRegistry::new());
    let mut options = Configuration::new();
    options.set_string("delimiter", ";");
    let format = factory.create_decoding_format(&ctx, &options).unwrap();
    assert_eq!(
        *factory.options.lock().unwrap(),
        [BTreeMap::from([("delimiter".to_owned(), ";".to_owned())])]
    );
    assert_eq!(format.changelog_mode(), ChangelogMode::insert_only());
    assert!(format.changelog_mode().contains(RowKind::Insert));
    assert_eq!(
        format.create_runtime_decoder(&Contexts, ctx.catalog_table().schema()),
        "decoder"
    );
    let recorded: &dyn Any = &*format;
    assert_eq!(
        *recorded
            .downcast_ref::<TestFormat>()
            .unwrap()
            .decoded
            .lock()
            .unwrap(),
        [2]
    );
    assert!(FormatFactory::forward_options(&factory).is_empty());
    assert_eq!(
        factory
            .create_encoding_format(&ctx, &options)
            .err()
            .unwrap()
            .to_string(),
        "no encoder"
    );
    assert_eq!(
        *factory.encoding_options.lock().unwrap(),
        [BTreeMap::from([("delimiter".to_owned(), ";".to_owned())])]
    );
    let encoder = TestFormat {
        mode: ChangelogMode::all(),
        decoded: Mutex::new(Vec::new()),
    };
    assert_eq!(
        encoder.create_runtime_encoder(&Contexts, &schema()),
        "encoder:true"
    );
}

// ---- the registry ----

#[test]
fn the_registry_keeps_registration_order_and_kinds() {
    let table_factory = Arc::new(TableFactory {
        seen: Mutex::new(Vec::new()),
    });
    let format_factory = Arc::new(FormatFactoryFixture {
        options: Mutex::new(Vec::new()),
        encoding_options: Mutex::new(Vec::new()),
    });
    let mut registry = FactoryRegistry::new();
    assert!(registry.is_empty());
    registry.register_source_factory(table_factory.clone());
    registry.register_decoding_format_factory::<String, _>(format_factory.clone());
    registry.register_sink_factory(table_factory.clone());
    registry.register_encoding_format_factory::<String, _>(format_factory.clone());
    assert_eq!(registry.len(), 4);
    let entries = registry.entries();
    let kinds: Vec<(FactoryKind, String)> = entries
        .iter()
        .map(|entry| (entry.kind(), entry.identifier().to_owned()))
        .collect();
    assert_eq!(
        kinds,
        [
            (FactoryKind::DynamicTableSource, "test".to_owned()),
            (FactoryKind::DecodingFormat, "fmt".to_owned()),
            (FactoryKind::DynamicTableSink, "test".to_owned()),
            (FactoryKind::EncodingFormat, "fmt".to_owned()),
        ]
    );
    // The registered type name stands in for Flink's factory class name.
    assert!(
        entries[0].type_name().ends_with("::TableFactory"),
        "{}",
        entries[0].type_name()
    );
    assert!(entries[1].type_name().ends_with("::FormatFactoryFixture"));
    assert_eq!(entries[0].factory().factory_identifier(), "test");
    let sources = registry.source_factories();
    assert_eq!(sources[0].type_name(), entries[0].type_name());
    assert_eq!(sources[0].factory().factory_identifier(), "test");
    assert_eq!(registry.source_factories().len(), 1);
    assert_eq!(registry.sink_factories().len(), 1);
    assert_eq!(registry.decoding_format_factories::<String>().len(), 1);
    assert_eq!(registry.encoding_format_factories::<String>().len(), 1);
    // Decoder types are distinguished.
    assert!(registry.decoding_format_factories::<u8>().is_empty());
    assert!(registry.encoding_format_factories::<u8>().is_empty());
    assert_eq!(
        format!("{registry:?}"),
        r#"[(DynamicTableSource, "test"), (DecodingFormat, "fmt"), (DynamicTableSink, "test"), (EncodingFormat, "fmt")]"#
    );
}

#[test]
fn the_context_carries_the_registry() {
    let table_factory = Arc::new(TableFactory {
        seen: Mutex::new(Vec::new()),
    });
    let mut registry = FactoryRegistry::new();
    registry.register_source_factory(table_factory);
    let ctx = context(table(), registry);
    assert_eq!(ctx.factory_registry().source_factories().len(), 1);
    let found = ctx.factory_registry().source_factories().remove(0);
    assert!(found.factory().create_dynamic_table_source(&ctx).is_ok());
}

#[test]
fn duplicate_identifiers_are_all_kept_with_their_type_names() {
    struct Other(TableFactory);
    impl Factory for Other {
        fn factory_identifier(&self) -> &str {
            self.0.factory_identifier()
        }
        fn required_options(&self) -> Vec<OptionRef> {
            Vec::new()
        }
        fn optional_options(&self) -> Vec<OptionRef> {
            Vec::new()
        }
    }
    impl DynamicTableFactory for Other {}
    impl DynamicTableSourceFactory for Other {
        fn create_dynamic_table_source(
            &self,
            context: &dyn DynamicTableFactoryContext,
        ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
            self.0.create_dynamic_table_source(context)
        }
    }
    let mut registry = FactoryRegistry::new();
    registry.register_source_factory(Arc::new(TableFactory {
        seen: Mutex::new(Vec::new()),
    }));
    registry.register_source_factory(Arc::new(Other(TableFactory {
        seen: Mutex::new(Vec::new()),
    })));
    let found = registry.source_factories();
    assert_eq!(found.len(), 2);
    assert!(
        found
            .iter()
            .all(|f| f.factory().factory_identifier() == "test")
    );
    assert!(found[0].type_name().ends_with("::TableFactory"));
    assert!(found[1].type_name().ends_with("::Other"));
}

// A provider built by the helpers must be usable where the parent trait is expected.
struct ProviderSource;

impl DynamicTableSource for ProviderSource {
    fn copy(&self) -> Box<dyn DynamicTableSource> {
        Box::new(ProviderSource)
    }
    fn as_summary_string(&self) -> String {
        "ProviderSource".to_owned()
    }
    fn as_scan_table_source(&self) -> Option<&dyn ScanTableSource> {
        Some(self)
    }
}

impl ScanTableSource for ProviderSource {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
    fn scan_runtime_provider(&self, _context: &dyn ScanContext) -> Box<dyn ScanRuntimeProvider> {
        Box::new(<dyn SourceProvider>::of(BatchSource {
            boundedness: Boundedness::Bounded,
            name: "from-scan",
        }))
    }
}

struct ProviderSink;

impl DynamicTableSink for ProviderSink {
    fn changelog_mode(&self, requested_mode: &ChangelogMode) -> ChangelogMode {
        requested_mode.clone()
    }
    fn sink_runtime_provider(
        &self,
        _context: &dyn DynamicTableSinkContext,
    ) -> Box<dyn SinkRuntimeProvider> {
        Box::new(<dyn SinkV2Provider>::of(Arc::new(NoopSink)))
    }
    fn copy(&self) -> Box<dyn DynamicTableSink> {
        Box::new(ProviderSink)
    }
    fn as_summary_string(&self) -> String {
        "ProviderSink".to_owned()
    }
}

#[test]
fn helper_providers_are_returned_through_the_parent_trait() {
    let provider = ProviderSource.scan_runtime_provider(&Contexts);
    assert!(provider.is_bounded());
    let source_provider = provider.as_source_provider().unwrap();
    let source = source_provider.create_source();
    assert_eq!(
        source.as_any().downcast_ref::<BatchSource>().unwrap().name,
        "from-scan"
    );

    let sink_provider = ProviderSink.sink_runtime_provider(&Contexts);
    let v2 = sink_provider.as_sink_v2_provider().unwrap();
    assert!(
        v2.create_sink()
            .create_committer(koral_connector_api::CommitterInit {
                restored_checkpoint: None
            })
            .unwrap()
            .is_none()
    );
}

#[test]
fn validation_exceptions_keep_their_message_and_cause() {
    use std::error::Error;
    let plain = ValidationException::new("bad option");
    assert_eq!(plain.to_string(), "bad option");
    assert_eq!(plain.message(), "bad option");
    assert!(plain.source().is_none());
    let caused = ValidationException::with_cause("wrapped", io::Error::other("root cause"));
    assert_eq!(caused.to_string(), "wrapped");
    assert_eq!(caused.source().unwrap().to_string(), "root cause");
    let table =
        koral_table_factory::TableException::with_cause("t", ValidationException::new("inner"));
    assert_eq!(table.source().unwrap().to_string(), "inner");
    assert!(
        koral_table_factory::TableException::new("t")
            .source()
            .is_none()
    );
}

#[test]
fn option_handles_expose_keys_fallbacks_defaults_and_prefix_maps() {
    use koral_connector_api::config::ConfigOptions;
    let with_fallbacks = erase(
        ConfigOptions::key("main")
            .string_type()
            .no_default_value()
            .with_fallback_keys(["fb1"])
            .with_deprecated_keys(["old"]),
    );
    assert_eq!(with_fallbacks.key(), "main");
    let keys: Vec<(String, bool)> = with_fallbacks
        .fallback_keys()
        .iter()
        .map(|k| (k.key().to_owned(), k.is_deprecated()))
        .collect();
    assert_eq!(keys, [("fb1".to_owned(), false), ("old".to_owned(), true)]);
    assert!(!with_fallbacks.has_default_value());
    assert!(!with_fallbacks.can_be_prefix_map());
    let map = erase(ConfigOptions::key("props").map_type().no_default_value());
    assert!(map.can_be_prefix_map());
    assert!(map.fallback_keys().is_empty());
    let list_of_maps = erase(
        ConfigOptions::key("lm")
            .map_type()
            .as_list()
            .no_default_value(),
    );
    assert!(!list_of_maps.can_be_prefix_map());
    let mut configuration = Configuration::new();
    configuration.set_string("props.a", "1");
    assert!(map.validate_value(&configuration).is_ok());
}

#[test]
fn the_catalog_table_debug_hides_sensitive_option_values() {
    let table = ResolvedCatalogTable::new(
        schema(),
        BTreeMap::from([
            ("password".to_owned(), "hunter2".to_owned()),
            ("path".to_owned(), "/tmp/x".to_owned()),
        ]),
    );
    let text = format!("{table:?}");
    assert!(!text.contains("hunter2"), "{text}");
    assert!(
        text.contains(r#"{"password": "******", "path": "/tmp/x"}"#),
        "{text}"
    );
}
