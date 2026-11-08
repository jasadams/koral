//! Independent test connectors built only from the public table factory interfaces.
#![allow(dead_code)]

use arrow_schema::{DataType, Field, Schema};
use koral_connector_api::config::{ConfigOption, ConfigOptions, Configuration};
use koral_plan::{
    BindingRegistry, BindingRegistryBuilder, ConnectorDefinition, ConnectorVersions,
    TableDeclaration,
};
use koral_table_factory::connector::sink::{
    DynamicTableSink, DynamicTableSinkContext, SinkRuntimeProvider,
};
use koral_table_factory::connector::source::{
    DynamicTableSource, ScanContext, ScanRuntimeProvider, ScanTableSource,
};
use koral_table_factory::factories::{
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory, Factory,
};
use koral_table_factory::factory_util::create_table_factory_helper;
use koral_table_factory::{
    ChangelogMode, FactoryRegistry, ObjectIdentifier, OptionRef, ValidationException, erase,
};
use koral_types::{BoundSchema, FieldId};
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

pub static PATH: LazyLock<ConfigOption<String>> =
    LazyLock::new(|| ConfigOptions::key("path").string_type().no_default_value());
pub static PASSWORD: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("password")
        .string_type()
        .no_default_value()
});

pub static SPECIAL: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
    ConfigOptions::key("special")
        .string_type()
        .no_default_value()
});

pub const V1: ConnectorVersions = ConnectorVersions {
    component: 1,
    capability: 2,
    layout: 3,
};

/// A source and sink factory whose created source produces `source_mode` and whose
/// created sink answers every request with `sink_mode`.
pub struct Connector {
    pub id: &'static str,
    pub source_mode: ChangelogMode,
    pub sink_mode: ChangelogMode,
    pub scan: bool,
}

impl Connector {
    pub fn new(id: &'static str, source: ChangelogMode, sink: ChangelogMode) -> Self {
        Self {
            id,
            source_mode: source,
            sink_mode: sink,
            scan: true,
        }
    }
}

struct Bounded;
impl ScanRuntimeProvider for Bounded {
    fn is_bounded(&self) -> bool {
        true
    }
}
struct Plain;
impl SinkRuntimeProvider for Plain {}

struct TestSource {
    mode: ChangelogMode,
    scan: bool,
    path: String,
}
impl DynamicTableSource for TestSource {
    fn copy(&self) -> Box<dyn DynamicTableSource> {
        Box::new(TestSource {
            mode: self.mode.clone(),
            scan: self.scan,
            path: self.path.clone(),
        })
    }
    fn as_summary_string(&self) -> String {
        format!("TestSource({})", self.path)
    }
    fn as_scan_table_source(&self) -> Option<&dyn ScanTableSource> {
        self.scan.then_some(self as &dyn ScanTableSource)
    }
}
impl ScanTableSource for TestSource {
    fn changelog_mode(&self) -> ChangelogMode {
        self.mode.clone()
    }
    fn scan_runtime_provider(&self, _: &dyn ScanContext) -> Box<dyn ScanRuntimeProvider> {
        Box::new(Bounded)
    }
}

struct TestSink {
    mode: ChangelogMode,
    path: String,
}
impl DynamicTableSink for TestSink {
    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        self.mode.clone()
    }
    fn sink_runtime_provider(
        &self,
        _: &dyn DynamicTableSinkContext,
    ) -> Box<dyn SinkRuntimeProvider> {
        Box::new(Plain)
    }
    fn copy(&self) -> Box<dyn DynamicTableSink> {
        Box::new(TestSink {
            mode: self.mode.clone(),
            path: self.path.clone(),
        })
    }
    fn as_summary_string(&self) -> String {
        format!("TestSink({})", self.path)
    }
}

fn path(
    factory: &Connector,
    context: &dyn DynamicTableFactoryContext,
) -> Result<String, ValidationException> {
    let helper = create_table_factory_helper(factory, context);
    helper.validate()?;
    helper
        .options()
        .get(&PATH)
        .map_err(|e| ValidationException::new(e.to_string()))?
        .ok_or_else(|| ValidationException::new("path is missing"))
}

impl DynamicTableSourceFactory for Connector {
    fn create_dynamic_table_source(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
        Ok(Box::new(TestSource {
            mode: self.source_mode.clone(),
            scan: self.scan,
            path: path(self, context)?,
        }))
    }
}
impl DynamicTableSinkFactory for Connector {
    fn create_dynamic_table_sink(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
        Ok(Box::new(TestSink {
            mode: self.sink_mode.clone(),
            path: path(self, context)?,
        }))
    }
}
impl Factory for Connector {
    fn factory_identifier(&self) -> &str {
        self.id
    }
    fn required_options(&self) -> Vec<OptionRef> {
        vec![erase(PATH.clone())]
    }
    fn optional_options(&self) -> Vec<OptionRef> {
        vec![erase(PASSWORD.clone()), erase(SPECIAL.clone())]
    }
}
impl DynamicTableFactory for Connector {}

pub fn fields(columns: &[(&str, DataType, bool)]) -> Arc<BoundSchema> {
    let arrow = Schema::new(
        columns
            .iter()
            .map(|(name, kind, nullable)| Field::new(*name, kind.clone(), *nullable))
            .collect::<Vec<_>>(),
    );
    let ids = (1..=columns.len() as u128).map(FieldId).collect();
    Arc::new(BoundSchema::new(Arc::new(arrow), ids).unwrap())
}

/// `id: Int64 NOT NULL, name: Utf8 NULL, amount: Float64 NULL`
pub fn people() -> Arc<BoundSchema> {
    fields(&[
        ("id", DataType::Int64, false),
        ("name", DataType::Utf8, true),
        ("amount", DataType::Float64, true),
    ])
}

pub fn options(connector: &str) -> BTreeMap<String, String> {
    [("connector", connector), ("path", "/data/in")]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

pub fn table(
    connector: &str,
    schema: Arc<BoundSchema>,
) -> Result<TableDeclaration, koral_plan::PlanError> {
    TableDeclaration::new(
        ObjectIdentifier::of("default", "default", "t"),
        schema,
        options(connector),
    )
}

pub fn factories(connectors: Vec<Connector>) -> Arc<FactoryRegistry> {
    let mut registry = FactoryRegistry::new();
    for connector in connectors {
        let connector = Arc::new(connector);
        registry.register_source_factory(connector.clone());
        registry.register_sink_factory(connector);
    }
    Arc::new(registry)
}

pub fn freeze(
    connectors: Vec<Connector>,
    definitions: Vec<ConnectorDefinition>,
) -> Result<BindingRegistry, koral_plan::PlanError> {
    let mut builder = BindingRegistryBuilder::new();
    for definition in definitions {
        builder.define(definition)?;
    }
    builder.freeze(factories(connectors), Arc::new(Configuration::new()))
}
