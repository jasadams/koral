//! Independent test connectors built only from the public table factory interfaces.
#![allow(dead_code)]

use koral_connector_api::config::{ConfigOption, ConfigOptions, Configuration};
use koral_plan::{BindingRegistry, BindingRegistryBuilder, ConnectorDefinition, ConnectorVersions};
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
use koral_table_factory::{ChangelogMode, FactoryRegistry, OptionRef, ValidationException, erase};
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

pub fn freeze(
    connectors: Vec<Connector>,
    definitions: Vec<ConnectorDefinition>,
) -> Result<BindingRegistry, koral_plan::PlanError> {
    let mut registry = FactoryRegistry::new();
    for connector in connectors {
        let connector = Arc::new(connector);
        registry.register_source_factory(connector.clone());
        registry.register_sink_factory(connector);
    }
    let mut builder = BindingRegistryBuilder::new();
    for definition in definitions {
        builder.define(definition)?;
    }
    builder.freeze(Arc::new(registry), Arc::new(Configuration::new()))
}

/// Connector `c` serving both roles, with the given modes.
pub fn registry(source: ChangelogMode, sink: ChangelogMode) -> Arc<BindingRegistry> {
    Arc::new(
        freeze(
            vec![Connector::new("c", source, sink)],
            vec![ConnectorDefinition::source("c", V1).with_sink()],
        )
        .unwrap(),
    )
}

pub fn insert_only() -> Arc<BindingRegistry> {
    registry(ChangelogMode::insert_only(), ChangelogMode::insert_only())
}

/// The three operators of a source, projection, sink job.
pub trait Parts {
    fn source(&self) -> &koral_plan::SourceNode;
    fn projection(&self) -> &koral_plan::ColumnProjection;
    fn sink(&self) -> &koral_plan::SinkNode;
}

impl Parts for koral_sql::JobPlan {
    fn source(&self) -> &koral_plan::SourceNode {
        self.graph()
            .nodes()
            .iter()
            .find_map(|node| match node.binding() {
                koral_plan::OperatorBinding::Source(source) => Some(source),
                _ => None,
            })
            .expect("the plan has a source")
    }

    fn projection(&self) -> &koral_plan::ColumnProjection {
        self.graph()
            .nodes()
            .iter()
            .find_map(|node| match node.binding() {
                koral_plan::OperatorBinding::Projection(projection) => Some(projection),
                _ => None,
            })
            .expect("the plan has a projection")
    }

    fn sink(&self) -> &koral_plan::SinkNode {
        self.graph()
            .nodes()
            .iter()
            .find_map(|node| match node.binding() {
                koral_plan::OperatorBinding::Sink(sink) => Some(sink),
                _ => None,
            })
            .expect("the plan has a sink")
    }
}
