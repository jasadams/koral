//! The composition root: which connectors exist, how their sources are driven, and the
//! frozen registry a script is bound against.
//!
//! Registration is explicit, validated and frozen before any job runs. A connector is its
//! table factory (in the [`FactoryRegistry`]), its [`ConnectorDefinition`] (versions and
//! change modes) and, if it is a source, how the typed source is recovered from the created
//! table source ([`EngineBuilder::source_runtime`]). Adding a connector changes only these
//! registrations and its own crate; the runner has no connector-specific branch.

use crate::error::RunError;
use crate::runner::{self, JobConfig, JobReport, StopHandle};
use crate::source_runtime::{SourceContext, SourceRuntime, TypedSourceRuntime};
use koral_connector_api::config::{Configuration, ReadableConfig};
use koral_connector_api::source::{Source, SourceSplit};
use koral_plan::{
    BindingRegistry, BindingRegistryBuilder, ConnectorDefinition, LinearPlan, PlanError, SourceNode,
};
use koral_sql::Session;
use koral_table_factory::FactoryRegistry;
use koral_table_factory::connector::source::{DynamicTableSourceContext, ScanContext};
use koral_types::Change;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Builds the source stage for one connector from the node the plan resolved.
pub type SourceBuilder = Box<
    dyn Fn(&SourceNode, &SourceContext) -> Result<Box<dyn SourceRuntime>, RunError> + Send + Sync,
>;

pub(crate) struct RunnerScanContext;
impl DynamicTableSourceContext for RunnerScanContext {}
impl ScanContext for RunnerScanContext {}

/// Collects registrations; [`EngineBuilder::freeze`] validates them.
pub struct EngineBuilder {
    factories: FactoryRegistry,
    definitions: BindingRegistryBuilder,
    sources: BTreeMap<String, SourceBuilder>,
    runtime: Option<tokio::runtime::Runtime>,
}

impl Default for EngineBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl EngineBuilder {
    pub fn new() -> Self {
        Self {
            factories: FactoryRegistry::new(),
            definitions: BindingRegistryBuilder::new(),
            sources: BTreeMap::new(),
            runtime: None,
        }
    }

    /// Hands the engine the Tokio runtime its connectors' sources run on. The engine keeps it
    /// for as long as it exists and enters it while a job runs, because a source's availability
    /// future is polled by the task thread (which is not a Tokio worker) and the timers in it need
    /// a runtime context. It is dropped with the engine, after any job the engine ran.
    pub fn runtime(&mut self, runtime: tokio::runtime::Runtime) -> &mut Self {
        self.runtime = Some(runtime);
        self
    }

    /// The table factories, to which a connector registers its source and sink factories.
    pub fn factories(&mut self) -> &mut FactoryRegistry {
        &mut self.factories
    }

    /// Declares a connector's identifier, versions and change modes. Duplicates are refused.
    pub fn define(&mut self, definition: ConnectorDefinition) -> Result<&mut Self, PlanError> {
        self.definitions.define(definition)?;
        Ok(self)
    }

    /// Declares that the table source created for `identifier` is a `S`, and how a job reads
    /// it. The source is recovered by downcasting the created table source's provider
    /// ([`koral_table_factory::connector::source::SourceProvider::typed_source`]); a source
    /// of another type fails the job's binding.
    pub fn source_runtime<S>(&mut self, identifier: &str) -> &mut Self
    where
        S: Source<Record = Change> + Send + Sync + 'static,
        S::Split: SourceSplit + Clone + PartialEq,
    {
        let name = identifier.to_owned();
        self.sources.insert(
            identifier.to_owned(),
            Box::new(move |node, context| {
                let binding = |reason| RunError::Binding {
                    identifier: name.clone(),
                    reason,
                };
                let scan = node
                    .source()
                    .as_scan_table_source()
                    .ok_or_else(|| binding("the source is not a scan source"))?;
                let provider = scan.scan_runtime_provider(&RunnerScanContext);
                let provider = provider
                    .as_source_provider()
                    .ok_or_else(|| binding("the source has no source provider"))?;
                let source = provider
                    .typed_source::<S>()
                    .ok_or_else(|| binding("the created source is not the registered type"))?;
                Ok(Box::new(TypedSourceRuntime::new(source, context)) as Box<dyn SourceRuntime>)
            }),
        );
        self
    }

    /// Checks every definition against the factories and freezes the registry.
    pub fn freeze(self) -> Result<Engine, PlanError> {
        let registry = self.definitions.freeze(
            Arc::new(self.factories),
            Arc::new(Configuration::new()) as Arc<dyn ReadableConfig + Send + Sync>,
        )?;
        Ok(Engine {
            registry: Arc::new(registry),
            sources: self.sources,
            runtime: self.runtime,
        })
    }
}

/// A frozen set of connectors. It holds no job state: every run builds a new session, new
/// operators and a new attempt.
///
/// An engine that owns a runtime must be dropped outside an asynchronous context (Tokio refuses
/// to drop a runtime inside one); the registry and sources go first, the runtime last.
pub struct Engine {
    registry: Arc<BindingRegistry>,
    sources: BTreeMap<String, SourceBuilder>,
    runtime: Option<tokio::runtime::Runtime>,
}

impl Engine {
    /// Parses and binds a one-job script.
    pub fn plan(&self, script: &str) -> Result<LinearPlan, RunError> {
        Ok(Session::new(Arc::clone(&self.registry)).plan_job(script)?)
    }

    /// Enters the engine's runtime, if it has one, for the life of the guard.
    pub(crate) fn enter_runtime(&self) -> Option<tokio::runtime::EnterGuard<'_>> {
        self.runtime.as_ref().map(tokio::runtime::Runtime::enter)
    }

    pub(crate) fn source_builder(&self, identifier: &str) -> Option<&SourceBuilder> {
        self.sources.get(identifier)
    }

    /// Plans `script` and runs it to the end of its bounded input, or until `stop` is
    /// requested. See [`runner::run`].
    pub fn run_script(
        &self,
        script: &str,
        config: &JobConfig,
        stop: &StopHandle,
    ) -> Result<JobReport, RunError> {
        let plan = self.plan(script)?;
        runner::run(self, &plan, config, stop)
    }
}
