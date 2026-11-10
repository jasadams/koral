//! The composition root: which connectors exist and the frozen registry a script is bound
//! against.
//!
//! Registration is explicit, validated and frozen before any job runs. A connector is its table
//! factory (in the [`FactoryRegistry`]) and its [`ConnectorDefinition`] (identifier, versions and
//! the roles it serves). How the connector runs needs no registration: a source runs through
//! `SourceProvider` and the erased source, a sink through `SinkV2Provider` and
//! `SupportsCommitter`, as the table planner runs them. Adding a connector changes only these
//! registrations and its own crate; the runner has no connector-specific branch.

use crate::error::RunError;
use crate::runner::{self, JobConfig, JobReport, StopHandle};
use koral_connector_api::config::{Configuration, ReadableConfig};
use koral_plan::{BindingRegistry, BindingRegistryBuilder, ConnectorDefinition, PlanError};
use koral_sql::{JobPlan, Session};
use koral_table_factory::FactoryRegistry;
use std::sync::Arc;

/// Collects registrations; [`EngineBuilder::freeze`] validates them.
pub struct EngineBuilder {
    factories: FactoryRegistry,
    definitions: BindingRegistryBuilder,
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

    /// Declares a connector's identifier, versions and roles. Duplicates are refused.
    pub fn define(&mut self, definition: ConnectorDefinition) -> Result<&mut Self, PlanError> {
        self.definitions.define(definition)?;
        Ok(self)
    }

    /// Checks every definition against the factories and freezes the registry.
    pub fn freeze(self) -> Result<Engine, PlanError> {
        let registry = self.definitions.freeze(
            Arc::new(self.factories),
            Arc::new(Configuration::new()) as Arc<dyn ReadableConfig + Send + Sync>,
        )?;
        Ok(Engine {
            registry: Arc::new(registry),
            runtime: self.runtime,
        })
    }
}

/// A frozen set of connectors. It holds no job state: every run builds a new session, new
/// operators and a new attempt.
///
/// An engine that owns a runtime must be dropped outside an asynchronous context (Tokio refuses
/// to drop a runtime inside one); the registry goes first, the runtime last.
pub struct Engine {
    registry: Arc<BindingRegistry>,
    runtime: Option<tokio::runtime::Runtime>,
}

impl Engine {
    /// Parses and binds a one-job script.
    pub fn plan(&self, script: &str) -> Result<JobPlan, RunError> {
        Ok(Session::new(Arc::clone(&self.registry)).plan_job(script)?)
    }

    /// Enters the engine's runtime, if it has one, for the life of the guard.
    pub(crate) fn enter_runtime(&self) -> Option<tokio::runtime::EnterGuard<'_>> {
        self.runtime.as_ref().map(tokio::runtime::Runtime::enter)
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
