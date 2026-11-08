//! The typed plan boundary between the planner and the runtime.
//!
//! This crate holds types only: it parses no SQL and links no concrete connector.
//! It defines
//!
//! - the linear graph of one job, `source -> column projection -> sink`
//!   ([`LinearPlan`]), with a typed schema on every edge;
//! - the connector binding: a [`ConnectorDefinition`] registered by the composition
//!   root, frozen once against the [`FactoryRegistry`] into a [`BindingRegistry`], and
//!   resolved from a [`TableDeclaration`] into a [`SourceNode`] or [`SinkNode`] that
//!   carries its [`BindingIdentity`] (component, configuration, capability and layout
//!   versions) and the declared [`ChangelogMode`];
//! - the connector configuration and schema mapping seam: table options are validated
//!   by the table factory's Flink `ConfigOption` model, and a [`SchemaMapping`] names
//!   the external field of every column.
//!
//! Everything that can be wrong is refused when the value is built: an unknown or
//! duplicate binding, a version that differs from the registry's, a declared capability
//! the created source or sink does not have, a schema that does not line up across an
//! edge, and a source whose changes the sink does not accept. Nothing is looked up by
//! name per row.
#![forbid(unsafe_code)]

mod binding;
mod error;
mod graph;
mod schema;

pub use binding::{
    BindingIdentity, BindingRegistry, BindingRegistryBuilder, ConfigurationFingerprint,
    ConnectorDefinition, ConnectorRole, ConnectorVersions, SchemaFingerprint, SinkNode, SourceNode,
    TableDeclaration, VersionKind,
};
pub use error::PlanError;
pub use graph::{LinearPlan, PlanNode, sink_accepts};
pub use schema::{ColumnProjection, MappedColumn, SchemaMapping};
