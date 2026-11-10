//! The typed plan boundary between the planner and the runtime.
//!
//! This crate holds types only: it parses no SQL and links no concrete connector.
//! It defines
//!
//! - the operator graph of a job ([`OperatorGraph`]): bound sources, Calcs (projection and
//!   filter over typed scalar expressions), watermark assigners and sinks, with a typed schema on
//!   every edge;
//! - the connector binding: a [`ConnectorDefinition`] registered by the composition
//!   root, frozen once against the [`FactoryRegistry`] into a [`BindingRegistry`], and
//!   resolved from a [`TableDeclaration`] into a [`SourceNode`] or [`SinkNode`] that
//!   carries its [`BindingIdentity`] (component, configuration, capability and layout
//!   versions) and, for a source, the change mode it answers;
//! - the connector configuration and schema mapping seam: table options are validated
//!   by the table factory's Flink `ConfigOption` model, and a [`SchemaMapping`] names
//!   the external field of every column.
//!
//! Everything that can be wrong is refused when the value is built: an unknown or
//! duplicate binding, a version that differs from the registry's, a schema that does not
//! line up across an edge, and an operator that nothing reads. The change modes across the
//! edges are inferred by `koral-sql`. Nothing is looked up by name per row.
#![forbid(unsafe_code)]

mod binding;
mod calc;
mod error;
mod expr;
mod graph;
mod schema;

pub use binding::{
    BindingIdentity, BindingRegistry, BindingRegistryBuilder, ConfigurationFingerprint,
    ConnectorDefinition, ConnectorRole, ConnectorVersions, SchemaFingerprint, SinkNode, SourceNode,
    TableDeclaration, VersionKind,
};
pub use calc::{CalcNode, ProjectedColumn, WatermarkAssignerNode};
pub use error::PlanError;
pub use expr::{Expr, ExprKind, Function, Literal, TrimMode};
pub use graph::{NodeId, OperatorBinding, OperatorGraph, OperatorGraphBuilder, OperatorNode};
pub use schema::{MappedColumn, SchemaMapping};
