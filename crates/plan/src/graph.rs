//! The operator graph: what a job does, as bound operators and the edges between them.
//!
//! This is the planner's own description of a job, before it is translated into the runtime's
//! executable graph (Flink's `ExecNodeGraph`, which the table planner translates into
//! `Transformation`s). A node is an operator binding: a source resolved from the table factory,
//! a column projection, or a sink resolved from the table factory. The nodes are added in
//! data-flow order and each reads nodes added before it, so a graph is acyclic by construction.
//! Every edge has been checked when it was added (the schema across it), so the runtime does not
//! recheck them. The change modes across the edges are inferred by the SQL layer, which owns the
//! inference (Flink's `FlinkChangelogModeInferenceProgram`).
//!
//! A node may carry a `uid`, which is the operator identity a checkpoint stores its state under
//! (Flink `Transformation.uid`); without one the runtime derives it from the node's position in
//! the graph.

use crate::binding::{SinkNode, SourceNode};
use crate::calc::{CalcNode, WatermarkAssignerNode};
use crate::error::PlanError;
use crate::schema::ColumnProjection;
use koral_types::BoundSchema;
use std::collections::BTreeSet;
use std::sync::Arc;

/// The identity of a node in its graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(u32);

impl NodeId {
    pub fn index(self) -> usize {
        self.0 as usize
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// What a node does.
#[derive(Clone, Debug)]
pub enum OperatorBinding {
    Source(SourceNode),
    Projection(ColumnProjection),
    Calc(CalcNode),
    WatermarkAssigner(WatermarkAssignerNode),
    Sink(SinkNode),
}

impl OperatorBinding {
    /// A name for messages and for the operator's name in the runtime graph.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Source(_) => "source",
            Self::Projection(_) => "projection",
            Self::Calc(_) => "calc",
            Self::WatermarkAssigner(_) => "watermark assigner",
            Self::Sink(_) => "sink",
        }
    }
}

/// A bound operator and the node it reads.
#[derive(Clone, Debug)]
pub struct OperatorNode {
    id: NodeId,
    binding: OperatorBinding,
    input: Option<NodeId>,
    uid: Option<String>,
}

impl OperatorNode {
    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn binding(&self) -> &OperatorBinding {
        &self.binding
    }

    /// The node this one reads: `None` for a source.
    pub fn input(&self) -> Option<NodeId> {
        self.input
    }

    /// The operator's `uid`, if it has one (Flink `Transformation.getUid`).
    pub fn uid(&self) -> Option<&str> {
        self.uid.as_deref()
    }
}

/// A validated graph of operators, in data-flow order.
#[derive(Clone, Debug)]
pub struct OperatorGraph {
    nodes: Vec<OperatorNode>,
}

impl OperatorGraph {
    pub fn builder() -> OperatorGraphBuilder {
        OperatorGraphBuilder::default()
    }

    /// The nodes in data-flow order: a node comes after the node it reads.
    pub fn nodes(&self) -> &[OperatorNode] {
        &self.nodes
    }

    pub fn node(&self, id: NodeId) -> Option<&OperatorNode> {
        self.nodes.get(id.index())
    }

    /// The nodes that read `id`, in the order they were added.
    pub fn consumers(&self, id: NodeId) -> impl Iterator<Item = &OperatorNode> {
        self.nodes.iter().filter(move |node| node.input == Some(id))
    }

    /// The schema a node produces: a source's, a projection's, or what a sink reads.
    pub fn output_schema(&self, id: NodeId) -> Option<&Arc<BoundSchema>> {
        Some(match &self.node(id)?.binding {
            OperatorBinding::Source(source) => source.schema(),
            OperatorBinding::Projection(projection) => projection.output(),
            OperatorBinding::Calc(calc) => calc.output(),
            OperatorBinding::WatermarkAssigner(assigner) => assigner.output(),
            OperatorBinding::Sink(sink) => sink.schema(),
        })
    }
}

/// Adds operators in data-flow order and checks every edge as it is added.
#[derive(Default)]
pub struct OperatorGraphBuilder {
    nodes: Vec<OperatorNode>,
}

impl OperatorGraphBuilder {
    fn push(&mut self, binding: OperatorBinding, input: Option<NodeId>) -> NodeId {
        let id = NodeId(u32::try_from(self.nodes.len()).expect("a graph has under 2^32 nodes"));
        self.nodes.push(OperatorNode {
            id,
            binding,
            input,
            uid: None,
        });
        id
    }

    fn input_schema(&self, input: NodeId) -> Result<&Arc<BoundSchema>, PlanError> {
        let node = self
            .nodes
            .get(input.index())
            .ok_or_else(|| PlanError::InvalidGraph(format!("node {input} does not exist")))?;
        match &node.binding {
            OperatorBinding::Source(source) => Ok(source.schema()),
            OperatorBinding::Projection(projection) => Ok(projection.output()),
            OperatorBinding::Calc(calc) => Ok(calc.output()),
            OperatorBinding::WatermarkAssigner(assigner) => Ok(assigner.output()),
            OperatorBinding::Sink(_) => Err(PlanError::InvalidGraph(format!(
                "node {input} is a sink and produces nothing to read"
            ))),
        }
    }

    pub fn add_source(&mut self, source: SourceNode) -> NodeId {
        self.push(OperatorBinding::Source(source), None)
    }

    /// The projection must read the schema of `input`.
    pub fn add_projection(
        &mut self,
        input: NodeId,
        projection: ColumnProjection,
    ) -> Result<NodeId, PlanError> {
        if !same_schema(self.input_schema(input)?, projection.input()) {
            return Err(PlanError::SchemaMismatch(
                "the projection does not read the source schema".into(),
            ));
        }
        Ok(self.push(OperatorBinding::Projection(projection), Some(input)))
    }

    /// The calc must read the schema of `input` (Flink's `StreamExecCalc`).
    pub fn add_calc(&mut self, input: NodeId, calc: CalcNode) -> Result<NodeId, PlanError> {
        if !same_schema(self.input_schema(input)?, calc.input()) {
            return Err(PlanError::SchemaMismatch(
                "the calc does not read the schema of the operator before it".into(),
            ));
        }
        Ok(self.push(OperatorBinding::Calc(calc), Some(input)))
    }

    /// The assigner must read the schema of `input` (Flink's `StreamExecWatermarkAssigner`); it
    /// produces that schema.
    pub fn add_watermark_assigner(
        &mut self,
        input: NodeId,
        assigner: WatermarkAssignerNode,
    ) -> Result<NodeId, PlanError> {
        if !same_schema(self.input_schema(input)?, assigner.input()) {
            return Err(PlanError::SchemaMismatch(
                "the watermark assigner does not read the schema of the operator before it".into(),
            ));
        }
        Ok(self.push(OperatorBinding::WatermarkAssigner(assigner), Some(input)))
    }

    /// The sink's columns must take the columns of `input` by position (same type, and a
    /// nullable column only into a nullable column).
    pub fn add_sink(&mut self, input: NodeId, sink: SinkNode) -> Result<NodeId, PlanError> {
        check_columns(self.input_schema(input)?, sink.schema())?;
        Ok(self.push(OperatorBinding::Sink(sink), Some(input)))
    }

    /// Gives a node the `uid` its state is stored under; Flink's `Transformation.uid`. It must be
    /// non-empty and unique in the graph.
    pub fn set_uid(&mut self, node: NodeId, uid: impl Into<String>) -> Result<(), PlanError> {
        let uid = uid.into();
        if uid.is_empty() {
            return Err(PlanError::InvalidGraph("a uid must not be empty".into()));
        }
        if self
            .nodes
            .iter()
            .any(|other| other.uid.as_deref() == Some(&uid))
        {
            return Err(PlanError::InvalidGraph(format!(
                "the uid \"{uid}\" is used by two operators"
            )));
        }
        self.nodes
            .get_mut(node.index())
            .ok_or_else(|| PlanError::InvalidGraph(format!("node {node} does not exist")))?
            .uid = Some(uid);
        Ok(())
    }

    /// The graph has a source and a sink, and every operator but a sink is read by another.
    pub fn build(self) -> Result<OperatorGraph, PlanError> {
        let sinks = self
            .nodes
            .iter()
            .filter(|node| matches!(node.binding, OperatorBinding::Sink(_)))
            .count();
        let sources = self
            .nodes
            .iter()
            .filter(|node| matches!(node.binding, OperatorBinding::Source(_)))
            .count();
        if sources == 0 || sinks == 0 {
            return Err(PlanError::InvalidGraph(
                "a graph needs a source and a sink".into(),
            ));
        }
        let read: BTreeSet<NodeId> = self.nodes.iter().filter_map(|node| node.input).collect();
        for node in &self.nodes {
            if !matches!(node.binding, OperatorBinding::Sink(_)) && !read.contains(&node.id) {
                return Err(PlanError::InvalidGraph(format!(
                    "the {} {} is not read by any operator",
                    node.binding.kind(),
                    node.id
                )));
            }
        }
        Ok(OperatorGraph { nodes: self.nodes })
    }
}

fn same_schema(left: &BoundSchema, right: &BoundSchema) -> bool {
    left.arrow() == right.arrow() && left.fields() == right.fields()
}

fn check_columns(produced: &BoundSchema, written: &BoundSchema) -> Result<(), PlanError> {
    let (produced_fields, written_fields) = (produced.arrow().fields(), written.arrow().fields());
    if produced_fields.len() != written_fields.len() {
        return Err(PlanError::SchemaMismatch(format!(
            "the projection has {} columns, the sink {}",
            produced_fields.len(),
            written_fields.len()
        )));
    }
    for (index, (from, to)) in produced_fields.iter().zip(written_fields).enumerate() {
        if from.data_type() != to.data_type() {
            return Err(PlanError::SchemaMismatch(format!(
                "column {index} is {} but the sink column '{}' is {}",
                from.data_type(),
                to.name(),
                to.data_type()
            )));
        }
        if from.is_nullable() && !to.is_nullable() {
            return Err(PlanError::SchemaMismatch(format!(
                "column {index} may be NULL but the sink column '{}' may not",
                to.name()
            )));
        }
    }
    Ok(())
}
