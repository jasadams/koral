//! A planned job: the operator graph and the change mode inferred for every node.

use crate::changelog::infer_changelog_modes;
use crate::error::SqlError;
use koral_plan::{NodeId, OperatorGraph};
use koral_table_factory::ChangelogMode;
use std::collections::BTreeMap;

/// What the SQL layer hands to translation.
#[derive(Clone, Debug)]
pub struct JobPlan {
    graph: OperatorGraph,
    changelog_modes: BTreeMap<NodeId, ChangelogMode>,
}

impl JobPlan {
    /// Plans a graph that was bound without the SQL front end: infers its change modes and
    /// refuses a sink that does not accept them.
    pub fn from_graph(graph: OperatorGraph) -> Result<Self, SqlError> {
        let changelog_modes = infer_changelog_modes(&graph)?;
        Ok(Self::new(graph, changelog_modes))
    }

    fn new(graph: OperatorGraph, changelog_modes: BTreeMap<NodeId, ChangelogMode>) -> Self {
        Self {
            graph,
            changelog_modes,
        }
    }

    pub fn graph(&self) -> &OperatorGraph {
        &self.graph
    }

    /// The mode of the changes `node` emits; for a sink, the mode it is offered.
    pub fn changelog_mode(&self, node: NodeId) -> Option<&ChangelogMode> {
        self.changelog_modes.get(&node)
    }
}
