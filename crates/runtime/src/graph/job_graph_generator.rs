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
// limitations under the License.
// Modified for Koral from flink-runtime streaming/api/graph/StreamingJobGraphGenerator.java
// (`createJobGraph`, `setChaining`, `createChain`, `createChainedName`, `createJobVertex`,
// `setOperatorConfig`, `connect`) and streaming/api/graph/util/OperatorChainInfo.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamingJobGraphGenerator`: chains the operators of a [`StreamGraph`] into the
//! vertices of a [`JobGraph`] and gives every operator its id.
//!
//! Each source starts a chain. The chain follows every edge that [`is_chainable`], and every
//! edge that is not starts a chain of its own at its target. A chain becomes a vertex whose id is
//! the head operator's hash, whose name lists its operators, and whose operators have an
//! [`OperatorIdPair`]: the id from [`StreamGraphHasherV2`] (a `uid`'s hash, or the topology's) and
//! the user-defined id (`setUidHash`) if there is one. These ids are what a checkpoint stores
//! operator state under and what a restore matches it by.
//!
//! How the Java maps:
//!
//! - The graph is built in one call. Flink's asynchronous serialization of configs and
//!   coordinators, the dynamic graph, the adaptive progressive generation (`visitedStreamNodeConsumer`,
//!   `canCreateNewChain`), `preValidate` (checkpointing settings, hybrid shuffle), the physical
//!   edges of the network, non-chained outputs and partition reuse, slot sharing and
//!   co-location, managed memory, resources, the vertex description and the vertex index prefix
//!   are not ported: they serve the network, resources and web UI of a distributed job.
//! - `createChain` and the topological sort recurse to the depth of the graph, as Flink's do.
//! - The chained sources of multiple-input tasks (`isChainableSource`) are not ported: there is
//!   no multiple-input operator.
//! - Every chain head has exactly one in-edge until a multiple-input operator exists, so the
//!   guard against creating a chain twice and the cycle check of the topological sort cannot
//!   trigger yet; they are ported for that operator.
//! - `OperatorChainInfo.addNodeToChain` adds one pair for each legacy hasher; the only legacy
//!   hasher is [`StreamGraphUserHashHasher`], so each operator has one pair.

use crate::graph::chaining::is_chainable;
use crate::graph::error::GraphError;
use crate::graph::hasher::{
    OperatorHash, StreamGraphHasher, StreamGraphHasherV2, StreamGraphUserHashHasher,
};
use crate::graph::job_graph::{JobGraph, JobVertex, OperatorIdPair};
use crate::graph::stream_config::StreamConfig;
use crate::graph::stream_graph::{StreamEdge, StreamGraph};
use crate::graph::transformation::PARALLELISM_DEFAULT;
use crate::jobgraph::{JobVertexId, OperatorId};
use std::collections::{BTreeMap, HashSet};

/// Flink's `OperatorChainInfo`, for the facts this port keeps.
#[derive(Default)]
struct ChainInfo {
    chained_names: BTreeMap<i32, String>,
    operator_pairs: Vec<OperatorIdPair>,
    chained_configs: BTreeMap<i32, StreamConfig>,
    transitive_out_edges: Vec<StreamEdge>,
}

/// Flink's `StreamingJobGraphGenerator`.
pub struct StreamingJobGraphGenerator<'a> {
    graph: &'a StreamGraph,
    hashes: BTreeMap<i32, OperatorHash>,
    legacy_hashes: BTreeMap<i32, OperatorHash>,
    /// The chains by the node that starts them.
    chains: BTreeMap<i32, ChainInfo>,
    /// The vertices of the finished chains, in the order they were created.
    job_graph: JobGraph,
    vertices_in_order: Vec<(i32, JobVertexId)>,
    finished: HashSet<i32>,
}

impl<'a> StreamingJobGraphGenerator<'a> {
    /// Flink `StreamingJobGraphGenerator.createJobGraph(streamGraph)`.
    pub fn create_job_graph(graph: &'a StreamGraph) -> Result<JobGraph, GraphError> {
        // Deterministic hashes identify the nodes across submissions iff they did not change, and
        // the user-provided hashes are the legacy ones.
        let hashes = StreamGraphHasherV2.traverse_stream_graph_and_generate_hashes(graph)?;
        let legacy_hashes =
            StreamGraphUserHashHasher.traverse_stream_graph_and_generate_hashes(graph)?;
        let mut generator = Self {
            graph,
            hashes,
            legacy_hashes,
            chains: BTreeMap::new(),
            job_graph: JobGraph::new(),
            vertices_in_order: Vec::new(),
            finished: HashSet::new(),
        };
        generator.set_chaining()?;
        generator.set_physical_edges();
        Ok(generator.job_graph)
    }

    /// Flink `setChaining`: every source starts a chain; a chain's non-chainable outputs start the
    /// chains downstream, recursively.
    fn set_chaining(&mut self) -> Result<(), GraphError> {
        let sources: Vec<i32> = self.graph.source_ids().collect();
        for source in sources {
            self.chains.entry(source).or_default();
            self.create_chain(source, 1, source)?;
        }
        Ok(())
    }

    /// Flink `createChain`: the node, its chainable successors and the chains its other outputs
    /// start. Returns the edges that leave the chain.
    fn create_chain(
        &mut self,
        current_node_id: i32,
        chain_index: usize,
        start_node_id: i32,
    ) -> Result<Vec<StreamEdge>, GraphError> {
        if self.finished.contains(&start_node_id) {
            return Ok(Vec::new());
        }
        let graph = self.graph;
        let current = graph.get_stream_node(current_node_id)?;

        let mut transitive_out_edges = Vec::new();
        let mut chainable_outputs = Vec::new();
        let mut non_chainable_outputs = Vec::new();
        for out_edge in current.out_edges() {
            if is_chainable(out_edge, graph)? {
                chainable_outputs.push(*out_edge);
            } else {
                non_chainable_outputs.push(*out_edge);
            }
        }

        for chainable in &chainable_outputs {
            transitive_out_edges.extend(self.create_chain(
                chainable.target_id(),
                chain_index + 1,
                start_node_id,
            )?);
        }

        for non_chainable in &non_chainable_outputs {
            transitive_out_edges.push(*non_chainable);
            let target = non_chainable.target_id();
            self.chains.entry(target).or_default();
            self.create_chain(target, 1, target)?;
        }

        let chain = self
            .chains
            .get_mut(&start_node_id)
            .expect("the chain exists");
        let chained_name = create_chained_name(
            current.operator_name(),
            &chainable_outputs,
            &chain.chained_names,
        )?;
        chain.chained_names.insert(current_node_id, chained_name);

        // Flink `addNodeToChain`: the primary hash is the operator's id; the legacy hash, if
        // there is one, the user-defined id.
        let primary = *self
            .hashes
            .get(&current_node_id)
            .ok_or_else(|| missing_hash(current_node_id))?;
        let operator_id = OperatorId::from_bytes(primary);
        chain.operator_pairs.push(OperatorIdPair::of(
            operator_id,
            self.legacy_hashes
                .get(&current_node_id)
                .map(|hash| OperatorId::from_bytes(*hash)),
            Some(current.operator_name().to_owned()),
            current.transformation_uid().map(str::to_owned),
        )?);

        let mut config = StreamConfig {
            vertex_id: current_node_id,
            operator_id,
            operator_name: current.operator_name().to_owned(),
            operator_factory: std::sync::Arc::clone(current.operator_factory()),
            input_type: current.input_type(),
            output_type: current.output_type(),
            chained_outputs: chainable_outputs.clone(),
            chain_index,
            chain_start: false,
            chain_end: chainable_outputs.is_empty(),
            transitive_chained_task_configs: BTreeMap::new(),
        };

        if current_node_id == start_node_id {
            config.chain_start = true;
            config.transitive_chained_task_configs = std::mem::take(&mut chain.chained_configs);
            chain.transitive_out_edges = transitive_out_edges.clone();
            let name = chain.chained_names[&start_node_id].clone();
            let pairs = chain.operator_pairs.clone();
            let hash = self
                .hashes
                .get(&start_node_id)
                .ok_or_else(|| missing_hash(start_node_id))?;
            let vertex = JobVertex::new(
                JobVertexId::from_bytes(*hash),
                name,
                pairs,
                if current.parallelism() > 0 {
                    current.parallelism()
                } else {
                    PARALLELISM_DEFAULT
                },
                current.max_parallelism(),
                config,
            );
            self.vertices_in_order.push((start_node_id, vertex.id()));
            self.job_graph.add_vertex(vertex);
            self.finished.insert(start_node_id);
        } else {
            chain.chained_configs.insert(current_node_id, config);
        }
        Ok(transitive_out_edges)
    }

    /// Flink `setAllVertexNonChainedOutputsConfigs` and `connect`: a vertex reads the vertices
    /// whose chains have an edge into its head, connected in the order the vertices were made.
    fn set_physical_edges(&mut self) {
        let edges: Vec<(JobVertexId, i32)> = self
            .vertices_in_order
            .iter()
            .flat_map(|(start, id)| {
                self.chains[start]
                    .transitive_out_edges
                    .iter()
                    .map(move |edge| (*id, edge.target_id()))
            })
            .collect();
        let by_start: BTreeMap<i32, JobVertexId> = self.vertices_in_order.iter().copied().collect();
        for (producer, target) in edges {
            self.job_graph.connect(producer, by_start[&target]);
        }
    }
}

/// Flink `createChainedName`: the node's name, then its chained successors, in parentheses when
/// there are several.
fn create_chained_name(
    operator_name: &str,
    chained_outputs: &[StreamEdge],
    chained_names: &BTreeMap<i32, String>,
) -> Result<String, GraphError> {
    let name_of = |edge: &StreamEdge| {
        chained_names.get(&edge.target_id()).ok_or_else(|| {
            GraphError::IllegalState(format!("The chained node {} has no name", edge.target_id()))
        })
    };
    match chained_outputs {
        [] => Ok(operator_name.to_owned()),
        [only] => Ok(format!("{operator_name} -> {}", name_of(only)?)),
        several => {
            let names = several
                .iter()
                .map(name_of)
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            Ok(format!("{operator_name} -> ({})", names.join(", ")))
        }
    }
}

fn missing_hash(node_id: i32) -> GraphError {
    GraphError::IllegalState(format!(
        "Cannot find node hash for {node_id}. Did you generate them before calling this method?"
    ))
}
