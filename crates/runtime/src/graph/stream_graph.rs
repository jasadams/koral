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
// Modified for Koral from flink-runtime streaming/api/graph/
// {StreamGraph,StreamNode,StreamEdge}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamGraph`: the operators of a job and the edges between them, before they are
//! chained into the vertices of the job graph.
//!
//! How the Java maps:
//!
//! - Every edge is a forward edge: at parallelism one in one process there is no network, so
//!   `StreamPartitioner`, `StreamExchangeMode`, side outputs and the virtual partition and side
//!   output nodes do not exist. Flink makes an edge between different parallelisms a rebalance
//!   edge; it crosses tasks through the network, which is not ported (distributed runtime), so
//!   such an edge is refused with the message Flink gives for a forward edge.
//! - Nodes are kept in id order (Flink keeps a `HashMap`), so every traversal is deterministic.
//! - Not ported: slot sharing and co-location groups, resources, managed memory, state keys,
//!   input and output formats (legacy sources), iterations, the job type, the dynamic graph,
//!   the checkpoint, state backend and savepoint settings (the job's configuration is not part
//!   of the graph here) and the lineage graph.

use crate::graph::error::GraphError;
use crate::graph::operator_factory::{ElementType, StreamOperatorFactory};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Flink's `StreamEdge`: one connection between two nodes. `type_number` is the position of the
/// input of the downstream operator the edge feeds (0 for a one-input operator).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamEdge {
    source_id: i32,
    target_id: i32,
    type_number: i32,
}

impl StreamEdge {
    /// Flink `getSourceId`.
    pub fn source_id(&self) -> i32 {
        self.source_id
    }

    /// Flink `getTargetId`.
    pub fn target_id(&self) -> i32 {
        self.target_id
    }

    /// Flink `getTypeNumber`.
    pub fn type_number(&self) -> i32 {
        self.type_number
    }
}

/// Flink's `StreamNode`: one operator of the graph.
pub struct StreamNode {
    id: i32,
    operator_name: String,
    operator_factory: Arc<dyn StreamOperatorFactory>,
    parallelism: i32,
    max_parallelism: i32,
    transformation_uid: Option<String>,
    user_hash: Option<String>,
    input_type: Option<ElementType>,
    output_type: ElementType,
    in_edges: Vec<StreamEdge>,
    out_edges: Vec<StreamEdge>,
}

impl StreamNode {
    /// Flink `getId`.
    pub fn id(&self) -> i32 {
        self.id
    }

    /// Flink `getOperatorName`.
    pub fn operator_name(&self) -> &str {
        &self.operator_name
    }

    /// Flink `getOperatorFactory`.
    pub fn operator_factory(&self) -> &Arc<dyn StreamOperatorFactory> {
        &self.operator_factory
    }

    /// Flink `getParallelism`.
    pub fn parallelism(&self) -> i32 {
        self.parallelism
    }

    /// Flink `getMaxParallelism`: `-1` when nothing set it.
    pub fn max_parallelism(&self) -> i32 {
        self.max_parallelism
    }

    /// Flink `getTransformationUID`.
    pub fn transformation_uid(&self) -> Option<&str> {
        self.transformation_uid.as_deref()
    }

    /// Flink `getUserHash`.
    pub fn user_hash(&self) -> Option<&str> {
        self.user_hash.as_deref()
    }

    /// The type of the elements the operator takes (Flink's input serializer): `None` for a
    /// source.
    pub fn input_type(&self) -> Option<ElementType> {
        self.input_type
    }

    /// The type of the elements the operator emits (Flink's output serializer).
    pub fn output_type(&self) -> ElementType {
        self.output_type
    }

    /// Flink `getInEdges`.
    pub fn in_edges(&self) -> &[StreamEdge] {
        &self.in_edges
    }

    /// Flink `getOutEdges`.
    pub fn out_edges(&self) -> &[StreamEdge] {
        &self.out_edges
    }
}

/// Flink's `StreamGraph`.
pub struct StreamGraph {
    stream_nodes: BTreeMap<i32, StreamNode>,
    sources: BTreeSet<i32>,
    chaining_enabled: bool,
}

impl StreamGraph {
    /// Flink `new StreamGraph(...)`; `chaining_enabled` is `pipeline.operator-chaining.enabled`.
    pub fn new(chaining_enabled: bool) -> Self {
        Self {
            stream_nodes: BTreeMap::new(),
            sources: BTreeSet::new(),
            chaining_enabled,
        }
    }

    /// Flink `isChainingEnabled`.
    pub fn is_chaining_enabled(&self) -> bool {
        self.chaining_enabled
    }

    /// Flink `addSource`: a node with no input.
    pub fn add_source(
        &mut self,
        id: i32,
        operator_factory: Arc<dyn StreamOperatorFactory>,
        output_type: ElementType,
        operator_name: impl Into<String>,
    ) -> Result<(), GraphError> {
        self.add_node(
            id,
            operator_factory,
            None,
            output_type,
            operator_name.into(),
        )?;
        self.sources.insert(id);
        Ok(())
    }

    /// Flink `addOperator`.
    pub fn add_operator(
        &mut self,
        id: i32,
        operator_factory: Arc<dyn StreamOperatorFactory>,
        input_type: ElementType,
        output_type: ElementType,
        operator_name: impl Into<String>,
    ) -> Result<(), GraphError> {
        self.add_node(
            id,
            operator_factory,
            Some(input_type),
            output_type,
            operator_name.into(),
        )
    }

    /// Flink `addNode`.
    fn add_node(
        &mut self,
        id: i32,
        operator_factory: Arc<dyn StreamOperatorFactory>,
        input_type: Option<ElementType>,
        output_type: ElementType,
        operator_name: String,
    ) -> Result<(), GraphError> {
        if self.stream_nodes.contains_key(&id) {
            return Err(GraphError::DuplicateVertex { id });
        }
        self.stream_nodes.insert(
            id,
            StreamNode {
                id,
                operator_name,
                operator_factory,
                parallelism: crate::graph::transformation::PARALLELISM_DEFAULT,
                max_parallelism: -1,
                transformation_uid: None,
                user_hash: None,
                input_type,
                output_type,
                in_edges: Vec::new(),
                out_edges: Vec::new(),
            },
        );
        Ok(())
    }

    /// Flink `addEdge(upStreamVertexID, downStreamVertexID, typeNumber)`: a forward edge. Both
    /// nodes must keep the same parallelism, and the downstream operator must take what the
    /// upstream one emits.
    pub fn add_edge(
        &mut self,
        upstream: i32,
        downstream: i32,
        type_number: i32,
    ) -> Result<(), GraphError> {
        let up = self.get_stream_node(upstream)?;
        let down = self.get_stream_node(downstream)?;
        if up.parallelism != down.parallelism {
            return Err(GraphError::ParallelismMismatch {
                upstream: up.operator_name.clone(),
                upstream_parallelism: up.parallelism,
                downstream: down.operator_name.clone(),
                downstream_parallelism: down.parallelism,
            });
        }
        let expected = down.input_type.ok_or_else(|| {
            GraphError::IllegalState(format!(
                "The operator {} is a source and has no input",
                down.operator_name
            ))
        })?;
        if up.output_type != expected {
            return Err(GraphError::ElementTypeMismatch {
                upstream: up.operator_name.clone(),
                produced: up.output_type.name(),
                downstream: down.operator_name.clone(),
                expected: expected.name(),
            });
        }
        let edge = StreamEdge {
            source_id: upstream,
            target_id: downstream,
            type_number,
        };
        self.stream_nodes
            .get_mut(&upstream)
            .expect("the upstream node was found above")
            .out_edges
            .push(edge);
        self.stream_nodes
            .get_mut(&downstream)
            .expect("the downstream node was found above")
            .in_edges
            .push(edge);
        Ok(())
    }

    /// Flink `setParallelism(vertexID, parallelism, parallelismConfigured)`.
    pub fn set_parallelism(&mut self, id: i32, parallelism: i32) -> Result<(), GraphError> {
        self.node_mut(id)?.parallelism = parallelism;
        Ok(())
    }

    /// Flink `setMaxParallelism`.
    pub fn set_max_parallelism(&mut self, id: i32, max_parallelism: i32) -> Result<(), GraphError> {
        self.node_mut(id)?.max_parallelism = max_parallelism;
        Ok(())
    }

    /// Flink `setTransformationUID`.
    pub fn set_transformation_uid(&mut self, id: i32, uid: &str) -> Result<(), GraphError> {
        self.node_mut(id)?.transformation_uid = Some(uid.to_owned());
        Ok(())
    }

    /// Flink `setTransformationUserHash`.
    pub fn set_transformation_user_hash(&mut self, id: i32, hash: &str) -> Result<(), GraphError> {
        self.node_mut(id)?.user_hash = Some(hash.to_owned());
        Ok(())
    }

    fn node_mut(&mut self, id: i32) -> Result<&mut StreamNode, GraphError> {
        self.stream_nodes
            .get_mut(&id)
            .ok_or(GraphError::UnknownVertex { id })
    }

    /// Flink `getStreamNode`.
    pub fn get_stream_node(&self, id: i32) -> Result<&StreamNode, GraphError> {
        self.stream_nodes
            .get(&id)
            .ok_or(GraphError::UnknownVertex { id })
    }

    /// Flink `getStreamNodes`, in id order.
    pub fn stream_nodes(&self) -> impl Iterator<Item = &StreamNode> {
        self.stream_nodes.values()
    }

    /// Flink `getSourceIDs`, in id order.
    pub fn source_ids(&self) -> impl Iterator<Item = i32> + '_ {
        self.sources.iter().copied()
    }

    /// Flink `getSourceVertex(edge)`.
    pub fn get_source_vertex(&self, edge: &StreamEdge) -> Result<&StreamNode, GraphError> {
        self.get_stream_node(edge.source_id)
    }

    /// Flink `getTargetVertex(edge)`.
    pub fn get_target_vertex(&self, edge: &StreamEdge) -> Result<&StreamNode, GraphError> {
        self.get_stream_node(edge.target_id)
    }
}
