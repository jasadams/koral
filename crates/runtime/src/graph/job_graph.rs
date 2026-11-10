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
// Modified for Koral from flink-runtime runtime/OperatorIDPair.java,
// runtime/jobgraph/{JobVertex,JobGraph}.java and
// runtime/state/KeyGroupRangeAssignment.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `JobGraph`: the vertices a job runs as tasks, each a chain of operators.
//!
//! How the Java maps:
//!
//! - A vertex holds its head operator's [`StreamConfig`] (which holds the configs of the
//!   operators chained after it) where Flink's vertex holds a `Configuration` the generator
//!   wrote that into.
//! - A vertex records the vertices it reads ([`JobEdge`]) and the vertices that read it; Flink
//!   keeps intermediate data sets between them, which carry the result partition type and the
//!   exchange the network needs (not ported).
//! - A vertex's maximum parallelism is the stream node's (`-1` when nothing set it). Flink's
//!   scheduler resolves `-1` with [`compute_default_max_parallelism`] once the parallelism is
//!   known; the scheduler is not ported, so whoever runs the vertex calls it.
//! - Not ported: resources, slot sharing and co-location groups, the invokable class (a task
//!   kind is chosen by the head operator's factory), input and output formats, intermediate
//!   dataset ids, operator coordinator providers (they arrive with the source operator
//!   factory), jars, classpaths, the job configuration, savepoint settings and the JSON plan.

use crate::graph::error::GraphError;
use crate::graph::stream_config::StreamConfig;
use crate::graph::transformation::UPPER_BOUND_MAX_PARALLELISM;
use crate::jobgraph::{DistributionPattern, JobEdge, JobVertexId, OperatorId};
use std::collections::{BTreeMap, BTreeSet};

/// Flink `KeyGroupRangeAssignment.DEFAULT_LOWER_BOUND_MAX_PARALLELISM`.
pub const DEFAULT_LOWER_BOUND_MAX_PARALLELISM: i32 = 1 << 7;

/// Flink `KeyGroupRangeAssignment.computeDefaultMaxParallelism`: the maximum parallelism of a
/// vertex that has none, 1.5 times its parallelism rounded up to a power of two, between 128 and
/// 32768. The parallelism must be within `1..=32768` (`checkParallelismPreconditions`).
pub fn compute_default_max_parallelism(parallelism: i32) -> Result<i32, GraphError> {
    if parallelism <= 0 || parallelism > UPPER_BOUND_MAX_PARALLELISM {
        return Err(GraphError::ParallelismNotWithinBounds { parallelism });
    }
    // At most 49152 here: no overflow, and the round-up is below 2^16.
    let rounded = ((parallelism + parallelism / 2) as u32).next_power_of_two() as i32;
    Ok(rounded.clamp(
        DEFAULT_LOWER_BOUND_MAX_PARALLELISM,
        UPPER_BOUND_MAX_PARALLELISM,
    ))
}

/// Flink's `OperatorIDPair`: the id the generator gave an operator, and the id its state may be
/// stored under instead (`setUidHash`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorIdPair {
    generated_operator_id: OperatorId,
    user_defined_operator_id: Option<OperatorId>,
    user_defined_operator_name: Option<String>,
    user_defined_operator_uid: Option<String>,
}

impl OperatorIdPair {
    /// Flink `OperatorIDPair.of`: a name or a uid that is empty is refused.
    pub fn of(
        generated_operator_id: OperatorId,
        user_defined_operator_id: Option<OperatorId>,
        operator_name: Option<String>,
        operator_uid: Option<String>,
    ) -> Result<Self, GraphError> {
        if operator_name.as_deref() == Some("") {
            return Err(GraphError::EmptyText {
                what: "operator name",
            });
        }
        if operator_uid.as_deref() == Some("") {
            return Err(GraphError::EmptyText {
                what: "operator uid",
            });
        }
        Ok(Self {
            generated_operator_id,
            user_defined_operator_id,
            user_defined_operator_name: operator_name,
            user_defined_operator_uid: operator_uid,
        })
    }

    /// Flink `OperatorIDPair.generatedIDOnly`.
    pub fn generated_id_only(generated_operator_id: OperatorId) -> Self {
        Self {
            generated_operator_id,
            user_defined_operator_id: None,
            user_defined_operator_name: None,
            user_defined_operator_uid: None,
        }
    }

    /// Flink `getGeneratedOperatorID`.
    pub fn generated_operator_id(&self) -> OperatorId {
        self.generated_operator_id
    }

    /// Flink `getUserDefinedOperatorID`.
    pub fn user_defined_operator_id(&self) -> Option<OperatorId> {
        self.user_defined_operator_id
    }

    /// Flink `getUserDefinedOperatorName`.
    pub fn user_defined_operator_name(&self) -> Option<&str> {
        self.user_defined_operator_name.as_deref()
    }

    /// Flink `getUserDefinedOperatorUid`.
    pub fn user_defined_operator_uid(&self) -> Option<&str> {
        self.user_defined_operator_uid.as_deref()
    }
}

/// Flink's `JobVertex`: one chain of operators, which a task runs.
pub struct JobVertex {
    id: JobVertexId,
    name: String,
    operator_ids: Vec<OperatorIdPair>,
    parallelism: i32,
    max_parallelism: i32,
    config: StreamConfig,
    inputs: Vec<JobEdge>,
    consumers: Vec<JobVertexId>,
}

impl JobVertex {
    pub(crate) fn new(
        id: JobVertexId,
        name: String,
        operator_ids: Vec<OperatorIdPair>,
        parallelism: i32,
        max_parallelism: i32,
        config: StreamConfig,
    ) -> Self {
        Self {
            id,
            name,
            operator_ids,
            parallelism,
            max_parallelism,
            config,
            inputs: Vec::new(),
            consumers: Vec::new(),
        }
    }

    /// Flink `getID`: the hash of the head operator.
    pub fn id(&self) -> JobVertexId {
        self.id
    }

    /// Flink `getName`: the chain's operators, `a -> b`, or `a -> (b, c -> d)` for a branch.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Flink `getOperatorIDs`: one pair per operator of the chain, the last chained first and
    /// the head last, as Flink's `createChain` adds them.
    pub fn operator_ids(&self) -> &[OperatorIdPair] {
        &self.operator_ids
    }

    /// Flink `getParallelism`.
    pub fn parallelism(&self) -> i32 {
        self.parallelism
    }

    /// Flink `getMaxParallelism`: `-1` when nothing set it.
    pub fn max_parallelism(&self) -> i32 {
        self.max_parallelism
    }

    /// The head operator's config: Flink's vertex `Configuration`.
    pub fn stream_config(&self) -> &StreamConfig {
        &self.config
    }

    /// Flink `getInputs`: the vertices this one reads.
    pub fn inputs(&self) -> &[JobEdge] {
        &self.inputs
    }

    /// Flink `isInputVertex`: reads no other vertex.
    pub fn is_input_vertex(&self) -> bool {
        self.inputs.is_empty()
    }

    /// The vertices that read this one, in the order their edges were connected.
    pub fn consumers(&self) -> &[JobVertexId] {
        &self.consumers
    }
}

/// Flink's `JobGraph`.
#[derive(Default)]
pub struct JobGraph {
    vertices: BTreeMap<JobVertexId, usize>,
    in_order: Vec<JobVertex>,
}

impl JobGraph {
    pub fn new() -> Self {
        Self::default()
    }

    /// Flink `addVertex`.
    pub(crate) fn add_vertex(&mut self, vertex: JobVertex) {
        self.vertices.insert(vertex.id, self.in_order.len());
        self.in_order.push(vertex);
    }

    /// Flink `JobVertex.connectNewDataSetAsInput` with a pointwise distribution (every edge is
    /// a forward edge).
    pub(crate) fn connect(&mut self, producer: JobVertexId, consumer: JobVertexId) {
        let consumer_index = self.vertices[&consumer];
        let producer_index = self.vertices[&producer];
        self.in_order[consumer_index]
            .inputs
            .push(JobEdge::new(producer, DistributionPattern::Pointwise));
        self.in_order[producer_index].consumers.push(consumer);
    }

    /// Flink `findVertexByID`.
    pub fn find_vertex_by_id(&self, id: JobVertexId) -> Option<&JobVertex> {
        self.vertices.get(&id).map(|index| &self.in_order[*index])
    }

    /// Flink `getVertices`, in the order they were added.
    pub fn vertices(&self) -> &[JobVertex] {
        &self.in_order
    }

    /// Flink `getVerticesSortedTopologicallyFromSources`: the input vertices first, then each
    /// vertex that has all of its inputs placed, found by following the consumers of the
    /// vertices in order.
    pub fn vertices_sorted_topologically_from_sources(
        &self,
    ) -> Result<Vec<&JobVertex>, GraphError> {
        let mut sorted: Vec<&JobVertex> = Vec::with_capacity(self.in_order.len());
        let mut remaining: BTreeSet<usize> = (0..self.in_order.len()).collect();
        for (index, vertex) in self.in_order.iter().enumerate() {
            if vertex.is_input_vertex() {
                sorted.push(vertex);
                remaining.remove(&index);
            }
        }
        let mut start = 0;
        while !remaining.is_empty() {
            if start >= sorted.len() {
                return Err(GraphError::IllegalState("The job graph is cyclic.".into()));
            }
            let current = sorted[start];
            start += 1;
            self.add_nodes_that_have_no_new_predecessors(current, &mut sorted, &mut remaining);
        }
        Ok(sorted)
    }

    fn add_nodes_that_have_no_new_predecessors<'a>(
        &'a self,
        start: &JobVertex,
        target: &mut Vec<&'a JobVertex>,
        remaining: &mut BTreeSet<usize>,
    ) {
        for consumer in &start.consumers {
            let index = self.vertices[consumer];
            if !remaining.contains(&index) {
                continue;
            }
            let vertex = &self.in_order[index];
            // A vertex can be added when none of its other producers is still waiting.
            let has_new_predecessors = vertex
                .inputs
                .iter()
                .filter(|edge| edge.source_job_vertex_id() != start.id)
                .any(|edge| remaining.contains(&self.vertices[&edge.source_job_vertex_id()]));
            if !has_new_predecessors {
                target.push(vertex);
                remaining.remove(&index);
                self.add_nodes_that_have_no_new_predecessors(vertex, target, remaining);
            }
        }
    }
}
