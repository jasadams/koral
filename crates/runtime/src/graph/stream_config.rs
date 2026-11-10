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
// Modified for Koral from flink-runtime streaming/api/graph/StreamConfig.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamConfig`: what a task needs to build one operator of its chain.
//!
//! The job graph generator writes one per operator: its id, name and factory, the types of its
//! edges, the edges to the operators chained after it, and its place in the chain. The head
//! operator's config also holds the configs of the operators chained after it
//! (`getTransitiveChainedTaskConfigs`), and the task builds its operator chain from them
//! (`OperatorChain.createChainedOperator`).
//!
//! How the Java maps:
//!
//! - Flink's `StreamConfig` is a typed view over a `Configuration` map that Java serialization
//!   fills with the operator factory and the serializers, so that the config can travel to a task
//!   manager. One process needs no wire form: the config is a struct holding the factory itself
//!   (Java-only: Java serialization of user types, and no task manager).
//! - Not ported: serializers (`TypeInformation`), the state backend, checkpoint storage and timer
//!   service provider settings (the job's configuration is not in the graph here), state
//!   partitioners and key serializer (keyed state is planned), iterations, the non-chained
//!   outputs and the physical in-edges (they describe the network, which is not ported), chained
//!   sources and watermark declarations, metric variables and `Attribute`.

use crate::graph::operator_factory::{ElementType, StreamOperatorFactory};
use crate::graph::stream_graph::StreamEdge;
use crate::jobgraph::OperatorId;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Flink's `StreamConfig`.
#[derive(Clone)]
pub struct StreamConfig {
    pub(crate) vertex_id: i32,
    pub(crate) operator_id: OperatorId,
    pub(crate) operator_name: String,
    pub(crate) operator_factory: Arc<dyn StreamOperatorFactory>,
    pub(crate) input_type: Option<ElementType>,
    pub(crate) output_type: ElementType,
    pub(crate) chained_outputs: Vec<StreamEdge>,
    pub(crate) chain_index: usize,
    pub(crate) chain_start: bool,
    pub(crate) chain_end: bool,
    pub(crate) transitive_chained_task_configs: BTreeMap<i32, StreamConfig>,
}

impl StreamConfig {
    /// Flink `getVertexID`: the id of the stream node the operator came from.
    pub fn vertex_id(&self) -> i32 {
        self.vertex_id
    }

    /// Flink `getOperatorID`.
    pub fn operator_id(&self) -> OperatorId {
        self.operator_id
    }

    /// Flink `getOperatorName`.
    pub fn operator_name(&self) -> &str {
        &self.operator_name
    }

    /// Flink `getStreamOperatorFactory`.
    pub fn stream_operator_factory(&self) -> &Arc<dyn StreamOperatorFactory> {
        &self.operator_factory
    }

    /// The type of the elements the operator takes: `None` for a source.
    pub fn input_type(&self) -> Option<ElementType> {
        self.input_type
    }

    /// The type of the elements the operator emits.
    pub fn output_type(&self) -> ElementType {
        self.output_type
    }

    /// Flink `getChainedOutputs`: the edges to the operators chained after this one, in the
    /// order of the stream node's out edges.
    pub fn chained_outputs(&self) -> &[StreamEdge] {
        &self.chained_outputs
    }

    /// Flink `getChainIndex`: the operator's position in its chain, 1 for the head.
    pub fn chain_index(&self) -> usize {
        self.chain_index
    }

    /// Flink `isChainStart`.
    pub fn is_chain_start(&self) -> bool {
        self.chain_start
    }

    /// Flink `isChainEnd`.
    pub fn is_chain_end(&self) -> bool {
        self.chain_end
    }

    /// Flink `getTransitiveChainedTaskConfigs`: for the head, the configs of every operator
    /// chained after it, by stream node id; empty for another operator.
    pub fn transitive_chained_task_configs(&self) -> &BTreeMap<i32, StreamConfig> {
        &self.transitive_chained_task_configs
    }
}
