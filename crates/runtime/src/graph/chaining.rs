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
// (`isChainable`, `isChainableInput`, `areOperatorsChainable`) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Which edges of a [`StreamGraph`] run inside one task: Flink's chaining decision.
//!
//! The hasher reads it as well (an operator's hash includes its chained successors), so it lives
//! beside the graph and not in the job graph generator.
//!
//! How the Java maps:
//!
//! - Every edge is a forward edge in one slot sharing group, so `isSameSlotSharingGroup` and
//!   `arePartitionerAndExchangeModeChainable` always hold and are not checked.
//! - `pipeline.operator-chaining.chain-operators-with-different-max-parallelism` is Flink's
//!   default, `true`: the maximum parallelism does not decide.
//! - `isChainableSource` and the chained sources of a multiple-input task, `YieldingOperatorFactory`
//!   and the legacy source check are not ported: there is no multiple-input operator and no legacy
//!   source.

use crate::graph::error::GraphError;
use crate::graph::operator_factory::ChainingStrategy;
use crate::graph::stream_graph::{StreamEdge, StreamGraph, StreamNode};

/// Flink `StreamingJobGraphGenerator.isChainable(edge, streamGraph)`.
pub fn is_chainable(edge: &StreamEdge, graph: &StreamGraph) -> Result<bool, GraphError> {
    let downstream = graph.get_target_vertex(edge)?;
    Ok(downstream.in_edges().len() == 1 && is_chainable_input(edge, graph)?)
}

/// Flink `isChainableInput`.
fn is_chainable_input(edge: &StreamEdge, graph: &StreamGraph) -> Result<bool, GraphError> {
    let upstream = graph.get_source_vertex(edge)?;
    let downstream = graph.get_target_vertex(edge)?;
    if !(graph.is_chaining_enabled() && are_operators_chainable(upstream, downstream)) {
        return Ok(false);
    }
    // A union cannot be chained: each input position is used once.
    for in_edge in downstream.in_edges() {
        if in_edge != edge && in_edge.type_number() == edge.type_number() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Flink `StreamingJobGraphGenerator.areOperatorsChainable`, without
/// `allowChainWithDefaultParallelism`: the chaining strategies of both operators allow it and
/// their parallelisms are equal.
pub fn are_operators_chainable(upstream: &StreamNode, downstream: &StreamNode) -> bool {
    let up_factory = upstream.operator_factory();
    let down_factory = downstream.operator_factory();

    let mut chainable = match up_factory.chaining_strategy() {
        ChainingStrategy::Never => false,
        ChainingStrategy::Always | ChainingStrategy::Head | ChainingStrategy::HeadWithSources => {
            true
        }
    };

    match down_factory.chaining_strategy() {
        ChainingStrategy::Never | ChainingStrategy::Head => chainable = false,
        // Keep the value from upstream.
        ChainingStrategy::Always => {}
        // Only if upstream is a source.
        ChainingStrategy::HeadWithSources => chainable &= up_factory.is_stream_source(),
    }

    chainable && upstream.parallelism() == downstream.parallelism()
}
