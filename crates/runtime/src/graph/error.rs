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
// Modified for Koral from flink-runtime streaming/api/graph/{StreamGraph,
// StreamGraphHasherV2}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! What building a graph can refuse.

use std::fmt;

/// The failures of building and translating a graph, Flink's `IllegalStateException`,
/// `IllegalArgumentException` and `UnsupportedOperationException` of the same code as one typed
/// error (Rust has no unchecked exceptions; the runtime reacts to typed classes, never to text).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GraphError {
    /// `StreamGraph.addNode`: "Duplicate vertexID".
    DuplicateVertex { id: i32 },
    /// An edge or a lookup names a node the graph does not have.
    UnknownVertex { id: i32 },
    /// An edge between nodes of different parallelism. Flink's `createActualEdge` makes it a
    /// rebalance edge, which crosses tasks through the network; that is not ported (distributed
    /// runtime), so the graph refuses it with Flink's message for a forward edge.
    ParallelismMismatch {
        upstream: String,
        upstream_parallelism: i32,
        downstream: String,
        downstream_parallelism: i32,
    },
    /// The element type an operator produces is not the one the next operator takes. Flink's
    /// `DataStream<T>` generics and serializers refuse this when the pipeline is written; the
    /// graph is built dynamically, so the element types are checked when it is.
    ElementTypeMismatch {
        upstream: String,
        produced: &'static str,
        downstream: String,
        expected: &'static str,
    },
    /// `StreamGraphHasherV2`: two operators have the same user-specified id.
    HashCollision { uid: String },
    /// `Transformation.setUidHash`: not 32 hexadecimal digits.
    InvalidUidHash { hash: String },
    /// `OperatorIDPair`: an empty operator name or uid.
    EmptyText { what: &'static str },
    /// `OperatorValidationUtils.validateParallelism`: a parallelism that is neither the default
    /// nor positive.
    InvalidParallelism { parallelism: i32 },
    /// `KeyGroupRangeAssignment.checkParallelismPreconditions`: not within `1..=2^15`.
    ParallelismNotWithinBounds { parallelism: i32 },
    /// `Transformation.setMaxParallelism`: outside `1..=2^15`.
    InvalidMaxParallelism { max_parallelism: i32 },
    /// A broken invariant of the graph (Flink's `IllegalStateException`).
    IllegalState(String),
}

impl fmt::Display for GraphError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateVertex { id } => write!(formatter, "Duplicate vertexID {id}"),
            Self::UnknownVertex { id } => write!(formatter, "There is no stream node {id}"),
            Self::ParallelismMismatch {
                upstream,
                upstream_parallelism,
                downstream,
                downstream_parallelism,
            } => write!(
                formatter,
                "Forward partitioning does not allow change of parallelism. Upstream operation: \
                 {upstream} parallelism: {upstream_parallelism}, downstream operation: \
                 {downstream} parallelism: {downstream_parallelism}"
            ),
            Self::ElementTypeMismatch {
                upstream,
                produced,
                downstream,
                expected,
            } => write!(
                formatter,
                "{upstream} produces {produced} but {downstream} takes {expected}"
            ),
            Self::HashCollision { uid } => write!(
                formatter,
                "Hash collision on user-specified ID \"{uid}\". Most likely cause is a \
                 non-unique ID. Please check that all IDs specified via `uid(String)` are unique."
            ),
            Self::InvalidUidHash { hash } => write!(
                formatter,
                "Node hash must be a 32 character String that describes a hex code. Found: {hash}"
            ),
            Self::EmptyText { what } => write!(formatter, "Empty string {what} is not allowed"),
            Self::InvalidParallelism { parallelism } => write!(
                formatter,
                "The parallelism of an operator must be at least 1 (or the default, -1). Found: {parallelism}"
            ),
            Self::ParallelismNotWithinBounds { parallelism } => write!(
                formatter,
                "Operator parallelism not within bounds: {parallelism}"
            ),
            Self::InvalidMaxParallelism { max_parallelism } => write!(
                formatter,
                "Maximum parallelism must be between 1 and 32768. Found: {max_parallelism}"
            ),
            Self::IllegalState(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for GraphError {}
