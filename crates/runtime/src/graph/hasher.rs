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
// {StreamGraphHasher,StreamGraphHasherV2,StreamGraphUserHashHasher}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamGraphHasherV2`: the id of every operator of a job.
//!
//! An operator's id is what its state is stored under in a checkpoint, so the rule that makes
//! it must not change: Flink's class says "DO NOT MODIFY THIS CLASS", and this port keeps its
//! algorithm byte for byte (the hashes are compared with the Java class's, see
//! `crates/runtime/tests/stream_graph_differential.rs`). The hash is the user-specified `uid`'s
//! (Guava's 128-bit Murmur3 of its UTF-8 bytes) or, without one, a hash of the operator's position
//! in the traversal and of its chained successors, mixed with the hashes of its inputs. An
//! operator keeps its id when a chain is started after it or an operator is added on another
//! branch, and changes when an operator is added in front of it or chained to it; a `uid` keeps
//! it through any edit.
//!
//! How the Java maps:
//!
//! - Guava's `Hashing.murmur3_128(0)` is [`murmur3_128`], the reference MurmurHash3 x64 128-bit
//!   with seed zero over the bytes Guava's `Hasher` collects (`putInt` is four little-endian
//!   bytes, `putString` the string's UTF-8 bytes).
//! - Not ported: the debug logging of each hash and its user function class.

use crate::graph::chaining::is_chainable;
use crate::graph::error::GraphError;
use crate::graph::stream_graph::{StreamGraph, StreamNode};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// The 16 bytes of an operator's hash: the bytes of its [`OperatorId`](crate::jobgraph::OperatorId).
pub type OperatorHash = [u8; 16];

/// Flink's `StreamGraphHasher`: a way to give every node of a graph a hash.
pub trait StreamGraphHasher {
    /// Flink `traverseStreamGraphAndGenerateHashes`: a hash for each node, by node id.
    fn traverse_stream_graph_and_generate_hashes(
        &self,
        graph: &StreamGraph,
    ) -> Result<BTreeMap<i32, OperatorHash>, GraphError>;

    /// Flink `generateHashesByStreamNodeId`: the hash of one node, if its inputs have theirs.
    fn generate_hashes_by_stream_node_id(
        &self,
        stream_node_id: i32,
        graph: &StreamGraph,
        hashes: &mut BTreeMap<i32, OperatorHash>,
    ) -> Result<bool, GraphError>;
}

/// Flink's `StreamGraphHasherV2`.
#[derive(Clone, Copy, Debug, Default)]
pub struct StreamGraphHasherV2;

impl StreamGraphHasherV2 {
    /// Flink `generateUserSpecifiedHash(operatorUid)`: the id of an operator from its `uid`.
    pub fn generate_user_specified_hash(operator_uid: &str) -> OperatorHash {
        murmur3_128(operator_uid.as_bytes())
    }

    /// Flink `generateNodeHash`: `true` when the hash was generated, `false` when it has to wait
    /// until the hashes of the node's inputs exist.
    fn generate_node_hash(
        node: &StreamNode,
        hashes: &mut BTreeMap<i32, OperatorHash>,
        chaining_enabled: bool,
        graph: &StreamGraph,
    ) -> Result<bool, GraphError> {
        let Some(user_specified) = node.transformation_uid() else {
            // All input nodes must have their hashes; otherwise the node is visited again when
            // they do.
            if node
                .in_edges()
                .iter()
                .any(|edge| !hashes.contains_key(&edge.source_id()))
            {
                return Ok(false);
            }
            let hash = Self::generate_deterministic_hash(node, hashes, chaining_enabled, graph)?;
            if hashes.insert(node.id(), hash).is_some() {
                return Err(GraphError::IllegalState(
                    "Unexpected state. Tried to add node hash twice. This is probably a bug in \
                     the JobGraph generator."
                        .into(),
                ));
            }
            return Ok(true);
        };

        let hash = Self::generate_user_specified_hash(user_specified);
        if hashes.values().any(|previous| *previous == hash) {
            return Err(GraphError::HashCollision {
                uid: user_specified.to_owned(),
            });
        }
        if hashes.insert(node.id(), hash).is_some() {
            return Err(GraphError::IllegalState(
                "Unexpected state. Tried to add node hash twice. This is probably a bug in the \
                 JobGraph generator."
                    .into(),
            ));
        }
        Ok(true)
    }

    /// Flink `generateDeterministicHash`: from the node's position in the traversal, its chained
    /// successors and the hashes of its inputs.
    fn generate_deterministic_hash(
        node: &StreamNode,
        hashes: &BTreeMap<i32, OperatorHash>,
        chaining_enabled: bool,
        graph: &StreamGraph,
    ) -> Result<OperatorHash, GraphError> {
        // The node's id cannot be used: it comes from a counter, so two identical programs would
        // have different hashes. The number of hashes generated so far is the node's position.
        let mut local = Vec::new();
        generate_node_local_hash(&mut local, hashes.len());

        // The chained nodes are included. The hash count is used again, since the nodes are
        // chained to this node and no hash is added for them.
        for out_edge in node.out_edges() {
            if chaining_enabled && is_chainable(out_edge, graph)? {
                generate_node_local_hash(&mut local, hashes.len());
            }
        }

        let mut hash = murmur3_128(&local);

        for in_edge in node.in_edges() {
            let other = hashes.get(&in_edge.source_id()).ok_or_else(|| {
                GraphError::IllegalState(format!(
                    "Missing hash for input node {}. Cannot generate hash for {}.",
                    in_edge.source_id(),
                    node.id()
                ))
            })?;
            for (byte, other_byte) in hash.iter_mut().zip(other) {
                *byte = byte.wrapping_mul(37) ^ other_byte;
            }
        }
        Ok(hash)
    }
}

impl StreamGraphHasher for StreamGraphHasherV2 {
    fn traverse_stream_graph_and_generate_hashes(
        &self,
        graph: &StreamGraph,
    ) -> Result<BTreeMap<i32, OperatorHash>, GraphError> {
        let mut hashes = BTreeMap::new();
        let mut visited = BTreeSet::new();
        let mut remaining = VecDeque::new();

        // The sources are in id order, which makes the traversal deterministic.
        for source_id in graph.source_ids() {
            remaining.push_back(source_id);
            visited.insert(source_id);
        }

        // The graph is traversed breadth first. It is not a tree: several paths can lead to a
        // node.
        while let Some(current_id) = remaining.pop_front() {
            let current = graph.get_stream_node(current_id)?;
            // Because of the several paths, not every input of the node may have its hash yet.
            if Self::generate_node_hash(current, &mut hashes, graph.is_chaining_enabled(), graph)? {
                for out_edge in current.out_edges() {
                    let child = graph.get_target_vertex(out_edge)?;
                    if visited.insert(child.id()) {
                        remaining.push_back(child.id());
                    }
                }
            } else {
                // It is visited again later.
                visited.remove(&current_id);
            }
        }
        Ok(hashes)
    }

    fn generate_hashes_by_stream_node_id(
        &self,
        stream_node_id: i32,
        graph: &StreamGraph,
        hashes: &mut BTreeMap<i32, OperatorHash>,
    ) -> Result<bool, GraphError> {
        let node = graph.get_stream_node(stream_node_id)?;
        Self::generate_node_hash(node, hashes, graph.is_chaining_enabled(), graph)
    }
}

/// Flink's `StreamGraphUserHashHasher`: the hashes a user gave nodes with `setUidHash`, to keep
/// the id of an operator an earlier version of the job stored its state under.
#[derive(Clone, Copy, Debug, Default)]
pub struct StreamGraphUserHashHasher;

impl StreamGraphHasher for StreamGraphUserHashHasher {
    fn traverse_stream_graph_and_generate_hashes(
        &self,
        graph: &StreamGraph,
    ) -> Result<BTreeMap<i32, OperatorHash>, GraphError> {
        let mut hashes = BTreeMap::new();
        for node in graph.stream_nodes() {
            self.generate_hashes_by_stream_node_id(node.id(), graph, &mut hashes)?;
        }
        Ok(hashes)
    }

    fn generate_hashes_by_stream_node_id(
        &self,
        stream_node_id: i32,
        graph: &StreamGraph,
        hashes: &mut BTreeMap<i32, OperatorHash>,
    ) -> Result<bool, GraphError> {
        let node = graph.get_stream_node(stream_node_id)?;
        if let Some(user_hash) = node.user_hash() {
            hashes.insert(node.id(), hex_string_to_hash(user_hash)?);
        }
        Ok(true)
    }
}

/// Flink `StringUtils.hexStringToByte` for a hash the transformation already validated.
fn hex_string_to_hash(text: &str) -> Result<OperatorHash, GraphError> {
    let invalid = || GraphError::InvalidUidHash {
        hash: text.to_owned(),
    };
    if text.len() != 32 || !text.is_ascii() {
        return Err(invalid());
    }
    let mut hash = [0u8; 16];
    for (byte, pair) in hash.iter_mut().zip(text.as_bytes().chunks_exact(2)) {
        let pair = std::str::from_utf8(pair).map_err(|_| invalid())?;
        *byte = u8::from_str_radix(pair, 16).map_err(|_| invalid())?;
    }
    Ok(hash)
}

/// Flink `generateNodeLocalHash`: `hasher.putInt(id)`.
fn generate_node_local_hash(hasher: &mut Vec<u8>, id: usize) {
    hasher.extend_from_slice(&(id as i32).to_le_bytes());
}

/// Guava's `Hashing.murmur3_128(0)` over `data`: MurmurHash3 x64 128-bit with seed zero, the
/// 16 bytes being `h1` and then `h2`, each little endian.
pub fn murmur3_128(data: &[u8]) -> OperatorHash {
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;
    let mix_k1 = |k1: u64| k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
    let mix_k2 = |k2: u64| k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
    let fmix64 = |mut k: u64| {
        k ^= k >> 33;
        k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
        k ^= k >> 33;
        k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        k ^ (k >> 33)
    };

    let (mut h1, mut h2) = (0u64, 0u64);
    let mut blocks = data.chunks_exact(16);
    for block in &mut blocks {
        let k1 = u64::from_le_bytes(block[..8].try_into().expect("the block has 16 bytes"));
        let k2 = u64::from_le_bytes(block[8..].try_into().expect("the block has 16 bytes"));
        h1 ^= mix_k1(k1);
        h1 = h1.rotate_left(27).wrapping_add(h2);
        h1 = h1.wrapping_mul(5).wrapping_add(0x52dc_e729);
        h2 ^= mix_k2(k2);
        h2 = h2.rotate_left(31).wrapping_add(h1);
        h2 = h2.wrapping_mul(5).wrapping_add(0x3849_5ab5);
    }
    let tail = blocks.remainder();
    let (mut k1, mut k2) = (0u64, 0u64);
    for (index, byte) in tail.iter().enumerate() {
        if index < 8 {
            k1 ^= u64::from(*byte) << (8 * index);
        } else {
            k2 ^= u64::from(*byte) << (8 * (index - 8));
        }
    }
    h1 ^= mix_k1(k1);
    h2 ^= mix_k2(k2);

    let length = data.len() as u64;
    h1 ^= length;
    h2 ^= length;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1 = fmix64(h1);
    h2 = fmix64(h2);
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);

    let mut hash = [0u8; 16];
    hash[..8].copy_from_slice(&h1.to_le_bytes());
    hash[8..].copy_from_slice(&h2.to_le_bytes());
    hash
}
