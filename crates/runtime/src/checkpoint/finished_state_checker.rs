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
// Modified for Koral from flink-runtime checkpoint/VertexFinishedStateChecker.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `VertexFinishedStateChecker`: validates that a checkpoint with
//! partially or fully finished operator states can still be restored onto
//! the current job graph.
//!
//! An operator's state is looked up by its user-defined id when the checkpoint holds state under
//! it, else by its generated id (`OperatorIDPair`, as Flink's `checkOperatorFinishedStatus`).

use crate::checkpoint::operator_state::OperatorState;
use crate::checkpoint::plan::CheckpointJobVertex;
use crate::graph::OperatorIdPair;
use crate::jobgraph::{DistributionPattern, JobVertexId, OperatorId};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

/// Flink `VertexFinishedStateChecker.VertexFinishedState`. Ordinal order
/// matches Flink's enum declaration order (`ALL_RUNNING`, `PARTIALLY_FINISHED`,
/// `FULLY_FINISHED`): the mixed-state panic message sorts the operator
/// states it collects by this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum VertexFinishedState {
    AllRunning,
    PartiallyFinished,
    FullyFinished,
}

impl fmt::Display for VertexFinishedState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::AllRunning => "ALL_RUNNING",
            Self::PartiallyFinished => "PARTIALLY_FINISHED",
            Self::FullyFinished => "FULLY_FINISHED",
        })
    }
}

/// Flink `VertexFinishedStateChecker::validateOperatorsFinishedState`.
///
/// Panics (not a `Result`): no ported caller catches Flink's
/// `FlinkRuntimeException` here (`CheckpointCoordinator` lets a restore
/// failure propagate, the same as the existing panics in
/// `checkpoint::restore::assign_states`).
pub(crate) fn validate_operators_finished_state(
    tasks: &[Arc<dyn CheckpointJobVertex>],
    operator_states: &HashMap<OperatorId, OperatorState>,
) {
    let vertices_by_id: HashMap<JobVertexId, &Arc<dyn CheckpointJobVertex>> = tasks
        .iter()
        .map(|vertex| (vertex.job_vertex_id(), vertex))
        .collect();
    let mut cache: HashMap<JobVertexId, VertexFinishedState> = HashMap::new();
    for vertex in tasks {
        match finished_state(vertex, operator_states, &mut cache) {
            VertexFinishedState::FullyFinished => {
                check_predecessors_of_fully_finished_vertex(
                    vertex,
                    &vertices_by_id,
                    operator_states,
                    &mut cache,
                );
            }
            VertexFinishedState::PartiallyFinished => {
                check_predecessors_of_partially_finished_vertex(
                    vertex,
                    &vertices_by_id,
                    operator_states,
                    &mut cache,
                );
            }
            VertexFinishedState::AllRunning => {}
        }
    }
}

/// Flink `VerticesFinishedStatusCache::calculateFinishedState`, with the
/// cache folded in (Flink's `computeIfAbsent`).
fn finished_state(
    vertex: &Arc<dyn CheckpointJobVertex>,
    operator_states: &HashMap<OperatorId, OperatorState>,
    cache: &mut HashMap<JobVertexId, VertexFinishedState>,
) -> VertexFinishedState {
    if let Some(&cached) = cache.get(&vertex.job_vertex_id()) {
        return cached;
    }
    let mut states: Vec<VertexFinishedState> = vertex
        .operator_ids()
        .iter()
        .map(|pair| operator_finished_state(operator_states, pair))
        .collect();
    states.sort_unstable();
    states.dedup();
    if states.len() != 1 {
        let sorted = states
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        panic!(
            "Can not restore vertex {}({}) which contain mixed operator finished state: [{sorted}]",
            vertex.name(),
            vertex.job_vertex_id()
        );
    }
    let state = states[0];
    cache.insert(vertex.job_vertex_id(), state);
    state
}

/// Flink `VerticesFinishedStatusCache::checkOperatorFinishedStatus`.
fn operator_finished_state(
    operator_states: &HashMap<OperatorId, OperatorState>,
    pair: &OperatorIdPair,
) -> VertexFinishedState {
    let operator_id = pair
        .user_defined_operator_id()
        .filter(|id| operator_states.contains_key(id))
        .unwrap_or_else(|| pair.generated_operator_id());
    match operator_states.get(&operator_id) {
        None => VertexFinishedState::AllRunning,
        Some(state) if state.is_fully_finished() => VertexFinishedState::FullyFinished,
        Some(state) => {
            let has_finished_subtasks = state
                .subtask_states()
                .values()
                .any(|subtask| subtask.is_finished());
            if has_finished_subtasks {
                VertexFinishedState::PartiallyFinished
            } else {
                VertexFinishedState::AllRunning
            }
        }
    }
}

/// Flink `VertexFinishedStateChecker::checkPredecessorsOfFullyFinishedVertex`.
fn check_predecessors_of_fully_finished_vertex(
    vertex: &Arc<dyn CheckpointJobVertex>,
    vertices_by_id: &HashMap<JobVertexId, &Arc<dyn CheckpointJobVertex>>,
    operator_states: &HashMap<OperatorId, OperatorState>,
    cache: &mut HashMap<JobVertexId, VertexFinishedState>,
) {
    let all_predecessors_finished = vertex.inputs().iter().all(|edge| {
        let producer = vertices_by_id
            .get(&edge.source_job_vertex_id())
            .expect("an edge's source vertex is one of the restored vertices");
        finished_state(producer, operator_states, cache) == VertexFinishedState::FullyFinished
    });
    if !all_predecessors_finished {
        panic!(
            "Illegal JobGraph modification. Cannot run a program with fully finished vertices predeceased with the ones not fully finished. Task vertex {}({}) has a predecessor not fully finished",
            vertex.name(),
            vertex.job_vertex_id()
        );
    }
}

/// Flink `VertexFinishedStateChecker::checkPredecessorsOfPartiallyFinishedVertex`.
fn check_predecessors_of_partially_finished_vertex(
    vertex: &Arc<dyn CheckpointJobVertex>,
    vertices_by_id: &HashMap<JobVertexId, &Arc<dyn CheckpointJobVertex>>,
    operator_states: &HashMap<OperatorId, OperatorState>,
    cache: &mut HashMap<JobVertexId, VertexFinishedState>,
) {
    let edges = vertex.inputs();

    // Computes the distribution pattern from each predecessor; if there are
    // multiple edges from a single predecessor, an `AllToAll` edge always
    // wins, since it implies the stricter limitation.
    let mut predecessor_distribution: HashMap<JobVertexId, DistributionPattern> = HashMap::new();
    for edge in &edges {
        predecessor_distribution
            .entry(edge.source_job_vertex_id())
            .and_modify(|existing| {
                if *existing != DistributionPattern::AllToAll {
                    *existing = edge.distribution_pattern();
                }
            })
            .or_insert_with(|| edge.distribution_pattern());
    }

    for edge in &edges {
        let producer = vertices_by_id
            .get(&edge.source_job_vertex_id())
            .expect("an edge's source vertex is one of the restored vertices");
        let predecessor_state = finished_state(producer, operator_states, cache);
        let distribution = predecessor_distribution[&edge.source_job_vertex_id()];

        if distribution == DistributionPattern::AllToAll
            && predecessor_state != VertexFinishedState::FullyFinished
        {
            panic!(
                "Illegal JobGraph modification. Cannot run a program with partially finished vertices predeceased with running or partially finished ones and connected via the ALL_TO_ALL edges. Task vertex {}({}) has a {} predecessor",
                vertex.name(),
                vertex.job_vertex_id(),
                if predecessor_state == VertexFinishedState::AllRunning {
                    "all running"
                } else {
                    "partially finished"
                }
            );
        } else if distribution == DistributionPattern::Pointwise
            && predecessor_state == VertexFinishedState::AllRunning
        {
            panic!(
                "Illegal JobGraph modification. Cannot run a program with partially finished vertices predeceased with all running ones. Task vertex {}({}) has a all running predecessor",
                vertex.name(),
                vertex.job_vertex_id()
            );
        }
    }
}

// Pinned `@Test`s in `VertexFinishedStateCheckerTest`:
// - testRestoringPartiallyFinishedChainsFailsWithoutUidHash ->
//   `mixed_operator_finished_state_in_one_vertex_panics`.
// - testRestoringPartiallyFinishedChainsFailsWithUidHash ->
//   `mixed_operator_finished_state_in_one_vertex_panics_with_a_user_defined_id`.
// - testAddingRunningOperatorBeforeFinishedOneFails ->
//   `fully_finished_vertex_with_an_all_running_predecessor_panics`.
// - testAddingPartiallyFinishedOperatorBeforeFinishedOneFails ->
//   `fully_finished_vertex_with_a_partially_finished_predecessor_panics`.
// - testAddingAllRunningOperatorBeforePartiallyFinishedOneWithAllToAllFails ->
//   `partially_finished_vertex_with_an_all_running_predecessor_over_all_to_all_panics`.
// - testAddingPartiallyFinishedOperatorBeforePartiallyFinishedOneWithAllToAllFails ->
//   `partially_finished_vertex_with_a_partially_finished_predecessor_over_all_to_all_panics`.
// - testAddingPartiallyFinishedOperatorBeforePartiallyFinishedOneWithPointwiseAndAllToAllFails ->
//   `an_all_to_all_edge_wins_over_a_pointwise_edge_from_the_same_predecessor_panics`
//   (plus, not pinned, the reverse edge order:
//   `an_all_to_all_edge_wins_even_when_it_comes_before_a_pointwise_edge_panics`).
// - testAddingAllRunningOperatorBeforePartiallyFinishedOneFails ->
//   `partially_finished_vertex_with_an_all_running_pointwise_predecessor_panics`.
//
// Added beyond the pin (the allowed paths Flink's own suite never exercises
// directly, since it only tests the throwing branches): a `Pointwise` edge
// from a `PartiallyFinished` predecessor is allowed
// (`partially_finished_vertex_with_a_partially_finished_pointwise_predecessor_is_allowed`),
// a `FullyFinished` vertex with no predecessors or only `FullyFinished`
// predecessors is allowed
// (`fully_finished_vertex_with_no_predecessors_is_allowed`,
// `fully_finished_vertex_with_a_fully_finished_predecessor_is_allowed`), an
// `AllRunning` vertex is never checked against its predecessors at all
// (`an_all_running_vertex_is_never_checked_against_predecessors`), and a
// `FullyFinished` vertex with two predecessors needs every one of them
// fully finished, not just one
// (`fully_finished_vertex_with_one_finished_and_one_unfinished_predecessor_panics`).
#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::operator_state::OperatorSubtaskState;
    use crate::checkpoint::plan::CheckpointTask;

    struct TestVertex {
        id: JobVertexId,
        name: &'static str,
        operator_ids: Vec<OperatorIdPair>,
        inputs: Vec<crate::jobgraph::JobEdge>,
    }

    impl CheckpointJobVertex for TestVertex {
        fn job_vertex_id(&self) -> JobVertexId {
            self.id
        }

        fn name(&self) -> &str {
            self.name
        }

        fn operator_ids(&self) -> Vec<OperatorIdPair> {
            self.operator_ids.clone()
        }

        fn is_input_vertex(&self) -> bool {
            self.inputs.is_empty()
        }

        fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
            Vec::new()
        }

        fn inputs(&self) -> Vec<crate::jobgraph::JobEdge> {
            self.inputs.clone()
        }
    }

    fn vertex(
        id: u64,
        name: &'static str,
        operator_ids: Vec<OperatorId>,
        inputs: Vec<crate::jobgraph::JobEdge>,
    ) -> Arc<dyn CheckpointJobVertex> {
        vertex_with_pairs(
            id,
            name,
            operator_ids
                .into_iter()
                .map(OperatorIdPair::generated_id_only)
                .collect(),
            inputs,
        )
    }

    fn vertex_with_pairs(
        id: u64,
        name: &'static str,
        operator_ids: Vec<OperatorIdPair>,
        inputs: Vec<crate::jobgraph::JobEdge>,
    ) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(TestVertex {
            id: JobVertexId::from_parts(id, 0),
            name,
            operator_ids,
            inputs,
        })
    }

    fn operator_state_for(id: OperatorId, state: VertexFinishedState) -> OperatorState {
        match state {
            VertexFinishedState::AllRunning => OperatorState::new(id, 2, 2),
            VertexFinishedState::PartiallyFinished => {
                let mut operator_state = OperatorState::new(id, 2, 2);
                operator_state
                    .put_state(0, OperatorSubtaskState::finished())
                    .unwrap();
                operator_state
            }
            VertexFinishedState::FullyFinished => OperatorState::new_fully_finished(id, 2, 2),
        }
    }

    fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| {
                payload
                    .downcast_ref::<&str>()
                    .map(|text| (*text).to_owned())
            })
            .unwrap_or_else(|| "non-string panic".to_owned())
    }

    fn expect_panic(
        tasks: Vec<Arc<dyn CheckpointJobVertex>>,
        states: HashMap<OperatorId, OperatorState>,
    ) -> String {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            validate_operators_finished_state(&tasks, &states);
        }));
        panic_text(outcome.expect_err("the modification is illegal and must panic"))
    }

    #[test]
    fn mixed_operator_finished_state_in_one_vertex_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "anon", vec![op1, op2], Vec::new());
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::FullyFinished),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::AllRunning),
            ),
        ]);

        let message = expect_panic(vec![vert1], states);
        assert_eq!(
            message,
            format!(
                "Can not restore vertex anon({}) which contain mixed operator finished state: [ALL_RUNNING, FULLY_FINISHED]",
                JobVertexId::from_parts(1, 0)
            )
        );
    }

    /// `testRestoringPartiallyFinishedChainsFailsWithUidHash`: the states are stored under the
    /// user-defined ids, which the lookup prefers when the checkpoint holds state under them.
    #[test]
    fn mixed_operator_finished_state_in_one_vertex_panics_with_a_user_defined_id() {
        let (generated1, generated2) = (OperatorId::new(1), OperatorId::new(2));
        let (user1, user2) = (OperatorId::new(11), OperatorId::new(12));
        let pair = |generated, user| {
            OperatorIdPair::of(generated, Some(user), None, None).expect("a pair")
        };
        let vert1 = vertex_with_pairs(
            1,
            "anon",
            vec![pair(generated1, user1), pair(generated2, user2)],
            Vec::new(),
        );
        let states = HashMap::from([
            (
                user1,
                operator_state_for(user1, VertexFinishedState::FullyFinished),
            ),
            (
                user2,
                operator_state_for(user2, VertexFinishedState::AllRunning),
            ),
        ]);

        let message = expect_panic(vec![vert1], states);
        assert_eq!(
            message,
            format!(
                "Can not restore vertex anon({}) which contain mixed operator finished state: [ALL_RUNNING, FULLY_FINISHED]",
                JobVertexId::from_parts(1, 0)
            )
        );
    }

    /// Not pinned: Flink's own `size() != 1` check on the (empty) set of
    /// per-operator states also fires for a vertex with zero operators,
    /// since `Collectors.toSet()` over an empty stream has size 0; the
    /// panic message's `Collectors.toList()` then formats the empty set as
    /// Java's empty-list `toString`, `"[]"`.
    #[test]
    fn a_vertex_with_no_operators_panics_with_an_empty_state_list() {
        let vert1 = vertex(1, "anon", Vec::new(), Vec::new());

        let message = expect_panic(vec![vert1], HashMap::new());
        assert_eq!(
            message,
            format!(
                "Can not restore vertex anon({}) which contain mixed operator finished state: []",
                JobVertexId::from_parts(1, 0)
            )
        );
    }

    #[test]
    fn fully_finished_vertex_with_an_all_running_predecessor_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![crate::jobgraph::JobEdge::new(
                JobVertexId::from_parts(1, 0),
                DistributionPattern::AllToAll,
            )],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::AllRunning),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::FullyFinished),
            ),
        ]);

        let message = expect_panic(vec![vert1, vert2], states);
        assert_eq!(
            message,
            format!(
                "Illegal JobGraph modification. Cannot run a program with fully finished vertices predeceased with the ones not fully finished. Task vertex vert2({}) has a predecessor not fully finished",
                JobVertexId::from_parts(2, 0)
            )
        );
    }

    /// Not pinned: with two predecessors, only one of them not fully
    /// finished must still panic (Flink's `allMatch` over every predecessor,
    /// not just one of them).
    #[test]
    fn fully_finished_vertex_with_one_finished_and_one_unfinished_predecessor_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let op3 = OperatorId::new(3);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(2, "vert2", vec![op2], Vec::new());
        let vert3 = vertex(
            3,
            "vert3",
            vec![op3],
            vec![
                crate::jobgraph::JobEdge::new(
                    JobVertexId::from_parts(1, 0),
                    DistributionPattern::AllToAll,
                ),
                crate::jobgraph::JobEdge::new(
                    JobVertexId::from_parts(2, 0),
                    DistributionPattern::AllToAll,
                ),
            ],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::FullyFinished),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::AllRunning),
            ),
            (
                op3,
                operator_state_for(op3, VertexFinishedState::FullyFinished),
            ),
        ]);

        let message = expect_panic(vec![vert1, vert2, vert3], states);
        assert_eq!(
            message,
            format!(
                "Illegal JobGraph modification. Cannot run a program with fully finished vertices predeceased with the ones not fully finished. Task vertex vert3({}) has a predecessor not fully finished",
                JobVertexId::from_parts(3, 0)
            )
        );
    }

    #[test]
    fn fully_finished_vertex_with_a_partially_finished_predecessor_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![crate::jobgraph::JobEdge::new(
                JobVertexId::from_parts(1, 0),
                DistributionPattern::AllToAll,
            )],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::PartiallyFinished),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::FullyFinished),
            ),
        ]);

        let message = expect_panic(vec![vert1, vert2], states);
        assert_eq!(
            message,
            format!(
                "Illegal JobGraph modification. Cannot run a program with fully finished vertices predeceased with the ones not fully finished. Task vertex vert2({}) has a predecessor not fully finished",
                JobVertexId::from_parts(2, 0)
            )
        );
    }

    #[test]
    fn partially_finished_vertex_with_an_all_running_predecessor_over_all_to_all_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![crate::jobgraph::JobEdge::new(
                JobVertexId::from_parts(1, 0),
                DistributionPattern::AllToAll,
            )],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::AllRunning),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::PartiallyFinished),
            ),
        ]);

        let message = expect_panic(vec![vert1, vert2], states);
        assert_eq!(
            message,
            format!(
                "Illegal JobGraph modification. Cannot run a program with partially finished vertices predeceased with running or partially finished ones and connected via the ALL_TO_ALL edges. Task vertex vert2({}) has a all running predecessor",
                JobVertexId::from_parts(2, 0)
            )
        );
    }

    #[test]
    fn partially_finished_vertex_with_a_partially_finished_predecessor_over_all_to_all_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![crate::jobgraph::JobEdge::new(
                JobVertexId::from_parts(1, 0),
                DistributionPattern::AllToAll,
            )],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::PartiallyFinished),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::PartiallyFinished),
            ),
        ]);

        let message = expect_panic(vec![vert1, vert2], states);
        assert_eq!(
            message,
            format!(
                "Illegal JobGraph modification. Cannot run a program with partially finished vertices predeceased with running or partially finished ones and connected via the ALL_TO_ALL edges. Task vertex vert2({}) has a partially finished predecessor",
                JobVertexId::from_parts(2, 0)
            )
        );
    }

    #[test]
    fn an_all_to_all_edge_wins_over_a_pointwise_edge_from_the_same_predecessor_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![
                crate::jobgraph::JobEdge::new(
                    JobVertexId::from_parts(1, 0),
                    DistributionPattern::Pointwise,
                ),
                crate::jobgraph::JobEdge::new(
                    JobVertexId::from_parts(1, 0),
                    DistributionPattern::AllToAll,
                ),
            ],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::PartiallyFinished),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::PartiallyFinished),
            ),
        ]);

        let message = expect_panic(vec![vert1, vert2], states);
        assert_eq!(
            message,
            format!(
                "Illegal JobGraph modification. Cannot run a program with partially finished vertices predeceased with running or partially finished ones and connected via the ALL_TO_ALL edges. Task vertex vert2({}) has a partially finished predecessor",
                JobVertexId::from_parts(2, 0)
            )
        );
    }

    /// Not pinned, but needed to distinguish the merge rule from a simpler
    /// "last edge wins" rule: here the `AllToAll` edge comes FIRST and the
    /// `Pointwise` edge comes second, the reverse order of the pinned
    /// `testAddingPartiallyFinishedOperatorBeforePartiallyFinishedOneWithPointwiseAndAllToAllFails`.
    /// The effective distribution must still be `AllToAll`.
    #[test]
    fn an_all_to_all_edge_wins_even_when_it_comes_before_a_pointwise_edge_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![
                crate::jobgraph::JobEdge::new(
                    JobVertexId::from_parts(1, 0),
                    DistributionPattern::AllToAll,
                ),
                crate::jobgraph::JobEdge::new(
                    JobVertexId::from_parts(1, 0),
                    DistributionPattern::Pointwise,
                ),
            ],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::PartiallyFinished),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::PartiallyFinished),
            ),
        ]);

        let message = expect_panic(vec![vert1, vert2], states);
        assert_eq!(
            message,
            format!(
                "Illegal JobGraph modification. Cannot run a program with partially finished vertices predeceased with running or partially finished ones and connected via the ALL_TO_ALL edges. Task vertex vert2({}) has a partially finished predecessor",
                JobVertexId::from_parts(2, 0)
            )
        );
    }

    /// Not pinned: with a `PartiallyFinished` predecessor, reading each
    /// edge's own `distribution_pattern()` instead of the merged map entry
    /// would still be indistinguishable from the merged rule here (see the
    /// two tests above): an unmerged `Pointwise` edge is allowed and the
    /// `AllToAll` edge panics either way, with the same message. Only an
    /// `AllRunning` predecessor with the `Pointwise` edge FIRST tells the
    /// two rules apart: the merged rule panics with the `ALL_TO_ALL`
    /// message (the `AllToAll` edge wins), while reading each edge's own
    /// pattern would reach the `Pointwise` edge first and panic with the
    /// "all running ones" message instead.
    #[test]
    fn an_all_to_all_edge_wins_over_a_pointwise_edge_even_with_an_all_running_predecessor_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![
                crate::jobgraph::JobEdge::new(
                    JobVertexId::from_parts(1, 0),
                    DistributionPattern::Pointwise,
                ),
                crate::jobgraph::JobEdge::new(
                    JobVertexId::from_parts(1, 0),
                    DistributionPattern::AllToAll,
                ),
            ],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::AllRunning),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::PartiallyFinished),
            ),
        ]);

        let message = expect_panic(vec![vert1, vert2], states);
        assert_eq!(
            message,
            format!(
                "Illegal JobGraph modification. Cannot run a program with partially finished vertices predeceased with running or partially finished ones and connected via the ALL_TO_ALL edges. Task vertex vert2({}) has a all running predecessor",
                JobVertexId::from_parts(2, 0)
            )
        );
    }

    #[test]
    fn partially_finished_vertex_with_an_all_running_pointwise_predecessor_panics() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![crate::jobgraph::JobEdge::new(
                JobVertexId::from_parts(1, 0),
                DistributionPattern::Pointwise,
            )],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::AllRunning),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::PartiallyFinished),
            ),
        ]);

        let message = expect_panic(vec![vert1, vert2], states);
        assert_eq!(
            message,
            format!(
                "Illegal JobGraph modification. Cannot run a program with partially finished vertices predeceased with all running ones. Task vertex vert2({}) has a all running predecessor",
                JobVertexId::from_parts(2, 0)
            )
        );
    }

    #[test]
    fn partially_finished_vertex_with_a_partially_finished_pointwise_predecessor_is_allowed() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![crate::jobgraph::JobEdge::new(
                JobVertexId::from_parts(1, 0),
                DistributionPattern::Pointwise,
            )],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::PartiallyFinished),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::PartiallyFinished),
            ),
        ]);

        validate_operators_finished_state(&[vert1, vert2], &states);
    }

    #[test]
    fn fully_finished_vertex_with_no_predecessors_is_allowed() {
        let op1 = OperatorId::new(1);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let states = HashMap::from([(
            op1,
            operator_state_for(op1, VertexFinishedState::FullyFinished),
        )]);

        validate_operators_finished_state(&[vert1], &states);
    }

    #[test]
    fn fully_finished_vertex_with_a_fully_finished_predecessor_is_allowed() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![crate::jobgraph::JobEdge::new(
                JobVertexId::from_parts(1, 0),
                DistributionPattern::AllToAll,
            )],
        );
        let states = HashMap::from([
            (
                op1,
                operator_state_for(op1, VertexFinishedState::FullyFinished),
            ),
            (
                op2,
                operator_state_for(op2, VertexFinishedState::FullyFinished),
            ),
        ]);

        validate_operators_finished_state(&[vert1, vert2], &states);
    }

    #[test]
    fn an_all_running_vertex_is_never_checked_against_predecessors() {
        let op1 = OperatorId::new(1);
        let op2 = OperatorId::new(2);
        let vert1 = vertex(1, "vert1", vec![op1], Vec::new());
        // vert2 has no entry at all in `states`, so it is `AllRunning`, and
        // its `AllToAll` edge from `vert1` (also `AllRunning`) would panic
        // if `vert2` were treated as partially or fully finished.
        let vert2 = vertex(
            2,
            "vert2",
            vec![op2],
            vec![crate::jobgraph::JobEdge::new(
                JobVertexId::from_parts(1, 0),
                DistributionPattern::AllToAll,
            )],
        );
        let states = HashMap::new();

        validate_operators_finished_state(&[vert1, vert2], &states);
    }
}
