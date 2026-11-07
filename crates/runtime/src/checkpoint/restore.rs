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
// Modified for Koral from flink-runtime checkpoint/
// {JobManagerTaskRestore,StateAssignmentOperation}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's restore state assignment, reduced to the in-scope state model.
//!
//! The port restores at the same parallelism only: the in-memory checkpoint
//! stores serialized `SPLIT_DISTRIBUTE` list state, so key-group, channel,
//! broadcast, union and rescaling repartitioning are deferred. The mapping
//! checks and their messages match Flink where the reduced model can express
//! them.
//!
//! A vertex whose operator states are all `fully_finished` (FLIP-147) skips
//! the parallelism checks entirely, matching Flink's `hasNonFinishedState`
//! gate (a `FullyFinishedOperatorState` has no collected subtask states, so
//! it never reaches `assignAttemptState`), and every subtask of that vertex
//! is deployed as finished (`TaskStateSnapshot::finished_on_restore`).

use crate::checkpoint::operator_state::{OperatorState, TaskStateSnapshot};
use crate::checkpoint::plan::CheckpointJobVertex;
use crate::jobgraph::OperatorId;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Flink `JobManagerTaskRestore`: the initial state assigned to one task. No
/// derived `PartialEq`/`Eq`: its task state snapshot can carry an
/// `OperatorStreamStateHandle`, which has none yet (see docs/flink-port.md),
/// and nothing compares two of these for equality.
#[derive(Clone, Debug)]
pub struct JobManagerTaskRestore {
    checkpoint_id: i64,
    task_state_snapshot: TaskStateSnapshot,
}

impl JobManagerTaskRestore {
    pub fn new(checkpoint_id: i64, task_state_snapshot: TaskStateSnapshot) -> Self {
        Self {
            checkpoint_id,
            task_state_snapshot,
        }
    }

    pub const fn checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    pub fn task_state_snapshot(&self) -> &TaskStateSnapshot {
        &self.task_state_snapshot
    }
}

/// Flink `StateAssignmentOperation.assignStates`.
///
/// The first checkpoint state that cannot be mapped fails the restore with
/// Flink's message; `allow_non_restored_state` skips unmatched operator states.
/// Parallelism changes are refused because rescaling is deferred.
pub(crate) fn assign_states(
    checkpoint_id: i64,
    tasks: &[Arc<dyn CheckpointJobVertex>],
    operator_states: &HashMap<OperatorId, OperatorState>,
    allow_non_restored_state: bool,
) {
    let task_operator_ids: HashSet<OperatorId> = tasks
        .iter()
        .flat_map(|vertex| vertex.operator_ids())
        .collect();
    if !allow_non_restored_state {
        for operator_id in operator_states.keys() {
            if !task_operator_ids.contains(operator_id) {
                panic!("There is no operator for the state {operator_id}");
            }
        }
    }

    // Phase 1a: the mixed finished/unfinished check runs for every vertex,
    // regardless of subtask count, before any parallelism check. This
    // matches Flink's `buildStateAssignments` fully constructing every
    // `TaskStateAssignment` (and so raising every vertex's `checkState`)
    // before `repartitionState` ever runs a parallelism check.
    for vertex in tasks {
        vertex_is_fully_finished(vertex, operator_states);
    }

    // Phase 1b: validate every vertex that Flink would repartition. Flink
    // only validates vertices with collected state (hasNonFinishedState); a
    // vertex absent from the checkpoint, or fully finished, is not
    // validated.
    for vertex in tasks {
        let task_attempts = vertex.task_vertices();
        if task_attempts.is_empty() {
            continue;
        }
        // Defensive: a fully finished vertex's `has_collected_state` below
        // is already false (a fully finished `OperatorState` never has
        // subtask states), so this `continue` is redundant today. It is
        // kept so this phase does not rely on that invariant implicitly.
        if vertex_is_fully_finished(vertex, operator_states) {
            continue;
        }
        let has_collected_state = vertex.operator_ids().iter().any(|operator_id| {
            operator_states
                .get(operator_id)
                .is_some_and(|state| !state.subtask_states().is_empty())
        });
        if !has_collected_state {
            continue;
        }
        let parallelism = task_attempts.len();
        for operator_id in vertex.operator_ids() {
            let Some(operator_state) = operator_states.get(&operator_id) else {
                continue;
            };
            check_parallelism_preconditions(operator_state, vertex, parallelism);
        }
    }

    // Phase 2: assign only vertices with collected subtask state, or that are
    // fully finished. This is Flink's TaskStateAssignment.hasNonFinishedState/
    // isFullyFinished gate; a vertex wholly absent from the checkpoint
    // receives no initial state at all.
    for vertex in tasks {
        let task_attempts = vertex.task_vertices();
        if task_attempts.is_empty() {
            continue;
        }

        if vertex_is_fully_finished(vertex, operator_states) {
            for task in &task_attempts {
                task.set_initial_state(JobManagerTaskRestore::new(
                    checkpoint_id,
                    TaskStateSnapshot::finished_on_restore(),
                ));
            }
            continue;
        }

        let has_collected_state = vertex.operator_ids().iter().any(|operator_id| {
            operator_states
                .get(operator_id)
                .is_some_and(|state| !state.subtask_states().is_empty())
        });
        if !has_collected_state {
            continue;
        }

        for (subtask_index, task) in task_attempts.iter().enumerate() {
            let mut snapshot = TaskStateSnapshot::new();
            for operator_id in vertex.operator_ids() {
                let subtask_state = operator_states
                    .get(&operator_id)
                    .and_then(|state| state.subtask_states().get(&subtask_index))
                    .cloned()
                    .unwrap_or_default();
                snapshot = snapshot.with_state(operator_id, subtask_state);
            }
            task.set_initial_state(JobManagerTaskRestore::new(checkpoint_id, snapshot));
        }
    }
}

/// Flink `TaskStateAssignment.isFullyFinished`, with the constructor's
/// "mixed finished and unfinished operators" `checkState` folded in. A
/// missing operator stands in for Flink's freshly constructed, non-finished
/// `OperatorState` for an operator absent from the checkpoint, so it counts
/// as not finished rather than being skipped.
fn vertex_is_fully_finished(
    vertex: &Arc<dyn CheckpointJobVertex>,
    operator_states: &HashMap<OperatorId, OperatorState>,
) -> bool {
    let mut any_finished = false;
    let mut all_finished = true;
    for operator_id in vertex.operator_ids() {
        let is_finished = operator_states
            .get(&operator_id)
            .is_some_and(OperatorState::is_fully_finished);
        any_finished |= is_finished;
        all_finished &= is_finished;
    }
    if any_finished {
        assert!(
            all_finished,
            "JobVertex could not have mixed finished and unfinished operators"
        );
    }
    any_finished
}

fn check_parallelism_preconditions(
    operator_state: &OperatorState,
    vertex: &Arc<dyn CheckpointJobVertex>,
    parallelism: usize,
) {
    let parallelism_i64 = i64::try_from(parallelism).unwrap_or(i64::MAX);
    if i64::from(operator_state.max_parallelism()) < parallelism_i64 {
        panic!(
            "The state for task {} can not be restored. The maximum parallelism ({}) of the restored state is lower than the configured parallelism ({}). Please reduce the parallelism of the task to be lower or equal to the maximum parallelism.",
            vertex.job_vertex_id(),
            operator_state.max_parallelism(),
            parallelism
        );
    }
    // The vertex's current maximum is read again for every operator, since an earlier
    // operator may have changed it.
    let max_parallelism = vertex.task_vertices()[0].max_parallelism();
    if operator_state.max_parallelism() != max_parallelism {
        if vertex.can_rescale_max_parallelism(operator_state.max_parallelism()) {
            vertex.set_max_parallelism(operator_state.max_parallelism());
        } else {
            panic!(
                "The maximum parallelism ({}) with which the latest checkpoint of the execution job vertex {} has been taken and the current maximum parallelism ({}) changed. This is currently not supported.",
                operator_state.max_parallelism(),
                vertex.job_vertex_id(),
                max_parallelism
            );
        }
    }
    if operator_state.parallelism() != parallelism {
        panic!(
            "The state for task {} can not be restored. The parallelism ({}) of the restored state does not match the configured parallelism ({}). Koral restores only same-parallelism state.",
            vertex.job_vertex_id(),
            operator_state.parallelism(),
            parallelism
        );
    }
}
