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

/// The state a vertex receives for each of its operators, by the operator's generated id: the
/// state found under the user-defined id if the checkpoint has one, else under the generated id
/// (Flink `StateAssignmentOperation.buildStateAssignments`). A state is given to one operator
/// only, and an operator with none has no entry.
type VertexStates<'a> = HashMap<OperatorId, &'a OperatorState>;

/// Flink `StateAssignmentOperation.assignStates`.
///
/// Operator state is matched by identity: an operator's user-defined id (`setUidHash`) when the
/// checkpoint holds state under it, else its generated id. A checkpoint state that no operator
/// of the job maps to fails the restore with Flink's message unless `allow_non_restored_state`
/// skips it. Parallelism changes are refused because rescaling is deferred.
pub(crate) fn assign_states(
    checkpoint_id: i64,
    tasks: &[Arc<dyn CheckpointJobVertex>],
    operator_states: &HashMap<OperatorId, OperatorState>,
    allow_non_restored_state: bool,
) {
    // Flink `checkStateMappingCompleteness`: every id a state could be stored under.
    let task_operator_ids: HashSet<OperatorId> = tasks
        .iter()
        .flat_map(|vertex| vertex.operator_ids())
        .flat_map(|pair| {
            std::iter::once(pair.generated_operator_id()).chain(pair.user_defined_operator_id())
        })
        .collect();
    if !allow_non_restored_state {
        for operator_id in operator_states.keys() {
            if !task_operator_ids.contains(operator_id) {
                panic!("There is no operator for the state {operator_id}");
            }
        }
    }

    // Flink `buildStateAssignments`: the states of the operators of each vertex.
    let mut local_operators: HashMap<OperatorId, &OperatorState> = operator_states
        .iter()
        .map(|(id, state)| (*id, state))
        .collect();
    let vertex_states: Vec<VertexStates<'_>> = tasks
        .iter()
        .map(|vertex| {
            let mut states = VertexStates::new();
            for pair in vertex.operator_ids() {
                let operator_id = pair
                    .user_defined_operator_id()
                    .filter(|id| local_operators.contains_key(id))
                    .unwrap_or_else(|| pair.generated_operator_id());
                if let Some(state) = local_operators.remove(&operator_id) {
                    states.insert(pair.generated_operator_id(), state);
                }
            }
            states
        })
        .collect();

    // Phase 1a: the mixed finished/unfinished check runs for every vertex,
    // regardless of subtask count, before any parallelism check. This
    // matches Flink's `buildStateAssignments` fully constructing every
    // `TaskStateAssignment` (and so raising every vertex's `checkState`)
    // before `repartitionState` ever runs a parallelism check.
    for (vertex, states) in tasks.iter().zip(&vertex_states) {
        vertex_is_fully_finished(vertex, states);
    }

    // Phase 1b: validate every vertex that Flink would repartition. Flink
    // only validates vertices with collected state (hasNonFinishedState); a
    // vertex absent from the checkpoint, or fully finished, is not
    // validated.
    for (vertex, states) in tasks.iter().zip(&vertex_states) {
        let task_attempts = vertex.task_vertices();
        if task_attempts.is_empty() {
            continue;
        }
        // Defensive: a fully finished vertex's `has_collected_state` below
        // is already false (a fully finished `OperatorState` never has
        // subtask states), so this `continue` is redundant today. It is
        // kept so this phase does not rely on that invariant implicitly.
        if vertex_is_fully_finished(vertex, states) {
            continue;
        }
        if !has_collected_state(states) {
            continue;
        }
        let parallelism = task_attempts.len();
        for pair in vertex.operator_ids() {
            if let Some(operator_state) = states.get(&pair.generated_operator_id()) {
                check_parallelism_preconditions(operator_state, vertex, parallelism);
            }
        }
    }

    // Phase 2: assign only vertices with collected subtask state, or that are
    // fully finished. This is Flink's TaskStateAssignment.hasNonFinishedState/
    // isFullyFinished gate; a vertex wholly absent from the checkpoint
    // receives no initial state at all.
    for (vertex, states) in tasks.iter().zip(&vertex_states) {
        let task_attempts = vertex.task_vertices();
        if task_attempts.is_empty() {
            continue;
        }

        if vertex_is_fully_finished(vertex, states) {
            for task in &task_attempts {
                task.set_initial_state(JobManagerTaskRestore::new(
                    checkpoint_id,
                    TaskStateSnapshot::finished_on_restore(),
                ));
            }
            continue;
        }

        if !has_collected_state(states) {
            continue;
        }

        for (subtask_index, task) in task_attempts.iter().enumerate() {
            let mut snapshot = TaskStateSnapshot::new();
            for pair in vertex.operator_ids() {
                let subtask_state = states
                    .get(&pair.generated_operator_id())
                    .and_then(|state| state.subtask_states().get(&subtask_index))
                    .cloned()
                    .unwrap_or_default();
                snapshot = snapshot.with_state(pair.generated_operator_id(), subtask_state);
            }
            task.set_initial_state(JobManagerTaskRestore::new(checkpoint_id, snapshot));
        }
    }
}

/// Whether any operator of the vertex has state to assign.
fn has_collected_state(states: &VertexStates<'_>) -> bool {
    states
        .values()
        .any(|state| !state.subtask_states().is_empty())
}

/// Flink `TaskStateAssignment.isFullyFinished`, with the constructor's
/// "mixed finished and unfinished operators" `checkState` folded in. An
/// operator without state stands in for Flink's freshly constructed,
/// non-finished `OperatorState`, so it counts as not finished rather than
/// being skipped.
fn vertex_is_fully_finished(
    vertex: &Arc<dyn CheckpointJobVertex>,
    states: &VertexStates<'_>,
) -> bool {
    let mut any_finished = false;
    let mut all_finished = true;
    for pair in vertex.operator_ids() {
        let is_finished = states
            .get(&pair.generated_operator_id())
            .is_some_and(|state| state.is_fully_finished());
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::operator_state::OperatorSubtaskState;
    use crate::checkpoint::plan::CheckpointTask;
    use crate::concurrent::CompletableFuture;
    use crate::coordination::ExecutionAttemptId;
    use crate::graph::OperatorIdPair;
    use crate::jobgraph::{ExecutionState, JobVertexId};
    use crate::state::{ByteStreamStateHandle, OperatorStatePartitions, OperatorStreamStateHandle};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Mutex;

    struct Task {
        restored: Mutex<Option<JobManagerTaskRestore>>,
    }

    impl CheckpointTask for Task {
        fn attempt_id(&self) -> ExecutionAttemptId {
            ExecutionAttemptId::new(0, 0)
        }
        fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
            unreachable!("the restore does not ask a task for its vertex")
        }
        fn parallel_subtask_index(&self) -> usize {
            0
        }
        fn total_number_of_parallel_subtasks(&self) -> usize {
            1
        }
        fn max_parallelism(&self) -> i32 {
            128
        }
        fn state(&self) -> ExecutionState {
            ExecutionState::Running
        }
        fn trigger_checkpoint(&self, _: i64, _: i64) -> CompletableFuture<()> {
            CompletableFuture::completed(())
        }
        fn notify_checkpoint_complete(&self, _: i64, _: i64, _: i64) {}
        fn set_initial_state(&self, restore: JobManagerTaskRestore) {
            *self.restored.lock().unwrap() = Some(restore);
        }
    }

    struct Vertex {
        pairs: Vec<OperatorIdPair>,
        task: Arc<Task>,
    }

    impl CheckpointJobVertex for Vertex {
        fn job_vertex_id(&self) -> JobVertexId {
            JobVertexId::from_parts(1, 0)
        }
        fn name(&self) -> &str {
            "vertex"
        }
        fn operator_ids(&self) -> Vec<OperatorIdPair> {
            self.pairs.clone()
        }
        fn is_input_vertex(&self) -> bool {
            true
        }
        fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
            vec![Arc::clone(&self.task) as Arc<dyn CheckpointTask>]
        }
    }

    fn state_of(id: OperatorId, bytes: &[u8]) -> OperatorState {
        let mut state = OperatorState::new(id, 1, 128);
        state
            .put_state(
                0,
                OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
                    OperatorStatePartitions::new(),
                    Arc::new(ByteStreamStateHandle::new("test", bytes.to_vec())),
                )))),
            )
            .unwrap();
        state
    }

    fn vertex(pairs: Vec<OperatorIdPair>) -> (Arc<dyn CheckpointJobVertex>, Arc<Task>) {
        let task = Arc::new(Task {
            restored: Mutex::new(None),
        });
        (
            Arc::new(Vertex {
                pairs,
                task: Arc::clone(&task),
            }),
            task,
        )
    }

    fn pair(generated: u128, user: Option<u128>) -> OperatorIdPair {
        OperatorIdPair::of(
            OperatorId::new(generated),
            user.map(OperatorId::new),
            None,
            None,
        )
        .unwrap()
    }

    /// The bytes of the state the task received for the operator.
    fn assigned_bytes(task: &Task, operator: u128) -> Option<Vec<u8>> {
        task.restored.lock().unwrap().as_ref().and_then(|restore| {
            restore
                .task_state_snapshot()
                .subtask_state_by_operator_id(OperatorId::new(operator))
                .and_then(OperatorSubtaskState::managed_operator_state)
                .and_then(|handle| handle.delegate_state_handle().as_bytes_if_in_memory())
                .map(<[u8]>::to_vec)
        })
    }

    fn assigned(task: &Task, operator: u128) -> bool {
        task.restored
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|restore| {
                restore
                    .task_state_snapshot()
                    .subtask_state_by_operator_id(OperatorId::new(operator))
                    .map(OperatorSubtaskState::has_state)
            })
            .unwrap_or(false)
    }

    fn panic_text(result: std::thread::Result<()>) -> String {
        let payload = result.expect_err("the restore panics");
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| {
                payload
                    .downcast_ref::<&str>()
                    .map(|text| (*text).to_owned())
            })
            .unwrap_or_default()
    }

    #[test]
    fn state_under_the_generated_id_goes_to_the_operator() {
        let (vertex, task) = vertex(vec![pair(1, None)]);
        let states = HashMap::from([(OperatorId::new(1), state_of(OperatorId::new(1), b"a"))]);
        assign_states(7, &[vertex], &states, false);
        assert!(assigned(&task, 1));
    }

    /// `StateAssignmentOperation.buildStateAssignments`: state stored under the user-defined id
    /// (`setUidHash`) goes to the operator, handed over under its generated id.
    #[test]
    fn state_under_the_user_defined_id_goes_to_the_operator_under_its_generated_id() {
        let (vertex, task) = vertex(vec![pair(1, Some(11))]);
        let states = HashMap::from([(OperatorId::new(11), state_of(OperatorId::new(11), b"a"))]);
        assign_states(7, &[vertex], &states, false);
        assert!(assigned(&task, 1));
        assert!(!assigned(&task, 11));
    }

    /// The user-defined id wins when the checkpoint holds state under both; the other state is
    /// left unmatched without failing, as the generated id is an id of the job.
    #[test]
    fn the_user_defined_id_is_preferred_when_both_have_state() {
        let (vertex, task) = vertex(vec![pair(1, Some(11))]);
        let states = HashMap::from([
            (
                OperatorId::new(1),
                state_of(OperatorId::new(1), b"generated"),
            ),
            (OperatorId::new(11), state_of(OperatorId::new(11), b"user")),
        ]);
        assign_states(7, &[vertex], &states, false);
        assert_eq!(assigned_bytes(&task, 1).as_deref(), Some(&b"user"[..]));
    }

    /// `checkStateMappingCompleteness`: a state no operator maps to fails the restore with
    /// Flink's message, unless the job allows non restored state.
    #[test]
    fn state_without_an_operator_fails_unless_it_is_allowed_to_be_skipped() {
        let states = HashMap::from([
            (OperatorId::new(1), state_of(OperatorId::new(1), b"a")),
            (OperatorId::new(99), state_of(OperatorId::new(99), b"gone")),
        ]);
        let (vertex_a, _) = vertex(vec![pair(1, Some(11))]);
        let text = panic_text(catch_unwind(AssertUnwindSafe(|| {
            assign_states(7, &[vertex_a], &states, false)
        })));
        assert_eq!(
            text,
            format!("There is no operator for the state {}", OperatorId::new(99))
        );

        let (vertex_b, task) = vertex(vec![pair(1, Some(11))]);
        assign_states(7, &[vertex_b], &states, true);
        assert!(assigned(&task, 1));
    }

    /// An operator that was added has no state; the others keep theirs, and a vertex with no
    /// state at all receives none.
    #[test]
    fn an_added_operator_does_not_invalidate_the_others() {
        let (vertex, task) = vertex(vec![pair(1, None), pair(2, None)]);
        let states = HashMap::from([(OperatorId::new(1), state_of(OperatorId::new(1), b"a"))]);
        assign_states(7, &[vertex], &states, false);
        assert!(assigned(&task, 1));
        assert!(!assigned(&task, 2));

        let (empty, empty_task) = vertex_with_none();
        assign_states(7, &[empty], &states, true);
        assert!(empty_task.restored.lock().unwrap().is_none());
    }

    fn vertex_with_none() -> (Arc<dyn CheckpointJobVertex>, Arc<Task>) {
        vertex(vec![pair(3, None)])
    }
}
