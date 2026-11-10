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
// CheckpointMetadataLoadingTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Every @Test in the pinned class, mapped to an existing test below:
// - testAllStateRestored -> all_state_is_restored_when_operators_match.
// - testMaxParallelismMismatch -> a_max_parallelism_mismatch_panics.
// - testNonRestoredStateWhenDisallowed -> non_restored_state_panics_when_disallowed.
// - testNonRestoredStateWhenAllowed -> non_restored_state_is_skipped_when_allowed.
// - testUnmatchedCoordinatorOnlyStateFails -> unmatched_coordinator_only_state_panics.
//
// The pinned fixture's subtask state also carries input-channel and
// result-subpartition state (`setInputChannelState`/`setResultSubpartitionState`);
// channel state is deferred with that feature in this port (see
// docs/flink-port.md), so the ported fixture's subtask state carries only
// the managed operator state handle, which is what every pinned test
// actually exercises (`hasState()`/the coordinator-state-only case).
//
// Flink throws `IllegalStateException` for both the max-parallelism
// mismatch and the non-restored-state case, uncaught by its only caller;
// both are a panic here with Flink's exact message, ported as
// `#[should_panic(expected = "...")]`, not a `Result`. See
// `load_and_validate_checkpoint`'s doc comment.

use koral_runtime::checkpoint::{
    CheckpointJobVertex, CheckpointMetadata, CheckpointProperties, CheckpointTask, CheckpointType,
    JobManagerTaskRestore, OperatorState, OperatorSubtaskState, load_and_validate_checkpoint,
    store_checkpoint_metadata,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{ExecutionAttemptId, JobId};
use koral_runtime::graph::OperatorIdPair;
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::state::{
    ByteStreamStateHandle, CompletedCheckpointStorageLocation, OperatorStatePartitions,
    OperatorStreamStateHandle, RelativeFileStateHandle, StreamStateHandle,
};
use std::sync::Arc;

struct TestLocation {
    metadata: Arc<ByteStreamStateHandle>,
    pointer: String,
}

impl CompletedCheckpointStorageLocation for TestLocation {
    fn external_pointer(&self) -> &str {
        &self.pointer
    }

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        Arc::clone(&self.metadata) as Arc<dyn StreamStateHandle>
    }

    fn dispose_storage_location(&self) -> std::io::Result<()> {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }
}

/// A `CheckpointTask` stub exposing only `max_parallelism`, the single
/// member `load_and_validate_checkpoint` reads from it. Every other
/// method panics, so a call to any of them would fail the test loudly
/// rather than silently returning a placeholder.
struct TestTask {
    max_parallelism: i32,
}

impl CheckpointTask for TestTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn parallel_subtask_index(&self) -> usize {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn total_number_of_parallel_subtasks(&self) -> usize {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn max_parallelism(&self) -> i32 {
        self.max_parallelism
    }

    fn state(&self) -> ExecutionState {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn trigger_checkpoint(&self, _checkpoint_id: i64, _timestamp: i64) -> CompletableFuture<()> {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn notify_checkpoint_complete(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
        _last_subsumed_checkpoint_id: i64,
    ) {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn set_initial_state(&self, _restore: JobManagerTaskRestore) {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }
}

/// A `CheckpointJobVertex` stub exposing only `operator_ids` and
/// `task_vertices`, the two members `load_and_validate_checkpoint` reads.
struct TestVertex {
    operator_ids: Vec<OperatorId>,
    tasks: Vec<Arc<dyn CheckpointTask>>,
    rescalable: bool,
}

impl CheckpointJobVertex for TestVertex {
    fn can_rescale_max_parallelism(&self, _desired: i32) -> bool {
        self.rescalable
    }

    fn job_vertex_id(&self) -> koral_runtime::jobgraph::JobVertexId {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn name(&self) -> &str {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        self.operator_ids
            .clone()
            .into_iter()
            .map(OperatorIdPair::generated_id_only)
            .collect()
    }

    fn is_input_vertex(&self) -> bool {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks.clone()
    }
}

fn vertex_with_max_parallelism(
    operator_id: OperatorId,
    max_parallelism: i32,
) -> Arc<dyn CheckpointJobVertex> {
    Arc::new(TestVertex {
        operator_ids: vec![operator_id],
        tasks: vec![Arc::new(TestTask { max_parallelism })],
        rescalable: false,
    }) as Arc<dyn CheckpointJobVertex>
}

/// A vertex whose max parallelism was not set explicitly, so it can adopt another.
fn rescalable_vertex(
    operator_id: OperatorId,
    max_parallelism: i32,
) -> Arc<dyn CheckpointJobVertex> {
    Arc::new(TestVertex {
        operator_ids: vec![operator_id],
        tasks: vec![Arc::new(TestTask { max_parallelism })],
        rescalable: true,
    }) as Arc<dyn CheckpointJobVertex>
}

/// Flink's `loadAndValidateCheckpoint` accepts an operator state whose max
/// parallelism differs when the vertex can rescale its own.
#[test]
fn a_changed_max_parallelism_is_accepted_when_the_vertex_can_rescale() {
    let operator_id = OperatorId::new(1);
    let location = location_for(
        3,
        operator_state_with_subtask(operator_id, 2, 64),
        "dummy/pointer",
    );
    let tasks = vec![rescalable_vertex(operator_id, 128)];
    let loaded = load_and_validate_checkpoint(
        JobId::new(7),
        &tasks,
        location,
        false,
        savepoint_properties(),
    )
    .expect("the load succeeds");
    assert_eq!(loaded.operator_states().len(), 1);
}

/// A vertex with two task attempts whose max parallelism differ: pins
/// that `load_and_validate_checkpoint` reads the *first* task attempt's
/// max parallelism (matching `restore::check_parallelism_preconditions`'s
/// own `task_attempts[0]`), not the last.
fn vertex_with_two_tasks(
    operator_id: OperatorId,
    first_max_parallelism: i32,
    second_max_parallelism: i32,
) -> Arc<dyn CheckpointJobVertex> {
    Arc::new(TestVertex {
        operator_ids: vec![operator_id],
        tasks: vec![
            Arc::new(TestTask {
                max_parallelism: first_max_parallelism,
            }),
            Arc::new(TestTask {
                max_parallelism: second_max_parallelism,
            }),
        ],
        rescalable: false,
    }) as Arc<dyn CheckpointJobVertex>
}

/// A vertex with no deployed task attempts: `load_and_validate_checkpoint`
/// cannot read a max parallelism from it, and must not panic doing so.
fn vertex_with_no_tasks(operator_id: OperatorId) -> Arc<dyn CheckpointJobVertex> {
    Arc::new(TestVertex {
        operator_ids: vec![operator_id],
        tasks: Vec::new(),
        rescalable: false,
    }) as Arc<dyn CheckpointJobVertex>
}

fn savepoint_properties() -> CheckpointProperties {
    CheckpointProperties::new(
        false,
        CheckpointType::SAVEPOINT,
        false,
        false,
        false,
        false,
        false,
        false,
    )
}

/// A second, distinguishable set of properties, for pinning that the
/// metadata's own stored properties (`restored_properties`) and the
/// caller-supplied "live" properties are not swapped or dropped.
fn stored_properties() -> CheckpointProperties {
    CheckpointProperties::new(
        true,
        CheckpointType::FULL_CHECKPOINT,
        true,
        true,
        true,
        true,
        true,
        true,
    )
}

/// An operator state with one subtask carrying a managed operator state
/// handle (channel state is deferred; see the module mapping comment).
fn operator_state_with_subtask(
    operator_id: OperatorId,
    parallelism: usize,
    max_parallelism: i32,
) -> OperatorState {
    let mut state = OperatorState::new(operator_id, parallelism, max_parallelism);
    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(ByteStreamStateHandle::new("testHandler", Vec::new())),
    ));
    state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();
    state
}

fn location_for(
    checkpoint_id: i64,
    state: OperatorState,
    pointer: &str,
) -> Arc<dyn CompletedCheckpointStorageLocation> {
    location_for_with_properties(checkpoint_id, state, pointer, None)
}

fn location_for_with_properties(
    checkpoint_id: i64,
    state: OperatorState,
    pointer: &str,
    properties: Option<CheckpointProperties>,
) -> Arc<dyn CompletedCheckpointStorageLocation> {
    let mut metadata = CheckpointMetadata::new(checkpoint_id, vec![state]);
    if let Some(properties) = properties {
        metadata = metadata.with_properties(properties);
    }
    let mut bytes = Vec::new();
    store_checkpoint_metadata(&metadata, &mut bytes, None).unwrap();
    Arc::new(TestLocation {
        metadata: Arc::new(ByteStreamStateHandle::new("checkpoint", bytes)),
        pointer: pointer.to_owned(),
    }) as Arc<dyn CompletedCheckpointStorageLocation>
}

#[test]
fn all_state_is_restored_when_operators_match() {
    let job_id = JobId::new(7);
    let operator_id = OperatorId::new(1);
    let checkpoint_id = i64::from(i32::MAX) + 123_123;
    let parallelism = 12;

    let location = location_for_with_properties(
        checkpoint_id,
        operator_state_with_subtask(operator_id, parallelism, parallelism as i32),
        "dummy/pointer",
        Some(stored_properties()),
    );
    let tasks = vec![vertex_with_max_parallelism(operator_id, parallelism as i32)];

    let loaded =
        load_and_validate_checkpoint(job_id, &tasks, location, false, savepoint_properties())
            .unwrap();

    assert_eq!(loaded.job_id(), job_id);
    assert_eq!(loaded.checkpoint_id(), checkpoint_id);
    assert_eq!(loaded.operator_states().len(), 1);
    // Flink passes `0L, 0L` for timestamp/completion timestamp.
    assert_eq!(loaded.timestamp(), 0);
    assert_eq!(loaded.completion_timestamp(), 0);
    // The caller-supplied properties are the live ones; the metadata's
    // own stored properties become `restored_properties`. The two must
    // not be swapped or dropped.
    assert_eq!(loaded.properties(), savepoint_properties());
    assert_eq!(loaded.restored_properties(), Some(stored_properties()));
    // No retained state handles are ever passed in by this function; the
    // only size contribution is the one subtask's empty-byte handle (0).
    assert_eq!(loaded.state_size(), 0);
}

#[test]
#[should_panic(
    expected = "Failed to rollback to checkpoint/savepoint Checkpoint Metadata. Max parallelism mismatch between checkpoint/savepoint state and new program. Cannot map operator 00000000000000010000000000000000 with max parallelism 128 to new program with max parallelism 129."
)]
fn a_max_parallelism_mismatch_panics() {
    let operator_id = OperatorId::new(1);
    let parallelism = 128;

    let location = location_for(
        242,
        operator_state_with_subtask(operator_id, parallelism, parallelism as i32),
        "dummy/pointer",
    );
    let tasks = vec![vertex_with_max_parallelism(
        operator_id,
        parallelism as i32 + 1,
    )];

    let _ = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        false,
        savepoint_properties(),
    );
}

/// Flink still throws the mismatch exception even when
/// `allowNonRestoredState` is true: that flag only ever applies to an
/// operator with *no* matching vertex, never to one whose vertex exists
/// but disagrees on max parallelism.
#[test]
#[should_panic(
    expected = "Failed to rollback to checkpoint/savepoint Checkpoint Metadata. Max parallelism mismatch between checkpoint/savepoint state and new program. Cannot map operator 00000000000000010000000000000000 with max parallelism 10 to new program with max parallelism 11. This indicates that the program has been changed in a non-compatible way after the checkpoint/savepoint."
)]
fn a_max_parallelism_mismatch_panics_even_when_non_restored_state_is_allowed() {
    let operator_id = OperatorId::new(1);
    let location = location_for(
        1,
        operator_state_with_subtask(operator_id, 1, 10),
        "dummy/pointer",
    );
    let tasks = vec![vertex_with_max_parallelism(operator_id, 11)];

    let _ = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        true,
        savepoint_properties(),
    );
}

#[test]
#[should_panic(
    expected = "Failed to rollback to checkpoint/savepoint dummy/pointer. Cannot map checkpoint/savepoint state for operator 00000000000000010000000000000000 to the new program, because the operator is not available in the new program. If you want to allow to skip this, you can set the --allowNonRestoredState option on the CLI."
)]
fn non_restored_state_panics_when_disallowed() {
    let operator_id = OperatorId::new(1);
    let location = location_for(
        242,
        operator_state_with_subtask(operator_id, 9, 9),
        "dummy/pointer",
    );

    let _ =
        load_and_validate_checkpoint(JobId::new(1), &[], location, false, savepoint_properties());
}

#[test]
fn non_restored_state_is_skipped_when_allowed() {
    let operator_id = OperatorId::new(1);
    let location = location_for(
        242,
        operator_state_with_subtask(operator_id, 9, 9),
        "dummy/pointer",
    );

    let loaded =
        load_and_validate_checkpoint(JobId::new(1), &[], location, true, savepoint_properties())
            .unwrap();
    assert!(loaded.operator_states().is_empty());
}

#[test]
#[should_panic(
    expected = "Failed to rollback to checkpoint/savepoint dummy/pointer. Cannot map checkpoint/savepoint state for operator 00000000000000010000000000000000 to the new program, because the operator is not available in the new program. If you want to allow to skip this, you can set the --allowNonRestoredState option on the CLI."
)]
fn unmatched_coordinator_only_state_panics() {
    let operator_id = OperatorId::new(1);
    let max_parallelism = 1234;
    let mut state =
        OperatorState::new(operator_id, (max_parallelism / 2) as usize, max_parallelism);
    state
        .set_coordinator_state(Some(Arc::new(ByteStreamStateHandle::new(
            "coordinatorState",
            Vec::new(),
        ))))
        .unwrap();

    let location = location_for(42, state, "dummy/pointer");

    let _ =
        load_and_validate_checkpoint(JobId::new(1), &[], location, false, savepoint_properties());
}

/// Flink skips an unmapped, *fully finished* operator the same way it
/// skips an unmapped operator with no collected state: a
/// `FullyFinishedOperatorState` has neither a coordinator state nor any
/// subtask state, so `hasState()` over both is false and this is the
/// "skip the empty non-restored state" branch, not an error.
#[test]
fn an_unmapped_fully_finished_operator_is_silently_skipped() {
    let operator_id = OperatorId::new(1);
    let state = OperatorState::new_fully_finished(operator_id, 4, 4);
    let location = location_for(1, state, "dummy/pointer");

    let loaded =
        load_and_validate_checkpoint(JobId::new(1), &[], location, false, savepoint_properties())
            .unwrap();
    assert!(loaded.operator_states().is_empty());
}

/// A *mapped* fully finished operator state is kept intact, exactly like
/// any other matched state (its own max parallelism is still checked).
#[test]
fn a_mapped_fully_finished_operator_is_kept_intact() {
    let operator_id = OperatorId::new(1);
    let state = OperatorState::new_fully_finished(operator_id, 4, 4);
    let location = location_for(1, state, "dummy/pointer");
    let tasks = vec![vertex_with_max_parallelism(operator_id, 4)];

    let loaded = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        false,
        savepoint_properties(),
    )
    .unwrap();
    let operator_states = loaded.operator_states();
    let restored = operator_states
        .get(&operator_id)
        .expect("the fully finished operator state is kept");
    assert!(restored.is_fully_finished());
}

/// A *mapped* operator whose only state is a coordinator state (no
/// subtask ever reported) is kept, the matched counterpart of
/// `unmatched_coordinator_only_state_panics`.
#[test]
fn a_mapped_coordinator_only_state_is_kept() {
    let operator_id = OperatorId::new(1);
    let mut state = OperatorState::new(operator_id, 1, 1);
    state
        .set_coordinator_state(Some(Arc::new(ByteStreamStateHandle::new(
            "coordinatorState",
            vec![9],
        ))))
        .unwrap();
    let location = location_for(1, state, "dummy/pointer");
    let tasks = vec![vertex_with_max_parallelism(operator_id, 1)];

    let loaded = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        false,
        savepoint_properties(),
    )
    .unwrap();
    let operator_states = loaded.operator_states();
    let restored = operator_states
        .get(&operator_id)
        .expect("the coordinator-only state is kept");
    assert_eq!(
        restored.coordinator_state().unwrap().data(),
        &[9],
        "the coordinator state's own content must survive"
    );
}

/// A relative handle decoded through the exclusive directory resolved
/// from the location's own pointer (not a directory passed in some other
/// way): the positive case the lazy-resolution paragraph describes.
#[test]
fn a_relative_handle_resolves_through_the_pointer_derived_exclusive_dir() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    std::fs::write(&path, b"relative contents").unwrap();
    // The pointer is resolved like Flink's, which requires the `_metadata` file.
    std::fs::write(dir.path().join("_metadata"), b"").unwrap();

    let operator_id = OperatorId::new(1);
    let mut state = OperatorState::new(operator_id, 1, 1);
    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(RelativeFileStateHandle::new(
            Arc::new(koral_runtime::core::fs::StdFileSystem),
            path,
            "part".to_owned(),
            "relative contents".len() as i64,
        )),
    ));
    state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();

    let pointer = format!("file:{}", dir.path().display());
    let location = location_for(1, state, &pointer);
    let tasks = vec![vertex_with_max_parallelism(operator_id, 1)];

    let loaded = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        false,
        savepoint_properties(),
    )
    .unwrap();
    let operator_states = loaded.operator_states();
    let restored = operator_states.get(&operator_id).unwrap();
    let restored_handle = restored
        .state(0)
        .unwrap()
        .managed_operator_state()
        .unwrap()
        .delegate_state_handle();
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(
        &mut restored_handle.open_input_stream().unwrap(),
        &mut bytes,
    )
    .unwrap();
    assert_eq!(bytes, b"relative contents");
}

/// A relative handle whose checkpoint has an unparsable pointer: there is
/// no exclusive directory to resolve it against, so this must be a clean
/// `Err` from `load_checkpoint_metadata`, never a panic (the negative
/// counterpart of the test above).
#[test]
fn a_relative_handle_without_a_resolvable_pointer_is_a_clean_error() {
    let operator_id = OperatorId::new(1);
    let mut state = OperatorState::new(operator_id, 1, 1);
    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(RelativeFileStateHandle::new(
            Arc::new(koral_runtime::core::fs::StdFileSystem),
            std::path::PathBuf::from("/irrelevant/part"),
            "part".to_owned(),
            5,
        )),
    ));
    state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();

    // `store_checkpoint_metadata` is given no exclusive dir, so the
    // handle is written relative unconditionally; `"dummy/pointer"` then
    // cannot be resolved back into one at load time.
    let location = location_for(1, state, "dummy/pointer");

    let error =
        load_and_validate_checkpoint(JobId::new(1), &[], location, true, savepoint_properties())
            .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("without an exclusive checkpoint directory"),
        "unexpected error: {error}"
    );
}

// ----------------------------------------------------------------------------
//  Hostile input: metadata read from disk must never panic incorrectly.
//
//  A validation panic (the max-parallelism mismatch or non-restored-state
//  message) is acceptable for a mutated-but-still-decodable file: it is a
//  structural mismatch between a valid file and the job, exactly like the
//  pinned tests above, not file corruption. A file that fails to decode
//  at all must stay a clean `Err`; nothing here may panic with any other
//  message (an index-out-of-bounds, an arithmetic overflow, an `assert!`).
// ----------------------------------------------------------------------------

#[test]
fn a_vertex_with_no_task_attempts_is_not_validated_and_does_not_panic() {
    let operator_id = OperatorId::new(1);
    // The operator state declares a max parallelism the (task-less) vertex
    // has no way to compare against; this must not panic, and the state
    // must still be kept (matching `restore::check_parallelism_preconditions`'s
    // own choice for an empty vertex).
    let location = location_for(
        1,
        operator_state_with_subtask(operator_id, 5, 999_999),
        "dummy/pointer",
    );
    let tasks = vec![vertex_with_no_tasks(operator_id)];

    let loaded = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        false,
        savepoint_properties(),
    )
    .unwrap();
    assert_eq!(loaded.operator_states().len(), 1);
}

/// The first task attempt's max parallelism is read, not the last: a
/// vertex with two task attempts whose max parallelism disagree matches
/// the operator state's max parallelism only through the first.
#[test]
fn the_first_task_attempts_max_parallelism_is_the_one_compared() {
    let operator_id = OperatorId::new(1);
    let location = location_for(
        1,
        operator_state_with_subtask(operator_id, 1, 50),
        "dummy/pointer",
    );
    let tasks = vec![vertex_with_two_tasks(operator_id, 50, 999)];

    let loaded = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        false,
        savepoint_properties(),
    )
    .unwrap();
    assert_eq!(loaded.operator_states().len(), 1);
}

#[test]
#[should_panic(
    expected = "Failed to rollback to checkpoint/savepoint Checkpoint Metadata. Max parallelism mismatch between checkpoint/savepoint state and new program. Cannot map operator 00000000000000010000000000000000 with max parallelism 2147483647 to new program with max parallelism -2147483648. This indicates that the program has been changed in a non-compatible way after the checkpoint/savepoint."
)]
fn max_parallelism_extremes_panic_cleanly_with_flinks_message() {
    let operator_id = OperatorId::new(1);
    let location = location_for(
        1,
        operator_state_with_subtask(operator_id, 1, i32::MAX),
        "dummy/pointer",
    );
    let tasks = vec![vertex_with_max_parallelism(operator_id, i32::MIN)];

    let _ = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        false,
        savepoint_properties(),
    );
}

#[test]
fn a_later_vertex_claiming_the_same_operator_id_overwrites_the_earlier_one() {
    // Two different vertices both claim the same operator id, matching
    // `HashMap.put`'s own last-write-wins semantics for
    // `operatorToJobVertexMapping`; this must not panic, and the later
    // vertex's max parallelism is the one validated against.
    let operator_id = OperatorId::new(1);
    let location = location_for(
        1,
        operator_state_with_subtask(operator_id, 5, 50),
        "dummy/pointer",
    );
    let tasks = vec![
        vertex_with_max_parallelism(operator_id, 999),
        vertex_with_max_parallelism(operator_id, 50),
    ];

    let loaded = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        false,
        savepoint_properties(),
    )
    .unwrap();
    assert_eq!(loaded.operator_states().len(), 1);
}

#[test]
fn an_operator_id_with_no_vertex_at_all_and_no_state_is_silently_skipped() {
    // Not allowed, but the operator state has no coordinator state and no
    // subtask with state at all (parallelism with zero `put_state` calls):
    // Flink's own "skip the empty non-restored state" branch, not an error.
    let operator_id = OperatorId::new(1);
    let state = OperatorState::new(operator_id, 1, 1);
    let location = location_for(1, state, "dummy/pointer");

    let loaded =
        load_and_validate_checkpoint(JobId::new(1), &[], location, false, savepoint_properties())
            .unwrap();
    assert!(loaded.operator_states().is_empty());
}

#[test]
fn a_corrupt_metadata_file_is_a_clean_error_not_a_panic() {
    let location = Arc::new(TestLocation {
        metadata: Arc::new(ByteStreamStateHandle::new(
            "checkpoint",
            vec![0, 0, 0, 0, 0, 0, 0, 0],
        )),
        pointer: "dummy/pointer".to_owned(),
    }) as Arc<dyn CompletedCheckpointStorageLocation>;

    let result =
        load_and_validate_checkpoint(JobId::new(1), &[], location, false, savepoint_properties());
    assert!(result.is_err());
}

#[test]
fn an_opaque_pointer_the_resolver_cannot_parse_is_harmless_without_a_relative_handle() {
    // The pointer "dummy/pointer" is not a `"file:/..."` pointer at all;
    // `resolve_checkpoint_exclusive_dir` fails on it, but since this
    // checkpoint's only handle is a `ByteStreamStateHandle` (never needs
    // an exclusive directory), the failure must be silently absorbed, not
    // propagated, matching Flink's own lazy resolution.
    let operator_id = OperatorId::new(1);
    let location = location_for(
        1,
        operator_state_with_subtask(operator_id, 1, 7),
        "dummy/pointer",
    );
    let tasks = vec![vertex_with_max_parallelism(operator_id, 7)];

    let loaded = load_and_validate_checkpoint(
        JobId::new(1),
        &tasks,
        location,
        false,
        savepoint_properties(),
    )
    .unwrap();
    assert_eq!(loaded.operator_states().len(), 1);
}

/// A sweep over every byte of a realistic, multi-operator checkpoint
/// (truncations, and every byte offset flipped to several replacement
/// values), run with both `allow_non_restored_state` settings. A mutated
/// file must either decode-and-validate (`Ok`), fail to decode (`Err`),
/// or panic -- and if it panics, the message must be exactly one of
/// Flink's two validation messages, never anything else (an index panic,
/// an overflow, an `assert!`).
#[test]
fn a_byte_flip_and_truncation_sweep_never_panics_with_an_unexpected_message() {
    let dir = tempfile::tempdir().unwrap();
    let relative_path = dir.path().join("rel");
    std::fs::write(&relative_path, b"x").unwrap();
    std::fs::write(dir.path().join("_metadata"), b"").unwrap();

    let byte_operator = OperatorId::new(1);
    let relative_operator = OperatorId::new(2);
    let coordinator_only_operator = OperatorId::new(3);

    let mut byte_state = OperatorState::new(byte_operator, 2, 2);
    byte_state
        .put_state(
            0,
            OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
                OperatorStatePartitions::new(),
                Arc::new(ByteStreamStateHandle::new("b", vec![1, 2, 3])),
            )))),
        )
        .unwrap();
    byte_state
        .put_state(1, OperatorSubtaskState::finished())
        .unwrap();

    let mut relative_state = OperatorState::new(relative_operator, 1, 1);
    relative_state
        .put_state(
            0,
            OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
                OperatorStatePartitions::new(),
                Arc::new(RelativeFileStateHandle::new(
                    Arc::new(koral_runtime::core::fs::StdFileSystem),
                    relative_path,
                    "rel".to_owned(),
                    1,
                )),
            )))),
        )
        .unwrap();

    let mut coordinator_only_state = OperatorState::new(coordinator_only_operator, 1, 1);
    coordinator_only_state
        .set_coordinator_state(Some(Arc::new(ByteStreamStateHandle::new("c", vec![7]))))
        .unwrap();

    let metadata =
        CheckpointMetadata::new(1, vec![byte_state, relative_state, coordinator_only_state])
            .with_properties(savepoint_properties());
    let pointer = format!("file:{}", dir.path().display());
    let mut good_bytes = Vec::new();
    store_checkpoint_metadata(&metadata, &mut good_bytes, Some(dir.path())).unwrap();

    let tasks = vec![
        vertex_with_max_parallelism(byte_operator, 2),
        vertex_with_max_parallelism(relative_operator, 1),
    ];

    // Matches the full fixed text of Flink's two validation messages
    // (the only parts that vary across the sweep are the operator id and
    // the two parallelism numbers, which no single literal can pin), not
    // just a short, easily-false-positive prefix.
    let non_restored_prefix = format!(
        "Failed to rollback to checkpoint/savepoint {pointer}. Cannot map checkpoint/savepoint state for operator "
    );
    let matches_a_known_template = |message: &str| -> bool {
        let is_mismatch = message.starts_with(
            "Failed to rollback to checkpoint/savepoint Checkpoint Metadata. Max parallelism mismatch between checkpoint/savepoint state and new program. Cannot map operator ",
        ) && message.contains(" with max parallelism ")
            && message.contains(" to new program with max parallelism ")
            && message.ends_with(
                ". This indicates that the program has been changed in a non-compatible way after the checkpoint/savepoint.",
            );
        let is_non_restored = message.starts_with(&non_restored_prefix)
            && message.ends_with(
                " to the new program, because the operator is not available in the new program. If you want to allow to skip this, you can set the --allowNonRestoredState option on the CLI.",
            );
        is_mismatch || is_non_restored
    };
    let try_run = |bytes: Vec<u8>, allow: bool| {
        let location = Arc::new(TestLocation {
            metadata: Arc::new(ByteStreamStateHandle::new("checkpoint", bytes)),
            pointer: pointer.clone(),
        }) as Arc<dyn CompletedCheckpointStorageLocation>;
        let tasks = tasks.clone();
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            load_and_validate_checkpoint(
                JobId::new(1),
                &tasks,
                location,
                allow,
                savepoint_properties(),
            )
        }))
    };

    // The unmutated fixture itself must actually decode-and-validate
    // successfully, with all 3 operators kept (the unmapped
    // coordinator-only operator is matched by neither vertex, but has
    // state, so with `allow=false` it is expected to panic instead;
    // with `allow=true` it is skipped and only 2 remain).
    assert_eq!(
        try_run(good_bytes.clone(), true)
            .unwrap()
            .unwrap()
            .operator_states()
            .len(),
        2,
        "the unmutated fixture, including its relative handle, must decode cleanly"
    );

    let mut runs = 0usize;
    let mut panicked = 0usize;
    for allow in [false, true] {
        for end in 0..good_bytes.len() {
            runs += 1;
            let result = try_run(good_bytes[..end].to_vec(), allow);
            if let Err(payload) = result {
                panicked += 1;
                let message = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied())
                    .expect("panic payload must be a message string");
                assert!(
                    matches_a_known_template(message),
                    "unexpected panic message for a truncated file: {message}"
                );
            }
        }
        for offset in 0..good_bytes.len() {
            for replacement in [0u8, 1, 0x7f, 0x80, 0xff] {
                if good_bytes[offset] == replacement {
                    continue;
                }
                runs += 1;
                let mut mutated = good_bytes.clone();
                mutated[offset] = replacement;
                let result = try_run(mutated, allow);
                if let Err(payload) = result {
                    panicked += 1;
                    let message = payload
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .or_else(|| payload.downcast_ref::<&str>().copied())
                        .expect("panic payload must be a message string");
                    assert!(
                        matches_a_known_template(message),
                        "unexpected panic message at offset {offset} replacement {replacement:#x}: {message}"
                    );
                }
            }
        }
    }
    assert!(
        runs > 1000,
        "the sweep should cover well over a thousand cases, covered {runs}"
    );
    eprintln!(
        "byte-flip/truncation sweep: {runs} runs, {panicked} panicked (all with a known Flink message)"
    );
}

/// A vertex whose operator has a user-defined id besides its generated one.
struct PairVertex {
    pair: OperatorIdPair,
    tasks: Vec<Arc<dyn CheckpointTask>>,
}

impl CheckpointJobVertex for PairVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        JobVertexId::from_parts(1, 0)
    }

    fn name(&self) -> &str {
        "pair"
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        vec![self.pair.clone()]
    }

    fn is_input_vertex(&self) -> bool {
        panic!("not expected to be called by load_and_validate_checkpoint")
    }

    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks.clone()
    }
}

/// `Checkpoints.loadAndValidateCheckpoint` maps both ids of an `OperatorIDPair` to the vertex: a
/// state stored under the user-defined id is loaded, and its max parallelism is checked against
/// the vertex.
#[test]
fn a_state_under_the_user_defined_id_is_mapped_and_validated() {
    let generated = OperatorId::new(1);
    let user = OperatorId::new(11);
    let vertex = |max_parallelism| -> Arc<dyn CheckpointJobVertex> {
        Arc::new(PairVertex {
            pair: OperatorIdPair::of(generated, Some(user), None, None).unwrap(),
            tasks: vec![Arc::new(TestTask { max_parallelism })],
        })
    };

    let location = location_for(
        3,
        operator_state_with_subtask(user, 2, 128),
        "dummy/pointer",
    );
    let loaded = load_and_validate_checkpoint(
        JobId::new(7),
        &[vertex(128)],
        location,
        false,
        savepoint_properties(),
    )
    .expect("a state under the user-defined id loads without allowNonRestoredState");
    assert!(loaded.operator_states().contains_key(&user));

    let location = location_for(3, operator_state_with_subtask(user, 2, 64), "dummy/pointer");
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        load_and_validate_checkpoint(
            JobId::new(7),
            &[vertex(128)],
            location,
            false,
            savepoint_properties(),
        )
    }))
    .expect_err("the max parallelism of the state under the user-defined id is checked");
    let text = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(text.contains("Max parallelism mismatch"), "{text}");
}
