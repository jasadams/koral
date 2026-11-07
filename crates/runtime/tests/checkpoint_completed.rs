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
// {CompletedCheckpoint,CheckpointSubsumeHelper}.java and their tests at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// The synchronous-savepoint branch of canSubsume is unreachable: savepoint
// execution is deferred, so `CheckpointProperties::is_synchronous` is false.
//
// CompletedCheckpointTest's testRegisterStatesAtRegistry, testCompletedCheckpointStatsCallbacks
// and testIsJavaSerializable have no counterpart here and are not ported:
// the first needs a SharedStateRegistry, deferred with keyed/shared state;
// the second needs CompletedCheckpointStats, deferred with statistics; the
// third exercises Java's own Serializable contract, which has no Rust
// analogue to port.

use koral_runtime::checkpoint::{
    CheckpointProperties, CheckpointRetentionPolicy, CheckpointType, CompletedCheckpoint,
    OperatorState, OperatorSubtaskState, subsume,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::JobId;
use koral_runtime::jobgraph::{JobStatus, OperatorId};
use koral_runtime::state::{
    ByteStreamStateHandle, CompletedCheckpointStorageLocation, FileStateHandle,
    OperatorStatePartitions, OperatorStreamStateHandle, PhysicalStateHandleId, StateInputStream,
    StateObject, StreamStateHandle,
};
use koral_runtime::test_utils::NoopStateInputStream;
use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Debug)]
struct TestHandle {
    discarded: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
    size: i64,
    fail: bool,
}

impl StateObject for TestHandle {
    fn discard_state(&self) -> CompletableFuture<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = CompletableFuture::new();
        if self.fail {
            result.complete_exceptionally("handle discard failed");
        } else {
            self.discarded.store(true, Ordering::SeqCst);
            result.complete(());
        }
        result
    }
}

impl StreamStateHandle for TestHandle {
    fn open_input_stream(&self) -> std::io::Result<Box<dyn StateInputStream>> {
        Ok(Box::new(NoopStateInputStream))
    }

    fn as_bytes_if_in_memory(&self) -> Option<&[u8]> {
        None
    }

    fn stream_state_handle_id(&self) -> PhysicalStateHandleId {
        PhysicalStateHandleId::new("TestHandle")
    }

    fn state_size(&self) -> i64 {
        self.size
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct TestLocation {
    pointer: String,
    metadata: Arc<TestHandle>,
    disposed: Arc<AtomicBool>,
    dispose_calls: Arc<AtomicUsize>,
    fail: Arc<AtomicBool>,
}

impl CompletedCheckpointStorageLocation for TestLocation {
    fn external_pointer(&self) -> &str {
        &self.pointer
    }

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        Arc::clone(&self.metadata) as Arc<dyn StreamStateHandle>
    }

    fn dispose_storage_location(&self) -> std::io::Result<()> {
        self.dispose_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("location dispose failed"));
        }
        self.disposed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

struct Fixture {
    checkpoint: Arc<CompletedCheckpoint>,
    state: Arc<TestHandle>,
    metadata: Arc<TestHandle>,
    location: Arc<TestLocation>,
}

/// `OperatorState::discard_state` (Flink's `OperatorState.discardState`)
/// must discard every subtask's managed operator state handle, not stop
/// after the first or skip the loop entirely: this is the step
/// `CompletedCheckpoint::discard` relies on to empty a checkpoint
/// directory of real state files before the location's own
/// non-recursive dispose runs.
#[test]
fn operator_state_discard_state_discards_every_subtask_handle() {
    let mut state = OperatorState::new(OperatorId::new(9), 2, 2);
    let first_calls = Arc::new(AtomicUsize::new(0));
    let first_discarded = Arc::new(AtomicBool::new(false));
    let second_calls = Arc::new(AtomicUsize::new(0));
    let second_discarded = Arc::new(AtomicBool::new(false));
    state
        .put_state(
            0,
            OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
                OperatorStatePartitions::new(),
                Arc::new(TestHandle {
                    discarded: Arc::clone(&first_discarded),
                    calls: Arc::clone(&first_calls),
                    size: 1,
                    fail: false,
                }),
            )))),
        )
        .unwrap();
    state
        .put_state(
            1,
            OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
                OperatorStatePartitions::new(),
                Arc::new(TestHandle {
                    discarded: Arc::clone(&second_discarded),
                    calls: Arc::clone(&second_calls),
                    size: 1,
                    fail: false,
                }),
            )))),
        )
        .unwrap();

    state.discard_state().expect("every handle succeeds");
    assert_eq!(first_calls.load(Ordering::SeqCst), 1);
    assert!(first_discarded.load(Ordering::SeqCst));
    assert_eq!(second_calls.load(Ordering::SeqCst), 1);
    assert!(second_discarded.load(Ordering::SeqCst));
}

/// A failing subtask handle must NOT stop any other subtask (or the
/// coordinator handle) from being discarded, and `discard_state` itself
/// must still return `Ok`: Flink's `OperatorSubtaskState.discardState`
/// wraps the failure in its own `try`/`catch` and only logs, so the
/// failure never reaches `OperatorState.discardState` at all.
#[test]
fn operator_state_discard_state_swallows_a_failing_subtask_handle_and_discards_the_rest() {
    let mut state = OperatorState::new(OperatorId::new(9), 2, 2);
    let failing_calls = Arc::new(AtomicUsize::new(0));
    let failing_discarded = Arc::new(AtomicBool::new(false));
    state
        .put_state(
            0,
            OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
                OperatorStatePartitions::new(),
                Arc::new(TestHandle {
                    discarded: Arc::clone(&failing_discarded),
                    calls: Arc::clone(&failing_calls),
                    size: 1,
                    fail: true,
                }),
            )))),
        )
        .unwrap();
    let healthy_calls = Arc::new(AtomicUsize::new(0));
    let healthy_discarded = Arc::new(AtomicBool::new(false));
    state
        .put_state(
            1,
            OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
                OperatorStatePartitions::new(),
                Arc::new(TestHandle {
                    discarded: Arc::clone(&healthy_discarded),
                    calls: Arc::clone(&healthy_calls),
                    size: 1,
                    fail: false,
                }),
            )))),
        )
        .unwrap();
    state
        .set_coordinator_state(Some(Arc::new(ByteStreamStateHandle::new(
            "coord",
            vec![1, 2, 3],
        ))))
        .unwrap();

    state
        .discard_state()
        .expect("a failing subtask handle must not make discard_state fail, matching Flink");
    assert_eq!(failing_calls.load(Ordering::SeqCst), 1);
    assert!(!failing_discarded.load(Ordering::SeqCst));
    assert_eq!(
        healthy_calls.load(Ordering::SeqCst),
        1,
        "the second subtask must still be attempted after the first one's handle failed"
    );
    assert!(healthy_discarded.load(Ordering::SeqCst));
}

/// Subtask handles are discarded in subtask-index order (the
/// `BTreeMap<usize, _>` `subtask_states` iterates in): a recording fake
/// pins the exact order, not just that every handle eventually runs.
#[test]
fn operator_state_discard_state_discards_subtasks_in_index_order() {
    let order = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut state = OperatorState::new(OperatorId::new(9), 3, 3);
    for index in 0..3 {
        state
            .put_state(
                index,
                OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
                    OperatorStatePartitions::new(),
                    Arc::new(OrderedHandle {
                        order: Arc::clone(&order),
                        label: match index {
                            0 => "0",
                            1 => "1",
                            _ => "2",
                        },
                        fail: false,
                    }),
                )))),
            )
            .unwrap();
    }

    state.discard_state().unwrap();
    assert_eq!(*order.lock().unwrap(), vec!["0", "1", "2"]);
}

/// A second discard after a failed first discard must not re-discard
/// operator-state handles the first attempt already discarded: taking
/// the operator-states map (not cloning it) is what makes a retry
/// repeat only the metadata and the location, the same guarantee
/// `a_failed_retry_does_not_discard_the_state_handles_again` already
/// pins for the Koral-only `state_handles` list.
#[test]
fn a_failed_retry_does_not_discard_operator_state_handles_again() {
    let handle_calls = Arc::new(AtomicUsize::new(0));
    let handle_discarded = Arc::new(AtomicBool::new(false));
    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(TestHandle {
            discarded: Arc::clone(&handle_discarded),
            calls: Arc::clone(&handle_calls),
            size: 5,
            fail: false,
        }),
    ));
    let mut operator_state = OperatorState::new(OperatorId::new(1), 1, 1);
    operator_state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();
    let mut operator_states = HashMap::new();
    operator_states.insert(OperatorId::new(1), operator_state);

    let location = Arc::new(TestLocation {
        pointer: "memory://job/chk-9".to_owned(),
        metadata: Arc::new(TestHandle {
            discarded: Arc::new(AtomicBool::new(false)),
            calls: Arc::new(AtomicUsize::new(0)),
            size: 0,
            fail: false,
        }),
        disposed: Arc::new(AtomicBool::new(false)),
        dispose_calls: Arc::new(AtomicUsize::new(0)),
        fail: Arc::new(AtomicBool::new(true)),
    });
    let checkpoint = Arc::new(CompletedCheckpoint::new_with_operator_states(
        JobId::new(1),
        9,
        0,
        0,
        never_retain(),
        None,
        location.clone(),
        Vec::new(),
        operator_states,
    ));
    let discard = checkpoint.mark_as_discarded();
    discard.discard().expect_err("the location dispose fails");
    assert_eq!(handle_calls.load(Ordering::SeqCst), 1);
    assert!(handle_discarded.load(Ordering::SeqCst));

    location.fail.store(false, Ordering::SeqCst);
    discard.discard().unwrap();
    // The operator-states map was taken, so the retry only repeats
    // metadata and the location, not the already-discarded handle.
    assert_eq!(handle_calls.load(Ordering::SeqCst), 1);
    assert_eq!(location.dispose_calls.load(Ordering::SeqCst), 2);
}

fn checkpoint_with_job(id: i64, properties: CheckpointProperties, job: JobId) -> Fixture {
    let metadata = Arc::new(TestHandle {
        discarded: Arc::new(AtomicBool::new(false)),
        calls: Arc::new(AtomicUsize::new(0)),
        size: 3,
        fail: false,
    });
    let location = Arc::new(TestLocation {
        pointer: format!("memory://job/chk-{id}"),
        metadata: Arc::clone(&metadata),
        disposed: Arc::new(AtomicBool::new(false)),
        dispose_calls: Arc::new(AtomicUsize::new(0)),
        fail: Arc::new(AtomicBool::new(false)),
    });
    let state = Arc::new(TestHandle {
        discarded: Arc::new(AtomicBool::new(false)),
        calls: Arc::new(AtomicUsize::new(0)),
        size: 7,
        fail: false,
    });
    let checkpoint = Arc::new(CompletedCheckpoint::new(
        job,
        id,
        100 + id,
        200 + id,
        properties,
        None,
        location.clone(),
        vec![state.clone()],
    ));
    Fixture {
        checkpoint,
        state,
        metadata,
        location,
    }
}

fn checkpoint_with(id: i64, properties: CheckpointProperties) -> Fixture {
    checkpoint_with_job(id, properties, JobId::new(1))
}

fn retained_checkpoint_properties() -> CheckpointProperties {
    CheckpointProperties::new(
        false,
        CheckpointType::CHECKPOINT,
        false,
        true,
        true,
        true,
        true,
        false,
    )
}

fn never_retain() -> CheckpointProperties {
    CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::NeverRetainAfterTermination)
}

fn savepoint() -> CheckpointProperties {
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

#[test]
fn completed_checkpoint_discard_is_idempotent_and_releases_all_handles() {
    let fixture = checkpoint_with(4, never_retain());
    assert_eq!(fixture.checkpoint.state_size(), 7);
    assert_eq!(fixture.checkpoint.completion_timestamp(), 204);
    assert_eq!(fixture.checkpoint.external_pointer(), "memory://job/chk-4");
    let discard = fixture.checkpoint.mark_as_discarded();
    assert!(fixture.checkpoint.is_marked_as_discarded());
    assert!(!fixture.checkpoint.is_discarded());
    discard.discard().unwrap();
    assert!(fixture.checkpoint.is_discarded());
    assert!(fixture.state.discarded.load(Ordering::SeqCst));
    assert!(fixture.metadata.discarded.load(Ordering::SeqCst));
    assert!(fixture.location.disposed.load(Ordering::SeqCst));
    discard.discard().unwrap();
    assert_eq!(fixture.metadata.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.location.dispose_calls.load(Ordering::SeqCst), 1);
}

/// `CompletedCheckpoint::state_size` sums the operator state sizes and the
/// retained handle sizes with plain Java `long` addition, which wraps on overflow, so
/// the total wraps the same way. This exercises every fold the type sums through: the
/// operator states' own subtask-state fold, the retained-handles fold, and the outer
/// sum between the two.
#[test]
fn completed_checkpoint_state_size_wraps_like_java_long_addition() {
    let huge_subtask_state = |path: &str| {
        OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
            OperatorStatePartitions::new(),
            Arc::new(FileStateHandle::new(
                Arc::new(koral_runtime::core::fs::StdFileSystem),
                std::path::PathBuf::from(path),
                i64::MAX,
            )),
        ))))
    };
    let mut operator_state_one = OperatorState::new(OperatorId::new(1), 1, 1);
    operator_state_one
        .put_state(0, huge_subtask_state("a"))
        .unwrap();
    let mut operator_state_two = OperatorState::new(OperatorId::new(2), 1, 1);
    operator_state_two
        .put_state(0, huge_subtask_state("b"))
        .unwrap();
    // Two operator states of `i64::MAX` each: summing them is an independent place
    // the total wraps.
    let mut operator_states = HashMap::new();
    operator_states.insert(OperatorId::new(1), operator_state_one);
    operator_states.insert(OperatorId::new(2), operator_state_two);

    let huge_handle = |size: i64| {
        Arc::new(TestHandle {
            discarded: Arc::new(AtomicBool::new(false)),
            calls: Arc::new(AtomicUsize::new(0)),
            size,
            fail: false,
        }) as Arc<dyn StreamStateHandle>
    };
    let location = Arc::new(TestLocation {
        pointer: "memory://job/chk-huge".to_owned(),
        metadata: Arc::new(TestHandle {
            discarded: Arc::new(AtomicBool::new(false)),
            calls: Arc::new(AtomicUsize::new(0)),
            size: 0,
            fail: false,
        }),
        disposed: Arc::new(AtomicBool::new(false)),
        dispose_calls: Arc::new(AtomicUsize::new(0)),
        fail: Arc::new(AtomicBool::new(false)),
    });
    let checkpoint = CompletedCheckpoint::new_with_operator_states(
        JobId::new(1),
        1,
        0,
        0,
        never_retain(),
        None,
        location,
        vec![huge_handle(i64::MAX), huge_handle(i64::MAX)],
        operator_states,
    );
    // (MAX + MAX) for the operator states plus (MAX + MAX) for the retained handles.
    assert_eq!(
        checkpoint.state_size(),
        i64::MAX
            .wrapping_add(i64::MAX)
            .wrapping_add(i64::MAX.wrapping_add(i64::MAX))
    );
    assert_eq!(checkpoint.state_size(), -4);

    // The operator-state total and the retained-handle total are summed with a third
    // wrapping add: i64::MAX of each wraps to -2.
    let mut single_state = OperatorState::new(OperatorId::new(3), 1, 1);
    single_state.put_state(0, huge_subtask_state("c")).unwrap();
    let mut single = HashMap::new();
    single.insert(OperatorId::new(3), single_state);
    let location = Arc::new(TestLocation {
        pointer: "memory://job/chk-huge".to_owned(),
        metadata: Arc::new(TestHandle {
            discarded: Arc::new(AtomicBool::new(false)),
            calls: Arc::new(AtomicUsize::new(0)),
            size: 0,
            fail: false,
        }),
        disposed: Arc::new(AtomicBool::new(false)),
        dispose_calls: Arc::new(AtomicUsize::new(0)),
        fail: Arc::new(AtomicBool::new(false)),
    });
    let checkpoint = CompletedCheckpoint::new_with_operator_states(
        JobId::new(1),
        2,
        0,
        0,
        never_retain(),
        None,
        location,
        vec![huge_handle(i64::MAX)],
        single,
    );
    assert_eq!(checkpoint.state_size(), -2);
}

#[test]
fn concurrent_discard_releases_exactly_once() {
    let fixture = checkpoint_with(1, never_retain());
    let discard = fixture.checkpoint.mark_as_discarded();
    let mut threads = Vec::new();
    for _ in 0..4 {
        let discard = Arc::clone(&discard);
        threads.push(std::thread::spawn(move || discard.discard()));
    }
    for thread in threads {
        thread.join().unwrap().unwrap();
    }
    assert_eq!(fixture.metadata.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.location.dispose_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn failed_location_dispose_is_returned_and_retry_reruns_the_work() {
    let fixture = checkpoint_with(1, never_retain());
    fixture.location.fail.store(true, Ordering::SeqCst);
    let discard = fixture.checkpoint.mark_as_discarded();
    let error = discard
        .discard()
        .expect_err("the location failure is returned");
    assert!(error.to_string().contains("location dispose failed"));
    assert!(!fixture.checkpoint.is_discarded());
    // Metadata and state were still attempted once; the failed location was
    // attempted once and will be retried below.
    assert_eq!(fixture.metadata.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.location.dispose_calls.load(Ordering::SeqCst), 1);

    fixture.location.fail.store(false, Ordering::SeqCst);
    discard.discard().unwrap();
    assert!(fixture.checkpoint.is_discarded());
    assert_eq!(fixture.location.dispose_calls.load(Ordering::SeqCst), 2);
}

#[test]
fn failing_handle_future_is_returned_after_all_steps_run() {
    let failing = Arc::new(TestHandle {
        discarded: Arc::new(AtomicBool::new(false)),
        calls: Arc::new(AtomicUsize::new(0)),
        size: 5,
        fail: true,
    });
    let location = Arc::new(TestLocation {
        pointer: "memory://job/chk-9".to_owned(),
        metadata: Arc::new(TestHandle {
            discarded: Arc::new(AtomicBool::new(false)),
            calls: Arc::new(AtomicUsize::new(0)),
            size: 0,
            fail: false,
        }),
        disposed: Arc::new(AtomicBool::new(false)),
        dispose_calls: Arc::new(AtomicUsize::new(0)),
        fail: Arc::new(AtomicBool::new(false)),
    });
    let checkpoint = Arc::new(CompletedCheckpoint::new(
        JobId::new(1),
        9,
        0,
        0,
        never_retain(),
        None,
        location.clone(),
        vec![failing.clone()],
    ));
    let error = checkpoint
        .mark_as_discarded()
        .discard()
        .expect_err("the handle failure is returned");
    assert!(error.to_string().contains("handle discard failed"));
    assert_eq!(failing.calls.load(Ordering::SeqCst), 1);
    assert!(location.disposed.load(Ordering::SeqCst));
    assert!(!checkpoint.is_discarded());
}

#[test]
fn discard_async_propagates_an_error() {
    let fixture = checkpoint_with(1, never_retain());
    fixture.location.fail.store(true, Ordering::SeqCst);
    let discard = fixture.checkpoint.mark_as_discarded();
    let executor = Arc::new(koral_runtime::test_utils::TestExecutor::new());
    let future = discard.discard_async(executor.clone());
    executor.run_all();
    let error = future
        .get_timeout(Duration::from_secs(1))
        .expect_err("the async discard reports the failure");
    assert!(error.to_string().contains("location dispose failed"));
}

#[test]
fn discard_on_subsume_respects_the_property() {
    let default = checkpoint_with(1, never_retain());
    assert!(default.checkpoint.should_be_discarded_on_subsume());
    default
        .checkpoint
        .mark_as_discarded_on_subsume()
        .discard()
        .unwrap();
    assert!(default.state.discarded.load(Ordering::SeqCst));

    // forced=false, checkpoint type, discard subsumed=false, finished=true,
    // cancelled=true, failed=true, suspended=true, unclaimed=false.
    let retained = checkpoint_with(2, retained_checkpoint_properties());
    assert!(!retained.checkpoint.should_be_discarded_on_subsume());
    retained
        .checkpoint
        .mark_as_discarded_on_subsume()
        .discard()
        .unwrap();
    assert!(!retained.state.discarded.load(Ordering::SeqCst));
}

#[test]
fn shutdown_discard_follows_the_retention_policy() {
    let never = checkpoint_with(1, never_retain());
    assert!(
        never
            .checkpoint
            .should_be_discarded_on_shutdown(JobStatus::Finished)
    );
    assert!(
        never
            .checkpoint
            .should_be_discarded_on_shutdown(JobStatus::Canceled)
    );
    assert!(
        never
            .checkpoint
            .should_be_discarded_on_shutdown(JobStatus::Suspended)
    );

    let on_failure = checkpoint_with(
        2,
        CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::RetainOnFailure),
    );
    assert!(
        !on_failure
            .checkpoint
            .should_be_discarded_on_shutdown(JobStatus::Failed)
    );
    assert!(
        on_failure
            .checkpoint
            .should_be_discarded_on_shutdown(JobStatus::Finished)
    );

    let on_cancellation = checkpoint_with(
        3,
        CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::RetainOnCancellation),
    );
    assert!(
        !on_cancellation
            .checkpoint
            .should_be_discarded_on_shutdown(JobStatus::Canceled)
    );
    assert!(
        !on_cancellation
            .checkpoint
            .should_be_discarded_on_shutdown(JobStatus::Failed)
    );

    // forced=false, checkpoint type, discard subsumed=true, finished=true,
    // cancelled=true, failed=true, suspended=false, unclaimed=false.
    let retained_on_suspend = checkpoint_with(
        4,
        CheckpointProperties::new(
            false,
            CheckpointType::CHECKPOINT,
            true,
            true,
            true,
            true,
            false,
            false,
        ),
    );
    assert!(
        !retained_on_suspend
            .checkpoint
            .should_be_discarded_on_shutdown(JobStatus::Suspended)
    );
}

#[test]
fn checkpoints_match_compares_ids_and_jobs_in_order() {
    let first = checkpoint_with(1, never_retain()).checkpoint;
    let second = checkpoint_with(2, never_retain()).checkpoint;
    assert!(CompletedCheckpoint::checkpoints_match(
        &[Arc::clone(&first), Arc::clone(&second)],
        &[first, second]
    ));
    let other_job = checkpoint_with_job(1, never_retain(), JobId::new(2)).checkpoint;
    assert!(!CompletedCheckpoint::checkpoints_match(
        &[checkpoint_with(1, never_retain()).checkpoint],
        &[other_job]
    ));
    let reordered: Vec<_> = VecDeque::from([
        checkpoint_with(2, never_retain()).checkpoint,
        checkpoint_with(1, never_retain()).checkpoint,
    ])
    .into_iter()
    .collect();
    let ordered = vec![
        checkpoint_with(1, never_retain()).checkpoint,
        checkpoint_with(2, never_retain()).checkpoint,
    ];
    assert!(!CompletedCheckpoint::checkpoints_match(
        &ordered, &reordered
    ));
}

#[test]
fn restored_properties_and_debug_match_upstream_text() {
    let base = checkpoint_with(4, never_retain());
    let restored = CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::RetainOnFailure);
    let checkpoint = Arc::new(CompletedCheckpoint::new(
        JobId::new(1),
        4,
        104,
        204,
        never_retain(),
        Some(restored),
        base.location.clone(),
        vec![base.state.clone()],
    ));
    assert_eq!(checkpoint.restored_properties(), Some(restored));
    let debug = format!("{checkpoint:?}");
    assert!(debug.starts_with("Checkpoint 4 @ 104 for "), "{debug}");
    assert!(debug.ends_with("located at memory://job/chk-4"), "{debug}");
}

#[test]
fn subsume_keeps_the_bound_and_returns_the_largest_removed_id() {
    let mut checkpoints = VecDeque::from([
        checkpoint_with(0, never_retain()).checkpoint,
        checkpoint_with(1, never_retain()).checkpoint,
        checkpoint_with(2, never_retain()).checkpoint,
        checkpoint_with(3, never_retain()).checkpoint,
    ]);
    let mut removed = Vec::new();
    let last = {
        let mut action = |checkpoint: &Arc<CompletedCheckpoint>| {
            removed.push(checkpoint.checkpoint_id());
            Ok(())
        };
        subsume(&mut checkpoints, 2, &mut action)
    };
    assert_eq!(removed, vec![0, 1]);
    assert_eq!(last.map(|checkpoint| checkpoint.checkpoint_id()), Some(1));
    assert_eq!(checkpoints.len(), 2);
    assert_eq!(checkpoints[1].checkpoint_id(), 3);
}

#[test]
fn subsume_never_removes_the_latest_checkpoint() {
    let mut checkpoints = VecDeque::from([checkpoint_with(1, never_retain()).checkpoint]);
    let last = subsume(&mut checkpoints, 0, |_| Ok(()));
    assert!(last.is_none());
    assert_eq!(checkpoints.len(), 1);
    assert_eq!(checkpoints[0].checkpoint_id(), 1);
}

#[test]
fn subsume_protects_the_latest_non_savepoint_when_the_latest_is_a_savepoint() {
    let mut checkpoints = VecDeque::from([
        checkpoint_with(1, never_retain()).checkpoint,
        checkpoint_with(2, never_retain()).checkpoint,
        checkpoint_with(3, savepoint()).checkpoint,
    ]);
    let last = subsume(&mut checkpoints, 1, |_| Ok(()));
    assert_eq!(last.map(|checkpoint| checkpoint.checkpoint_id()), Some(1));
    assert_eq!(
        checkpoints
            .iter()
            .map(|checkpoint| checkpoint.checkpoint_id())
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
}

#[test]
fn subsume_removes_a_savepoint_in_the_middle() {
    let mut checkpoints = VecDeque::from([
        checkpoint_with(1, never_retain()).checkpoint,
        checkpoint_with(2, savepoint()).checkpoint,
        checkpoint_with(3, never_retain()).checkpoint,
    ]);
    let mut removed = Vec::new();
    let last = {
        let mut action = |checkpoint: &Arc<CompletedCheckpoint>| {
            removed.push(checkpoint.checkpoint_id());
            Ok(())
        };
        subsume(&mut checkpoints, 1, &mut action)
    };
    assert_eq!(removed, vec![1, 2]);
    assert_eq!(last.map(|checkpoint| checkpoint.checkpoint_id()), Some(2));
    assert_eq!(
        checkpoints
            .iter()
            .map(|checkpoint| checkpoint.checkpoint_id())
            .collect::<Vec<_>>(),
        vec![3]
    );
}

#[test]
fn subsume_action_failure_leaves_the_checkpoint_removed() {
    let mut checkpoints = VecDeque::from([
        checkpoint_with(1, never_retain()).checkpoint,
        checkpoint_with(2, never_retain()).checkpoint,
    ]);
    let last = subsume(&mut checkpoints, 1, |_| Err("discard failed".into()));
    assert_eq!(last.map(|checkpoint| checkpoint.checkpoint_id()), Some(1));
    assert_eq!(checkpoints.len(), 1);
}

#[test]
fn job_status_terminality_matches_upstream() {
    assert!(JobStatus::Finished.is_globally_terminal());
    assert!(JobStatus::Canceled.is_globally_terminal());
    assert!(JobStatus::Failed.is_globally_terminal());
    assert!(!JobStatus::Suspended.is_globally_terminal());
    assert!(JobStatus::Suspended.is_terminal());
    for state in [
        JobStatus::Initializing,
        JobStatus::Created,
        JobStatus::Running,
        JobStatus::Failing,
        JobStatus::Cancelling,
        JobStatus::Restarting,
        JobStatus::Reconciling,
    ] {
        assert!(!state.is_globally_terminal(), "{state:?}");
        assert!(!state.is_terminal(), "{state:?}");
    }
}

#[test]
fn a_failed_retry_does_not_discard_the_state_handles_again() {
    let failing_handle = Arc::new(TestHandle {
        discarded: Arc::new(AtomicBool::new(false)),
        calls: Arc::new(AtomicUsize::new(0)),
        size: 5,
        fail: true,
    });
    let location = Arc::new(TestLocation {
        pointer: "memory://job/chk-8".to_owned(),
        metadata: Arc::new(TestHandle {
            discarded: Arc::new(AtomicBool::new(false)),
            calls: Arc::new(AtomicUsize::new(0)),
            size: 0,
            fail: false,
        }),
        disposed: Arc::new(AtomicBool::new(false)),
        dispose_calls: Arc::new(AtomicUsize::new(0)),
        fail: Arc::new(AtomicBool::new(true)),
    });
    let checkpoint = Arc::new(CompletedCheckpoint::new(
        JobId::new(1),
        8,
        0,
        0,
        never_retain(),
        None,
        location.clone(),
        vec![failing_handle.clone()],
    ));
    let discard = checkpoint.mark_as_discarded();
    discard.discard().expect_err("the handle and location fail");
    assert_eq!(failing_handle.calls.load(Ordering::SeqCst), 1);
    assert_eq!(location.dispose_calls.load(Ordering::SeqCst), 1);

    location.fail.store(false, Ordering::SeqCst);
    discard.discard().unwrap();
    // The handle list was cleared, so the retry only repeats metadata/location.
    assert_eq!(failing_handle.calls.load(Ordering::SeqCst), 1);
    assert_eq!(location.dispose_calls.load(Ordering::SeqCst), 2);
    assert!(checkpoint.is_discarded());
}

#[test]
fn concurrent_discard_overlaps_but_releases_once() {
    let (entered_sender, entered_receiver) = std::sync::mpsc::channel();
    let (release_sender, release_receiver) = std::sync::mpsc::channel();
    let fixture = checkpoint_with(1, never_retain());
    let blocking_location = Arc::new(BlockingLocation {
        inner: Arc::clone(&fixture.location) as Arc<dyn CompletedCheckpointStorageLocation>,
        entered: std::sync::Mutex::new(Some(entered_sender)),
        release: std::sync::Mutex::new(Some(release_receiver)),
    });
    let checkpoint = Arc::new(CompletedCheckpoint::new(
        JobId::new(1),
        1,
        0,
        0,
        never_retain(),
        None,
        blocking_location,
        vec![fixture.state.clone()],
    ));
    let discard = checkpoint.mark_as_discarded();
    let first = {
        let discard = Arc::clone(&discard);
        std::thread::spawn(move || discard.discard())
    };
    entered_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("the first discard reached the location");
    let second = {
        let discard = Arc::clone(&discard);
        std::thread::spawn(move || discard.discard())
    };
    // The second caller must actually enter discard (and block on the phase
    // lock) before the first release, so the overlap is forced.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while checkpoint.discard_attempts() < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "the second discard never entered the contention point"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    release_sender.send(()).unwrap();
    first.join().unwrap().unwrap();
    second.join().unwrap().unwrap();
    assert_eq!(checkpoint.discard_attempts(), 2);
    assert_eq!(fixture.state.calls.load(Ordering::SeqCst), 1);
}

struct BlockingLocation {
    inner: Arc<dyn CompletedCheckpointStorageLocation>,
    entered: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl CompletedCheckpointStorageLocation for BlockingLocation {
    fn external_pointer(&self) -> &str {
        self.inner.external_pointer()
    }

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        self.inner.metadata_handle()
    }

    fn dispose_storage_location(&self) -> std::io::Result<()> {
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
        }
        if let Some(release) = self.release.lock().unwrap().take() {
            let _ = release.recv();
        }
        self.inner.dispose_storage_location()
    }
}

#[test]
fn discard_runs_metadata_then_state_then_location_and_keeps_the_first_error() {
    let order = Arc::new(std::sync::Mutex::new(Vec::new()));
    let metadata = Arc::new(OrderedHandle {
        order: Arc::clone(&order),
        label: "metadata",
        fail: true,
    });
    let state = Arc::new(OrderedHandle {
        order: Arc::clone(&order),
        label: "state",
        fail: true,
    });
    let location = Arc::new(OrderedLocation {
        order: Arc::clone(&order),
        metadata: Arc::clone(&metadata) as Arc<dyn StreamStateHandle>,
        fail: true,
    });
    let checkpoint = Arc::new(CompletedCheckpoint::new(
        JobId::new(1),
        1,
        0,
        0,
        never_retain(),
        None,
        location,
        vec![state as Arc<dyn StreamStateHandle>],
    ));
    let error = checkpoint
        .mark_as_discarded()
        .discard()
        .expect_err("both errors are collected");
    assert!(error.to_string().contains("metadata failure"), "{error}");
    assert_eq!(
        *order.lock().unwrap(),
        vec!["metadata", "state", "location"]
    );
}

#[derive(Debug)]
struct OrderedHandle {
    order: Arc<std::sync::Mutex<Vec<&'static str>>>,
    label: &'static str,
    fail: bool,
}

impl StateObject for OrderedHandle {
    fn discard_state(&self) -> CompletableFuture<()> {
        self.order.lock().unwrap().push(self.label);
        let future = CompletableFuture::new();
        if self.fail {
            future.complete_exceptionally(format!("{} failure", self.label));
        } else {
            future.complete(());
        }
        future
    }
}

impl StreamStateHandle for OrderedHandle {
    fn open_input_stream(&self) -> std::io::Result<Box<dyn StateInputStream>> {
        Ok(Box::new(NoopStateInputStream))
    }

    fn as_bytes_if_in_memory(&self) -> Option<&[u8]> {
        None
    }

    fn stream_state_handle_id(&self) -> PhysicalStateHandleId {
        PhysicalStateHandleId::new(self.label)
    }

    fn state_size(&self) -> i64 {
        0
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct OrderedLocation {
    order: Arc<std::sync::Mutex<Vec<&'static str>>>,
    metadata: Arc<dyn StreamStateHandle>,
    fail: bool,
}

impl CompletedCheckpointStorageLocation for OrderedLocation {
    fn external_pointer(&self) -> &str {
        "memory://ordered"
    }

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        Arc::clone(&self.metadata)
    }

    fn dispose_storage_location(&self) -> std::io::Result<()> {
        self.order.lock().unwrap().push("location");
        if self.fail {
            return Err(std::io::Error::other("location failure"));
        }
        Ok(())
    }
}

#[test]
fn subsume_keeps_the_latest_non_savepoint_and_removes_the_mid_savepoint() {
    let mut checkpoints = VecDeque::from([
        checkpoint_with(1, never_retain()).checkpoint,
        checkpoint_with(2, savepoint()).checkpoint,
        checkpoint_with(3, savepoint()).checkpoint,
    ]);
    let last = subsume(&mut checkpoints, 1, |_| Ok(()));
    assert_eq!(last.map(|checkpoint| checkpoint.checkpoint_id()), Some(2));
    assert_eq!(
        checkpoints
            .iter()
            .map(|checkpoint| checkpoint.checkpoint_id())
            .collect::<Vec<_>>(),
        vec![1, 3]
    );
}
