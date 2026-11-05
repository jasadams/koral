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

use koral_runtime::checkpoint::{
    CheckpointProperties, CheckpointRetentionPolicy, CheckpointType, CompletedCheckpoint, subsume,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::JobId;
use koral_runtime::jobgraph::JobStatus;
use koral_runtime::state::{CompletedCheckpointStorageLocation, StateObject, StreamStateHandle};
use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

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
    // Metadata and state were still attempted; the location was attempted twice.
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

    let retained = checkpoint_with(
        2,
        CheckpointProperties::new(
            false,
            CheckpointType::CHECKPOINT,
            false,
            true,
            true,
            true,
            true,
            false,
        ),
    );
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
