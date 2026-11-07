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
// {CompletedCheckpointStoreTest,StandaloneCompletedCheckpointStoreTest,
// CheckpointsCleaner}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// The shared-state registry cases are deferred with durable/incremental
// storage; the store tests keep the retention, subsumption, shutdown and
// cleaner behaviour. `testAddCheckpointWithFailedRemove` is not ported: the
// Rust subsumption action (adding to the cleaner) cannot throw, and the helper
// already tolerates an action error.

use koral_runtime::checkpoint::{
    CheckpointProperties, CheckpointRetentionPolicy, CheckpointType, CheckpointsCleaner,
    CompletedCheckpoint, CompletedCheckpointStore, StandaloneCompletedCheckpointStore,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::JobId;
use koral_runtime::executor_notifier::Executor;
use koral_runtime::jobgraph::JobStatus;
use koral_runtime::state::{
    CompletedCheckpointStorageLocation, PhysicalStateHandleId, StateInputStream, StateObject,
    StreamStateHandle,
};
use koral_runtime::test_utils::{NoopStateInputStream, TestExecutor};
use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Debug)]
struct TrackingHandle {
    discarded: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
}

impl StateObject for TrackingHandle {
    fn discard_state(&self) -> CompletableFuture<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.discarded.store(true, Ordering::SeqCst);
        CompletableFuture::completed(())
    }
}

impl StreamStateHandle for TrackingHandle {
    fn open_input_stream(&self) -> std::io::Result<Box<dyn StateInputStream>> {
        Ok(Box::new(NoopStateInputStream))
    }

    fn as_bytes_if_in_memory(&self) -> Option<&[u8]> {
        None
    }

    fn stream_state_handle_id(&self) -> PhysicalStateHandleId {
        PhysicalStateHandleId::new("TrackingHandle")
    }

    fn state_size(&self) -> i64 {
        1
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct TrackingLocation {
    pointer: String,
    metadata: Arc<TrackingHandle>,
    disposed: Arc<AtomicBool>,
    fail_dispose: Arc<AtomicBool>,
}

impl CompletedCheckpointStorageLocation for TrackingLocation {
    fn external_pointer(&self) -> &str {
        &self.pointer
    }

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        Arc::clone(&self.metadata) as Arc<dyn StreamStateHandle>
    }

    fn dispose_storage_location(&self) -> std::io::Result<()> {
        if self.fail_dispose.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("location dispose failed"));
        }
        self.disposed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

struct Fixture {
    checkpoint: Arc<CompletedCheckpoint>,
    discarded: Arc<AtomicBool>,
    fail_dispose: Arc<AtomicBool>,
}

fn checkpoint(id: i64, properties: CheckpointProperties) -> Fixture {
    let discarded = Arc::new(AtomicBool::new(false));
    let metadata = Arc::new(TrackingHandle {
        discarded: Arc::new(AtomicBool::new(false)),
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let fail_dispose = Arc::new(AtomicBool::new(false));
    let location = Arc::new(TrackingLocation {
        pointer: format!("memory://job/chk-{id}"),
        metadata,
        disposed: Arc::new(AtomicBool::new(false)),
        fail_dispose: Arc::clone(&fail_dispose),
    });
    let state = Arc::new(TrackingHandle {
        discarded: Arc::clone(&discarded),
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let checkpoint = Arc::new(CompletedCheckpoint::new(
        JobId::new(1),
        id,
        0,
        0,
        properties,
        None,
        location,
        vec![state],
    ));
    Fixture {
        checkpoint,
        discarded,
        fail_dispose,
    }
}

fn never_retain() -> CheckpointProperties {
    CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::NeverRetainAfterTermination)
}

fn ids(store: &dyn CompletedCheckpointStore) -> Vec<i64> {
    store
        .get_all_checkpoints()
        .iter()
        .map(|checkpoint| checkpoint.checkpoint_id())
        .collect()
}

#[test]
#[should_panic(expected = "Must retain at least one checkpoint.")]
fn store_rejects_zero_retained_checkpoints() {
    let _ = StandaloneCompletedCheckpointStore::new(0);
}

#[test]
fn empty_store_has_no_latest_checkpoint() {
    let store = StandaloneCompletedCheckpointStore::new(2);
    assert!(store.get_latest_checkpoint().is_none());
    assert_eq!(store.get_latest_checkpoint_id(), 0);
    assert_eq!(store.get_number_of_retained_checkpoints(), 0);
    assert_eq!(store.get_max_number_of_retained_checkpoints(), 2);
    assert!(!store.requires_externalized_checkpoints());
}

#[test]
fn adding_checkpoints_returns_the_latest() {
    let store = StandaloneCompletedCheckpointStore::new(4);
    let cleaner = CheckpointsCleaner::new();
    let first = checkpoint(1, never_retain()).checkpoint;
    let second = checkpoint(2, never_retain()).checkpoint;
    assert!(
        store
            .add_checkpoint_and_subsume_oldest_one(first, &cleaner, Arc::new(|| {}))
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .add_checkpoint_and_subsume_oldest_one(second, &cleaner, Arc::new(|| {}))
            .unwrap()
            .is_none()
    );
    assert_eq!(store.get_number_of_retained_checkpoints(), 2);
    assert_eq!(store.get_latest_checkpoint_id(), 2);
    assert_eq!(ids(&store), vec![1, 2]);
}

#[test]
fn exceeding_the_bound_subsumes_and_discards_the_oldest() {
    let store = StandaloneCompletedCheckpointStore::new(2);
    let cleaner = CheckpointsCleaner::new();
    let first = checkpoint(1, never_retain());
    let second = checkpoint(2, never_retain());
    let third = checkpoint(3, never_retain());
    for fixture in [&first, &second, &third] {
        store
            .add_checkpoint_and_subsume_oldest_one(
                Arc::clone(&fixture.checkpoint),
                &cleaner,
                Arc::new(|| {}),
            )
            .unwrap();
    }
    assert!(first.discarded.load(Ordering::SeqCst));
    assert!(!second.discarded.load(Ordering::SeqCst));
    assert!(!third.discarded.load(Ordering::SeqCst));
    assert_eq!(ids(&store), vec![2, 3]);
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

#[test]
fn shutdown_discards_checkpoints_on_finished_and_suspended() {
    for status in [JobStatus::Finished, JobStatus::Suspended] {
        let store = StandaloneCompletedCheckpointStore::new(2);
        let cleaner = CheckpointsCleaner::new();
        let fixture = checkpoint(1, never_retain());
        store
            .add_checkpoint_and_subsume_oldest_one(
                Arc::clone(&fixture.checkpoint),
                &cleaner,
                Arc::new(|| {}),
            )
            .unwrap();
        store.shutdown(status, &cleaner).unwrap();
        assert!(fixture.discarded.load(Ordering::SeqCst), "{status:?}");
        assert_eq!(store.get_number_of_retained_checkpoints(), 0);
    }
}

#[test]
fn shutdown_retains_checkpoints_when_the_policy_says_so() {
    let store = StandaloneCompletedCheckpointStore::new(2);
    let cleaner = CheckpointsCleaner::new();
    let fixture = checkpoint(
        1,
        CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::RetainOnFailure),
    );
    store
        .add_checkpoint_and_subsume_oldest_one(
            Arc::clone(&fixture.checkpoint),
            &cleaner,
            Arc::new(|| {}),
        )
        .unwrap();
    store.shutdown(JobStatus::Failed, &cleaner).unwrap();
    assert!(!fixture.discarded.load(Ordering::SeqCst));
    assert_eq!(store.get_number_of_retained_checkpoints(), 0);
}

#[test]
fn cleaner_discards_and_runs_the_post_action() {
    let cleaner = CheckpointsCleaner::new();
    let fixture = checkpoint(1, never_retain());
    let executor = Arc::new(TestExecutor::new());
    let post = Arc::new(AtomicBool::new(false));
    let post_for_action = Arc::clone(&post);
    cleaner.clean_checkpoint(
        &fixture.checkpoint,
        true,
        Arc::new(move || {
            post_for_action.store(true, Ordering::SeqCst);
        }),
        executor.clone(),
    );
    executor.run_all();
    assert!(fixture.discarded.load(Ordering::SeqCst));
    assert!(post.load(Ordering::SeqCst));
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

#[test]
fn cleaner_retained_checkpoint_only_runs_the_post_action() {
    let cleaner = CheckpointsCleaner::new();
    let fixture = checkpoint(1, never_retain());
    let executor = Arc::new(TestExecutor::new());
    let post = Arc::new(AtomicBool::new(false));
    let post_for_action = Arc::clone(&post);
    cleaner.clean_checkpoint(
        &fixture.checkpoint,
        false,
        Arc::new(move || {
            post_for_action.store(true, Ordering::SeqCst);
        }),
        executor.clone(),
    );
    executor.run_all();
    assert!(!fixture.discarded.load(Ordering::SeqCst));
    assert!(post.load(Ordering::SeqCst));
}

#[test]
fn clean_subsumed_respects_up_to_and_still_in_use() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let first = checkpoint(1, never_retain());
    let second = checkpoint(2, never_retain());
    cleaner.add_subsumed_checkpoint(Arc::clone(&first.checkpoint));
    cleaner.add_subsumed_checkpoint(Arc::clone(&second.checkpoint));

    let mut in_use = HashSet::new();
    in_use.insert(2);
    cleaner.clean_subsumed_checkpoints(3, &in_use, Arc::new(|| {}), executor.clone());
    executor.run_all();
    assert!(first.discarded.load(Ordering::SeqCst));
    assert!(!second.discarded.load(Ordering::SeqCst));

    cleaner.clean_subsumed_checkpoints(3, &HashSet::new(), Arc::new(|| {}), executor.clone());
    executor.run_all();
    assert!(second.discarded.load(Ordering::SeqCst));
}

#[test]
fn failed_storing_discards_the_checkpoint() {
    struct RunAll(Arc<TestExecutor>);
    impl Executor for RunAll {
        fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
            self.0.execute(task);
            self.0.run_all();
        }
    }
    let cleaner = CheckpointsCleaner::new();
    let fixture = checkpoint(1, never_retain());
    cleaner.clean_checkpoint_on_failed_storing(
        &fixture.checkpoint,
        Arc::new(RunAll(Arc::new(TestExecutor::new()))),
    );
    assert!(fixture.discarded.load(Ordering::SeqCst));
}

#[test]
fn close_waits_for_pending_cleanups() {
    let cleaner = CheckpointsCleaner::new();
    let fixture = checkpoint(1, never_retain());
    let executor = Arc::new(TestExecutor::new());
    cleaner.clean_checkpoint(&fixture.checkpoint, true, Arc::new(|| {}), executor.clone());
    let close = cleaner.close_async();
    assert!(!close.is_done());
    executor.run_all();
    close.get_timeout(Duration::from_secs(1)).unwrap();
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

#[test]
#[should_panic(expected = "CheckpointsCleaner has already been closed")]
fn a_closed_cleaner_rejects_new_cleanups() {
    let cleaner = CheckpointsCleaner::new();
    cleaner.close_async().complete(());
    let fixture = checkpoint(1, never_retain());
    cleaner.clean_checkpoint(
        &fixture.checkpoint,
        true,
        Arc::new(|| {}),
        Arc::new(koral_runtime::test_utils::TestExecutor::new()),
    );
}

#[test]
fn shutdown_stops_at_the_first_discard_error_and_still_clears_the_store() {
    let store = StandaloneCompletedCheckpointStore::new(2);
    let cleaner = CheckpointsCleaner::new();
    let first = checkpoint(1, never_retain());
    let second = checkpoint(2, never_retain());
    first.fail_dispose.store(true, Ordering::SeqCst);
    for fixture in [&first, &second] {
        store
            .add_checkpoint_and_subsume_oldest_one(
                Arc::clone(&fixture.checkpoint),
                &cleaner,
                Arc::new(|| {}),
            )
            .unwrap();
    }
    let error = store
        .shutdown(JobStatus::Finished, &cleaner)
        .expect_err("the discard error is returned");
    assert!(error.to_string().contains("location dispose failed"));
    assert_eq!(store.get_number_of_retained_checkpoints(), 0);
    assert!(first.discarded.load(Ordering::SeqCst));
    // As in Flink, the loop is abandoned at the first failure: the later checkpoint is
    // not discarded and the subsumed-state cleanup is skipped.
    assert!(!second.discarded.load(Ordering::SeqCst));
}

#[test]
fn subsumption_after_cleaner_close_does_not_panic_or_lose_the_store() {
    let store = StandaloneCompletedCheckpointStore::new(1);
    let cleaner = CheckpointsCleaner::new();
    cleaner
        .close_async()
        .get_timeout(Duration::from_secs(1))
        .unwrap();
    let first = checkpoint(1, never_retain());
    let second = checkpoint(2, never_retain());
    store
        .add_checkpoint_and_subsume_oldest_one(
            Arc::clone(&first.checkpoint),
            &cleaner,
            Arc::new(|| {}),
        )
        .unwrap();
    store
        .add_checkpoint_and_subsume_oldest_one(
            Arc::clone(&second.checkpoint),
            &cleaner,
            Arc::new(|| {}),
        )
        .unwrap();
    assert_eq!(store.get_number_of_retained_checkpoints(), 1);
    assert_eq!(ids(&store), vec![2]);
    assert!(!first.discarded.load(Ordering::SeqCst));
}

#[test]
fn cleaner_serial_mode_discards() {
    let cleaner = CheckpointsCleaner::with_parallel_mode(false);
    let fixture = checkpoint(1, never_retain());
    let executor = Arc::new(TestExecutor::new());
    cleaner.clean_checkpoint(&fixture.checkpoint, true, Arc::new(|| {}), executor.clone());
    executor.run_all();
    assert!(fixture.discarded.load(Ordering::SeqCst));
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

#[test]
fn close_with_nothing_pending_completes_immediately() {
    let cleaner = CheckpointsCleaner::new();
    let first = cleaner.close_async();
    assert!(first.is_done());
    let second = cleaner.close_async();
    assert!(second.is_done());
    first.get_timeout(Duration::from_secs(1)).unwrap();
    second.get_timeout(Duration::from_secs(1)).unwrap();
}

#[test]
fn cleaner_discard_failure_decrements_and_posts() {
    let cleaner = CheckpointsCleaner::new();
    let fixture = checkpoint(1, never_retain());
    fixture.fail_dispose.store(true, Ordering::SeqCst);
    let executor = Arc::new(TestExecutor::new());
    let post = Arc::new(AtomicBool::new(false));
    let post_for_action = Arc::clone(&post);
    cleaner.clean_checkpoint(
        &fixture.checkpoint,
        true,
        Arc::new(move || {
            post_for_action.store(true, Ordering::SeqCst);
        }),
        executor.clone(),
    );
    executor.run_all();
    assert!(post.load(Ordering::SeqCst));
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

#[test]
fn add_returns_the_subsumed_checkpoint_and_runs_post_cleanup() {
    let store = StandaloneCompletedCheckpointStore::new(2);
    let cleaner = CheckpointsCleaner::new();
    let post = Arc::new(AtomicBool::new(false));
    let post_for_action = Arc::clone(&post);
    let first = checkpoint(1, never_retain());
    let second = checkpoint(2, never_retain());
    let third = checkpoint(3, never_retain());
    store
        .add_checkpoint_and_subsume_oldest_one(
            Arc::clone(&first.checkpoint),
            &cleaner,
            Arc::new(|| {}),
        )
        .unwrap();
    store
        .add_checkpoint_and_subsume_oldest_one(
            Arc::clone(&second.checkpoint),
            &cleaner,
            Arc::new(|| {}),
        )
        .unwrap();
    let subsumed = store
        .add_checkpoint_and_subsume_oldest_one(
            Arc::clone(&third.checkpoint),
            &cleaner,
            Arc::new(move || {
                post_for_action.store(true, Ordering::SeqCst);
            }),
        )
        .unwrap();
    assert_eq!(
        subsumed.map(|checkpoint| checkpoint.checkpoint_id()),
        Some(1)
    );
    assert!(post.load(Ordering::SeqCst));
}

#[test]
fn clean_subsumed_retains_a_policy_retained_checkpoint() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let retained = checkpoint(
        1,
        CheckpointProperties::new(
            false,
            koral_runtime::checkpoint::CheckpointType::CHECKPOINT,
            false,
            true,
            true,
            true,
            true,
            false,
        ),
    );
    cleaner.add_subsumed_checkpoint(Arc::clone(&retained.checkpoint));
    let post = Arc::new(AtomicBool::new(false));
    let post_for_action = Arc::clone(&post);
    cleaner.clean_subsumed_checkpoints(
        2,
        &HashSet::new(),
        Arc::new(move || {
            post_for_action.store(true, Ordering::SeqCst);
        }),
        executor.clone(),
    );
    executor.run_all();
    assert!(!retained.discarded.load(Ordering::SeqCst));
    assert!(post.load(Ordering::SeqCst));
}

#[derive(Debug)]
struct PanicHandle;

impl StateObject for PanicHandle {
    fn discard_state(&self) -> CompletableFuture<()> {
        panic!("discard panic")
    }
}

impl StreamStateHandle for PanicHandle {
    fn open_input_stream(&self) -> std::io::Result<Box<dyn StateInputStream>> {
        Ok(Box::new(NoopStateInputStream))
    }

    fn as_bytes_if_in_memory(&self) -> Option<&[u8]> {
        None
    }

    fn stream_state_handle_id(&self) -> PhysicalStateHandleId {
        PhysicalStateHandleId::new("PanicHandle")
    }

    fn state_size(&self) -> i64 {
        0
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[test]
fn a_panicking_discard_completes_and_does_not_hang_close() {
    let metadata = Arc::new(TrackingHandle {
        discarded: Arc::new(AtomicBool::new(false)),
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let location = Arc::new(TrackingLocation {
        pointer: "memory://panic".to_owned(),
        metadata,
        disposed: Arc::new(AtomicBool::new(false)),
        fail_dispose: Arc::new(AtomicBool::new(false)),
    });
    let checkpoint = Arc::new(CompletedCheckpoint::new(
        JobId::new(1),
        1,
        0,
        0,
        never_retain(),
        None,
        location,
        vec![Arc::new(PanicHandle) as Arc<dyn StreamStateHandle>],
    ));
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let post = Arc::new(AtomicBool::new(false));
    let post_for_action = Arc::clone(&post);
    cleaner.clean_checkpoint(
        &checkpoint,
        true,
        Arc::new(move || {
            post_for_action.store(true, Ordering::SeqCst);
        }),
        executor.clone(),
    );
    executor.run_all();
    assert!(post.load(Ordering::SeqCst));
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
    cleaner
        .close_async()
        .get_timeout(Duration::from_secs(1))
        .unwrap();
}

#[test]
fn a_panicking_serial_discard_completes_and_does_not_hang_close() {
    let metadata = Arc::new(TrackingHandle {
        discarded: Arc::new(AtomicBool::new(false)),
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let location = Arc::new(TrackingLocation {
        pointer: "memory://panic-serial".to_owned(),
        metadata,
        disposed: Arc::new(AtomicBool::new(false)),
        fail_dispose: Arc::new(AtomicBool::new(false)),
    });
    let checkpoint = Arc::new(CompletedCheckpoint::new(
        JobId::new(1),
        1,
        0,
        0,
        never_retain(),
        None,
        location,
        vec![Arc::new(PanicHandle) as Arc<dyn StreamStateHandle>],
    ));
    let cleaner = CheckpointsCleaner::with_parallel_mode(false);
    let executor = Arc::new(TestExecutor::new());
    let post = Arc::new(AtomicBool::new(false));
    let post_for_action = Arc::clone(&post);
    cleaner.clean_checkpoint(
        &checkpoint,
        true,
        Arc::new(move || {
            post_for_action.store(true, Ordering::SeqCst);
        }),
        executor.clone(),
    );
    executor.run_all();
    assert!(post.load(Ordering::SeqCst));
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

struct PanicExecutor;

impl Executor for PanicExecutor {
    fn execute(&self, _task: Box<dyn FnOnce() + Send + 'static>) {
        panic!("executor panic")
    }
}

/// Panics on the first submission, then delegates to the inner executor. The
/// retained checkpoint's post action is submitted first, so the panic lands in
/// `clean_subsumed_checkpoints` rather than inside a queued discard task.
struct PanicOnceExecutor {
    inner: TestExecutor,
    panicked: AtomicBool,
}

impl Executor for PanicOnceExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        if !self.panicked.swap(true, Ordering::SeqCst) {
            panic!("executor panic");
        }
        self.inner.execute(task);
    }
}

#[test]
fn an_executor_panic_after_the_increment_decrements_and_posts() {
    let cleaner = CheckpointsCleaner::new();
    let fixture = checkpoint(1, never_retain());
    let post = Arc::new(AtomicBool::new(false));
    let post_for_action = Arc::clone(&post);
    cleaner.clean_checkpoint(
        &fixture.checkpoint,
        true,
        Arc::new(move || {
            post_for_action.store(true, Ordering::SeqCst);
        }),
        Arc::new(PanicExecutor),
    );
    assert!(post.load(Ordering::SeqCst));
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
    cleaner
        .close_async()
        .get_timeout(Duration::from_secs(1))
        .unwrap();
}

#[test]
fn a_panicking_subsumed_checkpoint_does_not_drop_the_others() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(PanicOnceExecutor {
        inner: TestExecutor::new(),
        panicked: AtomicBool::new(false),
    });
    let metadata = Arc::new(TrackingHandle {
        discarded: Arc::new(AtomicBool::new(false)),
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let location = Arc::new(TrackingLocation {
        pointer: "memory://panic-subsumed".to_owned(),
        metadata,
        disposed: Arc::new(AtomicBool::new(false)),
        fail_dispose: Arc::new(AtomicBool::new(false)),
    });
    // Retained on subsumption, so the cleaner submits the post action directly
    // and the synchronous executor panic reaches the loop-level catch.
    let retained_properties = CheckpointProperties::new(
        false,
        CheckpointType::CHECKPOINT,
        false,
        true,
        true,
        true,
        true,
        false,
    );
    let panicking = Arc::new(CompletedCheckpoint::new(
        JobId::new(1),
        1,
        0,
        0,
        retained_properties,
        None,
        location,
        Vec::new(),
    ));
    let healthy = checkpoint(2, never_retain());
    cleaner.add_subsumed_checkpoint(panicking);
    cleaner.add_subsumed_checkpoint(Arc::clone(&healthy.checkpoint));
    let post = Arc::new(AtomicUsize::new(0));
    let post_for_action = Arc::clone(&post);
    cleaner.clean_subsumed_checkpoints(
        3,
        &HashSet::new(),
        Arc::new(move || {
            post_for_action.fetch_add(1, Ordering::SeqCst);
        }),
        executor.clone(),
    );
    executor.inner.run_all();
    assert!(healthy.discarded.load(Ordering::SeqCst));
    // Only the healthy checkpoint was cleaned.
    assert_eq!(post.load(Ordering::SeqCst), 1);
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);

    // The panicking checkpoint was retained for a later drain, not dropped.
    let retry_executor = Arc::new(TestExecutor::new());
    let post_for_retry = Arc::clone(&post);
    cleaner.clean_subsumed_checkpoints(
        3,
        &HashSet::new(),
        Arc::new(move || {
            post_for_retry.fetch_add(1, Ordering::SeqCst);
        }),
        retry_executor.clone(),
    );
    retry_executor.run_all();
    assert_eq!(post.load(Ordering::SeqCst), 2);
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}
