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
// Modified for Koral from flink-streaming-java
// streaming/runtime/tasks/SubtaskCheckpointCoordinatorTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Mapping from the pinned test class:
// - testInitCheckpoint: skipped; channel state is deferred.
// - testNotifyCheckpointComplete -> notify_checkpoint_complete_notifies_the_chain_and_state_manager.
// - testSavepointNotResultingInPriorityEvents: skipped; savepoints and priority events are deferred.
// - testForceAlignedCheckpointResultingInPriorityEvents: skipped; unaligned/alignment is deferred.
// - testSkipChannelStateForSavepoints: skipped; savepoints and channel state are deferred.
// - testNotifyCheckpointSubsumed: skipped; the keyed-state backend's subsume
//   notification is deferred with keyed state.
// - testNotifyCheckpointAbortedManyTimes -> aborted_checkpoints_are_bounded.
// - testNotifyCheckpointAbortedBeforeAsyncPhase -> aborted_before_async_broadcasts_cancel_marker.
// - testSyncPhaseCompletedOnTime: skipped; the sync-phase watchdog is deferred.
// - testSyncPhaseWatchDogFailsStuckTask: skipped; the sync-phase watchdog is deferred.
// - testBroadcastCancelCheckpointMarkerOnAbortingFromCoordinator ->
//   abort_checkpoint_on_barrier_declines_and_broadcasts_marker.
// - testNotifyCheckpointAbortedDuringAsyncPhase -> aborted_during_async_discards_the_runnable.
// - testNotifyCheckpointAbortedAfterAsyncPhase -> aborted_after_async_notifies_the_state_manager.
// - testTimeoutableAlignedBarrierNotPriorityAndChannelStateResult: skipped; channel
//   state, timeouts and priority events are deferred.
// - testChannelStateWriteResultLeakAndNotFailAfterCheckpointAborted: skipped;
//   channel state is deferred.
// - testAbortOldAndStartNewCheckpoint -> out_of_order_checkpoint_is_ignored;
//   the channel-state assertions are skipped.
//
// AsyncCheckpointRunnableTest (7 pinned cases):
// - testReportIncompleteStats: skipped; checkpoint statistics and incomplete
//   snapshot reporting are deferred.
// - testDeclineWithAsyncCheckpointExceptionWhenRunning ->
//   materialization_failure_uses_async_reason_for_other_errors.
// - testDeclineWithAsyncCheckpointExceptionWhenNotRunning ->
//   materialization_failure_when_not_running_does_not_decline.
// - testDeclineAsyncCheckpoint ->
//   materialization_failure_preserves_an_original_checkpoint_reason.
// - testReportFailureDeclinesWithoutDiscardingState ->
//   report_failure_wraps_with_async_reason_and_does_not_cancel.
// - testReportFailureDoesNotDeclineWhenTaskNotRunning ->
//   report_failure_when_not_running_does_not_decline.
// - testReportFinishedOnRestoreTaskSnapshots ->
//   a_deployed_as_finished_runnable_reports_finished_on_restore. Flink also
//   asserts getLastTaskManagerTaskStateSnapshot; dropped, since Koral's
//   TaskStateManager seam has no local/task-manager-side state, only the one
//   reported (job-manager-side) snapshot.

use koral_runtime::checkpoint::{
    CheckpointException, CheckpointFailureReason, CheckpointMetaData, OperatorSubtaskState,
    TaskStateSnapshot,
};
use koral_runtime::checkpointing::{
    AsyncCheckpointRunnable, AsyncCheckpointState, OperatorChain, OperatorSnapshotFutures,
    SubtaskCheckpointCoordinator, SubtaskCheckpointCoordinatorImpl, TaskRunning,
};
use koral_runtime::concurrent::{CompletableFuture, FutureError};
use koral_runtime::executor_notifier::Executor;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::state::{
    ByteStreamStateHandle, OperatorStatePartitions, OperatorStreamStateHandle, TaskStateManager,
};
use koral_runtime::stream_task::CheckpointBarrier;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

struct InlineExecutor;

impl Executor for InlineExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        task();
    }
}

#[derive(Default)]
struct QueuedExecutor {
    tasks: Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>,
}

impl Executor for QueuedExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push_back(task);
    }
}

impl QueuedExecutor {
    fn run_all(&self) -> usize {
        let mut count = 0;
        loop {
            let task = self.tasks.lock().unwrap().pop_front();
            let Some(task) = task else {
                return count;
            };
            task();
            count += 1;
        }
    }
}

#[derive(Default)]
struct TestTaskStateManager {
    reported: Mutex<Vec<(CheckpointMetaData, Option<TaskStateSnapshot>)>>,
    declined: Mutex<Vec<(i64, CheckpointFailureReason, String)>>,
    completed: Mutex<Vec<i64>>,
    aborted: Mutex<Vec<i64>>,
    report_error: Mutex<Option<CheckpointException>>,
    order: Option<Arc<Mutex<Vec<&'static str>>>>,
}

impl TaskStateManager for TestTaskStateManager {
    fn report_task_state_snapshots(
        &self,
        metadata: CheckpointMetaData,
        snapshot: Option<TaskStateSnapshot>,
    ) -> Result<(), CheckpointException> {
        self.reported.lock().unwrap().push((metadata, snapshot));
        match self.report_error.lock().unwrap().clone() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn decline_checkpoint(&self, checkpoint_id: i64, exception: CheckpointException) {
        if let Some(order) = &self.order {
            order.lock().unwrap().push("decline");
        }
        self.declined.lock().unwrap().push((
            checkpoint_id,
            exception.checkpoint_failure_reason(),
            exception.to_string(),
        ));
    }

    fn notify_checkpoint_complete(&self, checkpoint_id: i64) {
        self.completed.lock().unwrap().push(checkpoint_id);
    }

    fn notify_checkpoint_aborted(&self, checkpoint_id: i64) {
        self.aborted.lock().unwrap().push(checkpoint_id);
    }
}

#[derive(Default)]
struct TestOperatorChain {
    events: Vec<&'static str>,
    prepared: Vec<i64>,
    barriers: Vec<(i64, i64)>,
    snapshots: Vec<CheckpointMetaData>,
    snapshot_states: BTreeMap<OperatorId, OperatorSnapshotFutures>,
    snapshot_error: Option<CheckpointException>,
    aborted_barriers: Vec<(i64, CheckpointFailureReason)>,
    cancel_markers: Vec<i64>,
    completed: Vec<i64>,
    aborted: Vec<i64>,
    notify_complete_error: Option<CheckpointException>,
    notify_aborted_error: Option<CheckpointException>,
    order: Option<Arc<Mutex<Vec<&'static str>>>>,
    deployed_as_finished: bool,
}

impl OperatorChain for TestOperatorChain {
    fn prepare_snapshot_pre_barrier(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), CheckpointException> {
        self.events.push("prepare");
        self.prepared.push(checkpoint_id);
        Ok(())
    }

    fn broadcast_checkpoint_barrier(
        &mut self,
        barrier: CheckpointBarrier,
    ) -> Result<(), CheckpointException> {
        self.events.push("barrier");
        self.barriers.push((barrier.id(), barrier.timestamp()));
        Ok(())
    }

    fn snapshot_state(
        &mut self,
        metadata: CheckpointMetaData,
        snapshots: &mut BTreeMap<OperatorId, OperatorSnapshotFutures>,
    ) -> Result<(), CheckpointException> {
        self.events.push("snapshot");
        self.snapshots.push(metadata);
        snapshots.extend(self.snapshot_states.clone());
        match self.snapshot_error.clone() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn abort_checkpoint(
        &mut self,
        checkpoint_id: i64,
        cause: &CheckpointException,
    ) -> Result<(), CheckpointException> {
        self.events.push("abort");
        if let Some(order) = &self.order {
            order.lock().unwrap().push("abort");
        }
        self.aborted_barriers
            .push((checkpoint_id, cause.checkpoint_failure_reason()));
        Ok(())
    }

    fn broadcast_cancel_checkpoint_marker(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), CheckpointException> {
        self.events.push("cancel-marker");
        self.cancel_markers.push(checkpoint_id);
        Ok(())
    }

    fn notify_checkpoint_complete(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), CheckpointException> {
        self.events.push("complete");
        self.completed.push(checkpoint_id);
        match self.notify_complete_error.clone() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: i64) -> Result<(), CheckpointException> {
        self.events.push("aborted");
        self.aborted.push(checkpoint_id);
        match self.notify_aborted_error.clone() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn is_task_deployed_as_finished(&self) -> bool {
        self.deployed_as_finished
    }
}

/// A managed-operator-state handle carrying the given bytes, for tests that
/// only care about a subtask state's presence or identity, not its content.
/// Empty bytes build Flink's empty `StateObjectCollection` instead of a
/// handle over zero bytes, matching this file's existing convention that an
/// empty state means this operator contributed no managed operator state.
fn operator_subtask_state(bytes: Vec<u8>) -> OperatorSubtaskState {
    if bytes.is_empty() {
        return OperatorSubtaskState::new(None);
    }
    OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(ByteStreamStateHandle::new("test", bytes)),
    ))))
}

fn operator_snapshot(state: Vec<u8>) -> OperatorSnapshotFutures {
    OperatorSnapshotFutures::completed(operator_subtask_state(state))
}

/// Whether a reported snapshot matches `TaskStateSnapshot::finished_on_restore()`,
/// which has no derived `PartialEq` (see `operator_state.rs`). Checking both
/// flags it sets, and that it carries no per-operator subtask state (as
/// `finished_on_restore` never does), is equivalent to the old equality
/// check for these tests.
fn is_finished_on_restore(snapshot: &Option<TaskStateSnapshot>) -> bool {
    matches!(
        snapshot,
        Some(snapshot) if snapshot.is_task_deployed_as_finished()
            && snapshot.is_task_finished()
            && snapshot.subtask_state_mappings().next().is_none()
    )
}

/// The bytes behind a subtask state built by `operator_subtask_state`.
fn subtask_state_bytes(state: &OperatorSubtaskState) -> &[u8] {
    state
        .managed_operator_state()
        .expect("a managed operator state handle is present")
        .delegate_state_handle()
        .as_bytes_if_in_memory()
        .expect("the test handle is in-memory")
}

fn coordinator(
    task_state_manager: Arc<TestTaskStateManager>,
    executor: Arc<dyn Executor>,
    max_record_aborted_checkpoints: usize,
) -> SubtaskCheckpointCoordinatorImpl {
    SubtaskCheckpointCoordinatorImpl::new(
        "test",
        task_state_manager,
        executor,
        max_record_aborted_checkpoints,
    )
}

fn running() -> Arc<TaskRunning> {
    Arc::new(|| true)
}

#[test]
fn notify_checkpoint_complete_notifies_the_chain_and_state_manager() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_complete(42, &mut chain, &*is_running)
        .unwrap();
    assert_eq!(chain.completed, vec![42]);
    assert_eq!(*task_state_manager.completed.lock().unwrap(), vec![42]);

    let not_running: Arc<TaskRunning> = Arc::new(|| false);
    coordinator
        .notify_checkpoint_complete(43, &mut chain, &*not_running)
        .unwrap();
    assert_eq!(chain.completed, vec![42]);
    assert_eq!(
        *task_state_manager.completed.lock().unwrap(),
        vec![42, 43],
        "the state manager is notified even when the task is not running"
    );
}

#[test]
fn aborted_before_async_broadcasts_cancel_marker_and_skips_snapshot() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(42, &mut chain, &*is_running)
        .unwrap();
    assert_eq!(coordinator.aborted_checkpoint_size(), 1);
    assert_eq!(chain.aborted, vec![42]);

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &mut chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();
    assert!(chain.prepared.is_empty());
    assert!(chain.snapshots.is_empty());
    assert_eq!(chain.cancel_markers, vec![42]);
    assert_eq!(coordinator.aborted_checkpoint_size(), 0);
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);
    assert!(task_state_manager.reported.lock().unwrap().is_empty());
}

#[test]
fn aborted_checkpoints_are_bounded() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(Arc::clone(&task_state_manager), Arc::new(InlineExecutor), 4);
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    for checkpoint_id in 1..=10 {
        coordinator
            .notify_checkpoint_aborted(checkpoint_id, &mut chain, &*is_running)
            .unwrap();
        assert_eq!(
            coordinator.aborted_checkpoint_size(),
            usize::min(4, checkpoint_id as usize)
        );
    }
}

#[test]
fn checkpoint_state_reports_the_snapshot() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let operator_id = OperatorId::new(1);
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(operator_id, operator_snapshot(vec![1, 2, 3]));
    let metadata = CheckpointMetaData::new(42, 7);

    coordinator
        .checkpoint_state(metadata, &mut chain, false, running())
        .unwrap();

    assert_eq!(chain.prepared, vec![42]);
    assert_eq!(chain.snapshots, vec![metadata]);
    assert_eq!(chain.events, vec!["prepare", "barrier", "snapshot"]);
    assert_eq!(chain.barriers, vec![(42, 7)]);
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);
    let reported = task_state_manager.reported.lock().unwrap();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].0, metadata);
    let state = reported[0]
        .1
        .as_ref()
        .expect("a stateful snapshot is reported");
    assert_eq!(
        subtask_state_bytes(
            state
                .subtask_state_by_operator_id(operator_id)
                .expect("the operator state is reported")
        ),
        &[1, 2, 3]
    );
    assert!(!state.is_task_finished());
    assert!(!state.is_task_deployed_as_finished());
}

/// `is_task_finished` is the task-side flag `checkpoint_state` threads into
/// the reported snapshot (Flink's `isTaskFinished` constructor argument of
/// `AsyncCheckpointRunnable`, supplied by `StreamTask` and deferred; only the
/// plumbing is ported here).
#[test]
fn checkpoint_state_threads_the_task_finished_flag_into_the_snapshot() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let operator_id = OperatorId::new(1);
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(operator_id, operator_snapshot(vec![9]));
    let metadata = CheckpointMetaData::new(42, 7);

    coordinator
        .checkpoint_state(metadata, &mut chain, true, running())
        .unwrap();

    let reported = task_state_manager.reported.lock().unwrap().clone();
    assert_eq!(reported.len(), 1);
    let state = reported[0]
        .1
        .as_ref()
        .expect("a stateful snapshot is reported");
    assert!(state.is_task_finished());
    assert!(!state.is_task_deployed_as_finished());
}

/// `OperatorChain::is_task_deployed_as_finished` (Flink's
/// `operatorChain.isTaskDeployedAsFinished()`) routes through
/// `checkpoint_state` to report `FINISHED_ON_RESTORE` directly, skipping the
/// operator-state loop entirely.
#[test]
fn checkpoint_state_reports_finished_on_restore_for_a_deployed_as_finished_chain() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain {
        deployed_as_finished: true,
        ..TestOperatorChain::default()
    };
    let metadata = CheckpointMetaData::new(42, 7);

    coordinator
        .checkpoint_state(metadata, &mut chain, false, running())
        .unwrap();

    assert_eq!(chain.events, vec!["prepare", "barrier", "snapshot"]);
    let reported = task_state_manager.reported.lock().unwrap().clone();
    assert_eq!(reported.len(), 1);
    assert!(is_finished_on_restore(&reported[0].1));
}

#[test]
fn a_stateless_snapshot_is_reported_as_none() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(OperatorId::new(1), operator_snapshot(Vec::new()));

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();

    let reported = task_state_manager.reported.lock().unwrap();
    assert_eq!(reported.len(), 1);
    assert!(reported[0].1.is_none());
}

#[test]
fn abort_checkpoint_on_barrier_declines_and_broadcasts_marker() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    let cause =
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier);

    coordinator
        .abort_checkpoint_on_barrier(42, cause, &mut chain)
        .unwrap();

    assert_eq!(
        chain.aborted_barriers,
        vec![(
            42,
            CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
        )]
    );
    assert_eq!(chain.cancel_markers, vec![42]);
    let declined = task_state_manager.declined.lock().unwrap();
    assert_eq!(declined.len(), 1);
    assert_eq!(declined[0].0, 42);
    assert_eq!(
        declined[0].1,
        CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
    );
    assert_eq!(chain.events, vec!["abort", "cancel-marker"]);
}

#[test]
fn aborted_during_async_discards_the_runnable() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let executor = Arc::new(QueuedExecutor::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::clone(&executor) as Arc<dyn Executor>,
        16,
    );
    let operator_id = OperatorId::new(1);
    let future = CompletableFuture::new();
    let snapshot = OperatorSnapshotFutures::from_future(future);
    let mut chain = TestOperatorChain::default();
    chain.snapshot_states.insert(operator_id, snapshot.clone());

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 1);
    assert!(!snapshot.is_cancelled());

    coordinator
        .notify_checkpoint_aborted(42, &mut chain, &*running())
        .unwrap();
    assert!(snapshot.is_cancelled());
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);
    assert_eq!(coordinator.aborted_checkpoint_size(), 0);
    assert!(task_state_manager.reported.lock().unwrap().is_empty());
}

#[test]
fn aborted_after_async_notifies_the_state_manager() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(OperatorId::new(1), operator_snapshot(vec![1]));

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);

    coordinator
        .notify_checkpoint_aborted(42, &mut chain, &*running())
        .unwrap();
    assert_eq!(coordinator.aborted_checkpoint_size(), 0);
    assert_eq!(*task_state_manager.aborted.lock().unwrap(), vec![42]);
    assert_eq!(chain.aborted, vec![42]);
}

#[test]
fn out_of_order_checkpoint_is_ignored() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(OperatorId::new(1), operator_snapshot(vec![1]));

    coordinator
        .checkpoint_state(CheckpointMetaData::new(43, 7), &mut chain, false, running())
        .unwrap();
    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 8), &mut chain, false, running())
        .unwrap();

    assert_eq!(chain.snapshots.len(), 1);
    assert_eq!(chain.snapshots[0].checkpoint_id(), 43);
    assert_eq!(chain.prepared, vec![43]);
    assert_eq!(task_state_manager.reported.lock().unwrap().len(), 1);
}

#[test]
fn snapshot_error_cancels_the_partial_snapshots() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let operator_id = OperatorId::new(1);
    let snapshot = operator_snapshot(vec![1]);
    let mut chain = TestOperatorChain::default();
    chain.snapshot_states.insert(operator_id, snapshot.clone());
    chain.snapshot_error = Some(CheckpointException::new(
        CheckpointFailureReason::IoException,
    ));

    let error = coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap_err();
    assert_eq!(
        error.checkpoint_failure_reason(),
        CheckpointFailureReason::IoException
    );
    assert!(snapshot.is_cancelled());
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);
    assert!(task_state_manager.reported.lock().unwrap().is_empty());
}

#[test]
fn materialization_failure_declines_with_the_failure_reason() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let executor = Arc::new(QueuedExecutor::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::clone(&executor) as Arc<dyn Executor>,
        16,
    );
    let operator_id = OperatorId::new(1);
    let future = CompletableFuture::new();
    let snapshot = OperatorSnapshotFutures::from_future(future.clone());
    let mut chain = TestOperatorChain::default();
    chain.snapshot_states.insert(operator_id, snapshot.clone());

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();
    future.complete_checkpoint_failure(CheckpointException::new(
        CheckpointFailureReason::CheckpointAsyncException,
    ));
    assert_eq!(executor.run_all(), 1);

    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);
    assert!(snapshot.is_cancelled());
    assert!(task_state_manager.reported.lock().unwrap().is_empty());
    let declined = task_state_manager.declined.lock().unwrap();
    assert_eq!(declined.len(), 1);
    assert_eq!(declined[0].0, 42);
    assert_eq!(
        declined[0].1,
        CheckpointFailureReason::CheckpointAsyncException
    );
    assert!(
        declined[0]
            .2
            .contains("Could not materialize checkpoint 42")
    );
}

#[test]
fn report_failure_wraps_with_async_reason_and_does_not_cancel() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    *task_state_manager.report_error.lock().unwrap() = Some(CheckpointException::new(
        CheckpointFailureReason::IoException,
    ));
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let snapshot = operator_snapshot(vec![1]);
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(OperatorId::new(1), snapshot.clone());

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();

    assert!(!snapshot.is_cancelled());
    let declined = task_state_manager.declined.lock().unwrap();
    assert_eq!(declined.len(), 1);
    assert_eq!(declined[0].0, 42);
    assert_eq!(
        declined[0].1,
        CheckpointFailureReason::CheckpointAsyncException
    );
    assert!(declined[0].2.contains("Could not report checkpoint 42"));
    assert!(declined[0].2.contains("IO-problem detected"));
}

#[test]
fn close_discards_pending_runnables() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let executor = Arc::new(QueuedExecutor::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::clone(&executor) as Arc<dyn Executor>,
        16,
    );
    let future = CompletableFuture::new();
    let snapshot = OperatorSnapshotFutures::from_future(future.clone());
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(OperatorId::new(1), snapshot.clone());

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 1);

    coordinator.close();
    assert!(snapshot.is_cancelled());
    match future.get_timeout(std::time::Duration::from_secs(1)) {
        Err(FutureError::CheckpointFailure(error)) => assert_eq!(
            error.checkpoint_failure_reason(),
            CheckpointFailureReason::CheckpointAsyncException
        ),
        other => panic!("cancel must fail the snapshot future, got {other:?}"),
    }
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);
}

#[test]
fn an_expired_aborted_id_still_suppresses_an_old_checkpoint() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(Arc::clone(&task_state_manager), Arc::new(InlineExecutor), 4);
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(100, &mut chain, &*is_running)
        .unwrap();
    // 1 + 4 < 100: the aborted-id record has moved past this checkpoint.
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(1, 7),
            &mut chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();

    assert!(chain.snapshots.is_empty());
    assert_eq!(chain.cancel_markers, vec![1]);
    assert!(task_state_manager.reported.lock().unwrap().is_empty());
}

#[test]
fn a_chain_completion_error_still_notifies_the_state_manager() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain {
        notify_complete_error: Some(CheckpointException::new(
            CheckpointFailureReason::IoException,
        )),
        ..TestOperatorChain::default()
    };

    let error = coordinator
        .notify_checkpoint_complete(42, &mut chain, &*running())
        .unwrap_err();
    assert_eq!(
        error.checkpoint_failure_reason(),
        CheckpointFailureReason::IoException
    );
    assert_eq!(
        *task_state_manager.completed.lock().unwrap(),
        vec![42],
        "the state manager notification is in the finally path"
    );
}

#[test]
fn a_chain_abort_error_still_notifies_the_state_manager() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain {
        notify_aborted_error: Some(CheckpointException::new(
            CheckpointFailureReason::IoException,
        )),
        ..TestOperatorChain::default()
    };

    let error = coordinator
        .notify_checkpoint_aborted(42, &mut chain, &*running())
        .unwrap_err();
    assert_eq!(
        error.checkpoint_failure_reason(),
        CheckpointFailureReason::IoException
    );
    assert_eq!(*task_state_manager.aborted.lock().unwrap(), vec![42]);
}

#[test]
fn aborted_ids_evict_the_eldest_insertion() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(Arc::clone(&task_state_manager), Arc::new(InlineExecutor), 2);
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    // Inserted out of order: Flink evicts the eldest insertion (5), not the
    // smallest id (1).
    for checkpoint_id in [5, 3, 1] {
        coordinator
            .notify_checkpoint_aborted(checkpoint_id, &mut chain, &*is_running)
            .unwrap();
    }
    assert_eq!(coordinator.aborted_checkpoint_size(), 2);

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(5, 7),
            &mut chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();
    assert_eq!(
        chain.snapshots.len(),
        1,
        "checkpoint 5 was evicted, so it is no longer suppressed"
    );
}

#[test]
fn materialization_failure_uses_async_reason_for_other_errors() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let executor = Arc::new(QueuedExecutor::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::clone(&executor) as Arc<dyn Executor>,
        16,
    );
    let future = CompletableFuture::new();
    let snapshot = OperatorSnapshotFutures::from_future(future.clone());
    let mut chain = TestOperatorChain::default();
    chain.snapshot_states.insert(OperatorId::new(1), snapshot);

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();
    future.complete_exceptionally("boom");
    executor.run_all();

    let declined = task_state_manager.declined.lock().unwrap();
    assert_eq!(declined.len(), 1);
    assert_eq!(
        declined[0].1,
        CheckpointFailureReason::CheckpointAsyncException
    );
    assert!(
        declined[0]
            .2
            .contains("Could not materialize checkpoint 42")
    );
    assert!(declined[0].2.contains("boom"));
}

#[test]
fn materialization_failure_preserves_an_original_checkpoint_reason() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let executor = Arc::new(QueuedExecutor::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::clone(&executor) as Arc<dyn Executor>,
        16,
    );
    let future = CompletableFuture::new();
    let snapshot = OperatorSnapshotFutures::from_future(future.clone());
    let mut chain = TestOperatorChain::default();
    chain.snapshot_states.insert(OperatorId::new(1), snapshot);

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();
    future.complete_checkpoint_failure(CheckpointException::new(
        CheckpointFailureReason::CheckpointDeclinedInputEndOfStream,
    ));
    executor.run_all();

    let declined = task_state_manager.declined.lock().unwrap();
    assert_eq!(declined.len(), 1);
    assert_eq!(
        declined[0].1,
        CheckpointFailureReason::CheckpointDeclinedInputEndOfStream,
        "the original checkpoint reason is preserved"
    );
    assert!(
        declined[0]
            .2
            .contains("Could not materialize checkpoint 42")
    );
}

#[test]
fn materialization_failure_when_not_running_does_not_decline() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let executor = Arc::new(QueuedExecutor::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::clone(&executor) as Arc<dyn Executor>,
        16,
    );
    let future = CompletableFuture::new();
    let snapshot = OperatorSnapshotFutures::from_future(future.clone());
    let mut chain = TestOperatorChain::default();
    chain.snapshot_states.insert(OperatorId::new(1), snapshot);

    let not_running: Arc<TaskRunning> = Arc::new(|| false);
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &mut chain,
            false,
            not_running,
        )
        .unwrap();
    future.complete_exceptionally("boom");
    executor.run_all();

    assert!(task_state_manager.declined.lock().unwrap().is_empty());
}

#[test]
fn report_failure_when_not_running_does_not_decline() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    *task_state_manager.report_error.lock().unwrap() = Some(CheckpointException::new(
        CheckpointFailureReason::IoException,
    ));
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let snapshot = operator_snapshot(vec![1]);
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(OperatorId::new(1), snapshot.clone());

    let not_running: Arc<TaskRunning> = Arc::new(|| false);
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &mut chain,
            false,
            not_running,
        )
        .unwrap();

    assert!(task_state_manager.declined.lock().unwrap().is_empty());
    assert!(!snapshot.is_cancelled());
}

#[test]
fn notify_aborted_when_not_running_does_not_cancel_or_record() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let executor = Arc::new(QueuedExecutor::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::clone(&executor) as Arc<dyn Executor>,
        16,
    );
    let future = CompletableFuture::new();
    let snapshot = OperatorSnapshotFutures::from_future(future);
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(OperatorId::new(1), snapshot.clone());

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 1);

    let not_running: Arc<TaskRunning> = Arc::new(|| false);
    coordinator
        .notify_checkpoint_aborted(42, &mut chain, &*not_running)
        .unwrap();

    assert!(!snapshot.is_cancelled());
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 1);
    assert_eq!(coordinator.aborted_checkpoint_size(), 0);
    assert_eq!(*task_state_manager.aborted.lock().unwrap(), vec![42]);
    assert!(chain.aborted.is_empty());

    coordinator.close();
}

#[test]
fn abort_prunes_only_the_leading_smaller_ids() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(5, &mut chain, &*is_running)
        .unwrap();
    coordinator
        .notify_checkpoint_aborted(3, &mut chain, &*is_running)
        .unwrap();
    assert_eq!(coordinator.aborted_checkpoint_size(), 2);

    coordinator
        .abort_checkpoint_on_barrier(
            4,
            CheckpointException::new(CheckpointFailureReason::IoException),
            &mut chain,
        )
        .unwrap();

    assert_eq!(
        coordinator.aborted_checkpoint_size(),
        2,
        "Flink stops pruning at the first id that is not smaller than 4"
    );
}

#[test]
fn checkpoint_after_close_returns_ok_and_discards_quietly() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    coordinator.close();

    let snapshot = operator_snapshot(vec![1]);
    let mut chain = TestOperatorChain::default();
    chain
        .snapshot_states
        .insert(OperatorId::new(1), snapshot.clone());

    coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &mut chain, false, running())
        .unwrap();

    assert!(snapshot.is_cancelled());
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);
    assert!(task_state_manager.reported.lock().unwrap().is_empty());
}

#[test]
fn duplicate_registration_is_rejected_and_the_argument_is_closed() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let new_runnable = || {
        Arc::new(AsyncCheckpointRunnable::new(
            "test",
            BTreeMap::new(),
            CheckpointMetaData::new(42, 1),
            Arc::clone(&task_state_manager) as Arc<dyn TaskStateManager>,
            Arc::new(|_| {}),
            running(),
            false,
            false,
        ))
    };

    coordinator
        .register_async_checkpoint_runnable_for_test(42, new_runnable())
        .unwrap();
    let duplicate = new_runnable();
    let error = coordinator
        .register_async_checkpoint_runnable_for_test(42, Arc::clone(&duplicate))
        .unwrap_err();
    assert!(error.to_string().contains("has been register"));
    assert_eq!(duplicate.state(), AsyncCheckpointState::Discarded);

    coordinator.close();
}

struct PanicTaskStateManager;

impl TaskStateManager for PanicTaskStateManager {
    fn report_task_state_snapshots(
        &self,
        _metadata: CheckpointMetaData,
        _snapshot: Option<TaskStateSnapshot>,
    ) -> Result<(), CheckpointException> {
        panic!("report panicked");
    }

    fn decline_checkpoint(&self, _checkpoint_id: i64, _exception: CheckpointException) {}

    fn notify_checkpoint_complete(&self, _checkpoint_id: i64) {}

    fn notify_checkpoint_aborted(&self, _checkpoint_id: i64) {}
}

#[test]
fn run_unregisters_and_completes_the_finished_future_on_panic() {
    let unregisters = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let unregister = Arc::clone(&unregisters);
    let runnable = AsyncCheckpointRunnable::new(
        "test",
        BTreeMap::new(),
        CheckpointMetaData::new(42, 1),
        Arc::new(PanicTaskStateManager) as Arc<dyn TaskStateManager>,
        Arc::new(move |_| {
            unregister.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }),
        running(),
        false,
        false,
    );
    let finished = runnable.finished_future().clone();

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runnable.run()));

    assert!(result.is_err());
    assert_eq!(unregisters.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(finished.is_done());
}

#[test]
fn abort_prunes_the_leading_aborted_ids() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(3, &mut chain, &*is_running)
        .unwrap();
    coordinator
        .notify_checkpoint_aborted(5, &mut chain, &*is_running)
        .unwrap();
    assert_eq!(coordinator.aborted_checkpoint_size(), 2);

    coordinator
        .abort_checkpoint_on_barrier(
            4,
            CheckpointException::new(CheckpointFailureReason::IoException),
            &mut chain,
        )
        .unwrap();

    assert_eq!(
        coordinator.aborted_checkpoint_size(),
        1,
        "only the leading id smaller than 4 is pruned"
    );
}

#[test]
fn report_failure_completes_the_finished_future() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    *task_state_manager.report_error.lock().unwrap() = Some(CheckpointException::new(
        CheckpointFailureReason::IoException,
    ));
    let runnable = AsyncCheckpointRunnable::new(
        "test",
        BTreeMap::new(),
        CheckpointMetaData::new(42, 1),
        Arc::clone(&task_state_manager) as Arc<dyn TaskStateManager>,
        Arc::new(|_| {}),
        running(),
        false,
        false,
    );
    let finished = runnable.finished_future().clone();

    runnable.run();

    assert!(finished.is_done());
    let declined = task_state_manager.declined.lock().unwrap();
    assert_eq!(declined.len(), 1);
    assert_eq!(
        declined[0].1,
        CheckpointFailureReason::CheckpointAsyncException
    );
}

/// Flink `AsyncCheckpointRunnableTest.testReportFinishedOnRestoreTaskSnapshots`.
#[test]
fn a_deployed_as_finished_runnable_reports_finished_on_restore() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let metadata = CheckpointMetaData::new(1, 1);
    let runnable = AsyncCheckpointRunnable::new(
        "test",
        BTreeMap::new(),
        metadata,
        Arc::clone(&task_state_manager) as Arc<dyn TaskStateManager>,
        Arc::new(|_| {}),
        running(),
        true,
        false,
    );

    runnable.run();

    let reported = task_state_manager.reported.lock().unwrap().clone();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].0, metadata);
    assert!(is_finished_on_restore(&reported[0].1));
    assert!(runnable.finished_future().is_done());
}

/// Pins that a deployed-as-finished runnable skips the per-operator loop
/// entirely rather than running it and discarding the result: the one
/// operator snapshot here never resolves its state future, so if
/// `collect_snapshot` ran the loop before returning the sentinel, this test
/// would hang instead of completing.
#[test]
fn a_deployed_as_finished_runnable_skips_the_operator_loop() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let metadata = CheckpointMetaData::new(1, 1);
    let pending_future: CompletableFuture<OperatorSubtaskState> = CompletableFuture::new();
    let mut operator_snapshots = BTreeMap::new();
    operator_snapshots.insert(
        OperatorId::new(1),
        OperatorSnapshotFutures::from_future(pending_future),
    );
    let runnable = AsyncCheckpointRunnable::new(
        "test",
        operator_snapshots,
        metadata,
        Arc::clone(&task_state_manager) as Arc<dyn TaskStateManager>,
        Arc::new(|_| {}),
        running(),
        true,
        false,
    );

    runnable.run();

    let reported = task_state_manager.reported.lock().unwrap().clone();
    assert_eq!(reported.len(), 1);
    assert!(is_finished_on_restore(&reported[0].1));
    assert!(
        task_state_manager.declined.lock().unwrap().is_empty(),
        "the operator loop was skipped, not run and then discarded"
    );
    assert!(runnable.finished_future().is_done());
}

#[test]
fn an_aborted_id_at_the_window_boundary_is_not_suppressed() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(Arc::clone(&task_state_manager), Arc::new(InlineExecutor), 4);
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(5, &mut chain, &*is_running)
        .unwrap();
    // 1 + 4 == 5: Flink's strict comparison keeps this checkpoint active.
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(1, 7),
            &mut chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();

    assert_eq!(chain.snapshots.len(), 1);
    assert!(chain.cancel_markers.is_empty());
}

#[test]
fn duplicate_aborted_notifications_are_deduplicated() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(5, &mut chain, &*is_running)
        .unwrap();
    coordinator
        .notify_checkpoint_aborted(5, &mut chain, &*is_running)
        .unwrap();

    assert_eq!(coordinator.aborted_checkpoint_size(), 1);
}

#[test]
fn abort_barrier_does_not_lower_the_last_checkpoint_id() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &mut chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();
    coordinator
        .abort_checkpoint_on_barrier(
            41,
            CheckpointException::new(CheckpointFailureReason::IoException),
            &mut chain,
        )
        .unwrap();
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 8),
            &mut chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();

    assert_eq!(chain.snapshots.len(), 1);
}

#[test]
fn abort_declines_before_aborting_the_chain() {
    let order = Arc::new(Mutex::new(Vec::new()));
    let task_state_manager = Arc::new(TestTaskStateManager {
        order: Some(Arc::clone(&order)),
        ..TestTaskStateManager::default()
    });
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let mut chain = TestOperatorChain {
        order: Some(Arc::clone(&order)),
        ..TestOperatorChain::default()
    };

    coordinator
        .abort_checkpoint_on_barrier(
            42,
            CheckpointException::new(CheckpointFailureReason::IoException),
            &mut chain,
        )
        .unwrap();

    assert_eq!(*order.lock().unwrap(), vec!["decline", "abort"]);
}
