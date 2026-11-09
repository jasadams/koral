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

use koral_runtime::chain::{OperatorEventDispatcher, RecordWriterOutput, RegularOperatorChain};
use koral_runtime::checkpoint::{
    CheckpointException, CheckpointFailureReason, CheckpointMetaData, OperatorSubtaskState,
    TaskStateSnapshot,
};
use koral_runtime::checkpointing::{
    AsyncCheckpointRunnable, AsyncCheckpointState, OperatorSnapshotFutures,
    SubtaskCheckpointCoordinator, TaskRunning,
};
use koral_runtime::concurrent::{CompletableFuture, FutureError};
use koral_runtime::coordination::{JobId, OperatorEvent};
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::executor_notifier::Executor;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{OperatorError, Output, StreamOperator, StreamOperatorStateHandler};
use koral_runtime::state::filesystem_checkpoint_storage::FileSystemCheckpointStorage;
use koral_runtime::state::{
    ByteStreamStateHandle, CheckpointStorage, CheckpointStorageAccess, CheckpointStorageLocation,
    CheckpointStreamFactory, CheckpointedStateScope, JobManagerCheckpointStorage,
    OperatorStatePartitions, OperatorStreamStateHandle, TaskStateManager,
};
use koral_runtime::stream_task::InputEvent;
use koral_runtime::test_utils::TestTask;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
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

/// What the chain's operator and output recorded, and what they are told to fail with.
#[derive(Default)]
struct Recorded {
    events: Vec<&'static str>,
    prepared: Vec<i64>,
    barriers: Vec<(i64, i64)>,
    snapshots: Vec<(i64, i64)>,
    snapshot: Option<OperatorSnapshotFutures>,
    prepare_error: Option<String>,
    /// The operator writes these bytes through the storage it is given.
    write_state: Option<Vec<u8>>,
    aborted_barriers: Vec<i64>,
    cancel_markers: Vec<i64>,
    completed: Vec<i64>,
    aborted: Vec<i64>,
    notify_complete_error: Option<CheckpointException>,
    notify_aborted_error: Option<CheckpointException>,
    order: Option<Arc<Mutex<Vec<&'static str>>>>,
}

type Shared = Rc<RefCell<Recorded>>;

/// The chain's one operator (id 1), scripted by [`Recorded`].
struct ScriptedOperator {
    id: OperatorId,
    recorded: Shared,
    handler: Option<StreamOperatorStateHandler>,
}

impl StreamOperator for ScriptedOperator {
    fn operator_id(&self) -> OperatorId {
        self.id
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        &mut self.handler
    }

    fn prepare_snapshot_pre_barrier(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        let mut recorded = self.recorded.borrow_mut();
        recorded.events.push("prepare");
        recorded.prepared.push(checkpoint_id);
        match recorded.prepare_error.clone() {
            Some(message) => Err(message.into()),
            None => Ok(()),
        }
    }

    fn snapshot_state(
        &mut self,
        checkpoint_id: i64,
        timestamp: i64,
        storage: &dyn CheckpointStreamFactory,
    ) -> Result<OperatorSnapshotFutures, OperatorError> {
        let mut recorded = self.recorded.borrow_mut();
        recorded.events.push("snapshot");
        recorded.snapshots.push((checkpoint_id, timestamp));
        if let Some(bytes) = recorded.write_state.clone() {
            let mut stream =
                storage.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)?;
            stream.write(&bytes)?;
            stream.close_and_get_handle()?;
        }
        Ok(recorded
            .snapshot
            .clone()
            .unwrap_or_else(|| operator_snapshot(Vec::new())))
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        let mut recorded = self.recorded.borrow_mut();
        recorded.events.push("complete");
        recorded.completed.push(checkpoint_id);
        match recorded.notify_complete_error.clone() {
            Some(error) => Err(Box::new(error)),
            None => Ok(()),
        }
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        let mut recorded = self.recorded.borrow_mut();
        recorded.events.push("aborted");
        recorded.aborted.push(checkpoint_id);
        match recorded.notify_aborted_error.clone() {
            Some(error) => Err(Box::new(error)),
            None => Ok(()),
        }
    }
}

/// The chain's non-chained output: where the barrier, the cancellation marker and the abort go.
struct RecordingWriter(Shared);

impl RecordWriterOutput for RecordingWriter {
    fn broadcast_event(&mut self, event: InputEvent) -> Result<(), OperatorError> {
        let mut recorded = self.0.borrow_mut();
        match event {
            InputEvent::Barrier(barrier) => {
                recorded.events.push("barrier");
                recorded.barriers.push((barrier.id(), barrier.timestamp()));
            }
            InputEvent::Cancellation(marker) => {
                recorded.events.push("cancel-marker");
                recorded.cancel_markers.push(marker.checkpoint_id());
            }
            InputEvent::EndOfPartition => recorded.events.push("end-of-partition"),
        }
        Ok(())
    }

    fn abort_checkpoint(&mut self, checkpoint_id: i64) {
        let mut recorded = self.0.borrow_mut();
        recorded.events.push("abort");
        if let Some(order) = &recorded.order {
            order.lock().unwrap().push("abort");
        }
        recorded.aborted_barriers.push(checkpoint_id);
    }
}

struct NoGateway;
impl koral_runtime::chain::TaskOperatorEventGateway for NoGateway {
    fn send_operator_event_to_coordinator(&self, _: OperatorId, _: Box<dyn OperatorEvent>) {}
}

/// A real chain of one scripted operator and one recording output, with what they recorded.
struct TestOperatorChain {
    _task: TestTask,
    recorded: Shared,
    chain: RegularOperatorChain<String, ScriptedOperator>,
}

impl Default for TestOperatorChain {
    fn default() -> Self {
        Self::build(|_| {})
    }
}

impl TestOperatorChain {
    fn build(configure: impl FnOnce(&mut Recorded)) -> Self {
        let mut recorded = Recorded::default();
        configure(&mut recorded);
        let recorded: Shared = Rc::new(RefCell::new(recorded));
        let task = TestTask::new();
        let output: Rc<RefCell<dyn Output<String>>> = Rc::new(RefCell::new(
            koral_runtime::chain::BroadcastingOutputCollector::new(Vec::new()),
        ));
        let operator = Rc::new(RefCell::new(ScriptedOperator {
            id: OperatorId::new(1),
            recorded: Rc::clone(&recorded),
            handler: None,
        }));
        let chain = RegularOperatorChain::new(
            Vec::new(),
            operator,
            task.services(0),
            output,
            vec![Box::new(RecordingWriter(Rc::clone(&recorded)))],
            Rc::new(OperatorEventDispatcher::new(Rc::new(NoGateway))),
        );
        Self {
            _task: task,
            recorded,
            chain,
        }
    }

    fn set_snapshot(&self, snapshot: OperatorSnapshotFutures) {
        self.recorded.borrow_mut().snapshot = Some(snapshot);
    }

    fn events(&self) -> Vec<&'static str> {
        self.recorded.borrow().events.clone()
    }

    fn prepared(&self) -> Vec<i64> {
        self.recorded.borrow().prepared.clone()
    }

    fn barriers(&self) -> Vec<(i64, i64)> {
        self.recorded.borrow().barriers.clone()
    }

    fn snapshots(&self) -> Vec<(i64, i64)> {
        self.recorded.borrow().snapshots.clone()
    }

    fn aborted_barriers(&self) -> Vec<i64> {
        self.recorded.borrow().aborted_barriers.clone()
    }

    fn cancel_markers(&self) -> Vec<i64> {
        self.recorded.borrow().cancel_markers.clone()
    }

    fn completed(&self) -> Vec<i64> {
        self.recorded.borrow().completed.clone()
    }

    fn aborted(&self) -> Vec<i64> {
        self.recorded.borrow().aborted.clone()
    }
}

/// The reason of the `CheckpointException` that an operation failed with.
fn reason(error: &OperatorError) -> CheckpointFailureReason {
    error
        .downcast_ref::<CheckpointException>()
        .expect("the failure is a CheckpointException")
        .checkpoint_failure_reason()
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
) -> SubtaskCheckpointCoordinator {
    SubtaskCheckpointCoordinator::new(
        "test",
        JobManagerCheckpointStorage::new()
            .create_checkpoint_storage(JobId::new(1))
            .unwrap(),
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
    let coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_complete(42, &chain.chain, &*is_running)
        .unwrap();
    assert_eq!(chain.completed(), vec![42]);
    assert_eq!(*task_state_manager.completed.lock().unwrap(), vec![42]);

    let not_running: Arc<TaskRunning> = Arc::new(|| false);
    coordinator
        .notify_checkpoint_complete(43, &chain.chain, &*not_running)
        .unwrap();
    assert_eq!(chain.completed(), vec![42]);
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
    let chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(42, &chain.chain, &*is_running)
        .unwrap();
    assert_eq!(coordinator.aborted_checkpoint_size(), 1);
    assert_eq!(chain.aborted(), vec![42]);

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();
    assert!(chain.prepared().is_empty());
    assert!(chain.snapshots().is_empty());
    assert_eq!(chain.cancel_markers(), vec![42]);
    assert_eq!(coordinator.aborted_checkpoint_size(), 0);
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);
    assert!(task_state_manager.reported.lock().unwrap().is_empty());
}

#[test]
fn aborted_checkpoints_are_bounded() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(Arc::clone(&task_state_manager), Arc::new(InlineExecutor), 4);
    let chain = TestOperatorChain::default();
    let is_running = running();

    for checkpoint_id in 1..=10 {
        coordinator
            .notify_checkpoint_aborted(checkpoint_id, &chain.chain, &*is_running)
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(operator_snapshot(vec![1, 2, 3]));
    let metadata = CheckpointMetaData::new(42, 7);

    coordinator
        .checkpoint_state(metadata, &chain.chain, false, running())
        .unwrap();

    assert_eq!(chain.prepared(), vec![42]);
    assert_eq!(
        chain.snapshots(),
        vec![(metadata.checkpoint_id(), metadata.timestamp())]
    );
    assert_eq!(chain.events(), vec!["prepare", "barrier", "snapshot"]);
    assert_eq!(chain.barriers(), vec![(42, 7)]);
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(operator_snapshot(vec![9]));
    let metadata = CheckpointMetaData::new(42, 7);

    coordinator
        .checkpoint_state(metadata, &chain.chain, true, running())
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

#[test]
fn a_stateless_snapshot_is_reported_as_none() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let chain = TestOperatorChain::default();
    chain.set_snapshot(operator_snapshot(Vec::new()));

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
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
    let chain = TestOperatorChain::default();
    let cause =
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier);

    coordinator
        .abort_checkpoint_on_barrier(42, cause, &chain.chain)
        .unwrap();

    assert_eq!(chain.aborted_barriers(), vec![42]);
    assert_eq!(chain.cancel_markers(), vec![42]);
    let declined = task_state_manager.declined.lock().unwrap();
    assert_eq!(declined.len(), 1);
    assert_eq!(declined[0].0, 42);
    assert_eq!(
        declined[0].1,
        CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
    );
    assert_eq!(chain.events(), vec!["abort", "cancel-marker"]);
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
    let future = CompletableFuture::new();
    let snapshot = OperatorSnapshotFutures::from_future(future);
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot.clone());

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
        .unwrap();
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 1);
    assert!(!snapshot.is_cancelled());

    coordinator
        .notify_checkpoint_aborted(42, &chain.chain, &*running())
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(operator_snapshot(vec![1]));

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
        .unwrap();
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);

    coordinator
        .notify_checkpoint_aborted(42, &chain.chain, &*running())
        .unwrap();
    assert_eq!(coordinator.aborted_checkpoint_size(), 0);
    assert_eq!(*task_state_manager.aborted.lock().unwrap(), vec![42]);
    assert_eq!(chain.aborted(), vec![42]);
}

#[test]
fn out_of_order_checkpoint_is_ignored() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let chain = TestOperatorChain::default();
    chain.set_snapshot(operator_snapshot(vec![1]));

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(43, 7),
            &chain.chain,
            false,
            running(),
        )
        .unwrap();
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 8),
            &chain.chain,
            false,
            running(),
        )
        .unwrap();

    assert_eq!(chain.snapshots().len(), 1);
    assert_eq!(chain.snapshots()[0].0, 43);
    assert_eq!(chain.prepared(), vec![43]);
    assert_eq!(task_state_manager.reported.lock().unwrap().len(), 1);
}

/// An operator that fails its snapshot.
struct FailingSnapshotOperator(Option<StreamOperatorStateHandler>);

impl StreamOperator for FailingSnapshotOperator {
    fn operator_id(&self) -> OperatorId {
        OperatorId::new(1)
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        &mut self.0
    }

    fn snapshot_state(
        &mut self,
        _checkpoint_id: i64,
        _timestamp: i64,
        _storage: &dyn CheckpointStreamFactory,
    ) -> Result<OperatorSnapshotFutures, OperatorError> {
        Err(Box::new(CheckpointException::new(
            CheckpointFailureReason::IoException,
        )))
    }
}

/// A chain snapshots from its last operator to its head, so when the head fails the snapshots
/// of the operators after it exist and the coordinator cancels them.
#[test]
fn snapshot_error_cancels_the_partial_snapshots() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let snapshot = operator_snapshot(vec![1]);
    let recorded: Shared = Rc::new(RefCell::new(Recorded::default()));
    recorded.borrow_mut().snapshot = Some(snapshot.clone());
    let task = TestTask::new();
    let tail = Rc::new(RefCell::new(ScriptedOperator {
        id: OperatorId::new(2),
        recorded: Rc::clone(&recorded),
        handler: None,
    }));
    let output: Rc<RefCell<dyn Output<String>>> = Rc::new(RefCell::new(
        koral_runtime::chain::BroadcastingOutputCollector::new(Vec::new()),
    ));
    let chain: RegularOperatorChain<String, FailingSnapshotOperator> = RegularOperatorChain::new(
        vec![(tail as Rc<RefCell<dyn StreamOperator>>, task.services(1))],
        Rc::new(RefCell::new(FailingSnapshotOperator(None))),
        task.services(0),
        output,
        Vec::new(),
        Rc::new(OperatorEventDispatcher::new(Rc::new(NoGateway))),
    );

    let error = coordinator
        .checkpoint_state(CheckpointMetaData::new(42, 7), &chain, false, running())
        .unwrap_err();
    assert_eq!(reason(&error), CheckpointFailureReason::IoException);
    assert!(recorded.borrow().events.contains(&"snapshot"));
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
    let future = CompletableFuture::new();
    let snapshot = OperatorSnapshotFutures::from_future(future.clone());
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot.clone());

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot.clone());

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot.clone());

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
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
    let chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(100, &chain.chain, &*is_running)
        .unwrap();
    // 1 + 4 < 100: the aborted-id record has moved past this checkpoint.
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(1, 7),
            &chain.chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();

    assert!(chain.snapshots().is_empty());
    assert_eq!(chain.cancel_markers(), vec![1]);
    assert!(task_state_manager.reported.lock().unwrap().is_empty());
}

#[test]
fn a_chain_completion_error_still_notifies_the_state_manager() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let chain = TestOperatorChain::build(|recorded| {
        recorded.notify_complete_error = Some(CheckpointException::new(
            CheckpointFailureReason::IoException,
        ));
    });

    let error = coordinator
        .notify_checkpoint_complete(42, &chain.chain, &*running())
        .unwrap_err();
    assert_eq!(reason(&error), CheckpointFailureReason::IoException);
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
    let chain = TestOperatorChain::build(|recorded| {
        recorded.notify_aborted_error = Some(CheckpointException::new(
            CheckpointFailureReason::IoException,
        ));
    });

    let error = coordinator
        .notify_checkpoint_aborted(42, &chain.chain, &*running())
        .unwrap_err();
    assert_eq!(reason(&error), CheckpointFailureReason::IoException);
    assert_eq!(*task_state_manager.aborted.lock().unwrap(), vec![42]);
}

#[test]
fn aborted_ids_evict_the_eldest_insertion() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(Arc::clone(&task_state_manager), Arc::new(InlineExecutor), 2);
    let chain = TestOperatorChain::default();
    let is_running = running();

    // Inserted out of order: Flink evicts the eldest insertion (5), not the
    // smallest id (1).
    for checkpoint_id in [5, 3, 1] {
        coordinator
            .notify_checkpoint_aborted(checkpoint_id, &chain.chain, &*is_running)
            .unwrap();
    }
    assert_eq!(coordinator.aborted_checkpoint_size(), 2);

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(5, 7),
            &chain.chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();
    assert_eq!(
        chain.snapshots().len(),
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot);

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot);

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot);

    let not_running: Arc<TaskRunning> = Arc::new(|| false);
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot.clone());

    let not_running: Arc<TaskRunning> = Arc::new(|| false);
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot.clone());

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
        .unwrap();
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 1);

    let not_running: Arc<TaskRunning> = Arc::new(|| false);
    coordinator
        .notify_checkpoint_aborted(42, &chain.chain, &*not_running)
        .unwrap();

    assert!(!snapshot.is_cancelled());
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 1);
    assert_eq!(coordinator.aborted_checkpoint_size(), 0);
    assert_eq!(*task_state_manager.aborted.lock().unwrap(), vec![42]);
    assert!(chain.aborted().is_empty());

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
    let chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(5, &chain.chain, &*is_running)
        .unwrap();
    coordinator
        .notify_checkpoint_aborted(3, &chain.chain, &*is_running)
        .unwrap();
    assert_eq!(coordinator.aborted_checkpoint_size(), 2);

    coordinator
        .abort_checkpoint_on_barrier(
            4,
            CheckpointException::new(CheckpointFailureReason::IoException),
            &chain.chain,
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
    let chain = TestOperatorChain::default();
    chain.set_snapshot(snapshot.clone());

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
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
    let chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(3, &chain.chain, &*is_running)
        .unwrap();
    coordinator
        .notify_checkpoint_aborted(5, &chain.chain, &*is_running)
        .unwrap();
    assert_eq!(coordinator.aborted_checkpoint_size(), 2);

    coordinator
        .abort_checkpoint_on_barrier(
            4,
            CheckpointException::new(CheckpointFailureReason::IoException),
            &chain.chain,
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
    let chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(5, &chain.chain, &*is_running)
        .unwrap();
    // 1 + 4 == 5: Flink's strict comparison keeps this checkpoint active.
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(1, 7),
            &chain.chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();

    assert_eq!(chain.snapshots().len(), 1);
    assert!(chain.cancel_markers().is_empty());
}

#[test]
fn duplicate_aborted_notifications_are_deduplicated() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .notify_checkpoint_aborted(5, &chain.chain, &*is_running)
        .unwrap();
    coordinator
        .notify_checkpoint_aborted(5, &chain.chain, &*is_running)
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
    let chain = TestOperatorChain::default();
    let is_running = running();

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();
    coordinator
        .abort_checkpoint_on_barrier(
            41,
            CheckpointException::new(CheckpointFailureReason::IoException),
            &chain.chain,
        )
        .unwrap();
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 8),
            &chain.chain,
            false,
            Arc::clone(&is_running),
        )
        .unwrap();

    assert_eq!(chain.snapshots().len(), 1);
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
    let chain = TestOperatorChain::build(|recorded| recorded.order = Some(Arc::clone(&order)));

    coordinator
        .abort_checkpoint_on_barrier(
            42,
            CheckpointException::new(CheckpointFailureReason::IoException),
            &chain.chain,
        )
        .unwrap();

    assert_eq!(*order.lock().unwrap(), vec!["decline", "abort"]);
}

// ---- The coordinator drives the real chain: storage, causes, closed chains ----

/// Flink `takeSnapshotSync` resolves the checkpoint's storage location and the operators snapshot
/// into it: the state an operator writes lands in the directory of that checkpoint.
#[test]
fn the_operators_snapshot_into_the_location_of_the_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let storage =
        FileSystemCheckpointStorage::new(Arc::new(StdFileSystem), directory.path().to_path_buf())
            .create_checkpoint_storage(JobId::new(1))
            .unwrap();
    storage.initialize_base_locations_for_checkpoint().unwrap();
    // The checkpoint coordinator initialised the location when it triggered the checkpoint: the
    // task resolves the same one again, which creates nothing and fails nothing.
    storage.initialize_location_for_checkpoint(42).unwrap();
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = SubtaskCheckpointCoordinator::new(
        "test",
        storage,
        Arc::clone(&task_state_manager) as Arc<dyn TaskStateManager>,
        Arc::new(InlineExecutor),
        16,
    );
    // More than the storage keeps inline, so that the state is a file.
    let state = vec![7_u8; 64 * 1024];
    let chain = TestOperatorChain::build(|recorded| recorded.write_state = Some(state.clone()));

    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
        .unwrap();

    let mut found = Vec::new();
    let mut pending = vec![directory.path().to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap().path();
            if entry.is_dir() {
                pending.push(entry);
            } else {
                found.push(entry);
            }
        }
    }
    let state_files: Vec<_> = found
        .iter()
        .filter(|path| std::fs::read(path).unwrap() == state)
        .collect();
    assert_eq!(state_files.len(), 1, "files: {found:?}");
    assert!(
        state_files[0].to_string_lossy().contains("chk-42"),
        "{state_files:?} is not in the directory of checkpoint 42"
    );
}

/// A storage that cannot give the location of a checkpoint.
struct FailingStorage;

impl CheckpointStorageAccess for FailingStorage {
    fn supports_highly_available_storage(&self) -> bool {
        false
    }

    fn has_default_savepoint_location(&self) -> bool {
        false
    }

    fn initialize_base_locations_for_checkpoint(&self) -> std::io::Result<()> {
        Ok(())
    }

    fn initialize_location_for_checkpoint(
        &self,
        _checkpoint_id: i64,
    ) -> std::io::Result<Box<dyn CheckpointStorageLocation>> {
        Err(std::io::Error::other("the storage is gone"))
    }

    fn create_task_owned_state_stream(
        &self,
    ) -> std::io::Result<Box<dyn koral_runtime::state::CheckpointStateOutputStream>> {
        unreachable!("not used")
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> std::io::Result<Box<dyn koral_runtime::state::CompletedCheckpointStorageLocation>> {
        unreachable!("not used")
    }
}

/// The failure of the storage reaches the caller with its cause, unwrapped, and nothing is
/// reported: Flink's method `throws Exception`.
#[test]
fn a_storage_failure_is_the_cause_of_the_failed_checkpoint() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = SubtaskCheckpointCoordinator::new(
        "test",
        Arc::new(FailingStorage),
        Arc::clone(&task_state_manager) as Arc<dyn TaskStateManager>,
        Arc::new(InlineExecutor),
        16,
    );
    let chain = TestOperatorChain::default();

    let error = coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
        .unwrap_err();
    let io = error
        .downcast_ref::<std::io::Error>()
        .expect("the cause is the storage's I/O error");
    assert_eq!(io.to_string(), "the storage is gone");
    // The barrier went out before the snapshot, as in Flink.
    assert_eq!(chain.events(), vec!["prepare", "barrier"]);
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 0);
    assert!(task_state_manager.reported.lock().unwrap().is_empty());
}

#[test]
fn a_failing_pre_barrier_hook_fails_the_checkpoint_with_its_cause_before_the_barrier() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::new(InlineExecutor),
        16,
    );
    let chain = TestOperatorChain::build(|recorded| {
        recorded.prepare_error = Some("the hook failed".to_owned());
    });

    let error = coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
        .unwrap_err();
    assert_eq!(error.to_string(), "the hook failed");
    assert_eq!(chain.events(), vec!["prepare"]);
    assert!(chain.barriers().is_empty());
}

/// Flink `checkState(!operatorChain.isClosed(), ...)`.
#[test]
fn a_closed_chain_is_never_snapshotted() {
    let mut coordinator = coordinator(
        Arc::new(TestTaskStateManager::default()),
        Arc::new(InlineExecutor),
        16,
    );
    let chain = TestOperatorChain::default();
    chain.chain.close_all_operators().unwrap();

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = coordinator.checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        );
    }));
    let payload = result.expect_err("a closed chain panics");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
        })
        .unwrap_or_default();
    assert!(
        message.contains("OperatorChain and Task should never be closed at this point"),
        "{message}"
    );
}

/// Flink `waitForPendingCheckpoints`: blocks until the asynchronous phase of a registered
/// checkpoint finished.
#[test]
fn waiting_for_pending_checkpoints_waits_for_the_asynchronous_phase() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    let executor = Arc::new(QueuedExecutor::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::clone(&executor) as Arc<dyn Executor>,
        16,
    );
    let chain = TestOperatorChain::default();
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
        .unwrap();
    assert_eq!(coordinator.async_checkpoint_runnable_size(), 1);

    let late = Arc::clone(&executor);
    let runner = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(50));
        late.run_all()
    });
    let start = std::time::Instant::now();
    coordinator.wait_for_pending_checkpoints();
    assert!(start.elapsed() >= std::time::Duration::from_millis(40));
    assert_eq!(runner.join().unwrap(), 1);
    assert_eq!(task_state_manager.reported.lock().unwrap().len(), 1);
}

#[test]
fn waiting_with_nothing_pending_returns_at_once() {
    let coordinator = coordinator(
        Arc::new(TestTaskStateManager::default()),
        Arc::new(InlineExecutor),
        16,
    );
    coordinator.wait_for_pending_checkpoints();
}

/// A failed asynchronous phase does not fail the wait (Flink ignores it).
#[test]
fn waiting_ignores_a_failed_asynchronous_phase() {
    let task_state_manager = Arc::new(TestTaskStateManager::default());
    *task_state_manager.report_error.lock().unwrap() = Some(CheckpointException::new(
        CheckpointFailureReason::IoException,
    ));
    let executor = Arc::new(QueuedExecutor::default());
    let mut coordinator = coordinator(
        Arc::clone(&task_state_manager),
        Arc::clone(&executor) as Arc<dyn Executor>,
        16,
    );
    let chain = TestOperatorChain::default();
    coordinator
        .checkpoint_state(
            CheckpointMetaData::new(42, 7),
            &chain.chain,
            false,
            running(),
        )
        .unwrap();
    executor.run_all();
    coordinator.wait_for_pending_checkpoints();
}
