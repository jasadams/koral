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
// Modified for Koral from flink-runtime checkpoint/PendingCheckpointTest.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// The savepoint, master-hook, statistics and after-tasks-finish cases are
// deferred with those features.

use koral_runtime::checkpoint::{
    Checkpoint, CheckpointJobVertex, CheckpointPlan, CheckpointPlanCalculator,
    CheckpointPlanCalculatorContext, CheckpointProperties, CheckpointRetentionPolicy,
    CheckpointTask, CheckpointType, CheckpointsCleaner, CompletedCheckpoint,
    DefaultCheckpointPlanCalculator, DeserializationContext, JobManagerTaskRestore, OperatorState,
    OperatorSubtaskState, PendingCheckpoint, TaskAcknowledgeResult, TaskStateSnapshot,
    load_checkpoint_metadata,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{ExecutionAttemptId, JobId};
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::executor_notifier::Executor;
use koral_runtime::graph::OperatorIdPair;
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::state::filesystem_checkpoint_storage::{
    FileSystemCheckpointStorage, FsCheckpointStorageAccess,
};
use koral_runtime::state::{
    ByteStreamStateHandle, CheckpointMetadataOutputStream, CheckpointStateOutputStream,
    CheckpointStorage, CheckpointStorageAccess, CheckpointStorageLocation, CheckpointStreamFactory,
    CheckpointedStateScope, CompletedCheckpointStorageLocation, FileStateHandle,
    JobManagerCheckpointStorage, OperatorStatePartitions, OperatorStreamStateHandle,
    RelativeFileStateHandle, StreamStateHandle,
};
use koral_runtime::test_utils::TestExecutor;
use std::io::Read;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

const JOB_ID: JobId = JobId::new(7);
const CHECKPOINT_ID: i64 = 11;
const OPERATOR_ID: OperatorId = OperatorId::new(3);
const PARALLELISM: usize = 2;
const MAX_PARALLELISM: i32 = 128;

/// A managed-operator-state handle carrying the given bytes, for tests that
/// only care about a subtask state's presence or identity, not its content.
fn operator_subtask_state(bytes: Vec<u8>) -> OperatorSubtaskState {
    OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(ByteStreamStateHandle::new("test", bytes)),
    ))))
}

/// A managed-operator-state handle over the given delegate, for tests that
/// need a delegate other than `ByteStreamStateHandle` (for example a
/// `FileStateHandle` whose declared size does not reflect its data length).
fn operator_subtask_state_with_handle(
    delegate: Arc<dyn StreamStateHandle>,
) -> OperatorSubtaskState {
    OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        delegate,
    ))))
}

/// A coordinator-state handle carrying the given bytes, for tests that only
/// care about a coordinator state's presence or identity, not its content.
fn coordinator_state_handle(bytes: Vec<u8>) -> Arc<ByteStreamStateHandle> {
    Arc::new(ByteStreamStateHandle::new("test", bytes))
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

struct TestVertex {
    id: JobVertexId,
    operators: Vec<OperatorId>,
}

impl CheckpointJobVertex for TestVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        "test vertex"
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        self.operators
            .clone()
            .into_iter()
            .map(OperatorIdPair::generated_id_only)
            .collect()
    }

    fn is_input_vertex(&self) -> bool {
        true
    }

    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
        Vec::new()
    }
}

struct TestTask {
    attempt_id: ExecutionAttemptId,
    vertex: Arc<TestVertex>,
    subtask_index: usize,
    parallelism: usize,
    max_parallelism: i32,
}

impl CheckpointTask for TestTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt_id
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::clone(&self.vertex) as Arc<dyn CheckpointJobVertex>
    }

    fn parallel_subtask_index(&self) -> usize {
        self.subtask_index
    }

    fn total_number_of_parallel_subtasks(&self) -> usize {
        self.parallelism
    }

    fn max_parallelism(&self) -> i32 {
        self.max_parallelism
    }

    fn state(&self) -> koral_runtime::jobgraph::ExecutionState {
        koral_runtime::jobgraph::ExecutionState::Running
    }

    fn trigger_checkpoint(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
    ) -> koral_runtime::concurrent::CompletableFuture<()> {
        koral_runtime::concurrent::CompletableFuture::completed(())
    }

    fn set_initial_state(&self, _restore: JobManagerTaskRestore) {}

    fn notify_checkpoint_complete(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
        _last_subsumed_checkpoint_id: i64,
    ) {
    }
}

#[derive(Default)]
struct TestPlan {
    tasks: Vec<Arc<TestTask>>,
    /// Flink `RecordCheckpointPlan`'s recorded `reportTaskFinishedOnRestore` calls.
    reported_finished_on_restore: Mutex<Vec<ExecutionAttemptId>>,
    /// Flink `RecordCheckpointPlan`'s recorded `reportTaskHasFinishedOperators` calls.
    reported_has_finished_operators: Mutex<Vec<ExecutionAttemptId>>,
}

impl koral_runtime::checkpoint::FinishedTaskStateProvider for TestPlan {
    fn report_task_finished_on_restore(&self, task: Arc<dyn CheckpointTask>) {
        self.reported_finished_on_restore
            .lock()
            .unwrap()
            .push(task.attempt_id());
    }

    fn report_task_has_finished_operators(&self, task: Arc<dyn CheckpointTask>) {
        self.reported_has_finished_operators
            .lock()
            .unwrap()
            .push(task.attempt_id());
    }
}

impl CheckpointPlan for TestPlan {
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks
            .iter()
            .map(|task| Arc::clone(task) as Arc<dyn CheckpointTask>)
            .collect()
    }

    fn tasks_to_trigger(&self) -> Vec<Arc<dyn CheckpointTask>> {
        Vec::new()
    }

    fn tasks_to_commit(&self) -> Vec<Arc<dyn CheckpointTask>> {
        Vec::new()
    }
}

fn task(attempt_number: usize) -> (Arc<TestTask>, ExecutionAttemptId) {
    let vertex = Arc::new(TestVertex {
        id: JobVertexId::new_random(),
        operators: vec![OPERATOR_ID],
    });
    let attempt_id = ExecutionAttemptId::new(0, attempt_number);
    let task = Arc::new(TestTask {
        attempt_id,
        vertex,
        subtask_index: 0,
        parallelism: PARALLELISM,
        max_parallelism: MAX_PARALLELISM,
    });
    (task, attempt_id)
}

fn plan_with_one_task() -> (Arc<TestPlan>, ExecutionAttemptId) {
    let (task, attempt_id) = task(0);
    (
        Arc::new(TestPlan {
            tasks: vec![task],
            ..Default::default()
        }),
        attempt_id,
    )
}

fn never_retained() -> CheckpointProperties {
    CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::NeverRetainAfterTermination)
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

fn pending(
    props: CheckpointProperties,
    plan: Arc<dyn CheckpointPlan>,
    coordinators: Vec<OperatorId>,
) -> (
    Arc<PendingCheckpoint>,
    CompletableFuture<Arc<CompletedCheckpoint>>,
) {
    let completion = CompletableFuture::<Arc<CompletedCheckpoint>>::new();
    (
        Arc::new(PendingCheckpoint::new(
            JOB_ID,
            CHECKPOINT_ID,
            123,
            plan,
            coordinators,
            props,
            completion.clone(),
        )),
        completion,
    )
}

fn set_target_location(pending: &PendingCheckpoint) {
    let storage = JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JOB_ID)
        .unwrap();
    let location = storage
        .initialize_location_for_checkpoint(CHECKPOINT_ID)
        .unwrap();
    pending.set_checkpoint_target_location(location.into());
}

#[test]
fn a_plan_without_tasks_is_rejected() {
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let completion = CompletableFuture::<Arc<CompletedCheckpoint>>::new();
        let _ = PendingCheckpoint::new(
            JOB_ID,
            CHECKPOINT_ID,
            0,
            Arc::new(TestPlan::default()),
            Vec::new(),
            never_retained(),
            completion,
        );
    }));
    let payload = outcome.expect_err("the constructor must reject an empty plan");
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .expect("panic message");
    assert_eq!(
        message,
        "Checkpoint needs at least one vertex that commits the checkpoint"
    );
}

#[test]
fn checkpoints_can_be_subsumed_unless_they_are_savepoints() {
    let (plan, _) = plan_with_one_task();
    let (checkpoint, _) = pending(never_retained(), plan, Vec::new());
    assert!(checkpoint.can_be_subsumed());

    let (plan, _) = plan_with_one_task();
    let (savepoint, _) = pending(savepoint_properties(), plan, Vec::new());
    assert!(!savepoint.can_be_subsumed());

    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
        savepoint.abort(
            koral_runtime::checkpoint::CheckpointFailureReason::CheckpointSubsumed,
            &cleaner,
            Arc::new(|| {}),
            executor,
        );
    }));
    assert!(outcome.is_err(), "savepoint subsumption must panic");
    // Flink disposes in a `finally`; the panic must not skip disposal.
    assert!(savepoint.is_disposed());
}

#[test]
fn the_completion_future_fails_on_abort_and_succeeds_on_finalize() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());

    let (plan, _) = plan_with_one_task();
    let (aborted, aborted_future) = pending(never_retained(), plan, Vec::new());
    assert!(!aborted_future.is_done());
    aborted.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(|| {}),
        executor.clone(),
    );
    assert!(aborted_future.is_done());
    assert_eq!(
        aborted
            .failure_cause()
            .map(|cause| cause.checkpoint_failure_reason()),
        Some(koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined)
    );
    assert!(aborted_future.get().is_err());

    let (plan, attempt_id) = plan_with_one_task();
    let (pending, future) = pending(never_retained(), plan, Vec::new());
    set_target_location(&pending);
    assert!(
        std::panic::catch_unwind(AssertUnwindSafe(|| {
            pending.finalize_checkpoint(&cleaner, Arc::new(|| {}), executor.clone())
        }))
        .is_err(),
        "finalize must reject missing acknowledgements"
    );
    assert!(!future.is_done());

    assert_eq!(
        pending.acknowledge_task(attempt_id, None),
        TaskAcknowledgeResult::Success
    );
    assert!(pending.is_fully_acknowledged());
    let completed = pending
        .finalize_checkpoint(&cleaner, Arc::new(|| {}), executor.clone())
        .expect("finalize succeeds after every task acknowledged");
    assert!(pending.is_disposed());
    assert_eq!(completed.job_id(), JOB_ID);
    assert_eq!(completed.checkpoint_id(), CHECKPOINT_ID);
    assert_eq!(completed.timestamp(), 123);
    // The coordinator completes the promise after the store accepts the
    // checkpoint, not in finalize, as upstream.
    assert!(!future.is_done());
    future.complete(Arc::clone(&completed));
    assert_eq!(
        future
            .get_timeout(Duration::from_secs(1))
            .expect("the completion future resolves")
            .checkpoint_id(),
        CHECKPOINT_ID
    );
    executor.run_all();
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

#[test]
fn abort_discards_the_operator_states() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let state =
        TaskStateSnapshot::new().with_state(OPERATOR_ID, operator_subtask_state(vec![1, 2, 3]));
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&state)),
        TaskAcknowledgeResult::Success
    );
    assert!(!pending.operator_states().is_empty());

    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointExpired,
        &cleaner,
        Arc::new(|| {}),
        executor.clone(),
    );
    executor.run_all();
    assert!(pending.operator_states().is_empty());
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

/// Aborting a pending checkpoint must discard each acknowledged operator
/// state's own handles (Flink's `PendingCheckpointDiscardObject.discard`:
/// `StateUtil.bestEffortDiscardAllStateObjects(operatorStates.values())`
/// before `targetLocation.disposeOnFailure()`), not rely only on the
/// target location's own (recursive) `dispose_on_failure` to clean up --
/// a handle whose real file lives OUTSIDE the checkpoint's exclusive
/// directory, which the recursive delete never reaches, must still be
/// deleted by abort.
#[test]
fn abort_discards_a_handle_outside_the_checkpoint_directory() {
    let dir = tempfile::tempdir().unwrap();
    let access = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        JOB_ID,
        0,
        4096,
    );
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access
        .initialize_location_for_checkpoint(CHECKPOINT_ID)
        .unwrap();

    let elsewhere = tempfile::tempdir().unwrap();
    let outside_file = elsewhere.path().join("outside-state");
    std::fs::write(&outside_file, b"outside").unwrap();
    let handle: Arc<dyn StreamStateHandle> = Arc::new(FileStateHandle::new(
        Arc::new(StdFileSystem),
        outside_file.clone(),
        7,
    ));

    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    pending.set_checkpoint_target_location(Arc::new(location));
    let snapshot = TaskStateSnapshot::new()
        .with_state(OPERATOR_ID, operator_subtask_state_with_handle(handle));
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&snapshot)),
        TaskAcknowledgeResult::Success
    );
    assert!(outside_file.exists());

    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointExpired,
        &cleaner,
        Arc::new(|| {}),
        executor.clone(),
    );
    executor.run_all();
    assert!(
        !outside_file.exists(),
        "abort must discard the operator state's own handle, not only dispose the checkpoint directory"
    );
}

#[test]
fn a_null_subtask_state_leaves_the_operator_stateless() {
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    assert_eq!(
        pending.acknowledge_task(attempt_id, None),
        TaskAcknowledgeResult::Success
    );
    let states = pending.operator_states();
    let operator = states.get(&OPERATOR_ID).expect("the operator entry");
    assert_eq!(operator.operator_id(), OPERATOR_ID);
    assert_eq!(operator.parallelism(), PARALLELISM);
    assert_eq!(operator.max_parallelism(), MAX_PARALLELISM);
    assert!(operator.subtask_states().is_empty());
}

#[test]
fn a_non_null_subtask_state_is_stored_for_the_subtask() {
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let state =
        TaskStateSnapshot::new().with_state(OPERATOR_ID, operator_subtask_state(vec![4, 5, 6]));
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&state)),
        TaskAcknowledgeResult::Success
    );
    let states = pending.operator_states();
    let operator = states.get(&OPERATOR_ID).expect("the operator entry");
    assert_eq!(
        subtask_state_bytes(
            operator
                .subtask_states()
                .get(&0)
                .expect("the subtask entry")
        ),
        &[4, 5, 6]
    );
}

/// Flink `PendingCheckpointTest.testReportTaskFinishedOnRestore`.
#[test]
fn acknowledging_a_deployed_as_finished_snapshot_reports_finished_on_restore() {
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(
        never_retained(),
        Arc::clone(&plan) as Arc<dyn CheckpointPlan>,
        Vec::new(),
    );
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&TaskStateSnapshot::finished_on_restore())),
        TaskAcknowledgeResult::Success
    );
    assert_eq!(
        plan.reported_finished_on_restore.lock().unwrap().as_slice(),
        &[attempt_id]
    );
    assert!(
        plan.reported_has_finished_operators
            .lock()
            .unwrap()
            .is_empty()
    );
    // Deployed-as-finished skips the operator-state loop entirely.
    assert!(pending.operator_states().is_empty());
}

/// Flink `PendingCheckpointTest.testReportTaskFinishedOperators`.
#[test]
fn acknowledging_a_task_finished_snapshot_reports_finished_operators() {
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(
        never_retained(),
        Arc::clone(&plan) as Arc<dyn CheckpointPlan>,
        Vec::new(),
    );
    let snapshot = TaskStateSnapshot::new_with_task_finished(true);
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&snapshot)),
        TaskAcknowledgeResult::Success
    );
    assert_eq!(
        plan.reported_has_finished_operators
            .lock()
            .unwrap()
            .as_slice(),
        &[attempt_id]
    );
    assert!(plan.reported_finished_on_restore.lock().unwrap().is_empty());
    // The operator-state loop still runs (unlike deployed-as-finished): the
    // task's operator gets an (empty, since no bytes were supplied) entry.
    assert!(pending.operator_states().contains_key(&OPERATOR_ID));
}

/// A plain snapshot (neither flag set) must report neither call, matching
/// every pre-existing (flag-off) acknowledgement test unchanged.
#[test]
fn acknowledging_a_plain_snapshot_reports_neither_finished_flag() {
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(
        never_retained(),
        Arc::clone(&plan) as Arc<dyn CheckpointPlan>,
        Vec::new(),
    );
    let snapshot =
        TaskStateSnapshot::new().with_state(OPERATOR_ID, operator_subtask_state(vec![1]));
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&snapshot)),
        TaskAcknowledgeResult::Success
    );
    assert!(plan.reported_finished_on_restore.lock().unwrap().is_empty());
    assert!(
        plan.reported_has_finished_operators
            .lock()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn unknown_and_duplicate_task_acknowledgements_are_reported() {
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let unknown = ExecutionAttemptId::new(9, 9);
    assert_eq!(
        pending.acknowledge_task(unknown, None),
        TaskAcknowledgeResult::Unknown
    );
    assert_eq!(
        pending.acknowledge_task(attempt_id, None),
        TaskAcknowledgeResult::Success
    );
    assert!(pending.is_acknowledged_by(attempt_id));
    assert_eq!(
        pending.acknowledge_task(attempt_id, None),
        TaskAcknowledgeResult::Duplicate
    );
}

#[test]
fn the_canceller_is_called_on_abort_and_cannot_be_replaced() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());

    let (plan, _) = plan_with_one_task();
    let (aborted, _) = pending(never_retained(), plan, Vec::new());
    aborted.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(|| {}),
        executor.clone(),
    );
    assert!(aborted.is_disposed());
    assert!(!aborted.set_canceller_handle(Arc::new(|| {})));

    let (plan, _) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancelled_for_handle = Arc::clone(&cancelled);
    assert!(pending.set_canceller_handle(Arc::new(move || {
        cancelled_for_handle.store(true, Ordering::SeqCst);
    })));
    assert!(
        std::panic::catch_unwind(AssertUnwindSafe(|| {
            pending.set_canceller_handle(Arc::new(|| {}))
        }))
        .is_err(),
        "a second canceller handle must be rejected"
    );
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(|| {}),
        executor.clone(),
    );
    assert!(cancelled.load(Ordering::SeqCst));
}

#[test]
fn coordinator_states_are_acknowledged_once_and_discarded_on_dispose() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, _) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, vec![OPERATOR_ID]);
    assert_eq!(
        pending.number_of_non_acknowledged_operator_coordinators(),
        1
    );
    assert!(!pending.are_coordinators_fully_acknowledged());

    assert_eq!(
        pending.acknowledge_coordinator_state(OperatorId::new(99), 1, 128, None),
        TaskAcknowledgeResult::Unknown
    );
    assert_eq!(
        pending.acknowledge_coordinator_state(
            OPERATOR_ID,
            PARALLELISM,
            MAX_PARALLELISM,
            Some(coordinator_state_handle(vec![9]))
        ),
        TaskAcknowledgeResult::Success
    );
    assert!(pending.are_coordinators_fully_acknowledged());
    assert_eq!(
        pending.operator_states()[&OPERATOR_ID]
            .coordinator_state()
            .unwrap()
            .data(),
        &[9][..]
    );
    assert_eq!(
        pending.acknowledge_coordinator_state(
            OPERATOR_ID,
            PARALLELISM,
            MAX_PARALLELISM,
            Some(coordinator_state_handle(vec![10]))
        ),
        TaskAcknowledgeResult::Duplicate
    );

    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(|| {}),
        executor.clone(),
    );
    executor.run_all();
    assert!(pending.operator_states().is_empty());
    assert_eq!(
        pending.acknowledge_coordinator_state(OPERATOR_ID, PARALLELISM, MAX_PARALLELISM, None),
        TaskAcknowledgeResult::Discarded
    );
}

struct TrackingCompletedLocation;

impl CompletedCheckpointStorageLocation for TrackingCompletedLocation {
    fn external_pointer(&self) -> &str {
        "memory://tracked"
    }

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        Arc::new(ByteStreamStateHandle::new("test", Vec::new()))
    }

    fn dispose_storage_location(&self) -> std::io::Result<()> {
        Ok(())
    }
}

struct EmptyMetadataStream;

impl CheckpointMetadataOutputStream for EmptyMetadataStream {
    fn write(&mut self, _bytes: &[u8]) -> std::io::Result<()> {
        Ok(())
    }

    fn close_and_get_location(
        self: Box<Self>,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Ok(Box::new(TrackingCompletedLocation))
    }
}

/// A metadata stream that records the size of every `write` call and can fail on a
/// chosen call; closing it records that it was closed.
struct RecordingMetadataStream {
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
    fail_on_write: Option<usize>,
    closed: Arc<AtomicBool>,
}

impl CheckpointMetadataOutputStream for RecordingMetadataStream {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        let mut writes = self.writes.lock().unwrap();
        if self.fail_on_write == Some(writes.len() + 1) {
            return Err(std::io::Error::other("injected metadata write failure"));
        }
        writes.push(bytes.to_vec());
        Ok(())
    }

    fn close_and_get_location(
        self: Box<Self>,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(Box::new(TrackingCompletedLocation))
    }
}

struct RecordingMetadataLocation {
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
    fail_on_write: Option<usize>,
    closed: Arc<AtomicBool>,
}

impl CheckpointStreamFactory for RecordingMetadataLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> std::io::Result<Box<dyn CheckpointStateOutputStream>> {
        Err(std::io::Error::other("not used"))
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Err(std::io::Error::other("not used"))
    }
}

impl CheckpointStorageLocation for RecordingMetadataLocation {
    fn create_metadata_output_stream(
        &self,
    ) -> std::io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        Ok(Box::new(RecordingMetadataStream {
            writes: Arc::clone(&self.writes),
            fail_on_write: self.fail_on_write,
            closed: Arc::clone(&self.closed),
        }))
    }

    fn dispose_on_failure(&self) -> std::io::Result<()> {
        Ok(())
    }
}

#[allow(clippy::type_complexity)]
fn finalize_with_recording_location(
    fail_on_write: Option<usize>,
) -> (
    Result<Arc<CompletedCheckpoint>, koral_connector_api::SourceError>,
    Arc<Mutex<Vec<Vec<u8>>>>,
    Arc<AtomicBool>,
) {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let writes = Arc::new(Mutex::new(Vec::new()));
    let closed = Arc::new(AtomicBool::new(false));
    pending.set_checkpoint_target_location(Arc::new(RecordingMetadataLocation {
        writes: Arc::clone(&writes),
        fail_on_write,
        closed: Arc::clone(&closed),
    }));
    let state = TaskStateSnapshot::new()
        .with_state(OPERATOR_ID, operator_subtask_state(vec![1, 2, 3, 4, 5]));
    pending.acknowledge_task(attempt_id, Some(&state));
    let outcome = pending.finalize_checkpoint(&cleaner, Arc::new(|| {}), executor);
    (outcome, writes, closed)
}

/// Flink streams the metadata through a `DataOutputStream` over the metadata output
/// stream, so it arrives as many writes, not as one buffer.
#[test]
fn the_metadata_reaches_the_output_stream_incrementally() {
    let (outcome, writes, closed) = finalize_with_recording_location(None);
    outcome.expect("finalize succeeds");
    assert!(closed.load(Ordering::SeqCst));
    let writes = writes.lock().unwrap();
    assert!(writes.len() > 4, "{} writes", writes.len());
    let joined: Vec<u8> = writes.concat();
    assert_eq!(&joined[0..4], &[0x49, 0x60, 0x67, 0x2d]);
    let loaded = koral_runtime::checkpoint::load_checkpoint_metadata(
        &mut joined.as_slice(),
        &DeserializationContext::new(Arc::new(StdFileSystem), None),
    )
    .expect("the streamed bytes are the whole metadata");
    assert_eq!(loaded.operator_states().len(), 1);
}

/// A failing write stops the serialization at that call, as a failing stream stops
/// Flink's: the later fields are never written and the stream is not closed.
#[test]
fn a_failing_metadata_write_stops_the_stream_there() {
    let (outcome, writes, closed) = finalize_with_recording_location(Some(3));
    let error = outcome.expect_err("the write fails");
    assert!(
        error
            .to_string()
            .contains("injected metadata write failure"),
        "{error}"
    );
    assert_eq!(writes.lock().unwrap().len(), 2);
    assert!(!closed.load(Ordering::SeqCst));
}

/// A location that counts `dispose_on_failure` calls.
struct DisposeTrackingLocation {
    disposals: Arc<AtomicUsize>,
}

impl CheckpointStreamFactory for DisposeTrackingLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> std::io::Result<Box<dyn CheckpointStateOutputStream>> {
        Err(std::io::Error::other("not used"))
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Err(std::io::Error::other("not used"))
    }
}

impl CheckpointStorageLocation for DisposeTrackingLocation {
    fn create_metadata_output_stream(
        &self,
    ) -> std::io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        Ok(Box::new(EmptyMetadataStream))
    }

    fn dispose_on_failure(&self) -> std::io::Result<()> {
        self.disposals.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// A metadata stream whose `write` always fails, so `finalize_checkpoint`
/// never reaches `close_and_get_location`.
struct FailingWriteMetadataStream;

impl CheckpointMetadataOutputStream for FailingWriteMetadataStream {
    fn write(&mut self, _bytes: &[u8]) -> std::io::Result<()> {
        Err(std::io::Error::other("write failed"))
    }

    fn close_and_get_location(
        self: Box<Self>,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        panic!("close_and_get_location must not run after a write failure");
    }
}

/// A location whose metadata stream always fails to write, counting
/// `dispose_on_failure` calls so a test can check that a failed finalize
/// does not dispose the pending checkpoint itself (Flink's own
/// `finalizeCheckpoint` catch block only completes the promise
/// exceptionally and rethrows; only the coordinator's later `abort`
/// disposes).
struct FailingWriteLocation {
    disposals: Arc<AtomicUsize>,
}

impl CheckpointStreamFactory for FailingWriteLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> std::io::Result<Box<dyn CheckpointStateOutputStream>> {
        Err(std::io::Error::other("not used"))
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Err(std::io::Error::other("not used"))
    }
}

impl CheckpointStorageLocation for FailingWriteLocation {
    fn create_metadata_output_stream(
        &self,
    ) -> std::io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        Ok(Box::new(FailingWriteMetadataStream))
    }

    fn dispose_on_failure(&self) -> std::io::Result<()> {
        self.disposals.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// `finalize_checkpoint` must propagate a metadata-write failure as an
/// `Err`, fail the completion promise, and leave the pending checkpoint
/// itself undisposed (Flink disposes only through a later `abort`, never
/// inside `finalizeCheckpoint`'s own catch block).
#[test]
fn finalize_fails_cleanly_when_the_metadata_write_fails() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, completion) = pending(never_retained(), plan, Vec::new());
    let disposals = Arc::new(AtomicUsize::new(0));
    pending.set_checkpoint_target_location(Arc::new(FailingWriteLocation {
        disposals: Arc::clone(&disposals),
    }));
    let state =
        TaskStateSnapshot::new().with_state(OPERATOR_ID, operator_subtask_state(vec![1, 2, 3]));
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&state)),
        TaskAcknowledgeResult::Success
    );

    let error = pending
        .finalize_checkpoint(&cleaner, Arc::new(|| {}), executor)
        .expect_err("a write failure must surface as Err, not be swallowed");
    assert!(
        error.to_string().contains("write failed"),
        "unexpected error: {error}"
    );
    assert!(
        !pending.is_disposed(),
        "finalize itself must not dispose the checkpoint on failure"
    );
    assert_eq!(
        disposals.load(Ordering::SeqCst),
        0,
        "dispose_on_failure belongs to a later abort, not to finalize's own failure path"
    );
    assert!(
        completion.get_timeout(Duration::from_secs(1)).is_err(),
        "the completion promise must also fail"
    );
}

/// A serialization failure (a handle whose path is not valid UTF-8,
/// which `store_checkpoint_metadata` rejects before writing anything)
/// must surface as `Err` without ever reaching `output.write`: no
/// `_metadata` file is published, the promise fails, and the checkpoint
/// stays undisposed until a later `abort` removes the whole directory
/// (including whatever staging file the already-opened stream left
/// behind) -- matching Flink's own try-with-resources `close()`, a
/// no-op cleanup that leaves the abandoned staging file for whatever
/// deletes the checkpoint directory.
#[test]
#[cfg(unix)]
fn finalize_fails_cleanly_when_a_handle_cannot_be_serialized() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let dir = tempfile::tempdir().unwrap();
    let access = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        JOB_ID,
        0,
        4096,
    );
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access
        .initialize_location_for_checkpoint(CHECKPOINT_ID)
        .unwrap();
    let checkpoint_dir = location.checkpoint_directory().to_path_buf();

    let non_utf8_name = OsStr::from_bytes(&[b'a', 0xff, b'b']);
    let bad_path = checkpoint_dir.join(non_utf8_name);
    let handle: Arc<dyn StreamStateHandle> =
        Arc::new(FileStateHandle::new(Arc::new(StdFileSystem), bad_path, 5));

    let (plan, attempt_id) = plan_with_one_task();
    let (pending, completion) = pending(never_retained(), plan, Vec::new());
    pending.set_checkpoint_target_location(Arc::new(location));
    let snapshot = TaskStateSnapshot::new()
        .with_state(OPERATOR_ID, operator_subtask_state_with_handle(handle));
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&snapshot)),
        TaskAcknowledgeResult::Success
    );

    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let error = pending
        .finalize_checkpoint(&cleaner, Arc::new(|| {}), executor.clone())
        .expect_err("a non-UTF-8 path must be rejected, not written lossily");
    assert!(
        error.to_string().contains("non-UTF-8 path"),
        "unexpected error: {error}"
    );
    assert!(
        !checkpoint_dir.join("_metadata").exists(),
        "no _metadata must be published on a serialization failure"
    );
    assert!(
        completion.get_timeout(Duration::from_secs(1)).is_err(),
        "the completion promise must also fail"
    );

    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(|| {}),
        executor.clone(),
    );
    executor.run_all();
    assert!(
        !checkpoint_dir.exists(),
        "a later abort must remove the whole checkpoint directory, staging file included"
    );
}

/// Finalizes a fresh pending checkpoint whose one task owns the given
/// operators (in the given order), with identical per-operator state
/// content across any order, and returns the raw `_metadata` bytes.
fn finalize_metadata_bytes_with_operators_in_order(order: &[OperatorId]) -> Vec<u8> {
    let vertex = Arc::new(TestVertex {
        id: JobVertexId::new_random(),
        operators: order.to_vec(),
    });
    let attempt_id = ExecutionAttemptId::new(0, 0);
    let task = Arc::new(TestTask {
        attempt_id,
        vertex,
        subtask_index: 0,
        parallelism: 1,
        max_parallelism: 1,
    });
    let plan = Arc::new(TestPlan {
        tasks: vec![task],
        ..Default::default()
    });
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    set_target_location(&pending);

    let mut snapshot = TaskStateSnapshot::new();
    for &operator_id in order {
        snapshot = snapshot.with_state(
            operator_id,
            operator_subtask_state(vec![u8::try_from(operator_id.value()).unwrap()]),
        );
    }
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&snapshot)),
        TaskAcknowledgeResult::Success
    );

    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let completed = pending
        .finalize_checkpoint(&cleaner, Arc::new(|| {}), executor)
        .expect("finalize succeeds");
    let mut bytes = Vec::new();
    completed
        .metadata_handle()
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

/// `_metadata` must not vary with the `HashMap`'s unspecified iteration
/// order over `operator_states`: the same operator states acknowledged
/// through two task vertices that list their operators in opposite
/// orders (so the two `PendingCheckpoint`s build their internal
/// `HashMap` with different insertion orders) must still finalize to
/// byte-identical `_metadata`, since `finalize_checkpoint` sorts by
/// `OperatorId` before serializing.
#[test]
fn finalize_produces_byte_identical_metadata_regardless_of_insertion_order() {
    let ascending: Vec<OperatorId> = (0..8).map(OperatorId::new).collect();
    let mut reversed = ascending.clone();
    reversed.reverse();
    assert_ne!(ascending, reversed, "the two orders must actually differ");

    let bytes_ascending = finalize_metadata_bytes_with_operators_in_order(&ascending);
    let bytes_reversed = finalize_metadata_bytes_with_operators_in_order(&reversed);
    assert_eq!(
        bytes_ascending, bytes_reversed,
        "the same operator states in a different insertion order must still \
         produce byte-identical _metadata"
    );
}

/// A location whose metadata stream cannot be opened.
struct FailingLocation;

impl CheckpointStreamFactory for FailingLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> std::io::Result<Box<dyn CheckpointStateOutputStream>> {
        Err(std::io::Error::other("not used"))
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Err(std::io::Error::other("not used"))
    }
}

impl CheckpointStorageLocation for FailingLocation {
    fn create_metadata_output_stream(
        &self,
    ) -> std::io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        Err(std::io::Error::other("metadata failure"))
    }

    fn dispose_on_failure(&self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A location that records whether its metadata stream was ever opened.
struct RecordingLocation {
    stream_opened: Arc<AtomicBool>,
}

impl CheckpointStreamFactory for RecordingLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> std::io::Result<Box<dyn CheckpointStateOutputStream>> {
        Err(std::io::Error::other("not used"))
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Err(std::io::Error::other("not used"))
    }
}

impl CheckpointStorageLocation for RecordingLocation {
    fn create_metadata_output_stream(
        &self,
    ) -> std::io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        self.stream_opened.store(true, Ordering::SeqCst);
        Err(std::io::Error::other("should not be reached"))
    }

    fn dispose_on_failure(&self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A location that blocks while its metadata stream is opened.
struct BlockingLocation {
    entered: mpsc::Sender<()>,
    release: std::sync::Mutex<mpsc::Receiver<()>>,
    disposals: Arc<AtomicUsize>,
}

impl CheckpointStreamFactory for BlockingLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> std::io::Result<Box<dyn CheckpointStateOutputStream>> {
        Err(std::io::Error::other("not used"))
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Err(std::io::Error::other("not used"))
    }
}

impl CheckpointStorageLocation for BlockingLocation {
    fn create_metadata_output_stream(
        &self,
    ) -> std::io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        self.entered.send(()).expect("the test waits for entry");
        self.release
            .lock()
            .unwrap()
            .recv()
            .expect("the test releases the stream");
        Ok(Box::new(EmptyMetadataStream))
    }

    fn dispose_on_failure(&self) -> std::io::Result<()> {
        self.disposals.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn finalize_carries_operator_states_and_counts_their_size() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    set_target_location(&pending);
    let state = TaskStateSnapshot::new()
        .with_state(OPERATOR_ID, operator_subtask_state(vec![1, 2, 3, 4, 5]));
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&state)),
        TaskAcknowledgeResult::Success
    );
    let completed = pending
        .finalize_checkpoint(&cleaner, Arc::new(|| {}), executor)
        .expect("finalize succeeds");
    let states = completed.operator_states();
    assert_eq!(
        subtask_state_bytes(&states[&OPERATOR_ID].subtask_states()[&0]),
        &[1, 2, 3, 4, 5]
    );
    // The completed checkpoint counts the operator state, not just handles.
    assert_eq!(completed.state_size(), 5);
}

/// `finalize_checkpoint` must actually serialize and write the `_metadata`
/// bytes (Flink's `Checkpoints.storeCheckpointMetadata` call inside
/// `finalizeCheckpoint`), not just open and close the stream: the real
/// file-system storage location writes a real `_metadata` file on disk,
/// and loading it back (`load_checkpoint_metadata`) must reproduce the
/// acknowledged operator state, including a handle that was written
/// through the location's own exclusive-scope stream and therefore
/// encoded relative to the checkpoint directory
/// (`CheckpointMetadataOutputStream::exclusive_checkpoint_dir`). Also
/// proves: the checkpoint's own properties (not a different or dropped
/// set) round-trip; the file holds exactly the serialized bytes, not a
/// doubled or truncated copy; and the full restore-side path --
/// `external_pointer` -> `resolve_checkpoint` -> `load_and_validate_checkpoint`
/// -- reads the same checkpoint back, not only the lower-level
/// `load_checkpoint_metadata`.
#[test]
fn finalize_writes_real_metadata_bytes_that_round_trip_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    // A zero threshold forces even a tiny write to a real file, so the
    // resulting handle is a genuine `RelativeFileStateHandle` under the
    // checkpoint's exclusive directory, not an inlined `ByteStreamStateHandle`
    // that would never exercise `exclusive_checkpoint_dir`'s wiring at all.
    let storage = FileSystemCheckpointStorage::with_thresholds(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        0,
        4096,
    );
    let access = storage.create_checkpoint_storage(JOB_ID).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access
        .initialize_location_for_checkpoint(CHECKPOINT_ID)
        .unwrap();

    let mut state_stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    state_stream.write(&[9, 8, 7, 6, 5]).unwrap();
    let state_handle = state_stream.close_and_get_handle().unwrap().unwrap();
    assert!(
        state_handle
            .as_any()
            .downcast_ref::<koral_runtime::state::RelativeFileStateHandle>()
            .is_some(),
        "exclusive-scope state above the threshold must be a RelativeFileStateHandle"
    );

    // A non-default policy: `never_retained()` is what every other
    // finalize test in this file already uses, so reusing it here would
    // not actually distinguish the real properties from a dropped or
    // swapped set.
    let properties =
        CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::RetainOnFailure);
    let (task, attempt_id) = task(0);
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::clone(&task)],
        ..Default::default()
    });
    let (pending, _) = pending(properties, plan, Vec::new());
    pending.set_checkpoint_target_location(location.into());
    let snapshot = TaskStateSnapshot::new().with_state(
        OPERATOR_ID,
        operator_subtask_state_with_handle(state_handle),
    );
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&snapshot)),
        TaskAcknowledgeResult::Success
    );

    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let completed = pending
        .finalize_checkpoint(&cleaner, Arc::new(|| {}), executor)
        .expect("finalize succeeds");

    let checkpoint_dir = std::path::PathBuf::from(
        completed
            .external_pointer()
            .strip_prefix("file:")
            .expect("a file-system pointer always carries the file: prefix"),
    );
    let metadata_path = checkpoint_dir.join("_metadata");
    let bytes = std::fs::read(&metadata_path).expect("finalize wrote a real _metadata file");
    // The header alone is 8 bytes; a real body for one operator state with
    // one subtask must be larger.
    assert!(
        bytes.len() > 8,
        "expected real serialized metadata, got {} bytes",
        bytes.len()
    );

    let context = DeserializationContext::new(Arc::new(StdFileSystem), Some(checkpoint_dir));
    let mut reader = &bytes[..];
    let loaded = load_checkpoint_metadata(&mut reader, &context)
        .expect("the bytes finalize wrote must decode cleanly");
    // Every byte on disk belongs to exactly one decode: a doubled write
    // would leave a second, unconsumed copy here instead of an empty tail.
    assert!(
        reader.is_empty(),
        "{} trailing bytes after one decode -- the file holds more than one copy",
        reader.len()
    );
    assert_eq!(loaded.checkpoint_id(), CHECKPOINT_ID);
    assert_eq!(loaded.checkpoint_properties(), Some(properties));
    let loaded_operator_state = loaded
        .operator_states()
        .iter()
        .find(|state| state.operator_id() == OPERATOR_ID)
        .expect("the acknowledged operator state is present");
    let loaded_handle = loaded_operator_state.subtask_states()[&0]
        .managed_operator_state()
        .expect("a managed operator state handle is present")
        .delegate_state_handle();
    let mut read_back = Vec::new();
    loaded_handle
        .open_input_stream()
        .expect("the relative handle resolves against the exclusive dir")
        .read_to_end(&mut read_back)
        .unwrap();
    assert_eq!(read_back, vec![9, 8, 7, 6, 5]);

    // The restore-side path: the external pointer resolves back through
    // the public API, and `load_and_validate_checkpoint` -- not just the
    // lower-level `load_checkpoint_metadata` above -- reconstructs an
    // equivalent `CompletedCheckpoint` from it.
    let resolved_location: Arc<dyn CompletedCheckpointStorageLocation> = access
        .resolve_checkpoint(completed.external_pointer())
        .expect("the pointer this checkpoint just wrote resolves cleanly")
        .into();
    let tasks: Vec<Arc<dyn CheckpointJobVertex>> = vec![task.job_vertex()];
    let validated = koral_runtime::checkpoint::load_and_validate_checkpoint(
        JOB_ID,
        &tasks,
        resolved_location,
        false,
        properties,
    )
    .expect("the resolved location validates against the same job vertex");
    assert_eq!(validated.checkpoint_id(), CHECKPOINT_ID);
    assert_eq!(validated.properties(), properties);
}

/// `finalize_checkpoint` must pass the metadata output stream's own
/// `exclusive_checkpoint_dir`, not a hardcoded `None`, into the
/// serializer: a `RelativeFileStateHandle` whose real file lives outside
/// this checkpoint's exclusive directory (reused state from elsewhere,
/// the scenario `exclusive_checkpoint_dir` exists for) must be persisted
/// as an absolute handle, which only happens when the serializer is
/// actually told the real exclusive directory to compare against.
#[test]
fn a_relative_handle_pointing_outside_the_checkpoint_dir_is_persisted_absolute() {
    let dir = tempfile::tempdir().unwrap();
    let storage = FileSystemCheckpointStorage::with_thresholds(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        0,
        4096,
    );
    let access = storage.create_checkpoint_storage(JOB_ID).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access
        .initialize_location_for_checkpoint(CHECKPOINT_ID)
        .unwrap();

    let elsewhere = tempfile::tempdir().unwrap();
    let real_file = elsewhere.path().join("reused-state");
    std::fs::write(&real_file, b"reused").unwrap();
    let handle: Arc<dyn StreamStateHandle> = Arc::new(RelativeFileStateHandle::new(
        Arc::new(StdFileSystem),
        real_file,
        "reused-state".to_owned(),
        6,
    ));

    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    pending.set_checkpoint_target_location(location.into());
    let snapshot = TaskStateSnapshot::new()
        .with_state(OPERATOR_ID, operator_subtask_state_with_handle(handle));
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&snapshot)),
        TaskAcknowledgeResult::Success
    );

    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let completed = pending
        .finalize_checkpoint(&cleaner, Arc::new(|| {}), executor)
        .expect("finalize succeeds");

    let checkpoint_dir = PathBuf::from(
        completed
            .external_pointer()
            .strip_prefix("file:")
            .expect("a file-system pointer always carries the file: prefix"),
    );
    let bytes = std::fs::read(checkpoint_dir.join("_metadata")).unwrap();
    let context = DeserializationContext::new(Arc::new(StdFileSystem), Some(checkpoint_dir));
    let mut reader = &bytes[..];
    let loaded = load_checkpoint_metadata(&mut reader, &context)
        .expect("the bytes finalize wrote must decode cleanly");
    let loaded_handle = loaded.operator_states()[0].subtask_states()[&0]
        .managed_operator_state()
        .expect("a managed operator state handle is present")
        .delegate_state_handle();
    assert!(
        loaded_handle
            .as_any()
            .downcast_ref::<FileStateHandle>()
            .is_some(),
        "a handle outside the exclusive dir must round-trip as absolute, not relative"
    );
    let mut read_back = Vec::new();
    loaded_handle
        .open_input_stream()
        .expect("the absolute handle resolves to the real file")
        .read_to_end(&mut read_back)
        .unwrap();
    assert_eq!(read_back, b"reused");
}

#[test]
fn acknowledge_after_dispose_is_discarded() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(|| {}),
        executor,
    );
    assert_eq!(
        pending.acknowledge_task(attempt_id, None),
        TaskAcknowledgeResult::Discarded
    );
}

#[test]
fn a_panicking_canceller_does_not_skip_cleanup() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let state = TaskStateSnapshot::new().with_state(OPERATOR_ID, operator_subtask_state(vec![7]));
    pending.acknowledge_task(attempt_id, Some(&state));
    pending.set_canceller_handle(Arc::new(|| panic!("canceller panic")));
    let posted = Arc::new(AtomicUsize::new(0));
    let posted_for_action = Arc::clone(&posted);
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(move || {
            posted_for_action.fetch_add(1, Ordering::SeqCst);
        }),
        executor.clone(),
    );
    executor.run_all();
    assert!(pending.operator_states().is_empty());
    assert_eq!(posted.load(Ordering::SeqCst), 1);
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

#[test]
fn finalize_fails_the_promise_when_storage_fails() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, future) = pending(never_retained(), plan, Vec::new());
    pending.set_checkpoint_target_location(Arc::new(FailingLocation));
    pending.acknowledge_task(attempt_id, None);
    let outcome = pending.finalize_checkpoint(&cleaner, Arc::new(|| {}), executor);
    assert!(outcome.is_err());
    assert!(future.is_done());
    assert!(future.get().is_err());
    assert!(!pending.is_disposed());
}

#[test]
fn finalize_without_a_target_location_fails_the_promise() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, future) = pending(never_retained(), plan, Vec::new());
    pending.acknowledge_task(attempt_id, None);
    let outcome = pending.finalize_checkpoint(&cleaner, Arc::new(|| {}), executor);
    let error = outcome.expect_err("finalize requires a target location");
    assert!(
        error
            .to_string()
            .contains("checkpoint target location has not been set")
    );
    assert!(future.is_done());
    assert!(future.get().is_err());
    assert!(!pending.is_disposed());
}

#[test]
fn the_pending_discard_object_releases_once_and_marks_async_synchronously() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let disposals = Arc::new(AtomicUsize::new(0));
    let (plan, _) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    pending.set_checkpoint_target_location(Arc::new(DisposeTrackingLocation {
        disposals: Arc::clone(&disposals),
    }));
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(|| {}),
        executor.clone(),
    );
    // The parallel cleaner marked the checkpoint discarded synchronously and
    // queued the state release.
    assert_eq!(disposals.load(Ordering::SeqCst), 0);
    let repeat = Arc::clone(&pending).mark_as_discarded();
    repeat.discard().expect("a repeat discard is a no-op");
    assert_eq!(
        disposals.load(Ordering::SeqCst),
        0,
        "the repeat discard must not release the state again"
    );
    executor.run_all();
    assert_eq!(disposals.load(Ordering::SeqCst), 1);
    repeat.discard().expect("a later discard is a no-op");
    assert_eq!(disposals.load(Ordering::SeqCst), 1);
}

#[test]
fn operator_state_rejects_invalid_parallelism_and_subtask_index() {
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let _ = OperatorState::new(OPERATOR_ID, 4, 2);
    }));
    let payload = outcome.expect_err("parallelism above max parallelism must panic");
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .expect("panic message");
    assert_eq!(
        message,
        "Parallelism 4 is not smaller or equal to max parallelism 2."
    );

    let mut state = OperatorState::new(OPERATOR_ID, 2, 8);
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
        state.put_state(2, operator_subtask_state(vec![1])).unwrap();
    }));
    assert!(outcome.is_err(), "an out-of-range subtask index must panic");
}

/// Flink `FullyFinishedOperatorStateTest.testFullyFinishedOperatorState`.
/// `testGetDiscardables` is not ported: it exercises channel and raw state
/// handles, which are deferred with channel state.
#[test]
fn a_fully_finished_operator_state_rejects_put_state_and_coordinator_state() {
    let mut state = OperatorState::new_fully_finished(OPERATOR_ID, 5, 256);
    assert!(state.is_fully_finished());
    assert!(state.subtask_states().is_empty());
    assert_eq!(state.states().count(), 0);
    assert_eq!(state.number_collected_states(), 0);

    let put_error = state
        .put_state(0, operator_subtask_state(Vec::new()))
        .expect_err("a fully finished operator state refuses new subtask states");
    assert_eq!(
        put_error.to_string(),
        "Could not put state to a fully finished operator state."
    );

    let coordinator_error = state
        .set_coordinator_state(Some(coordinator_state_handle(vec![1, 2, 3, 4])))
        .expect_err("a fully finished operator state refuses new coordinator state");
    assert_eq!(
        coordinator_error.to_string(),
        "Could not set coordinator state to a fully finished operator state."
    );
}

/// Flink `FinishedOperatorSubtaskState.INSTANCE` and `TaskStateSnapshot`'s
/// `isTaskFinished`/`isTaskDeployedAsFinished` flags and `FINISHED_ON_RESTORE`
/// constant.
#[test]
fn task_state_snapshot_finished_flags_and_finished_subtask_state() {
    let running = operator_subtask_state(vec![1, 2]);
    assert!(!running.is_finished());

    let finished = OperatorSubtaskState::finished();
    assert!(finished.is_finished());
    assert!(!finished.has_state());
    // A subtask state that merely has no managed operator state (Flink's
    // empty `StateObjectCollection`) is not finished: the two must not be
    // confused.
    assert!(!operator_subtask_state(Vec::new()).is_finished());

    let plain = TaskStateSnapshot::new();
    assert!(!plain.is_task_finished());
    assert!(!plain.is_task_deployed_as_finished());
    assert!(!plain.has_state());

    let task_finished_only = TaskStateSnapshot::new_with_task_finished(true);
    assert!(task_finished_only.is_task_finished());
    assert!(!task_finished_only.is_task_deployed_as_finished());
    assert!(!task_finished_only.has_state());

    let task_not_finished = TaskStateSnapshot::new_with_task_finished(false);
    assert!(!task_not_finished.is_task_finished());
    assert!(!task_not_finished.is_task_deployed_as_finished());

    let restored_as_finished = TaskStateSnapshot::finished_on_restore();
    assert!(restored_as_finished.is_task_deployed_as_finished());
    assert!(restored_as_finished.is_task_finished());
    // No operator carries bytes, but `has_state` is still true because the
    // task was deployed as finished.
    assert!(restored_as_finished.has_state());
    assert!(
        restored_as_finished
            .subtask_state_by_operator_id(OPERATOR_ID)
            .is_none()
    );

    let with_finished_subtask = TaskStateSnapshot::new().with_state(OPERATOR_ID, finished.clone());
    // A finished subtask state carries no bytes, so `has_state` is false
    // unless the task was also deployed as finished (Flink's
    // `FinishedOperatorSubtaskState` does not override `hasState`).
    assert!(!with_finished_subtask.has_state());
    assert!(!with_finished_subtask.is_task_deployed_as_finished());
    let stored_subtask_state = with_finished_subtask
        .subtask_state_by_operator_id(OPERATOR_ID)
        .expect("the finished subtask state is stored");
    assert!(stored_subtask_state.is_finished());
    assert!(!stored_subtask_state.has_state());
}

/// Flink's `StateObjectCollection.hasState` is non-null, not nonzero size:
/// a present handle whose declared size happens to be zero still counts.
#[test]
fn an_empty_but_present_handle_still_has_state() {
    let empty_but_present = operator_subtask_state(Vec::new());
    assert!(empty_but_present.has_state());
    assert_eq!(empty_but_present.state_size(), 0);

    let snapshot = TaskStateSnapshot::new().with_state(OPERATOR_ID, empty_but_present);
    assert!(snapshot.has_state());
    assert!(snapshot.subtask_state_mappings().next().is_some());
}

/// `OperatorState::state_size` sums the coordinator state and every subtask
/// state; neither contribution may be dropped.
#[test]
fn operator_state_size_sums_coordinator_and_subtask_state() {
    let mut state = OperatorState::new(OPERATOR_ID, PARALLELISM, MAX_PARALLELISM);
    assert_eq!(state.state_size(), 0);

    state
        .put_state(0, operator_subtask_state(vec![1, 2, 3]))
        .unwrap();
    assert_eq!(state.state_size(), 3, "subtask state alone");

    state
        .set_coordinator_state(Some(coordinator_state_handle(vec![1, 2, 3, 4, 5])))
        .unwrap();
    assert_eq!(
        state.state_size(),
        8,
        "coordinator state must add to, not replace, the subtask total"
    );

    state
        .put_state(1, operator_subtask_state(vec![9, 9]))
        .unwrap();
    assert_eq!(state.state_size(), 10);
}

/// Flink's `getStateSize` sums with plain Java `long` addition, which wraps on
/// overflow, and so does this total: two subtasks each declaring `i64::MAX` (via a
/// `FileStateHandle`, whose declared size is independent of any real file) must not
/// panic, and report the wrapped sum.
#[test]
fn operator_state_size_wraps_like_java_long_addition() {
    let huge_handle = |path: &str| {
        operator_subtask_state_with_handle(Arc::new(FileStateHandle::new(
            Arc::new(StdFileSystem),
            std::path::PathBuf::from(path),
            i64::MAX,
        )))
    };
    let mut state = OperatorState::new(OPERATOR_ID, PARALLELISM, MAX_PARALLELISM);
    state.put_state(0, huge_handle("a")).unwrap();
    state.put_state(1, huge_handle("b")).unwrap();
    assert_eq!(state.state_size(), -2);

    // The coordinator state size is added to the wrapped subtask total.
    state
        .set_coordinator_state(Some(coordinator_state_handle(vec![1, 2, 3])))
        .unwrap();
    assert_eq!(state.state_size(), -2 + 3);

    // The coordinator-and-subtasks sum wraps too: i64::MAX plus a 1-byte state.
    let mut single = OperatorState::new(OPERATOR_ID, PARALLELISM, MAX_PARALLELISM);
    single.put_state(0, huge_handle("c")).unwrap();
    single
        .set_coordinator_state(Some(coordinator_state_handle(vec![1])))
        .unwrap();
    assert_eq!(single.state_size(), i64::MIN);
}

#[test]
fn finalize_and_abort_are_serialized_by_the_checkpoint_lock() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let disposals = Arc::new(AtomicUsize::new(0));
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    pending.set_checkpoint_target_location(Arc::new(BlockingLocation {
        entered: entered_tx,
        release: std::sync::Mutex::new(release_rx),
        disposals,
    }));
    pending.acknowledge_task(attempt_id, None);

    let finalizer = {
        let pending = Arc::clone(&pending);
        let cleaner = cleaner.clone();
        let executor = Arc::clone(&executor);
        std::thread::spawn(move || pending.finalize_checkpoint(&cleaner, Arc::new(|| {}), executor))
    };
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("finalize enters the metadata stream");

    let (abort_done_tx, abort_done_rx) = mpsc::channel();
    let aborter = {
        let pending = Arc::clone(&pending);
        let cleaner = cleaner.clone();
        let executor = Arc::clone(&executor);
        std::thread::spawn(move || {
            pending.abort(
                koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
                &cleaner,
                Arc::new(|| {}),
                executor,
            );
            abort_done_tx.send(()).expect("the test observes the abort");
        })
    };
    // finalize holds the lock while the metadata stream is open, so abort
    // cannot have completed. recv_timeout is bounded by that lock, not timing.
    assert!(
        abort_done_rx
            .recv_timeout(Duration::from_millis(50))
            .is_err()
    );
    release_tx.send(()).expect("release the metadata stream");
    assert!(
        finalizer
            .join()
            .expect("the finalizer does not panic")
            .is_ok()
    );
    abort_done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("abort proceeds after finalize");
    aborter.join().expect("the aborter does not panic");
}

/// A location whose metadata stream panics on open.
struct PanicLocation;

impl CheckpointStreamFactory for PanicLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> std::io::Result<Box<dyn CheckpointStateOutputStream>> {
        Err(std::io::Error::other("not used"))
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Err(std::io::Error::other("not used"))
    }
}

impl CheckpointStorageLocation for PanicLocation {
    fn create_metadata_output_stream(
        &self,
    ) -> std::io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        panic!("metadata panic")
    }

    fn dispose_on_failure(&self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Runs the queued task directly and probes the checkpoint from inside the
/// cleaner's executor call.
struct ProbeExecutor {
    pending: Arc<PendingCheckpoint>,
    attempt_id: ExecutionAttemptId,
    acknowledgement: std::sync::Mutex<Option<TaskAcknowledgeResult>>,
    canceller_accepted: AtomicBool,
}

impl Executor for ProbeExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        *self.acknowledgement.lock().unwrap() =
            Some(self.pending.acknowledge_task(self.attempt_id, None));
        self.canceller_accepted.store(
            self.pending.set_canceller_handle(Arc::new(|| {})),
            Ordering::SeqCst,
        );
        task();
    }
}

#[test]
fn late_acknowledgement_and_canceller_are_fenced_while_the_checkpoint_disposes() {
    let cleaner = CheckpointsCleaner::new();
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let probe = Arc::new(ProbeExecutor {
        pending: Arc::clone(&pending),
        attempt_id,
        acknowledgement: std::sync::Mutex::new(None),
        canceller_accepted: AtomicBool::new(true),
    });
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(|| {}),
        probe.clone(),
    );
    assert_eq!(
        *probe.acknowledgement.lock().unwrap(),
        Some(TaskAcknowledgeResult::Discarded),
        "an acknowledgement during the cleaner window must be refused"
    );
    assert!(
        !probe.canceller_accepted.load(Ordering::SeqCst),
        "a canceller installed during the cleaner window would never be invoked"
    );
}

#[test]
fn a_panic_during_the_metadata_write_fails_the_promise() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, future) = pending(never_retained(), plan, Vec::new());
    pending.set_checkpoint_target_location(Arc::new(PanicLocation));
    pending.acknowledge_task(attempt_id, None);
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
        pending.finalize_checkpoint(&cleaner, Arc::new(|| {}), executor)
    }));
    assert!(outcome.is_err(), "the panic is resumed");
    assert!(future.is_done());
    assert_eq!(
        future.get().expect_err("the promise fails").to_string(),
        "metadata panic"
    );
    assert!(!pending.is_disposed());
}

#[test]
fn a_serial_cleaner_discards_a_pending_checkpoint() {
    let cleaner = CheckpointsCleaner::with_parallel_mode(false);
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let state = TaskStateSnapshot::new().with_state(OPERATOR_ID, operator_subtask_state(vec![8]));
    pending.acknowledge_task(attempt_id, Some(&state));
    let posted = Arc::new(AtomicUsize::new(0));
    let posted_for_action = Arc::clone(&posted);
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(move || {
            posted_for_action.fetch_add(1, Ordering::SeqCst);
        }),
        executor.clone(),
    );
    executor.run_all();
    assert!(pending.operator_states().is_empty());
    assert_eq!(posted.load(Ordering::SeqCst), 1);
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

#[test]
fn a_second_abort_does_not_clean_the_checkpoint_again() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, _) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let posted = Arc::new(AtomicUsize::new(0));
    let post: Arc<dyn Fn() + Send + Sync> = Arc::new({
        let posted = Arc::clone(&posted);
        move || {
            posted.fetch_add(1, Ordering::SeqCst);
        }
    });
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::clone(&post),
        executor.clone(),
    );
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        post,
        executor.clone(),
    );
    executor.run_all();
    assert_eq!(posted.load(Ordering::SeqCst), 1);
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

#[test]
fn an_abort_after_finalize_does_not_clean_the_checkpoint_again() {
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    set_target_location(&pending);
    pending.acknowledge_task(attempt_id, None);
    let posted = Arc::new(AtomicUsize::new(0));
    let post: Arc<dyn Fn() + Send + Sync> = Arc::new({
        let posted = Arc::clone(&posted);
        move || {
            posted.fetch_add(1, Ordering::SeqCst);
        }
    });
    pending
        .finalize_checkpoint(&cleaner, Arc::clone(&post), executor.clone())
        .expect("finalize succeeds");
    executor.run_all();
    assert_eq!(posted.load(Ordering::SeqCst), 1);
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        post,
        executor.clone(),
    );
    executor.run_all();
    assert_eq!(posted.load(Ordering::SeqCst), 1);
    assert_eq!(cleaner.number_of_checkpoints_to_clean(), 0);
}

/// Runs the queued task and probes finalize from inside the cleaner's executor
/// call, where the checkpoint is disposing but not yet marked disposed.
struct FinalizeProbeExecutor {
    pending: Arc<PendingCheckpoint>,
    panic_message: std::sync::Mutex<Option<String>>,
}

impl Executor for FinalizeProbeExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
            self.pending.finalize_checkpoint(
                &CheckpointsCleaner::new(),
                Arc::new(|| {}),
                Arc::new(TestExecutor::new()),
            )
        }));
        let message = match outcome {
            Ok(Ok(_)) => None,
            Ok(Err(error)) => Some(error.to_string()),
            Err(payload) => payload.downcast_ref::<String>().cloned().or_else(|| {
                payload
                    .downcast_ref::<&str>()
                    .map(|text| (*text).to_owned())
            }),
        };
        *self.panic_message.lock().unwrap() = message;
        task();
    }
}

#[test]
fn finalize_is_fenced_while_the_checkpoint_disposes() {
    let cleaner = CheckpointsCleaner::new();
    let (plan, _) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    let probe = Arc::new(FinalizeProbeExecutor {
        pending: Arc::clone(&pending),
        panic_message: std::sync::Mutex::new(None),
    });
    pending.abort(
        koral_runtime::checkpoint::CheckpointFailureReason::CheckpointDeclined,
        &cleaner,
        Arc::new(|| {}),
        probe.clone(),
    );
    assert_eq!(
        *probe.panic_message.lock().unwrap(),
        Some("checkpoint is discarded".to_owned())
    );
    assert!(pending.operator_states().is_empty());
}

// ------------------------- Fulfil error path in finalize ------------------
//
// A real finished-task plan, built so that `fulfill_finished_task_status`'s
// `checkState` precondition fails: a running task's acknowledged state and a
// separately finished vertex share one operator id, so the fully finished
// replacement collides with already-recorded subtask state. The resulting
// `FullyFinishedOperatorStateError` reaches the test through the public
// `PendingCheckpoint`/`CheckpointPlan` API, the same way it reaches Flink's
// `finalizeCheckpoint` through `fulfillFinishedTaskStatus`.

struct FulfillFailureVertex {
    id: JobVertexId,
    operators: Vec<OperatorId>,
    tasks: Mutex<Vec<Arc<FulfillFailureTask>>>,
}

impl CheckpointJobVertex for FulfillFailureVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        "fulfill-failure"
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        self.operators
            .clone()
            .into_iter()
            .map(OperatorIdPair::generated_id_only)
            .collect()
    }

    fn is_input_vertex(&self) -> bool {
        true
    }

    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks
            .lock()
            .unwrap()
            .iter()
            .map(|task| Arc::clone(task) as Arc<dyn CheckpointTask>)
            .collect()
    }
}

struct FulfillFailureTask {
    attempt: ExecutionAttemptId,
    vertex: Arc<FulfillFailureVertex>,
    state: ExecutionState,
}

impl CheckpointTask for FulfillFailureTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::clone(&self.vertex) as Arc<dyn CheckpointJobVertex>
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
        self.state
    }

    fn trigger_checkpoint(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
    ) -> koral_runtime::concurrent::CompletableFuture<()> {
        koral_runtime::concurrent::CompletableFuture::completed(())
    }

    fn set_initial_state(&self, _restore: JobManagerTaskRestore) {}

    fn notify_checkpoint_complete(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
        _last_subsumed_checkpoint_id: i64,
    ) {
    }
}

struct FulfillFailureContext {
    executor: Arc<TestExecutor>,
}

impl CheckpointPlanCalculatorContext for FulfillFailureContext {
    fn main_executor(&self) -> Arc<dyn Executor> {
        Arc::clone(&self.executor) as Arc<dyn Executor>
    }

    fn has_finished_tasks(&self) -> bool {
        true
    }
}

#[test]
fn finalize_fails_the_promise_when_fulfilling_finished_task_status_fails() {
    let shared_operator = OperatorId::new(50);

    let finished_vertex = Arc::new(FulfillFailureVertex {
        id: JobVertexId::new_random(),
        operators: vec![shared_operator],
        tasks: Mutex::new(Vec::new()),
    });
    let finished_task = Arc::new(FulfillFailureTask {
        attempt: ExecutionAttemptId::new(0, 0),
        vertex: Arc::clone(&finished_vertex),
        state: ExecutionState::Finished,
    });
    *finished_vertex.tasks.lock().unwrap() = vec![finished_task];

    let running_vertex = Arc::new(FulfillFailureVertex {
        id: JobVertexId::new_random(),
        operators: vec![shared_operator],
        tasks: Mutex::new(Vec::new()),
    });
    let running_task = Arc::new(FulfillFailureTask {
        attempt: ExecutionAttemptId::new(0, 1),
        vertex: Arc::clone(&running_vertex),
        state: ExecutionState::Running,
    });
    *running_vertex.tasks.lock().unwrap() = vec![Arc::clone(&running_task)];

    let plan_executor = Arc::new(TestExecutor::new());
    let context = Arc::new(FulfillFailureContext {
        executor: Arc::clone(&plan_executor),
    });
    let calculator =
        DefaultCheckpointPlanCalculator::new_with_allow_checkpoints_after_tasks_finished(
            JOB_ID,
            context,
            vec![
                finished_vertex as Arc<dyn CheckpointJobVertex>,
                running_vertex as Arc<dyn CheckpointJobVertex>,
            ],
            true,
        );
    let plan_future = calculator.calculate_checkpoint_plan();
    plan_executor.run_all();
    let plan = plan_future
        .get_timeout(Duration::from_secs(1))
        .expect("the finished-task plan resolves");

    let (pending, future) = pending(never_retained(), plan, Vec::new());
    // The running task acknowledges state for the operator that the other,
    // fully finished vertex also owns.
    let snapshot =
        TaskStateSnapshot::new().with_state(shared_operator, operator_subtask_state(vec![9]));
    assert_eq!(
        pending.acknowledge_task(running_task.attempt_id(), Some(&snapshot)),
        TaskAcknowledgeResult::Success
    );

    // A real target location is set, so a stream-open after the fulfil call
    // would be observable; if `fulfill_finished_task_status` were not
    // called, or its error ignored, finalize would instead open the stream
    // and fail (or succeed) past this point with a different message.
    let stream_opened = Arc::new(AtomicBool::new(false));
    pending.set_checkpoint_target_location(Arc::new(RecordingLocation {
        stream_opened: Arc::clone(&stream_opened),
    }));
    let outcome = pending.finalize_checkpoint(
        &CheckpointsCleaner::new(),
        Arc::new(|| {}),
        Arc::new(TestExecutor::new()),
    );
    let error =
        outcome.expect_err("the fulfil precondition fails before the target location check");
    assert_eq!(
        error.to_string(),
        "There should be no states or only coordinator state reported for fully finished operators"
    );
    assert!(
        !stream_opened.load(Ordering::SeqCst),
        "the metadata stream must not be opened when the fulfil call fails first"
    );
    assert!(future.is_done());
    let completion_error = future
        .get()
        .expect_err("the completion future is exceptional");
    assert_eq!(
        completion_error.to_string(),
        "There should be no states or only coordinator state reported for fully finished operators"
    );
    assert!(!pending.is_disposed());
}

/// `CompletedCheckpoint::discard` must actually empty a file-backed
/// checkpoint directory before disposing the (non-recursive) location:
/// the real managed operator state handle finalize wrote to disk, not
/// just the metadata file, must be deleted by the operator-states step
/// of discard (Flink's `StateUtil.bestEffortDiscardAllStateObjects(operatorStates.values())`),
/// or the location's own non-recursive `dispose_storage_location` would
/// fail on a directory that still has a state file in it. This is the
/// end-to-end proof that finalize -> real file-backed state -> discard
/// leaves nothing behind.
#[test]
fn discarding_a_real_filesystem_checkpoint_empties_its_whole_directory() {
    let dir = tempfile::tempdir().unwrap();
    let storage = FileSystemCheckpointStorage::with_thresholds(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        0,
        4096,
    );
    let access = storage.create_checkpoint_storage(JOB_ID).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access
        .initialize_location_for_checkpoint(CHECKPOINT_ID)
        .unwrap();

    let mut state_stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    state_stream.write(&[1, 2, 3, 4, 5]).unwrap();
    let state_handle = state_stream.close_and_get_handle().unwrap().unwrap();
    assert!(
        state_handle
            .as_any()
            .downcast_ref::<koral_runtime::state::RelativeFileStateHandle>()
            .is_some(),
        "the state handle must be a real file on disk, not an inlined one"
    );

    let (plan, attempt_id) = plan_with_one_task();
    let (pending, _) = pending(never_retained(), plan, Vec::new());
    pending.set_checkpoint_target_location(location.into());
    let snapshot = TaskStateSnapshot::new().with_state(
        OPERATOR_ID,
        operator_subtask_state_with_handle(state_handle),
    );
    assert_eq!(
        pending.acknowledge_task(attempt_id, Some(&snapshot)),
        TaskAcknowledgeResult::Success
    );

    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let completed = pending
        .finalize_checkpoint(&cleaner, Arc::new(|| {}), executor)
        .expect("finalize succeeds");

    let checkpoint_dir = std::path::PathBuf::from(
        completed
            .external_pointer()
            .strip_prefix("file:")
            .expect("a file-system pointer always carries the file: prefix"),
    );
    // There really is a state file in the directory before discard, not
    // just the metadata: this is what a non-recursive dispose would
    // otherwise trip over.
    let entries_before: Vec<_> = std::fs::read_dir(&checkpoint_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(
        entries_before.len() > 1,
        "expected a state file alongside _metadata, found {entries_before:?}"
    );

    let discard = completed.mark_as_discarded();
    discard
        .discard()
        .expect("discard must succeed: the state file is deleted before the non-recursive dispose");
    assert!(
        !checkpoint_dir.exists(),
        "discard must leave nothing behind, including the directory itself"
    );

    // A repeat discard must not try to re-delete the already-gone state
    // file or directory (the operator-states map is taken, like
    // `state_handles`, so nothing is discarded twice).
    discard
        .discard()
        .expect("a repeat discard of an already-discarded checkpoint must still succeed");
}
