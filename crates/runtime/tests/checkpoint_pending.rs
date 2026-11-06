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
    DefaultCheckpointPlanCalculator, JobManagerTaskRestore, OperatorState, OperatorSubtaskState,
    PendingCheckpoint, TaskAcknowledgeResult, TaskStateSnapshot,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{ExecutionAttemptId, JobId};
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::executor_notifier::Executor;
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::state::{
    ByteStreamStateHandle, CheckpointMetadataOutputStream, CheckpointStateOutputStream,
    CheckpointStorage, CheckpointStorageLocation, CheckpointStreamFactory, CheckpointedStateScope,
    CompletedCheckpointStorageLocation, FileStateHandle, JobManagerCheckpointStorage,
    OperatorStatePartitions, OperatorStreamStateHandle, StreamStateHandle,
};
use koral_runtime::test_utils::TestExecutor;
use std::panic::AssertUnwindSafe;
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

    fn operator_ids(&self) -> Vec<OperatorId> {
        self.operators.clone()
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

/// Flink's `getStateSize` sums with plain Java `long` addition, which
/// silently wraps on overflow; `_metadata` feeds these sizes from untrusted
/// declared handle sizes. Koral saturates instead: two subtasks each
/// declaring `i64::MAX` (via a `FileStateHandle`, whose declared size is
/// independent of any real file) must not panic, and must report the
/// saturated maximum rather than a wrapped, nonsensical total.
#[test]
fn operator_state_size_saturates_instead_of_overflowing() {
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
    assert_eq!(state.state_size(), i64::MAX);

    // The outer `coordinator.saturating_add(subtasks)` must also saturate:
    // the subtask total alone is already `i64::MAX`, so adding even a
    // small, nonzero coordinator size would overflow under a plain or
    // wrapping add.
    state
        .set_coordinator_state(Some(coordinator_state_handle(vec![1, 2, 3])))
        .unwrap();
    assert_eq!(state.state_size(), i64::MAX);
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

    fn operator_ids(&self) -> Vec<OperatorId> {
        self.operators.clone()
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
