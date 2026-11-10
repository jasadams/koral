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
// Modified for Koral from flink-runtime checkpoint/CheckpointCoordinatorTest.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Pinned test mapping. Cases are handler/coordinator-level unless noted; every
// pinned case is mapped to a Rust test or to a deferral reason.
//
// CheckpointCoordinatorTriggeringTest:
// - testPeriodicTriggering -> the_scheduler_schedules_reschedules_and_stop_aborts.
// - testTriggeringFullSnapshotAfterJobmasterFailover: skipped; full snapshots and
//   JobMaster failover are deferred.
// - testTriggeringFullCheckpoints -> a_trigger_creates_a_pending_checkpoint_and_dispatches_to_tasks
//   for its trigger-and-complete portion. Its other half -- restoring a
//   savepoint in `NO_CLAIM` mode and asserting the next triggered
//   checkpoint is forced to `FULL_CHECKPOINT` -- is skipped:
//   `forceFullSnapshot = latest.isUnclaimed()` and checkpoint types are
//   deferred with full snapshots.
// - testTriggeringCheckpointsWithNullCheckpointType: skipped; the port has no
//   null checkpoint type.
// - testTriggeringCheckpointsWithIncrementalCheckpointType/testTriggeringCheckpointsWithFullCheckpointType:
//   skipped; incremental and full snapshots are deferred.
// - testTriggeringCheckpointsWithCheckpointTypeAfterNoClaimSavepoint: skipped;
//   it exists only to assert the same `forceFullSnapshot` behaviour (a
//   `NO_CLAIM` restore forcing the next checkpoint to `FULL_CHECKPOINT`
//   even when an incremental one is requested), which is deferred.
// - testMinTimeBetweenCheckpointsInterval ->
//   a_minimum_pause_drop_fails_the_request_and_reschedules and
//   the_next_interval_is_scheduled_from_the_advanced_clock.
// - testStopPeriodicScheduler -> the_scheduler_schedules_reschedules_and_stop_aborts
//   and a_disabled_interval_cannot_start_the_scheduler.
// - testWithNoOpCheckpointStatsTracker: skipped; statistics are deferred.
// - testTriggerCheckpointWithShuttingDownCoordinator ->
//   shutdown_aborts_queued_requests_and_the_guard_blocks_a_second_pass.
// - testTriggerCheckpointBeforePreviousOneCompleted ->
//   the_pending_count_supplier_queues_a_request and
//   a_successful_dispatch_pumps_a_request_queued_behind_it.
// - testTriggerCheckpointRequestQueuedWithFailure -> a_queued_request_runs_after_a_trigger_failure.
// - testTriggerCheckpointRequestCancelled -> a_queued_request_runs_after_an_abort.
// - testTriggerCheckpointInitializationFailed ->
//   a_plan_failure_keeps_its_typed_reason and a_counter_failure_maps_to_the_io_exception_reason.
// - testTriggerCheckpointSnapshotMasterHookFailed: skipped; master hooks are deferred.
// - discardingTriggeringCheckpointWillExecuteNextCheckpointRequest ->
//   a_queued_request_runs_after_an_abort.
//
// CheckpointCoordinatorFailureTest:
// - testFailingCompletedCheckpointStoreAdd ->
//   a_store_failure_fails_the_request_and_reports_the_finalize_reason.
// - testCleanupForGenericFailure ->
//   a_finalize_failure_aborts_the_pending_checkpoint_and_reports_it.
// - testCleanupOmissionForPossibleInconsistentStateException: skipped; the
//   possible-inconsistent-state path is deferred.
//
// CheckpointCoordinatorRestoringTest:
// - testRestoreLatestCheckpointedState ->
//   restoring_assigns_same_parallelism_state_to_every_subtask and
//   restoring_without_a_checkpoint_returns_false_and_assigns_nothing.
// - testRestoreLatestCheckpointedStateScaleIn/testRestoreLatestCheckpointedStateScaleOut
//   and testStateRecoveryWhenTopologyChangeOut/testStateRecoveryWhenTopologyChangeIn/
//   testStateRecoveryWhenTopologyChange: skipped; rescaling is deferred and the
//   port refuses changed parallelism.
// - testRestoreLatestCheckpointFailureWhenMaxParallelismChanges ->
//   restoring_refuses_a_changed_max_parallelism.
// - testRestoreLatestCheckpointedStateWithoutInFlightData: skipped; channel and
//   in-flight state are deferred.
// - testRestoreFinishedStateWithoutInFlightData: replaced by
//   restoring_deploys_a_fully_finished_vertex_as_finished_on_restore, itself a
//   same-parallelism replacement for
//   StateAssignmentOperationTest::testStateWithFullyFinishedOperators (see
//   that test's own doc comment); the entry point differs too (Flink's test
//   calls restoreInitialCheckpointIfPresent, the Rust test calls
//   restore_latest_checkpointed_state_to_all). Both Koral entry points share
//   the same restore_latest_checkpointed_state_internal -> assign_states
//   state-assignment logic that the assertion exercises; Flink's internal
//   also runs VertexFinishedStateChecker::validateOperatorsFinishedState,
//   which this port's restore_latest_checkpointed_state_to_all does not run
//   (only restore_initial_checkpoint_if_present does -- see
//   checkpoint::finished_state_checker and the mapping below).
//   checkpointIdOfIgnoredInFlightData only affects in-flight channel state,
//   deferred with channel state, and is not exercised by either entry
//   point's state assignment.
// - testJobGraphModificationsAreCheckedForInitialCheckpoint ->
//   the_initial_restore_checks_finished_state_but_the_global_restore_does_not.
//   Flink's test replaces the checker with a recording subclass via the
//   injectable vertexFinishedStateCheckerFactory constructor seam; this port
//   calls checkpoint::finished_state_checker::validate_operators_finished_state
//   directly (no such seam, see docs/flink-port.md), so the Rust test proves
//   the wiring through observable behavior instead: a vertex with one
//   AllRunning and one PartiallyFinished operator passes assign_states's own
//   coarser check, so the global restore succeeds, but the initial restore
//   panics with the checker's mixed-state message.
// - testRestoreInitialCheckpointAllowsNonRestoredStateWhenTrue and
//   testRestoreInitialCheckpointRejectsNonRestoredStateWhenFalse ->
//   restoring_refuses_unmatched_operator_state_unless_allowed.
// - testJobGraphModificationsAreCheckedForSavepoint ->
//   restore_savepoint_reuses_the_finished_state_checker: `restore_savepoint`
//   reuses `checkpoint::finished_state_checker::validate_operators_finished_state`
//   the same way `restore_initial_checkpoint_if_present` does (both set
//   `checkForPartiallyFinishedOperators`/`check_for_partially_finished_operators`
//   unconditionally), proven through observable behaviour, since this port
//   has no injectable checker-factory seam to spy on (see docs/flink-port.md):
//   a restore only the checker would reject must panic.
//
// CheckpointCoordinatorTest (top-level; only the FLIP-147 cases this ticket
// scopes in, not the rest of the class):
// - testCheckpointAbortsIfTriggerTasksAreFinished ->
//   a_trigger_fails_when_a_finished_trigger_vertex_disables_the_after_finish_flag.
// - testCheckpointAbortsIfTriggerTasksAreFinishedAndIOException ->
//   a_trigger_with_a_finished_vertex_never_touches_failing_storage_or_the_id_counter.
// - testCheckpointTriggeredAfterSomeTasksFinishedIfAllowed (minus the stats
//   assertions) ->
//   a_trigger_succeeds_and_completes_from_only_the_running_tasks_when_finished_tasks_are_allowed.
// - testTasksFinishDuringTriggering: skipped. The pinned test's real blocker is
//   its assertion that the other task receives `notifyCheckpointAborted`;
//   `CheckpointTask` has no such member, and task-side aborted messages are
//   deferred (see `docs/flink-port.md:141`). `FailingTriggerTask` already
//   covers the trigger-failure-aborts-the-pending-checkpoint behavior itself,
//   with a flag-off plan.
// - testWithNoOpCheckpointStatsTracker (`setAllowCheckpointsAfterTasksFinished(true)`,
//   `CheckpointCoordinatorTriggeringTest`): skipped; statistics are deferred.
// - testReportLatestCompletedCheckpointIdWithAbort
//   (`setAllowCheckpointsAfterTasksFinished(true)`): skipped; it asserts a
//   task-side abort notification, which is deferred with the rest of the
//   task-side FLIP-147 work.

use koral_runtime::checkpoint::value::CheckpointType;
use koral_runtime::checkpoint::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointCoordinatorConfiguration,
    CheckpointException, CheckpointFailureManager, CheckpointFailureReason, CheckpointIdCounter,
    CheckpointJobVertex, CheckpointMetadata, CheckpointPlan, CheckpointPlanCalculator,
    CheckpointProperties, CheckpointRetentionPolicy, CheckpointTask, CheckpointTriggerRequest,
    CheckpointsCleaner, CompletedCheckpoint, CompletedCheckpointStore, DeclineCheckpoint,
    FailJobCallback, JobManagerTaskRestore, OperatorState, OperatorSubtaskState, PendingCheckpoint,
    RecoveryClaimMode, SavepointRestoreSettings, StandaloneCheckpointIdCounter,
    StandaloneCompletedCheckpointStore, TaskStateSnapshot, store_checkpoint_metadata,
};
use koral_runtime::concurrent::{CompletableFuture, FutureError};
use koral_runtime::coordination::{
    CoordinatorExecutor, ExecutionAttemptId, JobId, OperatorCoordinatorCheckpointContext,
    OperatorCoordinatorHolder,
};
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::graph::OperatorIdPair;
use koral_runtime::jobgraph::{ExecutionState, JobStatus, JobVertexId, OperatorId};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::state::JobManagerCheckpointStorage;
use koral_runtime::state::filesystem_checkpoint_storage::FileSystemCheckpointStorage;
use koral_runtime::state::{
    ByteStreamStateHandle, CheckpointMetadataOutputStream, CheckpointStateOutputStream,
    CheckpointStorage, CheckpointStorageAccess, CheckpointStorageLocation, CheckpointStreamFactory,
    CheckpointedStateScope, CompletedCheckpointStorageLocation, OperatorStatePartitions,
    OperatorStreamStateHandle, StreamStateHandle,
};
use koral_runtime::test_utils::{TestExecutor, TestProcessingTimeService, TestTimer};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

const JOB_ID: JobId = JobId::new(7);

/// A managed-operator-state handle carrying the given bytes, for tests that
/// only care about a subtask state's presence or identity, not its content.
fn operator_subtask_state(bytes: Vec<u8>) -> OperatorSubtaskState {
    OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(ByteStreamStateHandle::new("test", bytes)),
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

struct TestVertex;

impl CheckpointJobVertex for TestVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        JobVertexId::new_random()
    }

    fn name(&self) -> &str {
        "vertex"
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        Vec::new()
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
    vertex: Arc<TestVertex>,
    triggered: Arc<Mutex<Vec<(i64, i64)>>>,
}

impl CheckpointTask for TestTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        ExecutionAttemptId::new(0, 0)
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
        ExecutionState::Running
    }

    fn trigger_checkpoint(
        &self,
        checkpoint_id: i64,
        timestamp: i64,
    ) -> koral_runtime::concurrent::CompletableFuture<()> {
        self.triggered
            .lock()
            .unwrap()
            .push((checkpoint_id, timestamp));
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

struct TestPlan {
    tasks: Vec<Arc<TestTask>>,
}

struct TestPlanCalculator {
    plan: Arc<TestPlan>,
}

impl CheckpointPlanCalculator for TestPlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        CompletableFuture::completed(Arc::clone(&self.plan) as Arc<dyn CheckpointPlan>)
    }
}

impl koral_runtime::checkpoint::FinishedTaskStateProvider for TestPlan {}

impl CheckpointPlan for TestPlan {
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks
            .iter()
            .map(|task| Arc::clone(task) as Arc<dyn CheckpointTask>)
            .collect()
    }

    fn tasks_to_trigger(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks_to_wait_for()
    }

    fn tasks_to_commit(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks_to_wait_for()
    }
}

struct RecordingCallback {
    failures: Mutex<Vec<String>>,
    coordinator: Mutex<Option<Weak<CheckpointCoordinator>>>,
    observed_pending: Mutex<Option<usize>>,
}

impl RecordingCallback {
    fn link(&self, coordinator: &Arc<CheckpointCoordinator>) {
        *self.coordinator.lock().unwrap() = Some(Arc::downgrade(coordinator));
    }

    fn observe(&self) {
        if let Some(coordinator) = self
            .coordinator
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
        {
            *self.observed_pending.lock().unwrap() =
                Some(coordinator.get_number_of_pending_checkpoints());
        }
    }
}

impl FailJobCallback for RecordingCallback {
    fn fail_job(&self, cause: String) {
        self.failures.lock().unwrap().push(cause);
        self.observe();
    }

    fn fail_job_due_to_task_failure(&self, cause: String, _failing_task: ExecutionAttemptId) {
        self.failures.lock().unwrap().push(cause);
        self.observe();
    }
}

struct PanickingCallback;

impl FailJobCallback for PanickingCallback {
    fn fail_job(&self, _cause: String) {
        panic!("fail job");
    }

    fn fail_job_due_to_task_failure(&self, _cause: String, _failing_task: ExecutionAttemptId) {
        panic!("fail job");
    }
}

struct CompletedLocation;

impl CompletedCheckpointStorageLocation for CompletedLocation {
    fn external_pointer(&self) -> &str {
        "memory://completed"
    }

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        Arc::new(ByteStreamStateHandle::new("test", Vec::new()))
    }

    fn dispose_storage_location(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn completed(id: i64) -> Arc<CompletedCheckpoint> {
    Arc::new(CompletedCheckpoint::new(
        JOB_ID,
        id,
        0,
        0,
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        None,
        Arc::new(CompletedLocation),
        Vec::new(),
    ))
}

struct Fixture {
    coordinator: Arc<CheckpointCoordinator>,
    callback: Arc<RecordingCallback>,
    counter: Arc<StandaloneCheckpointIdCounter>,
    cleaner: CheckpointsCleaner,
    executor: Arc<TestExecutor>,
    timer: Arc<TestTimer>,
    triggered: Arc<Mutex<Vec<(i64, i64)>>>,
}

fn fixture() -> Fixture {
    fixture_with_callback(Arc::new(RecordingCallback {
        failures: Mutex::new(Vec::new()),
        coordinator: Mutex::new(None),
        observed_pending: Mutex::new(None),
    }))
}

fn fixture_with_callback(callback: Arc<RecordingCallback>) -> Fixture {
    let counter = Arc::new(StandaloneCheckpointIdCounter::new());
    let (coordinator, cleaner, executor, timer, triggered) = coordinator_with_failure(
        Arc::clone(&counter),
        Arc::clone(&callback) as Arc<dyn FailJobCallback>,
        0,
        10,
    );
    callback.link(&coordinator);
    Fixture {
        coordinator,
        callback,
        counter,
        cleaner,
        executor,
        timer,
        triggered,
    }
}

#[allow(clippy::type_complexity)]
fn coordinator_with_failure(
    counter: Arc<StandaloneCheckpointIdCounter>,
    failure: Arc<dyn FailJobCallback>,
    min_pause: i64,
    interval: i64,
) -> (
    Arc<CheckpointCoordinator>,
    CheckpointsCleaner,
    Arc<TestExecutor>,
    Arc<TestTimer>,
    Arc<Mutex<Vec<(i64, i64)>>>,
) {
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_random_source(no_initial_delay)
        .set_checkpoint_interval(interval)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(1)
        .set_min_pause_between_checkpoints(min_pause)
        .set_tolerable_checkpoint_failure_number(0)
        .build();
    let failure_manager = Arc::new(CheckpointFailureManager::new(0, failure));
    let clock = TestProcessingTimeService::with_current_time(0).get_clock();
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let timer = Arc::new(TestTimer::new());
    let triggered = Arc::new(Mutex::new(Vec::new()));
    let task = Arc::new(TestTask {
        vertex: Arc::new(TestVertex),
        triggered: Arc::clone(&triggered),
    });
    let plan = Arc::new(TestPlan { tasks: vec![task] });
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            configuration,
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::clone(&counter) as Arc<dyn koral_runtime::checkpoint::CheckpointIdCounter>,
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            cleaner.clone(),
            failure_manager,
            Arc::new(TestPlanCalculator { plan }),
            clock,
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
            Vec::new(),
        )
        .expect("the coordinator is constructed"),
    );
    (coordinator, cleaner, executor, timer, triggered)
}

fn pending(
    id: i64,
) -> (
    Arc<PendingCheckpoint>,
    CompletableFuture<Arc<CompletedCheckpoint>>,
) {
    let vertex = Arc::new(TestVertex);
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex,
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let completion = CompletableFuture::new();
    let checkpoint = Arc::new(PendingCheckpoint::new(
        JOB_ID,
        id,
        0,
        plan,
        Vec::new(),
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        completion.clone(),
    ));
    (checkpoint, completion)
}

#[test]
fn construction_starts_the_id_counter_and_installs_the_decider() {
    let fixture = fixture();
    assert_eq!(fixture.coordinator.job_id(), JOB_ID);
    assert_eq!(
        fixture.coordinator.configuration().checkpoint_interval(),
        10
    );
    assert_eq!(
        fixture
            .coordinator
            .checkpoint_properties()
            .checkpoint_type(),
        koral_runtime::checkpoint::CheckpointType::CHECKPOINT
    );
    assert!(!fixture.coordinator.is_shutdown());
    assert!(!fixture.coordinator.is_periodic_checkpointing_started());
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    assert_eq!(fixture.counter.get_and_increment().unwrap(), 1);
    assert_eq!(fixture.callback.failures.lock().unwrap().len(), 0);
}

#[test]
fn abort_pending_checkpoints_disposes_and_removes_them() {
    let fixture = fixture();
    let (checkpoint, completion) = pending(1);
    fixture
        .coordinator
        .add_pending_checkpoint_for_testing(Arc::clone(&checkpoint));
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 1);

    fixture
        .coordinator
        .abort_pending_checkpoints(CheckpointException::new(
            CheckpointFailureReason::CheckpointDeclined,
        ));
    assert!(checkpoint.is_disposed());
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    let error = completion
        .get_timeout(Duration::from_secs(1))
        .expect_err("the checkpoint fails");
    assert!(error.to_string().contains("Checkpoint was declined."));
    assert_eq!(fixture.callback.failures.lock().unwrap().len(), 1);
}

#[test]
fn shutdown_aborts_pending_checkpoints_and_is_idempotent() {
    let fixture = fixture();
    let (first, first_completion) = pending(1);
    let (second, second_completion) = pending(2);
    fixture
        .coordinator
        .add_pending_checkpoint_for_testing(first);
    fixture
        .coordinator
        .add_pending_checkpoint_for_testing(second);

    fixture.coordinator.shutdown();
    assert!(fixture.coordinator.is_shutdown());
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    assert!(
        first_completion
            .get_timeout(Duration::from_secs(1))
            .expect_err("the checkpoint fails")
            .to_string()
            .contains("CheckpointCoordinator shutdown.")
    );
    assert!(
        second_completion
            .get_timeout(Duration::from_secs(1))
            .expect_err("the checkpoint fails")
            .to_string()
            .contains("CheckpointCoordinator shutdown.")
    );
    // Shutdown is ignored by the failure counter, so no job failure is raised.
    assert_eq!(fixture.callback.failures.lock().unwrap().len(), 0);

    fixture.coordinator.shutdown();
    assert_eq!(fixture.callback.failures.lock().unwrap().len(), 0);
}

#[test]
fn the_pending_snapshot_exposes_registered_checkpoints() {
    let fixture = fixture();
    let (checkpoint, _) = pending(3);
    fixture
        .coordinator
        .add_pending_checkpoint_for_testing(Arc::clone(&checkpoint));
    let snapshot = fixture.coordinator.get_pending_checkpoints();
    assert_eq!(snapshot.len(), 1);
    assert!(Arc::ptr_eq(&snapshot[&3], &checkpoint));
    assert!(fixture.coordinator.get_pending_checkpoint(3).is_some());
    assert!(fixture.coordinator.get_pending_checkpoint(4).is_none());
}

#[test]
fn abort_removes_the_entry_even_when_the_failure_callback_panics() {
    let (coordinator, _, _, _, _) = coordinator_with_failure(
        Arc::new(StandaloneCheckpointIdCounter::new()),
        Arc::new(PanickingCallback),
        0,
        10,
    );
    let (checkpoint, _) = pending(9);
    coordinator.add_pending_checkpoint_for_testing(Arc::clone(&checkpoint));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.abort_pending_checkpoints(CheckpointException::new(
            CheckpointFailureReason::CheckpointDeclined,
        ));
    }));
    assert!(outcome.is_err(), "the callback panic is resumed");
    assert!(checkpoint.is_disposed());
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
}

#[test]
fn a_completion_callback_may_reenter_the_coordinator() {
    let fixture = fixture();
    let (checkpoint, completion) = pending(4);
    let coordinator = Arc::clone(&fixture.coordinator);
    let observed = Arc::new(AtomicUsize::new(0));
    let observed_for_callback = Arc::clone(&observed);
    completion.when_complete(Box::new(move |_| {
        observed_for_callback.store(
            coordinator.get_number_of_pending_checkpoints(),
            Ordering::SeqCst,
        );
    }));
    fixture
        .coordinator
        .add_pending_checkpoint_for_testing(checkpoint);
    fixture
        .coordinator
        .abort_pending_checkpoints(CheckpointException::new(
            CheckpointFailureReason::CheckpointDeclined,
        ));
    // The promise callback runs before the registry removal.
    assert_eq!(observed.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    assert_eq!(
        *fixture.callback.observed_pending.lock().unwrap(),
        Some(1),
        "the failure callback may query the pending count"
    );
}

#[test]
fn queued_request_failure_releases_the_decider_lock_before_callbacks() {
    let fixture = fixture();
    let coordinator = Arc::clone(&fixture.coordinator);
    let called_back = Arc::new(AtomicBool::new(false));
    let called_back_for_listener = Arc::clone(&called_back);
    let request = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        true,
        0,
    ));
    let coordinator_for_listener = Arc::clone(&coordinator);
    request
        .completion_future()
        .when_complete(Box::new(move |_| {
            // Re-enter the coordinator's queued-request path while it is completing
            // requests; this needs the decider lock and would deadlock if held.
            coordinator_for_listener.abort_pending_and_queued_checkpoints_for_testing(
                &CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
            );
            called_back_for_listener.store(true, Ordering::SeqCst);
        }));
    assert!(
        coordinator
            .enqueue_trigger_request_for_testing(Arc::clone(&request), true, 0)
            .is_none(),
        "a triggering request is queued"
    );

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let coordinator_for_abort = Arc::clone(&coordinator);
    std::thread::spawn(move || {
        coordinator_for_abort.abort_pending_and_queued_checkpoints_for_testing(
            &CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        );
        done_tx.send(()).expect("the test waits");
    });
    done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("the abort must not deadlock on the decider lock");
    assert!(called_back.load(Ordering::SeqCst));
    assert!(request.completion_future().is_done());
}

#[test]
fn shutdown_aborts_queued_requests_and_the_guard_blocks_a_second_pass() {
    let fixture = fixture();
    let first = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        true,
        0,
    ));
    assert!(
        fixture
            .coordinator
            .enqueue_trigger_request_for_testing(Arc::clone(&first), true, 0)
            .is_none()
    );
    fixture.coordinator.shutdown();
    let error = first
        .completion_future()
        .get_timeout(Duration::from_secs(1))
        .expect_err("the queued request fails on shutdown");
    assert!(
        error
            .to_string()
            .contains("CheckpointCoordinator shutdown.")
    );

    // Anything added after the first shutdown must survive a second call.
    let (checkpoint, _) = pending(5);
    fixture
        .coordinator
        .add_pending_checkpoint_for_testing(Arc::clone(&checkpoint));
    let second = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        true,
        0,
    ));
    assert!(
        fixture
            .coordinator
            .enqueue_trigger_request_for_testing(Arc::clone(&second), true, 0)
            .is_none()
    );
    fixture.coordinator.shutdown();
    assert!(!checkpoint.is_disposed());
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 1);
    assert!(!second.completion_future().is_done());
}

#[test]
fn the_pending_count_supplier_queues_a_request() {
    let fixture = fixture();
    let (checkpoint, _) = pending(6);
    fixture
        .coordinator
        .add_pending_checkpoint_for_testing(checkpoint);
    let request = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        false,
        0,
    ));
    assert!(
        fixture
            .coordinator
            .enqueue_trigger_request_for_testing(Arc::clone(&request), false, 0)
            .is_none(),
        "a non-forced request waits while one checkpoint is pending"
    );
    assert!(!request.completion_future().is_done());
}

#[test]
fn the_cleaner_count_supplier_queues_a_request() {
    let fixture = fixture();
    // Two cleanups exceed the max-concurrent bound of one.
    fixture.cleaner.clean_checkpoint(
        &completed(1),
        true,
        Arc::new(|| {}),
        Arc::clone(&fixture.executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
    );
    fixture.cleaner.clean_checkpoint(
        &completed(2),
        true,
        Arc::new(|| {}),
        Arc::clone(&fixture.executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
    );
    assert_eq!(fixture.cleaner.number_of_checkpoints_to_clean(), 2);
    let request = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        false,
        0,
    ));
    assert!(
        fixture
            .coordinator
            .enqueue_trigger_request_for_testing(Arc::clone(&request), false, 0)
            .is_none(),
        "requests wait while more cleanups than attempts are running"
    );
    fixture.executor.run_all();
}

fn assert_reentrant_enqueue_completes(
    coordinator: Arc<CheckpointCoordinator>,
    listener_request: Arc<CheckpointTriggerRequest>,
    enqueued_request: Arc<CheckpointTriggerRequest>,
    is_triggering: bool,
    last_completion_ms: i64,
) {
    let signalled = Arc::new(AtomicBool::new(false));
    let signalled_for_callback = Arc::clone(&signalled);
    let coordinator_for_callback = Arc::clone(&coordinator);
    listener_request
        .completion_future()
        .when_complete(Box::new(move |_| {
            // Re-enter the decider while the completion is being delivered.
            let follow_up = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
                CheckpointProperties::for_checkpoint(
                    CheckpointRetentionPolicy::NeverRetainAfterTermination,
                ),
                true,
                5,
            ));
            let _ =
                coordinator_for_callback.enqueue_trigger_request_for_testing(follow_up, true, 0);
            signalled_for_callback.store(true, Ordering::SeqCst);
        }));

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = coordinator.enqueue_trigger_request_for_testing(
            enqueued_request,
            is_triggering,
            last_completion_ms,
        );
        done_tx.send(()).expect("the test waits");
    });
    done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("the completion must not deadlock on the decider lock");
    assert!(signalled.load(Ordering::SeqCst));
}

#[test]
fn the_minimum_pause_drop_completes_unlocked() {
    let (coordinator, _, _, _, _) = coordinator_with_failure(
        Arc::new(StandaloneCheckpointIdCounter::new()),
        Arc::new(RecordingCallback {
            failures: Mutex::new(Vec::new()),
            coordinator: Mutex::new(None),
            observed_pending: Mutex::new(None),
        }),
        10,
        10,
    );
    let request = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        true,
        0,
    ));
    assert_reentrant_enqueue_completes(coordinator, Arc::clone(&request), request, false, 0);
}

#[test]
fn a_queue_full_rejection_completes_unlocked() {
    let fixture = fixture();
    for _ in 0..1000 {
        let request = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
            CheckpointProperties::for_checkpoint(
                CheckpointRetentionPolicy::NeverRetainAfterTermination,
            ),
            false,
            0,
        ));
        assert!(
            fixture
                .coordinator
                .enqueue_trigger_request_for_testing(request, true, 0)
                .is_none()
        );
    }
    let rejected = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        false,
        0,
    ));
    assert_reentrant_enqueue_completes(
        Arc::clone(&fixture.coordinator),
        Arc::clone(&rejected),
        rejected,
        true,
        0,
    );
}

#[test]
fn a_pop_last_drop_completes_unlocked() {
    let fixture = fixture();
    let mut lowest_priority = None;
    for timestamp in 1..=1000 {
        let request = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
            CheckpointProperties::for_checkpoint(
                CheckpointRetentionPolicy::NeverRetainAfterTermination,
            ),
            true,
            timestamp,
        ));
        if timestamp == 1000 {
            lowest_priority = Some(Arc::clone(&request));
        }
        assert!(
            fixture
                .coordinator
                .enqueue_trigger_request_for_testing(request, true, 0)
                .is_none()
        );
    }
    let newest = Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        true,
        0,
    ));
    assert_reentrant_enqueue_completes(
        Arc::clone(&fixture.coordinator),
        Arc::clone(
            lowest_priority
                .as_ref()
                .expect("the lowest-priority request"),
        ),
        newest,
        true,
        0,
    );
    let dropped = lowest_priority.expect("the lowest-priority request");
    assert!(dropped.completion_future().is_done());
}

#[test]
fn a_trigger_creates_a_pending_checkpoint_and_dispatches_to_tasks() {
    let fixture = fixture();
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 1);
    let pending = fixture
        .coordinator
        .get_pending_checkpoint(1)
        .expect("the checkpoint id counter starts at one");
    assert_eq!(pending.checkpoint_id(), 1);
    assert!(!future.is_done());
    assert_eq!(
        *fixture.triggered.lock().unwrap(),
        vec![(1, 0)],
        "the source task receives the trigger"
    );
}

#[test]
fn the_scheduler_schedules_reschedules_and_stop_aborts() {
    let fixture = fixture();
    fixture.coordinator.start_checkpoint_scheduler();
    assert!(fixture.coordinator.is_periodic_checkpointing_started());
    assert!(fixture.coordinator.is_current_periodic_trigger_available());
    assert_eq!(fixture.timer.pending(), 1);
    assert_eq!(
        fixture.timer.scheduled_delays(),
        vec![Duration::from_millis(0)]
    );

    assert!(fixture.timer.fire_next());
    // The fired trigger schedules the next interval before triggering.
    assert_eq!(
        fixture.timer.scheduled_delays()[1],
        Duration::from_millis(10)
    );
    fixture.executor.run_all();
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 1);
    assert_eq!(*fixture.triggered.lock().unwrap(), vec![(1, 0)]);

    fixture.coordinator.stop_checkpoint_scheduler();
    assert!(!fixture.coordinator.is_periodic_checkpointing_started());
    assert!(!fixture.coordinator.is_current_periodic_trigger_available());
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    // A stale timer task is a generation-fenced no-op: no new schedule and no
    // trigger.
    let delays_before_stale = fixture.timer.scheduled_delays().len();
    assert!(fixture.timer.fire_next());
    assert!(!fixture.coordinator.is_current_periodic_trigger_available());
    assert_eq!(
        fixture.timer.scheduled_delays().len(),
        delays_before_stale,
        "the stale timer must not re-arm"
    );
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
}

#[test]
fn a_disabled_interval_cannot_start_the_scheduler() {
    let (coordinator, _, _, _, _) = coordinator_with_failure(
        Arc::new(StandaloneCheckpointIdCounter::new()),
        Arc::new(RecordingCallback {
            failures: Mutex::new(Vec::new()),
            coordinator: Mutex::new(None),
            observed_pending: Mutex::new(None),
        }),
        0,
        koral_runtime::checkpoint::value::DISABLED_CHECKPOINT_INTERVAL,
    );
    assert!(!coordinator.is_periodic_checkpointing_configured());
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.start_checkpoint_scheduler();
    }));
    assert!(outcome.is_err());
}

#[test]
fn a_minimum_pause_drop_fails_the_request_and_reschedules() {
    let (coordinator, _, _, timer, _) = coordinator_with_failure(
        Arc::new(StandaloneCheckpointIdCounter::new()),
        Arc::new(RecordingCallback {
            failures: Mutex::new(Vec::new()),
            coordinator: Mutex::new(None),
            observed_pending: Mutex::new(None),
        }),
        10,
        10,
    );
    coordinator.start_checkpoint_scheduler();
    let future = coordinator.trigger_checkpoint(true);
    let error = future.get().expect_err("the periodic trigger is dropped");
    assert!(
        error
            .to_string()
            .contains("The minimum time between checkpoints is still pending.")
    );
    assert_eq!(
        timer.scheduled_delays(),
        vec![Duration::from_millis(0), Duration::from_millis(10)]
    );
}

// --- trigger-failure and queued-request fixtures -------------------------

struct ControlledPlanCalculator {
    futures: Mutex<Vec<CompletableFuture<Arc<dyn CheckpointPlan>>>>,
    next: AtomicUsize,
}

impl ControlledPlanCalculator {
    fn new(count: usize) -> Self {
        Self {
            futures: Mutex::new((0..count).map(|_| CompletableFuture::new()).collect()),
            next: AtomicUsize::new(0),
        }
    }

    fn future(&self, index: usize) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        self.futures.lock().unwrap()[index].clone()
    }
}

impl CheckpointPlanCalculator for ControlledPlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        let index = self.next.fetch_add(1, Ordering::SeqCst);
        self.futures.lock().unwrap()[index].clone()
    }
}

struct StateTask {
    state: ExecutionState,
}

impl CheckpointTask for StateTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        ExecutionAttemptId::new(0, 0)
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(TestVertex)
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

    fn trigger_checkpoint(&self, _checkpoint_id: i64, _timestamp: i64) -> CompletableFuture<()> {
        CompletableFuture::completed(())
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

struct StateVertex {
    task: Arc<StateTask>,
}

impl CheckpointJobVertex for StateVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        JobVertexId::new_random()
    }

    fn name(&self) -> &str {
        "state"
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        Vec::new()
            .into_iter()
            .map(OperatorIdPair::generated_id_only)
            .collect()
    }

    fn is_input_vertex(&self) -> bool {
        true
    }

    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
        vec![Arc::clone(&self.task) as Arc<dyn CheckpointTask>]
    }
}

struct PlanContext {
    executor: Arc<TestExecutor>,
}

impl koral_runtime::checkpoint::CheckpointPlanCalculatorContext for PlanContext {
    fn main_executor(&self) -> Arc<dyn koral_runtime::executor_notifier::Executor> {
        Arc::clone(&self.executor) as Arc<dyn koral_runtime::executor_notifier::Executor>
    }

    fn has_finished_tasks(&self) -> bool {
        false
    }
}

// ------------------------- FLIP-147 end-to-end coordinator tests ----------
//
// A real `DefaultCheckpointPlanCalculator` wired to the coordinator, matching
// the pinned `CheckpointCoordinatorTest`'s `testCheckpointAbortsIfTriggerTasksAreFinished`
// and `testCheckpointTriggeredAfterSomeTasksFinishedIfAllowed`.

static NEXT_FINISHED_PLAN_ATTEMPT: AtomicUsize = AtomicUsize::new(0);

struct FinishedPlanContext {
    executor: Arc<TestExecutor>,
    has_finished: AtomicBool,
}

impl koral_runtime::checkpoint::CheckpointPlanCalculatorContext for FinishedPlanContext {
    fn main_executor(&self) -> Arc<dyn koral_runtime::executor_notifier::Executor> {
        Arc::clone(&self.executor) as Arc<dyn koral_runtime::executor_notifier::Executor>
    }

    fn has_finished_tasks(&self) -> bool {
        self.has_finished.load(Ordering::SeqCst)
    }
}

struct FinishedPlanVertex {
    id: JobVertexId,
    name: &'static str,
    input: bool,
    operators: Vec<OperatorId>,
    tasks: Mutex<Vec<Arc<FinishedPlanTask>>>,
}

impl CheckpointJobVertex for FinishedPlanVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        self.name
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        self.operators
            .clone()
            .into_iter()
            .map(OperatorIdPair::generated_id_only)
            .collect()
    }

    fn is_input_vertex(&self) -> bool {
        self.input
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

struct FinishedPlanTask {
    attempt: ExecutionAttemptId,
    vertex: Arc<FinishedPlanVertex>,
    subtask_index: usize,
    parallelism: usize,
    state: ExecutionState,
    triggered: AtomicBool,
}

impl FinishedPlanTask {
    fn attempt(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn was_triggered(&self) -> bool {
        self.triggered.load(Ordering::SeqCst)
    }
}

impl CheckpointTask for FinishedPlanTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt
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
        256
    }

    fn state(&self) -> ExecutionState {
        self.state
    }

    fn trigger_checkpoint(&self, _checkpoint_id: i64, _timestamp: i64) -> CompletableFuture<()> {
        self.triggered.store(true, Ordering::SeqCst);
        CompletableFuture::completed(())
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

fn finished_plan_vertex(
    name: &'static str,
    input: bool,
    states: &[ExecutionState],
) -> Arc<FinishedPlanVertex> {
    finished_plan_vertex_with_operators(name, input, states, Vec::new())
}

fn finished_plan_vertex_with_operators(
    name: &'static str,
    input: bool,
    states: &[ExecutionState],
    operators: Vec<OperatorId>,
) -> Arc<FinishedPlanVertex> {
    let vertex = Arc::new(FinishedPlanVertex {
        id: JobVertexId::new_random(),
        name,
        input,
        operators,
        tasks: Mutex::new(Vec::new()),
    });
    let mut tasks = Vec::new();
    for (index, state) in states.iter().copied().enumerate() {
        tasks.push(Arc::new(FinishedPlanTask {
            attempt: ExecutionAttemptId::new(
                index,
                NEXT_FINISHED_PLAN_ATTEMPT.fetch_add(1, Ordering::SeqCst),
            ),
            vertex: Arc::clone(&vertex),
            subtask_index: index,
            parallelism: states.len(),
            state,
            triggered: AtomicBool::new(false),
        }));
    }
    *vertex.tasks.lock().unwrap() = tasks;
    vertex
}

/// Flink `testCheckpointAbortsIfTriggerTasksAreFinished`.
#[test]
fn a_trigger_fails_when_a_finished_trigger_vertex_disables_the_after_finish_flag() {
    // The pin connects v2 to v1 by an all-to-all edge and gives v1
    // parallelism 1; this port uses two unconnected vertices and a
    // parallelism-2 v1 instead. The topology is immaterial here: the flag-off
    // gate in `calculate` rejects any finished task before the plan ever
    // reads an edge, so neither vertex's edges or parallelism affect the
    // outcome.
    let v1 = finished_plan_vertex(
        "v1",
        true,
        &[ExecutionState::Finished, ExecutionState::Finished],
    );
    let v2 = finished_plan_vertex("v2", false, &[ExecutionState::Running]);
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(FinishedPlanContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(true),
    });
    let calculator = Arc::new(
        koral_runtime::checkpoint::DefaultCheckpointPlanCalculator::new(
            JOB_ID,
            context,
            vec![
                v1 as Arc<dyn CheckpointJobVertex>,
                v2 as Arc<dyn CheckpointJobVertex>,
            ],
        ),
    );
    let (coordinator, executor, _timer, counter) = trigger_fixture_with_executor(
        calculator as Arc<dyn CheckpointPlanCalculator>,
        recording_callback(),
        Arc::clone(&executor),
    );

    // Nothing should be happening yet.
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
    assert_eq!(counter.get(), 1);

    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let error = future.get().expect_err("the plan must fail");
    assert_eq!(
        error.to_string(),
        "Some tasks of the job have already finished and checkpointing with finished tasks \
         is not enabled. Failure reason: Not all required tasks are currently running."
    );
    // The id counter must not have been touched: the plan failed before any
    // checkpoint was allocated.
    assert_eq!(counter.get(), 1);

    // Still, nothing should be happening.
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
}

/// Flink `testCheckpointAbortsIfTriggerTasksAreFinishedAndIOException`: the
/// same finished-trigger-vertex, flag-off failure, but with a storage that
/// would fail the location step and an id counter that records its own
/// calls, to prove the plan failure is reached before either is touched.
#[test]
fn a_trigger_with_a_finished_vertex_never_touches_failing_storage_or_the_id_counter() {
    let v1 = finished_plan_vertex("v1", true, &[ExecutionState::Finished]);
    let v2 = finished_plan_vertex("v2", false, &[ExecutionState::Running]);
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(FinishedPlanContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(true),
    });
    let calculator = Arc::new(
        koral_runtime::checkpoint::DefaultCheckpointPlanCalculator::new(
            JOB_ID,
            context,
            vec![
                v1 as Arc<dyn CheckpointJobVertex>,
                v2 as Arc<dyn CheckpointJobVertex>,
            ],
        ),
    );

    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_random_source(no_initial_delay)
        .set_checkpoint_interval(10)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(1)
        .set_tolerable_checkpoint_failure_number(0)
        .build();
    let sink = Arc::new(OrderSink {
        order: Mutex::new(Vec::new()),
        base_locations: AtomicUsize::new(0),
        panic_location: AtomicBool::new(false),
    });
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            configuration,
            Arc::new(OrderStorage {
                sink: Arc::clone(&sink),
                fail_location: true,
            }),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::new(OrderCounter {
                sink: Arc::clone(&sink),
            }),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(
                0,
                recording_callback() as Arc<dyn FailJobCallback>,
            )),
            calculator as Arc<dyn CheckpointPlanCalculator>,
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
            Vec::new(),
        )
        .expect("the coordinator is constructed"),
    );

    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);

    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let error = future.get().expect_err("the plan must fail");
    assert_eq!(
        error.to_string(),
        "Some tasks of the job have already finished and checkpointing with finished tasks \
         is not enabled. Failure reason: Not all required tasks are currently running."
    );
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
    assert!(
        sink.order.lock().unwrap().is_empty(),
        "the id counter and the storage location must never be reached when the plan fails"
    );
}

/// Flink `testCheckpointTriggeredAfterSomeTasksFinishedIfAllowed`, minus the
/// stats assertions (statistics are deferred).
#[test]
fn a_trigger_succeeds_and_completes_from_only_the_running_tasks_when_finished_tasks_are_allowed() {
    let v1_operator = OperatorId::new(201);
    let v2_operator = OperatorId::new(202);
    let v1 = finished_plan_vertex_with_operators(
        "v1",
        true,
        &[
            ExecutionState::Finished,
            ExecutionState::Finished,
            ExecutionState::Running,
        ],
        vec![v1_operator],
    );
    let v2 = finished_plan_vertex_with_operators(
        "v2",
        false,
        &[
            ExecutionState::Running,
            ExecutionState::Finished,
            ExecutionState::Running,
        ],
        vec![v2_operator],
    );
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(FinishedPlanContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(true),
    });
    let calculator = Arc::new(
        koral_runtime::checkpoint::DefaultCheckpointPlanCalculator::new_with_allow_checkpoints_after_tasks_finished(
            JOB_ID,
            context,
            vec![
                Arc::clone(&v1) as Arc<dyn CheckpointJobVertex>,
                Arc::clone(&v2) as Arc<dyn CheckpointJobVertex>,
            ],
            true,
        ),
    );
    let (coordinator, executor, _timer, _counter) = trigger_fixture_with_executor(
        calculator as Arc<dyn CheckpointPlanCalculator>,
        recording_callback(),
        Arc::clone(&executor),
    );

    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);

    // Triggering succeeds despite the finished tasks, because the flag is on.
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert!(!future.is_done());
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);

    let checkpoint_id = *coordinator
        .get_pending_checkpoints()
        .keys()
        .next()
        .expect("one pending checkpoint");

    // Exactly the running tasks were triggered; the finished ones were not.
    for vertex in [&v1, &v2] {
        for task in vertex.tasks.lock().unwrap().iter() {
            assert_eq!(
                task.was_triggered(),
                task.state == ExecutionState::Running,
                "{} subtask {} triggered mismatch",
                vertex.name,
                task.subtask_index
            );
        }
    }

    // Only the running tasks need to acknowledge; the finished ones were
    // never asked to, so they are absent from `tasks_to_wait_for`.
    let v1_task_2 = Arc::clone(&v1.tasks.lock().unwrap()[2]);
    let (v2_task_0, v2_task_2) = {
        let v2_tasks = v2.tasks.lock().unwrap();
        (Arc::clone(&v2_tasks[0]), Arc::clone(&v2_tasks[2]))
    };
    let running_tasks = [v1_task_2, v2_task_0, v2_task_2];
    for task in &running_tasks {
        assert!(
            coordinator
                .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                    JOB_ID,
                    checkpoint_id,
                    task.attempt(),
                ))
                .expect("the running task's acknowledgement succeeds")
        );
    }
    executor.run_all();

    assert!(
        future.is_done(),
        "the checkpoint completes from only the running tasks"
    );
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);

    // `PendingCheckpoint::finalize_checkpoint` must call
    // `fulfill_finished_task_status`: the finished subtasks that never
    // acknowledged any state (0 and 1 on v1, 1 on v2) must still show up as
    // finished, and the running subtasks must not.
    let completed = future.get().expect("the checkpoint completes");
    let operator_states = completed.operator_states();
    let v1_state = operator_states
        .get(&v1_operator)
        .expect("v1's operator state is present");
    assert!(!v1_state.is_fully_finished());
    assert!(
        v1_state
            .state(0)
            .expect("subtask 0 reported finished")
            .is_finished()
    );
    assert!(
        v1_state
            .state(1)
            .expect("subtask 1 reported finished")
            .is_finished()
    );
    assert!(v1_state.state(2).is_none());

    let v2_state = operator_states
        .get(&v2_operator)
        .expect("v2's operator state is present");
    assert!(!v2_state.is_fully_finished());
    assert!(
        v2_state
            .state(1)
            .expect("subtask 1 reported finished")
            .is_finished()
    );
    assert!(v2_state.state(0).is_none());
    assert!(v2_state.state(2).is_none());
}

struct PanicTask;

impl CheckpointTask for PanicTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        ExecutionAttemptId::new(0, 0)
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(TestVertex)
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

    fn trigger_checkpoint(&self, _checkpoint_id: i64, _timestamp: i64) -> CompletableFuture<()> {
        panic!("trigger panic")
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

struct PanicPlan {
    task: Arc<PanicTask>,
}

impl koral_runtime::checkpoint::FinishedTaskStateProvider for PanicPlan {}

impl CheckpointPlan for PanicPlan {
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>> {
        vec![Arc::clone(&self.task) as Arc<dyn CheckpointTask>]
    }

    fn tasks_to_trigger(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks_to_wait_for()
    }

    fn tasks_to_commit(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks_to_wait_for()
    }
}

struct PanicPlanCalculator {
    task: Arc<PanicTask>,
}

impl CheckpointPlanCalculator for PanicPlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        CompletableFuture::completed(Arc::new(PanicPlan {
            task: Arc::clone(&self.task),
        }))
    }
}

#[allow(clippy::type_complexity)]
fn trigger_fixture(
    plan_calculator: Arc<dyn CheckpointPlanCalculator>,
    callback: Arc<RecordingCallback>,
) -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<TestTimer>,
    Arc<StandardCounter>,
) {
    trigger_fixture_with_executor(plan_calculator, callback, Arc::new(TestExecutor::new()))
}

fn trigger_fixture_with_executor(
    plan_calculator: Arc<dyn CheckpointPlanCalculator>,
    callback: Arc<RecordingCallback>,
    executor: Arc<TestExecutor>,
) -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<TestTimer>,
    Arc<StandardCounter>,
) {
    let (coordinator, executor, timer, counter, _manager) = trigger_fixture_with_cleaner(
        plan_calculator,
        callback,
        CheckpointsCleaner::new(),
        executor,
        Vec::new(),
    );
    (coordinator, executor, timer, counter)
}

#[allow(clippy::type_complexity)]
fn trigger_fixture_with_cleaner(
    plan_calculator: Arc<dyn CheckpointPlanCalculator>,
    callback: Arc<RecordingCallback>,
    cleaner: CheckpointsCleaner,
    executor: Arc<TestExecutor>,
    coordinators: Vec<Arc<dyn OperatorCoordinatorCheckpointContext>>,
) -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<TestTimer>,
    Arc<StandardCounter>,
    Arc<CheckpointFailureManager>,
) {
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_random_source(no_initial_delay)
        .set_checkpoint_interval(10)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(1)
        .set_tolerable_checkpoint_failure_number(0)
        .build();
    let counter = Arc::new(StandardCounter::new());
    let failure_manager = Arc::new(CheckpointFailureManager::new(
        0,
        Arc::clone(&callback) as Arc<dyn FailJobCallback>,
    ));
    let timer = Arc::new(TestTimer::new());
    let clock = TestProcessingTimeService::with_current_time(0).get_clock();
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            configuration,
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::clone(&counter) as Arc<dyn CheckpointIdCounter>,
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            cleaner,
            Arc::clone(&failure_manager),
            plan_calculator,
            clock,
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
            coordinators,
        )
        .expect("the coordinator is constructed"),
    );
    (coordinator, executor, timer, counter, failure_manager)
}

// Alias for the standalone counter to keep the fixture tuple readable.
type StandardCounter = StandaloneCheckpointIdCounter;

fn recording_callback() -> Arc<RecordingCallback> {
    Arc::new(RecordingCallback {
        failures: Mutex::new(Vec::new()),
        coordinator: Mutex::new(None),
        observed_pending: Mutex::new(None),
    })
}

#[test]
fn a_queued_request_runs_after_a_trigger_failure() {
    let calculator = Arc::new(ControlledPlanCalculator::new(2));
    let callback = recording_callback();
    let (coordinator, executor, _timer, _counter) = trigger_fixture(
        Arc::clone(&calculator) as Arc<dyn CheckpointPlanCalculator>,
        callback,
    );
    let first = coordinator.trigger_checkpoint(false);
    let second = coordinator.trigger_checkpoint(false);
    assert!(!first.is_done() && !second.is_done());
    // Fail the first plan with a typed reason; the queued manual request pumps.
    calculator
        .future(0)
        .complete_checkpoint_failure(CheckpointException::new(
            CheckpointFailureReason::NotAllRequiredTasksRunning,
        ));
    assert!(first.get().is_err());
    // The second request now owns the plan; complete it and create the pending checkpoint.
    calculator.future(1).complete(Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    }) as Arc<dyn CheckpointPlan>);
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);
    assert!(!second.is_done());
}

#[test]
fn a_queued_request_runs_after_an_abort() {
    let calculator = Arc::new(ControlledPlanCalculator::new(2));
    let (coordinator, executor, timer, _counter) = trigger_fixture(
        Arc::clone(&calculator) as Arc<dyn CheckpointPlanCalculator>,
        recording_callback(),
    );
    let first = coordinator.trigger_checkpoint(false);
    calculator.future(0).complete(Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    }) as Arc<dyn CheckpointPlan>);
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);
    let second = coordinator.trigger_checkpoint(false);
    assert!(!second.is_done());
    let scheduled_before = timer.scheduled_delays().len();
    coordinator.abort_pending_checkpoints(CheckpointException::new(
        CheckpointFailureReason::CheckpointDeclined,
    ));
    executor.run_all();
    // As in Flink, the abort post-cleanup pumps the queued manual request on the
    // timer, with no delay, not on the coordinator executor.
    assert_eq!(
        timer.scheduled_delays()[scheduled_before..],
        [Duration::ZERO]
    );
    assert_eq!(executor.pending(), 0);
    timer.fire_all();
    executor.run_all();
    assert!(first.get().is_err());
    calculator.future(1).complete(Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    }) as Arc<dyn CheckpointPlan>);
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);
}

#[test]
fn shutdown_between_pre_check_and_registration_registers_nothing() {
    let calculator = Arc::new(ControlledPlanCalculator::new(1));
    let (coordinator, executor, _timer, _counter) = trigger_fixture(
        Arc::clone(&calculator) as Arc<dyn CheckpointPlanCalculator>,
        recording_callback(),
    );
    let future = coordinator.trigger_checkpoint(false);
    coordinator.shutdown();
    calculator.future(0).complete(Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    }) as Arc<dyn CheckpointPlan>);
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
    assert!(
        future
            .get()
            .expect_err("the checkpoint was shut down")
            .to_string()
            .contains("CheckpointCoordinator shutdown.")
    );
}

#[test]
fn a_task_trigger_panic_fails_the_request_and_clears_the_pending_checkpoint() {
    let (coordinator, executor, _timer, _counter) = trigger_fixture(
        Arc::new(PanicPlanCalculator {
            task: Arc::new(PanicTask),
        }),
        recording_callback(),
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let error = future.get().expect_err("the panic fails the request");
    assert!(error.to_string().contains("Trigger checkpoint failure."));
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
    // The panic path reset is_triggering, so a retry is accepted.
    let retry = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert!(retry.get().is_err());
}

/// The panic path of a trigger failure follows the same order as Flink's
/// `onTriggerFailure`: the coordinators' current triggering is aborted first, then the
/// pending checkpoint.
#[test]
fn a_task_trigger_panic_aborts_the_current_triggering_before_the_pending_checkpoint() {
    let context = RecordingCoordinatorContext::new(OperatorId::new(1));
    let (coordinator, executor, _timer, _counter, _manager) = trigger_fixture_with_cleaner(
        Arc::new(PanicPlanCalculator {
            task: Arc::new(PanicTask),
        }),
        recording_callback(),
        CheckpointsCleaner::new(),
        Arc::new(TestExecutor::new()),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert!(future.get().is_err());
    assert_eq!(
        *context.order.lock().unwrap(),
        vec!["abort_current", "aborted"]
    );
}

#[test]
fn a_panic_while_aborting_the_trigger_still_resets_the_triggering_flag() {
    let cleaner = CheckpointsCleaner::new();
    let (coordinator, executor, _timer, _counter, _manager) = trigger_fixture_with_cleaner(
        Arc::new(PanicPlanCalculator {
            task: Arc::new(PanicTask),
        }),
        recording_callback(),
        cleaner.clone(),
        Arc::new(TestExecutor::new()),
        Vec::new(),
    );
    // The task trigger panics first; closing the cleaner makes the abort's
    // dispose panic too, so only the abort-panic arm can reset the flag.
    let _ = cleaner.close_async();
    let future = coordinator.trigger_checkpoint(false);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        executor.run_all();
    }));
    assert!(panic.is_err(), "the abort panic is resumed");
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
    assert!(
        future.get().is_err(),
        "the request future is completed before the panic resumes"
    );
    // The reset and queue pump are the finally-equivalent: a retry is accepted
    // and reaches the same abort panic instead of being queued behind a stuck
    // is_triggering flag.
    let retry = coordinator.trigger_checkpoint(false);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        executor.run_all();
    }));
    assert!(panic.is_err(), "the retry is accepted and aborts again");
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
    assert!(retry.get().is_err());
}

#[test]
fn a_plan_failure_keeps_its_typed_reason() {
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(PlanContext {
        executor: Arc::clone(&executor),
    });
    let task = Arc::new(StateTask {
        state: ExecutionState::Created,
    });
    let calculator = Arc::new(
        koral_runtime::checkpoint::DefaultCheckpointPlanCalculator::new(
            JOB_ID,
            context,
            vec![Arc::new(StateVertex { task }) as Arc<dyn CheckpointJobVertex>],
        ),
    );
    let (coordinator, executor, _timer, _counter) = trigger_fixture_with_executor(
        calculator as Arc<dyn CheckpointPlanCalculator>,
        recording_callback(),
        Arc::clone(&executor),
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let error = future.get().expect_err("the plan fails");
    assert!(
        error
            .to_string()
            .contains("Failure reason: Not all required tasks are currently running.")
    );
}

// --- scheduler race, expiry and failure coverage --------------------------

struct GateTimer {
    tasks: Mutex<Vec<Box<dyn FnOnce() + Send + 'static>>>,
    delays: Mutex<Vec<Duration>>,
    block_next: AtomicBool,
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    gate_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
}

impl GateTimer {
    fn new() -> Self {
        Self {
            tasks: Mutex::new(Vec::new()),
            delays: Mutex::new(Vec::new()),
            block_next: AtomicBool::new(false),
            entered: Mutex::new(None),
            gate: Mutex::new(None),
            gate_tx: Mutex::new(None),
        }
    }

    fn block_next_schedule(&self) -> std::sync::mpsc::Receiver<()> {
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (gate_tx, gate_rx) = std::sync::mpsc::channel();
        *self.entered.lock().unwrap() = Some(entered_tx);
        *self.gate.lock().unwrap() = Some(gate_rx);
        *self.gate_tx.lock().unwrap() = Some(gate_tx);
        self.block_next.store(true, Ordering::SeqCst);
        entered_rx
    }

    fn release(&self) {
        if let Some(gate_tx) = self.gate_tx.lock().unwrap().take() {
            let _ = gate_tx.send(());
        }
        let _ = self.gate.lock().unwrap().take();
    }

    fn fire_next(&self) -> bool {
        let task = {
            let mut tasks = self.tasks.lock().unwrap();
            if tasks.is_empty() {
                return false;
            }
            tasks.remove(0)
        };
        task();
        true
    }
}

impl koral_runtime::coordination::Timer for GateTimer {
    fn schedule_once(&self, delay: Duration, task: Box<dyn FnOnce() + Send + 'static>) {
        self.delays.lock().unwrap().push(delay);
        if self.block_next.swap(false, Ordering::SeqCst) {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                let _ = entered.send(());
            }
            if let Some(gate) = self.gate.lock().unwrap().take() {
                let _ = gate.recv();
            }
        }
        self.tasks.lock().unwrap().push(task);
    }
}

#[allow(clippy::type_complexity)]
fn gate_fixture() -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<GateTimer>,
) {
    gate_fixture_with_pause(0)
}

#[allow(clippy::type_complexity)]
fn gate_fixture_with_pause(
    min_pause: i64,
) -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<GateTimer>,
) {
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_random_source(no_initial_delay)
        .set_checkpoint_interval(10)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(1)
        .set_min_pause_between_checkpoints(min_pause)
        .set_tolerable_checkpoint_failure_number(0)
        .build();
    let executor = Arc::new(TestExecutor::new());
    let timer = Arc::new(GateTimer::new());
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            configuration,
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(
                0,
                recording_callback() as Arc<dyn FailJobCallback>,
            )),
            Arc::new(TestPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
            Vec::new(),
        )
        .expect("the coordinator is constructed"),
    );
    (coordinator, executor, timer)
}

#[test]
fn a_fire_racing_stop_cannot_rearm_the_scheduler() {
    let (coordinator, _executor, timer) = gate_fixture();
    coordinator.start_checkpoint_scheduler();
    let entered = timer.block_next_schedule();
    let timer_for_fire = Arc::clone(&timer);
    let fire = std::thread::spawn(move || {
        timer_for_fire.fire_next();
    });
    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("the fire reaches the re-arm");

    let (stop_started_tx, stop_started_rx) = std::sync::mpsc::channel();
    let (stop_done_tx, stop_done_rx) = std::sync::mpsc::channel();
    let coordinator_for_stop = Arc::clone(&coordinator);
    let stop = std::thread::spawn(move || {
        stop_started_tx.send(()).expect("the test waits");
        coordinator_for_stop.stop_checkpoint_scheduler();
        stop_done_tx.send(()).expect("the test waits");
    });
    stop_started_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("the stop thread started");
    // The op lock is held across the re-arm, so stop cannot complete. The
    // started handshake removes the thread-start race; the generous bound keeps
    // a descheduled worker from turning the negative wait into a false pass.
    assert!(
        stop_done_rx
            .recv_timeout(Duration::from_millis(500))
            .is_err()
    );
    timer.release();
    fire.join().expect("the fire thread finishes");
    stop_done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("stop completes after the re-arm");
    stop.join().expect("the stop thread finishes");
    assert!(!coordinator.is_periodic_checkpointing_started());
    assert!(!coordinator.is_current_periodic_trigger_available());
}

#[test]
fn a_checkpoint_expires_when_the_canceller_fires() {
    let fixture = fixture();
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 1);
    assert!(fixture.timer.fire_next(), "the canceller is scheduled");
    let error = future.get().expect_err("the checkpoint expires");
    assert!(
        error
            .to_string()
            .contains("Checkpoint expired before completing.")
    );
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
}

struct FailingTriggerTask;

impl CheckpointTask for FailingTriggerTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        ExecutionAttemptId::new(0, 0)
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(TestVertex)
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

    fn trigger_checkpoint(&self, _checkpoint_id: i64, _timestamp: i64) -> CompletableFuture<()> {
        let future = CompletableFuture::new();
        future.complete_exceptionally("rejected");
        future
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

struct FailingTriggerPlan;

impl koral_runtime::checkpoint::FinishedTaskStateProvider for FailingTriggerPlan {}

impl CheckpointPlan for FailingTriggerPlan {
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>> {
        vec![Arc::new(FailingTriggerTask)]
    }

    fn tasks_to_trigger(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks_to_wait_for()
    }

    fn tasks_to_commit(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks_to_wait_for()
    }
}

struct FailingTriggerPlanCalculator;

impl CheckpointPlanCalculator for FailingTriggerPlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        CompletableFuture::completed(Arc::new(FailingTriggerPlan))
    }
}

#[test]
fn a_rejected_task_trigger_aborts_the_pending_checkpoint() {
    let (coordinator, executor, _timer, _counter) =
        trigger_fixture(Arc::new(FailingTriggerPlanCalculator), recording_callback());
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let error = future.get().expect_err("the trigger is rejected");
    assert!(error.to_string().contains("Trigger checkpoint failure."));
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
}

struct FailingCounter;

impl CheckpointIdCounter for FailingCounter {
    fn start(&self) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }

    fn shutdown(&self, _job_status: JobStatus) -> CompletableFuture<()> {
        CompletableFuture::completed(())
    }

    fn get_and_increment(&self) -> Result<i64, koral_connector_api::SourceError> {
        Err(Box::new(std::io::Error::other("counter failed")))
    }

    fn get(&self) -> i64 {
        0
    }

    fn set_count(&self, _new_count: i64) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }
}

#[test]
fn a_counter_failure_maps_to_the_io_exception_reason() {
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_random_source(no_initial_delay)
        .set_checkpoint_interval(10)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(1)
        .set_tolerable_checkpoint_failure_number(0)
        .build();
    let executor = Arc::new(TestExecutor::new());
    let timer = Arc::new(TestTimer::new());
    let callback = recording_callback();
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            configuration,
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::new(FailingCounter),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(
                0,
                Arc::clone(&callback) as Arc<dyn FailJobCallback>,
            )),
            Arc::new(TestPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
            Vec::new(),
        )
        .expect("the coordinator is constructed"),
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let error = future.get().expect_err("the counter fails");
    assert!(
        error.to_string().contains(
            "An Exception occurred while triggering the checkpoint. IO-problem detected."
        )
    );
    assert_eq!(callback.failures.lock().unwrap().len(), 1);
    // The flag was reset, so a later trigger can start again.
    let retry = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert!(retry.get().is_err());
}

#[test]
fn double_start_restarts_without_panicking() {
    let fixture = fixture();
    fixture.coordinator.start_checkpoint_scheduler();
    fixture.coordinator.start_checkpoint_scheduler();
    assert!(fixture.coordinator.is_periodic_checkpointing_started());
    assert_eq!(
        fixture.timer.scheduled_delays(),
        vec![Duration::from_millis(0), Duration::from_millis(0)]
    );
}

#[test]
fn a_manual_trigger_works_with_the_interval_disabled() {
    let (coordinator, executor, _timer, _counter) = {
        let configuration = CheckpointCoordinatorConfiguration::builder()
            .set_random_source(no_initial_delay)
            .set_checkpoint_interval(koral_runtime::checkpoint::value::DISABLED_CHECKPOINT_INTERVAL)
            .set_checkpoint_timeout(10)
            .set_max_concurrent_checkpoints(1)
            .build();
        let executor = Arc::new(TestExecutor::new());
        let timer = Arc::new(TestTimer::new());
        let plan = Arc::new(TestPlan {
            tasks: vec![Arc::new(TestTask {
                vertex: Arc::new(TestVertex),
                triggered: Arc::new(Mutex::new(Vec::new())),
            })],
        });
        let coordinator = Arc::new(
            CheckpointCoordinator::new(
                JOB_ID,
                configuration,
                Arc::new(JobManagerCheckpointStorage::new()),
                Arc::new(StandaloneCompletedCheckpointStore::new(10)),
                Arc::new(StandaloneCheckpointIdCounter::new()),
                Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
                CheckpointsCleaner::new(),
                Arc::new(CheckpointFailureManager::new(
                    0,
                    recording_callback() as Arc<dyn FailJobCallback>,
                )),
                Arc::new(TestPlanCalculator { plan }),
                TestProcessingTimeService::with_current_time(0).get_clock(),
                Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
                Vec::new(),
            )
            .expect("the coordinator is constructed"),
        );
        (coordinator, executor, timer, ())
    };
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);
    assert!(!future.is_done());
}

// --- allocation order, storage failure and clock advancement --------------

struct OrderSink {
    order: Mutex<Vec<&'static str>>,
    base_locations: AtomicUsize,
    panic_location: AtomicBool,
}

struct OrderCounter {
    sink: Arc<OrderSink>,
}

impl CheckpointIdCounter for OrderCounter {
    fn start(&self) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }
    fn shutdown(&self, _job_status: JobStatus) -> CompletableFuture<()> {
        CompletableFuture::completed(())
    }
    fn get_and_increment(&self) -> Result<i64, koral_connector_api::SourceError> {
        self.sink.order.lock().unwrap().push("id");
        Ok(1)
    }
    fn get(&self) -> i64 {
        1
    }
    fn set_count(&self, _new_count: i64) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }
}

struct OrderStorage {
    sink: Arc<OrderSink>,
    fail_location: bool,
}

impl koral_runtime::state::CheckpointStorage for OrderStorage {
    fn resolve_checkpoint(
        &self,
        _external_pointer: &str,
    ) -> std::io::Result<Box<dyn koral_runtime::state::CompletedCheckpointStorageLocation>> {
        Err(std::io::Error::other("not used"))
    }

    fn create_checkpoint_storage(
        &self,
        _job_id: JobId,
    ) -> std::io::Result<Arc<dyn koral_runtime::state::CheckpointStorageAccess>> {
        Ok(Arc::new(OrderStorageAccess {
            sink: Arc::clone(&self.sink),
            fail_location: self.fail_location,
        }))
    }
}

struct OrderStorageAccess {
    sink: Arc<OrderSink>,
    fail_location: bool,
}

impl koral_runtime::state::CheckpointStorageAccess for OrderStorageAccess {
    fn supports_highly_available_storage(&self) -> bool {
        false
    }
    fn has_default_savepoint_location(&self) -> bool {
        false
    }
    fn initialize_base_locations_for_checkpoint(&self) -> std::io::Result<()> {
        self.sink.base_locations.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn initialize_location_for_checkpoint(
        &self,
        _checkpoint_id: i64,
    ) -> std::io::Result<Box<dyn koral_runtime::state::CheckpointStorageLocation>> {
        self.sink.order.lock().unwrap().push("location");
        if self.sink.panic_location.load(Ordering::SeqCst) {
            panic!("location panic");
        }
        if self.fail_location {
            return Err(std::io::Error::other("location failed"));
        }
        Err(std::io::Error::other("not used by this test"))
    }
    fn create_task_owned_state_stream(
        &self,
    ) -> std::io::Result<Box<dyn koral_runtime::state::CheckpointStateOutputStream>> {
        Err(std::io::Error::other("not used"))
    }
    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> std::io::Result<Box<dyn koral_runtime::state::CompletedCheckpointStorageLocation>> {
        Err(std::io::Error::other("not used"))
    }
}

fn order_fixture(
    fail_location: bool,
) -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<OrderSink>,
) {
    order_fixture_with_failure(
        fail_location,
        recording_callback() as Arc<dyn FailJobCallback>,
    )
}

fn order_fixture_with_failure(
    fail_location: bool,
    failure: Arc<dyn FailJobCallback>,
) -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<OrderSink>,
) {
    order_fixture_with_coordinators(fail_location, failure, Vec::new())
}

fn order_fixture_with_coordinators(
    fail_location: bool,
    failure: Arc<dyn FailJobCallback>,
    operator_coordinators: Vec<Arc<dyn OperatorCoordinatorCheckpointContext>>,
) -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<OrderSink>,
) {
    order_fixture_with_interval(fail_location, failure, operator_coordinators, 10)
}

fn order_fixture_with_interval(
    fail_location: bool,
    failure: Arc<dyn FailJobCallback>,
    operator_coordinators: Vec<Arc<dyn OperatorCoordinatorCheckpointContext>>,
    checkpoint_interval: i64,
) -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<OrderSink>,
) {
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_random_source(no_initial_delay)
        .set_checkpoint_interval(checkpoint_interval)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(1)
        .set_tolerable_checkpoint_failure_number(0)
        .build();
    let sink = Arc::new(OrderSink {
        order: Mutex::new(Vec::new()),
        base_locations: AtomicUsize::new(0),
        panic_location: AtomicBool::new(false),
    });
    let executor = Arc::new(TestExecutor::new());
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            configuration,
            Arc::new(OrderStorage {
                sink: Arc::clone(&sink),
                fail_location,
            }),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::new(OrderCounter {
                sink: Arc::clone(&sink),
            }),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, failure)),
            Arc::new(TestPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
            operator_coordinators,
        )
        .expect("the coordinator is constructed"),
    );
    (coordinator, executor, sink)
}

#[test]
fn the_checkpoint_id_is_allocated_before_the_storage_location() {
    let (coordinator, executor, sink) = order_fixture(false);
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert_eq!(*sink.order.lock().unwrap(), vec!["id", "location"]);
    assert!(
        future.get().is_err(),
        "the test location cannot serve the checkpoint"
    );
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
}

#[test]
fn a_storage_failure_maps_to_the_io_exception_reason() {
    let (coordinator, executor, _sink) = order_fixture(true);
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let error = future.get().expect_err("the location fails");
    assert!(
        error.to_string().contains(
            "An Exception occurred while triggering the checkpoint. IO-problem detected."
        )
    );
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
}

/// With periodic checkpointing disabled the constructor does not initialise the base
/// locations; the first checkpoint that is triggered does, once.
#[test]
fn base_locations_are_initialised_lazily_by_the_first_trigger() {
    let (coordinator, executor, sink) = order_fixture_with_interval(
        false,
        recording_callback() as Arc<dyn FailJobCallback>,
        Vec::new(),
        koral_runtime::checkpoint::value::DISABLED_CHECKPOINT_INTERVAL,
    );
    assert_eq!(sink.base_locations.load(Ordering::SeqCst), 0);
    for _ in 0..2 {
        let _ = coordinator.trigger_checkpoint(false);
        executor.run_all();
    }
    assert_eq!(sink.base_locations.load(Ordering::SeqCst), 1);
}

/// With periodic checkpointing enabled the constructor initialises them, and a trigger
/// does not repeat it.
#[test]
fn base_locations_initialised_by_the_constructor_are_not_repeated() {
    let (coordinator, executor, sink) = order_fixture(false);
    assert_eq!(sink.base_locations.load(Ordering::SeqCst), 1);
    let _ = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert_eq!(sink.base_locations.load(Ordering::SeqCst), 1);
}

/// Flink registers the pending checkpoint before it initialises the storage location,
/// so a location failure aborts a registered checkpoint: the operator coordinators
/// are told the checkpoint id was aborted.
#[test]
fn a_location_failure_aborts_the_already_registered_pending_checkpoint() {
    let context = RecordingCoordinatorContext::new(OperatorId::new(1));
    let callback = recording_callback();
    let (coordinator, executor, sink) = order_fixture_with_coordinators(
        true,
        Arc::clone(&callback) as Arc<dyn FailJobCallback>,
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert_eq!(*sink.order.lock().unwrap(), vec!["id", "location"]);
    let error = future.get().expect_err("the location fails");
    assert!(error.to_string().contains("IO-problem detected"), "{error}");
    assert_eq!(*context.aborted.lock().unwrap(), vec![1]);
    // Flink's `onTriggerFailure` aborts the coordinators' current triggering first,
    // then the pending checkpoint, once each.
    assert_eq!(
        *context.order.lock().unwrap(),
        vec!["abort_current", "aborted"]
    );
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
    // The abort reports the failure to the failure manager under the checkpoint id,
    // and the trigger failure that follows does not report it a second time (with
    // no tolerated failures, each report fails the job once).
    assert_eq!(callback.failures.lock().unwrap().len(), 1);
}

/// A panic while the trigger registers its checkpoint follows Flink's order too: the
/// coordinators' current triggering is aborted first, then the registered checkpoint.
#[test]
fn a_panic_during_the_trigger_aborts_the_current_triggering_before_the_pending_checkpoint() {
    let context = RecordingCoordinatorContext::new(OperatorId::new(1));
    let (coordinator, executor, sink) = order_fixture_with_coordinators(
        false,
        recording_callback() as Arc<dyn FailJobCallback>,
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    sink.panic_location.store(true, Ordering::SeqCst);
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert!(future.get().is_err());
    assert_eq!(*context.aborted.lock().unwrap(), vec![1]);
    assert_eq!(
        *context.order.lock().unwrap(),
        vec!["abort_current", "aborted"]
    );
}

#[test]
fn the_next_interval_is_scheduled_from_the_advanced_clock() {
    let service = TestProcessingTimeService::with_current_time(0);
    let timer = Arc::new(TestTimer::new());
    let executor = Arc::new(TestExecutor::new());
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            CheckpointCoordinatorConfiguration::builder()
                .set_random_source(no_initial_delay)
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .build(),
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, recording_callback())),
            Arc::new(TestPlanCalculator { plan }),
            service.get_clock(),
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
            Vec::new(),
        )
        .expect("the coordinator is constructed"),
    );
    coordinator.start_checkpoint_scheduler();
    service.set_current_time(5);
    assert!(timer.fire_next());
    assert_eq!(
        timer.scheduled_delays(),
        vec![Duration::from_millis(0), Duration::from_millis(5)],
        "the next delay is next-trigger minus the advanced clock"
    );
}

#[test]
fn a_restarted_scheduler_waits_for_the_minimum_pause() {
    let (coordinator, _, _, timer, _) = coordinator_with_failure(
        Arc::new(StandaloneCheckpointIdCounter::new()),
        recording_callback() as Arc<dyn FailJobCallback>,
        10,
        10,
    );
    coordinator.start_checkpoint_scheduler();
    coordinator.start_checkpoint_scheduler();
    assert_eq!(
        timer.scheduled_delays(),
        vec![Duration::from_millis(0), Duration::from_millis(10)]
    );
}

#[test]
fn a_minimum_pause_reschedule_racing_stop_cannot_rearm() {
    let (coordinator, _executor, timer) = gate_fixture_with_pause(10);
    coordinator.start_checkpoint_scheduler();
    let entered = timer.block_next_schedule();
    let coordinator_for_trigger = Arc::clone(&coordinator);
    let trigger = std::thread::spawn(move || {
        let future = coordinator_for_trigger.trigger_checkpoint(true);
        let _ = future.get();
    });
    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("the reschedule reaches the timer");

    let (stop_started_tx, stop_started_rx) = std::sync::mpsc::channel();
    let (stop_done_tx, stop_done_rx) = std::sync::mpsc::channel();
    let coordinator_for_stop = Arc::clone(&coordinator);
    let stop = std::thread::spawn(move || {
        stop_started_tx.send(()).expect("the test waits");
        coordinator_for_stop.stop_checkpoint_scheduler();
        stop_done_tx.send(()).expect("the test waits");
    });
    stop_started_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("the stop thread started");
    // finish() holds the op lock, so stop cannot complete during the re-arm.
    // The started handshake removes the thread-start race; the generous bound
    // keeps a descheduled worker from turning the negative wait into a false
    // pass.
    assert!(
        stop_done_rx
            .recv_timeout(Duration::from_millis(500))
            .is_err()
    );
    timer.release();
    trigger.join().expect("the trigger thread finishes");
    stop_done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("stop completes after the re-arm");
    stop.join().expect("the stop thread finishes");
    assert!(!coordinator.is_periodic_checkpointing_started());
    assert!(!coordinator.is_current_periodic_trigger_available());
}

#[test]
fn a_successful_dispatch_pumps_a_request_queued_behind_it() {
    let calculator = Arc::new(ControlledPlanCalculator::new(2));
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_random_source(no_initial_delay)
        .set_checkpoint_interval(10)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(2)
        .build();
    let executor = Arc::new(TestExecutor::new());
    let plan_for = |triggered: Arc<Mutex<Vec<(i64, i64)>>>| {
        Arc::new(TestPlan {
            tasks: vec![Arc::new(TestTask {
                vertex: Arc::new(TestVertex),
                triggered,
            })],
        }) as Arc<dyn CheckpointPlan>
    };
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            configuration,
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, recording_callback())),
            Arc::clone(&calculator) as Arc<dyn CheckpointPlanCalculator>,
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
            Vec::new(),
        )
        .expect("the coordinator is constructed"),
    );
    let first = coordinator.trigger_checkpoint(false);
    let second = coordinator.trigger_checkpoint(false);
    assert!(!first.is_done() && !second.is_done());
    calculator
        .future(0)
        .complete(plan_for(Arc::new(Mutex::new(Vec::new()))));
    executor.run_all();
    // The success pump starts the queued request; its plan is still pending.
    calculator
        .future(1)
        .complete(plan_for(Arc::new(Mutex::new(Vec::new()))));
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 2);
}

#[test]
fn a_panicking_failure_callback_still_resets_the_triggering_flag() {
    let (coordinator, executor, _sink) =
        order_fixture_with_failure(true, Arc::new(PanickingCallback));
    let future = coordinator.trigger_checkpoint(false);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        executor.run_all();
    }));
    assert!(outcome.is_err(), "the failure callback panic is resumed");
    assert!(future.get().is_err());
    // The flag was reset in the finally-equivalent, so a retry is accepted.
    let retry = coordinator.trigger_checkpoint(false);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        executor.run_all();
    }));
    assert!(outcome.is_err());
    assert!(retry.get().is_err());
}

#[test]
fn a_minimum_pause_reschedule_does_not_arm_when_the_scheduler_is_stopped() {
    let (coordinator, _, _, timer, _) = coordinator_with_failure(
        Arc::new(StandaloneCheckpointIdCounter::new()),
        recording_callback() as Arc<dyn FailJobCallback>,
        10,
        10,
    );
    let future = coordinator.trigger_checkpoint(true);
    assert!(future.get().is_err());
    assert_eq!(
        timer.scheduled_delays(),
        Vec::<Duration>::new(),
        "a stopped scheduler must not re-arm from the decider callback"
    );
    assert!(!coordinator.is_current_periodic_trigger_available());
}

// --- acknowledgement, decline and completion -----------------------------

struct AckVertex {
    operator_id: OperatorId,
}

impl CheckpointJobVertex for AckVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        JobVertexId::new_random()
    }

    fn name(&self) -> &str {
        "ack"
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        vec![self.operator_id]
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

struct AckTask {
    attempt: ExecutionAttemptId,
    operator_id: OperatorId,
    completed: Arc<Mutex<Vec<(i64, i64, i64)>>>,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl AckTask {
    fn attempt(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn operator_id(&self) -> OperatorId {
        self.operator_id
    }
}

impl CheckpointTask for AckTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(AckVertex {
            operator_id: self.operator_id,
        })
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

    fn trigger_checkpoint(&self, _checkpoint_id: i64, _timestamp: i64) -> CompletableFuture<()> {
        CompletableFuture::completed(())
    }

    fn set_initial_state(&self, _restore: JobManagerTaskRestore) {}

    fn notify_checkpoint_complete(
        &self,
        checkpoint_id: i64,
        timestamp: i64,
        last_subsumed_checkpoint_id: i64,
    ) {
        self.completed.lock().unwrap().push((
            checkpoint_id,
            timestamp,
            last_subsumed_checkpoint_id,
        ));
        self.events.lock().unwrap().push("notify");
    }
}

struct DynamicPlan {
    tasks: Vec<Arc<dyn CheckpointTask>>,
}

impl koral_runtime::checkpoint::FinishedTaskStateProvider for DynamicPlan {}

impl CheckpointPlan for DynamicPlan {
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks.clone()
    }

    fn tasks_to_trigger(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks.clone()
    }

    fn tasks_to_commit(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks.clone()
    }
}

struct DynamicPlanCalculator {
    plan: Arc<DynamicPlan>,
}

impl CheckpointPlanCalculator for DynamicPlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        CompletableFuture::completed(Arc::clone(&self.plan) as Arc<dyn CheckpointPlan>)
    }
}

struct CompletionFixture {
    coordinator: Arc<CheckpointCoordinator>,
    executor: Arc<TestExecutor>,
    timer: Arc<TestTimer>,
    cleaner: CheckpointsCleaner,
    tasks: Vec<Arc<AckTask>>,
    completed: Arc<Mutex<Vec<(i64, i64, i64)>>>,
    service: TestProcessingTimeService,
    callback: Arc<RecordingCallback>,
}

impl CompletionFixture {
    fn only_pending_id(&self) -> i64 {
        *self
            .coordinator
            .get_pending_checkpoints()
            .keys()
            .next()
            .expect("one pending checkpoint")
    }

    fn acknowledge(
        &self,
        checkpoint_id: i64,
        task: &AckTask,
        state_byte: u8,
    ) -> Result<bool, CheckpointException> {
        let snapshot = TaskStateSnapshot::new()
            .with_state(task.operator_id(), operator_subtask_state(vec![state_byte]));
        self.coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new_with_subtask_state(
                JOB_ID,
                checkpoint_id,
                task.attempt(),
                snapshot,
            ))
    }
}

fn completion_fixture(task_count: usize, max_concurrent: i32) -> CompletionFixture {
    completion_fixture_full(
        Arc::new(StandaloneCompletedCheckpointStore::new(10)),
        Arc::new(JobManagerCheckpointStorage::new()),
        task_count,
        max_concurrent,
        0,
        Arc::new(Mutex::new(Vec::new())),
    )
}

fn completion_fixture_with_store(
    store: Arc<dyn CompletedCheckpointStore>,
    task_count: usize,
    max_concurrent: i32,
    tolerable_failures: i32,
) -> CompletionFixture {
    completion_fixture_full(
        store,
        Arc::new(JobManagerCheckpointStorage::new()),
        task_count,
        max_concurrent,
        tolerable_failures,
        Arc::new(Mutex::new(Vec::new())),
    )
}

fn completion_fixture_with_storage(
    store: Arc<dyn CompletedCheckpointStore>,
    storage: Arc<dyn CheckpointStorage>,
    task_count: usize,
    tolerable_failures: i32,
) -> CompletionFixture {
    completion_fixture_full(
        store,
        storage,
        task_count,
        1,
        tolerable_failures,
        Arc::new(Mutex::new(Vec::new())),
    )
}

fn completion_fixture_full(
    store: Arc<dyn CompletedCheckpointStore>,
    storage: Arc<dyn CheckpointStorage>,
    task_count: usize,
    max_concurrent: i32,
    tolerable_failures: i32,
    events: Arc<Mutex<Vec<&'static str>>>,
) -> CompletionFixture {
    completion_fixture_full_with_coordinators(
        store,
        storage,
        task_count,
        max_concurrent,
        tolerable_failures,
        events,
        Vec::new(),
    )
}

fn completion_fixture_full_with_coordinators(
    store: Arc<dyn CompletedCheckpointStore>,
    storage: Arc<dyn CheckpointStorage>,
    task_count: usize,
    max_concurrent: i32,
    tolerable_failures: i32,
    events: Arc<Mutex<Vec<&'static str>>>,
    coordinators: Vec<Arc<dyn OperatorCoordinatorCheckpointContext>>,
) -> CompletionFixture {
    let callback = recording_callback();
    let completed = Arc::new(Mutex::new(Vec::new()));
    let mut tasks = Vec::with_capacity(task_count);
    for index in 0..task_count {
        tasks.push(Arc::new(AckTask {
            attempt: ExecutionAttemptId::new(index, 0),
            operator_id: OperatorId::new(100 + index as u128),
            completed: Arc::clone(&completed),
            events: Arc::clone(&events),
        }));
    }
    let plan = Arc::new(DynamicPlan {
        tasks: tasks
            .iter()
            .map(|task| Arc::clone(task) as Arc<dyn CheckpointTask>)
            .collect(),
    });
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_random_source(no_initial_delay)
        .set_checkpoint_interval(10)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(max_concurrent)
        .set_tolerable_checkpoint_failure_number(tolerable_failures)
        .build();
    let executor = Arc::new(TestExecutor::new());
    let timer = Arc::new(TestTimer::new());
    let cleaner = CheckpointsCleaner::new();
    let service = TestProcessingTimeService::with_current_time(0);
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            configuration,
            storage,
            store,
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            cleaner.clone(),
            Arc::new(CheckpointFailureManager::new(
                tolerable_failures,
                Arc::clone(&callback) as Arc<dyn FailJobCallback>,
            )),
            Arc::new(DynamicPlanCalculator { plan }),
            service.get_clock(),
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
            coordinators,
        )
        .expect("the coordinator is constructed"),
    );
    CompletionFixture {
        coordinator,
        executor,
        timer,
        cleaner,
        tasks,
        completed,
        service,
        callback,
    }
}

fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
        })
        .unwrap_or_else(|| "non-string panic".to_owned())
}

#[test]
fn an_acknowledged_checkpoint_completes_and_notifies_the_committing_tasks() {
    let fixture = completion_fixture(1, 1);
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();
    let timestamp = fixture
        .coordinator
        .get_pending_checkpoint(checkpoint_id)
        .expect("the checkpoint is pending")
        .checkpoint_timestamp();

    assert!(
        fixture
            .acknowledge(checkpoint_id, &fixture.tasks[0], 3)
            .expect("the acknowledgement is accepted")
    );

    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    assert_eq!(
        fixture
            .coordinator
            .get_number_of_retained_successful_checkpoints(),
        1
    );
    let mut completed = fixture.coordinator.get_successful_checkpoints();
    let completed = completed.remove(0);
    assert_eq!(completed.checkpoint_id(), checkpoint_id);
    assert_eq!(
        subtask_state_bytes(
            &completed.operator_states()[&fixture.tasks[0].operator_id()].subtask_states()[&0]
        ),
        &[3]
    );
    assert_eq!(
        future
            .get()
            .expect("the checkpoint completed")
            .checkpoint_id(),
        checkpoint_id
    );
    assert_eq!(
        *fixture.completed.lock().unwrap(),
        vec![(checkpoint_id, timestamp, -1)]
    );
    assert!(fixture.callback.failures.lock().unwrap().is_empty());
}

#[test]
fn a_duplicate_acknowledgement_neither_advances_nor_completes_the_checkpoint() {
    let fixture = completion_fixture(2, 1);
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();

    assert!(
        fixture
            .acknowledge(checkpoint_id, &fixture.tasks[0], 1)
            .expect("the first acknowledgement is accepted")
    );
    let pending = fixture
        .coordinator
        .get_pending_checkpoint(checkpoint_id)
        .expect("the checkpoint is still pending");
    assert_eq!(pending.number_of_acknowledged_tasks(), 1);

    assert!(
        fixture
            .acknowledge(checkpoint_id, &fixture.tasks[0], 2)
            .expect("the duplicate acknowledgement is accepted")
    );
    assert_eq!(pending.number_of_acknowledged_tasks(), 1);
    assert_eq!(pending.number_of_non_acknowledged_tasks(), 1);
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 1);
    assert_eq!(
        fixture
            .coordinator
            .get_number_of_retained_successful_checkpoints(),
        0
    );

    assert!(
        fixture
            .acknowledge(checkpoint_id, &fixture.tasks[1], 3)
            .expect("the last acknowledgement is accepted")
    );
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    assert_eq!(
        future
            .get()
            .expect("the checkpoint completed")
            .checkpoint_id(),
        checkpoint_id
    );
    let mut completed = fixture.coordinator.get_successful_checkpoints();
    let completed = completed.remove(0);
    assert_eq!(
        subtask_state_bytes(
            &completed.operator_states()[&fixture.tasks[0].operator_id()].subtask_states()[&0]
        ),
        &[1],
        "the duplicate state is not written over the first one"
    );
    assert_eq!(fixture.completed.lock().unwrap().len(), 2);
}

#[test]
fn an_unknown_acknowledgement_is_ignored_and_a_late_expired_one_is_reported() {
    let fixture = completion_fixture(1, 1);
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();

    assert!(
        fixture
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                JOB_ID,
                checkpoint_id,
                ExecutionAttemptId::new(9, 9),
            ))
            .expect("the unknown acknowledgement is ignored")
    );
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 1);
    assert_eq!(
        fixture
            .coordinator
            .get_pending_checkpoint(checkpoint_id)
            .expect("the checkpoint is still pending")
            .number_of_non_acknowledged_tasks(),
        1
    );

    assert!(fixture.timer.fire_next(), "the checkpoint expires");
    assert!(future.get().is_err());
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);

    assert!(
        fixture
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                JOB_ID,
                checkpoint_id,
                fixture.tasks[0].attempt(),
            ))
            .expect("the late acknowledgement is accepted"),
        "a late acknowledgement for an expired checkpoint reports the known id"
    );
    assert!(
        !fixture
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                JOB_ID,
                checkpoint_id + 1,
                fixture.tasks[0].attempt(),
            ))
            .expect("the unknown acknowledgement is accepted")
    );
}

#[test]
fn a_decline_aborts_with_the_task_exception_and_unknown_declines_are_ignored() {
    let fixture = completion_fixture(1, 1);
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();
    let task = &fixture.tasks[0];

    fixture
        .coordinator
        .receive_decline_message(DeclineCheckpoint::new(
            JOB_ID,
            checkpoint_id + 1,
            task.attempt(),
            CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        ));
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 1);

    let exception = CheckpointException::new_with_message(
        "task says no",
        CheckpointFailureReason::CheckpointDeclined,
    );
    fixture
        .coordinator
        .receive_decline_message(DeclineCheckpoint::new(
            JOB_ID,
            checkpoint_id,
            task.attempt(),
            exception,
        ));

    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    match future.get().expect_err("the decline fails the request") {
        FutureError::CheckpointFailure(error) => {
            assert_eq!(
                error.checkpoint_failure_reason(),
                CheckpointFailureReason::CheckpointDeclined
            );
            assert!(error.to_string().contains("task says no"));
        }
        other => panic!("unexpected future error: {other:?}"),
    }
    assert_eq!(fixture.callback.failures.lock().unwrap().len(), 1);
}

#[test]
fn a_decline_for_another_job_panics() {
    let fixture = completion_fixture(1, 1);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        fixture
            .coordinator
            .receive_decline_message(DeclineCheckpoint::new(
                JobId::new(8),
                0,
                fixture.tasks[0].attempt(),
                CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
            ));
    }));
    let message = panic_text(outcome.expect_err("the wrong job is rejected"));
    assert!(message.contains("while this coordinator handles job"));
}

#[test]
fn an_acknowledgement_for_a_discarded_pending_checkpoint_panics() {
    let fixture = completion_fixture(1, 1);
    let task = Arc::clone(&fixture.tasks[0]);
    let pending = Arc::new(PendingCheckpoint::new(
        JOB_ID,
        7,
        0,
        Arc::new(DynamicPlan {
            tasks: vec![Arc::clone(&task) as Arc<dyn CheckpointTask>],
        }),
        Vec::new(),
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        CompletableFuture::new(),
    ));
    pending.abort_with_exception(
        &CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        &fixture.cleaner,
        Arc::new(|| {}),
        Arc::clone(&fixture.executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
    );
    fixture
        .coordinator
        .add_pending_checkpoint_for_testing(Arc::clone(&pending));

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        fixture
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(JOB_ID, 7, task.attempt()))
            .expect("the panicking acknowledgement returns nothing");
    }));
    let message = panic_text(outcome.expect_err("the discarded checkpoint panics"));
    assert!(message.contains("Received message for discarded but non-removed checkpoint 7"));
}

struct FailingStore {
    seen: Mutex<Option<Arc<CompletedCheckpoint>>>,
}

impl FailingStore {
    fn new() -> Self {
        Self {
            seen: Mutex::new(None),
        }
    }
}

impl CompletedCheckpointStore for FailingStore {
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        checkpoint: Arc<CompletedCheckpoint>,
        _checkpoints_cleaner: &CheckpointsCleaner,
        _post_cleanup: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>, koral_connector_api::SourceError> {
        *self.seen.lock().unwrap() = Some(checkpoint);
        Err(Box::new(std::io::Error::other("store says no")))
    }

    fn shutdown(
        &self,
        _job_status: JobStatus,
        _checkpoints_cleaner: &CheckpointsCleaner,
    ) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }

    fn get_all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        Vec::new()
    }

    fn get_number_of_retained_checkpoints(&self) -> usize {
        0
    }

    fn get_max_number_of_retained_checkpoints(&self) -> usize {
        1
    }
}

#[test]
fn a_store_failure_fails_the_request_and_reports_the_finalize_reason() {
    let store = Arc::new(FailingStore::new());
    let fixture = completion_fixture_with_store(
        Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
        1,
        1,
        0,
    );
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();

    let error = fixture
        .acknowledge(checkpoint_id, &fixture.tasks[0], 1)
        .expect_err("storing the completed checkpoint fails");
    assert_eq!(
        error.checkpoint_failure_reason(),
        CheckpointFailureReason::FinalizeCheckpointFailure
    );
    assert!(
        error
            .to_string()
            .contains("Could not complete the pending checkpoint")
    );
    assert!(error.to_string().contains("store says no"));

    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    match future.get().expect_err("the request fails") {
        FutureError::CheckpointFailure(error) => assert_eq!(
            error.checkpoint_failure_reason(),
            CheckpointFailureReason::FinalizeCheckpointFailure
        ),
        other => panic!("unexpected future error: {other:?}"),
    }
    assert_eq!(fixture.callback.failures.lock().unwrap().len(), 1);
    let seen = store
        .seen
        .lock()
        .unwrap()
        .clone()
        .expect("the completed checkpoint was offered to the store");
    assert!(
        seen.is_marked_as_discarded(),
        "a failed storing cleans the completed checkpoint"
    );
}

#[test]
fn a_completed_checkpoint_subsumes_older_pending_checkpoints() {
    let fixture = completion_fixture(1, 2);
    let first = fixture.coordinator.trigger_checkpoint(false);
    let second = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    fixture.executor.run_all();
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 2);
    let ids: Vec<i64> = fixture
        .coordinator
        .get_pending_checkpoints()
        .keys()
        .copied()
        .collect();
    let second_id = ids[1];

    assert!(
        fixture
            .acknowledge(second_id, &fixture.tasks[0], 2)
            .expect("the newer checkpoint completes")
    );

    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    assert_eq!(
        fixture
            .coordinator
            .get_number_of_retained_successful_checkpoints(),
        1
    );
    match first
        .get()
        .expect_err("the older pending checkpoint is subsumed")
    {
        FutureError::CheckpointFailure(error) => assert_eq!(
            error.checkpoint_failure_reason(),
            CheckpointFailureReason::CheckpointSubsumed
        ),
        other => panic!("unexpected future error: {other:?}"),
    }
    assert_eq!(
        second
            .get()
            .expect("the newer checkpoint completed")
            .checkpoint_id(),
        second_id
    );
    assert_eq!(
        *fixture.completed.lock().unwrap(),
        vec![(second_id, 0, -1)],
        "a subsumed pending checkpoint is not a completed-store subsumption"
    );
}

#[test]
fn a_completed_checkpoint_reports_the_store_subsumed_id_to_the_committing_tasks() {
    let fixture = completion_fixture_with_store(
        Arc::new(StandaloneCompletedCheckpointStore::new(1)),
        1,
        1,
        0,
    );

    let first = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let first_id = fixture.only_pending_id();
    assert!(
        fixture
            .acknowledge(first_id, &fixture.tasks[0], 1)
            .expect("the first checkpoint completes")
    );
    let first_completed = first.get().expect("the first checkpoint completed");

    let second = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let second_id = fixture.only_pending_id();
    assert!(
        fixture
            .acknowledge(second_id, &fixture.tasks[0], 2)
            .expect("the second checkpoint completes")
    );
    assert_eq!(
        second
            .get()
            .expect("the second checkpoint completed")
            .checkpoint_id(),
        second_id
    );
    assert_eq!(
        *fixture.completed.lock().unwrap(),
        vec![
            (first_id, first_completed.timestamp(), -1),
            (second_id, 0, first_id),
        ]
    );
}

// --- finalize failure, shutdown guards and completion bookkeeping --------

#[derive(Clone, Copy)]
enum MetadataFailure {
    Error,
    Panic,
}

struct FailingMetadataStorage {
    inner: JobManagerCheckpointStorage,
    failure: MetadataFailure,
}

impl FailingMetadataStorage {
    fn new(failure: MetadataFailure) -> Self {
        Self {
            inner: JobManagerCheckpointStorage::new(),
            failure,
        }
    }
}

impl CheckpointStorage for FailingMetadataStorage {
    fn resolve_checkpoint(
        &self,
        external_pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        self.inner.resolve_checkpoint(external_pointer)
    }

    fn create_checkpoint_storage(
        &self,
        job_id: JobId,
    ) -> std::io::Result<Arc<dyn CheckpointStorageAccess>> {
        let inner = self.inner.create_checkpoint_storage(job_id)?;
        Ok(Arc::new(FailingMetadataAccess {
            inner,
            failure: self.failure,
        }))
    }
}

struct FailingMetadataAccess {
    inner: Arc<dyn CheckpointStorageAccess>,
    failure: MetadataFailure,
}

impl CheckpointStorageAccess for FailingMetadataAccess {
    fn supports_highly_available_storage(&self) -> bool {
        self.inner.supports_highly_available_storage()
    }

    fn has_default_savepoint_location(&self) -> bool {
        self.inner.has_default_savepoint_location()
    }

    fn initialize_base_locations_for_checkpoint(&self) -> std::io::Result<()> {
        self.inner.initialize_base_locations_for_checkpoint()
    }

    fn initialize_location_for_checkpoint(
        &self,
        checkpoint_id: i64,
    ) -> std::io::Result<Box<dyn CheckpointStorageLocation>> {
        let inner = self
            .inner
            .initialize_location_for_checkpoint(checkpoint_id)?;
        Ok(Box::new(FailingMetadataLocation {
            inner,
            failure: self.failure,
        }))
    }

    fn create_task_owned_state_stream(
        &self,
    ) -> std::io::Result<Box<dyn CheckpointStateOutputStream>> {
        self.inner.create_task_owned_state_stream()
    }

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        self.inner.resolve_checkpoint(pointer)
    }
}

struct FailingMetadataLocation {
    inner: Box<dyn CheckpointStorageLocation>,
    failure: MetadataFailure,
}

impl CheckpointStreamFactory for FailingMetadataLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> std::io::Result<Box<dyn CheckpointStateOutputStream>> {
        self.inner.create_checkpoint_state_output_stream(scope)
    }

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> std::io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        self.inner.resolve_checkpoint(pointer)
    }
}

impl CheckpointStorageLocation for FailingMetadataLocation {
    fn create_metadata_output_stream(
        &self,
    ) -> std::io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        match self.failure {
            MetadataFailure::Error => Err(std::io::Error::other("metadata write failed")),
            MetadataFailure::Panic => panic!("metadata write failed"),
        }
    }

    fn dispose_on_failure(&self) -> std::io::Result<()> {
        self.inner.dispose_on_failure()
    }
}

struct PanickingStore;

impl CompletedCheckpointStore for PanickingStore {
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        _checkpoint: Arc<CompletedCheckpoint>,
        _checkpoints_cleaner: &CheckpointsCleaner,
        _post_cleanup: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>, koral_connector_api::SourceError> {
        panic!("store panics")
    }

    fn shutdown(
        &self,
        _job_status: JobStatus,
        _checkpoints_cleaner: &CheckpointsCleaner,
    ) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }

    fn get_all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        Vec::new()
    }

    fn get_number_of_retained_checkpoints(&self) -> usize {
        0
    }

    fn get_max_number_of_retained_checkpoints(&self) -> usize {
        1
    }
}

struct RecordingStore {
    inner: StandaloneCompletedCheckpointStore,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl RecordingStore {
    fn new(events: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self {
            inner: StandaloneCompletedCheckpointStore::new(10),
            events,
        }
    }
}

impl CompletedCheckpointStore for RecordingStore {
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        checkpoint: Arc<CompletedCheckpoint>,
        checkpoints_cleaner: &CheckpointsCleaner,
        post_cleanup: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>, koral_connector_api::SourceError> {
        self.events.lock().unwrap().push("store");
        self.inner.add_checkpoint_and_subsume_oldest_one(
            checkpoint,
            checkpoints_cleaner,
            post_cleanup,
        )
    }

    fn shutdown(
        &self,
        job_status: JobStatus,
        checkpoints_cleaner: &CheckpointsCleaner,
    ) -> Result<(), koral_connector_api::SourceError> {
        self.inner.shutdown(job_status, checkpoints_cleaner)
    }

    fn get_all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        self.inner.get_all_checkpoints()
    }

    fn get_number_of_retained_checkpoints(&self) -> usize {
        self.inner.get_number_of_retained_checkpoints()
    }

    fn get_max_number_of_retained_checkpoints(&self) -> usize {
        self.inner.get_max_number_of_retained_checkpoints()
    }
}

struct SubsumingStore {
    subsumed: Arc<CompletedCheckpoint>,
}

impl CompletedCheckpointStore for SubsumingStore {
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        _checkpoint: Arc<CompletedCheckpoint>,
        _checkpoints_cleaner: &CheckpointsCleaner,
        _post_cleanup: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>, koral_connector_api::SourceError> {
        Ok(Some(Arc::clone(&self.subsumed)))
    }

    fn shutdown(
        &self,
        _job_status: JobStatus,
        _checkpoints_cleaner: &CheckpointsCleaner,
    ) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }

    fn get_all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        Vec::new()
    }

    fn get_number_of_retained_checkpoints(&self) -> usize {
        0
    }

    fn get_max_number_of_retained_checkpoints(&self) -> usize {
        1
    }
}

fn retained_without_discard_on_subsume(id: i64) -> Arc<CompletedCheckpoint> {
    Arc::new(CompletedCheckpoint::new(
        JOB_ID,
        id,
        0,
        0,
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
        None,
        Arc::new(CompletedLocation),
        Vec::new(),
    ))
}

#[test]
fn a_finalize_failure_aborts_the_pending_checkpoint_and_reports_it() {
    let fixture = completion_fixture_with_storage(
        Arc::new(StandaloneCompletedCheckpointStore::new(10)),
        Arc::new(FailingMetadataStorage::new(MetadataFailure::Error)),
        1,
        0,
    );
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();

    let error = fixture
        .acknowledge(checkpoint_id, &fixture.tasks[0], 1)
        .expect_err("the metadata write fails");
    assert_eq!(
        error.checkpoint_failure_reason(),
        CheckpointFailureReason::FinalizeCheckpointFailure
    );
    assert!(error.to_string().contains(&format!(
        "Could not finalize the pending checkpoint {checkpoint_id}."
    )));
    assert!(error.to_string().contains("metadata write failed"));

    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    assert!(future.get().is_err());
    let failures = fixture.callback.failures.lock().unwrap();
    assert_eq!(
        failures.len(),
        1,
        "the aborted pending checkpoint is reported exactly once"
    );
    assert!(failures[0].contains("Failure to finalize checkpoint."));
}

#[test]
fn a_finalize_panic_pumps_a_queued_request() {
    let fixture = completion_fixture_with_storage(
        Arc::new(StandaloneCompletedCheckpointStore::new(10)),
        Arc::new(FailingMetadataStorage::new(MetadataFailure::Panic)),
        1,
        0,
    );
    let first = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();
    let second = fixture.coordinator.trigger_checkpoint(false);
    assert!(!second.is_done(), "the second request is queued");

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = fixture.acknowledge(checkpoint_id, &fixture.tasks[0], 1);
    }));
    assert!(outcome.is_err(), "the metadata panic is resumed");
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    assert!(first.get().is_err());

    fixture.timer.fire_all();
    fixture.executor.run_all();
    assert_eq!(
        fixture.coordinator.get_number_of_pending_checkpoints(),
        1,
        "the completion finally step pumps the queued request"
    );
    assert!(!second.is_done());
}

#[test]
fn a_completion_panic_still_removes_the_entry_and_fails_the_request() {
    let fixture = completion_fixture_with_store(Arc::new(PanickingStore), 1, 1, 0);
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = fixture.acknowledge(checkpoint_id, &fixture.tasks[0], 1);
    }));
    assert!(outcome.is_err(), "the store panic is resumed");
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 0);
    let error = future
        .get_timeout(Duration::from_secs(2))
        .expect_err("the panic fails the request future");
    assert!(error.to_string().contains("store panics"));
}

#[test]
fn the_completion_time_is_recorded() {
    let fixture = completion_fixture(1, 1);
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();
    fixture.service.set_current_time(42);

    assert!(
        fixture
            .acknowledge(checkpoint_id, &fixture.tasks[0], 1)
            .expect("the checkpoint completes")
    );
    assert!(future.get().is_ok());
    assert_eq!(
        fixture
            .coordinator
            .get_last_checkpoint_completion_relative_time(),
        42
    );
}

#[test]
fn a_completed_checkpoint_is_stored_before_the_committing_tasks_are_notified() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let fixture = completion_fixture_full(
        Arc::new(RecordingStore::new(Arc::clone(&events))),
        Arc::new(JobManagerCheckpointStorage::new()),
        1,
        1,
        0,
        Arc::clone(&events),
    );
    let _future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();

    assert!(
        fixture
            .acknowledge(checkpoint_id, &fixture.tasks[0], 1)
            .expect("the checkpoint completes")
    );
    assert_eq!(*events.lock().unwrap(), vec!["store", "notify"]);
}

#[test]
fn a_subsumed_checkpoint_without_discard_on_subsume_reports_the_invalid_id() {
    let subsumed = retained_without_discard_on_subsume(99);
    let fixture = completion_fixture_with_store(
        Arc::new(SubsumingStore {
            subsumed: Arc::clone(&subsumed),
        }),
        1,
        1,
        0,
    );
    let _future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();

    assert!(
        fixture
            .acknowledge(checkpoint_id, &fixture.tasks[0], 1)
            .expect("the checkpoint completes")
    );
    assert_eq!(
        *fixture.completed.lock().unwrap(),
        vec![(checkpoint_id, 0, -1)],
        "a subsumed checkpoint without discard-on-subsume reports -1"
    );
}

#[test]
fn a_late_acknowledgement_after_shutdown_returns_false() {
    let fixture = completion_fixture(1, 1);
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();
    assert!(fixture.timer.fire_next(), "the checkpoint expires");
    assert!(future.get().is_err());
    fixture.coordinator.shutdown();

    assert!(
        !fixture
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                JOB_ID,
                checkpoint_id,
                fixture.tasks[0].attempt(),
            ))
            .expect("the shutdown acknowledgement is ignored"),
        "the shutdown guard wins over the remembered expired id"
    );
}

#[test]
fn a_wrong_job_decline_after_shutdown_is_ignored() {
    let fixture = completion_fixture(1, 1);
    fixture.coordinator.shutdown();
    fixture
        .coordinator
        .receive_decline_message(DeclineCheckpoint::new(
            JobId::new(8),
            0,
            fixture.tasks[0].attempt(),
            CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        ));
}

#[test]
fn an_acknowledgement_for_another_job_is_ignored() {
    let fixture = completion_fixture(1, 1);
    let _future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();

    assert!(
        !fixture
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                JobId::new(8),
                checkpoint_id,
                fixture.tasks[0].attempt(),
            ))
            .expect("the foreign job is rejected")
    );
    assert_eq!(fixture.coordinator.get_number_of_pending_checkpoints(), 1);
    assert_eq!(
        fixture
            .coordinator
            .get_pending_checkpoint(checkpoint_id)
            .expect("the checkpoint is still pending")
            .number_of_non_acknowledged_tasks(),
        1
    );
}

#[test]
fn only_an_expired_checkpoint_is_remembered() {
    let declined = completion_fixture(1, 1);
    let declined_future = declined.coordinator.trigger_checkpoint(false);
    declined.executor.run_all();
    let declined_id = declined.only_pending_id();
    declined
        .coordinator
        .receive_decline_message(DeclineCheckpoint::new(
            JOB_ID,
            declined_id,
            declined.tasks[0].attempt(),
            CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        ));
    assert!(declined_future.get().is_err());
    assert!(
        !declined
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                JOB_ID,
                declined_id,
                declined.tasks[0].attempt(),
            ))
            .expect("the declined acknowledgement is accepted"),
        "a decline is not remembered as an expired checkpoint"
    );

    let completed = completion_fixture(1, 1);
    let completed_future = completed.coordinator.trigger_checkpoint(false);
    completed.executor.run_all();
    let completed_id = completed.only_pending_id();
    assert!(
        completed
            .acknowledge(completed_id, &completed.tasks[0], 1)
            .expect("the checkpoint completes")
    );
    assert!(completed_future.get().is_ok());
    assert!(
        !completed
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                JOB_ID,
                completed_id,
                completed.tasks[0].attempt(),
            ))
            .expect("the late acknowledgement is accepted"),
        "a completed checkpoint is not remembered as expired"
    );
}

#[test]
fn the_recent_expired_list_keeps_at_most_sixteen_ids() {
    let fixture = completion_fixture(1, 1);
    let mut ids = Vec::new();
    for _ in 0..17 {
        let future = fixture.coordinator.trigger_checkpoint(false);
        fixture.executor.run_all();
        let checkpoint_id = fixture.only_pending_id();
        ids.push(checkpoint_id);
        assert!(fixture.timer.fire_next(), "the checkpoint expires");
        assert!(future.get().is_err());
        // The expiry's cleanup schedules the queue pump on the timer.
        fixture.executor.run_all();
        fixture.timer.fire_all();
    }

    assert!(
        !fixture
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                JOB_ID,
                ids[0],
                fixture.tasks[0].attempt(),
            ))
            .expect("the oldest acknowledgement is accepted"),
        "the oldest id has been evicted"
    );
    assert!(
        fixture
            .coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new(
                JOB_ID,
                ids[16],
                fixture.tasks[0].attempt(),
            ))
            .expect("the newest acknowledgement is accepted"),
        "the newest id is still remembered"
    );
}

struct InlineExecutor;

impl koral_runtime::executor_notifier::Executor for InlineExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        task();
    }
}

#[test]
fn a_completion_panic_fails_the_request_before_removing_the_entry() {
    let timer = Arc::new(TestTimer::new());
    let task = Arc::new(AckTask {
        attempt: ExecutionAttemptId::new(0, 0),
        operator_id: OperatorId::new(1),
        completed: Arc::new(Mutex::new(Vec::new())),
        events: Arc::new(Mutex::new(Vec::new())),
    });
    let plan = Arc::new(DynamicPlan {
        tasks: vec![Arc::clone(&task) as Arc<dyn CheckpointTask>],
    });
    let executor = Arc::new(InlineExecutor);
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            CheckpointCoordinatorConfiguration::builder()
                .set_random_source(no_initial_delay)
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .set_tolerable_checkpoint_failure_number(0)
                .build(),
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(PanickingStore),
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, recording_callback())),
            Arc::new(DynamicPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
            Vec::new(),
        )
        .expect("the coordinator is constructed"),
    );
    let first = coordinator.trigger_checkpoint(false);
    let checkpoint_id = coordinator
        .get_pending_checkpoints()
        .keys()
        .next()
        .copied()
        .expect("the inline trigger registers the checkpoint");
    let second = coordinator.trigger_checkpoint(false);
    assert!(!second.is_done(), "the second request is queued");

    // The completion fails the request future before the pending entry is
    // removed and the queue is pumped. The listener observes whether the
    // completing checkpoint is still registered at that moment; the timer then
    // runs the pump.
    let observed = Arc::new(Mutex::new(None));
    let coordinator_for_listener = Arc::downgrade(&coordinator);
    let observed_for_listener = Arc::clone(&observed);
    first.when_complete(Box::new(move |_| {
        if let Some(coordinator) = coordinator_for_listener.upgrade() {
            *observed_for_listener.lock().unwrap() = Some(
                coordinator
                    .get_pending_checkpoints()
                    .contains_key(&checkpoint_id),
            );
        }
    }));

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ =
            coordinator.receive_acknowledge_message(AcknowledgeCheckpoint::new_with_subtask_state(
                JOB_ID,
                checkpoint_id,
                task.attempt(),
                TaskStateSnapshot::new(),
            ));
    }));
    assert!(outcome.is_err(), "the store panic is resumed");
    assert_eq!(
        *observed.lock().unwrap(),
        Some(true),
        "the request future fails before the completing entry is removed"
    );
    // The first checkpoint's expiry timer, then the queue pump.
    assert!(timer.fire_next());
    assert!(timer.fire_next());
    assert_eq!(
        coordinator.get_number_of_pending_checkpoints(),
        1,
        "the queued request starts after the removal"
    );
}

// --- restore --------------------------------------------------------------

struct RestoreTask {
    attempt: ExecutionAttemptId,
    operator_id: OperatorId,
    restored: Arc<Mutex<Option<JobManagerTaskRestore>>>,
    max_parallelism: Arc<AtomicI32>,
}

impl CheckpointTask for RestoreTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(RestoreVertex {
            id: JobVertexId::new_random(),
            operator_ids: vec![self.operator_id],
            tasks: Vec::new(),
            max_parallelism: Arc::clone(&self.max_parallelism),
            rescalable: false,
        })
    }

    fn parallel_subtask_index(&self) -> usize {
        self.attempt.subtask()
    }

    fn total_number_of_parallel_subtasks(&self) -> usize {
        1
    }

    fn max_parallelism(&self) -> i32 {
        self.max_parallelism.load(Ordering::SeqCst)
    }

    fn state(&self) -> ExecutionState {
        ExecutionState::Running
    }

    fn trigger_checkpoint(&self, _checkpoint_id: i64, _timestamp: i64) -> CompletableFuture<()> {
        CompletableFuture::completed(())
    }

    fn notify_checkpoint_complete(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
        _last_subsumed_checkpoint_id: i64,
    ) {
    }

    fn set_initial_state(&self, restore: JobManagerTaskRestore) {
        *self.restored.lock().unwrap() = Some(restore);
    }
}

struct RestoreVertex {
    id: JobVertexId,
    operator_ids: Vec<OperatorId>,
    tasks: Vec<Arc<RestoreTask>>,
    max_parallelism: Arc<AtomicI32>,
    rescalable: bool,
}

impl CheckpointJobVertex for RestoreVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        "restore"
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        self.operator_ids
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
            .iter()
            .map(|task| Arc::clone(task) as Arc<dyn CheckpointTask>)
            .collect()
    }

    fn can_rescale_max_parallelism(&self, _desired: i32) -> bool {
        self.rescalable
    }

    fn set_max_parallelism(&self, max_parallelism: i32) {
        self.max_parallelism
            .store(max_parallelism, Ordering::SeqCst);
    }
}

#[allow(clippy::type_complexity)]
fn restore_vertex(
    operator_ids: Vec<OperatorId>,
    task_count: usize,
) -> (
    Arc<RestoreVertex>,
    Vec<Arc<Mutex<Option<JobManagerTaskRestore>>>>,
) {
    restore_vertex_with(operator_ids, task_count, false)
}

#[allow(clippy::type_complexity)]
fn restore_vertex_with(
    operator_ids: Vec<OperatorId>,
    task_count: usize,
    rescalable: bool,
) -> (
    Arc<RestoreVertex>,
    Vec<Arc<Mutex<Option<JobManagerTaskRestore>>>>,
) {
    let max_parallelism = Arc::new(AtomicI32::new(128));
    let mut restored = Vec::with_capacity(task_count);
    let mut tasks = Vec::with_capacity(task_count);
    for index in 0..task_count {
        let slot = Arc::new(Mutex::new(None));
        restored.push(Arc::clone(&slot));
        tasks.push(Arc::new(RestoreTask {
            attempt: ExecutionAttemptId::new(index, 0),
            operator_id: operator_ids[0],
            restored: slot,
            max_parallelism: Arc::clone(&max_parallelism),
        }));
    }
    (
        Arc::new(RestoreVertex {
            id: JobVertexId::new_random(),
            operator_ids,
            tasks,
            max_parallelism,
            rescalable,
        }),
        restored,
    )
}

fn restore_operator_state(
    operator_id: OperatorId,
    parallelism: usize,
    max_parallelism: i32,
    states: &[&[u8]],
) -> OperatorState {
    let mut state = OperatorState::new(operator_id, parallelism, max_parallelism);
    for (index, bytes) in states.iter().enumerate() {
        state
            .put_state(index, operator_subtask_state(bytes.to_vec()))
            .unwrap();
    }
    state
}

fn restore_checkpoint(
    checkpoint_id: i64,
    states: HashMap<OperatorId, OperatorState>,
) -> Arc<CompletedCheckpoint> {
    Arc::new(CompletedCheckpoint::new_with_operator_states(
        JOB_ID,
        checkpoint_id,
        0,
        0,
        CheckpointProperties::for_checkpoint(
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
        ),
        None,
        Arc::new(CompletedLocation),
        Vec::new(),
        states,
    ))
}

fn restore_store(checkpoint: Arc<CompletedCheckpoint>) -> Arc<StandaloneCompletedCheckpointStore> {
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    store
        .add_checkpoint_and_subsume_oldest_one(
            checkpoint,
            &CheckpointsCleaner::new(),
            Arc::new(|| {}),
        )
        .expect("the restore store accepts the checkpoint");
    store
}

fn restore_coordinator(store: Arc<dyn CompletedCheckpointStore>) -> Arc<CheckpointCoordinator> {
    let plan = Arc::new(DynamicPlan { tasks: Vec::new() });
    Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            CheckpointCoordinatorConfiguration::builder()
                .set_random_source(no_initial_delay)
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .build(),
            Arc::new(JobManagerCheckpointStorage::new()),
            store,
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::new(TestExecutor::new()),
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, recording_callback())),
            Arc::new(DynamicPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
            Vec::new(),
        )
        .expect("the coordinator is constructed"),
    )
}

#[test]
fn restoring_assigns_same_parallelism_state_to_every_subtask() {
    let operator_one = OperatorId::new(1);
    let operator_two = OperatorId::new(2);
    let states = HashMap::from([
        (
            operator_one,
            restore_operator_state(operator_one, 2, 128, &[&[1], &[2]]),
        ),
        (
            operator_two,
            restore_operator_state(operator_two, 2, 128, &[&[3], &[4]]),
        ),
    ]);
    let store = restore_store(restore_checkpoint(7, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    let (vertex, restored) = restore_vertex(vec![operator_one, operator_two], 2);

    assert!(coordinator.restore_latest_checkpointed_state_to_all(&[vertex], false));

    for (index, slot) in restored.iter().enumerate() {
        let restore = slot
            .lock()
            .unwrap()
            .clone()
            .expect("the task received its initial state");
        assert_eq!(restore.checkpoint_id(), 7);
        assert_eq!(
            subtask_state_bytes(
                restore
                    .task_state_snapshot()
                    .subtask_state_by_operator_id(operator_one)
                    .expect("operator one state")
            ),
            &[index as u8 + 1]
        );
        assert_eq!(
            subtask_state_bytes(
                restore
                    .task_state_snapshot()
                    .subtask_state_by_operator_id(operator_two)
                    .expect("operator two state")
            ),
            &[index as u8 + 3]
        );
    }
    assert_eq!(store.get_latest_checkpoint_id(), 7);
}

/// Koral same-parallelism replacement for
/// `StateAssignmentOperationTest.testStateWithFullyFinishedOperators`, which
/// needs rescaling (its fully finished vertex restores at parallelism 3 onto
/// a parallelism-2 vertex); rescaling is deferred. The pinned test's
/// `recoverOutputOnDownstreamTask = true` parameterisation is not ported
/// either; it is deferred with channel state.
#[test]
fn restoring_deploys_a_fully_finished_vertex_as_finished_on_restore() {
    let finished_operator = OperatorId::new(1);
    let running_operator = OperatorId::new(2);
    let states = HashMap::from([
        (
            finished_operator,
            OperatorState::new_fully_finished(finished_operator, 2, 128),
        ),
        (
            running_operator,
            restore_operator_state(running_operator, 2, 128, &[&[3], &[4]]),
        ),
    ]);
    let store = restore_store(restore_checkpoint(7, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    let (finished_vertex, finished_restored) = restore_vertex(vec![finished_operator], 2);
    let (running_vertex, running_restored) = restore_vertex(vec![running_operator], 2);

    assert!(coordinator.restore_latest_checkpointed_state_to_all(
        &[
            Arc::clone(&finished_vertex) as Arc<dyn CheckpointJobVertex>,
            Arc::clone(&running_vertex) as Arc<dyn CheckpointJobVertex>,
        ],
        false
    ));

    for slot in &finished_restored {
        let restore = slot
            .lock()
            .unwrap()
            .clone()
            .expect("the finished vertex's task received its initial state");
        assert_eq!(restore.checkpoint_id(), 7);
        assert!(restore.task_state_snapshot().is_task_deployed_as_finished());
        assert!(restore.task_state_snapshot().is_task_finished());
        // A deployed-as-finished snapshot carries no operator state.
        assert!(
            restore
                .task_state_snapshot()
                .subtask_state_by_operator_id(finished_operator)
                .is_none()
        );
    }

    for (index, slot) in running_restored.iter().enumerate() {
        let restore = slot
            .lock()
            .unwrap()
            .clone()
            .expect("the running vertex's task received its initial state");
        assert!(!restore.task_state_snapshot().is_task_deployed_as_finished());
        assert_eq!(
            subtask_state_bytes(
                restore
                    .task_state_snapshot()
                    .subtask_state_by_operator_id(running_operator)
                    .expect("the running operator's state")
            ),
            &[index as u8 + 3]
        );
    }
}

/// Flink's `testStateWithFullyFinishedOperators`'s vertex 0: the recorded
/// parallelism (3) and max parallelism (64) both differ from the vertex's
/// current configuration (2 tasks, max parallelism 128). A fully finished
/// vertex must still deploy as finished on restore without hitting the
/// parallelism checks, which would otherwise reject both mismatches.
#[test]
fn restoring_deploys_a_fully_finished_vertex_with_a_different_recorded_parallelism() {
    let finished_operator = OperatorId::new(10);
    let states = HashMap::from([(
        finished_operator,
        OperatorState::new_fully_finished(finished_operator, 3, 64),
    )]);
    let store = restore_store(restore_checkpoint(9, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    let (finished_vertex, finished_restored) = restore_vertex(vec![finished_operator], 2);

    assert!(coordinator.restore_latest_checkpointed_state_to_all(
        &[Arc::clone(&finished_vertex) as Arc<dyn CheckpointJobVertex>],
        false
    ));

    for slot in &finished_restored {
        let restore =
            slot.lock().unwrap().clone().expect(
                "the finished vertex's task received its initial state despite the mismatch",
            );
        assert_eq!(restore.checkpoint_id(), 9);
        assert!(restore.task_state_snapshot().is_task_deployed_as_finished());
    }
}

/// Flink's `TaskStateAssignment` constructor `checkState`: a vertex may not
/// mix a fully finished operator with a not-fully-finished one.
#[test]
fn restoring_refuses_a_vertex_with_mixed_finished_and_running_operators() {
    let finished_operator = OperatorId::new(3);
    let running_operator = OperatorId::new(4);
    let states = HashMap::from([
        (
            finished_operator,
            OperatorState::new_fully_finished(finished_operator, 1, 128),
        ),
        (
            running_operator,
            restore_operator_state(running_operator, 1, 128, &[&[9]]),
        ),
    ]);
    let store = restore_store(restore_checkpoint(5, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    let (mixed_vertex, _restored) = restore_vertex(vec![finished_operator, running_operator], 1);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(&[mixed_vertex], false)
    }));
    assert_eq!(
        panic_text(outcome.expect_err("a mixed vertex is refused")),
        "JobVertex could not have mixed finished and unfinished operators"
    );
}

/// Flink validates every vertex (`buildStateAssignments`, which runs the
/// mixed `checkState` for each) before assigning any state
/// (`repartitionState`/`applyStateAssignments`). A later vertex's mixed
/// operators must therefore abort the whole restore before an earlier,
/// valid vertex receives any state.
#[test]
fn restoring_a_later_mixed_vertex_leaves_an_earlier_vertex_unassigned() {
    let valid_operator = OperatorId::new(20);
    let mixed_finished_operator = OperatorId::new(21);
    let mixed_running_operator = OperatorId::new(22);
    let states = HashMap::from([
        (
            valid_operator,
            restore_operator_state(valid_operator, 1, 128, &[&[7]]),
        ),
        (
            mixed_finished_operator,
            OperatorState::new_fully_finished(mixed_finished_operator, 1, 128),
        ),
        (
            mixed_running_operator,
            restore_operator_state(mixed_running_operator, 1, 128, &[&[8]]),
        ),
    ]);
    let store = restore_store(restore_checkpoint(11, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    let (valid_vertex, valid_restored) = restore_vertex(vec![valid_operator], 1);
    let (mixed_vertex, _mixed_restored) =
        restore_vertex(vec![mixed_finished_operator, mixed_running_operator], 1);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(
            &[
                Arc::clone(&valid_vertex) as Arc<dyn CheckpointJobVertex>,
                mixed_vertex as Arc<dyn CheckpointJobVertex>,
            ],
            false,
        )
    }));
    assert_eq!(
        panic_text(outcome.expect_err("the later mixed vertex is refused")),
        "JobVertex could not have mixed finished and unfinished operators"
    );
    assert!(
        valid_restored[0].lock().unwrap().is_none(),
        "the earlier, valid vertex must not have been assigned before the later vertex's failure"
    );
}

/// Phase 1a runs the mixed check regardless of subtask count: a vertex with
/// zero task attempts still has its operator ids and recorded states, so a
/// mixed vertex is refused even though phase 1b/2 would otherwise skip it
/// outright for having no tasks to validate or assign. Flink's parallelism
/// is always at least 1, so this case is unreachable there; it only tests
/// this port's own phase split.
#[test]
fn restoring_checks_a_mixed_vertex_even_with_zero_task_attempts() {
    let finished_operator = OperatorId::new(23);
    let running_operator = OperatorId::new(24);
    let states = HashMap::from([
        (
            finished_operator,
            OperatorState::new_fully_finished(finished_operator, 0, 128),
        ),
        (
            running_operator,
            restore_operator_state(running_operator, 0, 128, &[]),
        ),
    ]);
    let store = restore_store(restore_checkpoint(14, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    let (zero_task_vertex, _restored) =
        restore_vertex(vec![finished_operator, running_operator], 0);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(
            &[zero_task_vertex as Arc<dyn CheckpointJobVertex>],
            false,
        )
    }));
    assert_eq!(
        panic_text(outcome.expect_err("the mixed vertex is refused even with no tasks")),
        "JobVertex could not have mixed finished and unfinished operators"
    );
}

/// Flink's `buildStateAssignments` (which runs the mixed `checkState` for
/// every vertex) fully completes before `repartitionState` runs any
/// parallelism check. A vertex with a parallelism mismatch earlier in the
/// list must not pre-empt a later vertex's mixed-operator error.
#[test]
fn restoring_raises_a_mixed_vertex_error_before_a_later_phases_parallelism_error() {
    let parallelism_mismatch_operator = OperatorId::new(30);
    let mixed_finished_operator = OperatorId::new(31);
    let mixed_running_operator = OperatorId::new(32);
    let states = HashMap::from([
        (
            parallelism_mismatch_operator,
            restore_operator_state(parallelism_mismatch_operator, 2, 128, &[&[1], &[2]]),
        ),
        (
            mixed_finished_operator,
            OperatorState::new_fully_finished(mixed_finished_operator, 1, 128),
        ),
        (
            mixed_running_operator,
            restore_operator_state(mixed_running_operator, 1, 128, &[&[9]]),
        ),
    ]);
    let store = restore_store(restore_checkpoint(12, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    // Recorded parallelism 2 against a 1-task vertex: a parallelism error if
    // the parallelism check ever runs on it.
    let (parallelism_mismatch_vertex, _restored) =
        restore_vertex(vec![parallelism_mismatch_operator], 1);
    let (mixed_vertex, _mixed_restored) =
        restore_vertex(vec![mixed_finished_operator, mixed_running_operator], 1);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(
            &[
                parallelism_mismatch_vertex as Arc<dyn CheckpointJobVertex>,
                mixed_vertex as Arc<dyn CheckpointJobVertex>,
            ],
            false,
        )
    }));
    assert_eq!(
        panic_text(outcome.expect_err("the mixed vertex error is raised")),
        "JobVertex could not have mixed finished and unfinished operators"
    );
}

/// The same precondition when the second operator is missing from the
/// checkpoint entirely rather than present and running: Flink's
/// `buildStateAssignments` stands in a fresh, non-finished `OperatorState`
/// for it, so it still counts as "unfinished" for the mixed check.
#[test]
fn restoring_refuses_a_vertex_with_a_finished_operator_and_a_missing_one() {
    let finished_operator = OperatorId::new(5);
    let missing_operator = OperatorId::new(6);
    let states = HashMap::from([(
        finished_operator,
        OperatorState::new_fully_finished(finished_operator, 1, 128),
    )]);
    let store = restore_store(restore_checkpoint(6, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    let (mixed_vertex, _restored) = restore_vertex(vec![finished_operator, missing_operator], 1);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(&[mixed_vertex], false)
    }));
    assert_eq!(
        panic_text(outcome.expect_err("a finished operator next to a missing one is refused")),
        "JobVertex could not have mixed finished and unfinished operators"
    );
}

#[test]
fn restoring_without_a_checkpoint_returns_false_and_assigns_nothing() {
    let coordinator = restore_coordinator(Arc::new(StandaloneCompletedCheckpointStore::new(10)));
    let (vertex, restored) = restore_vertex(vec![OperatorId::new(1)], 1);

    assert!(!coordinator.restore_latest_checkpointed_state_to_all(
        &[Arc::clone(&vertex) as Arc<dyn CheckpointJobVertex>],
        false
    ));
    assert!(!coordinator.restore_initial_checkpoint_if_present(&[vertex], false));
    let (subtask_vertex, subtask_restored) = restore_vertex(vec![OperatorId::new(1)], 1);
    assert_eq!(
        coordinator.restore_latest_checkpointed_state_to_subtasks(&[subtask_vertex]),
        None
    );
    assert!(restored[0].lock().unwrap().is_none());
    assert!(subtask_restored[0].lock().unwrap().is_none());
}

#[test]
fn restoring_refuses_unmatched_operator_state_unless_allowed() {
    let operator = OperatorId::new(1);
    let extra = OperatorId::new(9);
    let states = HashMap::from([
        (operator, restore_operator_state(operator, 1, 128, &[&[1]])),
        (extra, restore_operator_state(extra, 1, 128, &[&[2]])),
    ]);
    let store = restore_store(restore_checkpoint(3, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(&[vertex], false)
    }));
    assert!(
        panic_text(outcome.expect_err("unmatched state is refused"))
            .contains("There is no operator for the state")
    );

    let (allowed_vertex, allowed_restored) = restore_vertex(vec![operator], 1);
    assert!(coordinator.restore_latest_checkpointed_state_to_all(&[allowed_vertex], true));
    assert!(allowed_restored[0].lock().unwrap().is_some());

    let (initial_vertex, _initial_restored) = restore_vertex(vec![operator], 1);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_initial_checkpoint_if_present(&[initial_vertex], false)
    }));
    assert!(
        panic_text(outcome.expect_err("the initial restore also refuses unmatched state"))
            .contains("There is no operator for the state")
    );

    let (subtask_vertex, subtask_restored) = restore_vertex(vec![operator], 1);
    assert_eq!(
        coordinator.restore_latest_checkpointed_state_to_subtasks(&[subtask_vertex]),
        Some(3)
    );
    assert!(subtask_restored[0].lock().unwrap().is_some());
}

#[test]
fn restoring_refuses_a_lower_recorded_max_parallelism() {
    let operator = OperatorId::new(1);
    let states = HashMap::from([(operator, restore_operator_state(operator, 1, 1, &[&[1]]))]);
    let coordinator = restore_coordinator(restore_store(restore_checkpoint(1, states)));
    let (vertex, _restored) = restore_vertex(vec![operator], 2);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(&[vertex], false)
    }));
    let message = panic_text(outcome.expect_err("the lower maximum parallelism is refused"));
    assert!(message.contains("maximum parallelism (1)"));
    assert!(message.contains("lower than the configured parallelism (2)"));
}

#[test]
fn restoring_refuses_a_changed_max_parallelism() {
    let operator = OperatorId::new(1);
    let states = HashMap::from([(operator, restore_operator_state(operator, 1, 64, &[&[1]]))]);
    let coordinator = restore_coordinator(restore_store(restore_checkpoint(1, states)));
    let (vertex, _restored) = restore_vertex(vec![operator], 2);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(&[vertex], false)
    }));
    let message = panic_text(outcome.expect_err("the changed maximum parallelism is refused"));
    assert!(message.contains("current maximum parallelism (128) changed"));
}

/// Flink adopts the recorded maximum parallelism when the vertex's was not set
/// explicitly: every chained operator that recorded it is then compared with the
/// adopted value.
#[test]
fn restoring_adopts_the_recorded_max_parallelism_when_the_vertex_can_rescale() {
    let (first, second) = (OperatorId::new(1), OperatorId::new(2));
    let states = HashMap::from([
        (first, restore_operator_state(first, 2, 64, &[&[1], &[2]])),
        (second, restore_operator_state(second, 2, 64, &[&[3], &[4]])),
    ]);
    let coordinator = restore_coordinator(restore_store(restore_checkpoint(1, states)));
    let (vertex, restored) = restore_vertex_with(vec![first, second], 2, true);

    assert!(
        coordinator.restore_latest_checkpointed_state_to_all(&[Arc::clone(&vertex) as _], false)
    );
    assert_eq!(vertex.max_parallelism.load(Ordering::SeqCst), 64);
    assert!(restored.iter().all(|slot| slot.lock().unwrap().is_some()));
}

#[test]
fn restoring_still_refuses_a_changed_max_parallelism_the_vertex_cannot_rescale() {
    let operator = OperatorId::new(1);
    let states = HashMap::from([(
        operator,
        restore_operator_state(operator, 2, 64, &[&[1], &[2]]),
    )]);
    let coordinator = restore_coordinator(restore_store(restore_checkpoint(1, states)));
    let (vertex, _restored) = restore_vertex_with(vec![operator], 2, false);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(&[Arc::clone(&vertex) as _], false)
    }));
    assert!(
        panic_text(outcome.expect_err("refused"))
            .contains("current maximum parallelism (128) changed")
    );
    assert_eq!(vertex.max_parallelism.load(Ordering::SeqCst), 128);
}

#[test]
fn restoring_refuses_a_changed_parallelism() {
    let operator = OperatorId::new(1);
    let states = HashMap::from([(operator, restore_operator_state(operator, 1, 128, &[&[1]]))]);
    let coordinator = restore_coordinator(restore_store(restore_checkpoint(1, states)));
    let (vertex, _restored) = restore_vertex(vec![operator], 2);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(&[vertex], false)
    }));
    assert!(
        panic_text(outcome.expect_err("rescaling is refused"))
            .contains("Koral restores only same-parallelism state")
    );
}

#[test]
fn restoring_after_shutdown_panics() {
    let coordinator = restore_coordinator(Arc::new(StandaloneCompletedCheckpointStore::new(10)));
    coordinator.shutdown();
    let (vertex, _restored) = restore_vertex(vec![OperatorId::new(1)], 1);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_initial_checkpoint_if_present(&[vertex], false)
    }));
    assert!(
        panic_text(outcome.expect_err("the shutdown coordinator refuses to restore"))
            .contains("CheckpointCoordinator is shut down")
    );
}

#[test]
fn restoring_assigns_empty_state_for_an_operator_without_a_checkpoint() {
    let operator = OperatorId::new(1);
    let added = OperatorId::new(2);
    let states = HashMap::from([(operator, restore_operator_state(operator, 1, 128, &[&[5]]))]);
    let coordinator = restore_coordinator(restore_store(restore_checkpoint(4, states)));
    let (vertex, restored) = restore_vertex(vec![operator, added], 1);

    assert!(coordinator.restore_initial_checkpoint_if_present(&[vertex], false));

    let restore = restored[0]
        .lock()
        .unwrap()
        .clone()
        .expect("the task received its initial state");
    assert_eq!(
        subtask_state_bytes(
            restore
                .task_state_snapshot()
                .subtask_state_by_operator_id(operator)
                .expect("the checkpointed operator state")
        ),
        &[5]
    );
    assert!(
        !restore
            .task_state_snapshot()
            .subtask_state_by_operator_id(added)
            .expect("the new operator gets empty state")
            .has_state()
    );
}

#[test]
fn restoring_does_not_partially_assign_when_a_later_vertex_fails() {
    let first = OperatorId::new(1);
    let second = OperatorId::new(2);
    let states = HashMap::from([
        (first, restore_operator_state(first, 1, 128, &[&[1]])),
        (second, restore_operator_state(second, 1, 128, &[&[2]])),
    ]);
    let coordinator = restore_coordinator(restore_store(restore_checkpoint(2, states)));
    let (first_vertex, first_restored) = restore_vertex(vec![first], 1);
    let (second_vertex, _second_restored) = restore_vertex(vec![second], 2);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_latest_checkpointed_state_to_all(&[first_vertex, second_vertex], false)
    }));
    assert!(outcome.is_err(), "the second vertex fails validation");
    assert!(
        first_restored[0].lock().unwrap().is_none(),
        "no vertex is assigned before every check passes"
    );
}

#[test]
fn restoring_skips_a_vertex_without_collected_state() {
    let first = OperatorId::new(1);
    let second = OperatorId::new(2);
    let states = HashMap::from([(first, restore_operator_state(first, 1, 128, &[&[1]]))]);
    let coordinator = restore_coordinator(restore_store(restore_checkpoint(6, states)));
    let (first_vertex, first_restored) = restore_vertex(vec![first], 1);
    let (second_vertex, second_restored) = restore_vertex(vec![second], 1);

    assert!(
        coordinator.restore_latest_checkpointed_state_to_all(&[first_vertex, second_vertex], false)
    );
    assert!(first_restored[0].lock().unwrap().is_some());
    assert!(
        second_restored[0].lock().unwrap().is_none(),
        "a vertex absent from the checkpoint receives no initial state"
    );
}

#[test]
fn restoring_skips_validation_for_a_vertex_without_collected_state() {
    let operator = OperatorId::new(1);
    // Zero subtask states but a max parallelism that would fail validation if
    // the vertex were checked. Flink skips it via hasNonFinishedState.
    let states = HashMap::from([(operator, restore_operator_state(operator, 1, 64, &[]))]);
    let coordinator = restore_coordinator(restore_store(restore_checkpoint(8, states)));
    let (vertex, restored) = restore_vertex(vec![operator], 2);

    assert!(coordinator.restore_latest_checkpointed_state_to_all(&[vertex], false));
    assert!(
        restored[0].lock().unwrap().is_none(),
        "a vertex with zero collected states is neither validated nor assigned"
    );
}

// --- operator coordinator wiring -----------------------------------------

type RecordedResets = Mutex<Vec<(Option<i64>, Option<Vec<u8>>)>>;

#[derive(Default)]
struct RecordingCoordinatorContext {
    operator: Option<OperatorId>,
    fail_snapshot: AtomicBool,
    hold_snapshot: AtomicBool,
    held_snapshot: Mutex<Option<CompletableFuture<Vec<u8>>>>,
    snapshot_calls: AtomicUsize,
    resets: RecordedResets,
    completed: Mutex<Vec<i64>>,
    aborted: Mutex<Vec<i64>>,
    abort_current: AtomicUsize,
    /// The order in which the coordinator saw `abort_current_triggering` and
    /// `notify_checkpoint_aborted`.
    order: Mutex<Vec<&'static str>>,
    subtask_resets: Mutex<Vec<(usize, Option<i64>)>>,
}

impl RecordingCoordinatorContext {
    fn new(operator: OperatorId) -> Arc<Self> {
        Arc::new(Self {
            operator: Some(operator),
            ..Self::default()
        })
    }
}

impl OperatorCoordinatorCheckpointContext for RecordingCoordinatorContext {
    fn operator_id(&self) -> OperatorId {
        self.operator.expect("the operator id")
    }

    fn current_parallelism(&self) -> usize {
        1
    }

    fn max_parallelism(&self) -> i32 {
        128
    }

    fn checkpoint_coordinator(&self, _checkpoint_id: i64, result: CompletableFuture<Vec<u8>>) {
        self.snapshot_calls.fetch_add(1, Ordering::SeqCst);
        if self.hold_snapshot.load(Ordering::SeqCst) {
            *self.held_snapshot.lock().unwrap() = Some(result);
        } else if self.fail_snapshot.load(Ordering::SeqCst) {
            result.complete_exceptionally("snapshot failed");
        } else {
            result.complete(Vec::new());
        }
    }

    fn notify_checkpoint_complete(&self, checkpoint_id: i64) {
        self.completed.lock().unwrap().push(checkpoint_id);
    }

    fn notify_checkpoint_aborted(&self, checkpoint_id: i64) {
        self.order.lock().unwrap().push("aborted");
        self.aborted.lock().unwrap().push(checkpoint_id);
    }

    fn reset_to_checkpoint(
        &self,
        checkpoint_id: Option<i64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), koral_connector_api::SourceError> {
        self.resets
            .lock()
            .unwrap()
            .push((checkpoint_id, checkpoint_data.map(<[u8]>::to_vec)));
        Ok(())
    }

    fn abort_current_triggering(&self) {
        self.order.lock().unwrap().push("abort_current");
        self.abort_current.fetch_add(1, Ordering::SeqCst);
    }

    fn subtask_reset(&self, subtask: usize, checkpoint_id: Option<i64>) {
        self.subtask_resets
            .lock()
            .unwrap()
            .push((subtask, checkpoint_id));
    }
}

fn restore_coordinator_with(
    store: Arc<dyn CompletedCheckpointStore>,
    coordinators: Vec<Arc<dyn OperatorCoordinatorCheckpointContext>>,
) -> Arc<CheckpointCoordinator> {
    let plan = Arc::new(DynamicPlan { tasks: Vec::new() });
    Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            CheckpointCoordinatorConfiguration::builder()
                .set_random_source(no_initial_delay)
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .build(),
            Arc::new(JobManagerCheckpointStorage::new()),
            store,
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::new(TestExecutor::new()),
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, recording_callback())),
            Arc::new(DynamicPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
            coordinators,
        )
        .expect("the coordinator is constructed"),
    )
}

#[test]
fn the_global_restore_resets_coordinators_with_the_checkpoint_state() {
    let operator = OperatorId::new(1);
    let mut state = restore_operator_state(operator, 1, 128, &[&[1]]);
    state
        .set_coordinator_state(Some(coordinator_state_handle(vec![7, 8])))
        .unwrap();
    let store = restore_store(restore_checkpoint(9, HashMap::from([(operator, state)])));
    let context = RecordingCoordinatorContext::new(operator);
    let coordinator = restore_coordinator_with(
        store as Arc<dyn CompletedCheckpointStore>,
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    assert!(coordinator.restore_latest_checkpointed_state_to_all(&[vertex], false));
    assert_eq!(
        *context.resets.lock().unwrap(),
        vec![(Some(9), Some(vec![7, 8]))]
    );
}

#[test]
fn the_global_restore_resets_coordinators_without_a_checkpoint() {
    let operator = OperatorId::new(1);
    let context = RecordingCoordinatorContext::new(operator);
    let coordinator = restore_coordinator_with(
        Arc::new(StandaloneCompletedCheckpointStore::new(10)),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    assert!(!coordinator.restore_latest_checkpointed_state_to_all(&[vertex], false));
    assert_eq!(*context.resets.lock().unwrap(), vec![(None, None)]);
}

#[test]
fn the_initial_restore_does_not_reset_coordinators_without_a_checkpoint() {
    let operator = OperatorId::new(1);
    let context = RecordingCoordinatorContext::new(operator);
    let coordinator = restore_coordinator_with(
        Arc::new(StandaloneCompletedCheckpointStore::new(10)),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    assert!(!coordinator.restore_initial_checkpoint_if_present(&[vertex], false));
    assert!(context.resets.lock().unwrap().is_empty());
}

/// Flink `testJobGraphModificationsAreCheckedForInitialCheckpoint`: only the
/// initial restore checks for partially finished operators
/// (`checkForPartiallyFinishedOperators = true`); the global restore to all
/// vertices does not. A vertex with one `AllRunning` operator and one
/// `PartiallyFinished` operator passes `assign_states`'s own, coarser
/// fully-finished-vs-not check (neither operator is fully finished), so the
/// global restore succeeds; only the dedicated finished-state checker
/// rejects the mix.
#[test]
fn the_initial_restore_checks_finished_state_but_the_global_restore_does_not() {
    let running_op = OperatorId::new(101);
    let partially_finished_op = OperatorId::new(102);
    let mut partially_finished_state = OperatorState::new(partially_finished_op, 1, 128);
    partially_finished_state
        .put_state(0, OperatorSubtaskState::finished())
        .unwrap();
    let states = HashMap::from([
        (
            running_op,
            restore_operator_state(running_op, 1, 128, &[&[1]]),
        ),
        (partially_finished_op, partially_finished_state),
    ]);
    let store = restore_store(restore_checkpoint(3, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);

    let (vertex_for_all, _restored_all) =
        restore_vertex(vec![running_op, partially_finished_op], 1);
    assert!(coordinator.restore_latest_checkpointed_state_to_all(
        &[Arc::clone(&vertex_for_all) as Arc<dyn CheckpointJobVertex>],
        false,
    ));

    let (vertex_for_initial, restored_initial) =
        restore_vertex(vec![running_op, partially_finished_op], 1);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_initial_checkpoint_if_present(
            &[Arc::clone(&vertex_for_initial) as Arc<dyn CheckpointJobVertex>],
            false,
        )
    }));
    assert!(
        panic_text(outcome.expect_err("the initial restore checks for mixed finished state"))
            .contains("which contain mixed operator finished state")
    );
    // The checker runs before `assign_states`, so the panic must leave the
    // vertex's task with no initial state assigned at all.
    assert!(
        restored_initial[0].lock().unwrap().is_none(),
        "a rejected restore must not have assigned any state first"
    );
}

/// Flink only sets `checkForPartiallyFinishedOperators` for
/// `restoreInitialCheckpointIfPresent`; `restoreLatestCheckpointedStateToSubtasks`
/// never runs the checker. The same mixed-state vertex the initial restore
/// rejects above restores fine through the subtasks path.
#[test]
fn the_subtasks_restore_does_not_check_finished_state() {
    let running_op = OperatorId::new(103);
    let partially_finished_op = OperatorId::new(104);
    let mut partially_finished_state = OperatorState::new(partially_finished_op, 1, 128);
    partially_finished_state
        .put_state(0, OperatorSubtaskState::finished())
        .unwrap();
    let states = HashMap::from([
        (
            running_op,
            restore_operator_state(running_op, 1, 128, &[&[1]]),
        ),
        (partially_finished_op, partially_finished_state),
    ]);
    let store = restore_store(restore_checkpoint(3, states));
    let coordinator = restore_coordinator(Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>);
    let (vertex, restored) = restore_vertex(vec![running_op, partially_finished_op], 1);

    assert_eq!(
        coordinator.restore_latest_checkpointed_state_to_subtasks(&[vertex]),
        Some(3)
    );
    assert!(restored[0].lock().unwrap().is_some());
}

// --- restore from an explicit checkpoint path (`restore_savepoint`) -------

/// Writes a real, durable checkpoint under `checkpoint_dir` and returns the
/// storage that wrote it plus the checkpoint's external pointer, so a
/// freshly built `CheckpointCoordinator` can resolve and restore from it.
fn write_real_checkpoint(
    checkpoint_dir: &std::path::Path,
    job_id: JobId,
    checkpoint_id: i64,
    operator_states: Vec<OperatorState>,
) -> (Arc<dyn CheckpointStorage>, String) {
    let storage =
        FileSystemCheckpointStorage::new(Arc::new(StdFileSystem), checkpoint_dir.to_path_buf());
    let access = storage.create_checkpoint_storage(job_id).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access
        .initialize_location_for_checkpoint(checkpoint_id)
        .unwrap();
    let metadata = CheckpointMetadata::new(checkpoint_id, operator_states);
    let mut bytes = Vec::new();
    store_checkpoint_metadata(&metadata, &mut bytes, None).unwrap();
    let mut out = location.create_metadata_output_stream().unwrap();
    out.write(&bytes).unwrap();
    let completed = out.close_and_get_location().unwrap();
    (
        Arc::new(storage) as Arc<dyn CheckpointStorage>,
        completed.external_pointer().to_owned(),
    )
}

fn restore_coordinator_with_storage(
    store: Arc<dyn CompletedCheckpointStore>,
    storage: Arc<dyn CheckpointStorage>,
) -> Arc<CheckpointCoordinator> {
    restore_coordinator_with_storage_and_counter(
        store,
        storage,
        Arc::new(StandaloneCheckpointIdCounter::new()),
    )
}

fn restore_coordinator_with_storage_and_counter(
    store: Arc<dyn CompletedCheckpointStore>,
    storage: Arc<dyn CheckpointStorage>,
    counter: Arc<dyn CheckpointIdCounter>,
) -> Arc<CheckpointCoordinator> {
    restore_coordinator_full(store, storage, counter, Vec::new())
}

fn restore_coordinator_full(
    store: Arc<dyn CompletedCheckpointStore>,
    storage: Arc<dyn CheckpointStorage>,
    counter: Arc<dyn CheckpointIdCounter>,
    coordinators: Vec<Arc<dyn OperatorCoordinatorCheckpointContext>>,
) -> Arc<CheckpointCoordinator> {
    let plan = Arc::new(DynamicPlan { tasks: Vec::new() });
    Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            CheckpointCoordinatorConfiguration::builder()
                .set_random_source(no_initial_delay)
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .build(),
            storage,
            store,
            counter,
            Arc::new(TestExecutor::new()),
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, recording_callback())),
            Arc::new(DynamicPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
            coordinators,
        )
        .expect("the coordinator is constructed"),
    )
}

/// Flink `restoreSavepoint` with `RecoveryClaimMode::CLAIM`: the restored
/// checkpoint keeps the coordinator's own configured checkpoint properties
/// (a real `CHECKPOINT`, not an unclaimed snapshot), the checkpoint id
/// counter advances past the restored id, and state is assigned to the
/// vertex.
#[test]
fn restore_savepoint_with_claim_mode_assigns_state_and_advances_the_counter() {
    let dir = tempfile::tempdir().unwrap();
    let operator = OperatorId::new(1);
    let state = restore_operator_state(operator, 1, 128, &[&[9]]);
    let (storage, pointer) = write_real_checkpoint(dir.path(), JOB_ID, 41, vec![state]);
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let counter = Arc::new(StandaloneCheckpointIdCounter::new());
    let coordinator = restore_coordinator_with_storage_and_counter(
        Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
        storage,
        Arc::clone(&counter) as Arc<dyn CheckpointIdCounter>,
    );
    let (vertex, restored) = restore_vertex(vec![operator], 1);

    let settings =
        SavepointRestoreSettings::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
            pointer,
            Some(false),
            Some(RecoveryClaimMode::Claim),
        );
    assert!(coordinator.restore_savepoint(&settings, &[vertex]).unwrap());

    let restore = restored[0]
        .lock()
        .unwrap()
        .clone()
        .expect("the task received its initial state");
    assert_eq!(restore.checkpoint_id(), 41);
    // The counter is advanced past the restored id: the next checkpoint
    // this coordinator hands out is `41 + 1`, not the untouched default.
    assert_eq!(counter.get(), 42);
    assert_eq!(store.get_latest_checkpoint_id(), 41);
    let restored_checkpoint = store.get_latest_checkpoint().unwrap();
    assert!(!restored_checkpoint.properties().is_unclaimed());
    assert_eq!(
        coordinator
            .get_latest_completed_checkpoint()
            .unwrap()
            .checkpoint_id(),
        41
    );
}

/// Flink `restoreSavepoint` with `RecoveryClaimMode::NoClaim` (the
/// default): the restored checkpoint's properties always come from
/// `CheckpointProperties::for_unclaimed_snapshot` (a `SAVEPOINT`-typed,
/// unclaimed snapshot with every discard flag `false`), never from
/// whatever properties happened to be serialized into `_metadata`.
/// Restoring with settings that name no path is a programming error with Flink's
/// exact precondition text.
#[test]
#[should_panic(expected = "The savepoint path cannot be null.")]
fn restore_savepoint_without_a_path_panics_with_flink_text() {
    let dir = tempfile::tempdir().unwrap();
    let (storage, _pointer) = write_real_checkpoint(dir.path(), JOB_ID, 41, Vec::new());
    let coordinator = restore_coordinator_with_storage_and_counter(
        Arc::new(StandaloneCompletedCheckpointStore::new(10)) as Arc<dyn CompletedCheckpointStore>,
        storage,
        Arc::new(StandaloneCheckpointIdCounter::new()) as Arc<dyn CheckpointIdCounter>,
    );
    let _ = coordinator.restore_savepoint(&SavepointRestoreSettings::none(), &[]);
}

#[test]
fn restore_savepoint_with_no_claim_mode_marks_the_checkpoint_unclaimed() {
    let dir = tempfile::tempdir().unwrap();
    let operator = OperatorId::new(1);
    let state = restore_operator_state(operator, 1, 128, &[&[9]]);
    let (storage, pointer) = write_real_checkpoint(dir.path(), JOB_ID, 42, vec![state]);
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let coordinator = restore_coordinator_with_storage(
        Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
        storage,
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    // No claim mode given: defaults to `NoClaim`.
    let settings = SavepointRestoreSettings::for_path(pointer);
    assert!(coordinator.restore_savepoint(&settings, &[vertex]).unwrap());

    let restored_checkpoint = store.get_latest_checkpoint().unwrap();
    let properties = restored_checkpoint.properties();
    assert!(properties.is_unclaimed());
    assert!(properties.checkpoint_type().is_savepoint());
    assert!(!properties.discard_on_subsumed());
    assert!(!properties.discard_on_job_finished());
    assert!(!properties.discard_on_job_cancelled());
    assert!(!properties.discard_on_job_failed());
    assert!(!properties.discard_on_job_suspended());
}

/// A storage without a checkpoint path has nothing to restore from: the restore
/// fails fast with Flink's not-found error and leaves the store and the counter alone.
#[test]
fn restore_savepoint_on_a_storage_without_a_path_fails_as_not_found() {
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let counter = Arc::new(StandaloneCheckpointIdCounter::new());
    let coordinator = restore_coordinator_with_storage_and_counter(
        Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
        Arc::new(JobManagerCheckpointStorage::new()),
        Arc::clone(&counter) as Arc<dyn CheckpointIdCounter>,
    );
    // The pointer a non-durable checkpoint publishes is the pointer that cannot be
    // restored from.
    let published = JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap()
        .initialize_location_for_checkpoint(3)
        .unwrap()
        .create_metadata_output_stream()
        .unwrap()
        .close_and_get_location()
        .unwrap()
        .external_pointer()
        .to_owned();
    let sentinel = "<checkpoint-not-externally-addressable>";
    assert_eq!(published, sentinel);
    let settings = SavepointRestoreSettings::for_path(published);
    let error = coordinator.restore_savepoint(&settings, &[]).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert_eq!(
        error.to_string(),
        format!(
            "Cannot find checkpoint or savepoint file/directory '{sentinel}' on file system 'file'."
        )
    );
    assert!(store.get_latest_checkpoint().is_none());
}

/// `restore_savepoint` passes `allow_non_restored_state` through to
/// `load_and_validate_checkpoint` unchanged: a checkpoint with state for an
/// operator absent from `tasks` is rejected when `false`, matching
/// `load_and_validate_checkpoint`'s own existing, already-pinned rule
/// (`checkpoints_load_and_validate.rs`); this only pins that
/// `restore_savepoint` actually forwards the real flag instead of a fixed
/// one.
#[test]
fn restore_savepoint_rejects_unmatched_operator_state_unless_allowed() {
    let dir = tempfile::tempdir().unwrap();
    let matched_op = OperatorId::new(1);
    let orphaned_op = OperatorId::new(2);
    let matched_state = restore_operator_state(matched_op, 1, 128, &[&[9]]);
    let orphaned_state = restore_operator_state(orphaned_op, 1, 128, &[&[9]]);
    let (storage, pointer) =
        write_real_checkpoint(dir.path(), JOB_ID, 46, vec![matched_state, orphaned_state]);
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let coordinator = restore_coordinator_with_storage(
        Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
        storage,
    );
    let (vertex, _restored) = restore_vertex(vec![matched_op], 1);

    let settings = SavepointRestoreSettings::for_path(pointer.clone());
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_savepoint(
            &settings,
            &[Arc::clone(&vertex) as Arc<dyn CheckpointJobVertex>],
        )
    }));
    assert!(
        outcome.is_err(),
        "unmatched operator state must panic when allow_non_restored_state is false"
    );

    let settings = SavepointRestoreSettings::for_path_with_allow_non_restored_state(pointer, true);
    assert!(
        coordinator
            .restore_savepoint(&settings, &[vertex as Arc<dyn CheckpointJobVertex>])
            .unwrap()
    );
}

/// Flink `testJobGraphModificationsAreCheckedForSavepoint`: `restoreSavepoint`
/// runs the finished-state checker too, the same as the initial restore.
#[test]
fn restore_savepoint_reuses_the_finished_state_checker() {
    let dir = tempfile::tempdir().unwrap();
    let running_op = OperatorId::new(1);
    let partially_finished_op = OperatorId::new(2);
    let running_state = restore_operator_state(running_op, 1, 128, &[&[1]]);
    let mut partially_finished_state = OperatorState::new(partially_finished_op, 1, 128);
    partially_finished_state
        .put_state(0, OperatorSubtaskState::finished())
        .unwrap();
    let (storage, pointer) = write_real_checkpoint(
        dir.path(),
        JOB_ID,
        43,
        vec![running_state, partially_finished_state],
    );
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let coordinator = restore_coordinator_with_storage(
        Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
        storage,
    );
    let (vertex, _restored) = restore_vertex(vec![running_op, partially_finished_op], 1);

    let settings = SavepointRestoreSettings::for_path(pointer);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_savepoint(&settings, &[vertex])
    }));
    assert!(
        panic_text(outcome.expect_err("the finished-state checker runs for restore_savepoint too"))
            .contains("which contain mixed operator finished state")
    );
}

/// Hostile pointers resolve to a clean `Err`, never a panic: `restore_savepoint`
/// propagates `resolve_checkpoint`'s own `io::Error` unchanged.
#[test]
fn restore_savepoint_rejects_unresolvable_pointers() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(FileSystemCheckpointStorage::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    )) as Arc<dyn CheckpointStorage>;
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let coordinator =
        restore_coordinator_with_storage(store as Arc<dyn CompletedCheckpointStore>, storage);
    let (vertex, _restored) = restore_vertex(vec![OperatorId::new(99)], 1);

    for pointer in [
        "",
        "..",
        "file:",
        &dir.path().join("no-such-directory").display().to_string(),
    ] {
        let settings = SavepointRestoreSettings::for_path(pointer);
        assert!(
            coordinator
                .restore_savepoint(
                    &settings,
                    &[Arc::clone(&vertex) as Arc<dyn CheckpointJobVertex>]
                )
                .is_err(),
            "pointer {pointer:?} must be rejected with an Err, not panic or succeed"
        );
    }
}

/// A directory that exists but has no `_metadata` file in it, and a
/// truncated/corrupt `_metadata`, are both clean `Err`s too (never a
/// panic), through the same `restore_savepoint` path.
#[test]
fn restore_savepoint_rejects_a_directory_without_metadata_and_a_corrupt_metadata_file() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(FileSystemCheckpointStorage::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    )) as Arc<dyn CheckpointStorage>;
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let coordinator = restore_coordinator_with_storage(
        Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
        Arc::clone(&storage),
    );
    let (vertex, _restored) = restore_vertex(vec![OperatorId::new(99)], 1);

    let empty_checkpoint_dir = dir.path().join(JOB_ID.to_string()).join("chk-1");
    std::fs::create_dir_all(&empty_checkpoint_dir).unwrap();
    let settings = SavepointRestoreSettings::for_path(empty_checkpoint_dir.display().to_string());
    assert!(
        coordinator
            .restore_savepoint(
                &settings,
                &[Arc::clone(&vertex) as Arc<dyn CheckpointJobVertex>]
            )
            .is_err()
    );

    let corrupt_checkpoint_dir = dir.path().join(JOB_ID.to_string()).join("chk-2");
    std::fs::create_dir_all(&corrupt_checkpoint_dir).unwrap();
    std::fs::write(
        corrupt_checkpoint_dir.join("_metadata"),
        b"not a real checkpoint",
    )
    .unwrap();
    let settings = SavepointRestoreSettings::for_path(corrupt_checkpoint_dir.display().to_string());
    assert!(
        coordinator
            .restore_savepoint(&settings, &[vertex as Arc<dyn CheckpointJobVertex>])
            .is_err()
    );
}

/// A truncated `_metadata` whose operator-state count claims five entries
/// but carries none must be a clean `Err` (`UnexpectedEof` from the first
/// operator-id read), never a panic, and must not be added to the store.
#[test]
fn restore_savepoint_rejects_metadata_whose_operator_count_overruns_the_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let storage =
        FileSystemCheckpointStorage::new(Arc::new(StdFileSystem), dir.path().to_path_buf());
    let access = storage.create_checkpoint_storage(JOB_ID).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access.initialize_location_for_checkpoint(44).unwrap();
    let mut bytes = Vec::new();
    store_checkpoint_metadata(&CheckpointMetadata::new(44, Vec::new()), &mut bytes, None).unwrap();
    // Claims 5 operator states are present, but none follow: a truncated
    // read, not a panic.
    let operator_count_offset = bytes.len() - 5; // properties byte + 4-byte operator count.
    bytes[operator_count_offset..operator_count_offset + 4].copy_from_slice(&5i32.to_be_bytes());
    let mut out = location.create_metadata_output_stream().unwrap();
    out.write(&bytes).unwrap();
    let completed = out.close_and_get_location().unwrap();
    let pointer = completed.external_pointer().to_owned();

    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let coordinator = restore_coordinator_with_storage(
        store as Arc<dyn CompletedCheckpointStore>,
        Arc::new(storage) as Arc<dyn CheckpointStorage>,
    );
    let (vertex, _restored) = restore_vertex(vec![OperatorId::new(99)], 1);
    let settings = SavepointRestoreSettings::for_path(pointer);
    assert!(coordinator.restore_savepoint(&settings, &[vertex]).is_err());
}

/// A stub store whose `add_checkpoint_and_subsume_oldest_one` always
/// succeeds but whose `get_latest_checkpoint` always reports empty,
/// simulating the otherwise-unreachable race Flink's own `errorIfNoCheckpoint`
/// guards: `restore_savepoint` just added a checkpoint, then immediately
/// cannot find it again.
struct VanishingStore;

impl CompletedCheckpointStore for VanishingStore {
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        _checkpoint: Arc<CompletedCheckpoint>,
        _checkpoints_cleaner: &CheckpointsCleaner,
        _post_cleanup: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>, koral_connector_api::SourceError> {
        Ok(None)
    }

    fn get_latest_checkpoint(&self) -> Option<Arc<CompletedCheckpoint>> {
        None
    }

    fn shutdown(
        &self,
        _job_status: JobStatus,
        _checkpoints_cleaner: &CheckpointsCleaner,
    ) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }

    fn get_all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        Vec::new()
    }

    fn get_number_of_retained_checkpoints(&self) -> usize {
        0
    }

    fn get_max_number_of_retained_checkpoints(&self) -> usize {
        1
    }
}

/// Flink's `errorIfNoCheckpoint` guard inside `restoreLatestCheckpointedStateInternal`,
/// reached only from `restoreSavepoint` (`true`); the other three restore
/// entry points all pass `false` and never panic on an empty store.
#[test]
fn restore_savepoint_panics_if_the_checkpoint_cannot_be_found_again() {
    let dir = tempfile::tempdir().unwrap();
    let operator = OperatorId::new(1);
    let state = restore_operator_state(operator, 1, 128, &[&[9]]);
    let (storage, pointer) = write_real_checkpoint(dir.path(), JOB_ID, 45, vec![state]);
    let coordinator = restore_coordinator_with_storage(
        Arc::new(VanishingStore) as Arc<dyn CompletedCheckpointStore>,
        storage,
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    let settings = SavepointRestoreSettings::for_path(pointer);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_savepoint(&settings, &[vertex])
    }));
    assert!(
        panic_text(outcome.expect_err("no checkpoint found after adding one must panic"))
            .contains("No completed checkpoint available")
    );
}

/// `restore_savepoint` restores operator-coordinator state through the same
/// `RestoreIfCheckpointPresent` behavior as the initial restore: the
/// checkpoint's coordinator bytes reach every registered coordinator
/// context, tagged with the restored checkpoint id (Flink's
/// `restoreStateToCoordinators` inside the internal restore).
#[test]
fn restore_savepoint_restores_coordinator_state() {
    let dir = tempfile::tempdir().unwrap();
    let operator = OperatorId::new(1);
    let mut state = restore_operator_state(operator, 1, 128, &[&[1]]);
    state
        .set_coordinator_state(Some(coordinator_state_handle(vec![7, 8])))
        .unwrap();
    let (storage, pointer) = write_real_checkpoint(dir.path(), JOB_ID, 47, vec![state]);
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let context = RecordingCoordinatorContext::new(operator);
    let coordinator = restore_coordinator_full(
        Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
        storage,
        Arc::new(StandaloneCheckpointIdCounter::new()) as Arc<dyn CheckpointIdCounter>,
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    let settings = SavepointRestoreSettings::for_path(pointer);
    assert!(coordinator.restore_savepoint(&settings, &[vertex]).unwrap());
    assert_eq!(
        *context.resets.lock().unwrap(),
        vec![(Some(47), Some(vec![7, 8]))]
    );
}

/// A forged `_metadata` claiming checkpoint id `i64::MAX` must not panic
/// with an arithmetic overflow when `restore_savepoint` computes the next
/// checkpoint id: a decoded checkpoint id is untrusted input, the same as
/// every other value `checkpoint::metadata` decodes. The check runs before
/// the store add, so the store and the counter are both left untouched.
#[test]
fn restore_savepoint_rejects_a_checkpoint_id_that_would_overflow_the_next_id() {
    let dir = tempfile::tempdir().unwrap();
    let operator = OperatorId::new(1);
    let state = restore_operator_state(operator, 1, 128, &[&[9]]);
    let (storage, pointer) = write_real_checkpoint(dir.path(), JOB_ID, i64::MAX, vec![state]);
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(10));
    let counter = Arc::new(StandaloneCheckpointIdCounter::new());
    let coordinator = restore_coordinator_with_storage_and_counter(
        Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
        storage,
        Arc::clone(&counter) as Arc<dyn CheckpointIdCounter>,
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    let settings = SavepointRestoreSettings::for_path(pointer);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.restore_savepoint(&settings, &[vertex])
    }));
    let error = outcome
        .expect("an overflowing next id must be a clean Err, never a panic")
        .expect_err("an overflowing next id must be rejected");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);

    // Neither the store nor the counter changed: the overflow is caught
    // before either is touched.
    assert_eq!(store.get_number_of_retained_checkpoints(), 0);
    assert_eq!(
        counter.get(),
        koral_runtime::checkpoint::id_counter::INITIAL_CHECKPOINT_ID
    );
}

#[test]
fn the_subtasks_restore_skips_coordinator_resets() {
    let operator = OperatorId::new(1);
    let store = restore_store(restore_checkpoint(
        3,
        HashMap::from([(operator, restore_operator_state(operator, 1, 128, &[&[1]]))]),
    ));
    let context = RecordingCoordinatorContext::new(operator);
    let coordinator = restore_coordinator_with(
        store as Arc<dyn CompletedCheckpointStore>,
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    assert_eq!(
        coordinator.restore_latest_checkpointed_state_to_subtasks(&[vertex]),
        Some(3)
    );
    assert!(context.resets.lock().unwrap().is_empty());
}

#[test]
fn completion_notifies_operator_coordinators() {
    let operator = OperatorId::new(1);
    let context = RecordingCoordinatorContext::new(operator);
    let fixture = completion_fixture_full_with_coordinators(
        Arc::new(StandaloneCompletedCheckpointStore::new(10)),
        Arc::new(JobManagerCheckpointStorage::new()),
        1,
        1,
        0,
        Arc::new(Mutex::new(Vec::new())),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();
    assert!(
        fixture
            .acknowledge(checkpoint_id, &fixture.tasks[0], 1)
            .expect("the checkpoint completes")
    );
    assert!(future.get().is_ok());
    assert_eq!(*context.completed.lock().unwrap(), vec![checkpoint_id]);
}

#[test]
fn a_decline_notifies_operator_coordinators() {
    let operator = OperatorId::new(1);
    let context = RecordingCoordinatorContext::new(operator);
    let fixture = completion_fixture_full_with_coordinators(
        Arc::new(StandaloneCompletedCheckpointStore::new(10)),
        Arc::new(JobManagerCheckpointStorage::new()),
        1,
        1,
        0,
        Arc::new(Mutex::new(Vec::new())),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let future = fixture.coordinator.trigger_checkpoint(false);
    fixture.executor.run_all();
    let checkpoint_id = fixture.only_pending_id();
    fixture
        .coordinator
        .receive_decline_message(DeclineCheckpoint::new(
            JOB_ID,
            checkpoint_id,
            fixture.tasks[0].attempt(),
            CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        ));
    assert!(future.get().is_err());
    assert_eq!(*context.aborted.lock().unwrap(), vec![checkpoint_id]);
}

#[test]
fn a_trigger_failure_aborts_current_coordinator_triggering() {
    let operator = OperatorId::new(1);
    let context = RecordingCoordinatorContext::new(operator);
    let (coordinator, executor, _timer, _counter, _manager) = trigger_fixture_with_cleaner(
        Arc::new(PanicPlanCalculator {
            task: Arc::new(PanicTask),
        }),
        recording_callback(),
        CheckpointsCleaner::new(),
        Arc::new(TestExecutor::new()),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert!(future.get().is_err());
    assert_eq!(context.abort_current.load(Ordering::SeqCst), 1);
}

#[test]
fn an_abort_notifies_coordinators_even_when_the_failure_callback_panics() {
    let operator = OperatorId::new(1);
    let context = RecordingCoordinatorContext::new(operator);
    let task = Arc::new(AckTask {
        attempt: ExecutionAttemptId::new(0, 0),
        operator_id: operator,
        completed: Arc::new(Mutex::new(Vec::new())),
        events: Arc::new(Mutex::new(Vec::new())),
    });
    let plan = Arc::new(DynamicPlan {
        tasks: vec![Arc::clone(&task) as Arc<dyn CheckpointTask>],
    });
    let executor = Arc::new(TestExecutor::new());
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            CheckpointCoordinatorConfiguration::builder()
                .set_random_source(no_initial_delay)
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .build(),
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(
                0,
                Arc::new(PanickingCallback),
            )),
            Arc::new(DynamicPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
            vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
        )
        .expect("the coordinator is constructed"),
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let _ = future;
    let checkpoint_id = *coordinator.get_pending_checkpoints().keys().next().unwrap();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        coordinator.abort_pending_checkpoints(CheckpointException::new(
            CheckpointFailureReason::CheckpointDeclined,
        ));
    }));
    assert!(outcome.is_err());
    assert_eq!(*context.aborted.lock().unwrap(), vec![checkpoint_id]);
}

#[test]
fn restoring_a_coordinator_without_state_passes_no_data() {
    let operator = OperatorId::new(1);
    let store = restore_store(restore_checkpoint(
        11,
        HashMap::from([(operator, restore_operator_state(operator, 1, 128, &[&[1]]))]),
    ));
    let context = RecordingCoordinatorContext::new(operator);
    let coordinator = restore_coordinator_with(
        store as Arc<dyn CompletedCheckpointStore>,
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);

    assert!(coordinator.restore_initial_checkpoint_if_present(&[vertex], false));
    assert_eq!(*context.resets.lock().unwrap(), vec![(Some(11), None)]);
}

// --- end-to-end coordinator holder ---------------------------------------

struct HolderExecutor {
    current: AtomicBool,
    tasks: Mutex<Vec<Box<dyn FnOnce() + Send + 'static>>>,
}

impl HolderExecutor {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            current: AtomicBool::new(false),
            tasks: Mutex::new(Vec::new()),
        })
    }

    fn run<R>(&self, action: impl FnOnce() -> R) -> R {
        self.current.store(true, Ordering::SeqCst);
        let result = action();
        self.current.store(false, Ordering::SeqCst);
        result
    }

    fn run_all(&self) {
        loop {
            let task = {
                let mut tasks = self.tasks.lock().unwrap();
                if tasks.is_empty() {
                    return;
                }
                tasks.remove(0)
            };
            self.current.store(true, Ordering::SeqCst);
            task();
            self.current.store(false, Ordering::SeqCst);
        }
    }
}

impl koral_runtime::executor_notifier::Executor for HolderExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push(task);
    }
}

impl koral_runtime::coordination::CoordinatorExecutor for HolderExecutor {
    fn is_current_thread(&self) -> bool {
        self.current.load(Ordering::SeqCst)
    }

    fn name(&self) -> &str {
        "holder"
    }
}

type EndToEndResets = Mutex<Vec<(Option<u64>, Option<Vec<u8>>)>>;
type TriggerRecords = Arc<Mutex<Vec<(i64, usize)>>>;

#[derive(Default)]
struct EndToEndCoordinator {
    snapshots: Mutex<Vec<u64>>,
    completed: Mutex<Vec<u64>>,
    aborted: Mutex<Vec<u64>>,
    resets: EndToEndResets,
    fail_snapshot: AtomicBool,
}

impl koral_runtime::coordination::OperatorCoordinator for EndToEndCoordinator {
    fn start(&mut self) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }

    fn handle_event_from_operator(
        &mut self,
        _subtask: usize,
        _attempt_number: usize,
        _event: Box<dyn koral_runtime::coordination::OperatorEvent>,
    ) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }

    fn checkpoint_coordinator(
        &mut self,
        checkpoint_id: u64,
        result: CompletableFuture<Vec<u8>>,
    ) -> Result<(), koral_connector_api::SourceError> {
        self.snapshots.lock().unwrap().push(checkpoint_id);
        if self.fail_snapshot.load(Ordering::SeqCst) {
            return Err(Box::new(std::io::Error::other("snapshot failed")));
        }
        result.complete(vec![9]);
        Ok(())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) {
        self.completed.lock().unwrap().push(checkpoint_id);
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) {
        self.aborted.lock().unwrap().push(checkpoint_id);
    }

    fn reset_to_checkpoint(
        &mut self,
        checkpoint_id: Option<u64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), koral_connector_api::SourceError> {
        self.resets
            .lock()
            .unwrap()
            .push((checkpoint_id, checkpoint_data.map(<[u8]>::to_vec)));
        Ok(())
    }

    fn subtask_reset(&mut self, _subtask: usize, _checkpoint_id: Option<u64>) {}

    fn execution_attempt_failed(
        &mut self,
        _subtask: usize,
        _attempt_number: usize,
        _reason: Option<String>,
    ) {
    }

    fn execution_attempt_ready(
        &mut self,
        _subtask: usize,
        _attempt_number: usize,
        _gateway: Arc<dyn koral_runtime::coordination::SubtaskGateway>,
    ) {
    }
}

struct HolderAccess {
    attempt: ExecutionAttemptId,
}

impl koral_runtime::coordination::SubtaskAccess for HolderAccess {
    fn attempt(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn subtask(&self) -> usize {
        0
    }

    fn is_running(&self) -> bool {
        true
    }

    fn send_event(
        &self,
        _event: Box<dyn koral_runtime::coordination::OperatorEvent>,
    ) -> CompletableFuture<()> {
        CompletableFuture::completed(())
    }
}

struct HolderAccessFactory;

impl koral_runtime::coordination::SubtaskAccessFactory for HolderAccessFactory {
    fn accesses_for_subtask(
        &self,
        subtask: usize,
    ) -> Vec<Arc<dyn koral_runtime::coordination::SubtaskAccess>> {
        if subtask == 0 {
            vec![Arc::new(HolderAccess {
                attempt: ExecutionAttemptId::new(0, 0),
            })]
        } else {
            Vec::new()
        }
    }
}

#[allow(clippy::type_complexity)]
fn end_to_end_fixture() -> (
    Arc<CheckpointCoordinator>,
    Arc<TestExecutor>,
    Arc<HolderExecutor>,
    Arc<Mutex<EndToEndCoordinator>>,
    Arc<ProbeTask>,
    TriggerRecords,
    Arc<OperatorCoordinatorHolder>,
    Arc<CheckpointFailureManager>,
) {
    let operator = OperatorId::new(1);
    let holder_executor = HolderExecutor::new();
    let coordinator_state = Arc::new(Mutex::new(EndToEndCoordinator::default()));
    let holder = OperatorCoordinatorHolder::create(
        operator,
        Box::new(HolderCoordinator(Arc::clone(&coordinator_state))),
        Arc::clone(&holder_executor) as Arc<dyn CoordinatorExecutor>,
        Arc::new(HolderAccessFactory),
        1,
        128,
    );
    let triggered = Arc::new(Mutex::new(Vec::new()));
    let task = Arc::new(ProbeTask {
        attempt: ExecutionAttemptId::new(0, 0),
        operator_id: operator,
        triggered: Arc::clone(&triggered),
        coordinator: Arc::new(Mutex::new(None)),
    });
    let plan = Arc::new(DynamicPlan {
        tasks: vec![Arc::clone(&task) as Arc<dyn CheckpointTask>],
    });
    let executor = Arc::new(TestExecutor::new());
    let failure_manager = Arc::new(CheckpointFailureManager::new(0, recording_callback()));
    let checkpoint_coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            CheckpointCoordinatorConfiguration::builder()
                .set_random_source(no_initial_delay)
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .build(),
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::clone(&failure_manager),
            Arc::new(DynamicPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
            vec![Arc::clone(&holder) as Arc<dyn OperatorCoordinatorCheckpointContext>],
        )
        .expect("the coordinator is constructed"),
    );
    *task.coordinator.lock().unwrap() = Some(Arc::downgrade(&checkpoint_coordinator));
    (
        checkpoint_coordinator,
        executor,
        holder_executor,
        coordinator_state,
        task,
        triggered,
        holder,
        failure_manager,
    )
}

struct ProbeTask {
    attempt: ExecutionAttemptId,
    operator_id: OperatorId,
    triggered: TriggerRecords,
    coordinator: Arc<Mutex<Option<std::sync::Weak<CheckpointCoordinator>>>>,
}

impl ProbeTask {
    fn attempt(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn operator_id(&self) -> OperatorId {
        self.operator_id
    }
}

impl CheckpointTask for ProbeTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(AckVertex {
            operator_id: self.operator_id,
        })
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

    fn trigger_checkpoint(&self, checkpoint_id: i64, _timestamp: i64) -> CompletableFuture<()> {
        let pending = self
            .coordinator
            .lock()
            .unwrap()
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .and_then(|coordinator| coordinator.get_pending_checkpoint(checkpoint_id));
        self.triggered.lock().unwrap().push((
            checkpoint_id,
            pending.map_or(999, |pending| {
                pending.number_of_non_acknowledged_operator_coordinators()
            }),
        ));
        CompletableFuture::completed(())
    }

    fn notify_checkpoint_complete(&self, _id: i64, _timestamp: i64, _last: i64) {}

    fn set_initial_state(&self, _restore: JobManagerTaskRestore) {}
}

struct HolderCoordinator(Arc<Mutex<EndToEndCoordinator>>);

impl koral_runtime::coordination::OperatorCoordinator for HolderCoordinator {
    fn start(&mut self) -> Result<(), koral_connector_api::SourceError> {
        self.0.lock().unwrap().start()
    }

    fn close(&mut self) -> Result<(), koral_connector_api::SourceError> {
        self.0.lock().unwrap().close()
    }

    fn handle_event_from_operator(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        event: Box<dyn koral_runtime::coordination::OperatorEvent>,
    ) -> Result<(), koral_connector_api::SourceError> {
        self.0
            .lock()
            .unwrap()
            .handle_event_from_operator(subtask, attempt_number, event)
    }

    fn checkpoint_coordinator(
        &mut self,
        checkpoint_id: u64,
        result: CompletableFuture<Vec<u8>>,
    ) -> Result<(), koral_connector_api::SourceError> {
        self.0
            .lock()
            .unwrap()
            .checkpoint_coordinator(checkpoint_id, result)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) {
        self.0
            .lock()
            .unwrap()
            .notify_checkpoint_complete(checkpoint_id)
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) {
        self.0
            .lock()
            .unwrap()
            .notify_checkpoint_aborted(checkpoint_id)
    }

    fn reset_to_checkpoint(
        &mut self,
        checkpoint_id: Option<u64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), koral_connector_api::SourceError> {
        self.0
            .lock()
            .unwrap()
            .reset_to_checkpoint(checkpoint_id, checkpoint_data)
    }

    fn subtask_reset(&mut self, subtask: usize, checkpoint_id: Option<u64>) {
        self.0.lock().unwrap().subtask_reset(subtask, checkpoint_id)
    }

    fn execution_attempt_failed(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        reason: Option<String>,
    ) {
        self.0
            .lock()
            .unwrap()
            .execution_attempt_failed(subtask, attempt_number, reason)
    }

    fn execution_attempt_ready(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        gateway: Arc<dyn koral_runtime::coordination::SubtaskGateway>,
    ) {
        self.0
            .lock()
            .unwrap()
            .execution_attempt_ready(subtask, attempt_number, gateway)
    }
}

#[test]
fn a_real_holder_snapshots_before_the_barrier_and_is_notified_on_completion() {
    let (coordinator, executor, holder_executor, state, task, triggered, _holder, _manager) =
        end_to_end_fixture();
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    holder_executor.run_all();
    executor.run_all();
    let checkpoint_id = *coordinator.get_pending_checkpoints().keys().next().unwrap();
    assert_eq!(
        *state.lock().unwrap().snapshots.lock().unwrap(),
        vec![checkpoint_id as u64]
    );
    assert_eq!(
        *triggered.lock().unwrap(),
        vec![(checkpoint_id, 0)],
        "the task barrier is dispatched only after the coordinator state is acknowledged"
    );
    let snapshot =
        TaskStateSnapshot::new().with_state(task.operator_id(), operator_subtask_state(vec![1]));
    assert!(
        coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new_with_subtask_state(
                JOB_ID,
                checkpoint_id,
                task.attempt(),
                snapshot,
            ))
            .expect("the acknowledgement is accepted")
    );
    assert!(future.get_timeout(Duration::from_secs(2)).is_ok());
    holder_executor.run_all();
    assert_eq!(
        *state.lock().unwrap().completed.lock().unwrap(),
        vec![checkpoint_id as u64]
    );

    // The triggering flag was reset, so the next request starts.
    let _second = coordinator.trigger_checkpoint(false);
    executor.run_all();
    holder_executor.run_all();
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);
}

#[test]
fn a_real_holder_is_aborted_when_the_checkpoint_is_declined() {
    let (coordinator, executor, holder_executor, state, task, _triggered, holder, _manager) =
        end_to_end_fixture();
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    holder_executor.run_all();
    executor.run_all();
    let checkpoint_id = *coordinator.get_pending_checkpoints().keys().next().unwrap();
    coordinator.receive_decline_message(DeclineCheckpoint::new(
        JOB_ID,
        checkpoint_id,
        task.attempt(),
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
    ));
    assert!(future.get_timeout(Duration::from_secs(2)).is_err());
    holder_executor.run_all();
    assert_eq!(
        *state.lock().unwrap().aborted.lock().unwrap(),
        vec![checkpoint_id as u64]
    );
    assert!(
        holder.marked_checkpoint_ids_for_testing(0).is_empty(),
        "abort opens and unmarks the gateway"
    );
}

#[test]
fn a_coordinator_snapshot_failure_aborts_before_the_task_barrier() {
    let (coordinator, executor, holder_executor, state, _task, triggered, holder, _manager) =
        end_to_end_fixture();
    state
        .lock()
        .unwrap()
        .fail_snapshot
        .store(true, Ordering::SeqCst);
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    holder_executor.run_all();
    executor.run_all();
    let error = future
        .get_timeout(Duration::from_secs(2))
        .expect_err("the snapshot failure fails the checkpoint");
    assert!(error.to_string().contains("Trigger checkpoint failure."));
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
    assert!(triggered.lock().unwrap().is_empty());
    holder_executor.run_all();
    assert!(holder.marked_checkpoint_ids_for_testing(0).is_empty());

    // The failure reset the triggering flag; a retry is accepted.
    state
        .lock()
        .unwrap()
        .fail_snapshot
        .store(false, Ordering::SeqCst);
    let _retry = coordinator.trigger_checkpoint(false);
    executor.run_all();
    holder_executor.run_all();
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);
}

struct FailingPlanCalculator;

impl CheckpointPlanCalculator for FailingPlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        let future = CompletableFuture::new();
        future.complete_checkpoint_failure(CheckpointException::new(
            CheckpointFailureReason::NotAllRequiredTasksRunning,
        ));
        future
    }
}

#[test]
fn a_plan_failure_aborts_current_coordinator_triggering() {
    let context = RecordingCoordinatorContext::new(OperatorId::new(1));
    let (coordinator, executor, _timer, _counter, _manager) = trigger_fixture_with_cleaner(
        Arc::new(FailingPlanCalculator),
        recording_callback(),
        CheckpointsCleaner::new(),
        Arc::new(TestExecutor::new()),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert!(future.get_timeout(Duration::from_secs(2)).is_err());
    assert_eq!(context.abort_current.load(Ordering::SeqCst), 1);
}

#[test]
fn an_abort_during_the_snapshot_wait_releases_the_gateway() {
    let (coordinator, executor, holder_executor, _state, task, _triggered, holder, manager) =
        end_to_end_fixture();
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let checkpoint_id = *coordinator.get_pending_checkpoints().keys().next().unwrap();
    // The coordinator snapshot is still queued on the holder executor.
    coordinator.receive_decline_message(DeclineCheckpoint::new(
        JOB_ID,
        checkpoint_id,
        task.attempt(),
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
    ));
    assert!(future.get_timeout(Duration::from_secs(2)).is_err());
    holder_executor.run_all();
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
    assert!(
        holder.marked_checkpoint_ids_for_testing(0).is_empty(),
        "a disposed pending checkpoint leaves no stale mark"
    );
    assert!(
        manager.reported_exceptions().contains(&(
            CheckpointFailureReason::TriggerCheckpointFailure,
            checkpoint_id
        )),
        "the disposed-success arm reports under the checkpoint id"
    );
    let _retry = coordinator.trigger_checkpoint(false);
    executor.run_all();
    holder_executor.run_all();
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);
}

#[test]
fn a_snapshot_failure_resets_the_triggering_flag_and_aborts_current() {
    let context = RecordingCoordinatorContext::new(OperatorId::new(1));
    context.fail_snapshot.store(true, Ordering::SeqCst);
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let (coordinator, executor, _timer, _counter, _manager) = trigger_fixture_with_cleaner(
        Arc::new(TestPlanCalculator { plan }),
        recording_callback(),
        CheckpointsCleaner::new(),
        Arc::new(TestExecutor::new()),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let _ = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert_eq!(context.abort_current.load(Ordering::SeqCst), 1);
    // The triggering flag was reset: a retry is accepted and fails again.
    let retry = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let retry_error = retry
        .get_timeout(Duration::from_secs(2))
        .expect_err("the retry is accepted and fails");
    assert!(
        retry_error
            .to_string()
            .contains("Trigger checkpoint failure.")
    );
    assert_eq!(context.abort_current.load(Ordering::SeqCst), 2);
}

#[test]
fn a_coordinator_state_acknowledgement_failure_resets_the_triggering_flag() {
    let operator = OperatorId::new(1);
    let first = RecordingCoordinatorContext::new(operator);
    let second = RecordingCoordinatorContext::new(operator);
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let (coordinator, executor, _timer, _counter, _manager) = trigger_fixture_with_cleaner(
        Arc::new(TestPlanCalculator { plan }),
        recording_callback(),
        CheckpointsCleaner::new(),
        Arc::new(TestExecutor::new()),
        vec![
            Arc::clone(&first) as Arc<dyn OperatorCoordinatorCheckpointContext>,
            Arc::clone(&second) as Arc<dyn OperatorCoordinatorCheckpointContext>,
        ],
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let error = future
        .get_timeout(Duration::from_secs(2))
        .expect_err("the duplicate coordinator state fails the checkpoint");
    assert!(
        error
            .to_string()
            .contains("Coordinator state not acknowledged successfully")
    );
    assert_eq!(first.abort_current.load(Ordering::SeqCst), 1);
    assert_eq!(second.abort_current.load(Ordering::SeqCst), 1);

    let retry = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let retry_error = retry
        .get_timeout(Duration::from_secs(2))
        .expect_err("the retry is accepted and fails");
    assert!(
        retry_error
            .to_string()
            .contains("Coordinator state not acknowledged successfully")
    );
    assert_eq!(first.abort_current.load(Ordering::SeqCst), 2);
    assert_eq!(second.abort_current.load(Ordering::SeqCst), 2);
}

#[test]
fn a_panicking_abort_in_the_snapshot_continuation_does_not_wedge_the_coordinator() {
    let cleaner = CheckpointsCleaner::new();
    let context = RecordingCoordinatorContext::new(OperatorId::new(1));
    let (coordinator, executor, _timer, _counter, _manager) = trigger_fixture_with_cleaner(
        Arc::new(PanicPlanCalculator {
            task: Arc::new(PanicTask),
        }),
        recording_callback(),
        cleaner.clone(),
        Arc::new(TestExecutor::new()),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let _ = cleaner.close_async();
    let _first = coordinator.trigger_checkpoint(false);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        executor.run_all();
    }));
    assert!(outcome.is_err(), "the abort panic is resumed");
    let retry = coordinator.trigger_checkpoint(false);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        executor.run_all();
    }));
    assert!(outcome.is_err(), "the retry is accepted and panics again");
    assert!(retry.get_timeout(Duration::from_secs(2)).is_err());
    assert_eq!(
        context.abort_current.load(Ordering::SeqCst),
        2,
        "the panic finally-equivalent reset and pumped the retry"
    );
}

#[test]
fn a_restore_with_a_real_holder_resets_the_coordinator_on_its_thread() {
    let operator = OperatorId::new(1);
    let mut state = restore_operator_state(operator, 1, 128, &[&[1]]);
    state
        .set_coordinator_state(Some(coordinator_state_handle(vec![7])))
        .unwrap();
    let store = restore_store(restore_checkpoint(9, HashMap::from([(operator, state)])));
    let holder_executor = HolderExecutor::new();
    let coordinator_state = Arc::new(Mutex::new(EndToEndCoordinator::default()));
    let holder = OperatorCoordinatorHolder::create(
        operator,
        Box::new(HolderCoordinator(Arc::clone(&coordinator_state))),
        Arc::clone(&holder_executor) as Arc<dyn CoordinatorExecutor>,
        Arc::new(HolderAccessFactory),
        1,
        128,
    );
    let (vertex, _restored) = restore_vertex(vec![operator], 1);
    let coordinator = restore_coordinator_with(
        store as Arc<dyn CompletedCheckpointStore>,
        vec![holder as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let restored = holder_executor
        .run(|| coordinator.restore_latest_checkpointed_state_to_all(&[vertex], false));
    assert!(restored);
    assert_eq!(
        *coordinator_state.lock().unwrap().resets.lock().unwrap(),
        vec![(Some(9), Some(vec![7]))]
    );
}

#[test]
fn a_snapshot_success_after_the_pending_checkpoint_was_aborted_releases_the_gateway() {
    let context = RecordingCoordinatorContext::new(OperatorId::new(1));
    context.hold_snapshot.store(true, Ordering::SeqCst);
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let (coordinator, executor, _timer, _counter, manager) = trigger_fixture_with_cleaner(
        Arc::new(TestPlanCalculator { plan }),
        recording_callback(),
        CheckpointsCleaner::new(),
        Arc::new(TestExecutor::new()),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let checkpoint_id = *coordinator.get_pending_checkpoints().keys().next().unwrap();
    coordinator.receive_decline_message(DeclineCheckpoint::new(
        JOB_ID,
        checkpoint_id,
        ExecutionAttemptId::new(0, 0),
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
    ));
    assert!(future.get_timeout(Duration::from_secs(2)).is_err());
    context
        .held_snapshot
        .lock()
        .unwrap()
        .take()
        .expect("the snapshot is waiting")
        .complete(Vec::new());
    executor.run_all();
    assert_eq!(context.abort_current.load(Ordering::SeqCst), 1);
    assert!(
        manager.reported_exceptions().contains(&(
            CheckpointFailureReason::TriggerCheckpointFailure,
            checkpoint_id
        )),
        "the disposed-success arm reports under the checkpoint id"
    );
    let _retry = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);
}

#[test]
fn a_snapshot_error_after_the_pending_checkpoint_was_aborted_reports_and_resets() {
    let context = RecordingCoordinatorContext::new(OperatorId::new(1));
    context.hold_snapshot.store(true, Ordering::SeqCst);
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let (coordinator, executor, _timer, _counter, manager) = trigger_fixture_with_cleaner(
        Arc::new(TestPlanCalculator { plan }),
        recording_callback(),
        CheckpointsCleaner::new(),
        Arc::new(TestExecutor::new()),
        vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    let checkpoint_id = *coordinator.get_pending_checkpoints().keys().next().unwrap();
    coordinator.receive_decline_message(DeclineCheckpoint::new(
        JOB_ID,
        checkpoint_id,
        ExecutionAttemptId::new(0, 0),
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
    ));
    assert!(future.get_timeout(Duration::from_secs(2)).is_err());
    context
        .held_snapshot
        .lock()
        .unwrap()
        .take()
        .expect("the snapshot is waiting")
        .complete_exceptionally("snapshot failed after abort");
    executor.run_all();
    assert_eq!(context.abort_current.load(Ordering::SeqCst), 1);
    assert!(
        manager.reported_exceptions().contains(&(
            CheckpointFailureReason::TriggerCheckpointFailure,
            checkpoint_id
        )),
        "the disposed-error arm reports under the checkpoint id"
    );
    let _retry = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 1);
}

struct ImmediateTimer;

impl koral_runtime::coordination::Timer for ImmediateTimer {
    fn schedule_once(&self, _delay: Duration, task: Box<dyn FnOnce() + Send + 'static>) {
        task();
    }
}

#[test]
fn a_pending_checkpoint_aborted_before_the_snapshot_is_skipped() {
    let context = RecordingCoordinatorContext::new(OperatorId::new(1));
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask {
            vertex: Arc::new(TestVertex),
            triggered: Arc::new(Mutex::new(Vec::new())),
        })],
    });
    let counter = Arc::new(StandaloneCheckpointIdCounter::new());
    let callback = recording_callback();
    let executor = Arc::new(TestExecutor::new());
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            CheckpointCoordinatorConfiguration::builder()
                .set_random_source(no_initial_delay)
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .build(),
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCompletedCheckpointStore::new(10)),
            Arc::clone(&counter) as Arc<dyn CheckpointIdCounter>,
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(
                0,
                Arc::clone(&callback) as Arc<dyn FailJobCallback>,
            )),
            Arc::new(TestPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(ImmediateTimer) as Arc<dyn koral_runtime::coordination::Timer>,
            vec![Arc::clone(&context) as Arc<dyn OperatorCoordinatorCheckpointContext>],
        )
        .expect("the coordinator is constructed"),
    );
    let future = coordinator.trigger_checkpoint(false);
    executor.run_all();
    assert!(future.get_timeout(Duration::from_secs(2)).is_err());
    assert_eq!(context.snapshot_calls.load(Ordering::SeqCst), 0);
    assert_eq!(context.abort_current.load(Ordering::SeqCst), 1);
    assert_eq!(callback.failures.lock().unwrap().len(), 1);
    assert_eq!(coordinator.get_number_of_pending_checkpoints(), 0);
}

/// The tests drive the scheduler's clock by hand: no initial delay, as Flink's tests that do.
fn no_initial_delay(_low: i64, _high: i64) -> i64 {
    0
}

/// Flink `getInitialTriggeringDelay`: between the minimum pause and the interval (inclusive),
/// from the injected source of randomness; the default source stays in that range.
#[test]
fn the_initial_triggering_delay_is_between_the_minimum_pause_and_the_interval() {
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_checkpoint_interval(1_000)
        .set_min_pause_between_checkpoints(100)
        .set_random_source(|low, high| {
            assert_eq!((low, high), (100, 1_001));
            high - 1
        })
        .build();
    assert_eq!(configuration.initial_triggering_delay(), 1_000);

    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_checkpoint_interval(1_000)
        .set_min_pause_between_checkpoints(100)
        .build();
    for _ in 0..200 {
        let delay = configuration.initial_triggering_delay();
        assert!((100..=1_000).contains(&delay), "{delay}");
    }
}
