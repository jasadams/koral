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
// The scheduling and trigger cases arrive with those slices; these tests cover
// construction, the pending registry, aborts and shutdown.

use koral_runtime::checkpoint::{
    CheckpointCoordinator, CheckpointCoordinatorConfiguration, CheckpointException,
    CheckpointFailureManager, CheckpointFailureReason, CheckpointIdCounter, CheckpointJobVertex,
    CheckpointPlan, CheckpointPlanCalculator, CheckpointProperties, CheckpointRetentionPolicy,
    CheckpointTask, CheckpointTriggerRequest, CheckpointsCleaner, CompletedCheckpoint,
    FailJobCallback, PendingCheckpoint, StandaloneCheckpointIdCounter,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{ExecutionAttemptId, JobId};
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::state::JobManagerCheckpointStorage;
use koral_runtime::state::{
    ByteStreamStateHandle, CompletedCheckpointStorageLocation, StreamStateHandle,
};
use koral_runtime::test_utils::{TestExecutor, TestProcessingTimeService, TestTimer};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

const JOB_ID: JobId = JobId::new(7);

struct TestVertex;

impl CheckpointJobVertex for TestVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        JobVertexId::new_random()
    }

    fn name(&self) -> &str {
        "vertex"
    }

    fn operator_ids(&self) -> Vec<OperatorId> {
        Vec::new()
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
        Arc::new(ByteStreamStateHandle::new(Vec::new()))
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
            Arc::clone(&counter) as Arc<dyn koral_runtime::checkpoint::CheckpointIdCounter>,
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            cleaner.clone(),
            failure_manager,
            Arc::new(TestPlanCalculator { plan }),
            clock,
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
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

    fn operator_ids(&self) -> Vec<OperatorId> {
        Vec::new()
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
}

struct PanicPlan {
    task: Arc<PanicTask>,
}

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
    let configuration = CheckpointCoordinatorConfiguration::builder()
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
            Arc::clone(&counter) as Arc<dyn CheckpointIdCounter>,
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            failure_manager,
            plan_calculator,
            clock,
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
        )
        .expect("the coordinator is constructed"),
    );
    (coordinator, executor, timer, counter)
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
    let (coordinator, executor, _timer, _counter) = trigger_fixture(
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
    coordinator.abort_pending_checkpoints(CheckpointException::new(
        CheckpointFailureReason::CheckpointDeclined,
    ));
    executor.run_all();
    assert!(first.get().is_err());
    // The abort post-cleanup pumps the queued manual request.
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

    let (stop_done_tx, stop_done_rx) = std::sync::mpsc::channel();
    let coordinator_for_stop = Arc::clone(&coordinator);
    let stop = std::thread::spawn(move || {
        coordinator_for_stop.stop_checkpoint_scheduler();
        stop_done_tx.send(()).expect("the test waits");
    });
    // The op lock is held across the re-arm, so stop cannot complete yet.
    assert!(
        stop_done_rx
            .recv_timeout(Duration::from_millis(20))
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
}

struct FailingTriggerPlan;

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

    fn shutdown(&self) -> CompletableFuture<()> {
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
}

struct OrderCounter {
    sink: Arc<OrderSink>,
}

impl CheckpointIdCounter for OrderCounter {
    fn start(&self) -> Result<(), koral_connector_api::SourceError> {
        Ok(())
    }
    fn shutdown(&self) -> CompletableFuture<()> {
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
        Ok(())
    }
    fn initialize_location_for_checkpoint(
        &self,
        _checkpoint_id: i64,
    ) -> std::io::Result<Box<dyn koral_runtime::state::CheckpointStorageLocation>> {
        self.sink.order.lock().unwrap().push("location");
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
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_checkpoint_interval(10)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(1)
        .set_tolerable_checkpoint_failure_number(0)
        .build();
    let sink = Arc::new(OrderSink {
        order: Mutex::new(Vec::new()),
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
            Arc::new(OrderCounter {
                sink: Arc::clone(&sink),
            }),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, failure)),
            Arc::new(TestPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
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
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .build(),
            Arc::new(JobManagerCheckpointStorage::new()),
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, recording_callback())),
            Arc::new(TestPlanCalculator { plan }),
            service.get_clock(),
            Arc::clone(&timer) as Arc<dyn koral_runtime::coordination::Timer>,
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

    let (stop_done_tx, stop_done_rx) = std::sync::mpsc::channel();
    let coordinator_for_stop = Arc::clone(&coordinator);
    let stop = std::thread::spawn(move || {
        coordinator_for_stop.stop_checkpoint_scheduler();
        stop_done_tx.send(()).expect("the test waits");
    });
    // finish() holds the op lock, so stop cannot complete during the re-arm.
    assert!(
        stop_done_rx
            .recv_timeout(Duration::from_millis(20))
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
            Arc::new(StandaloneCheckpointIdCounter::new()),
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(0, recording_callback())),
            Arc::clone(&calculator) as Arc<dyn CheckpointPlanCalculator>,
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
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
