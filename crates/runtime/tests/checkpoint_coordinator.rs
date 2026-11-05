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
    CheckpointPlan, CheckpointProperties, CheckpointRetentionPolicy, CheckpointTask,
    CheckpointTriggerRequest, CheckpointsCleaner, CompletedCheckpoint, FailJobCallback,
    PendingCheckpoint, StandaloneCheckpointIdCounter,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{ExecutionAttemptId, JobId};
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::state::{
    ByteStreamStateHandle, CompletedCheckpointStorageLocation, StreamStateHandle,
};
use koral_runtime::test_utils::{TestExecutor, TestProcessingTimeService};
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
}

struct TestPlan {
    tasks: Vec<Arc<TestTask>>,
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
    let (coordinator, cleaner, executor) = coordinator_with_failure(
        Arc::clone(&counter),
        Arc::clone(&callback) as Arc<dyn FailJobCallback>,
        0,
    );
    callback.link(&coordinator);
    Fixture {
        coordinator,
        callback,
        counter,
        cleaner,
        executor,
    }
}

fn coordinator_with_failure(
    counter: Arc<StandaloneCheckpointIdCounter>,
    failure: Arc<dyn FailJobCallback>,
    min_pause: i64,
) -> (
    Arc<CheckpointCoordinator>,
    CheckpointsCleaner,
    Arc<TestExecutor>,
) {
    let configuration = CheckpointCoordinatorConfiguration::builder()
        .set_checkpoint_interval(10)
        .set_checkpoint_timeout(10)
        .set_max_concurrent_checkpoints(1)
        .set_min_pause_between_checkpoints(min_pause)
        .set_tolerable_checkpoint_failure_number(0)
        .build();
    let failure_manager = Arc::new(CheckpointFailureManager::new(0, failure));
    let clock = TestProcessingTimeService::with_current_time(0).get_clock();
    let cleaner = CheckpointsCleaner::new();
    let executor = Arc::new(TestExecutor::new());
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            configuration,
            Arc::clone(&counter) as Arc<dyn koral_runtime::checkpoint::CheckpointIdCounter>,
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            cleaner.clone(),
            failure_manager,
            clock,
        )
        .expect("the coordinator is constructed"),
    );
    (coordinator, cleaner, executor)
}

fn pending(
    id: i64,
) -> (
    Arc<PendingCheckpoint>,
    CompletableFuture<Arc<CompletedCheckpoint>>,
) {
    let vertex = Arc::new(TestVertex);
    let plan = Arc::new(TestPlan {
        tasks: vec![Arc::new(TestTask { vertex })],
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
    let (coordinator, _, _) = coordinator_with_failure(
        Arc::new(StandaloneCheckpointIdCounter::new()),
        Arc::new(PanickingCallback),
        0,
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
    let (coordinator, _, _) = coordinator_with_failure(
        Arc::new(StandaloneCheckpointIdCounter::new()),
        Arc::new(RecordingCallback {
            failures: Mutex::new(Vec::new()),
            coordinator: Mutex::new(None),
            observed_pending: Mutex::new(None),
        }),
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
