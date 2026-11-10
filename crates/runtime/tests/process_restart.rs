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
// Modified for Koral from flink-runtime checkpoint/CheckpointCoordinator.java's
// restoreSavepoint and its callers, as a whole-process restart, at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! A whole-process restart: a real `_metadata` file is written to a durable
//! directory by one set of in-memory objects (coordinator, store, id
//! counter, storage access), every one of those objects is then dropped,
//! and a fresh set of objects over the *same* directory restores from the
//! checkpoint's explicit pointer.
//!
//! `a_second_os_process_restores_a_real_checkpoint_from_an_explicit_path`
//! is the real two-OS-process version: the test binary re-executes itself
//! (`std::env::current_exe()`) once per phase, with an environment
//! variable naming the shared tempdir and selecting which phase to run,
//! and a handoff file in that directory carries the checkpoint id and
//! pointer from the first child to the second. Phase 1 and phase 2 each
//! run in their own, separate process; the driver test only orchestrates
//! the two child processes and asserts on the files they leave behind
//! and their exit status.
//! `a_fresh_set_of_objects_restores_a_real_checkpoint_from_an_explicit_path`
//! keeps the same two phases in-process, as a second, faster check of the
//! same restore logic; it is not itself the process-restart test.
//!
//! What this proves is a *pointer-only* restore: phase 2 builds its
//! storage over the same directory, but `restore_savepoint` resolves the
//! checkpoint entirely from the absolute pointer's own path, so an
//! unrelated empty base directory in phase 2 would also pass. The test
//! therefore does not assert that phase 2's storage is rooted at phase 1's
//! directory; only the pointer identifies the checkpoint.
//!
//! Portability limitation, recorded rather than worked around: the
//! metadata-path assertion derives a file path by stripping a literal
//! `file:` prefix and then treats the remainder as a local path with Unix
//! separators. That matches how this port writes every durable pointer on
//! the supported local file system; it is not a claim about Windows or
//! other path conventions.
//!
//! Three `CheckpointTask`s stand in for a source, a writer and a
//! committer. The source and writer's checkpointed state is each a single
//! byte (the same `operator_subtask_state` helper every other coordinator
//! test in this suite uses for a real, inline `ByteStreamStateHandle`),
//! standing in for a source's read offset and a writer's one buffered
//! record. The committer runs the real `committer::CommitterOperator`: it
//! buffers one real committable at checkpoint time (never committing it,
//! since nothing calls `notify_checkpoint_complete` before the simulated
//! crash) and snapshots its real `CommittableCollector` state through the
//! operator state backend, the same as production code. After the
//! restore, a fresh `CommitterOperator` is opened from that restored
//! state through `StateInitializationContext::from_task_restore`, which
//! (Flink `initializeState`) commits everything pending as soon as it is
//! opened; the committed items are asserted to contain the one pending
//! committable exactly once -- a real commit through the real committer,
//! not a value copied into a `Vec` by the test itself.

use koral_runtime::checkpoint::value::CheckpointType;
use koral_runtime::checkpoint::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointCoordinatorConfiguration,
    CheckpointFailureManager, CheckpointIdCounter, CheckpointJobVertex, CheckpointPlan,
    CheckpointPlanCalculator, CheckpointTask, CheckpointsCleaner, CompletedCheckpointStore,
    FailJobCallback, JobManagerTaskRestore, OperatorSubtaskState, RecoveryClaimMode,
    SavepointRestoreSettings, StandaloneCheckpointIdCounter, StandaloneCompletedCheckpointStore,
    TaskStateSnapshot,
};
use koral_runtime::committable::CommittableMessage;
use koral_runtime::committer::CommitterOperator;
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{ExecutionAttemptId, JobId};
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::graph::OperatorIdPair;
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::operators::{Input, Output, StreamOperator, StreamOperatorParameters};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::state::filesystem::METADATA_FILE_NAME;
use koral_runtime::state::filesystem_checkpoint_storage::FileSystemCheckpointStorage;
use koral_runtime::state::{
    ByteStreamStateHandle, CheckpointStorage, CheckpointStreamFactory, DefaultOperatorStateBackend,
    OperatorStreamStateHandle, StateInitializationContext,
};
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::test_utils::{
    CollectingOutput, TestExecutor, TestProcessingTimeService, TestTimer,
};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const JOB_ID: JobId = JobId::new(99);
const SOURCE_OP: OperatorId = OperatorId::new(1);
const WRITER_OP: OperatorId = OperatorId::new(2);
const COMMITTER_OP: OperatorId = OperatorId::new(3);
const PENDING_COMMITTABLE: &[u8] = b"pending-commit-1";

/// A managed-operator-state handle carrying one byte, matching the
/// `checkpoint_coordinator.rs` suite's own helper of the same name.
fn operator_subtask_state(bytes: Vec<u8>) -> OperatorSubtaskState {
    OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        koral_runtime::state::OperatorStatePartitions::new(),
        Arc::new(ByteStreamStateHandle::new("test", bytes)),
    ))))
}

fn subtask_state_byte(state: &OperatorSubtaskState) -> u8 {
    let handle = state
        .managed_operator_state()
        .expect("a managed operator state handle is present");
    let mut input = handle.delegate_state_handle().open_input_stream().unwrap();
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(&mut input, &mut bytes).unwrap();
    assert_eq!(bytes.len(), 1, "every task in this test writes one byte");
    bytes[0]
}

struct RecordingCommitter {
    committed: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl koral_connector_api::Committer for RecordingCommitter {
    fn commit(
        &mut self,
        requests: &mut [koral_connector_api::CommitRequest],
    ) -> Result<(), koral_connector_api::SinkError> {
        self.committed.lock().unwrap().extend(
            requests
                .iter()
                .map(|request| request.committable().to_vec()),
        );
        Ok(())
    }
}

struct RestartTask {
    attempt: ExecutionAttemptId,
    operator_id: OperatorId,
    restored: Arc<Mutex<Option<JobManagerTaskRestore>>>,
}

impl CheckpointTask for RestartTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(RestartVertex {
            id: JobVertexId::new_random(),
            operator_id: self.operator_id,
            tasks: Vec::new(),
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

    fn set_initial_state(&self, restore: JobManagerTaskRestore) {
        *self.restored.lock().unwrap() = Some(restore);
    }

    fn notify_checkpoint_complete(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
        _last_subsumed_checkpoint_id: i64,
    ) {
    }
}

struct RestartVertex {
    id: JobVertexId,
    operator_id: OperatorId,
    tasks: Vec<Arc<RestartTask>>,
}

impl CheckpointJobVertex for RestartVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        "restart"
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
        self.tasks
            .iter()
            .map(|task| Arc::clone(task) as Arc<dyn CheckpointTask>)
            .collect()
    }
}

struct RestartPlan {
    tasks: Vec<Arc<dyn CheckpointTask>>,
}

impl koral_runtime::checkpoint::FinishedTaskStateProvider for RestartPlan {}

impl CheckpointPlan for RestartPlan {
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

struct RestartPlanCalculator {
    plan: Arc<RestartPlan>,
}

impl CheckpointPlanCalculator for RestartPlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        CompletableFuture::completed(Arc::clone(&self.plan) as Arc<dyn CheckpointPlan>)
    }
}

struct NoopFailJobCallback;

impl FailJobCallback for NoopFailJobCallback {
    fn fail_job(&self, _cause: String) {}
    fn fail_job_due_to_task_failure(
        &self,
        _cause: String,
        _failing_task: koral_runtime::coordination::ExecutionAttemptId,
    ) {
    }
}

#[allow(clippy::type_complexity)]
fn restart_vertex(
    attempt_index: usize,
    operator_id: OperatorId,
) -> (
    Arc<RestartTask>,
    Arc<dyn CheckpointJobVertex>,
    Arc<Mutex<Option<JobManagerTaskRestore>>>,
) {
    let restored = Arc::new(Mutex::new(None));
    let task = Arc::new(RestartTask {
        attempt: ExecutionAttemptId::new(attempt_index, 0),
        operator_id,
        restored: Arc::clone(&restored),
    });
    let vertex = Arc::new(RestartVertex {
        id: JobVertexId::new_random(),
        operator_id,
        tasks: vec![Arc::clone(&task)],
    }) as Arc<dyn CheckpointJobVertex>;
    (task, vertex, restored)
}

/// Builds a `CheckpointCoordinator` over `storage`/`store`/`counter`,
/// driving `tasks` through its plan.
fn build_coordinator(
    storage: Arc<dyn CheckpointStorage>,
    store: Arc<dyn CompletedCheckpointStore>,
    counter: Arc<StandaloneCheckpointIdCounter>,
    tasks: Vec<Arc<dyn CheckpointTask>>,
) -> (Arc<CheckpointCoordinator>, Arc<TestExecutor>) {
    let plan = Arc::new(RestartPlan { tasks });
    let executor = Arc::new(TestExecutor::new());
    let coordinator = Arc::new(
        CheckpointCoordinator::new(
            JOB_ID,
            CheckpointCoordinatorConfiguration::builder()
                .set_checkpoint_interval(10)
                .set_checkpoint_timeout(10)
                .set_max_concurrent_checkpoints(1)
                .build(),
            storage,
            store,
            counter,
            Arc::clone(&executor) as Arc<dyn koral_runtime::executor_notifier::Executor>,
            CheckpointsCleaner::new(),
            Arc::new(CheckpointFailureManager::new(
                0,
                Arc::new(NoopFailJobCallback) as Arc<dyn FailJobCallback>,
            )),
            Arc::new(RestartPlanCalculator { plan }),
            TestProcessingTimeService::with_current_time(0).get_clock(),
            Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
            Vec::new(),
        )
        .expect("the coordinator is constructed"),
    );
    (coordinator, executor)
}

/// Phase 1: build a real checkpoint under `dir`, then drop every
/// in-memory object. Returns the checkpoint id and its external pointer,
/// the only two things that may cross into phase 2.
fn phase_one(dir: &Path) -> (i64, String) {
    let checkpoint_id;
    let pointer;
    {
        let storage = Arc::new(FileSystemCheckpointStorage::new(
            Arc::new(StdFileSystem),
            dir.to_path_buf(),
        )) as Arc<dyn CheckpointStorage>;
        let store = Arc::new(StandaloneCompletedCheckpointStore::new(10))
            as Arc<dyn CompletedCheckpointStore>;
        let counter = Arc::new(StandaloneCheckpointIdCounter::new());

        let (source_task, _source_vertex, _source_restored) = restart_vertex(0, SOURCE_OP);
        let (writer_task, _writer_vertex, _writer_restored) = restart_vertex(1, WRITER_OP);
        let (committer_task, _committer_vertex, _committer_restored) =
            restart_vertex(2, COMMITTER_OP);
        let tasks: Vec<Arc<dyn CheckpointTask>> = vec![
            Arc::clone(&source_task) as Arc<dyn CheckpointTask>,
            Arc::clone(&writer_task) as Arc<dyn CheckpointTask>,
            Arc::clone(&committer_task) as Arc<dyn CheckpointTask>,
        ];
        let (coordinator, executor) = build_coordinator(storage.clone(), store, counter, tasks);

        let future = coordinator.trigger_checkpoint(false);
        executor.run_all();
        checkpoint_id = *coordinator
            .get_pending_checkpoints()
            .keys()
            .next()
            .expect("one pending checkpoint");

        // The source's read offset (10) and the writer's one buffered
        // record (20): plain inline bytes, as elsewhere in this suite.
        for (task, byte) in [(&source_task, 10u8), (&writer_task, 20u8)] {
            let snapshot = TaskStateSnapshot::new()
                .with_state(task.operator_id, operator_subtask_state(vec![byte]));
            coordinator
                .receive_acknowledge_message(AcknowledgeCheckpoint::new_with_subtask_state(
                    JOB_ID,
                    checkpoint_id,
                    task.attempt,
                    snapshot,
                ))
                .expect("the acknowledgement is accepted");
        }

        // The committer: a real `CommitterOperator` buffers one real
        // committable for this checkpoint. Nothing calls
        // `notify_checkpoint_complete`, so nothing is committed yet --
        // matching a crash right after finalize, before the completion
        // notification would have reached it.
        let committer_access = storage
            .create_checkpoint_storage(JOB_ID)
            .expect("a second access object over the same storage");
        committer_access
            .initialize_base_locations_for_checkpoint()
            .unwrap();
        let committer_location = committer_access
            .initialize_location_for_checkpoint(checkpoint_id)
            .unwrap();
        let committer_stream_factory: &dyn CheckpointStreamFactory = &*committer_location;
        let committer_backend = DefaultOperatorStateBackend::new();
        let committer_context = StateInitializationContext::new(None, committer_backend);
        let phase_one_committed = Arc::new(Mutex::new(Vec::new()));
        let mut committer_operator = initialized_committer(
            committer_task.operator_id,
            Box::new(RecordingCommitter {
                committed: Arc::clone(&phase_one_committed),
            }),
            &committer_context,
        );
        committer_operator
            .process_element(&StreamRecord::new(CommittableMessage::Summary {
                subtask: 0,
                checkpoint: checkpoint_id as u64,
                committables: 1,
            }))
            .unwrap();
        committer_operator
            .process_element(&StreamRecord::new(CommittableMessage::Committable {
                subtask: 0,
                checkpoint: checkpoint_id as u64,
                committable: PENDING_COMMITTABLE.to_vec(),
            }))
            .unwrap();
        assert!(
            phase_one_committed.lock().unwrap().is_empty(),
            "nothing is committed before notify_checkpoint_complete, which never runs here"
        );
        committer_operator
            .snapshot_operator_state(&koral_runtime::state::FunctionSnapshotContext::new(
                checkpoint_id,
                0,
            ))
            .unwrap();
        let committer_subtask_state = committer_context
            .operator_state_store()
            .snapshot(committer_stream_factory)
            .unwrap()
            .expect("the committer has state to snapshot");
        let committer_snapshot = TaskStateSnapshot::new()
            .with_state(committer_task.operator_id, committer_subtask_state);
        coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new_with_subtask_state(
                JOB_ID,
                checkpoint_id,
                committer_task.attempt,
                committer_snapshot,
            ))
            .expect("the committer's acknowledgement is accepted");

        let completed = future.get().expect("the checkpoint completed to disk");
        assert_eq!(completed.checkpoint_id(), checkpoint_id);
        pointer = completed.external_pointer().to_owned();
        let checkpoint_dir = PathBuf::from(
            pointer
                .strip_prefix("file:")
                .expect("a durable pointer always carries the file: prefix"),
        );
        assert!(
            checkpoint_dir.starts_with(dir),
            "the pointer must point inside the real checkpoint directory: {pointer}"
        );
        let metadata_path = checkpoint_dir.join(METADATA_FILE_NAME);
        let metadata_len = std::fs::metadata(&metadata_path)
            .unwrap_or_else(|error| {
                panic!("{} must exist on disk: {error}", metadata_path.display())
            })
            .len();
        assert!(
            metadata_len > 0,
            "{} must be a real, non-empty file",
            metadata_path.display()
        );
    }
    // `storage`, `store`, `counter`, `coordinator`, `executor` and every
    // task above are now all out of scope and dropped; nothing left over
    // is reachable from the fresh objects phase 2 builds.
    (checkpoint_id, pointer)
}

/// Phase 2: fresh objects, same directory, restore from the explicit
/// pointer phase 1 produced.
fn phase_two(dir: &Path, checkpoint_id: i64, pointer: String) {
    let fresh_storage = Arc::new(FileSystemCheckpointStorage::new(
        Arc::new(StdFileSystem),
        dir.to_path_buf(),
    )) as Arc<dyn CheckpointStorage>;
    let fresh_store =
        Arc::new(StandaloneCompletedCheckpointStore::new(10)) as Arc<dyn CompletedCheckpointStore>;
    let fresh_counter = Arc::new(StandaloneCheckpointIdCounter::new());
    let (fresh_source_task, fresh_source_vertex, fresh_source_restored) =
        restart_vertex(0, SOURCE_OP);
    let (fresh_writer_task, fresh_writer_vertex, fresh_writer_restored) =
        restart_vertex(1, WRITER_OP);
    let (fresh_committer_task, fresh_committer_vertex, fresh_committer_restored) =
        restart_vertex(2, COMMITTER_OP);
    let fresh_tasks: Vec<Arc<dyn CheckpointTask>> = vec![
        Arc::clone(&fresh_source_task) as Arc<dyn CheckpointTask>,
        Arc::clone(&fresh_writer_task) as Arc<dyn CheckpointTask>,
        Arc::clone(&fresh_committer_task) as Arc<dyn CheckpointTask>,
    ];
    let fresh_vertices = vec![
        fresh_source_vertex,
        fresh_writer_vertex,
        fresh_committer_vertex,
    ];
    let (fresh_coordinator, _fresh_executor) = build_coordinator(
        Arc::clone(&fresh_storage),
        Arc::clone(&fresh_store),
        Arc::clone(&fresh_counter),
        fresh_tasks,
    );

    let settings =
        SavepointRestoreSettings::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
            pointer,
            Some(false),
            Some(RecoveryClaimMode::Claim),
        );
    let restored_something = fresh_coordinator
        .restore_savepoint(&settings, &fresh_vertices)
        .expect("the explicit-path restore succeeds over the fresh objects");
    assert!(restored_something);

    // Operator state round-tripped through the real `_metadata` file.
    let source_state = fresh_source_restored
        .lock()
        .unwrap()
        .clone()
        .expect("the source received its restored state");
    let writer_state = fresh_writer_restored
        .lock()
        .unwrap()
        .clone()
        .expect("the writer received its restored state");
    let committer_state = fresh_committer_restored
        .lock()
        .unwrap()
        .clone()
        .expect("the committer received its restored state");
    assert_eq!(source_state.checkpoint_id(), checkpoint_id);
    assert_eq!(
        subtask_state_byte(
            source_state
                .task_state_snapshot()
                .subtask_state_by_operator_id(SOURCE_OP)
                .unwrap()
        ),
        10
    );
    assert_eq!(
        subtask_state_byte(
            writer_state
                .task_state_snapshot()
                .subtask_state_by_operator_id(WRITER_OP)
                .unwrap()
        ),
        20
    );

    // The checkpoint id counter semantics: a fresh counter starts at the
    // initial id; after this restore it must report the next id after
    // the restored checkpoint, not its own untouched default.
    assert_eq!(fresh_counter.get(), checkpoint_id + 1);

    // The completed-checkpoint store now also has the restored checkpoint,
    // over the fresh store instance, not the phase-1 one (which is gone).
    assert_eq!(fresh_store.get_latest_checkpoint_id(), checkpoint_id);
    assert_eq!(
        fresh_coordinator
            .get_latest_completed_checkpoint()
            .unwrap()
            .checkpoint_id(),
        checkpoint_id
    );
    assert!(
        !fresh_coordinator
            .get_latest_completed_checkpoint()
            .unwrap()
            .properties()
            .is_unclaimed(),
        "CLAIM mode keeps the coordinator's own (non-unclaimed) checkpoint properties"
    );
    assert_eq!(
        fresh_coordinator
            .get_latest_completed_checkpoint()
            .unwrap()
            .properties()
            .checkpoint_type(),
        CheckpointType::CHECKPOINT
    );

    // The committer re-commits exactly once, for real: opening a fresh
    // `CommitterOperator` from the restored state (Flink `initializeState`)
    // commits everything pending as part of opening it.
    let committer_context =
        StateInitializationContext::from_task_restore(Some(&committer_state), COMMITTER_OP)
            .unwrap();
    let recommitted = Arc::new(Mutex::new(Vec::new()));
    initialized_committer(
        COMMITTER_OP,
        Box::new(RecordingCommitter {
            committed: Arc::clone(&recommitted),
        }),
        &committer_context,
    );
    assert_eq!(
        *recommitted.lock().unwrap(),
        vec![PENDING_COMMITTABLE.to_vec()],
        "the one committable pending at checkpoint time is committed exactly once on restore"
    );
}

#[test]
fn a_fresh_set_of_objects_restores_a_real_checkpoint_from_an_explicit_path() {
    let dir = tempfile::tempdir().unwrap();
    let (checkpoint_id, pointer) = phase_one(dir.path());
    phase_two(dir.path(), checkpoint_id, pointer);
}

/// The env var a child process is launched with; its presence is what
/// tells `child_phase_one`/`child_phase_two` to actually run instead of
/// doing nothing, so a plain `cargo test` never recurses into a child.
const CHILD_DIR_ENV_VAR: &str = "KORAL_PROCESS_RESTART_CHILD_DIR";

#[test]
fn child_phase_one() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let (checkpoint_id, pointer) = phase_one(&dir);
    std::fs::write(
        dir.join("handoff.txt"),
        format!("{checkpoint_id}\n{pointer}"),
    )
    .unwrap();
}

#[test]
fn child_phase_two() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let handoff = std::fs::read_to_string(dir.join("handoff.txt")).unwrap();
    let (checkpoint_id, pointer) = handoff
        .split_once('\n')
        .expect("the handoff file has an id line and a pointer line");
    phase_two(&dir, checkpoint_id.parse().unwrap(), pointer.to_owned());
}

/// Flink's `initializeState` of a committer operator: it commits what is pending up to the
/// restored checkpoint as part of initializing.
fn initialized_committer(
    operator: OperatorId,
    committer: Box<dyn koral_connector_api::Committer>,
    context: &StateInitializationContext,
) -> CommitterOperator {
    let output: std::rc::Rc<std::cell::RefCell<dyn Output<CommittableMessage>>> =
        std::rc::Rc::new(std::cell::RefCell::new(CollectingOutput::<
            CommittableMessage,
        >::new()));
    let mut operator = CommitterOperator::new(
        StreamOperatorParameters::new(operator, output),
        committer,
        0,
        true,
    );
    operator.initialize_operator_state(context).unwrap();
    operator
}

/// Parses the single libtest summary line a one-test child run prints,
/// returning `(passed, failed)`. Every field is read from the summary
/// itself (`1 passed`, `0 failed`) rather than by matching a whole fixed
/// string, so the `--nocapture` output before it and the
/// `--test-threads=1`/`filtered out`/`finished in` fields after it do not
/// matter. Requiring exactly one summary line also means a noisy child
/// fails loudly instead of being misparsed.
fn parse_test_result_summary(stdout: &str) -> (usize, usize) {
    let mut summaries = stdout
        .lines()
        .filter_map(|line| line.strip_prefix("test result:"));
    let Some(summary) = summaries.next() else {
        panic!("the child printed no libtest summary line; stdout was:\n{stdout}");
    };
    assert!(
        summaries.next().is_none(),
        "the child printed more than one libtest summary line, so it did not run exactly one \
         --exact test; stdout was:\n{stdout}"
    );

    let mut passed = None;
    let mut failed = None;
    for field in summary.split(';') {
        let words: Vec<&str> = field.split_whitespace().collect();
        let Some(outcome) = words.last() else {
            continue;
        };
        let Some(count) = words
            .len()
            .checked_sub(2)
            .and_then(|index| words.get(index))
            .and_then(|count| count.parse::<usize>().ok())
        else {
            continue;
        };
        match *outcome {
            "passed" => passed = Some(count),
            "failed" => failed = Some(count),
            _ => {}
        }
    }

    let passed = passed.unwrap_or_else(|| {
        panic!("the child's summary line has no \"<n> passed\" field; stdout was:\n{stdout}")
    });
    let failed = failed.unwrap_or_else(|| {
        panic!("the child's summary line has no \"<n> failed\" field; stdout was:\n{stdout}")
    });
    (passed, failed)
}

/// Re-executes this same test binary, selecting exactly `test_name` with
/// `--exact` so the child process runs only that one `#[test]`, never the
/// whole suite (and so never this driver test itself, avoiding recursion).
/// A successful exit status alone is not enough: `--exact` with a name
/// matching no test runs zero tests and still exits 0, so the child's
/// summary must also report exactly one passed and zero failed.
fn run_child_process(test_name: &str, dir: &Path) {
    let exe = std::env::current_exe().expect("the test binary's own path");
    let output = std::process::Command::new(exe)
        .args([test_name, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_DIR_ENV_VAR, dir)
        .output()
        .expect("spawning the child test process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "child process running {test_name} exited with {}\n--- child stdout ---\n{stdout}\n--- child stderr ---\n{stderr}",
        output.status
    );
    let (passed, failed) = parse_test_result_summary(&stdout);
    assert!(
        passed == 1 && failed == 0,
        "child process running {test_name} must run exactly that one test (a renamed or missing \
         child would run zero and still exit 0), but its summary reported {passed} passed and \
         {failed} failed\n--- child stdout ---\n{stdout}\n--- child stderr ---\n{stderr}"
    );
}

/// A real second OS process restores the checkpoint the first OS process
/// wrote. The parent only orchestrates the two children and asserts on
/// their exit status and the files they left in `dir`; all of the actual
/// checkpoint-taking and restoring work (`phase_one`/`phase_two`) runs
/// inside the children, which share no process memory with the parent or
/// with each other.
#[test]
fn a_second_os_process_restores_a_real_checkpoint_from_an_explicit_path() {
    let dir = tempfile::tempdir().unwrap();
    run_child_process("child_phase_one", dir.path());
    assert!(
        dir.path().join("handoff.txt").is_file(),
        "the first child must leave a handoff file behind"
    );
    run_child_process("child_phase_two", dir.path());
}
