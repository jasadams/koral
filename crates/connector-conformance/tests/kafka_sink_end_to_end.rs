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
// Tests of the Koral Kafka sink behind the runtime.

//! The Kafka sink behind the runtime: `SinkWriterOperator`, `CommitterOperator` and the
//! checkpoint coordinator with a checkpoint directory on disk, against a real broker. The
//! first process takes checkpoints and dies by `abort` at a chosen point; a second process
//! restores from the pointer of the last checkpoint that is on disk, as a restarted job does,
//! and the records of the checkpoints that completed are on the topic exactly once, those of
//! a transaction that no checkpoint completed not at all.
//!
//! These tests need podman; see `crates/connector-kafka/tests/broker-tests`.

#[allow(dead_code)]
#[path = "support/transactional_sink.rs"]
mod transactional_sink;

use koral_connector_api::sink::{Committer, Sink, WriterInit};
use koral_connector_kafka::sink::{
    DeliveryGuarantee, EndTransactionError, KafkaCommitter, KafkaRecordSerializationSchema,
    KafkaSink, KafkaSinkContext, ProducerRecord, TransactionCoordinatorClient, TransactionEnder,
    build_transactional_id,
};
use koral_connector_kafka::test_utils::{Broker, SharedBroker};
use koral_connector_kafka::types::Properties;
use koral_runtime::checkpoint::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointCoordinatorConfiguration,
    CheckpointFailureManager, CheckpointJobVertex, CheckpointPlan, CheckpointPlanCalculator,
    CheckpointTask, CheckpointsCleaner, CompletedCheckpointStore, FailJobCallback,
    FinishedTaskStateProvider, JobManagerTaskRestore, RecoveryClaimMode, SavepointRestoreSettings,
    StandaloneCheckpointIdCounter, StandaloneCompletedCheckpointStore, TaskStateSnapshot,
};
use koral_runtime::committer::CommitterOperator;
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::ExecutionAttemptId;
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::executor_notifier::Executor;
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::sink_writer::SinkWriterOperator;
use koral_runtime::state::filesystem_checkpoint_storage::FileSystemCheckpointStorage;
use koral_runtime::state::{
    CheckpointStorage, CheckpointStreamFactory, DefaultOperatorStateBackend,
    StateInitializationContext,
};
use koral_runtime::test_utils::{TestExecutor, TestProcessingTimeService, TestTimer};
use koral_types::ChangeBatch;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use transactional_sink::{batch, values};

use koral_connector_api::SinkError;
use koral_runtime::coordination::JobId;

const JOB_ID: JobId = JobId::new(21);
const WRITER_OP: OperatorId = OperatorId::new(1);
const COMMITTER_OP: OperatorId = OperatorId::new(2);
const RETRIES: u32 = 3;

static BROKER: SharedBroker = SharedBroker::new();

fn unique(prefix: &str) -> String {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(unique(&format!("koral-conformance-{name}")));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// ----------------------------------------------------------------------------- the sink

/// A batch is one row; its record has the row as key and value.
struct RowSerializer {
    topic: String,
}

impl KafkaRecordSerializationSchema<ChangeBatch> for RowSerializer {
    fn serialize(
        &self,
        element: &ChangeBatch,
        _context: &dyn KafkaSinkContext,
        _timestamp: Option<i64>,
    ) -> Result<Option<ProducerRecord>, SinkError> {
        let rows = values(element);
        assert_eq!(rows.len(), 1, "one row per batch");
        let bytes = rows[0].to_be_bytes().to_vec();
        Ok(Some(ProducerRecord {
            topic: self.topic.clone(),
            partition: None,
            timestamp: None,
            key: Some(bytes.clone()),
            value: Some(bytes),
            headers: Vec::new(),
        }))
    }
}

fn sink(bootstrap: &str, topic: &str, prefix: &str) -> KafkaSink<ChangeBatch> {
    let mut properties = Properties::new();
    properties.set_property("bootstrap.servers", bootstrap);
    KafkaSink::<ChangeBatch>::builder()
        .set_kafka_producer_config(&properties)
        .set_delivery_guarantee(DeliveryGuarantee::ExactlyOnce)
        .set_transactional_id_prefix(prefix)
        .set_record_serializer(Arc::new(RowSerializer {
            topic: topic.to_owned(),
        }))
        .build()
}

/// Where the committer's process dies.
#[derive(Clone, Copy, Debug)]
enum CrashPoint {
    BeforeEndTxn(usize),
    AfterEndTxn(usize),
}

struct CrashingEnder {
    inner: TransactionCoordinatorClient,
    crash: Option<CrashPoint>,
    seen: AtomicUsize,
}

impl TransactionEnder for CrashingEnder {
    fn commit_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
    ) -> Result<(), EndTransactionError> {
        let index = self.seen.fetch_add(1, Ordering::SeqCst);
        if matches!(self.crash, Some(CrashPoint::BeforeEndTxn(at)) if at == index) {
            std::process::abort();
        }
        let result = self
            .inner
            .commit_transaction(transactional_id, producer_id, epoch);
        if matches!(self.crash, Some(CrashPoint::AfterEndTxn(at)) if at == index) {
            std::process::abort();
        }
        result
    }
}

fn committer(
    sink: &KafkaSink<ChangeBatch>,
    prefix: &str,
    crash: Option<CrashPoint>,
) -> Box<dyn Committer> {
    Box::new(KafkaCommitter::new(
        sink.get_kafka_producer_config().clone(),
        prefix,
        false,
        Box::new(CrashingEnder {
            inner: TransactionCoordinatorClient::new(sink.get_kafka_producer_config()).unwrap(),
            crash,
            seen: AtomicUsize::new(0),
        }),
    ))
}

// --------------------------------------------------------------------------- the task

struct SinkTask {
    attempt: ExecutionAttemptId,
    restored: Arc<Mutex<Option<JobManagerTaskRestore>>>,
}

struct SinkVertex {
    id: JobVertexId,
    tasks: Vec<Arc<SinkTask>>,
}

impl CheckpointJobVertex for SinkVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        "kafka-sink"
    }

    fn operator_ids(&self) -> Vec<OperatorId> {
        vec![WRITER_OP, COMMITTER_OP]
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

impl CheckpointTask for SinkTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(SinkVertex {
            id: JobVertexId::new_random(),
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

    fn notify_checkpoint_complete(&self, _: i64, _: i64, _: i64) {}
}

struct SinglePlan {
    tasks: Vec<Arc<dyn CheckpointTask>>,
}

impl FinishedTaskStateProvider for SinglePlan {}

impl CheckpointPlan for SinglePlan {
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

struct SinglePlanCalculator {
    plan: Arc<SinglePlan>,
}

impl CheckpointPlanCalculator for SinglePlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        CompletableFuture::completed(Arc::clone(&self.plan) as Arc<dyn CheckpointPlan>)
    }
}

struct RecordingFailJob {
    causes: Arc<Mutex<Vec<String>>>,
}

impl FailJobCallback for RecordingFailJob {
    fn fail_job(&self, cause: String) {
        self.causes.lock().unwrap().push(cause);
    }

    fn fail_job_due_to_task_failure(&self, cause: String, _failing_task: ExecutionAttemptId) {
        self.causes.lock().unwrap().push(cause);
    }
}

// ------------------------------------------------------------- one run of the job

struct Job {
    sink: KafkaSink<ChangeBatch>,
    writer: Option<SinkWriterOperator>,
    committer: Option<CommitterOperator>,
    writer_state: Option<StateInitializationContext>,
    committer_state: Option<StateInitializationContext>,
    checkpoint_coordinator: Arc<CheckpointCoordinator>,
    checkpoint_executor: Arc<TestExecutor>,
    task: Arc<SinkTask>,
    storage: Arc<dyn CheckpointStorage>,
    checkpoint_failures: Arc<Mutex<Vec<String>>>,
    prefix: String,
    crash: Option<CrashPoint>,
    next_ordinal: u128,
}

fn writer_init() -> WriterInit {
    WriterInit {
        subtask: 0,
        parallelism: 1,
        restored_checkpoint: None,
        restored: Vec::new(),
    }
}

impl Job {
    fn new(
        bootstrap: &str,
        topic: &str,
        prefix: &str,
        checkpoint_dir: &std::path::Path,
        crash: Option<CrashPoint>,
    ) -> Self {
        let task = Arc::new(SinkTask {
            attempt: ExecutionAttemptId::new(0, 0),
            restored: Arc::new(Mutex::new(None)),
        });
        let storage = Arc::new(FileSystemCheckpointStorage::new(
            Arc::new(StdFileSystem),
            checkpoint_dir.to_path_buf(),
        )) as Arc<dyn CheckpointStorage>;
        let checkpoint_executor = Arc::new(TestExecutor::new());
        let checkpoint_failures = Arc::new(Mutex::new(Vec::new()));
        let plan = Arc::new(SinglePlan {
            tasks: vec![Arc::clone(&task) as Arc<dyn CheckpointTask>],
        });
        let checkpoint_coordinator = Arc::new(
            CheckpointCoordinator::new(
                JOB_ID,
                CheckpointCoordinatorConfiguration::builder()
                    .set_checkpoint_interval(10)
                    .set_checkpoint_timeout(10)
                    .set_max_concurrent_checkpoints(1)
                    .build(),
                Arc::clone(&storage),
                Arc::new(StandaloneCompletedCheckpointStore::new(10))
                    as Arc<dyn CompletedCheckpointStore>,
                Arc::new(StandaloneCheckpointIdCounter::new()),
                Arc::clone(&checkpoint_executor) as Arc<dyn Executor>,
                CheckpointsCleaner::new(),
                Arc::new(CheckpointFailureManager::new(
                    0,
                    Arc::new(RecordingFailJob {
                        causes: Arc::clone(&checkpoint_failures),
                    }) as Arc<dyn FailJobCallback>,
                )),
                Arc::new(SinglePlanCalculator { plan }),
                TestProcessingTimeService::with_current_time(0).get_clock(),
                Arc::new(TestTimer::new()) as Arc<dyn koral_runtime::coordination::Timer>,
                vec![],
            )
            .expect("the checkpoint coordinator is constructed"),
        );
        Self {
            sink: sink(bootstrap, topic, prefix),
            writer: None,
            committer: None,
            writer_state: None,
            committer_state: None,
            checkpoint_coordinator,
            checkpoint_executor,
            task,
            storage,
            checkpoint_failures,
            prefix: prefix.to_owned(),
            crash,
            next_ordinal: 0,
        }
    }

    /// Flink initializes the operators of a chain from the last to the first: the committer
    /// commits what the checkpoint holds, and then the writer aborts what is lingering.
    fn open(&mut self, restore: Option<&JobManagerTaskRestore>) {
        let committer_context =
            StateInitializationContext::from_task_restore(restore, COMMITTER_OP).unwrap_or_else(
                |_| StateInitializationContext::new(None, DefaultOperatorStateBackend::new()),
            );
        let committer_context = if restore.is_some() {
            committer_context
        } else {
            StateInitializationContext::new(None, DefaultOperatorStateBackend::new())
        };
        self.committer = Some(
            CommitterOperator::open_with_context(
                committer(&self.sink, &self.prefix, self.crash),
                RETRIES,
                false,
                &committer_context,
            )
            .unwrap(),
        );
        self.committer_state = Some(committer_context);

        let writer_context = if restore.is_some() {
            StateInitializationContext::from_task_restore(restore, WRITER_OP).unwrap()
        } else {
            StateInitializationContext::new(None, DefaultOperatorStateBackend::new())
        };
        self.writer = Some(
            SinkWriterOperator::open_with_context(
                &self.sink as &dyn Sink,
                writer_init(),
                true,
                Rc::new(TestProcessingTimeService::new()),
                &writer_context,
            )
            .unwrap(),
        );
        self.writer_state = Some(writer_context);
    }

    fn write(&mut self, rows: std::ops::Range<i64>) {
        let writer = self.writer.as_mut().unwrap();
        for row in rows {
            self.next_ordinal += 1;
            writer
                .process_element(&batch(&[row], self.next_ordinal), None)
                .unwrap();
        }
    }

    /// Takes a checkpoint through the checkpoint coordinator, which writes it to the checkpoint
    /// directory, and returns its id and pointer. With `notify`, the task is told that the
    /// checkpoint is complete, which commits it.
    fn checkpoint(&mut self, notify: bool) -> (i64, String) {
        let future = self.checkpoint_coordinator.trigger_checkpoint(false);
        self.checkpoint_executor.run_all();
        self.checkpoint_executor.run_all();
        let checkpoint_id = *self
            .checkpoint_coordinator
            .get_pending_checkpoints()
            .keys()
            .next()
            .expect("one pending checkpoint");
        let access = self.storage.create_checkpoint_storage(JOB_ID).unwrap();
        access.initialize_base_locations_for_checkpoint().unwrap();
        let location = access
            .initialize_location_for_checkpoint(checkpoint_id)
            .unwrap();
        let stream_factory: &dyn CheckpointStreamFactory = &*location;

        // The barrier: the writer flushes and hands the committer its committables, and then
        // both snapshot their state.
        let writer = self.writer.as_mut().unwrap();
        let committer = self.committer.as_mut().unwrap();
        for message in writer
            .prepare_snapshot_pre_barrier(checkpoint_id as u64)
            .unwrap()
        {
            committer.process_message(message).unwrap();
        }
        writer
            .snapshot_state_to_context(checkpoint_id as u64)
            .unwrap();
        committer.snapshot_state_to_context().unwrap();
        let writer_state = self
            .writer_state
            .as_ref()
            .unwrap()
            .operator_state_store()
            .snapshot(stream_factory)
            .unwrap()
            .expect("the writer has state");
        let committer_state = self
            .committer_state
            .as_ref()
            .unwrap()
            .operator_state_store()
            .snapshot(stream_factory)
            .unwrap()
            .expect("the committer has state");
        self.checkpoint_coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new_with_subtask_state(
                JOB_ID,
                checkpoint_id,
                self.task.attempt,
                TaskStateSnapshot::new()
                    .with_state(WRITER_OP, writer_state)
                    .with_state(COMMITTER_OP, committer_state),
            ))
            .expect("the acknowledgement is accepted");
        let completed = future.get().expect("the checkpoint completed on disk");
        assert_eq!(completed.checkpoint_id(), checkpoint_id);
        if notify {
            self.notify_complete(checkpoint_id);
        }
        assert!(
            self.checkpoint_failures.lock().unwrap().is_empty(),
            "{:?}",
            self.checkpoint_failures.lock().unwrap()
        );
        (checkpoint_id, completed.external_pointer().to_owned())
    }

    /// The task is told that the checkpoint is complete, which commits it.
    fn notify_complete(&mut self, checkpoint_id: i64) {
        self.committer
            .as_mut()
            .unwrap()
            .notify_checkpoint_complete(checkpoint_id as u64)
            .unwrap();
    }

    /// Restores the operators from the checkpoint at `pointer`, which another job wrote.
    fn restore(&mut self, pointer: String) -> i64 {
        let vertex = Arc::new(SinkVertex {
            id: JobVertexId::new_random(),
            tasks: vec![Arc::clone(&self.task)],
        }) as Arc<dyn CheckpointJobVertex>;
        let settings =
            SavepointRestoreSettings::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
                pointer,
                Some(false),
                Some(RecoveryClaimMode::Claim),
            );
        let restored = self
            .checkpoint_coordinator
            .restore_savepoint(&settings, &[vertex])
            .expect("the restore succeeds");
        assert!(restored);
        let restore = self
            .task
            .restored
            .lock()
            .unwrap()
            .clone()
            .expect("the sink task received its state");
        self.open(Some(&restore));
        restore.checkpoint_id()
    }

    fn close(mut self) {
        if let Some(writer) = self.writer.take() {
            writer.close().unwrap();
        }
        if let Some(committer) = self.committer.take() {
            committer.close().unwrap();
        }
    }
}

fn read_values(broker: &Broker, topic: &str, read_committed: bool) -> Vec<i64> {
    let mut values: Vec<i64> = broker
        .drain_topic(topic, read_committed)
        .iter()
        .map(|r| i64::from_be_bytes(r.value.as_ref().unwrap().as_slice().try_into().unwrap()))
        .collect();
    values.sort_unstable();
    values
}

// --------------------------------------------------------------------- in one process

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_job_without_a_restore_publishes_every_checkpoint_exactly_once() {
    let broker = BROKER.acquire();
    let topic = unique("sink-plain");
    broker.create_topic(&topic, 3);
    let scratch = ScratchDir::new("sink-plain");
    let prefix = unique("prefix");
    let mut job = Job::new(
        &broker.bootstrap_servers(),
        &topic,
        &prefix,
        &scratch.0,
        None,
    );
    job.open(None);
    job.write(0..5);
    // nothing is published before the checkpoint completes
    assert_eq!(read_values(&broker, &topic, true), Vec::<i64>::new());
    job.checkpoint(true);
    assert_eq!(
        read_values(&broker, &topic, true),
        (0..5).collect::<Vec<_>>()
    );
    job.write(5..10);
    job.checkpoint(true);
    job.write(10..12);
    job.checkpoint(true);
    assert_eq!(
        read_values(&broker, &topic, true),
        (0..12).collect::<Vec<_>>()
    );
    job.close();
}

/// `KafkaSinkITCase.testWriteRecordsToKafkaWithExactlyOnceGuaranteeBatch`: without checkpoints
/// the committer commits at the end of the input.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_bounded_job_commits_at_the_end_of_the_input() {
    let broker = BROKER.acquire();
    let topic = unique("sink-bounded");
    broker.create_topic(&topic, 3);
    let prefix = unique("prefix");
    let sink = sink(&broker.bootstrap_servers(), &topic, &prefix);
    let mut writer = SinkWriterOperator::open(
        &sink as &dyn Sink,
        writer_init(),
        true,
        Rc::new(TestProcessingTimeService::new()),
    )
    .unwrap();
    let mut committer =
        CommitterOperator::open(committer(&sink, &prefix, None), RETRIES, true, None).unwrap();
    for row in 0..7 {
        writer
            .process_element(&batch(&[row], u128::try_from(row).unwrap() + 1), None)
            .unwrap();
    }
    assert_eq!(read_values(&broker, &topic, true), Vec::<i64>::new());
    for message in writer.end_input().unwrap() {
        committer.process_message(message).unwrap();
    }
    assert_eq!(read_values(&broker, &topic, true), Vec::<i64>::new());
    committer.end_input().unwrap();
    assert_eq!(
        read_values(&broker, &topic, true),
        (0..7).collect::<Vec<_>>()
    );
    writer.close().unwrap();
    committer.close().unwrap();
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_restore_in_one_process_commits_the_checkpoint_and_aborts_the_rest() {
    let broker = BROKER.acquire();
    let topic = unique("sink-restore");
    broker.create_topic(&topic, 3);
    let scratch = ScratchDir::new("sink-restore");
    let prefix = unique("prefix");
    let mut first = Job::new(
        &broker.bootstrap_servers(),
        &topic,
        &prefix,
        &scratch.0,
        None,
    );
    first.open(None);
    first.write(0..5);
    first.checkpoint(true);
    first.write(5..10);
    // the checkpoint is on disk, the committer was not told
    let (_, pointer) = first.checkpoint(false);
    first.write(10..15);
    // the first job is abandoned: dropped without an orderly shutdown, which aborts nothing
    drop(first);
    let mut second = Job::new(
        &broker.bootstrap_servers(),
        &topic,
        &prefix,
        &scratch.0,
        None,
    );
    assert_eq!(second.restore(pointer), 2);
    second.write(10..15);
    second.checkpoint(true);
    assert_eq!(
        read_values(&broker, &topic, true),
        (0..15).collect::<Vec<_>>()
    );
    second.close();
}

// ---------------------------------------------------------------------- two processes

const ROLE: &str = "KORAL_SINK_E2E_ROLE";
const DIR: &str = "KORAL_SINK_E2E_DIR";
const BOOTSTRAP: &str = "KORAL_SINK_E2E_BOOTSTRAP";
const TOPIC: &str = "KORAL_SINK_E2E_TOPIC";
const PREFIX: &str = "KORAL_SINK_E2E_PREFIX";
const CRASH: &str = "KORAL_SINK_E2E_CRASH";
const CONCURRENT: &str = "KORAL_SINK_E2E_CONCURRENT";

struct ChildEnv {
    dir: PathBuf,
    bootstrap: String,
    topic: String,
    prefix: String,
}

fn child_env(role: &str) -> Option<ChildEnv> {
    if std::env::var(ROLE).ok()? != role {
        return None;
    }
    let var = |name: &str| std::env::var(name).unwrap();
    Some(ChildEnv {
        dir: PathBuf::from(var(DIR)),
        bootstrap: var(BOOTSTRAP),
        topic: var(TOPIC),
        prefix: var(PREFIX),
    })
}

fn crash_from_env() -> Option<CrashPoint> {
    let text = std::env::var(CRASH).ok()?;
    match text.split_once(':')? {
        ("before", n) => Some(CrashPoint::BeforeEndTxn(n.parse().unwrap())),
        ("after", n) => Some(CrashPoint::AfterEndTxn(n.parse().unwrap())),
        _ => None,
    }
}

/// The first process: two checkpoints on disk, rows after them, and then death.
#[test]
#[ignore = "helper of the two-process tests"]
fn child_takes_checkpoints_and_dies() {
    let Some(env) = child_env("first") else {
        return;
    };
    let checkpoints = env.dir.join("checkpoints");
    let mut job = Job::new(
        &env.bootstrap,
        &env.topic,
        &env.prefix,
        &checkpoints,
        crash_from_env(),
    );
    job.open(None);
    job.write(0..5);
    // with concurrent checkpoints the first one is still waiting for its notification when the
    // second is taken: two transactions are prepared and none is committed
    let concurrent = std::env::var(CONCURRENT).is_ok();
    job.checkpoint(!concurrent);
    job.write(5..10);
    let (id, pointer) = job.checkpoint(false);
    std::fs::write(env.dir.join("pointer.txt"), pointer).unwrap();
    if crash_from_env().is_some() {
        // the committer dies in the commit of this checkpoint, after the checkpoint is on disk
        job.notify_complete(id);
    }
    job.write(10..15);
    // the rows after the checkpoint are sent to the broker, in the open transaction
    std::thread::sleep(Duration::from_secs(3));
    std::process::abort();
}

/// The second process: restores from the pointer, replays what came after the checkpoint and
/// takes one more.
#[test]
#[ignore = "helper of the two-process tests"]
fn child_restores_from_the_pointer() {
    let Some(env) = child_env("second") else {
        return;
    };
    let checkpoints = env.dir.join("checkpoints");
    let pointer = std::fs::read_to_string(env.dir.join("pointer.txt")).unwrap();
    let mut job = Job::new(&env.bootstrap, &env.topic, &env.prefix, &checkpoints, None);
    let restored = job.restore(pointer);
    assert_eq!(restored, 2);
    job.write(10..15);
    let (id, _) = job.checkpoint(true);
    assert_eq!(id, 3);
    job.close();
    std::fs::write(env.dir.join("finished.txt"), "finished").unwrap();
}

/// What a child process is started with.
struct ChildSpec<'a> {
    dir: &'a std::path::Path,
    broker: &'a Broker,
    topic: &'a str,
    prefix: &'a str,
    crash: Option<&'a str>,
    concurrent: bool,
}

fn run_child(test_name: &str, role: &str, spec: &ChildSpec<'_>) -> std::process::ExitStatus {
    let ChildSpec {
        dir,
        broker,
        topic,
        prefix,
        crash,
        concurrent,
    } = *spec;
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            test_name,
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(ROLE, role)
        .env(DIR, dir)
        .env(BOOTSTRAP, broker.bootstrap_servers())
        .env(TOPIC, topic)
        .env(PREFIX, prefix)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    if let Some(crash) = crash {
        command.env(CRASH, crash);
    }
    if concurrent {
        command.env(CONCURRENT, "1");
    }
    let output = command.output().expect("the child process runs");
    let signal = {
        use std::os::unix::process::ExitStatusExt;
        output.status.signal()
    };
    if !output.status.success() && signal != Some(6) {
        eprintln!(
            "child {test_name} failed: {:?}\n{}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    output.status
}

fn two_process_scenario(crash: Option<&str>, restart_broker_between: bool, concurrent: bool) {
    let broker = if restart_broker_between {
        None
    } else {
        Some(BROKER.acquire())
    };
    let dedicated;
    let broker: &Broker = match &broker {
        Some(shared) => shared,
        None => {
            dedicated = Broker::start();
            &dedicated
        }
    };
    let topic = unique("sink-two");
    broker.create_topic(&topic, 3);
    let scratch = ScratchDir::new("sink-two");
    let prefix = unique("prefix");

    let mut spec = ChildSpec {
        dir: &scratch.0,
        broker,
        topic: &topic,
        prefix: &prefix,
        crash,
        concurrent,
    };
    let status = run_child("child_takes_checkpoints_and_dies", "first", &spec);
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(6),
            "the first process dies by SIGABRT: {status:?}"
        );
    }
    assert!(
        scratch.0.join("pointer.txt").exists(),
        "the second checkpoint is on disk"
    );
    if concurrent {
        // two transactions are prepared, none is committed
        assert_eq!(read_values(broker, &topic, true), Vec::<i64>::new());
        assert_eq!(read_values(broker, &topic, false).len(), 15);
    } else if crash.is_none() {
        // the first checkpoint was committed, the second only prepared; the rows after it are
        // in an open transaction
        assert_eq!(
            read_values(broker, &topic, true),
            (0..5).collect::<Vec<_>>()
        );
        assert_eq!(read_values(broker, &topic, false).len(), 15);
    } else if crash == Some("after:1") {
        // the broker committed the second checkpoint before the committer died
        assert_eq!(
            read_values(broker, &topic, true),
            (0..10).collect::<Vec<_>>()
        );
    } else {
        assert_eq!(
            read_values(broker, &topic, true),
            (0..5).collect::<Vec<_>>()
        );
    }
    if restart_broker_between {
        broker.restart();
    }

    spec.crash = None;
    let status = run_child("child_restores_from_the_pointer", "second", &spec);
    assert!(status.success(), "the second process finishes: {status:?}");
    assert_eq!(
        std::fs::read_to_string(scratch.0.join("finished.txt")).unwrap(),
        "finished"
    );
    assert_eq!(
        read_values(broker, &topic, true),
        (0..15).collect::<Vec<_>>()
    );
    // a first process that got as far as writing rows after the checkpoint left them in an open
    // transaction, which the restore aborted before the rows were replayed
    let written_after_the_checkpoint = if crash.is_none() { 5 } else { 0 };
    assert_eq!(
        read_values(broker, &topic, false).len(),
        15 + written_after_the_checkpoint
    );
    assert!(!matches!(
        broker
            .transaction_state(&build_transactional_id(&prefix, 0, 3))
            .as_deref(),
        Some("Ongoing")
    ));
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_second_os_process_commits_the_prepared_checkpoint_and_aborts_the_rest() {
    two_process_scenario(None, false, false);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_second_os_process_after_the_committer_died_after_the_broker_applied_the_commit() {
    two_process_scenario(Some("after:1"), false, false);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_second_os_process_after_the_committer_died_before_the_commit_request() {
    two_process_scenario(Some("before:1"), false, false);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_second_os_process_after_a_broker_restart_between_the_checkpoint_and_the_restore() {
    two_process_scenario(None, true, false);
}

/// `KafkaSinkITCase.testRecoveryWithExactlyOnceGuaranteeAndConcurrentCheckpoints`: the process dies
/// with the transactions of two checkpoints prepared and none committed; the restore commits both.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_second_os_process_commits_the_transactions_of_two_outstanding_checkpoints() {
    two_process_scenario(None, false, true);
}
