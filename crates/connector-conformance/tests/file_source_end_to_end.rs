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
// Modified for Koral from flink-connector-files FileSourceTextLinesITCase.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The file source behind the runtime: `SourceOperator` and its reader, the real
//! `SourceCoordinator` inside an `OperatorCoordinatorHolder`, the `CheckpointCoordinator`
//! writing a checkpoint to a `FileSystemCheckpointStorage` directory, and a restore of the
//! reader and the enumerator from that checkpoint.
//!
//! `a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates` is the
//! real two-process version: the test binary runs itself once to read part of the files,
//! checkpoint, read a few more records and die by `abort`, and once more to restore from
//! the checkpoint pointer left on disk and read the rest. The in-process test runs the
//! same two phases with fresh objects in one process.
//!
//! A record is "delivered" when it was emitted before the checkpoint: those are the
//! records a downstream would have durably received. After the restore the records emitted
//! after the checkpoint are read again, so every line must appear exactly once in the
//! delivered records of the first phase followed by the records of the second.

use koral_connector_api::config::{Configuration, MemorySize};
use koral_connector_api::eventtime::{TimestampAssigner, Watermark};
use koral_connector_api::fs::Path;
use koral_connector_api::source::{Source, SourceReaderContext};
use koral_connector_api::{SimpleVersionedSerializer, SourceEvent};
use koral_connector_files::{
    FETCH_IO_SIZE, FileSource, FileSourceSplit, PendingSplitsCheckpoint, TextLineInputFormat,
};
use koral_runtime::checkpoint::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointCoordinatorConfiguration,
    CheckpointFailureManager, CheckpointJobVertex, CheckpointPlan, CheckpointPlanCalculator,
    CheckpointTask, CheckpointsCleaner, CompletedCheckpointStore, FailJobCallback,
    FinishedTaskStateProvider, JobManagerTaskRestore, OperatorSubtaskState, RecoveryClaimMode,
    SavepointRestoreSettings, StandaloneCheckpointIdCounter, StandaloneCompletedCheckpointStore,
    TaskStateSnapshot,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{
    AcknowledgeCheckpointEvent, Context, CoordinatorExecutor, ExecutionAttemptId, JobId,
    OperatorCoordinatorCheckpointContext, OperatorCoordinatorHolder, OperatorEvent, SubtaskAccess,
    SubtaskAccessFactory,
};
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::executor_notifier::{Executor, ScheduledExecutor};
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::operators::{
    OperatorEventHandler, Output, StreamOperator, StreamOperatorParameters,
};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::source::coordinator::{SourceCoordinator, SourceCoordinatorContext};
use koral_runtime::source::event::{RequestSplitEvent, SourceEventWrapper};
use koral_runtime::source::operator::{DataInputStatus, OperatorEventGateway, SourceOperator};
use koral_runtime::source::output::{DataOutput, SharedDataOutput};
use koral_runtime::source::timestamps::NoOpTimestampsAndWatermarks;
use koral_runtime::source::tracker::SplitAssignmentTracker;
use koral_runtime::state::filesystem_checkpoint_storage::FileSystemCheckpointStorage;
use koral_runtime::state::{
    CheckpointStorage, CheckpointStreamFactory, FunctionSnapshotContext, StateInitializationContext,
};
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::test_utils::{
    CollectingOutput, TestExecutor, TestProcessingTimeService, TestTimer, blocking_reader_closer,
};
use koral_runtime::watermarkstatus::WatermarkStatus;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const JOB_ID: JobId = JobId::new(11);
const SOURCE_OP: OperatorId = OperatorId::new(1);
const FILES: usize = 4;
const LINES_PER_FILE: usize = 50;
/// Records emitted before the checkpoint is taken: more than one file and part of another.
const RECORDS_BEFORE_CHECKPOINT: usize = 70;
/// Records the first phase emits after the checkpoint and loses.
const RECORDS_AFTER_CHECKPOINT: usize = 13;
/// A small fetch size, so that a checkpoint falls inside a batch of records.
const FETCH_SIZE_BYTES: i64 = 64;

// ---------------------------------------------------------------------------
// Scratch directories and the data
// ---------------------------------------------------------------------------

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "koral-conformance-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn line(file: usize, number: usize) -> String {
    format!("part-{file}-line-{number:03}")
}

fn write_data(data_dir: &std::path::Path) {
    std::fs::create_dir_all(data_dir).unwrap();
    for file in 0..FILES {
        let mut content = String::new();
        for number in 0..LINES_PER_FILE {
            content.push_str(&line(file, number));
            content.push('\n');
        }
        std::fs::write(data_dir.join(format!("part-{file}.txt")), content).unwrap();
    }
}

/// Every line must appear exactly once, and the lines of one file in order.
fn assert_every_line_exactly_once(records: &[String]) {
    assert_eq!(records.len(), FILES * LINES_PER_FILE, "{records:?}");
    let mut per_file: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for record in records {
        let parts: Vec<&str> = record.split('-').collect();
        let file: usize = parts[1].parse().unwrap();
        let number: usize = parts[3].parse().unwrap();
        per_file.entry(file).or_default().push(number);
    }
    assert_eq!(per_file.len(), FILES);
    for (file, numbers) in per_file {
        assert_eq!(
            numbers,
            (0..LINES_PER_FILE).collect::<Vec<_>>(),
            "file {file}"
        );
    }
}

// ---------------------------------------------------------------------------
// A deterministic single-threaded executor
// ---------------------------------------------------------------------------

struct ManualExecutor {
    name: &'static str,
    current: AtomicBool,
    tasks: Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>,
    periodic: Mutex<Vec<Box<dyn FnMut() + Send + 'static>>>,
}

impl ManualExecutor {
    fn new(name: &'static str) -> Arc<Self> {
        Arc::new(Self {
            name,
            current: AtomicBool::new(false),
            tasks: Mutex::new(VecDeque::new()),
            periodic: Mutex::new(Vec::new()),
        })
    }

    /// Runs queued tasks, including the ones they queue, as the coordinator thread.
    fn run_all(&self) {
        loop {
            let task = self.tasks.lock().unwrap().pop_front();
            let Some(task) = task else {
                return;
            };
            self.current.store(true, Ordering::SeqCst);
            task();
            self.current.store(false, Ordering::SeqCst);
        }
    }

    /// Runs `action` right now as the coordinator thread.
    fn run_inline<R>(&self, action: impl FnOnce() -> R) -> R {
        self.current.store(true, Ordering::SeqCst);
        let result = action();
        self.current.store(false, Ordering::SeqCst);
        result
    }

    /// Runs the registered periodic tasks once.
    fn fire_periodic(&self) {
        let mut periodic = std::mem::take(&mut *self.periodic.lock().unwrap());
        for task in &mut periodic {
            task();
        }
        self.periodic.lock().unwrap().extend(periodic);
    }
}

impl Executor for ManualExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push_back(task);
    }
}

impl CoordinatorExecutor for ManualExecutor {
    fn is_current_thread(&self) -> bool {
        self.current.load(Ordering::SeqCst)
    }

    fn name(&self) -> &str {
        self.name
    }
}

impl ScheduledExecutor for ManualExecutor {
    fn schedule_at_fixed_rate(
        &self,
        _initial_delay: Duration,
        _period: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) {
        self.periodic.lock().unwrap().push(task);
    }
}

// ---------------------------------------------------------------------------
// The wiring between the operator and the coordinator
// ---------------------------------------------------------------------------

type EventQueue = Arc<Mutex<VecDeque<Box<dyn OperatorEvent>>>>;

struct JobContext {
    failures: Arc<Mutex<Vec<String>>>,
}

impl Context for JobContext {
    fn job_id(&self) -> JobId {
        JOB_ID
    }

    fn operator_id(&self) -> OperatorId {
        SOURCE_OP
    }

    fn fail_job(&self, cause: String) {
        self.failures.lock().unwrap().push(cause);
    }

    fn current_parallelism(&self) -> usize {
        1
    }

    fn is_concurrent_execution_attempts_supported(&self) -> bool {
        false
    }
}

/// Operator to coordinator.
struct OperatorGateway {
    outbox: EventQueue,
}

impl OperatorEventGateway for OperatorGateway {
    fn send_event_to_coordinator(&self, event: Box<dyn OperatorEvent>) {
        self.outbox.lock().unwrap().push_back(event);
    }
}

/// Coordinator to operator.
struct OperatorAccess {
    attempt: ExecutionAttemptId,
    inbox: EventQueue,
}

impl SubtaskAccess for OperatorAccess {
    fn attempt(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn subtask(&self) -> usize {
        0
    }

    fn is_running(&self) -> bool {
        true
    }

    fn send_event(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()> {
        self.inbox.lock().unwrap().push_back(event);
        CompletableFuture::completed(())
    }
}

/// The subtask has an execution to talk to only once it is ready, as in Flink where the
/// executions exist after the coordinator was created.
struct OperatorAccessFactory {
    access: Arc<OperatorAccess>,
    ready: Arc<AtomicBool>,
}

impl SubtaskAccessFactory for OperatorAccessFactory {
    fn accesses_for_subtask(&self, subtask: usize) -> Vec<Arc<dyn SubtaskAccess>> {
        if subtask == 0 && self.ready.load(Ordering::SeqCst) {
            vec![Arc::clone(&self.access) as Arc<dyn SubtaskAccess>]
        } else {
            Vec::new()
        }
    }
}

/// The reader's view of its task: a split request becomes a `RequestSplitEvent`.
struct ReaderContext {
    outbox: EventQueue,
    configuration: Configuration,
}

impl SourceReaderContext for ReaderContext {
    fn local_host_name(&self) -> &str {
        "localhost"
    }

    fn index_of_subtask(&self) -> usize {
        0
    }

    fn send_split_request(&self) {
        self.outbox
            .lock()
            .unwrap()
            .push_back(Box::new(RequestSplitEvent::new(Some(
                "localhost".to_owned(),
            ))));
    }

    fn send_source_event_to_coordinator(&self, event: Box<dyn SourceEvent>) {
        self.outbox
            .lock()
            .unwrap()
            .push_back(Box::new(SourceEventWrapper::new(event)));
    }

    fn configuration(&self) -> Configuration {
        self.configuration.clone()
    }
}

struct SplitSerializer;

impl SimpleVersionedSerializer<FileSourceSplit> for SplitSerializer {
    fn version(&self) -> i32 {
        koral_connector_files::FileSourceSplitSerializer.version()
    }

    fn serialize(&self, split: &FileSourceSplit) -> io::Result<Vec<u8>> {
        koral_connector_files::FileSourceSplitSerializer.serialize(split)
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<FileSourceSplit> {
        koral_connector_files::FileSourceSplitSerializer.deserialize(version, bytes)
    }
}

struct NoTimestamps;

impl TimestampAssigner<String> for NoTimestamps {
    fn extract_timestamp(&mut self, _element: &String, record_timestamp: i64) -> i64 {
        record_timestamp
    }
}

struct RecordCollector {
    records: Rc<RefCell<Vec<String>>>,
}

impl DataOutput<String> for RecordCollector {
    fn emit_record(&mut self, record: &StreamRecord<String>) -> io::Result<()> {
        self.records.borrow_mut().push(record.value().clone());
        Ok(())
    }

    fn emit_watermark(&mut self, _watermark: Watermark) -> io::Result<()> {
        Ok(())
    }

    fn emit_watermark_status(&mut self, _status: WatermarkStatus) -> io::Result<()> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The checkpoint side: one task standing for the source subtask
// ---------------------------------------------------------------------------

struct SourceTask {
    attempt: ExecutionAttemptId,
    triggered: Arc<Mutex<Vec<i64>>>,
    restored: Arc<Mutex<Option<JobManagerTaskRestore>>>,
}

struct SourceVertex {
    id: JobVertexId,
    tasks: Vec<Arc<SourceTask>>,
}

impl CheckpointJobVertex for SourceVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        "file-source"
    }

    fn operator_ids(&self) -> Vec<OperatorId> {
        vec![SOURCE_OP]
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

impl CheckpointTask for SourceTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(SourceVertex {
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

    fn trigger_checkpoint(&self, checkpoint_id: i64, _timestamp: i64) -> CompletableFuture<()> {
        self.triggered.lock().unwrap().push(checkpoint_id);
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

// ---------------------------------------------------------------------------
// One run of the job: a source, its coordinator and its checkpoint coordinator
// ---------------------------------------------------------------------------

type DynSource = dyn Source<
        Record = String,
        Split = FileSourceSplit,
        EnumCheckpoint = PendingSplitsCheckpoint<FileSourceSplit>,
    >;

struct Job {
    runtime: Option<tokio::runtime::Runtime>,
    coordinator_executor: Arc<ManualExecutor>,
    worker_executor: Arc<ManualExecutor>,
    subtask_ready: Arc<AtomicBool>,
    holder: Arc<OperatorCoordinatorHolder>,
    operator: SourceOperator<String, FileSourceSplit>,
    output: SharedDataOutput<String>,
    records: Rc<RefCell<Vec<String>>>,
    outbox: EventQueue,
    inbox: EventQueue,
    job_failures: Arc<Mutex<Vec<String>>>,
    checkpoint_coordinator: Arc<CheckpointCoordinator>,
    checkpoint_executor: Arc<TestExecutor>,
    task: Arc<SourceTask>,
    storage: Arc<dyn CheckpointStorage>,
    checkpoint_failures: Arc<Mutex<Vec<String>>>,
    pending_state: Option<StateInitializationContext>,
}

impl Job {
    fn new(data_dir: &std::path::Path, checkpoint_dir: &std::path::Path, continuous: bool) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mut builder = FileSource::for_record_stream_format(
            Arc::new(TextLineInputFormat::new()),
            vec![Path::from_local_file(data_dir).unwrap()],
        )
        .set_runtime_handle(runtime.handle().clone());
        if continuous {
            builder = builder.monitor_continuously(Duration::from_secs(1));
        }
        let source: Arc<DynSource> = Arc::new(builder.build());

        let coordinator_executor = ManualExecutor::new("source-coordinator");
        let worker_executor = ManualExecutor::new("source-worker");
        let job_failures = Arc::new(Mutex::new(Vec::new()));
        let context = Arc::new(SourceCoordinatorContext::new(
            Arc::clone(&coordinator_executor) as Arc<dyn CoordinatorExecutor>,
            Arc::clone(&worker_executor) as Arc<dyn ScheduledExecutor>,
            Arc::new(JobContext {
                failures: Arc::clone(&job_failures),
            }),
            source.split_serializer(),
            SplitAssignmentTracker::new(),
            false,
        ));
        let source_coordinator =
            SourceCoordinator::new("file-source", Arc::clone(&source), context);

        let outbox: EventQueue = Arc::new(Mutex::new(VecDeque::new()));
        let inbox: EventQueue = Arc::new(Mutex::new(VecDeque::new()));
        let access = Arc::new(OperatorAccess {
            attempt: ExecutionAttemptId::new(0, 0),
            inbox: Arc::clone(&inbox),
        });
        let subtask_ready = Arc::new(AtomicBool::new(false));
        let holder = OperatorCoordinatorHolder::create(
            SOURCE_OP,
            Box::new(source_coordinator),
            Arc::clone(&coordinator_executor) as Arc<dyn CoordinatorExecutor>,
            Arc::new(OperatorAccessFactory {
                access,
                ready: Arc::clone(&subtask_ready),
            }),
            1,
            128,
        );

        let mut configuration = Configuration::new();
        configuration
            .set(&FETCH_IO_SIZE, MemorySize::new(FETCH_SIZE_BYTES))
            .unwrap();
        let reader_context = Rc::new(ReaderContext {
            outbox: Arc::clone(&outbox),
            configuration,
        });
        let reader = {
            // The reader's fetcher tasks need the runtime's context while it is built.
            let _guard = runtime.enter();
            source
                .create_reader(reader_context as Rc<dyn SourceReaderContext>)
                .unwrap()
        };
        // The test is the task: what the operator emits through its own output goes nowhere; the
        // records are collected from the output `emit_next` is given.
        let operator_output: Rc<RefCell<dyn Output<String>>> =
            Rc::new(RefCell::new(CollectingOutput::<String>::new()));
        let operator = SourceOperator::new(
            StreamOperatorParameters::new(SOURCE_OP, operator_output).with_processing_time_service(
                Rc::new(TestProcessingTimeService::with_current_time(0)),
            ),
            reader,
            Rc::new(SplitSerializer),
            Rc::new(OperatorGateway {
                outbox: Arc::clone(&outbox),
            }),
            Box::new(NoOpTimestampsAndWatermarks::new(Rc::new(RefCell::new(
                NoTimestamps,
            )))),
            0,
            "localhost".to_owned(),
            false,
            blocking_reader_closer(),
        );
        let records = Rc::new(RefCell::new(Vec::new()));
        let output: SharedDataOutput<String> = Rc::new(RefCell::new(RecordCollector {
            records: Rc::clone(&records),
        }));

        let task = Arc::new(SourceTask {
            attempt: ExecutionAttemptId::new(0, 0),
            triggered: Arc::new(Mutex::new(Vec::new())),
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
                vec![Arc::clone(&holder) as Arc<dyn OperatorCoordinatorCheckpointContext>],
            )
            .expect("the checkpoint coordinator is constructed"),
        );

        Self {
            runtime: Some(runtime),
            coordinator_executor,
            worker_executor,
            subtask_ready,
            holder,
            operator,
            output,
            records,
            outbox,
            inbox,
            job_failures,
            checkpoint_coordinator,
            checkpoint_executor,
            task,
            storage,
            checkpoint_failures,
            pending_state: None,
        }
    }

    /// Starts the coordinator, registers the subtask and opens the operator.
    fn start(&mut self) {
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .execute(Box::new(move || holder.start()));
        self.coordinator_executor.run_all();
        self.subtask_ready.store(true, Ordering::SeqCst);
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .execute(Box::new(move || holder.subtask_ready(0)));
        self.coordinator_executor.run_all();
        self.operator.open().unwrap();
        self.pump();
    }

    /// Moves events between the operator and the coordinator until nothing is left.
    fn pump(&mut self) {
        loop {
            let mut progress = false;
            loop {
                let event = self.outbox.lock().unwrap().pop_front();
                let Some(event) = event else {
                    break;
                };
                progress = true;
                let holder = Arc::clone(&self.holder);
                self.coordinator_executor.execute(Box::new(move || {
                    holder.handle_event_from_operator(0, 0, event)
                }));
            }
            self.coordinator_executor.run_all();
            self.worker_executor.run_all();
            loop {
                let event = self.inbox.lock().unwrap().pop_front();
                let Some(event) = event else {
                    break;
                };
                progress = true;
                self.operator.handle_operator_event(event);
            }
            if !progress {
                break;
            }
        }
        assert!(
            self.job_failures.lock().unwrap().is_empty(),
            "the job failed: {:?}",
            self.job_failures.lock().unwrap()
        );
    }

    /// Emits records until `count` were emitted, or the input ends. Returns whether the
    /// input ended.
    fn emit_until(&mut self, count: usize) -> bool {
        for _ in 0..100_000 {
            if self.records.borrow().len() >= count {
                return false;
            }
            self.pump();
            match self.operator.emit_next(Rc::clone(&self.output)).unwrap() {
                DataInputStatus::MoreAvailable => {}
                DataInputStatus::NothingAvailable => {
                    let available = self.operator.is_available();
                    self.runtime()
                        .block_on(async {
                            tokio::time::timeout(Duration::from_secs(10), available).await
                        })
                        .expect("the next fetch arrives");
                }
                DataInputStatus::EndOfInput | DataInputStatus::EndOfData => return true,
                other => panic!("unexpected input status {other:?}"),
            }
        }
        panic!("the source did not emit {count} records");
    }

    /// Emits records until the input ends.
    fn emit_all(&mut self) {
        assert!(self.emit_until(usize::MAX), "the input ends");
    }

    /// Takes a checkpoint: the coordinator's enumerator state and the reader's splits are
    /// written to the checkpoint directory. Returns the checkpoint id, its pointer and the
    /// records emitted when it was taken.
    fn checkpoint(&mut self) -> (i64, String, Vec<String>) {
        let future = self.checkpoint_coordinator.trigger_checkpoint(false);
        self.checkpoint_executor.run_all();
        self.coordinator_executor.run_all();
        self.checkpoint_executor.run_all();
        let checkpoint_id = *self
            .checkpoint_coordinator
            .get_pending_checkpoints()
            .keys()
            .next()
            .expect("one pending checkpoint");
        // The barrier reaches the task only after the coordinator's state was taken.
        assert_eq!(*self.task.triggered.lock().unwrap(), [checkpoint_id]);
        let delivered = self.records.borrow().clone();

        let access = self.storage.create_checkpoint_storage(JOB_ID).unwrap();
        access.initialize_base_locations_for_checkpoint().unwrap();
        let location = access
            .initialize_location_for_checkpoint(checkpoint_id)
            .unwrap();
        let stream_factory: &dyn CheckpointStreamFactory = &*location;
        let state_context = self.pending_state.take().unwrap_or_else(|| {
            StateInitializationContext::new(
                None,
                koral_runtime::state::DefaultOperatorStateBackend::new(),
            )
        });
        // Register the reader's state list the first time, as `initializeState` does.
        self.operator
            .initialize_operator_state(&state_context)
            .unwrap();
        self.operator
            .snapshot_operator_state(&FunctionSnapshotContext::new(checkpoint_id, 0))
            .unwrap();
        let subtask_state: OperatorSubtaskState = state_context
            .operator_state_store()
            .snapshot(stream_factory)
            .unwrap()
            .expect("the source has state to snapshot");
        self.pending_state = Some(state_context);

        // The task acknowledges the barrier to the coordinator and to the checkpoint
        // coordinator.
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor.execute(Box::new(move || {
            holder.handle_event_from_operator(
                0,
                0,
                Box::new(AcknowledgeCheckpointEvent::new(checkpoint_id)),
            )
        }));
        self.coordinator_executor.run_all();
        self.checkpoint_coordinator
            .receive_acknowledge_message(AcknowledgeCheckpoint::new_with_subtask_state(
                JOB_ID,
                checkpoint_id,
                self.task.attempt,
                TaskStateSnapshot::new().with_state(SOURCE_OP, subtask_state),
            ))
            .expect("the acknowledgement is accepted");
        let completed = future.get().expect("the checkpoint completed on disk");
        assert_eq!(completed.checkpoint_id(), checkpoint_id);
        self.coordinator_executor.run_all();
        self.operator
            .notify_checkpoint_complete(checkpoint_id)
            .unwrap();
        self.pump();
        assert!(
            self.checkpoint_failures.lock().unwrap().is_empty(),
            "{:?}",
            self.checkpoint_failures.lock().unwrap()
        );
        (
            checkpoint_id,
            completed.external_pointer().to_owned(),
            delivered,
        )
    }

    /// Restores the coordinator and the reader from a checkpoint written by another job.
    fn restore(&mut self, pointer: String) -> i64 {
        let vertex = Arc::new(SourceVertex {
            id: JobVertexId::new_random(),
            tasks: vec![Arc::clone(&self.task)],
        }) as Arc<dyn CheckpointJobVertex>;
        let settings =
            SavepointRestoreSettings::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
                pointer,
                Some(false),
                Some(RecoveryClaimMode::Claim),
            );
        // The restore resets the coordinator, which must happen on its thread.
        let restored = self.coordinator_executor.run_inline(|| {
            self.checkpoint_coordinator
                .restore_savepoint(&settings, &[vertex])
                .expect("the restore succeeds")
        });
        assert!(restored);
        let restore = self
            .task
            .restored
            .lock()
            .unwrap()
            .clone()
            .expect("the source task received its state");
        let context = StateInitializationContext::from_task_restore(Some(&restore), SOURCE_OP)
            .expect("the reader state restores");
        self.operator.initialize_operator_state(&context).unwrap();
        self.pending_state = Some(context);
        restore.checkpoint_id()
    }

    fn runtime(&self) -> &tokio::runtime::Runtime {
        self.runtime
            .as_ref()
            .expect("the runtime is present until the job is closed")
    }

    fn splits_in_reader(&mut self) -> Vec<FileSourceSplit> {
        self.operator
            .snapshot_operator_state(&FunctionSnapshotContext::new(i64::MAX, 0))
            .unwrap();
        self.operator.reader_state().to_vec()
    }

    fn close(mut self) {
        let runtime = self
            .runtime
            .take()
            .expect("the runtime is present until the job is closed");
        runtime.block_on(self.operator.close_reader());
        runtime.shutdown_background();
        let holder = Arc::clone(&self.holder);
        self.coordinator_executor
            .execute(Box::new(move || holder.close()));
        self.coordinator_executor.run_all();
    }
}

impl Drop for Job {
    /// A job that is dropped without `close` (a failing test) must not wait for its idle
    /// fetcher tasks.
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

// ---------------------------------------------------------------------------
// The two phases
// ---------------------------------------------------------------------------

struct Phase1 {
    checkpoint_id: i64,
    pointer: String,
    delivered: Vec<String>,
    lost: Vec<String>,
}

fn phase_one(data_dir: &std::path::Path, checkpoint_dir: &std::path::Path) -> Phase1 {
    let mut job = Job::new(data_dir, checkpoint_dir, false);
    job.start();
    assert!(!job.emit_until(RECORDS_BEFORE_CHECKPOINT));
    // The checkpoint falls inside the second file's batch of records.
    let in_reader = job.splits_in_reader();
    assert_eq!(in_reader.len(), 1, "one split is being read: {in_reader:?}");
    let (checkpoint_id, pointer, delivered) = job.checkpoint();
    assert!(delivered.len() >= RECORDS_BEFORE_CHECKPOINT);
    let after = job.records.borrow().len();
    assert!(!job.emit_until(after + RECORDS_AFTER_CHECKPOINT));
    let lost = job.records.borrow()[delivered.len()..].to_vec();
    assert_eq!(lost.len(), RECORDS_AFTER_CHECKPOINT);
    // Nothing is shut down in an orderly way: the caller drops or aborts the job.
    std::mem::forget(job);
    Phase1 {
        checkpoint_id,
        pointer,
        delivered,
        lost,
    }
}

fn phase_two(
    data_dir: &std::path::Path,
    checkpoint_dir: &std::path::Path,
    pointer: String,
    checkpoint_id: i64,
) -> Vec<String> {
    let mut job = Job::new(data_dir, checkpoint_dir, false);
    assert_eq!(job.restore(pointer), checkpoint_id);
    job.start();
    job.emit_all();
    let records = job.records.borrow().clone();
    assert!(job.splits_in_reader().is_empty(), "every split is finished");
    job.close();
    records
}

#[test]
fn a_restored_job_reads_every_line_exactly_once() {
    let scratch = ScratchDir::new("in-process");
    let data = scratch.0.join("data");
    let checkpoints = scratch.0.join("checkpoints");
    write_data(&data);

    let first = phase_one(&data, &checkpoints);
    // The records the first run lost after its checkpoint are read again.
    let second = phase_two(
        &data,
        &checkpoints,
        first.pointer.clone(),
        first.checkpoint_id,
    );
    for record in &first.lost {
        assert!(
            second.contains(record),
            "{record} is read again after the restore"
        );
    }
    let mut all = first.delivered.clone();
    all.extend(second);
    assert_every_line_exactly_once(&all);
}

#[test]
fn a_job_without_a_restore_reads_every_line_exactly_once() {
    let scratch = ScratchDir::new("plain");
    let data = scratch.0.join("data");
    write_data(&data);
    let mut job = Job::new(&data, &scratch.0.join("checkpoints"), false);
    job.start();
    job.emit_all();
    let records = job.records.borrow().clone();
    job.close();
    assert_every_line_exactly_once(&records);
}

#[test]
fn a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input() {
    let scratch = ScratchDir::new("early");
    let data = scratch.0.join("data");
    let checkpoints = scratch.0.join("checkpoints");
    write_data(&data);
    let mut job = Job::new(&data, &checkpoints, false);
    job.start();
    let (checkpoint_id, pointer, delivered) = job.checkpoint();
    assert!(delivered.is_empty());
    std::mem::forget(job);
    let records = phase_two(&data, &checkpoints, pointer, checkpoint_id);
    assert_every_line_exactly_once(&records);
}

#[test]
fn a_continuous_source_does_not_read_files_it_already_processed_again() {
    let scratch = ScratchDir::new("continuous");
    let data = scratch.0.join("data");
    let checkpoints = scratch.0.join("checkpoints");
    write_data(&data);

    let mut first = Job::new(&data, &checkpoints, true);
    first.start();
    first.emit_until(RECORDS_BEFORE_CHECKPOINT);
    let (checkpoint_id, pointer, delivered) = first.checkpoint();
    std::mem::forget(first);

    // A file arrives while the job is down.
    std::fs::write(data.join("part-9.txt"), "late-0\nlate-1\n").unwrap();
    let mut second = Job::new(&data, &checkpoints, true);
    assert_eq!(second.restore(pointer), checkpoint_id);
    second.start();
    // The periodic discovery finds the new file and no other.
    second.worker_executor.fire_periodic();
    second.pump();
    let wanted = FILES * LINES_PER_FILE - delivered.len() + 2;
    assert!(!second.emit_until(wanted));
    let mut all = delivered;
    all.extend(second.records.borrow().iter().cloned());
    let late: Vec<&String> = all
        .iter()
        .filter(|record| record.starts_with("late"))
        .collect();
    assert_eq!(late.len(), 2);
    let regular: Vec<String> = all
        .iter()
        .filter(|record| !record.starts_with("late"))
        .cloned()
        .collect();
    assert_every_line_exactly_once(&regular);
}

// ---------------------------------------------------------------------------
// The real two-process restart
// ---------------------------------------------------------------------------

/// The environment variable that tells a child run which directory to work in.
const CHILD_DIR_ENV_VAR: &str = "KORAL_FILE_SOURCE_RESTART_CHILD_DIR";

fn read_lines(path: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[test]
fn child_phase_one() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let first = phase_one(&dir.join("data"), &dir.join("checkpoints"));
    std::fs::write(dir.join("delivered.txt"), first.delivered.join("\n")).unwrap();
    std::fs::write(dir.join("lost.txt"), first.lost.join("\n")).unwrap();
    std::fs::write(
        dir.join("handoff.txt"),
        format!("{}\n{}", first.checkpoint_id, first.pointer),
    )
    .unwrap();
    // Die without any orderly shutdown.
    std::process::abort();
}

#[test]
fn child_phase_two() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let handoff = std::fs::read_to_string(dir.join("handoff.txt")).unwrap();
    let (checkpoint_id, pointer) = handoff.split_once('\n').unwrap();
    let records = phase_two(
        &dir.join("data"),
        &dir.join("checkpoints"),
        pointer.to_owned(),
        checkpoint_id.parse().unwrap(),
    );
    std::fs::write(dir.join("restored.txt"), records.join("\n")).unwrap();
}

/// Runs one child test of this binary in its own process and returns its exit status and
/// everything it printed, to show when an assertion about the child fails.
fn run_child(test_name: &str, dir: &std::path::Path) -> (std::process::ExitStatus, String) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([test_name, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_DIR_ENV_VAR, dir)
        .output()
        .expect("the child process starts");
    let printed = format!(
        "--- stdout ---\n{}\n--- stderr ---\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (output.status, printed)
}

#[test]
fn a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates() {
    let scratch = ScratchDir::new("two-process");
    write_data(&scratch.0.join("data"));

    let (status, printed) = run_child("child_phase_one", &scratch.0);
    assert!(
        !status.success(),
        "the first process dies abnormally: {status:?}\n{printed}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(6),
            "the first process is killed by SIGABRT\n{printed}"
        );
    }

    let delivered = read_lines(&scratch.0.join("delivered.txt"));
    let lost = read_lines(&scratch.0.join("lost.txt"));
    assert!(delivered.len() >= RECORDS_BEFORE_CHECKPOINT);
    assert_eq!(lost.len(), RECORDS_AFTER_CHECKPOINT);

    let (status, printed) = run_child("child_phase_two", &scratch.0);
    assert!(
        status.success(),
        "the second process finishes: {status:?}\n{printed}"
    );

    let restored = read_lines(&scratch.0.join("restored.txt"));
    for record in &lost {
        assert!(
            restored.contains(record),
            "{record} is read again after the restore"
        );
    }
    let mut all = delivered;
    all.extend(restored);
    assert_every_line_exactly_once(&all);
}
