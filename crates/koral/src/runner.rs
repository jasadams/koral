//! Runs one linear job: source, calc, sink, in this process at parallelism one.
//!
//! The runner is composition. It creates the job's threads (the source coordinator's, the
//! source workers', the checkpoint coordinator's, the timers' and the asynchronous snapshots'),
//! binds the connectors, builds the checkpoint coordinator and the task, and runs the task on the
//! calling thread. The runtime does the rest: the task reads the source through its mailbox, the
//! checkpoint coordinator triggers checkpoints on it, the chain takes them in Flink's order (the
//! source position, the writer state and the committables are one cut), the operator states are
//! written through the file-system checkpoint storage, and only the coordinator's completion
//! notification commits a checkpoint's committables. A stop request triggers a checkpoint at
//! once; when it is complete and committed the task is cancelled.

use crate::engine::Engine;
use crate::error::{RunError, cause_chain};
use crate::job_dir::{JobDirectory, JobIdentity};
use crate::source_runtime::{JobChain, SourceContext, SourceRuntime};
use crate::threads::{ExecutorThread, FailureHandler};
use crate::translators::{CalcTranslator, WatermarkAssignerTranslator};
use koral_connector_api::util::clock::SystemClock;
use koral_runtime::availability::{AvailabilityFuture, AvailabilityProvider};
use koral_runtime::checkpoint::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointCoordinatorConfiguration,
    CheckpointFailureManager, CheckpointPlanCalculatorContext, CheckpointResponder,
    CheckpointsCleaner, CompletedCheckpoint, CompletedCheckpointStore, DeclineCheckpoint,
    DefaultCheckpointPlanCalculator, FailJobCallback, RecoveryClaimMode, SavepointRestoreSettings,
    StandaloneCheckpointIdCounter, StandaloneCompletedCheckpointStore,
};
use koral_runtime::concurrent::FutureError;
use koral_runtime::coordination::{ExecutionAttemptId, JobId, Timer};
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::executor_notifier::Executor;
use koral_runtime::graph::{GraphConfig, JobGraph, StreamingJobGraphGenerator};
use koral_runtime::jobgraph::{ExecutionState, JobStatus};
use koral_runtime::state::CheckpointStorage;
use koral_runtime::state::filesystem_checkpoint_storage::FileSystemCheckpointStorage;
use koral_runtime::tasks::{
    ScheduledExecutorService, Task, TaskConfiguration, TaskManagerActions, TaskOutcome,
};
use koral_sql::{JobPlan, OperatorTranslators, TranslateError, translate};
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

/// How a job is run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobConfig {
    /// The job directory: identity, ownership lock and checkpoints.
    pub job_directory: PathBuf,
    /// A checkpoint to restore: its `chk-<id>` directory or its `_metadata` file. A run
    /// without one starts from the beginning of its input and reads no earlier checkpoint.
    pub restore_from: Option<PathBuf>,
    /// The time between checkpoints of an unbounded job.
    pub checkpoint_interval: Duration,
    /// How many completed checkpoints of this run are kept.
    pub retained_checkpoints: usize,
    /// Flink's `--allowNonRestoredState`: a restore skips checkpoint state that no operator of
    /// the job maps to, instead of failing. It applies to the whole job and is off by default.
    pub allow_non_restored_state: bool,
}

impl JobConfig {
    pub fn new(job_directory: impl Into<PathBuf>) -> Self {
        Self {
            job_directory: job_directory.into(),
            restore_from: None,
            checkpoint_interval: Duration::from_secs(10),
            retained_checkpoints: 2,
            allow_non_restored_state: false,
        }
    }
}

/// Asks a running job to stop. The job takes a final checkpoint, commits it and returns.
#[derive(Clone, Debug, Default)]
pub struct StopHandle(Arc<AtomicBool>);

impl StopHandle {
    pub fn new() -> Self {
        Self::default()
    }

    /// A handle over a flag something else sets, such as a signal handler.
    pub fn from_flag(flag: Arc<AtomicBool>) -> Self {
        Self(flag)
    }

    /// The shared flag, for registering with a signal handler.
    pub fn flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.0)
    }

    pub fn request_stop(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub fn is_stop_requested(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// The chain's availability: unavailable once a stop was requested, so that the source reads
/// nothing past the request until the stop's checkpoint is taken and the task ends. This is the
/// backpressure of `StreamTask.processInput` (`isAvailable`, `getAvailableFuture`).
pub(crate) struct StopGate(pub(crate) StopHandle);

impl AvailabilityProvider for StopGate {
    fn is_available(&mut self) -> bool {
        !self.0.is_stop_requested()
    }

    fn get_available_future(&mut self) -> AvailabilityFuture {
        if self.is_available() {
            AvailabilityFuture::complete_now()
        } else {
            // The task ends instead of resuming.
            AvailabilityFuture::new(Box::pin(std::future::pending()))
        }
    }
}

/// How a job ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The bounded input ended and its final checkpoint committed.
    Finished,
    /// A stop was requested; the final checkpoint committed and the input was not drained.
    Stopped,
}

/// What a job did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobReport {
    pub identity: JobIdentity,
    pub outcome: Outcome,
    /// The checkpoint this run restored, if any.
    pub restored_checkpoint: Option<i64>,
    /// The most recent completed and committed checkpoints (at most 1024), in order.
    pub checkpoints: Vec<i64>,
    /// How many checkpoints completed and were committed in this run.
    pub checkpoint_count: u64,
    /// Records the source emitted in this run: one per change.
    pub records: u64,
    /// The pointer of the last completed checkpoint, to pass as `restore_from`.
    pub last_checkpoint: Option<PathBuf>,
}

/// How many checkpoint ids a report keeps.
const REPORTED_CHECKPOINTS: usize = 1024;
/// The shortest checkpoint interval the checkpoint coordinator accepts.
pub const MINIMUM_CHECKPOINT_INTERVAL: Duration = Duration::from_millis(10);
/// How long a stop request waits for its checkpoint to complete and commit.
const STOP_CHECKPOINT_TIMEOUT: Duration = Duration::from_secs(30);
/// How often the supervisor looks at the task and the stop flag.
const SUPERVISE_PERIOD: Duration = Duration::from_millis(5);
/// A checkpoint that does not complete within this is abandoned by the coordinator.
const CHECKPOINT_TIMEOUT_MS: i64 = 10 * 60 * 1000;

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Runs `plan` to completion or until `stop`. See the module documentation.
pub fn run(
    engine: &Engine,
    plan: &JobPlan,
    config: &JobConfig,
    stop: &StopHandle,
) -> Result<JobReport, RunError> {
    // Declared first, so it is left last: everything below runs inside the runtime's context.
    let _runtime = engine.enter_runtime();
    if config.job_directory.as_os_str().is_empty() {
        return Err(RunError::Config("the job directory is empty"));
    }
    if config.retained_checkpoints == 0 {
        return Err(RunError::Config("retained_checkpoints is zero"));
    }
    if config.checkpoint_interval < MINIMUM_CHECKPOINT_INTERVAL {
        return Err(RunError::Config("the checkpoint interval is below 10 ms"));
    }
    let directory = JobDirectory::acquire(&config.job_directory, config.restore_from.as_deref())?;
    let run = Run::start(engine, plan, config, &directory, stop)?;
    let (result, report) = run.execute(stop);
    match result {
        Ok(outcome) => Ok(report(directory.identity(), outcome)),
        Err(error) => Err(error),
    }
}

/// Translates `plan` into the runtime's job graph: the plan becomes a stream graph of operator
/// factories, and the job graph chains it into vertices, gives every operator its identity (the
/// id its state is stored under) and names the head of each chain.
///
/// One task runs the job: an edge that does not chain would cross tasks through the network,
/// which this runtime does not have, so a graph of more than one vertex is refused.
pub fn build_job_graph(plan: &JobPlan) -> Result<JobGraph, RunError> {
    let translators = OperatorTranslators::new()
        .with_calc(Arc::new(CalcTranslator))
        .with_watermark_assigner(Arc::new(WatermarkAssignerTranslator));
    let stream_graph =
        translate(plan, &translators, GraphConfig::default()).map_err(|error| match error {
            TranslateError::Binding { identifier, reason } => {
                RunError::Binding { identifier, reason }
            }
            other => RunError::Graph(other.to_string()),
        })?;
    let job_graph = StreamingJobGraphGenerator::create_job_graph(&stream_graph)
        .map_err(|error| RunError::Graph(error.to_string()))?;
    if job_graph.vertices().len() != 1 {
        return Err(RunError::Graph(format!(
            "the job has {} tasks, and this runtime runs one: its operators do not all chain",
            job_graph.vertices().len()
        )));
    }
    Ok(job_graph)
}

/// The job's threads: Flink's coordinator main thread, source workers, checkpoint thread, timer
/// thread and asynchronous-operations pool. They are joined when the job ends or fails to start.
struct Threads {
    coordinator: Arc<ExecutorThread>,
    worker: Arc<ExecutorThread>,
    checkpoint: Arc<ExecutorThread>,
    timer: Arc<ExecutorThread>,
    asynchronous: Arc<ExecutorThread>,
}

impl Threads {
    fn start(failure: &FailureHandler) -> Self {
        let spawn = |name| ExecutorThread::spawn(name, Arc::clone(failure));
        Self {
            coordinator: spawn("source-coordinator"),
            worker: spawn("source-worker"),
            checkpoint: spawn("checkpoint"),
            timer: spawn("timer"),
            asynchronous: spawn("snapshot"),
        }
    }

    fn shutdown(&self) {
        for thread in [
            &self.timer,
            &self.checkpoint,
            &self.asynchronous,
            &self.coordinator,
            &self.worker,
        ] {
            thread.shutdown_and_join();
        }
    }
}

impl Drop for Threads {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// The first failure of the job, and the way to fail the task with it: Flink's
/// `failJob`/`failExternally` of the scheduler.
#[derive(Default)]
struct Failure {
    first: Mutex<Option<String>>,
    task: OnceLock<Weak<Task>>,
}

impl Failure {
    fn fail(&self, cause: String) {
        {
            let mut first = lock(&self.first);
            if first.is_none() {
                *first = Some(cause.clone());
            }
        }
        if let Some(task) = self.task.get().and_then(Weak::upgrade) {
            task.fail_externally(cause.into());
        }
    }
}

impl FailJobCallback for Failure {
    fn fail_job(&self, cause: String) {
        self.fail(cause);
    }

    fn fail_job_due_to_task_failure(&self, cause: String, _failing_task: ExecutionAttemptId) {
        self.fail(cause);
    }
}

/// The checkpoint coordinator, which the task reports to and which is created after the task
/// (its plan names the task's vertex).
#[derive(Default)]
struct LateResponder(Mutex<Option<Arc<CheckpointCoordinator>>>);

impl CheckpointResponder for LateResponder {
    fn acknowledge_checkpoint(
        &self,
        message: AcknowledgeCheckpoint,
    ) -> Result<bool, koral_runtime::checkpoint::CheckpointException> {
        let coordinator = lock(&self.0).clone();
        match coordinator {
            Some(coordinator) => coordinator.acknowledge_checkpoint(message),
            None => Ok(false),
        }
    }

    fn decline_checkpoint(&self, message: DeclineCheckpoint) {
        let coordinator = lock(&self.0).clone();
        if let Some(coordinator) = coordinator {
            coordinator.decline_checkpoint(message);
        }
    }
}

/// What the task tells the job's scheduler. Flink's `SchedulerBase.notifyEndOfData` triggers a
/// checkpoint when every task's data ended (checkpoints after tasks finish): the final one.
struct Actions(Arc<LateResponder>);

impl TaskManagerActions for Actions {
    fn notify_end_of_data(&self, _attempt: ExecutionAttemptId) {
        let coordinator = lock(&(self.0).0).clone();
        if let Some(coordinator) = coordinator {
            let _ = coordinator.trigger_checkpoint(false);
        }
    }
}

/// What the checkpoint plan asks the job: where it is calculated and whether a task finished.
struct PlanContext {
    executor: Arc<dyn Executor>,
    task: Arc<Task>,
}

impl CheckpointPlanCalculatorContext for PlanContext {
    fn main_executor(&self) -> Arc<dyn Executor> {
        Arc::clone(&self.executor)
    }

    fn has_finished_tasks(&self) -> bool {
        self.task.execution_state() == ExecutionState::Finished
    }
}

/// The completed checkpoints of this run, as the job report names them.
struct RecordingStore {
    inner: StandaloneCompletedCheckpointStore,
    completed: Mutex<VecDeque<i64>>,
    count: AtomicU64,
    last: Mutex<Option<PathBuf>>,
}

impl CompletedCheckpointStore for RecordingStore {
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        checkpoint: Arc<CompletedCheckpoint>,
        checkpoints_cleaner: &CheckpointsCleaner,
        post_cleanup: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>, koral_connector_api::source::SourceError> {
        let id = checkpoint.checkpoint_id();
        let pointer = PathBuf::from(checkpoint.external_pointer());
        let added = self.inner.add_checkpoint_and_subsume_oldest_one(
            checkpoint,
            checkpoints_cleaner,
            post_cleanup,
        )?;
        let mut completed = lock(&self.completed);
        if completed.len() == REPORTED_CHECKPOINTS {
            completed.pop_front();
        }
        completed.push_back(id);
        self.count.fetch_add(1, Ordering::SeqCst);
        *lock(&self.last) = Some(pointer);
        Ok(added)
    }

    fn shutdown(
        &self,
        job_status: JobStatus,
        checkpoints_cleaner: &CheckpointsCleaner,
    ) -> Result<(), koral_connector_api::source::SourceError> {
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

struct Run {
    threads: Threads,
    failure: Arc<Failure>,
    responder: Arc<LateResponder>,
    source: Arc<SourceRuntime>,
    task: Arc<Task>,
    checkpoint_coordinator: Arc<CheckpointCoordinator>,
    store: Arc<RecordingStore>,
    records: Arc<AtomicU64>,
    restored_checkpoint: Option<i64>,
}

type ReportFn = Box<dyn FnOnce(JobIdentity, Outcome) -> JobReport>;

impl Run {
    fn start(
        _engine: &Engine,
        plan: &JobPlan,
        config: &JobConfig,
        directory: &JobDirectory,
        stop: &StopHandle,
    ) -> Result<Self, RunError> {
        let job = JobId::new(directory.identity().job_id);
        let failure = Arc::new(Failure::default());
        let on_failure: FailureHandler = {
            let failure = Arc::clone(&failure);
            Arc::new(move |cause| failure.fail(cause))
        };
        let threads = Threads::start(&on_failure);

        // Translate the plan, and chain it into the job's one task. A connector whose created
        // source or sink cannot be run fails the job before it reads or writes anything.
        let job_graph = build_job_graph(plan)?;
        let [vertex] = job_graph.vertices() else {
            unreachable!("build_job_graph returns a graph of one vertex");
        };
        let head = vertex.stream_config();
        let coordinated = head
            .stream_operator_factory()
            .as_coordinated()
            .ok_or_else(|| RunError::Graph("the head operator has no coordinator".into()))?;
        let source = Arc::new(SourceRuntime::new(
            coordinated,
            &SourceContext {
                job_id: job,
                operator_id: head.operator_id(),
                coordinator_executor: Arc::clone(&threads.coordinator),
                worker_executor: Arc::clone(&threads.worker),
                failure: Arc::clone(&on_failure),
            },
        ));

        let storage = Arc::new(FileSystemCheckpointStorage::new(
            Arc::new(StdFileSystem),
            directory.checkpoint_directory(),
        )) as Arc<dyn CheckpointStorage>;
        let checkpoint_storage = storage
            .create_checkpoint_storage(job)
            .map_err(checkpoint_error("storage"))?;
        checkpoint_storage
            .initialize_base_locations_for_checkpoint()
            .map_err(checkpoint_error("storage"))?;

        // The task, which reports to the checkpoint coordinator that is created next.
        let responder = Arc::new(LateResponder::default());
        let records = Arc::new(AtomicU64::new(0));
        let invokable = source.invokable(JobChain {
            head: head.clone(),
            records: Arc::clone(&records),
            stop: stop.clone(),
        });
        let task = Task::new(
            TaskConfiguration {
                job_id: job,
                execution_id: ExecutionAttemptId::new(0, 0),
                vertex_id: vertex.id(),
                vertex_name: vertex.name().to_owned(),
                operator_ids: vertex.operator_ids().to_vec(),
                subtask_index: 0,
                parallelism: 1,
                max_parallelism: 128,
                checkpoint_responder: Arc::clone(&responder) as Arc<dyn CheckpointResponder>,
                checkpoint_storage,
                operator_coordinator_event_sender: source.event_sender(),
                task_manager_actions: Arc::new(Actions(Arc::clone(&responder))),
                timer_executor: Arc::clone(&threads.timer) as Arc<dyn ScheduledExecutorService>,
                async_operations_executor: Arc::clone(&threads.asynchronous) as Arc<dyn Executor>,
                max_concurrent_checkpoints: 1,
                enable_checkpoints_after_tasks_finish: true,
            },
            invokable,
        );
        let _ = failure.task.set(Arc::downgrade(&task));
        source.set_task(&task);

        let interval = i64::try_from(config.checkpoint_interval.as_millis())
            .unwrap_or(i64::MAX)
            .max(1);
        let store = Arc::new(RecordingStore {
            inner: StandaloneCompletedCheckpointStore::new(config.retained_checkpoints.max(1)),
            completed: Mutex::new(VecDeque::new()),
            count: AtomicU64::new(0),
            last: Mutex::new(None),
        });
        let checkpoint_coordinator = Arc::new(
            CheckpointCoordinator::new(
                job,
                CheckpointCoordinatorConfiguration::builder()
                    .set_checkpoint_interval(interval)
                    .set_checkpoint_timeout(CHECKPOINT_TIMEOUT_MS)
                    .set_max_concurrent_checkpoints(1)
                    .build(),
                Arc::clone(&storage),
                Arc::clone(&store) as Arc<dyn CompletedCheckpointStore>,
                Arc::new(StandaloneCheckpointIdCounter::new()),
                Arc::clone(&threads.checkpoint) as Arc<dyn Executor>,
                CheckpointsCleaner::new(),
                Arc::new(CheckpointFailureManager::new(
                    0,
                    Arc::clone(&failure) as Arc<dyn FailJobCallback>,
                )),
                Arc::new(DefaultCheckpointPlanCalculator::new_with_allow_checkpoints_after_tasks_finished(
                    job,
                    Arc::new(PlanContext {
                        executor: Arc::clone(&threads.checkpoint) as Arc<dyn Executor>,
                        task: Arc::clone(&task),
                    }),
                    vec![task.vertex()],
                    true,
                )),
                Arc::new(SystemClock::new()),
                Arc::clone(&threads.timer) as Arc<dyn Timer>,
                vec![source.coordinator_context()],
            )
            .map_err(|error| RunError::Checkpoint {
                operation: "storage",
                cause: error.to_string(),
            })?,
        );

        let mut restored_checkpoint = None;
        if let Some(path) = &config.restore_from {
            let settings = SavepointRestoreSettings::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
                path.to_string_lossy().into_owned(),
                Some(config.allow_non_restored_state),
                // The restored checkpoint is the operator's: this run never deletes it.
                Some(RecoveryClaimMode::NoClaim),
            );
            // The restore resets the source coordinator, which must happen on its thread. The
            // runtime panics (as Flink throws) with Flink's message on operator state that does
            // not map to the chain or on a parallelism mismatch; a checkpoint is input, so that is a failed restore,
            // not a crashed process.
            let (coordinator, vertex) = (Arc::clone(&checkpoint_coordinator), task.vertex());
            let restored = threads.coordinator.call(move || {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    coordinator.restore_savepoint(&settings, &[vertex])
                }))
            });
            let restored = restored
                .ok_or_else(|| RunError::Restore("the coordinator thread ended".into()))?
                .map_err(|payload| {
                    // The runtime panics with Flink's message ("Cannot map checkpoint/savepoint
                    // state for operator ...") on state no operator maps to.
                    RunError::Restore(
                        payload
                            .downcast_ref::<String>()
                            .cloned()
                            .or_else(|| {
                                payload
                                    .downcast_ref::<&str>()
                                    .map(|text| (*text).to_owned())
                            })
                            .unwrap_or_else(|| {
                                "the checkpoint does not match this job's operators".to_owned()
                            }),
                    )
                })?
                .map_err(|error| RunError::Restore(error.to_string()))?;
            if !restored {
                return Err(RunError::Restore("the checkpoint holds no state".into()));
            }
            restored_checkpoint = Some(
                task.initial_state_checkpoint_id()
                    .ok_or_else(|| RunError::Restore("the task received no state".into()))?,
            );
        }

        // Set last: it closes a reference cycle (task, responder, coordinator, plan), which the
        // run breaks when it ends; an earlier failure above leaves none.
        *lock(&responder.0) = Some(Arc::clone(&checkpoint_coordinator));
        Ok(Self {
            threads,
            failure,
            responder,
            source,
            task,
            checkpoint_coordinator,
            store,
            records,
            restored_checkpoint,
        })
    }

    /// Runs the task on this thread until it ends, with a supervisor that starts the periodic
    /// checkpoints once the task runs and answers a stop request.
    fn execute(self, stop: &StopHandle) -> (Result<Outcome, RunError>, ReportFn) {
        // The coordinator runs before the task's operators, as in Flink: the job master starts
        // it, then the task initializes and opens its operators and the reader registers.
        self.source.start_coordinator();
        let done = Arc::new(AtomicBool::new(false));
        let stopped = Arc::new(AtomicBool::new(false));
        let supervisor = {
            let (task, coordinator, stop) = (
                Arc::clone(&self.task),
                Arc::clone(&self.checkpoint_coordinator),
                stop.clone(),
            );
            let (done, stopped) = (Arc::clone(&done), Arc::clone(&stopped));
            std::thread::Builder::new()
                .name("koral-supervisor".to_owned())
                .spawn(move || supervise(&task, &coordinator, &stop, &done, &stopped))
                .expect("the supervisor thread starts")
        };

        // Ends the supervisor even if the task unwinds.
        struct Supervisor(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);
        impl Drop for Supervisor {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
                if let Some(handle) = self.1.take() {
                    let _ = handle.join();
                }
            }
        }
        let supervisor = Supervisor(Arc::clone(&done), Some(supervisor));
        // A panic out of the task is its failure; the teardown below still runs.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.task.run()))
            .unwrap_or_else(|payload| {
                let cause = payload
                    .downcast_ref::<&str>()
                    .map(|text| (*text).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                TaskOutcome::Failed(format!("the task panicked: {cause}").into())
            });
        drop(supervisor);

        // Pending checkpoints are aborted and their partial files disposed.
        self.checkpoint_coordinator.shutdown();
        self.source.close_coordinator();
        *lock(&self.responder.0) = None;
        self.threads.shutdown();

        let result = match outcome {
            TaskOutcome::Finished => Ok(Outcome::Finished),
            TaskOutcome::Canceled if stopped.load(Ordering::SeqCst) => Ok(Outcome::Stopped),
            TaskOutcome::Canceled => Err(lock(&self.failure.first).clone().map_or(
                RunError::Internal("the task was cancelled"),
                RunError::Failed,
            )),
            TaskOutcome::Failed(error) => Err(RunError::Failed(cause_chain(error.as_ref()))),
        };
        // A failure the job recorded before its task could carry it (a coordinator's).
        let result = match (result, lock(&self.failure.first).clone()) {
            (Ok(_), Some(cause)) => Err(RunError::Failed(cause)),
            (result, _) => result,
        };
        let restored_checkpoint = self.restored_checkpoint;
        let (store, records) = (Arc::clone(&self.store), Arc::clone(&self.records));
        let report: ReportFn = Box::new(move |identity, outcome| JobReport {
            identity,
            outcome,
            restored_checkpoint,
            checkpoints: lock(&store.completed).iter().copied().collect(),
            checkpoint_count: store.count.load(Ordering::SeqCst),
            records: records.load(Ordering::SeqCst),
            last_checkpoint: lock(&store.last).clone(),
        });
        (result, report)
    }
}

fn checkpoint_error(operation: &'static str) -> impl FnOnce(std::io::Error) -> RunError {
    move |error| RunError::Checkpoint {
        operation,
        cause: error.to_string(),
    }
}

/// Starts the periodic checkpoints when the task runs, and answers a stop request: a checkpoint
/// at once, and when it is complete and committed, the end of the task. Returns when the task
/// ended or `done` is set.
fn supervise(
    task: &Arc<Task>,
    coordinator: &Arc<CheckpointCoordinator>,
    stop: &StopHandle,
    done: &AtomicBool,
    stopped: &AtomicBool,
) {
    let mut scheduling = false;
    while !done.load(Ordering::SeqCst) {
        let state = task.execution_state();
        if state.is_terminal() {
            return;
        }
        if state == ExecutionState::Running {
            if !scheduling {
                scheduling = true;
                coordinator.start_checkpoint_scheduler();
            }
            if stop.is_stop_requested() {
                stop_with_checkpoint(task, coordinator, done, stopped);
                return;
            }
        }
        std::thread::sleep(SUPERVISE_PERIOD);
    }
}

fn stop_with_checkpoint(
    task: &Arc<Task>,
    coordinator: &Arc<CheckpointCoordinator>,
    done: &AtomicBool,
    stopped: &AtomicBool,
) {
    let future = coordinator.trigger_checkpoint(false);
    let deadline = std::time::Instant::now() + STOP_CHECKPOINT_TIMEOUT;
    let completed = loop {
        match future.get_timeout(Duration::from_millis(50)) {
            Ok(completed) => break completed,
            Err(_) if task.execution_state().is_terminal() || done.load(Ordering::SeqCst) => {
                return;
            }
            Err(FutureError::Timeout) if std::time::Instant::now() < deadline => {}
            Err(error) => {
                // The stop's checkpoint failed or did not complete: the stop cannot finish, so
                // the job fails with that cause rather than hold the source back for ever.
                task.fail_externally(format!("the stop checkpoint failed: {error}").into());
                return;
            }
        }
    };
    // The coordinator's notification and this one are in the same mailbox, in order: when this
    // one ran, the checkpoint is committed. A failing commit failed the task.
    match task
        .notify_checkpoint_complete_and_wait(completed.checkpoint_id(), STOP_CHECKPOINT_TIMEOUT)
    {
        Ok(()) => {
            stopped.store(true, Ordering::SeqCst);
            task.cancel_execution();
        }
        Err(error) if !task.execution_state().is_terminal() => {
            task.fail_externally(format!("the stop checkpoint was not committed: {error}").into());
        }
        Err(_) => {}
    }
}
