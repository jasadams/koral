//! Runs one linear job: source, projection, sink, in this process at parallelism one.
//!
//! One thread drives everything. The loop pulls the source, whose records flow through the
//! operator chain (projection, sink writer, committer) in the same call, and takes a
//! checkpoint when the interval passes. A checkpoint is the runtime's: the checkpoint
//! coordinator triggers it, the chain takes it in Flink's order (source position, writer state
//! and committables are one cut), the operator states are written through the file-system
//! checkpoint storage, and only the coordinator's completion notification commits the
//! checkpoint's committables.

use crate::adapt::EdgeAdapter;
use crate::engine::{Engine, RunnerScanContext};
use crate::error::RunError;
use crate::job_dir::{JobDirectory, JobIdentity};
use crate::sink_stage::build_downstream;
use crate::source_stage::{SourceStage, SourceStep, StageContext};
use crate::task::{
    COMMITTER_OPERATOR, ChainPlanCalculator, ChainTask, RecordedFailures, SOURCE_OPERATOR,
    TaskEvents, WRITER_OPERATOR,
};
use crate::time::{LoopExecutor, LoopProcessingTime, LoopTimer};
use koral_connector_api::Sink;
use koral_connector_api::util::clock::SystemClock;
use koral_plan::{ConnectorRole, LinearPlan};
use koral_runtime::checkpoint::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointCoordinatorConfiguration,
    CheckpointFailureManager, CheckpointsCleaner, CompletedCheckpointStore, FailJobCallback,
    RecoveryClaimMode, SavepointRestoreSettings, StandaloneCheckpointIdCounter,
    StandaloneCompletedCheckpointStore, TaskStateSnapshot,
};
use koral_runtime::committer::CommitterOperator;
use koral_runtime::coordination::{JobId, Timer};
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::executor_notifier::Executor;
use koral_runtime::operators::StreamTaskStateInitializerImpl;
use koral_runtime::state::filesystem_checkpoint_storage::FileSystemCheckpointStorage;
use koral_runtime::state::{CheckpointStorage, CheckpointStreamFactory};
use koral_table_factory::connector::sink::DynamicTableSinkContext;
use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
}

impl JobConfig {
    pub fn new(job_directory: impl Into<PathBuf>) -> Self {
        Self {
            job_directory: job_directory.into(),
            restore_from: None,
            checkpoint_interval: Duration::from_secs(10),
            retained_checkpoints: 2,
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

/// What the sink factory is told about the job: whether its source is bounded.
struct RunnerSinkContext {
    bounded: bool,
}
impl DynamicTableSinkContext for RunnerSinkContext {
    fn is_bounded(&self) -> bool {
        self.bounded
    }
}

/// How many checkpoint ids a report keeps.
const REPORTED_CHECKPOINTS: usize = 1024;
/// Raise when the operators, their ids or the layout of their state change.
const STATE_LAYOUT_VERSION: u32 = 1;
/// The shortest checkpoint interval the checkpoint coordinator accepts.
pub const MINIMUM_CHECKPOINT_INTERVAL: Duration = Duration::from_millis(10);
/// A checkpoint step is synchronous on this thread, so a coordinator future that has not
/// completed by now never will; the job fails instead of waiting forever.
const WAIT_FOR_COMPLETION: Duration = Duration::from_secs(30);
/// The longest the loop waits for source data before it checks the clock and the stop flag.
const IDLE_WAIT: Duration = Duration::from_millis(20);
/// A checkpoint that does not complete within this is abandoned by the coordinator.
const CHECKPOINT_TIMEOUT_MS: i64 = 10 * 60 * 1000;

/// Runs `plan` to completion or until `stop`. See the module documentation.
pub fn run(
    engine: &Engine,
    plan: &LinearPlan,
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
    let directory = JobDirectory::acquire(
        &config.job_directory,
        plan_fingerprint(plan),
        config.restore_from.as_deref(),
    )?;
    let mut run = Run::start(engine, plan, config, &directory)?;
    let result = run.drive(config, stop);
    let closed = run.close();
    match result {
        Ok(outcome) => {
            closed?;
            Ok(run.report(directory.identity(), outcome))
        }
        // The original failure is the cause; a close failure after it adds nothing.
        Err(error) => Err(error),
    }
}

/// FNV-1a over explicit, length-prefixed fields of both binding identities and the
/// projection: what a restore must find unchanged. It does not depend on any `Debug` text.
pub fn plan_fingerprint(plan: &LinearPlan) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut feed = |bytes: &[u8]| {
        for byte in (bytes.len() as u64).to_be_bytes().iter().chain(bytes) {
            hash = (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3);
        }
    };
    for identity in [plan.source().binding(), plan.sink().binding()] {
        feed(identity.component.as_bytes());
        feed(&[match identity.role {
            ConnectorRole::Source => 1,
            ConnectorRole::Sink => 2,
        }]);
        feed(&identity.versions.component.to_be_bytes());
        feed(&identity.versions.capability.to_be_bytes());
        feed(&identity.versions.layout.to_be_bytes());
        feed(&identity.configuration.0.to_be_bytes());
        feed(&identity.schema.0.to_be_bytes());
    }
    // The engine's own state layout: the operator chain a checkpoint was written for.
    feed(&STATE_LAYOUT_VERSION.to_be_bytes());
    for operator in [SOURCE_OPERATOR, WRITER_OPERATOR, COMMITTER_OPERATOR] {
        feed(&operator.value().to_be_bytes());
    }
    for index in plan.projection().indices() {
        feed(&(*index as u64).to_be_bytes());
    }
    hash
}

struct Run {
    job: JobId,
    coordinator_executor: Arc<LoopExecutor>,
    worker_executor: Arc<LoopExecutor>,
    checkpoint_executor: Arc<LoopExecutor>,
    timer: Arc<LoopTimer>,
    processing_time: LoopProcessingTime,
    storage: Arc<dyn CheckpointStorage>,
    checkpoint_coordinator: Arc<CheckpointCoordinator>,
    events: Arc<Mutex<TaskEvents>>,
    failures: Arc<RecordedFailures>,
    source: Box<dyn SourceStage>,
    /// The committer of the chain, when the sink has one.
    committer: Option<Rc<RefCell<CommitterOperator>>>,
    /// Records the source emitted into the chain.
    records_out: Rc<Cell<u64>>,
    restored_checkpoint: Option<i64>,
    checkpoints: std::collections::VecDeque<i64>,
    checkpoint_count: u64,
    last_pointer: Option<PathBuf>,
    closed: bool,
}

fn checkpoint_error(operation: &'static str) -> impl FnOnce(std::io::Error) -> RunError {
    move |error| RunError::Checkpoint {
        operation,
        cause: error.to_string(),
    }
}

impl Run {
    fn start(
        engine: &Engine,
        plan: &LinearPlan,
        config: &JobConfig,
        directory: &JobDirectory,
    ) -> Result<Self, RunError> {
        let job = JobId::new(directory.identity().job_id);
        let coordinator_executor = LoopExecutor::new("source-coordinator");
        let worker_executor = LoopExecutor::new("source-worker");
        let checkpoint_executor = LoopExecutor::new("checkpoint");
        let timer = LoopTimer::new();
        let processing_time = LoopProcessingTime::new();

        // Bind: a connector without a runtime, or a created source or sink that is not what
        // the runtime was registered for, fails the job before it reads or writes anything.
        let identifier = plan.source().binding().component.clone();
        let builder = engine
            .source_builder(&identifier)
            .ok_or_else(|| RunError::Binding {
                identifier: identifier.clone(),
                reason: "no source runtime is registered",
            })?;
        let mut source = builder(
            plan.source(),
            &StageContext {
                job_id: job,
                operator_id: SOURCE_OPERATOR,
                coordinator_executor: Arc::clone(&coordinator_executor),
                worker_executor: Arc::clone(&worker_executor),
                processing_time: processing_time.clone(),
            },
        )?;
        let sink_identifier = plan.sink().binding().component.clone();
        let bounded = plan
            .source()
            .source()
            .as_scan_table_source()
            .is_some_and(|scan| scan.scan_runtime_provider(&RunnerScanContext).is_bounded());
        let sink: Arc<dyn Sink> = plan
            .sink()
            .sink()
            .sink_runtime_provider(&RunnerSinkContext { bounded })
            .as_sink_v2_provider()
            .map(|provider| provider.create_sink())
            .ok_or(RunError::Binding {
                identifier: sink_identifier,
                reason: "the sink has no sink provider",
            })?;

        let storage = Arc::new(FileSystemCheckpointStorage::new(
            Arc::new(StdFileSystem),
            directory.checkpoint_directory(),
        )) as Arc<dyn CheckpointStorage>;
        let failures = Arc::new(RecordedFailures::default());
        let (task, events) = ChainTask::new();
        let interval = i64::try_from(config.checkpoint_interval.as_millis())
            .unwrap_or(i64::MAX)
            .max(1);
        let checkpoint_coordinator = Arc::new(
            CheckpointCoordinator::new(
                job,
                CheckpointCoordinatorConfiguration::builder()
                    .set_checkpoint_interval(interval)
                    .set_checkpoint_timeout(CHECKPOINT_TIMEOUT_MS)
                    .set_max_concurrent_checkpoints(1)
                    .build(),
                Arc::clone(&storage),
                Arc::new(StandaloneCompletedCheckpointStore::new(
                    config.retained_checkpoints.max(1),
                )) as Arc<dyn CompletedCheckpointStore>,
                Arc::new(StandaloneCheckpointIdCounter::new()),
                Arc::clone(&checkpoint_executor) as Arc<dyn Executor>,
                CheckpointsCleaner::new(),
                Arc::new(CheckpointFailureManager::new(
                    0,
                    Arc::clone(&failures) as Arc<dyn FailJobCallback>,
                )),
                Arc::new(ChainPlanCalculator::new(&task)),
                Arc::new(SystemClock::new()),
                Arc::clone(&timer) as Arc<dyn Timer>,
                vec![source.coordinator_context()],
            )
            .map_err(|error| RunError::Checkpoint {
                operation: "storage",
                cause: error.to_string(),
            })?,
        );

        let mut restored_checkpoint = None;
        let restore = match &config.restore_from {
            Some(path) => {
                let settings = SavepointRestoreSettings::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
                    path.to_string_lossy().into_owned(),
                    Some(false),
                    // The restored checkpoint is the operator's: this run never deletes it.
                    Some(RecoveryClaimMode::NoClaim),
                );
                // The restore resets the source coordinator, which must happen on its thread.
                // The runtime panics (as Flink throws) on operator state that does not map to
                // the chain or on a parallelism mismatch; a checkpoint is input, so that is a
                // failed restore, not a crashed process.
                let restored = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    coordinator_executor.run_inline(|| {
                        checkpoint_coordinator.restore_savepoint(&settings, &[task.vertex()])
                    })
                }))
                .map_err(|_| {
                    RunError::Restore(
                        "the checkpoint does not match this engine's operators".into(),
                    )
                })?
                .map_err(|error| RunError::Restore(error.to_string()))?;
                if !restored {
                    return Err(RunError::Restore("the checkpoint holds no state".into()));
                }
                let restore = events
                    .lock()
                    .expect("task events")
                    .restored
                    .clone()
                    .ok_or_else(|| RunError::Restore("the task received no state".into()))?;
                restored_checkpoint = Some(restore.checkpoint_id());
                Some(restore)
            }
            None => None,
        };

        // The operators after the source, linked: projection, writer and committer.
        let downstream = build_downstream(
            sink,
            EdgeAdapter::new(plan),
            restore
                .as_ref()
                .and_then(|restore| u64::try_from(restore.checkpoint_id()).ok()),
            Rc::new(processing_time.clone()),
        )?;
        let committer = downstream.committer.clone();
        let records_out = Rc::clone(&downstream.records_out);
        // Restore commits before input: the chain initializes and opens its operators from the
        // last to the first, the committer, then the writer, then the reader.
        source.start(downstream, &StreamTaskStateInitializerImpl::new(restore))?;

        Ok(Self {
            job,
            coordinator_executor,
            worker_executor,
            checkpoint_executor,
            timer,
            processing_time,
            storage,
            checkpoint_coordinator,
            events,
            failures,
            source,
            committer,
            records_out,
            restored_checkpoint,
            checkpoints: std::collections::VecDeque::new(),
            checkpoint_count: 0,
            last_pointer: None,
            closed: false,
        })
    }

    fn drive(&mut self, config: &JobConfig, stop: &StopHandle) -> Result<Outcome, RunError> {
        let mut due = Instant::now() + config.checkpoint_interval;
        loop {
            if stop.is_stop_requested() {
                self.checkpoint()?;
                return Ok(Outcome::Stopped);
            }
            self.tick();
            match self.source.step()? {
                SourceStep::More => {}
                SourceStep::Idle => {
                    let wait = due.saturating_duration_since(Instant::now()).min(IDLE_WAIT);
                    self.source.wait_for_data(wait);
                }
                SourceStep::End => {
                    self.source.end_of_input()?;
                    self.checkpoint_after_end()?;
                    return Ok(Outcome::Finished);
                }
            }
            if Instant::now() >= due {
                self.checkpoint()?;
                due = Instant::now() + config.checkpoint_interval;
            }
        }
    }

    /// Runs the work the executors and timers have queued.
    fn tick(&self) {
        self.timer.run_due();
        self.processing_time.fire_due();
        self.worker_executor.run_due_periodic();
        self.coordinator_executor.run_all();
        self.worker_executor.run_all();
    }

    /// The final checkpoint of a bounded job. The writer already handed the committer the final
    /// committables under the id the coordinator is about to assign; if the ids ever differed the
    /// commit would miss them, which shows as a checkpoint the committer still holds once the
    /// final checkpoint completed, and that is refused.
    fn checkpoint_after_end(&mut self) -> Result<(), RunError> {
        self.checkpoint()?;
        let held = self.committer.as_ref().is_some_and(|committer| {
            !committer
                .borrow()
                .collector()
                .checkpoints_up_to(u64::MAX)
                .is_empty()
        });
        if held {
            return Err(RunError::Internal(
                "the final committables were not assigned to the final checkpoint",
            ));
        }
        Ok(())
    }

    /// Takes one checkpoint through the checkpoint coordinator and commits it once the
    /// coordinator reports it complete. Returns its id.
    fn checkpoint(&mut self) -> Result<i64, RunError> {
        // Events the reader sent during its last poll belong to this cut: deliver them to the
        // source coordinator before it snapshots its state.
        self.source.drain_events()?;
        let future = self.checkpoint_coordinator.trigger_checkpoint(false);
        self.checkpoint_executor.run_all();
        self.coordinator_executor.run_all();
        self.checkpoint_executor.run_all();
        let id = *self
            .checkpoint_coordinator
            .get_pending_checkpoints()
            .keys()
            .next()
            .ok_or_else(|| match future.get_timeout(WAIT_FOR_COMPLETION) {
                Err(error) => RunError::Checkpoint {
                    operation: "trigger",
                    cause: error.to_string(),
                },
                Ok(_) => RunError::Internal("a checkpoint completed before its barrier"),
            })?;
        let Some((_, timestamp)) = self
            .events
            .lock()
            .expect("task events")
            .last_triggered
            .filter(|(triggered, _)| *triggered == id)
        else {
            return Err(RunError::Internal("the barrier did not reach the task"));
        };

        let access = self
            .storage
            .create_checkpoint_storage(self.job)
            .map_err(checkpoint_error("storage"))?;
        access
            .initialize_base_locations_for_checkpoint()
            .map_err(checkpoint_error("storage"))?;
        let location = access
            .initialize_location_for_checkpoint(id)
            .map_err(checkpoint_error("location"))?;
        // Until the coordinator completes it, the checkpoint's files are not a checkpoint: a
        // failure takes them away instead of leaving a half-written directory.
        let written = (|| {
            let factory: &dyn CheckpointStreamFactory = &*location;
            let snapshots = self.source.snapshot(id, timestamp, factory)?;
            // The task acknowledges the state of the operators that have some: the projection
            // keeps none, and a sink without a committer has no committer to snapshot.
            let mut task_state = TaskStateSnapshot::new();
            for (operator, futures) in snapshots {
                let state = futures
                    .state_future()
                    .get()
                    .map_err(|error| RunError::Checkpoint {
                        operation: "snapshot",
                        cause: error.to_string(),
                    })?;
                if state.has_state() {
                    task_state = task_state.with_state(operator, state);
                }
            }
            self.checkpoint_coordinator
                .receive_acknowledge_message(AcknowledgeCheckpoint::new_with_subtask_state(
                    self.job,
                    id,
                    koral_runtime::coordination::ExecutionAttemptId::new(0, 0),
                    task_state,
                ))
                .map_err(|error| RunError::Checkpoint {
                    operation: "complete",
                    cause: error.to_string(),
                })?;
            future
                .get_timeout(WAIT_FOR_COMPLETION)
                .map_err(|error| RunError::Checkpoint {
                    operation: "complete",
                    cause: error.to_string(),
                })
        })();
        let completed = match written {
            Ok(completed) => completed,
            Err(error) => {
                let _ = location.dispose_on_failure();
                return Err(error);
            }
        };
        if let Some(cause) = self.failures.0.lock().expect("failures").first() {
            return Err(RunError::Checkpoint {
                operation: "failure",
                cause: cause.clone(),
            });
        }
        self.last_pointer = Some(PathBuf::from(completed.external_pointer()));
        self.notify_completed(id)?;
        self.checkpoint_count += 1;
        if self.checkpoints.len() == REPORTED_CHECKPOINTS {
            self.checkpoints.pop_front();
        }
        self.checkpoints.push_back(id);
        Ok(id)
    }

    /// The coordinator reported the checkpoint durable: tell the operators, which commits.
    fn notify_completed(&mut self, id: i64) -> Result<(), RunError> {
        let completed = std::mem::take(&mut self.events.lock().expect("task events").completed);
        if !completed.contains(&id) {
            return Err(RunError::Internal(
                "the coordinator completed a checkpoint without telling the task",
            ));
        }
        for completed in completed {
            // The chain notifies the committer, which commits, then the other operators.
            self.source.notify_checkpoint_complete(completed)?;
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), RunError> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        // Pending checkpoints are aborted and their partial files disposed.
        self.checkpoint_coordinator.shutdown();
        self.source.close()
    }

    fn report(&self, identity: JobIdentity, outcome: Outcome) -> JobReport {
        JobReport {
            identity,
            outcome,
            restored_checkpoint: self.restored_checkpoint,
            checkpoints: self.checkpoints.iter().copied().collect(),
            checkpoint_count: self.checkpoint_count,
            records: self.records_out.get(),
            last_checkpoint: self.last_pointer.clone(),
        }
    }
}
