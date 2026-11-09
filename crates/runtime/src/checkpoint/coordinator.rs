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
// Modified for Koral from flink-runtime checkpoint/CheckpointCoordinator.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The checkpoint coordinator: construction, trigger path, periodic scheduler,
//! pending-checkpoint registry, aborts and shutdown.
//!
//! The coordinator lock is Flink's reentrant monitor. Flink synchronizes almost
//! every coordinator method on it; the port uses
//! `parking_lot::ReentrantMutex<()>` for the same re-entry behaviour and holds
//! it across cleaner and executor callbacks exactly where Flink synchronizes.
//! The pending map and request decider use short-lived inner mutexes; those are
//! never held across callbacks. Scheduled work goes through the injected
//! [`Timer`], generation-fenced so a cancelled trigger is a no-op.

use crate::checkpoint::cleaner::CheckpointsCleaner;
use crate::checkpoint::completed::CompletedCheckpoint;
use crate::checkpoint::decider::{CheckpointRequestDecider, CheckpointTriggerRequest};
use crate::checkpoint::failure_manager::CheckpointFailureManager;
use crate::checkpoint::id_counter::CheckpointIdCounter;
use crate::checkpoint::messages::{AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint};
use crate::checkpoint::operator_state::OperatorState;
use crate::checkpoint::pending::{PendingCheckpoint, TaskAcknowledgeResult};
use crate::checkpoint::plan::CheckpointJobVertex;
use crate::checkpoint::plan::CheckpointPlanCalculator;
use crate::checkpoint::store::CompletedCheckpointStore;
use crate::checkpoint::value::{
    CheckpointCoordinatorConfiguration, CheckpointException, CheckpointFailureReason,
    CheckpointProperties, DISABLED_CHECKPOINT_INTERVAL, RecoveryClaimMode,
    SavepointRestoreSettings,
};
use crate::concurrent::{CompletableFuture, FutureError};
use crate::coordination::OperatorCoordinatorCheckpointContext;
use crate::coordination::{JobId, Timer};
use crate::executor_notifier::Executor;
use crate::jobgraph::OperatorId;
use crate::state::{
    ByteStreamStateHandle, CheckpointStorage, CheckpointStorageAccess, CheckpointStorageLocation,
};
use koral_connector_api::SourceError;
use koral_connector_api::util::clock::Clock;
use parking_lot::ReentrantMutex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

/// Flink's `CheckpointStoreUtil.INVALID_CHECKPOINT_ID`.
const INVALID_CHECKPOINT_ID: i64 = -1;

/// Flink's `NUM_GHOST_CHECKPOINT_IDS`.
const NUM_GHOST_CHECKPOINT_IDS: usize = 16;

/// Flink `CheckpointCoordinator.OperatorCoordinatorRestoreBehavior`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CoordinatorRestoreBehavior {
    Skip,
    RestoreOrReset,
    RestoreIfCheckpointPresent,
}

type CoordinatorSnapshot = (
    Arc<dyn OperatorCoordinatorCheckpointContext>,
    CompletableFuture<Vec<u8>>,
);

struct CoordinatorInner {
    job: JobId,
    configuration: CheckpointCoordinatorConfiguration,
    checkpoint_properties: CheckpointProperties,
    executor: Arc<dyn Executor>,
    checkpoints_cleaner: CheckpointsCleaner,
    failure_manager: Arc<CheckpointFailureManager>,
    request_decider: Mutex<CheckpointRequestDecider>,
    storage_access: Arc<dyn CheckpointStorageAccess>,
    completed_checkpoint_store: Arc<dyn CompletedCheckpointStore>,
    checkpoint_id_counter: Arc<dyn CheckpointIdCounter>,
    plan_calculator: Arc<dyn CheckpointPlanCalculator>,
    timer: Arc<dyn Timer>,
    clock: Arc<dyn Clock>,
    scheduler: Arc<TriggerScheduler>,
    operator_coordinators: Vec<Arc<dyn OperatorCoordinatorCheckpointContext>>,
    /// Flink uses a `LinkedHashMap`; ids are monotonic, so id order equals
    /// insertion order here.
    pending_checkpoints: Arc<Mutex<BTreeMap<i64, Arc<PendingCheckpoint>>>>,
    /// Flink's bounded `recentExpiredCheckpoints`, used to distinguish a late
    /// acknowledgement for an expired checkpoint from an unknown id.
    recent_expired_checkpoints: Mutex<VecDeque<i64>>,
    lock: Arc<ReentrantMutex<()>>,
    shutdown: AtomicBool,
    periodic_scheduling: Arc<AtomicBool>,
    is_triggering: AtomicBool,
    /// Flink's `baseLocationsForCheckpointInitialized`.
    base_locations_initialized: AtomicBool,
    trigger_delay_millis: AtomicI64,
    last_checkpoint_completion_relative_time: AtomicI64,
}

/// Flink's `ScheduledTrigger` bookkeeping.
struct TriggerScheduler {
    timer: Arc<dyn Timer>,
    clock: Arc<dyn Clock>,
    lock: Arc<ReentrantMutex<()>>,
    periodic_scheduling: Arc<AtomicBool>,
    interval: i64,
    generation: AtomicU64,
    next_triggering_relative_time: AtomicI64,
    scheduled: AtomicBool,
    coordinator: OnceLock<Weak<CoordinatorInner>>,
}

impl TriggerScheduler {
    fn new(
        timer: Arc<dyn Timer>,
        clock: Arc<dyn Clock>,
        lock: Arc<ReentrantMutex<()>>,
        periodic_scheduling: Arc<AtomicBool>,
        interval: i64,
    ) -> Arc<Self> {
        Arc::new(Self {
            timer,
            clock,
            lock,
            periodic_scheduling,
            interval,
            generation: AtomicU64::new(0),
            next_triggering_relative_time: AtomicI64::new(i64::MAX),
            scheduled: AtomicBool::new(false),
            coordinator: OnceLock::new(),
        })
    }

    fn schedule(self: &Arc<Self>, current_relative_time: i64, delay_millis: i64) {
        let delay = delay_millis.max(0);
        self.next_triggering_relative_time.store(
            current_relative_time.saturating_add(delay),
            Ordering::SeqCst,
        );
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        self.scheduled.store(true, Ordering::SeqCst);
        let scheduler = Arc::clone(self);
        self.timer.schedule_once(
            Duration::from_millis(u64::try_from(delay).unwrap_or(u64::MAX)),
            Box::new(move || scheduler.fire(generation)),
        );
    }

    fn cancel(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        self.scheduled.store(false, Ordering::SeqCst);
        self.next_triggering_relative_time
            .store(i64::MAX, Ordering::SeqCst);
    }

    fn fire(self: &Arc<Self>, generation: u64) {
        // The generation check and the re-arm are one atomic step under the
        // coordinator's reentrant lock. Flink holds its monitor across both.
        {
            let _guard = self.lock.lock();
            if generation != self.generation.load(Ordering::SeqCst) {
                return;
            }
            self.scheduled.store(false, Ordering::SeqCst);
            if self.interval != DISABLED_CHECKPOINT_INTERVAL {
                let now = self.clock.relative_time_millis();
                let next = self
                    .next_triggering_relative_time
                    .load(Ordering::SeqCst)
                    .saturating_add(self.interval);
                if next == i64::MAX {
                    self.cancel();
                } else {
                    self.schedule(now, next.saturating_sub(now));
                }
            } else {
                self.cancel();
            }
        }
        if let Some(inner) = self.coordinator.get().and_then(Weak::upgrade) {
            inner.trigger_periodic();
        }
    }
}

/// Flink `CheckpointCoordinator`.
///
/// The inner `Arc` makes the coordinator cheap to share with the cleanup and
/// executor callbacks while keeping construction free of self-references.
pub struct CheckpointCoordinator {
    inner: Arc<CoordinatorInner>,
}

impl CheckpointCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        job: JobId,
        configuration: CheckpointCoordinatorConfiguration,
        checkpoint_storage: Arc<dyn CheckpointStorage>,
        completed_checkpoint_store: Arc<dyn CompletedCheckpointStore>,
        checkpoint_id_counter: Arc<dyn CheckpointIdCounter>,
        executor: Arc<dyn Executor>,
        checkpoints_cleaner: CheckpointsCleaner,
        failure_manager: Arc<CheckpointFailureManager>,
        plan_calculator: Arc<dyn CheckpointPlanCalculator>,
        clock: Arc<dyn Clock>,
        timer: Arc<dyn Timer>,
        operator_coordinators: Vec<Arc<dyn OperatorCoordinatorCheckpointContext>>,
    ) -> Result<Self, SourceError> {
        checkpoint_id_counter.start()?;
        let storage_access = checkpoint_storage.create_checkpoint_storage(job)?;
        let base_locations_initialized =
            configuration.checkpoint_interval() != DISABLED_CHECKPOINT_INTERVAL;
        if base_locations_initialized {
            storage_access.initialize_base_locations_for_checkpoint()?;
        }
        let checkpoint_properties =
            CheckpointProperties::for_checkpoint(configuration.checkpoint_retention_policy());
        let pending_checkpoints = Arc::new(Mutex::new(BTreeMap::new()));
        let pending_for_decider = Arc::clone(&pending_checkpoints);
        let cleaner_for_decider = checkpoints_cleaner.clone();
        let lock = Arc::new(ReentrantMutex::new(()));
        let periodic_scheduling = Arc::new(AtomicBool::new(false));
        let scheduler = TriggerScheduler::new(
            Arc::clone(&timer),
            Arc::clone(&clock),
            Arc::clone(&lock),
            Arc::clone(&periodic_scheduling),
            configuration.checkpoint_interval(),
        );
        let scheduler_for_decider = Arc::clone(&scheduler);
        let request_decider = CheckpointRequestDecider::new(
            usize::try_from(configuration.max_concurrent_checkpoints())
                .expect("the concurrency is positive"),
            Arc::new(move |current, delay| {
                let _guard = scheduler_for_decider.lock.lock();
                // A stop/shutdown can complete after a fire releases the lock but
                // before the periodic request is decided; do not re-arm then.
                if scheduler_for_decider
                    .periodic_scheduling
                    .load(Ordering::SeqCst)
                {
                    scheduler_for_decider.schedule(current, delay);
                }
            }),
            Arc::clone(&clock),
            configuration.min_pause_between_checkpoints(),
            Arc::new(move || {
                pending_for_decider
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .len()
            }),
            Arc::new(move || cleaner_for_decider.number_of_checkpoints_to_clean()),
        );
        let initial_triggering_delay = configuration.initial_triggering_delay();
        let inner = Arc::new(CoordinatorInner {
            job,
            configuration,
            checkpoint_properties,
            executor,
            checkpoints_cleaner,
            failure_manager,
            request_decider: Mutex::new(request_decider),
            storage_access,
            completed_checkpoint_store,
            checkpoint_id_counter,
            plan_calculator,
            timer,
            clock,
            scheduler,
            operator_coordinators,
            pending_checkpoints,
            recent_expired_checkpoints: Mutex::new(VecDeque::with_capacity(
                NUM_GHOST_CHECKPOINT_IDS,
            )),
            lock,
            shutdown: AtomicBool::new(false),
            periodic_scheduling,
            is_triggering: AtomicBool::new(false),
            base_locations_initialized: AtomicBool::new(base_locations_initialized),
            trigger_delay_millis: AtomicI64::new(initial_triggering_delay),
            last_checkpoint_completion_relative_time: AtomicI64::new(0),
        });
        let _ = inner.scheduler.coordinator.set(Arc::downgrade(&inner));
        Ok(Self { inner })
    }

    pub fn job_id(&self) -> JobId {
        self.inner.job
    }

    pub fn configuration(&self) -> CheckpointCoordinatorConfiguration {
        self.inner.configuration.clone()
    }

    pub fn checkpoint_properties(&self) -> CheckpointProperties {
        self.inner.checkpoint_properties
    }

    pub fn is_shutdown(&self) -> bool {
        self.inner.shutdown.load(Ordering::SeqCst)
    }

    pub fn is_periodic_checkpointing_started(&self) -> bool {
        self.inner.periodic_scheduling.load(Ordering::SeqCst)
    }

    pub fn is_periodic_checkpointing_configured(&self) -> bool {
        self.inner.configuration.checkpoint_interval() != DISABLED_CHECKPOINT_INTERVAL
    }

    pub fn is_current_periodic_trigger_available(&self) -> bool {
        self.inner.scheduler.scheduled.load(Ordering::SeqCst)
    }

    pub fn get_number_of_pending_checkpoints(&self) -> usize {
        self.inner.lock_pending().len()
    }

    pub fn get_pending_checkpoint(&self, checkpoint_id: i64) -> Option<Arc<PendingCheckpoint>> {
        self.inner.lock_pending().get(&checkpoint_id).cloned()
    }

    /// A snapshot of the pending checkpoints, as Flink's test-visible map.
    pub fn get_pending_checkpoints(&self) -> BTreeMap<i64, Arc<PendingCheckpoint>> {
        self.inner.lock_pending().clone()
    }

    /// Flink's `getNumberOfRetainedSuccessfulCheckpoints`.
    pub fn get_number_of_retained_successful_checkpoints(&self) -> usize {
        self.inner
            .completed_checkpoint_store
            .get_number_of_retained_checkpoints()
    }

    /// Flink's `getSuccessfulCheckpoints`.
    pub fn get_successful_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        self.inner.completed_checkpoint_store.get_all_checkpoints()
    }

    /// Flink's `getLatestCompletedCheckpoint`.
    pub fn get_latest_completed_checkpoint(&self) -> Option<Arc<CompletedCheckpoint>> {
        self.inner
            .completed_checkpoint_store
            .get_latest_checkpoint()
    }

    /// Flink's package-private last-completion timestamp, exposed for tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn get_last_checkpoint_completion_relative_time(&self) -> i64 {
        self.inner
            .last_checkpoint_completion_relative_time
            .load(Ordering::SeqCst)
    }

    /// Flink `restoreLatestCheckpointedStateToAll`: restores the latest completed
    /// checkpoint to the given vertices and their tasks, then restores or resets
    /// the operator coordinators.
    pub fn restore_latest_checkpointed_state_to_all(
        &self,
        tasks: &[Arc<dyn CheckpointJobVertex>],
        allow_non_restored_state: bool,
    ) -> bool {
        self.restore_latest_checkpointed_state_internal(
            tasks,
            allow_non_restored_state,
            CoordinatorRestoreBehavior::RestoreOrReset,
            false,
            false,
        )
        .is_some()
    }

    /// Flink `restoreLatestCheckpointedStateToSubtasks`: restores the latest
    /// checkpoint to the given vertices, accepting unmatched state and skipping
    /// the operator coordinators.
    pub fn restore_latest_checkpointed_state_to_subtasks(
        &self,
        tasks: &[Arc<dyn CheckpointJobVertex>],
    ) -> Option<i64> {
        self.restore_latest_checkpointed_state_internal(
            tasks,
            true,
            CoordinatorRestoreBehavior::Skip,
            false,
            false,
        )
    }

    /// Flink `restoreInitialCheckpointIfPresent`: restores the latest checkpoint
    /// when one exists and reports whether state was restored. The only
    /// restore entry point that checks for partially finished operators
    /// (`checkForPartiallyFinishedOperators = true`), matching Flink: an
    /// initial restore means JobManager failover, where the job graph is
    /// guaranteed to match exactly.
    pub fn restore_initial_checkpoint_if_present(
        &self,
        tasks: &[Arc<dyn CheckpointJobVertex>],
        allow_non_restored_state: bool,
    ) -> bool {
        self.restore_latest_checkpointed_state_internal(
            tasks,
            allow_non_restored_state,
            CoordinatorRestoreBehavior::RestoreIfCheckpointPresent,
            true,
            false,
        )
        .is_some()
    }

    /// Flink `CheckpointCoordinator.restoreSavepoint`: restores from an
    /// explicit checkpoint path. In Koral's no-HA design this is the only
    /// restore entry point that can recover a brand new process, since the
    /// other restore methods only read the in-memory completed-checkpoint
    /// store. The `userClassLoader` parameter (legacy-format class
    /// resolution) has no port, matching every other metadata function.
    /// `registerSharedStatesAfterRestored` has no port either: the
    /// in-memory store has no shared-state registry at all (see
    /// docs/flink-port.md).
    pub fn restore_savepoint(
        &self,
        restore_settings: &SavepointRestoreSettings,
        tasks: &[Arc<dyn CheckpointJobVertex>],
    ) -> io::Result<bool> {
        // Flink's `checkNotNull(savepointPointer, ...)`: a caller restores only when
        // `restore_savepoint()` is true, so a missing path is a programming error.
        let restore_path = restore_settings
            .restore_path()
            .expect("The savepoint path cannot be null.");
        let checkpoint_location = self.inner.storage_access.resolve_checkpoint(restore_path)?;
        let checkpoint_properties = match restore_settings.recovery_claim_mode() {
            RecoveryClaimMode::Claim => self.inner.checkpoint_properties,
            RecoveryClaimMode::NoClaim => CheckpointProperties::for_unclaimed_snapshot(),
        };
        let savepoint = crate::checkpoint::metadata::load_and_validate_checkpoint(
            self.inner.job,
            tasks,
            Arc::from(checkpoint_location),
            restore_settings.allow_non_restored_state(),
            checkpoint_properties,
        )?;
        let checkpoint_id = savepoint.checkpoint_id();
        // A decoded checkpoint id is untrusted input (see
        // `checkpoint::metadata`'s own checked-arithmetic rule); computed
        // before the store add, so a hostile `_metadata` claiming
        // `i64::MAX` fails cleanly without changing the store or the
        // counter at all. Flink's own `long` addition would silently
        // wrap instead, but every other arithmetic combination on a
        // decoded value in this port already rejects overflow rather
        // than reproducing Flink's wraparound (see docs/flink-port.md).
        let next_checkpoint_id = checkpoint_id.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "checkpoint id overflows the next checkpoint id",
            )
        })?;
        self.inner
            .completed_checkpoint_store
            .add_checkpoint_and_subsume_oldest_one(
                Arc::new(savepoint),
                &self.inner.checkpoints_cleaner,
                self.inner.post_cleanup(),
            )
            .map_err(io::Error::other)?;
        self.inner
            .checkpoint_id_counter
            .set_count(next_checkpoint_id)
            .map_err(io::Error::other)?;
        Ok(self
            .restore_latest_checkpointed_state_internal(
                tasks,
                restore_settings.allow_non_restored_state(),
                CoordinatorRestoreBehavior::RestoreIfCheckpointPresent,
                true,
                true,
            )
            .is_some())
    }

    /// Flink `restoreLatestCheckpointedStateInternal`, without statistics,
    /// in-flight-data extraction or master hooks (deferred with those
    /// features). State is assigned at the same parallelism; rescaling is
    /// deferred.
    fn restore_latest_checkpointed_state_internal(
        &self,
        tasks: &[Arc<dyn CheckpointJobVertex>],
        allow_non_restored_state: bool,
        coordinator_behavior: CoordinatorRestoreBehavior,
        check_for_partially_finished_operators: bool,
        error_if_no_checkpoint: bool,
    ) -> Option<i64> {
        let _guard = self.inner.lock.lock();
        assert!(
            !self.inner.shutdown.load(Ordering::SeqCst),
            "CheckpointCoordinator is shut down"
        );
        let latest = self
            .inner
            .completed_checkpoint_store
            .get_latest_checkpoint();
        let Some(latest) = latest else {
            assert!(!error_if_no_checkpoint, "No completed checkpoint available");
            if coordinator_behavior == CoordinatorRestoreBehavior::RestoreOrReset {
                self.reset_operator_coordinators(None, &HashMap::new());
            }
            return None;
        };
        if check_for_partially_finished_operators {
            crate::checkpoint::finished_state_checker::validate_operators_finished_state(
                tasks,
                &latest.operator_states(),
            );
        }
        crate::checkpoint::restore::assign_states(
            latest.checkpoint_id(),
            tasks,
            &latest.operator_states(),
            allow_non_restored_state,
        );
        if coordinator_behavior != CoordinatorRestoreBehavior::Skip {
            self.reset_operator_coordinators(
                Some(latest.checkpoint_id()),
                &latest.operator_states(),
            );
        }
        Some(latest.checkpoint_id())
    }

    fn reset_operator_coordinators(
        &self,
        checkpoint_id: Option<i64>,
        operator_states: &HashMap<OperatorId, OperatorState>,
    ) {
        for coordinator in &self.inner.operator_coordinators {
            let data = operator_states
                .get(&coordinator.operator_id())
                .and_then(|state| state.coordinator_state())
                .map(|handle| handle.data());
            coordinator
                .reset_to_checkpoint(checkpoint_id, data)
                .unwrap_or_else(|error| panic!("Error from OperatorCoordinator: {error}"));
        }
    }

    /// Flink `receiveDeclineMessage`: aborts a known pending checkpoint with the
    /// task's exception; unknown or already-removed ids are ignored.
    pub fn receive_decline_message(&self, message: DeclineCheckpoint) {
        let _guard = self.inner.lock.lock();
        if self.inner.shutdown.load(Ordering::SeqCst) {
            return;
        }
        assert!(
            message.job_id() == self.inner.job,
            "Received DeclineCheckpoint message for job {} while this coordinator handles job {}",
            message.job_id(),
            self.inner.job
        );
        let checkpoint = self
            .inner
            .lock_pending()
            .get(&message.checkpoint_id())
            .cloned();
        if let Some(checkpoint) = checkpoint {
            assert!(
                !checkpoint.is_disposed(),
                "Received message for discarded but non-removed checkpoint {}",
                message.checkpoint_id()
            );
            self.inner
                .abort_pending_checkpoint(&checkpoint, message.checkpoint_exception());
        }
    }

    /// Flink `receiveAcknowledgeMessage`: records a task's state, completes the
    /// checkpoint when every task has acknowledged, and reports whether the
    /// message belonged to a pending (or recently expired) checkpoint.
    pub fn receive_acknowledge_message(
        &self,
        message: AcknowledgeCheckpoint,
    ) -> Result<bool, CheckpointException> {
        let _guard = self.inner.lock.lock();
        if self.inner.shutdown.load(Ordering::SeqCst) {
            return Ok(false);
        }
        if message.job_id() != self.inner.job {
            return Ok(false);
        }

        let checkpoint_id = message.checkpoint_id();
        let checkpoint = self.inner.lock_pending().get(&checkpoint_id).cloned();
        match checkpoint {
            Some(checkpoint) => {
                if checkpoint.is_disposed() {
                    panic!(
                        "Received message for discarded but non-removed checkpoint {checkpoint_id}"
                    );
                }
                match checkpoint
                    .acknowledge_task(message.task_execution_id(), message.subtask_state())
                {
                    TaskAcknowledgeResult::Success => {
                        if checkpoint.is_fully_acknowledged() {
                            self.inner.complete_pending_checkpoint(&checkpoint)?;
                        }
                    }
                    // Unknown and discarded acknowledgements drop their
                    // subtask state with the message; the in-memory state has
                    // no external handle to discard.
                    TaskAcknowledgeResult::Duplicate
                    | TaskAcknowledgeResult::Unknown
                    | TaskAcknowledgeResult::Discarded => {}
                }
                Ok(true)
            }
            None => {
                let was_pending_checkpoint = self
                    .inner
                    .recent_expired_checkpoints
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .contains(&checkpoint_id);
                Ok(was_pending_checkpoint)
            }
        }
    }

    /// Flink's clean shutdown: stop scheduling, fail queued requests and abort
    /// every pending checkpoint with the shutdown reason.
    pub fn shutdown(&self) {
        let _guard = self.inner.lock.lock();
        if self.inner.shutdown.swap(true, Ordering::SeqCst) {
            return;
        }
        self.inner
            .periodic_scheduling
            .store(false, Ordering::SeqCst);
        self.inner.scheduler.cancel();
        let exception =
            CheckpointException::new(CheckpointFailureReason::CheckpointCoordinatorShutdown);
        self.abort_pending_and_queued_checkpoints(&exception);
    }

    pub fn start_checkpoint_scheduler(&self) {
        let _guard = self.inner.lock.lock();
        assert!(!self.is_shutdown(), "Checkpoint coordinator is shut down");
        assert!(
            self.is_periodic_checkpointing_configured(),
            "Can not start checkpoint scheduler, if no periodic checkpointing is configured"
        );
        if self.is_periodic_checkpointing_started() {
            self.stop_checkpoint_scheduler();
        }
        self.inner.periodic_scheduling.store(true, Ordering::SeqCst);
        let now = self.inner.clock.relative_time_millis();
        let delay = self.inner.trigger_delay_millis.load(Ordering::SeqCst);
        self.inner.scheduler.schedule(now, delay);
        // A restart of the scheduler is delayed by the minimum pause, as in Flink.
        self.inner.trigger_delay_millis.store(
            self.inner.configuration.min_pause_between_checkpoints(),
            Ordering::SeqCst,
        );
    }

    pub fn stop_checkpoint_scheduler(&self) {
        let _guard = self.inner.lock.lock();
        self.inner
            .periodic_scheduling
            .store(false, Ordering::SeqCst);
        self.inner.scheduler.cancel();
        let exception =
            CheckpointException::new(CheckpointFailureReason::CheckpointCoordinatorSuspend);
        self.abort_pending_and_queued_checkpoints(&exception);
    }

    /// Triggers a checkpoint and returns the request's completion future.
    pub fn trigger_checkpoint(
        &self,
        is_periodic: bool,
    ) -> CompletableFuture<Arc<crate::checkpoint::completed::CompletedCheckpoint>> {
        let request = Arc::new(CheckpointTriggerRequest::new(
            self.inner.checkpoint_properties,
            is_periodic,
        ));
        self.schedule_request(Arc::clone(&request));
        request.completion_future()
    }

    fn schedule_request(&self, request: Arc<CheckpointTriggerRequest>) {
        let _guard = self.inner.lock.lock();
        let decision = {
            self.inner
                .request_decider
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .decide_request_to_execute(
                    Arc::clone(&request),
                    self.inner.is_triggering.load(Ordering::SeqCst),
                    self.inner
                        .last_checkpoint_completion_relative_time
                        .load(Ordering::SeqCst),
                )
        };
        // Completions and the reschedule run under the coordinator's reentrant
        // lock, but with the decider mutex released, as Flink does.
        if let Some(chosen) = decision.finish() {
            self.inner.start_triggering_checkpoint(chosen);
        }
    }

    /// Aborts every pending checkpoint with the given exception.
    pub fn abort_pending_checkpoints(&self, exception: CheckpointException) {
        let _guard = self.inner.lock.lock();
        self.inner
            .abort_pending_checkpoints_with(|_| true, &exception);
    }

    /// Test-visible wrapper for the internal queued+pending abort path.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn abort_pending_and_queued_checkpoints_for_testing(
        &self,
        exception: &CheckpointException,
    ) {
        self.abort_pending_and_queued_checkpoints(exception);
    }

    /// Adds a pending checkpoint for tests; the trigger path is the production
    /// registration point.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn add_pending_checkpoint_for_testing(&self, checkpoint: Arc<PendingCheckpoint>) {
        self.inner
            .lock_pending()
            .insert(checkpoint.checkpoint_id(), checkpoint);
    }

    /// Queues a trigger request for tests; the trigger path is the production
    /// caller of the decider.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn enqueue_trigger_request_for_testing(
        &self,
        request: Arc<CheckpointTriggerRequest>,
        is_triggering: bool,
        last_completion_ms: i64,
    ) -> Option<Arc<CheckpointTriggerRequest>> {
        let decision = self
            .inner
            .request_decider
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .decide_request_to_execute(request, is_triggering, last_completion_ms);
        decision.finish()
    }

    pub(crate) fn abort_pending_and_queued_checkpoints(&self, exception: &CheckpointException) {
        let _guard = self.inner.lock.lock();
        let queued = self
            .inner
            .request_decider
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take_all_queued();
        for request in queued {
            request.complete_exceptionally(exception.clone());
        }
        self.inner
            .abort_pending_checkpoints_with(|_| true, exception);
    }
}

impl CheckpointResponder for CheckpointCoordinator {
    fn acknowledge_checkpoint(
        &self,
        message: AcknowledgeCheckpoint,
    ) -> Result<bool, CheckpointException> {
        self.receive_acknowledge_message(message)
    }

    fn decline_checkpoint(&self, message: DeclineCheckpoint) {
        self.receive_decline_message(message);
    }
}

impl CoordinatorInner {
    fn lock_pending(&self) -> std::sync::MutexGuard<'_, BTreeMap<i64, Arc<PendingCheckpoint>>> {
        self.pending_checkpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn pre_check_global_state(&self, is_periodic: bool) -> Result<(), CheckpointException> {
        if self.shutdown.load(Ordering::SeqCst) {
            return Err(CheckpointException::new(
                CheckpointFailureReason::CheckpointCoordinatorShutdown,
            ));
        }
        if is_periodic && !self.periodic_scheduling.load(Ordering::SeqCst) {
            return Err(CheckpointException::new(
                CheckpointFailureReason::PeriodicSchedulerShutdown,
            ));
        }
        Ok(())
    }

    fn trigger_periodic(self: &Arc<Self>) {
        let request = Arc::new(CheckpointTriggerRequest::new(
            self.checkpoint_properties,
            true,
        ));
        self.schedule_request_for_inner(Arc::clone(&request));
    }

    fn schedule_request_for_inner(self: &Arc<Self>, request: Arc<CheckpointTriggerRequest>) {
        let _guard = self.lock.lock();
        let decision = {
            self.request_decider
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .decide_request_to_execute(
                    Arc::clone(&request),
                    self.is_triggering.load(Ordering::SeqCst),
                    self.last_checkpoint_completion_relative_time
                        .load(Ordering::SeqCst),
                )
        };
        if let Some(chosen) = decision.finish() {
            self.start_triggering_checkpoint(chosen);
        }
    }

    fn start_triggering_checkpoint(self: &Arc<Self>, request: Arc<CheckpointTriggerRequest>) {
        let timestamp = self.clock.absolute_time_millis();
        {
            let _guard = self.lock.lock();
            if let Err(exception) = self.pre_check_global_state(request.is_periodic()) {
                drop(_guard);
                self.on_trigger_failure(request, exception);
                return;
            }
            assert!(
                !self.is_triggering.swap(true, Ordering::SeqCst),
                "the coordinator is already triggering a checkpoint"
            );
        }
        let plan_future = self.plan_calculator.calculate_checkpoint_plan();
        let inner = Arc::clone(self);
        plan_future.when_complete(Box::new(move |result| match result {
            Ok(plan) => {
                let inner_for_executor = Arc::clone(&inner);
                inner.executor.execute(Box::new(move || {
                    inner_for_executor.create_pending_checkpoint(request, plan, timestamp);
                }));
            }
            Err(FutureError::CheckpointFailure(exception)) => {
                inner.on_trigger_failure(request, exception);
            }
            Err(error) => {
                inner.on_trigger_failure(
                    request,
                    CheckpointException::new_with_message(
                        error.to_string(),
                        CheckpointFailureReason::TriggerCheckpointFailure,
                    ),
                );
            }
        }));
    }

    /// Flink's `initializeCheckpointLocation` for a checkpoint: the base locations are
    /// initialised on first use when the constructor skipped them.
    fn initialize_checkpoint_location(
        &self,
        checkpoint_id: i64,
    ) -> io::Result<Box<dyn CheckpointStorageLocation>> {
        if !self.base_locations_initialized.load(Ordering::SeqCst) {
            self.storage_access
                .initialize_base_locations_for_checkpoint()?;
            self.base_locations_initialized
                .store(true, Ordering::SeqCst);
        }
        self.storage_access
            .initialize_location_for_checkpoint(checkpoint_id)
    }

    fn create_pending_checkpoint(
        self: &Arc<Self>,
        request: Arc<CheckpointTriggerRequest>,
        plan: Arc<dyn crate::checkpoint::plan::CheckpointPlan>,
        timestamp: i64,
    ) {
        let registered: Arc<Mutex<Option<Arc<PendingCheckpoint>>>> = Arc::new(Mutex::new(None));
        let registered_for_closure = Arc::clone(&registered);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || -> Result<Option<Vec<CoordinatorSnapshot>>, CheckpointException> {
                {
                    let _guard = self.lock.lock();
                    self.pre_check_global_state(request.is_periodic())?;
                    let checkpoint_id =
                        self.checkpoint_id_counter
                            .get_and_increment()
                            .map_err(|error| {
                                CheckpointException::new_with_message(
                                    error.to_string(),
                                    CheckpointFailureReason::IoException,
                                )
                            })?;
                    let coordinator_ids: Vec<OperatorId> = self
                        .operator_coordinators
                        .iter()
                        .map(|coordinator| coordinator.operator_id())
                        .collect();
                    let pending = Arc::new(PendingCheckpoint::new(
                        self.job,
                        checkpoint_id,
                        timestamp,
                        plan,
                        coordinator_ids,
                        request.properties(),
                        request.completion_future(),
                    ));
                    let cancelled = Arc::new(AtomicBool::new(false));
                    let cancelled_for_handle = Arc::clone(&cancelled);
                    let has_canceller = pending.set_canceller_handle(Arc::new(move || {
                        cancelled_for_handle.store(true, Ordering::SeqCst);
                    }));
                    self.lock_pending()
                        .insert(checkpoint_id, Arc::clone(&pending));
                    *registered_for_closure
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some(Arc::clone(&pending));
                    if has_canceller {
                        let pending_for_timeout = Arc::clone(&pending);
                        let coordinator = Arc::downgrade(self);
                        let timeout = self.configuration.checkpoint_timeout().max(0);
                        self.timer.schedule_once(
                            Duration::from_millis(u64::try_from(timeout).unwrap_or(u64::MAX)),
                            Box::new(move || {
                                if cancelled.load(Ordering::SeqCst)
                                    || pending_for_timeout.is_disposed()
                                {
                                    return;
                                }
                                if let Some(coordinator) = coordinator.upgrade() {
                                    coordinator.abort_one(
                                        &pending_for_timeout,
                                        &CheckpointException::new(
                                            CheckpointFailureReason::CheckpointExpired,
                                        ),
                                    );
                                }
                            }),
                        );
                    }
                    // As in Flink, the location is initialised after the pending
                    // checkpoint is registered, so its failure aborts a registered
                    // checkpoint.
                    let storage_location = self
                        .initialize_checkpoint_location(checkpoint_id)
                        .map_err(|error| {
                            CheckpointException::new_with_message(
                                error.to_string(),
                                CheckpointFailureReason::IoException,
                            )
                        })?;
                    pending.set_checkpoint_target_location(storage_location.into());
                }
                let pending = registered_for_closure
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
                    .expect("the pending checkpoint was registered");
                if pending.is_disposed() {
                    return Err(CheckpointException::new(
                        CheckpointFailureReason::TriggerCheckpointFailure,
                    ));
                }
                if self.operator_coordinators.is_empty() {
                    self.dispatch_task_triggers(&pending, timestamp);
                    Ok(None)
                } else {
                    let snapshots = self
                        .operator_coordinators
                        .iter()
                        .map(|coordinator| {
                            let result = CompletableFuture::new();
                            coordinator
                                .checkpoint_coordinator(pending.checkpoint_id(), result.clone());
                            (Arc::clone(coordinator), result)
                        })
                        .collect();
                    Ok(Some(snapshots))
                }
            },
        ));
        match outcome {
            Ok(Ok(None)) => self.finish_triggering(),
            Ok(Ok(Some(snapshots))) => {
                let pending = registered
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
                    .expect("the pending checkpoint was registered");
                self.complete_coordinator_snapshots(pending, timestamp, snapshots);
            }
            Ok(Err(exception)) => {
                let registered_pending = registered
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                match registered_pending {
                    Some(pending) if !pending.is_disposed() => {
                        // Flink aborts the coordinators' current triggering first, then
                        // the registered checkpoint, which reports the failure under
                        // its id.
                        self.abort_current_coordinator_triggering();
                        let abort = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            self.abort_one(&pending, &exception);
                        }));
                        if let Err(payload) = abort {
                            self.finish_trigger_failure(request, exception, false);
                            std::panic::resume_unwind(payload);
                        }
                        self.finish_trigger_failure(request, exception, false);
                    }
                    _ => self.on_trigger_failure(request, exception),
                }
            }
            Err(payload) => {
                // As in Flink's `onTriggerFailure`, the coordinators' current triggering
                // is aborted before the registered checkpoint.
                self.abort_current_coordinator_triggering();
                let had_pending = if let Some(pending) = registered
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
                {
                    let abort = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        self.abort_one(
                            &pending,
                            &CheckpointException::new(
                                CheckpointFailureReason::TriggerCheckpointFailure,
                            ),
                        );
                    }));
                    self.lock_pending().remove(&pending.checkpoint_id());
                    if let Err(payload) = abort {
                        // Reset the flag and pump before resuming the abort panic.
                        self.finish_trigger_failure(
                            request,
                            CheckpointException::new_with_message(
                                "abort panicked during trigger failure",
                                CheckpointFailureReason::TriggerCheckpointFailure,
                            ),
                            false,
                        );
                        std::panic::resume_unwind(payload);
                    }
                    true
                } else {
                    false
                };
                let message = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| {
                        payload
                            .downcast_ref::<&str>()
                            .map(|text| (*text).to_owned())
                    })
                    .unwrap_or_else(|| "checkpoint trigger panicked".to_owned());
                // A completed abort reports the failure under the checkpoint
                // id. If the abort itself panicked, nothing was reported (its
                // reason is uncounted either way), so do not count this failure
                // again under -1.
                self.finish_trigger_failure(
                    request,
                    CheckpointException::new_with_message(
                        message,
                        CheckpointFailureReason::TriggerCheckpointFailure,
                    ),
                    !had_pending,
                );
            }
        }
    }

    fn dispatch_task_triggers(self: &Arc<Self>, pending: &Arc<PendingCheckpoint>, timestamp: i64) {
        for task in pending.checkpoint_plan().tasks_to_trigger() {
            if pending.is_disposed() {
                break;
            }
            let trigger = task.trigger_checkpoint(pending.checkpoint_id(), timestamp);
            let coordinator = Arc::downgrade(self);
            let pending_for_failure = Arc::clone(pending);
            trigger.when_complete(Box::new(move |result| {
                if result.is_err()
                    && let Some(coordinator) = coordinator.upgrade()
                {
                    coordinator.abort_one(
                        &pending_for_failure,
                        &CheckpointException::new(
                            CheckpointFailureReason::TriggerCheckpointFailure,
                        ),
                    );
                }
            }));
        }
    }

    /// Flink's `triggerAndAcknowledgeAllCoordinatorCheckpoints`: waits for every
    /// coordinator snapshot, acknowledges the states into the pending
    /// checkpoint, and only then dispatches the task barriers.
    fn complete_coordinator_snapshots(
        self: &Arc<Self>,
        pending: Arc<PendingCheckpoint>,
        timestamp: i64,
        snapshots: Vec<CoordinatorSnapshot>,
    ) {
        let futures = snapshots.iter().map(|(_, result)| result.clone()).collect();
        let combined = crate::concurrent::all_of(futures);
        let coordinator = Arc::clone(self);
        combined.when_complete(Box::new(move |outcome| {
            let coordinator = Arc::clone(&coordinator);
            let executor = Arc::clone(&coordinator.executor);
            let pending_for_finally = Arc::clone(&pending);
            executor.execute(Box::new(move || {
                let pending_for_body = Arc::clone(&pending);
                // Whether the body already aborted the coordinators' current triggering,
                // so the panic handler below does not repeat it.
                let current_aborted = std::cell::Cell::new(false);
                let abort_current = || {
                    current_aborted.set(true);
                    coordinator.abort_current_coordinator_triggering();
                };
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    match outcome {
                        Ok(states) => {
                            if pending_for_body.is_disposed() {
                                coordinator.fail_disposed_trigger(&pending_for_body);
                                return;
                            }
                            for ((context, _), state) in snapshots.iter().zip(states) {
                                // Flink's `OperatorCoordinatorCheckpoints` wraps
                                // each resolved coordinator checkpoint into a
                                // `ByteStreamStateHandle` named after the
                                // operator id as soon as the future completes.
                                let state_handle = Arc::new(ByteStreamStateHandle::new(
                                    context.operator_id().to_string(),
                                    state,
                                ));
                                let result = pending_for_body.acknowledge_coordinator_state(
                                    context.operator_id(),
                                    context.current_parallelism(),
                                    context.max_parallelism(),
                                    Some(state_handle),
                                );
                                if result != TaskAcknowledgeResult::Success {
                                    let exception = CheckpointException::new_with_message(
                                        format!(
                                            "Coordinator state not acknowledged successfully: {result:?}"
                                        ),
                                        CheckpointFailureReason::TriggerCheckpointFailure,
                                    );
                                    abort_current();
                                    coordinator.abort_one(&pending_for_body, &exception);
                                    coordinator.finish_triggering();
                                    return;
                                }
                            }
                            let dispatched =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    coordinator.dispatch_task_triggers(&pending_for_body, timestamp)
                                }));
                            if dispatched.is_err() {
                                abort_current();
                                if !pending_for_body.is_disposed() {
                                    coordinator.abort_one(
                                        &pending_for_body,
                                        &CheckpointException::new(
                                            CheckpointFailureReason::TriggerCheckpointFailure,
                                        ),
                                    );
                                }
                            }
                            coordinator.finish_triggering();
                        }
                        Err(_error) => {
                            if pending_for_body.is_disposed() {
                                coordinator.fail_disposed_trigger(&pending_for_body);
                            } else {
                                abort_current();
                                coordinator.abort_one(
                                    &pending_for_body,
                                    &CheckpointException::new(
                                        CheckpointFailureReason::TriggerCheckpointFailure,
                                    ),
                                );
                                coordinator.finish_triggering();
                            }
                        }
                    }
                }));
                if let Err(payload) = outcome {
                    // Flink's `onTriggerFailure` finally-equivalent: abort any
                    // registered pending checkpoint, open the coordinator
                    // gateways and reset/pump even when the abort itself panics.
                    if !current_aborted.get() {
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            coordinator.abort_current_coordinator_triggering()
                        }));
                    }
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        if !pending_for_finally.is_disposed() {
                            coordinator.abort_one(
                                &pending_for_finally,
                                &CheckpointException::new(
                                    CheckpointFailureReason::TriggerCheckpointFailure,
                                ),
                            );
                        }
                    }));
                    coordinator.finish_triggering();
                    std::panic::resume_unwind(payload);
                }
            }));
        }));
    }

    fn fail_disposed_trigger(self: &Arc<Self>, pending: &Arc<PendingCheckpoint>) {
        self.abort_current_coordinator_triggering();
        self.failure_manager.handle_job_level_checkpoint_exception(
            pending.properties(),
            CheckpointException::new(CheckpointFailureReason::TriggerCheckpointFailure),
            pending.checkpoint_id(),
        );
        self.finish_triggering();
    }

    fn abort_current_coordinator_triggering(&self) {
        for coordinator in &self.operator_coordinators {
            coordinator.abort_current_triggering();
        }
    }

    fn finish_triggering(self: &Arc<Self>) {
        self.is_triggering.store(false, Ordering::SeqCst);
        self.execute_queued_request();
    }

    fn execute_queued_request(self: &Arc<Self>) {
        let _guard = self.lock.lock();
        let decision = {
            let mut decider = self
                .request_decider
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            decider.decide_queued_request_to_execute(
                self.is_triggering.load(Ordering::SeqCst),
                self.last_checkpoint_completion_relative_time
                    .load(Ordering::SeqCst),
            )
        };
        if let Some(chosen) = decision.finish() {
            self.start_triggering_checkpoint(chosen);
        }
    }

    /// Flink `completePendingCheckpoint`, called with the operation lock held.
    ///
    /// A completion failure fails the request future first, then the removal and
    /// queued-request pump (Flink's `finally`) run. Success removes and pumps
    /// before the completion cleanup, as in Flink's code after the try/finally
    /// block.
    fn complete_pending_checkpoint(
        self: &Arc<Self>,
        pending: &Arc<PendingCheckpoint>,
    ) -> Result<(), CheckpointException> {
        let checkpoint_id = pending.checkpoint_id();
        let properties = pending.properties();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.try_complete_pending_checkpoint(pending, properties)
        }));
        let (completed, last_subsumed) = match outcome {
            Ok(Ok(values)) => {
                self.lock_pending().remove(&checkpoint_id);
                self.schedule_trigger_request();
                values
            }
            Ok(Err(exception)) => {
                self.lock_pending().remove(&checkpoint_id);
                self.schedule_trigger_request();
                return Err(exception);
            }
            Err(payload) => {
                // Flink completes the promise exceptionally before its finally
                // rethrows. A panic is not a Java `Exception`, but the future
                // must not stay incomplete.
                let message = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| {
                        payload
                            .downcast_ref::<&str>()
                            .map(|text| (*text).to_owned())
                    })
                    .unwrap_or_else(|| "checkpoint completion panicked".to_owned());
                pending.completion_future().complete_exceptionally(format!(
                    "Could not complete the pending checkpoint {checkpoint_id}. {message}"
                ));
                self.lock_pending().remove(&checkpoint_id);
                self.schedule_trigger_request();
                std::panic::resume_unwind(payload);
            }
        };
        self.cleanup_after_completed_checkpoint(
            pending,
            checkpoint_id,
            &completed,
            last_subsumed,
            properties,
        );
        Ok(())
    }

    fn try_complete_pending_checkpoint(
        self: &Arc<Self>,
        pending: &Arc<PendingCheckpoint>,
        properties: CheckpointProperties,
    ) -> Result<(Arc<CompletedCheckpoint>, Option<Arc<CompletedCheckpoint>>), CheckpointException>
    {
        let checkpoint_id = pending.checkpoint_id();
        let completed = match pending.finalize_checkpoint(
            &self.checkpoints_cleaner,
            self.post_cleanup(),
            Arc::clone(&self.executor),
        ) {
            Ok(completed) => completed,
            Err(error) => {
                let failure_reason = CheckpointFailureReason::FinalizeCheckpointFailure;
                let exception = CheckpointException::new_with_message(
                    format!("Could not finalize the pending checkpoint {checkpoint_id}. {error}"),
                    failure_reason,
                );
                if !pending.is_disposed() {
                    self.abort_pending_checkpoint(
                        pending,
                        &CheckpointException::new(failure_reason),
                    );
                }
                pending
                    .completion_future()
                    .complete_checkpoint_failure(exception.clone());
                return Err(exception);
            }
        };
        assert!(pending.is_disposed());

        let last_subsumed = if !properties.is_savepoint() {
            match self
                .completed_checkpoint_store
                .add_checkpoint_and_subsume_oldest_one(
                    Arc::clone(&completed),
                    &self.checkpoints_cleaner,
                    self.post_cleanup(),
                ) {
                Ok(subsumed) => subsumed,
                Err(error) => {
                    let exception = CheckpointException::new_with_message(
                        format!(
                            "Could not complete the pending checkpoint {checkpoint_id}. {error}"
                        ),
                        CheckpointFailureReason::FinalizeCheckpointFailure,
                    );
                    pending
                        .completion_future()
                        .complete_checkpoint_failure(exception.clone());
                    self.checkpoints_cleaner
                        .clean_checkpoint_on_failed_storing(&completed, Arc::clone(&self.executor));
                    self.failure_manager.handle_job_level_checkpoint_exception(
                        properties,
                        exception.clone(),
                        checkpoint_id,
                    );
                    return Err(exception);
                }
            }
        } else {
            None
        };

        self.failure_manager
            .handle_checkpoint_success(checkpoint_id);
        pending.completion_future().complete(Arc::clone(&completed));
        Ok((completed, last_subsumed))
    }

    fn cleanup_after_completed_checkpoint(
        self: &Arc<Self>,
        pending: &Arc<PendingCheckpoint>,
        checkpoint_id: i64,
        completed: &Arc<CompletedCheckpoint>,
        last_subsumed: Option<Arc<CompletedCheckpoint>>,
        properties: CheckpointProperties,
    ) {
        self.last_checkpoint_completion_relative_time
            .store(self.clock.relative_time_millis(), Ordering::SeqCst);

        if !properties.is_savepoint() || properties.is_synchronous() {
            let last_subsumed_checkpoint_id = match last_subsumed {
                Some(checkpoint) if checkpoint.should_be_discarded_on_subsume() => {
                    checkpoint.checkpoint_id()
                }
                _ => INVALID_CHECKPOINT_ID,
            };
            self.abort_pending_checkpoints_with(
                |checkpoint| {
                    checkpoint.checkpoint_id() < checkpoint_id && checkpoint.can_be_subsumed()
                },
                &CheckpointException::new(CheckpointFailureReason::CheckpointSubsumed),
            );
            self.send_acknowledge_messages(
                pending.checkpoint_plan().tasks_to_commit(),
                checkpoint_id,
                completed.timestamp(),
                last_subsumed_checkpoint_id,
            );
            for coordinator in &self.operator_coordinators {
                coordinator.notify_checkpoint_complete(checkpoint_id);
            }
        }
    }

    /// Flink `sendAcknowledgeMessages` for tasks; the caller then notifies the
    /// operator coordinators, in Flink's order.
    fn send_acknowledge_messages(
        &self,
        tasks_to_commit: Vec<Arc<dyn crate::checkpoint::plan::CheckpointTask>>,
        checkpoint_id: i64,
        timestamp: i64,
        last_subsumed_checkpoint_id: i64,
    ) {
        for task in tasks_to_commit {
            task.notify_checkpoint_complete(checkpoint_id, timestamp, last_subsumed_checkpoint_id);
        }
    }

    /// Flink `scheduleTriggerRequest`: pump the queued requests on the timer unless
    /// the coordinator has shut down.
    fn schedule_trigger_request(self: &Arc<Self>) {
        if self.shutdown.load(Ordering::SeqCst) {
            return;
        }
        let coordinator = Arc::downgrade(self);
        self.timer.execute(Box::new(move || {
            if let Some(coordinator) = coordinator.upgrade() {
                coordinator.execute_queued_request();
            }
        }));
    }

    fn post_cleanup(self: &Arc<Self>) -> Arc<dyn Fn() + Send + Sync> {
        let coordinator = Arc::downgrade(self);
        Arc::new(move || {
            if let Some(coordinator) = coordinator.upgrade() {
                coordinator.schedule_trigger_request();
            }
        })
    }

    fn on_trigger_failure(
        self: &Arc<Self>,
        request: Arc<CheckpointTriggerRequest>,
        exception: CheckpointException,
    ) {
        self.on_trigger_failure_with_report(request, exception, true);
    }

    fn on_trigger_failure_with_report(
        self: &Arc<Self>,
        request: Arc<CheckpointTriggerRequest>,
        exception: CheckpointException,
        report_to_failure_manager: bool,
    ) {
        self.abort_current_coordinator_triggering();
        self.finish_trigger_failure(request, exception, report_to_failure_manager);
    }

    /// The part of Flink's `onTriggerFailure` after the coordinators' current
    /// triggering was aborted and any registered pending checkpoint was handled.
    fn finish_trigger_failure(
        self: &Arc<Self>,
        request: Arc<CheckpointTriggerRequest>,
        exception: CheckpointException,
        report_to_failure_manager: bool,
    ) {
        request.complete_exceptionally(exception.clone());
        let reported = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if report_to_failure_manager {
                self.failure_manager.handle_job_level_checkpoint_exception(
                    request.properties(),
                    exception,
                    -1,
                );
            }
        }));
        self.is_triggering.store(false, Ordering::SeqCst);
        self.execute_queued_request();
        if let Err(payload) = reported {
            std::panic::resume_unwind(payload);
        }
    }

    fn abort_one(
        self: &Arc<Self>,
        pending: &Arc<PendingCheckpoint>,
        exception: &CheckpointException,
    ) {
        let _guard = self.lock.lock();
        self.abort_pending_checkpoint(pending, exception);
    }

    fn abort_pending_checkpoints_with<F>(
        self: &Arc<Self>,
        predicate: F,
        exception: &CheckpointException,
    ) where
        F: Fn(&Arc<PendingCheckpoint>) -> bool,
    {
        let to_abort: Vec<_> = self
            .lock_pending()
            .values()
            .filter(|checkpoint| predicate(checkpoint))
            .cloned()
            .collect();
        for checkpoint in to_abort {
            self.abort_pending_checkpoint(&checkpoint, exception);
        }
    }

    fn abort_pending_checkpoint(
        self: &Arc<Self>,
        checkpoint: &Arc<PendingCheckpoint>,
        exception: &CheckpointException,
    ) {
        if checkpoint.is_disposed() {
            return;
        }
        let properties = checkpoint.properties();
        let post_cleanup = self.post_cleanup();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            checkpoint.abort_with_exception(
                exception,
                &self.checkpoints_cleaner,
                post_cleanup,
                Arc::clone(&self.executor),
            );
            self.failure_manager.handle_job_level_checkpoint_exception(
                properties,
                exception.clone(),
                checkpoint.checkpoint_id(),
            );
        }));
        // Flink's finally sends the abort notification even when the abort or
        // failure manager throws; keep it outside the guarded region.
        for coordinator in &self.operator_coordinators {
            coordinator.notify_checkpoint_aborted(checkpoint.checkpoint_id());
        }
        self.lock_pending().remove(&checkpoint.checkpoint_id());
        if exception.checkpoint_failure_reason() == CheckpointFailureReason::CheckpointExpired {
            let mut recent = self
                .recent_expired_checkpoints
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if recent.len() >= NUM_GHOST_CHECKPOINT_IDS {
                recent.pop_front();
            }
            recent.push_back(checkpoint.checkpoint_id());
        }
        if let Err(payload) = outcome {
            std::panic::resume_unwind(payload);
        }
    }
}
