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
// Modified for Koral from flink-runtime checkpoint/PendingCheckpoint.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's pending checkpoint: started, not yet acknowledged by every task.
//!
//! The single Java monitor becomes one `Mutex<PendingCheckpointState>`; the
//! cleaner is called after the lock is released so an inline executor may
//! re-enter the checkpoint without deadlocking. `finalize_checkpoint` does hold
//! the lock across the metadata-stream call, so a storage callback must not
//! re-enter the same pending checkpoint. Master-hook state, statistics,
//! savepoint checks and after-tasks-finish reporting are deferred with those
//! features. Finalize clones the pending operator states into the completed
//! checkpoint; the pending copy stays until the object is dropped, which is
//! equivalent to Flink's shared map because both are immutable after finalize.

use crate::checkpoint::cleaner::CheckpointsCleaner;
use crate::checkpoint::completed::{Checkpoint, CompletedCheckpoint, DiscardObject};
use crate::checkpoint::metadata::{CheckpointMetadata, store_checkpoint_metadata};
use crate::checkpoint::operator_state::{OperatorState, TaskStateSnapshot};
use crate::checkpoint::plan::{CheckpointPlan, CheckpointTask};
use crate::checkpoint::value::{
    CheckpointException, CheckpointFailureReason, CheckpointProperties,
};
use crate::concurrent::CompletableFuture;
use crate::coordination::{ExecutionAttemptId, JobId};
use crate::executor_notifier::Executor;
use crate::jobgraph::OperatorId;
use crate::state::{
    ByteStreamStateHandle, CheckpointMetadataOutputStream, CheckpointStorageLocation,
};
use koral_connector_api::SourceError;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

/// Flink `PendingCheckpoint.TaskAcknowledgeResult`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskAcknowledgeResult {
    Success,
    Duplicate,
    Unknown,
    Discarded,
}

struct PendingCheckpointState {
    operator_states: HashMap<OperatorId, OperatorState>,
    not_yet_acknowledged_tasks: HashMap<ExecutionAttemptId, Arc<dyn CheckpointTask>>,
    not_yet_acknowledged_operator_coordinators: HashSet<OperatorId>,
    acknowledged_tasks: HashSet<ExecutionAttemptId>,
    target_location: Option<Arc<dyn CheckpointStorageLocation>>,
    num_acknowledged_tasks: i32,
    disposed: bool,
    discarded: bool,
    canceller_handle: Option<Arc<dyn Fn() + Send + Sync>>,
    failure_cause: Option<CheckpointException>,
}

/// Flink `PendingCheckpoint`.
pub struct PendingCheckpoint {
    job_id: JobId,
    checkpoint_id: i64,
    checkpoint_timestamp: i64,
    checkpoint_plan: Arc<dyn CheckpointPlan>,
    props: CheckpointProperties,
    on_completion_promise: CompletableFuture<Arc<CompletedCheckpoint>>,
    state: Mutex<PendingCheckpointState>,
}

/// `std::io::Write` over a metadata output stream: each `write_all` is one stream
/// `write`.
struct MetadataStreamWriter<'a>(&'a mut dyn CheckpointMetadataOutputStream);

impl std::io::Write for MetadataStreamWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.write(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl PendingCheckpoint {
    pub fn new(
        job_id: JobId,
        checkpoint_id: i64,
        checkpoint_timestamp: i64,
        checkpoint_plan: Arc<dyn CheckpointPlan>,
        operator_coordinators_to_confirm: Vec<OperatorId>,
        props: CheckpointProperties,
        on_completion_promise: CompletableFuture<Arc<CompletedCheckpoint>>,
    ) -> Self {
        let tasks_to_wait_for = checkpoint_plan.tasks_to_wait_for();
        assert!(
            !tasks_to_wait_for.is_empty(),
            "Checkpoint needs at least one vertex that commits the checkpoint"
        );
        let mut not_yet_acknowledged_tasks = HashMap::with_capacity(tasks_to_wait_for.len());
        for task in tasks_to_wait_for {
            not_yet_acknowledged_tasks.insert(task.attempt_id(), task);
        }
        Self {
            job_id,
            checkpoint_id,
            checkpoint_timestamp,
            checkpoint_plan,
            props,
            on_completion_promise,
            state: Mutex::new(PendingCheckpointState {
                operator_states: HashMap::new(),
                not_yet_acknowledged_tasks,
                not_yet_acknowledged_operator_coordinators: operator_coordinators_to_confirm
                    .into_iter()
                    .collect(),
                acknowledged_tasks: HashSet::new(),
                target_location: None,
                num_acknowledged_tasks: 0,
                disposed: false,
                discarded: false,
                canceller_handle: None,
                failure_cause: None,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, PendingCheckpointState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub const fn job_id(&self) -> JobId {
        self.job_id
    }

    pub const fn checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    pub const fn checkpoint_timestamp(&self) -> i64 {
        self.checkpoint_timestamp
    }

    pub fn checkpoint_plan(&self) -> Arc<dyn CheckpointPlan> {
        Arc::clone(&self.checkpoint_plan)
    }

    pub fn set_checkpoint_target_location(
        &self,
        target_location: Arc<dyn CheckpointStorageLocation>,
    ) {
        self.lock().target_location = Some(target_location);
    }

    pub fn checkpoint_storage_location(&self) -> Option<Arc<dyn CheckpointStorageLocation>> {
        self.lock().target_location.clone()
    }

    pub fn number_of_non_acknowledged_tasks(&self) -> usize {
        self.lock().not_yet_acknowledged_tasks.len()
    }

    pub fn number_of_non_acknowledged_operator_coordinators(&self) -> usize {
        self.lock().not_yet_acknowledged_operator_coordinators.len()
    }

    pub fn number_of_acknowledged_tasks(&self) -> i32 {
        self.lock().num_acknowledged_tasks
    }

    pub fn operator_states(&self) -> HashMap<OperatorId, OperatorState> {
        self.lock().operator_states.clone()
    }

    pub fn is_fully_acknowledged(&self) -> bool {
        self.are_tasks_fully_acknowledged() && self.are_coordinators_fully_acknowledged()
    }

    pub fn are_tasks_fully_acknowledged(&self) -> bool {
        let state = self.lock();
        state.not_yet_acknowledged_tasks.is_empty() && !state.disposed
    }

    pub fn are_coordinators_fully_acknowledged(&self) -> bool {
        let state = self.lock();
        state.not_yet_acknowledged_operator_coordinators.is_empty() && !state.disposed
    }

    pub fn is_acknowledged_by(&self, attempt_id: ExecutionAttemptId) -> bool {
        !self
            .lock()
            .not_yet_acknowledged_tasks
            .contains_key(&attempt_id)
    }

    pub fn is_disposed(&self) -> bool {
        self.lock().disposed
    }

    /// Flink's `canBeSubsumed`: savepoints (including forced ones) never can.
    pub fn can_be_subsumed(&self) -> bool {
        !self.props.is_savepoint()
    }

    /// Flink's package-private `getProps`.
    pub const fn properties(&self) -> CheckpointProperties {
        self.props
    }

    /// Sets the canceller to invoke when the checkpoint is disposed. Returns
    /// `false` when the checkpoint is already disposed.
    pub fn set_canceller_handle(&self, canceller: Arc<dyn Fn() + Send + Sync>) -> bool {
        let mut state = self.lock();
        if state.canceller_handle.is_none() {
            if state.disposed || state.num_acknowledged_tasks < 0 {
                return false;
            }
            state.canceller_handle = Some(canceller);
            true
        } else {
            panic!("A canceller handle was already set");
        }
    }

    pub fn failure_cause(&self) -> Option<CheckpointException> {
        self.lock().failure_cause.clone()
    }

    pub fn completion_future(&self) -> CompletableFuture<Arc<CompletedCheckpoint>> {
        self.on_completion_promise.clone()
    }

    /// Flink `finalizeCheckpoint`.
    ///
    /// The `_metadata` bytes are always written, whichever storage the
    /// target location belongs to (Flink's own `Checkpoints.storeCheckpointMetadata`
    /// has no storage-specific branch either): the serializer asks the
    /// stream itself for its exclusive checkpoint directory
    /// (`CheckpointMetadataOutputStream::exclusive_checkpoint_dir`,
    /// Flink's `getExclusiveCheckpointDir`) to decide whether a
    /// `RelativeFileStateHandle` stays relative, so storage without an
    /// exclusive directory (the in-memory backend) gets `None` and every
    /// relative handle there is written relative unconditionally, which
    /// is correct since such storage never produces relative handles
    /// pointing outside of it in the first place. The operator states
    /// also travel with the completed checkpoint for in-process restore,
    /// independent of what the serialized bytes say.
    pub fn finalize_checkpoint(
        self: &Arc<Self>,
        checkpoints_cleaner: &CheckpointsCleaner,
        post_cleanup: Arc<dyn Fn() + Send + Sync>,
        executor: Arc<dyn Executor>,
    ) -> Result<Arc<CompletedCheckpoint>, SourceError> {
        // Flink holds the checkpoint monitor across the checks and the metadata
        // write. Holding it here closes the window where a concurrent abort
        // could dispose and release the state between the checks and the
        // completed checkpoint. The cleaner and canceller still run unlocked.
        let mut state = self.lock();
        assert!(
            !state.disposed && state.num_acknowledged_tasks >= 0,
            "checkpoint is discarded"
        );
        assert!(
            state.not_yet_acknowledged_tasks.is_empty()
                && state.not_yet_acknowledged_operator_coordinators.is_empty(),
            "Pending checkpoint has not been fully acknowledged yet"
        );
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || -> Result<Arc<CompletedCheckpoint>, SourceError> {
                // Flink's `checkpointPlan.fulfillFinishedTaskStatus(operatorStates)`,
                // inside the same `try` that writes the metadata; a failure
                // here is caught below exactly like a storage failure. This
                // also runs under the checkpoint lock (see the module doc);
                // that is safe for the same reason as in `acknowledge_task`:
                // the plan locks only its own mutex and never calls back
                // into this pending checkpoint.
                self.checkpoint_plan
                    .fulfill_finished_task_status(&mut state.operator_states)
                    .map_err(|error| Box::new(error) as SourceError)?;
                let target_location = state.target_location.as_ref().ok_or_else(|| {
                    Box::new(std::io::Error::other(
                        "checkpoint target location has not been set",
                    )) as SourceError
                })?;
                let mut output = target_location.create_metadata_output_stream()?;
                // Flink's `operatorStates.values()` iterates a plain `HashMap`,
                // whose order is unspecified; sorting by `OperatorId` gives
                // this port a deterministic `_metadata` byte sequence for the
                // same checkpoint instead of one that varies run to run (see
                // docs/flink-port.md), which is one valid deterministic order
                // among the many Flink itself does not guarantee.
                let mut operator_states: Vec<OperatorState> =
                    state.operator_states.values().cloned().collect();
                operator_states.sort_by_key(OperatorState::operator_id);
                let metadata = CheckpointMetadata::new(self.checkpoint_id, operator_states)
                    .with_properties(self.props);
                // Flink wraps the metadata output stream in a `DataOutputStream` and
                // writes through it, so the metadata is streamed, not buffered.
                let exclusive_dir = output.exclusive_checkpoint_dir().map(Path::to_path_buf);
                store_checkpoint_metadata(
                    &metadata,
                    &mut MetadataStreamWriter(&mut *output),
                    exclusive_dir.as_deref(),
                )
                .map_err(|error| Box::new(error) as SourceError)?;
                let completed_location = output.close_and_get_location()?;
                Ok(Arc::new(CompletedCheckpoint::new_with_operator_states(
                    self.job_id,
                    self.checkpoint_id,
                    self.checkpoint_timestamp,
                    now_millis(),
                    self.props,
                    None,
                    completed_location.into(),
                    Vec::new(),
                    state.operator_states.clone(),
                )))
            },
        ));
        match outcome {
            Ok(Ok(completed)) => {
                let canceller = Self::mark_disposed(&mut state);
                drop(state);
                let cleaned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    checkpoints_cleaner.clean_checkpoint(
                        self,
                        false,
                        post_cleanup,
                        Arc::clone(&executor),
                    );
                }));
                Self::invoke_canceller(canceller);
                if let Err(payload) = cleaned {
                    std::panic::resume_unwind(payload);
                }
                Ok(completed)
            }
            Ok(Err(error)) => {
                drop(state);
                self.on_completion_promise
                    .complete_exceptionally(error.to_string());
                Err(error)
            }
            Err(payload) => {
                drop(state);
                let message = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| {
                        payload
                            .downcast_ref::<&str>()
                            .map(|text| (*text).to_owned())
                    })
                    .unwrap_or_else(|| "checkpoint metadata write panicked".to_owned());
                self.on_completion_promise.complete_exceptionally(message);
                std::panic::resume_unwind(payload)
            }
        }
    }

    /// Flink `acknowledgeTask`; metrics and statistics are deferred.
    ///
    /// A deployed-as-finished snapshot reports `reportTaskFinishedOnRestore`
    /// and skips the operator-state loop entirely, since a task deployed as
    /// finished carries no state of its own. Otherwise the operator-state
    /// loop runs as before, and a snapshot whose operators called their
    /// finish method also reports `reportTaskHasFinishedOperators`.
    ///
    /// Both `report_*` calls run while `state` is still locked, matching
    /// Flink's `synchronized(lock)`. Reporting after releasing the lock
    /// would let a concurrent `finalize_checkpoint` run `fulfill_finished_task_status`
    /// before this report lands, losing it. This is safe because the calls
    /// lock only the plan's own, independent mutex and the plan never calls
    /// back into this pending checkpoint, so there is no re-entrancy cycle.
    pub fn acknowledge_task(
        &self,
        attempt_id: ExecutionAttemptId,
        operator_subtask_states: Option<&TaskStateSnapshot>,
    ) -> TaskAcknowledgeResult {
        let mut state = self.lock();
        if state.disposed || state.num_acknowledged_tasks < 0 {
            return TaskAcknowledgeResult::Discarded;
        }
        let Some(task) = state.not_yet_acknowledged_tasks.remove(&attempt_id) else {
            return if state.acknowledged_tasks.contains(&attempt_id) {
                TaskAcknowledgeResult::Duplicate
            } else {
                TaskAcknowledgeResult::Unknown
            };
        };
        state.acknowledged_tasks.insert(attempt_id);
        if operator_subtask_states.is_some_and(TaskStateSnapshot::is_task_deployed_as_finished) {
            self.checkpoint_plan
                .report_task_finished_on_restore(Arc::clone(&task));
        } else {
            let job_vertex = task.job_vertex();
            for operator_id_pair in job_vertex.operator_ids() {
                let operator_id = operator_id_pair.generated_operator_id();
                let operator_state =
                    state.operator_states.entry(operator_id).or_insert_with(|| {
                        OperatorState::new(
                            operator_id,
                            task.total_number_of_parallel_subtasks(),
                            task.max_parallelism(),
                        )
                    });
                if let Some(subtask_state) = operator_subtask_states
                    .and_then(|snapshot| snapshot.subtask_state_by_operator_id(operator_id))
                {
                    operator_state
                        .put_state(task.parallel_subtask_index(), subtask_state.clone())
                        .expect("an operator state just inserted for this checkpoint is never fully finished");
                }
            }
            if operator_subtask_states.is_some_and(TaskStateSnapshot::is_task_finished) {
                self.checkpoint_plan
                    .report_task_has_finished_operators(Arc::clone(&task));
            }
        }
        state.num_acknowledged_tasks += 1;
        TaskAcknowledgeResult::Success
    }

    /// Flink `acknowledgeCoordinatorState`.
    pub fn acknowledge_coordinator_state(
        &self,
        operator_id: OperatorId,
        current_parallelism: usize,
        max_parallelism: i32,
        state_handle: Option<Arc<ByteStreamStateHandle>>,
    ) -> TaskAcknowledgeResult {
        let mut state = self.lock();
        if state.disposed || state.num_acknowledged_tasks < 0 {
            return TaskAcknowledgeResult::Discarded;
        }
        if !state
            .not_yet_acknowledged_operator_coordinators
            .remove(&operator_id)
        {
            return match state.operator_states.get(&operator_id) {
                Some(operator_state) if operator_state.coordinator_state().is_some() => {
                    TaskAcknowledgeResult::Duplicate
                }
                _ => TaskAcknowledgeResult::Unknown,
            };
        }
        let operator_state = state.operator_states.entry(operator_id).or_insert_with(|| {
            OperatorState::new(operator_id, current_parallelism, max_parallelism)
        });
        if state_handle.is_some() {
            operator_state.set_coordinator_state(state_handle).expect(
                "an operator state just inserted for this checkpoint is never fully finished",
            );
        }
        TaskAcknowledgeResult::Success
    }

    /// Flink `abort`. The checkpoint is always disposed, even when the savepoint
    /// subsumption assertion fires, as upstream's `finally` does.
    pub fn abort(
        self: &Arc<Self>,
        reason: CheckpointFailureReason,
        checkpoints_cleaner: &CheckpointsCleaner,
        post_cleanup: Arc<dyn Fn() + Send + Sync>,
        executor: Arc<dyn Executor>,
    ) {
        self.abort_with_exception(
            &CheckpointException::new(reason),
            checkpoints_cleaner,
            post_cleanup,
            executor,
        );
    }

    /// Flink's `abort(reason, cause, ...)`; the port carries the whole
    /// `CheckpointException` (reason and message) instead of a throwable cause.
    pub fn abort_with_exception(
        self: &Arc<Self>,
        exception: &CheckpointException,
        checkpoints_cleaner: &CheckpointsCleaner,
        post_cleanup: Arc<dyn Fn() + Send + Sync>,
        executor: Arc<dyn Executor>,
    ) {
        let reason = exception.checkpoint_failure_reason();
        let failure = exception.clone();
        self.lock().failure_cause = Some(failure.clone());
        self.on_completion_promise
            .complete_checkpoint_failure(failure);
        let assertion = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert!(
                !(self.props.is_savepoint()
                    && reason == CheckpointFailureReason::CheckpointSubsumed),
                "Bug: savepoints must never be subsumed, the abort reason is : {}",
                reason.message()
            );
        }));
        self.dispose(true, checkpoints_cleaner, post_cleanup, executor);
        if let Err(payload) = assertion {
            std::panic::resume_unwind(payload);
        }
    }

    fn dispose(
        self: &Arc<Self>,
        release_state: bool,
        checkpoints_cleaner: &CheckpointsCleaner,
        post_cleanup: Arc<dyn Fn() + Send + Sync>,
        executor: Arc<dyn Executor>,
    ) {
        let (canceller, first_dispose) = {
            let mut state = self.lock();
            // The counter is the dispose fence: finalize marks it negative
            // before its own cleaner call, and a second dispose must not clean
            // the same state twice.
            let first_dispose = state.num_acknowledged_tasks >= 0;
            state.num_acknowledged_tasks = -1;
            (state.canceller_handle.take(), first_dispose)
        };
        // Flink calls cleanCheckpoint first and marks the checkpoint disposed,
        // clears the acknowledgement sets and cancels in a `finally`.
        let cleaned = if first_dispose {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                checkpoints_cleaner.clean_checkpoint(self, release_state, post_cleanup, executor);
            }))
        } else {
            Ok(())
        };
        {
            let mut state = self.lock();
            let _ = Self::mark_disposed(&mut state);
        }
        Self::invoke_canceller(canceller);
        if let Err(payload) = cleaned {
            std::panic::resume_unwind(payload);
        }
    }

    fn mark_disposed(state: &mut PendingCheckpointState) -> Option<Arc<dyn Fn() + Send + Sync>> {
        state.num_acknowledged_tasks = -1;
        state.disposed = true;
        state.not_yet_acknowledged_tasks.clear();
        state.acknowledged_tasks.clear();
        state.canceller_handle.take()
    }

    /// Flink's `cancelCanceller` swallows a canceller failure and logs it.
    fn invoke_canceller(canceller: Option<Arc<dyn Fn() + Send + Sync>>) {
        if let Some(canceller) = canceller {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| canceller()));
        }
    }
}

impl Checkpoint for PendingCheckpoint {
    fn checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    fn mark_as_discarded(self: Arc<Self>) -> Arc<dyn DiscardObject> {
        Arc::new(PendingCheckpointDiscardObject { checkpoint: self })
    }
}

struct PendingCheckpointDiscardObject {
    checkpoint: Arc<PendingCheckpoint>,
}

impl PendingCheckpointDiscardObject {
    /// Returns `true` when this call owns the discard, `false` on a repeat call.
    fn mark_discarded(&self) -> bool {
        let mut state = self.checkpoint.lock();
        if state.discarded {
            assert!(
                state.disposed,
                "Checkpoint should be disposed before being discarded"
            );
            return false;
        }
        state.discarded = true;
        true
    }

    /// Flink's `PendingCheckpointDiscardObject.discard`: `StateUtil.bestEffortDiscardAllStateObjects(operatorStates.values())`,
    /// then `targetLocation.disposeOnFailure()`, both inside one
    /// `try`/`catch` that only logs a warning on any failure from either
    /// step (so a failure in the first skips the second entirely, the
    /// same as Flink's structure), with `operatorStates.clear()` in a
    /// `finally` that always runs. This port has no logging boundary
    /// (see `docs/flink-port.md`), so "log a warning" is simply
    /// swallowing the error, the same choice already made for
    /// `dispose_on_failure`'s own failure below.
    fn clear_states(&self) {
        let (operator_states, target_location) = {
            let mut state = self.checkpoint.lock();
            (
                std::mem::take(&mut state.operator_states),
                state.target_location.clone(),
            )
        };
        let mut operator_discard_failed = false;
        for operator_state in operator_states.values() {
            if operator_state.discard_state().is_err() {
                operator_discard_failed = true;
            }
        }
        if operator_discard_failed {
            return;
        }
        if let Some(location) = target_location {
            // Flink logs and swallows a failure disposing the location here.
            let _ = location.dispose_on_failure();
        }
    }
}

impl DiscardObject for PendingCheckpointDiscardObject {
    fn discard(&self) -> Result<(), SourceError> {
        if self.mark_discarded() {
            self.clear_states();
        }
        Ok(())
    }

    /// Flink marks the checkpoint discarded under the lock before scheduling
    /// the work. A repeat call is a no-op here; Flink falls through and disposes
    /// the (already empty) state again.
    fn discard_async(&self, executor: Arc<dyn Executor>) -> CompletableFuture<()> {
        if !self.mark_discarded() {
            return CompletableFuture::completed(());
        }
        let result = CompletableFuture::new();
        let completion = result.clone();
        let checkpoint = Arc::clone(&self.checkpoint);
        executor.execute(Box::new(move || {
            let discarded = PendingCheckpointDiscardObject { checkpoint };
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| discarded.clear_states()));
            match outcome {
                Ok(()) => completion.complete(()),
                Err(payload) => {
                    completion.complete_exceptionally(crate::coordination::panic_message(payload))
                }
            }
        }));
        result
    }
}

/// The current wall-clock time in milliseconds, as Flink's
/// `System.currentTimeMillis`.
fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as i64)
}
