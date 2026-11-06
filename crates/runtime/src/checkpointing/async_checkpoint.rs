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
// Modified for Koral from flink-runtime
// streaming/runtime/tasks/AsyncCheckpointRunnable.java and the task-side
// OperatorSnapshotFutures usage at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `AsyncCheckpointRunnable`, reduced to operator list state.
//!
//! The port has no keyed, channel or local recovery state and no metrics or
//! statistics. One versioned future per operator carries that operator's
//! serialized list state. Report failures decline without discarding the
//! uploaded state, as upstream; materialization failures discard the snapshots
//! and decline with the checkpoint-async reason.
//!
//! `is_task_deployed_as_finished` and `is_task_finished` are FLIP-147's
//! task-side flags: the former reports `TaskStateSnapshot::finished_on_restore`
//! directly, skipping the operator-state loop entirely; the latter is
//! threaded into the snapshot's own `is_task_finished` flag. Deciding either
//! value is `StreamTask`'s job and is deferred with the rest of the task
//! side; this port only carries the flags through to the reported snapshot.

use crate::checkpoint::operator_state::{OperatorSubtaskState, TaskStateSnapshot};
use crate::checkpoint::value::{CheckpointException, CheckpointFailureReason, CheckpointMetaData};
use crate::concurrent::{CompletableFuture, FutureError};
use crate::jobgraph::OperatorId;
use crate::state::TaskStateManager;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use super::subtask::TaskRunning;

const RUNNING: u8 = 0;
const DISCARDED: u8 = 1;
const COMPLETED: u8 = 2;

/// Flink `AsyncCheckpointRunnable.AsyncCheckpointState`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AsyncCheckpointState {
    Running,
    Discarded,
    Completed,
}

/// One operator's asynchronous snapshot future.
#[derive(Clone)]
pub struct OperatorSnapshotFutures {
    state: CompletableFuture<OperatorSubtaskState>,
    cancelled: Arc<AtomicBool>,
}

impl OperatorSnapshotFutures {
    /// A snapshot that is already materialized.
    pub fn completed(state: OperatorSubtaskState) -> Self {
        Self::from_future(CompletableFuture::completed(state))
    }

    /// A snapshot whose future the caller completes.
    pub fn from_future(state: CompletableFuture<OperatorSubtaskState>) -> Self {
        Self {
            state,
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    /// The future finalized by [`AsyncCheckpointRunnable`].
    pub fn state_future(&self) -> &CompletableFuture<OperatorSubtaskState> {
        &self.state
    }

    /// Flink `OperatorSnapshotFutures.cancel`: fails an in-flight snapshot.
    pub fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::SeqCst) {
            self.state
                .complete_checkpoint_failure(CheckpointException::new_with_message(
                    "the operator snapshot was discarded",
                    CheckpointFailureReason::CheckpointAsyncException,
                ));
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

/// Flink `AsyncCheckpointRunnable`: finalizes and reports one snapshot.
pub struct AsyncCheckpointRunnable {
    task_name: String,
    operator_snapshots: BTreeMap<OperatorId, OperatorSnapshotFutures>,
    metadata: CheckpointMetaData,
    task_state_manager: Arc<dyn TaskStateManager>,
    unregister: Arc<dyn Fn(i64) + Send + Sync>,
    is_task_running: Arc<TaskRunning>,
    is_task_deployed_as_finished: bool,
    is_task_finished: bool,
    state: AtomicU8,
    finished: CompletableFuture<()>,
}

impl AsyncCheckpointRunnable {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        task_name: impl Into<String>,
        operator_snapshots: BTreeMap<OperatorId, OperatorSnapshotFutures>,
        metadata: CheckpointMetaData,
        task_state_manager: Arc<dyn TaskStateManager>,
        unregister: Arc<dyn Fn(i64) + Send + Sync>,
        is_task_running: Arc<TaskRunning>,
        is_task_deployed_as_finished: bool,
        is_task_finished: bool,
    ) -> Self {
        Self {
            task_name: task_name.into(),
            operator_snapshots,
            metadata,
            task_state_manager,
            unregister,
            is_task_running,
            is_task_deployed_as_finished,
            is_task_finished,
            state: AtomicU8::new(RUNNING),
            finished: CompletableFuture::new(),
        }
    }

    pub fn checkpoint_id(&self) -> i64 {
        self.metadata.checkpoint_id()
    }

    pub fn finished_future(&self) -> &CompletableFuture<()> {
        &self.finished
    }

    /// Flink `isRunning`: the runnable has not been discarded or completed.
    pub fn is_running(&self) -> bool {
        self.state() == AsyncCheckpointState::Running
    }

    pub fn state(&self) -> AsyncCheckpointState {
        match self.state.load(Ordering::SeqCst) {
            DISCARDED => AsyncCheckpointState::Discarded,
            COMPLETED => AsyncCheckpointState::Completed,
            _ => AsyncCheckpointState::Running,
        }
    }

    /// Flink `run`: finalize, report and unregister exactly once.
    ///
    /// The unregister and finished-future completion run on a panic too, matching
    /// Flink's `finally`; the panic is then resumed.
    pub fn run(&self) {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.execute()));
        if result.is_err() {
            self.finished
                .complete_exceptionally("the async checkpoint runnable panicked");
        }
        (self.unregister)(self.checkpoint_id());
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    }

    fn execute(&self) {
        match self.collect_snapshot() {
            Ok(snapshot) => {
                if self
                    .state
                    .compare_exchange(RUNNING, COMPLETED, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    let snapshot = snapshot.has_state().then_some(snapshot);
                    if let Err(report_failure) = self
                        .task_state_manager
                        .report_task_state_snapshots(self.metadata, snapshot)
                    {
                        // Upload already succeeded; decline without discarding, as
                        // upstream does when the report RPC fails.
                        if (self.is_task_running)() {
                            self.task_state_manager.decline_checkpoint(
                                self.checkpoint_id(),
                                CheckpointException::new_with_message(
                                    format!(
                                        "Could not report checkpoint {} for operator {}. {report_failure}",
                                        self.checkpoint_id(),
                                        self.task_name
                                    ),
                                    CheckpointFailureReason::CheckpointAsyncException,
                                ),
                            );
                        }
                    }
                }
                self.finished.complete(());
            }
            Err(error) => {
                if self
                    .state
                    .compare_exchange(RUNNING, DISCARDED, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    self.cleanup();
                    if (self.is_task_running)() {
                        self.task_state_manager
                            .decline_checkpoint(self.checkpoint_id(), error.clone());
                    }
                }
                self.finished.complete_checkpoint_failure(error);
            }
        }
    }

    /// Flink `close`: discard a runnable that has not finished.
    pub fn close(&self) {
        if self
            .state
            .compare_exchange(RUNNING, DISCARDED, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.cleanup();
        }
    }

    /// Flink's `isTaskDeployedAsFinished ? finalizedFinishedSnapshots() :
    /// finalizeNonFinishedSnapshots()`. A deployed-as-finished task skips
    /// collecting per-operator state entirely and reports the
    /// `FINISHED_ON_RESTORE` sentinel (Flink also waits for channel-state
    /// futures there; channel state is deferred, so there is nothing to
    /// wait for).
    fn collect_snapshot(&self) -> Result<TaskStateSnapshot, CheckpointException> {
        if self.is_task_deployed_as_finished {
            return Ok(TaskStateSnapshot::finished_on_restore());
        }
        let mut snapshot = TaskStateSnapshot::new_with_task_finished(self.is_task_finished);
        for (operator_id, futures) in &self.operator_snapshots {
            let state = futures
                .state_future()
                .get()
                .map_err(|error| self.materialize_error(error))?;
            snapshot = snapshot.with_state(*operator_id, state);
        }
        Ok(snapshot)
    }

    fn materialize_error(&self, error: FutureError) -> CheckpointException {
        let (reason, detail) = match error {
            FutureError::CheckpointFailure(exception) => {
                (exception.checkpoint_failure_reason(), exception.to_string())
            }
            other => (
                CheckpointFailureReason::CheckpointAsyncException,
                other.to_string(),
            ),
        };
        CheckpointException::new_with_message(
            format!(
                "Could not materialize checkpoint {} for operator {}. {detail}",
                self.metadata.checkpoint_id(),
                self.task_name
            ),
            reason,
        )
    }

    fn cleanup(&self) {
        for futures in self.operator_snapshots.values() {
            futures.cancel();
        }
    }
}
