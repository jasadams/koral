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
// streaming/runtime/tasks/{SubtaskCheckpointCoordinator,
// SubtaskCheckpointCoordinatorImpl}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's task-side checkpoint coordinator, reduced to operator list state.
//!
//! The task asks it to snapshot its operator chain at a barrier or a trigger, and it runs
//! Flink's synchronous phase in Flink's order (the aborted-checkpoint bookkeeping, the pre-barrier
//! hook, the barrier broadcast, the operators' snapshots into the checkpoint's storage location)
//! and hands the snapshots to an [`AsyncCheckpointRunnable`] that finalizes and reports them to
//! the [`TaskStateManager`] (and so to the checkpoint responder) on the injected executor.
//!
//! Channel state, alignment timers, priority events, synchronous-phase watchdogs, file-merging
//! snapshots, local recovery and metrics are deferred.
//!
//! How the Java maps:
//!
//! - `SubtaskCheckpointCoordinator` and `SubtaskCheckpointCoordinatorImpl` are one struct: the
//!   interface has one implementation, as for the chain. Its methods take the operator chain,
//!   which Java types `OperatorChain<?, ?>`; Rust has no wildcard, so they are generic over the
//!   head operator's types, and the narrow `OperatorChain` trait that stood in for the chain
//!   before the chain was ported is gone.
//! - A method declares `throws Exception`: it returns the cause (an operator's error, an I/O
//!   error from the storage, the coordinator's own `CheckpointException`) as an
//!   [`OperatorError`], and does not wrap or tag it.
//! - `checkpointStorage.resolveCheckpointStorageLocation(checkpointId, targetLocation)` is
//!   [`CheckpointStorageAccess::initialize_location_for_checkpoint`]: the port's storage access
//!   combines the coordinator's and the task's views (see `docs/flink-port.md`).

use crate::chain::RegularOperatorChain;
use crate::checkpoint::value::{CheckpointException, CheckpointFailureReason, CheckpointMetaData};
use crate::checkpointing::async_checkpoint::{AsyncCheckpointRunnable, OperatorSnapshotFutures};
use crate::executor_notifier::Executor;
use crate::jobgraph::OperatorId;
use crate::operators::{OperatorError, StreamOperator};
use crate::state::{CheckpointStorageAccess, TaskStateManager};
use crate::stream_task::{CancelCheckpointMarker, CheckpointBarrier, InputEvent};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// A task-running predicate shared with the asynchronous runnable.
pub type TaskRunning = dyn Fn() -> bool + Send + Sync;

/// Flink `SubtaskCheckpointCoordinatorImpl`.
pub struct SubtaskCheckpointCoordinator {
    task_name: String,
    checkpoint_storage: Arc<dyn CheckpointStorageAccess>,
    task_state_manager: Arc<dyn TaskStateManager>,
    executor: Arc<dyn Executor>,
    max_record_aborted_checkpoints: usize,
    last_checkpoint_id: i64,
    max_aborted_checkpoint_id: i64,
    aborted_checkpoint_ids: Vec<i64>,
    checkpoints: Arc<Mutex<BTreeMap<i64, Arc<AsyncCheckpointRunnable>>>>,
    closed: bool,
}

impl SubtaskCheckpointCoordinator {
    /// A coordinator that snapshots into `checkpoint_storage`, reports through
    /// `task_state_manager` and runs the asynchronous phase on `executor` (Flink's async
    /// operations thread pool).
    pub fn new(
        task_name: impl Into<String>,
        checkpoint_storage: Arc<dyn CheckpointStorageAccess>,
        task_state_manager: Arc<dyn TaskStateManager>,
        executor: Arc<dyn Executor>,
        max_record_aborted_checkpoints: usize,
    ) -> Self {
        Self {
            task_name: task_name.into(),
            checkpoint_storage,
            task_state_manager,
            executor,
            max_record_aborted_checkpoints,
            last_checkpoint_id: -1,
            max_aborted_checkpoint_id: 0,
            aborted_checkpoint_ids: Vec::new(),
            checkpoints: Arc::new(Mutex::new(BTreeMap::new())),
            closed: false,
        }
    }

    /// Flink `checkpointState`: snapshot the chain and start the async report.
    /// `is_task_finished` is the task side's own finished flag (Flink's `StreamTask`-supplied
    /// `isTaskFinished`).
    pub fn checkpoint_state<OUT, OP: StreamOperator + 'static>(
        &mut self,
        metadata: CheckpointMetaData,
        operator_chain: &RegularOperatorChain<OUT, OP>,
        is_task_finished: bool,
        is_running: Arc<TaskRunning>,
    ) -> Result<(), OperatorError> {
        let checkpoint_id = metadata.checkpoint_id();
        if self.last_checkpoint_id >= checkpoint_id {
            let _ = self.check_and_clear_aborted_status(checkpoint_id);
            return Ok(());
        }
        self.last_checkpoint_id = checkpoint_id;

        if self.check_and_clear_aborted_status(checkpoint_id) {
            operator_chain.broadcast_event(InputEvent::Cancellation(
                CancelCheckpointMarker::new(checkpoint_id),
            ))?;
            return Ok(());
        }

        operator_chain.prepare_snapshot_pre_barrier(checkpoint_id)?;
        operator_chain.broadcast_event(InputEvent::Barrier(CheckpointBarrier::new(
            checkpoint_id,
            metadata.timestamp(),
        )))?;

        let mut snapshots = BTreeMap::new();
        match self.take_snapshot_sync(&mut snapshots, metadata, operator_chain) {
            Ok(()) => self.finish_and_report_async(
                snapshots,
                metadata,
                operator_chain.is_task_deployed_as_finished(),
                is_task_finished,
                is_running,
            ),
            Err(error) => {
                Self::cleanup(&snapshots);
                Err(error)
            }
        }
    }

    /// Flink `takeSnapshotSync`: every operator snapshots into the checkpoint's storage
    /// location, tail to head.
    fn take_snapshot_sync<OUT, OP: StreamOperator + 'static>(
        &self,
        snapshots: &mut BTreeMap<OperatorId, OperatorSnapshotFutures>,
        metadata: CheckpointMetaData,
        operator_chain: &RegularOperatorChain<OUT, OP>,
    ) -> Result<(), OperatorError> {
        assert!(
            !operator_chain.is_closed(),
            "OperatorChain and Task should never be closed at this point"
        );
        let storage = self
            .checkpoint_storage
            .initialize_location_for_checkpoint(metadata.checkpoint_id())?;
        operator_chain.snapshot_state(
            metadata.checkpoint_id(),
            metadata.timestamp(),
            &*storage,
            snapshots,
        )
    }

    fn finish_and_report_async(
        &mut self,
        snapshots: BTreeMap<OperatorId, OperatorSnapshotFutures>,
        metadata: CheckpointMetaData,
        is_task_deployed_as_finished: bool,
        is_task_finished: bool,
        is_running: Arc<TaskRunning>,
    ) -> Result<(), OperatorError> {
        let checkpoint_id = metadata.checkpoint_id();
        let checkpoints = Arc::clone(&self.checkpoints);
        let unregister: Arc<dyn Fn(i64) + Send + Sync> = Arc::new(move |checkpoint_id| {
            checkpoints
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&checkpoint_id);
        });
        let runnable = Arc::new(AsyncCheckpointRunnable::new(
            self.task_name.clone(),
            snapshots,
            metadata,
            Arc::clone(&self.task_state_manager),
            unregister,
            is_running,
            is_task_deployed_as_finished,
            is_task_finished,
        ));
        if let Err(error) =
            self.register_async_checkpoint_runnable(checkpoint_id, Arc::clone(&runnable))
        {
            runnable.close();
            return Err(Box::new(error));
        }
        let task = Arc::clone(&runnable);
        self.executor.execute(Box::new(move || task.run()));
        Ok(())
    }

    fn register_async_checkpoint_runnable(
        &mut self,
        checkpoint_id: i64,
        runnable: Arc<AsyncCheckpointRunnable>,
    ) -> Result<(), CheckpointException> {
        if self.closed {
            // Flink closes the runnable quietly and returns normally; the caller
            // still submits it, where the discarded state prevents a report.
            runnable.close();
            return Ok(());
        }
        let mut checkpoints = self
            .checkpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if checkpoints.contains_key(&checkpoint_id) {
            drop(checkpoints);
            runnable.close();
            return Err(CheckpointException::new_with_message(
                format!(
                    "Cannot register Closeable, async checkpoint {checkpoint_id} runnable has been register. Closing argument."
                ),
                CheckpointFailureReason::IoException,
            ));
        }
        checkpoints.insert(checkpoint_id, runnable);
        Ok(())
    }

    fn cancel_async_checkpoint_runnable(&self, checkpoint_id: i64) -> bool {
        let runnable = self
            .checkpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&checkpoint_id);
        if let Some(runnable) = runnable {
            // Flink submits the close to the async operations pool. Rust's close
            // only cancels futures, so it runs synchronously here.
            runnable.close();
            true
        } else {
            false
        }
    }

    fn record_aborted_checkpoint(&mut self, checkpoint_id: i64) {
        if !self.aborted_checkpoint_ids.contains(&checkpoint_id) {
            self.aborted_checkpoint_ids.push(checkpoint_id);
            self.max_aborted_checkpoint_id = self.max_aborted_checkpoint_id.max(checkpoint_id);
        }
        // Flink's bounded LinkedHashMap removes the eldest insertion.
        while self.aborted_checkpoint_ids.len() > self.max_record_aborted_checkpoints {
            self.aborted_checkpoint_ids.remove(0);
        }
    }

    fn check_and_clear_aborted_status(&mut self, checkpoint_id: i64) -> bool {
        let removed = self
            .aborted_checkpoint_ids
            .iter()
            .position(|candidate| *candidate == checkpoint_id)
            .map(|index| self.aborted_checkpoint_ids.remove(index))
            .is_some();
        let max_recorded = i64::try_from(self.max_record_aborted_checkpoints).unwrap_or(i64::MAX);
        removed || checkpoint_id.saturating_add(max_recorded) < self.max_aborted_checkpoint_id
    }

    fn cleanup(snapshots: &BTreeMap<OperatorId, OperatorSnapshotFutures>) {
        for futures in snapshots.values() {
            futures.cancel();
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn async_checkpoint_runnable_size(&self) -> usize {
        self.checkpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn aborted_checkpoint_size(&self) -> usize {
        self.aborted_checkpoint_ids.len()
    }

    /// Test seam for the closed/duplicate registration branches.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn register_async_checkpoint_runnable_for_test(
        &mut self,
        checkpoint_id: i64,
        runnable: Arc<AsyncCheckpointRunnable>,
    ) -> Result<(), CheckpointException> {
        self.register_async_checkpoint_runnable(checkpoint_id, runnable)
    }

    /// Flink `abortCheckpointOnBarrier`: a cancellation barrier or a cancelled task declines the
    /// checkpoint, aborts it in the chain and tells the outputs.
    pub fn abort_checkpoint_on_barrier<OUT, OP: StreamOperator + 'static>(
        &mut self,
        checkpoint_id: i64,
        cause: CheckpointException,
        operator_chain: &RegularOperatorChain<OUT, OP>,
    ) -> Result<(), OperatorError> {
        self.last_checkpoint_id = self.last_checkpoint_id.max(checkpoint_id);
        // Flink iterates in insertion order and stops at the first id that is
        // not smaller than the last checkpoint.
        while self
            .aborted_checkpoint_ids
            .first()
            .is_some_and(|candidate| *candidate < self.last_checkpoint_id)
        {
            self.aborted_checkpoint_ids.remove(0);
        }

        self.task_state_manager
            .decline_checkpoint(checkpoint_id, cause);
        operator_chain.abort_checkpoint(checkpoint_id);
        operator_chain.broadcast_event(InputEvent::Cancellation(CancelCheckpointMarker::new(
            checkpoint_id,
        )))
    }

    /// Flink `notifyCheckpointComplete`.
    pub fn notify_checkpoint_complete<OUT, OP: StreamOperator + 'static>(
        &self,
        checkpoint_id: i64,
        operator_chain: &RegularOperatorChain<OUT, OP>,
        is_running: &TaskRunning,
    ) -> Result<(), OperatorError> {
        let mut failure = None;
        if is_running()
            && let Err(error) = operator_chain.notify_checkpoint_complete(checkpoint_id)
        {
            failure = Some(error);
        }
        self.task_state_manager
            .notify_checkpoint_complete(checkpoint_id);
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Flink `notifyCheckpointAborted`.
    pub fn notify_checkpoint_aborted<OUT, OP: StreamOperator + 'static>(
        &mut self,
        checkpoint_id: i64,
        operator_chain: &RegularOperatorChain<OUT, OP>,
        is_running: &TaskRunning,
    ) -> Result<(), OperatorError> {
        let running = is_running();
        let mut failure = None;
        if running {
            let canceled = self.cancel_async_checkpoint_runnable(checkpoint_id);
            if !canceled && checkpoint_id > self.last_checkpoint_id {
                self.record_aborted_checkpoint(checkpoint_id);
            }
            if let Err(error) = operator_chain.notify_checkpoint_aborted(checkpoint_id) {
                failure = Some(error);
            }
        }
        self.task_state_manager
            .notify_checkpoint_aborted(checkpoint_id);
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Flink `waitForPendingCheckpoints`: waits until the asynchronous phase of every registered
    /// checkpoint finished (completed, discarded or failed). A failed asynchronous phase was
    /// already declined and is ignored here, as Flink ignores it. A task deployed as finished
    /// has none.
    pub fn wait_for_pending_checkpoints(&self) {
        if self.task_state_manager.is_task_deployed_as_finished() {
            return;
        }
        let runnables: Vec<Arc<AsyncCheckpointRunnable>> = self
            .checkpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for runnable in runnables {
            let _ = runnable.finished_future().get();
        }
    }

    /// Flink `cancel`: discard every registered async runnable.
    pub fn cancel(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        let runnables: Vec<_> = {
            let mut checkpoints = self
                .checkpoints
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *checkpoints).into_values().collect()
        };
        for runnable in runnables {
            runnable.close();
        }
    }

    /// Flink `close`.
    pub fn close(&mut self) {
        self.cancel();
    }
}
