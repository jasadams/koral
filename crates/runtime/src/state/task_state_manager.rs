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
// Modified for Koral from flink-runtime taskmanager/TaskStateManager.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's task-side state/checkpoint reporting seam, and its implementation.
//!
//! Flink's `TaskStateManager` owns the local state store, the job-manager
//! checkpoint responder and the checkpoint id tracker. The port keeps only the
//! calls the task makes: report a completed snapshot, decline a checkpoint,
//! deliver completion/abort notifications, and read the state the task restores.
//! Local recovery, checkpoint id tracking, statistics reporting and the
//! task-manager RPC envelope are deferred.
//!
//! [`TaskStateManagerImpl`] is Flink's `TaskStateManagerImpl`: it reports through the
//! [`CheckpointResponder`], which is the checkpoint coordinator in process, with the job and
//! attempt the task runs under.

use crate::checkpoint::messages::{AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint};
use crate::checkpoint::operator_state::TaskStateSnapshot;
use crate::checkpoint::restore::JobManagerTaskRestore;
use crate::checkpoint::value::{CheckpointException, CheckpointMetaData};
use crate::coordination::{ExecutionAttemptId, JobId};
use std::sync::Arc;

/// Flink `TaskStateManager`, reduced to the checkpoint-reporting calls.
pub trait TaskStateManager: Send + Sync {
    /// Flink `reportTaskStateSnapshots`. `None` reports a stateless task, as
    /// Flink does so no empty state is assigned on restore.
    fn report_task_state_snapshots(
        &self,
        metadata: CheckpointMetaData,
        snapshot: Option<TaskStateSnapshot>,
    ) -> Result<(), CheckpointException>;

    /// Flink `declineCheckpoint`: reports the task's decline to the job manager.
    fn decline_checkpoint(&self, checkpoint_id: i64, exception: CheckpointException);

    /// Flink `notifyCheckpointComplete`.
    fn notify_checkpoint_complete(&self, checkpoint_id: i64);

    /// Flink `notifyCheckpointAborted`.
    fn notify_checkpoint_aborted(&self, checkpoint_id: i64);

    /// Flink `getJobManagerTaskRestore`: the state the coordinator assigned to this task, if any.
    fn job_manager_task_restore(&self) -> Option<JobManagerTaskRestore> {
        None
    }

    /// Flink `getRestoreCheckpointId`.
    fn restore_checkpoint_id(&self) -> Option<i64> {
        self.job_manager_task_restore()
            .map(|restore| restore.checkpoint_id())
    }

    /// Flink `isTaskDeployedAsFinished`: the task restored as finished (FLIP-147), which a
    /// regular chain never is.
    fn is_task_deployed_as_finished(&self) -> bool {
        self.job_manager_task_restore()
            .is_some_and(|restore| restore.task_state_snapshot().is_task_deployed_as_finished())
    }
}

/// Flink's `TaskStateManagerImpl`, reduced: the task's reports go to the checkpoint responder
/// under the task's job and attempt, and the restore state is the one the coordinator assigned.
pub struct TaskStateManagerImpl {
    job: JobId,
    attempt: ExecutionAttemptId,
    responder: Arc<dyn CheckpointResponder>,
    restore: Option<JobManagerTaskRestore>,
}

impl TaskStateManagerImpl {
    pub fn new(
        job: JobId,
        attempt: ExecutionAttemptId,
        responder: Arc<dyn CheckpointResponder>,
        restore: Option<JobManagerTaskRestore>,
    ) -> Self {
        Self {
            job,
            attempt,
            responder,
            restore,
        }
    }
}

impl TaskStateManager for TaskStateManagerImpl {
    /// Flink `reportTaskStateSnapshots`: acknowledges the checkpoint with the task's state (or
    /// without, for a stateless task). The responder's completion failure is the report's.
    fn report_task_state_snapshots(
        &self,
        metadata: CheckpointMetaData,
        snapshot: Option<TaskStateSnapshot>,
    ) -> Result<(), CheckpointException> {
        let message = match snapshot {
            Some(snapshot) => AcknowledgeCheckpoint::new_with_subtask_state(
                self.job,
                metadata.checkpoint_id(),
                self.attempt,
                snapshot,
            ),
            None => AcknowledgeCheckpoint::new(self.job, metadata.checkpoint_id(), self.attempt),
        };
        self.responder.acknowledge_checkpoint(message).map(|_| ())
    }

    /// Flink `Environment.declineCheckpoint`, which the task state manager does not have: the
    /// task's decline goes to the responder with the task's job and attempt.
    fn decline_checkpoint(&self, checkpoint_id: i64, exception: CheckpointException) {
        self.responder.decline_checkpoint(DeclineCheckpoint::new(
            self.job,
            checkpoint_id,
            self.attempt,
            exception,
        ));
    }

    /// Local recovery is deferred: there is no local state to confirm.
    fn notify_checkpoint_complete(&self, _checkpoint_id: i64) {}

    /// Local recovery is deferred: there is no local state to discard.
    fn notify_checkpoint_aborted(&self, _checkpoint_id: i64) {}

    fn job_manager_task_restore(&self) -> Option<JobManagerTaskRestore> {
        self.restore.clone()
    }
}
