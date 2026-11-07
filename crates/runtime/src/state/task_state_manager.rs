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

//! Flink's task-side state/checkpoint reporting seam.
//!
//! Flink's `TaskStateManager` owns the local state store, the job-manager
//! checkpoint responder and the checkpoint id tracker. The port keeps only the
//! calls the subtask checkpoint coordinator makes: report a completed snapshot,
//! decline a checkpoint, and deliver completion/abort notifications. Local
//! recovery, checkpoint id tracking, statistics reporting and the task-manager
//! RPC envelope are deferred.

use crate::checkpoint::operator_state::TaskStateSnapshot;
use crate::checkpoint::value::{CheckpointException, CheckpointMetaData};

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
}
