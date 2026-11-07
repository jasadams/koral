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
// Modified for Koral from flink-runtime checkpoint/
// {AcknowledgeCheckpoint,DeclineCheckpoint}.java and
// taskmanager.CheckpointResponder at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Task-to-coordinator checkpoint messages and the responder seam.
//!
//! Flink carries these messages over RPC; the port passes the typed values
//! directly. Checkpoint metrics, subtask-initialization metrics and the
//! serialized-exception envelope are deferred with their features.

use crate::checkpoint::operator_state::TaskStateSnapshot;
use crate::checkpoint::value::CheckpointException;
use crate::coordination::{ExecutionAttemptId, JobId};

/// Flink `AcknowledgeCheckpoint`. No derived `PartialEq`/`Eq`: its subtask
/// state can carry an `OperatorStreamStateHandle`, which has none yet (see
/// docs/flink-port.md), and nothing compares two of these for equality.
#[derive(Clone, Debug)]
pub struct AcknowledgeCheckpoint {
    job: JobId,
    checkpoint_id: i64,
    task_execution_id: ExecutionAttemptId,
    subtask_state: Option<TaskStateSnapshot>,
}

impl AcknowledgeCheckpoint {
    /// Flink's constructor without subtask state; the state-carrying overload is
    /// [`Self::new_with_subtask_state`].
    pub fn new(job: JobId, checkpoint_id: i64, task_execution_id: ExecutionAttemptId) -> Self {
        Self {
            job,
            checkpoint_id,
            task_execution_id,
            subtask_state: None,
        }
    }

    /// Flink's state-carrying `AcknowledgeCheckpoint` constructor.
    pub fn new_with_subtask_state(
        job: JobId,
        checkpoint_id: i64,
        task_execution_id: ExecutionAttemptId,
        subtask_state: TaskStateSnapshot,
    ) -> Self {
        Self {
            job,
            checkpoint_id,
            task_execution_id,
            subtask_state: Some(subtask_state),
        }
    }

    pub const fn job_id(&self) -> JobId {
        self.job
    }

    pub const fn checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    pub const fn task_execution_id(&self) -> ExecutionAttemptId {
        self.task_execution_id
    }

    pub fn subtask_state(&self) -> Option<&TaskStateSnapshot> {
        self.subtask_state.as_ref()
    }
}

/// Flink `DeclineCheckpoint`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclineCheckpoint {
    job: JobId,
    checkpoint_id: i64,
    task_execution_id: ExecutionAttemptId,
    checkpoint_exception: CheckpointException,
}

impl DeclineCheckpoint {
    pub fn new(
        job: JobId,
        checkpoint_id: i64,
        task_execution_id: ExecutionAttemptId,
        checkpoint_exception: CheckpointException,
    ) -> Self {
        Self {
            job,
            checkpoint_id,
            task_execution_id,
            checkpoint_exception,
        }
    }

    pub const fn job_id(&self) -> JobId {
        self.job
    }

    pub const fn checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    pub const fn task_execution_id(&self) -> ExecutionAttemptId {
        self.task_execution_id
    }

    pub fn checkpoint_exception(&self) -> &CheckpointException {
        &self.checkpoint_exception
    }
}

/// Flink `CheckpointResponder`: the task-side seam that stands in for RPC.
///
/// The coordinator implements this trait. Checkpoint metrics and
/// subtask-initialization metrics are deferred with their features.
pub trait CheckpointResponder: Send + Sync {
    /// Reports a task acknowledgement. Returns whether the message was
    /// associated with a pending checkpoint, or the completion failure.
    fn acknowledge_checkpoint(
        &self,
        message: AcknowledgeCheckpoint,
    ) -> Result<bool, CheckpointException>;

    /// Reports a task decline. A decline for a known pending checkpoint aborts
    /// it; unknown or stale declines are ignored.
    fn decline_checkpoint(&self, message: DeclineCheckpoint);
}
