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
// runtime/state/{StateInitializationContextImpl,FunctionInitializationContext,
// FunctionSnapshotContext}.java and
// streaming/api/checkpoint/CheckpointedFunction.java plus
// api/common/state/CheckpointListener.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Operator checkpoint hooks and their contexts.
//!
//! Keyed state, raw operator/keyed state streams, `KeyedStateStore` and state
//! migration are deferred. The operator state store in
//! [`StateInitializationContext`] exposes the split-distributed list state from
//! [`DefaultOperatorStateBackend`].

use crate::checkpoint::restore::JobManagerTaskRestore;
use crate::jobgraph::OperatorId;
use crate::state::operator_state_backend::DefaultOperatorStateBackend;
use std::io;
use std::rc::Rc;

/// The error channel of the operator checkpoint hooks. Flink declares
/// `throws Exception`; a caller that catches it maps the error into the task's
/// checkpoint failure.
pub type CheckpointFunctionError = Box<dyn std::error::Error + Send + Sync>;

/// Flink `FunctionSnapshotContext`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FunctionSnapshotContext {
    checkpoint_id: i64,
    checkpoint_timestamp: i64,
}

impl FunctionSnapshotContext {
    pub const fn new(checkpoint_id: i64, checkpoint_timestamp: i64) -> Self {
        Self {
            checkpoint_id,
            checkpoint_timestamp,
        }
    }

    /// Flink `getCheckpointId`.
    pub const fn checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    /// Flink `getCheckpointTimestamp`.
    pub const fn checkpoint_timestamp(&self) -> i64 {
        self.checkpoint_timestamp
    }
}

/// Flink `StateInitializationContext`, reduced to the operator list-state store.
#[derive(Clone)]
pub struct StateInitializationContext {
    restored_checkpoint_id: Option<i64>,
    operator_state_store: Rc<DefaultOperatorStateBackend>,
}

impl StateInitializationContext {
    /// Builds a context over an already-created backend.
    pub fn new(
        restored_checkpoint_id: Option<i64>,
        operator_state_store: DefaultOperatorStateBackend,
    ) -> Self {
        Self {
            restored_checkpoint_id,
            operator_state_store: Rc::new(operator_state_store),
        }
    }

    /// Flink's task-side context construction from a `JobManagerTaskRestore`.
    ///
    /// The context is restored when the task has restore state, even when this
    /// operator had no state in the checkpoint; the backend then has no
    /// registered names. This mirrors `StreamTask` passing the task's restore
    /// checkpoint id to `StateInitializationContextImpl`.
    pub fn from_task_restore(
        task_restore: Option<&JobManagerTaskRestore>,
        operator_id: OperatorId,
    ) -> io::Result<Self> {
        let restored_checkpoint_id = task_restore.map(JobManagerTaskRestore::checkpoint_id);
        let subtask_state = task_restore.and_then(|restore| {
            restore
                .task_state_snapshot()
                .subtask_state_by_operator_id(operator_id)
        });
        Ok(Self::new(
            restored_checkpoint_id,
            DefaultOperatorStateBackend::restore(subtask_state)?,
        ))
    }

    /// Flink `isRestored`: whether the task was restored from a checkpoint.
    pub fn is_restored(&self) -> bool {
        self.restored_checkpoint_id.is_some()
    }

    /// Flink `getRestoredCheckpointId`.
    pub const fn restored_checkpoint_id(&self) -> Option<i64> {
        self.restored_checkpoint_id
    }

    /// Flink `getOperatorStateStore`.
    pub fn operator_state_store(&self) -> &DefaultOperatorStateBackend {
        self.operator_state_store.as_ref()
    }
}

/// Flink `CheckpointedFunction`.
pub trait CheckpointedFunction {
    /// Flink `initializeState`.
    fn initialize_state(
        &mut self,
        context: &StateInitializationContext,
    ) -> Result<(), CheckpointFunctionError>;

    /// Flink `snapshotState`.
    fn snapshot_state(
        &mut self,
        context: &FunctionSnapshotContext,
    ) -> Result<(), CheckpointFunctionError>;
}

/// Flink `CheckpointListener`.
pub trait CheckpointListener {
    /// Flink `notifyCheckpointComplete`.
    fn notify_checkpoint_complete(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), CheckpointFunctionError>;

    /// Flink `notifyCheckpointAborted`; upstream's default is a no-op.
    fn notify_checkpoint_aborted(
        &mut self,
        _checkpoint_id: i64,
    ) -> Result<(), CheckpointFunctionError> {
        Ok(())
    }
}
