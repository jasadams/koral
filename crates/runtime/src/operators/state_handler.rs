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
// streaming/api/operators/{StreamOperatorStateHandler,StreamTaskStateInitializer,
// StreamTaskStateInitializerImpl,StreamOperatorStateContext}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamOperatorStateHandler` and `StreamTaskStateInitializer`, reduced to the operator
//! list state that exists.
//!
//! Not ported until keyed state lands: the keyed state backend, raw keyed and operator state
//! streams, the internal timer services, `StreamOperatorStateContext`'s other parts and the
//! `StateSnapshotContext` streams. The state context of an operator is the
//! `StateInitializationContext` that already exists.

use crate::checkpoint::operator_state::OperatorSubtaskState;
use crate::checkpoint::restore::JobManagerTaskRestore;
use crate::checkpointing::OperatorSnapshotFutures;
use crate::jobgraph::OperatorId;
use crate::state::{CheckpointStreamFactory, StateInitializationContext};
use std::io;

/// Flink's `StreamTaskStateInitializer`: what a task offers an operator to initialize its state.
pub trait StreamTaskStateInitializer {
    /// Flink `streamOperatorStateContext`.
    fn stream_operator_state_context(
        &self,
        operator_id: OperatorId,
    ) -> io::Result<StateInitializationContext>;
}

/// Flink's `StreamTaskStateInitializerImpl`: builds the context of an operator from the task's
/// restored state, or an empty one when the task was not restored. The context is restored
/// whenever the task is, even for an operator that had no state in the checkpoint.
pub struct StreamTaskStateInitializerImpl {
    task_restore: Option<JobManagerTaskRestore>,
}

impl StreamTaskStateInitializerImpl {
    pub fn new(task_restore: Option<JobManagerTaskRestore>) -> Self {
        Self { task_restore }
    }
}

impl StreamTaskStateInitializer for StreamTaskStateInitializerImpl {
    fn stream_operator_state_context(
        &self,
        operator_id: OperatorId,
    ) -> io::Result<StateInitializationContext> {
        StateInitializationContext::from_task_restore(self.task_restore.as_ref(), operator_id)
    }
}

/// Flink's `StreamOperatorStateHandler`: the operator's state, initialized once and snapshotted
/// at every checkpoint.
pub struct StreamOperatorStateHandler {
    context: StateInitializationContext,
}

impl StreamOperatorStateHandler {
    pub fn new(context: StateInitializationContext) -> Self {
        Self { context }
    }

    /// The context the operator initialized its state from.
    pub fn state_initialization_context(&self) -> &StateInitializationContext {
        &self.context
    }

    /// Flink `snapshotState`: writes the registered operator state through `storage`. An
    /// operator that registered no state snapshots to an empty state, as Flink's empty
    /// snapshot result is.
    pub fn snapshot_state(
        &self,
        storage: &dyn CheckpointStreamFactory,
    ) -> io::Result<OperatorSnapshotFutures> {
        let state = self
            .context
            .operator_state_store()
            .snapshot(storage)?
            .unwrap_or_else(|| OperatorSubtaskState::new(None));
        Ok(OperatorSnapshotFutures::completed(state))
    }

    /// Flink `dispose`. The operator state backend holds no resource to release.
    pub fn dispose(&mut self) {}
}
