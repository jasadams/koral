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
// {OperatorState,OperatorSubtaskState,FullyFinishedOperatorState,
// FinishedOperatorSubtaskState}.java and state/TaskStateSnapshot.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Checkpoint state of one operator and its subtasks.
//!
//! The in-scope operator state is one named `SPLIT_DISTRIBUTE` list, so a subtask
//! state is the serialized list bytes rather than Flink's set of state handles.
//! Keyed, channel and broadcast state are deferred with those features.
//!
//! Flink models an operator or subtask that is finished (FLIP-147) with the
//! subclasses `FullyFinishedOperatorState` and `FinishedOperatorSubtaskState`.
//! This port keeps one concrete type per Java class and represents the
//! distinction with a `fully_finished`/`finished` flag instead, per the
//! project's rule that a Java subclass with no extra state becomes a flag.

use crate::jobgraph::OperatorId;
use std::collections::{BTreeMap, HashMap};
use std::fmt;

/// Flink `OperatorSubtaskState` for the in-scope list state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OperatorSubtaskState {
    list_state: Vec<u8>,
    finished: bool,
}

impl OperatorSubtaskState {
    /// The serialized `SPLIT_DISTRIBUTE` list state.
    pub fn new(list_state: Vec<u8>) -> Self {
        Self {
            list_state,
            finished: false,
        }
    }

    /// Flink `FinishedOperatorSubtaskState.INSTANCE`: a read-only subtask
    /// state carrying no actual state, standing for a finished subtask.
    pub const fn finished() -> Self {
        Self {
            list_state: Vec::new(),
            finished: true,
        }
    }

    pub fn list_state(&self) -> &[u8] {
        &self.list_state
    }

    /// Flink's `hasState`: whether this subtask contributed any bytes.
    pub fn has_state(&self) -> bool {
        !self.list_state.is_empty()
    }

    /// Flink's `getStateSize` for the state objects this port keeps.
    pub fn state_size(&self) -> i64 {
        self.list_state.len() as i64
    }

    /// Flink's `isFinished`.
    pub const fn is_finished(&self) -> bool {
        self.finished
    }
}

/// Flink `TaskStateSnapshot`: the subtask state of every operator on a task.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TaskStateSnapshot {
    operator_states: HashMap<OperatorId, OperatorSubtaskState>,
    is_task_deployed_as_finished: bool,
    is_task_finished: bool,
}

impl TaskStateSnapshot {
    pub fn new() -> Self {
        Self::default()
    }

    /// Flink `TaskStateSnapshot(int, boolean)`; the size hint is dropped as
    /// an unnecessary capacity pre-allocation, not because `HashMap` lacks
    /// one (`HashMap::with_capacity` exists).
    pub fn new_with_task_finished(is_task_finished: bool) -> Self {
        Self {
            is_task_finished,
            ..Self::default()
        }
    }

    /// Flink `TaskStateSnapshot.FINISHED_ON_RESTORE`: every operator of the
    /// task is deployed as already finished and needs no restored state.
    pub fn finished_on_restore() -> Self {
        Self {
            operator_states: HashMap::new(),
            is_task_deployed_as_finished: true,
            is_task_finished: true,
        }
    }

    pub fn with_state(mut self, operator_id: OperatorId, state: OperatorSubtaskState) -> Self {
        self.operator_states.insert(operator_id, state);
        self
    }

    /// Flink's `getSubtaskStateByOperatorID`.
    pub fn subtask_state_by_operator_id(
        &self,
        operator_id: OperatorId,
    ) -> Option<&OperatorSubtaskState> {
        self.operator_states.get(&operator_id)
    }

    /// Flink's `hasState`: any operator subtask state carries bytes, or the
    /// task was deployed as finished.
    pub fn has_state(&self) -> bool {
        self.operator_states
            .values()
            .any(OperatorSubtaskState::has_state)
            || self.is_task_deployed_as_finished
    }

    /// Flink's `isTaskDeployedAsFinished`: every operator was already
    /// finished when this snapshot was assigned on restore.
    pub const fn is_task_deployed_as_finished(&self) -> bool {
        self.is_task_deployed_as_finished
    }

    /// Flink's `isTaskFinished`: every operator of the task called its
    /// finish method before this snapshot was taken.
    pub const fn is_task_finished(&self) -> bool {
        self.is_task_finished
    }
}

/// Flink's `UnsupportedOperationException` thrown by `FullyFinishedOperatorState
/// ::putState`/`::setCoordinatorState`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FullyFinishedOperatorStateError {
    message: &'static str,
}

impl FullyFinishedOperatorStateError {
    /// Flink's `checkState` in `DefaultCheckpointPlan
    /// ::fulfillFullyFinishedOrFinishedOnRestoreOperatorStates`. Flink's
    /// `IllegalStateException` there is caught by `PendingCheckpoint
    /// ::finalizeCheckpoint`'s broad `catch (Throwable)`, like the
    /// `UnsupportedOperationException` this type otherwise carries, so it is
    /// a `Result` too rather than a panic.
    pub(crate) fn new(message: &'static str) -> Self {
        Self { message }
    }
}

impl fmt::Display for FullyFinishedOperatorStateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.message)
    }
}

impl std::error::Error for FullyFinishedOperatorStateError {}

/// Flink `OperatorState`: the checkpoint state of one operator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorState {
    operator_id: OperatorId,
    parallelism: usize,
    max_parallelism: i32,
    subtask_states: BTreeMap<usize, OperatorSubtaskState>,
    coordinator_state: Option<Vec<u8>>,
    fully_finished: bool,
}

impl OperatorState {
    pub fn new(operator_id: OperatorId, parallelism: usize, max_parallelism: i32) -> Self {
        assert!(
            i64::try_from(parallelism).unwrap_or(i64::MAX) <= i64::from(max_parallelism),
            "Parallelism {parallelism} is not smaller or equal to max parallelism {max_parallelism}."
        );
        Self {
            operator_id,
            parallelism,
            max_parallelism,
            subtask_states: BTreeMap::new(),
            coordinator_state: None,
            fully_finished: false,
        }
    }

    /// Flink `FullyFinishedOperatorState`: every instance of this operator is
    /// finished, so it carries no subtask or coordinator state.
    pub fn new_fully_finished(
        operator_id: OperatorId,
        parallelism: usize,
        max_parallelism: i32,
    ) -> Self {
        Self {
            fully_finished: true,
            ..Self::new(operator_id, parallelism, max_parallelism)
        }
    }

    pub const fn operator_id(&self) -> OperatorId {
        self.operator_id
    }

    pub const fn parallelism(&self) -> usize {
        self.parallelism
    }

    pub const fn max_parallelism(&self) -> i32 {
        self.max_parallelism
    }

    pub fn subtask_states(&self) -> &BTreeMap<usize, OperatorSubtaskState> {
        &self.subtask_states
    }

    /// Flink's `getState`.
    pub fn state(&self, subtask_index: usize) -> Option<&OperatorSubtaskState> {
        assert!(
            subtask_index < self.parallelism,
            "The given sub task index {} exceeds the maximum number of sub tasks {}",
            subtask_index,
            self.subtask_states.len()
        );
        self.subtask_states.get(&subtask_index)
    }

    /// Flink's `getStates`.
    pub fn states(&self) -> impl Iterator<Item = &OperatorSubtaskState> {
        self.subtask_states.values()
    }

    /// Flink's `getNumberCollectedStates`.
    pub fn number_collected_states(&self) -> usize {
        self.subtask_states.len()
    }

    /// Flink's `hasSubtaskStates`.
    pub fn has_subtask_states(&self) -> bool {
        !self.subtask_states.is_empty()
    }

    /// Flink's `isFullyFinished`.
    pub const fn is_fully_finished(&self) -> bool {
        self.fully_finished
    }

    /// Flink's `putState`. `FullyFinishedOperatorState::putState` throws
    /// `UnsupportedOperationException`; the one caller that runs inside
    /// `PendingCheckpoint::finalizeCheckpoint`'s broad catch propagates this
    /// as a `Result`, every other caller only ever inserts into a freshly
    /// constructed, non-fully-finished state.
    pub fn put_state(
        &mut self,
        subtask_index: usize,
        state: OperatorSubtaskState,
    ) -> Result<(), FullyFinishedOperatorStateError> {
        if self.fully_finished {
            return Err(FullyFinishedOperatorStateError {
                message: "Could not put state to a fully finished operator state.",
            });
        }
        assert!(
            subtask_index < self.parallelism,
            "The given sub task index {} exceeds the maximum number of sub tasks {}",
            subtask_index,
            self.subtask_states.len()
        );
        self.subtask_states.insert(subtask_index, state);
        Ok(())
    }

    /// Flink's `getCoordinatorState`, as the coordinator's serialized bytes.
    pub fn coordinator_state(&self) -> Option<&[u8]> {
        self.coordinator_state.as_deref()
    }

    /// Flink's `setCoordinatorState`. See `put_state` for the `Result`.
    pub fn set_coordinator_state(
        &mut self,
        state: Option<Vec<u8>>,
    ) -> Result<(), FullyFinishedOperatorStateError> {
        if self.fully_finished {
            return Err(FullyFinishedOperatorStateError {
                message: "Could not set coordinator state to a fully finished operator state.",
            });
        }
        self.coordinator_state = state;
        Ok(())
    }

    /// The serialized size of the coordinator and subtask state.
    pub fn state_size(&self) -> i64 {
        self.coordinator_state
            .as_ref()
            .map_or(0, |state| state.len() as i64)
            + self
                .subtask_states
                .values()
                .map(OperatorSubtaskState::state_size)
                .sum::<i64>()
    }
}
