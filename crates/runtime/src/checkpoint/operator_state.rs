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
// {OperatorState,OperatorSubtaskState}.java and state/TaskStateSnapshot.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Checkpoint state of one operator and its subtasks.
//!
//! The in-scope operator state is one named `SPLIT_DISTRIBUTE` list, so a subtask
//! state is the serialized list bytes rather than Flink's set of state handles.
//! Keyed, channel and broadcast state are deferred with those features.

use crate::jobgraph::OperatorId;
use std::collections::{BTreeMap, HashMap};

/// Flink `OperatorSubtaskState` for the in-scope list state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OperatorSubtaskState {
    list_state: Vec<u8>,
}

impl OperatorSubtaskState {
    /// The serialized `SPLIT_DISTRIBUTE` list state.
    pub fn new(list_state: Vec<u8>) -> Self {
        Self { list_state }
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
}

/// Flink `TaskStateSnapshot`: the subtask state of every operator on a task.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TaskStateSnapshot {
    operator_states: HashMap<OperatorId, OperatorSubtaskState>,
}

impl TaskStateSnapshot {
    pub fn new() -> Self {
        Self::default()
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

    /// Flink's `hasState`: any operator subtask state carries bytes.
    pub fn has_state(&self) -> bool {
        self.operator_states
            .values()
            .any(OperatorSubtaskState::has_state)
    }
}

/// Flink `OperatorState`: the checkpoint state of one operator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorState {
    operator_id: OperatorId,
    parallelism: usize,
    max_parallelism: i32,
    subtask_states: BTreeMap<usize, OperatorSubtaskState>,
    coordinator_state: Option<Vec<u8>>,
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

    /// Flink's `putState`.
    pub fn put_state(&mut self, subtask_index: usize, state: OperatorSubtaskState) {
        assert!(
            subtask_index < self.parallelism,
            "The given sub task index {} exceeds the maximum number of sub tasks {}",
            subtask_index,
            self.subtask_states.len()
        );
        self.subtask_states.insert(subtask_index, state);
    }

    /// Flink's `getCoordinatorState`, as the coordinator's serialized bytes.
    pub fn coordinator_state(&self) -> Option<&[u8]> {
        self.coordinator_state.as_deref()
    }

    /// Flink's `setCoordinatorState`.
    pub fn set_coordinator_state(&mut self, state: Option<Vec<u8>>) {
        self.coordinator_state = state;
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
