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
//! state holds at most one [`OperatorStreamStateHandle`] rather than Flink's
//! collections of handles for every state kind (keyed, raw, channel and
//! broadcast state are deferred with those features, so their collections do
//! not exist here; there is never more than one managed-operator-state handle
//! per subtask in this scope, so `Option` replaces Flink's
//! `StateObjectCollection`).
//!
//! Flink models an operator or subtask that is finished (FLIP-147) with the
//! subclasses `FullyFinishedOperatorState` and `FinishedOperatorSubtaskState`.
//! This port keeps one concrete type per Java class and represents the
//! distinction with a `fully_finished`/`finished` flag instead, per the
//! project's rule that a Java subclass with no extra state becomes a flag.
//!
//! `OperatorSubtaskState` and `OperatorState` have no derived `PartialEq`/
//! `Eq`: `OperatorStreamStateHandle` and `ByteStreamStateHandle` have no
//! `equals` port yet (see docs/flink-port.md), and nothing in this port
//! compares two `OperatorSubtaskState`s or `OperatorState`s for equality.

use crate::jobgraph::OperatorId;
use crate::state::storage::{
    ByteStreamStateHandle, OperatorStreamStateHandle, StateObject, StreamStateHandle,
};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

/// Flink `OperatorSubtaskState` for the in-scope managed operator list state.
#[derive(Clone, Debug, Default)]
pub struct OperatorSubtaskState {
    managed_operator_state: Option<Arc<OperatorStreamStateHandle>>,
    finished: bool,
}

impl OperatorSubtaskState {
    /// Flink's `StateObjectCollection`, reduced to the single in-scope
    /// handle: `None` is Flink's empty collection (this operator contributed
    /// no managed operator state, as when it only has keyed or raw state,
    /// both out of scope here), distinct from [`Self::finished`]'s FLIP-147
    /// finished sentinel.
    pub fn new(managed_operator_state: Option<Arc<OperatorStreamStateHandle>>) -> Self {
        Self {
            managed_operator_state,
            finished: false,
        }
    }

    /// Flink `FinishedOperatorSubtaskState.INSTANCE`: a read-only subtask
    /// state carrying no actual state, standing for a finished subtask.
    pub const fn finished() -> Self {
        Self {
            managed_operator_state: None,
            finished: true,
        }
    }

    /// Flink's `getManagedOperatorState`, reduced to the single in-scope
    /// handle.
    pub fn managed_operator_state(&self) -> Option<&Arc<OperatorStreamStateHandle>> {
        self.managed_operator_state.as_ref()
    }

    /// Flink's `hasState`: whether this subtask contributed a state handle.
    /// Flink's `StateObjectCollection.hasState` only checks for a non-null
    /// entry, not a nonzero size, so an empty-but-present handle still counts.
    pub fn has_state(&self) -> bool {
        self.managed_operator_state.is_some()
    }

    /// Flink's `getStateSize` for the state objects this port keeps.
    pub fn state_size(&self) -> i64 {
        self.managed_operator_state
            .as_ref()
            .map_or(0, |handle| handle.state_size())
    }

    /// Flink's `isFinished`.
    pub const fn is_finished(&self) -> bool {
        self.finished
    }
}

/// Flink `TaskStateSnapshot`: the subtask state of every operator on a task.
#[derive(Clone, Debug, Default)]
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

    /// Flink's `getSubtaskStateMappings`.
    pub fn subtask_state_mappings(
        &self,
    ) -> impl Iterator<Item = (&OperatorId, &OperatorSubtaskState)> {
        self.operator_states.iter()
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
#[derive(Clone, Debug)]
pub struct OperatorState {
    operator_id: OperatorId,
    parallelism: usize,
    max_parallelism: i32,
    subtask_states: BTreeMap<usize, OperatorSubtaskState>,
    coordinator_state: Option<Arc<ByteStreamStateHandle>>,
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

    /// Flink `OperatorState.discardState`: discards every subtask's
    /// managed operator state handle, in subtask-index order, then the
    /// coordinator state handle.
    ///
    /// `OperatorState.discardState` itself has no `try`/`catch` around
    /// its loop, but each element it calls into
    /// (`OperatorSubtaskState.discardState`) wraps
    /// `StateUtil.bestEffortDiscardAllStateObjects` in its own `try` and
    /// only logs a warning on failure -- so a failing subtask handle
    /// never actually escapes `OperatorSubtaskState.discardState`, and
    /// every subtask is always attempted regardless of an earlier one's
    /// failure. This port has no logging boundary (see
    /// `docs/flink-port.md`), so "log a warning" is simply swallowing
    /// the error. Only the final `coordinatorState.discardState()` call
    /// is unwrapped in Flink and can propagate; this port's coordinator
    /// handle (`ByteStreamStateHandle`) never actually fails, so that
    /// path is unreachable in practice, but the propagation is kept for
    /// fidelity to the one call Flink itself does not guard.
    pub fn discard_state(&self) -> Result<(), crate::concurrent::FutureError> {
        for subtask_state in self.subtask_states.values() {
            if let Some(handle) = subtask_state.managed_operator_state() {
                let _ = handle.discard_state().get();
            }
        }
        if let Some(coordinator_state) = &self.coordinator_state {
            coordinator_state.discard_state().get()?;
        }
        Ok(())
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

    /// Flink's `getCoordinatorState`.
    pub fn coordinator_state(&self) -> Option<&Arc<ByteStreamStateHandle>> {
        self.coordinator_state.as_ref()
    }

    /// Flink's `setCoordinatorState`. See `put_state` for the `Result`.
    pub fn set_coordinator_state(
        &mut self,
        state: Option<Arc<ByteStreamStateHandle>>,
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
    ///
    /// Flink's `getStateSize` sums with plain Java `long` addition, which
    /// silently wraps on overflow; `_metadata` feeds these sizes from
    /// untrusted declared handle sizes, under which a plain `i64` sum could
    /// both panic (debug) and produce a nonsensical, possibly negative,
    /// total (release). Koral saturates at `i64::MAX` instead, since this
    /// total is informational (stats/reporting), never a value other code
    /// relies on being exact, and a saturated maximum cannot mislead a
    /// caller the way a wrapped-negative size could.
    pub fn state_size(&self) -> i64 {
        self.coordinator_state
            .as_ref()
            .map_or(0, |state| state.state_size())
            .saturating_add(
                self.subtask_states
                    .values()
                    .map(OperatorSubtaskState::state_size)
                    .fold(0, i64::saturating_add),
            )
    }
}
