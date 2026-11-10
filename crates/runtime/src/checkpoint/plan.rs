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
// {CheckpointPlan,CheckpointPlanCalculatorContext,FinishedTaskStateProvider}.java
// and the execution graph accessors used by PendingCheckpoint at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Narrow execution-graph view used by the checkpoint coordinator.
//!
//! Flink's `CheckpointPlan` and `ExecutionJobVertex` expose much more than the
//! AckedCheckpoint path needs. The traits below keep only the members the
//! pending checkpoint, plan calculator and coordinator call.
//!
//! Flink's `CheckpointPlan extends FinishedTaskStateProvider`; the split is kept:
//! `CheckpointPlan` has `FinishedTaskStateProvider` as a supertrait, and the
//! provider's members default to no-ops, so an implementor that does not
//! exercise checkpoints-after-tasks-finish writes an empty `impl`.

use crate::checkpoint::operator_state::{FullyFinishedOperatorStateError, OperatorState};
use crate::checkpoint::restore::JobManagerTaskRestore;
use crate::concurrent::CompletableFuture;
use crate::coordination::ExecutionAttemptId;
use crate::executor_notifier::Executor;
use crate::graph::OperatorIdPair;
use crate::jobgraph::{ExecutionState, JobEdge, JobVertexId, OperatorId};
use std::collections::HashMap;
use std::sync::Arc;

/// Flink `ExecutionJobVertex`, restricted to the checkpoint-relevant members.
pub trait CheckpointJobVertex: Send + Sync {
    fn job_vertex_id(&self) -> JobVertexId;

    fn name(&self) -> &str;

    /// Flink `ExecutionJobVertex.getOperatorIDs`: one pair for each operator that runs in this
    /// vertex.
    fn operator_ids(&self) -> Vec<OperatorIdPair>;

    /// Flink's `isInputVertex`: a vertex with no inputs.
    fn is_input_vertex(&self) -> bool;

    /// The task attempts of this vertex, in subtask order.
    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>>;

    /// Flink's `JobVertex::getInputs`, restricted to the source vertex and
    /// distribution pattern the after-tasks-finish plan calculation needs.
    /// Defaults to no inputs, matching every test double that models a
    /// source vertex or does not exercise the finished-task plan branch.
    fn inputs(&self) -> Vec<JobEdge> {
        Vec::new()
    }

    /// Flink's `canRescaleMaxParallelism`: whether the vertex's maximum parallelism
    /// may be changed to `desired` (it was not set explicitly). Defaults to `false`.
    fn can_rescale_max_parallelism(&self, _desired: i32) -> bool {
        false
    }

    /// Flink's `setMaxParallelism`, called only after `can_rescale_max_parallelism`
    /// accepted the value. The tasks then report the new maximum.
    fn set_max_parallelism(&self, _max_parallelism: i32) {}
}

/// Flink `Execution`, restricted to the checkpoint-relevant members.
pub trait CheckpointTask: Send + Sync {
    fn attempt_id(&self) -> ExecutionAttemptId;

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex>;

    fn parallel_subtask_index(&self) -> usize;

    fn total_number_of_parallel_subtasks(&self) -> usize;

    fn max_parallelism(&self) -> i32;

    /// The state of this execution attempt.
    fn state(&self) -> ExecutionState;

    /// Flink's `Execution.triggerCheckpoint`: asks the task to take its
    /// snapshot. The future completes when the request is accepted.
    fn trigger_checkpoint(&self, checkpoint_id: i64, timestamp: i64) -> CompletableFuture<()>;

    /// Flink's `Execution.notifyCheckpointOnComplete`: tells the task that the
    /// checkpoint completed. `last_subsumed_checkpoint_id` is -1 when no
    /// completed checkpoint was subsumed with this completion.
    fn notify_checkpoint_complete(
        &self,
        checkpoint_id: i64,
        timestamp: i64,
        last_subsumed_checkpoint_id: i64,
    );

    /// Flink's `Execution.setInitialState(JobManagerTaskRestore)`: assigns the
    /// restored checkpoint state to this task attempt.
    fn set_initial_state(&self, restore: JobManagerTaskRestore);
}

/// Flink `CheckpointPlan` (`extends FinishedTaskStateProvider`).
pub trait CheckpointPlan: FinishedTaskStateProvider {
    /// The tasks whose acknowledgement completes the checkpoint.
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>>;

    /// The source tasks that receive the barrier.
    fn tasks_to_trigger(&self) -> Vec<Arc<dyn CheckpointTask>>;

    /// The tasks that must commit their state after the barrier.
    fn tasks_to_commit(&self) -> Vec<Arc<dyn CheckpointTask>>;

    /// Flink's `getFinishedTasks`: tasks already finished when this
    /// checkpoint was planned.
    fn finished_tasks(&self) -> Vec<Arc<dyn CheckpointTask>> {
        Vec::new()
    }

    /// Flink's `getFullyFinishedJobVertex`: job vertices every one of whose
    /// tasks is finished when this checkpoint was planned.
    fn fully_finished_job_vertex(&self) -> Vec<Arc<dyn CheckpointJobVertex>> {
        Vec::new()
    }

    /// Flink's `mayHaveFinishedTasks`: whether this plan supports
    /// checkpoints after some tasks finished.
    fn may_have_finished_tasks(&self) -> bool {
        false
    }
}

/// Flink `FinishedTaskStateProvider`: what a checkpoint plan reports about tasks that
/// finished before or during the checkpoint. Every method has a no-op default.
pub trait FinishedTaskStateProvider: Send + Sync {
    /// Flink `reportTaskFinishedOnRestore`.
    fn report_task_finished_on_restore(&self, _task: Arc<dyn CheckpointTask>) {}

    /// Flink `reportTaskHasFinishedOperators`.
    fn report_task_has_finished_operators(&self, _task: Arc<dyn CheckpointTask>) {}

    /// Flink `fulfillFinishedTaskStatus`. Flink
    /// also throws `PartialFinishingNotSupportedByStateException` for a
    /// partially finished vertex using union list state; that check is
    /// deferred with union list state (see `docs/flink-port.md`), so the
    /// only in-scope error source is `OperatorState::put_state`/
    /// `set_coordinator_state` on an already fully finished operator state.
    fn fulfill_finished_task_status(
        &self,
        _operator_states: &mut HashMap<OperatorId, OperatorState>,
    ) -> Result<(), FullyFinishedOperatorStateError> {
        Ok(())
    }
}

/// Flink `CheckpointPlanCalculator`.
pub trait CheckpointPlanCalculator: Send + Sync {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>>;
}

/// Flink `CheckpointPlanCalculatorContext`.
pub trait CheckpointPlanCalculatorContext: Send + Sync {
    /// The executor the plan is calculated on, normally the job main thread.
    fn main_executor(&self) -> Arc<dyn Executor>;

    /// Whether any task has already finished. A true value fails the
    /// calculation unless the calculator's after-tasks-finish flag is set.
    fn has_finished_tasks(&self) -> bool;
}
