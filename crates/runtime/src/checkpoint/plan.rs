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
// {CheckpointPlan,CheckpointPlanCalculatorContext}.java and the execution
// graph accessors used by PendingCheckpoint at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Narrow execution-graph view used by the checkpoint coordinator.
//!
//! Flink's `CheckpointPlan` and `ExecutionJobVertex` expose much more than the
//! AckedCheckpoint path needs. The two traits below keep only the members the
//! pending checkpoint, plan calculator and coordinator call. Finished-state
//! reporting is part of the deferred after-tasks-finish checkpoint feature, so
//! the plan carries only the tasks that must acknowledge.

use crate::checkpoint::restore::JobManagerTaskRestore;
use crate::concurrent::CompletableFuture;
use crate::coordination::ExecutionAttemptId;
use crate::executor_notifier::Executor;
use crate::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use std::sync::Arc;

/// Flink `ExecutionJobVertex`, restricted to the checkpoint-relevant members.
pub trait CheckpointJobVertex: Send + Sync {
    fn job_vertex_id(&self) -> JobVertexId;

    fn name(&self) -> &str;

    /// The operators that run in this vertex.
    fn operator_ids(&self) -> Vec<OperatorId>;

    /// Flink's `isInputVertex`: a vertex with no inputs.
    fn is_input_vertex(&self) -> bool;

    /// The task attempts of this vertex, in subtask order.
    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>>;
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

/// Flink `CheckpointPlan`.
///
/// The task list is fixed when the plan is created. Later slices add the
/// finished-task queries together with their feature.
pub trait CheckpointPlan: Send + Sync {
    /// The tasks whose acknowledgement completes the checkpoint.
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>>;

    /// The source tasks that receive the barrier.
    fn tasks_to_trigger(&self) -> Vec<Arc<dyn CheckpointTask>>;

    /// The tasks that must commit their state after the barrier.
    fn tasks_to_commit(&self) -> Vec<Arc<dyn CheckpointTask>>;
}

/// Flink `CheckpointPlanCalculator`.
pub trait CheckpointPlanCalculator: Send + Sync {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>>;
}

/// Flink `CheckpointPlanCalculatorContext`.
pub trait CheckpointPlanCalculatorContext: Send + Sync {
    /// The executor the plan is calculated on, normally the job main thread.
    fn main_executor(&self) -> Arc<dyn Executor>;

    /// Whether any task has already finished. The finished-task plan is
    /// deferred with FLIP-147, so a true value fails the calculation.
    fn has_finished_tasks(&self) -> bool;
}
