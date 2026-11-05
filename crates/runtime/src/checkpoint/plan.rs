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

use crate::coordination::ExecutionAttemptId;
use crate::jobgraph::{JobVertexId, OperatorId};
use std::sync::Arc;

/// Flink `ExecutionJobVertex`, restricted to the checkpoint-relevant members.
pub trait CheckpointJobVertex: Send + Sync {
    fn job_vertex_id(&self) -> JobVertexId;

    fn name(&self) -> &str;

    /// The operators that run in this vertex.
    fn operator_ids(&self) -> Vec<OperatorId>;
}

/// Flink `Execution`, restricted to the checkpoint-relevant members.
pub trait CheckpointTask: Send + Sync {
    fn attempt_id(&self) -> ExecutionAttemptId;

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex>;

    fn parallel_subtask_index(&self) -> usize;

    fn total_number_of_parallel_subtasks(&self) -> usize;

    fn max_parallelism(&self) -> i32;
}

/// Flink `CheckpointPlan`.
///
/// The task list is fixed when the plan is created. Later slices add the
/// finished-task queries together with their feature.
pub trait CheckpointPlan: Send + Sync {
    /// The tasks whose acknowledgement completes the checkpoint.
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>>;
}
