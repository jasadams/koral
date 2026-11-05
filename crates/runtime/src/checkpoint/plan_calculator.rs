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
// {DefaultCheckpointPlan,DefaultCheckpointPlanCalculator}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's default checkpoint-plan calculator for the all-tasks-running case.
//!
//! The calculator keeps the vertices and reads their current attempts on every
//! calculation, as Flink does, so a failover between two plans is observed. The
//! after-tasks-finish plan (FLIP-147) is deferred: the
//! `allow_checkpoints_after_tasks_finished` flag is the FLIP-147 seam, but the
//! finished branch is not implemented. Flink's "task has no current execution"
//! check has no representation in the narrow task trait; a caller that has no
//! attempt simply does not return a task for that vertex.

use crate::checkpoint::plan::{
    CheckpointJobVertex, CheckpointPlan, CheckpointPlanCalculator, CheckpointPlanCalculatorContext,
    CheckpointTask,
};
use crate::checkpoint::value::{CheckpointException, CheckpointFailureReason};
use crate::concurrent::CompletableFuture;
use crate::coordination::JobId;
use crate::jobgraph::ExecutionState;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

/// Flink `DefaultCheckpointPlan` for the in-scope fields.
pub struct DefaultCheckpointPlan {
    tasks_to_trigger: Vec<Arc<dyn CheckpointTask>>,
    tasks_to_wait_for: Vec<Arc<dyn CheckpointTask>>,
    tasks_to_commit: Vec<Arc<dyn CheckpointTask>>,
}

impl CheckpointPlan for DefaultCheckpointPlan {
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks_to_wait_for.clone()
    }

    fn tasks_to_trigger(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks_to_trigger.clone()
    }

    fn tasks_to_commit(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks_to_commit.clone()
    }
}

/// Flink `DefaultCheckpointPlanCalculator`.
pub struct DefaultCheckpointPlanCalculator {
    job_id: JobId,
    context: Arc<dyn CheckpointPlanCalculatorContext>,
    job_vertices_in_topology_order: Vec<Arc<dyn CheckpointJobVertex>>,
    allow_checkpoints_after_tasks_finished: bool,
}

impl DefaultCheckpointPlanCalculator {
    /// The default constructor: checkpointing after tasks finish is disabled.
    pub fn new(
        job_id: JobId,
        context: Arc<dyn CheckpointPlanCalculatorContext>,
        job_vertices_in_topology_order: Vec<Arc<dyn CheckpointJobVertex>>,
    ) -> Self {
        Self::new_with_allow_checkpoints_after_tasks_finished(
            job_id,
            context,
            job_vertices_in_topology_order,
            false,
        )
    }

    /// Stores the FLIP-147 seam flag. The finished-task plan itself is deferred;
    /// enabling the flag currently skips the "not enabled" failure and lets the
    /// running-task checks decide.
    pub fn new_with_allow_checkpoints_after_tasks_finished(
        job_id: JobId,
        context: Arc<dyn CheckpointPlanCalculatorContext>,
        job_vertices_in_topology_order: Vec<Arc<dyn CheckpointJobVertex>>,
        allow_checkpoints_after_tasks_finished: bool,
    ) -> Self {
        Self {
            job_id,
            context,
            job_vertices_in_topology_order,
            allow_checkpoints_after_tasks_finished,
        }
    }
}

impl CheckpointPlanCalculator for DefaultCheckpointPlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        let result: CompletableFuture<Arc<dyn CheckpointPlan>> = CompletableFuture::new();
        let completion = result.clone();
        let executor = self.context.main_executor();
        let context = Arc::clone(&self.context);
        let job_id = self.job_id;
        let allow_checkpoints_after_tasks_finished = self.allow_checkpoints_after_tasks_finished;
        let job_vertices = self.job_vertices_in_topology_order.clone();
        executor.execute(Box::new(move || {
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                calculate(
                    job_id,
                    &job_vertices,
                    context.has_finished_tasks(),
                    allow_checkpoints_after_tasks_finished,
                )
            }));
            match outcome {
                Ok(Ok(plan)) => completion.complete(Arc::new(plan) as Arc<dyn CheckpointPlan>),
                Ok(Err(error)) => completion.complete_checkpoint_failure(error),
                Err(payload) => {
                    completion.complete_exceptionally(crate::coordination::panic_message(payload))
                }
            }
        }));
        result
    }
}

/// Flink `calculateWithAllTasksRunning`, reading the current attempts from the
/// vertices at calculation time.
fn calculate(
    job_id: JobId,
    job_vertices: &[Arc<dyn CheckpointJobVertex>],
    has_finished_tasks: bool,
    allow_checkpoints_after_tasks_finished: bool,
) -> Result<DefaultCheckpointPlan, CheckpointException> {
    if has_finished_tasks && !allow_checkpoints_after_tasks_finished {
        return Err(CheckpointException::new_with_message(
            "Some tasks of the job have already finished and checkpointing with finished \
             tasks is not enabled.",
            CheckpointFailureReason::NotAllRequiredTasksRunning,
        ));
    }

    let mut all_tasks = Vec::new();
    let mut source_tasks = Vec::new();
    for job_vertex in job_vertices {
        let tasks = job_vertex.task_vertices();
        all_tasks.extend(tasks.iter().cloned());
        if job_vertex.is_input_vertex() {
            source_tasks.extend(tasks);
        }
    }

    for task in &all_tasks {
        let state = task.state();
        if state != ExecutionState::Running && state != ExecutionState::Finished {
            return Err(CheckpointException::new_with_message(
                format!(
                    "task {} of job {} is in {} state instead of RUNNING or FINISHED. \
                     Aborting checkpoint.",
                    task_name_with_subtask_index(task),
                    job_id,
                    state
                ),
                CheckpointFailureReason::NotAllRequiredTasksRunning,
            ));
        }
    }

    // Flink's checkTasksStarted(result.getTasksToWaitFor()): every task the
    // checkpoint waits for must be RUNNING; FINISHED is not enough.
    for task in &all_tasks {
        if task.state() != ExecutionState::Running {
            return Err(CheckpointException::new_with_message(
                format!(
                    "Checkpoint triggering task {} of job {} is not being executed at the \
                     moment. Aborting checkpoint.",
                    task_name_with_subtask_index(task),
                    job_id
                ),
                CheckpointFailureReason::NotAllRequiredTasksRunning,
            ));
        }
    }

    Ok(DefaultCheckpointPlan {
        tasks_to_trigger: source_tasks,
        tasks_to_wait_for: all_tasks.clone(),
        tasks_to_commit: all_tasks,
    })
}

fn task_name_with_subtask_index(task: &Arc<dyn CheckpointTask>) -> String {
    format!(
        "{} ({}/{})",
        task.job_vertex().name(),
        task.parallel_subtask_index(),
        task.total_number_of_parallel_subtasks()
    )
}
