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

//! Flink's default checkpoint-plan calculator, for the all-tasks-running case
//! and the FLIP-147 after-tasks-finish case.
//!
//! The calculator keeps the vertices and reads their current attempts on every
//! calculation, as Flink does, so a failover between two plans is observed.
//! Flink's "task has no current execution" check has no representation in the
//! narrow task trait; a caller that has no attempt simply does not return a
//! task for that vertex.
//!
//! Flink tracks running status per job vertex with a `BitSet` and compares
//! `cardinality() == size()`. `BitSet.size()` is the backing array's bit capacity
//! rounded up to a multiple of 64, so that comparison matches only a parallelism
//! that is a multiple of 64; this port tracks the status in a `Vec<bool>` and
//! reproduces the capacity with `next_multiple_of(64)`. A false result only makes
//! the per-task precedent check run, which finds the same triggered set.

use crate::checkpoint::operator_state::{
    FullyFinishedOperatorStateError, OperatorState, OperatorSubtaskState,
};
use crate::checkpoint::plan::{
    CheckpointJobVertex, CheckpointPlan, CheckpointPlanCalculator, CheckpointPlanCalculatorContext,
    CheckpointTask, FinishedTaskStateProvider,
};
use crate::checkpoint::value::{CheckpointException, CheckpointFailureReason};
use crate::concurrent::CompletableFuture;
use crate::coordination::JobId;
use crate::graph::OperatorIdPair;
use crate::jobgraph::{DistributionPattern, ExecutionState, JobEdge, JobVertexId, OperatorId};
use std::collections::HashMap;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};

/// Flink `DefaultCheckpointPlan` for the in-scope fields.
pub struct DefaultCheckpointPlan {
    tasks_to_trigger: Vec<Arc<dyn CheckpointTask>>,
    tasks_to_wait_for: Vec<Arc<dyn CheckpointTask>>,
    tasks_to_commit: Vec<Arc<dyn CheckpointTask>>,
    finished_tasks: Vec<Arc<dyn CheckpointTask>>,
    may_have_finished_tasks: bool,
    fully_finished_or_finished_on_restore_vertices:
        Mutex<HashMap<JobVertexId, Arc<dyn CheckpointJobVertex>>>,
}

impl DefaultCheckpointPlan {
    fn new(
        tasks_to_trigger: Vec<Arc<dyn CheckpointTask>>,
        tasks_to_wait_for: Vec<Arc<dyn CheckpointTask>>,
        tasks_to_commit: Vec<Arc<dyn CheckpointTask>>,
        finished_tasks: Vec<Arc<dyn CheckpointTask>>,
        fully_finished_job_vertex: Vec<Arc<dyn CheckpointJobVertex>>,
        may_have_finished_tasks: bool,
    ) -> Self {
        let mut vertices = HashMap::new();
        for vertex in fully_finished_job_vertex {
            vertices.entry(vertex.job_vertex_id()).or_insert(vertex);
        }
        Self {
            tasks_to_trigger,
            tasks_to_wait_for,
            tasks_to_commit,
            finished_tasks,
            may_have_finished_tasks,
            fully_finished_or_finished_on_restore_vertices: Mutex::new(vertices),
        }
    }

    /// Flink's `fulfillFullyFinishedOrFinishedOnRestoreOperatorStates`. Takes
    /// a snapshot of the reported vertices and releases the lock before
    /// calling into them or failing the `checkState` precondition below, so
    /// a failure here cannot poison the mutex for later calls on this plan.
    fn fulfill_fully_finished_or_finished_on_restore_operator_states(
        &self,
        operator_states: &mut HashMap<OperatorId, OperatorState>,
    ) -> Result<(), FullyFinishedOperatorStateError> {
        let vertices: Vec<Arc<dyn CheckpointJobVertex>> = self
            .fully_finished_or_finished_on_restore_vertices
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        for vertex in &vertices {
            let tasks = vertex.task_vertices();
            let parallelism = tasks.len();
            let max_parallelism = tasks
                .first()
                .expect("a job vertex reported fully finished has at least one task")
                .max_parallelism();
            for operator_id in vertex
                .operator_ids()
                .iter()
                .map(OperatorIdPair::generated_operator_id)
            {
                if let Some(existing) = operator_states.get(&operator_id)
                    && existing.has_subtask_states()
                {
                    return Err(FullyFinishedOperatorStateError::new(
                        "There should be no states or only coordinator state reported for \
                         fully finished operators",
                    ));
                }
                operator_states.insert(
                    operator_id,
                    OperatorState::new_fully_finished(operator_id, parallelism, max_parallelism),
                );
            }
        }
        Ok(())
    }

    /// Flink's `fulfillSubtaskStateForPartiallyFinishedOperators`.
    fn fulfill_subtask_state_for_partially_finished_operators(
        &self,
        operator_states: &mut HashMap<OperatorId, OperatorState>,
    ) -> Result<(), FullyFinishedOperatorStateError> {
        for finished_task in &self.finished_tasks {
            let vertex = finished_task.job_vertex();
            let tasks = vertex.task_vertices();
            let parallelism = tasks.len();
            let max_parallelism = tasks
                .first()
                .expect("a job vertex with a finished task has at least one task")
                .max_parallelism();
            for operator_id in vertex
                .operator_ids()
                .iter()
                .map(OperatorIdPair::generated_operator_id)
            {
                if operator_states
                    .get(&operator_id)
                    .is_some_and(OperatorState::is_fully_finished)
                {
                    continue;
                }
                let operator_state = operator_states.entry(operator_id).or_insert_with(|| {
                    OperatorState::new(operator_id, parallelism, max_parallelism)
                });
                operator_state.put_state(
                    finished_task.parallel_subtask_index(),
                    OperatorSubtaskState::finished(),
                )?;
            }
        }
        Ok(())
    }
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

    fn finished_tasks(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.finished_tasks.clone()
    }

    fn fully_finished_job_vertex(&self) -> Vec<Arc<dyn CheckpointJobVertex>> {
        self.fully_finished_or_finished_on_restore_vertices
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect()
    }

    fn may_have_finished_tasks(&self) -> bool {
        self.may_have_finished_tasks
    }
}

impl FinishedTaskStateProvider for DefaultCheckpointPlan {
    fn report_task_finished_on_restore(&self, task: Arc<dyn CheckpointTask>) {
        let vertex = task.job_vertex();
        // Bind the id before locking: a trait callback must not run while
        // the guard is held (see `fulfill_fully_finished_or_finished_on_restore_operator_states`).
        let vertex_id = vertex.job_vertex_id();
        self.fully_finished_or_finished_on_restore_vertices
            .lock()
            .unwrap()
            .entry(vertex_id)
            .or_insert(vertex);
    }

    // `report_task_has_finished_operators` keeps the trait's no-op default:
    // Flink uses it only to detect a partially operator-finished vertex using
    // UnionListState, and that check is deferred with union list state (see
    // `docs/flink-port.md`), so there is nothing yet to accumulate the count
    // for.

    fn fulfill_finished_task_status(
        &self,
        operator_states: &mut HashMap<OperatorId, OperatorState>,
    ) -> Result<(), FullyFinishedOperatorStateError> {
        if !self.may_have_finished_tasks {
            return Ok(());
        }
        // Flink also checks here that no partially (operator-)finished vertex
        // used UnionListState; union list state is deferred (see
        // `docs/flink-port.md`), so that check has no Koral equivalent yet.
        self.fulfill_fully_finished_or_finished_on_restore_operator_states(operator_states)?;
        self.fulfill_subtask_state_for_partially_finished_operators(operator_states)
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

    /// Flink's `allowCheckpointsAfterTasksFinished` constructor argument:
    /// when set, a checkpoint may be planned after some tasks have finished.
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

/// Flink `DefaultCheckpointPlanCalculator::calculateCheckpointPlan`'s body.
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
    for job_vertex in job_vertices {
        all_tasks.extend(job_vertex.task_vertices());
    }

    // Flink's `checkAllTasksRunningOrFinished`.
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

    let plan = if has_finished_tasks {
        calculate_after_tasks_finished(job_vertices, allow_checkpoints_after_tasks_finished)
    } else {
        calculate_with_all_tasks_running(
            job_vertices,
            all_tasks,
            allow_checkpoints_after_tasks_finished,
        )
    };

    // Flink's `checkTasksStarted(result.getTasksToWaitFor())`: every task the
    // checkpoint waits for must be RUNNING; FINISHED is not enough.
    for task in &plan.tasks_to_wait_for {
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

    Ok(plan)
}

/// Flink `calculateWithAllTasksRunning`.
fn calculate_with_all_tasks_running(
    job_vertices: &[Arc<dyn CheckpointJobVertex>],
    all_tasks: Vec<Arc<dyn CheckpointTask>>,
    allow_checkpoints_after_tasks_finished: bool,
) -> DefaultCheckpointPlan {
    let mut source_tasks = Vec::new();
    for job_vertex in job_vertices {
        if job_vertex.is_input_vertex() {
            source_tasks.extend(job_vertex.task_vertices());
        }
    }

    DefaultCheckpointPlan::new(
        source_tasks,
        all_tasks.clone(),
        all_tasks,
        Vec::new(),
        Vec::new(),
        allow_checkpoints_after_tasks_finished,
    )
}

/// Flink `calculateAfterTasksFinished`: finds the running tasks that have no
/// running precedent task, to trigger the checkpoint on them instead of on
/// the (possibly now finished) sources.
fn calculate_after_tasks_finished(
    job_vertices: &[Arc<dyn CheckpointJobVertex>],
    allow_checkpoints_after_tasks_finished: bool,
) -> DefaultCheckpointPlan {
    let running_status_by_vertex = collect_task_running_status(job_vertices);

    let mut tasks_to_trigger = Vec::new();
    let mut tasks_to_wait_for = Vec::new();
    let mut tasks_to_commit = Vec::new();
    let mut finished_tasks = Vec::new();
    let mut fully_finished_job_vertex = Vec::new();

    for job_vertex in job_vertices {
        let tasks = job_vertex.task_vertices();
        let running_status = &running_status_by_vertex[&job_vertex.job_vertex_id()];

        if !running_status.iter().any(|&running| running) {
            fully_finished_job_vertex.push(Arc::clone(job_vertex));
            finished_tasks.extend(tasks);
            continue;
        }

        let prev_job_edges = job_vertex.inputs();
        // Optimization at the job-vertex level: whether any task of this
        // vertex could even be eligible for the "to trigger" set.
        let some_tasks_must_be_triggered =
            some_tasks_must_be_triggered(&running_status_by_vertex, &prev_job_edges);

        for task in &tasks {
            let index = task.parallel_subtask_index();
            if running_status[index] {
                tasks_to_wait_for.push(Arc::clone(task));
                tasks_to_commit.push(Arc::clone(task));

                if some_tasks_must_be_triggered
                    && !has_running_precedent_tasks(
                        index,
                        tasks.len(),
                        &prev_job_edges,
                        &running_status_by_vertex,
                    )
                {
                    tasks_to_trigger.push(Arc::clone(task));
                }
            } else {
                finished_tasks.push(Arc::clone(task));
            }
        }
    }

    DefaultCheckpointPlan::new(
        tasks_to_trigger,
        tasks_to_wait_for,
        tasks_to_commit,
        finished_tasks,
        fully_finished_job_vertex,
        allow_checkpoints_after_tasks_finished,
    )
}

/// Flink `collectTaskRunningStatus`, as a plain `Vec<bool>` per vertex instead
/// of a `BitSet` (see the module doc for why). Flink writes `runningTasks.set(i)`
/// by the task's array position within `getTaskVertices()` and later reads it
/// by `ExecutionVertex::getParallelSubtaskIndex()`; this port writes and reads
/// by `parallel_subtask_index()` in both places. The two agree here because
/// `CheckpointJobVertex::task_vertices()` returns one task per subtask in
/// subtask-index order, so a task's array position and its subtask index are
/// always the same value.
fn collect_task_running_status(
    job_vertices: &[Arc<dyn CheckpointJobVertex>],
) -> HashMap<JobVertexId, Vec<bool>> {
    let mut result = HashMap::new();
    for job_vertex in job_vertices {
        let tasks = job_vertex.task_vertices();
        let mut running = vec![false; tasks.len()];
        for task in &tasks {
            match task.state() {
                ExecutionState::Running => running[task.parallel_subtask_index()] = true,
                ExecutionState::Finished => {}
                // Every other state was already rejected by the preceding
                // `checkAllTasksRunningOrFinished` loop in `calculate`.
                other => panic!("Task {:?} is {other}, not FINISHED", task.attempt_id()),
            }
        }
        result.insert(job_vertex.job_vertex_id(), running);
    }
    result
}

/// Flink `someTasksMustBeTriggered`.
fn some_tasks_must_be_triggered(
    running_status_by_vertex: &HashMap<JobVertexId, Vec<bool>>,
    prev_job_edges: &[JobEdge],
) -> bool {
    for edge in prev_job_edges {
        let upstream_running = running_status_by_vertex
            .get(&edge.source_job_vertex_id())
            .expect("an edge's source vertex is one of the calculator's job vertices");
        if has_active_upstream_vertex(edge.distribution_pattern(), upstream_running) {
            return false;
        }
    }
    true
}

/// Flink `hasActiveUpstreamVertex`. For a pointwise edge Flink compares
/// `BitSet.cardinality()` with `BitSet.size()`, the capacity of the backing 64-bit
/// words, so the comparison is reproduced with that capacity.
fn has_active_upstream_vertex(
    distribution: DistributionPattern,
    upstream_running: &[bool],
) -> bool {
    let cardinality = upstream_running.iter().filter(|&&running| running).count();
    match distribution {
        DistributionPattern::AllToAll => cardinality > 0,
        DistributionPattern::Pointwise => {
            cardinality == upstream_running.len().next_multiple_of(64)
        }
    }
}

/// Flink `hasRunningPrecedentTasks`. Flink walks
/// `ExecutionVertex::getConsumedPartitionGroup` to the producing result
/// partitions and reads their producer's running state; this port derives
/// the same producer subtask range directly from the producer and consumer
/// parallelism with `pointwise_producer_range`, which is equivalent for a
/// pointwise edge and needs no partition-group bookkeeping.
fn has_running_precedent_tasks(
    consumer_index: usize,
    consumer_parallelism: usize,
    prev_job_edges: &[JobEdge],
    running_status_by_vertex: &HashMap<JobVertexId, Vec<bool>>,
) -> bool {
    for edge in prev_job_edges {
        if edge.distribution_pattern() != DistributionPattern::Pointwise {
            continue;
        }
        let producer_running = running_status_by_vertex
            .get(&edge.source_job_vertex_id())
            .expect("an edge's source vertex is one of the calculator's job vertices");
        let range =
            pointwise_producer_range(producer_running.len(), consumer_parallelism, consumer_index);
        if producer_running[range].iter().any(|&running| running) {
            return true;
        }
    }
    false
}

/// The producer-side half of Flink's
/// `VertexInputInfoComputationUtils::computeVertexInputInfoForPointwise`: the
/// contiguous range of producer subtask indices connected to one consumer
/// subtask index of a `POINTWISE` edge.
fn pointwise_producer_range(
    producer_parallelism: usize,
    consumer_parallelism: usize,
    consumer_index: usize,
) -> Range<usize> {
    if producer_parallelism >= consumer_parallelism {
        let start = consumer_index * producer_parallelism / consumer_parallelism;
        let end = (consumer_index + 1) * producer_parallelism / consumer_parallelism;
        start..end
    } else {
        let producer_index = consumer_index * producer_parallelism / consumer_parallelism;
        producer_index..(producer_index + 1)
    }
}

fn task_name_with_subtask_index(task: &Arc<dyn CheckpointTask>) -> String {
    format!(
        "{} ({}/{})",
        task.job_vertex().name(),
        task.parallel_subtask_index(),
        task.total_number_of_parallel_subtasks()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Flink compares `BitSet.cardinality()` with `BitSet.size()`, whose capacity is a
    /// whole number of 64-bit words, so "every task of a pointwise upstream vertex is
    /// running" holds only when the parallelism is a multiple of 64.
    #[test]
    fn a_pointwise_upstream_counts_as_active_only_at_a_whole_bit_set_word() {
        for parallelism in [0usize, 64, 128] {
            assert!(
                has_active_upstream_vertex(
                    DistributionPattern::Pointwise,
                    &vec![true; parallelism]
                ),
                "parallelism {parallelism}"
            );
        }
        for parallelism in [1usize, 3, 63, 65, 100] {
            assert!(
                !has_active_upstream_vertex(
                    DistributionPattern::Pointwise,
                    &vec![true; parallelism]
                ),
                "parallelism {parallelism}"
            );
        }
        assert!(!has_active_upstream_vertex(
            DistributionPattern::Pointwise,
            &[true; 63]
                .iter()
                .chain(&[false])
                .copied()
                .collect::<Vec<_>>()
        ));
    }

    #[test]
    fn an_all_to_all_upstream_is_active_when_any_task_runs() {
        assert!(has_active_upstream_vertex(
            DistributionPattern::AllToAll,
            &[false, true, false]
        ));
        assert!(!has_active_upstream_vertex(
            DistributionPattern::AllToAll,
            &[false; 3]
        ));
        assert!(!has_active_upstream_vertex(
            DistributionPattern::AllToAll,
            &[]
        ));
    }
}
