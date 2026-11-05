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
// checkpoint/DefaultCheckpointPlanCalculatorTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// The after-tasks-finish cases are deferred with FLIP-147; the all-running
// graph cases and the not-running rejection are ported.

use koral_runtime::checkpoint::{
    CheckpointJobVertex, CheckpointPlan, CheckpointPlanCalculator, CheckpointPlanCalculatorContext,
    CheckpointTask, DefaultCheckpointPlanCalculator, JobManagerTaskRestore,
};
use koral_runtime::concurrent::{CompletableFuture, FutureError};
use koral_runtime::coordination::{ExecutionAttemptId, JobId};
use koral_runtime::executor_notifier::Executor;
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use koral_runtime::test_utils::TestExecutor;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct TestVertex {
    id: JobVertexId,
    name: String,
    input: bool,
    tasks: Mutex<Vec<Arc<TestTask>>>,
}

impl CheckpointJobVertex for TestVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn operator_ids(&self) -> Vec<OperatorId> {
        Vec::new()
    }

    fn is_input_vertex(&self) -> bool {
        self.input
    }

    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
        self.tasks
            .lock()
            .unwrap()
            .iter()
            .map(|task| Arc::clone(task) as Arc<dyn CheckpointTask>)
            .collect()
    }
}

static NEXT_ATTEMPT: AtomicUsize = AtomicUsize::new(0);

struct TestTask {
    attempt_id: ExecutionAttemptId,
    vertex: Arc<TestVertex>,
    subtask_index: usize,
    parallelism: usize,
    state: ExecutionState,
}

impl CheckpointTask for TestTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        self.attempt_id
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::clone(&self.vertex) as Arc<dyn CheckpointJobVertex>
    }

    fn parallel_subtask_index(&self) -> usize {
        self.subtask_index
    }

    fn total_number_of_parallel_subtasks(&self) -> usize {
        self.parallelism
    }

    fn max_parallelism(&self) -> i32 {
        128
    }

    fn state(&self) -> ExecutionState {
        self.state
    }

    fn trigger_checkpoint(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
    ) -> koral_runtime::concurrent::CompletableFuture<()> {
        koral_runtime::concurrent::CompletableFuture::completed(())
    }

    fn set_initial_state(&self, _restore: JobManagerTaskRestore) {}

    fn notify_checkpoint_complete(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
        _last_subsumed_checkpoint_id: i64,
    ) {
    }
}

struct PanickingTask;

impl CheckpointTask for PanickingTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        ExecutionAttemptId::new(0, 0)
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(TestVertex {
            id: JobVertexId::new_random(),
            name: "panic".to_owned(),
            input: true,
            tasks: Mutex::new(Vec::new()),
        })
    }

    fn parallel_subtask_index(&self) -> usize {
        0
    }

    fn total_number_of_parallel_subtasks(&self) -> usize {
        1
    }

    fn max_parallelism(&self) -> i32 {
        128
    }

    fn state(&self) -> ExecutionState {
        panic!("state panic")
    }

    fn trigger_checkpoint(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
    ) -> koral_runtime::concurrent::CompletableFuture<()> {
        koral_runtime::concurrent::CompletableFuture::completed(())
    }

    fn set_initial_state(&self, _restore: JobManagerTaskRestore) {}

    fn notify_checkpoint_complete(
        &self,
        _checkpoint_id: i64,
        _timestamp: i64,
        _last_subsumed_checkpoint_id: i64,
    ) {
    }
}

struct TestContext {
    executor: Arc<TestExecutor>,
    has_finished: AtomicBool,
}

impl CheckpointPlanCalculatorContext for TestContext {
    fn main_executor(&self) -> Arc<dyn Executor> {
        Arc::clone(&self.executor) as Arc<dyn Executor>
    }

    fn has_finished_tasks(&self) -> bool {
        self.has_finished.load(Ordering::SeqCst)
    }
}

fn vertex(name: &str, input: bool, states: &[ExecutionState]) -> Arc<TestVertex> {
    let vertex = Arc::new(TestVertex {
        id: JobVertexId::new_random(),
        name: name.to_owned(),
        input,
        tasks: Mutex::new(Vec::new()),
    });
    let mut tasks = Vec::new();
    for (index, state) in states.iter().copied().enumerate() {
        tasks.push(Arc::new(TestTask {
            attempt_id: ExecutionAttemptId::new(index, NEXT_ATTEMPT.fetch_add(1, Ordering::SeqCst)),
            vertex: Arc::clone(&vertex),
            subtask_index: index,
            parallelism: states.len(),
            state,
        }));
    }
    *vertex.tasks.lock().unwrap() = tasks;
    vertex
}

fn running_vertex(name: &str, input: bool, parallelism: usize) -> Arc<TestVertex> {
    vertex(name, input, &vec![ExecutionState::Running; parallelism])
}

fn plan_for(
    vertices: Vec<Arc<dyn CheckpointJobVertex>>,
) -> (
    CompletableFuture<Arc<dyn CheckpointPlan>>,
    Arc<TestExecutor>,
) {
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(TestContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(false),
    });
    let calculator = DefaultCheckpointPlanCalculator::new(JobId::new(1), context, vertices);
    (calculator.calculate_checkpoint_plan(), executor)
}

fn resolve(
    future: CompletableFuture<Arc<dyn CheckpointPlan>>,
    executor: &TestExecutor,
) -> Arc<dyn CheckpointPlan> {
    assert!(!future.is_done(), "the plan is calculated on the executor");
    executor.run_all();
    future
        .get_timeout(Duration::from_secs(1))
        .expect("the plan resolves")
}

#[test]
fn an_all_running_graph_triggers_only_the_sources() {
    let source_a = running_vertex("source-a", true, 3);
    let source_b = running_vertex("source-b", true, 4);
    let middle = running_vertex("middle", false, 2);
    let sink = running_vertex("sink", false, 1);
    let (future, executor) = plan_for(vec![
        Arc::clone(&source_a) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&source_b) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&middle) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&sink) as Arc<dyn CheckpointJobVertex>,
    ]);
    let plan = resolve(future, &executor);
    assert_eq!(plan.tasks_to_trigger().len(), 7);
    assert_eq!(plan.tasks_to_wait_for().len(), 10);
    assert_eq!(plan.tasks_to_commit().len(), 10);
    let mut trigger_attempts: Vec<_> = plan
        .tasks_to_trigger()
        .iter()
        .map(|task| task.attempt_id())
        .collect();
    trigger_attempts.sort();
    let mut source_attempts: Vec<_> = source_a
        .task_vertices()
        .iter()
        .chain(source_b.task_vertices().iter())
        .map(|task| task.attempt_id())
        .collect();
    source_attempts.sort();
    assert_eq!(trigger_attempts, source_attempts);
    for task in middle
        .task_vertices()
        .iter()
        .chain(sink.task_vertices().iter())
    {
        assert!(!trigger_attempts.contains(&task.attempt_id()));
    }
}

#[test]
fn multiple_inputs_trigger_every_source() {
    let source_a = running_vertex("source-a", true, 2);
    let source_b = running_vertex("source-b", true, 1);
    let source_c = running_vertex("source-c", true, 3);
    let sink = running_vertex("sink", false, 2);
    let (future, executor) = plan_for(vec![
        Arc::clone(&source_a) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&source_b) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&source_c) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&sink) as Arc<dyn CheckpointJobVertex>,
    ]);
    let plan = resolve(future, &executor);
    assert_eq!(plan.tasks_to_trigger().len(), 6);
    assert_eq!(plan.tasks_to_wait_for().len(), 8);
    assert_eq!(plan.tasks_to_commit().len(), 8);
}

#[test]
fn multiple_levels_trigger_only_the_input_level() {
    let source_a = running_vertex("source-a", true, 4);
    let source_b = running_vertex("source-b", true, 2);
    let middle_a = running_vertex("middle-a", false, 2);
    let middle_b = running_vertex("middle-b", false, 2);
    let sink = running_vertex("sink", false, 1);
    let (future, executor) = plan_for(vec![
        Arc::clone(&source_a) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&source_b) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&middle_a) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&middle_b) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&sink) as Arc<dyn CheckpointJobVertex>,
    ]);
    let plan = resolve(future, &executor);
    assert_eq!(plan.tasks_to_trigger().len(), 6);
    assert_eq!(plan.tasks_to_wait_for().len(), 11);
    assert_eq!(plan.tasks_to_commit().len(), 11);
}

fn failure_reason(error: &FutureError) -> koral_runtime::checkpoint::CheckpointFailureReason {
    match error {
        FutureError::CheckpointFailure(error) => error.checkpoint_failure_reason(),
        other => panic!("expected a typed checkpoint failure, got {other:?}"),
    }
}

fn assert_not_running_rejected(input: bool, state: ExecutionState) {
    let vertex = vertex("task", input, &[ExecutionState::Running, state]);
    let (future, executor) = plan_for(vec![vertex as Arc<dyn CheckpointJobVertex>]);
    executor.run_all();
    let error = match future.get_timeout(Duration::from_secs(1)) {
        Ok(_) => panic!("the plan must fail"),
        Err(error) => error,
    };
    assert_eq!(
        failure_reason(&error),
        koral_runtime::checkpoint::CheckpointFailureReason::NotAllRequiredTasksRunning
    );
    let text = error.to_string();
    if state == ExecutionState::Finished {
        assert!(text.contains(
            "Checkpoint triggering task task (1/2) of job 00000000000000000000000000000001 is not being executed at the moment. Aborting checkpoint."
        ));
    } else {
        assert!(text.contains(&format!(
            "is in {state} state instead of RUNNING or FINISHED. Aborting checkpoint."
        )));
    }
    assert!(text.contains("Failure reason: Not all required tasks are currently running."));
}

#[test]
fn a_non_running_task_fails_the_plan_for_every_vertex_kind() {
    for input in [true, false] {
        for state in [
            ExecutionState::Created,
            ExecutionState::Failed,
            ExecutionState::Canceled,
            ExecutionState::Canceling,
            ExecutionState::Finished,
        ] {
            assert_not_running_rejected(input, state);
        }
    }
}

#[test]
fn a_finished_task_fails_the_plan_when_after_finish_checkpointing_is_disabled() {
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(TestContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(true),
    });
    let vertex = running_vertex("source", true, 1);
    let calculator = DefaultCheckpointPlanCalculator::new(
        JobId::new(1),
        context,
        vec![vertex as Arc<dyn CheckpointJobVertex>],
    );
    let future = calculator.calculate_checkpoint_plan();
    executor.run_all();
    let error = match future.get_timeout(Duration::from_secs(1)) {
        Ok(_) => panic!("the plan must fail"),
        Err(error) => error,
    };
    assert_eq!(
        failure_reason(&error),
        koral_runtime::checkpoint::CheckpointFailureReason::NotAllRequiredTasksRunning
    );
    assert!(error.to_string().contains(
        "Some tasks of the job have already finished and checkpointing with finished tasks is not enabled."
    ));
}

struct PanicVertex;

impl CheckpointJobVertex for PanicVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        JobVertexId::new_random()
    }

    fn name(&self) -> &str {
        "panic"
    }

    fn operator_ids(&self) -> Vec<OperatorId> {
        Vec::new()
    }

    fn is_input_vertex(&self) -> bool {
        true
    }

    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
        vec![Arc::new(PanickingTask)]
    }
}

#[test]
fn a_panicking_plan_calculation_fails_the_future() {
    let (future, executor) = plan_for(vec![Arc::new(PanicVertex) as Arc<dyn CheckpointJobVertex>]);
    executor.run_all();
    let error = match future.get_timeout(Duration::from_secs(1)) {
        Ok(_) => panic!("the plan must fail"),
        Err(error) => error,
    };
    assert_eq!(error.to_string(), "state panic");
}

#[test]
fn the_calculator_rereads_current_attempts_on_every_calculation() {
    let vertex = running_vertex("source", true, 1);
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(TestContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(false),
    });
    let calculator = DefaultCheckpointPlanCalculator::new(
        JobId::new(1),
        context,
        vec![Arc::clone(&vertex) as Arc<dyn CheckpointJobVertex>],
    );

    let first = calculator.calculate_checkpoint_plan();
    executor.run_all();
    let first_attempt = first
        .get_timeout(Duration::from_secs(1))
        .unwrap()
        .tasks_to_trigger()[0]
        .attempt_id();

    let replacement_attempt =
        ExecutionAttemptId::new(0, NEXT_ATTEMPT.fetch_add(1, Ordering::SeqCst));
    let replacement = Arc::new(TestTask {
        attempt_id: replacement_attempt,
        vertex: Arc::clone(&vertex),
        subtask_index: 0,
        parallelism: 1,
        state: ExecutionState::Running,
    });
    *vertex.tasks.lock().unwrap() = vec![replacement];

    let second = calculator.calculate_checkpoint_plan();
    executor.run_all();
    let second_attempt = second
        .get_timeout(Duration::from_secs(1))
        .unwrap()
        .tasks_to_trigger()[0]
        .attempt_id();
    assert_ne!(first_attempt, second_attempt);
    assert_eq!(second_attempt, replacement_attempt);
}

#[test]
fn the_allow_after_finish_flag_is_the_deferred_seam() {
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(TestContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(true),
    });
    let vertex = running_vertex("source", true, 1);
    let calculator =
        DefaultCheckpointPlanCalculator::new_with_allow_checkpoints_after_tasks_finished(
            JobId::new(1),
            context,
            vec![vertex as Arc<dyn CheckpointJobVertex>],
            true,
        );
    let future = calculator.calculate_checkpoint_plan();
    executor.run_all();
    let plan = future
        .get_timeout(Duration::from_secs(1))
        .expect("the flag skips the not-enabled gate");
    assert_eq!(plan.tasks_to_trigger().len(), 1);
}
