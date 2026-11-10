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
// checkpoint/{DefaultCheckpointPlanCalculatorTest,DefaultCheckpointPlanTest}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// `DefaultCheckpointPlanTest`'s union-list-state abort cases
// (`testAbortionIfPartiallyFinishedVertexUsedUnionListState`,
// `testAbortionIfPartiallyOperatorsFinishedVertexUsedUnionListState`) are
// skipped: union list state is deferred with that feature.

use koral_runtime::checkpoint::{
    CheckpointJobVertex, CheckpointPlan, CheckpointPlanCalculator, CheckpointPlanCalculatorContext,
    CheckpointTask, DefaultCheckpointPlanCalculator, JobManagerTaskRestore, OperatorState,
    OperatorSubtaskState,
};
use koral_runtime::concurrent::{CompletableFuture, FutureError};
use koral_runtime::coordination::{ExecutionAttemptId, JobId};
use koral_runtime::executor_notifier::Executor;
use koral_runtime::graph::OperatorIdPair;
use koral_runtime::jobgraph::{
    DistributionPattern, ExecutionState, JobEdge, JobVertexId, OperatorId,
};
use koral_runtime::state::{
    ByteStreamStateHandle, OperatorStatePartitions, OperatorStreamStateHandle,
};
use koral_runtime::test_utils::TestExecutor;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// A managed-operator-state handle carrying the given bytes, for tests that
/// only care about a subtask state's presence or identity, not its content.
fn operator_subtask_state(bytes: Vec<u8>) -> OperatorSubtaskState {
    OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(ByteStreamStateHandle::new("test", bytes)),
    ))))
}

/// A coordinator-state handle carrying the given bytes, for tests that only
/// care about a coordinator state's presence or identity, not its content.
fn coordinator_state_handle(bytes: Vec<u8>) -> Arc<ByteStreamStateHandle> {
    Arc::new(ByteStreamStateHandle::new("test", bytes))
}

struct TestVertex {
    id: JobVertexId,
    name: String,
    input: bool,
    tasks: Mutex<Vec<Arc<TestTask>>>,
    inputs: Mutex<Vec<JobEdge>>,
    operators: Mutex<Vec<OperatorId>>,
}

impl TestVertex {
    fn add_operator(&self, operator_id: OperatorId) {
        self.operators.lock().unwrap().push(operator_id);
    }
}

impl CheckpointJobVertex for TestVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        self.operators
            .lock()
            .unwrap()
            .clone()
            .into_iter()
            .map(OperatorIdPair::generated_id_only)
            .collect()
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

    fn inputs(&self) -> Vec<JobEdge> {
        self.inputs.lock().unwrap().clone()
    }
}

/// Flink's `connectNewDataSetAsInput`, restricted to the source vertex id and
/// distribution pattern `CheckpointJobVertex::inputs` carries.
fn connect(target: &Arc<TestVertex>, source: &Arc<TestVertex>, pattern: DistributionPattern) {
    target
        .inputs
        .lock()
        .unwrap()
        .push(JobEdge::new(source.id, pattern));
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
            inputs: Mutex::new(Vec::new()),
            operators: Mutex::new(Vec::new()),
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
        inputs: Mutex::new(Vec::new()),
        operators: Mutex::new(Vec::new()),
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
            "Checkpoint triggering task task (1/2) of job 00000000000000010000000000000000 is not being executed at the moment. Aborting checkpoint."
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

/// Flink `testPlanCalculationWhenOneTaskNotRunning`/`runWithNotRunningTask`:
/// the calculator is built with `allowCheckpointsAfterTasksFinished = true`,
/// and `hasFinishedTasks()` is false because `transitionState` does not bump
/// the job's finished-task counter. A `FINISHED` task must still fail
/// `checkTasksStarted` through the all-tasks-running branch; a calculator
/// that chose the after-finish branch whenever the flag is on (instead of
/// when `has_finished_tasks` is true) would wrongly drop that task from
/// `tasks_to_wait_for` and let the plan succeed.
fn assert_not_running_rejected_with_the_after_finish_flag_on(input: bool, state: ExecutionState) {
    let vertex = vertex("task", input, &[ExecutionState::Running, state]);
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(TestContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(false),
    });
    let calculator =
        DefaultCheckpointPlanCalculator::new_with_allow_checkpoints_after_tasks_finished(
            JobId::new(1),
            context,
            vec![vertex as Arc<dyn CheckpointJobVertex>],
            true,
        );
    let future = calculator.calculate_checkpoint_plan();
    executor.run_all();
    let error = match future.get_timeout(Duration::from_secs(1)) {
        Ok(_) => panic!("the plan must fail even with the after-finish flag on"),
        Err(error) => error,
    };
    assert_eq!(
        failure_reason(&error),
        koral_runtime::checkpoint::CheckpointFailureReason::NotAllRequiredTasksRunning
    );
    let text = error.to_string();
    if state == ExecutionState::Finished {
        assert!(text.contains(
            "Checkpoint triggering task task (1/2) of job 00000000000000010000000000000000 is not being executed at the moment. Aborting checkpoint."
        ));
    } else {
        assert!(text.contains(&format!(
            "is in {state} state instead of RUNNING or FINISHED. Aborting checkpoint."
        )));
    }
    assert!(text.contains("Failure reason: Not all required tasks are currently running."));
}

#[test]
fn a_non_running_task_fails_the_plan_for_every_vertex_kind_with_the_after_finish_flag_on() {
    for input in [true, false] {
        for state in [
            ExecutionState::Created,
            ExecutionState::Failed,
            ExecutionState::Canceled,
            ExecutionState::Canceling,
            ExecutionState::Finished,
        ] {
            assert_not_running_rejected_with_the_after_finish_flag_on(input, state);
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

    fn operator_ids(&self) -> Vec<OperatorIdPair> {
        Vec::new()
            .into_iter()
            .map(OperatorIdPair::generated_id_only)
            .collect()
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
fn the_allow_after_finish_flag_lets_a_running_task_be_triggered_despite_finished_tasks() {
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

// ------------------------- Declarative after-tasks-finish tests ----------
//
// Flink `DefaultCheckpointPlanCalculatorTest`'s declarative framework
// (`VertexDeclaration`/`EdgeDeclaration`/`TaskDeclaration`/`runSingleTest`),
// ported as `VertexSpec`/`EdgeSpec`/`TaskSpec`/`run_single_test`.

struct VertexSpec {
    parallelism: usize,
    finished_subtask_indices: HashSet<usize>,
}

impl VertexSpec {
    fn new(parallelism: usize, finished_subtask_indices: impl IntoIterator<Item = usize>) -> Self {
        Self {
            parallelism,
            finished_subtask_indices: finished_subtask_indices.into_iter().collect(),
        }
    }
}

struct EdgeSpec {
    source: usize,
    target: usize,
    pattern: DistributionPattern,
}

impl EdgeSpec {
    const fn new(source: usize, target: usize, pattern: DistributionPattern) -> Self {
        Self {
            source,
            target,
            pattern,
        }
    }
}

struct TaskSpec {
    vertex_index: usize,
    subtask_indices: HashSet<usize>,
}

impl TaskSpec {
    fn new(vertex_index: usize, subtask_indices: impl IntoIterator<Item = usize>) -> Self {
        Self {
            vertex_index,
            subtask_indices: subtask_indices.into_iter().collect(),
        }
    }
}

fn build_graph(vertex_specs: &[VertexSpec], edge_specs: &[EdgeSpec]) -> Vec<Arc<TestVertex>> {
    let mut has_incoming = vec![false; vertex_specs.len()];
    for edge in edge_specs {
        has_incoming[edge.target] = true;
    }
    let vertices: Vec<Arc<TestVertex>> = vertex_specs
        .iter()
        .enumerate()
        .map(|(index, spec)| {
            let states: Vec<ExecutionState> = (0..spec.parallelism)
                .map(|subtask| {
                    if spec.finished_subtask_indices.contains(&subtask) {
                        ExecutionState::Finished
                    } else {
                        ExecutionState::Running
                    }
                })
                .collect();
            vertex(&format!("vertex_{index}"), !has_incoming[index], &states)
        })
        .collect();
    for edge in edge_specs {
        connect(&vertices[edge.target], &vertices[edge.source], edge.pattern);
    }
    vertices
}

fn attempt_ids(tasks: &[Arc<dyn CheckpointTask>]) -> Vec<ExecutionAttemptId> {
    let mut ids: Vec<_> = tasks.iter().map(|task| task.attempt_id()).collect();
    ids.sort();
    ids
}

fn choose_attempts(vertices: &[Arc<TestVertex>], specs: &[TaskSpec]) -> Vec<ExecutionAttemptId> {
    let mut ids = Vec::new();
    for spec in specs {
        let tasks = vertices[spec.vertex_index].tasks.lock().unwrap();
        for &index in &spec.subtask_indices {
            ids.push(tasks[index].attempt_id());
        }
    }
    ids.sort();
    ids
}

/// Flink `runSingleTest`, with the single-argument overload's derived
/// `expectedFinishedTaskDeclarations` inlined.
fn run_single_test(
    vertex_specs: Vec<VertexSpec>,
    edge_specs: Vec<EdgeSpec>,
    expected_to_trigger: Vec<TaskSpec>,
) {
    let expected_finished: Vec<TaskSpec> = vertex_specs
        .iter()
        .enumerate()
        .map(|(index, spec)| TaskSpec::new(index, spec.finished_subtask_indices.iter().copied()))
        .collect();

    let vertices = build_graph(&vertex_specs, &edge_specs);

    let mut expected_running = Vec::new();
    let mut expected_fully_finished_vertex_indices = Vec::new();
    for finished in &expected_finished {
        let parallelism = vertex_specs[finished.vertex_index].parallelism;
        let running_indices: Vec<usize> = (0..parallelism)
            .filter(|index| !finished.subtask_indices.contains(index))
            .collect();
        if finished.subtask_indices.len() == parallelism {
            expected_fully_finished_vertex_indices.push(finished.vertex_index);
        }
        expected_running.push(TaskSpec::new(finished.vertex_index, running_indices));
    }

    let expected_running_attempts = choose_attempts(&vertices, &expected_running);
    let expected_finished_attempts = choose_attempts(&vertices, &expected_finished);
    let expected_trigger_attempts = choose_attempts(&vertices, &expected_to_trigger);
    let mut expected_fully_finished_ids: Vec<JobVertexId> = expected_fully_finished_vertex_indices
        .iter()
        .map(|&index| vertices[index].job_vertex_id())
        .collect();
    expected_fully_finished_ids.sort();

    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(TestContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(
            vertex_specs
                .iter()
                .any(|spec| !spec.finished_subtask_indices.is_empty()),
        ),
    });
    let calculator =
        DefaultCheckpointPlanCalculator::new_with_allow_checkpoints_after_tasks_finished(
            JobId::new(1),
            context,
            vertices
                .iter()
                .map(|vertex| Arc::clone(vertex) as Arc<dyn CheckpointJobVertex>)
                .collect(),
            true,
        );
    let plan = resolve(calculator.calculate_checkpoint_plan(), &executor);

    assert_eq!(
        attempt_ids(&plan.tasks_to_trigger()),
        expected_trigger_attempts,
        "the computed tasks to trigger is different from expected"
    );
    assert_eq!(
        attempt_ids(&plan.tasks_to_commit()),
        expected_running_attempts,
        "the computed running tasks is different from expected"
    );
    assert_eq!(
        attempt_ids(&plan.finished_tasks()),
        expected_finished_attempts,
        "the computed finished tasks is different from expected"
    );
    let mut fully_finished_ids: Vec<JobVertexId> = plan
        .fully_finished_job_vertex()
        .iter()
        .map(|vertex| vertex.job_vertex_id())
        .collect();
    fully_finished_ids.sort();
    assert_eq!(
        fully_finished_ids, expected_fully_finished_ids,
        "the computed fully finished JobVertex is different from expected"
    );
    assert_eq!(
        attempt_ids(&plan.tasks_to_wait_for()),
        expected_running_attempts,
        "the computed tasks to ack is different from expected"
    );
}

/// Flink `testComputeAllRunningGraph`.
#[test]
fn an_all_running_graph_with_edges_triggers_only_the_input_vertices() {
    run_single_test(
        vec![
            VertexSpec::new(3, []),
            VertexSpec::new(4, []),
            VertexSpec::new(5, []),
            VertexSpec::new(6, []),
        ],
        vec![
            EdgeSpec::new(0, 2, DistributionPattern::AllToAll),
            EdgeSpec::new(1, 2, DistributionPattern::Pointwise),
            EdgeSpec::new(2, 3, DistributionPattern::AllToAll),
        ],
        vec![TaskSpec::new(0, 0..3), TaskSpec::new(1, 0..4)],
    );
}

/// Flink `testAllToAllEdgeWithSomeSourcesFinished`.
#[test]
fn an_all_to_all_edge_with_some_sources_finished_triggers_the_remaining_source() {
    run_single_test(
        vec![VertexSpec::new(3, 0..2), VertexSpec::new(4, [])],
        vec![EdgeSpec::new(0, 1, DistributionPattern::AllToAll)],
        vec![TaskSpec::new(0, 2..3)],
    );
}

/// Flink `testOneToOneEdgeWithSomeSourcesFinished`.
#[test]
fn a_pointwise_edge_with_some_sources_finished_triggers_the_unblocked_targets() {
    run_single_test(
        vec![VertexSpec::new(4, 0..2), VertexSpec::new(4, [])],
        vec![EdgeSpec::new(0, 1, DistributionPattern::Pointwise)],
        vec![TaskSpec::new(0, 2..4), TaskSpec::new(1, 0..2)],
    );
}

/// Flink `testOneToOnEdgeWithSomeSourcesAndTargetsFinished`.
#[test]
fn a_pointwise_edge_with_sources_and_targets_finished_triggers_the_remaining_target() {
    run_single_test(
        vec![VertexSpec::new(4, 0..2), VertexSpec::new(4, [0])],
        vec![EdgeSpec::new(0, 1, DistributionPattern::Pointwise)],
        vec![TaskSpec::new(0, 2..4), TaskSpec::new(1, [1])],
    );
}

/// Flink `testComputeWithMultipleInputs`.
#[test]
fn multiple_inputs_trigger_the_unblocked_running_tasks() {
    run_single_test(
        vec![
            VertexSpec::new(3, 0..3),
            VertexSpec::new(5, [0, 2, 3]),
            VertexSpec::new(5, [2, 4]),
            VertexSpec::new(5, [2]),
        ],
        vec![
            EdgeSpec::new(0, 3, DistributionPattern::AllToAll),
            EdgeSpec::new(1, 3, DistributionPattern::Pointwise),
            EdgeSpec::new(2, 3, DistributionPattern::Pointwise),
        ],
        vec![TaskSpec::new(1, [1, 4]), TaskSpec::new(2, [0, 1, 3])],
    );
}

/// Flink `testComputeWithMultipleLevels`.
#[test]
fn multiple_levels_trigger_the_unblocked_running_tasks() {
    run_single_test(
        vec![
            VertexSpec::new(16, 0..4),
            VertexSpec::new(16, 0..16),
            VertexSpec::new(16, 0..2),
            VertexSpec::new(16, []),
            VertexSpec::new(16, []),
        ],
        vec![
            EdgeSpec::new(0, 2, DistributionPattern::Pointwise),
            EdgeSpec::new(0, 3, DistributionPattern::Pointwise),
            EdgeSpec::new(1, 2, DistributionPattern::AllToAll),
            EdgeSpec::new(1, 3, DistributionPattern::Pointwise),
            EdgeSpec::new(2, 4, DistributionPattern::Pointwise),
            EdgeSpec::new(3, 4, DistributionPattern::AllToAll),
        ],
        vec![
            TaskSpec::new(0, 4..16),
            TaskSpec::new(2, 2..4),
            TaskSpec::new(3, 0..4),
        ],
    );
}

// ------------------------- Pointwise producer-range coverage -------------
//
// Flink's own `DefaultCheckpointPlanCalculatorTest` only exercises pointwise
// edges with equal producer/consumer parallelism, where `pointwise_producer_range`'s
// two branches compute the same one-wide range either way. These four cases
// are not in Flink's test class; they cover `producer_parallelism > consumer_parallelism`
// (divisible and not) and `producer_parallelism < consumer_parallelism`
// (divisible and not), each with a mix of running and finished producers
// inside one consumer's range so a wrong range changes the trigger decision.

/// `producer_parallelism = 4`, `consumer_parallelism = 2` (divisible, `P > C`).
/// Consumer 0's range is producers `{0,1}` (0 finished, 1 running): a
/// one-wide range `{0}` would wrongly see no running precedent and trigger
/// consumer 0. Consumer 1's range is producers `{2,3}` (both finished): a
/// wrong range that includes a running producer would wrongly not trigger
/// consumer 1.
#[test]
fn a_pointwise_edge_with_divisible_excess_producer_parallelism_triggers_by_range() {
    run_single_test(
        vec![VertexSpec::new(4, [0, 2, 3]), VertexSpec::new(2, [])],
        vec![EdgeSpec::new(0, 1, DistributionPattern::Pointwise)],
        vec![TaskSpec::new(0, [1]), TaskSpec::new(1, [1])],
    );
}

/// `producer_parallelism = 5`, `consumer_parallelism = 3` (not divisible,
/// `P > C`). Producer ranges are `{0}`, `{1,2}` and `{3,4}`, of different
/// widths. Consumer 0's producer (0) runs; consumer 1's range mixes a
/// finished (1) and a running (2) producer; consumer 2's range is both
/// finished (3,4). Only consumer 2 has no running precedent.
#[test]
fn a_pointwise_edge_with_non_divisible_excess_producer_parallelism_triggers_by_range() {
    run_single_test(
        vec![VertexSpec::new(5, [1, 3, 4]), VertexSpec::new(3, [])],
        vec![EdgeSpec::new(0, 1, DistributionPattern::Pointwise)],
        vec![TaskSpec::new(0, [0, 2]), TaskSpec::new(1, [2])],
    );
}

/// `producer_parallelism = 2`, `consumer_parallelism = 4` (divisible,
/// `P < C`). Producer 0 feeds consumers `{0,1}` and is finished; producer 1
/// feeds consumers `{2,3}` and is running.
#[test]
fn a_pointwise_edge_with_divisible_deficient_producer_parallelism_triggers_by_range() {
    run_single_test(
        vec![VertexSpec::new(2, [0]), VertexSpec::new(4, [])],
        vec![EdgeSpec::new(0, 1, DistributionPattern::Pointwise)],
        vec![TaskSpec::new(0, [1]), TaskSpec::new(1, [0, 1])],
    );
}

/// `producer_parallelism = 3`, `consumer_parallelism = 5` (not divisible,
/// `P < C`). Producer 0 feeds consumers `{0,1}`, producer 1 feeds `{2,3}`,
/// producer 2 feeds `{4}`; only producer 2 is finished.
#[test]
fn a_pointwise_edge_with_non_divisible_deficient_producer_parallelism_triggers_by_range() {
    run_single_test(
        vec![VertexSpec::new(3, [2]), VertexSpec::new(5, [])],
        vec![EdgeSpec::new(0, 1, DistributionPattern::Pointwise)],
        vec![TaskSpec::new(0, [0, 1]), TaskSpec::new(1, [4])],
    );
}

/// `producer_parallelism = 7`, `consumer_parallelism = 3` (not divisible,
/// `P > C`): the correct ranges are `{0,1}`, `{2,3}` and `{4,5,6}`. Producer
/// 2 (the sole running producer) sits at the boundary between consumer 0's
/// and consumer 1's range: a `start` computed by rounding up instead of down
/// would exclude it from consumer 1's range (wrongly concluding no running
/// precedent there), and an `end` rounded up instead of down would include
/// it in consumer 0's range too (wrongly concluding a running precedent
/// there). Only a floor-rounded range for both ends gives the correct
/// trigger set.
#[test]
fn a_pointwise_edge_with_excess_producer_parallelism_distinguishes_floor_from_ceiling_ranges() {
    run_single_test(
        vec![
            VertexSpec::new(7, [0, 1, 3, 4, 5, 6]),
            VertexSpec::new(3, []),
        ],
        vec![EdgeSpec::new(0, 1, DistributionPattern::Pointwise)],
        vec![TaskSpec::new(0, [2]), TaskSpec::new(1, [0, 2])],
    );
}

/// Flink `testPlanAbortedWhenTaskIsFailingOverWhileOthersFinished`
/// (`@EnumSource(names = {"FAILED", "CANCELED", "CANCELING"})`).
#[test]
fn a_task_failing_over_while_others_finished_aborts_the_plan_for_every_failover_state() {
    for failover_state in [
        ExecutionState::Failed,
        ExecutionState::Canceled,
        ExecutionState::Canceling,
    ] {
        let v0 = vertex("vertex_0", true, &[ExecutionState::Finished]);
        let v1 = vertex("vertex_1", true, &[failover_state]);
        let executor = Arc::new(TestExecutor::new());
        let context = Arc::new(TestContext {
            executor: Arc::clone(&executor),
            has_finished: AtomicBool::new(true),
        });
        let calculator =
            DefaultCheckpointPlanCalculator::new_with_allow_checkpoints_after_tasks_finished(
                JobId::new(1),
                context,
                vec![
                    v0 as Arc<dyn CheckpointJobVertex>,
                    v1 as Arc<dyn CheckpointJobVertex>,
                ],
                true,
            );
        let future = calculator.calculate_checkpoint_plan();
        executor.run_all();
        let error = match future.get_timeout(Duration::from_secs(1)) {
            Ok(_) => panic!("the plan must fail for failover state {failover_state:?}"),
            Err(error) => error,
        };
        assert_eq!(
            failure_reason(&error),
            koral_runtime::checkpoint::CheckpointFailureReason::NotAllRequiredTasksRunning
        );
    }
}

// ------------------------- DefaultCheckpointPlan finished-state tests ----

fn plan_for_after_finish(
    vertices: Vec<Arc<dyn CheckpointJobVertex>>,
) -> (
    CompletableFuture<Arc<dyn CheckpointPlan>>,
    Arc<TestExecutor>,
) {
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(TestContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(true),
    });
    let calculator =
        DefaultCheckpointPlanCalculator::new_with_allow_checkpoints_after_tasks_finished(
            JobId::new(1),
            context,
            vertices,
            true,
        );
    (calculator.calculate_checkpoint_plan(), executor)
}

/// Flink `DefaultCheckpointPlanTest.testFulfillFinishedStates`.
#[test]
fn fulfilling_finished_task_status_marks_fully_finished_and_partially_finished_operators() {
    let fully_finished_operator = OperatorId::new(101);
    let finished_on_restore_operator = OperatorId::new(102);
    let partially_finished_operator = OperatorId::new(103);

    let fully_finished_vertex = vertex(
        "fully-finished",
        true,
        &[ExecutionState::Finished, ExecutionState::Finished],
    );
    fully_finished_vertex.add_operator(fully_finished_operator);
    let finished_on_restore_vertex = vertex(
        "finished-on-restore",
        true,
        &[ExecutionState::Running, ExecutionState::Running],
    );
    finished_on_restore_vertex.add_operator(finished_on_restore_operator);
    let partially_finished_vertex = vertex(
        "partially-finished",
        true,
        &[ExecutionState::Finished, ExecutionState::Running],
    );
    partially_finished_vertex.add_operator(partially_finished_operator);

    let (future, executor) = plan_for_after_finish(vec![
        Arc::clone(&fully_finished_vertex) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&finished_on_restore_vertex) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&partially_finished_vertex) as Arc<dyn CheckpointJobVertex>,
    ]);
    let plan = resolve(future, &executor);

    for task in finished_on_restore_vertex.task_vertices() {
        plan.report_task_finished_on_restore(task);
    }

    let mut operator_states: HashMap<OperatorId, OperatorState> = HashMap::new();
    plan.fulfill_finished_task_status(&mut operator_states)
        .expect("no union list state is involved");

    assert_eq!(operator_states.len(), 3);
    let fully_finished_state = &operator_states[&fully_finished_operator];
    assert!(fully_finished_state.is_fully_finished());
    assert_eq!(fully_finished_state.parallelism(), 2);
    assert_eq!(fully_finished_state.max_parallelism(), 128);
    let finished_on_restore_state = &operator_states[&finished_on_restore_operator];
    assert!(finished_on_restore_state.is_fully_finished());
    assert_eq!(finished_on_restore_state.parallelism(), 2);
    assert_eq!(finished_on_restore_state.max_parallelism(), 128);
    let partially_finished_state = &operator_states[&partially_finished_operator];
    assert!(!partially_finished_state.is_fully_finished());
    assert_eq!(partially_finished_state.parallelism(), 2);
    assert_eq!(partially_finished_state.max_parallelism(), 128);
    assert_eq!(partially_finished_state.number_collected_states(), 1);
    assert!(
        partially_finished_state
            .state(0)
            .expect("subtask 0 reported a finished state")
            .is_finished()
    );
    // Only the finished subtask (0) is recorded: recording the still-running
    // subtask (1) too would otherwise go unnoticed.
    assert!(partially_finished_state.state(1).is_none());
}

/// Flink `DefaultCheckpointPlanTest.testFulfillFinishedStates`'s
/// `reportTaskFinishedOnRestore` is a `putIfAbsent`: reporting the same task
/// twice must not change, replace or duplicate the recorded vertex.
#[test]
fn reporting_a_task_finished_on_restore_twice_is_idempotent() {
    let operator_id = OperatorId::new(106);
    let vertex = vertex(
        "finished-on-restore",
        true,
        &[ExecutionState::Running, ExecutionState::Running],
    );
    vertex.add_operator(operator_id);

    let (future, executor) = plan_for_after_finish(vec![
        running_vertex("other-running-source", true, 1) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&vertex) as Arc<dyn CheckpointJobVertex>,
    ]);
    let plan = resolve(future, &executor);

    let tasks = vertex.task_vertices();
    plan.report_task_finished_on_restore(Arc::clone(&tasks[0]));
    plan.report_task_finished_on_restore(Arc::clone(&tasks[0]));
    plan.report_task_finished_on_restore(Arc::clone(&tasks[1]));

    assert_eq!(plan.fully_finished_job_vertex().len(), 1);

    let mut operator_states: HashMap<OperatorId, OperatorState> = HashMap::new();
    plan.fulfill_finished_task_status(&mut operator_states)
        .expect("no union list state is involved");
    assert_eq!(operator_states.len(), 1);
    assert!(operator_states[&operator_id].is_fully_finished());
}

/// Flink `DefaultCheckpointPlanTest.testFulfillFullyFinishedStatesWithCoordinator`.
#[test]
fn fulfilling_finished_task_status_replaces_a_fully_finished_operators_coordinator_state() {
    let operator_id = OperatorId::new(104);
    let finished_vertex = vertex("finished", true, &[ExecutionState::Finished]);
    finished_vertex.add_operator(operator_id);

    let (future, executor) = plan_for_after_finish(vec![
        Arc::clone(&finished_vertex) as Arc<dyn CheckpointJobVertex>
    ]);
    let plan = resolve(future, &executor);

    let mut operator_states = HashMap::new();
    let mut operator_state = OperatorState::new(operator_id, 1, 256);
    operator_state
        .set_coordinator_state(Some(coordinator_state_handle(vec![9])))
        .unwrap();
    operator_states.insert(operator_id, operator_state);

    plan.fulfill_finished_task_status(&mut operator_states)
        .expect("no union list state is involved");
    assert_eq!(operator_states.len(), 1);
    let replaced_state = &operator_states[&operator_id];
    assert!(replaced_state.is_fully_finished());
    // The replacement `FullyFinishedOperatorState` carries no coordinator
    // state of its own; the previously set bytes must be dropped, not kept.
    assert!(replaced_state.coordinator_state().is_none());
}

/// A failed `checkState` precondition inside `fulfill_finished_task_status`
/// must not poison the plan's internal lock for later calls.
#[test]
fn a_failed_fulfill_precondition_does_not_poison_the_plan() {
    let operator_id = OperatorId::new(107);
    let finished_vertex = vertex("finished", true, &[ExecutionState::Finished]);
    finished_vertex.add_operator(operator_id);

    let (future, executor) = plan_for_after_finish(vec![
        Arc::clone(&finished_vertex) as Arc<dyn CheckpointJobVertex>
    ]);
    let plan = resolve(future, &executor);

    let mut operator_states = HashMap::new();
    let mut pre_existing_state = OperatorState::new(operator_id, 1, 256);
    pre_existing_state
        .put_state(0, operator_subtask_state(vec![1]))
        .unwrap();
    operator_states.insert(operator_id, pre_existing_state);

    let error = plan
        .fulfill_finished_task_status(&mut operator_states)
        .expect_err("a fully finished operator with reported subtask states must fail");
    assert_eq!(
        error.to_string(),
        "There should be no states or only coordinator state reported for fully finished \
         operators"
    );

    // The failed precondition must not poison the lock: later calls on the
    // same plan still work.
    assert_eq!(plan.fully_finished_job_vertex().len(), 1);
    plan.report_task_finished_on_restore(Arc::clone(&finished_vertex.task_vertices()[0]));
    assert_eq!(plan.fully_finished_job_vertex().len(), 1);
}

/// `fulfill_finished_task_status` on an all-tasks-running plan
/// (`may_have_finished_tasks = false`) is a no-op, matching Flink's early
/// return before the plan has any finished-task bookkeeping to fulfil.
#[test]
fn fulfilling_finished_task_status_on_an_all_running_plan_is_a_no_op() {
    let source = running_vertex("source", true, 1);
    source.add_operator(OperatorId::new(108));
    let (future, executor) = plan_for(vec![Arc::clone(&source) as Arc<dyn CheckpointJobVertex>]);
    let plan = resolve(future, &executor);

    assert!(!plan.may_have_finished_tasks());
    assert!(plan.finished_tasks().is_empty());
    assert!(plan.fully_finished_job_vertex().is_empty());

    let mut operator_states: HashMap<OperatorId, OperatorState> = HashMap::new();
    operator_states.insert(
        OperatorId::new(108),
        OperatorState::new(OperatorId::new(108), 1, 1),
    );
    plan.fulfill_finished_task_status(&mut operator_states)
        .expect("the early return never fails");
    // Untouched: the all-running plan has nothing to fulfil.
    assert_eq!(operator_states.len(), 1);
    assert!(!operator_states[&OperatorId::new(108)].is_fully_finished());
}

/// A flag-off plan that nonetheless has a vertex reported
/// finished-on-restore must still not fulfil anything, so the early return
/// on `!may_have_finished_tasks` is exercised with something to do if it
/// were dropped: without that early return this plan would insert a
/// `FullyFinishedOperatorState` and fail the `is_empty` assertion.
#[test]
fn fulfilling_finished_task_status_on_a_flag_off_plan_ignores_a_reported_vertex() {
    let source = running_vertex("source", true, 1);
    source.add_operator(OperatorId::new(109));
    let (future, executor) = plan_for(vec![Arc::clone(&source) as Arc<dyn CheckpointJobVertex>]);
    let plan = resolve(future, &executor);
    assert!(!plan.may_have_finished_tasks());

    plan.report_task_finished_on_restore(Arc::clone(&source.task_vertices()[0]));
    assert_eq!(plan.fully_finished_job_vertex().len(), 1);

    let mut operator_states: HashMap<OperatorId, OperatorState> = HashMap::new();
    plan.fulfill_finished_task_status(&mut operator_states)
        .expect("the early return never fails");
    assert!(operator_states.is_empty());
}

/// Hardcoding `may_have_finished_tasks = false` in
/// `calculate_with_all_tasks_running` would go unnoticed by every other test
/// in this file, since they all build their plan with the flag off. This
/// asserts the flag is carried through on the all-running branch too.
#[test]
fn an_all_running_plan_still_carries_the_after_finish_flag() {
    let source = running_vertex("source", true, 1);
    let executor = Arc::new(TestExecutor::new());
    let context = Arc::new(TestContext {
        executor: Arc::clone(&executor),
        has_finished: AtomicBool::new(false),
    });
    let calculator =
        DefaultCheckpointPlanCalculator::new_with_allow_checkpoints_after_tasks_finished(
            JobId::new(1),
            context,
            vec![source as Arc<dyn CheckpointJobVertex>],
            true,
        );
    let plan = resolve(calculator.calculate_checkpoint_plan(), &executor);
    assert!(plan.may_have_finished_tasks());
}

/// The all-running branch and the after-finish branch are distinguished
/// even on a graph where every task happens to be running, so a calculator
/// that always chose the after-finish branch (the two give the same trigger
/// set here) still fails this test on `finished_tasks`/`fully_finished_job_vertex`.
#[test]
fn an_all_running_plan_reports_no_finished_tasks_or_fully_finished_vertices() {
    let source_a = running_vertex("source-a", true, 3);
    let source_b = running_vertex("source-b", true, 4);
    let middle = running_vertex("middle", false, 2);
    let (future, executor) = plan_for(vec![
        Arc::clone(&source_a) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&source_b) as Arc<dyn CheckpointJobVertex>,
        Arc::clone(&middle) as Arc<dyn CheckpointJobVertex>,
    ]);
    let plan = resolve(future, &executor);

    assert!(!plan.may_have_finished_tasks());
    assert!(plan.finished_tasks().is_empty());
    assert!(plan.fully_finished_job_vertex().is_empty());
    assert_eq!(plan.tasks_to_wait_for().len(), 9);
    assert_eq!(plan.tasks_to_commit().len(), 9);
}

/// Flink keeps `FinishedTaskStateProvider` apart from `CheckpointPlan`: a provider can
/// be implemented alone, and its defaults change no operator state.
#[test]
fn a_finished_task_state_provider_stands_alone_with_no_op_defaults() {
    struct OnlyProvider;
    impl koral_runtime::checkpoint::FinishedTaskStateProvider for OnlyProvider {}

    let provider = OnlyProvider;
    let mut states = std::collections::HashMap::new();
    assert!(
        koral_runtime::checkpoint::FinishedTaskStateProvider::fulfill_finished_task_status(
            &provider,
            &mut states
        )
        .is_ok()
    );
    assert!(states.is_empty());
}
