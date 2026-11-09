//! The checkpoint coordinator's view of a job: one task, the operator chain
//! `source -> writer -> committer` at parallelism one.
//!
//! A task acknowledges one snapshot holding the state of every operator of the chain, so the
//! source position, the writer's state and the committer's committables are one cut.

use koral_runtime::checkpoint::{
    CheckpointJobVertex, CheckpointPlan, CheckpointPlanCalculator, CheckpointTask, FailJobCallback,
    FinishedTaskStateProvider, JobManagerTaskRestore,
};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::ExecutionAttemptId;
use koral_runtime::jobgraph::{ExecutionState, JobVertexId, OperatorId};
use std::sync::{Arc, Mutex};

pub const SOURCE_OPERATOR: OperatorId = OperatorId::new(1);
pub const WRITER_OPERATOR: OperatorId = OperatorId::new(2);
pub const COMMITTER_OPERATOR: OperatorId = OperatorId::new(3);
/// The projection operator between the source and the writer. It keeps no state, so it takes no
/// part in the checkpoint plan and its id is not one of the vertex's: the Calc operator that
/// replaces it is assigned its identity with the executable job graph.
pub const PROJECTION_OPERATOR: OperatorId = OperatorId::new(4);

/// What the checkpoint coordinator told the task.
#[derive(Default)]
pub struct TaskEvents {
    /// The last barrier the coordinator triggered, with its timestamp.
    pub last_triggered: Option<(i64, i64)>,
    /// Checkpoints the coordinator reported complete (durably stored), in order.
    pub completed: Vec<i64>,
    /// The state to restore, if the coordinator restored one.
    pub restored: Option<JobManagerTaskRestore>,
}

pub struct ChainTask {
    vertex: JobVertexId,
    events: Arc<Mutex<TaskEvents>>,
}

impl ChainTask {
    pub fn new() -> (Arc<Self>, Arc<Mutex<TaskEvents>>) {
        let events = Arc::new(Mutex::new(TaskEvents::default()));
        (
            Arc::new(Self {
                vertex: JobVertexId::new_random(),
                events: Arc::clone(&events),
            }),
            events,
        )
    }

    pub fn vertex(self: &Arc<Self>) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(ChainVertex {
            id: self.vertex,
            task: Arc::clone(self),
        })
    }
}

struct ChainVertex {
    id: JobVertexId,
    task: Arc<ChainTask>,
}

impl CheckpointJobVertex for ChainVertex {
    fn job_vertex_id(&self) -> JobVertexId {
        self.id
    }

    fn name(&self) -> &str {
        "job"
    }

    fn operator_ids(&self) -> Vec<OperatorId> {
        vec![SOURCE_OPERATOR, WRITER_OPERATOR, COMMITTER_OPERATOR]
    }

    fn is_input_vertex(&self) -> bool {
        true
    }

    fn task_vertices(&self) -> Vec<Arc<dyn CheckpointTask>> {
        vec![Arc::clone(&self.task) as Arc<dyn CheckpointTask>]
    }
}

impl CheckpointTask for ChainTask {
    fn attempt_id(&self) -> ExecutionAttemptId {
        ExecutionAttemptId::new(0, 0)
    }

    fn job_vertex(&self) -> Arc<dyn CheckpointJobVertex> {
        Arc::new(ChainVertex {
            id: self.vertex,
            task: Arc::new(ChainTask {
                vertex: self.vertex,
                events: Arc::clone(&self.events),
            }),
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
        ExecutionState::Running
    }

    fn trigger_checkpoint(&self, checkpoint_id: i64, timestamp: i64) -> CompletableFuture<()> {
        self.events.lock().expect("task events").last_triggered = Some((checkpoint_id, timestamp));
        CompletableFuture::completed(())
    }

    fn set_initial_state(&self, restore: JobManagerTaskRestore) {
        self.events.lock().expect("task events").restored = Some(restore);
    }

    fn notify_checkpoint_complete(&self, checkpoint_id: i64, _timestamp: i64, _last_subsumed: i64) {
        self.events
            .lock()
            .expect("task events")
            .completed
            .push(checkpoint_id);
    }
}

pub struct ChainPlan {
    task: Arc<dyn CheckpointTask>,
}

impl FinishedTaskStateProvider for ChainPlan {}

impl CheckpointPlan for ChainPlan {
    fn tasks_to_wait_for(&self) -> Vec<Arc<dyn CheckpointTask>> {
        vec![Arc::clone(&self.task)]
    }

    fn tasks_to_trigger(&self) -> Vec<Arc<dyn CheckpointTask>> {
        vec![Arc::clone(&self.task)]
    }

    fn tasks_to_commit(&self) -> Vec<Arc<dyn CheckpointTask>> {
        vec![Arc::clone(&self.task)]
    }
}

pub struct ChainPlanCalculator {
    plan: Arc<ChainPlan>,
}

impl ChainPlanCalculator {
    pub fn new(task: &Arc<ChainTask>) -> Self {
        Self {
            plan: Arc::new(ChainPlan {
                task: Arc::clone(task) as Arc<dyn CheckpointTask>,
            }),
        }
    }
}

impl CheckpointPlanCalculator for ChainPlanCalculator {
    fn calculate_checkpoint_plan(&self) -> CompletableFuture<Arc<dyn CheckpointPlan>> {
        CompletableFuture::completed(Arc::clone(&self.plan) as Arc<dyn CheckpointPlan>)
    }
}

/// Records why the checkpoint coordinator wants the job failed.
#[derive(Default)]
pub struct RecordedFailures(pub Mutex<Vec<String>>);

impl FailJobCallback for RecordedFailures {
    fn fail_job(&self, cause: String) {
        self.0.lock().expect("failures").push(cause);
    }

    fn fail_job_due_to_task_failure(&self, cause: String, _failing_task: ExecutionAttemptId) {
        self.0.lock().expect("failures").push(cause);
    }
}
