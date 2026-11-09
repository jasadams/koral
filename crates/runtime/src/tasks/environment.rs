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
// {execution/Environment,taskmanager/TaskManagerActions,taskexecutor/rpc/
// RpcTaskOperatorEventGateway (the `OperatorCoordinatorEventGateway` the task reports to)}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `Environment`, reduced to what a stream task at parallelism one uses: who the task is,
//! where it reports (checkpoint state, operator events, the end of its data), where it takes its
//! snapshots and what threads it runs its timers and asynchronous snapshots on.
//!
//! The threads are injected: this crate creates none. The composition root owns the thread of
//! the timer service and the one of the asynchronous operations, and joins them when the job
//! ends.
//!
//! How the Java maps:
//!
//! - `Environment` is an interface that `RuntimeEnvironment` implements for the task manager;
//!   here it is a struct the task's creator fills in. Its metrics, memory manager, I/O manager,
//!   network gates and writers, user-code class loader, accumulators, the key-value state
//!   registry and the broadcast and aggregate managers have no counterpart (metrics are
//!   deferred; the rest is Java-only or belongs to the network, which a chain of one task does not
//!   use).
//! - `Environment.failExternally` fails the task from any thread; [`Environment::task_failure`]
//!   is its handle.
//! - `Environment.getTaskStateManager().isTaskDeployedAsFinished()` and the restore state are on
//!   the [`TaskStateManager`].

use crate::coordination::{ExecutionAttemptId, JobId, OperatorEvent};
use crate::executor_notifier::Executor;
use crate::jobgraph::OperatorId;
use crate::operators::OperatorError;
use crate::state::{CheckpointStorageAccess, TaskStateManager};
use crate::tasks::scheduled_executor::ScheduledExecutorService;
use std::sync::Arc;

/// Flink's `OperatorCoordinatorEventGateway` as the task's environment gives it: the operators'
/// events to their coordinators. Any thread; the events are delivered in order.
pub trait OperatorCoordinatorEventSender: Send + Sync {
    fn send_operator_event_to_coordinator(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    );
}

/// Flink's `TaskManagerActions`, reduced to what a stream task calls.
pub trait TaskManagerActions: Send + Sync {
    /// Flink `notifyEndOfData`: the task's input ended and its operators finished; it waits for
    /// its final checkpoint.
    fn notify_end_of_data(&self, attempt: ExecutionAttemptId);
}

/// Fails the task, from any thread: Flink's `Environment.failExternally`.
pub type TaskFailure = Arc<dyn Fn(OperatorError) + Send + Sync + 'static>;

/// Flink's `Environment`, reduced. See the [module documentation](self).
#[derive(Clone)]
pub struct Environment {
    pub job_id: JobId,
    pub execution_id: ExecutionAttemptId,
    /// Flink `getTaskInfo().getTaskNameWithSubtasks()`.
    pub task_name_with_subtasks: String,
    pub subtask_index: usize,
    pub parallelism: usize,
    pub max_parallelism: i32,
    /// Flink `getTaskStateManager`: reports, declines and the restore state.
    pub task_state_manager: Arc<dyn TaskStateManager>,
    /// Flink `getCheckpointStorageAccess`: the job's checkpoint storage.
    pub checkpoint_storage: Arc<dyn CheckpointStorageAccess>,
    /// Flink `getOperatorCoordinatorEventGateway`.
    pub operator_coordinator_event_sender: Arc<dyn OperatorCoordinatorEventSender>,
    /// Flink `getTaskManagerActions`.
    pub task_manager_actions: Arc<dyn TaskManagerActions>,
    /// The scheduled executor whose one thread runs the task's processing-time timers: the
    /// thread of Flink's `SystemProcessingTimeService`. The task quiesces and shuts it down.
    pub timer_executor: Arc<dyn ScheduledExecutorService>,
    /// Flink `getAsyncOperationsThreadPool`: the executor of the asynchronous snapshot phase.
    pub async_operations_executor: Arc<dyn Executor>,
    /// Flink `CheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS`: the number of aborted checkpoint
    /// ids the task remembers.
    pub max_concurrent_checkpoints: usize,
    /// Flink `CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH` (with checkpointing
    /// enabled): the task waits for a final checkpoint after its data ended.
    pub enable_checkpoints_after_tasks_finish: bool,
    /// Flink `failExternally`.
    pub task_failure: TaskFailure,
}
