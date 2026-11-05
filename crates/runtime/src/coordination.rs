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
// Modified for Koral from flink-runtime runtime/operators/coordination/
// {OperatorCoordinator,ComponentClosingUtils}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's operator-coordination contracts.
//!
//! Coordinators run on the caller's coordinator thread. This crate creates no
//! threads: the closing helper and the coordinator executors are injected.

use crate::concurrent::CompletableFuture;
use crate::executor_notifier::Executor;
use crate::jobgraph::OperatorId;
use koral_connector_api::SourceError;
use std::any::Any;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// A statistically unique job identifier.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobId(pub u128);

impl JobId {
    pub const fn new(value: u128) -> Self {
        Self(value)
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:032x}", self.0)
    }
}

/// An execution attempt of one parallel subtask.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutionAttemptId {
    subtask: usize,
    attempt_number: usize,
}

impl ExecutionAttemptId {
    pub const fn new(subtask: usize, attempt_number: usize) -> Self {
        Self {
            subtask,
            attempt_number,
        }
    }

    pub const fn subtask(&self) -> usize {
        self.subtask
    }

    pub const fn attempt_number(&self) -> usize {
        self.attempt_number
    }
}

/// Flink `OperatorEvent`: an event from an operator to its coordinator or back.
///
/// `Send + Any` replaces Java's `Serializable`; delivery is in-process. A
/// coordinator that needs the owned concrete payload upcasts the boxed event to
/// `Box<dyn Any>` and downcasts it.
pub trait OperatorEvent: Any + Send {
    fn as_any(&self) -> &dyn Any;
}

impl<T: Any + Send> OperatorEvent for T {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Schedules one-shot work after a delay. The composition root injects one; this
/// crate never creates a thread or a timer.
pub trait Timer: Send + Sync {
    fn schedule_once(&self, delay: Duration, task: Box<dyn FnOnce() + Send + 'static>);
}

/// The executor that runs one operator coordinator's event loop.
///
/// Flink owns a concrete single-threaded `ScheduledExecutorService` and a
/// `CoordinatorExecutorThreadFactory`. Rust injects the executor instead: this
/// crate never creates a thread, and the injector owns the executor's shutdown.
///
/// `is_current_thread` and `name` replace the thread factory's
/// `isCurrentThreadCoordinatorThread` and `getCoordinatorThreadName`. The
/// coordinator methods assert they arrive on this executor's thread, and
/// [`crate::source::coordinator::SourceCoordinatorContext`] uses the same check to
/// decide whether to run a callback inline or rendezvous through the executor.
pub trait CoordinatorExecutor: Executor {
    /// Whether the calling thread is this executor's coordinator thread.
    ///
    /// The check is only meaningful while the executor is running one of its
    /// tasks; an external caller is never the coordinator thread.
    fn is_current_thread(&self) -> bool;

    /// The coordinator thread's name, used in failure messages.
    fn name(&self) -> &str;
}

/// The gateway to one execution attempt of an operator subtask.
pub trait SubtaskGateway: Send + Sync {
    /// Sends an event to this attempt. The future fails if the attempt is gone.
    fn send_event(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()>;

    /// The attempt this gateway is bound to.
    fn execution(&self) -> ExecutionAttemptId;

    /// The subtask index this gateway is bound to.
    fn subtask(&self) -> usize;
}

/// Flink `OperatorCoordinator.Context`.
///
/// JVM-only members (`metricGroup`, `getUserCodeClassloader`, the coordinator
/// store and the checkpoint coordinator) are deferred with those features.
pub trait Context: Send + Sync {
    fn job_id(&self) -> JobId;

    fn operator_id(&self) -> OperatorId;

    /// Fails the job and triggers a global failover.
    fn fail_job(&self, cause: String);

    fn current_parallelism(&self) -> usize;

    fn is_concurrent_execution_attempts_supported(&self) -> bool;
}

/// Flink's `NO_CHECKPOINT`, expressed as `None` for the `-1` sentinel.
pub const NO_CHECKPOINT: Option<u64> = None;

/// Flink `OperatorCoordinator`: owns one operator's coordination state.
pub trait OperatorCoordinator: Send {
    fn start(&mut self) -> Result<(), SourceError>;

    fn close(&mut self) -> Result<(), SourceError>;

    fn handle_event_from_operator(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), SourceError>;

    fn checkpoint_coordinator(
        &mut self,
        checkpoint_id: u64,
        result: CompletableFuture<Vec<u8>>,
    ) -> Result<(), SourceError>;

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64);

    fn notify_checkpoint_aborted(&mut self, _checkpoint_id: u64) {}

    fn reset_to_checkpoint(
        &mut self,
        checkpoint_id: Option<u64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), SourceError>;

    fn subtask_reset(&mut self, subtask: usize, checkpoint_id: Option<u64>);

    fn execution_attempt_failed(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        reason: Option<String>,
    );

    fn execution_attempt_ready(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        gateway: Arc<dyn SubtaskGateway>,
    );

    fn supports_batch_snapshot(&self) -> bool {
        false
    }
}

/// Flink `OperatorCoordinator.Provider`.
pub trait Provider: Send + Sync {
    fn operator_id(&self) -> OperatorId;

    fn create(
        &self,
        context: Arc<dyn Context>,
    ) -> Result<Box<dyn OperatorCoordinator>, SourceError>;
}

/// Flink `ComponentClosingUtils`.
pub struct ComponentClosingUtils;

impl ComponentClosingUtils {
    /// Runs `closing_sequence` on the injected executor and completes the
    /// returned future with its result or a timeout failure.
    ///
    /// Flink starts a dedicated thread, interrupts it on timeout and completes
    /// the future exceptionally. This port creates no thread: the sequence runs
    /// on the injected executor, and the injected timer completes the future
    /// exceptionally after `close_timeout`. A late sequence completion is
    /// ignored, exactly as a second JVM future completion is. Rust cannot
    /// interrupt the executor's task, so the executor owns cancellation.
    ///
    /// Both the executor and the timer must make progress independently of the
    /// coordinator thread that calls this function; an executor that runs the
    /// task inline, or a timer sharing the coordinator thread, blocks that thread
    /// and defeats the asynchronous close.
    pub fn close_async_with_timeout(
        executor: &dyn Executor,
        timer: &dyn Timer,
        component_name: &str,
        closing_sequence: Box<dyn FnOnce() -> Result<(), SourceError> + Send + 'static>,
        close_timeout: Duration,
    ) -> CompletableFuture<()> {
        let result = CompletableFuture::new();

        let timed_out = result.clone();
        let component_name = component_name.to_owned();
        let timeout_millis = close_timeout.as_millis();
        timer.schedule_once(
            close_timeout,
            Box::new(move || {
                timed_out.complete_exceptionally(format!(
                    "Failed to close the {component_name} before timeout of {timeout_millis} ms"
                ));
            }),
        );

        let completion = result.clone();
        executor.execute(Box::new(move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(closing_sequence));
            match outcome {
                Ok(Ok(())) => completion.complete(()),
                Ok(Err(error)) => completion.complete_exceptionally(error.to_string()),
                Err(_) => completion.complete_exceptionally("the closing sequence panicked"),
            }
        }));
        result
    }
}
