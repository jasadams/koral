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
// {OperatorCoordinator,ComponentClosingUtils,RecreateOnResetOperatorCoordinator}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's operator-coordination contracts.
//!
//! Coordinators run on the caller's coordinator thread. This crate creates no
//! threads: the closing helper and the coordinator executors are injected.

pub mod holder;

pub use holder::{
    AcknowledgeCheckpointEvent, CoordinatorState, OperatorCoordinatorCheckpointContext,
    OperatorCoordinatorHolder, SubtaskAccess, SubtaskAccessFactory,
};

use crate::concurrent::CompletableFuture;
use crate::executor_notifier::{Executor, ScheduledExecutor};
use crate::jobgraph::OperatorId;
use koral_connector_api::SourceError;
use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// A statistically unique job identifier.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobId(pub u128);

impl JobId {
    pub const fn new(value: u128) -> Self {
        Self(value)
    }
}

/// Flink's `AbstractID.toHexString`: the lower 64 bits first, then the upper 64 bits,
/// each as 16 hex digits.
impl fmt::Display for JobId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{:016x}{:016x}",
            self.0 as u64,
            (self.0 >> 64) as u64
        )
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

    /// Flink's `ScheduledExecutorService.execute` on the timer: runs `task` on the
    /// timer as soon as possible. The default schedules it with no delay.
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.schedule_once(Duration::ZERO, task);
    }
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

    /// Flink's `getJobInfo().getJobName()`; `None` for a job without a name.
    fn job_name(&self) -> Option<String> {
        None
    }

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

// ---------------------------------------------------------------------------
// Injected factories and the recreate-on-reset wrapper
// ---------------------------------------------------------------------------

/// Creates the coordinator executor for one operator coordinator.
///
/// Flink's provider creates a single-threaded `ScheduledExecutorService` with a
/// `CoordinatorExecutorThreadFactory`; this crate creates no threads, so the
/// composition root supplies the factory.
pub trait CoordinatorExecutorFactory: Send + Sync {
    fn create_coordinator_executor(&self, thread_name: &str) -> Arc<dyn CoordinatorExecutor>;
}

/// Creates the worker executor that serves `SplitEnumeratorContext::call_async`.
pub trait ScheduledExecutorFactory: Send + Sync {
    fn create_scheduled_executor(&self, thread_name: &str) -> Arc<dyn ScheduledExecutor>;
}

/// Creates the inner coordinator that `RecreateOnResetOperatorCoordinator`
/// recreates on every reset.
///
/// This is Flink's `RecreateOnResetOperatorCoordinator.Provider#getCoordinator`.
/// `coordination::Provider::create` cannot serve both roles: a source provider
/// returns the wrapper from `create`, while the wrapper needs a factory for the
/// inner coordinator.
pub trait InnerCoordinatorProvider: Send + Sync {
    fn create_inner(
        &self,
        context: Arc<dyn Context>,
    ) -> Result<Box<dyn OperatorCoordinator>, SourceError>;
}

type RecreateCall =
    Box<dyn FnOnce(&mut dyn OperatorCoordinator) -> Result<(), SourceError> + Send + 'static>;
type NamedCall = (&'static str, RecreateCall);

/// Flink `RecreateOnResetOperatorCoordinator.QuiesceableContext`.
///
/// Reads always forward. `fail_job` is ignored after [`Self::quiesce`], so a
/// coordinator being replaced cannot fail the job while its successor takes over.
#[derive(Clone, Copy, PartialEq, Eq)]
enum QuiesceState {
    Active,
    Quiescing,
    Failed,
}

pub struct QuiesceableContext {
    context: Arc<dyn Context>,
    quiesced: Mutex<QuiesceState>,
}

impl QuiesceableContext {
    pub fn new(context: Arc<dyn Context>) -> Self {
        Self {
            context,
            quiesced: Mutex::new(QuiesceState::Active),
        }
    }

    pub fn quiesce(&self) {
        let mut state = self
            .quiesced
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *state == QuiesceState::Active {
            *state = QuiesceState::Quiescing;
        }
    }

    pub fn is_quiesced(&self) -> bool {
        *self
            .quiesced
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            != QuiesceState::Active
    }
}

impl Context for QuiesceableContext {
    fn job_id(&self) -> JobId {
        self.context.job_id()
    }

    fn job_name(&self) -> Option<String> {
        self.context.job_name()
    }

    fn operator_id(&self) -> OperatorId {
        self.context.operator_id()
    }

    fn fail_job(&self, cause: String) {
        // Decide atomically with `quiesce`, then call the injected context
        // without holding the guard: a reentrant `fail_job` implementation must
        // not deadlock on a non-reentrant Rust mutex. A failure that wins the
        // race is delivered even if quiesce follows immediately; a quiesce that
        // wins suppresses it.
        let mut state = self
            .quiesced
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *state != QuiesceState::Active {
            return;
        }
        *state = QuiesceState::Failed;
        drop(state);
        self.context.fail_job(cause);
    }

    fn current_parallelism(&self) -> usize {
        self.context.current_parallelism()
    }

    fn is_concurrent_execution_attempts_supported(&self) -> bool {
        self.context.is_concurrent_execution_attempts_supported()
    }
}

type CoordinatorHandle = Arc<Mutex<Box<dyn OperatorCoordinator>>>;

struct DeferrableState {
    coordinator: Option<CoordinatorHandle>,
    quiesceable: Option<Arc<QuiesceableContext>>,
    pending: VecDeque<NamedCall>,
    has_caught_up: bool,
    /// True while a coordinator method runs on this generation. A reentrant
    /// call from a synchronous future callback is queued instead of locking the
    /// coordinator again on the same thread.
    in_call: bool,
    /// True while one thread drains the pending queue.
    draining: bool,
    closed: bool,
    failed: bool,
}

/// Flink's `DeferrableCoordinator`: a coordinator plus calls deferred until it
/// exists. Calls run on the caller's thread once the coordinator has caught up,
/// matching upstream's scheduler-thread execution. The coordinator is kept in a
/// detachable handle so pending calls run outside the deferrable's own lock and
/// close/quiesce can proceed while a call is in flight.
struct DeferrableCoordinator {
    context: Arc<dyn Context>,
    state: Mutex<DeferrableState>,
}

impl DeferrableCoordinator {
    fn new(context: Arc<dyn Context>) -> Self {
        Self {
            context,
            state: Mutex::new(DeferrableState {
                coordinator: None,
                quiesceable: None,
                pending: VecDeque::new(),
                has_caught_up: false,
                in_call: false,
                draining: false,
                closed: false,
                failed: false,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, DeferrableState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lock_coordinator(
        handle: &CoordinatorHandle,
    ) -> std::sync::MutexGuard<'_, Box<dyn OperatorCoordinator>> {
        handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn create_internal(&self, provider: &dyn InnerCoordinatorProvider) {
        let mut state = self.lock();
        if state.closed {
            return;
        }
        let quiesceable = Arc::new(QuiesceableContext::new(Arc::clone(&self.context)));
        let created = catch_unwind(AssertUnwindSafe(|| {
            let context: Arc<dyn Context> = Arc::clone(&quiesceable) as Arc<dyn Context>;
            provider.create_inner(context)
        }));
        match created {
            Ok(Ok(coordinator)) => {
                state.coordinator = Some(Arc::new(Mutex::new(coordinator)));
                state.quiesceable = Some(quiesceable);
            }
            Ok(Err(error)) => {
                drop(state);
                self.clean_and_fail_job(error.to_string());
            }
            Err(payload) => {
                drop(state);
                self.clean_and_fail_job(panic_message(payload));
            }
        }
    }

    fn apply_call(&self, _name: &'static str, call: RecreateCall) -> Result<(), SourceError> {
        let handle = {
            let mut state = self.lock();
            if !state.has_caught_up || state.in_call {
                state.pending.push_back((_name, call));
                return Ok(());
            }
            state.in_call = true;
            state.coordinator.clone()
        };
        let Some(handle) = handle else {
            let mut state = self.lock();
            state.in_call = false;
            return Err("the coordinator is not available".into());
        };

        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let mut coordinator = Self::lock_coordinator(&handle);
            call(coordinator.as_mut())
        }));

        let (failed, closed, drain) = {
            let mut state = self.lock();
            state.in_call = false;
            (
                state.failed,
                state.closed,
                state.has_caught_up && !state.pending.is_empty(),
            )
        };
        if !failed && !closed && drain {
            self.process_pending_calls();
        }
        match outcome {
            Ok(result) => result,
            Err(payload) => {
                self.clean_and_fail_job(panic_message(payload));
                Err("the coordinator call panicked".into())
            }
        }
    }

    fn process_pending_calls(&self) {
        {
            let mut state = self.lock();
            if state.draining {
                return;
            }
            state.draining = true;
        }
        let _drain_guard = DrainGuard(self);
        loop {
            let (call, handle) = {
                let mut state = self.lock();
                if state.failed || state.closed {
                    state.in_call = false;
                    return;
                }
                let Some(handle) = state.coordinator.clone() else {
                    state.in_call = false;
                    return;
                };
                match state.pending.pop_front() {
                    Some(call) => {
                        state.in_call = true;
                        (call, handle)
                    }
                    None => {
                        state.has_caught_up = true;
                        state.in_call = false;
                        return;
                    }
                }
            };
            let (name, call) = call;

            let outcome = catch_unwind(AssertUnwindSafe(|| {
                let mut coordinator = Self::lock_coordinator(&handle);
                call(coordinator.as_mut())
            }));

            let stop = {
                let mut state = self.lock();
                state.in_call = false;
                state.failed || state.closed
            };
            if stop {
                return;
            }
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    self.clean_and_fail_job(format!("{name}: {error}"));
                    return;
                }
                Err(payload) => {
                    self.clean_and_fail_job(format!("{name}: {}", panic_message(payload)));
                    return;
                }
            }
        }
    }

    fn reset_and_start(&self, checkpoint_id: Option<u64>, data: Option<&[u8]>, started: bool) {
        let handle = {
            let state = self.lock();
            if state.failed || state.closed {
                return;
            }
            state.coordinator.clone()
        };
        let Some(handle) = handle else {
            return;
        };
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let mut coordinator = Self::lock_coordinator(&handle);
            coordinator.reset_to_checkpoint(checkpoint_id, data)?;
            if started {
                coordinator.start()?;
            }
            Ok::<(), SourceError>(())
        }));
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(error)) => self.clean_and_fail_job(error.to_string()),
            Err(payload) => self.clean_and_fail_job(panic_message(payload)),
        }
    }

    fn close_async(
        &self,
        executor: &Arc<dyn Executor>,
        timer: &Arc<dyn Timer>,
        label: String,
        timeout: Duration,
    ) -> CompletableFuture<()> {
        let (coordinator, quiesceable) = {
            let mut state = self.lock();
            state.closed = true;
            state.pending.clear();
            (state.coordinator.clone(), state.quiesceable.clone())
        };
        // Quiesce before touching the coordinator: a replay call that is still
        // in flight can no longer fail the job through the replaced generation.
        if let Some(quiesceable) = quiesceable {
            quiesceable.quiesce();
        }
        let Some(coordinator) = coordinator else {
            return CompletableFuture::completed(());
        };
        let context = Arc::clone(&self.context);
        let future = ComponentClosingUtils::close_async_with_timeout(
            executor.as_ref(),
            timer.as_ref(),
            &label,
            Box::new(move || {
                let mut coordinator = Self::lock_coordinator(&coordinator);
                coordinator.close()
            }),
            timeout,
        );
        let failed = future.clone();
        future.when_complete(Box::new(move |result| {
            if let Err(error) = result {
                context.fail_job(format!("Failed to close {label}: {error}"));
            }
        }));
        failed
    }

    fn clean_and_fail_job(&self, cause: String) {
        let mut state = self.lock();
        if state.failed {
            return;
        }
        state.failed = true;
        state.pending.clear();
        drop(state);
        self.context.fail_job(cause);
    }
}

struct DrainGuard<'a>(&'a DeferrableCoordinator);

impl Drop for DrainGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().draining = false;
    }
}

struct RecreateShared {
    context: Arc<dyn Context>,
    provider: Arc<dyn InnerCoordinatorProvider>,
    closing_executor: Arc<dyn Executor>,
    timer: Arc<dyn Timer>,
    closing_timeout: Duration,
    label: String,
    current: Mutex<Arc<DeferrableCoordinator>>,
    started: AtomicBool,
    closed: AtomicBool,
}

/// Flink `RecreateOnResetOperatorCoordinator`.
///
/// Holds one active `DeferrableCoordinator`. `reset_to_checkpoint` replaces it
/// immediately and closes the old one asynchronously on the injected executor;
/// calls made during the close are queued on the new coordinator and replayed
/// once it exists and has been reset.
pub struct RecreateOnResetOperatorCoordinator {
    shared: Arc<RecreateShared>,
}

impl RecreateOnResetOperatorCoordinator {
    pub fn new(
        context: Arc<dyn Context>,
        provider: Arc<dyn InnerCoordinatorProvider>,
        closing_executor: Arc<dyn Executor>,
        timer: Arc<dyn Timer>,
        closing_timeout: Duration,
    ) -> Self {
        let label = format!("SourceCoordinator for {}", context.operator_id());
        let coordinator = Arc::new(DeferrableCoordinator::new(Arc::clone(&context)));
        coordinator.create_internal(provider.as_ref());
        coordinator.process_pending_calls();
        Self {
            shared: Arc::new(RecreateShared {
                context,
                provider,
                closing_executor,
                timer,
                closing_timeout,
                label,
                current: Mutex::new(coordinator),
                started: AtomicBool::new(false),
                closed: AtomicBool::new(false),
            }),
        }
    }

    fn current(&self) -> Arc<DeferrableCoordinator> {
        Arc::clone(
            &self
                .shared
                .current
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    fn apply(&self, name: &'static str, call: RecreateCall) -> Result<(), SourceError> {
        self.current().apply_call(name, call)
    }

    /// Waits until every call queued so far has been applied to the active
    /// coordinator. Tests use it to synchronise resets and deferred calls.
    pub fn wait_for_all_async_calls_finish(&self) {
        let future = CompletableFuture::new();
        let completed = future.clone();
        let _ = self.apply(
            "waitForAllAsyncCallsFinish",
            Box::new(move |_| {
                completed.complete(());
                Ok(())
            }),
        );
        future
            .get_timeout(Duration::from_secs(30))
            .expect("the coordinator generation did not catch up within 30 seconds");
    }

    /// The active coordinator's quiesceable context, for tests.
    pub fn quiesceable_context(&self) -> Option<Arc<QuiesceableContext>> {
        self.wait_for_all_async_calls_finish();
        self.current().lock().quiesceable.clone()
    }
}

impl OperatorCoordinator for RecreateOnResetOperatorCoordinator {
    fn start(&mut self) -> Result<(), SourceError> {
        assert!(
            !self.shared.started.swap(true, Ordering::SeqCst),
            "coordinator already started"
        );
        self.apply("start", Box::new(|coordinator| coordinator.start()))
    }

    fn close(&mut self) -> Result<(), SourceError> {
        if self.shared.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let current = self.current();
        let _ = current.close_async(
            &self.shared.closing_executor,
            &self.shared.timer,
            self.shared.label.clone(),
            self.shared.closing_timeout,
        );
        Ok(())
    }

    fn handle_event_from_operator(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), SourceError> {
        self.apply(
            "handleEventFromOperator",
            Box::new(move |coordinator| {
                coordinator.handle_event_from_operator(subtask, attempt_number, event)
            }),
        )
    }

    fn checkpoint_coordinator(
        &mut self,
        checkpoint_id: u64,
        result: CompletableFuture<Vec<u8>>,
    ) -> Result<(), SourceError> {
        self.apply(
            "checkpointCoordinator",
            Box::new(move |coordinator| coordinator.checkpoint_coordinator(checkpoint_id, result)),
        )
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) {
        let _ = self.apply(
            "checkpointComplete",
            Box::new(move |coordinator| {
                coordinator.notify_checkpoint_complete(checkpoint_id);
                Ok(())
            }),
        );
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) {
        let _ = self.apply(
            "checkpointAborted",
            Box::new(move |coordinator| {
                coordinator.notify_checkpoint_aborted(checkpoint_id);
                Ok(())
            }),
        );
    }

    fn reset_to_checkpoint(
        &mut self,
        checkpoint_id: Option<u64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), SourceError> {
        let data = checkpoint_data.map(<[u8]>::to_vec);
        let was_started = self.shared.started.load(Ordering::SeqCst);
        let new = Arc::new(DeferrableCoordinator::new(Arc::clone(&self.shared.context)));
        let old = {
            let mut current = self
                .shared
                .current
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::replace(&mut *current, Arc::clone(&new))
        };
        let closing = old.close_async(
            &self.shared.closing_executor,
            &self.shared.timer,
            self.shared.label.clone(),
            self.shared.closing_timeout,
        );
        let shared = Arc::clone(&self.shared);
        closing.when_complete(Box::new(move |_| {
            if shared.closed.load(Ordering::SeqCst) {
                return;
            }
            new.create_internal(shared.provider.as_ref());
            new.reset_and_start(checkpoint_id, data.as_deref(), was_started);
            new.process_pending_calls();
        }));
        Ok(())
    }

    fn subtask_reset(&mut self, subtask: usize, checkpoint_id: Option<u64>) {
        let _ = self.apply(
            "subtaskReset",
            Box::new(move |coordinator| {
                coordinator.subtask_reset(subtask, checkpoint_id);
                Ok(())
            }),
        );
    }

    fn execution_attempt_failed(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        reason: Option<String>,
    ) {
        let _ = self.apply(
            "executionAttemptFailed",
            Box::new(move |coordinator| {
                coordinator.execution_attempt_failed(subtask, attempt_number, reason);
                Ok(())
            }),
        );
    }

    fn execution_attempt_ready(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        gateway: Arc<dyn SubtaskGateway>,
    ) {
        let _ = self.apply(
            "executionAttemptReady",
            Box::new(move |coordinator| {
                coordinator.execution_attempt_ready(subtask, attempt_number, gateway);
                Ok(())
            }),
        );
    }

    fn supports_batch_snapshot(&self) -> bool {
        self.wait_for_all_async_calls_finish();
        let current = self.current();
        let handle = current.lock().coordinator.clone();
        let Some(handle) = handle else {
            return false;
        };
        DeferrableCoordinator::lock_coordinator(&handle).supports_batch_snapshot()
    }
}

pub(crate) fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "the coordinator action panicked".to_owned()
    }
}

#[cfg(test)]
#[path = "coordination_recreate_tests.rs"]
mod recreate_tests;
