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
// Modified for Koral from flink-runtime runtime/source/coordinator/
// {SourceCoordinator,SourceCoordinatorContext}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `SourceCoordinator` and `SourceCoordinatorContext`.
//!
//! The coordinator is an `OperatorCoordinator` that owns one `SplitEnumerator`
//! and runs every state mutation on an injected coordinator executor. The
//! context implements `SplitEnumeratorContext` and tracks registered readers,
//! event gateways and uncheckpointed split assignments.
//!
//! Rust-forced differences from the Java classes:
//!
//! - The coordinator executor is injected as a [`CoordinatorExecutor`]; this
//!   module creates no threads and does not own executor shutdown. The injector
//!   (the provider) closes its executors after the coordinator is closed, which
//!   is why `SourceCoordinator::close` does not wait for queued work itself.
//! - Shared serializers are `Arc<dyn ... + Send + Sync>` so the enumerator and
//!   the operator can share them across executors.
//! - The enumerator and mutable coordinator state live behind a mutex so event
//!   loop callbacks can be `'static` closures, as an executor requires.
//! - Split ids replace Java's whole-assignment `toString` in split-assignment
//!   error messages. Custom source events have no `Debug` requirement, so their
//!   failure message names only the target subtask.
//! - Watermark alignment, the coordinator store, dynamic parallelism inference,
//!   batch snapshots, class loaders, MDC and concurrent execution attempts are
//!   not ported. Their call sites are absent rather than stubbed.

use crate::concurrent::{CompletableFuture, FutureError};
use crate::coordination::{self, CoordinatorExecutor, OperatorEvent, SubtaskGateway};
use crate::executor_notifier::{Executor, ExecutorNotifier, ScheduledExecutor};
use crate::source::event::{
    AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, RequestSplitEvent,
    SourceEventWrapper,
};
use crate::source::tracker::{
    SourceCoordinatorSerdeUtils, SplitAssignmentTracker, corrupt, read_i32,
};
use koral_connector_api::{
    ReaderInfo, SimpleVersionedSerializer, Source, SourceError, SourceEvent, SourceSplit,
    SplitEnumerator, SplitEnumeratorContext, SplitsAssignment,
};
use std::any::Any;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

/// Failure reporting shared by the coordinator executor, the async notifier and
/// the context. It deliberately excludes the split serializer so the notifier
/// can be constructed before the generic shared state exists.
struct FailureSink {
    coordinator_executor: Arc<dyn CoordinatorExecutor>,
    operator_context: Arc<dyn coordination::Context>,
    closed: Arc<AtomicBool>,
}

impl FailureSink {
    fn fail_if_open(&self, cause: String) {
        if !self.closed.load(Ordering::SeqCst) {
            self.operator_context.fail_job(cause);
        }
    }
}

/// The notify executor: every handler runs on the coordinator executor, and a
/// panicking handler fails the job unless the context is already closed.
///
/// Flink wraps the notify executor in a `ThrowableCatchingRunnable` that calls
/// `handleUncaughtExceptionFromAsyncCall`; this is that wrapper.
struct ErrorHandlingExecutor {
    sink: Arc<FailureSink>,
}

impl Executor for ErrorHandlingExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        let executor = Arc::clone(&self.sink.coordinator_executor);
        let sink = Arc::clone(&self.sink);
        executor.execute(Box::new(move || {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(task)) {
                let name = sink.coordinator_executor.name();
                sink.fail_if_open(format!(
                    "Uncaught exception while handling an async call on source coordinator thread \
                     {name}: {}",
                    panic_message(payload)
                ));
            }
        }));
    }
}

struct ContextState<S: SourceSplit + PartialEq + Clone> {
    registered_readers: BTreeMap<usize, BTreeMap<usize, ReaderInfo<S>>>,
    assignment_tracker: SplitAssignmentTracker<S>,
    gateways: Option<Vec<BTreeMap<usize, Arc<dyn SubtaskGateway>>>>,
    subtask_has_no_more_splits: Option<Vec<bool>>,
}

impl<S: SourceSplit + PartialEq + Clone> ContextState<S> {
    fn new(assignment_tracker: SplitAssignmentTracker<S>) -> Self {
        Self {
            registered_readers: BTreeMap::new(),
            assignment_tracker,
            gateways: None,
            subtask_has_no_more_splits: None,
        }
    }

    fn check_and_lazy_initialize(&mut self, parallelism: usize) {
        if self.gateways.is_none() {
            self.gateways = Some(vec![BTreeMap::new(); parallelism]);
            self.subtask_has_no_more_splits = Some(vec![false; parallelism]);
        }
    }

    fn gateways(&self) -> &[BTreeMap<usize, Arc<dyn SubtaskGateway>>] {
        self.gateways
            .as_deref()
            .expect("the source coordinator context is lazily initialized before use")
    }

    fn registered_attempts(&self, subtask: usize) -> Vec<usize> {
        self.registered_readers
            .get(&subtask)
            .map(|attempts| attempts.keys().copied().collect())
            .unwrap_or_default()
    }

    fn only_gateway(&self, subtask: usize) -> Arc<dyn SubtaskGateway> {
        let gateways = &self.gateways()[subtask];
        assert!(
            !gateways.is_empty(),
            "Subtask {subtask} is not ready yet to receive events."
        );
        assert!(
            gateways.len() == 1,
            "Subtask {subtask} has more than one execution attempt; concurrent attempts are not ported."
        );
        Arc::clone(gateways.values().next().expect("one gateway"))
    }

    fn gateway(&self, subtask: usize, attempt: usize) -> Arc<dyn SubtaskGateway> {
        self.gateways()[subtask]
            .get(&attempt)
            .cloned()
            .unwrap_or_else(|| {
                panic!("Subtask {subtask} (#{attempt}) is not ready yet to receive events.")
            })
    }

    fn check_attempt_reader_ready(&self, subtask: usize, attempt: usize) {
        assert!(
            self.registered_readers.contains_key(&subtask),
            "the subtask is not registered"
        );
        assert!(
            self.registered_readers[&subtask].contains_key(&attempt),
            "the reading attempt is not registered"
        );
    }
}

/// Flink `SourceCoordinatorContext`.
///
/// The context implements `SplitEnumeratorContext` for the enumerator and offers
/// the coordinator's package-private hooks (`attempt_ready`, `on_checkpoint`,
/// reader registration and assignment history). The attempt and subtask hooks
/// assert they run on the coordinator thread, as upstream's thread-factory check
/// does; the checkpoint and registration hooks do not assert, matching upstream.
pub struct SourceCoordinatorContext<S: SourceSplit + PartialEq + Clone> {
    failure_sink: Arc<FailureSink>,
    notifier: Arc<ExecutorNotifier>,
    operator_context: Arc<dyn coordination::Context>,
    split_serializer: Arc<dyn SimpleVersionedSerializer<S> + Send + Sync>,
    state: Arc<Mutex<ContextState<S>>>,
    supports_concurrent_execution_attempts: bool,
}

impl<S: SourceSplit + PartialEq + Clone> Clone for SourceCoordinatorContext<S> {
    fn clone(&self) -> Self {
        Self {
            failure_sink: Arc::clone(&self.failure_sink),
            notifier: Arc::clone(&self.notifier),
            operator_context: Arc::clone(&self.operator_context),
            split_serializer: Arc::clone(&self.split_serializer),
            state: Arc::clone(&self.state),
            supports_concurrent_execution_attempts: self.supports_concurrent_execution_attempts,
        }
    }
}

impl<S: SourceSplit + PartialEq + Clone> SourceCoordinatorContext<S> {
    /// Creates a context around injected executors and a split serializer.
    ///
    /// Flink's production constructor creates the executors and thread factory;
    /// this port injects them. The assignment tracker is injected so tests can
    /// observe it, matching Java's test-visible constructor.
    pub fn new(
        coordinator_executor: Arc<dyn CoordinatorExecutor>,
        worker_executor: Arc<dyn ScheduledExecutor>,
        operator_context: Arc<dyn coordination::Context>,
        split_serializer: Arc<dyn SimpleVersionedSerializer<S> + Send + Sync>,
        assignment_tracker: SplitAssignmentTracker<S>,
        supports_concurrent_execution_attempts: bool,
    ) -> Self {
        let closed = Arc::new(AtomicBool::new(false));
        let failure_sink = Arc::new(FailureSink {
            coordinator_executor: Arc::clone(&coordinator_executor),
            operator_context: Arc::clone(&operator_context),
            closed: Arc::clone(&closed),
        });
        let notifier = ExecutorNotifier::new(
            worker_executor,
            Arc::new(ErrorHandlingExecutor {
                sink: Arc::clone(&failure_sink),
            }),
        );
        Self {
            failure_sink,
            notifier: Arc::new(notifier),
            operator_context,
            split_serializer,
            state: Arc::new(Mutex::new(ContextState::new(assignment_tracker))),
            supports_concurrent_execution_attempts,
        }
    }

    /// Whether concurrent execution attempts are supported. The port always
    /// constructs this as `false`; the parameter stays for upstream fidelity.
    pub fn is_concurrent_execution_attempts_supported(&self) -> bool {
        self.supports_concurrent_execution_attempts
    }

    /// Whether [`Self::close`] has run.
    pub fn is_closed(&self) -> bool {
        self.failure_sink.closed.load(Ordering::SeqCst)
    }

    /// Marks the context closed. Flink also force-shuts its executors here; the
    /// injector owns those executors in Rust, so this only stops failure
    /// reporting for later callbacks.
    pub fn close(&self) {
        self.failure_sink.closed.store(true, Ordering::SeqCst);
    }

    /// Fails the job with `cause`, as `SourceCoordinatorContext#failJob` does.
    pub fn fail_job(&self, cause: impl Into<String>) {
        self.operator_context.fail_job(cause.into());
    }

    /// The coordinator context passed to the source readers and enumerator.
    pub fn operator_context(&self) -> &Arc<dyn coordination::Context> {
        &self.operator_context
    }

    /// Inspects the assignment tracker. Tests use this where Flink's test base
    /// reads the shared `SplitAssignmentTracker` field.
    #[cfg(test)]
    pub(crate) fn with_assignment_tracker<R>(
        &self,
        inspect: impl FnOnce(&SplitAssignmentTracker<S>) -> R,
    ) -> R {
        let state = self.lock_state();
        inspect(&state.assignment_tracker)
    }

    /// Whether `subtask` has already been told that it will receive no more
    /// splits.
    pub fn has_no_more_splits(&self, subtask: usize) -> bool {
        self.check_and_lazy_initialize();
        let value = {
            let state = self.lock_state();
            state
                .subtask_has_no_more_splits
                .as_ref()
                .and_then(|flags| flags.get(subtask).copied())
        };
        value.unwrap_or_else(|| {
            panic!(
                "Subtask index {subtask} is out of bounds [0, {})",
                self.operator_context.current_parallelism()
            )
        })
    }

    /// Flink's context hook run when a checkpoint is triggered.
    pub fn on_checkpoint(&self, checkpoint_id: u64) {
        self.lock_state()
            .assignment_tracker
            .on_checkpoint(checkpoint_id);
    }

    /// Flink's context hook run when a checkpoint completes.
    pub fn on_checkpoint_complete(&self, checkpoint_id: u64) {
        self.lock_state()
            .assignment_tracker
            .on_checkpoint_complete(checkpoint_id);
    }

    /// Registers a source reader and sends it any cached splits.
    pub fn register_source_reader(
        &self,
        subtask_id: usize,
        attempt_number: usize,
        location: String,
        splits: Vec<S>,
    ) {
        let mut state = self.lock_state();
        let duplicate = state
            .registered_readers
            .get(&subtask_id)
            .is_some_and(|attempts| attempts.contains_key(&attempt_number));
        if duplicate {
            drop(state);
            panic!("ReaderInfo of subtask {subtask_id} (#{attempt_number}) already exists.");
        }
        state
            .registered_readers
            .entry(subtask_id)
            .or_default()
            .insert(
                attempt_number,
                ReaderInfo::create_reader_info(subtask_id, location, splits),
            );
        drop(state);
        self.send_cached_splits_to_newly_registered_reader(subtask_id, attempt_number);
    }

    /// Unregisters one execution attempt of a source reader.
    pub fn unregister_source_reader(&self, subtask_id: usize, attempt_number: usize) {
        let mut state = self.lock_state();
        if let Some(attempts) = state.registered_readers.get_mut(&subtask_id) {
            attempts.remove(&attempt_number);
            if attempts.is_empty() {
                state.registered_readers.remove(&subtask_id);
            }
        }
    }

    /// Removes and returns the splits that must go back to the enumerator after
    /// `subtask_id` is restored to `restored_checkpoint_id`.
    pub fn get_and_remove_uncheckpointed_assignment(
        &self,
        subtask_id: usize,
        restored_checkpoint_id: Option<u64>,
    ) -> Vec<S> {
        self.lock_state()
            .assignment_tracker
            .get_and_remove_uncheckpointed_assignment(subtask_id, restored_checkpoint_id)
    }

    /// Flink's `attemptReady`; must run on the coordinator thread.
    pub fn attempt_ready(&self, gateway: Arc<dyn SubtaskGateway>) {
        assert!(
            self.failure_sink.coordinator_executor.is_current_thread(),
            "attempt_ready must run on the coordinator thread"
        );
        self.check_and_lazy_initialize();
        let subtask = gateway.subtask();
        let attempt = gateway.execution().attempt_number();
        let mut state = self.lock_state();
        let gateways = state
            .gateways
            .as_mut()
            .expect("the context is lazily initialized");
        assert!(
            !gateways[subtask].contains_key(&attempt),
            "Already have a subtask gateway for {subtask} (#{attempt})."
        );
        gateways[subtask].insert(attempt, gateway);
    }

    /// Flink's `attemptFailed`; must run on the coordinator thread.
    pub fn attempt_failed(&self, subtask_id: usize, attempt_number: usize) {
        assert!(
            self.failure_sink.coordinator_executor.is_current_thread(),
            "attempt_failed must run on the coordinator thread"
        );
        self.check_and_lazy_initialize();
        let mut state = self.lock_state();
        state
            .gateways
            .as_mut()
            .expect("the context is lazily initialized")[subtask_id]
            .remove(&attempt_number);
    }

    /// Flink's `subtaskReset`; must run on the coordinator thread.
    pub fn subtask_reset(&self, subtask_id: usize) {
        assert!(
            self.failure_sink.coordinator_executor.is_current_thread(),
            "subtask_reset must run on the coordinator thread"
        );
        self.check_and_lazy_initialize();
        let mut state = self.lock_state();
        state
            .gateways
            .as_mut()
            .expect("the context is lazily initialized")[subtask_id]
            .clear();
        state.registered_readers.remove(&subtask_id);
        state
            .subtask_has_no_more_splits
            .as_mut()
            .expect("the context is lazily initialized")[subtask_id] = false;
    }

    fn lock_state(&self) -> MutexGuard<'_, ContextState<S>> {
        // A connector-supplied `PartialEq`, `Clone` or `Drop` can panic while a
        // guard is held (they run under the lock by necessity). Java monitors
        // have no poison state, and a failing job must still be able to close;
        // recovering the guard keeps later failover and close calls usable.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn check_and_lazy_initialize(&self) {
        let parallelism = self.operator_context.current_parallelism();
        self.lock_state().check_and_lazy_initialize(parallelism);
    }

    fn check_subtask_index(&self, subtask_index: usize) {
        let parallelism = self.operator_context.current_parallelism();
        assert!(
            subtask_index < parallelism,
            "Subtask index {subtask_index} is out of bounds [0, {parallelism})"
        );
    }

    /// Runs `callable` inline on the coordinator thread, or blocks until the
    /// coordinator executor has run it and returns its value.
    ///
    /// A panic on the executor is re-raised on the caller with `error_message`,
    /// mirroring `FlinkRuntimeException(errorMessage, cause)`.
    fn call_in_coordinator_thread<V, F>(&self, callable: F, error_message: String) -> V
    where
        V: Clone + Send + 'static,
        F: FnOnce() -> V + Send + 'static,
    {
        if self.failure_sink.coordinator_executor.is_current_thread() {
            return match catch_unwind(AssertUnwindSafe(callable)) {
                Ok(value) => value,
                Err(payload) => panic!("{error_message}: {}", panic_message(payload)),
            };
        }

        let result = CompletableFuture::<Result<V, String>>::new();
        let completion = result.clone();
        let executor = Arc::clone(&self.failure_sink.coordinator_executor);
        executor.execute(Box::new(move || {
            match catch_unwind(AssertUnwindSafe(callable)) {
                Ok(value) => completion.complete(Ok(value)),
                Err(payload) => completion.complete_exceptionally(panic_message(payload)),
            }
        }));

        match result.get() {
            Ok(Ok(value)) => value,
            Ok(Err(cause)) | Err(FutureError::Failed(cause)) => {
                panic!("{error_message}: {cause}")
            }
            Err(FutureError::Timeout) => panic!("{error_message}: timed out"),
        }
    }

    fn assign_splits_to_attempts(&self, assignment: &SplitsAssignment<S>) {
        for (subtask, splits) in assignment.assignment() {
            let attempts = self.lock_state().registered_attempts(*subtask);
            for attempt in attempts {
                self.assign_splits_to_attempt(*subtask, attempt, splits);
            }
        }
    }

    fn assign_splits_to_attempt(&self, subtask: usize, attempt: usize, splits: &[S]) {
        if splits.is_empty() {
            return;
        }
        self.check_and_lazy_initialize();
        {
            let state = self.lock_state();
            state.check_attempt_reader_ready(subtask, attempt);
        }

        let add_split_event = AddSplitEvent::new(splits, self.split_serializer.as_ref())
            .unwrap_or_else(|error| panic!("Failed to serialize splits: {error}"));
        let gateway = self.lock_state().gateway(subtask, attempt);
        drop(gateway.send_event(Box::new(add_split_event)));
    }

    fn signal_no_more_splits_to_attempts(&self, subtask: usize) {
        let attempts = self.lock_state().registered_attempts(subtask);
        for attempt in attempts {
            self.signal_no_more_splits_to_attempt(subtask, attempt);
        }
    }

    fn signal_no_more_splits_to_attempt(&self, subtask: usize, attempt: usize) {
        self.check_and_lazy_initialize();
        {
            let state = self.lock_state();
            state.check_attempt_reader_ready(subtask, attempt);
        }
        let gateway = self.lock_state().gateway(subtask, attempt);
        drop(gateway.send_event(Box::new(NoMoreSplitsEvent)));
    }

    fn send_cached_splits_to_newly_registered_reader(&self, subtask: usize, attempt: usize) {
        let cached_splits = self
            .lock_state()
            .assignment_tracker
            .uncheckpointed_assignments()
            .get(&subtask)
            .cloned();
        if let Some(splits) = cached_splits {
            assert!(
                self.supports_concurrent_execution_attempts,
                "No cached split is expected."
            );
            self.assign_splits_to_attempt(subtask, attempt, &splits);
        }
        if self.supports_concurrent_execution_attempts && self.has_no_more_splits(subtask) {
            self.signal_no_more_splits_to_attempt(subtask, attempt);
        }
    }
}

impl<S: SourceSplit + PartialEq + Clone> SplitEnumeratorContext<S> for SourceCoordinatorContext<S> {
    fn send_event_to_source_reader(&self, subtask_id: usize, event: Box<dyn SourceEvent>) {
        assert!(
            !self.supports_concurrent_execution_attempts,
            "The split enumerator must invoke send_event_to_source_reader_attempt to send custom \
             source events when concurrent execution attempts are enabled"
        );
        self.check_subtask_index(subtask_id);
        let wrapper = SourceEventWrapper::new(event);
        let this = self.clone();
        self.call_in_coordinator_thread(
            move || {
                this.check_and_lazy_initialize();
                let gateway = this.lock_state().only_gateway(subtask_id);
                drop(gateway.send_event(Box::new(wrapper)));
            },
            format!("Failed to send event to subtask {subtask_id}"),
        );
    }

    fn send_event_to_source_reader_attempt(
        &self,
        subtask_id: usize,
        attempt_number: usize,
        event: Box<dyn SourceEvent>,
    ) {
        self.check_subtask_index(subtask_id);
        let wrapper = SourceEventWrapper::new(event);
        let this = self.clone();
        self.call_in_coordinator_thread(
            move || {
                this.check_and_lazy_initialize();
                let gateway = this.lock_state().gateway(subtask_id, attempt_number);
                drop(gateway.send_event(Box::new(wrapper)));
            },
            format!("Failed to send event to subtask {subtask_id} (#{attempt_number})"),
        );
    }

    fn current_parallelism(&self) -> usize {
        self.operator_context.current_parallelism()
    }

    fn registered_readers(&self) -> BTreeMap<usize, ReaderInfo<S>> {
        let state = self.lock_state();
        state
            .registered_readers
            .iter()
            .map(|(subtask, attempts)| {
                let earliest = attempts
                    .keys()
                    .next()
                    .expect("a registered subtask always has one attempt");
                (*subtask, attempts[earliest].clone())
            })
            .collect()
    }

    fn registered_readers_of_attempts(&self) -> BTreeMap<usize, BTreeMap<usize, ReaderInfo<S>>> {
        self.lock_state().registered_readers.clone()
    }

    fn assign_splits(&self, assignment: SplitsAssignment<S>) {
        let subtasks: Vec<usize> = assignment.assignment().keys().copied().collect();
        let subtasks_summary = format!("{subtasks:?}");
        let assignment_summary: BTreeMap<usize, Vec<String>> = assignment
            .assignment()
            .iter()
            .map(|(subtask, splits)| {
                (
                    *subtask,
                    splits
                        .iter()
                        .map(|split| split.split_id().to_owned())
                        .collect(),
                )
            })
            .collect();
        let assignment_to_send = assignment.clone();
        let this = self.clone();
        self.call_in_coordinator_thread(
            move || {
                this.check_and_lazy_initialize();
                let missing = {
                    let state = this.lock_state();
                    subtasks
                        .iter()
                        .find(|subtask| !state.registered_readers.contains_key(subtask))
                        .copied()
                };
                if let Some(subtask) = missing {
                    panic!(
                        "Cannot assign splits {:?} to subtask {subtask} because the subtask is \
                         not registered.",
                        assignment_summary[&subtask]
                    );
                }
                this.lock_state()
                    .assignment_tracker
                    .record_split_assignment(assignment);
                this.assign_splits_to_attempts(&assignment_to_send);
            },
            format!("Failed to assign splits to subtasks {subtasks_summary}"),
        );
    }

    fn signal_no_more_splits(&self, subtask: usize) {
        self.check_subtask_index(subtask);
        let this = self.clone();
        self.call_in_coordinator_thread(
            move || {
                this.check_and_lazy_initialize();
                this.lock_state()
                    .subtask_has_no_more_splits
                    .as_mut()
                    .expect("the context is lazily initialized")[subtask] = true;
                this.signal_no_more_splits_to_attempts(subtask);
            },
            format!("Failed to send 'NoMoreSplits' to reader {subtask}"),
        );
    }

    fn run_in_coordinator_thread(&self, runnable: Box<dyn FnOnce() + Send + 'static>) {
        let executor = Arc::clone(&self.failure_sink.coordinator_executor);
        let sink = Arc::clone(&self.failure_sink);
        executor.execute(Box::new(move || {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(runnable)) {
                let name = sink.coordinator_executor.name();
                sink.fail_if_open(format!(
                    "Uncaught exception in Source Coordinator Executor {name}: {}",
                    panic_message(payload)
                ));
            }
        }));
    }

    fn call_async_boxed(
        &self,
        callable: koral_connector_api::BoxedCallable,
        handler: koral_connector_api::BoxedHandler,
    ) {
        self.notifier.notify_ready_async(callable, handler);
    }

    fn call_async_periodic_boxed(
        &self,
        callable: koral_connector_api::BoxedPeriodicCallable,
        handler: koral_connector_api::BoxedHandler,
        initial_delay: std::time::Duration,
        period: std::time::Duration,
    ) {
        self.notifier
            .notify_ready_async_periodic(callable, handler, initial_delay, period);
    }
}

struct CoordinatorState<S: SourceSplit, C> {
    enumerator: Option<Box<dyn SplitEnumerator<S, C>>>,
    started: bool,
    /// Whether an enumerator has been created or restored. The enumerator is
    /// temporarily `None` while an event-loop action runs, so the caller-side
    /// check must not read the `Option` directly.
    has_enumerator: bool,
    /// Set by `close`. An action that returns after close must close the
    /// enumerator it checked out instead of storing it back for nobody.
    closed: bool,
}

/// Flink `SourceCoordinator`.
///
/// `R` is the `Source::Record` associated type. Flink wildcards it
/// (`Source<?, SplitT, EnumChkT>`); Rust must name it to build the trait object.
pub struct SourceCoordinator<S: SourceSplit + PartialEq + Clone, C, R> {
    operator_name: String,
    source: Box<dyn Source<Record = R, Split = S, EnumCheckpoint = C>>,
    split_serializer: Arc<dyn SimpleVersionedSerializer<S> + Send + Sync>,
    enum_checkpoint_serializer: Arc<dyn SimpleVersionedSerializer<C> + Send + Sync>,
    context: Arc<SourceCoordinatorContext<S>>,
    state: Arc<Mutex<CoordinatorState<S, C>>>,
}

impl<S, C, R> SourceCoordinator<S, C, R>
where
    S: SourceSplit + PartialEq + Clone + 'static,
    C: 'static,
    R: 'static,
{
    /// Creates a coordinator for one source and its already-built context.
    pub fn new(
        operator_name: impl Into<String>,
        source: Box<dyn Source<Record = R, Split = S, EnumCheckpoint = C>>,
        context: Arc<SourceCoordinatorContext<S>>,
    ) -> Self {
        let split_serializer = source.split_serializer();
        let enum_checkpoint_serializer = source.enumerator_checkpoint_serializer();
        Self {
            operator_name: operator_name.into(),
            source,
            split_serializer,
            enum_checkpoint_serializer,
            context,
            state: Arc::new(Mutex::new(CoordinatorState {
                enumerator: None,
                started: false,
                has_enumerator: false,
                closed: false,
            })),
        }
    }

    /// The coordinator's context, for tests and the provider.
    pub fn context(&self) -> &Arc<SourceCoordinatorContext<S>> {
        &self.context
    }

    /// Whether an enumerator has been created or restored.
    pub fn has_enumerator(&self) -> bool {
        self.lock_state().has_enumerator
    }

    fn lock_state(&self) -> MutexGuard<'_, CoordinatorState<S, C>> {
        self.state
            .lock()
            .expect("the source coordinator state lock is never poisoned here")
    }

    /// Runs `action` on the coordinator executor with mutable access to the
    /// enumerator, failing the job on an error or panic, as Flink's
    /// `runInEventLoop` does.
    fn run_in_event_loop<F>(&self, action: F, action_name: String)
    where
        F: FnOnce(
                &mut dyn SplitEnumerator<S, C>,
                &SourceCoordinatorContext<S>,
            ) -> Result<(), SourceError>
            + Send
            + 'static,
    {
        // The caller-side checks mirror Flink's `ensureStarted` and its
        // `enumerator == null` guard. The enumerator itself is taken out of the
        // state only inside the executor task, so back-to-back calls are still
        // queued rather than dropped.
        {
            let (started, has_enumerator, closed) = {
                let state = self.lock_state();
                (state.started, state.has_enumerator, state.closed)
            };
            assert!(started, "The coordinator has not started yet.");
            if !has_enumerator || closed {
                return;
            }
        }

        let state = Arc::clone(&self.state);
        let context = Arc::clone(&self.context);
        let operator_name = self.operator_name.clone();
        self.context.run_in_coordinator_thread(Box::new(move || {
            // Holding the state guard across connector code would poison the
            // mutex when that code panics; Flink's monitor has no poison state
            // and its catch simply fails the job and continues to close. The
            // action never touches `state`.
            let enumerator = state
                .lock()
                .expect("the source coordinator state lock is never poisoned here")
                .enumerator
                .take();
            let Some(mut enumerator) = enumerator else {
                return;
            };
            let outcome = catch_unwind(AssertUnwindSafe(|| action(enumerator.as_mut(), &context)));
            // Put the enumerator back before failing the job so close can still
            // release it. A panicking action abandons its partial mutation, as
            // Java's caught exception does.
            let should_close = {
                let mut state = state
                    .lock()
                    .expect("the source coordinator state lock is never poisoned here");
                state.enumerator = Some(enumerator);
                state.closed
            };
            if should_close {
                // `close` ran while this action held the enumerator. Close it
                // here instead of leaving it open with `has_enumerator == false`.
                let enumerator = state
                    .lock()
                    .expect("the source coordinator state lock is never poisoned here")
                    .enumerator
                    .take();
                if let Some(mut enumerator) = enumerator {
                    let _ = catch_unwind(AssertUnwindSafe(|| enumerator.close()));
                }
            }
            if context.is_closed() {
                return;
            }
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(error)) => context.fail_job(format!(
                    "Uncaught exception in the SplitEnumerator for source {operator_name} \
                         while {action_name}. Triggering job failover: {error}"
                )),
                Err(payload) => context.fail_job(format!(
                    "Uncaught exception in the SplitEnumerator for source {operator_name} \
                         while {action_name}. Triggering job failover: {}",
                    panic_message(payload)
                )),
            }
        }));
    }

    fn deserialize_checkpoint(&self, bytes: &[u8]) -> Result<C, SourceError> {
        let mut input = bytes;
        let coordinator_serde_version =
            SourceCoordinatorSerdeUtils::read_and_verify_coordinator_serde_version(&mut input)?;
        let enum_serializer_version = read_i32(&mut input)?;
        let serialized_size = read_i32(&mut input)?;
        let serialized_size = usize::try_from(serialized_size)
            .map_err(|_| corrupt("the enumerator checkpoint length is negative"))?;
        if input.len() < serialized_size {
            return Err(
                corrupt("the enumerator checkpoint is shorter than its length field").into(),
            );
        }
        let (serialized, rest) = input.split_at(serialized_size);
        if coordinator_serde_version != SourceCoordinatorSerdeUtils::VERSION_0 && !rest.is_empty() {
            return Err(corrupt("Unexpected trailing bytes in enumerator checkpoint data").into());
        }
        Ok(self
            .enum_checkpoint_serializer
            .deserialize(enum_serializer_version, serialized)?)
    }
}

impl<S, C, R> coordination::OperatorCoordinator for SourceCoordinator<S, C, R>
where
    S: SourceSplit + PartialEq + Clone + 'static,
    C: 'static,
    R: 'static,
{
    fn start(&mut self) -> Result<(), SourceError> {
        {
            let mut state = self.lock_state();
            state.started = true;
            if !state.has_enumerator {
                drop(state);
                let context_handle = Arc::clone(&self.context);
                let enumerator_context: Arc<dyn SplitEnumeratorContext<S>> = context_handle;
                let created = catch_unwind(AssertUnwindSafe(|| {
                    self.source.create_enumerator(enumerator_context)
                }));
                let enumerator = match created {
                    Ok(Ok(enumerator)) => enumerator,
                    Ok(Err(error)) => {
                        self.context.fail_job(format!(
                            "Failed to create Source Enumerator for source {}: {error}",
                            self.operator_name
                        ));
                        return Ok(());
                    }
                    Err(payload) => {
                        self.context.fail_job(format!(
                            "Failed to create Source Enumerator for source {}: {}",
                            self.operator_name,
                            panic_message(payload)
                        ));
                        return Ok(());
                    }
                };
                let mut state = self.lock_state();
                state.enumerator = Some(enumerator);
                state.has_enumerator = true;
            }
        }

        self.run_in_event_loop(
            |enumerator, _context| {
                enumerator.start();
                Ok(())
            },
            "starting the SplitEnumerator".to_owned(),
        );
        Ok(())
    }

    fn close(&mut self) -> Result<(), SourceError> {
        let enumerator = {
            let mut state = self.lock_state();
            state.closed = true;
            if state.started {
                state.has_enumerator = false;
                state.enumerator.take()
            } else {
                None
            }
        };
        if let Some(mut enumerator) = enumerator {
            // Flink's `closeQuietly` swallows both the checked error and a
            // runtime exception from `close`; the context must close either way.
            let _ = catch_unwind(AssertUnwindSafe(|| enumerator.close()));
        }
        self.context.close();
        Ok(())
    }

    fn handle_event_from_operator(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), SourceError> {
        let split_serializer = Arc::clone(&self.split_serializer);
        self.run_in_event_loop(
            move |enumerator, context| {
                let event: Box<dyn Any> = event;
                if event.is::<RequestSplitEvent>() {
                    let event = event
                        .downcast::<RequestSplitEvent>()
                        .expect("the event type was just checked");
                    if !context.has_no_more_splits(subtask) {
                        enumerator.handle_split_request(subtask, event.hostname());
                    }
                    return Ok(());
                }
                if event.is::<SourceEventWrapper>() {
                    let event = event
                        .downcast::<SourceEventWrapper>()
                        .expect("the event type was just checked");
                    assert!(
                        !context.is_concurrent_execution_attempts_supported(),
                        "The split enumerator must implement attempt-aware source event handling \
                         when concurrent execution attempts are enabled"
                    );
                    enumerator.handle_source_event(subtask, event.into_source_event());
                    return Ok(());
                }
                if event.is::<ReaderRegistrationEvent>() {
                    let event = event
                        .downcast::<ReaderRegistrationEvent>()
                        .expect("the event type was just checked");
                    assert_eq!(
                        subtask,
                        event.subtask_id(),
                        "the registration event subtask must match the sending subtask"
                    );
                    let existed = context
                        .registered_readers_of_attempts()
                        .contains_key(&subtask);
                    let mut splits = Vec::with_capacity(event.splits().len());
                    for serialized in event.splits() {
                        splits.push(
                            split_serializer.deserialize(split_serializer.version(), serialized)?,
                        );
                    }
                    context.register_source_reader(
                        subtask,
                        attempt_number,
                        event.location().to_owned(),
                        splits,
                    );
                    if !existed {
                        enumerator.add_reader(subtask);
                    }
                    return Ok(());
                }
                Err("Unrecognized Operator Event".into())
            },
            format!("handling operator event from subtask {subtask} (#{attempt_number})"),
        );
        Ok(())
    }

    fn checkpoint_coordinator(
        &mut self,
        checkpoint_id: u64,
        result: CompletableFuture<Vec<u8>>,
    ) -> Result<(), SourceError> {
        let operator_name = self.operator_name.clone();
        let enum_checkpoint_serializer = Arc::clone(&self.enum_checkpoint_serializer);
        self.run_in_event_loop(
            move |enumerator, context| {
                context.on_checkpoint(checkpoint_id);
                match write_checkpoint_bytes(
                    enumerator,
                    checkpoint_id,
                    enum_checkpoint_serializer.as_ref(),
                ) {
                    Ok(bytes) => {
                        result.complete(bytes);
                        Ok(())
                    }
                    Err(error) => {
                        result.complete_exceptionally(format!(
                            "Failed to checkpoint SplitEnumerator for source {operator_name}: {error}"
                        ));
                        Ok(())
                    }
                }
            },
            format!("taking checkpoint {checkpoint_id}"),
        );
        Ok(())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) {
        self.run_in_event_loop(
            move |enumerator, context| {
                context.on_checkpoint_complete(checkpoint_id);
                enumerator.notify_checkpoint_complete(checkpoint_id)
            },
            format!("notifying the enumerator of completion of checkpoint {checkpoint_id}"),
        );
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) {
        self.run_in_event_loop(
            move |enumerator, _context| {
                enumerator.notify_checkpoint_aborted(checkpoint_id);
                Ok(())
            },
            "calling notifyCheckpointAborted()".to_owned(),
        );
    }

    fn reset_to_checkpoint(
        &mut self,
        checkpoint_id: Option<u64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), SourceError> {
        {
            let (started, has_enumerator) = {
                let state = self.lock_state();
                (state.started, state.has_enumerator)
            };
            assert!(
                !started,
                "The coordinator can only be reset if it was not yet started"
            );
            assert!(
                !has_enumerator,
                "The coordinator already has an enumerator before it started"
            );
        }

        let Some(checkpoint_data) = checkpoint_data else {
            return Ok(());
        };
        assert!(
            checkpoint_id.is_some(),
            "batch snapshots are not ported; a checkpoint id is required"
        );
        let enumerator_checkpoint = self.deserialize_checkpoint(checkpoint_data)?;
        let context_handle = Arc::clone(&self.context);
        let enumerator_context: Arc<dyn SplitEnumeratorContext<S>> = context_handle;
        let enumerator = self
            .source
            .restore_enumerator(enumerator_context, enumerator_checkpoint)?;
        let mut state = self.lock_state();
        state.enumerator = Some(enumerator);
        state.has_enumerator = true;
        Ok(())
    }

    fn subtask_reset(&mut self, subtask: usize, checkpoint_id: Option<u64>) {
        self.run_in_event_loop(
            move |enumerator, context| {
                context.subtask_reset(subtask);
                let splits_to_add_back =
                    context.get_and_remove_uncheckpointed_assignment(subtask, checkpoint_id);
                enumerator.add_splits_back(splits_to_add_back, subtask);
                Ok(())
            },
            format!("handling subtask {subtask} recovery to checkpoint {checkpoint_id:?}"),
        );
    }

    fn execution_attempt_failed(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        reason: Option<String>,
    ) {
        let _ = reason;
        self.run_in_event_loop(
            move |_enumerator, context| {
                context.unregister_source_reader(subtask, attempt_number);
                context.attempt_failed(subtask, attempt_number);
                Ok(())
            },
            format!("handling subtask {subtask} (#{attempt_number}) failure"),
        );
    }

    fn execution_attempt_ready(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        gateway: Arc<dyn SubtaskGateway>,
    ) {
        assert_eq!(subtask, gateway.subtask());
        assert_eq!(attempt_number, gateway.execution().attempt_number());
        self.run_in_event_loop(
            move |_enumerator, context| {
                context.attempt_ready(gateway);
                Ok(())
            },
            format!("making event gateway to subtask {subtask} (#{attempt_number}) available"),
        );
    }

    fn supports_batch_snapshot(&self) -> bool {
        // `SupportsBatchSnapshot` is not ported with batch snapshots.
        assert!(
            self.has_enumerator(),
            "The coordinator enumerator has not been created yet."
        );
        false
    }
}

fn write_checkpoint_bytes<S, C>(
    enumerator: &mut dyn SplitEnumerator<S, C>,
    checkpoint_id: u64,
    serializer: &dyn SimpleVersionedSerializer<C>,
) -> Result<Vec<u8>, SourceError>
where
    S: SourceSplit,
{
    let enumerator_checkpoint = enumerator.snapshot_state(checkpoint_id)?;
    let serialized = serializer.serialize(&enumerator_checkpoint)?;
    let length = i32::try_from(serialized.len())
        .map_err(|_| corrupt("the enumerator checkpoint exceeds the i32 length field"))?;

    let mut out = Vec::with_capacity(serialized.len() + 12);
    SourceCoordinatorSerdeUtils::write_coordinator_serde_version(&mut out);
    out.extend_from_slice(&serializer.version().to_be_bytes());
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(&serialized);
    Ok(out)
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "the coordinator action panicked".to_owned()
    }
}
