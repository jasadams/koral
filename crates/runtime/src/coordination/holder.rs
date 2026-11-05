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
// Modified for Koral from flink-runtime operators/coordination/
// {OperatorCoordinatorHolder,SubtaskGatewayImpl,AcknowledgeCheckpointEvent}.java
// and coordination/util/IncompleteFuturesTracker.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's operator-coordinator holder and its event valve.
//!
//! The holder wraps one coordinator on its injected coordinator executor. Its
//! gateways are the event valve: marking a checkpoint blocks later events until
//! the checkpoint completes or aborts, and a checkpoint only completes after the
//! events sent before it have been acknowledged. Flink's `SubtaskAccess`, the
//! scheduler main-thread executor and the coordinator store are replaced by
//! injected contracts.
//!
//! The injected executor must queue its tasks: a result listener that re-enters
//! the holder would deadlock if `execute` ran inline while a user callback is
//! active.

use crate::concurrent::{CompletableFuture, FutureError, all_of};
use crate::coordination::{
    CoordinatorExecutor, ExecutionAttemptId, OperatorCoordinator, OperatorEvent, SubtaskGateway,
};
use crate::jobgraph::OperatorId;
use koral_connector_api::SourceError;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// The stored checkpoint state of one operator coordinator.
pub type CoordinatorState = Vec<u8>;

/// Flink `SubtaskAccess`: the holder's view of one execution attempt of a
/// subtask. The composition root supplies the event transport.
pub trait SubtaskAccess: Send + Sync {
    fn attempt(&self) -> ExecutionAttemptId;

    fn subtask(&self) -> usize;

    fn is_running(&self) -> bool;

    fn send_event(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()>;
}

/// Flink `SubtaskAccess.SubtaskAccessFactory`.
pub trait SubtaskAccessFactory: Send + Sync {
    fn accesses_for_subtask(&self, subtask: usize) -> Vec<Arc<dyn SubtaskAccess>>;
}

/// Flink `AcknowledgeCheckpointEvent`: a task acknowledges that it received the
/// checkpoint barrier; the holder opens the gateway for that checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AcknowledgeCheckpointEvent {
    checkpoint_id: i64,
}

impl AcknowledgeCheckpointEvent {
    pub const fn new(checkpoint_id: i64) -> Self {
        Self { checkpoint_id }
    }

    pub const fn checkpoint_id(self) -> i64 {
        self.checkpoint_id
    }
}

/// Flink `OperatorCoordinatorCheckpointContext`: the checkpoint coordinator's
/// view of a coordinator holder.
pub trait OperatorCoordinatorCheckpointContext: Send + Sync {
    fn operator_id(&self) -> OperatorId;

    fn current_parallelism(&self) -> usize;

    fn max_parallelism(&self) -> i32;

    /// Starts one coordinator checkpoint on the coordinator thread.
    fn checkpoint_coordinator(
        &self,
        checkpoint_id: i64,
        result: CompletableFuture<CoordinatorState>,
    );

    fn notify_checkpoint_complete(&self, checkpoint_id: i64);

    fn notify_checkpoint_aborted(&self, checkpoint_id: i64);

    /// Restores the coordinator. `None` is Flink's `NO_CHECKPOINT`.
    fn reset_to_checkpoint(
        &self,
        checkpoint_id: Option<i64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), SourceError>;

    /// Opens the gateways blocked by the latest aborted trigger.
    fn abort_current_triggering(&self);

    fn subtask_reset(&self, subtask: usize, checkpoint_id: Option<i64>);
}

struct HolderInner {
    operator_id: OperatorId,
    coordinator: Mutex<Box<dyn OperatorCoordinator>>,
    main_executor: Arc<dyn CoordinatorExecutor>,
    task_accesses: Arc<dyn SubtaskAccessFactory>,
    parallelism: usize,
    max_parallelism: i32,
    gateways: Mutex<BTreeMap<usize, Arc<SubtaskGatewayImpl>>>,
    incomplete: Arc<IncompleteFuturesTracker>,
}

/// Flink `OperatorCoordinatorHolder`.
pub struct OperatorCoordinatorHolder {
    inner: Arc<HolderInner>,
}

impl OperatorCoordinatorHolder {
    pub fn create(
        operator_id: OperatorId,
        coordinator: Box<dyn OperatorCoordinator>,
        main_executor: Arc<dyn CoordinatorExecutor>,
        task_accesses: Arc<dyn SubtaskAccessFactory>,
        parallelism: usize,
        max_parallelism: i32,
    ) -> Arc<Self> {
        let holder = Arc::new(Self {
            inner: Arc::new(HolderInner {
                operator_id,
                coordinator: Mutex::new(coordinator),
                main_executor,
                task_accesses,
                parallelism,
                max_parallelism,
                gateways: Mutex::new(BTreeMap::new()),
                incomplete: Arc::new(IncompleteFuturesTracker::new()),
            }),
        });
        holder.setup_all_subtask_gateways();
        holder
    }

    pub fn operator_id(&self) -> OperatorId {
        self.inner.operator_id
    }

    pub fn current_parallelism(&self) -> usize {
        self.inner.parallelism
    }

    pub fn max_parallelism(&self) -> i32 {
        self.inner.max_parallelism
    }

    pub fn start(&self) {
        self.inner.assert_main_thread();
        self.inner
            .lock_coordinator()
            .start()
            .unwrap_or_else(|error| panic!("Error from OperatorCoordinator: {error}"));
    }

    pub fn close(&self) {
        self.inner
            .lock_coordinator()
            .close()
            .unwrap_or_else(|error| panic!("Error from OperatorCoordinator: {error}"));
    }

    pub fn handle_event_from_operator(
        &self,
        subtask: usize,
        attempt_number: usize,
        event: Box<dyn OperatorEvent>,
    ) {
        self.inner.assert_main_thread();
        // The blanket `impl<T: Any + Send> OperatorEvent for T` also matches
        // `Box<dyn OperatorEvent>`; dereference so the dynamic event is inspected.
        if let Some(acknowledge) = (*event)
            .as_any()
            .downcast_ref::<AcknowledgeCheckpointEvent>()
        {
            if let Some(gateway) = self.inner.gateway(subtask) {
                gateway.open_and_unmark_checkpoint(acknowledge.checkpoint_id());
            }
            return;
        }
        self.inner
            .lock_coordinator()
            .handle_event_from_operator(subtask, attempt_number, event)
            .unwrap_or_else(|error| panic!("Error from OperatorCoordinator: {error}"));
    }

    pub fn execution_attempt_failed(
        &self,
        subtask: usize,
        attempt_number: usize,
        reason: Option<String>,
    ) {
        self.inner.assert_main_thread();
        let reason = reason.unwrap_or_else(|| "task failed".to_owned());
        self.inner.incomplete.fail_all_futures(reason.clone());
        self.inner.lock_coordinator().execution_attempt_failed(
            subtask,
            attempt_number,
            Some(reason),
        );
    }

    /// Signals that a subtask attempt has switched to running. Flink waits for
    /// `hasSwitchedToRunning()`; the composition root calls this entry point
    /// instead and the holder recreates the gateway and notifies the
    /// coordinator.
    pub fn subtask_ready(&self, subtask: usize) {
        self.inner.assert_main_thread();
        self.inner.setup_subtask_gateway(subtask);
    }

    /// The number of events whose send is still incomplete, for tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn tracked_event_count(&self) -> usize {
        self.inner.incomplete.tracked_count()
    }

    /// The checkpoint ids the given subtask's gateway still considers marked.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn marked_checkpoint_ids_for_testing(&self, subtask: usize) -> Vec<i64> {
        self.inner
            .gateway(subtask)
            .map(|gateway| gateway.state().marked_checkpoints.iter().copied().collect())
            .unwrap_or_default()
    }

    pub fn subtask_reset(&self, subtask: usize, checkpoint_id: Option<i64>) {
        self.inner.assert_main_thread();
        self.inner.setup_subtask_gateway(subtask);
        self.inner
            .lock_coordinator()
            .subtask_reset(subtask, checkpoint_id.map(|id| id as u64));
    }

    fn setup_all_subtask_gateways(&self) {
        for subtask in 0..self.inner.parallelism {
            self.inner.setup_subtask_gateway(subtask);
        }
    }
}

impl HolderInner {
    fn setup_all_subtask_gateways(&self) {
        for subtask in 0..self.parallelism {
            self.setup_subtask_gateway(subtask);
        }
    }

    fn assert_main_thread(&self) {
        assert!(
            self.main_executor.is_current_thread(),
            "The OperatorCoordinatorHolder must be called on the coordinator thread"
        );
    }

    fn lock_coordinator(&self) -> std::sync::MutexGuard<'_, Box<dyn OperatorCoordinator>> {
        self.coordinator
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn gateway_snapshot(&self) -> Vec<Arc<SubtaskGatewayImpl>> {
        self.gateways
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    fn gateway(&self, subtask: usize) -> Option<Arc<SubtaskGatewayImpl>> {
        self.gateways
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&subtask)
            .cloned()
    }

    fn setup_subtask_gateway(&self, subtask: usize) {
        for access in self.task_accesses.accesses_for_subtask(subtask) {
            let gateway = Arc::new(SubtaskGatewayImpl::new(
                Arc::clone(&access),
                Arc::clone(&self.main_executor),
                Arc::clone(&self.incomplete),
            ));
            self.gateways
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(subtask, Arc::clone(&gateway));
            if access.is_running() {
                self.lock_coordinator().execution_attempt_ready(
                    subtask,
                    access.attempt().attempt_number(),
                    gateway as Arc<dyn SubtaskGateway>,
                );
            }
        }
    }

    fn checkpoint_coordinator_internal(
        self: Arc<Self>,
        checkpoint_id: i64,
        result: CompletableFuture<CoordinatorState>,
    ) {
        self.assert_main_thread();
        debug_assert!(checkpoint_id >= 0, "checkpoint ids are non-negative");
        let coordinator_checkpoint = CompletableFuture::<CoordinatorState>::new();
        let inner = Arc::clone(&self);
        let external = result.clone();
        coordinator_checkpoint
            .clone()
            .when_complete(Box::new(move |outcome| {
                let inner = Arc::clone(&inner);
                let external = external.clone();
                let executor = Arc::clone(&inner.main_executor);
                executor.execute(Box::new(move || match outcome {
                    Err(error) => external.complete_exceptionally(error.to_string()),
                    Ok(state) => {
                        if inner.close_gateways(checkpoint_id) {
                            inner.complete_checkpoint_once_events_are_done(
                                checkpoint_id,
                                external,
                                state,
                            );
                        } else {
                            external.complete_exceptionally("Cannot close gateway".to_owned());
                        }
                    }
                }));
            }));

        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for gateway in self
                .gateways
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .values()
            {
                gateway.mark_for_checkpoint(checkpoint_id);
            }
            self.lock_coordinator()
                .checkpoint_coordinator(checkpoint_id as u64, coordinator_checkpoint.clone())
        }));
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(error)) => coordinator_checkpoint.complete_exceptionally(error.to_string()),
            Err(payload) => {
                let message = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| {
                        payload
                            .downcast_ref::<&str>()
                            .map(|text| (*text).to_owned())
                    })
                    .unwrap_or_else(|| "coordinator checkpoint failed".to_owned());
                result.complete_exceptionally(message);
            }
        }
    }

    fn close_gateways(&self, checkpoint_id: i64) -> bool {
        let gateways = self
            .gateways
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut closed = 0;
        for gateway in gateways.values() {
            if gateway.try_close_gateway(checkpoint_id) {
                closed += 1;
            }
        }
        if closed != 0 && closed != gateways.len() {
            panic!(
                "Some subtask gateway can be closed while others cannot. There might be a bug here."
            );
        }
        closed != 0
    }

    fn complete_checkpoint_once_events_are_done(
        &self,
        _checkpoint_id: i64,
        result: CompletableFuture<CoordinatorState>,
        state: CoordinatorState,
    ) {
        let pending = self.incomplete.take_incomplete_and_reset();
        if pending.is_empty() {
            result.complete(state);
            return;
        }
        all_of(pending).when_complete(Box::new(move |outcome| match outcome {
            Ok(_) => result.complete(state),
            Err(_) => result.complete_exceptionally(
                "Failing OperatorCoordinator checkpoint because some OperatorEvents before this checkpoint barrier were not received by the target tasks.",
            ),
        }));
    }

    fn notify_checkpoint_complete(self: &Arc<Self>, checkpoint_id: i64) {
        let inner = Arc::clone(self);
        self.main_executor.execute(Box::new(move || {
            for gateway in inner.gateway_snapshot() {
                gateway.open_and_unmark_checkpoint(checkpoint_id);
            }
            inner
                .lock_coordinator()
                .notify_checkpoint_complete(checkpoint_id as u64);
        }));
    }

    fn notify_checkpoint_aborted(self: &Arc<Self>, checkpoint_id: i64) {
        let inner = Arc::clone(self);
        self.main_executor.execute(Box::new(move || {
            for gateway in inner.gateway_snapshot() {
                gateway.open_and_unmark_checkpoint(checkpoint_id);
            }
            inner
                .lock_coordinator()
                .notify_checkpoint_aborted(checkpoint_id as u64);
        }));
    }

    fn abort_current_triggering(self: &Arc<Self>) {
        let inner = Arc::clone(self);
        self.main_executor.execute(Box::new(move || {
            for gateway in inner.gateway_snapshot() {
                gateway.open_and_unmark_last_checkpoint_if_any();
            }
        }));
    }

    fn reset_to_checkpoint(
        self: &Arc<Self>,
        checkpoint_id: Option<i64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), SourceError> {
        self.assert_main_thread();
        for gateway in self.gateway_snapshot() {
            gateway.open_gateway_and_unmark_all();
        }
        // Flink recreates every gateway and notifies the coordinator of each
        // running attempt before resetting it, so the coordinator never keeps
        // gateways of the old execution attempts.
        self.setup_all_subtask_gateways();
        self.lock_coordinator()
            .reset_to_checkpoint(checkpoint_id.map(|id| id as u64), checkpoint_data)
    }
}

impl OperatorCoordinatorCheckpointContext for OperatorCoordinatorHolder {
    fn operator_id(&self) -> OperatorId {
        self.inner.operator_id
    }

    fn current_parallelism(&self) -> usize {
        self.inner.parallelism
    }

    fn max_parallelism(&self) -> i32 {
        self.inner.max_parallelism
    }

    fn checkpoint_coordinator(
        &self,
        checkpoint_id: i64,
        result: CompletableFuture<CoordinatorState>,
    ) {
        let inner = Arc::clone(&self.inner);
        self.inner.main_executor.execute(Box::new(move || {
            inner.checkpoint_coordinator_internal(checkpoint_id, result)
        }));
    }

    fn notify_checkpoint_complete(&self, checkpoint_id: i64) {
        self.inner.notify_checkpoint_complete(checkpoint_id);
    }

    fn notify_checkpoint_aborted(&self, checkpoint_id: i64) {
        self.inner.notify_checkpoint_aborted(checkpoint_id);
    }

    fn reset_to_checkpoint(
        &self,
        checkpoint_id: Option<i64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), SourceError> {
        self.inner
            .reset_to_checkpoint(checkpoint_id, checkpoint_data)
    }

    fn abort_current_triggering(&self) {
        self.inner.abort_current_triggering();
    }

    fn subtask_reset(&self, subtask: usize, checkpoint_id: Option<i64>) {
        OperatorCoordinatorHolder::subtask_reset(self, subtask, checkpoint_id);
    }
}

struct BlockedEvent {
    event: Box<dyn OperatorEvent>,
    result: CompletableFuture<()>,
}

struct GatewayState {
    blocked_events: BTreeMap<i64, Vec<BlockedEvent>>,
    marked_checkpoints: BTreeSet<i64>,
    latest_attempted_checkpoint: i64,
}

const NO_CHECKPOINT_ID: i64 = i64::MIN;

struct SubtaskGatewayImpl {
    access: Arc<dyn SubtaskAccess>,
    main_executor: Arc<dyn CoordinatorExecutor>,
    incomplete: Arc<IncompleteFuturesTracker>,
    state: Mutex<GatewayState>,
}

impl SubtaskGatewayImpl {
    fn new(
        access: Arc<dyn SubtaskAccess>,
        main_executor: Arc<dyn CoordinatorExecutor>,
        incomplete: Arc<IncompleteFuturesTracker>,
    ) -> Self {
        Self {
            access,
            main_executor,
            incomplete,
            state: Mutex::new(GatewayState {
                blocked_events: BTreeMap::new(),
                marked_checkpoints: BTreeSet::new(),
                latest_attempted_checkpoint: NO_CHECKPOINT_ID,
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, GatewayState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn assert_main_thread(&self) {
        assert!(
            self.main_executor.is_current_thread(),
            "SubtaskGateway operations must run on the coordinator thread"
        );
    }

    fn dispatch(&self, event: Box<dyn OperatorEvent>, result: CompletableFuture<()>) {
        let send = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.access.send_event(event)
        }));
        match send {
            Ok(send) => {
                send.when_complete(Box::new(
                    move |outcome: Result<(), FutureError>| match outcome {
                        Ok(()) => result.complete(()),
                        Err(error) => result.complete_exceptionally(error.to_string()),
                    },
                ))
            }
            Err(payload) => {
                let message = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| {
                        payload
                            .downcast_ref::<&str>()
                            .map(|text| (*text).to_owned())
                    })
                    .unwrap_or_else(|| "operator event send panicked".to_owned());
                result.complete_exceptionally(message);
            }
        }
    }

    fn mark_for_checkpoint(&self, checkpoint_id: i64) {
        self.assert_main_thread();
        let mut state = self.state();
        if checkpoint_id > state.latest_attempted_checkpoint {
            state.marked_checkpoints.insert(checkpoint_id);
            state.latest_attempted_checkpoint = checkpoint_id;
            return;
        }
        panic!(
            "Regressing checkpoint IDs. Previous checkpointId = {}, new checkpointId = {}",
            state.latest_attempted_checkpoint, checkpoint_id
        );
    }

    fn try_close_gateway(&self, checkpoint_id: i64) -> bool {
        self.assert_main_thread();
        let mut state = self.state();
        if state.marked_checkpoints.contains(&checkpoint_id) {
            state.blocked_events.entry(checkpoint_id).or_default();
            true
        } else {
            false
        }
    }

    fn open_and_unmark_checkpoint(&self, checkpoint_id: i64) {
        self.assert_main_thread();
        let mut state = self.state();
        if state.latest_attempted_checkpoint < checkpoint_id {
            panic!(
                "Trying to open gateway for unseen checkpoint: latest known checkpoint = {}, incoming checkpoint = {}",
                state.latest_attempted_checkpoint, checkpoint_id
            );
        }
        if !state.marked_checkpoints.contains(&checkpoint_id) {
            return;
        }
        let is_first = state.blocked_events.keys().next().copied() == Some(checkpoint_id);
        let events = state
            .blocked_events
            .remove(&checkpoint_id)
            .unwrap_or_default();
        // Flink unmarks the checkpoint on every path, including when this is
        // the first blocked checkpoint and its events are dispatched below.
        state.marked_checkpoints.remove(&checkpoint_id);
        if !is_first && !events.is_empty() {
            if let Some(previous) = state
                .blocked_events
                .range(..checkpoint_id)
                .next_back()
                .map(|(id, _)| *id)
            {
                state
                    .blocked_events
                    .get_mut(&previous)
                    .expect("the previous checkpoint exists")
                    .extend(events);
            }
            return;
        }
        drop(state);
        for blocked in events {
            self.dispatch(blocked.event, blocked.result);
        }
    }

    fn open_gateway_and_unmark_all(&self) {
        self.assert_main_thread();
        let mut state = self.state();
        let mut events = Vec::new();
        for (_, blocked) in std::mem::take(&mut state.blocked_events) {
            events.extend(blocked);
        }
        state.marked_checkpoints.clear();
        drop(state);
        for blocked in events {
            self.dispatch(blocked.event, blocked.result);
        }
    }

    fn open_and_unmark_last_checkpoint_if_any(&self) {
        self.assert_main_thread();
        let last = self.state().marked_checkpoints.last().copied();
        if let Some(last) = last {
            self.open_and_unmark_checkpoint(last);
        }
    }
}

impl SubtaskGateway for SubtaskGatewayImpl {
    fn send_event(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()> {
        self.assert_main_thread();
        if !self.access.is_running() {
            panic!("SubtaskGateway is not ready, task not yet running.");
        }
        let result = CompletableFuture::new();
        let mut event = Some(event);
        let blocked = {
            let mut state = self.state();
            if state.blocked_events.is_empty() {
                false
            } else {
                let blocked_event = BlockedEvent {
                    event: event.take().expect("the event is not yet dispatched"),
                    result: result.clone(),
                };
                state
                    .blocked_events
                    .last_entry()
                    .expect("a blocked checkpoint exists")
                    .get_mut()
                    .push(blocked_event);
                true
            }
        };
        if !blocked {
            self.dispatch(
                event.take().expect("the event is not yet dispatched"),
                result.clone(),
            );
        }
        self.incomplete.track(result.clone());
        result
    }

    fn execution(&self) -> ExecutionAttemptId {
        self.access.attempt()
    }

    fn subtask(&self) -> usize {
        self.access.subtask()
    }
}

struct IncompleteTrackerState {
    futures: BTreeMap<u64, CompletableFuture<()>>,
}

struct IncompleteFuturesTracker {
    state: Mutex<IncompleteTrackerState>,
    next_id: AtomicU64,
}

impl IncompleteFuturesTracker {
    fn new() -> Self {
        Self {
            state: Mutex::new(IncompleteTrackerState {
                futures: BTreeMap::new(),
            }),
            next_id: AtomicU64::new(0),
        }
    }

    fn track(self: &Arc<Self>, future: CompletableFuture<()>) {
        if future.is_done() {
            return;
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .futures
            .insert(id, future.clone());
        let tracker = Arc::clone(self);
        future.when_complete(Box::new(move |_| tracker.remove(id)));
    }

    fn remove(&self, id: u64) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .futures
            .remove(&id);
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn tracked_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .futures
            .len()
    }

    fn take_incomplete_and_reset(&self) -> Vec<CompletableFuture<()>> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let futures = state
            .futures
            .values()
            .filter(|future| !future.is_done())
            .cloned()
            .collect();
        state.futures.clear();
        futures
    }

    fn fail_all_futures(&self, cause: String) {
        // Flink's tracker belongs to one task attempt. The holder-wide tracker
        // must only fail the sends currently in flight: poisoning it would make
        // every later send fail before it reaches the task.
        let futures = std::mem::take(
            &mut self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .futures,
        );
        for (_, future) in futures {
            future.complete_exceptionally(cause.clone());
        }
    }
}
