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
// Modified for Koral from flink-runtime checkpoint/CheckpointCoordinator.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The checkpoint coordinator's construction, pending-checkpoint registry,
//! abort paths and shutdown.
//!
//! The coordinator lock is Flink's reentrant monitor. Flink synchronizes almost
//! every coordinator method on it; the port uses
//! `parking_lot::ReentrantMutex<()>` for the same re-entry behaviour and holds
//! it across cleaner and executor callbacks exactly where Flink synchronizes.
//! The pending map and request decider use short-lived inner mutexes; those are
//! never held across callbacks, and rejected requests are drained under the
//! decider lock and completed after it is released. Periodic scheduling and the
//! trigger path arrive with the next slices; until then the decider's
//! reschedule callback and the post-cleanup trigger request are unreachable
//! no-ops.

use crate::checkpoint::cleaner::CheckpointsCleaner;
use crate::checkpoint::decider::CheckpointRequestDecider;
use crate::checkpoint::failure_manager::CheckpointFailureManager;
use crate::checkpoint::id_counter::CheckpointIdCounter;
use crate::checkpoint::pending::PendingCheckpoint;
use crate::checkpoint::value::{
    CheckpointCoordinatorConfiguration, CheckpointException, CheckpointFailureReason,
    CheckpointProperties,
};
use crate::coordination::JobId;
use crate::executor_notifier::Executor;
use koral_connector_api::SourceError;
use koral_connector_api::util::clock::Clock;
use parking_lot::ReentrantMutex;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

struct CoordinatorInner {
    job: JobId,
    configuration: CheckpointCoordinatorConfiguration,
    checkpoint_properties: CheckpointProperties,
    executor: Arc<dyn Executor>,
    checkpoints_cleaner: CheckpointsCleaner,
    failure_manager: Arc<CheckpointFailureManager>,
    request_decider: Mutex<CheckpointRequestDecider>,
    /// Flink uses a `LinkedHashMap`; ids are monotonic, so id order equals
    /// insertion order here.
    pending_checkpoints: Arc<Mutex<BTreeMap<i64, Arc<PendingCheckpoint>>>>,
    lock: ReentrantMutex<()>,
    shutdown: AtomicBool,
    periodic_scheduling: AtomicBool,
}

/// Flink `CheckpointCoordinator`.
///
/// The inner `Arc` makes the coordinator cheap to share with the cleanup and
/// executor callbacks while keeping construction free of self-references.
pub struct CheckpointCoordinator {
    inner: Arc<CoordinatorInner>,
}

impl CheckpointCoordinator {
    /// Builds the coordinator, starts the checkpoint id counter and installs the
    /// request decider. Checkpoint storage, the completed store, the plan
    /// calculator, the timer, statistics and master hooks join in the trigger,
    /// scheduling and later slices.
    pub fn new(
        job: JobId,
        configuration: CheckpointCoordinatorConfiguration,
        checkpoint_id_counter: Arc<dyn CheckpointIdCounter>,
        executor: Arc<dyn Executor>,
        checkpoints_cleaner: CheckpointsCleaner,
        failure_manager: Arc<CheckpointFailureManager>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, SourceError> {
        checkpoint_id_counter.start()?;
        let checkpoint_properties =
            CheckpointProperties::for_checkpoint(configuration.checkpoint_retention_policy());
        let pending_checkpoints = Arc::new(Mutex::new(BTreeMap::new()));
        let pending_for_decider = Arc::clone(&pending_checkpoints);
        let cleaner_for_decider = checkpoints_cleaner.clone();
        let request_decider = CheckpointRequestDecider::new(
            usize::try_from(configuration.max_concurrent_checkpoints())
                .expect("the concurrency is positive"),
            // The periodic scheduler installs the real reschedule in its slice.
            Arc::new(|_, _| {}),
            clock,
            configuration.min_pause_between_checkpoints(),
            Arc::new(move || {
                pending_for_decider
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .len()
            }),
            Arc::new(move || cleaner_for_decider.number_of_checkpoints_to_clean()),
        );
        Ok(Self {
            inner: Arc::new(CoordinatorInner {
                job,
                configuration,
                checkpoint_properties,
                executor,
                checkpoints_cleaner,
                failure_manager,
                request_decider: Mutex::new(request_decider),
                pending_checkpoints,
                lock: ReentrantMutex::new(()),
                shutdown: AtomicBool::new(false),
                periodic_scheduling: AtomicBool::new(false),
            }),
        })
    }

    pub fn job_id(&self) -> JobId {
        self.inner.job
    }

    pub fn configuration(&self) -> CheckpointCoordinatorConfiguration {
        self.inner.configuration.clone()
    }

    pub fn checkpoint_properties(&self) -> CheckpointProperties {
        self.inner.checkpoint_properties
    }

    pub fn is_shutdown(&self) -> bool {
        self.inner.shutdown.load(Ordering::SeqCst)
    }

    pub fn is_periodic_checkpointing_started(&self) -> bool {
        self.inner.periodic_scheduling.load(Ordering::SeqCst)
    }

    pub fn get_number_of_pending_checkpoints(&self) -> usize {
        self.lock_pending().len()
    }

    pub fn get_pending_checkpoint(&self, checkpoint_id: i64) -> Option<Arc<PendingCheckpoint>> {
        self.lock_pending().get(&checkpoint_id).cloned()
    }

    /// A snapshot of the pending checkpoints, as Flink's test-visible map.
    pub fn get_pending_checkpoints(&self) -> BTreeMap<i64, Arc<PendingCheckpoint>> {
        self.lock_pending().clone()
    }

    /// Flink's clean shutdown: stop scheduling, fail queued requests and abort
    /// every pending checkpoint with the shutdown reason.
    pub fn shutdown(&self) {
        let _guard = self.inner.lock.lock();
        if self.inner.shutdown.swap(true, Ordering::SeqCst) {
            return;
        }
        self.inner
            .periodic_scheduling
            .store(false, Ordering::SeqCst);
        let exception =
            CheckpointException::new(CheckpointFailureReason::CheckpointCoordinatorShutdown);
        self.abort_pending_and_queued_checkpoints(&exception);
    }

    /// Aborts every pending checkpoint with the given exception.
    pub fn abort_pending_checkpoints(&self, exception: CheckpointException) {
        let _guard = self.inner.lock.lock();
        self.abort_pending_checkpoints_with(|_| true, &exception);
    }

    /// Test-visible wrapper for the internal queued+pending abort path.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn abort_pending_and_queued_checkpoints_for_testing(
        &self,
        exception: &CheckpointException,
    ) {
        self.abort_pending_and_queued_checkpoints(exception);
    }

    /// Adds a pending checkpoint for tests; the trigger path is the production
    /// registration point.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn add_pending_checkpoint_for_testing(&self, checkpoint: Arc<PendingCheckpoint>) {
        self.lock_pending()
            .insert(checkpoint.checkpoint_id(), checkpoint);
    }

    /// Queues a trigger request for tests; the trigger path is the production
    /// caller of the decider.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn enqueue_trigger_request_for_testing(
        &self,
        request: Arc<crate::checkpoint::decider::CheckpointTriggerRequest>,
        is_triggering: bool,
        last_completion_ms: i64,
    ) -> Option<Arc<crate::checkpoint::decider::CheckpointTriggerRequest>> {
        let decision = self
            .inner
            .request_decider
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .decide_request_to_execute(request, is_triggering, last_completion_ms);
        // Complete rejected requests after releasing the decider lock.
        decision.finish()
    }

    pub(crate) fn abort_pending_and_queued_checkpoints(&self, exception: &CheckpointException) {
        let _guard = self.inner.lock.lock();
        // Drain under the decider lock, then fail the requests after releasing
        // it: a completion callback may call back into the coordinator.
        let queued = self
            .inner
            .request_decider
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take_all_queued();
        for request in queued {
            request.complete_exceptionally(exception.clone());
        }
        self.abort_pending_checkpoints_with(|_| true, exception);
    }

    fn abort_pending_checkpoints_with<F>(&self, predicate: F, exception: &CheckpointException)
    where
        F: Fn(&Arc<PendingCheckpoint>) -> bool,
    {
        let to_abort: Vec<_> = self
            .lock_pending()
            .values()
            .filter(|checkpoint| predicate(checkpoint))
            .cloned()
            .collect();
        for checkpoint in to_abort {
            self.abort_pending_checkpoint(&checkpoint, exception);
        }
    }

    fn abort_pending_checkpoint(
        &self,
        checkpoint: &Arc<PendingCheckpoint>,
        exception: &CheckpointException,
    ) {
        if checkpoint.is_disposed() {
            return;
        }
        let properties = checkpoint.properties();
        // Flink removes the entry in a `finally`; a panicking abort or failure
        // callback must not leave a disposed checkpoint counted as pending.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            checkpoint.abort_with_exception(
                exception,
                &self.inner.checkpoints_cleaner,
                // The trigger path installs the real post-cleanup reschedule.
                Arc::new(|| {}),
                Arc::clone(&self.inner.executor),
            );
            self.inner
                .failure_manager
                .handle_job_level_checkpoint_exception(
                    properties,
                    exception.clone(),
                    checkpoint.checkpoint_id(),
                );
        }));
        self.lock_pending().remove(&checkpoint.checkpoint_id());
        if let Err(payload) = outcome {
            std::panic::resume_unwind(payload);
        }
    }

    fn lock_pending(&self) -> std::sync::MutexGuard<'_, BTreeMap<i64, Arc<PendingCheckpoint>>> {
        self.inner
            .pending_checkpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}
