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
// Modified for Koral from flink-runtime checkpoint/CompletedCheckpoint.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's completed checkpoint and its discard object.
//!
//! Operator state maps, master-hook state and statistics are deferred with
//! those features. The port keeps the metadata handle, the completed storage
//! location and a list of state handles so discard semantics are testable.
//!
//! `discard` holds the discard-phase mutex while it waits on each state
//! handle's `get()`. In-memory handles complete synchronously; a handle whose
//! future required the same checkpoint's discard path would deadlock, so state
//! handles must complete independently of it.

use crate::checkpoint::value::CheckpointProperties;
use crate::concurrent::CompletableFuture;
use crate::coordination::JobId;
use crate::executor_notifier::Executor;
use crate::jobgraph::JobStatus;
use crate::state::{CompletedCheckpointStorageLocation, StreamStateHandle};
use koral_connector_api::SourceError;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// Flink `Checkpoint.DiscardObject`.
pub trait DiscardObject: Send + Sync {
    fn discard(&self) -> Result<(), SourceError>;

    fn discard_async(&self, executor: Arc<dyn Executor>) -> CompletableFuture<()>;
}

/// The no-op discard object used when a checkpoint is retained.
pub struct NoopDiscardObject;

impl DiscardObject for NoopDiscardObject {
    fn discard(&self) -> Result<(), SourceError> {
        Ok(())
    }

    fn discard_async(&self, _executor: Arc<dyn Executor>) -> CompletableFuture<()> {
        CompletableFuture::completed(())
    }
}

/// Flink `CompletedCheckpoint`.
pub struct CompletedCheckpoint {
    job: JobId,
    checkpoint_id: i64,
    timestamp: i64,
    completion_timestamp: i64,
    properties: CheckpointProperties,
    restored_properties: Option<CheckpointProperties>,
    storage_location: Arc<dyn CompletedCheckpointStorageLocation>,
    metadata_handle: Arc<dyn StreamStateHandle>,
    external_pointer: String,
    state_handles: Mutex<Vec<Arc<dyn StreamStateHandle>>>,
    marked: AtomicBool,
    discard_phase: Mutex<DiscardPhase>,
    discard_attempts: AtomicUsize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DiscardPhase {
    NotStarted,
    Done,
}

impl CompletedCheckpoint {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        job: JobId,
        checkpoint_id: i64,
        timestamp: i64,
        completion_timestamp: i64,
        properties: CheckpointProperties,
        restored_properties: Option<CheckpointProperties>,
        storage_location: Arc<dyn CompletedCheckpointStorageLocation>,
        state_handles: Vec<Arc<dyn StreamStateHandle>>,
    ) -> Self {
        assert!(checkpoint_id >= 0, "checkpoint id must not be negative");
        assert!(timestamp >= 0, "timestamp must not be negative");
        let metadata_handle = storage_location.metadata_handle();
        let external_pointer = storage_location.external_pointer().to_owned();
        Self {
            job,
            checkpoint_id,
            timestamp,
            completion_timestamp,
            properties,
            restored_properties,
            storage_location,
            metadata_handle,
            external_pointer,
            state_handles: Mutex::new(state_handles),
            marked: AtomicBool::new(false),
            discard_phase: Mutex::new(DiscardPhase::NotStarted),
            discard_attempts: AtomicUsize::new(0),
        }
    }

    pub const fn job_id(&self) -> JobId {
        self.job
    }

    pub const fn checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    pub const fn timestamp(&self) -> i64 {
        self.timestamp
    }

    pub const fn completion_timestamp(&self) -> i64 {
        self.completion_timestamp
    }

    pub const fn properties(&self) -> CheckpointProperties {
        self.properties
    }

    pub const fn restored_properties(&self) -> Option<CheckpointProperties> {
        self.restored_properties
    }

    pub fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        Arc::clone(&self.metadata_handle)
    }

    pub fn external_pointer(&self) -> &str {
        &self.external_pointer
    }

    /// Flink's `getStateSize`: the sum of the operator state handles only. The
    /// metadata handle is not part of this size, matching upstream.
    pub fn state_size(&self) -> i64 {
        self.state_handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|handle| handle.state_size())
            .sum::<i64>()
    }

    /// Whether discard was marked (`markAsDiscarded`).
    pub fn is_marked_as_discarded(&self) -> bool {
        self.marked.load(Ordering::SeqCst)
    }

    /// Whether the discard release has completed successfully.
    pub fn is_discarded(&self) -> bool {
        *self
            .discard_phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            == DiscardPhase::Done
    }

    /// How many callers entered a discard attempt, for concurrency tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn discard_attempts(&self) -> usize {
        self.discard_attempts.load(Ordering::SeqCst)
    }

    /// Marks the checkpoint for discard and returns the object that performs it.
    /// The mark is immediate; the release happens in [`DiscardObject::discard`].
    pub fn mark_as_discarded(self: &Arc<Self>) -> Arc<dyn DiscardObject> {
        self.marked.store(true, Ordering::SeqCst);
        Arc::new(CompletedCheckpointDiscardObject {
            checkpoint: Arc::clone(self),
        })
    }

    pub fn mark_as_discarded_on_subsume(self: &Arc<Self>) -> Arc<dyn DiscardObject> {
        if self.should_be_discarded_on_subsume() {
            self.mark_as_discarded()
        } else {
            Arc::new(NoopDiscardObject)
        }
    }

    pub fn mark_as_discarded_on_shutdown(
        self: &Arc<Self>,
        job_status: JobStatus,
    ) -> Arc<dyn DiscardObject> {
        if self.should_be_discarded_on_shutdown(job_status) {
            self.mark_as_discarded()
        } else {
            Arc::new(NoopDiscardObject)
        }
    }

    pub fn should_be_discarded_on_subsume(&self) -> bool {
        self.properties.discard_on_subsumed()
    }

    pub fn should_be_discarded_on_shutdown(&self, job_status: JobStatus) -> bool {
        (job_status == JobStatus::Finished && self.properties.discard_on_job_finished())
            || (job_status == JobStatus::Canceled && self.properties.discard_on_job_cancelled())
            || (job_status == JobStatus::Failed && self.properties.discard_on_job_failed())
            || (job_status == JobStatus::Suspended && self.properties.discard_on_job_suspended())
    }

    /// Flink `checkpointsMatch`: same size and the same (id, job) pairs in order.
    pub fn checkpoints_match(first: &[Arc<Self>], second: &[Arc<Self>]) -> bool {
        first.len() == second.len()
            && first.iter().zip(second).all(|(left, right)| {
                left.checkpoint_id == right.checkpoint_id && left.job == right.job
            })
    }
}

impl std::fmt::Debug for CompletedCheckpoint {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} {} @ {} for {} located at {}",
            self.properties.checkpoint_type().name(),
            self.checkpoint_id,
            self.timestamp,
            self.job,
            self.external_pointer
        )
    }
}

struct CompletedCheckpointDiscardObject {
    checkpoint: Arc<CompletedCheckpoint>,
}

impl CompletedCheckpointDiscardObject {
    /// Flink's discard order: metadata, state handles, then the location; the
    /// first error is returned after every step has run.
    fn release(&self) -> Result<(), SourceError> {
        let mut first_error: Option<SourceError> = None;
        if let Err(error) = self.checkpoint.metadata_handle.discard_state().get() {
            first_error = Some(Box::new(error));
        }
        // Flink clears the operator state in a `finally`, so a retry repeats
        // only the metadata and the location. Take the handles so a failed
        // release cannot discard them twice.
        let handles = std::mem::take(
            &mut *self
                .checkpoint
                .state_handles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for handle in handles {
            if let Err(error) = handle.discard_state().get()
                && first_error.is_none()
            {
                first_error = Some(Box::new(error));
            }
        }
        if let Err(error) = self.checkpoint.storage_location.dispose_storage_location()
            && first_error.is_none()
        {
            first_error = Some(Box::new(error));
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl DiscardObject for CompletedCheckpointDiscardObject {
    fn discard(&self) -> Result<(), SourceError> {
        self.checkpoint
            .discard_attempts
            .fetch_add(1, Ordering::SeqCst);
        assert!(
            self.checkpoint.is_marked_as_discarded(),
            "Checkpoint should be marked as discarded before discard."
        );
        // The guard serializes concurrent callers: exactly one release runs and
        // the others observe Done. A failed release resets the phase so a retry
        // re-runs the work, as Flink's retry would.
        let mut phase = self
            .checkpoint
            .discard_phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *phase == DiscardPhase::Done {
            return Ok(());
        }
        let outcome = self.release();
        if outcome.is_ok() {
            *phase = DiscardPhase::Done;
        }
        outcome
    }

    fn discard_async(&self, executor: Arc<dyn Executor>) -> CompletableFuture<()> {
        let result = CompletableFuture::new();
        let checkpoint = Arc::clone(&self.checkpoint);
        let completion = result.clone();
        executor.execute(Box::new(move || {
            let discarded = Arc::new(CompletedCheckpointDiscardObject { checkpoint });
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| discarded.discard()));
            match outcome {
                Ok(Ok(())) => completion.complete(()),
                Ok(Err(error)) => completion.complete_exceptionally(error.to_string()),
                Err(payload) => {
                    completion.complete_exceptionally(crate::coordination::panic_message(payload))
                }
            }
        }));
        result
    }
}
