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
// Modified for Koral from flink-runtime checkpoint/
// {CompletedCheckpointStore,StandaloneCompletedCheckpointStore}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's completed-checkpoint store and the standalone implementation.
//!
//! The shared-state registry and externalized checkpoint metadata are deferred
//! with durable/incremental storage. The in-memory store keeps the bounded
//! retention, subsumption and shutdown discard rules. The store lock is never
//! held across discard, cleanup or executor calls; a caller may re-enter the
//! store from a post-cleanup action.

use crate::checkpoint::cleaner::CheckpointsCleaner;
use crate::checkpoint::completed::CompletedCheckpoint;
use crate::checkpoint::subsume::subsume;
use crate::executor_notifier::Executor;
use crate::jobgraph::JobStatus;
use koral_connector_api::SourceError;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

/// Flink `CompletedCheckpointStore`.
pub trait CompletedCheckpointStore: Send + Sync {
    /// Adds a completed checkpoint, discarding the oldest if the retention
    /// bound is exceeded. Returns the subsumed checkpoint, if any.
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        checkpoint: Arc<CompletedCheckpoint>,
        checkpoints_cleaner: &CheckpointsCleaner,
        post_cleanup: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>, SourceError>;

    /// The latest checkpoint, or `None` when the store is empty.
    fn get_latest_checkpoint(&self) -> Option<Arc<CompletedCheckpoint>> {
        self.get_all_checkpoints().last().cloned()
    }

    /// The latest checkpoint id, or 0 when the store is empty.
    fn get_latest_checkpoint_id(&self) -> i64 {
        self.get_latest_checkpoint()
            .map_or(0, |checkpoint| checkpoint.checkpoint_id())
    }

    /// Shuts the store down, discarding what the job status allows.
    fn shutdown(
        &self,
        job_status: JobStatus,
        checkpoints_cleaner: &CheckpointsCleaner,
    ) -> Result<(), SourceError>;

    fn get_all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>>;

    fn get_number_of_retained_checkpoints(&self) -> usize;

    fn get_max_number_of_retained_checkpoints(&self) -> usize;

    /// The standalone store never requires externalized checkpoints.
    fn requires_externalized_checkpoints(&self) -> bool {
        false
    }
}

/// The direct executor Flink's test constructor uses.
struct DirectExecutor;

impl Executor for DirectExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        task();
    }
}

/// Flink `StandaloneCompletedCheckpointStore`.
pub struct StandaloneCompletedCheckpointStore {
    max_number_of_checkpoints_to_retain: usize,
    checkpoints: Mutex<VecDeque<Arc<CompletedCheckpoint>>>,
    io_executor: Arc<dyn Executor>,
}

impl StandaloneCompletedCheckpointStore {
    /// Creates a store with the direct executor, as Flink's test-visible
    /// constructor does.
    pub fn new(max_number_of_checkpoints_to_retain: usize) -> Self {
        Self::with_executor(
            max_number_of_checkpoints_to_retain,
            Arc::new(DirectExecutor),
        )
    }

    pub fn with_executor(
        max_number_of_checkpoints_to_retain: usize,
        io_executor: Arc<dyn Executor>,
    ) -> Self {
        assert!(
            max_number_of_checkpoints_to_retain >= 1,
            "Must retain at least one checkpoint."
        );
        Self {
            max_number_of_checkpoints_to_retain,
            checkpoints: Mutex::new(VecDeque::with_capacity(
                max_number_of_checkpoints_to_retain + 1,
            )),
            io_executor,
        }
    }

    fn lock(&self) -> MutexGuard<'_, VecDeque<Arc<CompletedCheckpoint>>> {
        self.checkpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl CompletedCheckpointStore for StandaloneCompletedCheckpointStore {
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        checkpoint: Arc<CompletedCheckpoint>,
        checkpoints_cleaner: &CheckpointsCleaner,
        post_cleanup: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>, SourceError> {
        let (subsumed, lowest_retained) = {
            let mut checkpoints = self.lock();
            checkpoints.push_back(checkpoint);
            let cleaner = checkpoints_cleaner.clone();
            let subsumed = subsume(
                &mut checkpoints,
                self.max_number_of_checkpoints_to_retain,
                |checkpoint| {
                    let _ = checkpoint.mark_as_discarded_on_subsume();
                    cleaner.add_subsumed_checkpoint(Arc::clone(checkpoint));
                    Ok(())
                },
            );
            (
                subsumed,
                checkpoints
                    .front()
                    .map(|checkpoint| checkpoint.checkpoint_id()),
            )
        };
        if let Some(lowest) = lowest_retained {
            checkpoints_cleaner.clean_subsumed_checkpoints(
                lowest,
                &HashSet::new(),
                post_cleanup,
                Arc::clone(&self.io_executor),
            );
        }
        Ok(subsumed)
    }

    fn shutdown(
        &self,
        job_status: JobStatus,
        checkpoints_cleaner: &CheckpointsCleaner,
    ) -> Result<(), SourceError> {
        // Take the checkpoints out under the lock; discards and executor work
        // run outside it, matching Flink's unlocked shutdown and avoiding
        // re-entrancy deadlocks with an inline executor.
        let checkpoints = std::mem::take(&mut *self.lock());
        let mut first_error: Option<SourceError> = None;
        let mut lowest_retained = i64::MAX;
        for checkpoint in &checkpoints {
            if checkpoint.should_be_discarded_on_shutdown(job_status) {
                if let Err(error) = checkpoint
                    .mark_as_discarded_on_shutdown(job_status)
                    .discard()
                    && first_error.is_none()
                {
                    first_error = Some(error);
                }
            } else {
                lowest_retained = lowest_retained.min(checkpoint.checkpoint_id());
            }
        }
        if job_status.is_globally_terminal() && lowest_retained != i64::MAX {
            checkpoints_cleaner.clean_subsumed_checkpoints(
                lowest_retained,
                &HashSet::new(),
                Arc::new(|| {}),
                Arc::clone(&self.io_executor),
            );
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn get_all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        self.lock().iter().cloned().collect()
    }

    fn get_number_of_retained_checkpoints(&self) -> usize {
        self.lock().len()
    }

    fn get_max_number_of_retained_checkpoints(&self) -> usize {
        self.max_number_of_checkpoints_to_retain
    }
}
