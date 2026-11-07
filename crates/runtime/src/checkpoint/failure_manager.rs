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
// Modified for Koral from flink-runtime checkpoint/CheckpointFailureManager.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's checkpoint failure accounting.
//!
//! The job-level path, the continuous-failure counter and the tolerable-failure
//! decision are ported here. The task-level path, statistics, master hooks and
//! the savepoint branches need `PendingCheckpoint`, the stats tracker and
//! savepoints; they are deferred with those features (recorded in the README).

use crate::checkpoint::value::{
    CheckpointException, CheckpointFailureReason, CheckpointProperties,
};
use crate::coordination::ExecutionAttemptId;
use std::collections::HashSet;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};

/// Flink's unlimited tolerable-failure sentinel.
pub const UNLIMITED_TOLERABLE_FAILURE_NUMBER: i32 = i32::MAX;

/// Flink's user-facing failure message.
pub const EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE: &str =
    "Exceeded checkpoint tolerable failure threshold.";

const UNKNOWN_CHECKPOINT_ID: i64 = -1;

/// Flink `CheckpointFailureManager.FailJobCallback`.
pub trait FailJobCallback: Send + Sync {
    /// Fails the whole job graph.
    fn fail_job(&self, cause: String);

    /// Fails the job due to a task failure, fenced by the failing attempt.
    fn fail_job_due_to_task_failure(&self, cause: String, failing_task: ExecutionAttemptId);
}

/// Flink `CheckpointFailureManager`.
///
/// Callers must serialize calls, as Flink does with the checkpoint
/// coordinator's lock. The threshold check and the counter update are not one
/// atomic step across concurrent callers.
pub struct CheckpointFailureManager {
    tolerable_checkpoint_failure_number: i32,
    failure_callback: Arc<dyn FailJobCallback>,
    continuous_failure_counter: AtomicI32,
    counted_checkpoint_ids: Mutex<HashSet<i64>>,
    last_succeeded_checkpoint_id: Mutex<i64>,
    #[cfg(any(test, feature = "test-utils"))]
    reported_exceptions: Mutex<Vec<(CheckpointFailureReason, i64)>>,
}

impl CheckpointFailureManager {
    pub fn new(
        tolerable_checkpoint_failure_number: i32,
        callback: Arc<dyn FailJobCallback>,
    ) -> Self {
        assert!(
            tolerable_checkpoint_failure_number >= 0,
            "The tolerable checkpoint failure number is illegal, it must be greater than or equal to 0 ."
        );
        Self {
            tolerable_checkpoint_failure_number,
            failure_callback: callback,
            continuous_failure_counter: AtomicI32::new(0),
            counted_checkpoint_ids: Mutex::new(HashSet::new()),
            last_succeeded_checkpoint_id: Mutex::new(i64::MIN),
            #[cfg(any(test, feature = "test-utils"))]
            reported_exceptions: Mutex::new(Vec::new()),
        }
    }

    /// Flink's job-level failure path: savepoints do not count, other
    /// checkpoints count against the continuous-failure threshold.
    ///
    /// `handleCheckpointException` (which also routes task-level failures and
    /// updates statistics) arrives with `PendingCheckpoint` and the stats
    /// tracker.
    pub fn handle_job_level_checkpoint_exception(
        &self,
        properties: CheckpointProperties,
        exception: CheckpointException,
        checkpoint_id: i64,
    ) {
        #[cfg(any(test, feature = "test-utils"))]
        self.reported_exceptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((exception.checkpoint_failure_reason(), checkpoint_id));
        if !properties.is_savepoint() {
            self.check_failure_against_counter(exception, checkpoint_id);
        }
    }

    /// The `(reason, checkpoint id)` pairs reported through the job-level path, for tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn reported_exceptions(&self) -> Vec<(CheckpointFailureReason, i64)> {
        self.reported_exceptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Records a successful checkpoint and clears the continuous-failure count.
    pub fn handle_checkpoint_success(&self, checkpoint_id: i64) {
        let mut last_succeeded = self
            .last_succeeded_checkpoint_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if checkpoint_id > *last_succeeded {
            *last_succeeded = checkpoint_id;
            self.clear_count();
        }
    }

    /// Flink's `checkFailureCounter`: ignored reasons leave the counter alone,
    /// counted reasons increment it once per checkpoint id.
    pub fn check_failure_counter(&self, exception: &CheckpointException, checkpoint_id: i64) {
        if self.tolerable_checkpoint_failure_number == UNLIMITED_TOLERABLE_FAILURE_NUMBER {
            return;
        }
        match exception.checkpoint_failure_reason() {
            CheckpointFailureReason::PeriodicSchedulerShutdown
            | CheckpointFailureReason::TooManyCheckpointRequests
            | CheckpointFailureReason::MinimumTimeBetweenCheckpoints
            | CheckpointFailureReason::NotAllRequiredTasksRunning
            | CheckpointFailureReason::CheckpointSubsumed
            | CheckpointFailureReason::CheckpointCoordinatorSuspend
            | CheckpointFailureReason::CheckpointCoordinatorShutdown
            | CheckpointFailureReason::ChannelStateSharedStreamException
            | CheckpointFailureReason::JobFailoverRegion
            | CheckpointFailureReason::CheckpointDeclinedTaskNotReady
            | CheckpointFailureReason::CheckpointDeclinedTaskClosing
            | CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
            | CheckpointFailureReason::CheckpointDeclinedSubsumed
            | CheckpointFailureReason::CheckpointDeclinedInputEndOfStream
            | CheckpointFailureReason::TaskFailure
            | CheckpointFailureReason::TaskCheckpointFailure
            | CheckpointFailureReason::UnknownTaskCheckpointNotificationFailure
            | CheckpointFailureReason::TriggerCheckpointFailure
            | CheckpointFailureReason::BlockingOutputExist => {}
            CheckpointFailureReason::IoException
            | CheckpointFailureReason::CheckpointAsyncException
            | CheckpointFailureReason::CheckpointDeclined
            | CheckpointFailureReason::CheckpointExpired
            | CheckpointFailureReason::FinalizeCheckpointFailure => {
                let mut counted = self
                    .counted_checkpoint_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if checkpoint_id == UNKNOWN_CHECKPOINT_ID || counted.insert(checkpoint_id) {
                    self.continuous_failure_counter
                        .fetch_add(1, Ordering::SeqCst);
                }
            }
        }
    }

    fn check_failure_against_counter(&self, exception: CheckpointException, checkpoint_id: i64) {
        let last_succeeded = *self
            .last_succeeded_checkpoint_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if checkpoint_id == UNKNOWN_CHECKPOINT_ID || checkpoint_id > last_succeeded {
            self.check_failure_counter(&exception, checkpoint_id);
            if self.continuous_failure_counter.load(Ordering::SeqCst)
                > self.tolerable_checkpoint_failure_number
            {
                self.clear_count();
                let message = format!(
                    "{EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE} The latest checkpoint \
                     failed due to {}, view the Checkpoint History tab or the Job Manager log \
                     to find out why continuous checkpoints failed.",
                    exception.checkpoint_failure_reason().message()
                );
                self.failure_callback.fail_job(message);
            }
        }
    }

    fn clear_count(&self) {
        self.continuous_failure_counter.store(0, Ordering::SeqCst);
        self.counted_checkpoint_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }
}
