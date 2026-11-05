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
// {CheckpointRequestDecider,CheckpointCoordinator.CheckpointTriggerRequest}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's checkpoint-request admission decision.
//!
//! Savepoint requests are absent because savepoints are deferred; the ordering
//! rule that puts them first is kept in the comparator for the deferred value
//! types. The decider is driven by the coordinator's lock and takes `&mut self`.

use crate::checkpoint::completed::CompletedCheckpoint;
use crate::checkpoint::value::{
    CheckpointException, CheckpointFailureReason, CheckpointProperties,
};
use crate::concurrent::CompletableFuture;
use koral_connector_api::util::clock::Clock;
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Flink's default queue bound.
pub const DEFAULT_MAX_QUEUED_REQUESTS: usize = 1000;

static NEXT_REQUEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Flink `CheckpointCoordinator.CheckpointTriggerRequest`.
pub struct CheckpointTriggerRequest {
    timestamp: i64,
    properties: CheckpointProperties,
    periodic: bool,
    on_completion_future: CompletableFuture<Arc<CompletedCheckpoint>>,
    sequence: u64,
}

impl CheckpointTriggerRequest {
    /// The request timestamp is wall-clock milliseconds, as upstream.
    pub fn new(properties: CheckpointProperties, periodic: bool) -> Self {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_millis() as i64);
        Self::new_with_timestamp(properties, periodic, timestamp)
    }

    /// The explicit-timestamp overload; callers use it for deterministic
    /// ordering without creating a request at the current time.
    pub fn new_with_timestamp(
        properties: CheckpointProperties,
        periodic: bool,
        timestamp: i64,
    ) -> Self {
        Self {
            timestamp,
            properties,
            periodic,
            on_completion_future: CompletableFuture::new(),
            sequence: NEXT_REQUEST_SEQUENCE.fetch_add(1, AtomicOrdering::SeqCst),
        }
    }

    pub const fn timestamp(&self) -> i64 {
        self.timestamp
    }

    pub const fn properties(&self) -> CheckpointProperties {
        self.properties
    }

    pub const fn is_periodic(&self) -> bool {
        self.periodic
    }

    pub fn is_force(&self) -> bool {
        self.properties.force_checkpoint()
    }

    pub fn completion_future(&self) -> CompletableFuture<Arc<CompletedCheckpoint>> {
        self.on_completion_future.clone()
    }

    pub fn complete_exceptionally(&self, exception: CheckpointException) {
        self.on_completion_future
            .complete_exceptionally(exception.to_string());
    }
}

impl PartialEq for CheckpointTriggerRequest {
    fn eq(&self, other: &Self) -> bool {
        self.sequence == other.sequence
    }
}

impl Eq for CheckpointTriggerRequest {}

impl PartialOrd for CheckpointTriggerRequest {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CheckpointTriggerRequest {
    /// Flink's comparator: savepoint, then forced, then non-periodic, then the
    /// older timestamp; the unique sequence replaces `identityHashCode` as the
    /// final tie-breaker.
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .properties
            .is_savepoint()
            .cmp(&self.properties.is_savepoint())
            .then_with(|| other.is_force().cmp(&self.is_force()))
            .then_with(|| self.periodic.cmp(&other.periodic))
            .then_with(|| self.timestamp.cmp(&other.timestamp))
            .then_with(|| self.sequence.cmp(&other.sequence))
    }
}

/// Flink `CheckpointRequestDecider`.
pub struct CheckpointRequestDecider {
    max_concurrent_checkpoint_attempts: usize,
    reschedule_trigger: Arc<dyn Fn(i64, i64) + Send + Sync>,
    clock: Arc<dyn Clock>,
    min_pause_between_checkpoints: i64,
    pending_checkpoints_size: Arc<dyn Fn() -> usize + Send + Sync>,
    number_of_cleaning_checkpoints: Arc<dyn Fn() -> usize + Send + Sync>,
    queued_requests: BTreeSet<Arc<CheckpointTriggerRequest>>,
    max_queued_requests: usize,
}

impl CheckpointRequestDecider {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        max_concurrent_checkpoint_attempts: usize,
        reschedule_trigger: Arc<dyn Fn(i64, i64) + Send + Sync>,
        clock: Arc<dyn Clock>,
        min_pause_between_checkpoints: i64,
        pending_checkpoints_size: Arc<dyn Fn() -> usize + Send + Sync>,
        number_of_cleaning_checkpoints: Arc<dyn Fn() -> usize + Send + Sync>,
    ) -> Self {
        Self::new_with_max_queued_requests(
            max_concurrent_checkpoint_attempts,
            reschedule_trigger,
            clock,
            min_pause_between_checkpoints,
            pending_checkpoints_size,
            number_of_cleaning_checkpoints,
            DEFAULT_MAX_QUEUED_REQUESTS,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_max_queued_requests(
        max_concurrent_checkpoint_attempts: usize,
        reschedule_trigger: Arc<dyn Fn(i64, i64) + Send + Sync>,
        clock: Arc<dyn Clock>,
        min_pause_between_checkpoints: i64,
        pending_checkpoints_size: Arc<dyn Fn() -> usize + Send + Sync>,
        number_of_cleaning_checkpoints: Arc<dyn Fn() -> usize + Send + Sync>,
        max_queued_requests: usize,
    ) -> Self {
        assert!(
            max_concurrent_checkpoint_attempts > 0,
            "maxConcurrentCheckpointAttempts must be greater than 0"
        );
        assert!(
            max_queued_requests > 0,
            "maxQueuedRequests must be greater than 0"
        );
        Self {
            max_concurrent_checkpoint_attempts,
            reschedule_trigger,
            clock,
            min_pause_between_checkpoints,
            pending_checkpoints_size,
            number_of_cleaning_checkpoints,
            queued_requests: BTreeSet::new(),
            max_queued_requests,
        }
    }

    /// Submits a request and returns the request, if any, that may run now.
    pub fn choose_request_to_execute(
        &mut self,
        new_request: Arc<CheckpointTriggerRequest>,
        is_triggering: bool,
        last_completion_ms: i64,
    ) -> Option<Arc<CheckpointTriggerRequest>> {
        if self.queued_requests.len() >= self.max_queued_requests
            && self
                .queued_requests
                .last()
                .is_some_and(|request| !request.is_periodic())
        {
            // There are only non-periodic (user-submitted) requests enqueued:
            // retain them and drop the new one.
            new_request.complete_exceptionally(CheckpointException::new(
                CheckpointFailureReason::TooManyCheckpointRequests,
            ));
            return None;
        }
        self.queued_requests.insert(Arc::clone(&new_request));
        if self.queued_requests.len() > self.max_queued_requests
            && let Some(dropped) = self.queued_requests.pop_last()
        {
            dropped.complete_exceptionally(CheckpointException::new(
                CheckpointFailureReason::TooManyCheckpointRequests,
            ));
        }
        self.choose(is_triggering, last_completion_ms)
    }

    /// Chooses a queued request, if any, that may run now.
    pub fn choose_queued_request_to_execute(
        &mut self,
        is_triggering: bool,
        last_completion_ms: i64,
    ) -> Option<Arc<CheckpointTriggerRequest>> {
        self.choose(is_triggering, last_completion_ms)
    }

    fn choose(
        &mut self,
        is_triggering: bool,
        last_completion_ms: i64,
    ) -> Option<Arc<CheckpointTriggerRequest>> {
        if is_triggering
            || self.queued_requests.is_empty()
            || (self.number_of_cleaning_checkpoints)() > self.max_concurrent_checkpoint_attempts
        {
            return None;
        }
        if (self.pending_checkpoints_size)() >= self.max_concurrent_checkpoint_attempts {
            let first_is_forced = self
                .queued_requests
                .first()
                .is_some_and(|request| request.is_force());
            return if first_is_forced {
                self.queued_requests.pop_first()
            } else {
                None
            };
        }

        let first = self
            .queued_requests
            .first()
            .expect("the queue is non-empty");
        if !first.is_force() && first.is_periodic() {
            let current_relative_time = self.clock.relative_time_millis();
            let next_trigger_delay_millis =
                last_completion_ms - current_relative_time + self.min_pause_between_checkpoints;
            if next_trigger_delay_millis > 0 {
                let dropped = self
                    .queued_requests
                    .pop_first()
                    .expect("the queue is non-empty");
                dropped.complete_exceptionally(CheckpointException::new(
                    CheckpointFailureReason::MinimumTimeBetweenCheckpoints,
                ));
                (self.reschedule_trigger)(current_relative_time, next_trigger_delay_millis);
                return None;
            }
        }

        self.queued_requests.pop_first()
    }

    /// Removes and returns every queued request without completing it. Callers
    /// that hold an outer lock use this so completion callbacks run unlocked.
    pub fn take_all_queued(&mut self) -> Vec<Arc<CheckpointTriggerRequest>> {
        std::mem::take(&mut self.queued_requests)
            .into_iter()
            .collect()
    }

    /// Fails every queued request with the given exception.
    pub fn abort_all(&mut self, exception: &CheckpointException) {
        let queued = self.take_all_queued();
        for request in queued {
            request.complete_exceptionally(exception.clone());
        }
    }

    pub fn number_of_queued_requests(&self) -> usize {
        self.queued_requests.len()
    }
}
