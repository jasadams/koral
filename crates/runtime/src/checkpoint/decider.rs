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

/// The result of a decider call: the request that may run, the requests whose
/// futures the caller must complete after releasing its outer lock, and a
/// minimum-pause reschedule to run after those completions.
#[must_use = "failures must be completed"]
pub struct RequestDecision {
    to_execute: Option<Arc<CheckpointTriggerRequest>>,
    failures: Vec<(Arc<CheckpointTriggerRequest>, CheckpointException)>,
    reschedule: Option<(i64, i64)>,
    reschedule_trigger: Arc<dyn Fn(i64, i64) + Send + Sync>,
}

impl RequestDecision {
    /// Whether a request may run now. Callers must still call [`Self::finish`].
    pub fn has_request_to_execute(&self) -> bool {
        self.to_execute.is_some()
    }

    /// The requests whose futures the caller must complete.
    pub fn failures(&self) -> &[(Arc<CheckpointTriggerRequest>, CheckpointException)] {
        &self.failures
    }

    /// Completes the rejected requests, then runs the reschedule callback, in
    /// Flink's order, and returns the request to execute.
    pub fn finish(mut self) -> Option<Arc<CheckpointTriggerRequest>> {
        let failures = std::mem::take(&mut self.failures);
        for (request, exception) in failures {
            request.complete_exceptionally(exception);
        }
        if let Some((current, delay)) = self.reschedule.take() {
            (self.reschedule_trigger)(current, delay);
        }
        self.to_execute.take()
    }
}

impl Drop for RequestDecision {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            debug_assert!(
                self.failures.is_empty(),
                "RequestDecision dropped with {} uncompleted request failures",
                self.failures.len()
            );
            debug_assert!(
                self.reschedule.is_none(),
                "RequestDecision dropped with an unrun reschedule"
            );
        }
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

    /// Submits a request and decides what may run now. Rejected or displaced
    /// requests are returned in `failures`; the caller completes them after it
    /// releases any outer lock, so completion callbacks may re-enter.
    pub fn decide_request_to_execute(
        &mut self,
        new_request: Arc<CheckpointTriggerRequest>,
        is_triggering: bool,
        last_completion_ms: i64,
    ) -> RequestDecision {
        let mut failures = Vec::new();
        let mut reschedule = None;
        if self.queued_requests.len() >= self.max_queued_requests
            && self
                .queued_requests
                .last()
                .is_some_and(|request| !request.is_periodic())
        {
            // There are only non-periodic (user-submitted) requests enqueued:
            // retain them and drop the new one.
            failures.push((
                new_request,
                CheckpointException::new(CheckpointFailureReason::TooManyCheckpointRequests),
            ));
            return RequestDecision {
                to_execute: None,
                failures,
                reschedule: None,
                reschedule_trigger: Arc::clone(&self.reschedule_trigger),
            };
        }
        self.queued_requests.insert(Arc::clone(&new_request));
        if self.queued_requests.len() > self.max_queued_requests
            && let Some(dropped) = self.queued_requests.pop_last()
        {
            failures.push((
                dropped,
                CheckpointException::new(CheckpointFailureReason::TooManyCheckpointRequests),
            ));
        }
        let to_execute = self.decide(
            is_triggering,
            last_completion_ms,
            &mut failures,
            &mut reschedule,
        );
        RequestDecision {
            to_execute,
            failures,
            reschedule,
            reschedule_trigger: Arc::clone(&self.reschedule_trigger),
        }
    }

    /// Chooses a queued request, if any, that may run now.
    pub fn decide_queued_request_to_execute(
        &mut self,
        is_triggering: bool,
        last_completion_ms: i64,
    ) -> RequestDecision {
        let mut failures = Vec::new();
        let mut reschedule = None;
        let to_execute = self.decide(
            is_triggering,
            last_completion_ms,
            &mut failures,
            &mut reschedule,
        );
        RequestDecision {
            to_execute,
            failures,
            reschedule,
            reschedule_trigger: Arc::clone(&self.reschedule_trigger),
        }
    }

    /// Completes rejected requests immediately; only call without an outer
    /// decider lock. The coordinator uses the `decide_*` forms.
    pub fn choose_request_to_execute(
        &mut self,
        new_request: Arc<CheckpointTriggerRequest>,
        is_triggering: bool,
        last_completion_ms: i64,
    ) -> Option<Arc<CheckpointTriggerRequest>> {
        let decision =
            self.decide_request_to_execute(new_request, is_triggering, last_completion_ms);
        decision.finish()
    }

    /// Completes rejected requests immediately; only call without an outer
    /// decider lock.
    pub fn choose_queued_request_to_execute(
        &mut self,
        is_triggering: bool,
        last_completion_ms: i64,
    ) -> Option<Arc<CheckpointTriggerRequest>> {
        let decision = self.decide_queued_request_to_execute(is_triggering, last_completion_ms);
        decision.finish()
    }

    fn decide(
        &mut self,
        is_triggering: bool,
        last_completion_ms: i64,
        failures: &mut Vec<(Arc<CheckpointTriggerRequest>, CheckpointException)>,
        reschedule: &mut Option<(i64, i64)>,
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
                failures.push((
                    dropped,
                    CheckpointException::new(
                        CheckpointFailureReason::MinimumTimeBetweenCheckpoints,
                    ),
                ));
                *reschedule = Some((current_relative_time, next_trigger_delay_millis));
                return None;
            }
        }

        self.queued_requests.pop_first()
    }

    /// Removes and returns every queued request without completing it. Callers
    /// that hold an outer lock use this so completion callbacks run unlocked.
    #[must_use = "the drained requests must be completed"]
    pub fn take_all_queued(&mut self) -> Vec<Arc<CheckpointTriggerRequest>> {
        std::mem::take(&mut self.queued_requests)
            .into_iter()
            .collect()
    }

    /// Fails every queued request with the given exception.
    ///
    /// Only call without an outer decider lock; the coordinator drains with
    /// [`Self::take_all_queued`] instead.
    #[cfg(any(test, feature = "test-utils"))]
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::value::CheckpointRetentionPolicy;

    struct FixedClock(i64);

    impl Clock for FixedClock {
        fn absolute_time_millis(&self) -> i64 {
            self.0
        }

        fn relative_time_millis(&self) -> i64 {
            self.0
        }

        fn relative_time_nanos(&self) -> i64 {
            self.0.saturating_mul(1_000_000)
        }
    }

    fn decider(max_queued: usize, min_pause: i64) -> CheckpointRequestDecider {
        CheckpointRequestDecider::new_with_max_queued_requests(
            1,
            Arc::new(|_, _| {}),
            Arc::new(FixedClock(0)),
            min_pause,
            Arc::new(|| 0),
            Arc::new(|| 0),
            max_queued,
        )
    }

    fn request(periodic: bool, timestamp: i64) -> Arc<CheckpointTriggerRequest> {
        Arc::new(CheckpointTriggerRequest::new_with_timestamp(
            CheckpointProperties::for_checkpoint(
                CheckpointRetentionPolicy::NeverRetainAfterTermination,
            ),
            periodic,
            timestamp,
        ))
    }

    #[test]
    fn a_full_non_periodic_queue_rejects_the_new_request_without_completing_it() {
        let mut decider = decider(1, 0);
        let queued = request(false, 100);
        let rejected = request(false, 200);
        let first = decider.decide_request_to_execute(Arc::clone(&queued), true, 0);
        assert!(first.failures().is_empty());
        let decision = decider.decide_request_to_execute(Arc::clone(&rejected), true, 0);
        assert!(!decision.has_request_to_execute());
        assert_eq!(decision.failures().len(), 1);
        assert!(Arc::ptr_eq(&decision.failures()[0].0, &rejected));
        assert!(!rejected.completion_future().is_done());
        // The caller completes after releasing its lock.
        decision.finish();
        assert!(rejected.completion_future().is_done());
    }

    #[test]
    fn the_lowest_priority_queued_request_is_returned_for_completion() {
        let mut decider = decider(1, 0);
        let lowest = request(true, 200);
        let newer = request(true, 100);
        let first = decider.decide_request_to_execute(Arc::clone(&lowest), true, 0);
        assert!(first.failures().is_empty());
        let decision = decider.decide_request_to_execute(Arc::clone(&newer), true, 0);
        assert_eq!(decision.failures().len(), 1);
        assert!(Arc::ptr_eq(&decision.failures()[0].0, &lowest));
        assert!(!lowest.completion_future().is_done());
        decision.finish();
        assert!(lowest.completion_future().is_done());
    }

    #[test]
    fn a_minimum_pause_drop_is_returned_for_completion() {
        let mut decider = decider(10, 10);
        let dropped = request(true, 0);
        let decision = decider.decide_request_to_execute(Arc::clone(&dropped), false, 0);
        assert!(!decision.has_request_to_execute());
        assert_eq!(decision.failures().len(), 1);
        assert_eq!(
            decision.failures()[0].1.checkpoint_failure_reason(),
            CheckpointFailureReason::MinimumTimeBetweenCheckpoints
        );
        assert!(!dropped.completion_future().is_done());
        decision.finish();
        assert!(dropped.completion_future().is_done());
    }

    #[test]
    fn taking_all_queued_requests_leaves_their_futures_pending() {
        let mut decider = decider(10, 0);
        let first = request(false, 1);
        let second = request(false, 2);
        let first_decision = decider.decide_request_to_execute(Arc::clone(&first), true, 0);
        assert!(first_decision.failures().is_empty());
        first_decision.finish();
        let second_decision = decider.decide_request_to_execute(Arc::clone(&second), true, 0);
        assert!(second_decision.failures().is_empty());
        second_decision.finish();
        let queued = decider.take_all_queued();
        assert_eq!(queued.len(), 2);
        assert!(!first.completion_future().is_done());
        assert!(!second.completion_future().is_done());
    }

    #[test]
    fn the_reschedule_callback_runs_after_the_failure_and_outside_the_callers_lock() {
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let order_for_callback = Arc::clone(&order);
        let dropped = request(true, 0);
        let dropped_for_callback = Arc::clone(&dropped);
        let caller_lock = Arc::new(std::sync::Mutex::new(()));
        let caller_lock_for_callback = Arc::clone(&caller_lock);
        let mut decider = CheckpointRequestDecider::new_with_max_queued_requests(
            1,
            Arc::new(move |_, _| {
                // Locks a mutex the caller held while deciding: this would deadlock
                // if the reschedule ran inside decide_*.
                let _guard = caller_lock_for_callback.lock().unwrap();
                assert!(dropped_for_callback.completion_future().is_done());
                order_for_callback.lock().unwrap().push("reschedule");
            }),
            Arc::new(FixedClock(0)),
            10,
            Arc::new(|| 0),
            Arc::new(|| 0),
            10,
        );
        let order_for_listener = Arc::clone(&order);
        dropped
            .completion_future()
            .when_complete(Box::new(move |_| {
                order_for_listener.lock().unwrap().push("failure");
            }));

        let guard = caller_lock.lock().unwrap();
        let decision = decider.decide_request_to_execute(Arc::clone(&dropped), false, 0);
        assert_eq!(decision.failures().len(), 1);
        assert!(order.lock().unwrap().is_empty());
        drop(guard);
        decision.finish();
        assert_eq!(*order.lock().unwrap(), vec!["failure", "reschedule"]);
    }
}
