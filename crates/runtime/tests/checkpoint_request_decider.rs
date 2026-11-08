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
// Modified for Koral from flink-runtime
// checkpoint/CheckpointRequestDeciderTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Savepoint cases are deferred with savepoints; the priority rules they exercise
// are covered with checkpoints (forced before non-forced, user before periodic).

use koral_connector_api::processing_time::ProcessingTimeService as _;
use koral_runtime::checkpoint::{
    CheckpointException, CheckpointFailureReason, CheckpointProperties, CheckpointRequestDecider,
    CheckpointRetentionPolicy, CheckpointTriggerRequest, CheckpointType,
};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::test_utils::TestProcessingTimeService;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture {
    decider: CheckpointRequestDecider,
    pending: Arc<AtomicUsize>,
    cleaning: Arc<AtomicUsize>,
    service: TestProcessingTimeService,
    rescheduled: Arc<Mutex<Vec<(i64, i64)>>>,
}

fn checkpoint() -> CheckpointProperties {
    CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::NeverRetainAfterTermination)
}

fn forced_checkpoint() -> CheckpointProperties {
    CheckpointProperties::new(
        true,
        CheckpointType::CHECKPOINT,
        true,
        true,
        true,
        true,
        true,
        false,
    )
}

fn periodic_request_at(timestamp: i64) -> Arc<CheckpointTriggerRequest> {
    Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        checkpoint(),
        true,
        timestamp,
    ))
}

fn manual_request_at(timestamp: i64) -> Arc<CheckpointTriggerRequest> {
    Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        checkpoint(),
        false,
        timestamp,
    ))
}

fn periodic_request() -> Arc<CheckpointTriggerRequest> {
    periodic_request_at(123)
}

fn manual_request() -> Arc<CheckpointTriggerRequest> {
    manual_request_at(123)
}

fn forced_request() -> Arc<CheckpointTriggerRequest> {
    Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        forced_checkpoint(),
        false,
        123,
    ))
}

fn forced_periodic_request() -> Arc<CheckpointTriggerRequest> {
    Arc::new(CheckpointTriggerRequest::new_with_timestamp(
        forced_checkpoint(),
        true,
        123,
    ))
}

fn decider(max_queued: usize, max_pending: usize, min_pause: i64) -> Fixture {
    let pending = Arc::new(AtomicUsize::new(0));
    let cleaning = Arc::new(AtomicUsize::new(0));
    let service = TestProcessingTimeService::with_current_time(86_400_000);
    let rescheduled = Arc::new(Mutex::new(Vec::new()));
    let pending_supplier = Arc::clone(&pending);
    let cleaning_supplier = Arc::clone(&cleaning);
    let rescheduled_sink = Arc::clone(&rescheduled);
    let decider = CheckpointRequestDecider::new_with_max_queued_requests(
        max_pending,
        Arc::new(move |time, delay| {
            rescheduled_sink.lock().unwrap().push((time, delay));
        }),
        service.get_clock(),
        min_pause,
        Arc::new(move || pending_supplier.load(Ordering::SeqCst)),
        Arc::new(move || cleaning_supplier.load(Ordering::SeqCst)),
        max_queued,
    );
    Fixture {
        decider,
        pending,
        cleaning,
        service,
        rescheduled,
    }
}

fn assert_failed(request: &CheckpointTriggerRequest, reason: CheckpointFailureReason) {
    let future = request.completion_future();
    assert!(future.is_done());
    let error = future.get().expect_err("the request must fail");
    assert_eq!(
        error.to_string(),
        CheckpointException::new(reason).to_string()
    );
}

#[test]
fn a_forced_request_runs_immediately_even_when_pending_is_full() {
    let mut fixture = decider(1, 1, 1);
    fixture.pending.store(1, Ordering::SeqCst);
    let request = forced_request();
    let chosen = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&request), false, 123)
        .expect("a forced request bypasses the pending bound");
    assert!(Arc::ptr_eq(&chosen, &request));
}

#[test]
fn a_regular_request_is_queued_while_pending_is_full() {
    let mut fixture = decider(1, 1, 1);
    fixture.pending.store(1, Ordering::SeqCst);
    let request = manual_request();
    assert!(
        fixture
            .decider
            .choose_request_to_execute(Arc::clone(&request), false, 0)
            .is_none()
    );
    assert_eq!(fixture.decider.number_of_queued_requests(), 1);
    fixture.pending.store(0, Ordering::SeqCst);
    let chosen = fixture
        .decider
        .choose_queued_request_to_execute(false, 0)
        .expect("the queued request runs once pending drops");
    assert!(Arc::ptr_eq(&chosen, &request));
    assert_eq!(fixture.decider.number_of_queued_requests(), 0);
}

#[test]
fn a_request_is_queued_while_too_many_checkpoints_are_cleaning() {
    let mut fixture = decider(10, 10, 1);
    fixture.cleaning.store(11, Ordering::SeqCst);
    let request = manual_request();
    assert!(
        fixture
            .decider
            .choose_request_to_execute(Arc::clone(&request), false, 0)
            .is_none()
    );
    fixture.cleaning.store(10, Ordering::SeqCst);
    let chosen = fixture
        .decider
        .choose_queued_request_to_execute(false, 0)
        .expect("the cleaning threshold is strictly greater than the max attempts");
    assert!(Arc::ptr_eq(&chosen, &request));
}

#[test]
fn non_periodic_requests_are_ordered_before_periodic_ones() {
    let mut fixture = decider(10, 1, 1);
    let periodic = periodic_request();
    let manual = manual_request();
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&periodic), true, 123);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&manual), true, 123);
    let first = fixture
        .decider
        .choose_queued_request_to_execute(false, 123)
        .expect("the first queued request");
    assert!(Arc::ptr_eq(&first, &manual));
    let second = fixture
        .decider
        .choose_queued_request_to_execute(false, 123)
        .expect("the second queued request");
    assert!(Arc::ptr_eq(&second, &periodic));
}

#[test]
fn forced_requests_are_ordered_before_non_forced_ones() {
    let mut fixture = decider(10, 1, 1);
    let manual = manual_request();
    let forced = forced_request();
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&manual), true, 123);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&forced), true, 123);
    let first = fixture
        .decider
        .choose_queued_request_to_execute(false, 123)
        .expect("the first queued request");
    assert!(Arc::ptr_eq(&first, &forced));
}

#[test]
fn the_queue_drops_the_lowest_priority_queued_request() {
    let mut fixture = decider(2, 1, 1);
    let older = periodic_request_at(100);
    let lowest = periodic_request_at(200);
    let newer = periodic_request_at(150);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&older), true, 0);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&lowest), true, 0);
    // The queue is full of periodic requests, so the new request is admitted
    // and the lowest-priority queued one is dropped by pop_last.
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&newer), true, 0);
    assert_eq!(fixture.decider.number_of_queued_requests(), 2);
    assert_failed(&lowest, CheckpointFailureReason::TooManyCheckpointRequests);
    assert!(!older.completion_future().is_done());
    assert!(!newer.completion_future().is_done());
}

#[test]
fn a_new_request_is_dropped_when_the_queue_holds_only_user_requests() {
    let mut fixture = decider(1, 1, 1);
    let first = manual_request();
    let second = manual_request();
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&first), true, 0);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&second), true, 0);
    assert_eq!(fixture.decider.number_of_queued_requests(), 1);
    assert_failed(&second, CheckpointFailureReason::TooManyCheckpointRequests);
}

#[test]
fn a_periodic_checkpoint_is_dropped_inside_the_minimum_pause() {
    let mut fixture = decider(10, 1, 10);
    let last_completion = fixture.service.get_current_processing_time();
    let request = periodic_request();
    assert!(
        fixture
            .decider
            .choose_request_to_execute(Arc::clone(&request), false, last_completion)
            .is_none()
    );
    assert_failed(
        &request,
        CheckpointFailureReason::MinimumTimeBetweenCheckpoints,
    );
    assert_eq!(
        *fixture.rescheduled.lock().unwrap(),
        vec![(last_completion, 10)]
    );
}

#[test]
fn a_non_periodic_request_bypasses_the_minimum_pause() {
    let mut fixture = decider(10, 1, 10);
    let last_completion = fixture.service.get_current_processing_time();
    let request = manual_request();
    let chosen = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&request), false, last_completion)
        .expect("a manual request ignores the pause");
    assert!(Arc::ptr_eq(&chosen, &request));
    assert!(fixture.rescheduled.lock().unwrap().is_empty());
}

#[test]
fn abort_all_fails_every_queued_request() {
    let mut fixture = decider(10, 1, 1);
    let first = manual_request();
    let second = periodic_request();
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&first), true, 0);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&second), true, 0);
    fixture.decider.abort_all(&CheckpointException::new(
        CheckpointFailureReason::CheckpointCoordinatorShutdown,
    ));
    assert_eq!(fixture.decider.number_of_queued_requests(), 0);
    assert_failed(
        &first,
        CheckpointFailureReason::CheckpointCoordinatorShutdown,
    );
    assert_failed(
        &second,
        CheckpointFailureReason::CheckpointCoordinatorShutdown,
    );
}

#[test]
fn an_empty_queue_chooses_nothing() {
    let mut fixture = decider(10, 1, 1);
    assert!(
        fixture
            .decider
            .choose_queued_request_to_execute(false, 0)
            .is_none()
    );
    assert_eq!(fixture.decider.number_of_queued_requests(), 0);
}

#[test]
fn forced_requests_are_ordered_before_periodic_ones() {
    let mut fixture = decider(10, 1, 1);
    let periodic = periodic_request();
    // Both are periodic, so only the force rung can order them.
    let forced = forced_periodic_request();
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&periodic), true, 123);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&forced), true, 123);
    let first = fixture
        .decider
        .choose_queued_request_to_execute(false, 123)
        .expect("the first queued request");
    assert!(Arc::ptr_eq(&first, &forced));
}

#[test]
fn an_older_timestamp_runs_before_a_newer_one() {
    let mut fixture = decider(10, 1, 1);
    let newer = manual_request_at(200);
    let older = manual_request_at(100);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&newer), true, 0);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&older), true, 0);
    let first = fixture
        .decider
        .choose_queued_request_to_execute(false, 0)
        .expect("the first queued request");
    assert!(Arc::ptr_eq(&first, &older));
}

#[test]
fn equal_timestamps_are_ordered_by_creation_sequence() {
    let mut fixture = decider(10, 1, 1);
    let first_created = manual_request_at(100);
    let second_created = manual_request_at(100);
    // Insertion order is reversed so only the sequence can order them.
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&second_created), true, 0);
    let _ = fixture
        .decider
        .choose_request_to_execute(Arc::clone(&first_created), true, 0);
    let first = fixture
        .decider
        .choose_queued_request_to_execute(false, 0)
        .expect("the first queued request");
    assert!(Arc::ptr_eq(&first, &first_created));
}
