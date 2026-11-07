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
// CheckpointFailureManagerTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// The test helper counts every callback; upstream compares the failure reason
// object identity, while the Rust callback receives the ported message.

use koral_runtime::checkpoint::{
    CheckpointException, CheckpointFailureManager, CheckpointFailureReason, CheckpointProperties,
    CheckpointRetentionPolicy, CheckpointType, EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE,
    FailJobCallback, UNLIMITED_TOLERABLE_FAILURE_NUMBER,
};
use koral_runtime::coordination::ExecutionAttemptId;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct TestCallback {
    invocations: AtomicUsize,
}

impl FailJobCallback for TestCallback {
    fn fail_job(&self, _cause: String) {
        self.invocations.fetch_add(1, Ordering::SeqCst);
    }

    fn fail_job_due_to_task_failure(&self, _cause: String, _task: ExecutionAttemptId) {
        self.invocations.fetch_add(1, Ordering::SeqCst);
    }
}

fn callback() -> Arc<TestCallback> {
    Arc::new(TestCallback {
        invocations: AtomicUsize::new(0),
    })
}

fn properties() -> CheckpointProperties {
    CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::NeverRetainAfterTermination)
}

#[test]
fn ignores_past_checkpoints() {
    let callback = callback();
    let manager = CheckpointFailureManager::new(2, callback.clone());
    let props = properties();
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
        1,
    );
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
        2,
    );
    manager.handle_checkpoint_success(2);
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
        1,
    );
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
        3,
    );
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
        4,
    );
    assert_eq!(callback.invocations.load(Ordering::SeqCst), 0);
}

#[test]
fn counts_continuous_failures_and_ignores_uncounted_reasons() {
    let callback = callback();
    let manager = CheckpointFailureManager::new(2, callback.clone());
    let props = properties();
    for (reason, id) in [
        (CheckpointFailureReason::CheckpointDeclined, 1),
        (CheckpointFailureReason::CheckpointDeclined, 2),
        (CheckpointFailureReason::JobFailoverRegion, 3),
        (CheckpointFailureReason::CheckpointDeclined, 4),
    ] {
        manager.handle_job_level_checkpoint_exception(props, CheckpointException::new(reason), id);
    }
    assert_eq!(callback.invocations.load(Ordering::SeqCst), 1);
}

#[test]
fn success_breaks_the_continuous_failure_count() {
    let callback = callback();
    let manager = CheckpointFailureManager::new(2, callback.clone());
    let props = properties();
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::IoException),
        1,
    );
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        2,
    );
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::JobFailoverRegion),
        3,
    );
    manager.handle_checkpoint_success(4);
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
        5,
    );
    assert_eq!(callback.invocations.load(Ordering::SeqCst), 0);
}

#[test]
fn total_count_covers_only_the_counted_reasons() {
    let callback = callback();
    let manager = CheckpointFailureManager::new(0, callback.clone());
    let props = properties();
    for reason in CheckpointFailureReason::all() {
        manager.handle_job_level_checkpoint_exception(props, CheckpointException::new(*reason), -2);
    }
    assert_eq!(callback.invocations.load(Ordering::SeqCst), 5);
}

#[test]
fn one_checkpoint_failure_counts_once() {
    let callback = callback();
    let manager = CheckpointFailureManager::new(2, callback.clone());
    let props = properties();
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        1,
    );
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        2,
    );
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::JobFailoverRegion),
        3,
    );
    manager.handle_job_level_checkpoint_exception(
        props,
        CheckpointException::new(CheckpointFailureReason::CheckpointDeclined),
        2,
    );
    assert_eq!(callback.invocations.load(Ordering::SeqCst), 0);
}

#[test]
fn failure_message_matches_upstream_text() {
    struct RecordingCallback(Arc<std::sync::Mutex<Vec<String>>>);
    impl FailJobCallback for RecordingCallback {
        fn fail_job(&self, cause: String) {
            self.0.lock().unwrap().push(cause);
        }
        fn fail_job_due_to_task_failure(&self, cause: String, _task: ExecutionAttemptId) {
            self.0.lock().unwrap().push(cause);
        }
    }
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let manager = CheckpointFailureManager::new(0, Arc::new(RecordingCallback(Arc::clone(&calls))));
    manager.handle_job_level_checkpoint_exception(
        properties(),
        CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
        1,
    );
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].starts_with(EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE));
    assert!(calls[0].contains("Checkpoint expired before completing."));
    assert!(calls[0].contains("Checkpoint History tab"));
}

#[test]
fn savepoint_failures_do_not_count() {
    let callback = callback();
    let manager = CheckpointFailureManager::new(0, callback.clone());
    let savepoint = CheckpointProperties::new(
        false,
        CheckpointType::SAVEPOINT,
        false,
        false,
        false,
        false,
        false,
        false,
    );
    manager.handle_job_level_checkpoint_exception(
        savepoint,
        CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
        1,
    );
    assert_eq!(callback.invocations.load(Ordering::SeqCst), 0);
}

#[test]
fn unlimited_tolerable_failures_never_fail_the_job() {
    let callback = callback();
    let manager =
        CheckpointFailureManager::new(UNLIMITED_TOLERABLE_FAILURE_NUMBER, callback.clone());
    for id in 0..10 {
        manager.handle_job_level_checkpoint_exception(
            properties(),
            CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
            id,
        );
    }
    assert_eq!(callback.invocations.load(Ordering::SeqCst), 0);
}

#[test]
fn unknown_checkpoint_id_counts_every_failure() {
    let callback = callback();
    let manager = CheckpointFailureManager::new(1, callback.clone());
    for _ in 0..2 {
        manager.handle_job_level_checkpoint_exception(
            properties(),
            CheckpointException::new(CheckpointFailureReason::CheckpointExpired),
            -1,
        );
    }
    assert_eq!(callback.invocations.load(Ordering::SeqCst), 1);
}

#[test]
#[should_panic(
    expected = "The tolerable checkpoint failure number is illegal, it must be greater than or equal to 0 ."
)]
fn negative_tolerable_failures_panics_with_upstream_text() {
    let _ = CheckpointFailureManager::new(-1, callback());
}
