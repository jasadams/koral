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
// streaming/runtime/operators/sink/committables/CommittableCollectorSerializerTest.java
// and CommittableCollectorTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// The pin has six committable cases across CommittableCollectorSerializerTest
// and CommittableCollectorTest; all six are mapped or skipped below.
//
// Mapping from the pinned serializer tests:
// - testCommittableCollectorV1SerDe: skipped; SinkV1 state is deferred.
// - testCommittableCollectorV2SerDe -> v2_round_trip_preserves_checkpoints_and_requests.
//   The pinned case uses subtask 2 of 3 and checks the announced subtask count;
//   the Rust collector derives that count from the summaries.
// - testCommittablesForSameSubtaskIdV2SerDe ->
//   multiple_subtasks_round_trip_with_their_requests. The Rust collector rejects
//   a duplicate summary for the same subtask, so this uses distinct subtasks.
// - testAlignSubtaskCommittableManagerCheckpointWithCheckpointCommittableManagerCheckpointId:
//   skipped; the Rust collector has no per-subtask checkpoint id, so the
//   alignment concept is absent. checkpoint_ids_survive_the_round_trip only
//   pins the checkpoint ids that do exist.
// From CommittableCollectorTest:
// - testGetCheckpointCommittablesUpTo is covered by
//   notification_commits_only_checkpoints_up_to_its_id and
//   restore_commits_checkpoints_up_to_the_restored_checkpoint in
//   sink_operators.rs.
// - testSetPendingGaugeNotCalledOnCopy: skipped; metrics are deferred.
// Koral additions: golden version-2 bytes (Flink subtask order and request-state
// ordinals), request retry/state round-trip, restored commits, corrupt inner
// versions/fields, retry bound, magic/version corruption, empty collector,
// trailing and truncated payloads.

use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::{CommitRequest, CommitState, Committer, SinkError};
use koral_runtime::committable::{
    CommittableCollector, CommittableCollectorSerializer, CommittableMessage,
};

fn summary(subtask: usize, checkpoint: u64, committables: usize) -> CommittableMessage {
    CommittableMessage::Summary {
        subtask,
        checkpoint,
        committables,
    }
}

fn committable(subtask: usize, checkpoint: u64, bytes: &[u8]) -> CommittableMessage {
    CommittableMessage::Committable {
        subtask,
        checkpoint,
        committable: bytes.to_vec(),
    }
}

fn two_checkpoints() -> CommittableCollector {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(1, 1, 1)).unwrap();
    collector.add_message(summary(2, 1, 2)).unwrap();
    collector.add_message(committable(1, 1, b"3")).unwrap();
    collector.add_message(committable(2, 1, b"4")).unwrap();
    collector.add_message(committable(2, 1, b"5")).unwrap();
    collector.add_message(summary(1, 2, 1)).unwrap();
    collector.add_message(committable(1, 2, b"6")).unwrap();
    collector
}

#[test]
fn v2_round_trip_preserves_checkpoints_and_requests() {
    let collector = two_checkpoints();
    let serializer = CommittableCollectorSerializer::new();
    let bytes = serializer.serialize(&collector).unwrap();
    let restored = serializer.deserialize(2, &bytes).unwrap();

    assert_eq!(restored, collector);
    assert_eq!(restored.checkpoints_up_to(1), vec![1]);
    assert_eq!(restored.checkpoints_up_to(2), vec![1, 2]);
    assert_eq!(
        restored
            .pending_requests_for_subtask(1, 2)
            .iter()
            .map(|request| request.committable().to_vec())
            .collect::<Vec<_>>(),
        vec![b"4".to_vec(), b"5".to_vec()]
    );
}

#[test]
fn multiple_subtasks_round_trip_with_their_requests() {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(1, 7, 1)).unwrap();
    collector.add_message(summary(2, 7, 1)).unwrap();
    collector.add_message(summary(3, 7, 0)).unwrap();
    collector.add_message(committable(1, 7, b"a")).unwrap();
    collector.add_message(committable(2, 7, b"b")).unwrap();

    let serializer = CommittableCollectorSerializer::new();
    let restored = serializer
        .deserialize(2, &serializer.serialize(&collector).unwrap())
        .unwrap();
    assert_eq!(restored, collector);
    assert_eq!(
        restored.pending_requests_for_subtask(7, 1)[0].committable(),
        b"a"
    );
    assert_eq!(
        restored.pending_requests_for_subtask(7, 2)[0].committable(),
        b"b"
    );
    assert!(restored.pending_requests_for_subtask(7, 3).is_empty());
}

#[test]
fn checkpoint_ids_survive_the_round_trip() {
    let collector = two_checkpoints();
    let serializer = CommittableCollectorSerializer::new();
    let restored = serializer
        .deserialize(2, &serializer.serialize(&collector).unwrap())
        .unwrap();
    assert_eq!(restored.checkpoints_up_to(u64::MAX), vec![1, 2]);
    assert_eq!(restored.pending_requests_for_subtask(2, 1).len(), 1);
}

#[test]
fn empty_collector_round_trips() {
    let serializer = CommittableCollectorSerializer::new();
    let collector = CommittableCollector::default();
    let bytes = serializer.serialize(&collector).unwrap();
    assert_eq!(
        serializer.deserialize(2, &bytes).unwrap(),
        CommittableCollector::default()
    );
}

struct StateScript;

impl Committer for StateScript {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        requests[0].signal_failed_with_known_reason();
        requests[1].retry_later();
        Ok(())
    }
}

#[test]
fn request_retry_and_failure_state_round_trip() {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 2)).unwrap();
    collector.add_message(committable(0, 1, b"bad")).unwrap();
    collector.add_message(committable(0, 1, b"retry")).unwrap();
    assert!(
        collector.commit_checkpoint(1, &mut StateScript, 0).is_err(),
        "the retry request keeps the checkpoint pending"
    );

    let serializer = CommittableCollectorSerializer::new();
    let restored = serializer
        .deserialize(2, &serializer.serialize(&collector).unwrap())
        .unwrap();
    let requests = restored.pending_requests_for_subtask(1, 0);
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].committable(), b"bad");
    assert_eq!(requests[0].state(), CommitState::Failed);
    assert_eq!(requests[0].retries(), 0);
    assert_eq!(requests[1].committable(), b"retry");
    assert_eq!(requests[1].state(), CommitState::Retry);
    assert_eq!(requests[1].retries(), 1);
    assert_eq!(restored, collector);
}

#[test]
fn magic_number_and_version_are_validated() {
    let serializer = CommittableCollectorSerializer::new();
    let mut bytes = serializer.serialize(&two_checkpoints()).unwrap();
    bytes[3] ^= 0xff;
    let error = serializer.deserialize(2, &bytes).unwrap_err();
    assert!(
        error.to_string().contains("Unexpected magic number"),
        "unexpected error: {error}"
    );

    let error = serializer
        .deserialize(1, &serializer.serialize(&two_checkpoints()).unwrap())
        .unwrap_err();
    assert!(
        error.to_string().contains("Unrecognized version"),
        "unexpected error: {error}"
    );
}

#[test]
fn truncated_payloads_are_rejected() {
    let serializer = CommittableCollectorSerializer::new();
    let bytes = serializer.serialize(&two_checkpoints()).unwrap();
    for length in [0, 2, 4, 8, bytes.len() - 1] {
        assert!(
            serializer.deserialize(2, &bytes[..length]).is_err(),
            "payload prefix of {length} bytes must not deserialize"
        );
    }
}

struct RetryAndFail;

impl Committer for RetryAndFail {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        requests[0].signal_failed_with_known_reason();
        requests[1].retry_later();
        Ok(())
    }
}

struct Accept;

impl Committer for Accept {
    fn commit(&mut self, _requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        Ok(())
    }
}

fn push_i32(out: &mut Vec<u8>, value: i32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn golden_bytes() -> Vec<u8> {
    let mut out = koral_runtime::committable::COMMITTABLE_COLLECTOR_MAGIC_NUMBER
        .to_be_bytes()
        .to_vec();
    push_i32(&mut out, 1); // checkpoint list version
    push_i32(&mut out, 1); // checkpoint count

    let mut checkpoint = Vec::new();
    checkpoint.extend_from_slice(&1u64.to_be_bytes()); // checkpoint id
    push_i32(&mut checkpoint, 1); // number of subtasks
    push_i32(&mut checkpoint, 2); // subtask list version
    push_i32(&mut checkpoint, 1); // subtask count

    let mut subtask = Vec::new();
    push_i32(&mut subtask, 0); // subtask id
    push_i32(&mut subtask, 0); // request list version
    push_i32(&mut subtask, 2); // request count
    for (bytes, retries, state) in [(b"bad".as_slice(), 0, 2), (b"retry".as_slice(), 1, 1)] {
        let mut request = Vec::new();
        push_i32(&mut request, 0); // committable version
        push_i32(&mut request, bytes.len() as i32);
        request.extend_from_slice(bytes);
        push_i32(&mut request, retries);
        push_i32(&mut request, state); // Flink: FAILED=2, RETRY=1
        push_i32(&mut subtask, request.len() as i32);
        subtask.extend_from_slice(&request);
    }
    push_i32(&mut subtask, 2); // number of committables
    push_i32(&mut subtask, 1); // number failed

    push_i32(&mut checkpoint, subtask.len() as i32);
    checkpoint.extend_from_slice(&subtask);
    push_i32(&mut out, checkpoint.len() as i32);
    out.extend_from_slice(&checkpoint);
    out
}

#[allow(clippy::too_many_arguments)]
fn frame(
    checkpoint_version: i32,
    subtask_version: i32,
    request_version: i32,
    subtask_id: i32,
    retries: i32,
    state: i32,
    expected: i32,
    failed: i32,
) -> Vec<u8> {
    let mut request = Vec::new();
    push_i32(&mut request, request_version);
    push_i32(&mut request, 1);
    request.push(b'x');
    push_i32(&mut request, retries);
    push_i32(&mut request, state);

    let mut subtask = Vec::new();
    push_i32(&mut subtask, subtask_id);
    push_i32(&mut subtask, 0); // request list version
    push_i32(&mut subtask, 1); // request count
    push_i32(&mut subtask, request.len() as i32);
    subtask.extend_from_slice(&request);
    push_i32(&mut subtask, expected);
    push_i32(&mut subtask, failed);

    let mut checkpoint = Vec::new();
    checkpoint.extend_from_slice(&1u64.to_be_bytes());
    push_i32(&mut checkpoint, 1); // number of subtasks
    push_i32(&mut checkpoint, subtask_version);
    push_i32(&mut checkpoint, 1); // subtask count
    push_i32(&mut checkpoint, subtask.len() as i32);
    checkpoint.extend_from_slice(&subtask);

    let mut out = koral_runtime::committable::COMMITTABLE_COLLECTOR_MAGIC_NUMBER
        .to_be_bytes()
        .to_vec();
    push_i32(&mut out, checkpoint_version);
    push_i32(&mut out, 1); // checkpoint count
    push_i32(&mut out, checkpoint.len() as i32);
    out.extend_from_slice(&checkpoint);
    out
}

fn frame_error(bytes: &[u8]) -> String {
    CommittableCollectorSerializer::new()
        .deserialize(2, bytes)
        .unwrap_err()
        .to_string()
}

#[test]
fn corrupt_inner_versions_and_fields_are_rejected() {
    let valid = frame(1, 2, 0, 0, 0, 0, 1, 0);
    assert!(
        CommittableCollectorSerializer::new()
            .deserialize(2, &valid)
            .is_ok()
    );

    let cases = [
        (
            frame(9, 2, 0, 0, 0, 0, 1, 0),
            "Unrecognized checkpoint state version",
        ),
        (
            frame(1, 9, 0, 0, 0, 0, 1, 0),
            "Unrecognized subtask state version",
        ),
        (
            frame(1, 2, 9, 0, 0, 0, 1, 0),
            "Unrecognized committable state version",
        ),
        (frame(1, 2, 0, 0, 0, 9, 1, 0), "invalid request state 9"),
        (frame(1, 2, 0, -1, 0, 0, 1, 0), "negative subtask id"),
        (frame(1, 2, 0, 0, 0, 0, -1, 0), "negative committable count"),
        (frame(1, 2, 0, 0, 0, 0, 1, -1), "negative failed count"),
    ];
    for (bytes, expected_message) in cases {
        let error = frame_error(&bytes);
        assert!(
            error.contains(expected_message),
            "expected {expected_message:?} in {error:?} for frame {bytes:?}"
        );
    }

    let mut wrong_request_list = frame(1, 2, 0, 0, 0, 0, 1, 0);
    wrong_request_list[44..48].copy_from_slice(&9i32.to_be_bytes());
    let error = frame_error(&wrong_request_list);
    assert!(
        error.contains("Unrecognized request state version: 9"),
        "unexpected error: {error}"
    );
}

/// Flink's deserializers read what they need and leave any further bytes unread.
#[test]
fn trailing_collector_bytes_are_ignored() {
    let serializer = CommittableCollectorSerializer::new();
    let expected = two_checkpoints();
    let mut bytes = serializer.serialize(&expected).unwrap();
    bytes.push(0);
    assert_eq!(serializer.deserialize(2, &bytes).unwrap(), expected);
}

/// A subtask that carries more requests than its summary announced is restored as it
/// was written; it is the commit that refuses an incomplete batch.
#[test]
fn more_requests_than_announced_are_restored_as_written() {
    let restored = CommittableCollectorSerializer::new()
        .deserialize(2, &frame(1, 2, 0, 0, 0, 0, 0, 0))
        .unwrap();
    assert_eq!(restored.expected_for_subtask(1, 0), Some(0));
    assert_eq!(restored.pending_requests_for_subtask(1, 0).len(), 1);
}

fn frame_with_extra(level: u8) -> Vec<u8> {
    let mut request = Vec::new();
    push_i32(&mut request, 0);
    push_i32(&mut request, 1);
    request.push(b'x');
    push_i32(&mut request, 0);
    push_i32(&mut request, 0);
    if level == 3 {
        request.push(0);
    }

    let mut subtask = Vec::new();
    push_i32(&mut subtask, 0);
    push_i32(&mut subtask, 0);
    push_i32(&mut subtask, 1);
    push_i32(&mut subtask, request.len() as i32);
    subtask.extend_from_slice(&request);
    push_i32(&mut subtask, 1);
    push_i32(&mut subtask, 0);
    if level == 2 {
        subtask.push(0);
    }

    let mut checkpoint = Vec::new();
    checkpoint.extend_from_slice(&1u64.to_be_bytes());
    push_i32(&mut checkpoint, 1);
    push_i32(&mut checkpoint, 2);
    push_i32(&mut checkpoint, 1);
    push_i32(&mut checkpoint, subtask.len() as i32);
    checkpoint.extend_from_slice(&subtask);
    if level == 1 {
        checkpoint.push(0);
    }

    let mut out = koral_runtime::committable::COMMITTABLE_COLLECTOR_MAGIC_NUMBER
        .to_be_bytes()
        .to_vec();
    push_i32(&mut out, 1);
    push_i32(&mut out, 1);
    push_i32(&mut out, checkpoint.len() as i32);
    out.extend_from_slice(&checkpoint);
    out
}

#[test]
fn trailing_bytes_are_ignored_at_each_nested_level() {
    let serializer = CommittableCollectorSerializer::new();
    let plain = serializer.deserialize(2, &frame_with_extra(0)).unwrap();
    for level in [1, 2, 3] {
        let restored = serializer
            .deserialize(2, &frame_with_extra(level))
            .unwrap_or_else(|error| panic!("level {level}: {error}"));
        assert_eq!(restored, plain, "level {level}");
    }
}

#[test]
fn interleaved_arrivals_restore_grouped_by_subtask() {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(1, 1, 1)).unwrap();
    collector.add_message(summary(2, 1, 1)).unwrap();
    collector.add_message(committable(2, 1, b"two")).unwrap();
    collector.add_message(committable(1, 1, b"one")).unwrap();

    let serializer = CommittableCollectorSerializer::new();
    let restored = serializer
        .deserialize(2, &serializer.serialize(&collector).unwrap())
        .unwrap();

    assert_eq!(
        restored.pending_requests_for_subtask(1, 1)[0].committable(),
        b"one"
    );
    assert_eq!(
        restored.pending_requests_for_subtask(1, 2)[0].committable(),
        b"two"
    );
}

#[test]
fn the_version_2_layout_matches_golden_bytes() {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 2)).unwrap();
    collector.add_message(committable(0, 1, b"bad")).unwrap();
    collector.add_message(committable(0, 1, b"retry")).unwrap();
    assert!(
        collector
            .commit_checkpoint(1, &mut RetryAndFail, 0)
            .is_err()
    );

    let serializer = CommittableCollectorSerializer::new();
    assert_eq!(serializer.serialize(&collector).unwrap(), golden_bytes());
}

#[test]
fn restored_collector_commits_through_the_committer() {
    let serializer = CommittableCollectorSerializer::new();
    let collector = two_checkpoints();
    let mut restored = serializer
        .deserialize(2, &serializer.serialize(&collector).unwrap())
        .unwrap();

    let report = restored.commit_checkpoint(1, &mut Accept, 0).unwrap();
    assert_eq!((report.committed, report.failed), (3, 0));
    let report = restored.commit_checkpoint(2, &mut Accept, 0).unwrap();
    assert_eq!((report.committed, report.failed), (1, 0));
    assert!(restored.checkpoints_up_to(u64::MAX).is_empty());
}

#[test]
fn restored_failed_and_retried_requests_commit() {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 2)).unwrap();
    collector.add_message(committable(0, 1, b"bad")).unwrap();
    collector.add_message(committable(0, 1, b"retry")).unwrap();
    assert!(
        collector
            .commit_checkpoint(1, &mut RetryAndFail, 0)
            .is_err()
    );

    let serializer = CommittableCollectorSerializer::new();
    let mut restored = serializer
        .deserialize(2, &serializer.serialize(&collector).unwrap())
        .unwrap();
    let report = restored.commit_checkpoint(1, &mut Accept, 0).unwrap();
    assert_eq!((report.committed, report.failed), (1, 1));
}

#[test]
fn a_huge_list_count_is_rejected_without_allocating_it() {
    let mut bytes = frame(1, 2, 0, 0, 0, 0, 1, 0);
    bytes[8..12].copy_from_slice(&i32::MAX.to_be_bytes());
    let error = CommittableCollectorSerializer::new()
        .deserialize(2, &bytes)
        .unwrap_err();
    assert!(
        error.to_string().contains("count exceeds remaining input"),
        "unexpected error: {error}"
    );
}

#[test]
fn negative_list_count_and_datum_length_are_rejected() {
    let valid = frame(1, 2, 0, 0, 0, 0, 1, 0);
    let mut negative_count = valid.clone();
    negative_count[8..12].copy_from_slice(&(-1i32).to_be_bytes());
    let error = frame_error(&negative_count);
    assert!(error.contains("negative list count"), "{error}");

    let mut negative_length = valid;
    negative_length[12..16].copy_from_slice(&(-1i32).to_be_bytes());
    let error = frame_error(&negative_length);
    assert!(error.contains("negative datum length"), "{error}");
}

#[test]
fn negative_and_large_retry_counts_are_restored_as_written() {
    // Flink reads the retry count as a Java `int`, so a negative one is kept.
    let negative = frame(1, 2, 0, 0, -1, 0, 1, 0);
    let restored = CommittableCollectorSerializer::new()
        .deserialize(2, &negative)
        .unwrap();
    assert_eq!(restored.pending_requests_for_subtask(1, 0)[0].retries(), -1);

    let boundary = frame(1, 2, 0, 0, 10_000, 0, 1, 0);
    let restored = CommittableCollectorSerializer::new()
        .deserialize(2, &boundary)
        .unwrap();
    assert_eq!(
        restored.pending_requests_for_subtask(1, 0)[0].retries(),
        10_000
    );

    // Flink restores any `int` retry count, and so does this port, without replaying it.
    for retries in [10_001, i32::MAX, i32::MIN] {
        let restored = CommittableCollectorSerializer::new()
            .deserialize(2, &frame(1, 2, 0, 0, retries, 0, 1, 0))
            .unwrap();
        assert_eq!(
            restored.pending_requests_for_subtask(1, 0)[0].retries(),
            retries
        );
    }
}

struct AlwaysRetry;

impl Committer for AlwaysRetry {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        for request in requests {
            request.retry_later();
        }
        Ok(())
    }
}

#[test]
fn large_retry_counts_are_written_and_restored() {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 1)).unwrap();
    collector.add_message(committable(0, 1, b"x")).unwrap();
    assert!(
        collector
            .commit_checkpoint(1, &mut AlwaysRetry, 10_001)
            .is_err()
    );

    let serializer = CommittableCollectorSerializer::new();
    let restored = serializer
        .deserialize(2, &serializer.serialize(&collector).unwrap())
        .unwrap();
    assert_eq!(
        restored.pending_requests_for_subtask(1, 0)[0].retries(),
        10_002
    );
}

/// Flink's retry counter is a Java `int` that wraps: a request restored at `i32::MAX`
/// retries to `i32::MIN` without a panic.
#[test]
fn retry_later_wraps_the_retry_count_like_a_java_int() {
    let mut request = CommitRequest::restored(b"x".to_vec(), i32::MAX, CommitState::Received);
    request.retry_later();
    assert_eq!(request.retries(), i32::MIN);
    assert_eq!(request.state(), CommitState::Retry);
}

fn collector_with(checkpoints: &[(u64, usize, &[u8])]) -> CommittableCollector {
    let mut collector = CommittableCollector::default();
    for (checkpoint, subtask, bytes) in checkpoints {
        collector
            .add_message(summary(*subtask, *checkpoint, 1))
            .unwrap();
        collector
            .add_message(committable(*subtask, *checkpoint, bytes))
            .unwrap();
    }
    collector
}

#[test]
fn merge_sums_overlapping_subtasks_and_concatenates_requests() {
    let mut first = collector_with(&[(1, 0, b"a")]);
    let second = collector_with(&[(1, 0, b"b")]);
    first.merge(second);

    assert_eq!(first.checkpoints_up_to(u64::MAX), vec![1]);
    assert_eq!(first.expected_for_subtask(1, 0), Some(2));
    let requests = first.pending_requests_for_subtask(1, 0);
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].committable(), b"a");
    assert_eq!(requests[1].committable(), b"b");
}

#[test]
fn merge_unions_disjoint_subtasks_and_keeps_the_receivers_count() {
    let mut first = collector_with(&[(1, 0, b"a")]);
    let second = collector_with(&[(1, 1, b"b")]);
    first.merge(second);

    assert_eq!(first.pending_requests_for_subtask(1, 0).len(), 1);
    assert_eq!(first.pending_requests_for_subtask(1, 1).len(), 1);
    assert_eq!(
        first.number_of_subtasks(1),
        Some(1),
        "the merged checkpoint keeps the receiver's subtask count, as Flink's merge does"
    );
    let serializer = CommittableCollectorSerializer::new();
    let restored = serializer
        .deserialize(2, &serializer.serialize(&first).unwrap())
        .unwrap();
    assert_eq!(
        restored, first,
        "the merged subtask count survives a snapshot"
    );
}

#[test]
fn merge_keeps_distinct_checkpoints() {
    let mut first = collector_with(&[(1, 0, b"a")]);
    let second = collector_with(&[(2, 0, b"b")]);
    first.merge(second);

    assert_eq!(first.checkpoints_up_to(u64::MAX), vec![1, 2]);
    // A checkpoint the receiver did not have is taken whole, with its own count.
    assert_eq!(first.number_of_subtasks(2), Some(1));
    assert_eq!(
        first.pending_requests_for_subtask(1, 0)[0].committable(),
        b"a"
    );
    assert_eq!(
        first.pending_requests_for_subtask(2, 0)[0].committable(),
        b"b"
    );
}

/// A receiver with a smaller subtask count keeps it when the incoming collector holds a
/// larger one, as Flink's merge copies the receiver.
#[test]
fn merge_keeps_the_receivers_count_when_the_incoming_one_is_larger() {
    let serializer = CommittableCollectorSerializer::new();
    let mut bytes = frame(1, 2, 0, 0, 0, 0, 1, 0);
    bytes[24..28].copy_from_slice(&5i32.to_be_bytes());
    let incoming = serializer.deserialize(2, &bytes).unwrap();
    assert_eq!(incoming.number_of_subtasks(1), Some(5));

    let mut receiver = collector_with(&[(1, 0, b"a")]);
    receiver.merge(incoming);
    assert_eq!(receiver.number_of_subtasks(1), Some(1));
}

#[test]
fn merge_keeps_an_announced_count_larger_than_the_reported_subtasks() {
    let serializer = CommittableCollectorSerializer::new();
    let mut bytes = frame(1, 2, 0, 0, 0, 0, 1, 0);
    // number_of_subtasks sits after magic, checkpoint-list header, checkpoint
    // datum length and checkpoint id.
    bytes[24..28].copy_from_slice(&3i32.to_be_bytes());
    let mut announced = serializer.deserialize(2, &bytes).unwrap();
    assert_eq!(announced.number_of_subtasks(1), Some(3));

    let mut incoming = CommittableCollector::default();
    incoming.add_message(summary(1, 1, 1)).unwrap();
    incoming.add_message(committable(1, 1, b"b")).unwrap();
    announced.merge(incoming);

    assert_eq!(
        announced.number_of_subtasks(1),
        Some(3),
        "the receiver's larger announced count is preserved"
    );
}
