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
// streaming/runtime/io/checkpointing/AlignedCheckpointsTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use koral_runtime::checkpoint::value::{CheckpointException, CheckpointFailureReason};
use koral_runtime::stream_task::{
    CancelCheckpointMarker, CheckpointBarrier, CheckpointableInput, CheckpointableTask,
    InputChannelInfo, SingleCheckpointBarrierHandler,
};
use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[derive(Default)]
struct TestInput {
    channels: Vec<InputChannelInfo>,
    blocked: Mutex<HashSet<InputChannelInfo>>,
    resumed: Mutex<Vec<InputChannelInfo>>,
    fail_resume: Mutex<HashSet<InputChannelInfo>>,
}

impl TestInput {
    fn new(channel_count: usize) -> Self {
        Self {
            channels: (0..channel_count)
                .map(|channel| InputChannelInfo::new(0, channel))
                .collect(),
            ..Self::default()
        }
    }
}

impl CheckpointableInput for TestInput {
    fn block_consumption(&self, channel: InputChannelInfo) {
        self.blocked.lock().unwrap().insert(channel);
    }

    fn resume_consumption(&self, channel: InputChannelInfo) -> std::io::Result<()> {
        if self.fail_resume.lock().unwrap().contains(&channel) {
            return Err(std::io::Error::other("resume failed"));
        }
        self.resumed.lock().unwrap().push(channel);
        self.blocked.lock().unwrap().remove(&channel);
        Ok(())
    }

    fn get_channel_infos(&self) -> Vec<InputChannelInfo> {
        self.channels.clone()
    }

    fn get_number_of_input_channels(&self) -> usize {
        self.channels.len()
    }

    fn get_input_gate_index(&self) -> usize {
        0
    }
}

#[derive(Default)]
struct TestTask {
    triggered: Mutex<Vec<CheckpointBarrier>>,
    aborted: Mutex<Vec<(i64, CheckpointFailureReason)>>,
    fail_trigger: AtomicBool,
}

impl CheckpointableTask for TestTask {
    fn trigger_checkpoint_on_barrier(&self, barrier: CheckpointBarrier) -> std::io::Result<()> {
        if self.fail_trigger.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("trigger failed"));
        }
        self.triggered.lock().unwrap().push(barrier);
        Ok(())
    }

    fn abort_checkpoint_on_barrier(
        &self,
        checkpoint_id: i64,
        exception: CheckpointException,
    ) -> std::io::Result<()> {
        self.aborted
            .lock()
            .unwrap()
            .push((checkpoint_id, exception.checkpoint_failure_reason()));
        Ok(())
    }
}

fn fixture(
    channel_count: usize,
) -> (
    SingleCheckpointBarrierHandler,
    std::sync::Arc<TestInput>,
    std::sync::Arc<TestTask>,
) {
    fixture_with_flag(channel_count, false)
}

/// Like [`fixture`], with FLIP-147's checkpoints-after-tasks-finished flag
/// set explicitly.
fn fixture_with_flag(
    channel_count: usize,
    enable_checkpoints_after_tasks_finish: bool,
) -> (
    SingleCheckpointBarrierHandler,
    std::sync::Arc<TestInput>,
    std::sync::Arc<TestTask>,
) {
    let input = std::sync::Arc::new(TestInput::new(channel_count));
    let task = std::sync::Arc::new(TestTask::default());
    let handler = SingleCheckpointBarrierHandler::aligned(
        "task",
        task.clone() as std::sync::Arc<dyn CheckpointableTask>,
        channel_count,
        enable_checkpoints_after_tasks_finish,
        vec![input.clone() as std::sync::Arc<dyn CheckpointableInput>],
    );
    (handler, input, task)
}

#[test]
fn a_single_channel_barrier_triggers_immediately() {
    let (mut handler, input, task) = fixture(1);
    let barrier = CheckpointBarrier::new(1, 10);
    handler
        .process_barrier(barrier, InputChannelInfo::new(0, 0), false)
        .expect("the barrier is accepted");
    assert_eq!(*task.triggered.lock().unwrap(), vec![barrier]);
    assert!(input.blocked.lock().unwrap().is_empty());
    assert_eq!(handler.get_latest_checkpoint_id(), 1);
    assert!(
        handler
            .get_all_barriers_received_future(1)
            .get_timeout(Duration::from_secs(1))
            .is_ok()
    );
}

#[test]
fn a_multi_channel_checkpoint_blocks_until_every_barrier_is_aligned() {
    let (mut handler, input, task) = fixture(3);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 1),
            false,
        )
        .unwrap();
    assert_eq!(
        *input.blocked.lock().unwrap(),
        HashSet::from([InputChannelInfo::new(0, 0), InputChannelInfo::new(0, 1)])
    );
    assert!(task.triggered.lock().unwrap().is_empty());
    assert!(handler.is_checkpoint_pending());

    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 2),
            false,
        )
        .unwrap();
    assert_eq!(task.triggered.lock().unwrap().len(), 1);
    assert!(input.blocked.lock().unwrap().is_empty());
    assert_eq!(input.resumed.lock().unwrap().len(), 3);
    assert!(!handler.is_checkpoint_pending());
}

#[test]
fn a_late_barrier_for_a_completed_checkpoint_resumes_the_channel() {
    let (mut handler, input, task) = fixture(1);
    let channel = InputChannelInfo::new(0, 0);
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), channel, false)
        .unwrap();
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), channel, false)
        .unwrap();
    assert_eq!(input.resumed.lock().unwrap().len(), 2);
    assert_eq!(task.triggered.lock().unwrap().len(), 1);
}

#[test]
fn a_newer_barrier_subsumes_the_pending_checkpoint() {
    let (mut handler, _input, task) = fixture(2);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    handler
        .process_barrier(
            CheckpointBarrier::new(2, 0),
            InputChannelInfo::new(0, 1),
            false,
        )
        .unwrap();
    assert_eq!(
        *task.aborted.lock().unwrap(),
        vec![(1, CheckpointFailureReason::CheckpointDeclinedSubsumed)]
    );
    assert_eq!(handler.get_latest_checkpoint_id(), 2);
    handler
        .process_barrier(
            CheckpointBarrier::new(2, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    assert_eq!(
        task.triggered
            .lock()
            .unwrap()
            .last()
            .map(|barrier| barrier.id()),
        Some(2)
    );
}

#[test]
fn a_cancellation_barrier_aborts_the_pending_checkpoint() {
    let (mut handler, input, task) = fixture(2);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    let future = handler.get_all_barriers_received_future(1);
    handler
        .process_cancellation_barrier(CancelCheckpointMarker::new(1), InputChannelInfo::new(0, 0))
        .unwrap();
    assert_eq!(
        *task.aborted.lock().unwrap(),
        vec![(
            1,
            CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
        )]
    );
    assert!(future.get_timeout(Duration::from_secs(1)).is_err());
    assert!(input.blocked.lock().unwrap().is_empty());
    assert!(!handler.is_checkpoint_pending());
}

#[test]
fn an_end_of_partition_while_a_checkpoint_is_pending_aborts_it() {
    let (mut handler, input, task) = fixture(2);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    handler
        .process_end_of_partition(InputChannelInfo::new(0, 1))
        .unwrap();
    assert_eq!(
        *task.aborted.lock().unwrap(),
        vec![(
            1,
            CheckpointFailureReason::CheckpointDeclinedInputEndOfStream
        )]
    );
    assert!(input.blocked.lock().unwrap().is_empty());
    assert_eq!(handler.get_num_open_channels(), 1);
}

/// Flink `processEndOfPartition`'s `isCheckpointAfterTasksFinishedEnabled`
/// branch: with no pending checkpoint, end of partition only decrements the
/// open-channel count and does not touch the barrier handler state.
#[test]
fn an_end_of_partition_without_a_pending_checkpoint_is_a_noop_when_enabled() {
    let (mut handler, _input, task) = fixture_with_flag(3, true);
    handler
        .process_end_of_partition(InputChannelInfo::new(0, 2))
        .unwrap();
    assert!(task.triggered.lock().unwrap().is_empty());
    assert!(task.aborted.lock().unwrap().is_empty());
    assert_eq!(handler.get_num_open_channels(), 2);
    assert!(!handler.is_checkpoint_pending());
}

/// A finished channel does not complete the alignment until every other
/// open channel has also aligned, by barrier or end of partition.
#[test]
fn an_end_of_partition_channel_does_not_complete_alignment_alone() {
    let (mut handler, input, task) = fixture_with_flag(3, true);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    handler
        .process_end_of_partition(InputChannelInfo::new(0, 1))
        .unwrap();
    assert!(task.triggered.lock().unwrap().is_empty());
    assert!(task.aborted.lock().unwrap().is_empty());
    assert!(handler.is_checkpoint_pending());
    assert_eq!(handler.get_num_open_channels(), 2);

    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 2),
            false,
        )
        .unwrap();
    assert_eq!(
        *task.triggered.lock().unwrap(),
        vec![CheckpointBarrier::new(1, 0)]
    );
    assert!(!handler.is_checkpoint_pending());
    assert!(input.blocked.lock().unwrap().is_empty());
}

/// An end-of-partition that itself completes the alignment must still
/// unblock every channel that aligned earlier by barrier, exactly as a
/// completing barrier does.
#[test]
fn an_end_of_partition_that_completes_alignment_unblocks_the_barrier_channel() {
    let (mut handler, input, task) = fixture_with_flag(2, true);
    let channel0 = InputChannelInfo::new(0, 0);
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), channel0, false)
        .unwrap();
    assert!(input.blocked.lock().unwrap().contains(&channel0));

    handler
        .process_end_of_partition(InputChannelInfo::new(0, 1))
        .unwrap();

    assert_eq!(
        *task.triggered.lock().unwrap(),
        vec![CheckpointBarrier::new(1, 0)]
    );
    assert!(!handler.is_checkpoint_pending());
    assert!(
        input.blocked.lock().unwrap().is_empty(),
        "the trigger unblocks the channel that aligned by barrier"
    );
    assert_eq!(*input.resumed.lock().unwrap(), vec![channel0]);
}

/// A trigger failure on the end-of-partition path propagates exactly as it
/// does on the barrier path: without aborting, and leaving the channel that
/// aligned by barrier blocked (unblocking happens after the trigger call,
/// which never returns).
#[test]
fn an_end_of_partition_trigger_error_propagates_without_aborting() {
    let (mut handler, input, task) = fixture_with_flag(2, true);
    let channel0 = InputChannelInfo::new(0, 0);
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), channel0, false)
        .unwrap();
    task.fail_trigger.store(true, Ordering::SeqCst);

    let error = handler
        .process_end_of_partition(InputChannelInfo::new(0, 1))
        .expect_err("the trigger error propagates");

    assert_eq!(
        error.checkpoint_failure_reason(),
        CheckpointFailureReason::IoException
    );
    assert!(task.aborted.lock().unwrap().is_empty());
    assert!(input.blocked.lock().unwrap().contains(&channel0));
}

/// The all-barriers-received future also completes when an end of partition
/// is the aligning event, not only a barrier.
#[test]
fn an_end_of_partition_that_completes_alignment_resolves_the_future() {
    let (mut handler, _input, _task) = fixture_with_flag(2, true);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    let future = handler.get_all_barriers_received_future(1);

    handler
        .process_end_of_partition(InputChannelInfo::new(0, 1))
        .unwrap();

    assert!(future.get_timeout(Duration::from_secs(1)).is_ok());
}

/// Flink `ChannelState.channelFinished`: a channel that aligned by barrier
/// and then also finished is dropped from the handler's own blocked-channel
/// bookkeeping, so a later abort does not try to resume it.
#[test]
fn an_end_of_partition_on_an_aligned_channel_is_not_resumed_again_on_abort() {
    let (mut handler, input, task) = fixture_with_flag(4, true);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 1),
            false,
        )
        .unwrap();
    handler
        .process_end_of_partition(InputChannelInfo::new(0, 1))
        .unwrap();
    assert!(task.triggered.lock().unwrap().is_empty());
    assert!(handler.is_checkpoint_pending());

    handler
        .process_cancellation_barrier(CancelCheckpointMarker::new(1), InputChannelInfo::new(0, 0))
        .unwrap();
    assert_eq!(
        *task.aborted.lock().unwrap(),
        vec![(
            1,
            CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
        )]
    );
    assert_eq!(
        *input.resumed.lock().unwrap(),
        vec![InputChannelInfo::new(0, 0)],
        "the finished channel is never resumed"
    );
}

#[test]
fn a_future_for_an_unstarted_checkpoint_panics() {
    let (handler, _input, _task) = fixture(1);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        handler.get_all_barriers_received_future(4)
    }));
    let payload = outcome.expect_err("unknown checkpoint ids panic");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(message.contains("has not been started at all"));
}

// Koral-authored handler-level tests, with this mapping from the pinned
// `AlignedCheckpointsTest` (there is no `SingleCheckpointBarrierHandlerTest` at
// the pin):
// - testSingleChannelNoBarriers, testMultiChannelNoBarriers: ported in
//   checkpointed_input_gate.rs at the CheckpointedInputGate level with the
//   pinned sequences, adapted only in that byte payloads stand in for Flink's
//   buffers (the port has no buffer factory or ValidatingCheckpointHandler)
//   and the zero alignment-duration assertion is omitted (metrics/clock
//   deferred).
// - testSingleChannelWithBarriers: gate-level in checkpointed_input_gate.rs
//   with the pinned 17-element sequence; handler-level
//   a_single_channel_barrier_triggers_immediately.
// - testMultiChannelWithBarriers: gate-level in checkpointed_input_gate.rs
//   with the pinned 29-element sequence; handler-level
//   a_multi_checkpoint_barrier_sequence_triggers_in_order.
// - testMultiChannelJumpingOverCheckpoint: handler-level only
//   (a_newer_barrier_subsumes_the_pending_checkpoint); a gate-level version is
//   deferred because the gate holds no checkpoint-id logic and only forwards
//   barrier events, which the dedicated barrier-routing test covers.
// - testMissingCancellationBarriers: handler-level only
//   (cancellation_edge_cases_match_flink); a gate-level version is deferred
//   because the extra cases vary handler-side cancellation ids, and the gate's
//   cancellation routing is covered by a_cancellation_marker_reaches_the_handler.
// - testAbortOnCanceledBarriers: handler-level only
//   (a_cancellation_future_carries_the_typed_failure); gate-level deferred for
//   the same handler-side-id reason.
// - testStartAlignmentWithClosedChannels: handler-level only
//   (an_end_of_partition_without_a_pending_checkpoint_decrements_the_next_target);
//   a gate-level version is deferred because the case varies the handler's
//   open-channel count, while the gate's end-of-partition routing is covered by
//   an_end_of_partition_while_pending_aborts_through_the_gate.
// - testEndOfStreamWhileCheckpoint: both levels, adapted at the gate level.
//   The handler test
//   an_end_of_partition_while_a_checkpoint_is_pending_aborts_it follows the
//   port's default mode; the pinned gate test runs with FLIP-147 enabled, so
//   its second checkpoint survives the first end-of-partition and the port's
//   aborting gate test cannot reproduce that sequence verbatim.
// - testSingleChannelAbortCheckpoint and testMultiChannelAbortCheckpoint:
//   handler-level only (a_cancellation_barrier_aborts_the_pending_checkpoint);
//   gate-level versions are deferred because they vary the handler's channel
//   counts, with gate cancellation routing covered separately.
// - testIgnoreCancelBarrierIfCheckpointSubsumed: handler-level only
//   (a_newer_barrier_subsumes_the_pending_checkpoint); gate-level deferred
//   because it varies handler-side ids.
// - testMetrics: skipped with metrics.
// - AlignedCheckpointsMassiveRandomTest: skipped as a randomized stress test;
//   deterministic handler and input-gate sequences cover the same paths.
// - testTriggerCheckpointsWithEndOfPartition ->
//   an_end_of_partition_channel_completes_the_checkpoint_when_enabled in
//   checkpointed_input_gate.rs.
// - testDeduplicateChannelsWithBothBarrierAndEndOfPartition ->
//   an_end_of_partition_on_an_already_aligned_channel_is_not_double_counted
//   in checkpointed_input_gate.rs.
// - testTriggerCheckpointsAfterReceivedEndOfPartition ->
//   a_channel_finished_before_any_checkpoint_shrinks_the_next_targets in
//   checkpointed_input_gate.rs.
// The tests below are handler-level, not buffer sequences. Buffer sequences are
// in checkpointed_input_gate.rs. SubtaskCheckpointCoordinator and
// AsyncCheckpointRunnable remain in the later subtask-checkpointing slice.

#[test]
fn a_multi_checkpoint_barrier_sequence_triggers_in_order() {
    let (mut handler, input, task) = fixture(3);
    for id in 1..=3 {
        for channel in 0..3 {
            handler
                .process_barrier(
                    CheckpointBarrier::new(id, 0),
                    InputChannelInfo::new(0, channel),
                    false,
                )
                .unwrap();
        }
        assert!(input.blocked.lock().unwrap().is_empty());
    }
    assert_eq!(
        task.triggered
            .lock()
            .unwrap()
            .iter()
            .map(|barrier| barrier.id())
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(handler.get_latest_checkpoint_id(), 3);
}

#[test]
fn an_older_barrier_is_ignored_and_resumed() {
    let (mut handler, input, task) = fixture(1);
    let channel = InputChannelInfo::new(0, 0);
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), channel, false)
        .unwrap();
    handler
        .process_barrier(CheckpointBarrier::new(0, 0), channel, false)
        .unwrap();
    assert_eq!(handler.get_latest_checkpoint_id(), 1);
    assert_eq!(task.triggered.lock().unwrap().len(), 1);
    handler
        .process_barrier(CheckpointBarrier::new(2, 0), channel, false)
        .unwrap();
    assert_eq!(task.triggered.lock().unwrap().len(), 2);
    assert!(input.blocked.lock().unwrap().is_empty());
}

#[test]
fn subsuming_a_checkpoint_unblocks_its_channels_and_fails_its_future() {
    let (mut handler, input, task) = fixture(2);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    let old_future = handler.get_all_barriers_received_future(1);
    assert!(
        input
            .blocked
            .lock()
            .unwrap()
            .contains(&InputChannelInfo::new(0, 0))
    );
    handler
        .process_barrier(
            CheckpointBarrier::new(2, 0),
            InputChannelInfo::new(0, 1),
            false,
        )
        .unwrap();
    assert!(
        !input
            .blocked
            .lock()
            .unwrap()
            .contains(&InputChannelInfo::new(0, 0))
    );
    assert!(
        input
            .blocked
            .lock()
            .unwrap()
            .contains(&InputChannelInfo::new(0, 1))
    );
    match old_future
        .get_timeout(Duration::from_secs(1))
        .expect_err("the subsumed future fails")
    {
        koral_runtime::concurrent::FutureError::CheckpointFailure(error) => assert_eq!(
            error.checkpoint_failure_reason(),
            CheckpointFailureReason::CheckpointDeclinedSubsumed
        ),
        other => panic!("unexpected future error: {other:?}"),
    }
    assert_eq!(task.aborted.lock().unwrap().len(), 1);
}

#[test]
fn a_cancellation_future_carries_the_typed_failure() {
    let (mut handler, _input, _task) = fixture(2);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    let future = handler.get_all_barriers_received_future(1);
    handler
        .process_cancellation_barrier(CancelCheckpointMarker::new(1), InputChannelInfo::new(0, 0))
        .unwrap();
    match future
        .get_timeout(Duration::from_secs(1))
        .expect_err("the cancelled future fails")
    {
        koral_runtime::concurrent::FutureError::CheckpointFailure(error) => assert_eq!(
            error.checkpoint_failure_reason(),
            CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
        ),
        other => panic!("unexpected future error: {other:?}"),
    }
}

#[test]
fn cancellation_edge_cases_match_flink() {
    let (mut handler, _input, task) = fixture(2);
    // Nothing pending: a newer id still aborts (Flink's condition).
    handler
        .process_cancellation_barrier(CancelCheckpointMarker::new(1), InputChannelInfo::new(0, 0))
        .unwrap();
    assert_eq!(
        *task.aborted.lock().unwrap(),
        vec![(
            1,
            CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
        )]
    );
    task.aborted.lock().unwrap().clear();
    // An older id is ignored.
    handler
        .process_barrier(
            CheckpointBarrier::new(2, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    handler
        .process_cancellation_barrier(CancelCheckpointMarker::new(1), InputChannelInfo::new(0, 0))
        .unwrap();
    assert!(task.aborted.lock().unwrap().is_empty());
    // The same id with aligned channels is aborted.
    handler
        .process_cancellation_barrier(CancelCheckpointMarker::new(2), InputChannelInfo::new(0, 0))
        .unwrap();
    assert_eq!(
        *task.aborted.lock().unwrap(),
        vec![(
            2,
            CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
        )]
    );
}

#[test]
fn a_duplicate_barrier_on_one_channel_does_not_advance_the_alignment() {
    let (mut handler, input, task) = fixture(2);
    let channel = InputChannelInfo::new(0, 0);
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), channel, false)
        .unwrap();
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), channel, false)
        .unwrap();
    assert!(task.triggered.lock().unwrap().is_empty());
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 1),
            false,
        )
        .unwrap();
    assert_eq!(task.triggered.lock().unwrap().len(), 1);
    assert!(input.blocked.lock().unwrap().is_empty());
}

#[test]
fn an_end_of_partition_without_a_pending_checkpoint_decrements_the_next_target() {
    let (mut handler, _input, task) = fixture(3);
    handler
        .process_end_of_partition(InputChannelInfo::new(0, 2))
        .unwrap();
    assert!(task.aborted.lock().unwrap().is_empty());
    assert_eq!(handler.get_num_open_channels(), 2);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            false,
        )
        .unwrap();
    assert!(task.triggered.lock().unwrap().is_empty());
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 1),
            false,
        )
        .unwrap();
    assert_eq!(task.triggered.lock().unwrap().len(), 1);
}

#[test]
fn an_rpc_triggered_barrier_does_not_block_the_channel() {
    let (mut handler, input, task) = fixture(2);
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 0),
            true,
        )
        .unwrap();
    assert!(input.blocked.lock().unwrap().is_empty());
    assert!(task.triggered.lock().unwrap().is_empty());
    handler
        .process_barrier(
            CheckpointBarrier::new(1, 0),
            InputChannelInfo::new(0, 1),
            true,
        )
        .unwrap();
    assert_eq!(task.triggered.lock().unwrap().len(), 1);
}

#[test]
fn a_trigger_error_propagates_without_aborting() {
    let (mut handler, input, task) = fixture(1);
    task.fail_trigger.store(true, Ordering::SeqCst);
    let channel = InputChannelInfo::new(0, 0);
    let error = handler
        .process_barrier(CheckpointBarrier::new(1, 0), channel, false)
        .expect_err("the trigger error propagates");
    assert_eq!(
        error.checkpoint_failure_reason(),
        CheckpointFailureReason::IoException
    );
    assert!(task.aborted.lock().unwrap().is_empty());
    assert!(input.blocked.lock().unwrap().contains(&channel));
    assert_eq!(handler.get_latest_checkpoint_id(), 1);
}

#[test]
fn a_resume_error_retains_the_blocked_channels() {
    let (mut handler, input, task) = fixture(2);
    let first = InputChannelInfo::new(0, 0);
    let second = InputChannelInfo::new(0, 1);
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), first, false)
        .unwrap();
    // The final barrier triggers and unblocks; make the second resume fail.
    input.fail_resume.lock().unwrap().insert(second);
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), second, false)
        .unwrap_err();
    assert!(input.blocked.lock().unwrap().contains(&second));
    // A retry through abort unblocks both once the error is cleared.
    input.fail_resume.lock().unwrap().clear();
    handler
        .process_cancellation_barrier(CancelCheckpointMarker::new(1), InputChannelInfo::new(0, 0))
        .unwrap();
    assert!(input.blocked.lock().unwrap().is_empty());
    assert_eq!(task.triggered.lock().unwrap().len(), 1);
}

#[test]
fn the_barrier_handler_is_send() {
    fn assert_send<T: Send>() {}
    assert_send::<SingleCheckpointBarrierHandler>();
}

#[test]
fn a_cancellation_for_a_completed_checkpoint_is_ignored() {
    let (mut handler, _input, task) = fixture(1);
    let channel = InputChannelInfo::new(0, 0);
    handler
        .process_barrier(CheckpointBarrier::new(1, 0), channel, false)
        .unwrap();
    assert!(!handler.is_checkpoint_pending());
    handler
        .process_cancellation_barrier(CancelCheckpointMarker::new(1), InputChannelInfo::new(0, 0))
        .unwrap();
    assert!(
        task.aborted.lock().unwrap().is_empty(),
        "a completed checkpoint with no aligned channels ignores a late cancel"
    );
}
