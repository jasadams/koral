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
// streaming/runtime/io/checkpointing/{CheckpointedInputGate,AlignedCheckpointsTest}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

use koral_runtime::checkpoint::value::{CheckpointException, CheckpointFailureReason};
use koral_runtime::concurrent::FutureError;
use koral_runtime::stream_task::{
    BufferOrEvent, CancelCheckpointMarker, CheckpointBarrier, CheckpointableInput,
    CheckpointableTask, CheckpointedInputGate, InputChannelInfo, InputEvent, InputGate,
    SingleCheckpointBarrierHandler,
};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[derive(Default)]
struct TestGate {
    channels: Vec<InputChannelInfo>,
    queue: Mutex<VecDeque<BufferOrEvent>>,
    blocked: Mutex<HashSet<InputChannelInfo>>,
    resumed: Mutex<Vec<InputChannelInfo>>,
}

impl TestGate {
    fn new(channel_count: usize) -> Arc<Self> {
        Arc::new(Self {
            channels: (0..channel_count)
                .map(|channel| InputChannelInfo::new(0, channel))
                .collect(),
            ..Self::default()
        })
    }

    fn push(&self, event: BufferOrEvent) {
        self.queue.lock().unwrap().push_back(event);
    }
}

impl CheckpointableInput for TestGate {
    fn block_consumption(&self, channel: InputChannelInfo) {
        self.blocked.lock().unwrap().insert(channel);
    }

    fn resume_consumption(&self, channel: InputChannelInfo) -> std::io::Result<()> {
        self.blocked.lock().unwrap().remove(&channel);
        self.resumed.lock().unwrap().push(channel);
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

impl InputGate for TestGate {
    fn poll_next(&self) -> Option<BufferOrEvent> {
        self.queue.lock().unwrap().pop_front()
    }
}

#[derive(Default)]
struct TestTask {
    triggered: Mutex<Vec<i64>>,
    aborted: Mutex<Vec<(i64, CheckpointFailureReason)>>,
    fail_trigger: AtomicBool,
}

impl CheckpointableTask for TestTask {
    fn trigger_checkpoint_on_barrier(&self, barrier: CheckpointBarrier) -> std::io::Result<()> {
        if self.fail_trigger.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("trigger failed"));
        }
        self.triggered.lock().unwrap().push(barrier.id());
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

fn fixture(channel_count: usize) -> (CheckpointedInputGate, Arc<TestGate>, Arc<TestTask>) {
    fixture_with_flag(channel_count, false)
}

/// Like [`fixture`], with FLIP-147's checkpoints-after-tasks-finished flag
/// set explicitly.
fn fixture_with_flag(
    channel_count: usize,
    enable_checkpoints_after_tasks_finish: bool,
) -> (CheckpointedInputGate, Arc<TestGate>, Arc<TestTask>) {
    let gate = TestGate::new(channel_count);
    let task = Arc::new(TestTask::default());
    let handler = SingleCheckpointBarrierHandler::aligned(
        "task",
        task.clone() as Arc<dyn CheckpointableTask>,
        channel_count,
        enable_checkpoints_after_tasks_finish,
        vec![gate.clone() as Arc<dyn CheckpointableInput>],
    );
    (
        CheckpointedInputGate::new(gate.clone() as Arc<dyn InputGate>, handler),
        gate,
        task,
    )
}

fn buffer(channel: usize, value: u8) -> BufferOrEvent {
    BufferOrEvent::buffer(InputChannelInfo::new(0, channel), vec![value])
}

fn barrier(channel: usize, id: i64) -> BufferOrEvent {
    BufferOrEvent::event(
        InputChannelInfo::new(0, channel),
        InputEvent::Barrier(CheckpointBarrier::new(id, 0)),
    )
}

fn end_of_partition(channel: usize) -> BufferOrEvent {
    BufferOrEvent::event(
        InputChannelInfo::new(0, channel),
        InputEvent::EndOfPartition,
    )
}

#[test]
fn a_single_channel_without_barriers_returns_every_buffer_and_end_of_partition() {
    let (mut gate, input, task) = fixture(1);
    input.push(buffer(0, 1));
    input.push(buffer(0, 2));
    input.push(buffer(0, 3));
    input.push(end_of_partition(0));
    for _ in 0..4 {
        assert!(gate.poll_next().expect("the gate is open").is_some());
    }
    assert!(gate.poll_next().unwrap().is_none());
    assert!(gate.is_finished());
    assert_eq!(gate.get_latest_checkpoint_id(), -1);
    assert!(task.triggered.lock().unwrap().is_empty());
    assert!(input.blocked.lock().unwrap().is_empty());
}

#[test]
fn a_multi_channel_without_barriers_preserves_the_input_sequence() {
    let (mut gate, input, _task) = fixture(4);
    let sequence = vec![
        buffer(2, 1),
        buffer(2, 2),
        buffer(0, 3),
        buffer(1, 4),
        buffer(0, 5),
        end_of_partition(0),
        buffer(3, 6),
        buffer(1, 7),
        end_of_partition(3),
        buffer(1, 8),
        end_of_partition(1),
        buffer(2, 9),
        end_of_partition(2),
    ];
    for event in &sequence {
        input.push(event.clone());
    }
    for expected in &sequence {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert!(gate.poll_next().unwrap().is_none());
    assert!(gate.is_finished());
}

#[test]
fn a_single_channel_barrier_sequence_triggers_each_checkpoint() {
    let (mut gate, input, task) = fixture(1);
    let sequence = vec![
        buffer(0, 1),
        buffer(0, 2),
        buffer(0, 3),
        barrier(0, 1),
        buffer(0, 4),
        buffer(0, 5),
        buffer(0, 6),
        buffer(0, 7),
        barrier(0, 2),
        barrier(0, 3),
        buffer(0, 8),
        buffer(0, 9),
        barrier(0, 4),
        barrier(0, 5),
        barrier(0, 6),
        buffer(0, 10),
        end_of_partition(0),
    ];
    for event in &sequence {
        input.push(event.clone());
    }

    while gate.poll_next().unwrap().is_some() {}
    assert_eq!(*task.triggered.lock().unwrap(), vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(gate.get_latest_checkpoint_id(), 6);
    assert!(input.blocked.lock().unwrap().is_empty());
}

#[test]
fn a_multi_channel_barrier_sequence_aligns_and_unblocks() {
    let (mut gate, input, task) = fixture(3);
    // The pinned 29-element `testMultiChannelWithBarriers` sequence. Byte
    // payloads stand in for Flink's buffer sizes; order and channels match.
    let sequence = vec![
        buffer(0, 1),
        buffer(2, 2),
        buffer(0, 3),
        barrier(1, 1),
        barrier(2, 1),
        buffer(0, 4),
        barrier(0, 1),
        buffer(0, 5),
        buffer(0, 6),
        buffer(1, 7),
        buffer(1, 8),
        buffer(2, 9),
        barrier(0, 2),
        barrier(1, 2),
        barrier(2, 2),
        buffer(2, 10),
        buffer(2, 11),
        barrier(2, 3),
        buffer(0, 12),
        buffer(0, 13),
        barrier(0, 3),
        barrier(1, 3),
        barrier(1, 4),
        barrier(2, 4),
        barrier(0, 4),
        buffer(0, 14),
        end_of_partition(0),
        end_of_partition(1),
        end_of_partition(2),
    ];
    assert_eq!(sequence.len(), 29);
    for event in &sequence {
        input.push(event.clone());
    }

    // Pre checkpoint 1.
    for expected in &sequence[..3] {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert_eq!(gate.get_latest_checkpoint_id(), -1);
    assert!(input.blocked.lock().unwrap().is_empty());

    // Checkpoint 1 completes on its last barrier.
    for expected in &sequence[3..7] {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert_eq!(gate.get_latest_checkpoint_id(), 1);
    assert!(!gate.barrier_handler().is_checkpoint_pending());
    assert!(input.blocked.lock().unwrap().is_empty());

    // Pre checkpoint 2, then barriers from all channels.
    for expected in &sequence[7..12] {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    for expected in &sequence[12..15] {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert_eq!(gate.get_latest_checkpoint_id(), 2);
    assert!(input.blocked.lock().unwrap().is_empty());

    // Checkpoint 3 starts on channel 2 and aligns the remaining channels.
    for expected in &sequence[15..18] {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert_eq!(gate.get_latest_checkpoint_id(), 3);
    assert!(gate.barrier_handler().is_checkpoint_pending());
    assert_eq!(
        *input.blocked.lock().unwrap(),
        HashSet::from([InputChannelInfo::new(0, 2)])
    );
    for expected in &sequence[18..21] {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert_eq!(
        *input.blocked.lock().unwrap(),
        HashSet::from([InputChannelInfo::new(0, 0), InputChannelInfo::new(0, 2)])
    );
    assert_eq!(
        &gate
            .poll_next()
            .unwrap()
            .expect("the last checkpoint-3 barrier"),
        &sequence[21]
    );
    assert!(!gate.barrier_handler().is_checkpoint_pending());
    assert!(input.blocked.lock().unwrap().is_empty());

    // Checkpoint 4 is an empty checkpoint.
    for expected in &sequence[22..25] {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert_eq!(gate.get_latest_checkpoint_id(), 4);
    assert!(input.blocked.lock().unwrap().is_empty());

    // Trailing data.
    for expected in &sequence[25..] {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert!(gate.poll_next().unwrap().is_none());
    assert_eq!(*task.triggered.lock().unwrap(), vec![1, 2, 3, 4]);
    assert_eq!(input.resumed.lock().unwrap().len(), 12);
}

#[test]
fn an_end_of_partition_while_pending_aborts_through_the_gate() {
    let (mut gate, input, task) = fixture(3);
    input.push(barrier(0, 1));
    input.push(barrier(1, 1));
    input.push(barrier(2, 1));
    input.push(barrier(2, 2));
    input.push(barrier(0, 2));
    for _ in 0..5 {
        assert!(gate.poll_next().unwrap().is_some());
    }
    let future = gate.get_all_barriers_received_future(2);
    input.push(end_of_partition(1));
    assert_eq!(
        gate.poll_next().unwrap().expect("the EOP").input_event(),
        Some(InputEvent::EndOfPartition)
    );
    assert_eq!(
        *task.aborted.lock().unwrap(),
        vec![(
            2,
            CheckpointFailureReason::CheckpointDeclinedInputEndOfStream
        )]
    );
    assert!(future.get_timeout(Duration::from_secs(1)).is_err());
    assert_eq!(
        gate.barrier_handler().last_end_of_partition_channel(),
        Some(InputChannelInfo::new(0, 1)),
        "the end-of-partition channel reaches the handler"
    );
    assert!(input.blocked.lock().unwrap().is_empty());
}

#[test]
fn a_cancellation_marker_reaches_the_handler() {
    let (mut gate, input, task) = fixture(2);
    input.push(barrier(0, 1));
    assert!(gate.poll_next().unwrap().is_some());
    input.push(BufferOrEvent::event(
        InputChannelInfo::new(0, 1),
        InputEvent::Cancellation(CancelCheckpointMarker::new(1)),
    ));
    assert!(gate.poll_next().unwrap().is_some());
    assert_eq!(
        *task.aborted.lock().unwrap(),
        vec![(
            1,
            CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier
        )]
    );
    assert_eq!(
        gate.barrier_handler().last_cancellation_channel(),
        Some(InputChannelInfo::new(0, 1)),
        "the cancellation channel reaches the handler"
    );
    assert!(input.blocked.lock().unwrap().is_empty());
}

#[test]
fn a_buffer_is_returned_without_reaching_the_handler() {
    let (mut gate, input, task) = fixture(1);
    input.push(buffer(0, 7));
    let event = gate.poll_next().unwrap().expect("the buffer");
    assert_eq!(event.buffer_bytes(), Some(&[7][..]));
    assert!(task.triggered.lock().unwrap().is_empty());
    assert!(task.aborted.lock().unwrap().is_empty());
}

#[test]
fn a_finished_gate_never_delivers_later_events() {
    let (mut gate, input, _task) = fixture(1);
    assert!(gate.poll_next().unwrap().is_none());
    assert!(gate.is_finished());
    input.push(buffer(0, 1));
    assert!(gate.poll_next().unwrap().is_none());
    assert!(gate.is_finished());
}

#[test]
fn close_closes_the_barrier_handler() {
    let (mut gate, input, _task) = fixture(2);
    input.push(barrier(0, 1));
    assert!(gate.poll_next().unwrap().is_some());
    let future = gate.get_all_barriers_received_future(1);
    gate.close();
    match future.get_timeout(Duration::from_secs(1)) {
        Err(FutureError::Failed(message)) => {
            assert!(message.contains("closed"), "unexpected message: {message}");
        }
        other => panic!("close must fail the pending future, got {other:?}"),
    }
}

#[test]
fn a_handler_error_propagates_through_the_gate() {
    let (mut gate, input, task) = fixture(1);
    task.fail_trigger.store(true, Ordering::SeqCst);
    input.push(barrier(0, 1));
    let error = gate.poll_next().expect_err("the handler error propagates");
    assert_eq!(
        error.checkpoint_failure_reason(),
        CheckpointFailureReason::IoException
    );
    assert!(!gate.is_finished());
    assert!(!task.triggered.lock().unwrap().contains(&1));
    // Flink drops the event when the handler throws; the gate returns the error,
    // does not deliver the barrier, and the failed event is not redelivered.
    assert!(gate.poll_next().unwrap().is_none());
}

// FLIP-147 cases from the pinned `AlignedCheckpointsTest` (see the mapping
// comment in aligned_barrier_handler.rs):
// - testTriggerCheckpointsWithEndOfPartition ->
//   an_end_of_partition_channel_completes_the_checkpoint_when_enabled.
// - testDeduplicateChannelsWithBothBarrierAndEndOfPartition ->
//   an_end_of_partition_on_an_already_aligned_channel_is_not_double_counted.
// - testTriggerCheckpointsAfterReceivedEndOfPartition ->
//   a_channel_finished_before_any_checkpoint_shrinks_the_next_targets.

#[test]
fn an_end_of_partition_channel_completes_the_checkpoint_when_enabled() {
    let (mut gate, input, task) = fixture_with_flag(3, true);
    let sequence = vec![barrier(0, 1), barrier(1, 1), end_of_partition(2)];
    for event in &sequence {
        input.push(event.clone());
    }
    for expected in &sequence {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert_eq!(*task.triggered.lock().unwrap(), vec![1]);
    assert!(task.aborted.lock().unwrap().is_empty());
    assert!(!gate.barrier_handler().is_checkpoint_pending());
    assert!(
        input.blocked.lock().unwrap().is_empty(),
        "the trigger unblocks every channel that aligned by barrier"
    );
    let mut resumed = input.resumed.lock().unwrap().clone();
    resumed.sort_by_key(|channel| channel.channel_index());
    assert_eq!(
        resumed,
        vec![InputChannelInfo::new(0, 0), InputChannelInfo::new(0, 1)]
    );
}

#[test]
fn an_end_of_partition_on_an_already_aligned_channel_is_not_double_counted() {
    let (mut gate, input, task) = fixture_with_flag(3, true);
    let sequence = vec![
        barrier(0, 2),
        barrier(1, 2),
        end_of_partition(1),
        barrier(2, 2),
    ];
    for event in &sequence {
        input.push(event.clone());
    }

    for expected in &sequence[..3] {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert!(task.triggered.lock().unwrap().is_empty());
    assert!(task.aborted.lock().unwrap().is_empty());

    assert_eq!(
        &gate
            .poll_next()
            .unwrap()
            .expect("the last checkpoint-2 barrier"),
        &sequence[3]
    );
    assert_eq!(*task.triggered.lock().unwrap(), vec![2]);
    assert!(!gate.barrier_handler().is_checkpoint_pending());
}

#[test]
fn a_channel_finished_before_any_checkpoint_shrinks_the_next_targets() {
    let (mut gate, input, task) = fixture_with_flag(3, true);
    let sequence = vec![
        end_of_partition(2),
        barrier(0, 6),
        barrier(1, 6),
        end_of_partition(1),
        barrier(0, 7),
    ];
    for event in &sequence {
        input.push(event.clone());
    }
    for expected in &sequence {
        assert_eq!(&gate.poll_next().unwrap().expect("an event"), expected);
    }
    assert_eq!(*task.triggered.lock().unwrap(), vec![6, 7]);
    assert!(task.aborted.lock().unwrap().is_empty());
    assert!(!gate.barrier_handler().is_checkpoint_pending());
}
