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
// Modified for Koral from flink-runtime io/network/api/CheckpointBarrier.java,
// io/network/api/CancelCheckpointMarker.java,
// io/network/partition/consumer/CheckpointableInput.java,
// jobgraph/tasks/CheckpointableTask.java and
// streaming/runtime/io/checkpointing/{CheckpointBarrierHandler,
// SingleCheckpointBarrierHandler,BarrierHandlerState,
// AbstractAlignedBarrierHandlerState,WaitingForFirstBarrier,CollectingBarriers,
// ChannelState}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Task-side aligned checkpoint barriers and the aligned barrier handler.
//!
//! Only the aligned exactly-once path is ported. Alternating/unaligned
//! checkpoints, alignment announcements and timeouts, priority events and the
//! base handler's metrics and clock are deferred (later task-side work). The
//! ticket's older `AlignedCheckpointState` maps to the pinned
//! `AbstractAlignedBarrierHandlerState`/`CollectingBarriers`; no such class
//! exists at the pin.
//!
//! `enable_checkpoints_after_tasks_finish` is FLIP-147's job-side flag,
//! passed into [`SingleCheckpointBarrierHandler::aligned`] as a constructor
//! parameter rather than read from configuration (reading the real option is
//! deferred). When set, [`SingleCheckpointBarrierHandler::process_end_of_partition`]
//! treats a finished channel's end of partition as aligned for any pending
//! checkpoint instead of aborting it.

use crate::checkpoint::value::{CheckpointException, CheckpointFailureReason};
use crate::concurrent::CompletableFuture;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::Mutex;

/// Flink `InputChannelInfo`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InputChannelInfo {
    gate_index: usize,
    channel_index: usize,
}

impl InputChannelInfo {
    pub const fn new(gate_index: usize, channel_index: usize) -> Self {
        Self {
            gate_index,
            channel_index,
        }
    }

    pub const fn gate_index(self) -> usize {
        self.gate_index
    }

    pub const fn channel_index(self) -> usize {
        self.channel_index
    }
}

impl fmt::Display for InputChannelInfo {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "InputChannelInfo({}, {})",
            self.gate_index, self.channel_index
        )
    }
}

/// Flink `CheckpointBarrier` for the aligned path.
///
/// The unaligned flag and checkpoint options are deferred with the unaligned
/// path; the id and timestamp carry the aligned semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointBarrier {
    id: i64,
    timestamp: i64,
}

impl CheckpointBarrier {
    pub const fn new(id: i64, timestamp: i64) -> Self {
        Self { id, timestamp }
    }

    pub const fn id(self) -> i64 {
        self.id
    }

    pub const fn timestamp(self) -> i64 {
        self.timestamp
    }

    pub const fn is_checkpoint(self) -> bool {
        true
    }
}

impl fmt::Display for CheckpointBarrier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "CheckpointBarrier {} @ {}",
            self.id, self.timestamp
        )
    }
}

/// Flink `CancelCheckpointMarker`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelCheckpointMarker {
    checkpoint_id: i64,
}

impl CancelCheckpointMarker {
    pub const fn new(checkpoint_id: i64) -> Self {
        Self { checkpoint_id }
    }

    pub const fn checkpoint_id(self) -> i64 {
        self.checkpoint_id
    }
}

/// Flink `CheckpointableInput`, restricted to the aligned methods.
pub trait CheckpointableInput: Send + Sync {
    fn block_consumption(&self, channel: InputChannelInfo);

    fn resume_consumption(&self, channel: InputChannelInfo) -> std::io::Result<()>;

    fn get_channel_infos(&self) -> Vec<InputChannelInfo>;

    fn get_number_of_input_channels(&self) -> usize;

    fn get_input_gate_index(&self) -> usize;

    fn checkpoint_started(&self, _barrier: CheckpointBarrier) -> Result<(), CheckpointException> {
        Ok(())
    }

    fn checkpoint_stopped(&self, _cancelled_checkpoint_id: i64) {}
}

/// Flink `CheckpointableTask`: the handler's callback into its task.
pub trait CheckpointableTask: Send + Sync {
    fn trigger_checkpoint_on_barrier(&self, barrier: CheckpointBarrier) -> std::io::Result<()>;

    fn abort_checkpoint_on_barrier(
        &self,
        checkpoint_id: i64,
        exception: CheckpointException,
    ) -> std::io::Result<()>;
}

struct ChannelState {
    blocked_channels: HashSet<InputChannelInfo>,
    inputs: Vec<Arc<dyn CheckpointableInput>>,
}

impl ChannelState {
    fn new(inputs: Vec<Arc<dyn CheckpointableInput>>) -> Self {
        Self {
            blocked_channels: HashSet::new(),
            inputs,
        }
    }

    fn block_channel(&mut self, channel: InputChannelInfo) {
        self.inputs[channel.gate_index()].block_consumption(channel);
        self.blocked_channels.insert(channel);
    }

    /// Flink `ChannelState.channelFinished`: a finished channel is no longer
    /// blocked and needs no resume, since it will never produce more data.
    fn channel_finished(&mut self, channel: InputChannelInfo) {
        self.blocked_channels.remove(&channel);
    }

    fn unblock_all_channels(&mut self) -> Result<(), CheckpointException> {
        // Flink keeps the blocked set when a resume throws; clearing it after the
        // loop means a failed channel is retried instead of silently staying
        // blocked forever.
        for channel in self.blocked_channels.iter().copied() {
            self.inputs[channel.gate_index()]
                .resume_consumption(channel)
                .map_err(|error| {
                    CheckpointException::new_with_message(
                        error.to_string(),
                        CheckpointFailureReason::IoException,
                    )
                })?;
        }
        self.blocked_channels.clear();
        Ok(())
    }
}

trait BarrierHandlerState: Send {
    fn barrier_received(
        &mut self,
        controller: &mut dyn Controller,
        channel: InputChannelInfo,
        barrier: CheckpointBarrier,
        mark_channel_blocked: bool,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException>;

    /// Flink `BarrierHandlerState.endOfPartitionReceived`: treats a finished
    /// channel's end of partition as aligned for FLIP-147.
    fn end_of_partition_received(
        &mut self,
        controller: &mut dyn Controller,
        channel: InputChannelInfo,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException>;

    fn abort(
        &mut self,
        cancelled_id: i64,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException>;
}

trait Controller {
    fn all_barriers_received(&self) -> bool;

    /// Flink `BarrierHandlerState.Controller.getPendingCheckpointBarrier`.
    fn get_pending_checkpoint_barrier(&self) -> Option<CheckpointBarrier>;

    fn trigger_global_checkpoint(
        &self,
        barrier: CheckpointBarrier,
    ) -> Result<(), CheckpointException>;
}

/// Flink `AbstractAlignedBarrierHandlerState`: the barrier handling the two aligned
/// states share. A state supplies its channel state and what it becomes while barriers
/// are still missing; the provided methods are the shared `barrierReceived`,
/// `triggerGlobalCheckpoint` and `abort`.
trait AbstractAlignedBarrierHandlerState {
    fn channel_state(&mut self) -> &mut ChannelState;

    /// Flink `convertAfterBarrierReceived`.
    fn convert_after_barrier_received(&self) -> Box<dyn BarrierHandlerState>;

    fn aligned_barrier_received(
        &mut self,
        controller: &mut dyn Controller,
        channel: InputChannelInfo,
        barrier: CheckpointBarrier,
        mark_channel_blocked: bool,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        if mark_channel_blocked {
            self.channel_state().block_channel(channel);
        }
        if controller.all_barriers_received() {
            return self.trigger_global_checkpoint(controller, barrier);
        }
        Ok(self.convert_after_barrier_received())
    }

    fn trigger_global_checkpoint(
        &mut self,
        controller: &mut dyn Controller,
        barrier: CheckpointBarrier,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        controller.trigger_global_checkpoint(barrier)?;
        let state = self.channel_state();
        state.unblock_all_channels()?;
        Ok(Box::new(WaitingForFirstBarrier::new(state.inputs.clone())))
    }

    fn aligned_abort(&mut self) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        let state = self.channel_state();
        state.unblock_all_channels()?;
        Ok(Box::new(WaitingForFirstBarrier::new(state.inputs.clone())))
    }
}

struct WaitingForFirstBarrier {
    state: ChannelState,
}

impl AbstractAlignedBarrierHandlerState for WaitingForFirstBarrier {
    fn channel_state(&mut self) -> &mut ChannelState {
        &mut self.state
    }

    fn convert_after_barrier_received(&self) -> Box<dyn BarrierHandlerState> {
        Box::new(CollectingBarriers {
            state: self.state.clone_state(),
        })
    }
}

impl WaitingForFirstBarrier {
    fn new(inputs: Vec<Arc<dyn CheckpointableInput>>) -> Self {
        Self {
            state: ChannelState::new(inputs),
        }
    }
}

impl BarrierHandlerState for WaitingForFirstBarrier {
    fn barrier_received(
        &mut self,
        controller: &mut dyn Controller,
        channel: InputChannelInfo,
        barrier: CheckpointBarrier,
        mark_channel_blocked: bool,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        self.aligned_barrier_received(controller, channel, barrier, mark_channel_blocked)
    }

    fn end_of_partition_received(
        &mut self,
        _controller: &mut dyn Controller,
        channel: InputChannelInfo,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        // Defensive, matching Flink's own "do nothing" comment: reaching this
        // state requires a pending checkpoint (the caller only transforms
        // state when one exists), but the first channel to align any pending
        // checkpoint's barrier already moves the state to `CollectingBarriers`
        // in the same call. So a pending checkpoint and this state never
        // coincide through the public API; this exists only to implement the
        // trait completely.
        self.state.channel_finished(channel);
        Ok(Box::new(WaitingForFirstBarrier {
            state: self.state.clone_state(),
        }))
    }

    fn abort(
        &mut self,
        _cancelled_id: i64,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        self.aligned_abort()
    }
}

struct CollectingBarriers {
    state: ChannelState,
}

impl AbstractAlignedBarrierHandlerState for CollectingBarriers {
    fn channel_state(&mut self) -> &mut ChannelState {
        &mut self.state
    }

    fn convert_after_barrier_received(&self) -> Box<dyn BarrierHandlerState> {
        Box::new(CollectingBarriers {
            state: self.state.clone_state(),
        })
    }
}

impl BarrierHandlerState for CollectingBarriers {
    fn barrier_received(
        &mut self,
        controller: &mut dyn Controller,
        channel: InputChannelInfo,
        barrier: CheckpointBarrier,
        mark_channel_blocked: bool,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        self.aligned_barrier_received(controller, channel, barrier, mark_channel_blocked)
    }

    fn end_of_partition_received(
        &mut self,
        controller: &mut dyn Controller,
        channel: InputChannelInfo,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        self.state.channel_finished(channel);
        if controller.all_barriers_received() {
            let barrier = controller
                .get_pending_checkpoint_barrier()
                .unwrap_or_else(|| {
                    panic!("At least one barrier received in collecting barrier state.")
                });
            return self.trigger_global_checkpoint(controller, barrier);
        }
        Ok(self.convert_after_barrier_received())
    }

    fn abort(
        &mut self,
        _cancelled_id: i64,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        self.aligned_abort()
    }
}

impl ChannelState {
    fn clone_state(&self) -> Self {
        Self {
            blocked_channels: self.blocked_channels.clone(),
            inputs: self.inputs.clone(),
        }
    }
}

/// Flink `SingleCheckpointBarrierHandler` for the aligned path.
pub struct SingleCheckpointBarrierHandler {
    task_name: String,
    to_notify: Arc<dyn CheckpointableTask>,
    inputs: Vec<Arc<dyn CheckpointableInput>>,
    num_open_channels: usize,
    current_checkpoint_id: i64,
    pending_checkpoint_barrier: Option<CheckpointBarrier>,
    aligned_channels: HashSet<InputChannelInfo>,
    target_channel_count: usize,
    last_cancelled_or_completed_checkpoint_id: i64,
    all_barriers_received: CompletableFuture<()>,
    state: Box<dyn BarrierHandlerState>,
    enable_checkpoints_after_tasks_finish: bool,
    #[cfg(any(test, feature = "test-utils"))]
    last_cancellation_channel: Mutex<Option<InputChannelInfo>>,
    #[cfg(any(test, feature = "test-utils"))]
    last_end_of_partition_channel: Mutex<Option<InputChannelInfo>>,
}

impl SingleCheckpointBarrierHandler {
    pub fn aligned(
        task_name: impl Into<String>,
        to_notify: Arc<dyn CheckpointableTask>,
        num_open_channels: usize,
        enable_checkpoints_after_tasks_finish: bool,
        inputs: Vec<Arc<dyn CheckpointableInput>>,
    ) -> Self {
        Self {
            task_name: task_name.into(),
            to_notify,
            state: Box::new(WaitingForFirstBarrier::new(inputs.clone())),
            inputs,
            num_open_channels,
            current_checkpoint_id: -1,
            pending_checkpoint_barrier: None,
            aligned_channels: HashSet::new(),
            target_channel_count: 0,
            last_cancelled_or_completed_checkpoint_id: -1,
            all_barriers_received: CompletableFuture::new(),
            enable_checkpoints_after_tasks_finish,
            #[cfg(any(test, feature = "test-utils"))]
            last_cancellation_channel: Mutex::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            last_end_of_partition_channel: Mutex::new(None),
        }
    }

    pub fn process_barrier(
        &mut self,
        barrier: CheckpointBarrier,
        channel: InputChannelInfo,
        is_rpc_triggered: bool,
    ) -> Result<(), CheckpointException> {
        let barrier_id = barrier.id();
        if self.current_checkpoint_id > barrier_id
            || (self.current_checkpoint_id == barrier_id && !self.is_checkpoint_pending())
        {
            self.inputs[channel.gate_index()]
                .resume_consumption(channel)
                .map_err(|error| {
                    CheckpointException::new_with_message(
                        error.to_string(),
                        CheckpointFailureReason::IoException,
                    )
                })?;
            return Ok(());
        }

        self.check_new_checkpoint(barrier)?;
        let mark_channel_blocked = !is_rpc_triggered;
        self.mark_checkpoint_aligned_and_transform(channel, move |state, controller| {
            state.barrier_received(controller, channel, barrier, mark_channel_blocked)
        })
    }

    /// Flink `markCheckpointAlignedAndTransformState`, reduced to the state
    /// transition: the alignment-timer bookkeeping it also does is deferred
    /// with metrics and the alternating path. `state_transformer` is Flink's
    /// `FunctionWithException` parameter, applying either `barrierReceived`
    /// or `endOfPartitionReceived` to the current state.
    fn mark_checkpoint_aligned_and_transform(
        &mut self,
        aligned_channel: InputChannelInfo,
        state_transformer: impl FnOnce(
            &mut dyn BarrierHandlerState,
            &mut dyn Controller,
        )
            -> Result<Box<dyn BarrierHandlerState>, CheckpointException>,
    ) -> Result<(), CheckpointException> {
        self.aligned_channels.insert(aligned_channel);

        let outcome = {
            let mut controller = ControllerImpl {
                all_barriers_received: self.aligned_channels.len() == self.target_channel_count,
                pending_checkpoint_barrier: self.pending_checkpoint_barrier,
                to_notify: Arc::clone(&self.to_notify),
            };
            state_transformer(self.state.as_mut(), &mut controller)
        };
        self.state = outcome?;

        if self.aligned_channels.len() == self.target_channel_count {
            self.aligned_channels.clear();
            self.last_cancelled_or_completed_checkpoint_id = self.current_checkpoint_id;
            self.all_barriers_received.complete(());
        }
        Ok(())
    }

    fn check_new_checkpoint(
        &mut self,
        barrier: CheckpointBarrier,
    ) -> Result<(), CheckpointException> {
        let barrier_id = barrier.id();
        if self.current_checkpoint_id >= barrier_id {
            return Ok(());
        }
        if self.is_checkpoint_pending() {
            self.abort_internal(
                self.current_checkpoint_id,
                CheckpointException::new(CheckpointFailureReason::CheckpointDeclinedSubsumed),
            )?;
        }
        self.current_checkpoint_id = barrier_id;
        self.pending_checkpoint_barrier = Some(barrier);
        self.aligned_channels.clear();
        self.target_channel_count = self.num_open_channels;
        self.all_barriers_received = CompletableFuture::new();
        Ok(())
    }

    pub fn process_cancellation_barrier(
        &mut self,
        cancel_barrier: CancelCheckpointMarker,
        _channel: InputChannelInfo,
    ) -> Result<(), CheckpointException> {
        #[cfg(any(test, feature = "test-utils"))]
        {
            *self
                .last_cancellation_channel
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(_channel);
        }
        let cancelled_id = cancel_barrier.checkpoint_id();
        if cancelled_id > self.current_checkpoint_id
            || (cancelled_id == self.current_checkpoint_id && !self.aligned_channels.is_empty())
        {
            self.abort_internal(
                cancelled_id,
                CheckpointException::new(
                    CheckpointFailureReason::CheckpointDeclinedOnCancellationBarrier,
                ),
            )?;
        }
        Ok(())
    }

    pub fn process_end_of_partition(
        &mut self,
        channel: InputChannelInfo,
    ) -> Result<(), CheckpointException> {
        #[cfg(any(test, feature = "test-utils"))]
        {
            *self
                .last_end_of_partition_channel
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(channel);
        }
        self.num_open_channels = self.num_open_channels.saturating_sub(1);

        if !self.enable_checkpoints_after_tasks_finish {
            if self.is_checkpoint_pending() {
                self.abort_internal(
                    self.current_checkpoint_id,
                    CheckpointException::new(
                        CheckpointFailureReason::CheckpointDeclinedInputEndOfStream,
                    ),
                )?;
            }
            return Ok(());
        }

        if !self.is_checkpoint_pending() {
            return Ok(());
        }

        // Defensive, matching Flink's own `checkState`: `check_new_checkpoint`
        // always sets `pending_checkpoint_barrier` together with the
        // `current_checkpoint_id` that makes `is_checkpoint_pending` true, so
        // this is unreachable through the public API.
        if self.pending_checkpoint_barrier.is_none() {
            panic!(
                "pending checkpoint barrier should not be null when there is pending checkpoint."
            );
        }

        self.mark_checkpoint_aligned_and_transform(channel, move |state, controller| {
            state.end_of_partition_received(controller, channel)
        })
    }

    fn abort_internal(
        &mut self,
        cancelled_id: i64,
        exception: CheckpointException,
    ) -> Result<(), CheckpointException> {
        self.current_checkpoint_id = self.current_checkpoint_id.max(cancelled_id);
        self.last_cancelled_or_completed_checkpoint_id = self
            .last_cancelled_or_completed_checkpoint_id
            .max(cancelled_id);
        self.pending_checkpoint_barrier = None;
        self.aligned_channels.clear();
        self.target_channel_count = 0;
        self.state = self.state.abort(cancelled_id)?;
        self.to_notify
            .abort_checkpoint_on_barrier(cancelled_id, exception.clone())
            .map_err(|error| {
                CheckpointException::new_with_message(
                    error.to_string(),
                    CheckpointFailureReason::IoException,
                )
            })?;
        self.all_barriers_received
            .complete_checkpoint_failure(exception);
        Ok(())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn last_cancellation_channel(&self) -> Option<InputChannelInfo> {
        *self
            .last_cancellation_channel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn last_end_of_partition_channel(&self) -> Option<InputChannelInfo> {
        *self
            .last_end_of_partition_channel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn get_latest_checkpoint_id(&self) -> i64 {
        self.current_checkpoint_id
    }

    pub fn is_checkpoint_pending(&self) -> bool {
        self.current_checkpoint_id != self.last_cancelled_or_completed_checkpoint_id
            && self.current_checkpoint_id >= 0
    }

    pub fn get_num_open_channels(&self) -> usize {
        self.num_open_channels
    }

    pub fn get_all_barriers_received_future(&self, checkpoint_id: i64) -> CompletableFuture<()> {
        if checkpoint_id < self.current_checkpoint_id || self.num_open_channels == 0 {
            return CompletableFuture::completed(());
        }
        if checkpoint_id > self.current_checkpoint_id {
            panic!("Checkpoint {checkpoint_id} has not been started at all");
        }
        self.all_barriers_received.clone()
    }

    pub fn close(&mut self) {
        if !self.all_barriers_received.is_done() {
            self.all_barriers_received
                .complete_exceptionally("the barrier handler was closed");
        }
    }
}

struct ControllerImpl {
    all_barriers_received: bool,
    pending_checkpoint_barrier: Option<CheckpointBarrier>,
    to_notify: Arc<dyn CheckpointableTask>,
}

impl Controller for ControllerImpl {
    fn all_barriers_received(&self) -> bool {
        self.all_barriers_received
    }

    fn get_pending_checkpoint_barrier(&self) -> Option<CheckpointBarrier> {
        self.pending_checkpoint_barrier
    }

    fn trigger_global_checkpoint(
        &self,
        barrier: CheckpointBarrier,
    ) -> Result<(), CheckpointException> {
        self.to_notify
            .trigger_checkpoint_on_barrier(barrier)
            .map_err(|error| {
                CheckpointException::new_with_message(
                    error.to_string(),
                    CheckpointFailureReason::IoException,
                )
            })
    }
}

impl fmt::Display for SingleCheckpointBarrierHandler {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}: current checkpoint: {}, current aligned channels: {}, target channel count: {}",
            self.task_name,
            self.current_checkpoint_id,
            self.aligned_channels.len(),
            self.target_channel_count
        )
    }
}

/// A task-input event delivered by an [`InputGate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputEvent {
    Barrier(CheckpointBarrier),
    Cancellation(CancelCheckpointMarker),
    EndOfPartition,
}

/// Flink `BufferOrEvent` for the aligned path: a buffer or a task event from one
/// channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BufferOrEvent {
    channel: InputChannelInfo,
    event: Option<InputEvent>,
    buffer: Option<Vec<u8>>,
}

impl BufferOrEvent {
    pub fn buffer(channel: InputChannelInfo, bytes: Vec<u8>) -> Self {
        Self {
            channel,
            event: None,
            buffer: Some(bytes),
        }
    }

    pub fn event(channel: InputChannelInfo, event: InputEvent) -> Self {
        Self {
            channel,
            event: Some(event),
            buffer: None,
        }
    }

    pub const fn channel(&self) -> InputChannelInfo {
        self.channel
    }

    pub const fn input_event(&self) -> Option<InputEvent> {
        self.event
    }

    pub fn buffer_bytes(&self) -> Option<&[u8]> {
        self.buffer.as_deref()
    }

    pub const fn is_buffer(&self) -> bool {
        self.buffer.is_some()
    }
}

/// Flink `InputGate`, restricted to the aligned polling path.
pub trait InputGate: CheckpointableInput {
    /// Polls the next buffer or event.
    ///
    /// `None` is the end-of-input signal: the gate has no more buffers or
    /// events, and the caller must not poll it again. Flink exposes this as the
    /// gate's `isFinished` flag; in the reduced port the empty poll is the only
    /// finished signal.
    fn poll_next(&self) -> Option<BufferOrEvent>;
}

/// Flink `CheckpointedInputGate` for the aligned path.
///
/// It pulls `BufferOrEvent`s from the gate and routes barriers, cancellation
/// markers and end-of-partition events through the aligned barrier handler.
/// Buffer/event announcements and the alternating/unaligned path are deferred.
pub struct CheckpointedInputGate {
    input: Arc<dyn InputGate>,
    handler: SingleCheckpointBarrierHandler,
    finished: bool,
}

impl CheckpointedInputGate {
    pub fn new(input: Arc<dyn InputGate>, handler: SingleCheckpointBarrierHandler) -> Self {
        Self {
            input,
            handler,
            finished: false,
        }
    }

    /// Flink `isFinished`: true after `poll_next` observed end of input.
    ///
    /// Flink's flag mirrors the underlying gate's finished state. The reduced
    /// [`InputGate`] reports that state as an empty poll, so this gate records
    /// it here and returns `None` without polling the gate again.
    pub const fn is_finished(&self) -> bool {
        self.finished
    }

    /// Flink `close`: closes the barrier handler.
    pub fn close(&mut self) {
        self.handler.close();
    }

    pub fn poll_next(&mut self) -> Result<Option<BufferOrEvent>, CheckpointException> {
        if self.finished {
            return Ok(None);
        }
        let Some(buffer_or_event) = self.input.poll_next() else {
            self.finished = true;
            return Ok(None);
        };
        match buffer_or_event.input_event() {
            Some(InputEvent::Barrier(barrier)) => {
                self.handler
                    .process_barrier(barrier, buffer_or_event.channel(), false)?;
            }
            Some(InputEvent::Cancellation(marker)) => {
                self.handler
                    .process_cancellation_barrier(marker, buffer_or_event.channel())?;
            }
            Some(InputEvent::EndOfPartition) => {
                self.handler
                    .process_end_of_partition(buffer_or_event.channel())?;
            }
            None => {}
        }
        Ok(Some(buffer_or_event))
    }

    pub fn get_latest_checkpoint_id(&self) -> i64 {
        self.handler.get_latest_checkpoint_id()
    }

    pub fn get_all_barriers_received_future(&self, checkpoint_id: i64) -> CompletableFuture<()> {
        self.handler.get_all_barriers_received_future(checkpoint_id)
    }

    pub fn barrier_handler(&self) -> &SingleCheckpointBarrierHandler {
        &self.handler
    }
}
