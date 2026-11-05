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

use crate::checkpoint::value::{CheckpointException, CheckpointFailureReason};
use crate::concurrent::CompletableFuture;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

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

    fn abort(
        &mut self,
        cancelled_id: i64,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException>;
}

trait Controller {
    fn all_barriers_received(&self) -> bool;

    fn trigger_global_checkpoint(
        &self,
        barrier: CheckpointBarrier,
    ) -> Result<(), CheckpointException>;
}

struct WaitingForFirstBarrier {
    state: ChannelState,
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
        if mark_channel_blocked {
            self.state.block_channel(channel);
        }
        if controller.all_barriers_received() {
            return trigger_global_checkpoint(controller, &mut self.state, barrier);
        }
        Ok(Box::new(CollectingBarriers {
            state: self.state.clone_state(),
        }))
    }

    fn abort(
        &mut self,
        _cancelled_id: i64,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        self.state.unblock_all_channels()?;
        Ok(Box::new(WaitingForFirstBarrier {
            state: self.state.clone_state(),
        }))
    }
}

struct CollectingBarriers {
    state: ChannelState,
}

impl BarrierHandlerState for CollectingBarriers {
    fn barrier_received(
        &mut self,
        controller: &mut dyn Controller,
        channel: InputChannelInfo,
        barrier: CheckpointBarrier,
        mark_channel_blocked: bool,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        if mark_channel_blocked {
            self.state.block_channel(channel);
        }
        if controller.all_barriers_received() {
            return trigger_global_checkpoint(controller, &mut self.state, barrier);
        }
        Ok(Box::new(CollectingBarriers {
            state: self.state.clone_state(),
        }))
    }

    fn abort(
        &mut self,
        _cancelled_id: i64,
    ) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
        self.state.unblock_all_channels()?;
        Ok(Box::new(WaitingForFirstBarrier {
            state: self.state.clone_state(),
        }))
    }
}

fn trigger_global_checkpoint(
    controller: &mut dyn Controller,
    state: &mut ChannelState,
    barrier: CheckpointBarrier,
) -> Result<Box<dyn BarrierHandlerState>, CheckpointException> {
    controller.trigger_global_checkpoint(barrier)?;
    state.unblock_all_channels()?;
    Ok(Box::new(WaitingForFirstBarrier::new(state.inputs.clone())))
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
}

impl SingleCheckpointBarrierHandler {
    pub fn aligned(
        task_name: impl Into<String>,
        to_notify: Arc<dyn CheckpointableTask>,
        num_open_channels: usize,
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
        self.mark_checkpoint_aligned_and_transform(channel, barrier, !is_rpc_triggered)
    }

    fn mark_checkpoint_aligned_and_transform(
        &mut self,
        aligned_channel: InputChannelInfo,
        barrier: CheckpointBarrier,
        mark_channel_blocked: bool,
    ) -> Result<(), CheckpointException> {
        self.aligned_channels.insert(aligned_channel);

        let outcome = {
            let mut controller = ControllerImpl {
                all_barriers_received: self.aligned_channels.len() == self.target_channel_count,
                to_notify: Arc::clone(&self.to_notify),
            };
            self.state.barrier_received(
                &mut controller,
                aligned_channel,
                barrier,
                mark_channel_blocked,
            )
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
    ) -> Result<(), CheckpointException> {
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
        _channel: InputChannelInfo,
    ) -> Result<(), CheckpointException> {
        self.num_open_channels = self.num_open_channels.saturating_sub(1);
        if self.is_checkpoint_pending() {
            // FLIP-147 checkpoints-after-tasks-finished is deferred; Flink aborts
            // the pending checkpoint on end-of-partition in this mode.
            self.abort_internal(
                self.current_checkpoint_id,
                CheckpointException::new(
                    CheckpointFailureReason::CheckpointDeclinedInputEndOfStream,
                ),
            )?;
        }
        Ok(())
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
    to_notify: Arc<dyn CheckpointableTask>,
}

impl Controller for ControllerImpl {
    fn all_barriers_received(&self) -> bool {
        self.all_barriers_received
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
