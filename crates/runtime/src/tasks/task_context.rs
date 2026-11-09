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
// Modified for Koral from flink-runtime streaming/runtime/tasks/StreamTask.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The context a task's mails run against.
//!
//! A Java mail is a closure over the `StreamTask`. A Rust mail crosses threads, so it must be
//! `Send`, and the task's operators are not (see [`crate::tasks::mailbox::MailCommand`]): the
//! mailbox thread hands each mail the task, as this trait, and the mail calls the part of the
//! task it is for. The trait grows with each entry point of `StreamTask` that a mail reaches.

use crate::checkpoint::value::CheckpointMetaData;
use crate::coordination::OperatorEvent;
use crate::jobgraph::OperatorId;
use crate::operators::OperatorError;
use crate::tasks::mailbox::{MailboxController, MailboxExecutor};

/// What a mail may do to the task that runs it.
pub trait TaskContext: 'static {
    /// Flink `StreamTask.invokeProcessingTimeCallback`: a timer that the timer thread fired, with
    /// the time it was registered for. The callback is the operator's and stays on this thread.
    fn invoke_processing_time_callback(&mut self, timer_id: u64, timestamp: i64);

    /// Flink `triggerCheckpointAsyncInMailbox`: the barrier of a checkpoint. Returns whether the
    /// snapshot was taken.
    fn trigger_checkpoint_in_mailbox(
        &mut self,
        metadata: CheckpointMetaData,
    ) -> Result<bool, OperatorError>;

    /// Flink `notifyCheckpointComplete`.
    fn notify_checkpoint_complete_in_mailbox(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), OperatorError>;

    /// Flink `notifyCheckpointAbortAsync`'s mail: the checkpoint was aborted, and
    /// `latest_completed_checkpoint_id` (positive if there is one) completed.
    fn notify_checkpoint_aborted_in_mailbox(
        &mut self,
        checkpoint_id: i64,
        latest_completed_checkpoint_id: i64,
    ) -> Result<(), OperatorError>;

    /// Flink `OperatorChain.dispatchOperatorEvent` from the mailbox.
    fn dispatch_operator_event_in_mailbox(
        &mut self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), OperatorError>;

    /// Flink `StreamTask.processInput`: the default action of the mailbox loop.
    fn process_input(
        &mut self,
        controller: &MailboxController<dyn TaskContext>,
    ) -> Result<(), OperatorError>;
}

/// The executor of the task thread: Flink's `MailboxExecutor` of a `StreamTask`.
pub type TaskMailboxExecutor = MailboxExecutor<dyn TaskContext>;
