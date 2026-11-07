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
// Modified for Koral from flink-core core/io and flink-connector-base
// sink2 interfaces at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink sink2 port: `Sink`, `SinkWriter`, `Committer` and `CommitRequest`.

use crate::eventtime::Watermark;
use koral_types::ChangeBatch;

/// Any sink failure fails the attempt that called the sink (Flink throws).
pub type SinkError = Box<dyn std::error::Error + Send + Sync>;

/// Flink `Sink<InputT>` with `SupportsWriterState` and `SupportsCommitter`.
pub trait Sink: Send + Sync {
    /// Flink `createWriter`/`restoreWriter`; `restored` is empty for a fresh writer.
    fn create_writer(&self, init: WriterInit) -> Result<Box<dyn SinkWriter>, SinkError>;
    /// Flink `createCommitter`. `None` means the sink has no committer.
    fn create_committer(
        &self,
        init: CommitterInit,
    ) -> Result<Option<Box<dyn Committer>>, SinkError>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterInit {
    pub subtask: usize,
    pub parallelism: usize,
    pub restored_checkpoint: Option<u64>,
    /// Writer states returned by `snapshot_state`, owned by the connector.
    pub restored: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitterInit {
    pub restored_checkpoint: Option<u64>,
}

/// Flink `SinkWriter<InputT>` with `StatefulSinkWriter` and `CommittingSinkWriter`.
/// Calls are synchronous on the sink's task. Committables and writer states are
/// connector-owned bytes, serialized at the checkpoint boundary as Flink does.
pub trait SinkWriter: Send {
    /// The batch is borrowed; the runtime releases its row lease after this returns.
    fn write(&mut self, batch: &ChangeBatch) -> Result<(), SinkError>;
    fn flush(&mut self, end_of_input: bool) -> Result<(), SinkError>;
    fn write_watermark(&mut self, _watermark: Watermark) -> Result<(), SinkError> {
        Ok(())
    }
    /// Stateless writers return no states.
    fn snapshot_state(&mut self, _checkpoint: u64) -> Result<Vec<Vec<u8>>, SinkError> {
        Ok(Vec::new())
    }
    /// Non-committing writers return no committables.
    fn prepare_commit(&mut self) -> Result<Vec<Vec<u8>>, SinkError> {
        Ok(Vec::new())
    }
    fn close(self: Box<Self>) -> Result<(), SinkError> {
        Ok(())
    }
}

/// Flink `Committer<CommT>`. Returning `Err` fails the attempt; Flink's
/// unknown-reason signal throws, so an error return is the same signal.
/// Requests still `Received` after `Ok` are committed.
pub trait Committer: Send {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError>;
    fn close(self: Box<Self>) -> Result<(), SinkError> {
        Ok(())
    }
}

/// Flink `Committer.CommitRequest`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitRequest {
    committable: Vec<u8>,
    retries: i32,
    state: CommitState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitState {
    Received,
    Retry,
    Committed,
    Failed,
}

impl CommitRequest {
    pub fn new(committable: Vec<u8>) -> Self {
        Self {
            committable,
            retries: 0,
            state: CommitState::Received,
        }
    }
    /// Flink's `CommitRequestImpl(committable, numRetries, state)`: a request restored
    /// with the retry count and state it had when it was written. Runtime restore
    /// path; connectors do not call it.
    #[doc(hidden)]
    pub fn restored(committable: Vec<u8>, retries: i32, state: CommitState) -> Self {
        Self {
            committable,
            retries,
            state,
        }
    }
    pub fn committable(&self) -> &[u8] {
        &self.committable
    }
    /// Flink's `getNumberOfRetries`, a Java `int`.
    pub fn retries(&self) -> i32 {
        self.retries
    }
    pub fn state(&self) -> CommitState {
        self.state
    }
    pub fn signal_failed_with_known_reason(&mut self) {
        self.state = CommitState::Failed;
    }
    pub fn retry_later(&mut self) {
        self.state = CommitState::Retry;
        self.retries = self.retries.wrapping_add(1);
    }
    pub fn update_and_retry_later(&mut self, committable: Vec<u8>) {
        self.committable = committable;
        self.retry_later();
    }
    pub fn signal_already_committed(&mut self) {
        self.state = CommitState::Committed;
    }
    /// Runtime driver transition (Flink `setSelected`); connectors do not call it.
    #[doc(hidden)]
    pub fn select_for_attempt(&mut self) {
        self.state = CommitState::Received;
    }
    /// Runtime driver transition (Flink `setCommittedIfNoError`); connectors do not call it.
    #[doc(hidden)]
    pub fn commit_if_no_error(&mut self) {
        if self.state == CommitState::Received {
            self.state = CommitState::Committed;
        }
    }
    #[doc(hidden)]
    pub fn is_finished(&self) -> bool {
        matches!(self.state, CommitState::Committed | CommitState::Failed)
    }
}
