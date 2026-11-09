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
// streaming/runtime/tasks/{OperatorChain,RegularOperatorChain}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `OperatorChain` and `RegularOperatorChain`: the operators of a task, their data path
//! and their checkpoint path.
//!
//! The chain owns both. Elements flow from the head through each operator's [`Output`], which the
//! chain's builder made a [`ChainingOutput`](crate::chain::ChainingOutput) into the next operator.
//! A checkpoint walks the same operators in Flink's orders: `prepareSnapshotPreBarrier` from the
//! head to the tail (so that an operator's output reaches the next one before the barrier), then
//! the barrier is broadcast, then `snapshotState` from the tail to the head, and each registered
//! operator's coordinator is acknowledged once every operator has snapshotted. Initialization,
//! opening, completion and closing also go from the tail to the head; finishing goes from the head
//! to the tail.
//!
//! How the Java maps:
//!
//! - The abstract `OperatorChain` and its `RegularOperatorChain` subclass are one struct: the only
//!   other subclass, `FinishedOperatorChain` (a task deployed as finished), is deferred with
//!   checkpoints after tasks finish.
//! - Java builds the chain from the job's `StreamConfig` and operator factories. Koral's executable
//!   job graph is a later ticket, so the composition root assembles the operators and their
//!   outputs and passes them to [`RegularOperatorChain::new`], the shape of Flink's
//!   `@VisibleForTesting` constructor that the pinned `OperatorChainTest` uses. The head's type is
//!   a parameter, as `OperatorChain<OUT, OP extends StreamOperator<OUT>>` is, so the task can
//!   reach the source operator it drives.
//! - The task's `RecordWriterOutput`s (the non-chained outputs to the network) are a trait; at
//!   parallelism one in one task a job has none, and the network implementations are not ported.
//! - Not ported: the chained sources of a multiple-input task, the chain availability provider
//!   (`SupportsChainAvailability`), the metrics, `alignedBarrierTimeout`, channel state in
//!   `snapshotState` (unaligned checkpoints are deferred), `notifyCheckpointSubsumed` (keyed
//!   state) and `isTaskDeployedAsFinished`.

use crate::chain::event_dispatcher::OperatorEventDispatcher;
use crate::chain::wrapper::StreamOperatorWrapper;
use crate::checkpointing::OperatorSnapshotFutures;
use crate::coordination::{AcknowledgeCheckpointEvent, OperatorEvent};
use crate::jobgraph::OperatorId;
use crate::operators::{
    OperatorError, Output, StopMode, StreamOperator, StreamTaskStateInitializer,
};
use crate::state::CheckpointStreamFactory;
use crate::stream_task::InputEvent;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

/// Flink's `RecordWriterOutput`, as far as the chain uses it: a non-chained output of the task,
/// which carries elements to another task and the events between them in-band.
pub trait RecordWriterOutput {
    /// Flink `broadcastEvent`: a barrier, a cancellation marker or the end of the partition.
    fn broadcast_event(&mut self, event: InputEvent) -> Result<(), OperatorError>;

    /// Flink `abortCheckpoint`.
    fn abort_checkpoint(&mut self, checkpoint_id: i64);
}

/// Flink's `RegularOperatorChain<OUT, OP>`.
pub struct RegularOperatorChain<OUT, OP> {
    /// The head first: Flink's `next` direction.
    wrappers: Vec<StreamOperatorWrapper>,
    main_operator: Rc<RefCell<OP>>,
    main_operator_output: Rc<RefCell<dyn Output<OUT>>>,
    stream_outputs: Vec<Box<dyn RecordWriterOutput>>,
    operator_event_dispatcher: Rc<OperatorEventDispatcher>,
    closed: bool,
}

impl<OUT, OP: StreamOperator + 'static> RegularOperatorChain<OUT, OP> {
    /// `chained_operators` are the operators after the head, from the last to the one right
    /// after the head, as Flink collects them; `main_operator` is the head and
    /// `main_operator_output` its output.
    pub fn new(
        chained_operators: Vec<Rc<RefCell<dyn StreamOperator>>>,
        main_operator: Rc<RefCell<OP>>,
        main_operator_output: Rc<RefCell<dyn Output<OUT>>>,
        stream_outputs: Vec<Box<dyn RecordWriterOutput>>,
        operator_event_dispatcher: Rc<OperatorEventDispatcher>,
    ) -> Self {
        let mut wrappers = Vec::with_capacity(chained_operators.len() + 1);
        wrappers.push(StreamOperatorWrapper::new(
            Rc::clone(&main_operator) as Rc<RefCell<dyn StreamOperator>>,
            true,
        ));
        wrappers.extend(
            chained_operators
                .into_iter()
                .rev()
                .map(|operator| StreamOperatorWrapper::new(operator, false)),
        );
        Self {
            wrappers,
            main_operator,
            main_operator_output,
            stream_outputs,
            operator_event_dispatcher,
            closed: false,
        }
    }

    /// Flink `getMainOperator`.
    pub fn main_operator(&self) -> &Rc<RefCell<OP>> {
        &self.main_operator
    }

    /// Flink `getMainOperatorOutput`: where the head emits what it reads.
    pub fn main_operator_output(&self) -> &Rc<RefCell<dyn Output<OUT>>> {
        &self.main_operator_output
    }

    /// Flink `getNumberOfOperators`.
    pub fn number_of_operators(&self) -> usize {
        self.wrappers.len()
    }

    /// Flink `getAllOperators(reverse)`: from the head, or from the tail when `reverse`.
    pub fn operators(
        &self,
        reverse: bool,
    ) -> Box<dyn Iterator<Item = &StreamOperatorWrapper> + '_> {
        if reverse {
            Box::new(self.wrappers.iter().rev())
        } else {
            Box::new(self.wrappers.iter())
        }
    }

    /// Flink `isClosed`.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Flink `getOperatorEventDispatcher`.
    pub fn operator_event_dispatcher(&self) -> &Rc<OperatorEventDispatcher> {
        &self.operator_event_dispatcher
    }

    /// Flink `dispatchOperatorEvent`: an event from a coordinator to its operator.
    pub fn dispatch_operator_event(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), String> {
        self.operator_event_dispatcher
            .dispatch_event_to_handlers(operator, event)
    }

    /// Flink `prepareSnapshotPreBarrier`: head to tail, skipping a closed operator.
    pub fn prepare_snapshot_pre_barrier(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), OperatorError> {
        for wrapper in &self.wrappers {
            if !wrapper.is_closed() {
                wrapper
                    .stream_operator()
                    .borrow_mut()
                    .prepare_snapshot_pre_barrier(checkpoint_id)?;
            }
        }
        Ok(())
    }

    /// Flink `endInput`: the head's input has ended. The task calls this for the head; the
    /// others end theirs in [`Self::finish_operators`].
    pub fn end_input(&mut self, input_id: usize) -> Result<(), OperatorError> {
        self.wrappers[0].end_operator_input(input_id)
    }

    /// Flink `initializeStateAndOpenOperators`: from the tail to the head, one operator
    /// initializes and opens before the next one starts. A restored committer therefore
    /// re-commits before the writer, and any input, exists.
    pub fn initialize_state_and_open_operators(
        &mut self,
        initializer: &dyn StreamTaskStateInitializer,
    ) -> Result<(), OperatorError> {
        for wrapper in self.wrappers.iter().rev() {
            let mut operator = wrapper.stream_operator().borrow_mut();
            operator.initialize_state(initializer)?;
            operator.open()?;
        }
        Ok(())
    }

    /// Flink `finishOperators`: head to tail.
    pub fn finish_operators(&mut self, stop_mode: StopMode) -> Result<(), OperatorError> {
        for wrapper in &self.wrappers {
            wrapper.finish(stop_mode)?;
        }
        Ok(())
    }

    /// Flink `closeAllOperators`: tail to head. Every operator is closed; the first failure is the
    /// one thrown.
    pub fn close_all_operators(&mut self) -> Result<(), OperatorError> {
        self.closed = true;
        let mut first_failure = None;
        for wrapper in self.wrappers.iter_mut().rev() {
            if let Err(error) = wrapper.close() {
                first_failure.get_or_insert(error);
            }
        }
        first_failure.map_or(Ok(()), Err)
    }

    /// Flink `notifyCheckpointComplete`: tail to head, every operator, the first failure thrown.
    pub fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        let mut first_failure = None;
        for wrapper in self.wrappers.iter().rev() {
            if let Err(error) = wrapper.notify_checkpoint_complete(checkpoint_id) {
                first_failure.get_or_insert(error);
            }
        }
        first_failure.map_or(Ok(()), Err)
    }

    /// Flink `notifyCheckpointAborted`: tail to head, every operator, the first failure thrown.
    pub fn notify_checkpoint_aborted(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        let mut first_failure = None;
        for wrapper in self.wrappers.iter().rev() {
            let result = wrapper
                .stream_operator()
                .borrow_mut()
                .notify_checkpoint_aborted(checkpoint_id);
            if let Err(error) = result {
                first_failure.get_or_insert(error);
            }
        }
        first_failure.map_or(Ok(()), Err)
    }

    /// Flink `snapshotState`: tail to head, skipping a closed operator. Once every operator has
    /// snapshotted, each operator that has an event handler tells its coordinator that the task
    /// acknowledges the checkpoint (`sendAcknowledgeCheckpointEvent`).
    pub fn snapshot_state(
        &mut self,
        checkpoint_id: i64,
        timestamp: i64,
        storage: &dyn CheckpointStreamFactory,
        operator_snapshots_in_progress: &mut BTreeMap<OperatorId, OperatorSnapshotFutures>,
    ) -> Result<(), OperatorError> {
        for wrapper in self.wrappers.iter().rev() {
            if wrapper.is_closed() {
                continue;
            }
            let mut operator = wrapper.stream_operator().borrow_mut();
            let futures = operator.snapshot_state(checkpoint_id, timestamp, storage)?;
            operator_snapshots_in_progress.insert(operator.operator_id(), futures);
        }
        for operator in self.operator_event_dispatcher.registered_operators() {
            self.operator_event_dispatcher
                .get_operator_event_gateway(operator)
                .send_event_to_coordinator(Box::new(AcknowledgeCheckpointEvent::new(
                    checkpoint_id,
                )));
        }
        Ok(())
    }

    /// Flink `broadcastEvent`: to every non-chained output, in-band after the elements already
    /// sent.
    pub fn broadcast_event(&mut self, event: InputEvent) -> Result<(), OperatorError> {
        for output in &mut self.stream_outputs {
            output.broadcast_event(event)?;
        }
        Ok(())
    }

    /// Flink `abortCheckpoint`.
    pub fn abort_checkpoint(&mut self, checkpoint_id: i64) {
        for output in &mut self.stream_outputs {
            output.abort_checkpoint(checkpoint_id);
        }
    }
}
