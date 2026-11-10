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
// streaming/runtime/operators/sink/CommitterOperator.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `CommitterOperator`: buffers the committables that the writer emits by checkpoint and
//! commits a checkpoint once the checkpoint completes. Commits run serially on the operator.
//!
//! Not ported: emitting the committed checkpoint downstream (`emitDownstream`, the post-commit
//! topology, which is deferred) and the metric group.
//!
//! Flink creates the committer in `initializeState` from the `committerSupplier`. This operator is
//! constructed with the committer: `Sink::create_committer` returns `None` for a sink without
//! one, and that is the only way the composition root learns whether the sink has a committer
//! operator at all (Flink knows from the type, `SupportsCommitter`), so the root has to create it
//! first. The restored checkpoint id was given to the committer's init by the same code.

use crate::committable::{
    CommittableCollector, CommittableCollectorSerializer, CommittableMessage,
};
use crate::operators::{
    AbstractStreamOperator, BoundedOneInput, Input, OperatorError, StreamOperator,
    StreamOperatorParameters, StreamOperatorStateHandler,
};
use crate::state::{FunctionSnapshotContext, SimpleVersionedListState, StateInitializationContext};
use crate::streamrecord::StreamRecord;
use crate::watermarkstatus::WatermarkStatus;
use koral_connector_api::{Committer, Watermark};
use std::rc::Rc;

/// Flink `CommitterOperator<CommT>`.
pub struct CommitterOperator {
    base: AbstractStreamOperator<CommittableMessage>,
    committer: Option<Box<dyn Committer>>,
    retries: u32,
    /// Flink `!isCheckpointingEnabled || isBatchMode`.
    commit_at_end_of_input: bool,
    collector: CommittableCollector,
    last_completed: u64,
    collector_state: Option<SimpleVersionedListState<CommittableCollector>>,
}

impl CommitterOperator {
    /// Flink's constructor. `commit_at_end_of_input` is Flink's
    /// `!isCheckpointingEnabled || isBatchMode`.
    pub fn new(
        parameters: StreamOperatorParameters<CommittableMessage>,
        committer: Box<dyn Committer>,
        retries: u32,
        commit_at_end_of_input: bool,
    ) -> Self {
        Self {
            base: AbstractStreamOperator::new(parameters),
            committer: Some(committer),
            retries,
            commit_at_end_of_input,
            collector: CommittableCollector::default(),
            last_completed: 0,
            collector_state: None,
        }
    }

    /// The collector as it is now: what a checkpoint would write.
    pub fn collector(&self) -> &CommittableCollector {
        &self.collector
    }

    /// Flink `commitAndEmitCheckpoints`, without the emission. An earlier checkpoint's report is
    /// lost if a later one fails; the attempt fails either way.
    fn commit_up_to(&mut self, checkpoint: u64) -> Result<(), OperatorError> {
        self.last_completed = checkpoint;
        let committer = self.committer.as_mut().ok_or("the committer was closed")?;
        for id in self.collector.checkpoints_up_to(checkpoint) {
            self.collector
                .commit_checkpoint(id, committer.as_mut(), self.retries)?;
        }
        Ok(())
    }
}

impl StreamOperator for CommitterOperator {
    fn operator_id(&self) -> crate::jobgraph::OperatorId {
        self.base.operator_id()
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        self.base.state_handler_slot()
    }

    /// Flink `initializeState`: restores the `streaming_committer_raw_states` collector state,
    /// re-commits up to the restored checkpoint and keeps the list state for snapshots.
    fn initialize_operator_state(
        &mut self,
        context: &StateInitializationContext,
    ) -> Result<(), OperatorError> {
        let state = context.operator_state_store().get_list_state(
            "streaming_committer_raw_states",
            Rc::new(CommittableCollectorSerializer::new()),
        );
        // Flink only reads the collector state on the restored path; a non-restored or negative
        // checkpoint id ignores any present bytes.
        let restored_checkpoint = context
            .restored_checkpoint_id()
            .and_then(|checkpoint| u64::try_from(checkpoint).ok());
        if restored_checkpoint.is_some() {
            for restored in state.get() {
                self.collector.merge(restored?);
            }
        }
        self.collector_state = Some(state);
        if let Some(checkpoint) = restored_checkpoint {
            self.commit_up_to(checkpoint)?;
        }
        Ok(())
    }

    /// Flink `snapshotState`: updates the `streaming_committer_raw_states` list.
    fn snapshot_operator_state(
        &mut self,
        _context: &FunctionSnapshotContext,
    ) -> Result<(), OperatorError> {
        if let Some(state) = &self.collector_state {
            state.update(std::slice::from_ref(&self.collector))?;
        }
        Ok(())
    }

    /// Flink `notifyCheckpointComplete`.
    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        let checkpoint = u64::try_from(checkpoint_id)?;
        self.commit_up_to(self.last_completed.max(checkpoint))
    }

    /// Flink `close`: `closeAll(committer, super::close)`.
    fn close(&mut self) -> Result<(), OperatorError> {
        let committer = self.committer.take().map(|committer| committer.close());
        if let Some(handler) = self.base.state_handler_slot().as_mut() {
            handler.dispose();
        }
        committer.unwrap_or(Ok(()))
    }

    fn as_bounded_one_input(&mut self) -> Option<&mut dyn BoundedOneInput> {
        Some(self)
    }
}

impl Input<CommittableMessage> for CommitterOperator {
    /// Flink `processElement`.
    fn process_element(
        &mut self,
        element: &StreamRecord<CommittableMessage>,
    ) -> Result<(), OperatorError> {
        self.collector.add_message(element.value().clone())?;
        Ok(())
    }

    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.base.process_watermark(mark)
    }

    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.base.process_watermark_status(status)
    }
}

impl BoundedOneInput for CommitterOperator {
    /// Flink `endInput`: commits everything only without checkpointing or in batch mode.
    /// Otherwise the final checkpoint's completion commits.
    fn end_input(&mut self) -> Result<(), OperatorError> {
        if self.commit_at_end_of_input {
            self.commit_up_to(u64::MAX)?;
        }
        Ok(())
    }
}

/// Flink's `CommitterOperatorFactory`: creates the committer operator for a sink that has a
/// committer.
pub struct CommitterOperatorFactory {
    sink: std::sync::Arc<dyn koral_connector_api::Sink>,
    retries: u32,
    commit_at_end_of_input: bool,
    chaining_strategy: crate::graph::ChainingStrategy,
}

impl CommitterOperatorFactory {
    /// `commit_at_end_of_input` is Flink's `isBatchMode || !isCheckpointingEnabled`.
    pub fn new(
        sink: std::sync::Arc<dyn koral_connector_api::Sink>,
        retries: u32,
        commit_at_end_of_input: bool,
    ) -> Self {
        Self {
            sink,
            retries,
            commit_at_end_of_input,
            chaining_strategy: crate::graph::ChainingStrategy::DEFAULT,
        }
    }
}

impl crate::graph::StreamOperatorFactory for CommitterOperatorFactory {
    fn chaining_strategy(&self) -> crate::graph::ChainingStrategy {
        self.chaining_strategy
    }

    fn set_chaining_strategy(&mut self, strategy: crate::graph::ChainingStrategy) {
        self.chaining_strategy = strategy;
    }

    fn input_type(&self) -> Option<crate::graph::ElementType> {
        Some(crate::graph::ElementType::of::<CommittableMessage>())
    }

    fn output_type(&self) -> crate::graph::ElementType {
        crate::graph::ElementType::of::<CommittableMessage>()
    }

    fn create_output(
        &self,
        inputs: &[crate::tasks::ErasedInput],
        counter: Option<std::rc::Rc<std::cell::Cell<u64>>>,
    ) -> Result<crate::tasks::ErasedOutput, OperatorError> {
        crate::tasks::chaining_output::<CommittableMessage>(inputs, counter)
    }

    fn create_stream_operator(
        &self,
        context: &crate::tasks::OperatorFactoryContext<'_>,
        output: crate::tasks::ErasedOutput,
    ) -> Result<crate::tasks::CreatedOperator, OperatorError> {
        let restored = context
            .environment()
            .task_state_manager
            .restore_checkpoint_id()
            .and_then(|id| u64::try_from(id).ok());
        let committer = self
            .sink
            .create_committer(koral_connector_api::CommitterInit {
                restored_checkpoint: restored,
            })?
            .ok_or("the sink has no committer")?;
        let operator = std::rc::Rc::new(std::cell::RefCell::new(CommitterOperator::new(
            context.parameters::<CommittableMessage>(&output)?,
            committer,
            self.retries,
            self.commit_at_end_of_input,
        )));
        Ok(crate::tasks::CreatedOperator::one_input::<
            CommittableMessage,
            _,
        >(operator))
    }
}
