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
// streaming/runtime/operators/sink/SinkWriterOperator.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `SinkWriterOperator`: drives one synchronous writer on its task thread, as a one-input
//! operator of a chain.
//!
//! A checkpoint's pre-barrier hook and the end of the input flush the writer and emit its
//! committables through the operator's [`Output`] as `CommittableMessage` records, which the
//! next operator (the committer) receives as its input. A change is borrowed from its record; the
//! caller releases row leases.
//!
//! Not ported: the legacy SinkV1 committer state (`legacyCommittables`), the mailbox executor and
//! the metric group of the writer's init context, and `SupportsWriterState`'s separate state
//! handler classes (the `writer_raw_states` list is read and written here).

use crate::committable::CommittableMessage;
use crate::operators::{
    AbstractStreamOperator, BoundedOneInput, Input, OperatorError, StreamOperator,
    StreamOperatorParameters, StreamOperatorStateHandler,
};
use crate::state::{FunctionSnapshotContext, SimpleVersionedListState, StateInitializationContext};
use crate::streamrecord::StreamRecord;
use crate::watermarkstatus::WatermarkStatus;
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::{
    NO_TIMESTAMP, Sink, SinkWriter, SinkWriterContext, Watermark, WriterInit,
};
use koral_types::Change;
use std::rc::Rc;
use std::sync::Arc;

/// Flink `SinkWriterOperator<InputT, CommT>`.
pub struct SinkWriterOperator {
    base: AbstractStreamOperator<CommittableMessage>,
    sink: Arc<dyn Sink>,
    subtask: usize,
    parallelism: usize,
    /// Flink `emitDownstream`: whether the sink has a committer.
    emit_downstream: bool,
    writer: Option<Box<dyn SinkWriter>>,
    last_known_checkpoint: u64,
    end_of_input: bool,
    writer_state: Option<SimpleVersionedListState<Vec<u8>>>,
    /// Flink's `currentWatermark`: `Long.MIN_VALUE` until the first watermark.
    current_watermark: i64,
}

/// Flink's `SinkWriterOperator.Context`.
struct ElementContext {
    current_watermark: i64,
    timestamp: Option<i64>,
}

impl SinkWriterContext for ElementContext {
    fn current_watermark(&self) -> i64 {
        self.current_watermark
    }

    /// A timestamp equal to `NO_TIMESTAMP` is no timestamp, as in Flink.
    fn timestamp(&self) -> Option<i64> {
        self.timestamp
            .filter(|&timestamp| timestamp != NO_TIMESTAMP)
    }
}

impl SinkWriterOperator {
    /// Flink's constructor. The writer is created by `initialize_state`, as in Flink, with the
    /// restored checkpoint and writer states. `parameters` must carry the processing time
    /// service, which Flink requires (`checkNotNull`); `emit_downstream` is whether the sink has
    /// a committer (Flink: `sink instanceof SupportsCommitter`).
    pub fn new(
        parameters: StreamOperatorParameters<CommittableMessage>,
        sink: Arc<dyn Sink>,
        subtask: usize,
        parallelism: usize,
        emit_downstream: bool,
    ) -> Self {
        Self {
            base: AbstractStreamOperator::new(parameters),
            sink,
            subtask,
            parallelism,
            emit_downstream,
            writer: None,
            last_known_checkpoint: 0,
            end_of_input: false,
            writer_state: None,
            current_watermark: i64::MIN,
        }
    }

    fn writer(&mut self) -> Result<&mut Box<dyn SinkWriter>, OperatorError> {
        self.writer
            .as_mut()
            .ok_or_else(|| "the sink writer was not created: the state was not initialized".into())
    }

    /// Flink `emitCommittables`. `prepare_commit` runs even without a committer, as in Flink.
    fn emit_committables(&mut self, checkpoint: u64) -> Result<(), OperatorError> {
        self.last_known_checkpoint = checkpoint;
        let committables = self.writer()?.prepare_commit()?;
        if !self.emit_downstream {
            return Ok(());
        }
        let subtask = self.subtask;
        let emit = |message: CommittableMessage| -> Result<(), OperatorError> {
            self.base
                .output()
                .borrow_mut()
                .collect(&StreamRecord::new(message))
        };
        emit(CommittableMessage::Summary {
            subtask,
            checkpoint,
            committables: committables.len(),
        })?;
        for committable in committables {
            emit(CommittableMessage::Committable {
                subtask,
                checkpoint,
                committable,
            })?;
        }
        Ok(())
    }
}

impl StreamOperator for SinkWriterOperator {
    fn operator_id(&self) -> crate::jobgraph::OperatorId {
        self.base.operator_id()
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        self.base.state_handler_slot()
    }

    /// Flink `initializeState(StateInitializationContext)`: create the writer with the restored
    /// checkpoint and the states of the `writer_raw_states` list.
    fn initialize_operator_state(
        &mut self,
        context: &StateInitializationContext,
    ) -> Result<(), OperatorError> {
        let processing_time_service = self
            .base
            .processing_time_service()
            .cloned()
            .ok_or("the sink writer needs a processing time service")?;
        let state = context
            .operator_state_store()
            .get_list_state("writer_raw_states", Rc::new(SinkWriterStateSerializer));
        let restored_checkpoint = context
            .restored_checkpoint_id()
            .and_then(|checkpoint| u64::try_from(checkpoint).ok());
        let restored = state.get().collect::<Result<Vec<_>, _>>()?;
        self.last_known_checkpoint = restored_checkpoint.unwrap_or(0);
        self.writer = Some(self.sink.create_writer(
            WriterInit {
                subtask: self.subtask,
                parallelism: self.parallelism,
                restored_checkpoint,
                restored,
            },
            processing_time_service,
        )?);
        self.writer_state = Some(state);
        Ok(())
    }

    /// Flink `snapshotState`: updates the `writer_raw_states` list.
    fn snapshot_operator_state(
        &mut self,
        context: &FunctionSnapshotContext,
    ) -> Result<(), OperatorError> {
        let checkpoint = u64::try_from(context.checkpoint_id())?;
        let states = self.writer()?.snapshot_state(checkpoint)?;
        if let Some(state) = &self.writer_state {
            state.update(&states)?;
        }
        Ok(())
    }

    /// Flink `prepareSnapshotPreBarrier`: flush and emit this checkpoint's committables.
    fn prepare_snapshot_pre_barrier(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        if self.end_of_input {
            return Ok(());
        }
        self.writer()?.flush(false)?;
        self.emit_committables(u64::try_from(checkpoint_id)?)
    }

    /// Flink `close`: `closeAll(sinkWriter, super::close)`. A prepared committable is not aborted;
    /// the committer of a later run resolves it.
    fn close(&mut self) -> Result<(), OperatorError> {
        let writer = self.writer.take().map(|writer| writer.close());
        if let Some(handler) = self.base.state_handler_slot().as_mut() {
            handler.dispose();
        }
        writer.unwrap_or(Ok(()))
    }

    fn as_bounded_one_input(&mut self) -> Option<&mut dyn BoundedOneInput> {
        Some(self)
    }
}

impl Input<Change> for SinkWriterOperator {
    /// Flink `processElement`: the record's own timestamp is the writer's context.
    fn process_element(&mut self, element: &StreamRecord<Change>) -> Result<(), OperatorError> {
        if self.end_of_input {
            return Err("received an element after end of input".into());
        }
        let context = ElementContext {
            current_watermark: self.current_watermark,
            timestamp: element.has_timestamp().then(|| element.timestamp()),
        };
        self.writer()?.write(element.value(), &context)?;
        Ok(())
    }

    /// Flink `processWatermark`: forwards the watermark downstream, remembers it for the writer's
    /// context and hands it to the writer.
    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.base.process_watermark(mark)?;
        self.current_watermark = mark.timestamp();
        self.writer()?.write_watermark(mark)?;
        Ok(())
    }

    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.base.process_watermark_status(status)
    }
}

impl BoundedOneInput for SinkWriterOperator {
    /// Flink `endInput`. A second call is a no-op (Flink `testDoubleEndOfInput`).
    fn end_input(&mut self) -> Result<(), OperatorError> {
        if self.end_of_input {
            return Ok(());
        }
        self.end_of_input = true;
        self.writer()?.flush(true)?;
        self.emit_committables(self.last_known_checkpoint + 1)
    }
}

struct SinkWriterStateSerializer;

impl SimpleVersionedSerializer<Vec<u8>> for SinkWriterStateSerializer {
    fn version(&self) -> i32 {
        0
    }

    fn serialize(&self, value: &Vec<u8>) -> std::io::Result<Vec<u8>> {
        Ok(value.clone())
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> std::io::Result<Vec<u8>> {
        if version != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Unrecognized sink writer state version: {version}"),
            ));
        }
        Ok(bytes.to_vec())
    }
}

/// Flink's `SinkWriterOperatorFactory`: creates the writer operator, which takes changes and, for
/// a sink with a committer, emits committables.
pub struct SinkWriterOperatorFactory {
    sink: Arc<dyn Sink>,
    emit_downstream: bool,
    chaining_strategy: crate::graph::ChainingStrategy,
}

impl SinkWriterOperatorFactory {
    /// `emit_downstream` is whether the sink has a committer (Flink: `sink instanceof
    /// SupportsCommitter`).
    pub fn new(sink: Arc<dyn Sink>, emit_downstream: bool) -> Self {
        Self {
            sink,
            emit_downstream,
            chaining_strategy: crate::graph::ChainingStrategy::DEFAULT,
        }
    }
}

impl crate::graph::StreamOperatorFactory for SinkWriterOperatorFactory {
    fn chaining_strategy(&self) -> crate::graph::ChainingStrategy {
        self.chaining_strategy
    }

    fn set_chaining_strategy(&mut self, strategy: crate::graph::ChainingStrategy) {
        self.chaining_strategy = strategy;
    }

    fn input_type(&self) -> Option<crate::graph::ElementType> {
        Some(crate::graph::ElementType::of::<Change>())
    }

    fn output_type(&self) -> crate::graph::ElementType {
        crate::graph::ElementType::of::<CommittableMessage>()
    }

    fn create_output(
        &self,
        inputs: &[crate::tasks::ErasedInput],
        counter: Option<Rc<std::cell::Cell<u64>>>,
    ) -> Result<crate::tasks::ErasedOutput, OperatorError> {
        crate::tasks::chaining_output::<CommittableMessage>(inputs, counter)
    }

    fn create_stream_operator(
        &self,
        context: &crate::tasks::OperatorFactoryContext<'_>,
        output: crate::tasks::ErasedOutput,
    ) -> Result<crate::tasks::CreatedOperator, OperatorError> {
        let environment = context.environment();
        let operator = Rc::new(std::cell::RefCell::new(SinkWriterOperator::new(
            context.parameters::<CommittableMessage>(&output)?,
            Arc::clone(&self.sink),
            environment.subtask_index,
            environment.parallelism,
            self.emit_downstream,
        )));
        Ok(crate::tasks::CreatedOperator::one_input::<Change, _>(
            operator,
        ))
    }
}
