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
// streaming/api/operators/{StreamOperator,OneInputStreamOperator,Input,Output,
// BoundedOneInput}.java, runtime/operators/coordination/{OperatorEventGateway,
// OperatorEventHandler}.java and runtime/io/network/api/StopMode (task `StopMode`) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's operator contract: `StreamOperator`, `OneInputStreamOperator`, `Input`, `Output`
//! and `BoundedOneInput`.
//!
//! How the Java maps (each is a Rust-forced difference, not a design choice):
//!
//! - Java's checked `throws Exception` is `Result<_, OperatorError>`. `Output` does not throw a
//!   checked exception in Java, because `ChainingOutput` wraps a failure in the unchecked
//!   `ExceptionInChainedOperatorException`; Rust has no unchecked exceptions and a panic is not
//!   a failure channel, so `Output` returns the same `Result`, and `ChainingOutput` returns the
//!   same wrapper as its error.
//! - `StreamOperator<OUT>` has no type parameter: `OUT` only types `output` in Java, and a chain
//!   holds operators of different output types, which Java spells `StreamOperator<?>`. Rust has no
//!   wildcard, so the lifecycle contract is not generic and `Output<OUT>` carries the type.
//! - Java's `AbstractStreamOperator` is a base class. Rust has no inheritance: the base's
//!   behaviour is the default of each lifecycle method, which reaches the base's state through the
//!   two required accessors, and [`crate::operators::AbstractStreamOperator`] is the struct that
//!   holds it. An operator that overrides a method and calls `super` calls the same free-standing
//!   behaviour through the struct (for `processWatermark`) or leaves the default alone.
//! - Java overloads `initializeState` (`StreamOperator` takes a `StreamTaskStateInitializer`,
//!   `CheckpointedStreamOperator` a `StateInitializationContext`) and `snapshotState`; Rust has
//!   no overloads, so the `CheckpointedStreamOperator` hooks are `initialize_operator_state` and
//!   `snapshot_operator_state`.
//! - `instanceof BoundedOneInput` is [`StreamOperator::as_bounded_one_input`].
//! - A stream record is borrowed, not owned: Flink reuses one `StreamRecord` object and the
//!   receiver must copy what it keeps.
//!
//! Not ported: keyed state and timers (`KeyContext`, `setKeyContextElement*`,
//! `InternalTimeServiceManager`), metrics (`getMetricGroup`, `LatencyMarker`), side outputs
//! (`OutputTag`), `RecordAttributes` and `WatermarkEvent` (experimental), `CheckpointOptions` (only
//! aligned checkpoints exist), operator attributes, `StreamOperatorFactory` (the executable job
//! graph is a later ticket) and the multiple-input interfaces.

use crate::checkpointing::OperatorSnapshotFutures;
use crate::coordination::OperatorEvent;
use crate::jobgraph::OperatorId;
use crate::operators::state_handler::{StreamOperatorStateHandler, StreamTaskStateInitializer};
use crate::state::{CheckpointStreamFactory, FunctionSnapshotContext, StateInitializationContext};
use crate::streamrecord::StreamRecord;
use crate::watermarkstatus::WatermarkStatus;
use koral_connector_api::eventtime::Watermark;

/// Flink's `Exception` for the operator contract.
pub type OperatorError = Box<dyn std::error::Error + Send + Sync>;

/// Flink's task `StopMode`: whether the operators of a finishing chain drain their input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopMode {
    Drain,
    NoDrain,
}

/// Flink's `Input`: what an operator accepts from upstream.
pub trait Input<IN> {
    /// Flink `processElement`.
    fn process_element(&mut self, element: &StreamRecord<IN>) -> Result<(), OperatorError>;

    /// Flink `processWatermark`.
    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError>;

    /// Flink `processWatermarkStatus`.
    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError>;
}

/// Flink's `Output<StreamRecord<OUT>>`: what an operator emits downstream.
pub trait Output<OUT> {
    /// Flink `collect`.
    fn collect(&mut self, record: &StreamRecord<OUT>) -> Result<(), OperatorError>;

    /// Flink `emitWatermark`.
    fn emit_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError>;

    /// Flink `emitWatermarkStatus`.
    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError>;
}

/// Flink's `BoundedOneInput`: the input of the operator has ended.
pub trait BoundedOneInput {
    /// Flink `endInput`.
    fn end_input(&mut self) -> Result<(), OperatorError>;
}

/// Flink's `OperatorEventGateway`: how an operator sends an event to its coordinator.
pub trait OperatorEventGateway {
    fn send_event_to_coordinator(&self, event: Box<dyn OperatorEvent>);
}

/// Flink's `OperatorEventHandler`: an operator that the coordinator sends events to.
pub trait OperatorEventHandler {
    fn handle_operator_event(&mut self, event: Box<dyn OperatorEvent>);
}

/// Flink's `StreamOperator`, with `AbstractStreamOperator`'s behaviour as the defaults.
pub trait StreamOperator {
    /// Flink `getOperatorID`.
    fn operator_id(&self) -> OperatorId;

    /// The `stateHandler` field of `AbstractStreamOperator`: set by `initialize_state`.
    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler>;

    /// Flink `CheckpointedStreamOperator.initializeState(StateInitializationContext)`.
    fn initialize_operator_state(
        &mut self,
        _context: &StateInitializationContext,
    ) -> Result<(), OperatorError> {
        Ok(())
    }

    /// Flink `CheckpointedStreamOperator.snapshotState(StateSnapshotContext)`.
    fn snapshot_operator_state(
        &mut self,
        _context: &FunctionSnapshotContext,
    ) -> Result<(), OperatorError> {
        Ok(())
    }

    /// Flink `AbstractStreamOperator.initializeState(StreamTaskStateInitializer)`: asks the task
    /// for the operator's state context, creates the state handler, and initializes the
    /// operator's own state from it.
    fn initialize_state(
        &mut self,
        initializer: &dyn StreamTaskStateInitializer,
    ) -> Result<(), OperatorError> {
        let context = initializer.stream_operator_state_context(self.operator_id())?;
        let handler = StreamOperatorStateHandler::new(context);
        let context = handler.state_initialization_context().clone();
        *self.state_handler_slot() = Some(handler);
        self.initialize_operator_state(&context)
    }

    /// Flink `open`.
    fn open(&mut self) -> Result<(), OperatorError> {
        Ok(())
    }

    /// Flink `finish`.
    fn finish(&mut self) -> Result<(), OperatorError> {
        Ok(())
    }

    /// Flink `close`: disposes the state handler.
    fn close(&mut self) -> Result<(), OperatorError> {
        if let Some(handler) = self.state_handler_slot().as_mut() {
            handler.dispose();
        }
        Ok(())
    }

    /// Flink `prepareSnapshotPreBarrier`.
    fn prepare_snapshot_pre_barrier(&mut self, _checkpoint_id: i64) -> Result<(), OperatorError> {
        Ok(())
    }

    /// Flink `snapshotState(checkpointId, timestamp, checkpointOptions, storageLocation)`:
    /// the operator's hook first, then the state handler's snapshot of the registered state.
    fn snapshot_state(
        &mut self,
        checkpoint_id: i64,
        timestamp: i64,
        storage: &dyn CheckpointStreamFactory,
    ) -> Result<OperatorSnapshotFutures, OperatorError> {
        self.snapshot_operator_state(&FunctionSnapshotContext::new(checkpoint_id, timestamp))?;
        let handler = self
            .state_handler_slot()
            .as_ref()
            .ok_or("the operator's state was not initialized before it was snapshotted")?;
        Ok(handler.snapshot_state(storage)?)
    }

    /// Flink `notifyCheckpointComplete`.
    fn notify_checkpoint_complete(&mut self, _checkpoint_id: i64) -> Result<(), OperatorError> {
        Ok(())
    }

    /// Flink `notifyCheckpointAborted`.
    fn notify_checkpoint_aborted(&mut self, _checkpoint_id: i64) -> Result<(), OperatorError> {
        Ok(())
    }

    /// Java's `operator instanceof BoundedOneInput`.
    fn as_bounded_one_input(&mut self) -> Option<&mut dyn BoundedOneInput> {
        None
    }
}

/// Flink's `OneInputStreamOperator`.
pub trait OneInputStreamOperator<IN>: StreamOperator + Input<IN> {}

impl<IN, T: StreamOperator + Input<IN> + ?Sized> OneInputStreamOperator<IN> for T {}
