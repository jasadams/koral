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
// streaming/api/operators/SourceOperator.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `SourceOperator`: drives one `SourceReader` on its task.
//!
//! Metrics, watermark alignment, latency markers, backlog attributes, stop
//! modes beyond the source-drained/no-drain split and operator checkpoint-state
//! plumbing are deferred; the operator checkpoint methods are the caller-driven
//! ones the source contract exposes.

use crate::concurrent::CompletableFuture;
use crate::coordination::OperatorEvent;
use crate::jobgraph::OperatorId;
use crate::operators::{
    AbstractStreamOperator, OperatorError, OperatorEventHandler, StreamOperator,
    StreamOperatorParameters, StreamOperatorStateHandler,
};
use crate::source::event::{
    AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, SourceEventWrapper,
};
use crate::source::output::SharedDataOutput;
use crate::source::timestamps::{
    NoOpWatermarkUpdateListener, TimestampsAndWatermarks, WatermarkUpdateListener,
};
use crate::state::{FunctionSnapshotContext, SimpleVersionedListState, StateInitializationContext};
use koral_connector_api::io::InputStatus;
use koral_connector_api::{SimpleVersionedSerializer, SourceError, SourceReader, SourceSplit};
use std::any::Any;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

/// Flink's internal `DataInputStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataInputStatus {
    MoreAvailable,
    NothingAvailable,
    Stopped,
    EndOfData,
    EndOfInput,
}

pub use crate::operators::{OperatorEventGateway, StopMode};

/// A shared availability future. Clones observe the same state, and a stop can
/// force every outstanding clone to resolve, matching Flink's
/// `AvailabilityProvider.AVAILABLE`.
#[derive(Clone)]
pub struct AvailabilityFuture {
    state: Arc<Mutex<AvailabilityState>>,
}

struct AvailabilityState {
    complete: bool,
    reader: Option<Pin<Box<dyn Future<Output = ()> + Send + 'static>>>,
}

impl AvailabilityFuture {
    fn new(reader: Pin<Box<dyn Future<Output = ()> + Send + 'static>>) -> Self {
        Self {
            state: Arc::new(Mutex::new(AvailabilityState {
                complete: false,
                reader: Some(reader),
            })),
        }
    }

    fn complete_now() -> Self {
        Self {
            state: Arc::new(Mutex::new(AvailabilityState {
                complete: true,
                reader: None,
            })),
        }
    }

    fn force_complete(&self) {
        let mut state = self.state.lock().expect("availability state lock");
        state.complete = true;
        state.reader = None;
    }
}

impl PartialEq for AvailabilityFuture {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }
}

impl Eq for AvailabilityFuture {}

impl Future for AvailabilityFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let reader = {
            let mut state = self.state.lock().expect("availability state lock");
            if state.complete {
                return Poll::Ready(());
            }
            state.reader.take()
        };
        let Some(mut reader) = reader else {
            return Poll::Pending;
        };
        let reader_ready = reader.as_mut().poll(context).is_ready();

        let mut state = self.state.lock().expect("availability state lock");
        if state.complete {
            return Poll::Ready(());
        }
        if reader_ready {
            state.complete = true;
            state.reader = None;
            Poll::Ready(())
        } else {
            state.reader = Some(reader);
            Poll::Pending
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OperatingMode {
    OutputNotInitialized,
    Reading,
    SourceDrained,
    SourceStopped,
    DataFinished,
}

/// How the operator waits for the reader's asynchronous `close`.
///
/// Flink's `SourceReader.close()` blocks; the Koral reader's close is a future, and this crate
/// creates no threads or runtime, so the composition root supplies the function that drives the
/// future to completion (the task integration the operator's `close_reader` has always left to its
/// caller).
pub type ReaderCloser = Rc<dyn for<'a> Fn(Pin<Box<dyn Future<Output = ()> + 'a>>)>;

/// Flink's `SourceOperator`.
pub struct SourceOperator<T, S: SourceSplit> {
    base: AbstractStreamOperator<T>,
    reader_closer: ReaderCloser,
    reader: Box<dyn SourceReader<T, S>>,
    split_serializer: Rc<dyn SimpleVersionedSerializer<S>>,
    gateway: Rc<dyn OperatorEventGateway>,
    event_time_logic: Box<dyn TimestampsAndWatermarks<T>>,
    subtask_index: usize,
    local_hostname: String,
    supports_split_reassignment_on_recovery: bool,
    restored_splits: Vec<S>,
    pending_splits: Vec<S>,
    reader_state: Vec<S>,
    reader_state_list: Option<SimpleVersionedListState<S>>,
    current_main_output: Option<Box<dyn koral_connector_api::ReaderOutput<T>>>,
    operating_mode: OperatingMode,
    availability: Option<AvailabilityFuture>,
    finished: CompletableFuture<()>,
}

impl<T, S: SourceSplit + Clone + 'static> SourceOperator<T, S> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        parameters: StreamOperatorParameters<T>,
        reader: Box<dyn SourceReader<T, S>>,
        split_serializer: Rc<dyn SimpleVersionedSerializer<S>>,
        gateway: Rc<dyn OperatorEventGateway>,
        event_time_logic: Box<dyn TimestampsAndWatermarks<T>>,
        subtask_index: usize,
        local_hostname: String,
        supports_split_reassignment_on_recovery: bool,
        reader_closer: ReaderCloser,
    ) -> Self {
        Self {
            base: AbstractStreamOperator::new(parameters),
            reader_closer,
            reader,
            split_serializer,
            gateway,
            event_time_logic,
            subtask_index,
            local_hostname,
            supports_split_reassignment_on_recovery,
            restored_splits: Vec::new(),
            pending_splits: Vec::new(),
            reader_state: Vec::new(),
            reader_state_list: None,
            current_main_output: None,
            operating_mode: OperatingMode::OutputNotInitialized,
            availability: None,
            finished: CompletableFuture::new(),
        }
    }

    /// Pulls one element (or status) from the reader.
    pub fn emit_next(
        &mut self,
        output: SharedDataOutput<T>,
    ) -> Result<DataInputStatus, SourceError> {
        match self.operating_mode {
            OperatingMode::DataFinished => {
                self.force_availability();
                return Ok(DataInputStatus::EndOfInput);
            }
            OperatingMode::SourceStopped => {
                self.operating_mode = OperatingMode::DataFinished;
                self.force_availability();
                return Ok(DataInputStatus::Stopped);
            }
            OperatingMode::SourceDrained => {
                self.operating_mode = OperatingMode::DataFinished;
                self.force_availability();
                return Ok(DataInputStatus::EndOfData);
            }
            OperatingMode::Reading => {}
            OperatingMode::OutputNotInitialized => {
                let listener: Rc<RefCell<dyn WatermarkUpdateListener>> =
                    Rc::new(RefCell::new(NoOpWatermarkUpdateListener));
                let mut main_output = self.event_time_logic.create_main_output(output, listener);
                for split in self.pending_splits.drain(..) {
                    main_output.create_output_for_split(split.split_id());
                }
                self.current_main_output = Some(main_output);
                self.operating_mode = OperatingMode::Reading;
            }
        }

        self.force_availability();
        let output = self
            .current_main_output
            .as_mut()
            .expect("the main output is initialized in the reading mode");
        let status = self.reader.poll_next(output.as_mut())?;
        Ok(match status {
            InputStatus::MoreAvailable => DataInputStatus::MoreAvailable,
            InputStatus::NothingAvailable => DataInputStatus::NothingAvailable,
            InputStatus::EndOfInput => {
                self.operating_mode = OperatingMode::DataFinished;
                DataInputStatus::EndOfData
            }
        })
    }

    fn handle_add_splits(&mut self, splits: Vec<S>) {
        match self.current_main_output.as_mut() {
            Some(output) => {
                for split in &splits {
                    output.create_output_for_split(split.split_id());
                }
            }
            None => self.pending_splits.extend(splits.iter().cloned()),
        }
        self.reader.add_splits(splits);
    }

    /// The splits the reader reported at the last snapshot.
    pub fn reader_state(&self) -> &[S] {
        &self.reader_state
    }

    /// The cached availability future of the reader, or a ready future in a
    /// terminal mode. A terminal mode must never return a pending reader future,
    /// otherwise a task loop can lose its wake-up after a stop.
    pub fn is_available(&mut self) -> AvailabilityFuture {
        if matches!(
            self.operating_mode,
            OperatingMode::SourceDrained
                | OperatingMode::SourceStopped
                | OperatingMode::DataFinished
        ) {
            return AvailabilityFuture::complete_now();
        }
        if let Some(future) = &self.availability {
            return future.clone();
        }
        let future = AvailabilityFuture::new(self.reader.is_available());
        self.availability = Some(future.clone());
        future
    }

    fn force_availability(&mut self) {
        if let Some(future) = self.availability.take() {
            future.force_complete();
        }
    }

    /// Stops the source, as Flink's `stop` does for drain and no-drain.
    pub fn stop(&mut self, mode: StopMode) -> CompletableFuture<()> {
        if matches!(
            self.operating_mode,
            OperatingMode::OutputNotInitialized | OperatingMode::Reading
        ) {
            match mode {
                StopMode::Drain => {
                    self.operating_mode = OperatingMode::SourceDrained;
                    self.force_availability();
                }
                StopMode::NoDrain => {
                    self.operating_mode = OperatingMode::SourceStopped;
                    self.event_time_logic.stop_periodic_watermark_emits();
                    self.force_availability();
                    self.finished.complete(());
                }
            }
        }
        self.finished.clone()
    }

    /// The operator's completion future, shared by every `stop` call.
    ///
    /// Exposed so a caller can observe lifecycle ordering without racing the
    /// stop call; the future is completed when the operator is stopped
    /// no-drain or finished.
    pub fn completion_future(&self) -> CompletableFuture<()> {
        self.finished.clone()
    }

    /// Closes the reader and drives its asynchronous close with the injected [`ReaderCloser`].
    /// Flink's `close` blocks on `sourceReader.close()`.
    pub fn close_reader(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        self.reader.close()
    }
}

impl<T, S: SourceSplit + Clone + 'static> OperatorEventHandler for SourceOperator<T, S> {
    /// Dispatches an operator event to the reader.
    fn handle_operator_event(&mut self, event: Box<dyn OperatorEvent>) {
        let event: Box<dyn Any> = event;
        if event.is::<AddSplitEvent>() {
            let event = event
                .downcast::<AddSplitEvent>()
                .expect("the event type was just checked");
            let capacity = event.splits().len();
            let mut splits = Vec::with_capacity(capacity);
            for bytes in event.splits() {
                splits.push(
                    self.split_serializer
                        .deserialize(event.serializer_version(), bytes)
                        .expect("the split serializer accepts the event payload"),
                );
            }
            self.handle_add_splits(splits);
            return;
        }
        if event.is::<SourceEventWrapper>() {
            let event = event
                .downcast::<SourceEventWrapper>()
                .expect("the event type was just checked");
            self.reader
                .handle_source_events(event.into_source_event())
                .expect("the reader handles the source event");
            return;
        }
        if event.is::<NoMoreSplitsEvent>() {
            self.reader.notify_no_more_splits();
            return;
        }
        panic!("received an unexpected operator event");
    }
}

impl<T, S: SourceSplit + Clone + 'static> StreamOperator for SourceOperator<T, S> {
    fn operator_id(&self) -> OperatorId {
        self.base.operator_id()
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        self.base.state_handler_slot()
    }

    /// Flink `initializeState`: registers the `SourceReaderState` list state and takes the
    /// reader's splits to restore from it.
    fn initialize_operator_state(
        &mut self,
        context: &StateInitializationContext,
    ) -> Result<(), OperatorError> {
        let state = context
            .operator_state_store()
            .get_list_state("SourceReaderState", Rc::clone(&self.split_serializer));
        self.restored_splits = state.get().collect::<Result<Vec<_>, _>>()?;
        self.reader_state_list = Some(state);
        Ok(())
    }

    /// Starts the reader and registers it with the coordinator.
    fn open(&mut self) -> Result<(), OperatorError> {
        if !self.supports_split_reassignment_on_recovery && !self.restored_splits.is_empty() {
            self.pending_splits.clone_from(&self.restored_splits);
            self.reader.add_splits(self.restored_splits.clone());
        }

        let reported = if self.supports_split_reassignment_on_recovery {
            self.restored_splits.as_slice()
        } else {
            &[]
        };
        let registration = ReaderRegistrationEvent::create(
            self.subtask_index,
            self.local_hostname.clone(),
            reported,
            self.split_serializer.as_ref(),
        )?;
        self.gateway
            .send_event_to_coordinator(Box::new(registration));

        self.reader.start();
        self.event_time_logic.start_periodic_watermark_emits();
        Ok(())
    }

    /// Finishes the operator and completes the stop future.
    fn finish(&mut self) -> Result<(), OperatorError> {
        self.event_time_logic.stop_periodic_watermark_emits();
        self.finished.complete(());
        Ok(())
    }

    /// Flink `close`: closes the reader, then the base.
    fn close(&mut self) -> Result<(), OperatorError> {
        let closing = self.reader.close();
        (self.reader_closer)(closing);
        if let Some(handler) = self.base.state_handler_slot().as_mut() {
            handler.dispose();
        }
        Ok(())
    }

    /// Flink `snapshotState`: updates the `SourceReaderState` list state with the reader's
    /// current splits.
    fn snapshot_operator_state(
        &mut self,
        context: &FunctionSnapshotContext,
    ) -> Result<(), OperatorError> {
        let checkpoint_id = u64::try_from(context.checkpoint_id())?;
        let splits = self.reader.snapshot_state(checkpoint_id);
        self.reader_state.clone_from(&splits);
        if let Some(state) = &self.reader_state_list {
            state.update(&splits)?;
        }
        Ok(())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.reader
            .notify_checkpoint_complete(u64::try_from(checkpoint_id)?)?;
        Ok(())
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.reader
            .notify_checkpoint_aborted(u64::try_from(checkpoint_id)?)?;
        Ok(())
    }
}
