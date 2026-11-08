//! Flink `SinkWriterOperator`: drives one synchronous writer on its task thread.
//! Checkpoint and end-of-input barriers flush the writer and emit its committables
//! downstream as Flink does. Rows are borrowed; the caller releases row leases.
use crate::committable::CommittableMessage;
use crate::state::{SimpleVersionedListState, StateInitializationContext};
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::{
    NO_TIMESTAMP, ProcessingTimeService, Sink, SinkError, SinkWriter, SinkWriterContext, Watermark,
    WriterInit,
};
use koral_types::ChangeBatch;
use std::rc::Rc;

pub struct SinkWriterOperator {
    writer: Box<dyn SinkWriter>,
    subtask: usize,
    /// Flink `emitDownstream`: whether the sink has a committer.
    emit_committables: bool,
    last_known_checkpoint: u64,
    end_of_input: bool,
    writer_state: Option<SimpleVersionedListState<Vec<u8>>>,
    /// Flink's `currentWatermark`: `Long.MIN_VALUE` until the first watermark.
    current_watermark: i64,
}

/// Flink's `SinkWriterOperator.SinkWriterContext`.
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
    /// Flink `initializeState`: create the writer with restored states and checkpoint.
    pub fn open(
        sink: &dyn Sink,
        init: WriterInit,
        emit_committables: bool,
        processing_time_service: Rc<dyn ProcessingTimeService>,
    ) -> Result<Self, SinkError> {
        let subtask = init.subtask;
        let last_known_checkpoint = init.restored_checkpoint.unwrap_or(0);
        let writer = sink.create_writer(init, processing_time_service)?;
        Ok(Self {
            writer,
            subtask,
            emit_committables,
            last_known_checkpoint,
            end_of_input: false,
            writer_state: None,
            current_watermark: i64::MIN,
        })
    }

    /// Flink `initializeState`: creates the writer with states restored from
    /// the `writer_raw_states` list.
    pub fn open_with_context(
        sink: &dyn Sink,
        mut init: WriterInit,
        emit_committables: bool,
        processing_time_service: Rc<dyn ProcessingTimeService>,
        context: &StateInitializationContext,
    ) -> Result<Self, SinkError> {
        let state = context
            .operator_state_store()
            .get_list_state("writer_raw_states", Rc::new(SinkWriterStateSerializer));
        init.restored_checkpoint = context
            .restored_checkpoint_id()
            .and_then(|checkpoint| u64::try_from(checkpoint).ok());
        init.restored = state
            .get()
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| -> SinkError { Box::new(error) })?;
        let mut operator = Self::open(sink, init, emit_committables, processing_time_service)?;
        operator.writer_state = Some(state);
        Ok(operator)
    }

    /// Flink `snapshotState`: updates the `writer_raw_states` list.
    pub fn snapshot_state_to_context(
        &mut self,
        checkpoint: u64,
    ) -> Result<Vec<Vec<u8>>, SinkError> {
        let states = self.snapshot_state(checkpoint)?;
        if let Some(state) = &self.writer_state {
            state
                .update(&states)
                .map_err(|error| -> SinkError { Box::new(error) })?;
        }
        Ok(states)
    }

    /// Flink `processElement`.
    ///
    /// `timestamp` is the timestamp of the element's record, if it has one.
    pub fn process_element(
        &mut self,
        batch: &ChangeBatch,
        timestamp: Option<i64>,
    ) -> Result<(), SinkError> {
        if self.end_of_input {
            return Err("received an element after end of input".into());
        }
        let context = ElementContext {
            current_watermark: self.current_watermark,
            timestamp,
        };
        self.writer.write(batch, &context)
    }

    /// Flink `processWatermark`.
    pub fn process_watermark(&mut self, watermark: Watermark) -> Result<(), SinkError> {
        self.current_watermark = watermark.timestamp();
        self.writer.write_watermark(watermark)
    }

    /// Flink `prepareSnapshotPreBarrier`: flush and emit this checkpoint's committables.
    pub fn prepare_snapshot_pre_barrier(
        &mut self,
        checkpoint: u64,
    ) -> Result<Vec<CommittableMessage>, SinkError> {
        if self.end_of_input {
            return Ok(Vec::new());
        }
        self.writer.flush(false)?;
        self.emit(checkpoint)
    }

    /// Flink `snapshotState`.
    pub fn snapshot_state(&mut self, checkpoint: u64) -> Result<Vec<Vec<u8>>, SinkError> {
        self.writer.snapshot_state(checkpoint)
    }

    /// Flink `endInput`. A second call is a no-op (Flink `testDoubleEndOfInput`).
    pub fn end_input(&mut self) -> Result<Vec<CommittableMessage>, SinkError> {
        if self.end_of_input {
            return Ok(Vec::new());
        }
        self.end_of_input = true;
        self.writer.flush(true)?;
        self.emit(self.last_known_checkpoint + 1)
    }

    pub fn close(self) -> Result<(), SinkError> {
        self.writer.close()
    }

    /// Flink `emitCommittables`. `prepare_commit` runs even without a committer, as in Flink.
    fn emit(&mut self, checkpoint: u64) -> Result<Vec<CommittableMessage>, SinkError> {
        self.last_known_checkpoint = checkpoint;
        let committables = self.writer.prepare_commit()?;
        if !self.emit_committables {
            return Ok(Vec::new());
        }
        let mut messages = Vec::with_capacity(committables.len() + 1);
        messages.push(CommittableMessage::Summary {
            subtask: self.subtask,
            checkpoint,
            committables: committables.len(),
        });
        messages.extend(committables.into_iter().map(|committable| {
            CommittableMessage::Committable {
                subtask: self.subtask,
                checkpoint,
                committable,
            }
        }));
        Ok(messages)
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
