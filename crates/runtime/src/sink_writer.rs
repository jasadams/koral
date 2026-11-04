//! Flink `SinkWriterOperator`: drives one synchronous writer on its task thread.
//! Checkpoint and end-of-input barriers flush the writer and emit its committables
//! downstream as Flink does. Rows are borrowed; the caller releases row leases.
use crate::committable::CommittableMessage;
use koral_connector_api::{Sink, SinkError, SinkWriter, Watermark, WriterInit};
use koral_types::ChangeBatch;

pub struct SinkWriterOperator {
    writer: Box<dyn SinkWriter>,
    subtask: usize,
    /// Flink `emitDownstream`: whether the sink has a committer.
    emit_committables: bool,
    last_known_checkpoint: u64,
    end_of_input: bool,
}

impl SinkWriterOperator {
    /// Flink `initializeState`: create the writer with restored states and checkpoint.
    pub fn open(
        sink: &dyn Sink,
        init: WriterInit,
        emit_committables: bool,
    ) -> Result<Self, SinkError> {
        let subtask = init.subtask;
        let last_known_checkpoint = init.restored_checkpoint.unwrap_or(0);
        let writer = sink.create_writer(init)?;
        Ok(Self {
            writer,
            subtask,
            emit_committables,
            last_known_checkpoint,
            end_of_input: false,
        })
    }

    /// Flink `processElement`.
    pub fn process_element(&mut self, batch: &ChangeBatch) -> Result<(), SinkError> {
        if self.end_of_input {
            return Err("received an element after end of input".into());
        }
        self.writer.write(batch)
    }

    /// Flink `processWatermark`.
    pub fn process_watermark(&mut self, watermark: Watermark) -> Result<(), SinkError> {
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
