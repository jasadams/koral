//! The sink side of a job: the writer and committer operators over one sink.

use crate::error::RunError;
use koral_connector_api::sink::{CommitterInit, Sink, WriterInit};
use koral_connector_api::{Committer, ProcessingTimeService};
use koral_runtime::checkpoint::{JobManagerTaskRestore, OperatorSubtaskState};
use koral_runtime::committable::CommittableMessage;
use koral_runtime::committer::CommitterOperator;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::sink_writer::SinkWriterOperator;
use koral_runtime::state::{
    CheckpointStreamFactory, DefaultOperatorStateBackend, StateInitializationContext,
};
use koral_types::Change;
use std::rc::Rc;

/// How often the committer retries a `retry_later` request.
pub const COMMIT_RETRIES: u32 = 3;

/// The writer and committer of one sink at parallelism one.
pub struct SinkStage {
    writer: Option<SinkWriterOperator>,
    committer: Option<CommitterOperator>,
    writer_state: StateInitializationContext,
    committer_state: StateInitializationContext,
}

fn context(
    restore: Option<&JobManagerTaskRestore>,
    operator: OperatorId,
) -> Result<StateInitializationContext, RunError> {
    match restore {
        Some(restore) => StateInitializationContext::from_task_restore(Some(restore), operator)
            .map_err(|error| RunError::Restore(error.to_string())),
        None => Ok(StateInitializationContext::new(
            None,
            DefaultOperatorStateBackend::new(),
        )),
    }
}

impl SinkStage {
    /// Opens the sink's operators. Flink initializes a chain from its last operator to its
    /// first: the committer first, so a restored committer commits everything up to the
    /// restored checkpoint before the writer, and then any input, exists.
    pub fn open(
        sink: &dyn Sink,
        restore: Option<&JobManagerTaskRestore>,
        writer_operator: OperatorId,
        committer_operator: OperatorId,
        processing_time: Rc<dyn ProcessingTimeService>,
    ) -> Result<Self, RunError> {
        let restored_checkpoint =
            restore.and_then(|restore| u64::try_from(restore.checkpoint_id()).ok());
        let committer = sink
            .create_committer(CommitterInit {
                restored_checkpoint,
            })
            .map_err(|error| RunError::Sink(error.to_string()))?;
        let has_committer = committer.is_some();
        // A sink without a committer has no committer operator state to restore or write.
        let committer_state = if has_committer {
            context(restore, committer_operator)?
        } else {
            context(None, committer_operator)?
        };
        let committer = match committer {
            Some(committer) => Some(open_committer(committer, &committer_state)?),
            None => None,
        };
        let writer_state = context(restore, writer_operator)?;
        let writer = SinkWriterOperator::open_with_context(
            sink,
            WriterInit {
                subtask: 0,
                parallelism: 1,
                restored_checkpoint: None,
                restored: Vec::new(),
            },
            has_committer,
            processing_time,
            &writer_state,
        )
        .map_err(|error| RunError::Sink(error.to_string()));
        let writer = match writer {
            Ok(writer) => writer,
            Err(error) => {
                if let Some(committer) = committer {
                    let _ = committer.close();
                }
                return Err(error);
            }
        };
        Ok(Self {
            writer: Some(writer),
            committer,
            writer_state,
            committer_state,
        })
    }

    /// One element, with the record's own timestamp (Flink `processElement`).
    pub fn write(&mut self, change: &Change, timestamp: Option<i64>) -> Result<(), RunError> {
        self.writer
            .as_mut()
            .ok_or(RunError::Internal("the sink is closed"))?
            .process_element(change, timestamp)
            .map_err(|error| RunError::Sink(error.to_string()))
    }

    /// End of the bounded input: flushes the writer with end of input and hands the committer
    /// the final committables. They commit when the final checkpoint completes, never before.
    /// Returns the checkpoint id the writer assigned to them (none for a sink without a
    /// committer).
    pub fn end_input(&mut self) -> Result<Option<u64>, RunError> {
        let writer = self
            .writer
            .as_mut()
            .ok_or(RunError::Internal("the sink is closed"))?;
        let messages = writer
            .end_input()
            .map_err(|error| RunError::Sink(error.to_string()))?;
        let mut checkpoint = None;
        for message in messages {
            let (CommittableMessage::Summary { checkpoint: id, .. }
            | CommittableMessage::Committable { checkpoint: id, .. }) = &message;
            checkpoint = Some(*id);
            if let Some(committer) = self.committer.as_mut() {
                committer
                    .process_message(message)
                    .map_err(|error| RunError::Commit(error.to_string()))?;
            }
        }
        Ok(checkpoint)
    }

    /// The barrier of `checkpoint_id`: the writer flushes and hands the committer this
    /// checkpoint's committables, then both snapshot their state through `factory`.
    pub fn snapshot(
        &mut self,
        checkpoint_id: i64,
        factory: &dyn CheckpointStreamFactory,
    ) -> Result<(OperatorSubtaskState, Option<OperatorSubtaskState>), RunError> {
        let checkpoint = u64::try_from(checkpoint_id)
            .map_err(|_| RunError::Internal("a negative checkpoint id"))?;
        let writer = self
            .writer
            .as_mut()
            .ok_or(RunError::Internal("the sink is closed"))?;
        let messages = writer
            .prepare_snapshot_pre_barrier(checkpoint)
            .map_err(|error| RunError::Sink(error.to_string()))?;
        if let Some(committer) = self.committer.as_mut() {
            for message in messages {
                committer
                    .process_message(message)
                    .map_err(|error| RunError::Commit(error.to_string()))?;
            }
        }
        writer
            .snapshot_state_to_context(checkpoint)
            .map_err(|error| RunError::Sink(error.to_string()))?;
        if let Some(committer) = self.committer.as_ref() {
            committer
                .snapshot_state_to_context()
                .map_err(|error| RunError::Commit(error.to_string()))?;
        }
        let write_error = |operation| {
            move |error: std::io::Error| RunError::Checkpoint {
                operation,
                cause: error.to_string(),
            }
        };
        let writer_state = self
            .writer_state
            .operator_state_store()
            .snapshot(factory)
            .map_err(write_error("writer state write"))?
            .ok_or(RunError::Internal("the writer produced no state"))?;
        // Without a committer there is no committer state; with one, state is required.
        let committer_state = match self.committer {
            None => None,
            Some(_) => Some(
                self.committer_state
                    .operator_state_store()
                    .snapshot(factory)
                    .map_err(write_error("committer state write"))?
                    .ok_or(RunError::Internal("the committer produced no state"))?,
            ),
        };
        Ok((writer_state, committer_state))
    }

    /// The checkpoint is durable: its committables are committed.
    pub fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), RunError> {
        let checkpoint = u64::try_from(checkpoint_id)
            .map_err(|_| RunError::Internal("a negative checkpoint id"))?;
        match self.committer.as_mut() {
            Some(committer) => committer
                .notify_checkpoint_complete(checkpoint)
                .map(|_| ())
                .map_err(|error| RunError::Commit(error.to_string())),
            None => Ok(()),
        }
    }

    /// Closes the writer and the committer. A prepared committable is not aborted: the
    /// committer of a later run resolves it.
    pub fn close(&mut self) -> Result<(), RunError> {
        let writer = self.writer.take().map(|writer| {
            writer
                .close()
                .map_err(|error| RunError::Sink(error.to_string()))
        });
        let committer = self.committer.take().map(|committer| {
            committer
                .close()
                .map_err(|error| RunError::Commit(error.to_string()))
        });
        writer.transpose()?;
        committer.transpose()?;
        Ok(())
    }
}

fn open_committer(
    committer: Box<dyn Committer>,
    state: &StateInitializationContext,
) -> Result<CommitterOperator, RunError> {
    CommitterOperator::open_with_context(committer, COMMIT_RETRIES, false, state)
        .map_err(|error| RunError::Commit(error.to_string()))
}

impl Drop for SinkStage {
    /// A stage abandoned by an early failure still closes its operators.
    fn drop(&mut self) {
        let _ = self.close();
    }
}
