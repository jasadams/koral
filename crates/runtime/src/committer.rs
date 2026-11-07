//! Flink `CommitterOperator`: buffers committables by checkpoint and commits a
//! checkpoint once the checkpoint completes. Commits run serially on the operator.
use crate::committable::{
    CollectorError, CommitReport, CommittableCollector, CommittableCollectorSerializer,
    CommittableMessage,
};
use crate::state::{SimpleVersionedListState, StateInitializationContext};
use koral_connector_api::{Committer, SinkError};
use std::rc::Rc;

pub struct CommitterOperator {
    committer: Box<dyn Committer>,
    retries: u32,
    /// Flink `!isCheckpointingEnabled || isBatchMode`.
    commit_at_end_of_input: bool,
    collector: CommittableCollector,
    last_completed: u64,
    collector_state: Option<SimpleVersionedListState<CommittableCollector>>,
}

impl CommitterOperator {
    /// Flink `initializeState`. `restored` is the collector snapshot and the id of
    /// the checkpoint being restored; everything up to that id is committed.
    pub fn open(
        committer: Box<dyn Committer>,
        retries: u32,
        commit_at_end_of_input: bool,
        restored: Option<(CommittableCollector, u64)>,
    ) -> Result<Self, SinkError> {
        let mut operator = Self {
            committer,
            retries,
            commit_at_end_of_input,
            collector: CommittableCollector::default(),
            last_completed: 0,
            collector_state: None,
        };
        if let Some((collector, checkpoint)) = restored {
            operator.collector = collector;
            if let Err(error) = operator.commit_up_to(checkpoint) {
                let _ = operator.committer.close();
                return Err(error);
            }
        }
        Ok(operator)
    }

    /// Flink `initializeState`: restores the `streaming_committer_raw_states`
    /// collector state, re-commits up to the restored checkpoint and keeps the
    /// list state for snapshots.
    pub fn open_with_context(
        committer: Box<dyn Committer>,
        retries: u32,
        commit_at_end_of_input: bool,
        context: &StateInitializationContext,
    ) -> Result<Self, SinkError> {
        let state = context.operator_state_store().get_list_state(
            "streaming_committer_raw_states",
            Rc::new(CommittableCollectorSerializer::new()),
        );
        // Flink only reads the collector state on the restored path; a
        // non-restored or negative checkpoint id ignores any present bytes.
        let restored_checkpoint = context
            .restored_checkpoint_id()
            .and_then(|checkpoint| u64::try_from(checkpoint).ok());
        let mut collector = CommittableCollector::default();
        if restored_checkpoint.is_some() {
            for restored in state.get() {
                match restored {
                    Ok(value) => collector.merge(value),
                    Err(error) => {
                        let _ = committer.close();
                        return Err(Box::new(error));
                    }
                }
            }
        }
        let mut operator = Self::open(
            committer,
            retries,
            commit_at_end_of_input,
            restored_checkpoint.map(|checkpoint| (collector, checkpoint)),
        )?;
        operator.collector_state = Some(state);
        Ok(operator)
    }

    /// Flink `snapshotState`: updates the `streaming_committer_raw_states` list.
    pub fn snapshot_state_to_context(&self) -> Result<CommittableCollector, SinkError> {
        let collector = self.snapshot_state();
        if let Some(state) = &self.collector_state {
            state
                .update(std::slice::from_ref(&collector))
                .map_err(|error| -> SinkError { Box::new(error) })?;
        }
        Ok(collector)
    }

    /// Flink `processElement`.
    pub fn process_message(&mut self, message: CommittableMessage) -> Result<(), CollectorError> {
        self.collector.add_message(message)
    }

    /// Flink `notifyCheckpointComplete`.
    pub fn notify_checkpoint_complete(
        &mut self,
        checkpoint: u64,
    ) -> Result<CommitReport, SinkError> {
        self.commit_up_to(self.last_completed.max(checkpoint))
    }

    /// Flink `endInput`: commits everything only without checkpointing or in batch
    /// mode. Otherwise the final checkpoint's completion commits.
    pub fn end_input(&mut self) -> Result<CommitReport, SinkError> {
        if self.commit_at_end_of_input {
            self.commit_up_to(u64::MAX)
        } else {
            Ok(CommitReport::default())
        }
    }

    /// Flink `snapshotState`.
    pub fn snapshot_state(&self) -> CommittableCollector {
        self.collector.clone()
    }

    /// Flink `close`.
    pub fn close(self) -> Result<(), SinkError> {
        self.committer.close()
    }

    /// Flink `commitAndEmitCheckpoints`. An earlier checkpoint's report is lost if
    /// a later one fails; the attempt fails either way.
    fn commit_up_to(&mut self, checkpoint: u64) -> Result<CommitReport, SinkError> {
        self.last_completed = checkpoint;
        let mut report = CommitReport::default();
        for id in self.collector.checkpoints_up_to(checkpoint) {
            report +=
                self.collector
                    .commit_checkpoint(id, self.committer.as_mut(), self.retries)?;
        }
        Ok(report)
    }
}
