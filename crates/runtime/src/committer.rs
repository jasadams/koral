//! Flink `CommitterOperator`: buffers committables by checkpoint and commits a
//! checkpoint once the checkpoint completes. Commits run serially on the operator.
use crate::committable::{CollectorError, CommitReport, CommittableCollector, CommittableMessage};
use koral_connector_api::{Committer, SinkError};

pub struct CommitterOperator {
    committer: Box<dyn Committer>,
    retries: u32,
    /// Flink `!isCheckpointingEnabled || isBatchMode`.
    commit_at_end_of_input: bool,
    collector: CommittableCollector,
    last_completed: u64,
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
        };
        if let Some((collector, checkpoint)) = restored {
            operator.collector = collector;
            operator.commit_up_to(checkpoint)?;
        }
        Ok(operator)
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
