//! Flink `CommittableMessage` and `CommittableCollector`. Committables are grouped
//! by checkpoint and subtask, and a checkpoint commits only once every subtask's
//! summary and committables have arrived (Flink `hasReceivedAll`).
//!
//! Not ported: post-commit emission (`CommittableSummary` with failed counts),
//! collector merge for rescaled state, and metrics.
use koral_connector_api::{CommitRequest, CommitState, Committer, SinkError};
use std::{collections::BTreeMap, fmt};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommittableMessage {
    /// Flink `CommittableSummary`: how many committables `subtask` produced for `checkpoint`.
    Summary {
        subtask: usize,
        checkpoint: u64,
        committables: usize,
    },
    /// Flink `CommittableWithLineage`.
    Committable {
        subtask: usize,
        checkpoint: u64,
        committable: Vec<u8>,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitReport {
    pub committed: usize,
    pub failed: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectorError {
    DuplicateSummary {
        checkpoint: u64,
        subtask: usize,
    },
    UnknownCheckpoint {
        checkpoint: u64,
    },
    UnknownSubtask {
        checkpoint: u64,
        subtask: usize,
    },
    TooManyCommittables {
        checkpoint: u64,
        subtask: usize,
    },
    IncompleteBatch {
        checkpoint: u64,
    },
    RetriesExhausted {
        checkpoint: u64,
        pending: usize,
        retries: u32,
    },
}

impl fmt::Display for CollectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateSummary {
                checkpoint,
                subtask,
            } => {
                write!(
                    f,
                    "duplicate summary for checkpoint {checkpoint}, subtask {subtask}"
                )
            }
            Self::UnknownCheckpoint { checkpoint } => {
                write!(f, "committable for unknown checkpoint {checkpoint}")
            }
            Self::UnknownSubtask {
                checkpoint,
                subtask,
            } => {
                write!(
                    f,
                    "committable for unknown subtask {subtask} at checkpoint {checkpoint}"
                )
            }
            Self::TooManyCommittables {
                checkpoint,
                subtask,
            } => write!(
                f,
                "more committables than announced for subtask {subtask} at checkpoint {checkpoint}"
            ),
            Self::IncompleteBatch { checkpoint } => {
                write!(
                    f,
                    "committing checkpoint {checkpoint} before every subtask arrived"
                )
            }
            Self::RetriesExhausted {
                checkpoint,
                pending,
                retries,
            } => write!(
                f,
                "{pending} committables of checkpoint {checkpoint} uncommitted after {retries} retries"
            ),
        }
    }
}

impl std::error::Error for CollectorError {}

#[derive(Clone, Debug, Default)]
struct CheckpointCommittables {
    expected: BTreeMap<usize, usize>,
    received: BTreeMap<usize, usize>,
    requests: Vec<CommitRequest>,
}

impl CheckpointCommittables {
    fn has_received_all(&self) -> bool {
        self.expected.iter().all(|(subtask, expected)| {
            self.received.get(subtask).copied().unwrap_or(0) == *expected
        })
    }

    /// Flink `CheckpointCommittableManagerImpl.commit`. A failed attempt keeps every
    /// request, so a later notification cannot commit the checkpoint without them.
    fn commit(
        &mut self,
        checkpoint: u64,
        committer: &mut dyn Committer,
        retries: u32,
    ) -> Result<CommitReport, SinkError> {
        if !self.has_received_all() {
            return Err(CollectorError::IncompleteBatch { checkpoint }.into());
        }
        let (mut done, mut pending): (Vec<CommitRequest>, Vec<CommitRequest>) =
            std::mem::take(&mut self.requests)
                .into_iter()
                .partition(CommitRequest::is_finished);
        let attempted = attempt_pending(committer, retries, &mut done, &mut pending);
        let remaining = pending.len();
        self.requests = done;
        self.requests.append(&mut pending);
        attempted?;
        if remaining > 0 {
            return Err(CollectorError::RetriesExhausted {
                checkpoint,
                pending: remaining,
                retries,
            }
            .into());
        }
        Ok(CommitReport {
            committed: self
                .requests
                .iter()
                .filter(|r| r.state() == CommitState::Committed)
                .count(),
            failed: self
                .requests
                .iter()
                .filter(|r| r.state() == CommitState::Failed)
                .count(),
        })
    }
}

/// Up to `retries + 1` attempts over the pending requests. Requests that finish
/// move to `done`; the rest stay in `pending` in their current state.
fn attempt_pending(
    committer: &mut dyn Committer,
    retries: u32,
    done: &mut Vec<CommitRequest>,
    pending: &mut Vec<CommitRequest>,
) -> Result<(), SinkError> {
    for _ in 0..=retries {
        if pending.is_empty() {
            break;
        }
        for request in pending.iter_mut() {
            request.select_for_attempt();
        }
        committer.commit(pending.as_mut_slice())?;
        for mut request in std::mem::take(pending) {
            request.commit_if_no_error();
            if request.is_finished() {
                done.push(request);
            } else {
                pending.push(request);
            }
        }
    }
    Ok(())
}

/// Flink `CommittableCollector`, ordered by checkpoint.
#[derive(Clone, Debug, Default)]
pub struct CommittableCollector {
    checkpoints: BTreeMap<u64, CheckpointCommittables>,
}

impl CommittableCollector {
    pub fn add_message(&mut self, message: CommittableMessage) -> Result<(), CollectorError> {
        match message {
            CommittableMessage::Summary {
                subtask,
                checkpoint,
                committables,
            } => {
                let checkpoint_state = self.checkpoints.entry(checkpoint).or_default();
                if checkpoint_state
                    .expected
                    .insert(subtask, committables)
                    .is_some()
                {
                    return Err(CollectorError::DuplicateSummary {
                        checkpoint,
                        subtask,
                    });
                }
                Ok(())
            }
            CommittableMessage::Committable {
                subtask,
                checkpoint,
                committable,
            } => {
                let checkpoint_state = self
                    .checkpoints
                    .get_mut(&checkpoint)
                    .ok_or(CollectorError::UnknownCheckpoint { checkpoint })?;
                let expected = *checkpoint_state.expected.get(&subtask).ok_or(
                    CollectorError::UnknownSubtask {
                        checkpoint,
                        subtask,
                    },
                )?;
                let received = checkpoint_state.received.entry(subtask).or_insert(0);
                if *received >= expected {
                    return Err(CollectorError::TooManyCommittables {
                        checkpoint,
                        subtask,
                    });
                }
                *received += 1;
                checkpoint_state
                    .requests
                    .push(CommitRequest::new(committable));
                Ok(())
            }
        }
    }

    /// Checkpoints `<= checkpoint`, ascending (Flink `getCheckpointCommittablesUpTo`).
    pub fn checkpoints_up_to(&self, checkpoint: u64) -> Vec<u64> {
        self.checkpoints
            .range(..=checkpoint)
            .map(|(id, _)| *id)
            .collect()
    }

    /// Commits and removes one checkpoint (Flink `commitAndEmit` followed by `remove`).
    pub fn commit_checkpoint(
        &mut self,
        checkpoint: u64,
        committer: &mut dyn Committer,
        retries: u32,
    ) -> Result<CommitReport, SinkError> {
        let state = self
            .checkpoints
            .get_mut(&checkpoint)
            .ok_or(CollectorError::UnknownCheckpoint { checkpoint })?;
        let report = state.commit(checkpoint, committer, retries)?;
        self.checkpoints.remove(&checkpoint);
        Ok(report)
    }
}

impl std::ops::AddAssign for CommitReport {
    fn add_assign(&mut self, other: Self) {
        self.committed += other.committed;
        self.failed += other.failed;
    }
}
