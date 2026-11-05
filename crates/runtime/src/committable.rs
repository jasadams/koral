//! Flink `CommittableMessage` and `CommittableCollector`. Committables are grouped
//! by checkpoint and subtask, and a checkpoint commits only once every subtask's
//! summary and committables have arrived (Flink `hasReceivedAll`).
//!
//! Not ported: post-commit emission (`CommittableSummary` with failed counts),
//! collector merge for rescaled state, and metrics.
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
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

#[derive(Clone, Debug, PartialEq, Eq)]
struct StoredRequest {
    subtask: usize,
    request: CommitRequest,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CheckpointCommittables {
    number_of_subtasks: usize,
    expected: BTreeMap<usize, usize>,
    received: BTreeMap<usize, usize>,
    requests: Vec<StoredRequest>,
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
        let mut owned: Vec<(usize, CommitRequest)> = std::mem::take(&mut self.requests)
            .into_iter()
            .map(|stored| (stored.subtask, stored.request))
            .collect();
        let attempted = attempt_pending_owned(committer, retries, checkpoint, owned.as_mut_slice());
        self.requests = owned
            .into_iter()
            .map(|(subtask, request)| StoredRequest { subtask, request })
            .collect();
        attempted?;
        Ok(CommitReport {
            committed: self
                .requests
                .iter()
                .filter(|stored| stored.request.state() == CommitState::Committed)
                .count(),
            failed: self
                .requests
                .iter()
                .filter(|stored| stored.request.state() == CommitState::Failed)
                .count(),
        })
    }
}

/// Up to `retries + 1` attempts over the pending requests, preserving each
/// request's subtask owner. A failed attempt keeps every request for a later
/// notification.
fn attempt_pending_owned(
    committer: &mut dyn Committer,
    retries: u32,
    checkpoint: u64,
    requests: &mut [(usize, CommitRequest)],
) -> Result<(), SinkError> {
    for _ in 0..=retries {
        let pending_indices: Vec<usize> = requests
            .iter()
            .enumerate()
            .filter(|(_, (_, request))| !request.is_finished())
            .map(|(index, _)| index)
            .collect();
        if pending_indices.is_empty() {
            break;
        }
        let mut flat: Vec<CommitRequest> = pending_indices
            .iter()
            .map(|index| requests[*index].1.clone())
            .collect();
        for request in &mut flat {
            request.select_for_attempt();
        }
        let result = committer.commit(flat.as_mut_slice());
        if result.is_ok() {
            for request in &mut flat {
                request.commit_if_no_error();
            }
        }
        for (index, updated) in pending_indices.into_iter().zip(flat) {
            requests[index].1 = updated;
        }
        result?;
    }
    let pending = requests
        .iter()
        .filter(|(_, request)| !request.is_finished())
        .count();
    if pending == 0 {
        Ok(())
    } else {
        Err(CollectorError::RetriesExhausted {
            checkpoint,
            pending,
            retries,
        }
        .into())
    }
}

/// Flink `CommittableCollector`, ordered by checkpoint.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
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
                checkpoint_state.number_of_subtasks = checkpoint_state
                    .number_of_subtasks
                    .max(checkpoint_state.expected.len());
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
                checkpoint_state.requests.push(StoredRequest {
                    subtask,
                    request: CommitRequest::new(committable),
                });
                Ok(())
            }
        }
    }

    /// Flink `CommittableCollector.merge`: merges another collector's
    /// checkpoints and per-subtask states.
    pub fn merge(&mut self, other: Self) {
        for (checkpoint, incoming) in other.checkpoints {
            let entry = self.checkpoints.entry(checkpoint).or_default();
            entry.number_of_subtasks = entry.number_of_subtasks.max(incoming.number_of_subtasks);
            for (subtask, expected) in incoming.expected {
                let current = entry.expected.entry(subtask).or_insert(0);
                *current = current.saturating_add(expected);
            }
            for (subtask, received) in incoming.received {
                let current = entry.received.entry(subtask).or_insert(0);
                *current = current.saturating_add(received);
            }
            entry.requests.extend(incoming.requests);
            // Koral takes the maximum of the receiver's, incoming and union
            // counts; Flink keeps the receiver's count. The max prevents a
            // re-snapshot from announcing fewer subtasks than it contains.
            entry.number_of_subtasks = entry.number_of_subtasks.max(entry.expected.len());
        }
    }

    /// Checkpoints `<= checkpoint`, ascending (Flink `getCheckpointCommittablesUpTo`).
    pub fn checkpoints_up_to(&self, checkpoint: u64) -> Vec<u64> {
        self.checkpoints
            .range(..=checkpoint)
            .map(|(id, _)| *id)
            .collect()
    }

    /// Test view of the announced subtask count.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn number_of_subtasks(&self, checkpoint: u64) -> Option<usize> {
        self.checkpoints
            .get(&checkpoint)
            .map(|state| state.number_of_subtasks)
    }

    /// Test view of a subtask's announced committable count.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn expected_for_subtask(&self, checkpoint: u64, subtask: usize) -> Option<usize> {
        self.checkpoints
            .get(&checkpoint)
            .and_then(|state| state.expected.get(&subtask).copied())
    }

    /// Test view of the stored requests for one checkpoint and subtask.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn pending_requests_for_subtask(
        &self,
        checkpoint: u64,
        subtask: usize,
    ) -> Vec<&CommitRequest> {
        self.checkpoints
            .get(&checkpoint)
            .map(|state| {
                state
                    .requests
                    .iter()
                    .filter(|stored| stored.subtask == subtask)
                    .map(|stored| &stored.request)
                    .collect()
            })
            .unwrap_or_default()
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

/// Flink `CommittableCollectorSerializer`, version 2 layout with a Koral
/// identity committable serializer.
///
/// Koral committables are already connector-serialized bytes, so the inner
/// committable serializer writes each payload as version 0 plus a length-prefixed
/// byte array. The outer magic number, checkpoint list, subtask list and request
/// state/retry fields follow Flink's v2 layout. SinkV1 state (version 1) is
/// deferred with SinkV1.
pub struct CommittableCollectorSerializer;

/// Flink `CommittableCollectorSerializer.MAGIC_NUMBER`.
pub const COMMITTABLE_COLLECTOR_MAGIC_NUMBER: i32 = 0xb91f252c_u32 as i32;

const COMMITTABLE_COLLECTOR_VERSION: i32 = 2;
const CHECKPOINT_VERSION: i32 = 1;
const SUBTASK_VERSION: i32 = 2;
const REQUEST_VERSION: i32 = 0;

/// Restored retry counts above this bound are rejected. Flink stores the retry
/// count as an `int`; replaying an untrusted `2^31` count through
/// `CommitRequest::retry_later` would spin on restore, so the runtime-only
/// reconstruction caps it.
pub const MAX_RESTORED_REQUEST_RETRIES: u32 = 10_000;

impl Default for CommittableCollectorSerializer {
    fn default() -> Self {
        Self::new()
    }
}

impl CommittableCollectorSerializer {
    pub const fn new() -> Self {
        Self
    }
}

impl SimpleVersionedSerializer<CommittableCollector> for CommittableCollectorSerializer {
    fn version(&self) -> i32 {
        COMMITTABLE_COLLECTOR_VERSION
    }

    fn serialize(&self, collector: &CommittableCollector) -> std::io::Result<Vec<u8>> {
        let checkpoints: Vec<CheckpointEntry> = collector
            .checkpoints
            .iter()
            .map(|(checkpoint_id, state)| CheckpointEntry {
                checkpoint_id: *checkpoint_id,
                state: state.clone(),
            })
            .collect();
        let body = SimpleVersionedSerialization::write_version_and_serialize_list(
            &CheckpointEntrySerializer,
            &checkpoints,
        )?;
        let mut out = Vec::with_capacity(body.len() + 4);
        out.extend_from_slice(&COMMITTABLE_COLLECTOR_MAGIC_NUMBER.to_be_bytes());
        out.extend_from_slice(&body);
        Ok(out)
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> std::io::Result<CommittableCollector> {
        if version != COMMITTABLE_COLLECTOR_VERSION {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Unrecognized version or corrupt state: {version}"),
            ));
        }
        if bytes.len() < 4 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "corrupt committable collector: missing magic number",
            ));
        }
        let (magic, body) = bytes.split_at(4);
        let magic = i32::from_be_bytes([magic[0], magic[1], magic[2], magic[3]]);
        if magic != COMMITTABLE_COLLECTOR_MAGIC_NUMBER {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Corrupt data: Unexpected magic number {magic:08X}"),
            ));
        }
        let mut body = body;
        let checkpoints: Vec<CheckpointEntry> =
            read_versioned_list(&CheckpointEntrySerializer, &mut body)?;
        if !body.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt committable collector: trailing collector bytes",
            ));
        }
        let mut collected = BTreeMap::new();
        for entry in checkpoints {
            collected.insert(entry.checkpoint_id, entry.state);
        }
        Ok(CommittableCollector {
            checkpoints: collected,
        })
    }
}

struct CheckpointEntry {
    checkpoint_id: u64,
    state: CheckpointCommittables,
}

struct CheckpointEntrySerializer;

impl SimpleVersionedSerializer<CheckpointEntry> for CheckpointEntrySerializer {
    fn version(&self) -> i32 {
        CHECKPOINT_VERSION
    }

    fn serialize(&self, entry: &CheckpointEntry) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        out.extend_from_slice(&entry.checkpoint_id.to_be_bytes());
        let number_of_subtasks = if entry.state.number_of_subtasks == 0 {
            entry.state.expected.len()
        } else {
            entry.state.number_of_subtasks
        };
        out.extend_from_slice(
            &i32::try_from(number_of_subtasks)
                .map_err(|_| std::io::Error::other("subtask count exceeds the i32 field"))?
                .to_be_bytes(),
        );

        let subtasks: Vec<SubtaskEntry> = entry
            .state
            .expected
            .iter()
            .map(|(subtask, expected)| SubtaskEntry {
                subtask: *subtask,
                expected: *expected,
                requests: entry
                    .state
                    .requests
                    .iter()
                    .filter(|stored| stored.subtask == *subtask)
                    .map(|stored| stored.request.clone())
                    .collect(),
            })
            .collect();
        let list = SimpleVersionedSerialization::write_version_and_serialize_list(
            &SubtaskEntrySerializer,
            &subtasks,
        )?;
        out.extend_from_slice(&list);
        Ok(out)
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> std::io::Result<CheckpointEntry> {
        if version != CHECKPOINT_VERSION {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Unrecognized checkpoint state version: {version}"),
            ));
        }
        let mut input = bytes;
        let checkpoint_id = read_u64(&mut input, "checkpoint id")?;
        let number_of_subtasks = read_i32(&mut input, "subtask count")?;
        let number_of_subtasks = usize::try_from(number_of_subtasks).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt committable collector: negative subtask count",
            )
        })?;
        let subtasks: Vec<SubtaskEntry> = read_versioned_list(&SubtaskEntrySerializer, &mut input)?;
        if !input.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt committable collector: trailing checkpoint bytes",
            ));
        }
        let mut expected = BTreeMap::new();
        let mut received = BTreeMap::new();
        let mut requests = Vec::new();
        for subtask in subtasks {
            if subtask.requests.len() > subtask.expected {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "corrupt committable collector: more requests than announced",
                ));
            }
            expected.insert(subtask.subtask, subtask.expected);
            if !subtask.requests.is_empty() {
                received.insert(subtask.subtask, subtask.requests.len());
            }
            requests.extend(subtask.requests.into_iter().map(|request| StoredRequest {
                subtask: subtask.subtask,
                request,
            }));
        }
        Ok(CheckpointEntry {
            checkpoint_id,
            state: CheckpointCommittables {
                number_of_subtasks,
                expected,
                received,
                requests,
            },
        })
    }
}

struct SubtaskEntry {
    subtask: usize,
    expected: usize,
    requests: Vec<CommitRequest>,
}

struct SubtaskEntrySerializer;

impl SimpleVersionedSerializer<SubtaskEntry> for SubtaskEntrySerializer {
    fn version(&self) -> i32 {
        SUBTASK_VERSION
    }

    fn serialize(&self, entry: &SubtaskEntry) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        out.extend_from_slice(
            &i32::try_from(entry.subtask)
                .map_err(|_| std::io::Error::other("subtask id exceeds the i32 field"))?
                .to_be_bytes(),
        );
        let list = SimpleVersionedSerialization::write_version_and_serialize_list(
            &RequestSerializer,
            &entry.requests,
        )?;
        out.extend_from_slice(&list);
        out.extend_from_slice(
            &i32::try_from(entry.expected)
                .map_err(|_| std::io::Error::other("committable count exceeds the i32 field"))?
                .to_be_bytes(),
        );
        let failed = entry
            .requests
            .iter()
            .filter(|request| request.state() == CommitState::Failed)
            .count();
        out.extend_from_slice(
            &i32::try_from(failed)
                .map_err(|_| std::io::Error::other("failed count exceeds the i32 field"))?
                .to_be_bytes(),
        );
        Ok(out)
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> std::io::Result<SubtaskEntry> {
        if version != SUBTASK_VERSION {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Unrecognized subtask state version: {version}"),
            ));
        }
        let mut input = bytes;
        let subtask = read_i32(&mut input, "subtask id")?;
        let subtask = usize::try_from(subtask).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt committable collector: negative subtask id",
            )
        })?;
        let requests: Vec<CommitRequest> = read_versioned_list(&RequestSerializer, &mut input)?;
        let expected = read_i32(&mut input, "committable count")?;
        let expected = usize::try_from(expected).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt committable collector: negative committable count",
            )
        })?;
        let failed = read_i32(&mut input, "failed count")?;
        if failed < 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt committable collector: negative failed count",
            ));
        }
        if !input.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt committable collector: trailing subtask bytes",
            ));
        }
        Ok(SubtaskEntry {
            subtask,
            expected,
            requests,
        })
    }
}

struct RequestSerializer;

impl SimpleVersionedSerializer<CommitRequest> for RequestSerializer {
    fn version(&self) -> i32 {
        REQUEST_VERSION
    }

    fn serialize(&self, request: &CommitRequest) -> std::io::Result<Vec<u8>> {
        if request.retries() > MAX_RESTORED_REQUEST_RETRIES {
            return Err(std::io::Error::other(format!(
                "request retry count {} exceeds {MAX_RESTORED_REQUEST_RETRIES}",
                request.retries()
            )));
        }
        let mut out = SimpleVersionedSerialization::write_version_and_serialize(
            &CommittableBytesSerializer,
            &request.committable().to_vec(),
        )?;
        out.extend_from_slice(&request.retries().to_be_bytes());
        out.extend_from_slice(&commit_state_ordinal(request.state()).to_be_bytes());
        Ok(out)
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> std::io::Result<CommitRequest> {
        if version != REQUEST_VERSION {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Unrecognized request state version: {version}"),
            ));
        }
        let mut input = bytes;
        let committable = read_versioned_committable(&mut input, "request committable")?;
        let retries = read_u32(&mut input, "request retries")?;
        if retries > MAX_RESTORED_REQUEST_RETRIES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "corrupt committable collector: request retry count {retries} exceeds {MAX_RESTORED_REQUEST_RETRIES}"
                ),
            ));
        }
        let state = read_i32(&mut input, "request state")?;
        let state = commit_state_from_ordinal(state)?;
        if !input.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt committable collector: trailing request bytes",
            ));
        }
        let mut request = CommitRequest::new(committable);
        for _ in 0..retries {
            request.retry_later();
        }
        match state {
            CommitState::Received => request.select_for_attempt(),
            CommitState::Retry => {}
            CommitState::Committed => request.signal_already_committed(),
            CommitState::Failed => request.signal_failed_with_known_reason(),
        }
        Ok(request)
    }
}

struct CommittableBytesSerializer;

impl SimpleVersionedSerializer<Vec<u8>> for CommittableBytesSerializer {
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
                format!("Unrecognized committable state version: {version}"),
            ));
        }
        Ok(bytes.to_vec())
    }
}

fn commit_state_ordinal(state: CommitState) -> i32 {
    match state {
        CommitState::Received => 0,
        CommitState::Retry => 1,
        CommitState::Failed => 2,
        CommitState::Committed => 3,
    }
}

fn commit_state_from_ordinal(ordinal: i32) -> std::io::Result<CommitState> {
    match ordinal {
        0 => Ok(CommitState::Received),
        1 => Ok(CommitState::Retry),
        2 => Ok(CommitState::Failed),
        3 => Ok(CommitState::Committed),
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("corrupt committable collector: invalid request state {ordinal}"),
        )),
    }
}

fn read_versioned_list<T>(
    serializer: &dyn SimpleVersionedSerializer<T>,
    input: &mut &[u8],
) -> std::io::Result<Vec<T>> {
    let version = read_i32(input, "list version")?;
    let count = read_i32(input, "list count")?;
    let count = usize::try_from(count).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "corrupt committable collector: negative list count",
        )
    })?;
    if count > input.len() / 4 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "corrupt committable collector: list count exceeds remaining input",
        ));
    }
    let mut data = Vec::new();
    for _ in 0..count {
        let length = read_i32(input, "datum length")?;
        let length = usize::try_from(length).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt committable collector: negative datum length",
            )
        })?;
        if input.len() < length {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "corrupt committable collector: truncated datum",
            ));
        }
        let (datum, rest) = input.split_at(length);
        *input = rest;
        data.push(serializer.deserialize(version, datum)?);
    }
    Ok(data)
}

fn read_i32(input: &mut &[u8], field: &str) -> std::io::Result<i32> {
    if input.len() < 4 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("corrupt committable collector: missing {field}"),
        ));
    }
    let (head, rest) = input.split_at(4);
    *input = rest;
    Ok(i32::from_be_bytes([head[0], head[1], head[2], head[3]]))
}

fn read_u32(input: &mut &[u8], field: &str) -> std::io::Result<u32> {
    let value = read_i32(input, field)?;
    u32::try_from(value).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("corrupt committable collector: negative {field}"),
        )
    })
}

fn read_u64(input: &mut &[u8], field: &str) -> std::io::Result<u64> {
    if input.len() < 8 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("corrupt committable collector: missing {field}"),
        ));
    }
    let (head, rest) = input.split_at(8);
    *input = rest;
    Ok(u64::from_be_bytes([
        head[0], head[1], head[2], head[3], head[4], head[5], head[6], head[7],
    ]))
}

fn read_versioned_committable(input: &mut &[u8], field: &str) -> std::io::Result<Vec<u8>> {
    let version = read_i32(input, &format!("{field} version"))?;
    if version != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Unrecognized committable state version: {version}"),
        ));
    }
    let length = read_i32(input, &format!("{field} length"))?;
    let length = usize::try_from(length).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("corrupt committable collector: negative {field} length"),
        )
    })?;
    if input.len() < length {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("corrupt committable collector: truncated {field}"),
        ));
    }
    let (message, rest) = input.split_at(length);
    *input = rest;
    Ok(message.to_vec())
}
