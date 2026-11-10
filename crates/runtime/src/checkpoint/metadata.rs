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
// Modified for Koral from flink-runtime checkpoint/Checkpoints.java,
// checkpoint/metadata/{MetadataV2V3SerializerBase,MetadataV3Serializer,
// CheckpointMetadata}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Checkpoint `_metadata` serialization: the header, the body Flink's
//! `MetadataV3Serializer` writes, (a Koral addition) checkpoint
//! properties, pointer resolution, and `load_and_validate_checkpoint`
//! (Flink `Checkpoints.loadAndValidateCheckpoint`): mapping the loaded
//! operator states onto a job's execution graph and validating them.
//!
//! In scope: checkpoint id, operator states (operator id, parallelism,
//! coordinator state, subtask states), each subtask's managed operator
//! state handle, and the stream state handles this port has
//! (`ByteStreamStateHandle`, `FileStateHandle`, `RelativeFileStateHandle`).
//! Master states, raw operator state, keyed state, channel state, file
//! merging and changelog state are deferred with those features: their
//! slots are always written in their empty/null form, and reading anything
//! else is a rejected error, the same rule this port uses for every other
//! deferred feature's wire format.
//!
//! There are no Java `TypeSerializerSnapshot`s. Checkpoint properties have
//! no Flink `_metadata` encoding at the pinned version (the real
//! `MetadataV3Serializer` never reads or writes them; a later Flink version,
//! `MetadataV4Serializer`, adds them with Java object serialization). Koral
//! writes them as explicit fields instead, in a presence-flagged section
//! appended after the operator states, in the same position Flink's V4
//! appends them.
//!
//! A string is Java's `DataOutputStream.writeUTF` encoding: a big-endian `u16`
//! byte length followed by modified UTF-8 (NUL as two bytes, a supplementary
//! character as a six-byte surrogate pair). A string whose modified encoding
//! exceeds 65535 bytes, or whose bytes are malformed, is an error, and so is
//! an unpaired surrogate, which a Rust `String` cannot hold.
//!
//! Every count, length and offset read from the input is validated before
//! use: a byte blob is read bounded by bytes actually available (`Read::take`),
//! never preallocated from its declared length, and every arithmetic
//! combination on a decoded value is checked. This file decodes checkpoint
//! metadata read back from disk, so corrupt or hostile bytes must produce a
//! clean `Err`, never a panic.

use crate::checkpoint::completed::CompletedCheckpoint;
use crate::checkpoint::operator_state::{OperatorState, OperatorSubtaskState};
use crate::checkpoint::plan::CheckpointJobVertex;
use crate::checkpoint::value::{CheckpointProperties, CheckpointType};
use crate::coordination::JobId;
use crate::core::fs::{LocalFileSystem, StdFileSystem};
use crate::jobgraph::OperatorId;
use crate::state::filesystem::resolve_checkpoint_pointer;
use crate::state::storage::{
    ByteStreamStateHandle, CompletedCheckpointStorageLocation, OperatorStateDistributionMode,
    OperatorStateMetaInfo, OperatorStatePartitions, OperatorStreamStateHandle, StreamStateHandle,
};
use crate::state::{FileStateHandle, RelativeFileStateHandle};
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Flink's `Checkpoints.HEADER_MAGIC_NUMBER`.
pub const HEADER_MAGIC_NUMBER: u32 = 0x4960_672d;

/// Flink's `MetadataV3Serializer.VERSION`, the only version this port writes and
/// reads; the other versions Flink registers (1, 2, 4, 5 and 6) are rejected.
pub const METADATA_FORMAT_VERSION: u32 = 3;

const NULL_HANDLE: u8 = 0;
const BYTE_STREAM_STATE_HANDLE: u8 = 1;
const FILE_STREAM_STATE_HANDLE: u8 = 2;
const RELATIVE_STREAM_STATE_HANDLE: u8 = 6;
const PARTITIONABLE_OPERATOR_STATE_HANDLE: u8 = 4;

/// Flink `CheckpointMetadata`, reduced to the checkpoint id, the operator
/// states and (a Koral addition) the checkpoint properties. Master states
/// are deferred, so there is no field for them: a backend always writes
/// zero of them and rejects a nonzero count on read.
#[derive(Clone, Debug)]
pub struct CheckpointMetadata {
    checkpoint_id: i64,
    operator_states: Vec<OperatorState>,
    properties: Option<CheckpointProperties>,
}

impl CheckpointMetadata {
    pub fn new(checkpoint_id: i64, operator_states: Vec<OperatorState>) -> Self {
        Self {
            checkpoint_id,
            operator_states,
            properties: None,
        }
    }

    /// Flink's `CheckpointMetadata.withProperties`.
    pub fn with_properties(mut self, properties: CheckpointProperties) -> Self {
        self.properties = Some(properties);
        self
    }

    /// Flink's `getCheckpointId`.
    pub const fn checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    /// Flink's `getOperatorStates`.
    pub fn operator_states(&self) -> &[OperatorState] {
        &self.operator_states
    }

    /// Flink's `getCheckpointProperties`.
    pub fn checkpoint_properties(&self) -> Option<CheckpointProperties> {
        self.properties
    }
}

/// Flink `MetadataV2V3SerializerBase.SerializationContext`: the exclusive
/// checkpoint directory a `RelativeFileStateHandle` is encoded relative to,
/// if any. `None` means every relative handle is written relative
/// unconditionally (Flink's `withoutExclusiveDir`); `Some` means only a
/// handle whose file actually lives in that directory keeps the relative
/// encoding, with every other handle (even a `RelativeFileStateHandle`)
/// falling back to an absolute `FileStateHandle`-shaped encoding.
pub type SerializationContext<'a> = Option<&'a Path>;

/// Flink `MetadataV2V3SerializerBase.DeserializationContext`: the local
/// file system a `FileStateHandle`/`RelativeFileStateHandle` is opened
/// through, and the exclusive checkpoint directory a relative handle
/// resolves against (`None` rejects a relative handle, matching Flink's own
/// `IOException` when no context is available).
pub struct DeserializationContext {
    file_system: Arc<dyn LocalFileSystem>,
    exclusive_dir: Option<PathBuf>,
}

impl DeserializationContext {
    pub fn new(file_system: Arc<dyn LocalFileSystem>, exclusive_dir: Option<PathBuf>) -> Self {
        Self {
            file_system,
            exclusive_dir,
        }
    }
}

// ----------------------------------------------------------------------------
//  Writing
// ----------------------------------------------------------------------------

/// Flink `Checkpoints.storeCheckpointMetadata`: writes the header followed
/// by the body.
pub fn store_checkpoint_metadata<W: Write>(
    metadata: &CheckpointMetadata,
    out: &mut W,
    exclusive_dir: SerializationContext<'_>,
) -> io::Result<()> {
    out.write_all(&HEADER_MAGIC_NUMBER.to_be_bytes())?;
    out.write_all(&METADATA_FORMAT_VERSION.to_be_bytes())?;
    serialize_metadata(metadata, out, exclusive_dir)
}

fn serialize_metadata<W: Write>(
    metadata: &CheckpointMetadata,
    out: &mut W,
    exclusive_dir: SerializationContext<'_>,
) -> io::Result<()> {
    out.write_all(&metadata.checkpoint_id.to_be_bytes())?;
    out.write_all(&0i32.to_be_bytes())?; // master state count: always 0, deferred.
    push_i32_len(out, metadata.operator_states.len(), "operator state count")?;
    for operator_state in &metadata.operator_states {
        serialize_operator_state(operator_state, out, exclusive_dir)?;
    }
    serialize_properties(metadata.properties, out)
}

fn serialize_operator_state<W: Write>(
    operator_state: &OperatorState,
    out: &mut W,
    exclusive_dir: SerializationContext<'_>,
) -> io::Result<()> {
    out.write_all(&operator_state.operator_id().lower_part().to_be_bytes())?;
    out.write_all(&operator_state.operator_id().upper_part().to_be_bytes())?;
    out.write_all(
        &i32::try_from(operator_state.parallelism())
            .map_err(|_| io::Error::other("operator state parallelism exceeds the i32 field"))?
            .to_be_bytes(),
    )?;
    out.write_all(&operator_state.max_parallelism().to_be_bytes())?;

    let coordinator_handle = operator_state
        .coordinator_state()
        .map(|handle| handle.as_ref() as &dyn StreamStateHandle);
    serialize_stream_state_handle(coordinator_handle, out, exclusive_dir)?;

    if operator_state.is_fully_finished() {
        out.write_all(&(-1i32).to_be_bytes())?;
        return Ok(());
    }

    push_i32_len(
        out,
        operator_state.subtask_states().len(),
        "subtask state count",
    )?;
    for (&index, subtask_state) in operator_state.subtask_states() {
        let signed_index = if subtask_state.is_finished() {
            i32::try_from(index)
                .ok()
                .and_then(|index| index.checked_add(1))
                .and_then(i32::checked_neg)
                .ok_or_else(|| io::Error::other("subtask index exceeds the i32 field"))?
        } else {
            i32::try_from(index)
                .map_err(|_| io::Error::other("subtask index exceeds the i32 field"))?
        };
        out.write_all(&signed_index.to_be_bytes())?;
        if !subtask_state.is_finished() {
            serialize_subtask_state(subtask_state, out, exclusive_dir)?;
        }
    }
    Ok(())
}

fn serialize_subtask_state<W: Write>(
    subtask_state: &OperatorSubtaskState,
    out: &mut W,
    exclusive_dir: SerializationContext<'_>,
) -> io::Result<()> {
    serialize_operator_state_handle(subtask_state.managed_operator_state(), out, exclusive_dir)?;
    out.write_all(&0i32.to_be_bytes())?; // raw operator state: always absent, deferred.
    out.write_all(&[NULL_HANDLE])?; // managed keyed state: always absent, deferred.
    out.write_all(&[NULL_HANDLE])?; // raw keyed state: always absent, deferred.
    out.write_all(&0i32.to_be_bytes())?; // input channel state: always empty, deferred.
    out.write_all(&0i32.to_be_bytes())?; // result subpartition state: always empty, deferred.
    Ok(())
}

fn serialize_operator_state_handle<W: Write>(
    handle: Option<&Arc<OperatorStreamStateHandle>>,
    out: &mut W,
    exclusive_dir: SerializationContext<'_>,
) -> io::Result<()> {
    let Some(handle) = handle else {
        out.write_all(&0i32.to_be_bytes())?; // singleton presence: absent.
        return Ok(());
    };
    out.write_all(&1i32.to_be_bytes())?; // singleton presence: present.
    out.write_all(&[PARTITIONABLE_OPERATOR_STATE_HANDLE])?;
    let partitions = handle.state_name_to_partition_offsets();
    push_i32_len(out, partitions.len(), "operator state partition count")?;
    for (name, meta) in partitions.iter() {
        push_string(out, name)?;
        out.write_all(&[meta.distribution_mode() as u8])?;
        push_i32_len(out, meta.offsets().len(), "operator state offset count")?;
        for offset in meta.offsets() {
            out.write_all(&offset.to_be_bytes())?;
        }
    }
    serialize_stream_state_handle(
        Some(handle.delegate_state_handle().as_ref()),
        out,
        exclusive_dir,
    )
}

/// Flink `MetadataV2V3SerializerBase.serializeStreamStateHandle`, reduced to
/// the handle kinds this port has.
fn serialize_stream_state_handle<W: Write>(
    handle: Option<&dyn StreamStateHandle>,
    out: &mut W,
    exclusive_dir: SerializationContext<'_>,
) -> io::Result<()> {
    let Some(handle) = handle else {
        out.write_all(&[NULL_HANDLE])?;
        return Ok(());
    };
    if let Some(relative) = handle.as_any().downcast_ref::<RelativeFileStateHandle>() {
        let keeps_relative_encoding = match exclusive_dir {
            None => true,
            Some(dir) => dir.join(relative.relative_path()) == relative.file_path(),
        };
        if keeps_relative_encoding {
            out.write_all(&[RELATIVE_STREAM_STATE_HANDLE])?;
            push_string(out, relative.relative_path())?;
            out.write_all(&relative.state_size().to_be_bytes())?;
            return Ok(());
        }
        out.write_all(&[FILE_STREAM_STATE_HANDLE])?;
        out.write_all(&relative.state_size().to_be_bytes())?;
        push_string(out, path_to_utf8(relative.file_path())?)?;
        return Ok(());
    }
    if let Some(file) = handle.as_any().downcast_ref::<FileStateHandle>() {
        out.write_all(&[FILE_STREAM_STATE_HANDLE])?;
        out.write_all(&file.state_size().to_be_bytes())?;
        push_string(out, path_to_utf8(file.file_path())?)?;
        return Ok(());
    }
    if let Some(byte_handle) = handle.as_any().downcast_ref::<ByteStreamStateHandle>() {
        out.write_all(&[BYTE_STREAM_STATE_HANDLE])?;
        push_string(out, byte_handle.handle_name())?;
        push_i32_len(
            out,
            byte_handle.data().len(),
            "byte stream state handle data length",
        )?;
        out.write_all(byte_handle.data())?;
        return Ok(());
    }
    Err(io::Error::other("unknown StreamStateHandle implementation"))
}

fn serialize_properties<W: Write>(
    properties: Option<CheckpointProperties>,
    out: &mut W,
) -> io::Result<()> {
    let Some(properties) = properties else {
        out.write_all(&[0])?;
        return Ok(());
    };
    out.write_all(&[1])?;
    out.write_all(&[u8::from(properties.force_checkpoint())])?;
    let checkpoint_type = if properties.checkpoint_type() == CheckpointType::CHECKPOINT {
        0u8
    } else if properties.checkpoint_type() == CheckpointType::FULL_CHECKPOINT {
        1u8
    } else {
        2u8
    };
    out.write_all(&[checkpoint_type])?;
    out.write_all(&[u8::from(properties.discard_on_subsumed())])?;
    out.write_all(&[u8::from(properties.discard_on_job_finished())])?;
    out.write_all(&[u8::from(properties.discard_on_job_cancelled())])?;
    out.write_all(&[u8::from(properties.discard_on_job_failed())])?;
    out.write_all(&[u8::from(properties.discard_on_job_suspended())])?;
    out.write_all(&[u8::from(properties.is_unclaimed())])
}

// ----------------------------------------------------------------------------
//  Reading
// ----------------------------------------------------------------------------

/// Flink `Checkpoints.loadCheckpointMetadata`: reads the header, rejects an
/// unexpected magic number or format version, then reads the body.
pub fn load_checkpoint_metadata<R: Read>(
    input: &mut R,
    context: &DeserializationContext,
) -> io::Result<CheckpointMetadata> {
    let magic_number = read_u32(input, "magic number")?;
    if magic_number != HEADER_MAGIC_NUMBER {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Unexpected magic number. This can have multiple reasons: \
             (1) You are trying to load a Flink 1.0 savepoint, which is not supported by this \
             version of Flink. (2) The file you were pointing to is not a savepoint at all. \
             (3) The savepoint file has been corrupted.",
        ));
    }
    let version = read_u32(input, "format version")?;
    if version != METADATA_FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            if (1..=6).contains(&version) {
                format!(
                    "Checkpoint metadata version {version} is known to Flink but not read by this port; only version {METADATA_FORMAT_VERSION} is supported"
                )
            } else {
                format!("Unrecognized checkpoint version number: {version}")
            },
        ));
    }
    deserialize_metadata(input, context)
}

fn deserialize_metadata<R: Read>(
    input: &mut R,
    context: &DeserializationContext,
) -> io::Result<CheckpointMetadata> {
    let checkpoint_id = read_i64(input, "checkpoint id")?;
    if checkpoint_id < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid checkpoint ID: {checkpoint_id}"),
        ));
    }

    let master_state_count = read_i32(input, "master state count")?;
    if master_state_count < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid number of master states: {master_state_count}"),
        ));
    }
    if master_state_count > 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "master states are not supported",
        ));
    }

    let operator_state_count = read_bounded_count(input, "operator state count")?;
    let mut operator_states = Vec::new();
    for _ in 0..operator_state_count {
        operator_states.push(deserialize_operator_state(input, context)?);
    }

    let metadata = CheckpointMetadata::new(checkpoint_id, operator_states);
    match deserialize_properties(input)? {
        Some(properties) => Ok(metadata.with_properties(properties)),
        None => Ok(metadata),
    }
}

fn deserialize_operator_state<R: Read>(
    input: &mut R,
    context: &DeserializationContext,
) -> io::Result<OperatorState> {
    let lower_part = read_i64(input, "operator id lower part")?;
    let upper_part = read_i64(input, "operator id upper part")?;
    let operator_id = OperatorId::from_parts(lower_part, upper_part);

    let parallelism_raw = read_i32(input, "operator state parallelism")?;
    let parallelism = usize::try_from(parallelism_raw).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("corrupt checkpoint metadata: negative parallelism {parallelism_raw}"),
        )
    })?;
    let max_parallelism = read_i32(input, "operator state max parallelism")?;
    if i64::try_from(parallelism).unwrap_or(i64::MAX) > i64::from(max_parallelism) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Parallelism {parallelism} is not smaller or equal to max parallelism {max_parallelism}."
            ),
        ));
    }

    let coordinator_state = deserialize_coordinator_state(input)?;

    let subtask_state_count = read_i32(input, "subtask state count")?;
    if subtask_state_count < 0 {
        if coordinator_state.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt checkpoint metadata: a fully finished operator state has coordinator state",
            ));
        }
        return Ok(OperatorState::new_fully_finished(
            operator_id,
            parallelism,
            max_parallelism,
        ));
    }

    let mut operator_state = OperatorState::new(operator_id, parallelism, max_parallelism);
    operator_state
        .set_coordinator_state(coordinator_state)
        .expect("a freshly constructed operator state is never fully finished");

    for _ in 0..subtask_state_count {
        let stored_index = read_i32(input, "subtask index")?;
        let (subtask_index, is_finished) = if stored_index < 0 {
            let index = stored_index
                .checked_neg()
                .and_then(|value| value.checked_sub(1))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "corrupt checkpoint metadata: subtask index overflows while decoding",
                    )
                })?;
            (index, true)
        } else {
            (stored_index, false)
        };
        let subtask_index = usize::try_from(subtask_index).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("corrupt checkpoint metadata: invalid subtask index {subtask_index}"),
            )
        })?;
        if subtask_index >= parallelism {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "corrupt checkpoint metadata: subtask index {subtask_index} exceeds parallelism {parallelism}"
                ),
            ));
        }

        let subtask_state = if is_finished {
            OperatorSubtaskState::finished()
        } else {
            deserialize_subtask_state(input, context)?
        };
        operator_state
            .put_state(subtask_index, subtask_state)
            .expect("a freshly constructed operator state is never fully finished");
    }

    Ok(operator_state)
}

fn deserialize_subtask_state<R: Read>(
    input: &mut R,
    context: &DeserializationContext,
) -> io::Result<OperatorSubtaskState> {
    let managed_operator_state = deserialize_operator_state_handle(input, context)?;

    let raw_operator_state_presence = read_i32(input, "raw operator state presence")?;
    if raw_operator_state_presence != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raw operator state is not supported",
        ));
    }
    let managed_keyed_state_type = read_u8(input, "managed keyed state type")?;
    if managed_keyed_state_type != NULL_HANDLE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "keyed state is not supported",
        ));
    }
    let raw_keyed_state_type = read_u8(input, "raw keyed state type")?;
    if raw_keyed_state_type != NULL_HANDLE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "keyed state is not supported",
        ));
    }
    let input_channel_state_count = read_i32(input, "input channel state count")?;
    if input_channel_state_count != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "channel state is not supported",
        ));
    }
    let result_subpartition_state_count = read_i32(input, "result subpartition state count")?;
    if result_subpartition_state_count != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "channel state is not supported",
        ));
    }

    Ok(OperatorSubtaskState::new(managed_operator_state))
}

fn deserialize_operator_state_handle<R: Read>(
    input: &mut R,
    context: &DeserializationContext,
) -> io::Result<Option<Arc<OperatorStreamStateHandle>>> {
    // Flink's `dis.readInt() != 0`: any nonzero value means the state is present.
    let presence = read_i32(input, "managed operator state presence")?;
    if presence == 0 {
        return Ok(None);
    }

    let type_byte = read_u8(input, "operator state handle type")?;
    if type_byte != PARTITIONABLE_OPERATOR_STATE_HANDLE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported operator state handle type {type_byte}"),
        ));
    }

    let partition_count = read_bounded_count(input, "operator state partition count")?;
    // Collected into a plain `Vec` and only turned into an `OperatorStatePartitions`
    // once, at the end (`from_entries`): `OperatorStatePartitions::insert` scans
    // its whole list per call, which is fine for the handful of names a real
    // snapshot ever registers, but `partition_count` is untrusted here, and
    // calling `insert` once per decoded entry would make a hostile file's
    // decode quadratic in its own declared (and otherwise unbounded) count.
    let mut entries = Vec::new();
    for _ in 0..partition_count {
        let name = read_string(input, "operator state partition name")?;
        let mode_byte = read_u8(input, "operator state partition mode")?;
        let mode = match mode_byte {
            0 => OperatorStateDistributionMode::SplitDistribute,
            1 => OperatorStateDistributionMode::Union,
            2 => OperatorStateDistributionMode::Broadcast,
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown operator state distribution mode {other}"),
                ));
            }
        };
        let offset_count = read_bounded_count(input, "operator state offset count")?;
        let mut offsets = Vec::new();
        for _ in 0..offset_count {
            offsets.push(read_i64(input, "operator state offset")?);
        }
        entries.push((name, OperatorStateMetaInfo::new(offsets, mode)));
    }
    let partitions = OperatorStatePartitions::from_entries(entries);

    let delegate = deserialize_stream_state_handle(input, context)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt checkpoint metadata: an operator state handle has no delegate stream handle",
        )
    })?;
    Ok(Some(Arc::new(OperatorStreamStateHandle::new(
        partitions, delegate,
    ))))
}

/// Flink `MetadataV2V3SerializerBase.deserializeAndCheckByteStreamStateHandle`:
/// coordinator state is always either absent or a `ByteStreamStateHandle`
/// (Koral's own `OperatorState::coordinator_state` field has no other
/// type), so this reads only those two cases directly rather than going
/// through the general dispatcher and downcasting an `Arc<dyn ..>` back
/// down, which `Arc` cannot do without the handle already being boxed as
/// `Arc<dyn Any>`.
fn deserialize_coordinator_state<R: Read>(
    input: &mut R,
) -> io::Result<Option<Arc<ByteStreamStateHandle>>> {
    let type_byte = read_u8(input, "coordinator state handle type")?;
    match type_byte {
        NULL_HANDLE => Ok(None),
        BYTE_STREAM_STATE_HANDLE => {
            let handle_name = read_string(input, "coordinator state handle name")?;
            let data = read_bounded_bytes_i32(input, "coordinator state handle data")?;
            Ok(Some(Arc::new(ByteStreamStateHandle::new(
                handle_name,
                data,
            ))))
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected a byte stream state handle for coordinator state, found type {other}"
            ),
        )),
    }
}

fn deserialize_stream_state_handle<R: Read>(
    input: &mut R,
    context: &DeserializationContext,
) -> io::Result<Option<Arc<dyn StreamStateHandle>>> {
    let type_byte = read_u8(input, "stream state handle type")?;
    match type_byte {
        NULL_HANDLE => Ok(None),
        BYTE_STREAM_STATE_HANDLE => {
            let handle_name = read_string(input, "byte stream state handle name")?;
            let data = read_bounded_bytes_i32(input, "byte stream state handle data")?;
            Ok(Some(Arc::new(ByteStreamStateHandle::new(
                handle_name,
                data,
            ))))
        }
        FILE_STREAM_STATE_HANDLE => {
            let size = read_i64(input, "file state handle size")?;
            if size < -1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("corrupt checkpoint metadata: invalid file state handle size {size}"),
                ));
            }
            let path = read_string(input, "file state handle path")?;
            Ok(Some(Arc::new(FileStateHandle::new(
                Arc::clone(&context.file_system),
                PathBuf::from(path),
                size,
            ))))
        }
        RELATIVE_STREAM_STATE_HANDLE => {
            let relative_path = read_string(input, "relative file state handle path")?;
            let size = read_i64(input, "relative file state handle size")?;
            if size < -1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "corrupt checkpoint metadata: invalid relative file state handle size {size}"
                    ),
                ));
            }
            if !relative_path_stays_within_its_directory(&relative_path) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "corrupt checkpoint metadata: relative file state handle path '{relative_path}' is absolute or escapes its exclusive directory"
                    ),
                ));
            }
            let Some(exclusive_dir) = context.exclusive_dir.as_deref() else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "cannot deserialize a relative file state handle without an exclusive checkpoint directory to make it relative to",
                ));
            };
            let absolute_path = exclusive_dir.join(&relative_path);
            Ok(Some(Arc::new(RelativeFileStateHandle::new(
                Arc::clone(&context.file_system),
                absolute_path,
                relative_path,
                size,
            ))))
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown implementation of StreamStateHandle, code: {other}"),
        )),
    }
}

fn deserialize_properties<R: Read>(input: &mut R) -> io::Result<Option<CheckpointProperties>> {
    let presence = read_u8(input, "checkpoint properties presence")?;
    if presence == 0 {
        return Ok(None);
    }
    let forced = read_bool(input, "checkpoint properties forced")?;
    let checkpoint_type = match read_u8(input, "checkpoint properties type")? {
        0 => CheckpointType::CHECKPOINT,
        1 => CheckpointType::FULL_CHECKPOINT,
        2 => CheckpointType::SAVEPOINT,
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown checkpoint type {other}"),
            ));
        }
    };
    let discard_subsumed = read_bool(input, "checkpoint properties discard-on-subsumed")?;
    let discard_finished = read_bool(input, "checkpoint properties discard-on-finished")?;
    let discard_cancelled = read_bool(input, "checkpoint properties discard-on-cancelled")?;
    let discard_failed = read_bool(input, "checkpoint properties discard-on-failed")?;
    let discard_suspended = read_bool(input, "checkpoint properties discard-on-suspended")?;
    let unclaimed = read_bool(input, "checkpoint properties unclaimed")?;
    Ok(Some(CheckpointProperties::new(
        forced,
        checkpoint_type,
        discard_subsumed,
        discard_finished,
        discard_cancelled,
        discard_failed,
        discard_suspended,
        unclaimed,
    )))
}

/// A `RelativeFileStateHandle`'s relative path is joined onto the
/// checkpoint's exclusive directory (`exclusive_dir.join(relative_path)`)
/// to get the real file to open; `PathBuf::join` with an absolute
/// `relative_path` discards `exclusive_dir` entirely and a `relative_path`
/// containing a `..` component walks back out of it, either of which lets
/// a hostile or corrupt `_metadata` file name a file anywhere on the
/// filesystem rather than one actually inside the checkpoint directory
/// (`/etc/passwd`, `../../etc/passwd`). Rejected: an absolute path, any
/// path containing a parent-directory (`..`) component, and (on platforms
/// where it is meaningful) a path with a drive/root prefix component. An
/// empty string joins to `exclusive_dir` itself and is accepted, matching
/// `PathBuf::join`'s own handling of an empty relative path.
fn relative_path_stays_within_its_directory(relative_path: &str) -> bool {
    let path = Path::new(relative_path);
    if path.is_absolute() {
        return false;
    }
    !path.components().any(|component| {
        matches!(
            component,
            std::path::Component::ParentDir | std::path::Component::Prefix(_)
        )
    })
}

// ----------------------------------------------------------------------------
//  Pointer resolution
// ----------------------------------------------------------------------------

/// The failure of [`resolve_checkpoint_exclusive_dir`]: Flink's
/// `IOException("Could not parse external pointer as state base path", e)`.
#[derive(Debug)]
struct ExclusiveDirError {
    cause: io::Error,
}

impl std::fmt::Display for ExclusiveDirError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Could not parse external pointer as state base path")
    }
}

impl std::error::Error for ExclusiveDirError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

/// Flink `DeserializationContext.createExclusiveDirPath`: the exclusive checkpoint
/// directory of `pointer`, resolved with
/// `AbstractFsCheckpointStorageAccess.resolveCheckpointPointer` against the local file
/// system. A checkpoint directory, its `_metadata` file, a bare path and a `file:` path
/// are accepted; a failure carries the resolver's error as its cause.
pub fn resolve_checkpoint_exclusive_dir(pointer: &str) -> io::Result<PathBuf> {
    resolve_checkpoint_pointer(Arc::new(StdFileSystem), pointer)
        .map(|location| location.exclusive_checkpoint_dir().to_path_buf())
        .map_err(|cause| io::Error::new(cause.kind(), ExclusiveDirError { cause }))
}

// ----------------------------------------------------------------------------
//  Loading and validating a checkpoint
// ----------------------------------------------------------------------------

/// Flink `Checkpoints.loadAndValidateCheckpoint`: loads `_metadata` from
/// `location`, maps its operator states onto `tasks` by operator id, and
/// returns the resulting `CompletedCheckpoint`.
///
/// `tasks` is Flink's `Map<JobVertexID, ExecutionJobVertex>` reduced to a
/// slice: nothing here looks a vertex up by its id, only iterates every
/// vertex and its operator ids, so the map key serves no purpose, the same
/// simplification `restore::assign_states` already makes. A later vertex's
/// claim on an operator id silently overwrites an earlier one's, matching
/// `HashMap.put`.
///
/// A vertex with no deployed task attempts (`task_vertices()` empty)
/// cannot report a max parallelism to compare against; its operator
/// states are kept unvalidated, the same choice
/// `restore::check_parallelism_preconditions` makes for an empty vertex.
/// A mismatch is accepted when the vertex's `can_rescale_max_parallelism` allows the
/// recorded value (Flink's `canRescaleMaxParallelism`); the vertex adopts it later,
/// when the state is assigned.
///
/// Flink throws `IllegalStateException` for a max-parallelism mismatch and
/// for non-restored state; its one caller (`CheckpointCoordinator.
/// restoreSavepoint`) does not catch either, so both are a panic here with
/// Flink's exact message, the same judgment call `restore::assign_states`
/// and its `check_parallelism_preconditions` helper already make for the
/// identical exception type. These two panics fire only on a structural
/// mismatch between an already-decoded, valid `_metadata` file and the
/// job it is being restored into (a changed program, or a checkpoint
/// without `--allowNonRestoredState`), never on file corruption: a
/// corrupt or truncated file fails earlier, inside `load_checkpoint_metadata`,
/// as an `Err` this function propagates and never turns into a panic.
///
/// The classloader parameter Flink's version takes has no Rust
/// equivalent and is dropped, matching every other metadata function here.
pub fn load_and_validate_checkpoint(
    job_id: JobId,
    tasks: &[Arc<dyn CheckpointJobVertex>],
    location: Arc<dyn CompletedCheckpointStorageLocation>,
    allow_non_restored_state: bool,
    checkpoint_properties: CheckpointProperties,
) -> io::Result<CompletedCheckpoint> {
    let metadata_handle = location.metadata_handle();
    let checkpoint_pointer = location.external_pointer().to_owned();

    // Flink's `DeserializationContext` resolves the exclusive directory
    // from the external pointer lazily, only if a relative handle is
    // actually encountered, so a pointer this port cannot parse (for
    // example a test double's opaque pointer string) is harmless unless
    // the metadata actually needs it. `resolve_checkpoint_exclusive_dir`
    // is eager, so the same laziness is reproduced by discarding its
    // error here: a decode that never needs the exclusive directory still
    // succeeds, and one that does gets this port's existing "cannot
    // deserialize ... without an exclusive checkpoint directory" error.
    let exclusive_dir = resolve_checkpoint_exclusive_dir(&checkpoint_pointer).ok();
    let context = DeserializationContext::new(Arc::new(StdFileSystem), exclusive_dir);
    let mut input = metadata_handle.open_input_stream()?;
    let checkpoint_metadata = load_checkpoint_metadata(&mut input, &context)?;

    let mut operator_to_vertex: HashMap<OperatorId, &Arc<dyn CheckpointJobVertex>> = HashMap::new();
    for vertex in tasks {
        for pair in vertex.operator_ids() {
            operator_to_vertex.insert(pair.generated_operator_id(), vertex);
            if let Some(user_defined) = pair.user_defined_operator_id() {
                operator_to_vertex.insert(user_defined, vertex);
            }
        }
    }

    let mut operator_states = HashMap::new();
    for operator_state in checkpoint_metadata.operator_states() {
        let operator_id = operator_state.operator_id();
        match operator_to_vertex.get(&operator_id) {
            Some(vertex) => {
                let vertex_max_parallelism = vertex
                    .task_vertices()
                    .first()
                    .map(|task| task.max_parallelism());
                if let Some(vertex_max_parallelism) = vertex_max_parallelism
                    && vertex_max_parallelism != operator_state.max_parallelism()
                    && !vertex.can_rescale_max_parallelism(operator_state.max_parallelism())
                {
                    panic!(
                        "Failed to rollback to checkpoint/savepoint Checkpoint Metadata. Max parallelism mismatch between checkpoint/savepoint state and new program. Cannot map operator {operator_id} with max parallelism {} to new program with max parallelism {vertex_max_parallelism}. This indicates that the program has been changed in a non-compatible way after the checkpoint/savepoint.",
                        operator_state.max_parallelism()
                    );
                }
                operator_states.insert(operator_id, operator_state.clone());
            }
            None if allow_non_restored_state => {}
            None => {
                let has_state = operator_state.coordinator_state().is_some()
                    || operator_state.states().any(OperatorSubtaskState::has_state);
                if has_state {
                    panic!(
                        "Failed to rollback to checkpoint/savepoint {checkpoint_pointer}. Cannot map checkpoint/savepoint state for operator {operator_id} to the new program, because the operator is not available in the new program. If you want to allow to skip this, you can set the --allowNonRestoredState option on the CLI."
                    );
                }
            }
        }
    }

    Ok(CompletedCheckpoint::new_with_operator_states(
        job_id,
        checkpoint_metadata.checkpoint_id(),
        0,
        0,
        checkpoint_properties,
        checkpoint_metadata.checkpoint_properties(),
        location,
        Vec::new(),
        operator_states,
    ))
}

// ----------------------------------------------------------------------------
//  Low-level helpers
// ----------------------------------------------------------------------------

fn push_i32_len<W: Write>(out: &mut W, value: usize, field: &str) -> io::Result<()> {
    let value = i32::try_from(value).map_err(|_| {
        io::Error::other(format!("checkpoint metadata {field} exceeds the i32 field"))
    })?;
    out.write_all(&value.to_be_bytes())
}

/// `_metadata` strings are UTF-8 (see the module doc comment); a file path
/// that is not valid UTF-8 cannot be written without loss. `Path::display`
/// would silently replace invalid bytes rather than report the problem, so
/// this returns an `Err` at store time instead of writing a lossy path
/// that the loader could never actually open again.
fn path_to_utf8(path: &Path) -> io::Result<&str> {
    path.to_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "checkpoint metadata cannot encode non-UTF-8 path '{}'",
                path.display()
            ),
        )
    })
}

/// Java's `DataOutputStream.writeUTF`.
fn push_string<W: Write>(out: &mut W, value: &str) -> io::Result<()> {
    let mut encoded = Vec::with_capacity(value.len());
    for unit in value.encode_utf16() {
        match unit {
            0x0001..=0x007F => encoded.push(unit as u8),
            0x0800..=0xFFFF => {
                encoded.push(0xE0 | (unit >> 12) as u8);
                encoded.push(0x80 | ((unit >> 6) & 0x3F) as u8);
                encoded.push(0x80 | (unit & 0x3F) as u8);
            }
            _ => {
                encoded.push(0xC0 | ((unit >> 6) & 0x1F) as u8);
                encoded.push(0x80 | (unit & 0x3F) as u8);
            }
        }
    }
    let length = u16::try_from(encoded.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("encoded string too long: {} bytes", encoded.len()),
        )
    })?;
    out.write_all(&length.to_be_bytes())?;
    out.write_all(&encoded)
}

/// Java's `DataInputStream.readUTF` decoding of `bytes` (already bounded by the
/// length prefix), with the `UTFDataFormatException` texts and positions: the position
/// is the decoder's byte count, advanced past the lead byte of a two- or three-byte
/// sequence before the check.
fn decode_modified_utf8(bytes: &[u8]) -> io::Result<String> {
    let malformed = |message: String| io::Error::new(io::ErrorKind::InvalidData, message);
    let partial = || malformed("malformed input: partial character at end".to_owned());
    let mut units: Vec<u16> = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let lead = u16::from(bytes[at]);
        match lead >> 4 {
            0..=7 => {
                units.push(lead);
                at += 1;
            }
            12 | 13 => {
                if at + 2 > bytes.len() {
                    return Err(partial());
                }
                let next = u16::from(bytes[at + 1]);
                if next & 0xC0 != 0x80 {
                    return Err(malformed(format!("malformed input around byte {}", at + 2)));
                }
                units.push(((lead & 0x1F) << 6) | (next & 0x3F));
                at += 2;
            }
            14 => {
                if at + 3 > bytes.len() {
                    return Err(partial());
                }
                let (second, third) = (u16::from(bytes[at + 1]), u16::from(bytes[at + 2]));
                if second & 0xC0 != 0x80 || third & 0xC0 != 0x80 {
                    return Err(malformed(format!("malformed input around byte {}", at + 2)));
                }
                units.push(((lead & 0x0F) << 12) | ((second & 0x3F) << 6) | (third & 0x3F));
                at += 3;
            }
            _ => return Err(malformed(format!("malformed input around byte {at}"))),
        }
    }
    String::from_utf16(&units)
        .map_err(|_| malformed("an unpaired surrogate cannot be held in a Rust string".to_owned()))
}

fn read_u8<R: Read>(input: &mut R, field: &str) -> io::Result<u8> {
    let mut byte = [0u8; 1];
    input.read_exact(&mut byte).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field}"),
        )
    })?;
    Ok(byte[0])
}

fn read_bool<R: Read>(input: &mut R, field: &str) -> io::Result<bool> {
    Ok(read_u8(input, field)? != 0)
}

fn read_u32<R: Read>(input: &mut R, field: &str) -> io::Result<u32> {
    let mut bytes = [0u8; 4];
    input.read_exact(&mut bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field}"),
        )
    })?;
    Ok(u32::from_be_bytes(bytes))
}

fn read_i32<R: Read>(input: &mut R, field: &str) -> io::Result<i32> {
    let mut bytes = [0u8; 4];
    input.read_exact(&mut bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field}"),
        )
    })?;
    Ok(i32::from_be_bytes(bytes))
}

fn read_i64<R: Read>(input: &mut R, field: &str) -> io::Result<i64> {
    let mut bytes = [0u8; 8];
    input.read_exact(&mut bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field}"),
        )
    })?;
    Ok(i64::from_be_bytes(bytes))
}

/// Reads a count that must not be negative. The count itself is never used
/// to preallocate: callers loop `0..count`, growing storage only as each
/// element is actually, successfully read.
fn read_bounded_count<R: Read>(input: &mut R, field: &str) -> io::Result<i32> {
    let count = read_i32(input, field)?;
    if count < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("corrupt checkpoint metadata: negative {field} {count}"),
        ));
    }
    Ok(count)
}

fn read_string<R: Read>(input: &mut R, field: &str) -> io::Result<String> {
    let mut length_bytes = [0u8; 2];
    input.read_exact(&mut length_bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field} length"),
        )
    })?;
    let length = u16::from_be_bytes(length_bytes) as usize;
    let bytes = read_bounded_bytes(input, length, field)?;
    decode_modified_utf8(&bytes)
}

/// Reads a length-prefixed (`i32`, big-endian) byte blob without
/// preallocating from the declared length: growth is bounded by bytes
/// actually read from the stream (`Read::take`), and a declared length
/// longer than what the stream actually has is a clean `Err`, not an
/// oversized allocation.
fn read_bounded_bytes_i32<R: Read>(input: &mut R, field: &str) -> io::Result<Vec<u8>> {
    let length = read_i32(input, &format!("{field} length"))?;
    if length < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("corrupt checkpoint metadata: negative {field} length {length}"),
        ));
    }
    read_bounded_bytes(input, length as usize, field)
}

/// Reads exactly `length` bytes, bounded by bytes actually available (see
/// `read_bounded_bytes_i32`).
fn read_bounded_bytes<R: Read>(input: &mut R, length: usize, field: &str) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let read = input.take(length as u64).read_to_end(&mut bytes)?;
    if read != length {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field}"),
        ));
    }
    Ok(bytes)
}
