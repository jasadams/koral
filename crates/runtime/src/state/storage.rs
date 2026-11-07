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
// Modified for Koral from flink-runtime runtime/state/
// {CheckpointStorage,CheckpointStorageAccess,CheckpointStorageCoordinatorView,
// CheckpointStorageWorkerView,CheckpointStorageLocation,
// CompletedCheckpointStorageLocation,CheckpointStreamFactory,
// CheckpointStateOutputStream,CheckpointedStateScope,StreamStateHandle,
// OperatorStreamStateHandle,OperatorStateHandle,PhysicalStateHandleID}.java,
// state/memory/{MemoryBackendCheckpointStorageAccess,MemCheckpointStreamFactory,
// NonPersistentMetadataCheckpointStorageLocation,ByteStreamStateHandle}.java and
// state/storage/JobManagerCheckpointStorage.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's checkpoint storage interfaces, state handles and the in-memory
//! storage.
//!
//! Rust-forced simplifications:
//!
//! - The coordinator/worker interface split (`CheckpointStorageCoordinatorView`
//!   and `CheckpointStorageWorkerView`) is one `CheckpointStorageAccess` trait.
//! - Location references are not sent through barriers; tasks ask the access
//!   for a stream by checkpoint id, so `CheckpointStorageLocationReference` and
//!   the worker-view resolve-by-reference call are absent.
//! - File merging, task-owned WAL toolsets and savepoint locations are deferred.
//! - `CheckpointStateOutputStream` keeps only `write` and
//!   `close_and_get_handle`; the in-memory stream needs no sync/flush.
//! - Closing consumes the boxed stream (`self: Box<Self>`), so double-close and
//!   use-after-close are unrepresentable; dropping the stream is the only abort
//!   path. Flink's explicit "already closed" errors therefore do not exist.
//! - The maximum-state-size check runs at close, as Flink's memory stream does,
//!   and an empty stream returns `None` (Flink returns `null`).
//! - `StateInputStream::read` takes a whole destination buffer (`std::io::Read`),
//!   not Java's `(byte[] b, int off, int len)`; a caller slices the destination
//!   itself, so the explicit `IndexOutOfBoundsException` bounds checks on
//!   `off`/`len` are structurally impossible and are not ported.
//! - `StreamStateHandle::maybe_get_path` and `collect_size_stats` (and the
//!   `StateObjectSizeStatsCollector`/`StateObjectLocation` metrics toolset they
//!   feed) are deferred with the rest of the state-toolset/metrics surface; no
//!   handle in scope reports size-by-location statistics.

use crate::concurrent::CompletableFuture;
use crate::coordination::JobId;
use crate::core::fs::{LocalFileSystem, StdFileSystem};
use crate::core::metadata_output_stream::FsCheckpointMetadataOutputStream;
use crate::state::externalized_snapshot_location::{
    ExternalizedSnapshotLocation, SnapshotPath, StorageConfigError,
};
use crate::state::filesystem::{METADATA_FILE_NAME, resolve_checkpoint_pointer};
use crate::state::filesystem_checkpoint_storage::{
    checkpoint_directory_for_job, create_checkpoint_directory,
};
use koral_connector_api::config::{ReadableConfig, ReadableConfigOptions};
use std::any::Any;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Flink `PhysicalStateHandleID`: a unique identifier that allows physical
/// comparison between state handles. Different state objects representing
/// the same piece of data must have different IDs.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PhysicalStateHandleId(String);

impl PhysicalStateHandleId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PhysicalStateHandleId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Flink `FSDataInputStream`: a seekable readable stream over state bytes.
pub trait StateInputStream: io::Read + Send {
    /// Flink `FSDataInputStream.seek`: seeks to an absolute byte position.
    fn seek_to(&mut self, desired: i64) -> io::Result<()>;

    /// Flink `FSDataInputStream.getPos`.
    fn pos(&self) -> i64;
}

/// Flink's default in-memory state size (5 MiB).
pub const DEFAULT_MAX_STATE_SIZE: usize = 5 * 1024 * 1024;

/// Flink `CheckpointedStateScope`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointedStateScope {
    Exclusive,
    Shared,
}

/// Flink `StateObject`: an object that can release its state.
pub trait StateObject: Send + Sync {
    fn discard_state(&self) -> CompletableFuture<()>;
}

/// Flink `StreamStateHandle`.
pub trait StreamStateHandle: StateObject + fmt::Debug {
    /// Returns a stream that can be used to read back the data that was
    /// previously written to the stream.
    fn open_input_stream(&self) -> io::Result<Box<dyn StateInputStream>>;

    /// The content of this handle as bytes if it is already in memory.
    fn as_bytes_if_in_memory(&self) -> Option<&[u8]>;

    /// A unique identifier of this handle.
    fn stream_state_handle_id(&self) -> PhysicalStateHandleId;

    /// Flink's `maybeGetPath`: the path to an underlying file this handle
    /// represents, if any.
    fn maybe_get_path(&self) -> Option<&std::path::Path> {
        None
    }

    fn state_size(&self) -> i64;
    fn as_any(&self) -> &dyn Any;
}

/// Flink's `UUID.randomUUID().toString()`, used by
/// `MemoryCheckpointOutputStream.closeAndGetHandle` and
/// `NonPersistentMetadataCheckpointStorageLocation`'s metadata stream to name
/// each closed handle. Built from `getrandom`, the same random source
/// `AbstractId::new_random` uses, instead of pulling in `uuid`'s own `v4`/`rng`
/// feature and its separate `getrandom` major version (see docs/flink-port.md).
pub(crate) fn random_handle_name() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("the operating-system random source is available");
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// Flink `ByteStreamStateHandle`: an in-memory state handle. Like a filename,
/// every handle with the same `handle_name` must carry the exact same bytes.
pub struct ByteStreamStateHandle {
    handle_name: String,
    data: Arc<Vec<u8>>,
}

impl ByteStreamStateHandle {
    pub fn new(handle_name: impl Into<String>, data: Vec<u8>) -> Self {
        Self {
            handle_name: handle_name.into(),
            data: Arc::new(data),
        }
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    pub fn handle_name(&self) -> &str {
        &self.handle_name
    }
}

impl StateObject for ByteStreamStateHandle {
    fn discard_state(&self) -> CompletableFuture<()> {
        CompletableFuture::completed(())
    }
}

impl StreamStateHandle for ByteStreamStateHandle {
    fn open_input_stream(&self) -> io::Result<Box<dyn StateInputStream>> {
        Ok(Box::new(ByteStateHandleInputStream {
            data: Arc::clone(&self.data),
            index: 0,
        }))
    }

    fn as_bytes_if_in_memory(&self) -> Option<&[u8]> {
        Some(&self.data)
    }

    fn stream_state_handle_id(&self) -> PhysicalStateHandleId {
        PhysicalStateHandleId::new(self.handle_name.clone())
    }

    fn state_size(&self) -> i64 {
        self.data.len() as i64
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl fmt::Debug for ByteStreamStateHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "ByteStreamStateHandle{{handleName='{}', dataBytes={}}}",
            self.handle_name,
            self.data.len()
        )
    }
}

/// Flink `ByteStreamStateHandle`'s private `ByteStateHandleInputStream`: a
/// seekable view over the handle's byte array.
struct ByteStateHandleInputStream {
    data: Arc<Vec<u8>>,
    index: usize,
}

impl io::Read for ByteStateHandleInputStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let bytes_left = self.data.len() - self.index;
        if bytes_left == 0 {
            return Ok(0);
        }
        let to_copy = buf.len().min(bytes_left);
        buf[..to_copy].copy_from_slice(&self.data[self.index..self.index + to_copy]);
        self.index += to_copy;
        Ok(to_copy)
    }
}

impl StateInputStream for ByteStateHandleInputStream {
    fn seek_to(&mut self, desired: i64) -> io::Result<()> {
        // Compare as `u64` so a huge `desired` cannot alias into range by
        // truncating to `usize` on a 32-bit target.
        match u64::try_from(desired) {
            Ok(desired) if desired <= self.data.len() as u64 => {
                self.index = desired as usize;
                Ok(())
            }
            _ => Err(io::Error::other("position out of bounds")),
        }
    }

    fn pos(&self) -> i64 {
        self.index as i64
    }
}

/// Flink `OperatorStateHandle.Mode`: how an operator state partition is
/// assigned to tasks during restore. The byte values are fixed because they
/// are serialized; only `SplitDistribute` is ever produced by this port, per
/// scope (broadcast and union state are deferred).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OperatorStateDistributionMode {
    SplitDistribute = 0,
    Union = 1,
    Broadcast = 2,
}

/// Prints Flink's enum constant name, as the enum's `toString` does.
impl fmt::Debug for OperatorStateDistributionMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::SplitDistribute => "SPLIT_DISTRIBUTE",
            Self::Union => "UNION",
            Self::Broadcast => "BROADCAST",
        })
    }
}

/// Flink `OperatorStateHandle.StateMetaInfo`: a named partition's byte
/// offsets within the delegate stream, and how it is distributed on restore.
#[derive(Clone, PartialEq, Eq)]
pub struct OperatorStateMetaInfo {
    offsets: Vec<i64>,
    distribution_mode: OperatorStateDistributionMode,
}

/// Flink's `StateMetaInfo.toString`.
impl fmt::Debug for OperatorStateMetaInfo {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "StateMetaInfo{{offsets={:?}, distributionMode={:?}}}",
            self.offsets, self.distribution_mode
        )
    }
}

impl OperatorStateMetaInfo {
    pub fn new(offsets: Vec<i64>, distribution_mode: OperatorStateDistributionMode) -> Self {
        Self {
            offsets,
            distribution_mode,
        }
    }

    pub fn offsets(&self) -> &[i64] {
        &self.offsets
    }

    pub const fn distribution_mode(&self) -> OperatorStateDistributionMode {
        self.distribution_mode
    }
}

/// Flink's `Map<String, OperatorStateHandle.StateMetaInfo>` on
/// `OperatorStreamStateHandle`, kept in registration order. Koral's own
/// metadata serializer and golden-bytes fixtures need one deterministic
/// order for a handle with more than one named partition; see
/// docs/flink-port.md for why this is not simply "Flink's order".
///
/// Equality is Flink's `Map.equals`: the same keys with equal values, whatever
/// order the entries were registered in.
#[derive(Clone, Default)]
pub struct OperatorStatePartitions {
    /// Linear storage: a handle holds only a handful of named partitions
    /// (Flink's own default operator state is one name), so `get`/`insert`
    /// scan the whole list rather than hashing or indexing by name.
    entries: Vec<(String, OperatorStateMetaInfo)>,
}

/// Java's `Map.toString`: `{name=value, name=value}`.
impl fmt::Debug for OperatorStatePartitions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("{")?;
        for (index, (name, meta)) in self.entries.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            write!(formatter, "{name}={meta:?}")?;
        }
        formatter.write_str("}")
    }
}

impl PartialEq for OperatorStatePartitions {
    fn eq(&self, other: &Self) -> bool {
        self.entries.len() == other.entries.len()
            && self
                .entries
                .iter()
                .all(|(name, meta)| other.get(name) == Some(meta))
    }
}

impl Eq for OperatorStatePartitions {}

impl OperatorStatePartitions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Flink `Map.put`: registering an already-registered name replaces its
    /// value without moving its position, as `LinkedHashMap.put` does for an
    /// existing key.
    pub fn insert(&mut self, name: impl Into<String>, meta: OperatorStateMetaInfo) {
        let name = name.into();
        match self
            .entries
            .iter_mut()
            .find(|(existing, _)| *existing == name)
        {
            Some((_, existing_meta)) => *existing_meta = meta,
            None => self.entries.push((name, meta)),
        }
    }

    /// The same `Map.put` semantics as repeated `insert` calls (a repeated
    /// name's value is replaced, its position is not), but in one `O(n)`
    /// pass over `entries` instead of `entries.len()` separate linear scans.
    /// A decoder reading an untrusted, possibly large partition count from a
    /// file must not call `insert` in a loop: `entries` is a handful of
    /// names in the normal, in-memory snapshot case `insert` is sized for,
    /// but an adversarial file can make that count itself large, turning
    /// repeated `insert` calls quadratic.
    pub fn from_entries(entries: Vec<(String, OperatorStateMetaInfo)>) -> Self {
        let mut index_by_name: std::collections::HashMap<String, usize> =
            std::collections::HashMap::with_capacity(entries.len());
        let mut deduplicated: Vec<(String, OperatorStateMetaInfo)> =
            Vec::with_capacity(entries.len());
        for (name, meta) in entries {
            match index_by_name.get(&name) {
                Some(&index) => deduplicated[index].1 = meta,
                None => {
                    index_by_name.insert(name.clone(), deduplicated.len());
                    deduplicated.push((name, meta));
                }
            }
        }
        Self {
            entries: deduplicated,
        }
    }

    /// Flink's `Map.get`.
    pub fn get(&self, name: &str) -> Option<&OperatorStateMetaInfo> {
        self.entries
            .iter()
            .find(|(existing, _)| existing == name)
            .map(|(_, meta)| meta)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Flink's `Map.entrySet` iteration, in registration order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &OperatorStateMetaInfo)> {
        self.entries
            .iter()
            .map(|(name, meta)| (name.as_str(), meta))
    }
}

/// Flink `OperatorStreamStateHandle`: a `StreamStateHandle` for partitionable
/// operator state, with a map from named partition to its byte offsets in the
/// delegate stream.
pub struct OperatorStreamStateHandle {
    state_name_to_partition_offsets: OperatorStatePartitions,
    delegate_state_handle: Arc<dyn StreamStateHandle>,
}

impl OperatorStreamStateHandle {
    pub fn new(
        state_name_to_partition_offsets: OperatorStatePartitions,
        delegate_state_handle: Arc<dyn StreamStateHandle>,
    ) -> Self {
        Self {
            state_name_to_partition_offsets,
            delegate_state_handle,
        }
    }

    /// Flink's `getStateNameToPartitionOffsets`.
    pub fn state_name_to_partition_offsets(&self) -> &OperatorStatePartitions {
        &self.state_name_to_partition_offsets
    }

    /// Flink's `getDelegateStateHandle`.
    pub fn delegate_state_handle(&self) -> &Arc<dyn StreamStateHandle> {
        &self.delegate_state_handle
    }
}

impl StateObject for OperatorStreamStateHandle {
    fn discard_state(&self) -> CompletableFuture<()> {
        self.delegate_state_handle.discard_state()
    }
}

impl StreamStateHandle for OperatorStreamStateHandle {
    fn open_input_stream(&self) -> io::Result<Box<dyn StateInputStream>> {
        self.delegate_state_handle.open_input_stream()
    }

    fn as_bytes_if_in_memory(&self) -> Option<&[u8]> {
        self.delegate_state_handle.as_bytes_if_in_memory()
    }

    fn stream_state_handle_id(&self) -> PhysicalStateHandleId {
        self.delegate_state_handle.stream_state_handle_id()
    }

    fn maybe_get_path(&self) -> Option<&std::path::Path> {
        self.delegate_state_handle.maybe_get_path()
    }

    fn state_size(&self) -> i64 {
        self.delegate_state_handle.state_size()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl fmt::Debug for OperatorStreamStateHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "OperatorStateHandle{{stateNameToPartitionOffsets={:?}, delegateStateHandle={:?}}}",
            self.state_name_to_partition_offsets, self.delegate_state_handle
        )
    }
}

/// Flink `CheckpointStateOutputStream`.
pub trait CheckpointStateOutputStream: Send {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()>;

    /// Flink's `getPos`: the number of bytes written so far.
    fn pos(&self) -> io::Result<i64>;

    /// Closes the stream and returns its handle, or `None` when nothing was
    /// written (Flink returns `null`). The size limit is enforced here, as in
    /// Flink's memory stream.
    fn close_and_get_handle(self: Box<Self>) -> io::Result<Option<Arc<dyn StreamStateHandle>>>;
}

/// Flink `CheckpointMetadataOutputStream`.
pub trait CheckpointMetadataOutputStream: Send {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()>;

    fn close_and_get_location(
        self: Box<Self>,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>>;

    /// Flink `getExclusiveCheckpointDir`: the exclusive checkpoint
    /// directory this stream's metadata is written for, used while
    /// serializing to keep a `RelativeFileStateHandle` self-consistent
    /// (see `checkpoint::metadata`). The default of `None` matches
    /// Flink's own default and is correct for storage with no exclusive-
    /// directory layout (every storage but the file system's); it keeps
    /// every relative handle relative unconditionally rather than
    /// rejecting one that is not actually in this (nonexistent)
    /// directory.
    fn exclusive_checkpoint_dir(&self) -> Option<&Path> {
        None
    }
}

/// Flink `CompletedCheckpointStorageLocation`.
pub trait CompletedCheckpointStorageLocation: Send + Sync {
    fn external_pointer(&self) -> &str;

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle>;

    fn dispose_storage_location(&self) -> io::Result<()>;
}

/// Flink `CheckpointStreamFactory`.
pub trait CheckpointStreamFactory: Send + Sync {
    fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> io::Result<Box<dyn CheckpointStateOutputStream>>;

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>>;
}

/// Flink `CheckpointStorageLocation`.
pub trait CheckpointStorageLocation: CheckpointStreamFactory {
    fn create_metadata_output_stream(&self) -> io::Result<Box<dyn CheckpointMetadataOutputStream>>;

    fn dispose_on_failure(&self) -> io::Result<()>;
}

/// Flink `CheckpointStorage`.
pub trait CheckpointStorage: Send + Sync {
    fn resolve_checkpoint(
        &self,
        external_pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>>;

    fn create_checkpoint_storage(
        &self,
        job_id: JobId,
    ) -> io::Result<Arc<dyn CheckpointStorageAccess>>;
}

/// Flink's coordinator and worker checkpoint-storage views, combined.
pub trait CheckpointStorageAccess: Send + Sync {
    fn supports_highly_available_storage(&self) -> bool;

    fn has_default_savepoint_location(&self) -> bool;

    fn initialize_base_locations_for_checkpoint(&self) -> io::Result<()>;

    fn initialize_location_for_checkpoint(
        &self,
        checkpoint_id: i64,
    ) -> io::Result<Box<dyn CheckpointStorageLocation>>;

    fn create_task_owned_state_stream(&self) -> io::Result<Box<dyn CheckpointStateOutputStream>>;

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>>;
}

/// Flink `JobManagerCheckpointStorage`: in-memory checkpoint storage.
/// `with_checkpoint_path`/`with_checkpoint_path_and_max_state_size`
/// additionally persist `_metadata` durably to the given directory
/// (Flink's `JobManagerCheckpointStorage(String)`/`(Path, int)`
/// constructors); state itself always stays inline in memory. Flink
/// resolves the file system for that path from a static, scheme-keyed
/// registry; this port has only one local file system and injects it
/// explicitly instead, the same choice already made for
/// `FileSystemCheckpointStorage::new`.
#[derive(Clone)]
pub struct JobManagerCheckpointStorage {
    max_state_size: usize,
    durable_checkpoint: Option<(Arc<dyn LocalFileSystem>, PathBuf)>,
    savepoint_path: Option<SnapshotPath>,
    /// Flink's `createCheckpointSubDirs` (`TernaryBoolean`): `None` is undefined.
    create_checkpoint_sub_dirs: Option<bool>,
}

impl fmt::Debug for JobManagerCheckpointStorage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "JobManagerCheckpointStorage (checkpoints to JobManager) ( maxStateSize: {})",
            self.max_state_size
        )
    }
}

impl JobManagerCheckpointStorage {
    /// The default 5 MiB per-state limit, matching upstream.
    pub fn new() -> Self {
        Self {
            max_state_size: DEFAULT_MAX_STATE_SIZE,
            durable_checkpoint: None,
            savepoint_path: None,
            create_checkpoint_sub_dirs: None,
        }
    }

    pub fn with_max_state_size(max_state_size: usize) -> Self {
        assert!(max_state_size > 0, "maxStateSize must be > 0");
        Self {
            max_state_size,
            durable_checkpoint: None,
            savepoint_path: None,
            create_checkpoint_sub_dirs: None,
        }
    }

    /// Flink's `JobManagerCheckpointStorage(String checkpointPath)`.
    pub fn with_checkpoint_path(
        file_system: Arc<dyn LocalFileSystem>,
        checkpoint_path: PathBuf,
    ) -> Self {
        Self::with_checkpoint_path_and_max_state_size(
            file_system,
            checkpoint_path,
            DEFAULT_MAX_STATE_SIZE,
        )
    }

    /// Flink's `JobManagerCheckpointStorage(Path checkpointPath, int maxStateSize)`.
    pub fn with_checkpoint_path_and_max_state_size(
        file_system: Arc<dyn LocalFileSystem>,
        checkpoint_path: PathBuf,
        max_state_size: usize,
    ) -> Self {
        assert!(max_state_size > 0, "maxStateSize must be > 0");
        crate::state::filesystem_checkpoint_storage::validated_constructor_path(&checkpoint_path);
        Self {
            max_state_size,
            durable_checkpoint: Some((file_system, checkpoint_path)),
            savepoint_path: None,
            create_checkpoint_sub_dirs: None,
        }
    }

    pub fn max_state_size(&self) -> usize {
        self.max_state_size
    }

    /// Flink's `getCheckpointPath`.
    pub fn checkpoint_path(&self) -> Option<&Path> {
        self.durable_checkpoint
            .as_ref()
            .map(|(_, path)| path.as_path())
    }

    /// Flink's `getSavepointPath`. Savepoints themselves are not created (see
    /// docs/flink-port.md); the path is validated and kept.
    pub fn savepoint_path(&self) -> Option<&SnapshotPath> {
        self.savepoint_path.as_ref()
    }

    /// Flink's `configure(ReadableConfig, ClassLoader)`: a copy whose unset base
    /// paths come from `config`. The class loader becomes the injected local file
    /// system, which is used when this storage had no durable path before.
    pub fn configure(
        &self,
        config: &(impl ReadableConfig + ?Sized),
        file_system: Arc<dyn LocalFileSystem>,
    ) -> Result<Self, StorageConfigError> {
        let original_checkpoint = self
            .durable_checkpoint
            .as_ref()
            .map(|(_, path)| SnapshotPath::from_local(path))
            .transpose()?;
        let location = ExternalizedSnapshotLocation::build(
            original_checkpoint,
            self.savepoint_path.clone(),
            config,
        )?;
        let durable_checkpoint = match location.base_checkpoint_path() {
            Some(path) => {
                let file_system = match &self.durable_checkpoint {
                    Some((original, _)) => Arc::clone(original),
                    None => file_system,
                };
                Some((file_system, path.to_local_path()?))
            }
            None => None,
        };
        let create_checkpoint_sub_dirs = match self.create_checkpoint_sub_dirs {
            Some(configured) => configured,
            None => config
                .get(&crate::options::checkpointing_options::CREATE_CHECKPOINT_SUB_DIR)
                .map_err(|error| StorageConfigError::IllegalArgument(error.to_string()))?
                .unwrap_or(true),
        };
        Ok(Self {
            max_state_size: self.max_state_size,
            durable_checkpoint,
            savepoint_path: location.base_savepoint_path().cloned(),
            create_checkpoint_sub_dirs: Some(create_checkpoint_sub_dirs),
        })
    }

    /// Flink's `createFromConfig`; an invalid value is reported as an
    /// `IllegalConfiguration` error.
    pub fn create_from_config(
        config: &(impl ReadableConfig + ?Sized),
        file_system: Arc<dyn LocalFileSystem>,
    ) -> Result<Self, StorageConfigError> {
        Self::new()
            .configure(config, file_system)
            .map_err(|error| match error {
                StorageConfigError::IllegalArgument(_) => {
                    StorageConfigError::illegal_configuration_caused_by(
                        "Invalid configuration for the state backend",
                        &error,
                    )
                }
                other => other,
            })
    }
}

impl Default for JobManagerCheckpointStorage {
    fn default() -> Self {
        Self::new()
    }
}

/// Resolves `pointer` with the file-based resolver. A storage with a checkpoint path
/// uses its own file system; one without uses the local file system, as Flink takes
/// the file system from the pointer.
fn resolve_through_the_real_resolver(
    durable_checkpoint: Option<&(Arc<dyn LocalFileSystem>, PathBuf)>,
    pointer: &str,
) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
    let file_system: Arc<dyn LocalFileSystem> = match durable_checkpoint {
        Some((file_system, _)) => Arc::clone(file_system),
        None => Arc::new(StdFileSystem),
    };
    Ok(Box::new(resolve_checkpoint_pointer(file_system, pointer)?))
}

impl CheckpointStorage for JobManagerCheckpointStorage {
    fn resolve_checkpoint(
        &self,
        external_pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        // Flink's `resolveCheckpoint` always goes through the real resolver, also
        // for the non-durable case, where the pointer is never resolvable
        // (its pinned `testNonPersistentCheckpointLocation` asserts
        // `FileNotFoundException`).
        resolve_through_the_real_resolver(self.durable_checkpoint.as_ref(), external_pointer)
    }

    fn create_checkpoint_storage(
        &self,
        job_id: JobId,
    ) -> io::Result<Arc<dyn CheckpointStorageAccess>> {
        Ok(Arc::new(MemoryBackendCheckpointStorageAccess {
            max_state_size: self.max_state_size,
            // Flink's `createCheckpointSubDirs`: the job-id sub-directory is appended
            // unless the option turned it off.
            durable_checkpoint: self.durable_checkpoint.as_ref().map(
                |(file_system, checkpoint_path)| {
                    (
                        Arc::clone(file_system),
                        if self.create_checkpoint_sub_dirs.unwrap_or(true) {
                            checkpoint_directory_for_job(checkpoint_path, job_id)
                        } else {
                            checkpoint_path.clone()
                        },
                    )
                },
            ),
        }))
    }
}

struct MemoryBackendCheckpointStorageAccess {
    max_state_size: usize,
    durable_checkpoint: Option<(Arc<dyn LocalFileSystem>, PathBuf)>,
}

impl CheckpointStorageAccess for MemoryBackendCheckpointStorageAccess {
    fn supports_highly_available_storage(&self) -> bool {
        self.durable_checkpoint.is_some()
    }

    fn has_default_savepoint_location(&self) -> bool {
        false
    }

    fn initialize_base_locations_for_checkpoint(&self) -> io::Result<()> {
        // Flink's own comment on `MemoryBackendCheckpointStorageAccess`:
        // since the per-checkpoint directory under `checkpointsDirectory`
        // is created by `initialize_location_for_checkpoint`, there is
        // nothing to `mkdirs` here, even when durable metadata is
        // configured.
        Ok(())
    }

    fn initialize_location_for_checkpoint(
        &self,
        checkpoint_id: i64,
    ) -> io::Result<Box<dyn CheckpointStorageLocation>> {
        assert!(checkpoint_id >= 0, "checkpointId must not be negative");
        match &self.durable_checkpoint {
            Some((file_system, checkpoints_directory)) => {
                let checkpoint_directory =
                    create_checkpoint_directory(checkpoints_directory, checkpoint_id);
                file_system.mkdirs(&checkpoint_directory)?;
                let metadata_file_path = checkpoint_directory.join(METADATA_FILE_NAME);
                Ok(Box::new(PersistentMetadataCheckpointStorageLocation {
                    file_system: Arc::clone(file_system),
                    checkpoint_directory,
                    metadata_file_path,
                    max_state_size: self.max_state_size,
                }))
            }
            None => Ok(Box::new(MemoryCheckpointStorageLocation {
                max_state_size: self.max_state_size,
            })),
        }
    }

    fn create_task_owned_state_stream(&self) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(Box::new(MemoryCheckpointOutputStream {
            data: Vec::new(),
            written: false,
            max_state_size: self.max_state_size,
        }))
    }

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        resolve_through_the_real_resolver(self.durable_checkpoint.as_ref(), pointer)
    }
}

/// The external pointer of every checkpoint kept only in memory, as Flink's
/// `NonPersistentMetadataCheckpointStorageLocation.EXTERNAL_POINTER`: one constant
/// that names no resolvable location.
const NON_PERSISTENT_EXTERNAL_POINTER: &str = "<checkpoint-not-externally-addressable>";

struct MemoryCheckpointStorageLocation {
    max_state_size: usize,
}

impl CheckpointStreamFactory for MemoryCheckpointStorageLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(Box::new(MemoryCheckpointOutputStream {
            data: Vec::new(),
            written: false,
            max_state_size: self.max_state_size,
        }))
    }

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        resolve_through_the_real_resolver(None, pointer)
    }
}

impl CheckpointStorageLocation for MemoryCheckpointStorageLocation {
    fn create_metadata_output_stream(&self) -> io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        Ok(Box::new(MemoryMetadataOutputStream {
            pointer: NON_PERSISTENT_EXTERNAL_POINTER.to_owned(),
            data: Vec::new(),
        }))
    }

    fn dispose_on_failure(&self) -> io::Result<()> {
        Ok(())
    }
}

/// Flink `PersistentMetadataCheckpointStorageLocation`: the
/// `JobManagerCheckpointStorage`-with-a-path variant. State still stays
/// inline (`MemoryCheckpointOutputStream`, as `MemoryCheckpointStorageLocation`
/// above), but `_metadata` is written durably through the same
/// `FsCheckpointMetadataOutputStream` the file-system storage uses, and
/// disposal is a real recursive directory delete rather than a no-op.
struct PersistentMetadataCheckpointStorageLocation {
    file_system: Arc<dyn LocalFileSystem>,
    checkpoint_directory: PathBuf,
    metadata_file_path: PathBuf,
    max_state_size: usize,
}

impl CheckpointStreamFactory for PersistentMetadataCheckpointStorageLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(Box::new(MemoryCheckpointOutputStream {
            data: Vec::new(),
            written: false,
            max_state_size: self.max_state_size,
        }))
    }

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Ok(Box::new(resolve_checkpoint_pointer(
            Arc::clone(&self.file_system),
            pointer,
        )?))
    }
}

impl CheckpointStorageLocation for PersistentMetadataCheckpointStorageLocation {
    fn create_metadata_output_stream(&self) -> io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        Ok(Box::new(FsCheckpointMetadataOutputStream::new(
            Arc::clone(&self.file_system),
            self.metadata_file_path.clone(),
            self.checkpoint_directory.clone(),
        )?))
    }

    /// Flink's `PersistentMetadataCheckpointStorageLocation.disposeOnFailure`:
    /// on a failure, no chunk in the checkpoint directory needs to be
    /// kept, so the whole directory is dropped at once, recursively --
    /// the same choice `FsCheckpointStorageLocation::dispose_on_failure`
    /// already makes for the durable file-system storage.
    fn dispose_on_failure(&self) -> io::Result<()> {
        self.file_system
            .delete_directory(&self.checkpoint_directory, true)
    }
}

/// Flink `MemCheckpointStreamFactory.MemoryCheckpointOutputStream`.
struct MemoryCheckpointOutputStream {
    data: Vec<u8>,
    written: bool,
    max_state_size: usize,
}

impl CheckpointStateOutputStream for MemoryCheckpointOutputStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.written = true;
        self.data.extend_from_slice(bytes);
        Ok(())
    }

    fn pos(&self) -> io::Result<i64> {
        Ok(self.data.len() as i64)
    }

    fn close_and_get_handle(self: Box<Self>) -> io::Result<Option<Arc<dyn StreamStateHandle>>> {
        if !self.written {
            return Ok(None);
        }
        if self.data.len() > self.max_state_size {
            return Err(io::Error::other(format!(
                "Size of the state is larger than the maximum permitted memory-backed state. \
                 Size={}, maxSize={}. Consider using a different checkpoint storage, like the \
                 FileSystemCheckpointStorage.",
                self.data.len(),
                self.max_state_size
            )));
        }
        Ok(Some(Arc::new(ByteStreamStateHandle::new(
            random_handle_name(),
            self.data,
        ))))
    }
}

struct MemoryMetadataOutputStream {
    pointer: String,
    data: Vec<u8>,
}

impl CheckpointMetadataOutputStream for MemoryMetadataOutputStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.data.extend_from_slice(bytes);
        Ok(())
    }

    fn close_and_get_location(
        self: Box<Self>,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Ok(Box::new(MemoryCompletedCheckpointStorageLocation::new(
            self.pointer,
            self.data,
        )))
    }
}

struct MemoryCompletedCheckpointStorageLocation {
    pointer: String,
    metadata: Arc<dyn StreamStateHandle>,
}

impl MemoryCompletedCheckpointStorageLocation {
    fn new(pointer: String, metadata: Vec<u8>) -> Self {
        Self {
            pointer,
            metadata: Arc::new(ByteStreamStateHandle::new(random_handle_name(), metadata)),
        }
    }
}

impl CompletedCheckpointStorageLocation for MemoryCompletedCheckpointStorageLocation {
    fn external_pointer(&self) -> &str {
        &self.pointer
    }

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        Arc::clone(&self.metadata)
    }

    fn dispose_storage_location(&self) -> io::Result<()> {
        Ok(())
    }
}
