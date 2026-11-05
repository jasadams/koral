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
// CheckpointStateOutputStream,CheckpointedStateScope}.java,
// state/memory/{MemoryBackendCheckpointStorageAccess,MemCheckpointStreamFactory,
// NonPersistentMetadataCheckpointStorageLocation,ByteStreamStateHandle}.java and
// state/storage/JobManagerCheckpointStorage.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's checkpoint storage interfaces and the in-memory storage.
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

use crate::concurrent::CompletableFuture;
use crate::coordination::JobId;
use std::any::Any;
use std::fmt;
use std::io;
use std::sync::Arc;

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
pub trait StreamStateHandle: StateObject {
    fn state_size(&self) -> i64;
    fn as_any(&self) -> &dyn Any;
}

/// Flink `ByteStreamStateHandle`: an in-memory state handle.
pub struct ByteStreamStateHandle {
    data: Vec<u8>,
}

impl ByteStreamStateHandle {
    pub fn new(data: Vec<u8>) -> Self {
        Self { data }
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }
}

impl StateObject for ByteStreamStateHandle {
    fn discard_state(&self) -> CompletableFuture<()> {
        CompletableFuture::completed(())
    }
}

impl StreamStateHandle for ByteStreamStateHandle {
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
            "ByteStreamStateHandle({} bytes)",
            self.data.len()
        )
    }
}

/// Flink `CheckpointStateOutputStream`.
pub trait CheckpointStateOutputStream: Send {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()>;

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
#[derive(Clone, Debug)]
pub struct JobManagerCheckpointStorage {
    max_state_size: usize,
}

impl JobManagerCheckpointStorage {
    /// The default 5 MiB per-state limit, matching upstream.
    pub fn new() -> Self {
        Self {
            max_state_size: DEFAULT_MAX_STATE_SIZE,
        }
    }

    pub fn with_max_state_size(max_state_size: usize) -> Self {
        assert!(max_state_size > 0, "maxStateSize must be greater than 0");
        Self { max_state_size }
    }

    pub fn max_state_size(&self) -> usize {
        self.max_state_size
    }
}

impl Default for JobManagerCheckpointStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl CheckpointStorage for JobManagerCheckpointStorage {
    fn resolve_checkpoint(
        &self,
        external_pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Ok(Box::new(MemoryCompletedCheckpointStorageLocation::new(
            external_pointer.to_owned(),
            Vec::new(),
        )))
    }

    fn create_checkpoint_storage(
        &self,
        job_id: JobId,
    ) -> io::Result<Arc<dyn CheckpointStorageAccess>> {
        Ok(Arc::new(MemoryBackendCheckpointStorageAccess {
            job_id,
            max_state_size: self.max_state_size,
        }))
    }
}

struct MemoryBackendCheckpointStorageAccess {
    job_id: JobId,
    max_state_size: usize,
}

impl CheckpointStorageAccess for MemoryBackendCheckpointStorageAccess {
    fn supports_highly_available_storage(&self) -> bool {
        false
    }

    fn has_default_savepoint_location(&self) -> bool {
        false
    }

    fn initialize_base_locations_for_checkpoint(&self) -> io::Result<()> {
        Ok(())
    }

    fn initialize_location_for_checkpoint(
        &self,
        checkpoint_id: i64,
    ) -> io::Result<Box<dyn CheckpointStorageLocation>> {
        assert!(checkpoint_id >= 0, "checkpointId must not be negative");
        Ok(Box::new(MemoryCheckpointStorageLocation {
            job_id: self.job_id,
            checkpoint_id,
            max_state_size: self.max_state_size,
        }))
    }

    fn create_task_owned_state_stream(&self) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(Box::new(MemoryStateOutputStream {
            data: Vec::new(),
            written: false,
            max_state_size: self.max_state_size,
        }))
    }

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Ok(Box::new(MemoryCompletedCheckpointStorageLocation::new(
            pointer.to_owned(),
            Vec::new(),
        )))
    }
}

struct MemoryCheckpointStorageLocation {
    job_id: JobId,
    checkpoint_id: i64,
    max_state_size: usize,
}

impl CheckpointStreamFactory for MemoryCheckpointStorageLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(Box::new(MemoryStateOutputStream {
            data: Vec::new(),
            written: false,
            max_state_size: self.max_state_size,
        }))
    }

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Ok(Box::new(MemoryCompletedCheckpointStorageLocation::new(
            pointer.to_owned(),
            Vec::new(),
        )))
    }
}

impl CheckpointStorageLocation for MemoryCheckpointStorageLocation {
    fn create_metadata_output_stream(&self) -> io::Result<Box<dyn CheckpointMetadataOutputStream>> {
        Ok(Box::new(MemoryMetadataOutputStream {
            pointer: format!("memory://{}/chk-{}", self.job_id, self.checkpoint_id),
            data: Vec::new(),
        }))
    }

    fn dispose_on_failure(&self) -> io::Result<()> {
        Ok(())
    }
}

struct MemoryStateOutputStream {
    data: Vec<u8>,
    written: bool,
    max_state_size: usize,
}

impl CheckpointStateOutputStream for MemoryStateOutputStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.written = true;
        self.data.extend_from_slice(bytes);
        Ok(())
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
        Ok(Some(Arc::new(ByteStreamStateHandle::new(self.data))))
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
            metadata: Arc::new(ByteStreamStateHandle::new(metadata)),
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
