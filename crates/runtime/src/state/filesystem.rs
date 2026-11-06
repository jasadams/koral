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
// Modified for Koral from flink-runtime runtime/state/filesystem/
// {FileStateHandle,RelativeFileStateHandle,FsCheckpointStreamFactory}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's file-backed stream state handles and the file checkpoint stream
//! factory.
//!
//! Rust-forced differences and deferrals:
//!
//! - Entropy injection (`EntropyInjector`) is deferred; the factory always
//!   creates state files directly under its base path, so exclusive-scope
//!   state always gets a `RelativeFileStateHandle` and shared-scope state
//!   always gets an absolute `FileStateHandle` (Flink's own "disabled
//!   entropy" behaviour).
//! - The fast-duplicate/duplicate toolset (`FsCheckpointStateToolset`,
//!   `canFastDuplicate`) is deferred with other state toolsets; this
//!   factory does not implement them.
//! - `FsCheckpointStreamFactory` implements the generic `CheckpointStreamFactory`
//!   trait's `resolve_checkpoint` by delegating to [`resolve_checkpoint_pointer`],
//!   the same free function `FsCheckpointStorageAccess`/`FileSystemCheckpointStorage`
//!   use: Flink's own `resolveCheckpointPointer` is `static`, so every one of
//!   these callers sharing it is faithful, not a shortcut.
//! - A `FsCheckpointStateOutputStream` has no explicit, separate `close()`;
//!   `CheckpointStateOutputStream::close_and_get_handle` consumes the boxed
//!   stream, and dropping it without calling that method is the abort path
//!   (as established for the in-memory stream). `Drop` deletes the
//!   underlying file if one was ever created and no handle was produced.
//!   Writing after that drop is consequently a compile error, not a runtime
//!   one, so there is no "write after close" error path to port.
//! - `FileStateHandle`/`RelativeFileStateHandle` take an injected
//!   `Arc<dyn LocalFileSystem>` rather than resolving one from a URI scheme
//!   through Flink's static `FileSystem.get` registry (Koral has one local
//!   file system and no registry), which also makes their read/discard
//!   paths fakeable in tests.
//! - `PhysicalStateHandleId`/the external pointer convention uses Koral's
//!   `file:<path>` form (see docs/flink-port.md), not Flink's
//!   `Path.toUri().toString()`.

use crate::concurrent::CompletableFuture;
use crate::core::fs::{LocalFileSystem, WriteMode};
use crate::state::storage::{
    CheckpointStateOutputStream, CheckpointStreamFactory, CompletedCheckpointStorageLocation,
    PhysicalStateHandleId, StateInputStream, StateObject, StreamStateHandle, random_handle_name,
};
use std::any::Any;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Flink `FileStateHandle`: a `StreamStateHandle` for state written to a
/// file, identified by its path.
pub struct FileStateHandle {
    file_system: Arc<dyn LocalFileSystem>,
    file_path: PathBuf,
    state_size: i64,
}

impl FileStateHandle {
    /// Creates a new file state handle for the given file path.
    pub fn new(file_system: Arc<dyn LocalFileSystem>, file_path: PathBuf, state_size: i64) -> Self {
        assert!(state_size >= -1, "stateSize must be -1 or greater");
        Self {
            file_system,
            file_path,
            state_size,
        }
    }

    /// Flink's `getFilePath`.
    pub fn file_path(&self) -> &Path {
        &self.file_path
    }

    /// The file system this handle reads and discards through. Flink has
    /// no equivalent accessor (it resolves a file system per path from a
    /// static registry instead of carrying one), but storage-access/
    /// location work that disposes a whole checkpoint directory needs the
    /// same file system a handle inside it was built with.
    pub fn file_system(&self) -> &Arc<dyn LocalFileSystem> {
        &self.file_system
    }
}

impl StateObject for FileStateHandle {
    /// Flink's `discardState`: deletes the file. A delete failure is only
    /// surfaced if the file still exists afterward; if the file is already
    /// gone (deleted concurrently, or never there), this is not an error.
    /// Flink rethrows the delete exception itself in that case, falling
    /// back to a generic "unknown error" message only for its legacy
    /// boolean-return `delete` failing without throwing; Rust's `delete` is
    /// always `Result`-based, so that fallback case cannot occur here and
    /// the real error is always the one surfaced.
    fn discard_state(&self) -> CompletableFuture<()> {
        let result = CompletableFuture::new();
        match self.file_system.delete(&self.file_path) {
            Ok(()) => result.complete(()),
            Err(error) => match self.file_system.exists(&self.file_path) {
                Ok(false) => result.complete(()),
                _ => result.complete_exceptionally(error.to_string()),
            },
        }
        result
    }
}

impl StreamStateHandle for FileStateHandle {
    fn open_input_stream(&self) -> io::Result<Box<dyn StateInputStream>> {
        self.file_system.open(&self.file_path)
    }

    fn as_bytes_if_in_memory(&self) -> Option<&[u8]> {
        None
    }

    fn stream_state_handle_id(&self) -> PhysicalStateHandleId {
        PhysicalStateHandleId::new(format!("file:{}", self.file_path.display()))
    }

    fn maybe_get_path(&self) -> Option<&Path> {
        Some(&self.file_path)
    }

    fn state_size(&self) -> i64 {
        self.state_size
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl fmt::Debug for FileStateHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "File State: {} [{} bytes]",
            self.file_path.display(),
            self.state_size
        )
    }
}

/// Flink `RelativeFileStateHandle`: a `FileStateHandle` that also carries a
/// path relative to its checkpoint directory.
pub struct RelativeFileStateHandle {
    file_handle: FileStateHandle,
    relative_path: String,
}

impl RelativeFileStateHandle {
    pub fn new(
        file_system: Arc<dyn LocalFileSystem>,
        file_path: PathBuf,
        relative_path: String,
        state_size: i64,
    ) -> Self {
        Self {
            file_handle: FileStateHandle::new(file_system, file_path, state_size),
            relative_path,
        }
    }

    /// Flink's `getRelativePath`.
    pub fn relative_path(&self) -> &str {
        &self.relative_path
    }

    pub fn file_path(&self) -> &Path {
        self.file_handle.file_path()
    }
}

impl StateObject for RelativeFileStateHandle {
    fn discard_state(&self) -> CompletableFuture<()> {
        self.file_handle.discard_state()
    }
}

impl StreamStateHandle for RelativeFileStateHandle {
    fn open_input_stream(&self) -> io::Result<Box<dyn StateInputStream>> {
        self.file_handle.open_input_stream()
    }

    fn as_bytes_if_in_memory(&self) -> Option<&[u8]> {
        self.file_handle.as_bytes_if_in_memory()
    }

    fn stream_state_handle_id(&self) -> PhysicalStateHandleId {
        self.file_handle.stream_state_handle_id()
    }

    fn maybe_get_path(&self) -> Option<&Path> {
        self.file_handle.maybe_get_path()
    }

    fn state_size(&self) -> i64 {
        self.file_handle.state_size()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl fmt::Debug for RelativeFileStateHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "RelativeFileStateHandle State: {}, {} [{} bytes]",
            self.file_handle.file_path().display(),
            self.relative_path,
            self.file_handle.state_size()
        )
    }
}

/// Flink `AbstractFsCheckpointStorageAccess.METADATA_FILE_NAME`.
pub const METADATA_FILE_NAME: &str = "_metadata";

/// Flink `FsCompletedCheckpointStorageLocation`.
pub struct FsCompletedCheckpointStorageLocation {
    file_system: Arc<dyn LocalFileSystem>,
    exclusive_checkpoint_dir: PathBuf,
    metadata_handle: Arc<FileStateHandle>,
    external_pointer: String,
}

impl FsCompletedCheckpointStorageLocation {
    pub fn new(
        file_system: Arc<dyn LocalFileSystem>,
        exclusive_checkpoint_dir: PathBuf,
        metadata_handle: FileStateHandle,
        external_pointer: String,
    ) -> Self {
        Self {
            file_system,
            exclusive_checkpoint_dir,
            metadata_handle: Arc::new(metadata_handle),
            external_pointer,
        }
    }

    /// Flink's `getExclusiveCheckpointDir`.
    pub fn exclusive_checkpoint_dir(&self) -> &Path {
        &self.exclusive_checkpoint_dir
    }
}

impl CompletedCheckpointStorageLocation for FsCompletedCheckpointStorageLocation {
    fn external_pointer(&self) -> &str {
        &self.external_pointer
    }

    fn metadata_handle(&self) -> Arc<dyn StreamStateHandle> {
        Arc::clone(&self.metadata_handle) as Arc<dyn StreamStateHandle>
    }

    /// Flink's `disposeStorageLocation`: deletes the exclusive checkpoint
    /// directory, non-recursively -- the directory is expected to be
    /// empty by now (every state handle inside it, including the
    /// metadata handle, is discarded individually first by the
    /// retention/discard work that calls this), so a non-empty directory
    /// here means something upstream left files behind, and this fails
    /// loudly rather than silently deleting them.
    fn dispose_storage_location(&self) -> io::Result<()> {
        self.file_system
            .delete_directory(&self.exclusive_checkpoint_dir, false)
    }
}

/// Flink `AbstractFsCheckpointStorageAccess.resolveCheckpointPointer`
/// (`@Internal`, called from both `CheckpointStorageAccess::resolveCheckpoint`
/// and `FileSystemCheckpointStorage::resolveCheckpoint`): resolves a
/// pointer string to the checkpoint/savepoint it names.
///
/// Flink accepts any URI scheme its `FileSystem` registry can resolve;
/// this port supports only the local file system (a Koral decision, see
/// docs/flink-port.md), so a pointer is either a bare path or one
/// prefixed with Koral's own `file:` convention (see
/// `PhysicalStateHandleId`'s `file:<path>` form), and any other scheme
/// (`s3://`, `hdfs://`, ...) is rejected rather than silently
/// mishandled.
pub(crate) fn resolve_checkpoint_pointer(
    file_system: Arc<dyn LocalFileSystem>,
    checkpoint_pointer: &str,
) -> io::Result<FsCompletedCheckpointStorageLocation> {
    if checkpoint_pointer.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty checkpoint pointer",
        ));
    }

    let path = match checkpoint_pointer.strip_prefix("file:") {
        Some(rest) => PathBuf::from(rest),
        None if checkpoint_pointer.contains("://") => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Checkpoint/savepoint path '{checkpoint_pointer}' is not a valid file URI. \
                     Either the pointer path is invalid, or the checkpoint was created by a \
                     different state backend."
                ),
            ));
        }
        None => PathBuf::from(checkpoint_pointer),
    };
    // A directory pointer may or may not carry a trailing slash (Flink's
    // own pinned test exercises both); strip it so both forms resolve to
    // the same path.
    let path = match path.to_str() {
        Some(as_str) if as_str.len() > 1 && as_str.ends_with('/') => {
            PathBuf::from(as_str.trim_end_matches('/'))
        }
        _ => path,
    };

    if !file_system.exists(&path)? {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "Cannot find checkpoint or savepoint file/directory '{checkpoint_pointer}' on \
                 file system 'file'."
            ),
        ));
    }

    let (checkpoint_dir, metadata_file_path) = if file_system.is_dir(&path)? {
        let metadata_file_path = path.join(METADATA_FILE_NAME);
        if !file_system.exists(&metadata_file_path)? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "Cannot find meta data file '{METADATA_FILE_NAME}' in directory '{}'. \
                     Please try to load the checkpoint/savepoint directly from the metadata \
                     file instead of the directory.",
                    path.display(),
                ),
            ));
        }
        (path.clone(), metadata_file_path)
    } else {
        let checkpoint_dir = path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from(""));
        (checkpoint_dir, path.clone())
    };

    let size = file_system.file_size(&metadata_file_path)?;
    let metadata_handle = FileStateHandle::new(Arc::clone(&file_system), metadata_file_path, size);
    let pointer = external_pointer(&checkpoint_dir)?;

    Ok(FsCompletedCheckpointStorageLocation::new(
        file_system,
        checkpoint_dir,
        metadata_handle,
        pointer,
    ))
}

/// Flink's `checkpointDir.makeQualified(fs).toString()`, prefixed with
/// Koral's own `file:` convention: an absolute, canonical pointer, so
/// two spellings of the same checkpoint directory (`chk-1` from the
/// right working directory, or `/abs/.../chk-1`) produce the same
/// external pointer rather than one depending on the current directory.
/// `std::path::absolute` makes a relative path absolute against the
/// current directory and collapses repeated separators without
/// touching the file system or following symlinks -- the same
/// lexical-only qualification `makeQualified` does.
pub(crate) fn external_pointer(checkpoint_dir: &Path) -> io::Result<String> {
    let qualified = std::path::absolute(checkpoint_dir)?;
    Ok(format!("file:{}", qualified.display()))
}

/// Flink `CheckpointedStateScope`-keyed target: which of the factory's two
/// directories a stream writes under. Re-exported here for callers that only
/// need the file factory; see `state::storage::CheckpointedStateScope` for
/// the shared enum.
pub use crate::state::storage::CheckpointedStateScope;

/// Flink `FsCheckpointStreamFactory`: produces streams that write to the
/// local file system, inlining state below a configurable threshold.
pub struct FsCheckpointStreamFactory {
    file_system: Arc<dyn LocalFileSystem>,
    checkpoint_directory: PathBuf,
    shared_state_directory: PathBuf,
    file_state_threshold: usize,
    write_buffer_size: usize,
}

/// Flink's `MAX_FILE_STATE_THRESHOLD` (1 MiB).
pub const MAX_FILE_STATE_THRESHOLD: usize = 1024 * 1024;

impl FsCheckpointStreamFactory {
    /// Creates a new stream factory. The factory itself never creates the
    /// given directories (directory creation belongs to the storage-access
    /// work that builds the location they come from); `LocalFileSystem`'s
    /// own `create`, like Flink's, creates any missing parent directory on
    /// the first write, so a directory does not need to already exist.
    pub fn new(
        file_system: Arc<dyn LocalFileSystem>,
        checkpoint_directory: PathBuf,
        shared_state_directory: PathBuf,
        file_state_threshold: usize,
        write_buffer_size: usize,
    ) -> Self {
        assert!(
            file_state_threshold <= MAX_FILE_STATE_THRESHOLD,
            "The threshold for file state size cannot be larger than {MAX_FILE_STATE_THRESHOLD}"
        );
        Self {
            file_system,
            checkpoint_directory,
            shared_state_directory,
            file_state_threshold,
            write_buffer_size,
        }
    }

    /// Flink's `getTargetPath`.
    pub fn target_path(&self, scope: CheckpointedStateScope) -> &Path {
        match scope {
            CheckpointedStateScope::Exclusive => &self.checkpoint_directory,
            CheckpointedStateScope::Shared => &self.shared_state_directory,
        }
    }

    /// Flink's `createCheckpointStateOutputStream`.
    pub fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> FsCheckpointStateOutputStream {
        let target = self.target_path(scope).to_path_buf();
        let buffer_size = self.write_buffer_size.max(self.file_state_threshold);
        // Entropy injection is deferred, so Koral's factory behaves like
        // Flink's with entropy disabled: only shared-scope state is absolute.
        let allow_relative_paths = scope != CheckpointedStateScope::Shared;
        FsCheckpointStateOutputStream::new(
            target,
            Arc::clone(&self.file_system),
            buffer_size,
            self.file_state_threshold,
            allow_relative_paths,
        )
    }
}

impl CheckpointStreamFactory for FsCheckpointStreamFactory {
    fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        // Resolves to the inherent method above, not this one: Rust method
        // resolution always prefers an inherent method over a trait method
        // for the same name, so this is not infinite recursion.
        Ok(Box::new(self.create_checkpoint_state_output_stream(scope)))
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

/// Flink `FsCheckpointStreamFactory.FsCheckpointStateOutputStream`: a
/// `CheckpointStateOutputStream` that writes into a file and returns a
/// `StreamStateHandle` upon closing.
pub struct FsCheckpointStateOutputStream {
    write_buffer: Vec<u8>,
    pos: usize,
    local_state_threshold: usize,
    base_path: PathBuf,
    file_system: Arc<dyn LocalFileSystem>,
    out_stream: Option<Box<dyn crate::core::fs::FsOutputStream>>,
    state_path: Option<PathBuf>,
    relative_state_path: Option<String>,
    /// Set once by `close_and_get_handle`, read only by `Drop`: there is no
    /// separate `close()` to call it from, so unlike Flink's `closed` flag
    /// there is no "already closed" error path to check for in `write`/
    /// `flush_to_file`/`close_and_get_handle` themselves (ownership rules
    /// out calling any of them again once this is set).
    closed: bool,
    allow_relative_paths: bool,
}

impl FsCheckpointStateOutputStream {
    pub fn new(
        base_path: PathBuf,
        file_system: Arc<dyn LocalFileSystem>,
        buffer_size: usize,
        local_state_threshold: usize,
        allow_relative_paths: bool,
    ) -> Self {
        assert!(
            buffer_size >= local_state_threshold,
            "the buffer size must be at least the local state threshold"
        );
        Self {
            write_buffer: vec![0u8; buffer_size],
            pos: 0,
            local_state_threshold,
            base_path,
            file_system,
            out_stream: None,
            state_path: None,
            relative_state_path: None,
            closed: false,
            allow_relative_paths,
        }
    }

    /// Flink's `flush`: flushes to the file only once a file already exists
    /// or the buffered bytes exceed the inline-state threshold.
    pub fn flush(&mut self) -> io::Result<()> {
        if self.out_stream.is_some() || self.pos > self.local_state_threshold {
            self.flush_to_file()
        } else {
            Ok(())
        }
    }

    /// Flink's `flushToFile`.
    fn flush_to_file(&mut self) -> io::Result<()> {
        if self.out_stream.is_none() {
            self.create_stream()?;
        }
        if self.pos > 0 {
            self.out_stream
                .as_mut()
                .expect("just created above")
                .write_all(&self.write_buffer[..self.pos])?;
            self.pos = 0;
        }
        Ok(())
    }

    /// Flink's `createStream`: retries on any failure with a fresh random
    /// name each attempt, up to ten attempts, before giving up.
    fn create_stream(&mut self) -> io::Result<()> {
        const ATTEMPTS: u32 = 10;
        let mut latest_error = None;
        for _ in 0..ATTEMPTS {
            let file_name = random_handle_name();
            let state_path = self.base_path.join(&file_name);
            match self.file_system.create(&state_path, WriteMode::NoOverwrite) {
                Ok(out_stream) => {
                    self.out_stream = Some(out_stream);
                    self.state_path = Some(state_path);
                    self.relative_state_path = Some(file_name);
                    return Ok(());
                }
                Err(error) => latest_error = Some(error),
            }
        }
        Err(io::Error::other(format!(
            "Could not open output stream for state backend: {}",
            latest_error.expect("the loop runs at least once")
        )))
    }
}

impl CheckpointStateOutputStream for FsCheckpointStateOutputStream {
    /// Flink's `getPos`.
    fn pos(&self) -> io::Result<i64> {
        let out_pos = match &self.out_stream {
            Some(out_stream) => out_stream.pos()?,
            None => 0,
        };
        Ok(self.pos as i64 + out_pos)
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        let buffer_len = self.write_buffer.len();
        if bytes.len() < buffer_len {
            let mut offset = 0;
            let mut remaining_input = bytes.len();
            let remaining_buffer = buffer_len - self.pos;
            if remaining_input > remaining_buffer {
                self.write_buffer[self.pos..self.pos + remaining_buffer]
                    .copy_from_slice(&bytes[offset..offset + remaining_buffer]);
                offset += remaining_buffer;
                remaining_input -= remaining_buffer;
                self.pos += remaining_buffer;
                self.flush_to_file()?;
            }
            self.write_buffer[self.pos..self.pos + remaining_input]
                .copy_from_slice(&bytes[offset..offset + remaining_input]);
            self.pos += remaining_input;
        } else {
            self.flush_to_file()?;
            self.out_stream
                .as_mut()
                .expect("flush_to_file created the stream")
                .write_all(bytes)?;
        }
        Ok(())
    }

    fn close_and_get_handle(mut self: Box<Self>) -> io::Result<Option<Arc<dyn StreamStateHandle>>> {
        if self.out_stream.is_none() && self.pos == 0 {
            return Ok(None);
        }

        if self.out_stream.is_none() && self.pos <= self.local_state_threshold {
            self.closed = true;
            let bytes = self.write_buffer[..self.pos].to_vec();
            // Flink names this handle with `createStatePath().toString()`,
            // i.e. the full would-be file path, not a bare random name.
            let name = self.base_path.join(random_handle_name());
            return Ok(Some(Arc::new(
                crate::state::storage::ByteStreamStateHandle::new(
                    name.display().to_string(),
                    bytes,
                ),
            )));
        }

        let outcome = self.flush_to_file().and_then(|()| {
            let size = self.pos().ok();
            self.out_stream
                .as_ref()
                .expect("a stream exists on this path")
                .sync()?;
            self.out_stream
                .take()
                .expect("a stream exists on this path")
                .close()?;
            Ok(size)
        });
        self.closed = true;

        match outcome {
            Ok(size) => {
                let state_path = self.state_path.take().expect("a path exists on this path");
                let size = size.unwrap_or(-1);
                let handle: Arc<dyn StreamStateHandle> = if self.allow_relative_paths {
                    Arc::new(RelativeFileStateHandle::new(
                        Arc::clone(&self.file_system),
                        state_path,
                        self.relative_state_path
                            .take()
                            .expect("set alongside the path"),
                        size,
                    ))
                } else {
                    Arc::new(FileStateHandle::new(
                        Arc::clone(&self.file_system),
                        state_path,
                        size,
                    ))
                };
                Ok(Some(handle))
            }
            Err(error) => {
                if let Some(state_path) = self.state_path.take() {
                    let _ = self.file_system.delete(&state_path);
                    Err(io::Error::other(format!(
                        "Could not flush to file and close the file system output stream to {} \
                         in order to obtain the stream state handle: {error}",
                        state_path.display()
                    )))
                } else {
                    Err(io::Error::other(format!(
                        "Could not flush to file and close the file system output stream in \
                         order to obtain the stream state handle: {error}"
                    )))
                }
            }
        }
    }
}

impl Drop for FsCheckpointStateOutputStream {
    /// Flink's `close()`: if closing without ever producing a handle, the
    /// underlying file (if any was created) is removed. Failures are not
    /// surfaced, matching Flink logging rather than throwing here.
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Some(out_stream) = self.out_stream.take() {
            let _ = out_stream.close();
        }
        if let Some(state_path) = self.state_path.take() {
            let _ = self.file_system.delete(&state_path);
        }
    }
}
