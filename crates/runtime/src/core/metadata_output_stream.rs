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
// {FsCheckpointMetadataOutputStream,MetadataOutputStreamWrapper,
// RecoverableStreamWrapper,FSDataOutputStreamWrapper}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The checkpoint `_metadata` file's output stream: a hidden staging file
//! that is published under its real name only once writing finishes
//! cleanly.
//!
//! Flink's `FsCheckpointMetadataOutputStream` delegates every I/O call to
//! a `MetadataOutputStreamWrapper`, chosen at construction between
//! `RecoverableStreamWrapper` (wraps a `RecoverableFsDataOutputStream`)
//! and `FSDataOutputStreamWrapper` (an ordinary, non-recoverable stream
//! that writes the target path directly, with no staging file). Flink
//! falls back to the latter when *either* `fileSystem.createRecoverableWriter()`
//! or the recoverable writer's own `open(metadataFilePath)` throws.
//! `LocalFileSystem::createRecoverableWriter()`-equivalent construction
//! (building a [`LocalRecoverableWriter`] from an `Arc<dyn LocalFileSystem>`)
//! never fails in this port, so that half of the fallback can never run;
//! but [`LocalRecoverableWriter::open`] can still fail (for example a
//! staging-file create failure), and on this port's local file system
//! Flink would silently retry that failure as a direct, non-atomic write
//! straight to the target path. [`FsCheckpointMetadataOutputStream::new`]
//! instead returns that `open` error, choosing to keep every write
//! staged-then-atomically-published rather than ever silently writing the
//! target directly (see docs/flink-port.md); it holds a
//! [`LocalRecoverableFsDataOutputStream`] directly, with no wrapper layer
//! at all.
//!
//! [`FsCheckpointMetadataOutputStream::close_and_finalize_checkpoint`]
//! returns a [`FinalizedCheckpointMetadataFile`] (the metadata handle and
//! exclusive checkpoint directory); the generic `CheckpointMetadataOutputStream`
//! trait implementation (`state::storage`) below builds a
//! `FsCompletedCheckpointStorageLocation` from exactly those two pieces
//! plus this stream's own file system, for callers that hold a
//! `Box<dyn CheckpointMetadataOutputStream>` rather than this concrete
//! type.
//!
//! Nothing here builds the `_metadata` payload itself: a caller writes it
//! through this stream's `Write` implementation (`checkpoint::metadata`'s
//! `store_checkpoint_metadata` takes any `W: Write`), using
//! [`FsCheckpointMetadataOutputStream::exclusive_checkpoint_dir`] to keep
//! relative file references self-consistent, the same role Flink's own
//! `getExclusiveCheckpointDir` plays for `MetadataV2V3SerializerBase`.

use crate::core::fs::LocalFileSystem;
use crate::core::recoverable::{LocalRecoverableFsDataOutputStream, LocalRecoverableWriter};
use crate::state::filesystem::{FileStateHandle, FsCompletedCheckpointStorageLocation};
use crate::state::storage::{CheckpointMetadataOutputStream, CompletedCheckpointStorageLocation};
use std::fmt;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Flink's `new IOException(message, e)`: a message with no cause text of
/// its own, chained to the original exception as its cause. `io::Error`
/// has no built-in two-part constructor, so this carries the message and
/// the original error separately. `Display` renders the message alone,
/// matching `Throwable.getMessage()`; the original error is reachable
/// only through [`std::error::Error::source`], matching
/// `Throwable.getCause()`. Appending the cause's text to `Display` too
/// would print it twice for any error reporter that already walks the
/// `source()` chain itself.
#[derive(Debug)]
struct FinalizeError {
    message: String,
    source: io::Error,
}

impl fmt::Display for FinalizeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for FinalizeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// The metadata handle and exclusive checkpoint directory a disposable
/// `CompletedCheckpointStorageLocation` is built from; see the module
/// doc comment for why this stream returns these raw materials rather
/// than a full location itself. The file system that location's own
/// disposal needs is not carried here separately -- it is reached
/// through `metadata_handle.file_system()`, which is how the generic
/// `CheckpointMetadataOutputStream` adapter below builds an
/// `FsCompletedCheckpointStorageLocation` from exactly these two fields.
pub struct FinalizedCheckpointMetadataFile {
    pub metadata_handle: FileStateHandle,
    pub exclusive_checkpoint_dir: PathBuf,
}

/// Flink `FsCheckpointMetadataOutputStream`.
pub struct FsCheckpointMetadataOutputStream {
    fs: Arc<dyn LocalFileSystem>,
    metadata_file_path: PathBuf,
    exclusive_checkpoint_dir: PathBuf,
    output: LocalRecoverableFsDataOutputStream,
}

impl FsCheckpointMetadataOutputStream {
    /// Flink's constructor: rejects an already-existing target up front,
    /// then opens a recoverable write to it. Dropping the result without
    /// calling [`close_and_finalize_checkpoint`](Self::close_and_finalize_checkpoint)
    /// is Flink's `close()`: it releases the open staging-file handle
    /// only (`LocalRecoverableFsDataOutputStream`'s own `Drop` glue, since
    /// nothing here is ever renamed into place), the same no-op cleanup
    /// `RecoverableStreamWrapper.cleanup()` has -- an abandoned staging
    /// file is reclaimed only by whatever deletes the checkpoint
    /// directory it lives in, not by this stream.
    pub fn new(
        fs: Arc<dyn LocalFileSystem>,
        metadata_file_path: PathBuf,
        exclusive_checkpoint_dir: PathBuf,
    ) -> io::Result<Self> {
        if fs.exists(&metadata_file_path)? {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "Target file {} already exists.",
                    metadata_file_path.display()
                ),
            ));
        }
        let writer = LocalRecoverableWriter::new(Arc::clone(&fs));
        let output = writer.open(&metadata_file_path)?;
        Ok(Self {
            fs,
            metadata_file_path,
            exclusive_checkpoint_dir,
            output,
        })
    }

    /// Flink's `getExclusiveCheckpointDir`.
    pub fn exclusive_checkpoint_dir(&self) -> &Path {
        &self.exclusive_checkpoint_dir
    }

    /// Flink's `closeAndFinalizeCheckpoint`: finalizes the metadata file
    /// and returns its handle.
    ///
    /// Flink reads `getPos()` on a best-effort basis before committing,
    /// silently keeping the earlier Flink-default size (0 for a fresh
    /// stream in Java) on a `getPos()` failure; `unwrap_or(0)` matches
    /// that default exactly, not just the "ignore the error" shape.
    /// `closeForCommit` (persist, close the stream) and `commit` (the
    /// rename) are one unguarded sequence in Flink's own
    /// `MetadataOutputStreamWrapper.closeForCommit`/`RecoverableStreamWrapper
    /// .closeForCommitAction`; a failure anywhere in that sequence is
    /// handled identically here, matching Flink's single `catch` around
    /// both steps.
    pub fn close_and_finalize_checkpoint(self) -> io::Result<FinalizedCheckpointMetadataFile> {
        let size = self.output.pos().unwrap_or(0);
        let metadata_file_path = self.metadata_file_path;
        let result = self
            .output
            .close_for_commit()
            .and_then(|committer| committer.commit());
        match result {
            Ok(()) => Ok(FinalizedCheckpointMetadataFile {
                metadata_handle: FileStateHandle::new(self.fs, metadata_file_path, size),
                exclusive_checkpoint_dir: self.exclusive_checkpoint_dir,
            }),
            Err(error) => {
                // Cleanup is Flink's `RecoverableStreamWrapper.cleanup()`:
                // an intentional no-op (see the module doc comment), so
                // there is nothing to delete here either; the staging
                // file is left exactly where the failed close/rename left
                // it, for whatever deletes the checkpoint directory.
                let kind = error.kind();
                Err(io::Error::new(
                    kind,
                    FinalizeError {
                        message: format!(
                            "Could not flush and close the file system output stream to {} in \
                             order to obtain the stream state handle",
                            metadata_file_path.display(),
                        ),
                        source: error,
                    },
                ))
            }
        }
    }
}

impl Write for FsCheckpointMetadataOutputStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.output.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

impl CheckpointMetadataOutputStream for FsCheckpointMetadataOutputStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        io::Write::write_all(self, bytes)
    }

    fn exclusive_checkpoint_dir(&self) -> Option<&Path> {
        Some(&self.exclusive_checkpoint_dir)
    }

    fn close_and_get_location(
        self: Box<Self>,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        let finalized = (*self).close_and_finalize_checkpoint()?;
        let file_system = Arc::clone(finalized.metadata_handle.file_system());
        let pointer =
            crate::state::filesystem::external_pointer(&finalized.exclusive_checkpoint_dir)?;
        Ok(Box::new(FsCompletedCheckpointStorageLocation::new(
            file_system,
            finalized.exclusive_checkpoint_dir,
            finalized.metadata_handle,
            pointer,
        )))
    }
}
