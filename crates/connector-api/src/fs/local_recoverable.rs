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
// Modified for Koral from flink-core core/fs/local/
// {LocalRecoverable,LocalRecoverableWriter,LocalRecoverableFsDataOutputStream,
// LocalRecoverableSerializer}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The local implementation of Flink's recoverable writer: write to a hidden staging file,
//! then atomically publish it under its real name.
//!
//! [`LocalRecoverable`] is both Flink's `ResumeRecoverable` (resume an open write) and
//! `CommitRecoverable` (finish publishing a write already closed for commit): the same value
//! serves either purpose, as it does in Flink's `LocalRecoverable implements
//! CommitRecoverable, ResumeRecoverable`.
//!
//! A write's lifecycle: [`LocalRecoverableWriter::open`] creates a hidden staging file
//! (`.{name}.inprogress.{uuid}`, matching Flink's naming) next to the target and returns a
//! [`LocalRecoverableFsDataOutputStream`].
//! [`LocalRecoverableFsDataOutputStream::persist`] flushes and syncs the staging file and
//! returns a [`LocalRecoverable`] snapshot of it, usable to resume writing later (even from a
//! different process, given the same staging file) via [`LocalRecoverableWriter::recover`].
//! [`LocalRecoverableFsDataOutputStream::close_for_commit`] does the same, then closes the
//! stream and returns a [`LocalCommitter`], whose `commit` moves the staging file onto the
//! target and never replaces an existing target, atomically: a deliberately stricter-than-Flink
//! choice, since on Linux Flink's own rename there silently replaces one instead (see
//! [`LocalFileOperations::rename_no_replace`]). When an earlier move linked the target but could
//! not remove the staging name, the committer removes its own staging name on both commit
//! paths.
//!
//! A plain [`LocalRecoverableFsDataOutputStream::close`] (never persisted, never committed)
//! releases the open file handle only: matching Flink's own
//! `LocalRecoverableFsDataOutputStream.close`, the staging file itself is left on disk.
//! Flink's `requiresCleanupOfRecoverableState`/`cleanupRecoverableState` are both constantly
//! `false`/no-ops for the local writer; an abandoned staging file is reclaimed only by whatever
//! deletes the directory it lives in, not by this module.
//!
//! The concrete types keep `std::path` paths and their own methods, which the runtime's
//! checkpoint code calls directly; the `RecoverableWriter`, `RecoverableFsDataOutputStream` and
//! `RecoverableCommitter` traits are implemented on top of them, with the file system
//! [`Path`](super::Path) converted to a local path.

use super::Path as FsPath;
use super::file_io::{FsOutputStream, LocalFileOperations, WriteMode};
use super::recoverable::{
    CommitRecoverable, CommitRecoverableSerializer, RecoverableCommitter,
    RecoverableFsDataOutputStream, RecoverableWriter, ResumeRecoverable,
    ResumeRecoverableSerializer,
};
use crate::io::SimpleVersionedSerializer;
use std::fmt;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Flink `LocalRecoverable`: the staging file, its eventual target, and
/// the byte offset a resumed write should continue from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalRecoverable {
    target_file: PathBuf,
    temp_file: PathBuf,
    offset: i64,
}

impl LocalRecoverable {
    /// Flink's package-private constructor. Panics if `offset` is
    /// negative, matching Flink's `checkArgument(offset >= 0)`: this is a
    /// precondition on how this type is constructed internally, not a
    /// value ever decoded from an untrusted source without going through
    /// [`LocalRecoverable::deserialize`] first, which rejects a negative
    /// offset itself before this constructor would ever see it.
    pub fn new(target_file: PathBuf, temp_file: PathBuf, offset: i64) -> Self {
        assert!(offset >= 0, "offset must be >= 0");
        Self {
            target_file,
            temp_file,
            offset,
        }
    }

    pub fn target_file(&self) -> &Path {
        &self.target_file
    }

    pub fn temp_file(&self) -> &Path {
        &self.temp_file
    }

    pub const fn offset(&self) -> i64 {
        self.offset
    }

    /// Flink `LocalRecoverableSerializer.getVersion`: the version
    /// [`LocalRecoverable::serialize`]'s bytes are in, and the version a
    /// caller must pass back into [`LocalRecoverable::deserialize`].
    pub const SERIALIZER_VERSION: i32 = LOCAL_RECOVERABLE_SERIALIZER_VERSION;

    /// The serialized form `LocalRecoverableSerializer` writes: little
    /// endian (matching Flink's own choice here, unlike the big-endian
    /// convention this port otherwise uses elsewhere), magic number,
    /// offset, then each path's UTF-8 byte length and bytes.
    pub fn serialize(&self) -> io::Result<Vec<u8>> {
        let target_bytes = path_to_utf8(&self.target_file)?.as_bytes().to_vec();
        let temp_bytes = path_to_utf8(&self.temp_file)?.as_bytes().to_vec();
        let target_len = i32::try_from(target_bytes.len())
            .map_err(|_| io::Error::other("target file path exceeds the i32 length field"))?;
        let temp_len = i32::try_from(temp_bytes.len())
            .map_err(|_| io::Error::other("temp file path exceeds the i32 length field"))?;

        let mut out = Vec::with_capacity(20 + target_bytes.len() + temp_bytes.len());
        out.extend_from_slice(&LOCAL_RECOVERABLE_MAGIC_NUMBER.to_le_bytes());
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&target_len.to_le_bytes());
        out.extend_from_slice(&temp_len.to_le_bytes());
        out.extend_from_slice(&target_bytes);
        out.extend_from_slice(&temp_bytes);
        Ok(out)
    }

    /// Flink `LocalRecoverableSerializer.deserialize`. Every length and
    /// the offset are validated before use: a byte blob is read bounded
    /// by bytes actually available, never preallocated from its declared
    /// length, since this decodes recoverable state that may be corrupt
    /// or hostile.
    pub fn deserialize(version: i32, serialized: &[u8]) -> io::Result<Self> {
        if version != LOCAL_RECOVERABLE_SERIALIZER_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unrecognized version or corrupt state: {version}"),
            ));
        }
        let mut input = serialized;
        let magic = read_i32_le(&mut input, "magic number")?;
        if magic != LOCAL_RECOVERABLE_MAGIC_NUMBER {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Corrupt data: Unexpected magic number.",
            ));
        }
        let offset = read_i64_le(&mut input, "offset")?;
        if offset < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Corrupt data: negative offset {offset}."),
            ));
        }
        let target_len = read_bounded_len(&mut input, "target file path length")?;
        let temp_len = read_bounded_len(&mut input, "temp file path length")?;
        let target_bytes = read_bounded_bytes(&mut input, target_len, "target file path")?;
        let temp_bytes = read_bounded_bytes(&mut input, temp_len, "temp file path")?;

        let target_file = PathBuf::from(utf8_path(target_bytes, "target file path")?);
        let temp_file = PathBuf::from(utf8_path(temp_bytes, "temp file path")?);
        Ok(Self {
            target_file,
            temp_file,
            offset,
        })
    }
}

impl fmt::Display for LocalRecoverable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "LocalRecoverable {} @ {} -> {}",
            self.temp_file.display(),
            self.offset,
            self.target_file.display()
        )
    }
}

/// `_metadata` strings are UTF-8 (see `checkpoint::metadata`'s module doc
/// comment); a path that is not valid UTF-8 cannot be written losslessly.
fn path_to_utf8(path: &Path) -> io::Result<&str> {
    path.to_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "local recoverable cannot encode non-UTF-8 path '{}'",
                path.display()
            ),
        )
    })
}

fn utf8_path(bytes: Vec<u8>, field: &str) -> io::Result<String> {
    String::from_utf8(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, format!("{field} is not UTF-8")))
}

const LOCAL_RECOVERABLE_MAGIC_NUMBER: i32 = 0x1e74_4b57_u32 as i32;
const LOCAL_RECOVERABLE_SERIALIZER_VERSION: i32 = 1;

fn read_i32_le(input: &mut &[u8], field: &str) -> io::Result<i32> {
    let bytes: [u8; 4] = input
        .get(..4)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("not enough bytes for the {field}"),
            )
        })?
        .try_into()
        .expect("slice of length 4");
    *input = &input[4..];
    Ok(i32::from_le_bytes(bytes))
}

fn read_i64_le(input: &mut &[u8], field: &str) -> io::Result<i64> {
    let bytes: [u8; 8] = input
        .get(..8)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("not enough bytes for the {field}"),
            )
        })?
        .try_into()
        .expect("slice of length 8");
    *input = &input[8..];
    Ok(i64::from_le_bytes(bytes))
}

/// Reads a length that must not be negative; never used to preallocate
/// (see `read_bounded_bytes`).
fn read_bounded_len(input: &mut &[u8], field: &str) -> io::Result<usize> {
    let len = read_i32_le(input, field)?;
    usize::try_from(len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("corrupt local recoverable state: negative {field} {len}"),
        )
    })
}

/// Reads exactly `length` bytes, bounded by bytes actually available in
/// `input` (via `Vec::from` on a bounds-checked slice), not preallocated
/// from the untrusted declared length.
fn read_bounded_bytes(input: &mut &[u8], length: usize, field: &str) -> io::Result<Vec<u8>> {
    let slice = input.get(..length).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field}"),
        )
    })?;
    let bytes = slice.to_vec();
    *input = &input[length..];
    Ok(bytes)
}

/// Flink `LocalRecoverableWriter`.
pub struct LocalRecoverableWriter {
    fs: Arc<dyn LocalFileOperations>,
}

impl LocalRecoverableWriter {
    pub fn new(fs: Arc<dyn LocalFileOperations>) -> Self {
        Self { fs }
    }

    /// Flink's `open`: creates the staging file and returns a stream
    /// writing to it.
    ///
    /// `file_path` must have a parent directory component (even a bare
    /// `"."` qualifies): Flink's own `LocalFileOperations.pathToFile` first
    /// resolves a relative path against the current working directory,
    /// so a bare file name such as `"part-0"` still has a parent there.
    /// This port does not resolve against a working directory (every
    /// real caller already builds an absolute path from a known
    /// checkpoint directory), so the same bare file name has no parent
    /// component and panics instead, via
    /// `generate_staging_temp_file_path`'s own precondition.
    pub fn open(&self, file_path: &Path) -> io::Result<LocalRecoverableFsDataOutputStream> {
        let temp_file = self.generate_staging_temp_file_path(file_path)?;
        let output = self.fs.create(&temp_file, WriteMode::NoOverwrite)?;
        Ok(LocalRecoverableFsDataOutputStream {
            fs: Arc::clone(&self.fs),
            target_file: file_path.to_path_buf(),
            temp_file,
            output,
        })
    }

    /// Flink's `recover`: resumes an existing staging file at the
    /// recoverable's recorded offset.
    pub fn recover(
        &self,
        recoverable: &LocalRecoverable,
    ) -> io::Result<LocalRecoverableFsDataOutputStream> {
        if !self.fs.exists(recoverable.temp_file())? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("File Not Found: {}", recoverable.temp_file().display()),
            ));
        }
        let (output, current_length) = self.fs.open_for_append(recoverable.temp_file())?;
        if current_length < recoverable.offset() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "Missing data in tmp file: {}",
                    recoverable.temp_file().display()
                ),
            ));
        }
        self.fs
            .truncate(recoverable.temp_file(), recoverable.offset())?;
        // Re-open: the already-open append handle's own position does not
        // move when another handle truncates the same file (and `output`
        // itself has no exposed truncate), so the fresh handle below is
        // the one whose `pos()` correctly reflects the truncated length.
        drop(output);
        let (output, _) = self.fs.open_for_append(recoverable.temp_file())?;
        Ok(LocalRecoverableFsDataOutputStream {
            fs: Arc::clone(&self.fs),
            target_file: recoverable.target_file().to_path_buf(),
            temp_file: recoverable.temp_file().to_path_buf(),
            output,
        })
    }

    /// Flink's `recoverForCommit`: no I/O, just a committer that will act
    /// on `recoverable` when asked.
    pub fn recover_for_commit(&self, recoverable: LocalRecoverable) -> LocalCommitter {
        LocalCommitter {
            fs: Arc::clone(&self.fs),
            recoverable,
        }
    }

    /// Flink's `requiresCleanupOfRecoverableState`: always `false` for
    /// the local writer.
    pub const fn requires_cleanup_of_recoverable_state(&self) -> bool {
        false
    }

    /// Flink's `cleanupRecoverableState`: always a no-op, reporting no
    /// cleanup performed.
    pub fn cleanup_recoverable_state(&self, _recoverable: &LocalRecoverable) -> io::Result<bool> {
        Ok(false)
    }

    /// Flink's `supportsResume`: always `true` for the local writer.
    pub const fn supports_resume(&self) -> bool {
        true
    }

    /// Flink's `generateStagingTempFilePath`. The `targetFile` must not be
    /// a directory and must have a parent; both are precondition
    /// violations on how this is called internally (never driven by
    /// decoded, untrusted data), so they panic, matching Flink's
    /// `checkArgument`.
    fn generate_staging_temp_file_path(&self, target_file: &Path) -> io::Result<PathBuf> {
        assert!(!target_file.is_dir(), "targetFile must not be a directory");
        let parent = target_file
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty());
        let Some(parent) = parent else {
            panic!("targetFile must not be the root directory");
        };
        let name = target_file
            .file_name()
            .expect("targetFile must not be a directory")
            .to_string_lossy()
            .into_owned();
        loop {
            let candidate = parent.join(format!(
                ".{name}.inprogress.{}",
                crate::util::random_uuid_string()
            ));
            if !self.fs.exists(&candidate)? {
                return Ok(candidate);
            }
        }
    }
}

/// Flink `LocalRecoverableFsDataOutputStream`.
pub struct LocalRecoverableFsDataOutputStream {
    fs: Arc<dyn LocalFileOperations>,
    target_file: PathBuf,
    temp_file: PathBuf,
    output: Box<dyn FsOutputStream>,
}

impl Write for LocalRecoverableFsDataOutputStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.output.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

impl LocalRecoverableFsDataOutputStream {
    /// Flink's `getPos`.
    pub fn pos(&self) -> io::Result<i64> {
        self.output.pos()
    }

    /// Flink's `sync`.
    pub fn sync(&self) -> io::Result<()> {
        self.output.sync()
    }

    /// Flink's `persist`: flush, sync, and snapshot the current position.
    pub fn persist(&mut self) -> io::Result<LocalRecoverable> {
        self.flush()?;
        self.sync()?;
        Ok(LocalRecoverable::new(
            self.target_file.clone(),
            self.temp_file.clone(),
            self.pos()?,
        ))
    }

    /// Flink's `closeForCommit`: persist, close this stream, and return a
    /// committer for the resulting recoverable.
    pub fn close_for_commit(mut self) -> io::Result<LocalCommitter> {
        let recoverable = self.persist()?;
        self.output.close()?;
        Ok(LocalCommitter {
            fs: self.fs,
            recoverable,
        })
    }

    /// Flink's `close`: releases the open file handle only. Does not
    /// delete the staging file; see the module doc comment.
    pub fn close(self) -> io::Result<()> {
        self.output.close()
    }
}

/// Flink `LocalRecoverableFsDataOutputStream.LocalCommitter`.
pub struct LocalCommitter {
    fs: Arc<dyn LocalFileOperations>,
    recoverable: LocalRecoverable,
}

impl LocalCommitter {
    /// Flink's `commit`: the common, same-process case. Rejects trailing
    /// junk data (a write after this committer was built, without going
    /// through it) before the move. An existing target is an error and is never
    /// replaced.
    pub fn commit(&self) -> io::Result<()> {
        let actual_size = self.fs.file_size(self.recoverable.temp_file())?;
        if actual_size != self.recoverable.offset() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Cannot clean commit: File has trailing junk data.",
            ));
        }
        self.move_staging_file(self.recoverable.temp_file(), self.recoverable.target_file())
    }

    /// Moves the staging file onto the target. When both names already name one file
    /// (an earlier move linked the target and could not remove the staging name),
    /// the primitive succeeds without doing anything, and the committer removes its
    /// own staging name so that no leftover file remains next to the target.
    fn move_staging_file(&self, src: &Path, dest: &Path) -> io::Result<()> {
        self.fs.rename_no_replace(src, dest)?;
        if self.fs.is_second_link_of(src, dest) {
            self.fs.delete(src)?;
        }
        Ok(())
    }

    /// Flink's `commitAfterRecovery`: tolerates a commit that already
    /// happened (idempotent retry after a process restart).
    pub fn commit_after_recovery(&self) -> io::Result<()> {
        let src = self.recoverable.temp_file();
        let dest = self.recoverable.target_file();
        let expected_length = self.recoverable.offset();

        if self.fs.exists(src)? {
            let actual_length = self.fs.file_size(src)?;
            if actual_length > expected_length {
                // Trailing junk from a write that continued past this
                // committer's own recoverable: truncate it away.
                self.fs.truncate(src, expected_length)?;
            } else if actual_length < expected_length {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Missing data in tmp file: {}", src.display()),
                ));
            }
            // The source still exists: either nothing moved yet, or a move was
            // interrupted after the link, which `move_staging_file` completes by
            // removing the staging name.
            self.move_staging_file(src, dest)?;
        }
        // If neither exists: Flink leaves this as a no-op (a `TODO` in the
        // pinned source), matching that choice exactly rather than
        // inventing a new policy for it.
        Ok(())
    }

    /// Flink's `getRecoverable`.
    pub fn recoverable(&self) -> &LocalRecoverable {
        &self.recoverable
    }
}

impl CommitRecoverable for LocalRecoverable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn equals(&self, other: &dyn CommitRecoverable) -> bool {
        other
            .as_any()
            .downcast_ref::<LocalRecoverable>()
            .is_some_and(|other| other == self)
    }
}

impl ResumeRecoverable for LocalRecoverable {}

/// Flink `LocalRecoverableSerializer`: serializes a [`LocalRecoverable`], as either kind.
#[derive(Clone, Copy, Debug, Default)]
pub struct LocalRecoverableSerializer;

/// `LocalRecoverableWriter.castToLocalRecoverable`: the recoverable of another writer is an
/// `IllegalArgumentException`.
fn cast_to_local_recoverable(recoverable: &dyn CommitRecoverable) -> &LocalRecoverable {
    match recoverable.as_any().downcast_ref::<LocalRecoverable>() {
        Some(local) => local,
        None => panic!(
            "LocalFileSystem cannot recover recoverables of other file systems: {recoverable:?}"
        ),
    }
}

impl SimpleVersionedSerializer<Arc<dyn CommitRecoverable>> for LocalRecoverableSerializer {
    fn version(&self) -> i32 {
        LocalRecoverable::SERIALIZER_VERSION
    }

    fn serialize(&self, value: &Arc<dyn CommitRecoverable>) -> io::Result<Vec<u8>> {
        cast_to_local_recoverable(value.as_ref()).serialize()
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<Arc<dyn CommitRecoverable>> {
        Ok(Arc::new(LocalRecoverable::deserialize(version, bytes)?))
    }
}

impl SimpleVersionedSerializer<Arc<dyn ResumeRecoverable>> for LocalRecoverableSerializer {
    fn version(&self) -> i32 {
        LocalRecoverable::SERIALIZER_VERSION
    }

    fn serialize(&self, value: &Arc<dyn ResumeRecoverable>) -> io::Result<Vec<u8>> {
        let commit: &dyn CommitRecoverable = value.as_ref();
        cast_to_local_recoverable(commit).serialize()
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<Arc<dyn ResumeRecoverable>> {
        Ok(Arc::new(LocalRecoverable::deserialize(version, bytes)?))
    }
}

/// A file system [`Path`](FsPath) as a local path: the path component, or `.` when it is empty,
/// as `LocalFileSystem.pathToFile` reads it.
fn path_to_file(path: &FsPath) -> PathBuf {
    let local = path.get_path();
    if local.is_empty() {
        PathBuf::from(".")
    } else {
        PathBuf::from(local)
    }
}

impl RecoverableWriter for LocalRecoverableWriter {
    fn open(&self, path: &FsPath) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        Ok(Box::new(LocalRecoverableWriter::open(
            self,
            &path_to_file(path),
        )?))
    }

    fn recover(
        &self,
        resumable: &dyn ResumeRecoverable,
    ) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        let commit: &dyn CommitRecoverable = resumable;
        Ok(Box::new(LocalRecoverableWriter::recover(
            self,
            cast_to_local_recoverable(commit),
        )?))
    }

    fn requires_cleanup_of_recoverable_state(&self) -> bool {
        LocalRecoverableWriter::requires_cleanup_of_recoverable_state(self)
    }

    fn cleanup_recoverable_state(&self, resumable: &dyn ResumeRecoverable) -> io::Result<bool> {
        let commit: &dyn CommitRecoverable = resumable;
        LocalRecoverableWriter::cleanup_recoverable_state(self, cast_to_local_recoverable(commit))
    }

    fn recover_for_commit(
        &self,
        resumable: &dyn CommitRecoverable,
    ) -> io::Result<Box<dyn RecoverableCommitter>> {
        Ok(Box::new(LocalRecoverableWriter::recover_for_commit(
            self,
            cast_to_local_recoverable(resumable).clone(),
        )))
    }

    fn get_commit_recoverable_serializer(&self) -> CommitRecoverableSerializer {
        Arc::new(LocalRecoverableSerializer)
    }

    fn get_resume_recoverable_serializer(&self) -> ResumeRecoverableSerializer {
        Arc::new(LocalRecoverableSerializer)
    }

    fn supports_resume(&self) -> bool {
        LocalRecoverableWriter::supports_resume(self)
    }
}

impl FsOutputStream for LocalRecoverableFsDataOutputStream {
    fn pos(&self) -> io::Result<i64> {
        LocalRecoverableFsDataOutputStream::pos(self)
    }

    fn sync(&self) -> io::Result<()> {
        LocalRecoverableFsDataOutputStream::sync(self)
    }

    fn close(self: Box<Self>) -> io::Result<()> {
        LocalRecoverableFsDataOutputStream::close(*self)
    }
}

impl RecoverableFsDataOutputStream for LocalRecoverableFsDataOutputStream {
    fn persist(&mut self) -> io::Result<Arc<dyn ResumeRecoverable>> {
        Ok(Arc::new(LocalRecoverableFsDataOutputStream::persist(self)?))
    }

    fn close_for_commit(self: Box<Self>) -> io::Result<Box<dyn RecoverableCommitter>> {
        Ok(Box::new(
            LocalRecoverableFsDataOutputStream::close_for_commit(*self)?,
        ))
    }
}

impl RecoverableCommitter for LocalCommitter {
    fn commit(&self) -> io::Result<()> {
        LocalCommitter::commit(self)
    }

    fn commit_after_recovery(&self) -> io::Result<()> {
        LocalCommitter::commit_after_recovery(self)
    }

    fn get_recoverable(&self) -> Arc<dyn CommitRecoverable> {
        Arc::new(self.recoverable().clone())
    }
}
