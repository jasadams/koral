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
// {FsCheckpointMetadataOutputStreamTest,CheckpointStateOutputStreamTest}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Every @TestTemplate in FsCheckpointMetadataOutputStreamTest, mapped to an
// existing test below. The class is parameterized over two `FileSystem`s,
// `FsWithRecoverableWriter` and `FsWithoutRecoverableWriter`; Koral's one
// local file system's recoverable writer is a synchronous, infallible
// construction (no fallible multi-backend registry lookup behind it, see
// `core::metadata_output_stream`'s module doc comment), so the
// `FsWithoutRecoverableWriter` parameterization can never run in this port
// and every case below is restricted to the `FsWithRecoverableWriter` one:
// - testFileExistence -> the_target_does_not_exist_until_finalized.
// - testCleanupWhenClosed -> dropping_without_finalizing_leaves_the_target_absent_and_the_staging_file_in_place
//   (also covers CheckpointStateOutputStreamTest's testCleanupWhenClosingStream
//   below, which pins the identical property for this same type).
// - testCleanupWhenCommitFailed -> finalizing_with_a_failing_close_returns_an_error_and_leaves_the_target_absent.
//
// `CheckpointStateOutputStreamTest` is parameterized over
// `CheckpointStateOutputStreamType`; `FileBasedState` is `FsCheckpointStateOutputStream`,
// already covered by tests/filesystem.rs. For the `FsCheckpointMetaData` case
// (this type):
// - testEmptyState -> an_empty_stream_still_creates_a_file_and_handle.
// - testWriteAndRead -> write_and_read_back_round_trips_mixed_single_and_array_writes.
// - testCleanupWhenClosingStream -> see testCleanupWhenClosed above.
// - testCleanupWhenFailingCloseAndGetHandle, testCloseDoesNotLock: skipped.
//   Both construct the stream through `FsWithoutRecoverableWriter`, the
//   same unreachable fallback parameterization skipped above; the second
//   also exercises concurrent access to a stream from two threads while a
//   `closeAndFinalizeCheckpoint` call is in progress on another, which
//   `close_and_finalize_checkpoint` taking `self` by value makes
//   impossible to even express, the same stronger, compile-time guarantee
//   already recorded for `LocalRecoverableFsDataOutputStream::close_for_commit`.
//
// Flink's defensive "already closed" `IOException` on a second
// `closeAndFinalizeCheckpoint()` call has no dedicated pinned test;
// `close_and_finalize_checkpoint` also takes `self` by value here, so
// calling it twice is a compile error, not a runtime one -- the same
// stronger guarantee, verified structurally (a second call simply does
// not compile) rather than by a runtime assertion.
//
// The remaining tests below are this port's own, covering the
// no-overwrite precondition and the exact
// metadata-handle path Flink's own tests already pin indirectly.

use koral_runtime::core::fs::{FsOutputStream, LocalFileSystem, StdFileSystem, WriteMode};
use koral_runtime::core::metadata_output_stream::FsCheckpointMetadataOutputStream;
use koral_runtime::state::storage::{CheckpointMetadataOutputStream, StreamStateHandle};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn std_fs() -> Arc<dyn LocalFileSystem> {
    Arc::new(StdFileSystem)
}

#[test]
fn the_target_does_not_exist_until_finalized() {
    let dir = tempfile::tempdir().unwrap();
    // Flink's own `baseFolder()`: a not-yet-existing, randomly named path
    // directly under the temp directory, used as the metadata file's own
    // path (not a directory containing it). `exclusiveCheckpointDir` is an
    // opaque value this stream never resolves itself (see the module doc
    // comment), so a bare placeholder is faithful.
    let path = dir.path().join("not-yet-created-target");
    let fs = std_fs();

    let mut stream = FsCheckpointMetadataOutputStream::new(
        Arc::clone(&fs),
        path.clone(),
        PathBuf::from("fooBarName"),
    )
    .unwrap();
    for _ in 0..100 {
        stream.write_all(&[0x42]).unwrap();
    }
    assert!(!fs.exists(&path).unwrap());

    let finalized = stream.close_and_finalize_checkpoint().unwrap();
    assert!(fs.exists(&path).unwrap());
    assert_eq!(finalized.metadata_handle.file_path(), path);
    assert_eq!(finalized.metadata_handle.state_size(), 100);
    assert_eq!(
        finalized.exclusive_checkpoint_dir,
        PathBuf::from("fooBarName")
    );
}

#[test]
fn an_empty_stream_still_creates_a_file_and_handle() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("folder");
    let path = folder.join("myFileName");
    let fs = std_fs();

    let stream =
        FsCheckpointMetadataOutputStream::new(Arc::clone(&fs), path.clone(), folder.clone())
            .unwrap();
    let finalized = stream.close_and_finalize_checkpoint().unwrap();

    assert_eq!(finalized.metadata_handle.file_path(), path);
    assert_eq!(finalized.metadata_handle.state_size(), 0);
    assert_eq!(finalized.exclusive_checkpoint_dir, folder);
    assert!(fs.exists(&path).unwrap());
    assert!(!path.is_dir());

    let mut input = finalized.metadata_handle.open_input_stream().unwrap();
    let mut buffer = Vec::new();
    input.read_to_end(&mut buffer).unwrap();
    assert!(buffer.is_empty());
}

#[test]
fn write_and_read_back_round_trips_mixed_single_and_array_writes() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("folder");
    let path = folder.join("fooBarName");
    let fs = std_fs();

    let data: Vec<u8> = (0..16945_u32).map(|i| (i % 251) as u8).collect();
    let mut stream =
        FsCheckpointMetadataOutputStream::new(Arc::clone(&fs), path.clone(), folder.clone())
            .unwrap();
    // Mixed single-byte and chunked array writes, like Flink's own
    // alternating `write(int)`/`write(byte[], off, len)` loop; Koral's
    // `write` has only the slice form, so this alternates slice lengths.
    let mut offset = 0;
    let mut chunk = 1;
    while offset < data.len() {
        let end = (offset + chunk).min(data.len());
        stream.write_all(&data[offset..end]).unwrap();
        offset = end;
        chunk = if chunk == 1 { 7 } else { 1 };
    }
    let finalized = stream.close_and_finalize_checkpoint().unwrap();
    assert_eq!(finalized.metadata_handle.state_size(), data.len() as i64);
    assert_eq!(finalized.exclusive_checkpoint_dir, folder);

    // (1) a stream opened from the handle holds the contents.
    let mut from_handle = Vec::new();
    finalized
        .metadata_handle
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut from_handle)
        .unwrap();
    assert_eq!(from_handle, data);

    // (2) the path itself points to a file with that content.
    let mut from_path = Vec::new();
    fs.open(&path).unwrap().read_to_end(&mut from_path).unwrap();
    assert_eq!(from_path, data);
}

/// A `LocalFileSystem` that records every path passed to `create`, so a
/// test can check what happened to the staging file after the fact.
struct RecordingFs {
    inner: StdFileSystem,
    created: std::sync::Mutex<Vec<PathBuf>>,
}

impl RecordingFs {
    fn only_created_path(&self) -> PathBuf {
        let created = self.created.lock().unwrap();
        assert_eq!(created.len(), 1, "expected exactly one create() call");
        created[0].clone()
    }
}

impl LocalFileSystem for RecordingFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        self.created.lock().unwrap().push(path.to_path_buf());
        self.inner.create(path, mode)
    }
    fn open(
        &self,
        path: &Path,
    ) -> std::io::Result<Box<dyn koral_runtime::state::StateInputStream>> {
        self.inner.open(path)
    }
    fn delete(&self, path: &Path) -> std::io::Result<()> {
        self.inner.delete(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        self.inner.exists(path)
    }
    fn rename_no_replace(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.inner.rename_no_replace(from, to)
    }
    fn file_size(&self, path: &Path) -> std::io::Result<i64> {
        self.inner.file_size(path)
    }
    fn truncate(&self, path: &Path, length: i64) -> std::io::Result<()> {
        self.inner.truncate(path, length)
    }
    fn open_for_append(&self, path: &Path) -> std::io::Result<(Box<dyn FsOutputStream>, i64)> {
        self.inner.open_for_append(path)
    }
    fn mkdirs(&self, path: &Path) -> std::io::Result<()> {
        self.inner.mkdirs(path)
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        self.inner.is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        self.inner.delete_directory(path, recursive)
    }
}

/// Flink's plain `close()` (never persisted or committed) releases only
/// the open file handle; the staging file itself is left on disk (see
/// `core::recoverable`'s own module doc comment). This pins both halves
/// of that claim: the target is never created, *and* the staging file
/// is not deleted either -- a stricter check than "the target does not
/// exist" alone, which an implementation that deletes the staging file
/// on drop would also satisfy.
#[test]
fn dropping_without_finalizing_leaves_the_target_absent_and_the_staging_file_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("folder");
    let path = folder.join("nonCreativeTestFileName");
    let fs = Arc::new(RecordingFs {
        inner: StdFileSystem,
        created: std::sync::Mutex::new(Vec::new()),
    });

    let mut stream = FsCheckpointMetadataOutputStream::new(
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        path.clone(),
        folder,
    )
    .unwrap();
    stream.write_all(&[1, 2, 3, 4, 5]).unwrap();
    let staging_file = fs.only_created_path();
    // No call to `close_and_finalize_checkpoint`: this is Flink's plain
    // `close()`, released here by dropping the stream.
    drop(stream);

    assert!(!fs.exists(&path).unwrap());
    assert!(
        fs.exists(&staging_file).unwrap(),
        "the staging file must be left on disk, not cleaned up"
    );
}

/// A `LocalFileSystem` whose created output streams fail to `close`,
/// simulating Flink's `FailingRecoverableFsStream` override to exercise
/// the `closeAndFinalizeCheckpoint` error path.
struct FailingCloseFs {
    inner: StdFileSystem,
}

struct FailingCloseOutputStream {
    inner: Box<dyn FsOutputStream>,
}

impl Write for FailingCloseOutputStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl FsOutputStream for FailingCloseOutputStream {
    fn pos(&self) -> std::io::Result<i64> {
        self.inner.pos()
    }
    fn sync(&self) -> std::io::Result<()> {
        self.inner.sync()
    }
    fn close(self: Box<Self>) -> std::io::Result<()> {
        // A distinctive kind, not `Other`/the wrapper's own default, so a
        // test can tell the original error's kind was actually preserved
        // rather than just happening to already match.
        Err(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "Test IOException.",
        ))
    }
}

impl LocalFileSystem for FailingCloseFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        Ok(Box::new(FailingCloseOutputStream {
            inner: self.inner.create(path, mode)?,
        }))
    }
    fn open(
        &self,
        path: &Path,
    ) -> std::io::Result<Box<dyn koral_runtime::state::StateInputStream>> {
        self.inner.open(path)
    }
    fn delete(&self, path: &Path) -> std::io::Result<()> {
        self.inner.delete(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        self.inner.exists(path)
    }
    fn rename_no_replace(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.inner.rename_no_replace(from, to)
    }
    fn file_size(&self, path: &Path) -> std::io::Result<i64> {
        self.inner.file_size(path)
    }
    fn truncate(&self, path: &Path, length: i64) -> std::io::Result<()> {
        self.inner.truncate(path, length)
    }
    fn open_for_append(&self, path: &Path) -> std::io::Result<(Box<dyn FsOutputStream>, i64)> {
        self.inner.open_for_append(path)
    }
    fn mkdirs(&self, path: &Path) -> std::io::Result<()> {
        self.inner.mkdirs(path)
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        self.inner.is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        self.inner.delete_directory(path, recursive)
    }
}

#[test]
fn finalizing_with_a_failing_close_returns_an_error_and_leaves_the_target_absent() {
    let dir = tempfile::tempdir().unwrap();
    let folder: PathBuf = dir.path().into();
    let path = folder.join("_metadata");
    let fs: Arc<dyn LocalFileSystem> = Arc::new(FailingCloseFs {
        inner: StdFileSystem,
    });

    let mut stream =
        FsCheckpointMetadataOutputStream::new(Arc::clone(&fs), path.clone(), folder).unwrap();
    for _ in 0..100 {
        stream.write_all(&[0x42]).unwrap();
    }

    let error = match stream.close_and_finalize_checkpoint() {
        Ok(_) => panic!("expected the failing close to surface as an error"),
        Err(error) => error,
    };
    // The wrapped error keeps the original close failure's kind (Flink's
    // `new IOException(message, e)` keeps `e` as the cause, not folded
    // into a generic kind), and the message is prefixed with Flink's own
    // text rather than replaced by or substituted for the raw cause.
    assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    assert!(
        error
            .to_string()
            .starts_with("Could not flush and close the file system output stream to"),
        "unexpected error: {error}"
    );
    assert!(
        error.to_string().contains(&path.display().to_string()),
        "unexpected error: {error}"
    );
    assert!(
        error
            .to_string()
            .contains("in order to obtain the stream state handle"),
        "unexpected error: {error}"
    );
    let source = std::error::Error::source(&error).expect("the original error is kept as source");
    assert!(
        source.to_string().contains("Test IOException."),
        "unexpected source: {source}"
    );
    // `Display` carries the message alone (Flink's `getMessage()`), not
    // the cause's text too: an error reporter that already walks
    // `source()` must not see the cause's text twice.
    assert!(
        !error.to_string().contains("Test IOException."),
        "the cause's text must not be duplicated into the top-level message: {error}"
    );
    assert!(!fs.exists(&path).unwrap());
}

/// A `LocalFileSystem` whose created output stream's `pos()` fails on
/// exactly its first call, then succeeds on every later call.
struct FirstPosFailsFs {
    inner: StdFileSystem,
}

struct FirstPosFailsOutputStream {
    inner: Box<dyn FsOutputStream>,
    pos_calls: std::sync::atomic::AtomicUsize,
}

impl Write for FirstPosFailsOutputStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl FsOutputStream for FirstPosFailsOutputStream {
    fn pos(&self) -> std::io::Result<i64> {
        let call = self
            .pos_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if call == 0 {
            Err(std::io::Error::other("Test getPos IOException."))
        } else {
            self.inner.pos()
        }
    }
    fn sync(&self) -> std::io::Result<()> {
        self.inner.sync()
    }
    fn close(self: Box<Self>) -> std::io::Result<()> {
        self.inner.close()
    }
}

impl LocalFileSystem for FirstPosFailsFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        Ok(Box::new(FirstPosFailsOutputStream {
            inner: self.inner.create(path, mode)?,
            pos_calls: std::sync::atomic::AtomicUsize::new(0),
        }))
    }
    fn open(
        &self,
        path: &Path,
    ) -> std::io::Result<Box<dyn koral_runtime::state::StateInputStream>> {
        self.inner.open(path)
    }
    fn delete(&self, path: &Path) -> std::io::Result<()> {
        self.inner.delete(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        self.inner.exists(path)
    }
    fn rename_no_replace(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.inner.rename_no_replace(from, to)
    }
    fn file_size(&self, path: &Path) -> std::io::Result<i64> {
        self.inner.file_size(path)
    }
    fn truncate(&self, path: &Path, length: i64) -> std::io::Result<()> {
        self.inner.truncate(path, length)
    }
    fn open_for_append(&self, path: &Path) -> std::io::Result<(Box<dyn FsOutputStream>, i64)> {
        self.inner.open_for_append(path)
    }
    fn mkdirs(&self, path: &Path) -> std::io::Result<()> {
        self.inner.mkdirs(path)
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        self.inner.is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        self.inner.delete_directory(path, recursive)
    }
}

/// Flink reads `getPos()` on a best-effort basis before committing,
/// catching and ignoring any exception and keeping the earlier default
/// size (`long size = 0`). A `pos()` failure limited to that one
/// best-effort read (not the later, non-best-effort calls inside
/// `persist`) must not fail the whole finalize: the checkpoint still
/// publishes, just with a reported size of `0` instead of the real byte
/// count.
#[test]
fn a_best_effort_pos_failure_still_publishes_with_a_zero_reported_size() {
    let dir = tempfile::tempdir().unwrap();
    let folder: PathBuf = dir.path().into();
    let path = folder.join("_metadata");
    let fs: Arc<dyn LocalFileSystem> = Arc::new(FirstPosFailsFs {
        inner: StdFileSystem,
    });

    let mut stream =
        FsCheckpointMetadataOutputStream::new(Arc::clone(&fs), path.clone(), folder.clone())
            .unwrap();
    for _ in 0..100 {
        stream.write_all(&[0x42]).unwrap();
    }

    let finalized = stream.close_and_finalize_checkpoint().unwrap();
    assert_eq!(finalized.metadata_handle.state_size(), 0);
    assert_eq!(finalized.exclusive_checkpoint_dir, folder);
    assert!(fs.exists(&path).unwrap());
    assert_eq!(std::fs::read(&path).unwrap(), vec![0x42; 100]);
}

#[test]
fn constructing_over_an_existing_target_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("_metadata");
    std::fs::write(&path, b"already here").unwrap();
    let fs = std_fs();

    let error = match FsCheckpointMetadataOutputStream::new(
        Arc::clone(&fs),
        path.clone(),
        dir.path().into(),
    ) {
        Ok(_) => panic!("expected the existing target to be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert!(
        error
            .to_string()
            .contains(&format!("Target file {} already exists.", path.display())),
        "unexpected error: {error}"
    );
    // The pre-existing content must be untouched.
    assert_eq!(std::fs::read(&path).unwrap(), b"already here");
}

#[test]
fn exclusive_checkpoint_dir_returns_the_constructor_argument() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("_metadata");
    let stream = FsCheckpointMetadataOutputStream::new(std_fs(), path, dir.path().into()).unwrap();
    assert_eq!(stream.exclusive_checkpoint_dir(), dir.path());
}

/// The generic `CheckpointMetadataOutputStream` trait's own
/// `exclusive_checkpoint_dir` -- a separate override from the inherent
/// method above, reachable by a caller holding only a boxed trait
/// object, such as `PendingCheckpoint::finalize_checkpoint` -- must
/// return the real directory too, not fall back to the trait's own
/// `None` default (which is correct for storage with no exclusive-
/// directory layout, but not for this one).
#[test]
fn the_trait_objects_exclusive_checkpoint_dir_matches_the_inherent_method() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("_metadata");
    let stream: Box<dyn CheckpointMetadataOutputStream> =
        Box::new(FsCheckpointMetadataOutputStream::new(std_fs(), path, dir.path().into()).unwrap());
    assert_eq!(stream.exclusive_checkpoint_dir(), Some(dir.path()));
}

/// An implementor that does not override `exclusive_checkpoint_dir` at
/// all, to pin the trait's own default separately from
/// `FsCheckpointMetadataOutputStream`'s override above: storage with no
/// exclusive-directory layout (the in-memory backend is one) must get
/// `None`, matching Flink's own `CheckpointMetadataOutputStream.getExclusiveCheckpointDir`
/// default, not some other directory a changed default might substitute.
struct NoExclusiveDirStream;

impl CheckpointMetadataOutputStream for NoExclusiveDirStream {
    fn write(&mut self, _bytes: &[u8]) -> std::io::Result<()> {
        Ok(())
    }

    fn close_and_get_location(
        self: Box<Self>,
    ) -> std::io::Result<Box<dyn koral_runtime::state::storage::CompletedCheckpointStorageLocation>>
    {
        unimplemented!("not exercised by this test")
    }
}

#[test]
fn the_trait_default_exclusive_checkpoint_dir_is_none() {
    let stream: Box<dyn CheckpointMetadataOutputStream> = Box::new(NoExclusiveDirStream);
    assert_eq!(stream.exclusive_checkpoint_dir(), None);
}
