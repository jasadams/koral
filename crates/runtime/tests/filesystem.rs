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
// {FsCheckpointStateOutputStreamTest,FsCheckpointStreamFactoryTest}.java and
// the FileStateHandle/RelativeFileStateHandle classes they exercise, at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Pinned test mapping:
// FsCheckpointStateOutputStreamTest:
// - testWrongParameters -> a_buffer_smaller_than_the_threshold_panics.
// - testEmptyState -> an_empty_stream_closes_without_a_handle.
// - testStateBelowMemThreshold/testStateOneBufferAboveThreshold/
//   testStateAboveMemThreshold/testZeroThreshold -> run_test (same four
//   byte/buffer/threshold combinations, same expected handle kind, plus the
//   state_size/relative_path assertions run_test now makes); an added
//   state_exactly_at_the_threshold_is_inlined_at_close covers the `<=`
//   boundary at close, which none of the four pinned byte counts lands on.
// - testGetPos -> the_streams_position_tracks_buffered_and_flushed_bytes.
// - testCleanupWhenClosingStream -> dropping_without_a_handle_deletes_exactly_the_created_path.
// - testCleanupWhenFailingCloseAndGetHandle -> a_failing_close_deletes_exactly_the_created_path_and_fails.
// - testWriteFailsFastWhenClosed: skipped; `close_and_get_handle` consumes
//   the stream and dropping is the only other close path, so a `write` after
//   either is a compile error, not a runtime one.
// - testMixedBelowAndAboveThreshold -> mixed_below_and_above_threshold_streams_discard_correctly
//   (stream1-stream3 and their discard/directory-emptiness assertions);
//   stream4's try-with-resources is `Drop`, exercised throughout this file,
//   not a distinct case; stream5's "close(), then closeAndGetHandle()
//   throws" has no Rust equivalent for the same reason as
//   testWriteFailsFastWhenClosed (no separate close() to call first).
// - the `relativePaths = {true, false}` parameterisation: every other
//   stream test uses `true`; allow_relative_paths_false_produces_an_absolute_file_handle
//   covers `false` directly.
// - testStreamDoesNotTryToCleanUpParentOnError -> a_create_failure_never_calls_delete_and_leaves_the_directory_alone.
// - testCleanupWhenCloseableRegistryClosedBeforeCreatingStream: skipped;
//   `CloseableRegistry` is deferred.
// - createStream's ten-attempt retry (exercised indirectly by several
//   pinned tests, but not asserted on its own in any of them) ->
//   create_stream_retries_up_to_ten_times_then_succeeds,
//   create_stream_gives_up_after_ten_attempts,
//   create_stream_uses_a_fresh_name_on_every_attempt. A failing `sync` ->
//   a_failing_sync_fails_close_and_get_handle.
//
// FsCheckpointStreamFactoryTest:
// - testWriteFlushesIfAboveThreshold -> a_write_at_or_above_threshold_flushes_immediately.
// - testExclusiveStateHasRelativePathHandles -> exclusive_scope_gets_relative_file_handles.
// - testSharedStateHasAbsolutePathHandles -> shared_scope_gets_absolute_file_handles.
// - testEntropyMakesExclusiveStateAbsolutePaths/testFSWithDisabledEntropyHasRelativePaths:
//   skipped; entropy injection is deferred, and Koral's factory always
//   behaves like Flink's disabled-entropy case, already covered by
//   exclusive_scope_gets_relative_file_handles.
// - testFlushUnderThreshold/testFlushAboveThreshold -> flush_under_and_above_threshold.
// - the_factory_grows_the_buffer_to_at_least_the_threshold and
//   the_factory_rejects_a_threshold_above_the_maximum have no pinned
//   counterpart (Flink's own constructor takes an already-computed buffer
//   size and has no equivalent max-threshold guard at the factory layer);
//   added because this port computes `write_buffer_size.max(threshold)`.
//
// FileStateHandleTest (no RelativeFileStateHandleTest at the pin):
// - testDisposeDoesNotDeleteParentDirectory -> discarding_deletes_exactly_the_handles_own_path_not_a_parent.
// - testDiscardStateForNonExistingFileWithoutAnErrorBeingExposedByTheFileSystem
//   -> discarding_does_not_call_exists_when_delete_succeeds.
// - testDiscardStateForNonExistingFileWithDeleteCallReturningFalse: Rust's
//   `delete` is `Result`-based, with no Java-style boolean "false but no
//   exception" outcome; this collapses into the delete-Err case below.
// - testDiscardStateForNonExistingFileWithEDeleteCallFailing and
//   testDiscardStateWithDeletionFailureThroughException (and the
//   return-value variant, which collapses the same way) ->
//   a_delete_failure_is_surfaced_only_when_the_file_still_exists and
//   discarding_an_already_deleted_file_is_not_an_error.
// - testCollectSizeStats: skipped; `collect_size_stats`/the
//   `StateObjectSizeStatsCollector` toolset is deferred (see
//   docs/flink-port.md). `equals`/`hashCode` (on both `FileStateHandle` and
//   `RelativeFileStateHandle`, the latter also comparing `relativePath`) are
//   deferred with the same `StreamStateHandle` equality row.

use koral_runtime::core::fs::{FsOutputStream, LocalFileSystem, StdFileSystem, WriteMode};
use koral_runtime::state::{
    CheckpointStateOutputStream, CheckpointStreamFactory, CheckpointedStateScope, FileStateHandle,
    FsCheckpointStateOutputStream, FsCheckpointStreamFactory, RelativeFileStateHandle, StateObject,
    StreamStateHandle,
};
use std::io;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
#[should_panic(expected = "buffer size")]
fn a_buffer_smaller_than_the_threshold_panics() {
    let dir = tempfile::tempdir().unwrap();
    let _ = FsCheckpointStateOutputStream::new(
        dir.path().to_path_buf(),
        Arc::new(StdFileSystem),
        4000,
        5000,
        true,
    );
}

#[test]
fn an_empty_stream_closes_without_a_handle() {
    let dir = tempfile::tempdir().unwrap();
    let stream = Box::new(FsCheckpointStateOutputStream::new(
        dir.path().to_path_buf(),
        Arc::new(StdFileSystem),
        1024,
        512,
        true,
    ));
    assert!(stream.close_and_get_handle().unwrap().is_none());
}

/// Flink's class is parameterised over `relativePaths = {true, false}`;
/// every other stream test in this file uses `true` (reached directly
/// through its own constructor argument, as `exclusive_scope_gets_relative_file_handles`
/// exercises it through the factory). This is the `false` case run directly
/// through the stream's own constructor, matching the parameterisation.
#[test]
fn allow_relative_paths_false_produces_an_absolute_file_handle() {
    let dir = tempfile::tempdir().unwrap();
    let mut stream: Box<dyn CheckpointStateOutputStream> =
        Box::new(FsCheckpointStateOutputStream::new(
            dir.path().to_path_buf(),
            Arc::new(StdFileSystem),
            4,
            0,
            false,
        ));
    stream.write(&[0u8; 5]).unwrap();
    let handle = stream.close_and_get_handle().unwrap().unwrap();
    assert!(
        handle.as_any().downcast_ref::<FileStateHandle>().is_some(),
        "allow_relative_paths = false produces an absolute FileStateHandle"
    );
    assert!(
        handle
            .as_any()
            .downcast_ref::<RelativeFileStateHandle>()
            .is_none()
    );
}

fn run_test(num_bytes: usize, buffer_size: usize, threshold: usize, expect_file: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut stream: Box<dyn CheckpointStateOutputStream> =
        Box::new(FsCheckpointStateOutputStream::new(
            dir.path().to_path_buf(),
            Arc::new(StdFileSystem),
            buffer_size,
            threshold,
            true,
        ));

    let original: Vec<u8> = (0..num_bytes).map(|i| (i % 251) as u8).collect();
    let mut pos = 0usize;
    let mut toggle = false;
    while pos < original.len() {
        toggle = !toggle;
        if toggle {
            stream.write(&original[pos..pos + 1]).unwrap();
            pos += 1;
        } else {
            let num = ((pos * 7 + 3) % (original.len() - pos + 1))
                .max(1)
                .min(original.len() - pos);
            stream.write(&original[pos..pos + num]).unwrap();
            pos += num;
        }
    }

    let handle = stream.close_and_get_handle().unwrap().unwrap();
    assert_eq!(handle.state_size(), num_bytes as i64);
    if expect_file {
        let relative = handle
            .as_any()
            .downcast_ref::<RelativeFileStateHandle>()
            .expect("expected a relative file handle for {num_bytes} bytes");
        assert_eq!(
            relative.relative_path(),
            relative.file_path().file_name().unwrap().to_str().unwrap(),
            "the relative path names the actual created file"
        );
    } else {
        assert!(
            handle
                .as_any()
                .downcast_ref::<koral_runtime::state::ByteStreamStateHandle>()
                .is_some(),
            "expected an in-memory handle for {num_bytes} bytes"
        );
    }

    let mut read_back = Vec::new();
    handle
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut read_back)
        .unwrap();
    assert_eq!(read_back, original);

    handle
        .discard_state()
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();
}

#[test]
fn state_below_the_memory_threshold_stays_in_memory() {
    run_test(999, 1024, 1000, false);
}

/// Flink names the inline handle with `createStatePath().toString()`, the
/// full would-be file path, not a bare random name.
#[test]
fn an_inline_handles_name_is_the_full_would_be_path() {
    let dir = tempfile::tempdir().unwrap();
    let mut stream: Box<dyn CheckpointStateOutputStream> =
        Box::new(FsCheckpointStateOutputStream::new(
            dir.path().to_path_buf(),
            Arc::new(StdFileSystem),
            1024,
            1000,
            true,
        ));
    stream.write(&[0u8; 10]).unwrap();
    let handle = stream.close_and_get_handle().unwrap().unwrap();
    let id = handle.stream_state_handle_id();
    assert!(
        id.as_str()
            .starts_with(&format!("{}", dir.path().display())),
        "the inline handle's id starts with the base path: {id:?}"
    );
}

#[test]
fn state_one_buffer_above_the_threshold_is_a_file() {
    run_test(896, 1024, 15, true);
}

#[test]
fn state_above_the_memory_threshold_is_a_file() {
    run_test(576446, 259, 17, true);
}

#[test]
fn a_zero_threshold_always_produces_a_file() {
    run_test(16678, 4096, 0, true);
}

/// Flink's close inline check is `pos <= localStateThreshold`: exactly at
/// the threshold still inlines, matching the construction-time `<=` boundary
/// (unlike `flush`, this boundary has no pinned test, since none of the
/// `runTest` byte counts land exactly on their threshold).
#[test]
fn state_exactly_at_the_threshold_is_inlined_at_close() {
    run_test(17, 1024, 17, false);
}

#[test]
fn the_streams_position_tracks_buffered_and_flushed_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let mut stream = FsCheckpointStateOutputStream::new(
        dir.path().to_path_buf(),
        Arc::new(StdFileSystem),
        31,
        17,
        true,
    );

    for i in 0..64i64 {
        assert_eq!(stream.pos().unwrap(), i);
        stream.write(&[0x42]).unwrap();
    }
    let stream: Box<dyn CheckpointStateOutputStream> = Box::new(stream);
    stream.close_and_get_handle().unwrap();

    let mut stream = FsCheckpointStateOutputStream::new(
        dir.path().to_path_buf(),
        Arc::new(StdFileSystem),
        31,
        17,
        true,
    );
    let data = b"testme!";
    for i in 0..7i64 {
        assert_eq!(stream.pos().unwrap(), i * (1 + data.len() as i64));
        stream.write(&[0x42]).unwrap();
        stream.write(data).unwrap();
    }
    let stream: Box<dyn CheckpointStateOutputStream> = Box::new(stream);
    stream.close_and_get_handle().unwrap();
}

/// A `LocalFileSystem` whose `create` always returns a controllable fake
/// output stream, recording every path passed to `create`/`delete`, like
/// Flink's Mockito fakes (which `verify(fs).delete(eq(pathCaptor.getValue()),
/// ...)` against the path captured from `create`).
struct FakeFileSystem {
    close_fails: bool,
    sync_fails: bool,
    create_failures_remaining: std::sync::atomic::AtomicUsize,
    created_paths: std::sync::Mutex<Vec<PathBuf>>,
    attempted_paths: std::sync::Mutex<Vec<PathBuf>>,
    deleted_paths: std::sync::Mutex<Vec<PathBuf>>,
}

impl FakeFileSystem {
    fn new() -> Self {
        Self {
            close_fails: false,
            sync_fails: false,
            create_failures_remaining: std::sync::atomic::AtomicUsize::new(0),
            created_paths: std::sync::Mutex::new(Vec::new()),
            attempted_paths: std::sync::Mutex::new(Vec::new()),
            deleted_paths: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn delete_calls(&self) -> usize {
        self.deleted_paths.lock().unwrap().len()
    }

    fn only_created_path(&self) -> PathBuf {
        let created = self.created_paths.lock().unwrap();
        assert_eq!(created.len(), 1, "expected exactly one create() call");
        created[0].clone()
    }
}

struct FakeOutputStream {
    close_fails: bool,
    sync_fails: bool,
}

impl io::Write for FakeOutputStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl FsOutputStream for FakeOutputStream {
    fn pos(&self) -> io::Result<i64> {
        Ok(0)
    }

    fn sync(&self) -> io::Result<()> {
        if self.sync_fails {
            Err(io::Error::other("Test sync IOException."))
        } else {
            Ok(())
        }
    }

    fn close(self: Box<Self>) -> io::Result<()> {
        if self.close_fails {
            Err(io::Error::other("Test IOException."))
        } else {
            Ok(())
        }
    }
}

impl LocalFileSystem for FakeFileSystem {
    fn create(&self, path: &Path, _mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>> {
        self.attempted_paths
            .lock()
            .unwrap()
            .push(path.to_path_buf());
        let remaining = self.create_failures_remaining.load(Ordering::SeqCst);
        if remaining > 0 {
            self.create_failures_remaining
                .store(remaining - 1, Ordering::SeqCst);
            return Err(io::Error::other("Test create IOException."));
        }
        self.created_paths.lock().unwrap().push(path.to_path_buf());
        Ok(Box::new(FakeOutputStream {
            close_fails: self.close_fails,
            sync_fails: self.sync_fails,
        }))
    }

    fn open(&self, _path: &Path) -> io::Result<Box<dyn koral_runtime::state::StateInputStream>> {
        unreachable!("not exercised by these tests")
    }

    fn delete(&self, path: &Path) -> io::Result<()> {
        self.deleted_paths.lock().unwrap().push(path.to_path_buf());
        Ok(())
    }

    fn exists(&self, _path: &Path) -> io::Result<bool> {
        Ok(false)
    }

    fn rename_no_replace(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        unreachable!("not exercised by these tests")
    }

    fn file_size(&self, _path: &Path) -> io::Result<i64> {
        unreachable!("not exercised by these tests")
    }

    fn truncate(&self, _path: &Path, _length: i64) -> io::Result<()> {
        unreachable!("not exercised by these tests")
    }

    fn open_for_append(&self, _path: &Path) -> io::Result<(Box<dyn FsOutputStream>, i64)> {
        unreachable!("not exercised by these tests")
    }

    fn mkdirs(&self, _path: &Path) -> io::Result<()> {
        unreachable!("not exercised by these tests")
    }

    fn is_dir(&self, _path: &Path) -> io::Result<bool> {
        unreachable!("not exercised by these tests")
    }

    fn delete_directory(&self, _path: &Path, _recursive: bool) -> io::Result<()> {
        unreachable!("not exercised by these tests")
    }
}

#[test]
fn dropping_without_a_handle_deletes_exactly_the_created_path() {
    let fs = Arc::new(FakeFileSystem::new());
    let mut stream = FsCheckpointStateOutputStream::new(
        PathBuf::from("/does-not-matter/base"),
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        4,
        0,
        true,
    );
    stream.write(&[1, 2, 3, 4, 5]).unwrap();
    let created_path = fs.only_created_path();

    drop(stream);

    assert_eq!(fs.delete_calls(), 1);
    assert_eq!(fs.deleted_paths.lock().unwrap()[0], created_path);
    assert_ne!(created_path, PathBuf::from("/does-not-matter/base"));
}

#[test]
fn a_failing_close_deletes_exactly_the_created_path_and_fails() {
    let mut fs = FakeFileSystem::new();
    fs.close_fails = true;
    let fs = Arc::new(fs);
    let mut stream = FsCheckpointStateOutputStream::new(
        PathBuf::from("/does-not-matter/base"),
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        4,
        0,
        true,
    );
    stream.write(&[1, 2, 3, 4, 5]).unwrap();
    let created_path = fs.only_created_path();
    let stream: Box<dyn CheckpointStateOutputStream> = Box::new(stream);

    assert!(stream.close_and_get_handle().is_err());
    assert_eq!(fs.delete_calls(), 1);
    assert_eq!(fs.deleted_paths.lock().unwrap()[0], created_path);
    assert_ne!(created_path, PathBuf::from("/does-not-matter/base"));
}

#[test]
fn a_failing_sync_fails_close_and_get_handle() {
    let mut fs = FakeFileSystem::new();
    fs.sync_fails = true;
    let fs = Arc::new(fs);
    let mut stream = FsCheckpointStateOutputStream::new(
        PathBuf::from("/does-not-matter"),
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        4,
        0,
        true,
    );
    stream.write(&[1, 2, 3, 4, 5]).unwrap();
    let stream: Box<dyn CheckpointStateOutputStream> = Box::new(stream);

    assert!(stream.close_and_get_handle().is_err());
    assert_eq!(
        fs.delete_calls(),
        1,
        "a failing sync also discards the file"
    );
}

#[test]
fn create_stream_retries_up_to_ten_times_then_succeeds() {
    let mut fs = FakeFileSystem::new();
    fs.create_failures_remaining = std::sync::atomic::AtomicUsize::new(9);
    let fs = Arc::new(fs);
    let mut stream = FsCheckpointStateOutputStream::new(
        PathBuf::from("/does-not-matter"),
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        4,
        0,
        true,
    );

    stream.write(&[1, 2, 3, 4, 5]).unwrap();
    assert_eq!(
        fs.created_paths.lock().unwrap().len(),
        1,
        "the tenth attempt succeeds"
    );
}

#[test]
fn create_stream_gives_up_after_ten_attempts() {
    let mut fs = FakeFileSystem::new();
    fs.create_failures_remaining = std::sync::atomic::AtomicUsize::new(usize::MAX);
    let fs = Arc::new(fs);
    let mut stream = FsCheckpointStateOutputStream::new(
        PathBuf::from("/does-not-matter"),
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        4,
        0,
        true,
    );

    let error = stream.write(&[1, 2, 3, 4, 5]).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Could not open output stream for state backend"),
        "{error}"
    );
    assert_eq!(fs.created_paths.lock().unwrap().len(), 0);
    assert_eq!(
        fs.attempted_paths.lock().unwrap().len(),
        10,
        "exactly ten attempts, no more and no fewer"
    );
}

#[test]
fn create_stream_uses_a_fresh_name_on_every_attempt() {
    // Forces several failed attempts within one `create_stream` call, so
    // the attempted names are checked for freshness within a single call,
    // not only across separate streams.
    let mut fs = FakeFileSystem::new();
    fs.create_failures_remaining = std::sync::atomic::AtomicUsize::new(5);
    let fs = Arc::new(fs);
    let mut stream = FsCheckpointStateOutputStream::new(
        PathBuf::from("/base"),
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        4,
        0,
        true,
    );
    stream.write(&[0u8; 5]).unwrap();

    let attempted = fs.attempted_paths.lock().unwrap();
    assert_eq!(attempted.len(), 6, "five failures then a success");
    let unique: std::collections::HashSet<_> = attempted.iter().collect();
    assert_eq!(
        unique.len(),
        attempted.len(),
        "every attempt within one create_stream call uses a fresh name"
    );
}

#[test]
fn mixed_below_and_above_threshold_streams_discard_correctly() {
    let dir = tempfile::tempdir().unwrap();
    let state1 = vec![7u8; 1_274_673];
    let state2 = vec![9u8; 1];
    let state3: Vec<u8> = Vec::new();
    let state4 = vec![3u8; 177];

    let make_stream = || {
        Box::new(FsCheckpointStateOutputStream::new(
            dir.path().to_path_buf(),
            Arc::new(StdFileSystem),
            1024,
            15,
            true,
        )) as Box<dyn CheckpointStateOutputStream>
    };

    let mut stream1 = make_stream();
    let mut stream2 = make_stream();
    let mut stream3 = make_stream();
    stream1.write(&state1).unwrap();
    stream2.write(&state2).unwrap();
    stream3.write(&state3).unwrap();

    let handle1 = stream1.close_and_get_handle().unwrap().unwrap();
    let handle2 = stream2.close_and_get_handle().unwrap().unwrap();
    let handle3 = stream3.close_and_get_handle().unwrap();
    assert!(
        handle1
            .as_any()
            .downcast_ref::<RelativeFileStateHandle>()
            .is_some(),
        "the large state is a file handle"
    );
    assert!(
        handle2
            .as_any()
            .downcast_ref::<koral_runtime::state::ByteStreamStateHandle>()
            .is_some(),
        "the one-byte state stays in memory"
    );
    assert!(handle3.is_none(), "nothing was written to stream3");

    let mut stream4 = make_stream();
    stream4.write(&state4).unwrap();
    let handle4 = stream4.close_and_get_handle().unwrap().unwrap();

    let mut read_back = Vec::new();
    handle1
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut read_back)
        .unwrap();
    assert_eq!(read_back, state1);
    handle1
        .discard_state()
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();
    assert!(!directory_is_empty(dir.path()));

    handle2
        .discard_state()
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();
    assert!(!directory_is_empty(dir.path()));

    let mut read_back4 = Vec::new();
    handle4
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut read_back4)
        .unwrap();
    assert_eq!(read_back4, state4);
    handle4
        .discard_state()
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();
    assert!(directory_is_empty(dir.path()));
}

fn directory_is_empty(path: &Path) -> bool {
    std::fs::read_dir(path).unwrap().next().is_none()
}

#[test]
#[cfg(unix)]
fn a_create_failure_never_calls_delete_and_leaves_the_directory_alone() {
    use std::os::unix::fs::PermissionsExt;

    /// Restores the directory's original permissions on drop, so a failed
    /// assertion (panic) cannot leave an unwritable temporary directory
    /// behind for `TempDir` to fail to clean up.
    struct RestorePermissions {
        path: PathBuf,
        original: std::fs::Permissions,
    }
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.path, self.original.clone());
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let directory_path = dir.path().to_path_buf();
    let original = std::fs::metadata(&directory_path).unwrap().permissions();
    let _restore = RestorePermissions {
        path: directory_path.clone(),
        original: original.clone(),
    };

    let mut read_only = original.clone();
    read_only.set_mode(0o500);
    std::fs::set_permissions(&directory_path, read_only).unwrap();

    // Flink's own test skips (`assumeThat`) when the platform does not
    // enforce the permission change, for example when running as root.
    let probe_path = directory_path.join("writability-probe");
    if std::fs::write(&probe_path, b"probe").is_ok() {
        let _ = std::fs::remove_file(&probe_path);
        eprintln!(
            "skipping a_create_failure_never_calls_delete_and_leaves_the_directory_alone: \
             the directory is still writable after chmod (running as root, or the platform \
             does not enforce permissions)"
        );
        return;
    }

    let delete_calls = Arc::new(AtomicUsize::new(0));
    struct CountingDeleteFs {
        inner: StdFileSystem,
        delete_calls: Arc<AtomicUsize>,
    }
    impl LocalFileSystem for CountingDeleteFs {
        fn create(&self, path: &Path, mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>> {
            self.inner.create(path, mode)
        }
        fn open(&self, path: &Path) -> io::Result<Box<dyn koral_runtime::state::StateInputStream>> {
            self.inner.open(path)
        }
        fn delete(&self, path: &Path) -> io::Result<()> {
            self.delete_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.delete(path)
        }
        fn exists(&self, path: &Path) -> io::Result<bool> {
            self.inner.exists(path)
        }
        fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.inner.rename_no_replace(from, to)
        }
        fn file_size(&self, path: &Path) -> io::Result<i64> {
            self.inner.file_size(path)
        }
        fn truncate(&self, path: &Path, length: i64) -> io::Result<()> {
            self.inner.truncate(path, length)
        }
        fn open_for_append(&self, path: &Path) -> io::Result<(Box<dyn FsOutputStream>, i64)> {
            self.inner.open_for_append(path)
        }
        fn mkdirs(&self, path: &Path) -> io::Result<()> {
            self.inner.mkdirs(path)
        }
        fn is_dir(&self, path: &Path) -> io::Result<bool> {
            self.inner.is_dir(path)
        }
        fn delete_directory(&self, path: &Path, recursive: bool) -> io::Result<()> {
            self.inner.delete_directory(path, recursive)
        }
    }
    let fs = Arc::new(CountingDeleteFs {
        inner: StdFileSystem,
        delete_calls: Arc::clone(&delete_calls),
    });

    let mut stream1 = Box::new(FsCheckpointStateOutputStream::new(
        directory_path.clone(),
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        1024,
        1,
        true,
    )) as Box<dyn CheckpointStateOutputStream>;
    let mut stream2 = Box::new(FsCheckpointStateOutputStream::new(
        directory_path.clone(),
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        1024,
        1,
        true,
    )) as Box<dyn CheckpointStateOutputStream>;

    stream1.write(&[0u8; 61]).unwrap();
    stream2.write(&[0u8; 61]).unwrap();

    assert!(stream1.close_and_get_handle().is_err());
    drop(stream2);

    assert_eq!(delete_calls.load(Ordering::SeqCst), 0);
    assert!(directory_path.exists());
    assert!(directory_path.is_dir());
}

#[test]
#[cfg(not(unix))]
fn a_create_failure_never_calls_delete_and_leaves_the_directory_alone() {
    // Flink's own test does not run reliably on non-unix platforms either
    // (it skips there); this port only exercises it on unix.
}

fn make_factory(
    exclusive_dir: &Path,
    shared_dir: &Path,
    file_state_threshold: usize,
) -> FsCheckpointStreamFactory {
    FsCheckpointStreamFactory::new(
        Arc::new(StdFileSystem),
        exclusive_dir.to_path_buf(),
        shared_dir.to_path_buf(),
        file_state_threshold,
        4096,
    )
}

/// The factory's buffer size is `write_buffer_size.max(file_state_threshold)`;
/// a threshold above the write-buffer size must still produce a working
/// stream (not one whose buffer is smaller than its own inline threshold,
/// which `FsCheckpointStateOutputStream::new` would reject).
#[test]
fn the_factory_grows_the_buffer_to_at_least_the_threshold() {
    let exclusive_dir = tempfile::tempdir().unwrap();
    let shared_dir = tempfile::tempdir().unwrap();
    let factory = FsCheckpointStreamFactory::new(
        Arc::new(StdFileSystem),
        exclusive_dir.path().to_path_buf(),
        shared_dir.path().to_path_buf(),
        100,
        10,
    );
    let mut stream =
        factory.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive);
    stream.write(&[0u8; 50]).unwrap();
    let stream: Box<dyn CheckpointStateOutputStream> = Box::new(stream);
    let handle = stream.close_and_get_handle().unwrap().unwrap();
    assert!(
        handle
            .as_any()
            .downcast_ref::<koral_runtime::state::ByteStreamStateHandle>()
            .is_some(),
        "50 bytes stays inline below the 100-byte threshold, which requires \
         the buffer to have grown past the 10-byte write_buffer_size"
    );
}

#[test]
#[should_panic(expected = "cannot be larger than")]
fn the_factory_rejects_a_threshold_above_the_maximum() {
    let exclusive_dir = tempfile::tempdir().unwrap();
    let shared_dir = tempfile::tempdir().unwrap();
    let _ = FsCheckpointStreamFactory::new(
        Arc::new(StdFileSystem),
        exclusive_dir.path().to_path_buf(),
        shared_dir.path().to_path_buf(),
        koral_runtime::state::MAX_FILE_STATE_THRESHOLD + 1,
        4096,
    );
}

#[test]
fn a_write_at_or_above_threshold_flushes_immediately() {
    let exclusive_dir = tempfile::tempdir().unwrap();
    let shared_dir = tempfile::tempdir().unwrap();
    let threshold = 100usize;
    let factory = FsCheckpointStreamFactory::new(
        Arc::new(StdFileSystem),
        exclusive_dir.path().to_path_buf(),
        shared_dir.path().to_path_buf(),
        threshold,
        threshold,
    );
    let mut stream: Box<dyn CheckpointStateOutputStream> =
        Box::new(factory.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive));

    stream.write(&vec![0u8; threshold]).unwrap();
    let files: Vec<_> = std::fs::read_dir(exclusive_dir.path())
        .unwrap()
        .collect::<io::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(files.len(), 1);
    let file_len = files[0].metadata().unwrap().len();
    assert_eq!(file_len, threshold as u64);

    stream.write(&vec![0u8; threshold - 1]).unwrap();
    stream.write(&[127]).unwrap();
    let file_len_after = files[0].metadata().unwrap().len();
    assert_eq!(
        file_len_after, threshold as u64,
        "the second write stays buffered"
    );
}

#[test]
fn exclusive_scope_gets_relative_file_handles() {
    let exclusive_dir = tempfile::tempdir().unwrap();
    let shared_dir = tempfile::tempdir().unwrap();
    let factory = make_factory(exclusive_dir.path(), shared_dir.path(), 0);
    let mut stream: Box<dyn CheckpointStateOutputStream> =
        Box::new(factory.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive));
    stream.write(&[0]).unwrap();
    let handle = stream.close_and_get_handle().unwrap().unwrap();

    let relative = handle
        .as_any()
        .downcast_ref::<RelativeFileStateHandle>()
        .expect("exclusive scope is a relative file handle");
    assert_eq!(relative.file_path().parent().unwrap(), exclusive_dir.path());
}

#[test]
fn shared_scope_gets_absolute_file_handles() {
    let exclusive_dir = tempfile::tempdir().unwrap();
    let shared_dir = tempfile::tempdir().unwrap();
    let factory = make_factory(exclusive_dir.path(), shared_dir.path(), 0);
    let mut stream: Box<dyn CheckpointStateOutputStream> =
        Box::new(factory.create_checkpoint_state_output_stream(CheckpointedStateScope::Shared));
    stream.write(&[0]).unwrap();
    let handle = stream.close_and_get_handle().unwrap().unwrap();

    assert!(
        handle
            .as_any()
            .downcast_ref::<RelativeFileStateHandle>()
            .is_none(),
        "shared scope is never relative"
    );
    let file = handle
        .as_any()
        .downcast_ref::<FileStateHandle>()
        .expect("shared scope is an absolute file handle");
    assert_eq!(file.file_path().parent().unwrap(), shared_dir.path());
}

fn flush_and_count_files(min_file_size: usize, bytes_to_flush: usize) -> usize {
    let exclusive_dir = tempfile::tempdir().unwrap();
    let shared_dir = tempfile::tempdir().unwrap();
    let factory = make_factory(exclusive_dir.path(), shared_dir.path(), min_file_size);
    let mut stream =
        factory.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive);
    stream.write(&vec![0u8; bytes_to_flush]).unwrap();
    stream.flush().unwrap();
    std::fs::read_dir(exclusive_dir.path()).unwrap().count()
}

#[test]
fn flush_under_and_above_threshold() {
    assert_eq!(
        flush_and_count_files(10, 10),
        0,
        "at the threshold stays buffered"
    );
    assert_eq!(
        flush_and_count_files(10, 11),
        1,
        "above the threshold flushes"
    );
}

#[test]
fn a_file_handle_discards_by_deleting_its_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    std::fs::write(&path, b"state bytes").unwrap();
    let handle = FileStateHandle::new(Arc::new(StdFileSystem), path.clone(), 11);

    assert_eq!(handle.file_path(), path);
    assert_eq!(handle.state_size(), 11);
    assert_eq!(
        handle.stream_state_handle_id().as_str(),
        format!("file:{}", path.display())
    );
    assert_eq!(handle.maybe_get_path(), Some(path.as_path()));
    assert!(handle.as_bytes_if_in_memory().is_none());
    assert!(format!("{handle:?}").contains(&path.display().to_string()));

    let mut read_back = Vec::new();
    handle
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut read_back)
        .unwrap();
    assert_eq!(read_back, b"state bytes");

    handle
        .discard_state()
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();
    assert!(!path.exists());
}

/// A `LocalFileSystem` that records every path passed to `delete` and
/// `exists`, for the two `FileStateHandleTest` cases that assert on call
/// counts and arguments rather than outcomes.
struct RecordingDeleteFs {
    delete_calls: std::sync::Mutex<Vec<PathBuf>>,
    exists_calls: std::sync::Mutex<Vec<PathBuf>>,
    delete_succeeds: bool,
}

impl RecordingDeleteFs {
    fn new(delete_succeeds: bool) -> Self {
        Self {
            delete_calls: std::sync::Mutex::new(Vec::new()),
            exists_calls: std::sync::Mutex::new(Vec::new()),
            delete_succeeds,
        }
    }
}

impl LocalFileSystem for RecordingDeleteFs {
    fn create(&self, _path: &Path, _mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>> {
        unreachable!("not exercised by this fake")
    }

    fn open(&self, _path: &Path) -> io::Result<Box<dyn koral_runtime::state::StateInputStream>> {
        unreachable!("not exercised by this fake")
    }

    fn delete(&self, path: &Path) -> io::Result<()> {
        self.delete_calls.lock().unwrap().push(path.to_path_buf());
        if self.delete_succeeds {
            Ok(())
        } else {
            Err(io::Error::other("delete failed"))
        }
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.exists_calls.lock().unwrap().push(path.to_path_buf());
        Ok(true)
    }

    fn rename_no_replace(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        unreachable!("not exercised by this fake")
    }

    fn file_size(&self, _path: &Path) -> io::Result<i64> {
        unreachable!("not exercised by this fake")
    }

    fn truncate(&self, _path: &Path, _length: i64) -> io::Result<()> {
        unreachable!("not exercised by this fake")
    }

    fn open_for_append(&self, _path: &Path) -> io::Result<(Box<dyn FsOutputStream>, i64)> {
        unreachable!("not exercised by this fake")
    }

    fn mkdirs(&self, _path: &Path) -> io::Result<()> {
        unreachable!("not exercised by this fake")
    }

    fn is_dir(&self, _path: &Path) -> io::Result<bool> {
        unreachable!("not exercised by this fake")
    }

    fn delete_directory(&self, _path: &Path, _recursive: bool) -> io::Result<()> {
        unreachable!("not exercised by this fake")
    }
}

/// Flink `FileStateHandleTest.testDisposeDoesNotDeleteParentDirectory`:
/// discarding state deletes exactly the handle's own path, never a parent
/// directory, and makes exactly one delete call.
#[test]
fn discarding_deletes_exactly_the_handles_own_path_not_a_parent() {
    let fs = Arc::new(RecordingDeleteFs::new(true));
    let path = PathBuf::from("/path/with/parent");
    let handle = FileStateHandle::new(
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        path.clone(),
        42,
    );

    handle
        .discard_state()
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();

    let calls = fs.delete_calls.lock().unwrap();
    assert_eq!(
        *calls,
        vec![path],
        "exactly one delete, on exactly the handle's path"
    );
}

/// Flink `FileStateHandleTest
/// ::testDiscardStateForNonExistingFileWithoutAnErrorBeingExposedByTheFileSystem`:
/// `exists` must not be called when `delete` already succeeded (it can be
/// expensive on object stores).
#[test]
fn discarding_does_not_call_exists_when_delete_succeeds() {
    let fs = Arc::new(RecordingDeleteFs::new(true));
    let handle = FileStateHandle::new(
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        PathBuf::from("/path/to/state"),
        0,
    );

    handle
        .discard_state()
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();

    assert!(
        fs.exists_calls.lock().unwrap().is_empty(),
        "exists should not be called when delete succeeds"
    );
}

/// A `LocalFileSystem` whose `delete` always fails and whose `exists`
/// answer is fixed, for exercising `FileStateHandle::discard_state`'s
/// failure path without needing a real broken file system.
struct DeleteAlwaysFailsFs {
    file_still_exists: bool,
}

impl LocalFileSystem for DeleteAlwaysFailsFs {
    fn create(&self, _path: &Path, _mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>> {
        unreachable!("not exercised by this fake")
    }

    fn open(&self, _path: &Path) -> io::Result<Box<dyn koral_runtime::state::StateInputStream>> {
        unreachable!("not exercised by this fake")
    }

    fn delete(&self, _path: &Path) -> io::Result<()> {
        Err(io::Error::other("delete failed"))
    }

    fn exists(&self, _path: &Path) -> io::Result<bool> {
        Ok(self.file_still_exists)
    }

    fn rename_no_replace(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        unreachable!("not exercised by this fake")
    }

    fn file_size(&self, _path: &Path) -> io::Result<i64> {
        unreachable!("not exercised by this fake")
    }

    fn truncate(&self, _path: &Path, _length: i64) -> io::Result<()> {
        unreachable!("not exercised by this fake")
    }

    fn open_for_append(&self, _path: &Path) -> io::Result<(Box<dyn FsOutputStream>, i64)> {
        unreachable!("not exercised by this fake")
    }

    fn mkdirs(&self, _path: &Path) -> io::Result<()> {
        unreachable!("not exercised by this fake")
    }

    fn is_dir(&self, _path: &Path) -> io::Result<bool> {
        unreachable!("not exercised by this fake")
    }

    fn delete_directory(&self, _path: &Path, _recursive: bool) -> io::Result<()> {
        unreachable!("not exercised by this fake")
    }
}

#[test]
fn a_delete_failure_is_surfaced_only_when_the_file_still_exists() {
    let still_there = FileStateHandle::new(
        Arc::new(DeleteAlwaysFailsFs {
            file_still_exists: true,
        }),
        PathBuf::from("/does-not-matter"),
        0,
    );
    assert!(
        still_there
            .discard_state()
            .get_timeout(std::time::Duration::from_secs(1))
            .is_err(),
        "a delete failure while the file still exists must be surfaced"
    );

    let already_gone = FileStateHandle::new(
        Arc::new(DeleteAlwaysFailsFs {
            file_still_exists: false,
        }),
        PathBuf::from("/does-not-matter"),
        0,
    );
    assert!(
        already_gone
            .discard_state()
            .get_timeout(std::time::Duration::from_secs(1))
            .is_ok(),
        "a delete failure for an already-gone file is not an error"
    );
}

#[test]
fn discarding_an_already_deleted_file_is_not_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("already-gone");
    let handle = FileStateHandle::new(Arc::new(StdFileSystem), path, 0);

    handle
        .discard_state()
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();
}

#[test]
fn a_relative_file_handle_delegates_to_its_file_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    std::fs::write(&path, b"relative state").unwrap();
    let handle = RelativeFileStateHandle::new(
        Arc::new(StdFileSystem),
        path.clone(),
        "state".to_owned(),
        14,
    );

    assert_eq!(handle.relative_path(), "state");
    assert_eq!(handle.file_path(), path);
    assert_eq!(handle.state_size(), 14);
    assert_eq!(handle.maybe_get_path(), Some(path.as_path()));
    assert!(format!("{handle:?}").contains("state"));

    let mut read_back = Vec::new();
    handle
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut read_back)
        .unwrap();
    assert_eq!(read_back, b"relative state");

    handle
        .discard_state()
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();
    assert!(!path.exists());
}

/// `FsCheckpointStreamFactory`'s own `CheckpointStreamFactory::resolve_checkpoint`
/// adapter (separate from `FsCheckpointStorageAccess`'s and
/// `FsCheckpointStorageLocation`'s identical forwarders) must actually
/// resolve through its boxed trait object, not just compile.
#[test]
fn resolve_checkpoint_works_through_the_boxed_checkpoint_stream_factory_trait_object() {
    let exclusive_dir = tempfile::tempdir().unwrap();
    let shared_dir = tempfile::tempdir().unwrap();
    let checkpoint_dir = exclusive_dir.path().join("chk-1");
    std::fs::create_dir_all(&checkpoint_dir).unwrap();
    std::fs::write(checkpoint_dir.join("_metadata"), b"factory resolve").unwrap();

    let factory: Box<dyn CheckpointStreamFactory> = Box::new(FsCheckpointStreamFactory::new(
        Arc::new(StdFileSystem),
        exclusive_dir.path().to_path_buf(),
        shared_dir.path().to_path_buf(),
        100,
        4096,
    ));

    let pointer = format!("file:{}", checkpoint_dir.display());
    let resolved = factory.resolve_checkpoint(&pointer).unwrap();
    let mut read_back = Vec::new();
    resolved
        .metadata_handle()
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut read_back)
        .unwrap();
    assert_eq!(read_back, b"factory resolve");
}
