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
// Modified for Koral from flink-core core/fs/
// {AbstractRecoverableWriterTest,local.AbstractRecoverableFsDataOutputStreamTest,
// local.LocalFileSystemRecoverableWriterTest,local.LocalRecoverableFsDataOutputStreamTest}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Every @Test in AbstractRecoverableWriterTest, mapped to an existing test
// below:
// - testCloseWithNoData -> close_with_no_data_still_commits_an_empty_file.
// - testCommitAfterNormalClose -> commit_after_normal_close_publishes_the_written_bytes.
// - testCommitAfterPersist -> commit_after_persist_includes_data_written_after_persist.
// - testRecoverWithEmptyState, testRecoverWithState,
//   testRecoverFromIntermWithoutAdditionalState,
//   testRecoverAfterMultiplePersistsState ->
//   recovering_from_each_persist_point_resumes_and_commits_correctly (one
//   parameterized helper, like the pinned `testResumeAfterMultiplePersist`).
// - testCommitAfterRecovery -> commit_after_recovery_finishes_an_interrupted_commit.
// - testExceptionWritingAfterCloseForCommit: skipped, not expressible. Flink
//   writes to the stream *after* calling `closeForCommit()` and expects an
//   `IOException`; `close_for_commit` takes `self` by value in this port,
//   so attempting to write afterward is a compile error, not a runtime
//   one -- a strictly stronger guarantee the type system gives for free.
// - testResumeAfterCommit -> recovering_an_already_committed_write_fails_cleanly.
// - testResumeWithWrongOffset -> recovering_a_stale_recoverable_after_a_later_recover_fails.
//
// `AbstractRecoverableFsDataOutputStreamTest.testDurableWriteOnCommit` ->
// close_for_commit_flushes_then_syncs_then_closes_in_order.
//
// `LocalRecoverableSerializer` has no separate pinned test file (it is
// exercised only through `AbstractRecoverableWriterTest`'s own
// serialize/deserialize round trips above); the dedicated round-trip and
// hostile-input tests below (`a_local_recoverable_round_trips_through_serialization`
// onward) are this port's own, covering the wire format directly the way
// `checkpoint::metadata`'s own tests cover `_metadata`.

use koral_connector_api::fs::{FsOutputStream, LocalFileOperations, StdFileSystem, WriteMode};
use koral_connector_api::fs::{LocalRecoverable, LocalRecoverableWriter};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

fn writer() -> LocalRecoverableWriter {
    LocalRecoverableWriter::new(Arc::new(StdFileSystem))
}

fn read_file(path: &Path) -> String {
    String::from_utf8(std::fs::read(path).unwrap()).unwrap()
}

#[test]
fn close_with_no_data_still_commits_an_empty_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let stream = writer.open(&path).unwrap();
    // Flink's own naming: `.{name}.inprogress.{uuid}`, as a sibling of the
    // target, not the target itself.
    let temp_name = stream_temp_file_name(&dir, &path);
    assert!(temp_name.starts_with(".part-0.inprogress."));
    assert_eq!(read_file(&dir.path().join(&temp_name)), "");

    stream.close_for_commit().unwrap().commit().unwrap();

    assert!(!dir.path().join(&temp_name).exists());
    assert!(path.exists());
    assert_eq!(read_file(&path), "");
}

/// The exact temp-file name a fresh `open()` on `target` created, found by
/// listing the (otherwise-empty) directory, since the name itself is
/// randomized by a UUID this port does not otherwise expose.
fn stream_temp_file_name(dir: &tempfile::TempDir, target: &Path) -> String {
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let entry = entry.unwrap();
        if entry.path() != *target {
            return entry.file_name().to_string_lossy().into_owned();
        }
    }
    panic!("no staging file found next to {}", target.display());
}

#[test]
fn commit_after_normal_close_publishes_the_written_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(b"THIS IS A TEST 1.").unwrap();
    stream.close_for_commit().unwrap().commit().unwrap();

    assert_eq!(read_file(&path), "THIS IS A TEST 1.");
}

#[test]
fn commit_after_persist_includes_data_written_after_persist() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(b"THIS IS A TEST 1.").unwrap();
    stream.persist().unwrap();
    stream.write_all(b"THIS IS A TEST 2.").unwrap();
    stream.close_for_commit().unwrap().commit().unwrap();

    assert_eq!(read_file(&path), "THIS IS A TEST 1.THIS IS A TEST 2.");
}

const TEST_DATA_1: &[u8] = b"THIS IS A TEST 1.";
const TEST_DATA_2: &[u8] = b"THIS IS A TEST 2.";
const TEST_DATA_3: &[u8] = b"THIS IS A TEST 3.";

enum PersistPoint {
    InitEmpty,
    IntermWithState,
    IntermNoAdditionalState,
    FinalWithExtraState,
}

/// Flink's `testResumeAfterMultiplePersist`: persists at four different
/// points while writing, recovers from exactly one of them (identified by
/// `persist_point`, via serialize/deserialize, matching Flink's own
/// round trip through a *new* writer's serializer to rule out leaked
/// state), writes one more chunk, and commits.
fn resume_after_multiple_persist(
    persist_point: PersistPoint,
    expected_post_recovery_contents: &[u8],
    expected_final_contents: &[u8],
) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let init_writer = writer();

    let mut stream = init_writer.open(&path).unwrap();
    let init_empty = stream.persist().unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let interm_with_state = stream.persist().unwrap();
    let interm_no_additional_state = stream.persist().unwrap();
    stream.write_all(TEST_DATA_2).unwrap();
    let final_with_extra_state = stream.persist().unwrap();
    // The pinned test leaves the stream open (closed only via
    // `IOUtils.closeQuietly` in a `finally`); this port's stream has no
    // `Drop`-based cleanup of the open file handle, so it is dropped here
    // without comment, matching that quiet, best-effort close.
    drop(stream);

    let recoverable = match persist_point {
        PersistPoint::InitEmpty => init_empty,
        PersistPoint::IntermWithState => interm_with_state,
        PersistPoint::IntermNoAdditionalState => interm_no_additional_state,
        PersistPoint::FinalWithExtraState => final_with_extra_state,
    };

    // Round-trip through serialization with a *new* writer, as the pinned
    // test does, to rule out any state leaking from the original.
    let serialized = recoverable.serialize().unwrap();
    let recovered_recoverable =
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &serialized).unwrap();
    let new_writer = writer();

    let mut recovered_stream = new_writer.recover(&recovered_recoverable).unwrap();
    assert_eq!(
        std::fs::read(recoverable.temp_file()).unwrap(),
        expected_post_recovery_contents,
    );

    recovered_stream.write_all(TEST_DATA_3).unwrap();
    recovered_stream
        .close_for_commit()
        .unwrap()
        .commit()
        .unwrap();

    assert_eq!(std::fs::read(&path).unwrap(), expected_final_contents);
}

#[test]
fn recovering_from_each_persist_point_resumes_and_commits_correctly() {
    resume_after_multiple_persist(PersistPoint::InitEmpty, b"", TEST_DATA_3);
    resume_after_multiple_persist(
        PersistPoint::IntermWithState,
        TEST_DATA_1,
        &[TEST_DATA_1, TEST_DATA_3].concat(),
    );
    resume_after_multiple_persist(
        PersistPoint::IntermNoAdditionalState,
        TEST_DATA_1,
        &[TEST_DATA_1, TEST_DATA_3].concat(),
    );
    resume_after_multiple_persist(
        PersistPoint::FinalWithExtraState,
        &[TEST_DATA_1, TEST_DATA_2].concat(),
        &[TEST_DATA_1, TEST_DATA_2, TEST_DATA_3].concat(),
    );
}

#[test]
fn commit_after_recovery_finishes_an_interrupted_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let init_writer = writer();

    let mut stream = init_writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    stream.persist().unwrap();
    stream.persist().unwrap();
    stream.write_all(TEST_DATA_2).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let recoverable = committer.recoverable().clone();

    // Simulate surviving a process restart: serialize the commit
    // recoverable, hand it to a brand new writer, and finish the commit
    // `commitAfterRecovery` was built for (the staging file still exists;
    // the original committer never called `commit()`).
    let serialized = recoverable.serialize().unwrap();
    let recovered =
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &serialized).unwrap();
    let new_writer = writer();
    let recovered_committer = new_writer.recover_for_commit(recovered);
    recovered_committer.commit_after_recovery().unwrap();

    assert_eq!(
        std::fs::read(&path).unwrap(),
        [TEST_DATA_1, TEST_DATA_2].concat()
    );
}

/// `commit_after_recovery` must tolerate being invoked again after it (or
/// an earlier `commit`) already succeeded, since a retried recovery may
/// run it more than once.
#[test]
fn commit_after_recovery_is_idempotent_on_a_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let recoverable = committer.recoverable().clone();
    committer.commit_after_recovery().unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);

    // Retry with a fresh committer for the exact same recoverable: the
    // staging file is already gone (renamed away), so this must be a
    // silent no-op, not an error, and must not disturb the committed file.
    let retry_committer = writer.recover_for_commit(recoverable);
    retry_committer.commit_after_recovery().unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
}

/// `commit_after_recovery` when both the staging file and the target
/// already exist: this is the case where Flink's own rename (a bare
/// Linux `rename(2)` under `Files.move(ATOMIC_MOVE)`) would silently
/// replace the target, but Koral's stricter `LocalFileOperations::rename_no_replace`
/// refuses instead (see its own doc comment and docs/flink-port.md).
#[test]
fn commit_after_recovery_refuses_to_replace_an_existing_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();

    // A target already published by someone else, before this committer
    // gets a chance to run.
    std::fs::write(&path, TEST_DATA_2).unwrap();

    let error = match committer.commit_after_recovery() {
        Ok(()) => panic!("expected the existing target to be refused"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert!(
        error.to_string().contains("Target file already exists"),
        "unexpected error: {error}"
    );
    // Neither file is disturbed by the refused rename.
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_2);
    assert_eq!(std::fs::read(&temp_file).unwrap(), TEST_DATA_1);
}

/// `commit` onto an existing target is refused the same way, without replacing it.
#[test]
fn commit_refuses_to_replace_an_existing_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();
    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();
    std::fs::write(&path, TEST_DATA_2).unwrap();

    let error = committer.commit().unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(
        error.to_string(),
        format!("Target file already exists: {}", path.display())
    );
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_2);
    assert_eq!(std::fs::read(&temp_file).unwrap(), TEST_DATA_1);
}

/// An earlier commit that linked the target but could not remove the staging file
/// leaves both names on one file; the recovery finishes the move.
#[test]
fn commit_after_recovery_completes_a_commit_interrupted_after_the_link() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();
    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();
    std::fs::hard_link(&temp_file, &path).unwrap();

    committer.commit_after_recovery().unwrap();
    assert!(!temp_file.exists());
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
    // The same state with different bytes in the target is not an interrupted move.
    let mut stream = writer.open(&dir.path().join("part-1")).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    std::fs::write(dir.path().join("part-1"), TEST_DATA_1).unwrap();
    assert_eq!(
        committer.commit_after_recovery().unwrap_err().kind(),
        std::io::ErrorKind::AlreadyExists
    );
}

/// A committer on a recoverable whose staging file and target are the same path
/// leaves the file in place.
#[test]
fn committing_a_recoverable_whose_staging_file_is_its_target_keeps_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t");
    std::fs::write(&path, TEST_DATA_1).unwrap();
    let writer = writer();
    let recoverable = LocalRecoverable::new(path.clone(), path.clone(), TEST_DATA_1.len() as i64);
    writer
        .recover_for_commit(recoverable.clone())
        .commit()
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
    writer
        .recover_for_commit(recoverable)
        .commit_after_recovery()
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
}

/// A file system whose move fails: the commit reports it, and nothing moved.
struct FailingMoveFs;

impl LocalFileOperations for FailingMoveFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        StdFileSystem.create(path, mode)
    }
    fn open(
        &self,
        path: &Path,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::StateInputStream>> {
        StdFileSystem.open(path)
    }
    fn delete(&self, path: &Path) -> std::io::Result<()> {
        StdFileSystem.delete(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        StdFileSystem.exists(path)
    }
    fn rename_no_replace(&self, _from: &Path, _to: &Path) -> std::io::Result<()> {
        Err(std::io::Error::other("injected move failure"))
    }
    fn file_size(&self, path: &Path) -> std::io::Result<i64> {
        StdFileSystem.file_size(path)
    }
    fn truncate(&self, path: &Path, length: i64) -> std::io::Result<()> {
        StdFileSystem.truncate(path, length)
    }
    fn open_for_append(&self, path: &Path) -> std::io::Result<(Box<dyn FsOutputStream>, i64)> {
        StdFileSystem.open_for_append(path)
    }
    fn mkdirs(&self, path: &Path) -> std::io::Result<()> {
        StdFileSystem.mkdirs(path)
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        StdFileSystem.is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        StdFileSystem.delete_directory(path, recursive)
    }
}

#[test]
fn a_failing_move_is_reported_by_both_commit_paths_and_nothing_moves() {
    let dir = tempfile::tempdir().unwrap();
    for (name, recovery) in [("commit", false), ("recovery", true)] {
        let path = dir.path().join(name);
        let writer = LocalRecoverableWriter::new(Arc::new(FailingMoveFs));
        let mut stream = writer.open(&path).unwrap();
        stream.write_all(TEST_DATA_1).unwrap();
        let committer = stream.close_for_commit().unwrap();
        let temp_file = committer.recoverable().temp_file().to_path_buf();
        let error = if recovery {
            committer.commit_after_recovery().unwrap_err()
        } else {
            committer.commit().unwrap_err()
        };
        assert_eq!(error.to_string(), "injected move failure");
        assert!(!path.exists());
        assert_eq!(std::fs::read(&temp_file).unwrap(), TEST_DATA_1);
        // The same recoverable commits with a working file system.
        let healthy = LocalRecoverableWriter::new(Arc::new(StdFileSystem));
        healthy
            .recover_for_commit(committer.recoverable().clone())
            .commit()
            .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
    }
}

/// A commit whose unlink step fails reports it with the target already published;
/// the recovery then completes.
#[test]
#[cfg(unix)]
fn a_commit_whose_unlink_fails_is_completed_by_the_recovery() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let target_dir = dir.path().join("target");
    std::fs::create_dir(&target_dir).unwrap();
    let path = target_dir.join("part-0");
    let writer = writer();
    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();
    // The staging file lives next to the target, so a read-only directory would also
    // block the link. Move the staging name under a read-only directory by linking.
    let source_dir = dir.path().join("source");
    std::fs::create_dir(&source_dir).unwrap();
    let staged = source_dir.join("staged");
    std::fs::rename(&temp_file, &staged).unwrap();
    let recoverable = LocalRecoverable::new(path.clone(), staged.clone(), TEST_DATA_1.len() as i64);
    let committer = writer.recover_for_commit(recoverable);
    std::fs::set_permissions(&source_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let restore =
        || std::fs::set_permissions(&source_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    if std::fs::write(source_dir.join("probe"), b"x").is_ok() {
        restore();
        return;
    }
    let error = committer.commit().unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
    assert!(staged.exists());
    restore();
    committer.commit_after_recovery().unwrap();
    assert!(!staged.exists());
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
}

/// `commit` itself finds the target linked by an earlier, interrupted commit: the
/// committer removes its own staging name and the checkpoint counts as committed,
/// so no leftover file stays in the directory.
#[test]
fn commit_removes_its_own_staging_name_when_the_target_is_already_linked() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();
    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();
    std::fs::hard_link(&temp_file, &path).unwrap();

    committer.commit().unwrap();
    assert!(!temp_file.exists());
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
    let leftovers: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
    assert_eq!(leftovers.len(), 1);
}

/// A file system whose delete fails: the committer reports it, with both names
/// still there.
struct FailingDeleteFs;

impl LocalFileOperations for FailingDeleteFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        StdFileSystem.create(path, mode)
    }
    fn open(
        &self,
        path: &Path,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::StateInputStream>> {
        StdFileSystem.open(path)
    }
    fn delete(&self, _path: &Path) -> std::io::Result<()> {
        Err(std::io::Error::other("injected delete failure"))
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        StdFileSystem.exists(path)
    }
    fn rename_no_replace(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        StdFileSystem.rename_no_replace(from, to)
    }
    fn file_size(&self, path: &Path) -> std::io::Result<i64> {
        StdFileSystem.file_size(path)
    }
    fn truncate(&self, path: &Path, length: i64) -> std::io::Result<()> {
        StdFileSystem.truncate(path, length)
    }
    fn open_for_append(&self, path: &Path) -> std::io::Result<(Box<dyn FsOutputStream>, i64)> {
        StdFileSystem.open_for_append(path)
    }
    fn mkdirs(&self, path: &Path) -> std::io::Result<()> {
        StdFileSystem.mkdirs(path)
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        StdFileSystem.is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        StdFileSystem.delete_directory(path, recursive)
    }
}

#[test]
fn a_failing_cleanup_of_the_staging_name_is_reported_by_both_commit_paths() {
    let dir = tempfile::tempdir().unwrap();
    for (name, recovery) in [("commit", false), ("recovery", true)] {
        let path = dir.path().join(name);
        let writer = LocalRecoverableWriter::new(Arc::new(FailingDeleteFs));
        let mut stream = writer.open(&path).unwrap();
        stream.write_all(TEST_DATA_1).unwrap();
        let committer = stream.close_for_commit().unwrap();
        let temp_file = committer.recoverable().temp_file().to_path_buf();
        std::fs::hard_link(&temp_file, &path).unwrap();
        let error = if recovery {
            committer.commit_after_recovery().unwrap_err()
        } else {
            committer.commit().unwrap_err()
        };
        assert_eq!(error.to_string(), "injected delete failure");
        assert!(temp_file.exists());
        assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
    }
}

/// A file system that, once armed, fails any `exists` call except for one path,
/// which the recovery needs for its own staging file.
struct ExistsGuardFs {
    armed: std::sync::atomic::AtomicBool,
    allowed: std::sync::Mutex<Option<std::path::PathBuf>>,
    queried: std::sync::Mutex<Vec<std::path::PathBuf>>,
}

impl ExistsGuardFs {
    fn new(allowed: Option<std::path::PathBuf>) -> Self {
        Self {
            armed: std::sync::atomic::AtomicBool::new(false),
            allowed: std::sync::Mutex::new(allowed),
            queried: std::sync::Mutex::new(Vec::new()),
        }
    }
}

impl LocalFileOperations for ExistsGuardFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        StdFileSystem.create(path, mode)
    }
    fn open(
        &self,
        path: &Path,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::StateInputStream>> {
        StdFileSystem.open(path)
    }
    fn delete(&self, path: &Path) -> std::io::Result<()> {
        StdFileSystem.delete(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        if !self.armed.load(std::sync::atomic::Ordering::SeqCst) {
            return StdFileSystem.exists(path);
        }
        self.queried.lock().unwrap().push(path.to_path_buf());
        if self.allowed.lock().unwrap().as_deref() != Some(path) {
            panic!("exists({}) must not be consulted", path.display());
        }
        StdFileSystem.exists(path)
    }
    fn rename_no_replace(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        StdFileSystem.rename_no_replace(from, to)
    }
    fn file_size(&self, path: &Path) -> std::io::Result<i64> {
        StdFileSystem.file_size(path)
    }
    fn truncate(&self, path: &Path, length: i64) -> std::io::Result<()> {
        StdFileSystem.truncate(path, length)
    }
    fn open_for_append(&self, path: &Path) -> std::io::Result<(Box<dyn FsOutputStream>, i64)> {
        StdFileSystem.open_for_append(path)
    }
    fn mkdirs(&self, path: &Path) -> std::io::Result<()> {
        StdFileSystem.mkdirs(path)
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        StdFileSystem.is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        StdFileSystem.delete_directory(path, recursive)
    }
}

/// The refusal to replace is not a separate existence check: `commit` never asks
/// whether the target exists, and the recovery asks only about its staging file.
#[test]
fn the_commit_paths_never_consult_exists_for_the_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let guard = Arc::new(ExistsGuardFs::new(None));
    let writer = LocalRecoverableWriter::new(guard.clone());
    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    guard.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    committer.commit().unwrap();
    assert!(guard.queried.lock().unwrap().is_empty());
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);

    guard
        .armed
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let path = dir.path().join("part-1");
    let writer = LocalRecoverableWriter::new(guard.clone());
    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();
    guard.queried.lock().unwrap().clear();
    *guard.allowed.lock().unwrap() = Some(temp_file.clone());
    guard.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    committer.commit_after_recovery().unwrap();
    assert_eq!(*guard.queried.lock().unwrap(), [temp_file]);
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
}

#[test]
fn recovering_an_already_committed_write_fails_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let recoverable = stream.persist().unwrap();
    stream.write_all(TEST_DATA_2).unwrap();
    stream.close_for_commit().unwrap().commit().unwrap();

    // The staging file this recoverable names is gone (renamed away by
    // the commit above); recovering it must fail, not panic, with
    // Flink's own `FileNotFoundException` text.
    let error = match writer.recover(&recoverable) {
        Ok(_) => panic!("expected an error recovering an already-committed write"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert!(
        error.to_string().contains("File Not Found"),
        "unexpected error: {error}"
    );
}

#[test]
fn recovering_a_stale_recoverable_after_a_later_recover_fails() {
    // An unrealistic scenario (per the pinned test's own comment), but it
    // exercises the truncate-on-recover path: recovering from an earlier
    // offset truncates the *shared* staging file, so a later recoverable
    // (a larger offset into the same file) can no longer be recovered.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let recoverable1 = stream.persist().unwrap();
    stream.write_all(TEST_DATA_2).unwrap();
    let recoverable2 = stream.persist().unwrap();
    stream.write_all(TEST_DATA_3).unwrap();
    drop(stream);

    let _ignored = writer.recover(&recoverable1).unwrap();
    let error = match writer.recover(&recoverable2) {
        Ok(_) => panic!("expected an error recovering a stale recoverable"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        error.to_string().contains("Missing data in tmp file"),
        "unexpected error: {error}"
    );
}

/// Flink's `LocalCommitter.commit` sanity check: if the staging file's
/// actual size no longer matches the committer's own recorded offset
/// (something wrote to it after `closeForCommit`, without going through
/// this committer), the commit is refused rather than silently
/// publishing a file with trailing junk.
#[test]
fn commit_rejects_trailing_junk_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();

    std::fs::OpenOptions::new()
        .append(true)
        .open(&temp_file)
        .unwrap()
        .write_all(b"junk")
        .unwrap();

    let error = match committer.commit() {
        Ok(()) => panic!("expected the trailing-junk check to reject this commit"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        error.to_string().contains("trailing junk data"),
        "unexpected error: {error}"
    );
    assert!(!path.exists(), "no rename must have happened");
    assert!(temp_file.exists(), "the staging file must be untouched");
}

/// The same sanity check as [`commit_rejects_trailing_junk_data`], but
/// with the staging file shorter than expected instead of longer: `!=`
/// must catch this direction too, not just a strictly-longer file.
#[test]
fn commit_rejects_a_staging_file_shorter_than_expected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream
        .write_all(&[TEST_DATA_1, TEST_DATA_2].concat())
        .unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();

    std::fs::OpenOptions::new()
        .write(true)
        .open(&temp_file)
        .unwrap()
        .set_len(TEST_DATA_1.len() as u64)
        .unwrap();

    let error = match committer.commit() {
        Ok(()) => panic!("expected the trailing-junk check to reject this commit"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        error.to_string().contains("trailing junk data"),
        "unexpected error: {error}"
    );
    assert!(!path.exists(), "no rename must have happened");
    assert_eq!(std::fs::read(&temp_file).unwrap(), TEST_DATA_1);
}

/// `commit_after_recovery`'s "staging file longer than expected" branch:
/// a resumed write that continued past this committer's own recorded
/// offset leaves trailing junk in the staging file, which must be
/// truncated away before the rename, not published as-is.
#[test]
fn commit_after_recovery_truncates_a_longer_staging_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();

    std::fs::OpenOptions::new()
        .append(true)
        .open(&temp_file)
        .unwrap()
        .write_all(TEST_DATA_2)
        .unwrap();

    committer.commit_after_recovery().unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), TEST_DATA_1);
    assert!(!temp_file.exists());
}

/// `commit_after_recovery`'s "staging file shorter than expected" branch:
/// data is genuinely missing, so this must error rather than publish an
/// incomplete file, and must leave the staging file untouched for a
/// possible future retry.
#[test]
fn commit_after_recovery_errors_on_a_shorter_staging_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream
        .write_all(&[TEST_DATA_1, TEST_DATA_2].concat())
        .unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();

    std::fs::OpenOptions::new()
        .write(true)
        .open(&temp_file)
        .unwrap()
        .set_len(TEST_DATA_1.len() as u64)
        .unwrap();

    let error = match committer.commit_after_recovery() {
        Ok(()) => panic!("expected a missing-data error"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        error.to_string().contains("Missing data in tmp file"),
        "unexpected error: {error}"
    );
    assert!(!path.exists(), "no rename must have happened");
    assert_eq!(std::fs::read(&temp_file).unwrap(), TEST_DATA_1);
}

/// `commit_after_recovery`'s "neither file exists" branch: Flink's own
/// `// TODO` no-op, ported as-is rather than inventing a new policy.
#[test]
fn commit_after_recovery_is_a_no_op_when_neither_file_exists() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let temp_file = committer.recoverable().temp_file().to_path_buf();
    std::fs::remove_file(&temp_file).unwrap();

    committer.commit_after_recovery().unwrap();
    assert!(!path.exists(), "nothing must be created");
    assert!(!temp_file.exists());
}

/// A `LocalFileOperations` whose `exists` always reports `false`, regardless
/// of real disk state: `generate_staging_temp_file_path`'s retry loop
/// then always returns on its first iteration, so a test using this fake
/// cannot hang in that loop no matter what name it is given -- unlike
/// `the_staging_name_collision_loop_retries_with_a_fresh_candidate`'s own
/// `CollisionFs`, which deliberately still exercises retrying.
struct NeverExistsFs {
    inner: StdFileSystem,
}

impl LocalFileOperations for NeverExistsFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        self.inner.create(path, mode)
    }
    fn open(
        &self,
        path: &Path,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::StateInputStream>> {
        self.inner.open(path)
    }
    fn delete(&self, path: &Path) -> std::io::Result<()> {
        self.inner.delete(path)
    }
    fn exists(&self, _path: &Path) -> std::io::Result<bool> {
        Ok(false)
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

/// Two `open()`s on the same target must each generate a distinct staging
/// name of the form `.<name>.inprogress.<uuid>`, not a fixed suffix: the
/// `uuid` crate always renders its canonical form as 36 characters
/// (32 hex digits plus 4 hyphens).
///
/// Routed through `NeverExistsFs` so this fails fast (an assertion or a
/// `create(NoOverwrite)` `AlreadyExists` error, both in milliseconds) if
/// the generated name is ever a constant, rather than hanging in the
/// production retry loop: with a real collision-free random name,
/// `exists` reporting `false` unconditionally is harmless (the loop
/// still returns on its first, correct candidate), but with a constant
/// name, the second `open()`'s `create(NoOverwrite)` call collides with
/// the real file the first `open()` already created on disk -- `exists`
/// would normally catch that before ever attempting to create, but this
/// fake always says "no collision", so the failure surfaces at `create`
/// instead, just as fast.
#[test]
fn two_opens_on_the_same_target_generate_distinct_staging_names() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = LocalRecoverableWriter::new(Arc::new(NeverExistsFs {
        inner: StdFileSystem,
    }));

    let mut first = writer.open(&path).unwrap();
    let mut second = writer.open(&path).unwrap();
    let first_recoverable = first.persist().unwrap();
    let second_recoverable = second.persist().unwrap();

    let first_name = first_recoverable
        .temp_file()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap();
    let second_name = second_recoverable
        .temp_file()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap();
    assert_ne!(first_name, second_name);

    for name in [first_name, second_name] {
        let prefix = ".part-0.inprogress.";
        assert!(name.starts_with(prefix), "unexpected staging name: {name}");
        let uuid_part = &name[prefix.len()..];
        assert_eq!(
            uuid_part.len(),
            36,
            "staging suffix is not a canonical UUID: {name}"
        );
        assert_eq!(
            uuid_part.chars().filter(|&c| c == '-').count(),
            4,
            "staging suffix is not a canonical UUID: {name}"
        );
    }
}

#[test]
fn supports_resume_is_true() {
    assert!(writer().supports_resume());
}

/// A `LocalFileOperations` whose `exists` reports a staging-name collision a
/// fixed number of times before answering truthfully, to exercise
/// `generate_staging_temp_file_path`'s retry loop.
struct CollisionFs {
    inner: StdFileSystem,
    collisions_remaining: std::sync::atomic::AtomicUsize,
    exists_calls: std::sync::atomic::AtomicUsize,
    created: std::sync::Mutex<Vec<std::path::PathBuf>>,
}

impl LocalFileOperations for CollisionFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        self.created.lock().unwrap().push(path.to_path_buf());
        self.inner.create(path, mode)
    }
    fn open(
        &self,
        path: &Path,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::StateInputStream>> {
        self.inner.open(path)
    }
    fn delete(&self, path: &Path) -> std::io::Result<()> {
        self.inner.delete(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        self.exists_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let remaining = self
            .collisions_remaining
            .load(std::sync::atomic::Ordering::SeqCst);
        if remaining > 0 {
            self.collisions_remaining
                .store(remaining - 1, std::sync::atomic::Ordering::SeqCst);
            // Pretend a collision regardless of the real filesystem state.
            Ok(true)
        } else {
            self.inner.exists(path)
        }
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
fn the_staging_name_collision_loop_retries_with_a_fresh_candidate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let fs = Arc::new(CollisionFs {
        inner: StdFileSystem,
        collisions_remaining: std::sync::atomic::AtomicUsize::new(1),
        exists_calls: std::sync::atomic::AtomicUsize::new(0),
        created: std::sync::Mutex::new(Vec::new()),
    });
    let writer = LocalRecoverableWriter::new(Arc::clone(&fs) as Arc<dyn LocalFileOperations>);

    let stream = writer.open(&path).unwrap();
    drop(stream);

    // At least two distinct candidates were probed (the "colliding" one,
    // then a fresh one), and exactly one staging file was actually
    // created, which must not be the one the fake reported as existing.
    assert!(
        fs.exists_calls.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "the loop must retry after a simulated collision"
    );
    let created = fs.created.lock().unwrap();
    assert_eq!(created.len(), 1, "exactly one staging file is created");
    assert!(created[0].exists());
}

// ----------------------------------------------------------------------------
//  Golden bytes for `LocalRecoverable`'s serialized form.
// ----------------------------------------------------------------------------

/// Hand-built expected bytes for
/// `LocalRecoverable{/base/part-0, /base/.part-0.inprogress.abc, 7}`:
/// magic `0x1e744b57` little endian, offset `7` as `i64` little endian,
/// then each path's length as `i32` little endian and its UTF-8 bytes
/// (target length, temp length, target bytes, temp bytes), matching
/// `LocalRecoverableSerializer`'s own Java layout exactly. Built
/// independently of `serialize()`/`deserialize()`, not through them.
#[test]
fn golden_bytes_for_an_ascii_local_recoverable() {
    let target = "/base/part-0";
    let temp = "/base/.part-0.inprogress.abc";
    let recoverable = LocalRecoverable::new(target.into(), temp.into(), 7);

    let mut expected = Vec::new();
    expected.extend_from_slice(&0x1e74_4b57_u32.to_le_bytes());
    expected.extend_from_slice(&7i64.to_le_bytes());
    expected.extend_from_slice(&(target.len() as i32).to_le_bytes());
    expected.extend_from_slice(&(temp.len() as i32).to_le_bytes());
    expected.extend_from_slice(target.as_bytes());
    expected.extend_from_slice(temp.as_bytes());

    let actual = recoverable.serialize().unwrap();
    assert_eq!(actual, expected);

    let decoded =
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &expected).unwrap();
    assert_eq!(decoded, recoverable);
}

/// The same golden-bytes standard, but with a non-ASCII path: the length
/// fields must be the UTF-8 **byte** count, not the character count.
/// Computing `chars().count()` instead would write a shorter length
/// here, since every non-ASCII character in this path is more than one
/// byte but exactly one `char`.
#[test]
fn golden_bytes_for_a_non_ascii_local_recoverable() {
    let target = "/b/é/日本/part-0";
    let temp = "/b/é/日本/.part-0.inprogress.xyz";
    assert_ne!(
        target.len(),
        target.chars().count(),
        "the target path must actually contain multi-byte characters"
    );
    let recoverable = LocalRecoverable::new(target.into(), temp.into(), 42);

    let mut expected = Vec::new();
    expected.extend_from_slice(&0x1e74_4b57_u32.to_le_bytes());
    expected.extend_from_slice(&42i64.to_le_bytes());
    expected.extend_from_slice(&(target.len() as i32).to_le_bytes());
    expected.extend_from_slice(&(temp.len() as i32).to_le_bytes());
    expected.extend_from_slice(target.as_bytes());
    expected.extend_from_slice(temp.as_bytes());

    let actual = recoverable.serialize().unwrap();
    assert_eq!(actual, expected);

    let decoded =
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &expected).unwrap();
    assert_eq!(decoded, recoverable);
}

#[test]
fn committing_refuses_to_replace_an_existing_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    // Something else already occupies the target path.
    std::fs::write(&path, b"already here").unwrap();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let committer = stream.close_for_commit().unwrap();
    let error = committer.commit().unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    // The pre-existing target must be untouched.
    assert_eq!(read_file(&path), "already here");
}

#[test]
fn cleanup_recoverable_state_never_deletes_the_staging_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let writer = writer();

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(TEST_DATA_1).unwrap();
    let recoverable = stream.persist().unwrap();

    assert!(!writer.requires_cleanup_of_recoverable_state());
    let cleaned = writer.cleanup_recoverable_state(&recoverable).unwrap();
    assert!(!cleaned, "the local writer never performs cleanup");
    assert!(
        recoverable.temp_file().exists(),
        "cleanup must be a no-op: the staging file is untouched"
    );
}

/// Flink `AbstractRecoverableFsDataOutputStreamTest.testDurableWriteOnCommit`:
/// `closeForCommit` must flush, then sync, then close, in that order, and
/// must not skip any of the three.
#[test]
fn close_for_commit_flushes_then_syncs_then_closes_in_order() {
    #[derive(Debug, PartialEq, Eq, Clone, Copy)]
    enum Event {
        Flush,
        Sync,
        Close,
    }
    struct RecordingOutputStream {
        file: std::fs::File,
        written: i64,
        events: Arc<std::sync::Mutex<Vec<Event>>>,
    }
    impl std::io::Write for RecordingOutputStream {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let n = self.file.write(buf)?;
            self.written += n as i64;
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.file.flush()?;
            self.events.lock().unwrap().push(Event::Flush);
            Ok(())
        }
    }
    impl FsOutputStream for RecordingOutputStream {
        fn pos(&self) -> std::io::Result<i64> {
            Ok(self.written)
        }
        fn sync(&self) -> std::io::Result<()> {
            self.file.sync_all()?;
            self.events.lock().unwrap().push(Event::Sync);
            Ok(())
        }
        fn close(self: Box<Self>) -> std::io::Result<()> {
            self.events.lock().unwrap().push(Event::Close);
            Ok(())
        }
    }
    struct RecordingFs {
        events: Arc<std::sync::Mutex<Vec<Event>>>,
    }
    impl LocalFileOperations for RecordingFs {
        fn create(
            &self,
            path: &Path,
            _mode: WriteMode,
        ) -> std::io::Result<Box<dyn FsOutputStream>> {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let file = std::fs::File::options()
                .write(true)
                .create_new(true)
                .open(path)?;
            Ok(Box::new(RecordingOutputStream {
                file,
                written: 0,
                events: Arc::clone(&self.events),
            }))
        }
        fn open(
            &self,
            path: &Path,
        ) -> std::io::Result<Box<dyn koral_connector_api::fs::StateInputStream>> {
            StdFileSystem.open(path)
        }
        fn delete(&self, path: &Path) -> std::io::Result<()> {
            StdFileSystem.delete(path)
        }
        fn exists(&self, path: &Path) -> std::io::Result<bool> {
            StdFileSystem.exists(path)
        }
        fn rename_no_replace(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            StdFileSystem.rename_no_replace(from, to)
        }
        fn file_size(&self, path: &Path) -> std::io::Result<i64> {
            StdFileSystem.file_size(path)
        }
        fn truncate(&self, path: &Path, length: i64) -> std::io::Result<()> {
            StdFileSystem.truncate(path, length)
        }
        fn open_for_append(&self, path: &Path) -> std::io::Result<(Box<dyn FsOutputStream>, i64)> {
            StdFileSystem.open_for_append(path)
        }
        fn mkdirs(&self, path: &Path) -> std::io::Result<()> {
            StdFileSystem.mkdirs(path)
        }
        fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
            StdFileSystem.is_dir(path)
        }
        fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
            StdFileSystem.delete_directory(path, recursive)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = LocalRecoverableWriter::new(Arc::new(RecordingFs {
        events: Arc::clone(&events),
    }));

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(b"some data").unwrap();
    assert!(events.lock().unwrap().is_empty());

    let committer = stream.close_for_commit().unwrap();
    assert_eq!(
        *events.lock().unwrap(),
        vec![Event::Flush, Event::Sync, Event::Close]
    );

    committer.commit().unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"some data");
}

/// A `LocalFileOperations` that delegates to the real filesystem but records
/// the exact arguments every call receives, so a test can assert on them
/// directly rather than only on the resulting file contents.
struct RecordingArgsFs {
    created: std::sync::Mutex<Vec<(std::path::PathBuf, WriteMode)>>,
    renamed: std::sync::Mutex<Vec<(std::path::PathBuf, std::path::PathBuf)>>,
}

impl RecordingArgsFs {
    fn new() -> Self {
        Self {
            created: std::sync::Mutex::new(Vec::new()),
            renamed: std::sync::Mutex::new(Vec::new()),
        }
    }
}

impl LocalFileOperations for RecordingArgsFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        self.created
            .lock()
            .unwrap()
            .push((path.to_path_buf(), mode));
        StdFileSystem.create(path, mode)
    }
    fn open(
        &self,
        path: &Path,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::StateInputStream>> {
        StdFileSystem.open(path)
    }
    fn delete(&self, path: &Path) -> std::io::Result<()> {
        StdFileSystem.delete(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        StdFileSystem.exists(path)
    }
    fn rename_no_replace(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.renamed
            .lock()
            .unwrap()
            .push((from.to_path_buf(), to.to_path_buf()));
        StdFileSystem.rename_no_replace(from, to)
    }
    fn file_size(&self, path: &Path) -> std::io::Result<i64> {
        StdFileSystem.file_size(path)
    }
    fn truncate(&self, path: &Path, length: i64) -> std::io::Result<()> {
        StdFileSystem.truncate(path, length)
    }
    fn open_for_append(&self, path: &Path) -> std::io::Result<(Box<dyn FsOutputStream>, i64)> {
        StdFileSystem.open_for_append(path)
    }
    fn mkdirs(&self, path: &Path) -> std::io::Result<()> {
        StdFileSystem.mkdirs(path)
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        StdFileSystem.is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        StdFileSystem.delete_directory(path, recursive)
    }
}

/// `open` must create exactly one staging file, next to the target, with
/// `WriteMode::NoOverwrite` (so two concurrent opens for the same target
/// can never silently clobber each other's staging file); `commit` must
/// rename exactly that staging file onto exactly the target path, not
/// some other pair of paths.
#[test]
fn open_and_commit_pass_the_exact_expected_paths_and_mode() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0");
    let fs = Arc::new(RecordingArgsFs::new());
    let writer = LocalRecoverableWriter::new(Arc::clone(&fs) as Arc<dyn LocalFileOperations>);

    let mut stream = writer.open(&path).unwrap();
    stream.write_all(b"x").unwrap();

    {
        let created = fs.created.lock().unwrap();
        assert_eq!(created.len(), 1);
        let (created_path, mode) = &created[0];
        assert_eq!(created_path.parent(), Some(dir.path()));
        assert!(
            created_path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".part-0.inprogress.")
        );
        assert_eq!(*mode, WriteMode::NoOverwrite);
    }
    let temp_file = fs.created.lock().unwrap()[0].0.clone();

    stream.close_for_commit().unwrap().commit().unwrap();

    let renamed = fs.renamed.lock().unwrap();
    assert_eq!(*renamed, vec![(temp_file, path)]);
}

// ----------------------------------------------------------------------------
//  LocalRecoverable serialization: round trips and hostile input.
// ----------------------------------------------------------------------------

#[test]
fn a_local_recoverable_round_trips_through_serialization() {
    let recoverable = LocalRecoverable::new(
        "/base/part-0".into(),
        "/base/.part-0.inprogress.abc".into(),
        12345,
    );
    let serialized = recoverable.serialize().unwrap();
    let recovered =
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &serialized).unwrap();
    assert_eq!(recovered, recoverable);
}

#[test]
fn an_unrecognized_version_is_rejected() {
    let recoverable = LocalRecoverable::new("/a".into(), "/b".into(), 0);
    let serialized = recoverable.serialize().unwrap();
    assert!(LocalRecoverable::deserialize(2, &serialized).is_err());
}

#[test]
fn a_wrong_magic_number_is_rejected() {
    let mut bytes = vec![0u8; 20];
    bytes[0..4].copy_from_slice(&0i32.to_le_bytes());
    bytes[4..12].copy_from_slice(&0i64.to_le_bytes());
    bytes[12..16].copy_from_slice(&0i32.to_le_bytes());
    bytes[16..20].copy_from_slice(&0i32.to_le_bytes());
    let error =
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &bytes).unwrap_err();
    assert!(error.to_string().contains("magic number"));
}

#[test]
fn a_negative_offset_is_rejected() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0x1e74_4b57_u32.to_le_bytes());
    bytes.extend_from_slice(&(-1i64).to_le_bytes());
    bytes.extend_from_slice(&1i32.to_le_bytes());
    bytes.extend_from_slice(&1i32.to_le_bytes());
    bytes.extend_from_slice(b"a");
    bytes.extend_from_slice(b"b");
    let error =
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &bytes).unwrap_err();
    assert!(error.to_string().contains("negative offset"));
}

/// A declared path length far larger than the actual remaining bytes must
/// be a clean `Err`, not an oversized allocation: the length is never
/// used to preallocate.
#[test]
fn a_declared_length_far_larger_than_the_real_buffer_is_rejected_not_aborted() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0x1e74_4b57_u32.to_le_bytes());
    bytes.extend_from_slice(&0i64.to_le_bytes());
    bytes.extend_from_slice(&i32::MAX.to_le_bytes());
    bytes.extend_from_slice(&0i32.to_le_bytes());
    bytes.extend_from_slice(b"abc");
    let error =
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &bytes).unwrap_err();
    assert!(error.to_string().contains("not enough bytes"));
}

#[test]
fn a_negative_declared_length_is_rejected() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0x1e74_4b57_u32.to_le_bytes());
    bytes.extend_from_slice(&0i64.to_le_bytes());
    bytes.extend_from_slice(&(-1i32).to_le_bytes());
    bytes.extend_from_slice(&0i32.to_le_bytes());
    let error =
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &bytes).unwrap_err();
    assert!(error.to_string().contains("negative"));
}

#[test]
fn every_truncation_of_a_serialized_recoverable_is_rejected_cleanly() {
    let recoverable = LocalRecoverable::new(
        "/base/part-0".into(),
        "/base/.part-0.inprogress.abc".into(),
        7,
    );
    let serialized = recoverable.serialize().unwrap();
    for end in 0..serialized.len() {
        assert!(
            LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &serialized[..end])
                .is_err(),
            "truncated at {end} should be rejected"
        );
    }
    assert!(
        LocalRecoverable::deserialize(LocalRecoverable::SERIALIZER_VERSION, &serialized).is_ok()
    );
}

#[cfg(unix)]
#[test]
fn a_non_utf8_path_is_rejected_at_serialize_time() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let non_utf8_name = OsStr::from_bytes(&[b'a', 0xff, b'b']);
    let recoverable = LocalRecoverable::new(
        std::path::PathBuf::from(non_utf8_name),
        "/base/.temp".into(),
        0,
    );
    let error = recoverable.serialize().unwrap_err();
    assert!(error.to_string().contains("non-UTF-8 path"));
}
