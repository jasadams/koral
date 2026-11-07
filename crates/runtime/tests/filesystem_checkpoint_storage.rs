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
// {AbstractFileCheckpointStorageAccessTestBase,FsCheckpointStorageAccessTest}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Every @Test/@ParameterizedTest in AbstractFileCheckpointStorageAccessTestBase
// (applied here to FsCheckpointStorageAccess), mapped to an existing test
// below:
// - testPointerPathResolution -> pointer_resolution_handles_the_file_the_parent_dir_and_a_trailing_slash.
// - testFailingPointerPathResolution -> failing_pointer_path_resolution (the
//   null-value case is excluded: Rust's `&str` cannot be null).
// - testCreateCheckpointSubDirs(true) -> initialize_base_locations_creates_the_job_directory;
//   the `false` case is `without_checkpoint_sub_dirs_the_layout_sits_under_the_base_directory`.
// - testPersistMultipleMetadataOnlyCheckpoints -> two_storages_for_different_jobs_do_not_interfere.
// - writeToAlreadyExistingCheckpointFails -> writing_to_an_already_finalized_checkpoint_fails.
// - testSavepointPathConfiguredAndTarget, testSavepointPathConfiguredNoTarget,
//   testNoSavepointPathConfiguredAndTarget, testNoSavepointPathConfiguredNoTarget:
//   skipped. Savepoints are deferred (see checkpoint::metadata's module doc);
//   there is no `initializeLocationForSavepoint` and no default savepoint
//   directory to configure.
//
// FsCheckpointStorageAccessTest's own tests:
// - testSavepointsInOneDirectoryDefaultLocation, testSavepointsInOneDirectoryCustomLocation:
//   skipped (savepoints deferred, as above).
// - testTaskOwnedStateStream -> task_owned_state_stream_writes_under_the_task_owned_directory.
// - testDirectoriesForExclusiveAndSharedState -> exclusive_and_shared_scope_write_to_their_own_directories.
// - testStorageLocationMkdirs -> initialize_base_locations_creates_the_job_directory
//   (first half) and constructing_a_location_directly_creates_nothing_on_disk
//   (second half: there is no `resolveCheckpointStorageLocation` path in
//   this port -- Koral's single `initialize_location_for_checkpoint`
//   collapses the coordinator/worker split -- so the second half instead
//   pins that constructing an `FsCheckpointStorageLocation` directly is
//   itself pure and creates nothing).
// - testResolveCheckpointStorageLocation: skipped. Tests
//   `CheckpointStorageLocationReference` encoding and a mocked, scheme-resolved
//   `FileSystem`; Koral has one local file system and no location
//   reference (see the module doc comment on `state::filesystem_checkpoint_storage`).
// - testNotDuplicationCheckpointStateToolset, testDuplicationCheckpointStateToolset:
//   skipped. Both test `createTaskOwnedCheckpointStateToolset`/`FsCheckpointStateToolset`/
//   `PathsCopyingFileSystem`, the deferred file-merging/duplication toolset;
//   Koral's `CheckpointStorageAccess` trait has no member for it at all.
//
// The remaining tests below are this port's own: exact directory/file
// names pinned as golden strings, a wrong-scheme pointer rejection, and
// a failing-`mkdirs` fake proving the failure actually propagates rather
// than being swallowed.
//
// `FsCheckpointStorageLocationTest` and `FileSystemCheckpointStorageTest`
// do not exist at the pin (confirmed by name search); `FsCheckpointStorageLocation`
// and `FileSystemCheckpointStorage` are exercised only through
// `FsCheckpointStorageAccessTest`'s own tests above (the location through
// `storage.initialize_location_for_checkpoint`) and this port's own tests
// below for `FileSystemCheckpointStorage` directly.
//
// `FsStorageLocationReferenceTest`, `FsMergingCheckpointStorageLocationTest`
// and `CheckpointStorageLoaderTest` exist at the pin but are out of scope
// here; each belongs to a deferred feature -- location references, file
// merging and the configuration-driven storage loader -- not to this type.
// `MemoryCheckpointStorageAccessTest`
// is listed for the in-memory backend, which has no checkpoint-path
// variant in this port yet, so it is not exercised here either.

use koral_runtime::coordination::JobId;
use koral_runtime::core::fs::{FsOutputStream, LocalFileSystem, StdFileSystem, WriteMode};
use koral_runtime::state::filesystem::{FileStateHandle, RelativeFileStateHandle};
use koral_runtime::state::filesystem_checkpoint_storage::{
    CHECKPOINT_DIR_PREFIX, CHECKPOINT_SHARED_STATE_DIR, CHECKPOINT_TASK_OWNED_STATE_DIR,
    FileSystemCheckpointStorage, FsCheckpointStorageAccess, FsCheckpointStorageLocation,
};
use koral_runtime::state::storage::{
    CheckpointStateOutputStream, CheckpointStorage, CheckpointStorageAccess,
    CheckpointedStateScope, CompletedCheckpointStorageLocation,
};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const FILE_SIZE_THRESHOLD: usize = 1024;
const WRITE_BUFFER_SIZE: usize = 4096;

fn storage(checkpoint_dir: PathBuf) -> FsCheckpointStorageAccess {
    FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        checkpoint_dir,
        JobId::new(0),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    )
}

fn read_all(mut input: Box<dyn koral_runtime::state::StateInputStream>) -> Vec<u8> {
    let mut buffer = Vec::new();
    input.read_to_end(&mut buffer).unwrap();
    buffer
}

/// Golden names: the exact sub-directory and metadata-file names a
/// checkpoint directory is laid out with, not just "some directory was
/// created".
#[test]
fn directory_layout_uses_the_exact_flink_names() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());
    storage.initialize_base_locations_for_checkpoint().unwrap();

    let job_dir = dir.path().join(JobId::new(0).to_string());
    assert_eq!(storage.checkpoints_directory(), job_dir);
    assert_eq!(
        storage.shared_state_directory(),
        job_dir.join(CHECKPOINT_SHARED_STATE_DIR)
    );
    assert_eq!(CHECKPOINT_SHARED_STATE_DIR, "shared");
    assert_eq!(CHECKPOINT_TASK_OWNED_STATE_DIR, "taskowned");
    assert_eq!(CHECKPOINT_DIR_PREFIX, "chk-");

    let location = storage.initialize_location_for_checkpoint(42).unwrap();
    assert_eq!(location.checkpoint_directory(), job_dir.join("chk-42"));
    assert_eq!(
        location.shared_state_directory(),
        job_dir.join(CHECKPOINT_SHARED_STATE_DIR)
    );
    assert_eq!(
        location.task_owned_state_directory(),
        job_dir.join(CHECKPOINT_TASK_OWNED_STATE_DIR)
    );
    assert_eq!(
        location.metadata_file_path(),
        job_dir.join("chk-42").join("_metadata")
    );
}

/// Flink's `testStorageLocationMkdirs` (first half) and
/// `testCreateCheckpointSubDirs(true)`: before
/// `initialize_base_locations_for_checkpoint`, the job directory does
/// not exist; after it, it does, and
/// `initialize_location_for_checkpoint` creates the checkpoint-specific
/// subdirectory too.
#[test]
fn initialize_base_locations_creates_the_job_directory() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());

    assert!(!storage.checkpoints_directory().exists());
    storage.initialize_base_locations_for_checkpoint().unwrap();
    assert!(storage.checkpoints_directory().is_dir());
    assert!(storage.shared_state_directory().is_dir());
    assert!(storage.task_owned_state_directory().is_dir());

    let location = storage.initialize_location_for_checkpoint(42).unwrap();
    assert!(location.checkpoint_directory().is_dir());
}

/// Flink's `testStorageLocationMkdirs`, second half: constructing an
/// `FsCheckpointStorageLocation` directly (as the pin's own
/// `FsCheckpointStorageLocation` constructor, or the second half of
/// Flink's test via `resolveCheckpointStorageLocation`, which this port
/// has no equivalent of -- see the mapping header) never creates
/// anything on disk by itself; only `FsCheckpointStorageAccess::initialize_location_for_checkpoint`
/// (tested above) does the `mkdirs`.
#[test]
fn constructing_a_location_directly_creates_nothing_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let checkpoint_dir = dir.path().join("chk-1");

    let _location = FsCheckpointStorageLocation::new(
        Arc::new(StdFileSystem),
        checkpoint_dir.clone(),
        dir.path().join("shared"),
        dir.path().join("taskowned"),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );

    assert!(!checkpoint_dir.exists());
    assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
}

/// Flink's `testDirectoriesForExclusiveAndSharedState`: exclusive-scope
/// and shared-scope streams write into their own, distinct directories
/// -- pinned by exactly which directory each one actually is, a
/// stricter check than merely confirming the two differ (which a
/// scope-swapped implementation would also satisfy).
#[test]
fn exclusive_and_shared_scope_write_to_their_own_directories() {
    let dir = tempfile::tempdir().unwrap();
    // A zero threshold forces every write to disk immediately (Flink's
    // own pinned test instead calls the package-private `flushToFile()`
    // directly; a zero threshold reaches the same state through the
    // public API, as the task-owned-state-stream test above also does).
    let storage = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        JobId::new(0),
        0,
        WRITE_BUFFER_SIZE,
    );
    storage.initialize_base_locations_for_checkpoint().unwrap();
    let location = storage.initialize_location_for_checkpoint(1).unwrap();

    assert!(
        std::fs::read_dir(location.checkpoint_directory())
            .unwrap()
            .next()
            .is_none()
    );
    assert!(
        std::fs::read_dir(location.shared_state_directory())
            .unwrap()
            .next()
            .is_none()
    );

    let mut exclusive_stream =
        location.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive);
    exclusive_stream.write(&[42]).unwrap();
    let exclusive_handle = Box::new(exclusive_stream)
        .close_and_get_handle()
        .unwrap()
        .unwrap();
    assert_eq!(
        exclusive_handle.maybe_get_path().unwrap().parent().unwrap(),
        location.checkpoint_directory()
    );

    let mut shared_stream =
        location.create_checkpoint_state_output_stream(CheckpointedStateScope::Shared);
    shared_stream.write(&[42]).unwrap();
    let shared_handle = Box::new(shared_stream)
        .close_and_get_handle()
        .unwrap()
        .unwrap();
    assert_eq!(
        shared_handle.maybe_get_path().unwrap().parent().unwrap(),
        location.shared_state_directory()
    );

    assert_eq!(
        std::fs::read_dir(location.checkpoint_directory())
            .unwrap()
            .count(),
        1
    );
    assert_eq!(
        std::fs::read_dir(location.shared_state_directory())
            .unwrap()
            .count(),
        1
    );
}

/// Flink's `testTaskOwnedStateStream`: a small file-size threshold forces
/// the state to disk, in the task-owned directory specifically.
#[test]
fn task_owned_state_stream_writes_under_the_task_owned_directory() {
    let dir = tempfile::tempdir().unwrap();
    let storage = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        JobId::new(0),
        10,
        WRITE_BUFFER_SIZE,
    );
    storage.initialize_base_locations_for_checkpoint().unwrap();

    let data = b"Flopsy Mopsy Cotton Tail Peter";
    let mut stream = storage.create_task_owned_state_stream();
    stream.write(data).unwrap();
    let handle = Box::new(stream).close_and_get_handle().unwrap().unwrap();

    let file_path = handle.maybe_get_path().expect("state went to a file");
    assert_eq!(
        file_path.parent().unwrap(),
        storage.task_owned_state_directory()
    );
    // Task-owned state is not under any checkpoint's exclusive directory,
    // so the handle must be an absolute `FileStateHandle`, never a
    // `RelativeFileStateHandle` (which the `_metadata` encoder would
    // resolve against the wrong directory).
    assert!(handle.as_any().is::<FileStateHandle>());
    assert!(!handle.as_any().is::<RelativeFileStateHandle>());
    assert_eq!(read_all(handle.open_input_stream().unwrap()), data);
}

/// Flink's `FsCheckpointStorageLocation::disposeOnFailure`: a recursive
/// delete of the whole checkpoint directory, including any state files
/// already written into it.
#[test]
fn dispose_on_failure_removes_the_whole_checkpoint_directory() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());
    storage.initialize_base_locations_for_checkpoint().unwrap();
    let location = storage.initialize_location_for_checkpoint(1).unwrap();
    std::fs::write(location.checkpoint_directory().join("state-file"), b"x").unwrap();

    location.dispose_on_failure().unwrap();
    assert!(!location.checkpoint_directory().exists());
}

/// `dispose_on_failure` on an already-disposed (or never-materialized)
/// checkpoint directory is a silent no-op, matching Flink's own
/// `delete` returning `false` with no exception for a missing path.
#[test]
fn dispose_on_failure_is_idempotent_on_a_missing_directory() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());
    storage.initialize_base_locations_for_checkpoint().unwrap();
    let location = storage.initialize_location_for_checkpoint(1).unwrap();

    location.dispose_on_failure().unwrap();
    location.dispose_on_failure().unwrap();
}

/// Flink's `FsCompletedCheckpointStorageLocation::disposeStorageLocation`:
/// a non-recursive delete, refusing a non-empty directory (state handles
/// inside it must already be discarded individually first) and
/// succeeding once it actually is empty; idempotent on an
/// already-disposed location.
#[test]
fn dispose_storage_location_refuses_non_empty_succeeds_once_empty_and_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());
    storage.initialize_base_locations_for_checkpoint().unwrap();
    let location = storage.initialize_location_for_checkpoint(1).unwrap();
    let mut out = location.create_metadata_output_stream().unwrap();
    out.write_all(&[1, 2, 3]).unwrap();
    let finalized = out.close_and_finalize_checkpoint().unwrap();
    let completed = koral_runtime::state::filesystem::FsCompletedCheckpointStorageLocation::new(
        Arc::clone(finalized.metadata_handle.file_system()),
        finalized.exclusive_checkpoint_dir.clone(),
        finalized.metadata_handle,
        "unused".to_string(),
    );

    // The _metadata file is still there: disposal must refuse.
    assert!(completed.dispose_storage_location().is_err());
    assert!(finalized.exclusive_checkpoint_dir.exists());

    // Discard the metadata file itself, as the real discard sequence
    // would before ever calling dispose_storage_location.
    std::fs::remove_file(finalized.exclusive_checkpoint_dir.join("_metadata")).unwrap();
    completed.dispose_storage_location().unwrap();
    assert!(!finalized.exclusive_checkpoint_dir.exists());

    // Idempotent: disposing an already-gone location is a silent no-op.
    completed.dispose_storage_location().unwrap();
}

/// Flink's `testPointerPathResolution`: a pointer to the metadata file
/// itself, to its parent directory, and to that parent directory with a
/// trailing slash, all resolve to the same external pointer and the same
/// metadata content.
#[test]
fn a_directory_pointer_missing_metadata_names_the_file_and_tells_the_caller_to_use_it_directly() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("empty-checkpoint-dir");
    std::fs::create_dir_all(&folder).unwrap();
    let storage = storage(dir.path().to_path_buf());

    let error = match storage.resolve_checkpoint(&format!("file:{}", folder.display())) {
        Ok(_) => panic!("expected a directory with no _metadata file to be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert_eq!(
        error.to_string(),
        format!(
            "Cannot find meta data file '_metadata' in directory '{}'. Please try to load the \
             checkpoint/savepoint directly from the metadata file instead of the directory.",
            folder.display()
        )
    );
}

#[test]
fn pointer_resolution_handles_the_file_the_parent_dir_and_a_trailing_slash() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("folder");
    std::fs::create_dir_all(&folder).unwrap();
    let metadata_file = folder.join("_metadata");
    let data = vec![7u8; 2048];
    std::fs::write(&metadata_file, &data).unwrap();

    let storage = storage(dir.path().join("unrelated-checkpoint-dir"));
    let base_pointer = format!("file:{}", folder.display());

    let pointer1 = format!("file:{}", metadata_file.display());
    let pointer2 = format!("file:{}", folder.display());
    let pointer3 = format!("file:{}/", folder.display());

    for pointer in [&pointer1, &pointer2, &pointer3] {
        let completed = storage.resolve_checkpoint(pointer).unwrap();
        assert_eq!(completed.external_pointer(), base_pointer);
        assert_eq!(
            read_all(completed.metadata_handle().open_input_stream().unwrap()),
            data
        );
    }
}

/// Restores the process's working directory on drop, so a test that
/// changes it (to exercise a relative pointer) cannot leak that change
/// into any test running after it. This is only safe because every
/// other test in this binary (which runs its tests on multiple threads
/// in one process) uses an absolute tempdir path and never a relative
/// one: a future test that adds a relative path in this file must
/// serialize on the current directory instead of relying on this guard
/// alone, or move to its own test binary.
struct RestoreCurrentDir(PathBuf);
impl Drop for RestoreCurrentDir {
    fn drop(&mut self) {
        let _ = std::env::set_current_dir(&self.0);
    }
}

/// A relative pointer (no leading slash, no `file:` prefix) must resolve
/// to the same, fully qualified, absolute `file:` pointer a direct,
/// absolute pointer to the identical directory would -- not a pointer
/// that still carries the relative spelling, which would depend on
/// whatever the current directory happens to be when it is later
/// resolved again.
#[test]
fn a_relative_pointer_resolves_to_the_qualified_absolute_pointer() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().canonicalize().unwrap().join("folder");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join("_metadata"), b"relative pointer data").unwrap();

    let original_dir = std::env::current_dir().unwrap();
    let _restore = RestoreCurrentDir(original_dir);
    std::env::set_current_dir(dir.path()).unwrap();

    let storage = storage(folder.clone());
    let completed = storage.resolve_checkpoint("folder").unwrap();

    assert_eq!(
        completed.external_pointer(),
        format!("file:{}", folder.display())
    );
    assert_eq!(
        read_all(completed.metadata_handle().open_input_stream().unwrap()),
        b"relative pointer data"
    );
}

/// Flink's `testFailingPointerPathResolution`, minus the null-value case
/// (Rust's `&str` cannot be null).
#[test]
fn failing_pointer_path_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());

    assert!(storage.resolve_checkpoint("").is_err());
    assert!(
        storage
            .resolve_checkpoint("this-is_not/a#filepath.at.all")
            .is_err()
    );
    let missing = dir.path().join("does-not-exist");
    let error = match storage.resolve_checkpoint(&missing.display().to_string()) {
        Ok(_) => panic!("expected a missing path to be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert_eq!(
        error.to_string(),
        format!(
            "Cannot find checkpoint or savepoint file/directory '{}' on file system 'file'.",
            missing.display()
        )
    );
}

/// This port's own: a pointer naming a non-local scheme is rejected
/// outright, matching the Koral decision that only `file:` (or a bare
/// path) is accepted and any other scheme is rejected rather than
/// mishandled.
#[test]
fn pointer_resolution_rejects_a_non_file_scheme() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());

    let error = match storage.resolve_checkpoint("s3://bucket/checkpoint-dir") {
        Ok(_) => panic!("expected the non-file scheme to be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(
        error.to_string().contains("is not a valid file URI"),
        "unexpected error: {error}"
    );
}

/// Flink's `testPersistMultipleMetadataOnlyCheckpoints`: two storages for
/// different jobs under the same base directory do not collide, and
/// pointer resolution does not depend on which storage instance resolves
/// it (Flink's own `resolveCheckpointPointer` is `static`).
#[test]
fn two_storages_for_different_jobs_do_not_interfere() {
    let dir = tempfile::tempdir().unwrap();
    let checkpoint_id = 177;

    let storage1 = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        JobId::new(1),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );
    storage1.initialize_base_locations_for_checkpoint().unwrap();
    let storage2 = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        JobId::new(2),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );
    storage2.initialize_base_locations_for_checkpoint().unwrap();

    let location1 = storage1
        .initialize_location_for_checkpoint(checkpoint_id)
        .unwrap();
    let location2 = storage2
        .initialize_location_for_checkpoint(checkpoint_id)
        .unwrap();

    let data1 = [77u8, 66, 55, 99, 88];
    let data2 = [1u8, 3, 2, 5, 4];

    let mut out1 = location1.create_metadata_output_stream().unwrap();
    out1.write_all(&data1).unwrap();
    let finalized1 = out1.close_and_finalize_checkpoint().unwrap();
    let pointer1 = format!("file:{}", finalized1.exclusive_checkpoint_dir.display());

    let mut out2 = location2.create_metadata_output_stream().unwrap();
    out2.write_all(&data2).unwrap();
    let finalized2 = out2.close_and_finalize_checkpoint().unwrap();
    let pointer2 = format!("file:{}", finalized2.exclusive_checkpoint_dir.display());

    // Directories: one per job, nested one per checkpoint.
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);

    // Both storages can resolve both pointers.
    for pointer in [&pointer1, &pointer2] {
        let expected = if pointer == &pointer1 {
            &data1[..]
        } else {
            &data2[..]
        };
        for storage in [&storage1, &storage2] {
            assert_eq!(
                read_all(
                    storage
                        .resolve_checkpoint(pointer)
                        .unwrap()
                        .metadata_handle()
                        .open_input_stream()
                        .unwrap()
                ),
                expected
            );
        }
    }
}

/// Flink's `writeToAlreadyExistingCheckpointFails`.
#[test]
fn writing_to_an_already_finalized_checkpoint_fails() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());
    storage.initialize_base_locations_for_checkpoint().unwrap();
    let location = storage.initialize_location_for_checkpoint(177).unwrap();

    let mut out = location.create_metadata_output_stream().unwrap();
    out.write_all(&[8, 8, 4, 5, 2, 6, 3]).unwrap();
    out.close_and_finalize_checkpoint().unwrap();

    assert!(location.create_metadata_output_stream().is_err());
}

/// A `LocalFileSystem` whose `mkdirs` always fails, proving a directory
/// creation failure actually propagates as an `Err` from
/// `initialize_base_locations_for_checkpoint`/`initialize_location_for_checkpoint`,
/// rather than being swallowed.
struct FailingMkdirsFs {
    inner: StdFileSystem,
}

impl LocalFileSystem for FailingMkdirsFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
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
    fn mkdirs(&self, _path: &Path) -> std::io::Result<()> {
        Err(std::io::Error::other("Test mkdirs IOException."))
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        self.inner.is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        self.inner.delete_directory(path, recursive)
    }
}

#[test]
fn a_failing_mkdirs_propagates_from_initialize_base_locations() {
    let dir = tempfile::tempdir().unwrap();
    let storage = FsCheckpointStorageAccess::new(
        Arc::new(FailingMkdirsFs {
            inner: StdFileSystem,
        }),
        dir.path().to_path_buf(),
        JobId::new(0),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );

    let error = storage
        .initialize_base_locations_for_checkpoint()
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::Other);
    assert_eq!(
        error.to_string(),
        format!(
            "Failed to create directory for shared state: {}",
            storage.shared_state_directory().display()
        )
    );
    let source =
        std::error::Error::source(&error).expect("the original mkdirs error is kept as source");
    assert!(
        source.to_string().contains("Test mkdirs IOException."),
        "unexpected source: {source}"
    );
}

/// `LocalFileSystem` that fails `mkdirs` with a chosen `io::ErrorKind` for
/// exactly one target directory and delegates every other call,
/// including `mkdirs` on any other path, to the real file system -- so
/// the shared-state `mkdirs` in `initialize_base_locations_for_checkpoint`
/// still succeeds and only the task-owned one fails.
struct FailingMkdirsForPathFs {
    inner: StdFileSystem,
    failing_path: PathBuf,
    kind: std::io::ErrorKind,
}

impl LocalFileSystem for FailingMkdirsForPathFs {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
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
        if path == self.failing_path {
            Err(std::io::Error::new(self.kind, "Test mkdirs IOException."))
        } else {
            self.inner.mkdirs(path)
        }
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        self.inner.is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        self.inner.delete_directory(path, recursive)
    }
}

/// The second `mkdirs` call in `initialize_base_locations_for_checkpoint`
/// (task-owned state) is wrapped with its own role text and keeps the
/// original `io::ErrorKind`, just like the first (shared state) above.
#[test]
fn a_failing_task_owned_mkdirs_propagates_from_initialize_base_locations() {
    let dir = tempfile::tempdir().unwrap();
    // The failing path must match what `FsCheckpointStorageAccess::new`
    // actually computes (under the job-id subdirectory), not a guess at
    // its layout, so build a throwaway instance first just to read it.
    let task_owned_dir = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        JobId::new(0),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    )
    .task_owned_state_directory()
    .to_path_buf();
    let storage = FsCheckpointStorageAccess::new(
        Arc::new(FailingMkdirsForPathFs {
            inner: StdFileSystem,
            failing_path: task_owned_dir.clone(),
            kind: std::io::ErrorKind::PermissionDenied,
        }),
        dir.path().to_path_buf(),
        JobId::new(0),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );

    let error = storage
        .initialize_base_locations_for_checkpoint()
        .unwrap_err();
    // The shared-state mkdirs must have actually run (and succeeded)
    // before the task-owned one failed, not been skipped.
    assert!(storage.shared_state_directory().is_dir());
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    assert_eq!(
        error.to_string(),
        format!(
            "Failed to create directory for task owned state: {}",
            task_owned_dir.display()
        )
    );
    let source =
        std::error::Error::source(&error).expect("the original mkdirs error is kept as source");
    assert!(
        source.to_string().contains("Test mkdirs IOException."),
        "unexpected source: {source}"
    );
}

/// Flink's `testCreateCheckpointSubDirs`: without the sub-directory the job's
/// checkpoints, `shared/` and `taskowned/` sit directly under the base directory.
#[test]
fn without_checkpoint_sub_dirs_the_layout_sits_under_the_base_directory() {
    let dir = tempfile::tempdir().unwrap();
    let job = JobId::new(7);
    let with = FsCheckpointStorageAccess::new_with_checkpoint_sub_dirs(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        true,
        job,
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );
    assert_eq!(
        with.checkpoints_directory(),
        dir.path().join(job.to_string())
    );
    let without = FsCheckpointStorageAccess::new_with_checkpoint_sub_dirs(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        false,
        job,
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );
    assert_eq!(without.checkpoints_directory(), dir.path());
    assert_eq!(without.shared_state_directory(), dir.path().join("shared"));
    assert_eq!(
        without.task_owned_state_directory(),
        dir.path().join("taskowned")
    );
    let location = without.initialize_location_for_checkpoint(5).unwrap();
    assert_eq!(location.checkpoint_directory(), dir.path().join("chk-5"));
    // `new` keeps Flink's default: the sub-directory is created.
    let default = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        job,
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );
    assert_eq!(
        default.checkpoints_directory(),
        with.checkpoints_directory()
    );
}

/// Flink's `initializeLocationForCheckpoint` ignores the result of
/// `fileSystem.mkdirs(checkpointDir)` (unlike the checked call in
/// `initializeBaseLocationsForCheckpoint`), so a directory that cannot be created
/// does not fail this step; a stream opened into it fails later instead.
#[test]
fn a_failing_mkdirs_is_ignored_by_initialize_location_for_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let storage = FsCheckpointStorageAccess::new(
        Arc::new(FailingMkdirsFs {
            inner: StdFileSystem,
        }),
        dir.path().to_path_buf(),
        JobId::new(0),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );

    storage
        .initialize_location_for_checkpoint(1)
        .expect("the mkdirs failure is ignored");
}

/// The ignored failure surfaces when a stream is opened into the directory: here the
/// checkpoint directory's path is occupied by a file.
#[test]
fn a_checkpoint_directory_that_could_not_be_created_fails_the_metadata_stream() {
    let dir = tempfile::tempdir().unwrap();
    let storage = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        JobId::new(0),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );
    let checkpoints = storage.initialize_location_for_checkpoint(1).unwrap();
    let checkpoint_dir = checkpoints.checkpoint_directory().to_path_buf();
    std::fs::remove_dir_all(&checkpoint_dir).unwrap();
    std::fs::write(&checkpoint_dir, b"in the way").unwrap();
    let again = storage
        .initialize_location_for_checkpoint(1)
        .expect("a file in the way does not fail the location");
    assert!(again.create_metadata_output_stream().is_err());
}

/// `FileSystemCheckpointStorage::new` leaves both sizes unset, so the accessors
/// return Flink's own defaults: the raw `FS_SMALL_FILE_THRESHOLD` (20 KiB) and
/// `FS_WRITE_BUFFER_SIZE` (4 KiB). The size a checkpoint stream buffers is
/// `Math.max(writeBufferSize, fileStateThreshold)`, 20 KiB by default.
#[test]
fn file_system_checkpoint_storage_uses_flinks_own_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let storage =
        FileSystemCheckpointStorage::new(Arc::new(StdFileSystem), dir.path().to_path_buf());
    assert_eq!(storage.checkpoint_path(), dir.path());
    assert_eq!(storage.min_file_size_threshold(), 20 * 1024);
    assert_eq!(storage.write_buffer_size(), 4 * 1024);
    assert_eq!(storage.stream_buffer_size(), 20 * 1024);
    let large = FileSystemCheckpointStorage::with_thresholds(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        1024,
        64 * 1024,
    );
    assert_eq!(large.stream_buffer_size(), 64 * 1024);
}

/// The default storage's thresholds must not panic when used to create
/// a task-owned stream: `FsCheckpointStateOutputStream::new`'s own
/// `buffer_size >= local_state_threshold` precondition would otherwise
/// fire with the raw, unraised 4 KiB buffer against the 20 KiB
/// threshold.
#[test]
fn the_default_storages_thresholds_do_not_panic_creating_a_task_owned_stream() {
    let dir = tempfile::tempdir().unwrap();
    let storage =
        FileSystemCheckpointStorage::new(Arc::new(StdFileSystem), dir.path().to_path_buf());
    let access = storage.create_checkpoint_storage(JobId::new(0)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let mut stream = access.create_task_owned_state_stream().unwrap();
    stream.write(&[1, 2, 3]).unwrap();
    assert!(stream.close_and_get_handle().unwrap().is_some());
}

/// `FileSystemCheckpointStorage::create_checkpoint_storage` builds an
/// access rooted at `<checkpoint_path>/<job-id>/`, and
/// `FileSystemCheckpointStorage::resolve_checkpoint` resolves pointers
/// the same way `FsCheckpointStorageAccess::resolve_checkpoint` does
/// (both delegate to the same free function, matching Flink's own
/// `static resolveCheckpointPointer`).
#[test]
fn file_system_checkpoint_storage_creates_access_and_resolves_pointers() {
    let dir = tempfile::tempdir().unwrap();
    let storage = FileSystemCheckpointStorage::with_thresholds(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        FILE_SIZE_THRESHOLD,
        WRITE_BUFFER_SIZE,
    );
    let job_id = JobId::new(9);
    let access = storage.create_checkpoint_storage(job_id).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access.initialize_location_for_checkpoint(1).unwrap();

    let mut out = location.create_metadata_output_stream().unwrap();
    out.write(&[1, 2, 3]).unwrap();
    let finalized = out.close_and_get_location().unwrap();
    let pointer = finalized.external_pointer().to_string();

    let resolved = storage.resolve_checkpoint(&pointer).unwrap();
    assert_eq!(
        read_all(resolved.metadata_handle().open_input_stream().unwrap()),
        [1, 2, 3]
    );
}

/// Flink's checkpoint id `0` is legal (`checkArgument(checkpointId >= 0)`
/// only rejects negative ids), and the file-state-size threshold may
/// equal (not just stay below) the maximum.
#[test]
fn checkpoint_id_zero_and_the_maximum_threshold_are_both_legal() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());
    storage.initialize_base_locations_for_checkpoint().unwrap();
    assert!(storage.initialize_location_for_checkpoint(0).is_ok());

    let _storage_at_max = FileSystemCheckpointStorage::with_thresholds(
        Arc::new(StdFileSystem),
        dir.path().join("at-max"),
        koral_runtime::state::filesystem::MAX_FILE_STATE_THRESHOLD,
        koral_runtime::state::filesystem::MAX_FILE_STATE_THRESHOLD,
    );
}

/// `resolve_checkpoint_pointer`'s resolved metadata handle reports the
/// real size of the `_metadata` file, not a placeholder.
#[test]
fn resolved_metadata_handle_reports_the_real_state_size() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());
    storage.initialize_base_locations_for_checkpoint().unwrap();
    let location = storage.initialize_location_for_checkpoint(1).unwrap();
    let mut out = location.create_metadata_output_stream().unwrap();
    let data = [1u8, 2, 3, 4, 5, 6, 7];
    out.write_all(&data).unwrap();
    let finalized = out.close_and_finalize_checkpoint().unwrap();

    let resolved = storage
        .resolve_checkpoint(&format!(
            "file:{}",
            finalized.exclusive_checkpoint_dir.display()
        ))
        .unwrap();
    assert_eq!(resolved.metadata_handle().state_size(), data.len() as i64);
}

/// The empty-pointer precondition's exact text is pinned, not just that
/// it is some `Err`.
#[test]
fn empty_pointer_error_text_is_pinned() {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path().to_path_buf());
    let error = match storage.resolve_checkpoint("") {
        Ok(_) => panic!("expected the empty pointer to be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(
        error.to_string().contains("empty checkpoint pointer"),
        "unexpected error: {error}"
    );
}

/// `FsCheckpointMetadataOutputStream`'s generic `CheckpointMetadataOutputStream`
/// adapter builds its `FsCompletedCheckpointStorageLocation`'s pointer
/// from the exclusive checkpoint directory, with Koral's `file:` prefix
/// -- not from the metadata file's own path, and not without the
/// prefix.
#[test]
fn close_and_get_location_adapter_pointer_is_the_qualified_file_prefixed_directory() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("folder");
    let path = folder.join("_metadata");
    let stream: Box<dyn koral_runtime::state::storage::CheckpointMetadataOutputStream> = Box::new(
        koral_runtime::core::metadata_output_stream::FsCheckpointMetadataOutputStream::new(
            Arc::new(StdFileSystem),
            path,
            folder.clone(),
        )
        .unwrap(),
    );
    let location = stream.close_and_get_location().unwrap();
    assert_eq!(
        location.external_pointer(),
        format!("file:{}", folder.display())
    );
}

/// One test that exercises every `CheckpointStorageAccess`/
/// `CheckpointStorageLocation`/`CheckpointStreamFactory` adapter through
/// its boxed trait object -- shared, exclusive, task-owned and
/// resolve -- so a scope-swap or an adapter that always returns `Err`
/// cannot hide behind only ever being called on the concrete type.
#[test]
fn every_adapter_works_through_its_boxed_trait_object() {
    let dir = tempfile::tempdir().unwrap();
    let concrete_access = FsCheckpointStorageAccess::new(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        JobId::new(0),
        0,
        WRITE_BUFFER_SIZE,
    );
    concrete_access
        .initialize_base_locations_for_checkpoint()
        .unwrap();
    let concrete_location = concrete_access
        .initialize_location_for_checkpoint(1)
        .unwrap();
    // Recorded from the concrete types before erasing them below, so the
    // exclusive/shared assertions can pin the exact directory each scope
    // must use, not just that the two differ (which a scope-swapped
    // adapter would also satisfy).
    let expected_exclusive_dir = concrete_location.checkpoint_directory().to_path_buf();
    let expected_shared_dir = concrete_location.shared_state_directory().to_path_buf();

    let access: std::sync::Arc<dyn CheckpointStorageAccess> = Arc::new(concrete_access);
    let location: Box<dyn koral_runtime::state::storage::CheckpointStorageLocation> =
        Box::new(concrete_location);

    let mut exclusive = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    exclusive.write(&[1]).unwrap();
    let exclusive_handle = exclusive.close_and_get_handle().unwrap().unwrap();
    assert_eq!(
        exclusive_handle.maybe_get_path().unwrap().parent().unwrap(),
        expected_exclusive_dir
    );

    let mut shared = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Shared)
        .unwrap();
    shared.write(&[1]).unwrap();
    let shared_handle = shared.close_and_get_handle().unwrap().unwrap();
    assert_eq!(
        shared_handle.maybe_get_path().unwrap().parent().unwrap(),
        expected_shared_dir
    );

    let mut task_owned = access.create_task_owned_state_stream().unwrap();
    task_owned.write(&[1]).unwrap();
    task_owned.close_and_get_handle().unwrap();

    let mut metadata_out = location.create_metadata_output_stream().unwrap();
    metadata_out.write(&[9, 9, 9]).unwrap();
    let completed = metadata_out.close_and_get_location().unwrap();
    let pointer = completed.external_pointer().to_string();

    // Resolved through both the storage-access adapter and the
    // location's own `CheckpointStreamFactory::resolve_checkpoint`
    // adapter (inherited via `CheckpointStorageLocation`'s supertrait),
    // since each is a separate, independently boxed trait-method
    // forwarder to the same free function.
    let resolved_via_access = access.resolve_checkpoint(&pointer).unwrap();
    assert_eq!(
        read_all(
            resolved_via_access
                .metadata_handle()
                .open_input_stream()
                .unwrap()
        ),
        [9, 9, 9]
    );
    let resolved_via_location = location.resolve_checkpoint(&pointer).unwrap();
    assert_eq!(
        read_all(
            resolved_via_location
                .metadata_handle()
                .open_input_stream()
                .unwrap()
        ),
        [9, 9, 9]
    );
}
