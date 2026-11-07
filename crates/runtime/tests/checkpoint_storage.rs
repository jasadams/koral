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
// Modified for Koral from flink-runtime state/storage/JobManagerCheckpointStorage.java,
// state/memory/{MemoryBackendCheckpointStorageAccess,PersistentMetadataCheckpointStorageLocation,
// NonPersistentMetadataCheckpointStorageLocation}.java, runtime/state interfaces,
// and their tests (MemoryCheckpointStorageAccessTest,
// AbstractFileCheckpointStorageAccessTestBase) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use koral_runtime::coordination::JobId;
use koral_runtime::core::fs::{FsOutputStream, LocalFileSystem, StdFileSystem, WriteMode};
use koral_runtime::state::{
    ByteStreamStateHandle, CheckpointStorage, CheckpointedStateScope,
    CompletedCheckpointStorageLocation, JobManagerCheckpointStorage, StateInputStream,
    StreamStateHandle,
};
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[test]
fn job_manager_storage_reports_no_ha_or_savepoint_location() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    assert!(!access.supports_highly_available_storage());
    assert!(!access.has_default_savepoint_location());
    access.initialize_base_locations_for_checkpoint().unwrap();
}

#[test]
fn state_streams_write_and_expose_an_in_memory_handle() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(3).unwrap();

    for scope in [
        CheckpointedStateScope::Exclusive,
        CheckpointedStateScope::Shared,
    ] {
        let mut stream = location
            .create_checkpoint_state_output_stream(scope)
            .unwrap();
        stream.write(b"hello ").unwrap();
        stream.write(b"checkpoint").unwrap();
        let handle = stream
            .close_and_get_handle()
            .unwrap()
            .expect("a written stream has a handle");
        assert_eq!(handle.state_size(), 16);
        let data = handle
            .as_any()
            .downcast_ref::<koral_runtime::state::ByteStreamStateHandle>()
            .unwrap()
            .data();
        assert_eq!(data, b"hello checkpoint");
        handle
            .discard_state()
            .get_timeout(Duration::from_secs(1))
            .unwrap();
    }
}

#[test]
fn state_stream_enforces_the_configured_maximum() {
    let storage = JobManagerCheckpointStorage::with_max_state_size(3);
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(1).unwrap();
    let mut stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    stream.write(b"abc").unwrap();
    let handle = stream
        .close_and_get_handle()
        .unwrap()
        .expect("an exact-limit stream has a handle");
    assert_eq!(handle.state_size(), 3);

    let mut stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    stream.write(b"abcd").unwrap();
    let error = stream
        .close_and_get_handle()
        .expect_err("the bound is checked at close");
    assert!(
        error
            .to_string()
            .contains("maximum permitted memory-backed state"),
        "{error}"
    );
}

#[test]
fn an_empty_stream_closes_without_a_handle() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(1).unwrap();
    let stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    assert!(stream.close_and_get_handle().unwrap().is_none());

    // Any write, including a zero-length one, makes the stream non-empty in
    // Flink and produces a zero-byte handle.
    let mut stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    stream.write(&[]).unwrap();
    let handle = stream
        .close_and_get_handle()
        .unwrap()
        .expect("a written stream has a handle");
    assert_eq!(handle.state_size(), 0);
}

#[test]
fn metadata_bytes_are_retained_in_memory() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(11).unwrap();
    let mut metadata = location.create_metadata_output_stream().unwrap();
    metadata.write(b"metadata-bytes").unwrap();
    let completed = metadata.close_and_get_location().unwrap();
    let handle = completed.metadata_handle();
    assert_eq!(handle.state_size(), 14);
    let data = handle
        .as_any()
        .downcast_ref::<koral_runtime::state::ByteStreamStateHandle>()
        .unwrap()
        .data();
    assert_eq!(data, b"metadata-bytes");
}

#[test]
fn metadata_stream_produces_the_constant_non_addressable_pointer() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(11).unwrap();
    let metadata = location.create_metadata_output_stream().unwrap();
    let completed = metadata.close_and_get_location().unwrap();
    assert_eq!(
        completed.external_pointer(),
        "<checkpoint-not-externally-addressable>"
    );
    assert_eq!(completed.metadata_handle().state_size(), 0);
    completed.dispose_storage_location().unwrap();
    location.dispose_on_failure().unwrap();
}

/// The pointer is one constant: another job and another checkpoint id produce the
/// same text, and resolving what the location produced fails as not found through
/// the storage, the access object and the location.
#[test]
fn the_non_addressable_pointer_is_constant_and_never_resolvable() {
    let storage = JobManagerCheckpointStorage::new();
    let mut pointers = Vec::new();
    for (job, id) in [(1, 1), (2, 1), (1, 9)] {
        let access = storage.create_checkpoint_storage(JobId::new(job)).unwrap();
        let location = access.initialize_location_for_checkpoint(id).unwrap();
        let completed = location
            .create_metadata_output_stream()
            .unwrap()
            .close_and_get_location()
            .unwrap();
        pointers.push(completed.external_pointer().to_owned());
        let pointer = completed.external_pointer();
        for error in [
            storage.resolve_checkpoint(pointer).err().unwrap(),
            access.resolve_checkpoint(pointer).err().unwrap(),
            location.resolve_checkpoint(pointer).err().unwrap(),
        ] {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
            assert_eq!(
                error.to_string(),
                format!(
                    "Cannot find checkpoint or savepoint file/directory '{pointer}' on file system 'file'."
                )
            );
        }
    }
    assert!(
        pointers
            .iter()
            .all(|p| p == "<checkpoint-not-externally-addressable>")
    );
}

/// Flink's `testNonPersistentCheckpointLocation`: the non-addressable pointer cannot
/// be resolved, and the failure is `FileNotFoundException` with the resolver's text.
#[test]
fn resolving_without_a_checkpoint_path_fails_as_not_found() {
    let storage = JobManagerCheckpointStorage::new();
    let sentinel = "<checkpoint-not-externally-addressable>";
    let error = storage.resolve_checkpoint(sentinel).err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert_eq!(
        error.to_string(),
        format!(
            "Cannot find checkpoint or savepoint file/directory '{sentinel}' on file system 'file'."
        )
    );
    // The per-job access object and the location resolve the same way.
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    assert_eq!(
        access
            .resolve_checkpoint(sentinel)
            .err()
            .unwrap()
            .to_string(),
        error.to_string()
    );
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access.initialize_location_for_checkpoint(1).unwrap();
    assert_eq!(
        location
            .resolve_checkpoint(sentinel)
            .err()
            .unwrap()
            .to_string(),
        error.to_string()
    );
    // An empty pointer and a pointer with an unsupported scheme are refused by the
    // real resolver, not echoed.
    assert!(storage.resolve_checkpoint("").is_err());
    assert_eq!(
        storage
            .resolve_checkpoint("hdfs://job/chk-1")
            .err()
            .unwrap()
            .kind(),
        std::io::ErrorKind::InvalidInput
    );
}

/// A pointer that names a real checkpoint directory resolves through the real
/// resolver even though the storage has no checkpoint path of its own, as in Flink
/// where the file system comes from the pointer.
#[test]
fn resolving_without_a_checkpoint_path_reads_a_real_checkpoint_directory() {
    let dir = tempfile::tempdir().unwrap();
    let checkpoint = dir.path().join("chk-1");
    std::fs::create_dir(&checkpoint).unwrap();
    std::fs::write(checkpoint.join("_metadata"), b"metadata").unwrap();
    let storage = JobManagerCheckpointStorage::new();
    let resolved = storage
        .resolve_checkpoint(&checkpoint.display().to_string())
        .unwrap();
    assert_eq!(resolved.metadata_handle().state_size(), 8);
}

/// Counts the file system calls made through it.
#[derive(Default)]
struct CountingFileSystem {
    calls: AtomicUsize,
}

impl CountingFileSystem {
    fn tick(&self) -> StdFileSystem {
        self.calls.fetch_add(1, Ordering::SeqCst);
        StdFileSystem
    }
}

impl LocalFileSystem for CountingFileSystem {
    fn create(&self, path: &Path, mode: WriteMode) -> std::io::Result<Box<dyn FsOutputStream>> {
        self.tick().create(path, mode)
    }
    fn open(&self, path: &Path) -> std::io::Result<Box<dyn StateInputStream>> {
        self.tick().open(path)
    }
    fn delete(&self, path: &Path) -> std::io::Result<()> {
        self.tick().delete(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        self.tick().exists(path)
    }
    fn rename_no_replace(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.tick().rename_no_replace(from, to)
    }
    fn file_size(&self, path: &Path) -> std::io::Result<i64> {
        self.tick().file_size(path)
    }
    fn truncate(&self, path: &Path, length: i64) -> std::io::Result<()> {
        self.tick().truncate(path, length)
    }
    fn open_for_append(&self, path: &Path) -> std::io::Result<(Box<dyn FsOutputStream>, i64)> {
        self.tick().open_for_append(path)
    }
    fn mkdirs(&self, path: &Path) -> std::io::Result<()> {
        self.tick().mkdirs(path)
    }
    fn is_dir(&self, path: &Path) -> std::io::Result<bool> {
        self.tick().is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> std::io::Result<()> {
        self.tick().delete_directory(path, recursive)
    }
}

/// A storage with a checkpoint path resolves pointers through its own file system.
#[test]
fn resolving_with_a_checkpoint_path_uses_the_storages_file_system() {
    let dir = tempfile::tempdir().unwrap();
    let checkpoint = dir.path().join("chk-1");
    std::fs::create_dir(&checkpoint).unwrap();
    std::fs::write(checkpoint.join("_metadata"), b"metadata").unwrap();
    let fs = Arc::new(CountingFileSystem::default());
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::clone(&fs) as Arc<dyn LocalFileSystem>,
        dir.path().to_path_buf(),
    );
    let pointer = checkpoint.display().to_string();
    storage.resolve_checkpoint(&pointer).unwrap();
    let after_storage = fs.calls.load(Ordering::SeqCst);
    assert!(after_storage > 0);
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    access.resolve_checkpoint(&pointer).unwrap();
    assert!(fs.calls.load(Ordering::SeqCst) > after_storage);
}

#[test]
fn task_owned_stream_is_available_for_wal_state() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    let mut stream = access.create_task_owned_state_stream().unwrap();
    stream.write(b"wal").unwrap();
    let handle = stream
        .close_and_get_handle()
        .unwrap()
        .expect("the WAL stream has a handle");
    assert_eq!(handle.state_size(), 3);

    let mut oversized = access.create_task_owned_state_stream().unwrap();
    oversized.write(&vec![0u8; 5 * 1024 * 1024 + 1]).unwrap();
    assert!(
        oversized
            .close_and_get_handle()
            .expect_err("the task-owned stream shares the bound")
            .to_string()
            .contains("maximum permitted memory-backed state")
    );
}

#[test]
#[should_panic(expected = "maxStateSize must be > 0")]
fn storage_rejects_a_zero_max_state_size() {
    let _ = JobManagerCheckpointStorage::with_max_state_size(0);
}

/// Flink's constructors build the checkpoint path through
/// `ExternalizedSnapshotLocation.validatePath`: a path without a scheme and the root
/// directory are rejected.
#[test]
#[should_panic(expected = "The scheme (hdfs://, file://, etc) is null.")]
fn storage_with_a_relative_path_is_rejected() {
    let _ = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        std::path::PathBuf::from("relative/checkpoints"),
    );
}

#[test]
#[should_panic(expected = "Cannot use the root directory for checkpoints.")]
fn storage_with_the_root_directory_is_rejected() {
    let _ = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        std::path::PathBuf::from("/"),
    );
}

#[test]
#[should_panic(expected = "checkpointId must not be negative")]
fn storage_rejects_a_negative_checkpoint_id() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    let _ = access.initialize_location_for_checkpoint(-1);
}

#[test]
fn handles_outlive_their_streams_and_cross_threads() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Arc<dyn koral_runtime::state::StreamStateHandle>>();
    assert_send_sync::<Arc<dyn koral_runtime::state::CheckpointStorageAccess>>();

    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(2).unwrap();
    let mut stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    stream.write(b"outlive").unwrap();
    let handle = stream
        .close_and_get_handle()
        .unwrap()
        .expect("a written stream has a handle");
    let thread = std::thread::spawn(move || handle.state_size());
    assert_eq!(thread.join().unwrap(), 7);
}

/// Flink's `MemoryCheckpointOutputStream.getPos`: the number of bytes
/// buffered so far.
#[test]
fn a_memory_streams_position_tracks_bytes_written() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(3).unwrap();
    let mut stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();

    assert_eq!(stream.pos().unwrap(), 0);
    stream.write(b"abc").unwrap();
    assert_eq!(stream.pos().unwrap(), 3);
    stream.write(b"de").unwrap();
    assert_eq!(stream.pos().unwrap(), 5);
}

/// Flink `MemoryCheckpointOutputStreamTest.testStateStream`: a written
/// stream's handle can be read back byte for byte.
#[test]
fn a_written_handle_can_be_read_back() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(3).unwrap();
    let mut stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    stream.write(b"hello checkpoint").unwrap();
    let handle = stream.close_and_get_handle().unwrap().unwrap();

    assert_eq!(
        handle.as_bytes_if_in_memory(),
        Some(&b"hello checkpoint"[..])
    );

    let mut input = handle.open_input_stream().unwrap();
    let mut read_back = Vec::new();
    input.read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, b"hello checkpoint");

    // Flink's `ois.available() <= 0` after reading the whole object; Rust's
    // `io::Read` has no `available`, so the analogous check is that a further
    // read reports end of stream.
    let mut after_eof = [0u8; 1];
    assert_eq!(input.read(&mut after_eof).unwrap(), 0);
}

/// Flink's `MemoryCheckpointOutputStream.closeAndGetHandle` and
/// `NonPersistentMetadataCheckpointStorageLocation`'s metadata handle both
/// name the handle with `UUID.randomUUID()`; every close produces a distinct
/// handle id even for identical bytes.
#[test]
fn every_closed_stream_gets_a_distinct_handle_id() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(3).unwrap();

    let mut first = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    first.write(b"same bytes").unwrap();
    let first = first.close_and_get_handle().unwrap().unwrap();

    let mut second = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    second.write(b"same bytes").unwrap();
    let second = second.close_and_get_handle().unwrap().unwrap();

    assert_ne!(
        first.stream_state_handle_id(),
        second.stream_state_handle_id()
    );

    let mut metadata_one = location.create_metadata_output_stream().unwrap();
    metadata_one.write(b"same bytes").unwrap();
    let metadata_one = metadata_one.close_and_get_location().unwrap();
    let mut metadata_two = location.create_metadata_output_stream().unwrap();
    metadata_two.write(b"same bytes").unwrap();
    let metadata_two = metadata_two.close_and_get_location().unwrap();
    assert_ne!(
        metadata_one.metadata_handle().stream_state_handle_id(),
        metadata_two.metadata_handle().stream_state_handle_id()
    );
}

/// `UUID.randomUUID()` always produces a version-4, RFC4122-variant UUID.
/// Checked on the canonical 36-character string directly, so this needs no
/// UUID-parsing dependency. Checked over many closes rather than one, since a
/// single random id only has a roughly 1-in-64 chance of coincidentally
/// carrying the right version and variant bits even without them being set
/// on purpose.
#[test]
fn every_closed_streams_handle_id_is_a_version_4_rfc4122_uuid() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(3).unwrap();

    for _ in 0..64 {
        let mut stream = location
            .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
            .unwrap();
        stream.write(b"bytes").unwrap();
        let handle = stream.close_and_get_handle().unwrap().unwrap();

        let id = handle.stream_state_handle_id().as_str().to_owned();
        assert_eq!(id.len(), 36, "canonical UUID string: {id}");
        assert_eq!(id.as_bytes()[8], b'-');
        assert_eq!(id.as_bytes()[13], b'-');
        assert_eq!(id.as_bytes()[18], b'-');
        assert_eq!(id.as_bytes()[23], b'-');
        assert_eq!(&id[14..15], "4", "version nibble: {id}");
        assert!(
            matches!(id.as_bytes()[19], b'8' | b'9' | b'a' | b'b'),
            "RFC4122 variant nibble: {id}"
        );
    }
}

#[test]
fn a_byte_stream_handles_debug_matches_flinks_tostring() {
    let handle = ByteStreamStateHandle::new("the-name", vec![1, 2, 3]);
    assert_eq!(
        format!("{handle:?}"),
        "ByteStreamStateHandle{handleName='the-name', dataBytes=3}"
    );
}

#[test]
fn a_physical_state_handle_id_displays_as_its_string() {
    let id = koral_runtime::state::PhysicalStateHandleId::new("the-id");
    assert_eq!(id.to_string(), "the-id");
    assert_eq!(format!("{id}"), "the-id");
}

/// Flink `ByteStreamStateHandleTest.testStreamSeekAndPos`.
#[test]
fn a_byte_handles_input_stream_seeks_and_reads_backwards_one_byte_at_a_time() {
    let data: &[u8] = &[34, 25, 22, 66, 88, 54];
    let handle = ByteStreamStateHandle::new("name", data.to_vec());

    for i in (0..=data.len()).rev() {
        let mut input = handle.open_input_stream().unwrap();
        input.seek_to(i as i64).unwrap();
        assert_eq!(input.pos(), i as i64);

        let mut one = [0u8; 1];
        if i < data.len() {
            assert_eq!(input.read(&mut one).unwrap(), 1);
            assert_eq!(one[0], data[i]);
            assert_eq!(input.pos(), i as i64 + 1);
        } else {
            assert_eq!(input.read(&mut one).unwrap(), 0);
            assert_eq!(input.pos(), i as i64);
        }
    }

    // Reading past the end makes no difference, even repeated.
    let mut input = handle.open_input_stream().unwrap();
    input.seek_to(data.len() as i64).unwrap();
    let mut one = [0u8; 1];
    for _ in 0..3 {
        assert_eq!(input.read(&mut one).unwrap(), 0);
    }
    assert_eq!(input.pos(), data.len() as i64);
}

/// Flink `ByteStreamStateHandleTest.testStreamSeekOutOfBounds`.
#[test]
fn a_byte_handles_input_stream_rejects_an_out_of_bounds_seek() {
    let handle = ByteStreamStateHandle::new("name", vec![0u8; 10]);

    assert!(handle.open_input_stream().unwrap().seek_to(-2).is_err());
    assert!(handle.open_input_stream().unwrap().seek_to(11).is_err());
    assert!(
        handle
            .open_input_stream()
            .unwrap()
            .seek_to(i64::from(i32::MAX) + 100)
            .is_err()
    );
}

/// Flink `ByteStreamStateHandleTest.testBulkRead`, translated to Rust's
/// whole-buffer `Read::read`: the caller slices the destination itself, so
/// there is no separate `off`/`len` pair to vary independently of the slice.
#[test]
fn a_byte_handles_input_stream_supports_bulk_reads_at_every_start_and_length() {
    let data: &[u8] = &[34, 25, 22, 66];
    let handle = ByteStreamStateHandle::new("name", data.to_vec());
    let target_len = 8;

    for start in 0..data.len() {
        for num in 0..target_len {
            let mut input = handle.open_input_stream().unwrap();
            input.seek_to(start as i64).unwrap();

            let mut target = vec![0u8; target_len];
            let read = input.read(&mut target[target_len - num..]).unwrap();

            assert_eq!(read, num.min(data.len() - start));
            assert_eq!(
                &target[target_len - num..target_len - num + read],
                &data[start..start + read]
            );

            let new_pos = start + read;
            assert_eq!(input.pos(), new_pos as i64);
            let mut one = [0u8; 1];
            if new_pos < data.len() {
                assert_eq!(input.read(&mut one).unwrap(), 1);
                assert_eq!(one[0], data[new_pos]);
            } else {
                assert_eq!(input.read(&mut one).unwrap(), 0);
            }
        }
    }
}

/// Flink `ByteStreamStateHandleTest.testStreamWithEmptyByteArray`.
#[test]
fn a_byte_handles_input_stream_on_empty_data_reads_nothing() {
    let handle = ByteStreamStateHandle::new("name", Vec::new());
    let mut input = handle.open_input_stream().unwrap();
    let mut buffer = [0u8; 1];
    assert_eq!(input.read(&mut buffer[..0]).unwrap(), 0);
    assert_eq!(input.read(&mut buffer).unwrap(), 0);
}

// ----------------------------------------------------------------------------
// `JobManagerCheckpointStorage::with_checkpoint_path` /
// `with_checkpoint_path_and_max_state_size`: Flink's own
// `JobManagerCheckpointStorage(Path, int)` / `MemoryBackendCheckpointStorageAccess`
// durable-metadata-with-inline-state variant. Mapped from
// `MemoryCheckpointStorageAccessTest`'s own tests (`testParametrizationDefault`,
// `testParametrizationDirectories`, `testParametrizationStateSize`,
// `testNonPersistentCheckpointLocation` -- its handle-is-a-`ByteStreamStateHandle`
// assertion is covered by the pre-existing `metadata_bytes_are_retained_in_memory`;
// its "resolving the non-persistent pointer throws FileNotFoundException"
// assertion is `resolving_without_a_checkpoint_path_fails_as_not_found` --,
// `testTaskOwnedStateStream`,
// `testStorageLocationMkdirs`; `testLocationReference` has no counterpart --
// this port has no `CheckpointStorageLocationReference` type at all, already
// recorded as removed) and the `AbstractFileCheckpointStorageAccessTestBase`
// cases this constructor newly enables (`testPointerPathResolution`,
// `testFailingPointerPathResolution`, `testCreateCheckpointSubDirs` --
// the `true` case here, the `false` case through the `execution.checkpointing.create-subdir`
// option in `checkpoint_storage_loader.rs` --, `testPersistMultipleMetadataOnlyCheckpoints`,
// `writeToAlreadyExistingCheckpointFails`; the four `testSavepointPathConfigured*`/
// `testNoSavepointPathConfigured*` cases are a justified skip, real
// savepoints being out of scope).
// ----------------------------------------------------------------------------

/// `testParametrizationDefault`: the no-path constructor reports no
/// durable path and the default max state size.
#[test]
fn job_manager_storage_default_has_no_durable_path_and_default_max_state_size() {
    let storage = JobManagerCheckpointStorage::new();
    assert!(storage.checkpoint_path().is_none());
    assert_eq!(storage.max_state_size(), 5 * 1024 * 1024);
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    assert!(!access.supports_highly_available_storage());
}

/// `testParametrizationDirectories`: a configured checkpoint path makes
/// the storage report durable (highly available) storage.
#[test]
fn job_manager_storage_with_a_path_reports_highly_available_storage() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    assert_eq!(storage.checkpoint_path(), Some(dir.path()));
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    assert!(access.supports_highly_available_storage());
}

/// `testParametrizationStateSize`: the configured max state size is
/// reported back, with or without a durable path.
#[test]
fn job_manager_storage_reports_the_configured_max_state_size() {
    let storage = JobManagerCheckpointStorage::with_max_state_size(17);
    assert_eq!(storage.max_state_size(), 17);

    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path_and_max_state_size(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        23,
    );
    assert_eq!(storage.max_state_size(), 23);
}

/// A durable path must still enforce its own configured max state size
/// on the inline state stream, not the default: `MemoryCheckpointOutputStream`
/// is shared with the no-path case, but `initialize_location_for_checkpoint`
/// must pass through the configured value, not a different one.
#[test]
fn durable_storage_enforces_its_own_configured_max_state_size() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path_and_max_state_size(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        3,
    );
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access.initialize_location_for_checkpoint(1).unwrap();

    let mut stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    stream.write(b"abc").unwrap();
    let handle = stream.close_and_get_handle().unwrap().unwrap();
    assert!(
        handle
            .as_any()
            .downcast_ref::<ByteStreamStateHandle>()
            .is_some(),
        "a durable path must not change exclusive-scope state from inline to a real file"
    );

    let mut stream = location
        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)
        .unwrap();
    stream.write(b"abcd").unwrap();
    let error = stream
        .close_and_get_handle()
        .expect_err("the configured bound of 3 is enforced, not the 5 MiB default");
    assert!(
        error
            .to_string()
            .contains("maximum permitted memory-backed state"),
        "{error}"
    );
}

#[test]
#[should_panic(expected = "maxStateSize must be > 0")]
fn storage_with_a_path_rejects_a_zero_max_state_size() {
    let dir = tempfile::tempdir().unwrap();
    let _ = JobManagerCheckpointStorage::with_checkpoint_path_and_max_state_size(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
        0,
    );
}

/// `testTaskOwnedStateStream` with a durable path: task-owned state
/// still stays inline in memory, unaffected by the configured path
/// (Flink's own `createTaskOwnedStateStream` never varies with it).
#[test]
fn task_owned_stream_stays_inline_even_with_a_durable_path() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    let mut stream = access.create_task_owned_state_stream().unwrap();
    stream.write(b"wal").unwrap();
    let handle = stream
        .close_and_get_handle()
        .unwrap()
        .expect("the WAL stream has a handle");
    assert!(
        handle
            .as_any()
            .downcast_ref::<ByteStreamStateHandle>()
            .is_some(),
        "task-owned state must stay inline, not become a real file"
    );
}

/// `testStorageLocationMkdirs`: the base directory does not exist until
/// `initialize_location_for_checkpoint` is actually called, matching the
/// no-op `initialize_base_locations_for_checkpoint` Flink's own comment
/// explains (the per-checkpoint directory under it is what actually
/// creates it).
#[test]
fn job_manager_storage_location_mkdirs_only_on_initialize_location() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("does-not-exist-yet");
    let storage =
        JobManagerCheckpointStorage::with_checkpoint_path(Arc::new(StdFileSystem), base.clone());
    let access = storage.create_checkpoint_storage(JobId::new(177)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    assert!(
        !base.exists(),
        "mkdirs must not run before a checkpoint id is given"
    );

    access.initialize_location_for_checkpoint(177).unwrap();
    assert!(base.exists());
}

/// `testCreateCheckpointSubDirs` (the `true` case, Flink's default; the `false` case
/// is `the_create_subdir_option_decides_where_the_job_directory_goes` in
/// `checkpoint_storage_loader.rs`): the job-id subdirectory is created, with the
/// `chk-<id>` directory nested inside it.
#[test]
fn job_manager_storage_creates_the_job_id_subdirectory_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access = storage.create_checkpoint_storage(JobId::new(42)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    access.initialize_location_for_checkpoint(42).unwrap();

    let job_dirs: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(job_dirs.len(), 1, "exactly one job-id subdirectory");
    let checkpoint_dirs: Vec<_> = std::fs::read_dir(&job_dirs[0])
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(checkpoint_dirs, vec![std::ffi::OsString::from("chk-42")]);
}

/// `testPointerPathResolution`: a pointer to the metadata file itself,
/// its parent directory, and that directory with a trailing slash all
/// resolve to the same external pointer and the same metadata content,
/// now that a durable path wires the real file-based resolver.
#[test]
fn job_manager_storage_with_a_path_resolves_pointers_like_the_filesystem_storage() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access = storage.create_checkpoint_storage(JobId::new(5)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access.initialize_location_for_checkpoint(9).unwrap();
    let mut metadata = location.create_metadata_output_stream().unwrap();
    let data = vec![9u8; 2048];
    metadata.write(&data).unwrap();
    let completed = metadata.close_and_get_location().unwrap();
    let base_pointer = completed.external_pointer().to_owned();

    let metadata_file = std::path::PathBuf::from(
        base_pointer
            .strip_prefix("file:")
            .expect("a durable pointer always carries the file: prefix"),
    )
    .join("_metadata");
    let pointer1 = format!("file:{}", metadata_file.display());
    let pointer2 = base_pointer.clone();
    let pointer3 = format!("{base_pointer}/");

    for pointer in [&pointer1, &pointer2, &pointer3] {
        let resolved = access.resolve_checkpoint(pointer).unwrap();
        assert_eq!(resolved.external_pointer(), base_pointer);
        let mut read_back = Vec::new();
        resolved
            .metadata_handle()
            .open_input_stream()
            .unwrap()
            .read_to_end(&mut read_back)
            .unwrap();
        assert_eq!(read_back, data);
    }
}

/// `testFailingPointerPathResolution`: an empty pointer, a non-path-like
/// string, and a pointer to a nonexistent file are all rejected, the
/// same as the file-system storage's own resolver (no `null` case --
/// Rust's `&str` cannot be null).
/// `testPointerPathResolution`, but through the TOP-LEVEL
/// `JobManagerCheckpointStorage::resolve_checkpoint` (not the per-job
/// access object): the durable branch of the top-level storage object's
/// own `resolve_checkpoint` must itself go through the real
/// `resolve_checkpoint_pointer`, not just the per-job access object's
/// copy of the same logic.
#[test]
fn job_manager_storage_top_level_resolve_checkpoint_goes_through_the_real_resolver() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access.initialize_location_for_checkpoint(9).unwrap();
    let data = vec![42u8; 16];
    let mut metadata = location.create_metadata_output_stream().unwrap();
    metadata.write(&data).unwrap();
    let completed = metadata.close_and_get_location().unwrap();
    let pointer = completed.external_pointer().to_owned();

    // Through `storage`, not `access`.
    let resolved = storage.resolve_checkpoint(&pointer).unwrap();
    assert_eq!(resolved.external_pointer(), pointer);
    let mut read_back = Vec::new();
    resolved
        .metadata_handle()
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut read_back)
        .unwrap();
    assert_eq!(read_back, data);

    assert!(
        storage
            .resolve_checkpoint(&dir.path().join("does-not-exist").display().to_string())
            .is_err()
    );
}

/// The `PersistentMetadataCheckpointStorageLocation`'s own `resolve_checkpoint`
/// (its `CheckpointStreamFactory` impl) must also go through the real
/// resolver when called directly on the location object, not just when
/// reached through `storage`/`access`.
#[test]
fn persistent_metadata_location_resolve_checkpoint_goes_through_the_real_resolver() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access.initialize_location_for_checkpoint(9).unwrap();
    let data = vec![7u8; 8];
    let mut metadata = location.create_metadata_output_stream().unwrap();
    metadata.write(&data).unwrap();
    let completed = metadata.close_and_get_location().unwrap();
    let pointer = completed.external_pointer().to_owned();

    // Directly on `location`, not `storage` or `access`.
    let resolved = location.resolve_checkpoint(&pointer).unwrap();
    assert_eq!(resolved.external_pointer(), pointer);
    let mut read_back = Vec::new();
    resolved
        .metadata_handle()
        .open_input_stream()
        .unwrap()
        .read_to_end(&mut read_back)
        .unwrap();
    assert_eq!(read_back, data);

    assert!(
        location
            .resolve_checkpoint(&dir.path().join("does-not-exist").display().to_string())
            .is_err()
    );
}

#[test]
fn job_manager_storage_with_a_path_rejects_bad_pointers() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();

    assert!(access.resolve_checkpoint("").is_err());
    assert!(
        access
            .resolve_checkpoint("this-is_not/a#filepath.at.all")
            .is_err()
    );
    assert!(
        access
            .resolve_checkpoint(&dir.path().join("does-not-exist").display().to_string())
            .is_err()
    );
}

/// `testPersistMultipleMetadataOnlyCheckpoints`: two different jobs
/// writing the same checkpoint id under the same base directory do not
/// collide (each gets its own job-id subdirectory), and each storage can
/// resolve the other's pointer too.
#[test]
fn job_manager_storage_keeps_different_jobs_checkpoints_separate() {
    let dir = tempfile::tempdir().unwrap();
    let checkpoint_id = 177;

    let storage1 = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access1 = storage1.create_checkpoint_storage(JobId::new(1)).unwrap();
    access1.initialize_base_locations_for_checkpoint().unwrap();
    let storage2 = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access2 = storage2.create_checkpoint_storage(JobId::new(2)).unwrap();
    access2.initialize_base_locations_for_checkpoint().unwrap();

    let location1 = access1
        .initialize_location_for_checkpoint(checkpoint_id)
        .unwrap();
    let location2 = access2
        .initialize_location_for_checkpoint(checkpoint_id)
        .unwrap();

    let data1 = vec![77u8, 66, 55, 99, 88];
    let data2 = vec![1u8, 3, 2, 5, 4];

    let mut out1 = location1.create_metadata_output_stream().unwrap();
    out1.write(&data1).unwrap();
    let completed1 = out1.close_and_get_location().unwrap();
    let pointer1 = completed1.external_pointer().to_owned();

    let mut out2 = location2.create_metadata_output_stream().unwrap();
    out2.write(&data2).unwrap();
    let completed2 = out2.close_and_get_location().unwrap();
    let pointer2 = completed2.external_pointer().to_owned();

    // One directory per job.
    let job_dirs: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
    assert_eq!(job_dirs.len(), 2);

    let read_metadata = |location: &dyn CompletedCheckpointStorageLocation| {
        let mut bytes = Vec::new();
        location
            .metadata_handle()
            .open_input_stream()
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        bytes
    };

    // Both storages can resolve both pointers.
    assert_eq!(
        read_metadata(&*access1.resolve_checkpoint(&pointer1).unwrap()),
        data1
    );
    assert_eq!(
        read_metadata(&*access1.resolve_checkpoint(&pointer2).unwrap()),
        data2
    );
    assert_eq!(
        read_metadata(&*access2.resolve_checkpoint(&pointer1).unwrap()),
        data1
    );
    assert_eq!(
        read_metadata(&*access2.resolve_checkpoint(&pointer2).unwrap()),
        data2
    );
}

/// `writeToAlreadyExistingCheckpointFails`: a second metadata output
/// stream for a checkpoint whose `_metadata` file was already finalized
/// is rejected, matching `FsCheckpointMetadataOutputStream::new`'s own
/// already-exists precondition.
#[test]
fn job_manager_storage_with_a_path_rejects_a_second_metadata_write() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access.initialize_location_for_checkpoint(177).unwrap();

    let mut out = location.create_metadata_output_stream().unwrap();
    out.write(&[8, 8, 4, 5, 2, 6, 3]).unwrap();
    out.close_and_get_location().unwrap();

    assert!(location.create_metadata_output_stream().is_err());
}

/// A durably configured location's `dispose_on_failure` is a real,
/// recursive delete (Flink's `PersistentMetadataCheckpointStorageLocation.disposeOnFailure`),
/// unlike the no-op the in-memory-only location above uses.
#[test]
fn durable_location_dispose_on_failure_removes_the_whole_directory() {
    let dir = tempfile::tempdir().unwrap();
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::new(StdFileSystem),
        dir.path().to_path_buf(),
    );
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let location = access.initialize_location_for_checkpoint(1).unwrap();
    let mut metadata = location.create_metadata_output_stream().unwrap();
    metadata.write(b"x").unwrap();
    let completed = metadata.close_and_get_location().unwrap();
    let checkpoint_dir =
        std::path::PathBuf::from(completed.external_pointer().strip_prefix("file:").unwrap());
    assert!(checkpoint_dir.exists());

    location.dispose_on_failure().unwrap();
    assert!(!checkpoint_dir.exists());
}
