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
// Modified for Koral from flink-runtime state/storage/
// JobManagerCheckpointStorage.java and runtime/state interfaces at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use koral_runtime::coordination::JobId;
use koral_runtime::state::{
    ByteStreamStateHandle, CheckpointStorage, CheckpointedStateScope, JobManagerCheckpointStorage,
    StreamStateHandle,
};
use std::io::Read;
use std::sync::Arc;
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
        .err()
        .expect("the bound is checked at close");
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
fn metadata_stream_produces_the_in_memory_pointer() {
    let storage = JobManagerCheckpointStorage::new();
    let access = storage.create_checkpoint_storage(JobId::new(7)).unwrap();
    let location = access.initialize_location_for_checkpoint(11).unwrap();
    let metadata = location.create_metadata_output_stream().unwrap();
    let completed = metadata.close_and_get_location().unwrap();
    assert_eq!(
        completed.external_pointer(),
        "memory://00000000000000000000000000000007/chk-11"
    );
    assert_eq!(completed.metadata_handle().state_size(), 0);
    completed.dispose_storage_location().unwrap();
    location.dispose_on_failure().unwrap();
}

#[test]
fn resolve_checkpoint_echoes_the_pointer_with_empty_metadata() {
    let storage = JobManagerCheckpointStorage::new();
    let resolved = storage.resolve_checkpoint("memory://job/chk-1").unwrap();
    assert_eq!(resolved.external_pointer(), "memory://job/chk-1");
    assert_eq!(resolved.metadata_handle().state_size(), 0);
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
            .err()
            .expect("the task-owned stream shares the bound")
            .to_string()
            .contains("maximum permitted memory-backed state")
    );
}

#[test]
#[should_panic(expected = "maxStateSize must be greater than 0")]
fn storage_rejects_a_zero_max_state_size() {
    let _ = JobManagerCheckpointStorage::with_max_state_size(0);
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
