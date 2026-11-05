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
    CheckpointStorage, CheckpointedStateScope, JobManagerCheckpointStorage,
};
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
