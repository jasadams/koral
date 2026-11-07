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
// Modified for Koral from flink-runtime
// runtime/state/OperatorStateBackendTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Mapping from the pinned test class:
// - testCreateOnAbstractStateBackend ->
//   create_on_a_new_backend_has_no_registered_state.
// - testRegisterStatesWithoutTypeSerializer: skipped; the port has no Kryo or
//   type-serializer forwarding, only SimpleVersionedSerializer bytes.
// - testRegisterStates -> register_named_lists_shares_handles_and_appends;
//   union and broadcast registration are deferred, and repeated split access is
//   covered instead.
// - testCorrectClassLoaderUsedOnSnapshot: skipped; there is no user-code
//   class loader.
// - testSnapshotEmpty -> snapshot_empty_returns_none.
// - testFileMergingSnapshotEmpty: skipped; file-merging snapshots are deferred.
// - testSnapshotBroadcastStateWithEmptyOperatorState: skipped; broadcast state
//   is deferred.
// - testSnapshotRestoreSync -> snapshot_restore_round_trips_named_lists; the
//   broadcast half is skipped.
// - testSnapshotRestoreAsync, testSnapshotAsyncClose, testSnapshotAsyncCancel:
//   skipped; the in-memory backend snapshots synchronously.

use koral_connector_api::io::SimpleVersionedSerializer;
use koral_runtime::checkpoint::{JobManagerTaskRestore, OperatorSubtaskState, TaskStateSnapshot};
use koral_runtime::coordination::JobId;
use koral_runtime::core::fs::{LocalFileSystem, StdFileSystem};
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::state::{
    ByteStreamStateHandle, CheckpointFunctionError, CheckpointListener,
    CheckpointStateOutputStream, CheckpointStorage, CheckpointStorageLocation,
    CheckpointStreamFactory, CheckpointedFunction, CheckpointedStateScope,
    CompletedCheckpointStorageLocation, DefaultOperatorStateBackend, FileStateHandle,
    FunctionSnapshotContext, JobManagerCheckpointStorage, OperatorStateDistributionMode,
    OperatorStateMetaInfo, OperatorStatePartitions, OperatorStreamStateHandle,
    SimpleVersionedListState, StateInitializationContext, StreamStateHandle,
    write_operator_backend_serialization_proxy,
};
use std::cell::Cell;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

/// A fresh in-memory checkpoint stream factory, for tests that snapshot
/// through the real `CheckpointStreamFactory` wiring.
fn stream_factory() -> Box<dyn CheckpointStorageLocation> {
    JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap()
        .initialize_location_for_checkpoint(1)
        .unwrap()
}

/// The raw bytes behind a subtask state's managed operator state handle.
fn subtask_state_bytes(state: &OperatorSubtaskState) -> &[u8] {
    state
        .managed_operator_state()
        .expect("a managed operator state handle is present")
        .delegate_state_handle()
        .as_bytes_if_in_memory()
        .expect("the test stream factory is in-memory")
}

/// Builds a subtask state directly from a hand-crafted stream and partition
/// offsets, for tests exercising `restore`'s error paths without going
/// through a real `snapshot`.
fn subtask_state_from_raw(
    data: Vec<u8>,
    partitions: OperatorStatePartitions,
) -> OperatorSubtaskState {
    OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        partitions,
        Arc::new(ByteStreamStateHandle::new("test", data)),
    ))))
}

struct U64Serializer;

impl SimpleVersionedSerializer<u64> for U64Serializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, value: &u64) -> io::Result<Vec<u8>> {
        Ok(value.to_be_bytes().to_vec())
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<u64> {
        assert_eq!(version, 1, "the stored serializer version is used");
        let bytes: [u8; 8] = bytes
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "expected eight bytes"))?;
        Ok(u64::from_be_bytes(bytes))
    }
}

fn u64_state(backend: &DefaultOperatorStateBackend, name: &str) -> SimpleVersionedListState<u64> {
    backend.get_list_state(name, Rc::new(U64Serializer))
}

fn values(state: &SimpleVersionedListState<u64>) -> Vec<u64> {
    state.get().collect::<io::Result<Vec<_>>>().unwrap()
}

#[test]
fn create_on_a_new_backend_has_no_registered_state() {
    let backend = DefaultOperatorStateBackend::new();
    assert!(backend.registered_state_names().is_empty());
    assert!(backend.snapshot(&*stream_factory()).unwrap().is_none());
}

#[test]
fn register_named_lists_shares_handles_and_appends() {
    let backend = DefaultOperatorStateBackend::new();
    let first = u64_state(&backend, "test1");
    let second = u64_state(&backend, "test2");
    assert_eq!(
        backend.registered_state_names(),
        vec!["test1".to_owned(), "test2".to_owned()]
    );
    assert!(values(&first).is_empty());
    assert!(values(&second).is_empty());

    first.add(&42).unwrap();
    first.add(&4711).unwrap();
    assert_eq!(values(&first), vec![42, 4711]);

    second.add(&7).unwrap();
    second.add(&13).unwrap();
    second.add(&23).unwrap();
    assert_eq!(values(&second), vec![7, 13, 23]);

    // Flink's accessedStatesByName returns the same list for a repeated access.
    let first_again = u64_state(&backend, "test1");
    assert_eq!(values(&first_again), vec![42, 4711]);
    first_again.add(&123).unwrap();
    assert_eq!(values(&first), vec![42, 4711, 123]);
    assert_eq!(values(&first_again), vec![42, 4711, 123]);
    assert_eq!(
        backend.registered_state_names(),
        vec!["test1".to_owned(), "test2".to_owned()]
    );
}

#[test]
fn update_replaces_add_all_appends_and_clear_removes() {
    let backend = DefaultOperatorStateBackend::new();
    let state = u64_state(&backend, "test");
    state.add(&1).unwrap();
    state.add(&2).unwrap();

    state.update(&[3, 4]).unwrap();
    assert_eq!(values(&state), vec![3, 4]);

    state.update(&[]).unwrap();
    assert!(values(&state).is_empty());

    state.add_all(&[5, 6]).unwrap();
    assert_eq!(values(&state), vec![5, 6]);

    state.add_all(&[]).unwrap();
    assert_eq!(values(&state), vec![5, 6]);

    state.clear();
    assert!(values(&state).is_empty());
}

#[test]
fn snapshot_empty_returns_none() {
    let backend = DefaultOperatorStateBackend::new();
    assert!(backend.snapshot(&*stream_factory()).unwrap().is_none());
}

#[test]
fn snapshot_restore_round_trips_named_lists() {
    let backend = DefaultOperatorStateBackend::new();
    let alpha = u64_state(&backend, "alpha");
    let _beta = u64_state(&backend, "beta");
    let gamma = u64_state(&backend, "gamma");
    alpha.add(&42).unwrap();
    alpha.add(&4711).unwrap();
    gamma.add(&17).unwrap();

    let factory = stream_factory();
    let snapshot = backend
        .snapshot(&*factory)
        .unwrap()
        .expect("registered state is snapshotted");
    let restored = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    assert_eq!(
        restored.registered_state_names(),
        vec!["alpha".to_owned(), "beta".to_owned(), "gamma".to_owned()]
    );
    assert_eq!(values(&u64_state(&restored, "alpha")), vec![42, 4711]);
    assert!(values(&u64_state(&restored, "beta")).is_empty());
    assert_eq!(values(&u64_state(&restored, "gamma")), vec![17]);

    // The written bytes are deterministic for the same registered names and
    // values.
    assert_eq!(
        subtask_state_bytes(&restored.snapshot(&*factory).unwrap().unwrap()),
        subtask_state_bytes(&snapshot)
    );
}

struct RecordingVersionSerializer {
    version: Cell<i32>,
}

impl SimpleVersionedSerializer<u64> for RecordingVersionSerializer {
    fn version(&self) -> i32 {
        self.version.get()
    }

    fn serialize(&self, value: &u64) -> io::Result<Vec<u8>> {
        Ok(value.to_be_bytes().to_vec())
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<u64> {
        assert_eq!(
            version, 7,
            "deserialization uses the version stored with the element"
        );
        let bytes: [u8; 8] = bytes
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "expected eight bytes"))?;
        Ok(u64::from_be_bytes(bytes))
    }
}

#[test]
fn simple_versioned_list_state_uses_the_stored_serializer_version() {
    let backend = DefaultOperatorStateBackend::new();
    let serializer = Rc::new(RecordingVersionSerializer {
        version: Cell::new(7),
    });
    let state = backend.get_list_state("versioned", serializer.clone());
    state.add(&9).unwrap();
    serializer.version.set(9);
    assert_eq!(values(&state), vec![9]);
}

#[test]
fn get_returns_a_snapshot_of_the_list() {
    let backend = DefaultOperatorStateBackend::new();
    let state = u64_state(&backend, "snapshot");
    state.add(&9).unwrap();
    let mut iterator = state.get();
    assert_eq!(iterator.next().unwrap().unwrap(), 9);

    state.add(&10).unwrap();
    assert!(
        iterator.next().is_none(),
        "an iterator created before the add does not see the later element"
    );
    assert_eq!(values(&state), vec![9, 10]);
}

#[test]
fn snapshot_orders_state_names_by_registration_order() {
    // Flink's own registered-states map is a plain `HashMap` with no order
    // guarantee; this port picks registration order deterministically (see
    // the module doc), not name order.
    let first = DefaultOperatorStateBackend::new();
    u64_state(&first, "gamma").add(&3).unwrap();
    u64_state(&first, "alpha").add(&1).unwrap();
    u64_state(&first, "beta").add(&2).unwrap();
    assert_eq!(
        first.registered_state_names(),
        vec!["gamma".to_owned(), "alpha".to_owned(), "beta".to_owned()]
    );

    let same_order = DefaultOperatorStateBackend::new();
    u64_state(&same_order, "gamma").add(&3).unwrap();
    u64_state(&same_order, "alpha").add(&1).unwrap();
    u64_state(&same_order, "beta").add(&2).unwrap();

    let different_order = DefaultOperatorStateBackend::new();
    u64_state(&different_order, "alpha").add(&1).unwrap();
    u64_state(&different_order, "beta").add(&2).unwrap();
    u64_state(&different_order, "gamma").add(&3).unwrap();

    let factory = stream_factory();
    let first_state = first.snapshot(&*factory).unwrap().unwrap();
    let same_order_state = same_order.snapshot(&*factory).unwrap().unwrap();
    let different_order_state = different_order.snapshot(&*factory).unwrap().unwrap();
    assert_eq!(
        subtask_state_bytes(&first_state),
        subtask_state_bytes(&same_order_state)
    );
    assert_ne!(
        subtask_state_bytes(&first_state),
        subtask_state_bytes(&different_order_state)
    );
}

#[test]
fn snapshot_matches_the_golden_bytes() {
    let backend = DefaultOperatorStateBackend::new();
    let state = u64_state(&backend, "alpha");
    state.add(&1).unwrap();
    state.add(&2).unwrap();

    // The proxy header (17 bytes): version, compression flag, state count,
    // the one state's name length/bytes/mode, then the broadcast count.
    let mut expected = Vec::new();
    expected.extend_from_slice(&1u32.to_be_bytes()); // proxy version
    expected.push(0); // using_compression
    expected.extend_from_slice(&1u16.to_be_bytes()); // operator state count
    expected.extend_from_slice(&5u16.to_be_bytes()); // name length
    expected.extend_from_slice(b"alpha");
    expected.push(0); // SplitDistribute
    expected.extend_from_slice(&0u16.to_be_bytes()); // broadcast state count
    for value in [1u64, 2] {
        expected.extend_from_slice(&1i32.to_be_bytes()); // serializer version
        expected.extend_from_slice(&8i32.to_be_bytes()); // serialized datum length
        expected.extend_from_slice(&value.to_be_bytes());
    }
    assert_eq!(expected.len(), 17 + 16 + 16);

    let factory = stream_factory();
    let snapshot = backend.snapshot(&*factory).unwrap().unwrap();
    assert_eq!(subtask_state_bytes(&snapshot), expected.as_slice());

    // The first element's offset is right after the 17-byte header; the
    // second is right after the first 16-byte element, matching Flink's
    // `PartitionableListState.write` recording each offset before writing.
    let offsets = snapshot
        .managed_operator_state()
        .unwrap()
        .state_name_to_partition_offsets()
        .get("alpha")
        .unwrap()
        .offsets();
    assert_eq!(offsets, &[17, 33]);

    let restored = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    assert_eq!(values(&u64_state(&restored, "alpha")), vec![1, 2]);
}

#[test]
fn clear_keeps_the_name_and_snapshots_an_empty_list() {
    let backend = DefaultOperatorStateBackend::new();
    let state = u64_state(&backend, "cleared");
    state.add(&1).unwrap();
    state.clear();

    let snapshot = backend
        .snapshot(&*stream_factory())
        .unwrap()
        .expect("a cleared list is still registered");
    let restored = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    assert_eq!(
        restored.registered_state_names(),
        vec!["cleared".to_owned()]
    );
    assert!(values(&u64_state(&restored, "cleared")).is_empty());
}

#[test]
fn empty_update_on_a_fresh_name_keeps_the_empty_state() {
    let backend = DefaultOperatorStateBackend::new();
    let state = u64_state(&backend, "empty");
    state.update(&[]).unwrap();
    assert_eq!(backend.registered_state_names(), vec!["empty".to_owned()]);

    let snapshot = backend
        .snapshot(&*stream_factory())
        .unwrap()
        .expect("an empty update still registers the state");
    let restored = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    assert_eq!(restored.registered_state_names(), vec!["empty".to_owned()]);
    assert!(values(&u64_state(&restored, "empty")).is_empty());
}

#[test]
fn restored_handles_share_writes() {
    let backend = DefaultOperatorStateBackend::new();
    u64_state(&backend, "shared").add(&1).unwrap();
    let snapshot = backend.snapshot(&*stream_factory()).unwrap().unwrap();
    let restored = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();

    let first = u64_state(&restored, "shared");
    let second = u64_state(&restored, "shared");
    first.add(&2).unwrap();
    assert_eq!(values(&second), vec![1, 2]);
}

#[test]
fn large_lists_round_trip_their_count_and_order() {
    let backend = DefaultOperatorStateBackend::new();
    let state = u64_state(&backend, "large");
    for value in 0..2_000u64 {
        state.add(&value).unwrap();
    }

    let snapshot = backend.snapshot(&*stream_factory()).unwrap().unwrap();
    let restored = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    let values = values(&u64_state(&restored, "large"));
    assert_eq!(values.len(), 2_000);
    assert_eq!(values.first(), Some(&0));
    assert_eq!(values.last(), Some(&1_999));
}

struct FailingU64Serializer;

impl SimpleVersionedSerializer<u64> for FailingU64Serializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, value: &u64) -> io::Result<Vec<u8>> {
        if *value == 13 {
            return Err(io::Error::other("serialize failed"));
        }
        Ok(value.to_be_bytes().to_vec())
    }

    fn deserialize(&self, _version: i32, bytes: &[u8]) -> io::Result<u64> {
        let bytes: [u8; 8] = bytes
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "expected eight bytes"))?;
        Ok(u64::from_be_bytes(bytes))
    }
}

#[test]
fn serializer_errors_leave_the_list_unchanged() {
    let backend = DefaultOperatorStateBackend::new();
    let state = backend.get_list_state("failing", Rc::new(FailingU64Serializer));
    state.add(&7).unwrap();

    assert!(state.add(&13).is_err());
    assert_eq!(values(&state), vec![7]);
    assert!(state.add_all(&[13, 14]).is_err());
    assert_eq!(values(&state), vec![7]);
    assert!(state.update(&[13]).is_err());
    assert_eq!(values(&state), vec![7]);
}

#[test]
fn restore_accepts_absent_or_empty_state_and_rejects_corrupt_handles() {
    assert!(
        DefaultOperatorStateBackend::restore(None)
            .unwrap()
            .registered_state_names()
            .is_empty()
    );

    // A header naming zero states, with no partition offsets at all.
    let mut empty_header = Vec::new();
    empty_header.extend_from_slice(&1u32.to_be_bytes());
    empty_header.push(0);
    empty_header.extend_from_slice(&0u16.to_be_bytes()); // operator state count
    empty_header.extend_from_slice(&0u16.to_be_bytes()); // broadcast state count
    let empty = subtask_state_from_raw(empty_header, OperatorStatePartitions::new());
    assert!(
        DefaultOperatorStateBackend::restore(Some(&empty))
            .unwrap()
            .registered_state_names()
            .is_empty()
    );

    let mut unsupported_version = Vec::new();
    unsupported_version.extend_from_slice(&2u32.to_be_bytes()); // wrong version
    unsupported_version.push(0);
    unsupported_version.extend_from_slice(&0u16.to_be_bytes());
    unsupported_version.extend_from_slice(&0u16.to_be_bytes());
    let unsupported = subtask_state_from_raw(unsupported_version, OperatorStatePartitions::new());
    let error = DefaultOperatorStateBackend::restore(Some(&unsupported)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported operator backend serialization proxy version 2"),
        "unexpected error: {error}"
    );

    // A truncated header: cut off in the middle of the version field.
    let truncated = subtask_state_from_raw(vec![0, 0, 0], OperatorStatePartitions::new());
    assert!(DefaultOperatorStateBackend::restore(Some(&truncated)).is_err());

    // The header names "alpha", but the handle's own partition offsets map
    // has no entry for it.
    let header = write_operator_backend_serialization_proxy(&[(
        "alpha".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    let missing_offsets = subtask_state_from_raw(header.clone(), OperatorStatePartitions::new());
    let error = DefaultOperatorStateBackend::restore(Some(&missing_offsets)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("no partition offsets for state \"alpha\""),
        "unexpected error: {error}"
    );

    // A recorded offset past the end of the delegate stream.
    let mut out_of_bounds_partitions = OperatorStatePartitions::new();
    out_of_bounds_partitions.insert(
        "alpha",
        OperatorStateMetaInfo::new(
            vec![header.len() as i64 + 100],
            OperatorStateDistributionMode::SplitDistribute,
        ),
    );
    let out_of_bounds = subtask_state_from_raw(header.clone(), out_of_bounds_partitions);
    let error = DefaultOperatorStateBackend::restore(Some(&out_of_bounds)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("a partition offset is out of order or exceeds the state size"),
        "unexpected error: {error}"
    );

    // Two offsets for the same state out of order.
    let mut unordered_data = header.clone();
    unordered_data.extend_from_slice(&[0u8; 30]);
    let mut unordered_partitions = OperatorStatePartitions::new();
    unordered_partitions.insert(
        "alpha",
        OperatorStateMetaInfo::new(vec![20, 10], OperatorStateDistributionMode::SplitDistribute),
    );
    let unordered = subtask_state_from_raw(unordered_data, unordered_partitions);
    let error = DefaultOperatorStateBackend::restore(Some(&unordered)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("a partition offset is out of order or exceeds the state size"),
        "unexpected error: {error}"
    );

    // Two states both named "dup", crafted directly since
    // `write_operator_backend_serialization_proxy` itself refuses to
    // produce this; the duplicate is rejected while reading the header,
    // before partition offsets are even consulted.
    let mut duplicate = Vec::new();
    duplicate.extend_from_slice(&1u32.to_be_bytes());
    duplicate.push(0);
    duplicate.extend_from_slice(&2u16.to_be_bytes());
    for _ in 0..2 {
        duplicate.extend_from_slice(&3u16.to_be_bytes());
        duplicate.extend_from_slice(b"dup");
        duplicate.push(0);
    }
    duplicate.extend_from_slice(&0u16.to_be_bytes());
    let error = DefaultOperatorStateBackend::restore(Some(&subtask_state_from_raw(
        duplicate,
        OperatorStatePartitions::new(),
    )))
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("duplicate operator state name \"dup\""),
        "unexpected error: {error}"
    );
}

/// An element shorter than the versioned-serializer header's 8-byte minimum is
/// accepted at `restore`; as in Flink, the argument check fails when `get` reads it.
#[test]
fn a_short_element_is_accepted_at_restore_and_fails_when_read() {
    let header = write_operator_backend_serialization_proxy(&[(
        "alpha".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    let mut short_element_data = header;
    let offset = short_element_data.len() as i64;
    short_element_data.extend_from_slice(&[1, 2, 3]);
    let mut short_element_partitions = OperatorStatePartitions::new();
    short_element_partitions.insert(
        "alpha",
        OperatorStateMetaInfo::new(vec![offset], OperatorStateDistributionMode::SplitDistribute),
    );
    let short_element = subtask_state_from_raw(short_element_data, short_element_partitions);
    let restored = DefaultOperatorStateBackend::restore(Some(&short_element))
        .expect("restore accepts the short element");
    let state = u64_state(&restored, "alpha");
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = state.get().next();
    }));
    let payload = outcome.expect_err("reading the short element fails");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
        })
        .unwrap_or_default();
    assert!(
        message.contains("byte array below minimum length (8 bytes)"),
        "{message}"
    );
}

/// A single state's offset of `i64::MIN`, as either its only offset or its
/// last, must not panic on overflow while computing `end - offset`.
#[test]
fn restore_rejects_an_i64_min_offset_without_overflowing() {
    let header = write_operator_backend_serialization_proxy(&[(
        "alpha".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();

    let mut only_offset_partitions = OperatorStatePartitions::new();
    only_offset_partitions.insert(
        "alpha",
        OperatorStateMetaInfo::new(
            vec![i64::MIN],
            OperatorStateDistributionMode::SplitDistribute,
        ),
    );
    let only_offset = subtask_state_from_raw(header.clone(), only_offset_partitions);
    assert!(DefaultOperatorStateBackend::restore(Some(&only_offset)).is_err());

    let mut last_offset_partitions = OperatorStatePartitions::new();
    last_offset_partitions.insert(
        "alpha",
        OperatorStateMetaInfo::new(
            vec![17, i64::MIN],
            OperatorStateDistributionMode::SplitDistribute,
        ),
    );
    let last_offset = subtask_state_from_raw(header, last_offset_partitions);
    assert!(DefaultOperatorStateBackend::restore(Some(&last_offset)).is_err());
}

/// `i64::MAX` and an absurdly large (but in-range) offset both exceed any
/// real state size and must be rejected, not just tolerated by luck.
#[test]
fn restore_rejects_an_i64_max_or_absurd_offset() {
    let header = write_operator_backend_serialization_proxy(&[(
        "alpha".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    for offset in [i64::MAX, 1 << 48] {
        let mut partitions = OperatorStatePartitions::new();
        partitions.insert(
            "alpha",
            OperatorStateMetaInfo::new(
                vec![offset],
                OperatorStateDistributionMode::SplitDistribute,
            ),
        );
        let state = subtask_state_from_raw(header.clone(), partitions);
        assert!(
            DefaultOperatorStateBackend::restore(Some(&state)).is_err(),
            "offset {offset} should be rejected"
        );
    }
}

/// A handle whose declared `state_size` is far larger than its real file
/// must not allocate from that declared size: `restore` returns `Err`
/// instead of aborting the process.
#[test]
fn restore_rejects_a_declared_size_far_larger_than_the_real_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let header = write_operator_backend_serialization_proxy(&[(
        "alpha".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    let offset = header.len() as i64;
    let mut file_bytes = header;
    file_bytes.extend_from_slice(&[1, 2, 3]); // far short of any plausible element length
    std::fs::write(&path, &file_bytes).unwrap();

    let mut partitions = OperatorStatePartitions::new();
    partitions.insert(
        "alpha",
        OperatorStateMetaInfo::new(vec![offset], OperatorStateDistributionMode::SplitDistribute),
    );
    let handle = Arc::new(OperatorStreamStateHandle::new(
        partitions,
        Arc::new(FileStateHandle::new(Arc::new(StdFileSystem), path, 1 << 40)),
    ));
    let state = OperatorSubtaskState::new(Some(handle));
    let error = DefaultOperatorStateBackend::restore(Some(&state)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("fewer bytes available than the partition offsets declare"),
        "unexpected error: {error}"
    );
}

/// An offset that lands inside the header region (so it is in range and
/// "non-decreasing", just wrong) is accepted at `restore`, as Flink accepts
/// an equally misaligned offset in `OperatorStateRestoreOperation`; the
/// corruption is only caught lazily, once `get()` actually deserializes the
/// garbage bytes.
#[test]
fn an_offset_into_the_header_region_is_accepted_at_restore_and_fails_lazily_at_get() {
    let header = write_operator_backend_serialization_proxy(&[(
        "alpha".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    let mut data = header;
    data.extend_from_slice(
        &koral_connector_api::io::SimpleVersionedSerialization::write_version_and_serialize(
            &U64Serializer,
            &7u64,
        )
        .unwrap(),
    );

    let mut partitions = OperatorStatePartitions::new();
    partitions.insert(
        "alpha",
        // Offset 1 lands inside the proxy header itself, not at the real
        // element.
        OperatorStateMetaInfo::new(vec![1], OperatorStateDistributionMode::SplitDistribute),
    );
    let state = subtask_state_from_raw(data, partitions);
    let restored =
        DefaultOperatorStateBackend::restore(Some(&state)).expect("restore accepts the offset");
    let error = u64_state(&restored, "alpha")
        .get()
        .collect::<io::Result<Vec<_>>>()
        .expect_err("the misaligned bytes fail to deserialize cleanly, not with a panic");
    assert!(!error.to_string().is_empty());
}

struct FileBackedStreamFactory {
    file_system: Arc<dyn LocalFileSystem>,
    directory: std::path::PathBuf,
}

impl CheckpointStreamFactory for FileBackedStreamFactory {
    fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        // A zero threshold always writes to a file, never inline, so this
        // factory never produces an in-memory handle.
        let factory = koral_runtime::state::FsCheckpointStreamFactory::new(
            Arc::clone(&self.file_system),
            self.directory.clone(),
            self.directory.clone(),
            0,
            4096,
        );
        Ok(Box::new(
            factory.create_checkpoint_state_output_stream(scope),
        ))
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        unreachable!("not called by snapshot")
    }
}

/// A real file-backed handle, as opposed to every other test's in-memory
/// one, still round-trips through snapshot and restore. This also pins the
/// seek call below: without seeking to each recorded offset, this would
/// read from wherever the previous read left off instead.
#[test]
fn snapshot_restore_round_trips_through_a_file_backed_handle() {
    let dir = tempfile::tempdir().unwrap();
    let factory = FileBackedStreamFactory {
        file_system: Arc::new(StdFileSystem),
        directory: dir.path().to_path_buf(),
    };

    let backend = DefaultOperatorStateBackend::new();
    u64_state(&backend, "alpha").add(&1).unwrap();
    u64_state(&backend, "alpha").add(&2).unwrap();
    let snapshot = backend.snapshot(&factory).unwrap().unwrap();
    assert!(
        snapshot
            .managed_operator_state()
            .unwrap()
            .delegate_state_handle()
            .as_bytes_if_in_memory()
            .is_none(),
        "the handle is file-backed, not in-memory"
    );

    let restored = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    assert_eq!(values(&u64_state(&restored, "alpha")), vec![1, 2]);
}

/// A gap between the header and the first (and only) element must be
/// skipped by seeking to the recorded offset rather than reading
/// sequentially right after the header; without the seek, this reads the
/// gap bytes instead and fails to deserialize.
#[test]
fn restore_seeks_to_the_recorded_offset_across_a_gap() {
    let header = write_operator_backend_serialization_proxy(&[(
        "alpha".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    let mut data = header;
    data.extend_from_slice(&[0xffu8; 5]); // a gap before the element
    let offset = data.len() as i64;
    data.extend_from_slice(
        &koral_connector_api::io::SimpleVersionedSerialization::write_version_and_serialize(
            &U64Serializer,
            &7u64,
        )
        .unwrap(),
    );

    let mut partitions = OperatorStatePartitions::new();
    partitions.insert(
        "alpha",
        OperatorStateMetaInfo::new(vec![offset], OperatorStateDistributionMode::SplitDistribute),
    );
    let state = subtask_state_from_raw(data, partitions);
    let restored = DefaultOperatorStateBackend::restore(Some(&state)).unwrap();
    assert_eq!(values(&u64_state(&restored, "alpha")), vec![7]);
}

struct FailingAfterNWritesStream {
    writes_remaining: usize,
    dropped: Arc<std::sync::atomic::AtomicBool>,
}

impl CheckpointStateOutputStream for FailingAfterNWritesStream {
    fn write(&mut self, _bytes: &[u8]) -> io::Result<()> {
        if self.writes_remaining == 0 {
            return Err(io::Error::other("forced write failure"));
        }
        self.writes_remaining -= 1;
        Ok(())
    }

    fn pos(&self) -> io::Result<i64> {
        Ok(0)
    }

    fn close_and_get_handle(self: Box<Self>) -> io::Result<Option<Arc<dyn StreamStateHandle>>> {
        panic!("a failed snapshot must not try to close and get a handle");
    }
}

impl Drop for FailingAfterNWritesStream {
    fn drop(&mut self) {
        self.dropped
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

struct FailingStreamFactory {
    writes_remaining: usize,
    dropped: Arc<std::sync::atomic::AtomicBool>,
}

impl CheckpointStreamFactory for FailingStreamFactory {
    fn create_checkpoint_state_output_stream(
        &self,
        _scope: CheckpointedStateScope,
    ) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(Box::new(FailingAfterNWritesStream {
            writes_remaining: self.writes_remaining,
            dropped: Arc::clone(&self.dropped),
        }))
    }

    fn resolve_checkpoint(
        &self,
        _pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        unreachable!("not called by snapshot")
    }
}

/// A write failure partway through `snapshot` (here, on the header write
/// itself) surfaces as `Err` and leaves the backend's own registered state
/// untouched; the partially written stream is dropped (proven by the fake
/// stream's own `Drop`, not inferred) without ever being asked for a
/// handle, so its own `Drop` (already pinned for the file stream in
/// `filesystem.rs`) is solely responsible for any further cleanup.
#[test]
fn a_write_failure_during_snapshot_leaves_the_backend_usable() {
    let backend = DefaultOperatorStateBackend::new();
    u64_state(&backend, "alpha").add(&1).unwrap();

    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failing_factory = FailingStreamFactory {
        writes_remaining: 0,
        dropped: Arc::clone(&dropped),
    };
    assert!(backend.snapshot(&failing_factory).is_err());
    assert!(
        dropped.load(std::sync::atomic::Ordering::SeqCst),
        "the partially written stream must be dropped, not leaked"
    );

    assert_eq!(backend.registered_state_names(), vec!["alpha".to_owned()]);
    let snapshot = backend
        .snapshot(&*stream_factory())
        .unwrap()
        .expect("the backend still works with a working factory");
    let restored = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    assert_eq!(values(&u64_state(&restored, "alpha")), vec![1]);
}

#[test]
fn state_initialization_context_uses_the_task_restore_checkpoint_and_operator_state() {
    let operator = OperatorId::new(1);
    let other_operator = OperatorId::new(2);
    let backend = DefaultOperatorStateBackend::new();
    let state = u64_state(&backend, "alpha");
    state.add(&42).unwrap();
    let subtask_state = backend.snapshot(&*stream_factory()).unwrap().unwrap();
    let snapshot = TaskStateSnapshot::new().with_state(operator, subtask_state);
    let task_restore = JobManagerTaskRestore::new(11, snapshot);

    let context = StateInitializationContext::from_task_restore(Some(&task_restore), operator)
        .expect("the operator state restores");
    assert!(context.is_restored());
    assert_eq!(context.restored_checkpoint_id(), Some(11));
    assert_eq!(
        values(&u64_state(context.operator_state_store(), "alpha")),
        vec![42]
    );

    // A restored task whose operator had no state is still restored.
    let context =
        StateInitializationContext::from_task_restore(Some(&task_restore), other_operator)
            .expect("a missing operator state is empty, not an error");
    assert!(context.is_restored());
    assert_eq!(context.restored_checkpoint_id(), Some(11));
    assert!(
        context
            .operator_state_store()
            .registered_state_names()
            .is_empty()
    );

    let fresh = StateInitializationContext::from_task_restore(None, operator).unwrap();
    assert!(!fresh.is_restored());
    assert_eq!(fresh.restored_checkpoint_id(), None);
    assert!(
        fresh
            .operator_state_store()
            .registered_state_names()
            .is_empty()
    );
}

#[derive(Default)]
struct CounterFunction {
    state: Option<SimpleVersionedListState<u64>>,
    value: u64,
    snapshots: Vec<(i64, i64)>,
    completed: Vec<i64>,
    aborted: Vec<i64>,
}

impl CheckpointedFunction for CounterFunction {
    fn initialize_state(
        &mut self,
        context: &StateInitializationContext,
    ) -> Result<(), CheckpointFunctionError> {
        let state = u64_state(context.operator_state_store(), "count");
        self.value = state
            .get()
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .sum();
        self.state = Some(state);
        Ok(())
    }

    fn snapshot_state(
        &mut self,
        context: &FunctionSnapshotContext,
    ) -> Result<(), CheckpointFunctionError> {
        let state = self.state.as_ref().expect("initialized before snapshot");
        state.clear();
        state.add(&self.value)?;
        self.snapshots
            .push((context.checkpoint_id(), context.checkpoint_timestamp()));
        Ok(())
    }
}

impl CheckpointListener for CounterFunction {
    fn notify_checkpoint_complete(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), CheckpointFunctionError> {
        self.completed.push(checkpoint_id);
        Ok(())
    }

    fn notify_checkpoint_aborted(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), CheckpointFunctionError> {
        self.aborted.push(checkpoint_id);
        Ok(())
    }
}

#[test]
fn checkpointed_function_restores_snapshots_and_receives_listener_notifications() {
    let backend = DefaultOperatorStateBackend::new();
    let initial = u64_state(&backend, "count");
    initial.add(&3).unwrap();
    initial.add(&4).unwrap();
    let subtask_state = backend.snapshot(&*stream_factory()).unwrap().unwrap();
    let operator = OperatorId::new(1);
    let task_restore = JobManagerTaskRestore::new(
        11,
        TaskStateSnapshot::new().with_state(operator, subtask_state),
    );
    let context = StateInitializationContext::from_task_restore(Some(&task_restore), operator)
        .expect("the count restores");

    let mut function = CounterFunction::default();
    function.initialize_state(&context).unwrap();
    assert_eq!(function.value, 7);

    function.value += 1;
    function
        .snapshot_state(&FunctionSnapshotContext::new(9, 123))
        .unwrap();
    assert_eq!(function.snapshots, vec![(9, 123)]);

    let saved = context
        .operator_state_store()
        .snapshot(&*stream_factory())
        .unwrap()
        .expect("the updated count is snapshotted");
    let restored = StateInitializationContext::new(
        Some(9),
        DefaultOperatorStateBackend::restore(Some(&saved)).unwrap(),
    );
    let mut restored_function = CounterFunction::default();
    restored_function.initialize_state(&restored).unwrap();
    assert_eq!(restored_function.value, 8);

    function.notify_checkpoint_complete(9).unwrap();
    function.notify_checkpoint_aborted(4).unwrap();
    assert_eq!(function.completed, vec![9]);
    assert_eq!(function.aborted, vec![4]);
}

struct CompleteOnlyListener {
    completed: Vec<i64>,
}

impl CheckpointListener for CompleteOnlyListener {
    fn notify_checkpoint_complete(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), CheckpointFunctionError> {
        self.completed.push(checkpoint_id);
        Ok(())
    }
}

#[test]
fn checkpoint_listener_aborted_defaults_to_a_no_op() {
    let mut listener = CompleteOnlyListener { completed: vec![] };
    listener.notify_checkpoint_aborted(7).unwrap();
    listener.notify_checkpoint_complete(8).unwrap();
    assert_eq!(listener.completed, vec![8]);
}
