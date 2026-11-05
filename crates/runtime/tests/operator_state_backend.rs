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
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::state::{
    CheckpointFunctionError, CheckpointListener, CheckpointedFunction, DefaultOperatorStateBackend,
    FunctionSnapshotContext, SimpleVersionedListState, StateInitializationContext,
};
use std::cell::Cell;
use std::io;
use std::rc::Rc;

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
    assert!(backend.snapshot().unwrap().is_none());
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
    assert!(backend.snapshot().unwrap().is_none());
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

    let snapshot = backend
        .snapshot()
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

    // The envelope is deterministic for the same registered names and values.
    assert_eq!(restored.snapshot().unwrap().unwrap(), snapshot);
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
fn snapshot_orders_state_names_lexically_not_by_registration() {
    let first = DefaultOperatorStateBackend::new();
    u64_state(&first, "gamma").add(&3).unwrap();
    u64_state(&first, "alpha").add(&1).unwrap();
    u64_state(&first, "beta").add(&2).unwrap();
    assert_eq!(
        first.registered_state_names(),
        vec!["alpha".to_owned(), "beta".to_owned(), "gamma".to_owned()]
    );

    let second = DefaultOperatorStateBackend::new();
    u64_state(&second, "alpha").add(&1).unwrap();
    u64_state(&second, "beta").add(&2).unwrap();
    u64_state(&second, "gamma").add(&3).unwrap();

    assert_eq!(
        first.snapshot().unwrap().unwrap().list_state(),
        second.snapshot().unwrap().unwrap().list_state()
    );
}

#[test]
fn snapshot_matches_the_golden_envelope_bytes() {
    let backend = DefaultOperatorStateBackend::new();
    let state = u64_state(&backend, "alpha");
    state.add(&1).unwrap();
    state.add(&2).unwrap();

    let mut expected = Vec::new();
    expected.extend_from_slice(&1i32.to_be_bytes()); // envelope version
    expected.extend_from_slice(&1i32.to_be_bytes()); // state count
    expected.extend_from_slice(&5i32.to_be_bytes()); // name length
    expected.extend_from_slice(b"alpha");
    expected.extend_from_slice(&2i32.to_be_bytes()); // element count
    for value in [1u64, 2] {
        expected.extend_from_slice(&16i32.to_be_bytes()); // element length
        expected.extend_from_slice(&1i32.to_be_bytes()); // serializer version
        expected.extend_from_slice(&8i32.to_be_bytes()); // serialized datum length
        expected.extend_from_slice(&value.to_be_bytes());
    }

    let snapshot = backend.snapshot().unwrap().unwrap();
    assert_eq!(snapshot.list_state(), expected);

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
        .snapshot()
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
        .snapshot()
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
    let snapshot = backend.snapshot().unwrap().unwrap();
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

    let snapshot = backend.snapshot().unwrap().unwrap();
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
fn restore_accepts_absent_or_empty_state_and_rejects_corrupt_envelopes() {
    assert!(
        DefaultOperatorStateBackend::restore(None)
            .unwrap()
            .registered_state_names()
            .is_empty()
    );
    let empty = OperatorSubtaskState::new(Vec::new());
    assert!(
        DefaultOperatorStateBackend::restore(Some(&empty))
            .unwrap()
            .registered_state_names()
            .is_empty()
    );

    let unsupported = OperatorSubtaskState::new(vec![0, 0, 0, 2]);
    let error = DefaultOperatorStateBackend::restore(Some(&unsupported)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported operator state envelope version 2"),
        "unexpected error: {error}"
    );

    let negative_count = OperatorSubtaskState::new(vec![0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff]);
    let error = DefaultOperatorStateBackend::restore(Some(&negative_count)).unwrap_err();
    assert!(
        error.to_string().contains("negative state count"),
        "unexpected error: {error}"
    );

    let truncated = OperatorSubtaskState::new(vec![0, 0, 0, 1, 0, 0, 0, 1]);
    assert!(DefaultOperatorStateBackend::restore(Some(&truncated)).is_err());

    let trailing = OperatorSubtaskState::new(vec![0, 0, 0, 1, 0, 0, 0, 0, 0]);
    let error = DefaultOperatorStateBackend::restore(Some(&trailing)).unwrap_err();
    assert!(
        error.to_string().contains("trailing bytes"),
        "unexpected error: {error}"
    );

    // Version 1, two states, both named "dup", each with an empty list.
    let mut duplicate = Vec::new();
    duplicate.extend_from_slice(&1i32.to_be_bytes());
    duplicate.extend_from_slice(&2i32.to_be_bytes());
    for _ in 0..2 {
        duplicate.extend_from_slice(&3i32.to_be_bytes());
        duplicate.extend_from_slice(b"dup");
        duplicate.extend_from_slice(&0i32.to_be_bytes());
    }
    let error = DefaultOperatorStateBackend::restore(Some(&OperatorSubtaskState::new(duplicate)))
        .unwrap_err();
    assert!(
        error.to_string().contains("duplicate state name dup"),
        "unexpected error: {error}"
    );

    // Version 1, one state named "e" with one element shorter than the
    // versioned-serializer header.
    let mut short_element = Vec::new();
    short_element.extend_from_slice(&1i32.to_be_bytes());
    short_element.extend_from_slice(&1i32.to_be_bytes());
    short_element.extend_from_slice(&1i32.to_be_bytes());
    short_element.extend_from_slice(b"e");
    short_element.extend_from_slice(&1i32.to_be_bytes());
    short_element.extend_from_slice(&3i32.to_be_bytes());
    short_element.extend_from_slice(&[1, 2, 3]);
    let error =
        DefaultOperatorStateBackend::restore(Some(&OperatorSubtaskState::new(short_element)))
            .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("shorter than the versioned-serializer header"),
        "unexpected error: {error}"
    );
}

#[test]
fn state_initialization_context_uses_the_task_restore_checkpoint_and_operator_state() {
    let operator = OperatorId::new(1);
    let other_operator = OperatorId::new(2);
    let backend = DefaultOperatorStateBackend::new();
    let state = u64_state(&backend, "alpha");
    state.add(&42).unwrap();
    let subtask_state = backend.snapshot().unwrap().unwrap();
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
    let subtask_state = backend.snapshot().unwrap().unwrap();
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
        .snapshot()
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
