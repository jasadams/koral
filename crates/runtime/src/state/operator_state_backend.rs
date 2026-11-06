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
// runtime/state/DefaultOperatorStateBackend.java,
// runtime/state/DefaultOperatorStateBackendSnapshotStrategy.java,
// runtime/state/PartitionableListState.java,
// runtime/state/OperatorStateRestoreOperation.java and
// streaming/api/operators/util/SimpleVersionedListState.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's operator list state: the list part of `DefaultOperatorStateBackend`
//! and `SimpleVersionedListState`.
//!
//! The port keeps only split-distributed operator list state. Keyed, broadcast
//! and union state are deferred with their features. A snapshot writes the
//! [`state::operator_backend_serialization_proxy`] header (every registered
//! state's name and distribution mode) followed by each state's elements, and
//! records each element's byte offset right before writing it, as Flink's
//! `PartitionableListState.write` does; those offsets become the state's
//! [`OperatorStateMetaInfo`](crate::state::storage::OperatorStateMetaInfo) in
//! the returned [`OperatorStreamStateHandle`]. Restore reopens that handle's
//! delegate stream, reads the header back, and seeks to each recorded offset
//! to deserialize its elements, as `OperatorStateRestoreOperation` does.
//!
//! Flink's own registered-states map
//! (`Map<String, PartitionableListState<?>>`) is a plain `HashMap` with no
//! order guarantee; this port iterates its own registered states in
//! registration order for the same reason `OperatorStatePartitions` does (see
//! docs/flink-port.md): one deterministic order is needed for a golden-bytes
//! fixture with more than one state.
//!
//! `snapshot`'s `stream_factory` parameter is this port's task-side storage
//! view: Flink's `CheckpointStorageWorkerView`, reduced to the
//! [`CheckpointStreamFactory`](crate::state::storage::CheckpointStreamFactory)
//! a checkpoint id resolves to (see docs/flink-port.md for exactly which of
//! that interface's methods exist and which are deferred).
//!
//! An offset recorded by a corrupt or hostile handle can still land inside
//! the header itself, or otherwise misaligned; restore accepts it, exactly
//! as Flink's `OperatorStateRestoreOperation` does, and any resulting
//! corruption surfaces lazily from [`SimpleVersionedListState::get`] instead
//! of at restore time.

use crate::checkpoint::operator_state::OperatorSubtaskState;
use crate::state::operator_backend_serialization_proxy::{
    read_operator_backend_serialization_proxy_header, write_operator_backend_serialization_proxy,
};
use crate::state::storage::{
    CheckpointStreamFactory, CheckpointedStateScope, OperatorStateDistributionMode,
    OperatorStateMetaInfo, OperatorStatePartitions, OperatorStreamStateHandle,
};
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use std::cell::RefCell;
use std::io;
use std::io::Read;
use std::rc::Rc;
use std::sync::Arc;

type RawList = Rc<RefCell<Vec<Vec<u8>>>>;

/// Flink's `Map<String, PartitionableListState<?>>`, kept in registration
/// order; see the module doc for why this port does not sort by name.
#[derive(Debug, Default)]
struct RegisteredStates {
    entries: Vec<(String, RawList)>,
}

impl RegisteredStates {
    fn get_or_insert_with(&mut self, name: &str, default: impl FnOnce() -> RawList) -> RawList {
        if let Some((_, existing)) = self.entries.iter().find(|(existing, _)| existing == name) {
            return Rc::clone(existing);
        }
        let state = default();
        self.entries.push((name.to_owned(), Rc::clone(&state)));
        state
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn names(&self) -> Vec<String> {
        self.entries.iter().map(|(name, _)| name.clone()).collect()
    }

    fn iter(&self) -> impl Iterator<Item = (&str, &RawList)> {
        self.entries
            .iter()
            .map(|(name, state)| (name.as_str(), state))
    }
}

/// Flink `DefaultOperatorStateBackend` for split-distributed list state.
///
/// A state is registered by name on first access. Accessing the same name again
/// returns a handle over the same list, as Flink's `accessedStatesByName` does.
/// The snapshot is `None` when no state has been registered, matching Flink's
/// null `OperatorStateHandle` for an empty backend.
#[derive(Debug)]
pub struct DefaultOperatorStateBackend {
    registered: RefCell<RegisteredStates>,
}

impl Default for DefaultOperatorStateBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl DefaultOperatorStateBackend {
    /// Creates an empty backend.
    pub fn new() -> Self {
        Self {
            registered: RefCell::new(RegisteredStates::default()),
        }
    }

    /// Restores the backend from a subtask's managed operator state handle.
    ///
    /// `None`, and a subtask state with no managed operator state handle,
    /// both mean no restored state: the task restore assigns an empty
    /// subtask state to an operator that had none.
    pub fn restore(state: Option<&OperatorSubtaskState>) -> io::Result<Self> {
        let backend = Self::new();
        let Some(handle) = state.and_then(OperatorSubtaskState::managed_operator_state) else {
            return Ok(backend);
        };
        let delegate = handle.delegate_state_handle();
        let mut input = delegate.open_input_stream()?;
        let header = read_operator_backend_serialization_proxy_header(&mut input)?;
        let total_size = delegate.state_size();

        // Flink's `OperatorStateHandle.StateMetaInfo` stores offsets per
        // state, but this port's `SimpleVersionedSerializer` needs each
        // element's exact byte range, not just its start. Every state's
        // elements are written contiguously in header order (see
        // `DefaultOperatorStateBackend::snapshot`), so one element's end is
        // the next element's offset in that same order, regardless of which
        // state owns either one, with the very last element ending at the
        // delegate stream's total size.
        let mut all_offsets = Vec::new();
        let mut state_ranges = Vec::with_capacity(header.len());
        for (name, _mode) in &header {
            let meta = handle
                .state_name_to_partition_offsets()
                .get(name)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("corrupt operator state: no partition offsets for state {name:?}"),
                    )
                })?;
            let start = all_offsets.len();
            all_offsets.extend_from_slice(meta.offsets());
            state_ranges.push(start..all_offsets.len());
        }

        let mut registered = backend.registered.borrow_mut();
        for ((name, _mode), range) in header.iter().zip(state_ranges) {
            let mut elements = Vec::with_capacity(range.len());
            for index in range {
                let offset = all_offsets[index];
                // The last offset overall has no next offset to bound it;
                // it runs to the end of the delegate stream instead. Every
                // combination below uses checked arithmetic: a hostile or
                // corrupt handle (for example `i64::MIN`) must return an
                // `Err`, not panic on overflow in a debug build or silently
                // wrap in release.
                let end = all_offsets.get(index + 1).copied().unwrap_or(total_size);
                let length = end
                    .checked_sub(offset)
                    .and_then(|length| usize::try_from(length).ok())
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "corrupt operator state: a partition offset is out of order or exceeds the state size",
                        )
                    })?;
                // `SimpleVersionedSerialization::read_version_and_deserialize`
                // asserts (panics, not a `Result`) that an element is at
                // least 8 bytes; reject a too-short element here instead of
                // letting a corrupt checkpoint panic a later lazy `get()`.
                if length < 8 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "corrupt operator state: element is shorter than the versioned-serializer header",
                    ));
                }
                input.seek_to(offset)?;
                // `length` is a partition offset difference declared by the
                // handle, not a count of bytes actually present in the
                // delegate stream (a `FileStateHandle`'s declared
                // `state_size` need not match its real file, and this is
                // exactly the restore path that a later commit feeds from
                // untrusted `_metadata`). Reading through `take` bounds the
                // allocation by bytes actually read, not by `length` itself,
                // so a huge declared length over a small real stream errors
                // instead of aborting the process.
                let mut element = Vec::new();
                let read = Read::take(&mut *input, length as u64).read_to_end(&mut element)?;
                if read != length {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "corrupt operator state: fewer bytes available than the partition offsets declare",
                    ));
                }
                elements.push(element);
            }
            registered
                .entries
                .push((name.clone(), Rc::new(RefCell::new(elements))));
        }
        drop(registered);
        Ok(backend)
    }

    /// Flink `getListState`: registers and returns the named list state.
    ///
    /// Only `OperatorStateHandle.Mode.SPLIT_DISTRIBUTE` is ported. The serializer
    /// is not checked for compatibility when a restored state is accessed again;
    /// state migration is deferred.
    pub fn get_list_state<T: 'static>(
        &self,
        name: &str,
        serializer: Rc<dyn SimpleVersionedSerializer<T>>,
    ) -> SimpleVersionedListState<T> {
        let raw_state = self
            .registered
            .borrow_mut()
            .get_or_insert_with(name, || Rc::new(RefCell::new(Vec::new())));
        SimpleVersionedListState::new(raw_state, serializer)
    }

    /// Flink `getRegisteredStateNames`, in registration order; see the
    /// module doc for why this is not Flink's (unspecified) order.
    pub fn registered_state_names(&self) -> Vec<String> {
        self.registered.borrow().names()
    }

    /// Flink `DefaultOperatorStateBackendSnapshotStrategy.asyncSnapshot` for
    /// split-distributed list state: `None` when no state is registered
    /// (Flink's empty-maps shortcut), or a handle over a freshly written
    /// stream otherwise.
    pub fn snapshot(
        &self,
        stream_factory: &dyn CheckpointStreamFactory,
    ) -> io::Result<Option<OperatorSubtaskState>> {
        let registered = self.registered.borrow();
        if registered.is_empty() {
            return Ok(None);
        }

        let header: Vec<(String, OperatorStateDistributionMode)> = registered
            .iter()
            .map(|(name, _)| {
                (
                    name.to_owned(),
                    OperatorStateDistributionMode::SplitDistribute,
                )
            })
            .collect();
        let header_bytes = write_operator_backend_serialization_proxy(&header)?;

        let mut stream = stream_factory
            .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)?;
        stream.write(&header_bytes)?;

        let mut partitions = OperatorStatePartitions::new();
        for (name, elements) in registered.iter() {
            let elements = elements.borrow();
            let mut offsets = Vec::with_capacity(elements.len());
            for element in elements.iter() {
                offsets.push(stream.pos()?);
                stream.write(element)?;
            }
            partitions.insert(
                name,
                OperatorStateMetaInfo::new(offsets, OperatorStateDistributionMode::SplitDistribute),
            );
        }

        let Some(delegate) = stream.close_and_get_handle()? else {
            // The header is always written, so the stream is never empty;
            // this falls back to Flink's own `null` handle outcome anyway.
            return Ok(None);
        };
        Ok(Some(OperatorSubtaskState::new(Some(Arc::new(
            OperatorStreamStateHandle::new(partitions, delegate),
        )))))
    }
}

/// Flink `SimpleVersionedListState`: a list of bytes with a versioned
/// serializer in front of it.
pub struct SimpleVersionedListState<T> {
    raw_state: RawList,
    serializer: Rc<dyn SimpleVersionedSerializer<T>>,
}

impl<T: 'static> SimpleVersionedListState<T> {
    fn new(raw_state: RawList, serializer: Rc<dyn SimpleVersionedSerializer<T>>) -> Self {
        Self {
            raw_state,
            serializer,
        }
    }

    /// Flink `update`: replaces the list. An empty update clears it.
    pub fn update(&self, values: &[T]) -> io::Result<()> {
        let encoded = self.serialize_all(values)?;
        *self.raw_state.borrow_mut() = encoded;
        Ok(())
    }

    /// Flink `addAll`: appends the values. An empty list is a no-op.
    pub fn add_all(&self, values: &[T]) -> io::Result<()> {
        let encoded = self.serialize_all(values)?;
        self.raw_state.borrow_mut().extend(encoded);
        Ok(())
    }

    /// Flink `get`: lazily deserializes each stored element.
    pub fn get(&self) -> SimpleVersionedListStateIterator<T> {
        SimpleVersionedListStateIterator {
            raw: self.raw_state.borrow().clone().into_iter(),
            serializer: Rc::clone(&self.serializer),
        }
    }

    /// Flink `add`.
    pub fn add(&self, value: &T) -> io::Result<()> {
        let encoded = SimpleVersionedSerialization::write_version_and_serialize(
            self.serializer.as_ref(),
            value,
        )?;
        self.raw_state.borrow_mut().push(encoded);
        Ok(())
    }

    /// Flink `clear`.
    pub fn clear(&self) {
        self.raw_state.borrow_mut().clear();
    }

    fn serialize_all(&self, values: &[T]) -> io::Result<Vec<Vec<u8>>> {
        values
            .iter()
            .map(|value| {
                SimpleVersionedSerialization::write_version_and_serialize(
                    self.serializer.as_ref(),
                    value,
                )
            })
            .collect()
    }
}

/// Flink's lazily deserializing iterator over a `SimpleVersionedListState`.
pub struct SimpleVersionedListStateIterator<T> {
    raw: std::vec::IntoIter<Vec<u8>>,
    serializer: Rc<dyn SimpleVersionedSerializer<T>>,
}

impl<T: 'static> Iterator for SimpleVersionedListStateIterator<T> {
    type Item = io::Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        let bytes = self.raw.next()?;
        Some(SimpleVersionedSerialization::read_version_and_deserialize(
            self.serializer.as_ref(),
            &bytes,
        ))
    }
}
