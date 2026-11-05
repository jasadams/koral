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
// runtime/state/PartitionableListState.java and
// streaming/api/operators/util/SimpleVersionedListState.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's operator list state: the list part of `DefaultOperatorStateBackend`
//! and `SimpleVersionedListState`.
//!
//! The port keeps only split-distributed operator list state. Keyed, broadcast
//! and union state are deferred with their features. Flink snapshots operator
//! state into an `OperatorStateHandle` whose metadata names each state and whose
//! streams hold the element bytes; the in-memory port packs the names and
//! length-prefixed element bytes into one envelope stored in
//! [`OperatorSubtaskState`]. The envelope starts with a format version so a
//! restored state cannot be reinterpreted under another layout.

use crate::checkpoint::operator_state::OperatorSubtaskState;
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;

/// The Koral operator-state envelope version.
pub const OPERATOR_STATE_ENVELOPE_VERSION: i32 = 1;

type RawList = Rc<RefCell<Vec<Vec<u8>>>>;
type RegisteredStates = BTreeMap<String, RawList>;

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
            registered: RefCell::new(BTreeMap::new()),
        }
    }

    /// Restores the backend from a subtask's serialized list state.
    ///
    /// `None` and an empty byte vector both mean no restored state: the task
    /// restore assigns an empty subtask state to an operator that had none.
    pub fn restore(state: Option<&OperatorSubtaskState>) -> io::Result<Self> {
        let backend = Self::new();
        let Some(bytes) = state.map(OperatorSubtaskState::list_state) else {
            return Ok(backend);
        };
        if bytes.is_empty() {
            return Ok(backend);
        }
        let decoded = decode_states(bytes)?;
        *backend.registered.borrow_mut() = decoded;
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
        let mut registered = self.registered.borrow_mut();
        let raw_state = registered
            .entry(name.to_owned())
            .or_insert_with(|| Rc::new(RefCell::new(Vec::new())))
            .clone();
        SimpleVersionedListState::new(raw_state, serializer)
    }

    /// Flink `getRegisteredStateNames`, in deterministic name order.
    pub fn registered_state_names(&self) -> Vec<String> {
        self.registered.borrow().keys().cloned().collect()
    }

    /// Flink `snapshot`: the serialized list states, or `None` when empty.
    pub fn snapshot(&self) -> io::Result<Option<OperatorSubtaskState>> {
        let registered = self.registered.borrow();
        if registered.is_empty() {
            return Ok(None);
        }
        Ok(Some(OperatorSubtaskState::new(encode_states(&registered)?)))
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

fn encode_states(states: &RegisteredStates) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(&OPERATOR_STATE_ENVELOPE_VERSION.to_be_bytes());
    push_length(&mut out, states.len(), "state count")?;
    for (name, elements) in states {
        push_bytes(&mut out, name.as_bytes())?;
        let elements = elements.borrow();
        push_length(&mut out, elements.len(), "element count")?;
        for element in elements.iter() {
            push_bytes(&mut out, element)?;
        }
    }
    Ok(out)
}

fn decode_states(bytes: &[u8]) -> io::Result<RegisteredStates> {
    let mut input = bytes;
    let version = read_i32(&mut input, "envelope version")?;
    if version != OPERATOR_STATE_ENVELOPE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "unsupported operator state envelope version {version}, expected {OPERATOR_STATE_ENVELOPE_VERSION}"
            ),
        ));
    }
    let state_count = read_length(&mut input, "state count")?;
    let mut states = BTreeMap::new();
    for _ in 0..state_count {
        let name = read_bytes(&mut input, "state name")?;
        let name = String::from_utf8(name.to_vec()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt operator state: state name is not UTF-8",
            )
        })?;
        let element_count = read_length(&mut input, "element count")?;
        let mut elements = Vec::with_capacity(element_count);
        for _ in 0..element_count {
            let element = read_bytes(&mut input, "element")?;
            if element.len() < 8 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "corrupt operator state: element is shorter than the versioned-serializer header",
                ));
            }
            elements.push(element.to_vec());
        }
        if states
            .insert(name.clone(), Rc::new(RefCell::new(elements)))
            .is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("corrupt operator state: duplicate state name {name}"),
            ));
        }
    }
    if !input.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt operator state: trailing bytes after the last state",
        ));
    }
    Ok(states)
}

fn push_length(out: &mut Vec<u8>, value: usize, field: &str) -> io::Result<()> {
    let value = i32::try_from(value).map_err(|_| {
        io::Error::other(format!(
            "operator state {field} exceeds the i32 length field"
        ))
    })?;
    out.extend_from_slice(&value.to_be_bytes());
    Ok(())
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> io::Result<()> {
    push_length(out, bytes.len(), "bytes")?;
    out.extend_from_slice(bytes);
    Ok(())
}

fn read_i32(input: &mut &[u8], field: &str) -> io::Result<i32> {
    if input.len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("corrupt operator state: not enough bytes for the {field}"),
        ));
    }
    let (head, rest) = input.split_at(4);
    *input = rest;
    Ok(i32::from_be_bytes([head[0], head[1], head[2], head[3]]))
}

fn read_length(input: &mut &[u8], field: &str) -> io::Result<usize> {
    let value = read_i32(input, field)?;
    usize::try_from(value).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("corrupt operator state: negative {field}"),
        )
    })
}

fn read_bytes<'a>(input: &mut &'a [u8], field: &str) -> io::Result<&'a [u8]> {
    let length = read_length(input, &format!("{field} length"))?;
    if input.len() < length {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("corrupt operator state: {field} is shorter than its length field"),
        ));
    }
    let (bytes, rest) = input.split_at(length);
    *input = rest;
    Ok(bytes)
}
