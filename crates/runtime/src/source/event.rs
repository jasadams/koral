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
// Modified for Koral from flink-runtime runtime/source/event/
// {AddSplitEvent,NoMoreSplitsEvent,ReaderRegistrationEvent,RequestSplitEvent,
// SourceEventWrapper}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's source operator events.

use koral_connector_api::{SimpleVersionedSerializer, SourceEvent, SourceSplit};
use std::fmt;
use std::io;

/// Flink `AddSplitEvent`: serialized splits for one reader.
pub struct AddSplitEvent {
    serializer_version: i32,
    splits: Vec<Vec<u8>>,
}

impl AddSplitEvent {
    /// Serializes `splits` with the source's split serializer.
    pub fn new<S: SourceSplit>(
        splits: &[S],
        split_serializer: &dyn SimpleVersionedSerializer<S>,
    ) -> io::Result<Self> {
        let mut serialized = Vec::with_capacity(splits.len());
        for split in splits {
            serialized.push(split_serializer.serialize(split)?);
        }
        Ok(Self {
            serializer_version: split_serializer.version(),
            splits: serialized,
        })
    }

    /// The serialized split bytes; the operator deserializes them with its
    /// source serializer.
    pub fn splits(&self) -> &[Vec<u8>] {
        &self.splits
    }

    /// The serializer version the splits were written with.
    pub fn serializer_version(&self) -> i32 {
        self.serializer_version
    }
}

impl fmt::Debug for AddSplitEvent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "AddSplitEvents[{} splits]", self.splits.len())
    }
}

/// Flink `NoMoreSplitsEvent`.
#[derive(Debug, Default)]
pub struct NoMoreSplitsEvent;

/// Flink `ReaderRegistrationEvent`.
#[derive(Debug)]
pub struct ReaderRegistrationEvent {
    subtask_id: usize,
    location: String,
    splits: Vec<Vec<u8>>,
}

impl ReaderRegistrationEvent {
    /// Creates a registration event with already-serialized splits.
    pub fn new(subtask_id: usize, location: String, splits: Vec<Vec<u8>>) -> Self {
        Self {
            subtask_id,
            location,
            splits,
        }
    }

    /// Serializes the reader's reported splits and builds the event.
    pub fn create<S: SourceSplit>(
        subtask_id: usize,
        location: String,
        splits: &[S],
        split_serializer: &dyn SimpleVersionedSerializer<S>,
    ) -> io::Result<Self> {
        let mut serialized = Vec::with_capacity(splits.len());
        for split in splits {
            serialized.push(split_serializer.serialize(split)?);
        }
        Ok(Self::new(subtask_id, location, serialized))
    }

    pub fn subtask_id(&self) -> usize {
        self.subtask_id
    }

    pub fn location(&self) -> &str {
        &self.location
    }

    /// The serialized reported splits.
    pub fn splits(&self) -> &[Vec<u8>] {
        &self.splits
    }
}

/// Flink `RequestSplitEvent`.
#[derive(Debug, PartialEq, Eq)]
pub struct RequestSplitEvent {
    hostname: Option<String>,
}

impl RequestSplitEvent {
    pub fn new(hostname: Option<String>) -> Self {
        Self { hostname }
    }

    pub fn hostname(&self) -> Option<&str> {
        self.hostname.as_deref()
    }
}

/// Flink `SourceEventWrapper`: a connector event as an operator event.
pub struct SourceEventWrapper {
    source_event: Box<dyn SourceEvent>,
}

impl SourceEventWrapper {
    pub fn new(source_event: Box<dyn SourceEvent>) -> Self {
        Self { source_event }
    }

    pub fn source_event(&self) -> &dyn SourceEvent {
        self.source_event.as_ref()
    }

    /// Consumes the wrapper and returns the owned connector event.
    ///
    /// The coordinator needs ownership to call
    /// `SplitEnumerator::handle_source_event`, which takes `Box<dyn SourceEvent>`.
    pub fn into_source_event(self) -> Box<dyn SourceEvent> {
        self.source_event
    }
}

impl fmt::Debug for SourceEventWrapper {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SourceEventWrapper")
    }
}
