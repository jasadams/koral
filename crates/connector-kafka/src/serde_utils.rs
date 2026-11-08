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
// Modified for Koral from flink-connector-base source/utils/SerdeUtils.java (the pinned flink c48b1f1746dfd8d38858fd35468f5ab90797513d), which the enumerator state serializer's version 0 reads
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `SerdeUtils` split-assignment (de)serialization of `flink-connector-base`, used only to
//! read and, for the version-0 test, write the legacy enumerator state.

use koral_connector_api::data::DataInputDeserializer;
#[cfg(test)]
use koral_connector_api::data::DataOutputSerializer;
use koral_connector_api::io::SimpleVersionedSerializer;
use std::io;

fn corrupt(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// `serializeSplitAssignments`.
#[cfg(test)]
pub(crate) fn serialize_split_assignments<S>(
    split_assignments: &[(i32, Vec<S>)],
    split_serializer: &dyn SimpleVersionedSerializer<S>,
) -> io::Result<Vec<u8>> {
    let mut out = DataOutputSerializer::new();
    out.write_int(i32::try_from(split_assignments.len()).map_err(io::Error::other)?);
    out.write_int(split_serializer.version());
    for (subtask_id, splits) in split_assignments {
        out.write_int(*subtask_id);
        out.write_int(i32::try_from(splits.len()).map_err(io::Error::other)?);
        for split in splits {
            let serialized = split_serializer.serialize(split)?;
            out.write_int(i32::try_from(serialized.len()).map_err(io::Error::other)?);
            out.write(&serialized);
        }
    }
    Ok(out.into_vec())
}

/// The capacity of a Java `HashMap` or collection: a negative one throws.
fn capacity(count: i32) -> io::Result<usize> {
    usize::try_from(count).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("Illegal initial capacity: {count}"),
        )
    })
}

/// `deserializeSplitAssignments`: the assignments in the order they were written.
pub(crate) fn deserialize_split_assignments<S>(
    serialized: &[u8],
    split_serializer: &dyn SimpleVersionedSerializer<S>,
) -> io::Result<Vec<(i32, Vec<S>)>> {
    let mut input = DataInputDeserializer::new(serialized);
    let num_subtasks = input.read_int()?;
    let serializer_version = input.read_int()?;
    // Flink creates `new HashMap<>(numSubtasks)` and, per subtask, the collection with
    // `numAssignedSplits` as its capacity: a negative count is an `IllegalArgumentException`.
    let num_subtasks = capacity(num_subtasks)?;
    let mut assignments: Vec<(i32, Vec<S>)> = Vec::new();
    for _ in 0..num_subtasks {
        let subtask_id = input.read_int()?;
        let num_assigned_splits = capacity(input.read_int()?)?;
        let mut assigned = Vec::new();
        for _ in 0..num_assigned_splits {
            let size = input.read_int()?;
            let size = usize::try_from(size)
                .map_err(|_| corrupt(format!("negative serialized split size {size}")))?;
            let bytes = input.read_fully(size)?;
            assigned.push(split_serializer.deserialize(serializer_version, &bytes)?);
        }
        // `Map.put`: a later entry for the same subtask replaces the earlier one
        match assignments.iter_mut().find(|(id, _)| *id == subtask_id) {
            Some(existing) => existing.1 = assigned,
            None => assignments.push((subtask_id, assigned)),
        }
    }
    Ok(assignments)
}
