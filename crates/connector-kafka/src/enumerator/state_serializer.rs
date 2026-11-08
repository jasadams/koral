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
// Modified for Koral from source/enumerator/KafkaSourceEnumStateSerializer.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use super::{AssignmentStatus, KafkaSourceEnumState, SplitAndAssignmentStatus};
use crate::serde_utils::deserialize_split_assignments;
use crate::split::{KafkaPartitionSplit, KafkaPartitionSplitSerializer, MIGRATED};
use crate::types::TopicPartition;
use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use koral_connector_api::io::SimpleVersionedSerializer;
use std::io;

/// State of VERSION_0 contains splitAssignments, a mapping from subtask ids to lists of
/// assigned splits.
const VERSION_0: i32 = 0;
/// State of VERSION_1 only contains assignedPartitions, a list of assigned splits.
const VERSION_1: i32 = 1;
/// State of VERSION_2 contains initialDiscoveryFinished and partitions with different
/// assignment status.
const VERSION_2: i32 = 2;
const VERSION_3: i32 = 3;
const CURRENT_VERSION: i32 = VERSION_3;

/// Flink `KafkaSourceEnumStateSerializer`.
#[derive(Clone, Copy, Debug, Default)]
pub struct KafkaSourceEnumStateSerializer;

impl KafkaSourceEnumStateSerializer {
    /// `serializeV1` (`@VisibleForTesting`): the version-1 layout.
    pub fn serialize_v1(splits: &[KafkaPartitionSplit]) -> io::Result<Vec<u8>> {
        let mut out = DataOutputSerializer::new();
        out.write_int(len_i32(splits.len())?);
        for split in splits {
            let tp = split.get_topic_partition();
            out.write_utf(tp.topic())?;
            out.write_int(tp.partition());
        }
        Ok(out.into_vec())
    }

    /// `serializeV2` (`@VisibleForTesting`): the version-2 layout.
    pub fn serialize_v2(
        splits: &[SplitAndAssignmentStatus],
        initial_discovery_finished: bool,
    ) -> io::Result<Vec<u8>> {
        let mut out = DataOutputSerializer::new();
        out.write_int(len_i32(splits.len())?);
        for split_and_status in splits {
            let tp = split_and_status.split().get_topic_partition();
            out.write_utf(tp.topic())?;
            out.write_int(tp.partition());
            out.write_int(split_and_status.assignment_status().get_status_code());
        }
        out.write_boolean(initial_discovery_finished);
        Ok(out.into_vec())
    }

    /// `serializeV3` (`@VisibleForTesting`): the current layout.
    pub fn serialize_v3(enum_state: &KafkaSourceEnumState) -> io::Result<Vec<u8>> {
        let split_serializer = KafkaPartitionSplitSerializer;
        let splits = enum_state.splits();
        let mut out = DataOutputSerializer::new();
        out.write_int(len_i32(splits.len())?);
        out.write_int(split_serializer.version());
        for split in splits {
            let split_bytes = split_serializer.serialize(split.split())?;
            out.write_int(len_i32(split_bytes.len())?);
            out.write(&split_bytes);
            out.write_int(split.assignment_status().get_status_code());
        }
        out.write_boolean(enum_state.initial_discovery_finished());
        Ok(out.into_vec())
    }
}

impl SimpleVersionedSerializer<KafkaSourceEnumState> for KafkaSourceEnumStateSerializer {
    fn version(&self) -> i32 {
        CURRENT_VERSION
    }

    fn serialize(&self, enum_state: &KafkaSourceEnumState) -> io::Result<Vec<u8>> {
        Self::serialize_v3(enum_state)
    }

    fn deserialize(&self, version: i32, serialized: &[u8]) -> io::Result<KafkaSourceEnumState> {
        match version {
            VERSION_3 => deserialize_version3(serialized),
            VERSION_2 => deserialize_version2(serialized),
            VERSION_1 => deserialize_version1(serialized),
            VERSION_0 => deserialize_version0(serialized),
            _ => Err(io::Error::other(format!(
                "The bytes are serialized with version {version}, \
                 while this deserializer only supports version up to {CURRENT_VERSION}"
            ))),
        }
    }
}

fn len_i32(len: usize) -> io::Result<i32> {
    i32::try_from(len).map_err(|_| io::Error::other("the enumerator state is too large"))
}

/// Flink's `new HashSet<>(n)` and `readNBytes(n)` reject a negative count with an
/// `IllegalArgumentException`; a corrupt count is an `io::Error` here.
fn non_negative(count: i32, what: &str) -> io::Result<usize> {
    usize::try_from(count).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("negative {what} {count} in serialized enumerator state"),
        )
    })
}

fn status(code: i32) -> io::Result<AssignmentStatus> {
    AssignmentStatus::of_status_code(code)
        .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))
}

fn check_no_trailing_bytes(input: &DataInputDeserializer<'_>) -> io::Result<()> {
    if input.available() > 0 {
        return Err(io::Error::other(
            "Unexpected trailing bytes in serialized topic partitions",
        ));
    }
    Ok(())
}

fn migrated_split(topic: String, partition: i32) -> io::Result<KafkaPartitionSplit> {
    KafkaPartitionSplit::new(TopicPartition::new(topic, partition), MIGRATED)
}

fn deserialize_version3(serialized: &[u8]) -> io::Result<KafkaSourceEnumState> {
    let split_serializer = KafkaPartitionSplitSerializer;
    let mut input = DataInputDeserializer::new(serialized);
    let num_partitions = non_negative(input.read_int()?, "partition count")?;
    let split_version = input.read_int()?;
    let mut partitions = Vec::new();
    for _ in 0..num_partitions {
        let length = non_negative(input.read_int()?, "split length")?;
        let split_bytes = input.read_fully(length)?;
        let split = split_serializer.deserialize(split_version, &split_bytes)?;
        let status_code = input.read_int()?;
        partitions.push(SplitAndAssignmentStatus::new(split, status(status_code)?));
    }
    let initial_discovery_finished = input.read_boolean()?;
    check_no_trailing_bytes(&input)?;
    Ok(KafkaSourceEnumState::new(
        partitions,
        initial_discovery_finished,
    ))
}

fn deserialize_version2(serialized: &[u8]) -> io::Result<KafkaSourceEnumState> {
    let mut input = DataInputDeserializer::new(serialized);
    let num_partitions = non_negative(input.read_int()?, "partition count")?;
    let mut partitions = Vec::new();
    for _ in 0..num_partitions {
        let topic = input.read_utf()?;
        let partition = input.read_int()?;
        let status_code = input.read_int()?;
        let assign_status = status(status_code)?;
        partitions.push(SplitAndAssignmentStatus::new(
            migrated_split(topic, partition)?,
            assign_status,
        ));
    }
    let initial_discovery_finished = input.read_boolean()?;
    check_no_trailing_bytes(&input)?;
    Ok(KafkaSourceEnumState::new(
        partitions,
        initial_discovery_finished,
    ))
}

fn deserialize_version1(serialized: &[u8]) -> io::Result<KafkaSourceEnumState> {
    let mut input = DataInputDeserializer::new(serialized);
    let num_partitions = non_negative(input.read_int()?, "partition count")?;
    let mut partitions = Vec::new();
    for _ in 0..num_partitions {
        let topic = input.read_utf()?;
        let partition = input.read_int()?;
        partitions.push(SplitAndAssignmentStatus::new(
            migrated_split(topic, partition)?,
            AssignmentStatus::Assigned,
        ));
    }
    check_no_trailing_bytes(&input)?;
    Ok(KafkaSourceEnumState::new(partitions, true))
}

fn deserialize_version0(serialized: &[u8]) -> io::Result<KafkaSourceEnumState> {
    let assignments = deserialize_split_assignments(serialized, &KafkaPartitionSplitSerializer)?;
    let mut current_assigned_splits: Vec<KafkaPartitionSplit> = Vec::new();
    // Flink collects into a `HashSet`, which removes duplicate splits.
    for (_, splits) in assignments {
        for split in splits {
            if !current_assigned_splits.contains(&split) {
                current_assigned_splits.push(split);
            }
        }
    }
    Ok(KafkaSourceEnumState::from_assigned_and_unassigned(
        current_assigned_splits,
        Vec::new(),
        true,
    ))
}
