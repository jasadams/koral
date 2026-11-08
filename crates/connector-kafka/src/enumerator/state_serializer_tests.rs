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
// Modified for Koral from the test source/enumerator/KafkaSourceEnumStateSerializerTest.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `KafkaSourceEnumStateSerializerTest`. It lives beside the serializer because its version-0
//! case writes the legacy layout through the crate-private `SerdeUtils` port.

use super::{
    AssignmentStatus, KafkaSourceEnumState, KafkaSourceEnumStateSerializer,
    SplitAndAssignmentStatus,
};
use crate::serde_utils::serialize_split_assignments;
use crate::split::{KafkaPartitionSplit, KafkaPartitionSplitSerializer, MIGRATED};
use crate::types::TopicPartition;
use koral_connector_api::io::SimpleVersionedSerializer;
use std::collections::BTreeSet;

const NUM_READERS: i32 = 10;
const TOPIC_PREFIX: &str = "topic-";
const NUM_PARTITIONS_PER_TOPIC: i32 = 10;

fn construct_topic_splits(start_partition: i32) -> Vec<KafkaPartitionSplit> {
    // Create topic partitions for readers. Reader i is assigned NUM_PARTITIONS_PER_TOPIC splits,
    // with topic name "topic-{i}" and NUM_PARTITIONS_PER_TOPIC partitions. The starting
    // partition number is startPartition. NUM_READERS * NUM_PARTITIONS_PER_TOPIC partitions in
    // total.
    let mut topic_partitions = Vec::new();
    for reader_id in 0..NUM_READERS {
        for partition in start_partition..start_partition + NUM_PARTITIONS_PER_TOPIC {
            topic_partitions.push(
                KafkaPartitionSplit::new(
                    TopicPartition::new(format!("{TOPIC_PREFIX}{reader_id}"), partition),
                    MIGRATED,
                )
                .unwrap(),
            );
        }
    }
    topic_partitions
}

fn as_set(splits: Vec<KafkaPartitionSplit>) -> BTreeSet<String> {
    splits.iter().map(ToString::to_string).collect()
}

fn to_split_assignments(splits: &[KafkaPartitionSplit]) -> Vec<(i32, Vec<KafkaPartitionSplit>)> {
    // Assign splits to readers according to topic name. For example, topic "topic-5" is
    // assigned to reader with ID=5
    let mut assignments: Vec<(i32, Vec<KafkaPartitionSplit>)> = Vec::new();
    for split in splits {
        let reader: i32 = split.get_topic()[TOPIC_PREFIX.len()..].parse().unwrap();
        match assignments.iter_mut().find(|(id, _)| *id == reader) {
            Some((_, assigned)) => assigned.push(split.clone()),
            None => assignments.push((reader, vec![split.clone()])),
        }
    }
    assignments
}

fn get_assignment_status(split: &KafkaPartitionSplit) -> AssignmentStatus {
    // Flink derives the status from `Math.abs(split.hashCode()) % 2`; the status only has to be
    // a mix of both, and a function of the split.
    if split.get_partition() % 2 == 0 {
        AssignmentStatus::Assigned
    } else {
        AssignmentStatus::Unassigned
    }
}

#[test]
fn test_enum_state_serde() {
    let state = KafkaSourceEnumState::from_assigned_and_unassigned(
        construct_topic_splits(0),
        construct_topic_splits(NUM_PARTITIONS_PER_TOPIC),
        true,
    );
    let serializer = KafkaSourceEnumStateSerializer;
    let bytes = serializer.serialize(&state).unwrap();
    let restored_state = serializer
        .deserialize(serializer.version(), &bytes)
        .unwrap();
    assert_eq!(
        as_set(restored_state.assigned_splits()),
        as_set(state.assigned_splits())
    );
    assert_eq!(
        as_set(restored_state.unassigned_splits()),
        as_set(state.unassigned_splits())
    );
    assert_eq!(restored_state.assigned_splits().len(), 100);
    assert_eq!(restored_state.unassigned_splits().len(), 100);
    assert!(restored_state.initial_discovery_finished());
}

#[test]
fn test_backward_compatibility() {
    let splits = construct_topic_splits(0);
    let split_assignments = to_split_assignments(&splits);
    let split_and_assignment_statuses: Vec<SplitAndAssignmentStatus> = splits
        .iter()
        .map(|split| SplitAndAssignmentStatus::new(split.clone(), get_assignment_status(split)))
        .collect();
    // Create bytes in the way of KafkaEnumStateSerializer version 0 doing serialization
    let bytes_v0 =
        serialize_split_assignments(&split_assignments, &KafkaPartitionSplitSerializer).unwrap();
    // Create bytes in the way of KafkaEnumStateSerializer version 1 doing serialization
    let bytes_v1 = KafkaSourceEnumStateSerializer::serialize_v1(&splits).unwrap();
    let bytes_v2 =
        KafkaSourceEnumStateSerializer::serialize_v2(&split_and_assignment_statuses, false)
            .unwrap();
    // Deserialize above bytes with KafkaEnumStateSerializer version 2 to check backward
    // compatibility
    let serializer = KafkaSourceEnumStateSerializer;
    let state_v0 = serializer.deserialize(0, &bytes_v0).unwrap();
    let state_v1 = serializer.deserialize(1, &bytes_v1).unwrap();
    let state_v2 = serializer.deserialize(2, &bytes_v2).unwrap();

    assert_eq!(as_set(state_v0.assigned_splits()), as_set(splits.clone()));
    assert!(state_v0.unassigned_splits().is_empty());
    assert!(state_v0.initial_discovery_finished());

    assert_eq!(as_set(state_v1.assigned_splits()), as_set(splits.clone()));
    assert!(state_v1.unassigned_splits().is_empty());
    assert!(state_v1.initial_discovery_finished());

    let by_status = |status: AssignmentStatus| -> Vec<KafkaPartitionSplit> {
        split_and_assignment_statuses
            .iter()
            .filter(|entry| entry.assignment_status() == status)
            .map(|entry| entry.split().clone())
            .collect()
    };
    assert_eq!(
        as_set(state_v2.assigned_splits()),
        as_set(by_status(AssignmentStatus::Assigned))
    );
    assert_eq!(
        as_set(state_v2.unassigned_splits()),
        as_set(by_status(AssignmentStatus::Unassigned))
    );
    assert!(!state_v2.initial_discovery_finished());
}
