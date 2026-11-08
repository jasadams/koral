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
// Modified for Koral from source/enumerator/{AssignmentStatus,SplitAndAssignmentStatus,KafkaSourceEnumState}.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use crate::split::KafkaPartitionSplit;

/// Flink `AssignmentStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AssignmentStatus {
    /// Partitions that have been assigned to readers.
    Assigned,
    /// The partitions that have been discovered but not assigned to readers yet.
    Unassigned,
}

impl AssignmentStatus {
    pub fn get_status_code(self) -> i32 {
        match self {
            Self::Assigned => 0,
            Self::Unassigned => 1,
        }
    }

    /// `ofStatusCode`; Flink throws `IllegalArgumentException("statusCode is invalid.")`,
    /// reached only while deserializing a checkpoint, so it is an `io::Error` there.
    pub fn of_status_code(status_code: i32) -> Result<Self, &'static str> {
        match status_code {
            0 => Ok(Self::Assigned),
            1 => Ok(Self::Unassigned),
            _ => Err("statusCode is invalid."),
        }
    }
}

/// Flink `SplitAndAssignmentStatus`: a split with its assignment status.
///
/// Flink gives the class no `equals`; nothing compares two of them.
#[derive(Clone, Debug)]
pub struct SplitAndAssignmentStatus {
    split: KafkaPartitionSplit,
    assignment_status: AssignmentStatus,
}

impl SplitAndAssignmentStatus {
    pub fn new(split: KafkaPartitionSplit, assign_status: AssignmentStatus) -> Self {
        Self {
            split,
            assignment_status: assign_status,
        }
    }

    pub fn split(&self) -> &KafkaPartitionSplit {
        &self.split
    }

    pub fn assignment_status(&self) -> AssignmentStatus {
        self.assignment_status
    }
}

/// Flink `KafkaSourceEnumState`: the state of the Kafka source enumerator.
///
/// Flink keeps a `HashSet` of `SplitAndAssignmentStatus` objects, which have identity
/// equality, so the set is a plain collection of entries; the enumerator indexes them by
/// partition, as Flink does.
#[derive(Clone, Debug)]
pub struct KafkaSourceEnumState {
    splits: Vec<SplitAndAssignmentStatus>,
    initial_discovery_finished: bool,
}

impl KafkaSourceEnumState {
    pub fn new(splits: Vec<SplitAndAssignmentStatus>, initial_discovery_finished: bool) -> Self {
        Self {
            splits,
            initial_discovery_finished,
        }
    }

    /// The constructor taking the assigned and the unassigned splits.
    pub fn from_assigned_and_unassigned(
        assigned_splits: impl IntoIterator<Item = KafkaPartitionSplit>,
        unassigned_splits: impl IntoIterator<Item = KafkaPartitionSplit>,
        initial_discovery_finished: bool,
    ) -> Self {
        let mut splits = Vec::new();
        splits.extend(
            assigned_splits
                .into_iter()
                .map(|split| SplitAndAssignmentStatus::new(split, AssignmentStatus::Assigned)),
        );
        splits.extend(
            unassigned_splits
                .into_iter()
                .map(|split| SplitAndAssignmentStatus::new(split, AssignmentStatus::Unassigned)),
        );
        Self {
            splits,
            initial_discovery_finished,
        }
    }

    pub fn splits(&self) -> &[SplitAndAssignmentStatus] {
        &self.splits
    }

    pub fn assigned_splits(&self) -> Vec<KafkaPartitionSplit> {
        self.filter_by_assignment_status(AssignmentStatus::Assigned)
    }

    pub fn unassigned_splits(&self) -> Vec<KafkaPartitionSplit> {
        self.filter_by_assignment_status(AssignmentStatus::Unassigned)
    }

    pub fn initial_discovery_finished(&self) -> bool {
        self.initial_discovery_finished
    }

    fn filter_by_assignment_status(&self, status: AssignmentStatus) -> Vec<KafkaPartitionSplit> {
        self.splits
            .iter()
            .filter(|split| split.assignment_status() == status)
            .map(|split| split.split().clone())
            .collect()
    }
}
