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
// Modified for Koral from flink-runtime runtime/source/coordinator/
// {SplitAssignmentTracker,SourceCoordinatorSerdeUtils}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's split-assignment history and its wire format.

use koral_connector_api::{SimpleVersionedSerializer, SourceSplit, SplitsAssignment};
use std::collections::BTreeMap;
use std::io;

/// Flink `SourceCoordinatorSerdeUtils`.
pub struct SourceCoordinatorSerdeUtils;

impl SourceCoordinatorSerdeUtils {
    /// Flink's `VERSION_0`: trailing bytes after the enumerator checkpoint are tolerated.
    pub const VERSION_0: i32 = 0;

    /// Flink's `VERSION_1`: trailing bytes are rejected.
    pub const VERSION_1: i32 = 1;

    /// The current source-coordinator serde version.
    pub const CURRENT_VERSION: i32 = Self::VERSION_1;

    /// Writes the current coordinator serde version.
    pub(crate) fn write_coordinator_serde_version(out: &mut Vec<u8>) {
        out.extend_from_slice(&Self::CURRENT_VERSION.to_be_bytes());
    }

    /// Reads and verifies the coordinator serde version, as upstream does.
    pub(crate) fn read_and_verify_coordinator_serde_version(input: &mut &[u8]) -> io::Result<i32> {
        let version = read_i32(input)?;
        if version > Self::CURRENT_VERSION {
            return Err(corrupt(&format!(
                "Unsupported source coordinator serde version {version}"
            )));
        }
        Ok(version)
    }

    /// Serializes the uncheckpointed assignments.
    pub fn serialize_assignments<S: SourceSplit>(
        assignments: &BTreeMap<usize, Vec<S>>,
        split_serializer: &dyn SimpleVersionedSerializer<S>,
    ) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        out.extend_from_slice(&split_serializer.version().to_be_bytes());
        out.extend_from_slice(&i32_field(assignments.len(), "subtask count")?.to_be_bytes());
        for (subtask, splits) in assignments {
            out.extend_from_slice(&i32_field(*subtask, "subtask id")?.to_be_bytes());
            out.extend_from_slice(&i32_field(splits.len(), "assigned split count")?.to_be_bytes());
            for split in splits {
                let serialized = split_serializer.serialize(split)?;
                out.extend_from_slice(
                    &i32_field(serialized.len(), "serialized split length")?.to_be_bytes(),
                );
                out.extend_from_slice(&serialized);
            }
        }
        Ok(out)
    }

    /// Deserializes the uncheckpointed assignments.
    ///
    /// The stored serializer version is used for every split, as upstream does;
    /// the serializer's current version is not substituted.
    pub fn deserialize_assignments<S: SourceSplit>(
        assignment_data: &[u8],
        split_serializer: &dyn SimpleVersionedSerializer<S>,
    ) -> io::Result<BTreeMap<usize, Vec<S>>> {
        let mut input = assignment_data;
        let split_serializer_version = read_i32(&mut input)?;
        let num_subtasks = read_i32(&mut input)?;
        let num_subtasks =
            usize::try_from(num_subtasks).map_err(|_| corrupt("negative subtask count"))?;
        let mut assignments = BTreeMap::new();
        for _ in 0..num_subtasks {
            let subtask_id = read_i32(&mut input)?;
            let subtask_id =
                usize::try_from(subtask_id).map_err(|_| corrupt("negative subtask id"))?;
            let num_assigned_splits = read_i32(&mut input)?;
            let num_assigned_splits = usize::try_from(num_assigned_splits)
                .map_err(|_| corrupt("negative split count"))?;
            let mut splits = Vec::with_capacity(num_assigned_splits);
            for _ in 0..num_assigned_splits {
                let serialized_split_size = read_i32(&mut input)?;
                let serialized_split_size = usize::try_from(serialized_split_size)
                    .map_err(|_| corrupt("negative split length"))?;
                if input.len() < serialized_split_size {
                    return Err(corrupt("split is shorter than its length field"));
                }
                let (serialized_split, rest) = input.split_at(serialized_split_size);
                splits.push(
                    split_serializer.deserialize(split_serializer_version, serialized_split)?,
                );
                input = rest;
            }
            assignments.insert(subtask_id, splits);
        }
        Ok(assignments)
    }
}

fn i32_field(value: usize, field: &str) -> io::Result<i32> {
    i32::try_from(value).map_err(|_| corrupt(&format!("{field} exceeds the i32 wire field")))
}

pub(crate) fn corrupt(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned())
}

pub(crate) fn read_i32(input: &mut &[u8]) -> io::Result<i32> {
    if input.len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "not enough bytes for an i32",
        ));
    }
    let (head, rest) = input.split_at(4);
    *input = rest;
    Ok(i32::from_be_bytes([head[0], head[1], head[2], head[3]]))
}

/// Flink `SplitAssignmentTracker`: assignments since the last successful
/// checkpoint, so subtasks can fail over independently.
///
/// Flink stores `LinkedHashSet<SplitT>` and deduplicates by `equals`. This
/// tracker keeps insertion order as a `Vec` and deduplicates by `PartialEq`, so
/// re-recording an assigned split is a no-op exactly as upstream.
pub struct SplitAssignmentTracker<S: SourceSplit + PartialEq> {
    assignments_by_checkpoint_id: BTreeMap<u64, BTreeMap<usize, Vec<S>>>,
    uncheckpointed_assignments: BTreeMap<usize, Vec<S>>,
}

impl<S: SourceSplit + PartialEq> Default for SplitAssignmentTracker<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: SourceSplit + PartialEq> SplitAssignmentTracker<S> {
    pub fn new() -> Self {
        Self {
            assignments_by_checkpoint_id: BTreeMap::new(),
            uncheckpointed_assignments: BTreeMap::new(),
        }
    }

    /// Marks the uncheckpointed assignments as belonging to `checkpoint_id`.
    pub fn on_checkpoint(&mut self, checkpoint_id: u64) {
        let assignments = std::mem::take(&mut self.uncheckpointed_assignments);
        self.assignments_by_checkpoint_id
            .insert(checkpoint_id, assignments);
    }

    /// Snapshots the uncheckpointed assignments.
    pub fn snapshot_state(
        &self,
        split_serializer: &dyn SimpleVersionedSerializer<S>,
    ) -> io::Result<Vec<u8>> {
        SourceCoordinatorSerdeUtils::serialize_assignments(
            &self.uncheckpointed_assignments,
            split_serializer,
        )
    }

    /// Restores the uncheckpointed assignments.
    pub fn restore_state(
        &mut self,
        split_serializer: &dyn SimpleVersionedSerializer<S>,
        assignment_data: &[u8],
    ) -> io::Result<()> {
        self.uncheckpointed_assignments = SourceCoordinatorSerdeUtils::deserialize_assignments(
            assignment_data,
            split_serializer,
        )?;
        Ok(())
    }

    /// Drops the assignment history at or before a completed checkpoint.
    pub fn on_checkpoint_complete(&mut self, checkpoint_id: u64) {
        self.assignments_by_checkpoint_id
            .retain(|candidate, _| *candidate > checkpoint_id);
    }

    /// Records a new split assignment.
    pub fn record_split_assignment(&mut self, splits_assignment: SplitsAssignment<S>) {
        add_split_assignment(splits_assignment, &mut self.uncheckpointed_assignments);
    }

    /// Returns the splits to add back to the enumerator after a subtask is
    /// restored to `restored_checkpoint_id`.
    pub fn get_and_remove_uncheckpointed_assignment(
        &mut self,
        subtask_id: usize,
        restored_checkpoint_id: Option<u64>,
    ) -> Vec<S> {
        let mut splits = Vec::new();
        for (checkpoint, assignments) in &mut self.assignments_by_checkpoint_id {
            let is_after = match restored_checkpoint_id {
                Some(restored) => *checkpoint > restored,
                None => true,
            };
            if is_after {
                remove_from_assignment(subtask_id, assignments, &mut splits);
            }
        }
        remove_from_assignment(
            subtask_id,
            &mut self.uncheckpointed_assignments,
            &mut splits,
        );
        splits
    }

    /// Assignments recorded at `checkpoint_id`, for tests.
    pub fn assignments_at_checkpoint(
        &self,
        checkpoint_id: u64,
    ) -> Option<&BTreeMap<usize, Vec<S>>> {
        self.assignments_by_checkpoint_id.get(&checkpoint_id)
    }

    /// The uncheckpointed assignments, for tests.
    pub fn uncheckpointed_assignments(&self) -> &BTreeMap<usize, Vec<S>> {
        &self.uncheckpointed_assignments
    }

    /// The checkpoint ids that still carry assignment history, for tests.
    pub fn checkpoint_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.assignments_by_checkpoint_id.keys().copied()
    }
}

fn remove_from_assignment<S: SourceSplit + PartialEq>(
    subtask_id: usize,
    assignments: &mut BTreeMap<usize, Vec<S>>,
    to_put_back: &mut Vec<S>,
) {
    if let Some(splits) = assignments.remove(&subtask_id) {
        to_put_back.extend(splits);
    }
}

fn add_split_assignment<S: SourceSplit + PartialEq>(
    additional_assignment: SplitsAssignment<S>,
    assignments: &mut BTreeMap<usize, Vec<S>>,
) {
    for (subtask, splits) in additional_assignment.into_assignment() {
        let entry = assignments.entry(subtask).or_default();
        for split in splits {
            if !entry.contains(&split) {
                entry.push(split);
            }
        }
    }
}
