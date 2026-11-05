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
// Modified for Koral: ported from flink-runtime runtime/source/coordinator/
// SplitAssignmentTrackerTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `SplitAssignmentTrackerTest`.

use koral_runtime::source::tracker::SplitAssignmentTracker;
use koral_runtime::test_utils::{TestSplit, TestSplitSerializer, splits_assignment};

fn ids(splits: &[TestSplit]) -> Vec<&str> {
    splits.iter().map(|split| split.id.as_str()).collect()
}

#[test]
fn test_record_incremental_split_assignment() {
    let mut tracker = SplitAssignmentTracker::<TestSplit>::new();
    tracker.record_split_assignment(splits_assignment(3, 0));
    tracker.record_split_assignment(splits_assignment(2, 6));

    let assignments = tracker.uncheckpointed_assignments();
    assert_eq!(ids(&assignments[&0]), ["0", "6"]);
    assert_eq!(ids(&assignments[&1]), ["1", "2", "7", "8"]);
    assert_eq!(ids(&assignments[&2]), ["3", "4", "5"]);
}

#[test]
fn test_snapshot_state_and_restore_state() {
    let serializer = TestSplitSerializer;
    let mut tracker = SplitAssignmentTracker::<TestSplit>::new();
    tracker.record_split_assignment(splits_assignment(3, 0));
    tracker.record_split_assignment(splits_assignment(2, 6));

    let snapshot = tracker.snapshot_state(&serializer).unwrap();

    let mut restored = SplitAssignmentTracker::<TestSplit>::new();
    assert!(restored.uncheckpointed_assignments().is_empty());
    restored.restore_state(&serializer, &snapshot).unwrap();

    let assignments = restored.uncheckpointed_assignments();
    assert_eq!(ids(&assignments[&0]), ["0", "6"]);
    assert_eq!(ids(&assignments[&1]), ["1", "2", "7", "8"]);
    assert_eq!(ids(&assignments[&2]), ["3", "4", "5"]);
}

#[test]
fn test_on_checkpoint() {
    let checkpoint_id = 123;
    let mut tracker = SplitAssignmentTracker::<TestSplit>::new();
    tracker.record_split_assignment(splits_assignment(3, 0));

    tracker.on_checkpoint(checkpoint_id);

    assert!(tracker.uncheckpointed_assignments().is_empty());
    assert_eq!(tracker.checkpoint_ids().collect::<Vec<_>>(), [123]);
    let assignment = tracker.assignments_at_checkpoint(checkpoint_id).unwrap();
    assert_eq!(ids(&assignment[&0]), ["0"]);
    assert_eq!(ids(&assignment[&1]), ["1", "2"]);
    assert_eq!(ids(&assignment[&2]), ["3", "4", "5"]);
}

#[test]
fn test_on_checkpoint_complete() {
    let mut tracker = SplitAssignmentTracker::<TestSplit>::new();
    tracker.record_split_assignment(splits_assignment(2, 0));
    tracker.on_checkpoint(100);
    assert_eq!(
        ids(&tracker.assignments_at_checkpoint(100).unwrap()[&0]),
        ["0"]
    );
    assert_eq!(
        ids(&tracker.assignments_at_checkpoint(100).unwrap()[&1]),
        ["1", "2"]
    );

    tracker.record_split_assignment(splits_assignment(2, 3));
    tracker.on_checkpoint(101);
    assert_eq!(
        ids(&tracker.assignments_at_checkpoint(101).unwrap()[&0]),
        ["3"]
    );
    assert_eq!(
        ids(&tracker.assignments_at_checkpoint(101).unwrap()[&1]),
        ["4", "5"]
    );

    tracker.on_checkpoint_complete(100);
    assert!(tracker.assignments_at_checkpoint(100).is_none());
    assert_eq!(
        ids(&tracker.assignments_at_checkpoint(101).unwrap()[&0]),
        ["3"]
    );
    assert_eq!(
        ids(&tracker.assignments_at_checkpoint(101).unwrap()[&1]),
        ["4", "5"]
    );
}

#[test]
fn test_get_and_remove_uncheckpointed_assignment() {
    let mut tracker = SplitAssignmentTracker::<TestSplit>::new();
    tracker.record_split_assignment(splits_assignment(2, 0));
    tracker.on_checkpoint(100);
    tracker.record_split_assignment(splits_assignment(2, 3));
    tracker.on_checkpoint(101);

    let splits = tracker.get_and_remove_uncheckpointed_assignment(0, Some(99));
    assert_eq!(ids(&splits), ["0", "3"]);
}

#[test]
fn test_get_and_remove_splits_after_some_checkpoint() {
    let mut tracker = SplitAssignmentTracker::<TestSplit>::new();
    tracker.record_split_assignment(splits_assignment(2, 0));
    tracker.on_checkpoint(100);
    tracker.record_split_assignment(splits_assignment(2, 3));
    tracker.on_checkpoint(101);

    let splits = tracker.get_and_remove_uncheckpointed_assignment(0, Some(100));
    assert_eq!(ids(&splits), ["3"]);
}

/// Reads with version 7 only; the tracker must use the version stored in the
/// snapshot, not the serializer's current version.
struct VersionCheckingSerializer;

impl koral_connector_api::SimpleVersionedSerializer<TestSplit> for VersionCheckingSerializer {
    fn version(&self) -> i32 {
        9
    }

    fn serialize(&self, value: &TestSplit) -> std::io::Result<Vec<u8>> {
        Ok(value.id.as_bytes().to_vec())
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> std::io::Result<TestSplit> {
        assert_eq!(version, 7, "the stored serializer version must be used");
        Ok(TestSplit::new(String::from_utf8(bytes.to_vec()).unwrap()))
    }
}

#[test]
fn restore_uses_the_version_stored_in_the_snapshot() {
    struct StoredVersionSerializer;

    impl koral_connector_api::SimpleVersionedSerializer<TestSplit> for StoredVersionSerializer {
        fn version(&self) -> i32 {
            7
        }

        fn serialize(&self, value: &TestSplit) -> std::io::Result<Vec<u8>> {
            Ok(value.id.as_bytes().to_vec())
        }

        fn deserialize(&self, _version: i32, _bytes: &[u8]) -> std::io::Result<TestSplit> {
            unreachable!("the snapshot is written, not read, here")
        }
    }

    let mut tracker = SplitAssignmentTracker::<TestSplit>::new();
    tracker.record_split_assignment(splits_assignment(1, 0));
    let snapshot = tracker.snapshot_state(&StoredVersionSerializer).unwrap();

    let mut restored = SplitAssignmentTracker::<TestSplit>::new();
    restored
        .restore_state(&VersionCheckingSerializer, &snapshot)
        .unwrap();
    assert_eq!(ids(&restored.uncheckpointed_assignments()[&0]), ["0"]);
}

#[test]
fn recording_the_same_split_twice_collapses_it() {
    let mut tracker = SplitAssignmentTracker::<TestSplit>::new();
    tracker.record_split_assignment(splits_assignment(1, 0));
    tracker.record_split_assignment(splits_assignment(1, 0));

    assert_eq!(ids(&tracker.uncheckpointed_assignments()[&0]), ["0"]);
}
