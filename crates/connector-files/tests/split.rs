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
// Ported from flink-connector-files src/test/.../FileSourceSplitTest.java, FileSourceSplitSerializerTest.java, FileSourceSplitStateTest.java, PendingSplitsCheckpointSerializerTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Splits, their state and their serializers, and the pending-splits checkpoint.
//!
//! Flink's `noNullHostsAllowed` has no counterpart: a `Vec<String>` cannot hold a null host.
//! `repeatedSerializationCaches` asserts that two serializations return the same byte array;
//! a returned `Vec<u8>` has no identity, so the cache is observed through its effect: a
//! split deserialized from non-canonical bytes serializes back to exactly those bytes.

use koral_connector_api::fs::Path;
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use koral_connector_api::source::SourceSplit;
use koral_connector_files::{
    CheckpointedPosition, FileSourceSplit, FileSourceSplitSerializer, FileSourceSplitState,
    PendingSplitsCheckpoint, PendingSplitsCheckpointSerializer,
};
use std::sync::Arc;

fn hosts(hosts: &[&str]) -> Vec<String> {
    hosts.iter().map(|host| (*host).to_owned()).collect()
}

fn assert_splits_equal(expected: &FileSourceSplit, actual: &FileSourceSplit) {
    assert_eq!(actual.split_id(), expected.split_id());
    assert_eq!(actual.path(), expected.path());
    assert_eq!(actual.offset(), expected.offset());
    assert_eq!(actual.length(), expected.length());
    assert_eq!(
        actual.file_modification_time(),
        expected.file_modification_time()
    );
    assert_eq!(actual.file_size(), expected.file_size());
    assert_eq!(actual.hostnames(), expected.hostnames());
    assert_eq!(actual.get_reader_position(), expected.get_reader_position());
}

fn serialize_and_deserialize(split: &FileSourceSplit) -> FileSourceSplit {
    let serializer = FileSourceSplitSerializer;
    let bytes =
        SimpleVersionedSerialization::write_version_and_serialize(&serializer, split).unwrap();
    SimpleVersionedSerialization::read_version_and_deserialize(&serializer, &bytes).unwrap()
}

// ---- FileSourceSplit ----

#[test]
fn a_split_describes_a_region_of_a_file() {
    let split = FileSourceSplit::with_hostnames(
        "id",
        Path::new("file:/some/random/path").unwrap(),
        5,
        10,
        123,
        200,
        hosts(&["host1", "host2"]),
    );
    assert_eq!(split.split_id(), "id");
    assert_eq!(split.path().to_string(), "file:/some/random/path");
    assert_eq!((split.offset(), split.length()), (5, 10));
    assert_eq!(
        (split.file_modification_time(), split.file_size()),
        (123, 200)
    );
    assert_eq!(split.hostnames(), ["host1", "host2"]);
    assert_eq!(split.get_reader_position(), None);
    assert_eq!(
        split.to_string(),
        "FileSourceSplit: file:/some/random/path [5, 15)  hosts=[host1, host2] ID=id position=null"
    );
    let without_hosts = FileSourceSplit::new("id2", Path::new("/p").unwrap(), 0, 1, 0, 1);
    assert_eq!(
        without_hosts.to_string(),
        "FileSourceSplit: /p [0, 1) (no host info) ID=id2 position=null"
    );
}

#[test]
fn updating_the_position_keeps_everything_else() {
    let split = FileSourceSplit::with_hostnames(
        "id",
        Path::new("file:/f").unwrap(),
        1,
        2,
        3,
        4,
        hosts(&["h"]),
    );
    let updated = split.update_with_checkpointed_position(Some(CheckpointedPosition::new(9, 8)));
    assert_eq!(
        updated.get_reader_position(),
        Some(CheckpointedPosition::new(9, 8))
    );
    assert_eq!(split.get_reader_position(), None);
    // Everything but the position is that of the original split.
    assert_eq!(updated.split_id(), "id");
    assert_eq!(updated.path(), split.path());
    assert_eq!((updated.offset(), updated.length()), (1, 2));
    assert_eq!(
        (updated.file_modification_time(), updated.file_size()),
        (3, 4)
    );
    assert_eq!(updated.hostnames(), ["h"]);
    assert_eq!(
        updated
            .update_with_checkpointed_position(None)
            .get_reader_position(),
        None
    );
}

#[test]
#[should_panic(expected = "offset must be >= 0")]
fn a_split_rejects_a_negative_offset() {
    let _ = FileSourceSplit::new("id", Path::new("/p").unwrap(), -1, 0, 0, 0);
}

#[test]
#[should_panic(expected = "length must be >= 0")]
fn a_split_rejects_a_negative_length() {
    let _ = FileSourceSplit::new("id", Path::new("/p").unwrap(), 0, -1, 0, 0);
}

// ---- FileSourceSplitSerializerTest ----

#[test]
fn serialize_split_with_hosts() {
    let split = FileSourceSplit::with_hostnames(
        "random-id",
        Path::new("hdfs://namenode:14565/some/path/to/a/file").unwrap(),
        100_000_000,
        64_000_000,
        1_700_000_000_000,
        200_000_000,
        hosts(&["host1", "host2", "host3"]),
    );
    assert_splits_equal(&split, &serialize_and_deserialize(&split));
}

#[test]
fn serialize_split_without_hosts() {
    let split = FileSourceSplit::new(
        "some-id",
        Path::new("file:/some/path/to/a/file").unwrap(),
        0,
        0,
        1_700_000_000_000,
        200_000_000,
    );
    assert_splits_equal(&split, &serialize_and_deserialize(&split));
}

#[test]
fn serialize_split_with_reader_position() {
    let split = FileSourceSplit::with_reader_position(
        "random-id",
        Path::new("hdfs://namenode:14565/some/path/to/a/file").unwrap(),
        100_000_000,
        64_000_000,
        1_700_000_000_000,
        200_000_000,
        hosts(&["host1", "host2", "host3"]),
        Some(CheckpointedPosition::new(7_665_391, 100)),
    );
    assert_splits_equal(&split, &serialize_and_deserialize(&split));
}

#[test]
fn repeated_serialization() {
    let split = FileSourceSplit::new(
        "an-id",
        Path::new("s3://some-bucket/key/to/the/object").unwrap(),
        0,
        1_234_567,
        1_700_000_000_000,
        200_000_000,
    );
    serialize_and_deserialize(&split);
    serialize_and_deserialize(&split);
    assert_splits_equal(&split, &serialize_and_deserialize(&split));
}

#[test]
fn repeated_serialization_caches() {
    let split = FileSourceSplit::with_hostnames(
        "random-id",
        Path::new("hdfs://namenode:14565/some/path/to/a/file").unwrap(),
        100_000_000,
        64_000_000,
        1_700_000_000_000,
        200_000_000,
        hosts(&["host1", "host2", "host3"]),
    );
    let serializer = FileSourceSplitSerializer::INSTANCE;
    let ser1 = serializer.serialize(&split).unwrap();
    let ser2 = serializer.serialize(&split).unwrap();
    assert_eq!(ser1, ser2);

    // The bytes of a deserialization are kept: non-canonical trailing bytes come back.
    let mut padded = ser1.clone();
    padded.extend_from_slice(&[1, 2, 3]);
    let deserialized = serializer.deserialize(1, &padded).unwrap();
    assert_eq!(serializer.serialize(&deserialized).unwrap(), padded);
    // A split updated with a position is a new split without that cache.
    let updated =
        deserialized.update_with_checkpointed_position(Some(CheckpointedPosition::new(1, 1)));
    assert_ne!(serializer.serialize(&updated).unwrap(), padded);
    // A clone carries the cache.
    assert_eq!(serializer.serialize(&deserialized.clone()).unwrap(), padded);
}

#[test]
fn the_serialized_layout_is_flinks() {
    let split = FileSourceSplit::with_reader_position(
        "id",
        Path::new("file:/a").unwrap(),
        1,
        2,
        3,
        4,
        hosts(&["h"]),
        Some(CheckpointedPosition::new(5, 6)),
    );
    let bytes = FileSourceSplitSerializer.serialize(&split).unwrap();
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    // The bytes of Flink's serializer (OpenJDK 25 DataOutputStream): writeUTF("id"), the
    // path, four longs, the hosts, the position.
    assert_eq!(
        hex,
        "0002696401010566696c650000ffffffff01032f6100000000000000000001000000000000000200000000000000030000000000000004000000010001680100000000000000050000000000000006"
    );
}

#[test]
fn an_unknown_split_version_is_refused() {
    let error = FileSourceSplitSerializer.deserialize(2, &[]).unwrap_err();
    assert_eq!(error.to_string(), "Unknown version: 2");
    assert_eq!(FileSourceSplitSerializer.version(), 1);
}

#[test]
fn a_truncated_split_is_an_end_of_file() {
    let split = FileSourceSplit::new("id", Path::new("file:/a").unwrap(), 1, 2, 3, 4);
    let bytes = FileSourceSplitSerializer.serialize(&split).unwrap();
    for cut in [0, 3, bytes.len() - 1] {
        let error = FileSourceSplitSerializer
            .deserialize(1, &bytes[..cut])
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof, "{cut}");
    }
}

// ---- FileSourceSplitStateTest ----

fn test_split(position: Option<CheckpointedPosition>) -> FileSourceSplit {
    FileSourceSplit::with_reader_position(
        "test-id",
        Path::new("file:/some/random/path").unwrap(),
        17,
        121,
        0,
        150,
        hosts(&["localhost"]),
        position,
    )
}

#[test]
fn test_round_trip_without_modification() {
    let split = test_split(None);
    let state = FileSourceSplitState::new(split.clone());
    assert_eq!(
        state.to_file_source_split().get_reader_position(),
        split.get_reader_position()
    );
    let positioned = test_split(Some(CheckpointedPosition::new(3, 4)));
    assert_eq!(
        FileSourceSplitState::new(positioned.clone())
            .to_file_source_split()
            .get_reader_position(),
        positioned.get_reader_position()
    );
}

#[test]
fn test_state_starts_with_split_values() {
    let state = FileSourceSplitState::new(test_split(Some(CheckpointedPosition::new(123, 456))));
    assert_eq!(state.get_offset(), 123);
    assert_eq!(state.get_records_to_skip_after_offset(), 456);
    let fresh = FileSourceSplitState::new(test_split(None));
    assert_eq!(fresh.get_offset(), CheckpointedPosition::NO_OFFSET);
    assert_eq!(fresh.get_records_to_skip_after_offset(), 0);
}

#[test]
fn test_new_split_takes_modified_offset_and_count() {
    let mut state = FileSourceSplitState::new(test_split(None));
    state.set_position(1234, 7566);
    assert_eq!(
        state.to_file_source_split().get_reader_position(),
        Some(CheckpointedPosition::new(1234, 7566))
    );
}

#[test]
fn the_state_setters_change_one_part_of_the_position() {
    let mut state = FileSourceSplitState::new(test_split(None));
    state.set_offset(9);
    assert_eq!(state.get_offset(), 9);
    assert_eq!(state.get_records_to_skip_after_offset(), 0);
    state.set_records_to_skip_after_offset(4);
    assert_eq!(state.get_records_to_skip_after_offset(), 4);
    state.set_checkpointed_position(CheckpointedPosition::new(70, 8));
    assert_eq!(
        (state.get_offset(), state.get_records_to_skip_after_offset()),
        (70, 8)
    );
}

#[test]
fn a_position_of_no_offset_and_zero_records_is_no_position() {
    let mut state = FileSourceSplitState::new(test_split(Some(CheckpointedPosition::new(5, 5))));
    state.set_position(CheckpointedPosition::NO_OFFSET, 0);
    assert_eq!(state.to_file_source_split().get_reader_position(), None);
    // No offset with records to skip is a position.
    state.set_position(CheckpointedPosition::NO_OFFSET, 3);
    assert_eq!(
        state.to_file_source_split().get_reader_position(),
        Some(CheckpointedPosition::new(
            CheckpointedPosition::NO_OFFSET,
            3
        ))
    );
}

// ---- PendingSplitsCheckpointSerializerTest ----

fn test_split1() -> FileSourceSplit {
    FileSourceSplit::with_hostnames(
        "random-id",
        Path::new("hdfs://namenode:14565/some/path/to/a/file").unwrap(),
        100_000_000,
        64_000_000,
        0,
        200_000_000,
        hosts(&["host1", "host2", "host3"]),
    )
}

fn test_split2() -> FileSourceSplit {
    FileSourceSplit::new(
        "some-id",
        Path::new("file:/some/path/to/a/file").unwrap(),
        0,
        0,
        0,
        0,
    )
}

fn test_split3() -> FileSourceSplit {
    FileSourceSplit::new(
        "an-id",
        Path::new("s3://some-bucket/key/to/the/object").unwrap(),
        0,
        1_234_567,
        0,
        1_234_567,
    )
}

fn checkpoint_serializer() -> PendingSplitsCheckpointSerializer<FileSourceSplit> {
    PendingSplitsCheckpointSerializer::new(Arc::new(FileSourceSplitSerializer))
}

fn checkpoint_round_trip(
    checkpoint: &PendingSplitsCheckpoint<FileSourceSplit>,
) -> PendingSplitsCheckpoint<FileSourceSplit> {
    let serializer = checkpoint_serializer();
    let bytes =
        SimpleVersionedSerialization::write_version_and_serialize(&serializer, checkpoint).unwrap();
    SimpleVersionedSerialization::read_version_and_deserialize(&serializer, &bytes).unwrap()
}

fn assert_checkpoints_equal(
    expected: &PendingSplitsCheckpoint<FileSourceSplit>,
    actual: &PendingSplitsCheckpoint<FileSourceSplit>,
) {
    assert_eq!(actual.get_splits().len(), expected.get_splits().len());
    for (expected, actual) in expected.get_splits().iter().zip(actual.get_splits()) {
        assert_splits_equal(expected, actual);
    }
    assert_eq!(
        actual.get_already_processed_paths(),
        expected.get_already_processed_paths()
    );
}

#[test]
fn serialize_empty_checkpoint() {
    let checkpoint = PendingSplitsCheckpoint::<FileSourceSplit>::from_collection_snapshot(&[]);
    assert_checkpoints_equal(&checkpoint, &checkpoint_round_trip(&checkpoint));
}

#[test]
fn serialize_some_splits() {
    let checkpoint = PendingSplitsCheckpoint::from_collection_snapshot(&[
        test_split1(),
        test_split2(),
        test_split3(),
    ]);
    assert_checkpoints_equal(&checkpoint, &checkpoint_round_trip(&checkpoint));
}

#[test]
fn serialize_splits_and_processed_paths() {
    let checkpoint = PendingSplitsCheckpoint::from_collection_snapshot_with_paths(
        &[test_split1(), test_split2(), test_split3()],
        &[
            Path::new("file:/some/path").unwrap(),
            Path::new("s3://bucket/key/and/path").unwrap(),
            Path::new("hdfs://namenode:12345/path").unwrap(),
        ],
    );
    assert_checkpoints_equal(&checkpoint, &checkpoint_round_trip(&checkpoint));
}

#[test]
fn checkpoint_repeated_serialization() {
    let checkpoint =
        PendingSplitsCheckpoint::from_collection_snapshot(&[test_split3(), test_split1()]);
    checkpoint_round_trip(&checkpoint);
    checkpoint_round_trip(&checkpoint);
    assert_checkpoints_equal(&checkpoint, &checkpoint_round_trip(&checkpoint));
}

#[test]
fn checkpoint_repeated_serialization_caches() {
    let checkpoint = PendingSplitsCheckpoint::from_collection_snapshot(&[test_split2()]);
    let ser1 = checkpoint_serializer().serialize(&checkpoint).unwrap();
    let ser2 = checkpoint_serializer().serialize(&checkpoint).unwrap();
    assert_eq!(ser1, ser2);

    // Bytes with a non-canonical split (trailing padding inside it) deserialize into a
    // checkpoint whose own serialization is exactly those bytes only if it is cached.
    let serialized_split = FileSourceSplitSerializer.serialize(&test_split2()).unwrap();
    let mut padded_split = serialized_split.clone();
    padded_split.push(0);
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0xDEAD_BEEF_u32.to_le_bytes());
    bytes.extend_from_slice(&1_i32.to_le_bytes());
    bytes.extend_from_slice(&1_i32.to_le_bytes());
    bytes.extend_from_slice(&0_i32.to_le_bytes());
    bytes.extend_from_slice(&(padded_split.len() as i32).to_le_bytes());
    bytes.extend_from_slice(&padded_split);
    let restored = checkpoint_serializer().deserialize(1, &bytes).unwrap();
    assert_eq!(restored.get_splits().len(), 1);
    // The restored split keeps its serialized form, which the checkpoint serializer writes
    // again as it was read.
    assert_eq!(checkpoint_serializer().serialize(&restored).unwrap(), bytes);
}

#[test]
fn the_checkpoint_layout_is_flinks_little_endian_one() {
    let checkpoint = PendingSplitsCheckpoint::from_collection_snapshot_with_paths(
        &[],
        &[Path::new("file:/a").unwrap()],
    );
    let bytes = checkpoint_serializer().serialize(&checkpoint).unwrap();
    let mut expected = Vec::new();
    expected.extend_from_slice(&[0xEF, 0xBE, 0xAD, 0xDE]); // magic number
    expected.extend_from_slice(&[1, 0, 0, 0]); // version of the split serializer
    expected.extend_from_slice(&[0, 0, 0, 0]); // no splits
    expected.extend_from_slice(&[1, 0, 0, 0]); // one path
    expected.extend_from_slice(&[7, 0, 0, 0]); // its length
    expected.extend_from_slice(b"file:/a");
    assert_eq!(bytes, expected);
}

#[test]
fn a_checkpoint_with_a_wrong_magic_number_is_refused() {
    let mut bytes = checkpoint_serializer()
        .serialize(&PendingSplitsCheckpoint::<FileSourceSplit>::from_collection_snapshot(&[]))
        .unwrap();
    bytes[0] = 0;
    let error = checkpoint_serializer().deserialize(1, &bytes).unwrap_err();
    assert_eq!(
        error.to_string(),
        "Invalid magic number for PendingSplitsCheckpoint. Expected: DEADBEEF , found DEADBE00"
    );
    let error = checkpoint_serializer().deserialize(2, &bytes).unwrap_err();
    assert_eq!(error.to_string(), "Unknown version: 2");
    assert_eq!(
        <PendingSplitsCheckpointSerializer<FileSourceSplit> as SimpleVersionedSerializer<
            PendingSplitsCheckpoint<FileSourceSplit>,
        >>::version(&checkpoint_serializer()),
        1
    );
}

#[test]
fn a_truncated_checkpoint_is_an_end_of_file() {
    let checkpoint = PendingSplitsCheckpoint::from_collection_snapshot_with_paths(
        &[test_split2()],
        &[Path::new("file:/a").unwrap()],
    );
    let bytes = checkpoint_serializer().serialize(&checkpoint).unwrap();
    for cut in [0, 3, 12, bytes.len() - 1] {
        let error = checkpoint_serializer()
            .deserialize(1, &bytes[..cut])
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof, "{cut}");
    }
}

#[test]
fn a_checkpoint_prints_its_splits_and_paths() {
    let checkpoint = PendingSplitsCheckpoint::from_collection_snapshot_with_paths(
        &[test_split2()],
        &[Path::new("file:/a").unwrap()],
    );
    assert_eq!(
        checkpoint.to_string(),
        "PendingSplitsCheckpoint:\n\t\t Pending Splits: [FileSourceSplit: file:/some/path/to/a/file [0, 0) (no host info) ID=some-id position=null]\n\t\t Processed Paths: [file:/a]\n"
    );
}

#[test]
fn splits_compare_by_value_ignoring_the_serialization_cache() {
    let split = test_split1();
    let mut padded = FileSourceSplitSerializer.serialize(&split).unwrap();
    // The same split, deserialized from bytes that stay cached on it.
    let cached = FileSourceSplitSerializer.deserialize(1, &padded).unwrap();
    padded.clear();
    assert_eq!(split, cached);
    assert_eq!(split, split.clone());
    assert_ne!(split, test_split2());
    assert_ne!(
        split,
        split.update_with_checkpointed_position(Some(CheckpointedPosition::new(1, 1)))
    );
    let other_host = FileSourceSplit::with_hostnames(
        "random-id",
        split.path().clone(),
        split.offset(),
        split.length(),
        split.file_modification_time(),
        split.file_size(),
        hosts(&["host1", "host2"]),
    );
    assert_ne!(split, other_host);
}
