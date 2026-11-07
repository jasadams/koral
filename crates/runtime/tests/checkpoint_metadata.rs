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
// Modified for Koral from flink-runtime checkpoint/metadata/
// MetadataV3SerializerTest.java, MetadataV2V3SerializerBaseTest.java,
// MetadataV4SerializerTest.java, MetadataSerializerEntryPointsTest.java and
// checkpoint/CheckpointsTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Every @Test in those five classes, mapped to an existing test below or a
// justified skip:
//
// MetadataV3SerializerTest:
// - testCheckpointWithNoState -> golden_bytes_pin_format_v1_without_properties
//   (which also pins the header this upstream test does not cover).
// - testCheckpointWithOnlyMasterState: skipped; master states are deferred,
//   and a nonzero count is rejected (master_state_count_is_rejected_when_nonzero).
// - testCheckpointWithOnlyTaskStateForCheckpoint ->
//   round_trips_through_a_byte_stream_state_handle,
//   round_trips_a_mix_of_finished_and_running_subtasks.
// - testCheckpointWithOnlyTaskStateForSavepoint: skipped; this differs from
//   the Checkpoint variant only by passing a base path so the random task
//   states it generates may include relative handles. That is covered
//   directly, not via the same randomized generator, by
//   round_trips_through_a_relative_file_state_handle_that_keeps_its_relative_encoding.
// - testCheckpointWithMasterAndTaskStateForCheckpoint,
//   testCheckpointWithMasterAndTaskStateForSavepoint: skipped; master
//   states are deferred (same reason as testCheckpointWithOnlyMasterState);
//   the task-state half is already covered by the testCheckpointWithOnlyTaskState* mapping.
// - testCheckpointWithFinishedTasksForCheckpoint ->
//   round_trips_a_mix_of_finished_and_running_subtasks,
//   round_trips_a_fully_finished_operator_state.
// - testCheckpointWithFinishedTasksForSavepoint: skipped; same reason as
//   testCheckpointWithOnlyTaskStateForSavepoint (the savepoint-only
//   randomized relative-handle generation is not reproduced test-for-test).
// - testSerializeKeyGroupsStateHandle, testSerializeIncrementalChangelogStateBackendHandle,
//   testSerializeFullChangelogStateBackendHandle: skipped; keyed and
//   changelog state are deferred, and reading their type codes is rejected
//   (a_nonzero_managed_keyed_state_type_is_rejected,
//   a_nonzero_raw_keyed_state_type_is_rejected,
//   operator_state_handle_rejects_an_unknown_type_and_an_unknown_distribution_mode).
//
// MetadataV2V3SerializerBaseTest (own-vs-foreign relative-handle encoding):
// - testForeignRelativeSharedStateRoundTripsAsAbsolute ->
//   a_relative_file_state_handle_outside_the_exclusive_dir_falls_back_to_absolute
//   (the upstream case wraps the handle in keyed shared state, which is
//   deferred; the own-vs-foreign decision itself is tested directly on a
//   plain RelativeFileStateHandle, and the tag byte is asserted).
// - testOwnRelativeStateRoundTripsAsRelativeAndIsRelocatable ->
//   round_trips_through_a_relative_file_state_handle_that_keeps_its_relative_encoding
//   (relocation across directories is the same mechanism as resolving the
//   same written bytes against a different `exclusive_dir` at read time).
// - testMixedOwnAndForeignRelativeSharedState: skipped; this exercises a
//   mix of own/foreign handles inside one keyed shared-state list (keyed
//   state is deferred); the own-vs-foreign decision per handle is already
//   covered independently by the two mappings above.
// - testNullExclusiveDirKeepsRelativeEncoding ->
//   null_exclusive_dir_keeps_relative_encoding_unconditionally.
// - testForeignRelativeHandleOnObjectStoreIsWrittenAbsolute,
//   testOwnRelativeHandleOnObjectStoreStaysRelative: skipped; object-store
//   schemes (s3, abfss) have no handle or filesystem implementation in
//   this port; the own-vs-foreign decision itself (not the scheme) is
//   covered by the two local-filesystem mappings above.
// - testForeignRelativeStateInsideChangelogHandleRoundTripsAsAbsolute:
//   skipped; changelog state is deferred (same reason as
//   testSerializeFullChangelogStateBackendHandle above).
//
// MetadataV4SerializerTest:
// - testSerializeProperties: skipped; V4's own properties encoding is Java
//   object serialization, which this port's deviations table rejects in
//   favor of an explicit, non-Java-serialized encoding; that encoding is
//   pinned by golden_bytes_pin_format_v1_with_properties and
//   every_checkpoint_type_round_trips instead.
//
// MetadataSerializerEntryPointsTest:
// - testNonNullExclusiveDirReachesEncoderAndChangesForeignHandleBytes,
//   testDeserializeOnlyVersionsRejectSerialization: skipped; both test a
//   multi-version serializer registry (V1-V6) sharing one entry point.
//   This port has a single format version, so there is no registry to
//   multiplex and no deserialize-only version exists. The byte-change
//   assertion the first test makes is independently covered by
//   a_relative_file_state_handle_outside_the_exclusive_dir_falls_back_to_absolute
//   asserting the tag byte directly.
//
// CheckpointsTest:
// - testVersion3Compatibility -> golden_bytes_pin_format_v1_without_properties.
//
// Hostile/corrupt-input cases are not individually named upstream, which
// does not test hostile input the way this port must; see
// a_declared_byte_stream_length_far_larger_than_the_real_buffer_is_rejected_not_aborted
// and every_truncation_of_a_full_metadata_file_is_rejected_cleanly below.

use koral_runtime::checkpoint::{
    CheckpointMetadata, CheckpointProperties, CheckpointType, DeserializationContext,
    HEADER_MAGIC_NUMBER, METADATA_FORMAT_VERSION, OperatorState, OperatorSubtaskState,
    load_checkpoint_metadata, resolve_checkpoint_exclusive_dir, store_checkpoint_metadata,
};
use koral_runtime::core::fs::StdFileSystem;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::state::{
    ByteStreamStateHandle, FileStateHandle, OperatorStateDistributionMode, OperatorStateMetaInfo,
    OperatorStatePartitions, OperatorStreamStateHandle, RelativeFileStateHandle, StreamStateHandle,
};
use std::sync::Arc;

fn file_system() -> Arc<dyn koral_runtime::core::fs::LocalFileSystem> {
    Arc::new(StdFileSystem)
}

fn context(exclusive_dir: Option<std::path::PathBuf>) -> DeserializationContext {
    DeserializationContext::new(file_system(), exclusive_dir)
}

fn handle_bytes(handle: &Arc<dyn StreamStateHandle>) -> Vec<u8> {
    let mut input = handle.open_input_stream().unwrap();
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(&mut input, &mut bytes).unwrap();
    bytes
}

#[test]
fn golden_bytes_pin_the_format_without_properties() {
    let metadata = CheckpointMetadata::new(5, Vec::new());
    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();

    let mut expected = Vec::new();
    expected.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    expected.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    expected.extend_from_slice(&5i64.to_be_bytes()); // checkpoint id
    expected.extend_from_slice(&0i32.to_be_bytes()); // master state count
    expected.extend_from_slice(&0i32.to_be_bytes()); // operator state count
    expected.push(0); // properties presence
    assert_eq!(written, expected);
    // Pinned as byte literals, not just through the constants both sides share:
    // Flink's `Checkpoints.HEADER_MAGIC_NUMBER` (0x4960672d) and
    // `MetadataV3Serializer.VERSION` (3), so a change to either constant is caught
    // here even though every other assertion in this file goes through the same
    // constants on both sides.
    assert_eq!(&written[0..4], &[0x49, 0x60, 0x67, 0x2d]);
    assert_eq!(&written[4..8], &[0, 0, 0, 3]);

    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    assert_eq!(loaded.checkpoint_id(), 5);
    assert!(loaded.operator_states().is_empty());
    assert!(loaded.checkpoint_properties().is_none());
}

#[test]
fn golden_bytes_pin_the_format_with_properties() {
    let properties = CheckpointProperties::new(
        true,
        CheckpointType::CHECKPOINT,
        true,
        false,
        true,
        false,
        true,
        false,
    );
    let metadata = CheckpointMetadata::new(5, Vec::new()).with_properties(properties);
    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();

    let mut expected = Vec::new();
    expected.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    expected.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    expected.extend_from_slice(&5i64.to_be_bytes());
    expected.extend_from_slice(&0i32.to_be_bytes());
    expected.extend_from_slice(&0i32.to_be_bytes());
    expected.extend_from_slice(&[
        1, // properties presence
        1, // forced
        0, // checkpoint type: CHECKPOINT
        1, // discard on subsumed
        0, // discard on finished
        1, // discard on cancelled
        0, // discard on failed
        1, // discard on suspended
        0, // unclaimed
    ]);
    assert_eq!(written, expected);

    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    let restored = loaded.checkpoint_properties().unwrap();
    assert!(restored.force_checkpoint());
    assert_eq!(restored.checkpoint_type(), CheckpointType::CHECKPOINT);
    assert!(restored.discard_on_subsumed());
    assert!(!restored.discard_on_job_finished());
    assert!(restored.discard_on_job_cancelled());
    assert!(!restored.discard_on_job_failed());
    assert!(restored.discard_on_job_suspended());
    assert!(!restored.is_unclaimed());
}

#[test]
fn every_checkpoint_type_round_trips() {
    for checkpoint_type in [
        CheckpointType::CHECKPOINT,
        CheckpointType::FULL_CHECKPOINT,
        CheckpointType::SAVEPOINT,
    ] {
        let properties = CheckpointProperties::new(
            false,
            checkpoint_type,
            false,
            false,
            false,
            false,
            false,
            false,
        );
        let metadata = CheckpointMetadata::new(1, Vec::new()).with_properties(properties);
        let mut written = Vec::new();
        store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
        let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
        assert_eq!(
            loaded.checkpoint_properties().unwrap().checkpoint_type(),
            checkpoint_type
        );
    }
}

#[test]
fn an_unknown_checkpoint_type_ordinal_is_rejected() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&[1, 0, 9]); // properties present, not forced, unknown type 9
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error.to_string().contains("unknown checkpoint type 9"),
        "unexpected error: {error}"
    );
}

/// Flink throws `IOException("invalid number of master states: N")` for a negative
/// master-state count.
#[test]
fn a_negative_master_state_count_is_rejected() {
    let mut written = Vec::new();
    store_checkpoint_metadata(&CheckpointMetadata::new(7, Vec::new()), &mut written, None).unwrap();
    // header (8) + checkpoint id (8), then the master state count.
    written[16..20].copy_from_slice(&(-3i32).to_be_bytes());
    let error = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid number of master states: -3");
}

#[test]
fn master_state_count_is_rejected_when_nonzero() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes()); // master state count: 1 (unsupported)
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("master states are not supported"),
        "unexpected error: {error}"
    );
}

#[test]
fn an_unexpected_magic_number_or_version_is_rejected() {
    let mut wrong_magic = Vec::new();
    wrong_magic.extend_from_slice(&0u32.to_be_bytes());
    let error = load_checkpoint_metadata(&mut wrong_magic.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("Unexpected magic number. This can have multiple reasons: "),
        "unexpected error: {error}"
    );

    let mut wrong_version = Vec::new();
    wrong_version.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    wrong_version.extend_from_slice(&2u32.to_be_bytes());
    let error =
        load_checkpoint_metadata(&mut wrong_version.as_slice(), &context(None)).unwrap_err();
    assert_eq!(
        error.to_string(),
        "Checkpoint metadata version 2 is known to Flink but not read by this port; only version 3 is supported"
    );

    let mut unknown_version = Vec::new();
    unknown_version.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    unknown_version.extend_from_slice(&9u32.to_be_bytes());
    let error =
        load_checkpoint_metadata(&mut unknown_version.as_slice(), &context(None)).unwrap_err();
    assert_eq!(
        error.to_string(),
        "Unrecognized checkpoint version number: 9"
    );
}

#[test]
fn a_negative_checkpoint_id_is_rejected() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&(-1i64).to_be_bytes());
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error.to_string().contains("invalid checkpoint ID: -1"),
        "unexpected error: {error}"
    );
}

fn operator_state_with_byte_handle(
    operator_id: OperatorId,
    parallelism: usize,
    max_parallelism: i32,
    coordinator_bytes: Option<Vec<u8>>,
    subtask_bytes: &[(usize, Vec<u8>)],
) -> OperatorState {
    let mut state = OperatorState::new(operator_id, parallelism, max_parallelism);
    if let Some(bytes) = coordinator_bytes {
        state
            .set_coordinator_state(Some(Arc::new(ByteStreamStateHandle::new("coord", bytes))))
            .unwrap();
    }
    for (index, bytes) in subtask_bytes {
        let handle = Arc::new(OperatorStreamStateHandle::new(
            OperatorStatePartitions::new(),
            Arc::new(ByteStreamStateHandle::new("test", bytes.clone())),
        ));
        state
            .put_state(*index, OperatorSubtaskState::new(Some(handle)))
            .unwrap();
    }
    state
}

#[test]
fn round_trips_through_a_byte_stream_state_handle() {
    let operator_id = OperatorId::new(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10);
    let state = operator_state_with_byte_handle(
        operator_id,
        2,
        128,
        Some(vec![9, 9, 9]),
        &[(0, vec![1, 2, 3]), (1, vec![4, 5])],
    );
    let metadata = CheckpointMetadata::new(7, vec![state]);

    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();

    assert_eq!(loaded.operator_states().len(), 1);
    let restored = &loaded.operator_states()[0];
    assert_eq!(restored.operator_id(), operator_id);
    assert_eq!(restored.parallelism(), 2);
    assert_eq!(restored.max_parallelism(), 128);
    assert_eq!(
        handle_bytes(
            &(Arc::clone(restored.coordinator_state().unwrap()) as Arc<dyn StreamStateHandle>)
        ),
        vec![9, 9, 9]
    );
    for (index, expected) in [(0usize, vec![1, 2, 3]), (1, vec![4, 5])] {
        let subtask = restored.state(index).unwrap();
        let handle = subtask.managed_operator_state().unwrap();
        assert_eq!(handle_bytes(handle.delegate_state_handle()), expected);
    }
}

#[test]
fn round_trips_a_coordinator_state_handle() {
    let state = operator_state_with_byte_handle(
        OperatorId::new(1),
        1,
        1,
        Some(b"coordinator payload".to_vec()),
        &[],
    );
    let metadata = CheckpointMetadata::new(1, vec![state]);
    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    let restored = &loaded.operator_states()[0];
    let coordinator = restored.coordinator_state().unwrap();
    assert_eq!(coordinator.data(), b"coordinator payload");
}

/// A coordinator state whose handle carries `name`, as stored by the format.
fn metadata_with_coordinator_handle_name(name: &str) -> CheckpointMetadata {
    let mut state = OperatorState::new(OperatorId::new(1), 1, 1);
    state
        .set_coordinator_state(Some(Arc::new(ByteStreamStateHandle::new(name, vec![7]))))
        .unwrap();
    CheckpointMetadata::new(1, vec![state])
}

/// Strings are Java's modified UTF-8 (`DataOutputStream.writeUTF`): NUL is two bytes
/// and a supplementary character is a six-byte surrogate pair.
#[test]
fn strings_are_written_as_java_modified_utf8() {
    let name = "a\u{0}\u{1F600}";
    let mut written = Vec::new();
    store_checkpoint_metadata(
        &metadata_with_coordinator_handle_name(name),
        &mut written,
        None,
    )
    .unwrap();
    let encoded: [u8; 11] = [
        0x00, 0x09, 0x61, 0xC0, 0x80, 0xED, 0xA0, 0xBD, 0xED, 0xB8, 0x80,
    ];
    assert!(
        written
            .windows(encoded.len())
            .any(|window| window == encoded),
        "{written:02x?}"
    );
    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    assert_eq!(
        loaded.operator_states()[0]
            .coordinator_state()
            .unwrap()
            .handle_name(),
        name
    );
}

/// Four-byte standard UTF-8 sequences are malformed in modified UTF-8, as `readUTF`
/// reports them.
#[test]
fn standard_four_byte_utf8_is_rejected_when_reading_a_string() {
    let mut written = Vec::new();
    store_checkpoint_metadata(
        &metadata_with_coordinator_handle_name("a\u{1F600}"),
        &mut written,
        None,
    )
    .unwrap();
    let pair = [0xED, 0xA0, 0xBD, 0xED, 0xB8, 0x80];
    let at = written
        .windows(pair.len())
        .position(|window| window == pair)
        .expect("the surrogate pair is present");
    let mut patched = written[..at - 3].to_vec();
    patched.extend_from_slice(&5u16.to_be_bytes());
    patched.push(0x61);
    patched.extend_from_slice(&[0xF0, 0x9F, 0x98, 0x80]);
    patched.extend_from_slice(&written[at + pair.len()..]);
    let error = load_checkpoint_metadata(&mut patched.as_slice(), &context(None)).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "malformed input around byte 1");
}

/// Loads a metadata file whose coordinator-state handle name is the given raw bytes,
/// and returns the error.
fn load_error_with_raw_name(raw: &[u8]) -> std::io::Error {
    let mut written = Vec::new();
    store_checkpoint_metadata(
        &metadata_with_coordinator_handle_name("zq"),
        &mut written,
        None,
    )
    .unwrap();
    let marker = [0x00, 0x02, b'z', b'q'];
    let at = written
        .windows(marker.len())
        .position(|window| window == marker)
        .expect("the name is present");
    let mut patched = written[..at].to_vec();
    patched.extend_from_slice(&(raw.len() as u16).to_be_bytes());
    patched.extend_from_slice(raw);
    patched.extend_from_slice(&written[at + marker.len()..]);
    load_checkpoint_metadata(&mut patched.as_slice(), &context(None)).unwrap_err()
}

/// `readUTF` reports malformed input with `UTFDataFormatException` texts: the position
/// is the decoder's byte count after it consumed the lead byte (and, for a two- or
/// three-byte sequence, the bytes it examined).
#[test]
fn malformed_modified_utf8_is_reported_with_read_utf_texts() {
    let cases: [(&[u8], &str); 7] = [
        // A two-byte lead whose continuation byte is not 10xxxxxx: count is 0 + 2.
        (&[0xC3, 0x28], "malformed input around byte 2"),
        // The same after one plain byte: count is 1 + 2.
        (&[b'a', 0xC3, 0x28], "malformed input around byte 3"),
        // A three-byte lead with a bad third byte: count is 0 + 3, reported as count - 1.
        (&[0xE2, 0x82, 0x28], "malformed input around byte 2"),
        // A three-byte lead with a bad second byte.
        (&[0xE2, 0x28, 0xA1], "malformed input around byte 2"),
        // A lead byte of 10xxxxxx or 1111xxxx: the position is the lead's own index.
        (&[b'a', 0x80], "malformed input around byte 1"),
        (&[0xF0, 0x9F, 0x98, 0x80], "malformed input around byte 0"),
        // A sequence cut off by the end of the string.
        (
            &[b'a', 0xE2, 0x82],
            "malformed input: partial character at end",
        ),
    ];
    for (raw, message) in cases {
        let error = load_error_with_raw_name(raw);
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{raw:02x?}");
        assert_eq!(error.to_string(), message, "{raw:02x?}");
    }
    let partial_two = load_error_with_raw_name(&[0xC3]);
    assert_eq!(
        partial_two.to_string(),
        "malformed input: partial character at end"
    );
}

/// `writeUTF` counts the modified encoding: NUL takes two bytes, so this string is
/// too long though its standard UTF-8 form fits.
#[test]
fn a_string_too_long_in_modified_utf8_is_rejected_when_writing() {
    let name = "\u{0}".repeat(40_000);
    let mut written = Vec::new();
    let error = store_checkpoint_metadata(
        &metadata_with_coordinator_handle_name(&name),
        &mut written,
        None,
    )
    .unwrap_err();
    assert!(error.to_string().contains("too long"), "{error}");
}

#[test]
fn coordinator_state_rejects_a_non_byte_stream_handle_type() {
    let operator_id = OperatorId::new(1);
    let mut body = Vec::new();
    body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes()); // parallelism
    body.extend_from_slice(&1i32.to_be_bytes()); // max parallelism
    body.push(2); // coordinator state type: FILE_STREAM_STATE_HANDLE, not supported here

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes()); // master state count
    bytes.extend_from_slice(&1i32.to_be_bytes()); // operator state count
    bytes.extend_from_slice(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("expected a byte stream state handle for coordinator state"),
        "unexpected error: {error}"
    );
}

#[test]
fn round_trips_a_fully_finished_operator_state() {
    let state = OperatorState::new_fully_finished(OperatorId::new(3), 4, 16);
    let metadata = CheckpointMetadata::new(2, vec![state]);
    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    let restored = &loaded.operator_states()[0];
    assert!(restored.is_fully_finished());
    assert_eq!(restored.parallelism(), 4);
    assert_eq!(restored.max_parallelism(), 16);
}

#[test]
fn a_fully_finished_operator_state_with_coordinator_state_is_rejected() {
    let operator_id = OperatorId::new(1);
    let mut body = Vec::new();
    body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes());
    body.push(1); // BYTE_STREAM_STATE_HANDLE
    body.extend_from_slice(&3u16.to_be_bytes());
    body.extend_from_slice(b"abc");
    body.extend_from_slice(&0i32.to_be_bytes()); // data length
    body.extend_from_slice(&(-1i32).to_be_bytes()); // fully finished marker

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes());
    bytes.extend_from_slice(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("a fully finished operator state has coordinator state"),
        "unexpected error: {error}"
    );
}

#[test]
fn round_trips_a_mix_of_finished_and_running_subtasks() {
    let mut state = OperatorState::new(OperatorId::new(9), 3, 8);
    state
        .put_state(0, OperatorSubtaskState::finished())
        .unwrap();
    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(ByteStreamStateHandle::new("test", vec![42])),
    ));
    state
        .put_state(1, OperatorSubtaskState::new(Some(handle)))
        .unwrap();
    // Subtask 2 is left unreported, matching Flink: only reported subtasks
    // are written.

    let metadata = CheckpointMetadata::new(4, vec![state]);
    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    let restored = &loaded.operator_states()[0];

    assert!(restored.state(0).unwrap().is_finished());
    assert!(!restored.state(0).unwrap().has_state());
    let running = restored.state(1).unwrap();
    assert!(!running.is_finished());
    assert_eq!(
        handle_bytes(
            running
                .managed_operator_state()
                .unwrap()
                .delegate_state_handle()
        ),
        vec![42]
    );
    assert!(restored.state(2).is_none());
}

#[test]
fn round_trips_through_an_operator_stream_state_handle() {
    let mut partitions = OperatorStatePartitions::new();
    partitions.insert(
        "alpha",
        OperatorStateMetaInfo::new(
            vec![10, 20, 30],
            OperatorStateDistributionMode::SplitDistribute,
        ),
    );
    let handle = Arc::new(OperatorStreamStateHandle::new(
        partitions,
        Arc::new(ByteStreamStateHandle::new("delegate", vec![1, 2, 3, 4])),
    ));
    let mut state = OperatorState::new(OperatorId::new(1), 1, 1);
    state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();
    let metadata = CheckpointMetadata::new(1, vec![state]);

    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    let restored_handle = loaded.operator_states()[0]
        .state(0)
        .unwrap()
        .managed_operator_state()
        .unwrap();
    let restored_meta = restored_handle
        .state_name_to_partition_offsets()
        .get("alpha")
        .unwrap();
    assert_eq!(restored_meta.offsets(), &[10, 20, 30]);
    assert_eq!(
        restored_meta.distribution_mode(),
        OperatorStateDistributionMode::SplitDistribute
    );
    assert_eq!(
        handle_bytes(restored_handle.delegate_state_handle()),
        vec![1, 2, 3, 4]
    );
}

#[test]
fn round_trips_through_a_file_state_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state-file");
    std::fs::write(&path, b"file contents").unwrap();

    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(FileStateHandle::new(
            file_system(),
            path.clone(),
            "file contents".len() as i64,
        )),
    ));
    let mut state = OperatorState::new(OperatorId::new(1), 1, 1);
    state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();
    let metadata = CheckpointMetadata::new(1, vec![state]);

    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    let restored_handle = loaded.operator_states()[0]
        .state(0)
        .unwrap()
        .managed_operator_state()
        .unwrap();
    assert_eq!(
        handle_bytes(restored_handle.delegate_state_handle()),
        b"file contents"
    );
}

/// The byte offset of a stream state handle's type tag, for a metadata
/// buffer with exactly one operator state (no coordinator state), one
/// running subtask, and a managed operator state handle with zero
/// partitions whose delegate is the handle under test. Derived from the
/// fixed-size fields that precede it: header (8) + checkpoint id (8) +
/// master state count (4) + operator state count (4) + operator id (16) +
/// parallelism (4) + max parallelism (4) + coordinator presence (1) +
/// subtask count (4) + subtask index (4) + managed operator state
/// presence (4) + operator state handle type (1) + partition count (4).
const SINGLE_SUBTASK_DELEGATE_TAG_OFFSET: usize =
    8 + 8 + 4 + 4 + 16 + 4 + 4 + 1 + 4 + 4 + 4 + 1 + 4;

#[test]
fn round_trips_through_a_relative_file_state_handle_that_keeps_its_relative_encoding() {
    let dir = tempfile::tempdir().unwrap();
    let exclusive_dir = dir.path().to_path_buf();
    let path = exclusive_dir.join("relative-state");
    std::fs::write(&path, b"relative contents").unwrap();

    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(RelativeFileStateHandle::new(
            file_system(),
            path.clone(),
            "relative-state".to_owned(),
            "relative contents".len() as i64,
        )),
    ));
    let mut state = OperatorState::new(OperatorId::new(1), 1, 1);
    state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();
    let metadata = CheckpointMetadata::new(1, vec![state]);

    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, Some(&exclusive_dir)).unwrap();
    assert_eq!(
        written[SINGLE_SUBTASK_DELEGATE_TAG_OFFSET], 6,
        "an own handle must be written with the RELATIVE_STREAM_STATE_HANDLE tag"
    );
    let loaded =
        load_checkpoint_metadata(&mut written.as_slice(), &context(Some(exclusive_dir))).unwrap();
    let restored_handle = loaded.operator_states()[0]
        .state(0)
        .unwrap()
        .managed_operator_state()
        .unwrap();
    assert_eq!(
        handle_bytes(restored_handle.delegate_state_handle()),
        b"relative contents"
    );
}

#[test]
fn a_relative_file_state_handle_outside_the_exclusive_dir_falls_back_to_absolute() {
    let real_dir = tempfile::tempdir().unwrap();
    let other_dir = tempfile::tempdir().unwrap();
    let path = real_dir.path().join("state");
    std::fs::write(&path, b"outside contents").unwrap();

    // The handle claims to be relative to `other_dir`, but its real file is
    // in `real_dir`: canKeepRelativeEncoding fails, so this must fall back
    // to an absolute encoding and still round-trip correctly without the
    // write-side exclusive dir at read time.
    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(RelativeFileStateHandle::new(
            file_system(),
            path.clone(),
            "state".to_owned(),
            "outside contents".len() as i64,
        )),
    ));
    let mut state = OperatorState::new(OperatorId::new(1), 1, 1);
    state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();
    let metadata = CheckpointMetadata::new(1, vec![state]);

    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, Some(other_dir.path())).unwrap();
    assert_eq!(
        written[SINGLE_SUBTASK_DELEGATE_TAG_OFFSET], 2,
        "a foreign handle must fall back to the FILE_STREAM_STATE_HANDLE tag, not stay relative"
    );
    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    let restored_handle = loaded.operator_states()[0]
        .state(0)
        .unwrap()
        .managed_operator_state()
        .unwrap();
    assert_eq!(
        handle_bytes(restored_handle.delegate_state_handle()),
        b"outside contents"
    );
}

/// Flink `MetadataV2V3SerializerBaseTest.testNullExclusiveDirKeepsRelativeEncoding`:
/// without a known exclusive directory at write time, the relative
/// encoding is kept unconditionally, even for a handle whose real file is
/// nowhere near the directory it is later read back against.
#[test]
fn null_exclusive_dir_keeps_relative_encoding_unconditionally() {
    let real_dir = tempfile::tempdir().unwrap();
    let read_dir = tempfile::tempdir().unwrap();
    let path = real_dir.path().join("state");
    std::fs::write(&path, b"contents").unwrap();

    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(RelativeFileStateHandle::new(
            file_system(),
            path,
            "state".to_owned(),
            "contents".len() as i64,
        )),
    ));
    let mut state = OperatorState::new(OperatorId::new(1), 1, 1);
    state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();
    let metadata = CheckpointMetadata::new(1, vec![state]);

    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
    assert_eq!(
        written[SINGLE_SUBTASK_DELEGATE_TAG_OFFSET], 6,
        "with no exclusive dir at write time, every relative handle stays relative"
    );

    // Read back against a directory that has nothing to do with the real
    // file: relative encoding resolves against whatever directory it is
    // read from, so this must still succeed and name a (nonexistent) file
    // under `read_dir`, not under `real_dir`.
    let loaded = load_checkpoint_metadata(
        &mut written.as_slice(),
        &context(Some(read_dir.path().to_path_buf())),
    )
    .unwrap();
    let restored_handle = loaded.operator_states()[0]
        .state(0)
        .unwrap()
        .managed_operator_state()
        .unwrap()
        .delegate_state_handle();
    let restored_relative = restored_handle
        .as_any()
        .downcast_ref::<RelativeFileStateHandle>()
        .unwrap();
    assert_eq!(restored_relative.file_path(), read_dir.path().join("state"));
}

#[test]
fn a_relative_file_state_handle_without_a_context_directory_is_rejected() {
    let mut relative_handle = Vec::new();
    relative_handle.push(6); // RELATIVE_STREAM_STATE_HANDLE
    relative_handle.extend_from_slice(&3u16.to_be_bytes());
    relative_handle.extend_from_slice(b"abc");
    relative_handle.extend_from_slice(&5i64.to_be_bytes());

    let operator_id = OperatorId::new(1);
    let mut op_body = Vec::new();
    op_body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    op_body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    op_body.extend_from_slice(&1i32.to_be_bytes());
    op_body.extend_from_slice(&1i32.to_be_bytes());
    op_body.push(0); // no coordinator state
    op_body.extend_from_slice(&1i32.to_be_bytes()); // one subtask state
    op_body.extend_from_slice(&0i32.to_be_bytes()); // subtask index 0, running
    op_body.extend_from_slice(&1i32.to_be_bytes()); // managed operator state present
    op_body.push(4); // PARTITIONABLE_OPERATOR_STATE_HANDLE
    op_body.extend_from_slice(&0i32.to_be_bytes()); // zero partitions
    op_body.extend_from_slice(&relative_handle); // the relative handle as the delegate
    op_body.extend_from_slice(&0i32.to_be_bytes()); // raw operator state
    op_body.push(0); // managed keyed state
    op_body.push(0); // raw keyed state
    op_body.extend_from_slice(&0i32.to_be_bytes()); // input channel state
    op_body.extend_from_slice(&0i32.to_be_bytes()); // result subpartition state

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes());
    bytes.extend_from_slice(&op_body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("without an exclusive checkpoint directory"),
        "unexpected error: {error}"
    );
}

#[test]
fn stream_state_handle_rejects_an_unknown_type() {
    let operator_id = OperatorId::new(1);
    let mut body = Vec::new();
    body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes());
    body.push(99); // unknown coordinator state handle type

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes());
    bytes.extend_from_slice(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("expected a byte stream state handle for coordinator state, found type 99"),
        "unexpected error: {error}"
    );
}

#[test]
fn operator_state_handle_rejects_an_unknown_type_and_an_unknown_distribution_mode() {
    let operator_id = OperatorId::new(1);
    let header = |suffix: &[u8]| {
        let mut op_body = Vec::new();
        op_body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
        op_body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
        op_body.extend_from_slice(&1i32.to_be_bytes());
        op_body.extend_from_slice(&1i32.to_be_bytes());
        op_body.push(0); // no coordinator state
        op_body.extend_from_slice(&1i32.to_be_bytes()); // one subtask state
        op_body.extend_from_slice(&0i32.to_be_bytes()); // subtask index 0, running
        op_body.extend_from_slice(&1i32.to_be_bytes()); // managed operator state present
        op_body.extend_from_slice(suffix);
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
        bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
        bytes.extend_from_slice(&1i64.to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes.extend_from_slice(&1i32.to_be_bytes());
        bytes.extend_from_slice(&op_body);
        bytes
    };

    let unknown_type = header(&[17]); // SEGMENT_PARTITIONABLE_OPERATOR_STATE_HANDLE: file merging
    let error = load_checkpoint_metadata(&mut unknown_type.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported operator state handle type 17"),
        "unexpected error: {error}"
    );

    let mut unknown_mode_suffix = vec![4]; // PARTITIONABLE_OPERATOR_STATE_HANDLE
    unknown_mode_suffix.extend_from_slice(&1i32.to_be_bytes()); // one partition
    unknown_mode_suffix.extend_from_slice(&1u16.to_be_bytes());
    unknown_mode_suffix.push(b'a');
    unknown_mode_suffix.push(9); // unknown distribution mode
    let unknown_mode = header(&unknown_mode_suffix);
    let error = load_checkpoint_metadata(&mut unknown_mode.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unknown operator state distribution mode 9"),
        "unexpected error: {error}"
    );
}

#[test]
fn negative_parallelism_and_parallelism_exceeding_max_are_rejected() {
    let negative = {
        let operator_id = OperatorId::new(1);
        let mut body = Vec::new();
        body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
        body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes()); // parallelism
        body.extend_from_slice(&1i32.to_be_bytes());
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
        bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
        bytes.extend_from_slice(&1i64.to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes.extend_from_slice(&1i32.to_be_bytes());
        bytes.extend_from_slice(&body);
        bytes
    };
    let error = load_checkpoint_metadata(&mut negative.as_slice(), &context(None)).unwrap_err();
    assert!(
        error.to_string().contains("negative parallelism -1"),
        "unexpected error: {error}"
    );

    let exceeds_max = {
        let operator_id = OperatorId::new(1);
        let mut body = Vec::new();
        body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
        body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
        body.extend_from_slice(&5i32.to_be_bytes()); // parallelism
        body.extend_from_slice(&1i32.to_be_bytes()); // max parallelism
        body.push(0); // coordinator state: NULL_HANDLE, so a missing guard would reach OperatorState::new
        body.extend_from_slice(&0i32.to_be_bytes()); // zero subtask states
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
        bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
        bytes.extend_from_slice(&1i64.to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes.extend_from_slice(&1i32.to_be_bytes());
        bytes.extend_from_slice(&body);
        bytes
    };
    let error = load_checkpoint_metadata(&mut exceeds_max.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Parallelism 5 is not smaller or equal to max parallelism 1."),
        "unexpected error: {error}"
    );
}

#[test]
fn a_subtask_index_at_or_beyond_parallelism_is_rejected() {
    let operator_id = OperatorId::new(1);
    let mut body = Vec::new();
    body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes()); // parallelism
    body.extend_from_slice(&1i32.to_be_bytes()); // max parallelism
    body.push(0); // no coordinator state
    body.extend_from_slice(&1i32.to_be_bytes()); // one subtask state
    body.extend_from_slice(&1i32.to_be_bytes()); // subtask index 1, out of range for parallelism 1
    // A complete, empty subtask-state body, so a missing guard would reach
    // `OperatorState::put_state`.
    body.extend_from_slice(&0i32.to_be_bytes()); // managed operator state: absent
    body.extend_from_slice(&0i32.to_be_bytes()); // raw operator state: absent
    body.push(0); // managed keyed state
    body.push(0); // raw keyed state
    body.extend_from_slice(&0i32.to_be_bytes()); // input channel state
    body.extend_from_slice(&0i32.to_be_bytes()); // result subpartition state

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes());
    bytes.extend_from_slice(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("subtask index 1 exceeds parallelism 1"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_subtask_index_of_i32_min_does_not_overflow_while_decoding() {
    let operator_id = OperatorId::new(1);
    let mut body = Vec::new();
    body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes()); // parallelism
    body.extend_from_slice(&1i32.to_be_bytes()); // max parallelism
    body.push(0); // no coordinator state
    body.extend_from_slice(&1i32.to_be_bytes()); // one subtask state
    body.extend_from_slice(&i32::MIN.to_be_bytes()); // hostile signed index

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes());
    bytes.extend_from_slice(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("subtask index overflows while decoding"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_declared_byte_stream_length_far_larger_than_the_real_buffer_is_rejected_not_aborted() {
    let operator_id = OperatorId::new(1);
    let mut body = Vec::new();
    body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes());
    body.push(1); // BYTE_STREAM_STATE_HANDLE
    body.extend_from_slice(&4u16.to_be_bytes());
    body.extend_from_slice(b"name");
    body.extend_from_slice(&i32::MAX.to_be_bytes()); // declared length: ~2 GiB
    body.extend_from_slice(&[1, 2, 3]); // actual bytes available: 3

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes());
    bytes.extend_from_slice(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error.to_string().contains("not enough bytes"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_file_state_handle_size_below_negative_one_is_rejected() {
    let operator_id = OperatorId::new(1);
    let mut body = Vec::new();
    body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes());
    body.push(0); // no coordinator state
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&0i32.to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes()); // managed operator state present
    body.push(4); // PARTITIONABLE_OPERATOR_STATE_HANDLE
    body.extend_from_slice(&0i32.to_be_bytes()); // no partitions
    body.push(2); // FILE_STREAM_STATE_HANDLE
    body.extend_from_slice(&(-2i64).to_be_bytes()); // invalid size
    body.extend_from_slice(&4u16.to_be_bytes());
    body.extend_from_slice(b"/tmp"); // a real-looking path, so a missing guard would reach FileStateHandle::new

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes());
    bytes.extend_from_slice(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("invalid file state handle size -2"),
        "unexpected error: {error}"
    );
}

/// Builds a complete, loadable metadata buffer with exactly one operator and
/// one running subtask, whose subtask-state body is `subtask_body` verbatim.
/// Used to craft a subtask body where exactly one deferred-feature slot is
/// non-empty: every other slot is left in its accepted empty form, so no
/// earlier rejection masks the one under test.
fn metadata_with_one_subtask(subtask_body: &[u8]) -> Vec<u8> {
    let operator_id = OperatorId::new(1);
    let mut op_body = Vec::new();
    op_body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    op_body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    op_body.extend_from_slice(&1i32.to_be_bytes()); // parallelism
    op_body.extend_from_slice(&1i32.to_be_bytes()); // max parallelism
    op_body.push(0); // no coordinator state
    op_body.extend_from_slice(&1i32.to_be_bytes()); // one subtask state
    op_body.extend_from_slice(&0i32.to_be_bytes()); // subtask index 0, running
    op_body.extend_from_slice(subtask_body);

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes()); // master state count
    bytes.extend_from_slice(&1i32.to_be_bytes()); // operator state count
    bytes.extend_from_slice(&op_body);
    bytes.push(0); // no properties
    bytes
}

/// A subtask body with every deferred-feature slot in its accepted empty
/// form: no managed operator state, no raw operator state, no managed/raw
/// keyed state, no channel state. Every "one slot non-empty" test below
/// starts from this and overwrites exactly one slot, so a missing
/// rejection would otherwise load this subtask as empty and silently drop
/// whatever that slot actually carried.
fn empty_subtask_body() -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&0i32.to_be_bytes()); // managed operator state: absent
    body.extend_from_slice(&0i32.to_be_bytes()); // raw operator state: absent
    body.push(0); // managed keyed state: absent
    body.push(0); // raw keyed state: absent
    body.extend_from_slice(&0i32.to_be_bytes()); // input channel state: empty
    body.extend_from_slice(&0i32.to_be_bytes()); // result subpartition state: empty
    body
}

#[test]
fn a_nonzero_raw_operator_state_presence_is_rejected() {
    let mut body = empty_subtask_body();
    body[4..8].copy_from_slice(&1i32.to_be_bytes()); // raw operator state presence: 1
    let bytes = metadata_with_one_subtask(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("raw operator state is not supported"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_nonzero_managed_keyed_state_type_is_rejected() {
    let mut body = empty_subtask_body();
    body[8] = 1; // managed keyed state type: not NULL_HANDLE
    let bytes = metadata_with_one_subtask(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error.to_string().contains("keyed state is not supported"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_nonzero_raw_keyed_state_type_is_rejected() {
    let mut body = empty_subtask_body();
    body[9] = 1; // raw keyed state type: not NULL_HANDLE
    let bytes = metadata_with_one_subtask(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error.to_string().contains("keyed state is not supported"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_nonzero_input_channel_state_count_is_rejected() {
    let mut body = empty_subtask_body();
    body[10..14].copy_from_slice(&1i32.to_be_bytes()); // input channel state count: 1
    let bytes = metadata_with_one_subtask(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error.to_string().contains("channel state is not supported"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_nonzero_result_subpartition_state_count_is_rejected() {
    let mut body = empty_subtask_body();
    body[14..18].copy_from_slice(&1i32.to_be_bytes()); // result subpartition state count: 1
    let bytes = metadata_with_one_subtask(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error.to_string().contains("channel state is not supported"),
        "unexpected error: {error}"
    );
}

/// Flink reads `dis.readInt() != 0` as "present": any nonzero presence int means the
/// managed operator state follows.
#[test]
fn any_nonzero_managed_operator_state_presence_means_present() {
    let state =
        operator_state_with_byte_handle(OperatorId::new(1), 1, 1, None, &[(0, vec![1, 2, 3])]);
    let mut written = Vec::new();
    store_checkpoint_metadata(&CheckpointMetadata::new(1, vec![state]), &mut written, None)
        .unwrap();
    // The presence int is followed by the partitionable-handle type byte.
    let at = written
        .windows(5)
        .position(|window| window == [0, 0, 0, 1, 4])
        .expect("the presence int is present");
    for presence in [2i32, -7, i32::MAX] {
        let mut patched = written.clone();
        patched[at..at + 4].copy_from_slice(&presence.to_be_bytes());
        let loaded = load_checkpoint_metadata(&mut patched.as_slice(), &context(None))
            .unwrap_or_else(|error| panic!("presence {presence}: {error}"));
        let restored = loaded.operator_states()[0].state(0).unwrap();
        assert!(restored.managed_operator_state().is_some(), "{presence}");
    }
}

/// The Koral checkpoint-properties section is flagged the same way: nonzero means
/// present.
#[test]
fn any_nonzero_checkpoint_properties_presence_means_present() {
    let properties = CheckpointProperties::new(
        true,
        CheckpointType::CHECKPOINT,
        false,
        false,
        false,
        false,
        false,
        false,
    );
    let metadata = CheckpointMetadata::new(1, Vec::new()).with_properties(properties);
    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
    // header (8) + checkpoint id (8) + master state count (4) + operator state count (4),
    // then the properties presence byte.
    let at = 24;
    assert_eq!(written[at], 1, "the presence byte sits where expected");
    let mut patched = written.clone();
    patched[at] = 9;
    let loaded = load_checkpoint_metadata(&mut patched.as_slice(), &context(None)).unwrap();
    assert!(loaded.checkpoint_properties().is_some());
}

/// `exclusive_dir.join(relative_path)` would otherwise let an absolute or
/// `..`-containing relative path name a file entirely outside the
/// checkpoint's own exclusive directory; both must be rejected at decode.
#[test]
fn a_relative_file_state_handle_path_that_escapes_its_directory_is_rejected() {
    let reject = |relative_path: &str| {
        let mut body = empty_subtask_body();
        body[0..4].copy_from_slice(&1i32.to_be_bytes()); // managed operator state present
        let mut delegate = Vec::new();
        delegate.push(4); // PARTITIONABLE_OPERATOR_STATE_HANDLE
        delegate.extend_from_slice(&0i32.to_be_bytes()); // no partitions
        delegate.push(6); // RELATIVE_STREAM_STATE_HANDLE
        delegate.extend_from_slice(&(relative_path.len() as u16).to_be_bytes());
        delegate.extend_from_slice(relative_path.as_bytes());
        delegate.extend_from_slice(&5i64.to_be_bytes());
        body.splice(4..4, delegate);
        let bytes = metadata_with_one_subtask(&body);
        let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("is absolute or escapes its exclusive directory"),
            "unexpected error for '{relative_path}': {error}"
        );
    };
    reject("../../etc/passwd");
    reject("/etc/passwd");
    reject("a/../../b");
}

#[test]
fn a_relative_file_state_handle_size_below_negative_one_is_rejected() {
    let mut body = empty_subtask_body();
    body[0..4].copy_from_slice(&1i32.to_be_bytes()); // managed operator state present
    let mut delegate = Vec::new();
    delegate.push(4); // PARTITIONABLE_OPERATOR_STATE_HANDLE
    delegate.extend_from_slice(&0i32.to_be_bytes()); // no partitions
    delegate.push(6); // RELATIVE_STREAM_STATE_HANDLE
    delegate.extend_from_slice(&4u16.to_be_bytes());
    delegate.extend_from_slice(b"name");
    delegate.extend_from_slice(&(-2i64).to_be_bytes()); // invalid size
    body.splice(4..4, delegate);
    let bytes = metadata_with_one_subtask(&body);
    let error = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("invalid relative file state handle size -2"),
        "unexpected error: {error}"
    );
}

/// `OperatorStatePartitions::from_entries` keeps Koral's own, stable
/// insertion-ordered semantics for a file that (legitimately or not)
/// declares the same partition name twice: the later value replaces the
/// earlier one, but the name keeps the position it first appeared at,
/// not moved to the end. (Flink's analogous map here is a plain
/// `HashMap`, whose iteration order is unspecified; this is a Koral
/// guarantee, not a port of Flink's own ordering.)
#[test]
fn decoding_a_duplicate_partition_name_keeps_the_first_position_and_the_last_value() {
    let operator_id = OperatorId::new(1);
    let mut body = Vec::new();
    body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
    body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes()); // parallelism
    body.extend_from_slice(&1i32.to_be_bytes()); // max parallelism
    body.push(0); // no coordinator state
    body.extend_from_slice(&1i32.to_be_bytes()); // one subtask state
    body.extend_from_slice(&0i32.to_be_bytes()); // subtask index 0, running
    body.extend_from_slice(&1i32.to_be_bytes()); // managed operator state present
    body.push(4); // PARTITIONABLE_OPERATOR_STATE_HANDLE
    body.extend_from_slice(&3i32.to_be_bytes()); // 3 declared partitions, 1 duplicate
    // "alpha" with offset [1]
    body.extend_from_slice(&5u16.to_be_bytes());
    body.extend_from_slice(b"alpha");
    body.push(0); // SplitDistribute
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&1i64.to_be_bytes());
    // "beta" with offset [2]
    body.extend_from_slice(&4u16.to_be_bytes());
    body.extend_from_slice(b"beta");
    body.push(0);
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&2i64.to_be_bytes());
    // "alpha" again, with a different mode and offset [99]: must replace
    // the first "alpha" entry's value in place, not append a second one.
    body.extend_from_slice(&5u16.to_be_bytes());
    body.extend_from_slice(b"alpha");
    body.push(2); // Broadcast
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&99i64.to_be_bytes());
    body.push(1); // BYTE_STREAM_STATE_HANDLE delegate
    body.extend_from_slice(&4u16.to_be_bytes());
    body.extend_from_slice(b"name");
    body.extend_from_slice(&0i32.to_be_bytes());
    body.extend_from_slice(&0i32.to_be_bytes()); // raw operator state
    body.push(0); // managed keyed state
    body.push(0); // raw keyed state
    body.extend_from_slice(&0i32.to_be_bytes()); // input channel state
    body.extend_from_slice(&0i32.to_be_bytes()); // result subpartition state

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&1i64.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes());
    bytes.extend_from_slice(&body);
    bytes.push(0); // no properties

    let loaded = load_checkpoint_metadata(&mut bytes.as_slice(), &context(None)).unwrap();
    let handle = loaded.operator_states()[0]
        .state(0)
        .unwrap()
        .managed_operator_state()
        .unwrap();
    let partitions = handle.state_name_to_partition_offsets();
    assert_eq!(
        partitions.len(),
        2,
        "the duplicate name must be merged, not appended"
    );
    assert_eq!(
        partitions
            .iter()
            .map(|(name, _)| name.to_owned())
            .collect::<Vec<_>>(),
        vec!["alpha".to_owned(), "beta".to_owned()],
        "the duplicate's position is where it first appeared, not moved to the end"
    );
    let alpha = partitions.get("alpha").unwrap();
    assert_eq!(
        alpha.offsets(),
        &[99],
        "the later value must replace the earlier one"
    );
    assert_eq!(
        alpha.distribution_mode(),
        OperatorStateDistributionMode::Broadcast
    );
    assert_eq!(partitions.get("beta").unwrap().offsets(), &[2]);
}

/// A hostile partition count must not make decode quadratic:
/// `OperatorStatePartitions::insert` scans its whole list per call, so
/// calling it once per decoded partition (as opposed to collecting and
/// converting once) would turn a large, untrusted count into an O(n^2)
/// decode. 50,000 partitions complete well within this test's bound; before
/// the `from_entries` fix this took tens of seconds in a debug build.
#[test]
fn decoding_tens_of_thousands_of_partitions_completes_quickly() {
    const PARTITION_COUNT: usize = 50_000;
    let mut partitions = Vec::with_capacity(PARTITION_COUNT);
    for index in 0..PARTITION_COUNT {
        partitions.push((format!("partition-{index}"), vec![index as i64]));
    }
    let header = {
        let mut body = Vec::new();
        let operator_id = OperatorId::new(1);
        body.extend_from_slice(&operator_id.lower_part().to_be_bytes());
        body.extend_from_slice(&operator_id.upper_part().to_be_bytes());
        body.extend_from_slice(&1i32.to_be_bytes()); // parallelism
        body.extend_from_slice(&1i32.to_be_bytes()); // max parallelism
        body.push(0); // no coordinator state
        body.extend_from_slice(&1i32.to_be_bytes()); // one subtask state
        body.extend_from_slice(&0i32.to_be_bytes()); // subtask index 0, running
        body.extend_from_slice(&1i32.to_be_bytes()); // managed operator state present
        body.push(4); // PARTITIONABLE_OPERATOR_STATE_HANDLE
        body.extend_from_slice(&(PARTITION_COUNT as i32).to_be_bytes());
        for (name, offsets) in &partitions {
            body.extend_from_slice(&(name.len() as u16).to_be_bytes());
            body.extend_from_slice(name.as_bytes());
            body.push(0); // SplitDistribute
            body.extend_from_slice(&(offsets.len() as i32).to_be_bytes());
            for offset in offsets {
                body.extend_from_slice(&offset.to_be_bytes());
            }
        }
        body.push(1); // BYTE_STREAM_STATE_HANDLE delegate
        body.extend_from_slice(&4u16.to_be_bytes());
        body.extend_from_slice(b"name");
        body.extend_from_slice(&0i32.to_be_bytes()); // empty data
        body.extend_from_slice(&0i32.to_be_bytes()); // raw operator state
        body.push(0); // managed keyed state
        body.push(0); // raw keyed state
        body.extend_from_slice(&0i32.to_be_bytes()); // input channel state
        body.extend_from_slice(&0i32.to_be_bytes()); // result subpartition state

        let mut bytes = Vec::new();
        bytes.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
        bytes.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
        bytes.extend_from_slice(&1i64.to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes.extend_from_slice(&1i32.to_be_bytes());
        bytes.extend_from_slice(&body);
        bytes.push(0); // no properties
        bytes
    };

    let started = std::time::Instant::now();
    let loaded = load_checkpoint_metadata(&mut header.as_slice(), &context(None)).unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "decoding {PARTITION_COUNT} partitions took {elapsed:?}, expected well under 5s"
    );

    let restored_handle = loaded.operator_states()[0]
        .state(0)
        .unwrap()
        .managed_operator_state()
        .unwrap();
    let restored_partitions = restored_handle.state_name_to_partition_offsets();
    assert_eq!(restored_partitions.len(), PARTITION_COUNT);
    // `OperatorStatePartitions::get` is still its own `O(n)` lookup (only
    // construction was made linear), so this only spot-checks a few names
    // rather than looking up all 50,000, which would itself be quadratic.
    for &index in &[0, PARTITION_COUNT / 2, PARTITION_COUNT - 1] {
        let (name, offsets) = &partitions[index];
        assert_eq!(
            restored_partitions.get(name).unwrap().offsets(),
            offsets.as_slice()
        );
    }
    assert_eq!(
        restored_partitions
            .iter()
            .map(|(name, _)| name.to_owned())
            .collect::<Vec<_>>(),
        partitions
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>(),
        "registration order is preserved"
    );
}

/// Golden bytes for a realistic, non-empty body, hand-built independently
/// of the production serializer: two operators, covering every handle
/// kind (byte, file, relative), every `OperatorStateDistributionMode`, a
/// running subtask, a finished subtask, a fully finished operator, a
/// coordinator state handle, and properties. `checkpoint_id` is `0`
/// (the boundary of "non-negative") rather than a small positive number,
/// so an incorrect `<= 0` check is caught here rather than only in
/// `a_negative_checkpoint_id_is_rejected`'s negative-only coverage.
///
/// This pins exact byte positions that round-trip tests alone cannot:
/// swapping both halves of an operator id on read and write together,
/// an off-by-one on the finished-subtask index encoding, the fully
/// finished marker's exact value, byte order within a partition offset,
/// a swapped `CheckpointType` ordinal, and the literal tag byte of every
/// handle kind, would all still round-trip correctly through the public
/// API alone; comparing against literal, independently built bytes does
/// not let any of them hide.
#[test]
fn golden_bytes_for_a_realistic_body_with_every_handle_kind() {
    let exclusive_dir = std::path::PathBuf::from("/excl");

    // ---- Hand-built expected bytes, field by field -------------------
    let mut expected = Vec::new();
    expected.extend_from_slice(&HEADER_MAGIC_NUMBER.to_be_bytes());
    expected.extend_from_slice(&METADATA_FORMAT_VERSION.to_be_bytes());
    expected.extend_from_slice(&0i64.to_be_bytes()); // checkpoint id: the non-negative boundary
    expected.extend_from_slice(&0i32.to_be_bytes()); // master state count
    expected.extend_from_slice(&2i32.to_be_bytes()); // operator state count

    // --- Operator A: running, with a coordinator state and 4 subtasks ---
    expected.extend_from_slice(&1i64.to_be_bytes()); // operator id lower part
    expected.extend_from_slice(&2i64.to_be_bytes()); // operator id upper part
    expected.extend_from_slice(&4i32.to_be_bytes()); // parallelism
    expected.extend_from_slice(&10i32.to_be_bytes()); // max parallelism
    // Coordinator state: a ByteStreamStateHandle, tag 1.
    expected.push(1);
    expected.extend_from_slice(&5u16.to_be_bytes());
    expected.extend_from_slice(b"coord");
    expected.extend_from_slice(&3i32.to_be_bytes());
    expected.extend_from_slice(&[7, 8, 9]);
    expected.extend_from_slice(&4i32.to_be_bytes()); // subtask state count

    // Subtask 0: running, managed operator state with 3 partitions
    // covering every distribution mode, in registration order.
    expected.extend_from_slice(&0i32.to_be_bytes()); // subtask index 0, running
    expected.extend_from_slice(&1i32.to_be_bytes()); // managed operator state presence
    expected.push(4); // PARTITIONABLE_OPERATOR_STATE_HANDLE
    expected.extend_from_slice(&3i32.to_be_bytes()); // partition count
    expected.extend_from_slice(&5u16.to_be_bytes());
    expected.extend_from_slice(b"alpha");
    expected.push(0); // SplitDistribute
    expected.extend_from_slice(&2i32.to_be_bytes());
    expected.extend_from_slice(&100i64.to_be_bytes());
    expected.extend_from_slice(&200i64.to_be_bytes());
    expected.extend_from_slice(&4u16.to_be_bytes());
    expected.extend_from_slice(b"beta");
    expected.push(1); // Union
    expected.extend_from_slice(&1i32.to_be_bytes());
    expected.extend_from_slice(&300i64.to_be_bytes());
    expected.extend_from_slice(&5u16.to_be_bytes());
    expected.extend_from_slice(b"gamma");
    expected.push(2); // Broadcast
    expected.extend_from_slice(&3i32.to_be_bytes());
    expected.extend_from_slice(&400i64.to_be_bytes());
    expected.extend_from_slice(&500i64.to_be_bytes());
    expected.extend_from_slice(&600i64.to_be_bytes());
    // Delegate: a ByteStreamStateHandle, tag 1.
    expected.push(1);
    expected.extend_from_slice(&5u16.to_be_bytes());
    expected.extend_from_slice(b"data0");
    expected.extend_from_slice(&4i32.to_be_bytes());
    expected.extend_from_slice(&[1, 2, 3, 4]);
    expected.extend_from_slice(&0i32.to_be_bytes()); // raw operator state
    expected.push(0); // managed keyed state
    expected.push(0); // raw keyed state
    expected.extend_from_slice(&0i32.to_be_bytes()); // input channel state
    expected.extend_from_slice(&0i32.to_be_bytes()); // result subpartition state

    // Subtask 1: finished, encoded as -(index + 1) = -2, no body.
    expected.extend_from_slice(&(-2i32).to_be_bytes());

    // Subtask 2: running, managed operator state with zero partitions,
    // delegate is an own RelativeFileStateHandle (kept relative, tag 6).
    expected.extend_from_slice(&2i32.to_be_bytes()); // subtask index 2, running
    expected.extend_from_slice(&1i32.to_be_bytes());
    expected.push(4);
    expected.extend_from_slice(&0i32.to_be_bytes()); // zero partitions
    expected.push(6); // RELATIVE_STREAM_STATE_HANDLE
    expected.extend_from_slice(&5u16.to_be_bytes());
    expected.extend_from_slice(b"part2");
    expected.extend_from_slice(&55i64.to_be_bytes());
    expected.extend_from_slice(&0i32.to_be_bytes());
    expected.push(0);
    expected.push(0);
    expected.extend_from_slice(&0i32.to_be_bytes());
    expected.extend_from_slice(&0i32.to_be_bytes());

    // Subtask 3: running, managed operator state with zero partitions,
    // delegate is a plain (absolute) FileStateHandle, tag 2.
    expected.extend_from_slice(&3i32.to_be_bytes()); // subtask index 3, running
    expected.extend_from_slice(&1i32.to_be_bytes());
    expected.push(4);
    expected.extend_from_slice(&0i32.to_be_bytes());
    expected.push(2); // FILE_STREAM_STATE_HANDLE
    expected.extend_from_slice(&66i64.to_be_bytes());
    expected.extend_from_slice(&10u16.to_be_bytes());
    expected.extend_from_slice(b"/abs/path3");
    expected.extend_from_slice(&0i32.to_be_bytes());
    expected.push(0);
    expected.push(0);
    expected.extend_from_slice(&0i32.to_be_bytes());
    expected.extend_from_slice(&0i32.to_be_bytes());

    // --- Operator B: fully finished, no coordinator state ---
    expected.extend_from_slice(&5i64.to_be_bytes()); // operator id lower part
    expected.extend_from_slice(&6i64.to_be_bytes()); // operator id upper part
    expected.extend_from_slice(&2i32.to_be_bytes()); // parallelism
    expected.extend_from_slice(&2i32.to_be_bytes()); // max parallelism
    expected.push(0); // no coordinator state
    expected.extend_from_slice(&(-1i32).to_be_bytes()); // fully finished marker

    // --- Properties: FULL_CHECKPOINT (ordinal 1), an alternating bool pattern ---
    expected.push(1); // presence
    expected.push(1); // forced
    expected.push(1); // checkpoint type: FULL_CHECKPOINT
    expected.push(0); // discard on subsumed
    expected.push(1); // discard on finished
    expected.push(0); // discard on cancelled
    expected.push(1); // discard on failed
    expected.push(0); // discard on suspended
    expected.push(1); // unclaimed

    // ---- Build the same shape through the public API -------------------
    let mut operator_a = OperatorState::new(OperatorId::from_parts(1, 2), 4, 10);
    operator_a
        .set_coordinator_state(Some(Arc::new(ByteStreamStateHandle::new(
            "coord",
            vec![7, 8, 9],
        ))))
        .unwrap();

    let mut partitions = OperatorStatePartitions::new();
    partitions.insert(
        "alpha",
        OperatorStateMetaInfo::new(
            vec![100, 200],
            OperatorStateDistributionMode::SplitDistribute,
        ),
    );
    partitions.insert(
        "beta",
        OperatorStateMetaInfo::new(vec![300], OperatorStateDistributionMode::Union),
    );
    partitions.insert(
        "gamma",
        OperatorStateMetaInfo::new(
            vec![400, 500, 600],
            OperatorStateDistributionMode::Broadcast,
        ),
    );
    let subtask0 = OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        partitions,
        Arc::new(ByteStreamStateHandle::new("data0", vec![1, 2, 3, 4])),
    ))));
    operator_a.put_state(0, subtask0).unwrap();
    operator_a
        .put_state(1, OperatorSubtaskState::finished())
        .unwrap();

    let relative_handle = Arc::new(RelativeFileStateHandle::new(
        file_system(),
        exclusive_dir.join("part2"),
        "part2".to_owned(),
        55,
    ));
    let subtask2 = OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        relative_handle,
    ))));
    operator_a.put_state(2, subtask2).unwrap();

    let file_handle = Arc::new(FileStateHandle::new(
        file_system(),
        std::path::PathBuf::from("/abs/path3"),
        66,
    ));
    let subtask3 = OperatorSubtaskState::new(Some(Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        file_handle,
    ))));
    operator_a.put_state(3, subtask3).unwrap();

    let operator_b = OperatorState::new_fully_finished(OperatorId::from_parts(5, 6), 2, 2);

    let properties = CheckpointProperties::new(
        true,
        CheckpointType::FULL_CHECKPOINT,
        false,
        true,
        false,
        true,
        false,
        true,
    );
    let metadata =
        CheckpointMetadata::new(0, vec![operator_a, operator_b]).with_properties(properties);

    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, Some(&exclusive_dir)).unwrap();
    assert_eq!(
        written, expected,
        "written bytes must match the hand-built layout exactly"
    );

    // ---- Decode the hand-built bytes directly, independent of the above ----
    let loaded = load_checkpoint_metadata(
        &mut expected.as_slice(),
        &context(Some(exclusive_dir.clone())),
    )
    .unwrap();
    assert_eq!(loaded.checkpoint_id(), 0);
    assert_eq!(loaded.operator_states().len(), 2);

    let restored_a = &loaded.operator_states()[0];
    assert_eq!(restored_a.operator_id(), OperatorId::from_parts(1, 2));
    assert_eq!(restored_a.parallelism(), 4);
    assert_eq!(restored_a.max_parallelism(), 10);
    assert_eq!(restored_a.coordinator_state().unwrap().data(), &[7, 8, 9]);

    let restored_subtask0 = restored_a.state(0).unwrap();
    assert!(!restored_subtask0.is_finished());
    let restored_handle0 = restored_subtask0.managed_operator_state().unwrap();
    let restored_partitions = restored_handle0.state_name_to_partition_offsets();
    assert_eq!(
        restored_partitions.get("alpha").unwrap().offsets(),
        &[100, 200]
    );
    assert_eq!(
        restored_partitions
            .get("alpha")
            .unwrap()
            .distribution_mode(),
        OperatorStateDistributionMode::SplitDistribute
    );
    assert_eq!(restored_partitions.get("beta").unwrap().offsets(), &[300]);
    assert_eq!(
        restored_partitions.get("beta").unwrap().distribution_mode(),
        OperatorStateDistributionMode::Union
    );
    assert_eq!(
        restored_partitions.get("gamma").unwrap().offsets(),
        &[400, 500, 600]
    );
    assert_eq!(
        restored_partitions
            .get("gamma")
            .unwrap()
            .distribution_mode(),
        OperatorStateDistributionMode::Broadcast
    );
    assert_eq!(
        handle_bytes(restored_handle0.delegate_state_handle()),
        vec![1, 2, 3, 4]
    );

    let restored_subtask1 = restored_a.state(1).unwrap();
    assert!(restored_subtask1.is_finished());
    assert!(!restored_subtask1.has_state());

    let restored_subtask2 = restored_a.state(2).unwrap();
    let restored_handle2 = restored_subtask2.managed_operator_state().unwrap();
    assert!(
        restored_handle2
            .state_name_to_partition_offsets()
            .is_empty()
    );
    let restored_relative = restored_handle2
        .delegate_state_handle()
        .as_any()
        .downcast_ref::<RelativeFileStateHandle>()
        .unwrap();
    assert_eq!(restored_relative.relative_path(), "part2");
    assert_eq!(restored_relative.file_path(), exclusive_dir.join("part2"));
    assert_eq!(restored_relative.state_size(), 55);

    let restored_subtask3 = restored_a.state(3).unwrap();
    let restored_handle3 = restored_subtask3.managed_operator_state().unwrap();
    let restored_file = restored_handle3
        .delegate_state_handle()
        .as_any()
        .downcast_ref::<FileStateHandle>()
        .unwrap();
    assert_eq!(
        restored_file.file_path(),
        std::path::Path::new("/abs/path3")
    );
    assert_eq!(restored_file.state_size(), 66);

    let restored_b = &loaded.operator_states()[1];
    assert_eq!(restored_b.operator_id(), OperatorId::from_parts(5, 6));
    assert!(restored_b.is_fully_finished());
    assert_eq!(restored_b.parallelism(), 2);
    assert_eq!(restored_b.max_parallelism(), 2);

    let restored_properties = loaded.checkpoint_properties().unwrap();
    assert!(restored_properties.force_checkpoint());
    assert_eq!(
        restored_properties.checkpoint_type(),
        CheckpointType::FULL_CHECKPOINT
    );
    assert!(!restored_properties.discard_on_subsumed());
    assert!(restored_properties.discard_on_job_finished());
    assert!(!restored_properties.discard_on_job_cancelled());
    assert!(restored_properties.discard_on_job_failed());
    assert!(!restored_properties.discard_on_job_suspended());
    assert!(restored_properties.is_unclaimed());
}

#[test]
fn every_truncation_of_a_full_metadata_file_is_rejected_cleanly() {
    let state = operator_state_with_byte_handle(
        OperatorId::new(42),
        2,
        4,
        Some(vec![1, 2]),
        &[(0, vec![3, 4, 5])],
    );
    let properties = CheckpointProperties::new(
        false,
        CheckpointType::CHECKPOINT,
        true,
        true,
        true,
        true,
        true,
        false,
    );
    let metadata = CheckpointMetadata::new(6, vec![state]).with_properties(properties);
    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();

    for end in 0..written.len() {
        let result = load_checkpoint_metadata(&mut &written[..end], &context(None));
        assert!(result.is_err(), "truncated at {end} should be rejected");
    }
    // The untruncated bytes still load successfully.
    assert!(load_checkpoint_metadata(&mut written.as_slice(), &context(None)).is_ok());
}

/// A `FileStateHandle` path that is not valid UTF-8 cannot be written
/// losslessly as this format's UTF-8 strings; it must be rejected at store
/// time rather than silently replacing the invalid bytes (what
/// `Path::display` does).
#[test]
#[cfg(unix)]
fn a_non_utf8_file_path_is_rejected_at_store_time() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let non_utf8_name = OsStr::from_bytes(&[b'a', 0xff, b'b']);
    let path = std::path::PathBuf::from(non_utf8_name);
    assert!(
        path.to_str().is_none(),
        "the path must actually be non-UTF-8"
    );

    let handle = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        Arc::new(FileStateHandle::new(file_system(), path, 5)),
    ));
    let mut state = OperatorState::new(OperatorId::new(1), 1, 1);
    state
        .put_state(0, OperatorSubtaskState::new(Some(handle)))
        .unwrap();
    let metadata = CheckpointMetadata::new(1, vec![state]);

    let mut written = Vec::new();
    let error = store_checkpoint_metadata(&metadata, &mut written, None).unwrap_err();
    assert!(
        error.to_string().contains("non-UTF-8 path"),
        "unexpected error: {error}"
    );
}

/// Trailing bytes after the properties section are accepted, matching
/// Flink's own deserializer, which never checks for them.
#[test]
fn trailing_bytes_after_a_complete_document_are_accepted() {
    let metadata = CheckpointMetadata::new(1, Vec::new());
    let mut written = Vec::new();
    store_checkpoint_metadata(&metadata, &mut written, None).unwrap();
    written.extend_from_slice(b"trailing garbage");
    let loaded = load_checkpoint_metadata(&mut written.as_slice(), &context(None)).unwrap();
    assert_eq!(loaded.checkpoint_id(), 1);
}

/// Flink resolves the exclusive directory through `resolveCheckpointPointer`: a
/// checkpoint directory, its `_metadata` file, a bare path and a `file:` path all name
/// the same directory.
#[test]
fn the_exclusive_dir_is_resolved_like_flinks_checkpoint_pointer() {
    let base = tempfile::tempdir().unwrap();
    let checkpoint = base.path().join("job").join("chk-5");
    std::fs::create_dir_all(&checkpoint).unwrap();
    let metadata_file = checkpoint.join("_metadata");
    std::fs::write(&metadata_file, b"x").unwrap();
    let expected = checkpoint.clone();

    for pointer in [
        checkpoint.display().to_string(),
        format!("{}/", checkpoint.display()),
        format!("file:{}", checkpoint.display()),
        format!("file://{}", checkpoint.display()),
        metadata_file.display().to_string(),
        format!("file:{}", metadata_file.display()),
    ] {
        assert_eq!(
            resolve_checkpoint_exclusive_dir(&pointer).unwrap(),
            expected,
            "{pointer}"
        );
    }
}

/// An unsupported scheme, a missing path and a directory without `_metadata` fail with
/// Flink's wrapper message and the resolver's own error as the cause.
#[test]
fn an_unresolvable_pointer_fails_with_flinks_wrapper_message() {
    let base = tempfile::tempdir().unwrap();
    let empty_dir = base.path().join("empty");
    std::fs::create_dir(&empty_dir).unwrap();
    for pointer in [
        "memory://job/chk-5".to_owned(),
        base.path().join("missing").display().to_string(),
        empty_dir.display().to_string(),
        String::new(),
    ] {
        let error = resolve_checkpoint_exclusive_dir(&pointer).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Could not parse external pointer as state base path",
            "{pointer}"
        );
        assert!(
            std::error::Error::source(&error).is_some(),
            "the resolver's error is the cause of {pointer}"
        );
    }
}
