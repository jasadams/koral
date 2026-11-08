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

//! Flink's `FileCommittableSerializerTest`, `FileWriterBucketStateSerializerTest` and
//! `FileCommitterTest`.

mod sink_support;

use koral_connector_api::fs::Path;
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use koral_connector_files::sink::filesystem::{
    BucketWriter, InProgressFileRecoverable, PendingFile, PendingFileRecoverable,
};
use koral_connector_files::sink::writer::{FileWriterBucketState, FileWriterBucketStateSerializer};
use koral_connector_files::sink::{
    FileCommitter, FileSinkCommittable, FileSinkCommittableSerializer,
};
use sink_support::*;
use std::io;
use std::sync::{Arc, Mutex};

fn committable_serializer() -> FileSinkCommittableSerializer {
    FileSinkCommittableSerializer::new(
        Arc::new(PendingWrapperSerializer),
        Arc::new(InProgressWrapperSerializer),
    )
}

fn committable_round_trip(committable: &FileSinkCommittable) -> FileSinkCommittable {
    let serializer = committable_serializer();
    let data = serializer.serialize(committable).unwrap();
    serializer.deserialize(serializer.version(), &data).unwrap()
}

fn assert_committable_equals(
    committable: &FileSinkCommittable,
    deserialized: &FileSinkCommittable,
) {
    assert_eq!(committable.get_bucket_id(), deserialized.get_bucket_id());
    assert_eq!(
        committable.has_pending_file(),
        deserialized.has_pending_file()
    );
    assert_eq!(
        committable.has_in_progress_file_to_cleanup(),
        deserialized.has_in_progress_file_to_cleanup()
    );
    assert_eq!(
        committable.get_compacted_file_to_cleanup(),
        deserialized.get_compacted_file_to_cleanup()
    );
    assert!(
        committable == deserialized,
        "{committable:?} != {deserialized:?}"
    );
}

#[test]
fn committable_with_pending_file() {
    let committable =
        FileSinkCommittable::for_pending_file("0", Arc::new(TestPendingFileRecoverable::empty()));
    assert_committable_equals(&committable, &committable_round_trip(&committable));
}

#[test]
fn committable_with_pending_file_of_a_path_and_a_size() {
    let committable = FileSinkCommittable::for_pending_file(
        "bucket",
        Arc::new(TestPendingFileRecoverable {
            path: Some(Path::new("file:///tmp/a/part-1").unwrap()),
            size: 77,
        }),
    );
    assert_committable_equals(&committable, &committable_round_trip(&committable));
}

#[test]
fn committable_with_in_progress_file_to_cleanup() {
    let committable = FileSinkCommittable::for_in_progress_file_to_cleanup(
        "0",
        Arc::new(TestInProgressFileRecoverable::empty()),
    );
    assert_committable_equals(&committable, &committable_round_trip(&committable));
}

#[test]
fn committable_with_compacted_file_to_cleanup() {
    let committable = FileSinkCommittable::for_compacted_file_to_cleanup(
        "0",
        Path::new("/tmp/mock_path_to_cleanup").unwrap(),
    );
    assert_committable_equals(&committable, &committable_round_trip(&committable));
}

#[test]
fn the_committable_serializer_refuses_corrupt_and_unknown_data() {
    let serializer = committable_serializer();
    let committable =
        FileSinkCommittable::for_pending_file("0", Arc::new(TestPendingFileRecoverable::empty()));
    let mut data = serializer.serialize(&committable).unwrap();
    assert_eq!(serializer.version(), 2);
    assert_eq!(
        serializer.deserialize(3, &data).unwrap_err().to_string(),
        "Unrecognized version or corrupt state: 3"
    );
    data[0] ^= 0xff;
    assert!(
        serializer
            .deserialize(2, &data)
            .unwrap_err()
            .to_string()
            .starts_with("Corrupt data: Unexpected magic number ")
    );
}

// ---- FileWriterBucketStateSerializerTest ----

fn state_round_trip(state: &FileWriterBucketState) -> FileWriterBucketState {
    let serializer = FileWriterBucketStateSerializer::new(
        Arc::new(InProgressWrapperSerializer),
        Arc::new(PendingWrapperSerializer),
    );
    let data = serializer.serialize(state).unwrap();
    serializer.deserialize(serializer.version(), &data).unwrap()
}

fn assert_bucket_state_equals(state: &FileWriterBucketState, deserialized: &FileWriterBucketState) {
    assert_eq!(state.get_bucket_id(), deserialized.get_bucket_id());
    assert_eq!(state.get_bucket_path(), deserialized.get_bucket_path());
    assert_eq!(
        state.get_in_progress_file_creation_time(),
        deserialized.get_in_progress_file_creation_time()
    );
    match (
        state.get_in_progress_file_recoverable(),
        deserialized.get_in_progress_file_recoverable(),
    ) {
        (None, None) => {}
        (Some(left), Some(right)) => {
            let (left, right): (&dyn PendingFileRecoverable, &dyn PendingFileRecoverable) =
                (left.as_ref(), right.as_ref());
            assert!(left.equals(right));
        }
        _ => panic!("one state has an in-progress file recoverable and the other has none"),
    }
}

#[test]
fn state_without_in_progress_file() {
    let state = FileWriterBucketState::new(
        "bucketId",
        Path::new("file:///tmp/bucketId").unwrap(),
        1429537268,
        None,
    );
    assert_bucket_state_equals(&state, &state_round_trip(&state));
}

#[test]
fn state_with_in_progress_file() {
    let recoverable: Arc<dyn InProgressFileRecoverable> =
        Arc::new(TestInProgressFileRecoverable::empty());
    let state = FileWriterBucketState::new(
        "bucketId",
        Path::new("file:///tmp/bucketId").unwrap(),
        1429537268,
        Some(recoverable),
    );
    assert_bucket_state_equals(&state, &state_round_trip(&state));
}

#[test]
fn the_state_display_is_flinks_to_string() {
    let state = FileWriterBucketState::new(
        "b",
        Path::new("file:///tmp/b").unwrap(),
        5,
        Some(Arc::new(TestInProgressFileRecoverable::empty())),
    );
    assert_eq!(
        state.to_string(),
        "BucketState for bucketId=b and bucketPath=file:/tmp/b, has open part file created @ 5"
    );
}

#[test]
fn the_state_serializer_refuses_corrupt_and_unknown_data() {
    let serializer = FileWriterBucketStateSerializer::new(
        Arc::new(InProgressWrapperSerializer),
        Arc::new(PendingWrapperSerializer),
    );
    let state = FileWriterBucketState::new("b", Path::new("file:///tmp/b").unwrap(), 5, None);
    let mut data = serializer.serialize(&state).unwrap();
    assert_eq!(serializer.version(), 3);
    assert_eq!(
        serializer.deserialize(4, &data).unwrap_err().to_string(),
        "Unrecognized version or corrupt state: 4"
    );
    data[3] ^= 0x7f;
    assert!(
        serializer
            .deserialize(3, &data)
            .unwrap_err()
            .to_string()
            .starts_with("Corrupt data: Unexpected magic number ")
    );
}

// ---- FileCommitterTest ----

/// `FileCommitterTest.StubBucketWriter`.
struct StubBucketWriter {
    state: Mutex<StubSharedState>,
}

#[derive(Default)]
struct StubSharedState {
    committed: Vec<Arc<Mutex<bool>>>,
    num_clean_up: usize,
}

struct RecordingPendingFile {
    committed: Arc<Mutex<bool>>,
}

impl PendingFile for RecordingPendingFile {
    fn commit(&self) -> io::Result<()> {
        self.commit_after_recovery()
    }

    fn commit_after_recovery(&self) -> io::Result<()> {
        *self.committed.lock().unwrap() = true;
        Ok(())
    }
}

impl BucketWriter<String, String> for StubBucketWriter {
    fn open_new_in_progress_file(
        &self,
        bucket_id: &String,
        path: &Path,
        creation_time: i64,
    ) -> io::Result<
        Box<dyn koral_connector_files::sink::filesystem::InProgressFileWriter<String, String>>,
    > {
        NoOpBucketWriter.open_new_in_progress_file(bucket_id, path, creation_time)
    }

    fn resume_in_progress_file_from(
        &self,
        bucket_id: &String,
        snapshot: &dyn InProgressFileRecoverable,
        creation_time: i64,
    ) -> io::Result<
        Box<dyn koral_connector_files::sink::filesystem::InProgressFileWriter<String, String>>,
    > {
        NoOpBucketWriter.resume_in_progress_file_from(bucket_id, snapshot, creation_time)
    }

    fn get_properties(&self) -> koral_connector_files::sink::filesystem::WriterProperties {
        koral_connector_files::sink::filesystem::WriterProperties::new(
            Arc::new(InProgressWrapperSerializer),
            Arc::new(PendingWrapperSerializer),
            false,
        )
    }

    fn recover_pending_file(
        &self,
        _pending_file_recoverable: &dyn PendingFileRecoverable,
    ) -> io::Result<Box<dyn PendingFile>> {
        let committed = Arc::new(Mutex::new(false));
        self.state
            .lock()
            .unwrap()
            .committed
            .push(Arc::clone(&committed));
        Ok(Box::new(RecordingPendingFile { committed }))
    }

    fn cleanup_in_progress_file_recoverable(
        &self,
        _in_progress_file_recoverable: &dyn InProgressFileRecoverable,
    ) -> io::Result<bool> {
        self.state.lock().unwrap().num_clean_up += 1;
        Ok(true)
    }
}

fn pending() -> FileSinkCommittable {
    FileSinkCommittable::for_pending_file("0", Arc::new(TestPendingFileRecoverable::empty()))
}

fn in_progress() -> FileSinkCommittable {
    FileSinkCommittable::for_in_progress_file_to_cleanup(
        "0",
        Arc::new(TestInProgressFileRecoverable::empty()),
    )
}

fn stub_committer() -> (Arc<StubBucketWriter>, FileCommitter<String>) {
    let writer = Arc::new(StubBucketWriter {
        state: Mutex::new(StubSharedState::default()),
    });
    let committer =
        FileCommitter::new(Arc::clone(&writer) as Arc<dyn BucketWriter<String, String>>);
    (writer, committer)
}

#[test]
fn commit_pending_file() {
    let (writer, committer) = stub_committer();
    committer.commit_committable(&pending()).unwrap();
    let state = writer.state.lock().unwrap();
    assert_eq!(state.committed.len(), 1);
    assert_eq!(state.num_clean_up, 0);
    assert!(*state.committed[0].lock().unwrap());
}

#[test]
fn cleanup_in_progress_files() {
    let (writer, committer) = stub_committer();
    committer.commit_committable(&in_progress()).unwrap();
    let state = writer.state.lock().unwrap();
    assert!(state.committed.is_empty());
    assert_eq!(state.num_clean_up, 1);
}

#[test]
fn commit_multiple() {
    let (writer, committer) = stub_committer();
    for committable in [
        pending(),
        pending(),
        in_progress(),
        pending(),
        in_progress(),
    ] {
        committer.commit_committable(&committable).unwrap();
    }
    let state = writer.state.lock().unwrap();
    assert_eq!(state.committed.len(), 3);
    assert_eq!(state.num_clean_up, 2);
    assert!(
        state
            .committed
            .iter()
            .all(|committed| *committed.lock().unwrap())
    );
}

// ---- the committer contract and a corrupt state ----

/// A bucket writer whose recovery of a pending file fails.
struct FailingBucketWriter;

impl BucketWriter<String, String> for FailingBucketWriter {
    fn open_new_in_progress_file(
        &self,
        bucket_id: &String,
        path: &Path,
        creation_time: i64,
    ) -> io::Result<
        Box<dyn koral_connector_files::sink::filesystem::InProgressFileWriter<String, String>>,
    > {
        NoOpBucketWriter.open_new_in_progress_file(bucket_id, path, creation_time)
    }

    fn resume_in_progress_file_from(
        &self,
        bucket_id: &String,
        snapshot: &dyn InProgressFileRecoverable,
        creation_time: i64,
    ) -> io::Result<
        Box<dyn koral_connector_files::sink::filesystem::InProgressFileWriter<String, String>>,
    > {
        NoOpBucketWriter.resume_in_progress_file_from(bucket_id, snapshot, creation_time)
    }

    fn get_properties(&self) -> koral_connector_files::sink::filesystem::WriterProperties {
        koral_connector_files::sink::filesystem::WriterProperties::new(
            Arc::new(InProgressWrapperSerializer),
            Arc::new(PendingWrapperSerializer),
            false,
        )
    }

    fn recover_pending_file(
        &self,
        _: &dyn PendingFileRecoverable,
    ) -> io::Result<Box<dyn PendingFile>> {
        Err(io::Error::other("the file cannot be recovered"))
    }

    fn cleanup_in_progress_file_recoverable(
        &self,
        _: &dyn InProgressFileRecoverable,
    ) -> io::Result<bool> {
        Ok(true)
    }
}

/// An error of `commit` fails the commit, which the runtime retries or fails on.
#[test]
fn a_failure_of_the_file_committer_is_returned() {
    use koral_connector_api::sink::{CommitRequest, Committer};
    let mut committer =
        FileCommitter::new(Arc::new(FailingBucketWriter) as Arc<dyn BucketWriter<String, String>>);
    let bytes = SimpleVersionedSerialization::write_version_and_serialize(
        &committable_serializer(),
        &pending(),
    )
    .unwrap();
    let mut requests = [CommitRequest::new(bytes)];
    let error = committer.commit(&mut requests).unwrap_err();
    assert_eq!(error.to_string(), "the file cannot be recovered");
}

/// `new ArrayList<>(n)` refuses a negative number of pending files in a state of version 2.
#[test]
fn a_state_with_a_negative_number_of_pending_files_is_refused() {
    use koral_connector_api::data::DataOutputSerializer;
    let mut out = DataOutputSerializer::new();
    out.write_int(0x1e764b79);
    out.write(
        &SimpleVersionedSerialization::write_version_and_serialize(
            &koral_connector_files::sink::filesystem::SimpleVersionedStringSerializer,
            &"b".to_owned(),
        )
        .unwrap(),
    );
    out.write_utf("file:/tmp/b").unwrap();
    out.write_long(1);
    out.write_boolean(false);
    out.write_int(1); // the version of the pending file serializer
    out.write_int(1); // one checkpoint
    out.write_long(7);
    out.write_int(-3); // its number of pending files
    let serializer = FileWriterBucketStateSerializer::new(
        Arc::new(InProgressWrapperSerializer),
        Arc::new(PendingWrapperSerializer),
    );
    let error = serializer.deserialize(2, out.as_slice()).unwrap_err();
    assert_eq!(
        error.to_string(),
        "java.lang.IllegalArgumentException: Illegal Capacity: -3"
    );
}

/// `new byte[n]` refuses a negative length of a pending file in a state of version 2.
#[test]
fn a_state_with_a_negative_length_of_a_pending_file_is_refused() {
    use koral_connector_api::data::DataOutputSerializer;
    let mut out = DataOutputSerializer::new();
    out.write_int(0x1e764b79);
    out.write(
        &SimpleVersionedSerialization::write_version_and_serialize(
            &koral_connector_files::sink::filesystem::SimpleVersionedStringSerializer,
            &"b".to_owned(),
        )
        .unwrap(),
    );
    out.write_utf("file:/tmp/b").unwrap();
    out.write_long(1);
    out.write_boolean(false);
    out.write_int(1);
    out.write_int(1);
    out.write_long(7);
    out.write_int(1); // one pending file
    out.write_int(-5); // its length
    let serializer = FileWriterBucketStateSerializer::new(
        Arc::new(InProgressWrapperSerializer),
        Arc::new(PendingWrapperSerializer),
    );
    let error = serializer.deserialize(2, out.as_slice()).unwrap_err();
    assert_eq!(
        error.to_string(),
        "java.lang.NegativeArraySizeException: -5"
    );
}
