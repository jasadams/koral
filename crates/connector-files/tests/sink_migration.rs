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

//! Flink's `FileWriterBucketStateSerializerMigrationTest`,
//! `FileSinkCommittableSerializerMigrationTest` and
//! `OutputStreamBasedPartFileRecoverableMigrationTest`, on the snapshots that Flink wrote
//! (`tests/fixtures/flink-sink-resources`). The snapshots name their part files relative to the
//! working directory, so the test runs in a copy of the resources. It is the only test of this
//! file, so changing the working directory affects nothing else.

use koral_connector_api::MemorySize;
use koral_connector_api::fs::{FileSystem, Path};
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use koral_connector_files::sink::filesystem::{
    BucketWriter, DefaultRollingPolicy, OutputFileConfig,
    OutputStreamBasedInProgressFileRecoverable,
    OutputStreamBasedInProgressFileRecoverableSerializer, OutputStreamBasedPendingFileRecoverable,
    OutputStreamBasedPendingFileRecoverableSerializer, RowWiseBucketWriter,
};
use koral_connector_files::sink::writer::{
    FileWriterBucket, FileWriterBucketState, FileWriterBucketStateSerializer,
};
use koral_connector_files::sink::{
    FileCommitter, FileSinkCommittableSerializer, SimpleStringEncoder,
};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;

const BUCKET_ID: &str = "test-bucket";

fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn bucket_writer() -> Arc<RowWiseBucketWriter<String, String>> {
    Arc::new(RowWiseBucketWriter::new(
        <dyn FileSystem>::get_local_file_system()
            .create_recoverable_writer()
            .unwrap(),
        Arc::new(SimpleStringEncoder::new()),
    ))
}

fn state_serializer() -> FileWriterBucketStateSerializer {
    let properties = bucket_writer().get_properties();
    FileWriterBucketStateSerializer::new(
        properties.get_in_progress_file_recoverable_serializer(),
        properties.get_pending_file_recoverable_serializer(),
    )
}

fn base() -> PathBuf {
    PathBuf::from("src/test/resources/bucket-state-migration-test")
}

fn read_bucket_state(scenario: &str, version: i32) -> FileWriterBucketState {
    let bytes = std::fs::read(
        base()
            .join(format!("{scenario}-v{version}"))
            .join("snapshot"),
    )
    .unwrap();
    SimpleVersionedSerialization::read_version_and_deserialize(&state_serializer(), &bytes).unwrap()
}

fn restore_bucket(state: &FileWriterBucketState) -> FileWriterBucket<String> {
    FileWriterBucket::restore(
        bucket_writer(),
        Arc::new(
            DefaultRollingPolicy::<String, String>::builder()
                .with_max_part_size(MemorySize::new(10))
                .build(),
        ),
        state,
        OutputFileConfig::builder().build(),
    )
    .unwrap()
}

fn names_in(directory: &std::path::Path) -> BTreeSet<String> {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

fn output_path(scenario: &str, version: i32) -> PathBuf {
    base().join(format!("{scenario}-v{version}")).join("bucket")
}

fn bucket_path(scenario: &str, version: i32) -> Path {
    Path::new(
        &output_path(scenario, version)
            .join(BUCKET_ID)
            .to_string_lossy(),
    )
    .unwrap()
}

#[test]
fn flink_written_snapshots_are_read_and_restored() {
    let work = tempfile::tempdir().unwrap();
    copy_tree(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/flink-sink-resources/src"),
        &work.path().join("src"),
    );
    std::env::set_current_dir(work.path()).unwrap();

    for version in [1, 2] {
        // empty
        let state = read_bucket_state("empty", version);
        let bucket = restore_bucket(&state);
        assert_eq!(bucket.get_bucket_path(), &bucket_path("empty", version));
        assert!(bucket.get_in_progress_part().is_none());
        assert!(bucket.get_pending_files().is_empty());

        // only-in-progress
        let state = read_bucket_state("only-in-progress", version);
        let bucket = restore_bucket(&state);
        assert_eq!(
            bucket.get_bucket_path(),
            &bucket_path("only-in-progress", version)
        );
        assert_eq!(
            bucket.get_in_progress_part().unwrap().get_size().unwrap(),
            8
        );
        let files = names_in(&output_path("only-in-progress", version).join(BUCKET_ID));
        assert_eq!(files.len(), 1);
        assert!(
            files
                .iter()
                .all(|name| name.starts_with(".part-0-0.inprogress"))
        );

        // full, and full without an in-progress file
        for (scenario, with_in_progress) in [("full", true), ("full-no-in-progress", false)] {
            let resource = base().join(format!("{scenario}-v{version}"));
            copy_tree(
                &base().join(format!("{scenario}-v{version}-template")),
                &resource,
            );
            let state = read_bucket_state(scenario, version);
            assert_eq!(
                state.get_pending_file_recoverables_per_checkpoint().len(),
                5
            );
            let output = output_path(scenario, version);
            let before = names_in(&output.join(BUCKET_ID));
            for index in 0..5 {
                let part = format!(".part-0-{index}.inprogress");
                assert!(before.iter().any(|name| name.starts_with(&part)), "{part}");
            }

            let mut bucket = restore_bucket(&state);
            assert_eq!(bucket.get_bucket_path(), &bucket_path(scenario, version));
            assert_eq!(bucket.get_pending_files().len(), 5);

            // The recovered pending files are committed at the first checkpoint.
            bucket.snapshot_state().unwrap();
            let committables = bucket.prepare_commit(false).unwrap();
            let committer = FileCommitter::new(bucket_writer());
            for committable in &committables {
                committer.commit_committable(committable).unwrap();
            }
            let mut after = names_in(&output.join(BUCKET_ID));
            for index in 0..5 {
                let part = format!("part-0-{index}");
                assert!(after.remove(&part), "{part}");
            }
            if with_in_progress {
                assert_eq!(after.len(), 1);
                assert!(
                    after
                        .iter()
                        .all(|name| name.starts_with(".part-0-5.inprogress"))
                );
            } else {
                assert!(after.is_empty());
            }
            std::fs::remove_dir_all(resource).unwrap();
        }
    }

    // FileSinkCommittableSerializerMigrationTest: committables of version 1.
    let properties = bucket_writer().get_properties();
    let serializer = FileSinkCommittableSerializer::new(
        properties.get_pending_file_recoverable_serializer(),
        properties.get_in_progress_file_recoverable_serializer(),
    );
    let root = PathBuf::from("src/test/resources/committable-serializer-migration");
    let committable = serializer
        .deserialize(
            1,
            &std::fs::read(root.join("in-progress-v1/committable")).unwrap(),
        )
        .unwrap();
    assert!(committable.has_in_progress_file_to_cleanup());
    assert!(!committable.has_pending_file());
    let committable = serializer
        .deserialize(
            1,
            &std::fs::read(root.join("pending-v1/committable")).unwrap(),
        )
        .unwrap();
    assert!(committable.has_pending_file());
    assert!(!committable.has_in_progress_file_to_cleanup());

    // OutputStreamBasedPartFileRecoverableMigrationTest: recoverables of version 1.
    let writer = <dyn FileSystem>::get_local_file_system()
        .create_recoverable_writer()
        .unwrap();
    let root = PathBuf::from("src/test/resources/recoverable-serializer-migration");
    let in_progress_serializer = OutputStreamBasedInProgressFileRecoverableSerializer::new(
        writer.get_resume_recoverable_serializer(),
    );
    let recoverable = in_progress_serializer
        .deserialize(
            1,
            &std::fs::read(root.join("in-progress-v1/recoverable")).unwrap(),
        )
        .unwrap();
    let recoverable = recoverable
        .as_any()
        .downcast_ref::<OutputStreamBasedInProgressFileRecoverable>()
        .expect("an in-progress recoverable of the output stream based writer");
    writer
        .recover(recoverable.get_resume_recoverable().as_ref())
        .unwrap();
    let pending_serializer = OutputStreamBasedPendingFileRecoverableSerializer::new(
        writer.get_commit_recoverable_serializer(),
    );
    let recoverable = pending_serializer
        .deserialize(
            1,
            &std::fs::read(root.join("pending-v1/recoverable")).unwrap(),
        )
        .unwrap();
    let recoverable = recoverable
        .as_any()
        .downcast_ref::<OutputStreamBasedPendingFileRecoverable>()
        .expect("a pending recoverable of the output stream based writer");
    writer
        .recover_for_commit(recoverable.get_commit_recoverable().as_ref())
        .unwrap();
}
