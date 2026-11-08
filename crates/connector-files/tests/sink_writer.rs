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

//! Flink's `FileWriterBucketTest` and `FileWriterTest`.
//!
//! Not ported: `testTableRollingOnProcessingTime` (it tests `FileSystemTableSink`'s rolling
//! policy; the same intervals are checked here with `DefaultRollingPolicy`) and
//! `testNumberRecordsOutCounter` (metrics are deferred).

mod sink_support;

use koral_connector_api::fs::{
    FileSystem, LocalRecoverableWriter, Path, RecoverableFsDataOutputStream, RecoverableWriter,
    ResumeRecoverable, StdFileSystem,
};
use koral_connector_files::sink::filesystem::{
    BucketAssigner, BucketAssignerContext, BucketIdSerializer, DefaultRollingPolicy,
    OnCheckpointRollingPolicy, OutputFileConfig, OutputStreamBasedInProgressFileRecoverable,
    OutputStreamBasedPendingFileRecoverable, PartFileInfo, PendingFileRecoverable, RollingPolicy,
    RowWiseBucketWriter, SimpleVersionedStringSerializer,
};
use koral_connector_files::sink::writer::{
    DefaultFileWriterBucketFactory, FileWriter, FileWriterBucket, FileWriterBucketState,
};
use koral_connector_files::sink::{FileSinkCommittable, SimpleStringEncoder};
use sink_support::*;
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const BUCKET_ID: &str = "testing-bucket";

/// `FileWriterBucketTest.EachElementRollingPolicy`.
struct EachElementRollingPolicy;

impl RollingPolicy<String, String> for EachElementRollingPolicy {
    fn should_roll_on_checkpoint(&self, _state: &dyn PartFileInfo<String>) -> io::Result<bool> {
        Ok(false)
    }

    fn should_roll_on_event(
        &self,
        _state: &dyn PartFileInfo<String>,
        _element: &String,
    ) -> io::Result<bool> {
        Ok(true)
    }

    fn should_roll_on_processing_time(
        &self,
        _state: &dyn PartFileInfo<String>,
        _current_time: i64,
    ) -> io::Result<bool> {
        Ok(false)
    }
}

/// `FileWriterBucketTest.TestRecoverableWriter`: a local writer that counts cleanups.
struct TestRecoverableWriter {
    local: LocalRecoverableWriter,
    cleanup_call_counter: AtomicUsize,
}

impl RecoverableWriter for TestRecoverableWriter {
    fn open(&self, path: &Path) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        RecoverableWriter::open(&self.local, path)
    }

    fn recover(
        &self,
        resumable: &dyn ResumeRecoverable,
    ) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        RecoverableWriter::recover(&self.local, resumable)
    }

    fn requires_cleanup_of_recoverable_state(&self) -> bool {
        true
    }

    fn cleanup_recoverable_state(&self, _resumable: &dyn ResumeRecoverable) -> io::Result<bool> {
        self.cleanup_call_counter.fetch_add(1, Ordering::SeqCst);
        Ok(false)
    }

    fn recover_for_commit(
        &self,
        resumable: &dyn koral_connector_api::fs::CommitRecoverable,
    ) -> io::Result<Box<dyn koral_connector_api::fs::RecoverableCommitter>> {
        RecoverableWriter::recover_for_commit(&self.local, resumable)
    }

    fn get_commit_recoverable_serializer(
        &self,
    ) -> koral_connector_api::fs::CommitRecoverableSerializer {
        self.local.get_commit_recoverable_serializer()
    }

    fn get_resume_recoverable_serializer(
        &self,
    ) -> koral_connector_api::fs::ResumeRecoverableSerializer {
        self.local.get_resume_recoverable_serializer()
    }

    fn supports_resume(&self) -> bool {
        RecoverableWriter::supports_resume(&self.local)
    }
}

fn recoverable_writer() -> Arc<dyn RecoverableWriter> {
    Arc::new(TestRecoverableWriter {
        local: LocalRecoverableWriter::new(Arc::new(StdFileSystem)),
        cleanup_call_counter: AtomicUsize::new(0),
    })
}

fn bucket_path(dir: &tempfile::TempDir) -> Path {
    Path::from_local_file(dir.path()).unwrap()
}

fn create_bucket(
    writer: Arc<dyn RecoverableWriter>,
    bucket_path: Path,
    rolling_policy: Arc<dyn RollingPolicy<String, String>>,
    output_file_config: OutputFileConfig,
) -> FileWriterBucket<String> {
    FileWriterBucket::get_new(
        BUCKET_ID.to_owned(),
        bucket_path,
        Arc::new(RowWiseBucketWriter::new(
            writer,
            Arc::new(SimpleStringEncoder::new()),
        )),
        rolling_policy,
        output_file_config,
    )
}

fn default_policy() -> Arc<dyn RollingPolicy<String, String>> {
    Arc::new(DefaultRollingPolicy::<String, String>::builder().build())
}

fn on_checkpoint_policy() -> Arc<dyn RollingPolicy<String, String>> {
    Arc::new(OnCheckpointRollingPolicy::build())
}

fn compare_number_of_pending_and_in_progress(
    committables: &[FileSinkCommittable],
    expected_pending_files: usize,
    expected_in_progress_files: usize,
) {
    let pending = committables
        .iter()
        .filter(|committable| committable.get_pending_file().is_some())
        .count();
    let in_progress = committables
        .iter()
        .filter(|committable| committable.get_in_progress_file_to_cleanup().is_some())
        .count();
    assert_eq!(pending, expected_pending_files);
    assert_eq!(in_progress, expected_in_progress_files);
}

fn stub_bucket(supports_resume: bool, state: &FileWriterBucketState) -> FileWriterBucket<String> {
    FileWriterBucket::restore(
        Arc::new(RowWiseBucketWriter::new(
            Arc::new(StubWriter { supports_resume }),
            Arc::new(SimpleStringEncoder::new()),
        )),
        default_policy(),
        state,
        OutputFileConfig::builder().build(),
    )
    .unwrap()
}

fn restored_bucket_with_only_in_progress_part(supports_resume: bool) -> FileWriterBucket<String> {
    let state = FileWriterBucketState::new(
        "test",
        Path::new("file:///fake/fakefile").unwrap(),
        12345,
        Some(Arc::new(OutputStreamBasedInProgressFileRecoverable::new(
            Arc::new(NoOpRecoverable),
            None,
        ))),
    );
    stub_bucket(supports_resume, &state)
}

#[test]
fn on_checkpoint_no_pending_recoverable() {
    let dir = tempfile::tempdir().unwrap();
    let path = bucket_path(&dir);
    let mut bucket = create_bucket(
        recoverable_writer(),
        path.clone(),
        default_policy(),
        OutputFileConfig::builder().build(),
    );
    bucket.write(&"test-element".to_owned(), 0).unwrap();
    let committables = bucket.prepare_commit(false).unwrap();
    let state = bucket.snapshot_state().unwrap();
    compare_number_of_pending_and_in_progress(&committables, 0, 0);
    assert_eq!(state.get_bucket_id(), BUCKET_ID);
    assert_eq!(state.get_bucket_path(), &path);
    assert!(
        state.get_in_progress_file_recoverable().is_some(),
        "The bucket should have in-progress recoverable"
    );
}

#[test]
fn on_checkpoint_rolling_on_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = bucket_path(&dir);
    let mut bucket = create_bucket(
        recoverable_writer(),
        path.clone(),
        on_checkpoint_policy(),
        OutputFileConfig::builder().build(),
    );
    bucket.write(&"test-element".to_owned(), 0).unwrap();
    let committables = bucket.prepare_commit(false).unwrap();
    let state = bucket.snapshot_state().unwrap();
    compare_number_of_pending_and_in_progress(&committables, 1, 0);
    assert_eq!(state.get_bucket_id(), BUCKET_ID);
    assert_eq!(state.get_bucket_path(), &path);
    assert!(
        state.get_in_progress_file_recoverable().is_none(),
        "The bucket should not have in-progress recoverable"
    );
}

#[test]
fn on_checkpoint_multiple_pending_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = bucket_path(&dir);
    let mut bucket = create_bucket(
        recoverable_writer(),
        path.clone(),
        Arc::new(EachElementRollingPolicy),
        OutputFileConfig::builder().build(),
    );
    for _ in 0..3 {
        bucket.write(&"test-element".to_owned(), 0).unwrap();
    }
    let committables = bucket.prepare_commit(false).unwrap();
    let state = bucket.snapshot_state().unwrap();
    compare_number_of_pending_and_in_progress(&committables, 2, 0);
    assert_eq!(state.get_bucket_id(), BUCKET_ID);
    assert_eq!(state.get_bucket_path(), &path);
    assert!(state.get_in_progress_file_recoverable().is_some());
}

#[test]
fn on_checkpoint_with_in_progress_file_to_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let path = bucket_path(&dir);
    let mut bucket = create_bucket(
        recoverable_writer(),
        path.clone(),
        default_policy(),
        OutputFileConfig::builder().build(),
    );
    bucket.write(&"test-element".to_owned(), 0).unwrap();
    bucket.prepare_commit(false).unwrap();
    bucket.snapshot_state().unwrap();
    bucket.write(&"test-element".to_owned(), 0).unwrap();
    let committables = bucket.prepare_commit(false).unwrap();
    let state = bucket.snapshot_state().unwrap();
    compare_number_of_pending_and_in_progress(&committables, 0, 1);
    assert_eq!(state.get_bucket_id(), BUCKET_ID);
    assert_eq!(state.get_bucket_path(), &path);
    assert!(state.get_in_progress_file_recoverable().is_some());
}

#[test]
fn flush() {
    let dir = tempfile::tempdir().unwrap();
    let mut bucket = create_bucket(
        recoverable_writer(),
        bucket_path(&dir),
        default_policy(),
        OutputFileConfig::builder().build(),
    );
    bucket.write(&"test-element".to_owned(), 0).unwrap();
    let committables = bucket.prepare_commit(true).unwrap();
    compare_number_of_pending_and_in_progress(&committables, 1, 0);
    assert!(
        bucket.get_in_progress_part().is_none(),
        "The bucket should not have in-progress part after flushed"
    );
}

#[test]
fn rolling_on_processing_time() {
    let dir = tempfile::tempdir().unwrap();
    let policy: Arc<dyn RollingPolicy<String, String>> = Arc::new(
        DefaultRollingPolicy::<String, String>::builder()
            .with_rollover_interval(Duration::from_millis(10))
            .build(),
    );
    let mut bucket = create_bucket(
        recoverable_writer(),
        bucket_path(&dir),
        policy,
        OutputFileConfig::builder().build(),
    );
    bucket.write(&"test-element".to_owned(), 11).unwrap();
    bucket.write(&"test-element".to_owned(), 12).unwrap();
    bucket.on_processing_time(20).unwrap();
    assert!(
        bucket.get_in_progress_part().is_some(),
        "The bucket should not roll since interval is not reached"
    );
    bucket.write(&"test-element".to_owned(), 21).unwrap();
    bucket.on_processing_time(21).unwrap();
    assert!(
        bucket.get_in_progress_part().is_none(),
        "The bucket should roll since interval is reached"
    );
    let committables = bucket.prepare_commit(false).unwrap();
    compare_number_of_pending_and_in_progress(&committables, 1, 0);
}

/// `testTableRollingOnProcessingTime` with the intervals of the table sink's policy (rollover 20,
/// inactivity 10), which is a `DefaultRollingPolicy` here.
#[test]
fn rolling_on_processing_time_with_rollover_and_inactivity() {
    let dir = tempfile::tempdir().unwrap();
    let policy: Arc<dyn RollingPolicy<String, String>> = Arc::new(
        DefaultRollingPolicy::<String, String>::builder()
            .with_rollover_interval(Duration::from_millis(20))
            .with_inactivity_interval(Duration::from_millis(10))
            .build(),
    );
    let mut bucket = create_bucket(
        recoverable_writer(),
        bucket_path(&dir),
        policy,
        OutputFileConfig::builder().build(),
    );
    bucket.write(&"test-element".to_owned(), 11).unwrap();
    bucket.write(&"test-element".to_owned(), 12).unwrap();
    bucket.on_processing_time(21).unwrap();
    assert!(
        bucket.get_in_progress_part().is_some(),
        "The bucket should not roll since interval and inactivity not reached"
    );
    bucket.on_processing_time(22).unwrap();
    assert!(
        bucket.get_in_progress_part().is_none(),
        "The bucket should roll since inactivity is reached"
    );
    bucket.write(&"test-element".to_owned(), 11).unwrap();
    bucket.write(&"test-element".to_owned(), 21).unwrap();
    bucket.on_processing_time(30).unwrap();
    assert!(
        bucket.get_in_progress_part().is_some(),
        "The bucket should not roll since interval and inactivity not reached"
    );
    bucket.on_processing_time(31).unwrap();
    assert!(
        bucket.get_in_progress_part().is_none(),
        "The bucket should roll since interval is reached"
    );
    let committables = bucket.prepare_commit(false).unwrap();
    compare_number_of_pending_and_in_progress(&committables, 2, 0);
}

#[test]
fn restore_with_in_progress_file_not_support_resume() {
    let mut bucket = restored_bucket_with_only_in_progress_part(false);
    assert!(
        bucket.get_in_progress_part().is_none(),
        "The in-progress file should be pre-committed"
    );
    let committables = bucket.prepare_commit(false).unwrap();
    let state = bucket.snapshot_state().unwrap();
    compare_number_of_pending_and_in_progress(&committables, 1, 0);
    assert!(state.get_in_progress_file_recoverable().is_none());
}

#[test]
fn restore_with_in_progress_file_support_resume() {
    let mut bucket = restored_bucket_with_only_in_progress_part(true);
    assert!(
        bucket.get_in_progress_part().is_some(),
        "The in-progress file should be recovered"
    );
    let committables = bucket.prepare_commit(false).unwrap();
    let state = bucket.snapshot_state().unwrap();
    compare_number_of_pending_and_in_progress(&committables, 0, 0);
    assert!(state.get_in_progress_file_recoverable().is_some());
}

#[test]
fn restoring_with_only_pending_files() {
    const NO_OF_PENDING_FILE_CHECKPOINTS: i64 = 4;
    let mut pending_parts_per_checkpoint: BTreeMap<i64, Vec<Arc<dyn PendingFileRecoverable>>> =
        BTreeMap::new();
    for checkpoint_id in 0..NO_OF_PENDING_FILE_CHECKPOINTS {
        pending_parts_per_checkpoint.insert(
            checkpoint_id,
            vec![Arc::new(OutputStreamBasedPendingFileRecoverable::new(
                Arc::new(NoOpRecoverable),
                None,
                -1,
            ))],
        );
    }
    let state = FileWriterBucketState::with_pending_file_recoverables(
        "test",
        Path::new("file:///fake/fakefile").unwrap(),
        12345,
        None,
        pending_parts_per_checkpoint,
    );
    let mut bucket = stub_bucket(true, &state);
    assert!(bucket.get_in_progress_part().is_none());
    assert_eq!(bucket.get_pending_files().len(), 4);
    let committables = bucket.prepare_commit(false).unwrap();
    bucket.snapshot_state().unwrap();
    compare_number_of_pending_and_in_progress(&committables, 4, 0);
}

#[test]
fn merge_with_in_progress_file_not_support_resume() {
    let mut bucket1 = restored_bucket_with_only_in_progress_part(false);
    let bucket2 = restored_bucket_with_only_in_progress_part(false);
    bucket1.merge(bucket2).unwrap();
    assert!(bucket1.get_in_progress_part().is_none());
    let committables = bucket1.prepare_commit(false).unwrap();
    let state = bucket1.snapshot_state().unwrap();
    compare_number_of_pending_and_in_progress(&committables, 2, 0);
    assert!(state.get_in_progress_file_recoverable().is_none());
}

#[test]
fn merge_with_in_progress_file_support_resume() {
    let mut bucket1 = restored_bucket_with_only_in_progress_part(true);
    let bucket2 = restored_bucket_with_only_in_progress_part(true);
    bucket1.merge(bucket2).unwrap();
    assert!(
        bucket1.get_in_progress_part().is_some(),
        "The in-progress file should be recovered"
    );
    let committables = bucket1.prepare_commit(false).unwrap();
    let state = bucket1.snapshot_state().unwrap();
    compare_number_of_pending_and_in_progress(&committables, 1, 0);
    assert!(state.get_in_progress_file_recoverable().is_some());
}

// ---- FileWriterTest ----

fn create_writer_with(
    base_path: &Path,
    bucket_assigner: Arc<dyn BucketAssigner<String, String>>,
    rolling_policy: Arc<dyn RollingPolicy<String, String>>,
    output_file_config: OutputFileConfig,
    processing_time_service: Rc<ManuallyTriggeredProcessingTimeService>,
    bucket_check_interval: i64,
) -> FileWriter<String> {
    FileWriter::new(
        base_path.clone(),
        bucket_assigner,
        Arc::new(DefaultFileWriterBucketFactory),
        Arc::new(RowWiseBucketWriter::new(
            <dyn FileSystem>::get(base_path.to_uri())
                .unwrap()
                .create_recoverable_writer()
                .unwrap(),
            Arc::new(SimpleStringEncoder::new()),
        )),
        rolling_policy,
        output_file_config,
        processing_time_service,
        bucket_check_interval,
    )
}

use std::rc::Rc;

fn create_writer(
    base_path: &Path,
    rolling_policy: Arc<dyn RollingPolicy<String, String>>,
    output_file_config: OutputFileConfig,
) -> FileWriter<String> {
    create_writer_with(
        base_path,
        Arc::new(StringIdentityBucketAssigner),
        rolling_policy,
        output_file_config,
        ManuallyTriggeredProcessingTimeService::new(),
        10,
    )
}

fn restore_writer(
    states: &[FileWriterBucketState],
    base_path: &Path,
    rolling_policy: Arc<dyn RollingPolicy<String, String>>,
    output_file_config: OutputFileConfig,
) -> FileWriter<String> {
    let mut writer = create_writer(base_path, rolling_policy, output_file_config);
    writer.initialize_state(states).unwrap();
    writer
}

fn part_config() -> OutputFileConfig {
    OutputFileConfig::new("part-", "")
}

#[test]
fn pre_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = bucket_path(&dir);
    let mut writer = create_writer(&path, on_checkpoint_policy(), part_config());
    for element in ["test1", "test1", "test2", "test2", "test3"] {
        writer
            .write(&element.to_owned(), &ContextImpl::new())
            .unwrap();
    }
    assert_eq!(writer.prepare_commit().unwrap().len(), 3);
}

#[test]
fn snapshot_and_restore() {
    let dir = tempfile::tempdir().unwrap();
    let path = bucket_path(&dir);
    let mut writer = create_writer(&path, default_policy(), part_config());
    for element in ["test1", "test2", "test3"] {
        writer
            .write(&element.to_owned(), &ContextImpl::new())
            .unwrap();
    }
    assert_eq!(writer.with_active_buckets(|buckets| buckets.len()), 3);
    writer.prepare_commit().unwrap();
    let states = writer.snapshot_state(1).unwrap();
    assert_eq!(states.len(), 3);

    let writer = restore_writer(&states, &path, on_checkpoint_policy(), part_config());
    writer.with_active_buckets(|buckets| {
        let mut ids: Vec<&String> = buckets.keys().collect();
        ids.sort();
        assert_eq!(ids, ["test1", "test2", "test3"]);
        for bucket in buckets.values() {
            assert!(
                bucket.get_in_progress_part().is_some(),
                "The in-progress file should be recovered"
            );
        }
    });
}

#[test]
fn merging_for_rescaling() {
    let dir = tempfile::tempdir().unwrap();
    let path = bucket_path(&dir);
    let mut first = create_writer(&path, default_policy(), part_config());
    for element in ["test1", "test2", "test3"] {
        first
            .write(&element.to_owned(), &ContextImpl::new())
            .unwrap();
    }
    first.prepare_commit().unwrap();
    let first_state = first.snapshot_state(1).unwrap();

    let mut second = create_writer(&path, default_policy(), part_config());
    for element in ["test1", "test2"] {
        second
            .write(&element.to_owned(), &ContextImpl::new())
            .unwrap();
    }
    second.prepare_commit().unwrap();
    let second_state = second.snapshot_state(1).unwrap();

    let merged: Vec<FileWriterBucketState> = first_state.into_iter().chain(second_state).collect();
    let restored = restore_writer(&merged, &path, default_policy(), part_config());
    restored.with_active_buckets(|buckets| {
        assert_eq!(buckets.len(), 3);
        for bucket_id in ["test1", "test2"] {
            let bucket = &buckets[bucket_id];
            assert!(bucket.get_in_progress_part().is_some());
            assert_eq!(bucket.get_pending_files().len(), 1);
        }
        let bucket = &buckets["test3"];
        assert!(bucket.get_in_progress_part().is_some());
        assert_eq!(bucket.get_pending_files().len(), 0);
    });
}

#[test]
fn bucket_is_removed_when_not_active() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = create_writer(&bucket_path(&dir), on_checkpoint_policy(), part_config());
    writer
        .write(&"test".to_owned(), &ContextImpl::new())
        .unwrap();
    writer.prepare_commit().unwrap();
    writer.snapshot_state(1).unwrap();
    writer.prepare_commit().unwrap();
    assert!(writer.with_active_buckets(|buckets| buckets.is_empty()));
}

#[test]
fn on_processing_time() {
    let dir = tempfile::tempdir().unwrap();
    let service = ManuallyTriggeredProcessingTimeService::new();
    service.advance_to(10);
    let policy: Arc<dyn RollingPolicy<String, String>> = Arc::new(
        DefaultRollingPolicy::<String, String>::builder()
            .with_rollover_interval(Duration::from_millis(10))
            .build(),
    );
    let mut writer = create_writer_with(
        &bucket_path(&dir),
        Arc::new(StringIdentityBucketAssigner),
        policy,
        part_config(),
        Rc::clone(&service),
        5,
    );
    writer.initialize_state(&[]).unwrap();
    writer
        .write(&"test1".to_owned(), &ContextImpl::new())
        .unwrap();
    service.advance_to(15);
    writer
        .write(&"test2".to_owned(), &ContextImpl::new())
        .unwrap();
    service.advance_to(20);
    writer.with_active_buckets(|buckets| {
        let test1 = &buckets["test1"];
        assert!(
            test1.get_in_progress_part().is_none(),
            "The in-progress part of test1 should be rolled"
        );
        assert_eq!(test1.get_pending_files().len(), 1);
        let test2 = &buckets["test2"];
        assert!(
            test2.get_in_progress_part().is_some(),
            "The in-progress part of test2 should not be rolled"
        );
        assert_eq!(test2.get_pending_files().len(), 0);
    });

    service.advance_to(30);
    writer.prepare_commit().unwrap();
    writer
        .write(&"test1".to_owned(), &ContextImpl::new())
        .unwrap();
    service.advance_to(35);
    writer
        .write(&"test2".to_owned(), &ContextImpl::new())
        .unwrap();
    service.advance_to(40);
    writer.with_active_buckets(|buckets| {
        let test1 = &buckets["test1"];
        assert!(test1.get_in_progress_part().is_none());
        assert_eq!(test1.get_pending_files().len(), 1);
        let test2 = &buckets["test2"];
        assert!(test2.get_in_progress_part().is_some());
        assert_eq!(test2.get_pending_files().len(), 0);
    });
}

/// `VerifyingBucketAssigner`.
struct VerifyingBucketAssigner {
    expected_timestamp: Option<i64>,
    expected_watermark: i64,
    expected_processing_time: i64,
}

impl BucketAssigner<String, String> for VerifyingBucketAssigner {
    fn get_bucket_id(&self, element: &String, context: &dyn BucketAssignerContext) -> String {
        assert_eq!(context.timestamp(), self.expected_timestamp);
        assert_eq!(
            context.current_processing_time(),
            self.expected_processing_time
        );
        assert_eq!(context.current_watermark(), self.expected_watermark);
        element.clone()
    }

    fn get_serializer(&self) -> BucketIdSerializer<String> {
        Arc::new(SimpleVersionedStringSerializer)
    }
}

fn correct_timestamp_passing_in_context(
    timestamp: Option<i64>,
    watermark: i64,
    processing_time: i64,
) {
    let dir = tempfile::tempdir().unwrap();
    let service = ManuallyTriggeredProcessingTimeService::new();
    service.advance_to(processing_time);
    let policy: Arc<dyn RollingPolicy<String, String>> = Arc::new(
        DefaultRollingPolicy::<String, String>::builder()
            .with_rollover_interval(Duration::from_millis(10))
            .build(),
    );
    let mut writer = create_writer_with(
        &bucket_path(&dir),
        Arc::new(VerifyingBucketAssigner {
            expected_timestamp: timestamp,
            expected_watermark: watermark,
            expected_processing_time: processing_time,
        }),
        policy,
        part_config(),
        service,
        5,
    );
    writer.initialize_state(&[]).unwrap();
    writer
        .write(
            &"test".to_owned(),
            &ContextImpl {
                watermark,
                timestamp,
            },
        )
        .unwrap();
}

#[test]
fn context_passing_normal_execution() {
    correct_timestamp_passing_in_context(Some(1), 2, 3);
}

#[test]
fn context_passing_null_timestamp() {
    correct_timestamp_passing_in_context(None, 4, 5);
}

#[test]
fn a_bucket_check_interval_that_is_not_positive_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let result = std::panic::catch_unwind(|| {
        create_writer_with(
            &bucket_path(&dir),
            Arc::new(StringIdentityBucketAssigner),
            default_policy(),
            part_config(),
            ManuallyTriggeredProcessingTimeService::new(),
            0,
        )
    });
    let payload = result.err().expect("the interval is refused");
    assert_eq!(
        payload.downcast_ref::<&str>().copied(),
        Some("Bucket checking interval for processing time should be positive.")
    );
}

/// `assembleNewPartPath`: the part file is `<prefix>-<unique id of the bucket>-<counter><suffix>`
/// below the bucket path, with the counter of the bucket going up by one per part file.
#[test]
fn part_files_are_named_with_the_prefix_the_unique_id_the_counter_and_the_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let path = bucket_path(&dir);
    let mut bucket = create_bucket(
        recoverable_writer(),
        path.clone(),
        Arc::new(EachElementRollingPolicy),
        OutputFileConfig::new("data", ".csv"),
    );
    for _ in 0..3 {
        bucket.write(&"element".to_owned(), 0).unwrap();
    }
    assert_eq!(bucket.get_part_counter(), 3);
    let committables = bucket.prepare_commit(false).unwrap();
    let names: Vec<String> = committables
        .iter()
        .filter_map(|committable| committable.get_pending_file())
        .map(|pending| pending.get_path().unwrap().get_name().to_owned())
        .collect();
    let unique_id = bucket.get_unique_id();
    assert_eq!(
        names,
        [
            format!("data-{unique_id}-0.csv"),
            format!("data-{unique_id}-1.csv"),
        ]
    );
    let parent = committables[0]
        .get_pending_file()
        .unwrap()
        .get_path()
        .unwrap()
        .get_parent()
        .unwrap()
        .unwrap();
    assert_eq!(parent.get_path(), path.get_path().trim_end_matches('/'));
}

// ---- states of a bucket and of a writer that nothing else asserts ----

/// A rolling policy that counts how often it is asked at a checkpoint.
struct CountingPolicy {
    asked: AtomicUsize,
}

impl RollingPolicy<String, String> for CountingPolicy {
    fn should_roll_on_checkpoint(&self, _: &dyn PartFileInfo<String>) -> io::Result<bool> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        Ok(false)
    }

    fn should_roll_on_event(&self, _: &dyn PartFileInfo<String>, _: &String) -> io::Result<bool> {
        Ok(false)
    }

    fn should_roll_on_processing_time(
        &self,
        _: &dyn PartFileInfo<String>,
        _: i64,
    ) -> io::Result<bool> {
        Ok(false)
    }
}

/// `rollingPolicy.shouldRollOnCheckpoint(inProgressPart) || endOfInput`: the policy is asked
/// also when the input ended.
#[test]
fn the_rolling_policy_is_asked_at_the_end_of_the_input_too() {
    let dir = tempfile::tempdir().unwrap();
    let policy = Arc::new(CountingPolicy {
        asked: AtomicUsize::new(0),
    });
    let mut bucket = create_bucket(
        recoverable_writer(),
        bucket_path(&dir),
        Arc::clone(&policy) as Arc<dyn RollingPolicy<String, String>>,
        OutputFileConfig::builder().build(),
    );
    bucket.write(&"element".to_owned(), 0).unwrap();
    let committables = bucket.prepare_commit(true).unwrap();
    assert_eq!(policy.asked.load(Ordering::SeqCst), 1);
    compare_number_of_pending_and_in_progress(&committables, 1, 0);
}

/// The size of a pending file is the position of the stream when it was closed.
#[test]
fn a_pending_file_has_the_size_of_what_was_written() {
    let dir = tempfile::tempdir().unwrap();
    let mut bucket = create_bucket(
        recoverable_writer(),
        bucket_path(&dir),
        default_policy(),
        OutputFileConfig::builder().build(),
    );
    bucket.write(&"test-element".to_owned(), 0).unwrap();
    let committables = bucket.prepare_commit(true).unwrap();
    assert_eq!(
        committables[0].get_pending_file().unwrap().get_size(),
        "test-element\n".len() as i64
    );
}

#[test]
fn merging_buckets_of_different_paths_is_refused() {
    let first = restored_bucket_with_only_in_progress_part(true);
    let dir = tempfile::tempdir().unwrap();
    let other = create_bucket(
        recoverable_writer(),
        bucket_path(&dir),
        default_policy(),
        OutputFileConfig::builder().build(),
    );
    let mut first = first;
    let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = first.merge(other);
    }));
    assert!(refused.is_err());
}

#[test]
fn the_creation_time_of_an_in_progress_file_is_kept_across_a_restore_and_a_snapshot() {
    let mut restored = restored_bucket_with_only_in_progress_part(true);
    assert_eq!(
        restored.get_in_progress_part().unwrap().get_creation_time(),
        12345
    );
    let state = restored.snapshot_state().unwrap();
    assert_eq!(state.get_in_progress_file_creation_time(), 12345);

    // Without an open part file the state carries `Long.MAX_VALUE`.
    let dir = tempfile::tempdir().unwrap();
    let mut empty = create_bucket(
        recoverable_writer(),
        bucket_path(&dir),
        default_policy(),
        OutputFileConfig::builder().build(),
    );
    assert_eq!(
        empty
            .snapshot_state()
            .unwrap()
            .get_in_progress_file_creation_time(),
        i64::MAX
    );
}

fn stub_file_writer(
    resume: bool,
    service: Rc<ManuallyTriggeredProcessingTimeService>,
) -> FileWriter<String> {
    FileWriter::new(
        Path::new("file:///fake").unwrap(),
        Arc::new(StringIdentityBucketAssigner),
        Arc::new(DefaultFileWriterBucketFactory),
        Arc::new(RowWiseBucketWriter::new(
            Arc::new(StubWriter {
                supports_resume: resume,
            }),
            Arc::new(SimpleStringEncoder::new()),
        )),
        default_policy(),
        part_config(),
        service,
        5,
    )
}

/// A restored bucket with only pending files is still active: its files are handed to the
/// committer before the bucket is dropped.
#[test]
fn a_restored_bucket_with_only_pending_files_is_kept_until_they_are_committables() {
    let mut pending: BTreeMap<i64, Vec<Arc<dyn PendingFileRecoverable>>> = BTreeMap::new();
    pending.insert(
        3,
        vec![Arc::new(OutputStreamBasedPendingFileRecoverable::new(
            Arc::new(NoOpRecoverable),
            None,
            -1,
        ))],
    );
    let state = FileWriterBucketState::with_pending_file_recoverables(
        "test",
        Path::new("file:///fake/fakefile").unwrap(),
        12345,
        None,
        pending,
    );
    let mut writer = stub_file_writer(true, ManuallyTriggeredProcessingTimeService::new());
    writer.initialize_state(&[state]).unwrap();
    assert_eq!(writer.prepare_commit().unwrap().len(), 1);
    // The bucket has nothing left at the next preparation, and is dropped then.
    assert!(writer.prepare_commit().unwrap().is_empty());
    assert!(writer.with_active_buckets(|buckets| buckets.is_empty()));
}

/// The inspection timer is registered again also when there is no bucket to inspect.
#[test]
fn the_bucket_inspection_timer_is_registered_again_without_buckets() {
    let service = ManuallyTriggeredProcessingTimeService::new();
    let mut writer = stub_file_writer(true, Rc::clone(&service));
    writer.initialize_state(&[]).unwrap();
    assert_eq!(service.num_active_timers(), 1);
    service.advance_to(5);
    assert_eq!(service.num_active_timers(), 1);
    service.advance_to(10);
    assert_eq!(service.num_active_timers(), 1);
}

#[test]
fn closing_the_writer_disposes_the_open_part_files() {
    let closes = Arc::new(AtomicUsize::new(0));
    let mut writer = FileWriter::new(
        Path::new("file:///fake").unwrap(),
        Arc::new(StringIdentityBucketAssigner),
        Arc::new(DefaultFileWriterBucketFactory),
        Arc::new(RowWiseBucketWriter::new(
            Arc::new(CloseCountingWriter {
                closes: Arc::clone(&closes),
            }),
            Arc::new(SimpleStringEncoder::new()),
        )),
        default_policy(),
        part_config(),
        ManuallyTriggeredProcessingTimeService::new(),
        5,
    );
    writer.write(&"a".to_owned(), &ContextImpl::new()).unwrap();
    writer.write(&"b".to_owned(), &ContextImpl::new()).unwrap();
    assert_eq!(closes.load(Ordering::SeqCst), 0);
    writer.close();
    assert_eq!(closes.load(Ordering::SeqCst), 2);
}
