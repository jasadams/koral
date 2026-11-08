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

//! Flink's `FileSinkTest`, and the row-format and bulk-format sinks end to end on real files
//! through the serialized writer states and committables.

mod sink_support;

use koral_connector_api::fs::Path;
use koral_connector_api::io::SimpleVersionedSerialization;
use koral_connector_files::sink::filesystem::{
    BasePathBucketAssigner, BulkWriter, BulkWriterFactory, OnCheckpointRollingPolicy,
    OutputFileConfig, PartOutputStream,
};
use koral_connector_files::sink::writer::FileWriterBucketState;
use koral_connector_files::sink::{Encoder, FileSink, FileSinkCommittable, SimpleStringEncoder};
use sink_support::*;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

fn base(dir: &tempfile::TempDir) -> Path {
    Path::from_local_file(dir.path()).unwrap()
}

fn file_contents(dir: &tempfile::TempDir) -> Vec<(String, String)> {
    let mut found: Vec<(String, String)> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_string_lossy().into_owned(),
                std::fs::read_to_string(entry.path()).unwrap(),
            )
        })
        .collect();
    found.sort();
    found
}

/// `IntegerFileSinkTestDataUtils.IntEncoder`.
struct IntEncoder;

impl Encoder<i32> for IntEncoder {
    fn encode(&self, element: &i32, stream: &mut dyn Write) -> io::Result<()> {
        stream.write_all(&element.to_be_bytes())
    }
}

#[test]
fn create_file_writer_with_timer_registered() {
    let service = ManuallyTriggeredProcessingTimeService::new();
    let sink: FileSink<i32> =
        FileSink::for_row_format(Path::new("mock").unwrap(), Arc::new(IntEncoder))
            .with_rolling_policy(Arc::new(PartSizeAndCheckpointRollingPolicy {
                max_part_size: 1024,
                rolling_on_checkpoint: true,
            }))
            .build();
    let _writer = sink.create_file_writer(service.clone()).unwrap();
    assert_eq!(service.num_active_timers(), 1);
}

#[test]
fn a_row_format_sink_writes_commits_and_restores_through_serialized_state() {
    let dir = tempfile::tempdir().unwrap();
    let sink: FileSink<String> =
        FileSink::for_row_format(base(&dir), Arc::new(SimpleStringEncoder::new()))
            .with_bucket_assigner(Arc::new(BasePathBucketAssigner::new()))
            .with_output_file_config(OutputFileConfig::new("data", ".txt"))
            .build();
    let service = ManuallyTriggeredProcessingTimeService::new();
    let mut writer = sink.create_file_writer(service.clone()).unwrap();
    writer.write(&"a".to_owned(), &ContextImpl::new()).unwrap();
    writer.write(&"b".to_owned(), &ContextImpl::new()).unwrap();

    // A snapshot of the open file, through the state serializer.
    let state_serializer = sink.get_writer_state_serializer().unwrap();
    let states = writer.snapshot_state(1).unwrap();
    assert_eq!(states.len(), 1);
    let bytes =
        SimpleVersionedSerialization::write_version_and_serialize(&state_serializer, &states[0])
            .unwrap();
    // More rows after the snapshot, then the writer is lost.
    writer
        .write(&"lost".to_owned(), &ContextImpl::new())
        .unwrap();
    drop(writer);

    let restored: FileWriterBucketState =
        SimpleVersionedSerialization::read_version_and_deserialize(&state_serializer, &bytes)
            .unwrap();
    let mut writer = sink.restore_writer(service, &[restored]).unwrap();
    writer.write(&"c".to_owned(), &ContextImpl::new()).unwrap();
    writer.flush(true).unwrap();
    let committables = writer.prepare_commit().unwrap();
    let committer = sink.create_file_committer().unwrap();
    let committable_serializer = sink.get_committable_serializer().unwrap();
    for committable in &committables {
        let bytes = SimpleVersionedSerialization::write_version_and_serialize(
            &committable_serializer,
            committable,
        )
        .unwrap();
        let committable: FileSinkCommittable =
            SimpleVersionedSerialization::read_version_and_deserialize(
                &committable_serializer,
                &bytes,
            )
            .unwrap();
        committer.commit_committable(&committable).unwrap();
    }
    let contents = file_contents(&dir);
    assert_eq!(contents.len(), 1, "{contents:?}");
    assert!(contents[0].0.starts_with("data-") && contents[0].0.ends_with("-0.txt"));
    assert_eq!(
        contents[0].1, "a\nb\nc\n",
        "the row after the snapshot is cut"
    );
}

/// A bulk writer that records its calls, as the format libraries do.
struct RecordingBulkWriter {
    out: PartOutputStream,
    calls: Arc<Mutex<Vec<String>>>,
}

impl BulkWriter<String> for RecordingBulkWriter {
    fn add_element(&mut self, element: &String) -> io::Result<()> {
        self.calls.lock().unwrap().push(format!("add {element}"));
        write!(self.out, "<{element}>")
    }

    fn flush(&mut self) -> io::Result<()> {
        self.calls.lock().unwrap().push("flush".to_owned());
        Ok(())
    }

    fn finish(&mut self) -> io::Result<()> {
        self.calls.lock().unwrap().push("finish".to_owned());
        write!(self.out, "END")
    }
}

struct RecordingFactory {
    calls: Arc<Mutex<Vec<String>>>,
}

impl BulkWriterFactory<String> for RecordingFactory {
    fn create(&self, out: PartOutputStream) -> io::Result<Box<dyn BulkWriter<String>>> {
        self.calls.lock().unwrap().push("create".to_owned());
        Ok(Box::new(RecordingBulkWriter {
            out,
            calls: Arc::clone(&self.calls),
        }))
    }
}

#[test]
fn a_bulk_format_sink_flushes_and_finishes_a_file_when_it_closes_it() {
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let sink: FileSink<String> = FileSink::for_bulk_format(
        base(&dir),
        Arc::new(RecordingFactory {
            calls: Arc::clone(&calls),
        }),
    )
    .with_bucket_assigner(Arc::new(BasePathBucketAssigner::new()))
    .build();
    let mut writer = sink
        .create_file_writer(ManuallyTriggeredProcessingTimeService::new())
        .unwrap();
    writer.write(&"x".to_owned(), &ContextImpl::new()).unwrap();
    writer.write(&"y".to_owned(), &ContextImpl::new()).unwrap();
    // The default rolling policy of a bulk format rolls on every checkpoint.
    let committables = writer.prepare_commit().unwrap();
    assert_eq!(committables.len(), 1);
    let committer = sink.create_file_committer().unwrap();
    committer.commit_committable(&committables[0]).unwrap();
    assert_eq!(
        *calls.lock().unwrap(),
        ["create", "add x", "add y", "flush", "finish"]
    );
    let contents = file_contents(&dir);
    assert_eq!(contents.len(), 1);
    assert_eq!(contents[0].1, "<x><y>END");
}

#[test]
fn a_bulk_part_writer_cannot_be_paused() {
    let dir = tempfile::tempdir().unwrap();
    let sink: FileSink<String> = FileSink::for_bulk_format(
        base(&dir),
        Arc::new(RecordingFactory {
            calls: Arc::default(),
        }),
    )
    .with_bucket_assigner(Arc::new(BasePathBucketAssigner::new()))
    .with_rolling_policy(OnCheckpointRollingPolicy::build())
    .build();
    let mut writer = sink
        .create_file_writer(ManuallyTriggeredProcessingTimeService::new())
        .unwrap();
    writer.write(&"x".to_owned(), &ContextImpl::new()).unwrap();
    // A snapshot with a file still open asks the bulk part writer to persist.
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = writer.snapshot_state(1);
    }))
    .expect_err("persist panics");
    let message = payload
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned());
    assert_eq!(
        message.as_deref(),
        Some(
            "java.lang.UnsupportedOperationException: Bulk Part Writers do not support \"pause and resume\" operations."
        )
    );
}

#[test]
fn a_write_to_a_part_file_after_it_was_closed_fails() {
    let dir = tempfile::tempdir().unwrap();
    let sink: FileSink<String> =
        FileSink::for_row_format(base(&dir), Arc::new(SimpleStringEncoder::new()))
            .with_bucket_assigner(Arc::new(BasePathBucketAssigner::new()))
            .build();
    let mut part = sink
        .create_bucket_writer()
        .unwrap()
        .open_new_in_progress_file(
            &String::new(),
            &Path::with_child(&base(&dir), "f").unwrap(),
            0,
        )
        .unwrap();
    part.write(&"a".to_owned(), 1).unwrap();
    part.close_for_commit().unwrap();
    assert!(part.write(&"b".to_owned(), 2).is_err());
    assert!(part.close_for_commit().is_err());
}

/// A bucket factory of another type than `DefaultFileWriterBucketFactory`; it delegates to
/// the default one and so behaves the same, which does not make it the default.
struct CustomBucketFactory;

impl<IN> koral_connector_files::sink::writer::FileWriterBucketFactory<IN> for CustomBucketFactory {
    fn get_new_bucket(
        &self,
        bucket_id: &str,
        bucket_path: &Path,
        bucket_writer: Arc<dyn koral_connector_files::sink::filesystem::BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn koral_connector_files::sink::filesystem::RollingPolicy<IN, String>>,
        output_file_config: &OutputFileConfig,
    ) -> io::Result<koral_connector_files::sink::writer::FileWriterBucket<IN>> {
        koral_connector_files::sink::writer::DefaultFileWriterBucketFactory.get_new_bucket(
            bucket_id,
            bucket_path,
            bucket_writer,
            rolling_policy,
            output_file_config,
        )
    }

    fn restore_bucket(
        &self,
        bucket_writer: Arc<dyn koral_connector_files::sink::filesystem::BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn koral_connector_files::sink::filesystem::RollingPolicy<IN, String>>,
        bucket_state: &FileWriterBucketState,
        output_file_config: &OutputFileConfig,
    ) -> io::Result<koral_connector_files::sink::writer::FileWriterBucket<IN>> {
        koral_connector_files::sink::writer::DefaultFileWriterBucketFactory.restore_bucket(
            bucket_writer,
            rolling_policy,
            bucket_state,
            output_file_config,
        )
    }
}

fn bulk_builder(
    dir: &tempfile::TempDir,
) -> koral_connector_files::sink::DefaultBulkFormatBuilder<String> {
    FileSink::for_bulk_format(
        base(dir),
        Arc::new(RecordingFactory {
            calls: Arc::default(),
        }),
    )
}

/// `withNewBucketAssigner` checks the class of the bucket factory: the default one, also when
/// it was passed in, is accepted; another one is refused.
#[test]
fn a_new_bucket_assigner_is_refused_only_after_a_customized_bucket_factory() {
    use koral_connector_files::sink::writer::DefaultFileWriterBucketFactory;
    let dir = tempfile::tempdir().unwrap();
    let _ = bulk_builder(&dir).with_new_bucket_assigner(Arc::new(BasePathBucketAssigner::new()));
    let _ = bulk_builder(&dir)
        .with_bucket_factory(DefaultFileWriterBucketFactory)
        .with_new_bucket_assigner(Arc::new(BasePathBucketAssigner::new()));

    // A factory of its own type is refused, even one that does what the default one does.
    let builder = bulk_builder(&dir).with_bucket_factory(CustomBucketFactory);
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        builder.with_new_bucket_assigner(Arc::new(BasePathBucketAssigner::new()))
    }))
    .map(|_| ())
    .expect_err("a customized bucket factory refuses it");
    assert_eq!(
        payload.downcast_ref::<&str>().copied(),
        Some(
            "newBuilderWithBucketAssigner() cannot be called after specifying a customized bucket factory"
        )
    );
}

#[test]
fn the_serializer_getters_wrap_a_failure_as_flink_does() {
    let sink: FileSink<String> = FileSink::for_row_format(
        Path::new("nosuchscheme://host/dir").unwrap(),
        Arc::new(SimpleStringEncoder::new()),
    )
    .build();
    let error = sink
        .get_writer_state_serializer()
        .err()
        .expect("no file system");
    assert_eq!(
        error.to_string(),
        "Could not create writer state serializer."
    );
    assert!(
        std::error::Error::source(error.get_ref().unwrap())
            .unwrap()
            .to_string()
            .starts_with("Could not find a file system implementation for scheme 'nosuchscheme'")
    );
    let error = sink
        .get_committable_serializer()
        .err()
        .expect("no file system");
    assert_eq!(
        error.to_string(),
        "Could not create committable serializer."
    );
}

struct ProcessingTimeZero;

impl koral_connector_files::sink::filesystem::BucketAssignerContext for ProcessingTimeZero {
    fn current_processing_time(&self) -> i64 {
        0
    }
    fn current_watermark(&self) -> i64 {
        i64::MIN
    }
    fn timestamp(&self) -> Option<i64> {
        None
    }
}

/// The builders start from a `DateTimeBucketAssigner`, and the row format checks its buckets
/// every minute.
#[test]
fn the_builders_default_to_the_date_time_bucket_assigner_and_a_bucket_check_every_minute() {
    use koral_connector_files::sink::filesystem::{
        BucketAssigner, DateTimeBucketAssigner, DefaultRollingPolicy,
    };
    let expected =
        DateTimeBucketAssigner::<String>::new().get_bucket_id(&String::new(), &ProcessingTimeZero);
    assert!(!expected.is_empty());

    let dir = tempfile::tempdir().unwrap();
    let service = ManuallyTriggeredProcessingTimeService::new();
    let sink: FileSink<String> =
        FileSink::for_row_format(base(&dir), Arc::new(SimpleStringEncoder::new()))
            .with_rolling_policy(Arc::new(
                DefaultRollingPolicy::<String, String>::builder()
                    .with_rollover_interval(std::time::Duration::from_millis(1000))
                    .build(),
            ))
            .build();
    let mut writer = sink.create_file_writer(service.clone()).unwrap();
    writer.write(&"a".to_owned(), &ContextImpl::new()).unwrap();
    writer.with_active_buckets(|buckets| {
        assert_eq!(buckets.keys().collect::<Vec<_>>(), [&expected]);
    });
    // The part file is older than its rollover interval, but the buckets are checked once a
    // minute.
    service.advance_to(59_999);
    writer.with_active_buckets(|buckets| {
        assert!(buckets[&expected].get_in_progress_part().is_some());
    });
    service.advance_to(60_000);
    writer.with_active_buckets(|buckets| {
        assert!(buckets[&expected].get_in_progress_part().is_none());
    });

    let bulk: FileSink<String> = bulk_builder(&dir).build();
    let mut writer = bulk
        .create_file_writer(ManuallyTriggeredProcessingTimeService::new())
        .unwrap();
    writer.write(&"a".to_owned(), &ContextImpl::new()).unwrap();
    writer.with_active_buckets(|buckets| {
        assert_eq!(buckets.keys().collect::<Vec<_>>(), [&expected]);
    });
}
