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
// Ported from flink-connector-files FileSource.java, AbstractFileSource.java, ContinuousEnumerationSettings.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The file source, its builder and the enumerators and readers it creates.
//!
//! Flink has no unit test for `FileSource` itself; `FileSourceTextLinesITCase` runs it in a
//! mini cluster, which the conformance crate's operator tests replace.

mod support;

use koral_connector_api::config::Configuration;
use koral_connector_api::fs::Path;
use koral_connector_api::io::SimpleVersionedSerialization;
use koral_connector_api::source::{
    Boundedness, Source, SourceReaderContext, SourceSplit, SplitEnumeratorContext,
};
use koral_connector_files::{
    ContinuousEnumerationSettings, FileEnumerator, FileEnumeratorProvider, FileSource,
    FileSourceSplit, FileSplitAssigner, FileSplitAssignerProvider, PendingSplitsCheckpoint,
    SimpleSplitAssigner, TextLineInputFormat,
};
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use support::{
    TempDir, TestBlockLocation, TestFileStatus, TestRuntime, TestingFileEnumerator,
    TestingFileSystem, TestingReaderContext, TestingSplitEnumeratorContext, unique_scheme,
};

type Context = TestingSplitEnumeratorContext<FileSourceSplit>;

fn text_source(paths: Vec<Path>) -> koral_connector_files::FileSourceBuilder<String> {
    FileSource::for_record_stream_format(Arc::new(TextLineInputFormat::new()), paths)
}

fn dir_with_files(names: &[&str]) -> TempDir {
    let dir = TempDir::new("source");
    for name in names {
        std::fs::write(dir.join(name), format!("{name}\n")).unwrap();
    }
    dir
}

fn ids_of(checkpoint: &PendingSplitsCheckpoint<FileSourceSplit>) -> Vec<String> {
    checkpoint
        .get_splits()
        .iter()
        .map(|split| split.split_id().to_owned())
        .collect()
}

fn file_names(checkpoint: &PendingSplitsCheckpoint<FileSourceSplit>) -> Vec<String> {
    let mut names: Vec<String> = checkpoint
        .get_splits()
        .iter()
        .map(|split| split.path().get_name().to_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn a_source_is_bounded_unless_it_monitors_continuously() {
    let paths = vec![Path::new("file:/data").unwrap()];
    let bounded = text_source(paths.clone()).build();
    assert_eq!(bounded.boundedness(), Boundedness::Bounded);
    assert!(bounded.get_continuous_enumeration_settings().is_none());

    let continuous = text_source(paths.clone())
        .monitor_continuously(Duration::from_secs(5))
        .build();
    assert_eq!(continuous.boundedness(), Boundedness::ContinuousUnbounded);
    assert_eq!(
        continuous.get_continuous_enumeration_settings(),
        Some(&ContinuousEnumerationSettings::new(Duration::from_secs(5)))
    );
    assert_eq!(
        continuous
            .get_continuous_enumeration_settings()
            .unwrap()
            .get_discovery_interval(),
        Duration::from_secs(5)
    );
    assert_eq!(
        continuous
            .get_continuous_enumeration_settings()
            .unwrap()
            .to_string(),
        "ContinuousEnumerationSettings{discoveryInterval=PT5S}"
    );

    let static_again = text_source(paths)
        .monitor_continuously(Duration::from_secs(5))
        .process_static_file_set()
        .build();
    assert_eq!(static_again.boundedness(), Boundedness::Bounded);
}

#[test]
#[should_panic(expected = "paths must not be empty")]
fn a_source_needs_paths() {
    let _ = text_source(Vec::new());
}

#[test]
#[should_panic(expected = "discoveryInterval must be > 0")]
fn the_discovery_interval_must_be_positive() {
    let _ = text_source(vec![Path::new("/x").unwrap()]).monitor_continuously(Duration::ZERO);
}

#[test]
fn the_default_enumerator_depends_on_whether_the_format_is_splittable() {
    use koral_connector_api::config::Configuration as Config;
    use koral_connector_api::fs::FsDataInputStream;
    use koral_connector_files::{Closeable, StreamFormat, StreamFormatReader};

    struct Splittable;
    struct NoRecords;
    impl Closeable for NoRecords {
        fn close(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    impl StreamFormatReader<u8> for NoRecords {
        fn read(&mut self) -> io::Result<Option<u8>> {
            Ok(None)
        }
    }
    impl StreamFormat<u8> for Splittable {
        fn create_reader(
            &self,
            _c: &Config,
            _s: Box<dyn FsDataInputStream>,
            _l: i64,
            _e: i64,
        ) -> io::Result<Box<dyn StreamFormatReader<u8>>> {
            Ok(Box::new(NoRecords))
        }
        fn restore_reader(
            &self,
            _c: &Config,
            _s: Box<dyn FsDataInputStream>,
            _o: i64,
            _l: i64,
            _e: i64,
        ) -> io::Result<Box<dyn StreamFormatReader<u8>>> {
            Ok(Box::new(NoRecords))
        }
        fn is_splittable(&self) -> bool {
            true
        }
    }

    let scheme = unique_scheme("srcfs");
    let file = Path::new(&format!("{scheme}:///dir/file")).unwrap();
    let fs = TestingFileSystem::create_for_file_status(
        &scheme,
        vec![TestFileStatus::for_file_with_blocks(
            file,
            1000,
            vec![
                TestBlockLocation::block(0, 400, &["h1"]),
                TestBlockLocation::block(400, 600, &["h2"]),
            ],
        )],
    );
    fs.register();
    let dir = vec![Path::new(&format!("{scheme}:///dir")).unwrap()];
    let splittable =
        FileSource::for_record_stream_format(Arc::new(Splittable), dir.clone()).build();
    let whole = text_source(dir.clone()).build();
    let count = |source_enumerator: FileEnumeratorProvider| {
        source_enumerator
            .create()
            .enumerate_splits(&dir, 1)
            .unwrap()
            .len()
    };
    assert_eq!(count(splittable.get_enumerator_factory().clone()), 2);
    assert_eq!(count(whole.get_enumerator_factory().clone()), 1);
    fs.unregister();
}

#[test]
fn the_default_assigner_prefers_local_splits() {
    let source = text_source(vec![Path::new("/x").unwrap()]).build();
    let splits = vec![
        FileSourceSplit::with_hostnames(
            "remote",
            Path::new("/a").unwrap(),
            0,
            1,
            0,
            1,
            vec!["other".to_owned()],
        ),
        FileSourceSplit::with_hostnames(
            "local",
            Path::new("/b").unwrap(),
            0,
            1,
            0,
            1,
            vec!["here".to_owned()],
        ),
    ];
    let mut assigner = source.get_assigner_factory().create(splits);
    assert_eq!(assigner.get_next(Some("here")).unwrap().split_id(), "local");
}

#[test]
fn custom_enumerator_and_assigner_factories_are_used() {
    let enumerator = TestingFileEnumerator::new();
    enumerator.add_splits(vec![FileSourceSplit::new(
        "1",
        Path::new("/a").unwrap(),
        0,
        1,
        0,
        1,
    )]);
    let for_factory = enumerator.clone();
    let source = text_source(vec![Path::new("/x").unwrap()])
        .set_file_enumerator(FileEnumeratorProvider::new(move || {
            Box::new(for_factory.clone())
        }))
        .set_split_assigner(FileSplitAssignerProvider::new(|splits| {
            Box::new(SimpleSplitAssigner::new(splits))
        }))
        .build();
    let context = Arc::new(Context::new(2));
    let mut split_enumerator = source
        .create_enumerator(Arc::clone(&context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>)
        .unwrap();
    assert_eq!(ids_of(&split_enumerator.snapshot_state(1).unwrap()), ["1"]);
}

#[test]
fn a_bounded_source_assigns_the_files_it_found_and_then_signals_no_more_splits() {
    let dir = dir_with_files(&["a", "b"]);
    let source = text_source(vec![Path::from_local_file(&dir.0).unwrap()]).build();
    let context = Arc::new(Context::new(2));
    let mut enumerator = source
        .create_enumerator(Arc::clone(&context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>)
        .unwrap();
    enumerator.start();
    context.register_reader(0, "localhost");
    enumerator.add_reader(0);
    for _ in 0..3 {
        enumerator.handle_split_request(0, Some("localhost"));
    }
    let state = &context.get_split_assignments()[&0];
    let mut names: Vec<String> = state
        .assigned_splits
        .iter()
        .map(|split| split.path().get_name().to_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["a", "b"]);
    assert!(state.received_no_more_splits_signal);
    assert!(
        enumerator
            .snapshot_state(1)
            .unwrap()
            .get_splits()
            .is_empty()
    );
}

#[test]
fn a_continuous_source_starts_with_the_files_found_and_discovers_new_ones() {
    let dir = dir_with_files(&["a"]);
    let source = text_source(vec![Path::from_local_file(&dir.0).unwrap()])
        .monitor_continuously(Duration::from_secs(1))
        .build();
    let context = Arc::new(Context::new(2));
    let mut enumerator = source
        .create_enumerator(Arc::clone(&context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>)
        .unwrap();
    enumerator.start();
    let checkpoint = enumerator.snapshot_state(1).unwrap();
    assert_eq!(file_names(&checkpoint), ["a"]);
    assert_eq!(checkpoint.get_already_processed_paths().len(), 1);

    std::fs::write(dir.join("b"), "b\n").unwrap();
    context.trigger_all_actions();
    let checkpoint = enumerator.snapshot_state(2).unwrap();
    assert_eq!(file_names(&checkpoint), ["a", "b"]);
    assert_eq!(checkpoint.get_already_processed_paths().len(), 2);

    // Nothing new: the same files are not added again.
    context.trigger_all_actions();
    assert_eq!(
        file_names(&enumerator.snapshot_state(3).unwrap()),
        ["a", "b"]
    );
}

#[test]
fn a_restored_enumerator_continues_from_the_checkpoint() {
    let dir = dir_with_files(&["a", "b"]);
    let source = text_source(vec![Path::from_local_file(&dir.0).unwrap()])
        .monitor_continuously(Duration::from_secs(1))
        .build();
    let context = Arc::new(Context::new(2));
    let mut enumerator = source
        .create_enumerator(Arc::clone(&context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>)
        .unwrap();
    // One file is assigned before the checkpoint.
    context.register_reader(0, "localhost");
    enumerator.handle_split_request(0, None);
    let checkpoint = enumerator.snapshot_state(1).unwrap();
    assert_eq!(checkpoint.get_splits().len(), 1);
    assert_eq!(checkpoint.get_already_processed_paths().len(), 2);

    let restored_context = Arc::new(Context::new(2));
    let mut restored = source
        .restore_enumerator(
            Arc::clone(&restored_context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
            checkpoint,
        )
        .unwrap();
    restored.start();
    // Both files were seen before, so discovery adds nothing.
    restored_context.trigger_all_actions();
    let restored_checkpoint = restored.snapshot_state(2).unwrap();
    assert_eq!(restored_checkpoint.get_splits().len(), 1);
    assert_eq!(restored_checkpoint.get_already_processed_paths().len(), 2);
}

#[test]
fn a_restored_bounded_enumerator_assigns_the_checkpointed_splits() {
    let source = text_source(vec![Path::new("/never/read").unwrap()]).build();
    let split = FileSourceSplit::new("kept", Path::new("/some/file").unwrap(), 0, 5, 0, 5);
    let checkpoint = PendingSplitsCheckpoint::from_collection_snapshot(&[split]);
    let context = Arc::new(Context::new(1));
    let mut enumerator = source
        .restore_enumerator(
            Arc::clone(&context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
            checkpoint,
        )
        .unwrap();
    context.register_reader(0, "h");
    enumerator.handle_split_request(0, None);
    assert_eq!(
        context.get_split_assignments()[&0].assigned_splits[0].split_id(),
        "kept"
    );
}

#[test]
fn enumerating_a_missing_path_fails_the_enumerator_creation() {
    let dir = TempDir::new("missing");
    let source = text_source(vec![Path::from_local_file(&dir.join("absent")).unwrap()]).build();
    let context = Arc::new(Context::new(1));
    let error = source
        .create_enumerator(context as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>)
        .err()
        .unwrap();
    assert_eq!(error.to_string(), "Could not enumerate file splits");
    let cause = std::error::Error::source(error.as_ref()).expect("the I/O error is the cause");
    assert!(cause.to_string().contains("does not exist"), "{cause}");
}

#[test]
fn the_serializers_round_trip_splits_and_checkpoints() {
    let source = text_source(vec![Path::new("/x").unwrap()]).build();
    let split_serializer = source.split_serializer();
    let split = FileSourceSplit::new("s", Path::new("file:/a").unwrap(), 1, 2, 3, 4);
    let bytes = SimpleVersionedSerialization::write_version_and_serialize(
        split_serializer.as_ref(),
        &split,
    )
    .unwrap();
    let restored = SimpleVersionedSerialization::read_version_and_deserialize(
        split_serializer.as_ref(),
        &bytes,
    )
    .unwrap();
    assert_eq!(restored.split_id(), "s");

    let checkpoint_serializer = source.enumerator_checkpoint_serializer();
    let checkpoint = PendingSplitsCheckpoint::from_collection_snapshot_with_paths(
        &[split],
        &[Path::new("file:/p").unwrap()],
    );
    let bytes = SimpleVersionedSerialization::write_version_and_serialize(
        checkpoint_serializer.as_ref(),
        &checkpoint,
    )
    .unwrap();
    let restored = SimpleVersionedSerialization::read_version_and_deserialize(
        checkpoint_serializer.as_ref(),
        &bytes,
    )
    .unwrap();
    assert_eq!(ids_of(&restored), ["s"]);
    assert_eq!(
        restored.get_already_processed_paths(),
        checkpoint.get_already_processed_paths()
    );
}

#[test]
fn the_inferred_parallelism_is_the_number_of_splits_up_to_the_bound() {
    let dir = dir_with_files(&["a", "b", "c"]);
    let source = text_source(vec![Path::from_local_file(&dir.0).unwrap()]).build();
    assert_eq!(source.infer_parallelism(10).unwrap(), 3);
    assert_eq!(source.infer_parallelism(2).unwrap(), 2);
    assert_eq!(source.infer_parallelism(1).unwrap(), 1);

    let missing = text_source(vec![Path::from_local_file(&dir.join("absent")).unwrap()]).build();
    assert_eq!(
        missing.infer_parallelism(4).err().unwrap().to_string(),
        "Could not enumerate file splits"
    );
}

#[test]
fn a_reader_needs_a_tokio_runtime() {
    let source = text_source(vec![Path::new("/x").unwrap()]).build();
    let context = Rc::new(TestingReaderContext::new()) as Rc<dyn SourceReaderContext>;
    let error = source.create_reader(context).err().unwrap();
    assert_eq!(
        error.to_string(),
        "no Tokio runtime: supply one with with_runtime_handle"
    );
}

#[test]
fn a_reader_runs_on_the_supplied_runtime() {
    let runtime = TestRuntime::new();
    let source = text_source(vec![Path::new("/x").unwrap()])
        .set_runtime_handle(runtime.handle().clone())
        .build();
    let context = Rc::new(TestingReaderContext::new());
    let mut reader = source
        .create_reader(Rc::clone(&context) as Rc<dyn SourceReaderContext>)
        .unwrap();
    reader.start();
    assert_eq!(context.get_num_split_requests(), 1);
    runtime.block_on(reader.close());

    // The runtime of the calling thread is the default.
    let source = text_source(vec![Path::new("/x").unwrap()]).build();
    let mut reader = runtime
        .block_on(async {
            source
                .create_reader(Rc::new(TestingReaderContext::new()) as Rc<dyn SourceReaderContext>)
        })
        .unwrap();
    runtime.block_on(reader.close());
}

#[test]
fn the_reader_takes_its_options_from_the_context_configuration() {
    let runtime = TestRuntime::new();
    let source = text_source(vec![Path::new("/x").unwrap()])
        .set_runtime_handle(runtime.handle().clone())
        .build();
    let mut config = Configuration::new();
    config.set_string("source.reader.element.queue.capacity", "0");
    let context =
        Rc::new(TestingReaderContext::with_configuration(config)) as Rc<dyn SourceReaderContext>;
    assert_eq!(
        source.create_reader(context).err().unwrap().to_string(),
        "capacity must be > 0"
    );
}

#[test]
fn a_file_enumerator_provider_creates_independent_enumerators() {
    let provider = FileSource::<String>::default_non_splittable_file_enumerator();
    let mut first = provider.create();
    let mut second = provider.create();
    let dir = dir_with_files(&["a"]);
    let paths = vec![Path::from_local_file(&dir.0).unwrap()];
    // Each enumerator numbers its own splits from one.
    assert_eq!(
        first.enumerate_splits(&paths, 1).unwrap()[0].split_id(),
        "0000000001"
    );
    assert_eq!(
        second.enumerate_splits(&paths, 1).unwrap()[0].split_id(),
        "0000000001"
    );
    let _: Box<dyn FileSplitAssigner> =
        FileSource::<String>::default_split_assigner().create(Vec::new());
    let _: Box<dyn FileEnumerator> =
        FileSource::<String>::default_splittable_file_enumerator().create();
}

#[test]
fn discovery_intervals_print_like_java_durations() {
    for (interval, text) in [
        (Duration::ZERO, "PT0S"),
        (Duration::from_secs(10), "PT10S"),
        (Duration::from_millis(1500), "PT1.5S"),
        (Duration::from_secs(60), "PT1M"),
        (Duration::from_secs(5400), "PT1H30M"),
        (Duration::from_secs(3661), "PT1H1M1S"),
        (Duration::from_nanos(1), "PT0.000000001S"),
    ] {
        assert_eq!(
            ContinuousEnumerationSettings::new(interval).to_string(),
            format!("ContinuousEnumerationSettings{{discoveryInterval={text}}}")
        );
    }
}
