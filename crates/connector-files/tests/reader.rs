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
// Ported from flink-connector-files src/test/.../impl/FileRecordsTest.java, FileSourceReaderTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The batch of fetched records and the file source reader.

mod support;

use koral_connector_api::config::{ConfigOptions, Configuration};
use koral_connector_api::fs::Path;
use koral_connector_api::io::InputStatus;
use koral_connector_api::source::{SourceReader, SourceReaderContext, SourceSplit};
use koral_connector_base::source::RecordsWithSplitIds;
use koral_connector_files::{
    BulkFormat, CheckpointedPosition, FETCH_IO_SIZE, FileRecords, FileSourceReader,
    FileSourceSplit, SingletonResultIterator, StreamFormatAdapter, TextLineInputFormat,
};
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use support::output::CollectingOutput;
use support::{TempDir, TestRuntime, TestingReaderContext};

// ---- FileRecordsTest ----

#[test]
fn test_empty_splits() {
    let records = FileRecords::<u8>::finished_split("empty");
    assert_eq!(
        records.finished_splits(),
        &HashSet::from(["empty".to_owned()])
    );
}

#[test]
fn test_move_to_first_split() {
    let mut records =
        FileRecords::<u8>::for_records("splitId", Box::new(SingletonResultIterator::new()));
    assert_eq!(records.next_split(), Some("splitId"));
}

#[test]
fn test_move_to_second_split() {
    let mut records =
        FileRecords::<u8>::for_records("splitId", Box::new(SingletonResultIterator::new()));
    records.next_split();
    assert_eq!(records.next_split(), None);
}

#[test]
fn test_records_from_first_split() {
    let mut iter = SingletonResultIterator::new();
    iter.set("test", 18, 99);
    let mut records = FileRecords::for_records("splitId", Box::new(iter));
    records.next_split();
    let rec_and_pos = records.next_record_from_split().unwrap();
    assert_eq!(*rec_and_pos.get_record(), "test");
    assert_eq!(rec_and_pos.get_offset(), 18);
    assert_eq!(rec_and_pos.get_record_skip_count(), 99);
}

#[test]
#[should_panic(expected = "IllegalStateException")]
fn test_records_initially_illegal() {
    let mut records =
        FileRecords::<u8>::for_records("splitId", Box::new(SingletonResultIterator::new()));
    records.next_record_from_split();
}

#[test]
#[should_panic(expected = "IllegalStateException")]
fn test_records_on_second_split_illegal() {
    let mut records =
        FileRecords::<u8>::for_records("splitId", Box::new(SingletonResultIterator::new()));
    records.next_split();
    records.next_split();
    records.next_record_from_split();
}

#[test]
fn test_recycle_exhausted_batch() {
    let recycled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&recycled);
    let mut iter =
        SingletonResultIterator::with_recycler(move || flag.store(true, Ordering::SeqCst));
    iter.set(1, 1, 2);
    let mut records = FileRecords::for_records("test split", Box::new(iter));
    records.next_split();
    records.next_record_from_split();
    assert!(records.next_record_from_split().is_none());
    assert!(records.next_split().is_none());
    records.recycle();
    assert!(recycled.load(Ordering::SeqCst));
}

#[test]
fn test_recycle_non_exhausted_batch() {
    let recycled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&recycled);
    let mut iter =
        SingletonResultIterator::with_recycler(move || flag.store(true, Ordering::SeqCst));
    iter.set(1, 1, 2);
    let mut records = FileRecords::for_records("test split", Box::new(iter));
    records.next_split();
    records.recycle();
    assert!(recycled.load(Ordering::SeqCst));
}

#[test]
fn a_finished_split_has_no_records_and_recycles_nothing() {
    let mut records = FileRecords::<u8>::finished_split("done");
    assert_eq!(records.next_split(), None);
    records.recycle();
}

// ---- FileSourceReaderTest ----

fn runtime() -> TestRuntime {
    TestRuntime::new()
}

fn create_reader(
    runtime: &TestRuntime,
    context: &Rc<TestingReaderContext>,
) -> FileSourceReader<String, FileSourceSplit> {
    FileSourceReader::new(
        runtime.handle().clone(),
        Rc::clone(context) as Rc<dyn SourceReaderContext>,
        Arc::new(StreamFormatAdapter::new(Arc::new(
            TextLineInputFormat::new(),
        ))),
        Configuration::new(),
    )
    .unwrap()
}

fn block_on_close(runtime: &TestRuntime, reader: &mut FileSourceReader<String, FileSourceSplit>) {
    runtime.block_on(reader.close());
}

#[test]
fn test_request_split_when_no_split_restored() {
    let runtime = runtime();
    let context = Rc::new(TestingReaderContext::new());
    let mut reader = create_reader(&runtime, &context);
    reader.start();
    block_on_close(&runtime, &mut reader);
    assert_eq!(context.get_num_split_requests(), 1);
}

#[test]
fn test_no_split_request_when_split_restored() {
    let runtime = runtime();
    let dir = TempDir::new("reader");
    let context = Rc::new(TestingReaderContext::new());
    let mut reader = create_reader(&runtime, &context);
    reader.add_splits(vec![FileSourceSplit::new(
        "test-id",
        Path::from_local_file(&dir.0).unwrap(),
        0,
        0,
        0,
        0,
    )]);
    reader.start();
    block_on_close(&runtime, &mut reader);
    assert_eq!(context.get_num_split_requests(), 0);
}

// ---- Reading, checkpointing and restoring through the reader ----

const LINES: [&str; 7] = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta"];

fn write_lines(dir: &TempDir, name: &str, lines: &[&str]) -> FileSourceSplit {
    let file = dir.join(name);
    let mut content = lines.join("\n");
    content.push('\n');
    std::fs::write(&file, &content).unwrap();
    FileSourceSplit::new(
        format!("split-{name}"),
        Path::from_local_file(&file).unwrap(),
        0,
        content.len() as i64,
        0,
        content.len() as i64,
    )
}

/// Polls until `count` records were emitted, or until the end of input when `count` is
/// `None`.
fn poll_records(
    runtime: &TestRuntime,
    reader: &mut FileSourceReader<String, FileSourceSplit>,
    output: &mut CollectingOutput<String>,
    count: Option<usize>,
) {
    for _ in 0..10_000 {
        if count.is_some_and(|count| output.records.borrow().len() >= count) {
            return;
        }
        match reader.poll_next(output).unwrap() {
            InputStatus::MoreAvailable => {}
            InputStatus::NothingAvailable => {
                let available = reader.is_available();
                runtime
                    .block_on(async {
                        tokio::time::timeout(Duration::from_secs(10), available).await
                    })
                    .expect("the fetch arrives");
            }
            InputStatus::EndOfInput => {
                assert!(count.is_none(), "the input ended early");
                return;
            }
        }
    }
    panic!("the reader did not finish");
}

#[test]
fn the_reader_reads_its_splits_and_requests_the_next_one_when_one_is_done() {
    let runtime = runtime();
    let dir = TempDir::new("reads");
    let context = Rc::new(TestingReaderContext::new());
    let mut reader = create_reader(&runtime, &context);
    reader.start();
    assert_eq!(context.get_num_split_requests(), 1);
    reader.add_splits(vec![
        write_lines(&dir, "a", &LINES[..3]),
        write_lines(&dir, "b", &LINES[3..]),
    ]);
    reader.notify_no_more_splits();
    let mut output = CollectingOutput::new();
    poll_records(&runtime, &mut reader, &mut output, None);
    assert_eq!(*output.records.borrow(), LINES);
    // One request at start and one for each finished split.
    assert_eq!(context.get_num_split_requests(), 3);
    assert!(reader.snapshot_state(1).is_empty());
    block_on_close(&runtime, &mut reader);
}

#[test]
fn a_checkpoint_restores_without_loss_or_duplicates() {
    let runtime = runtime();
    let dir = TempDir::new("restore");
    let split = write_lines(&dir, "lines", &LINES);

    let context = Rc::new(TestingReaderContext::new());
    let mut reader = create_reader(&runtime, &context);
    reader.start();
    reader.add_splits(vec![split]);
    let mut first = CollectingOutput::new();
    poll_records(&runtime, &mut reader, &mut first, Some(3));
    assert_eq!(*first.records.borrow(), LINES[..3]);
    let snapshot = reader.snapshot_state(1);
    assert_eq!(snapshot.len(), 1);
    assert_eq!(
        snapshot[0].get_reader_position(),
        Some(CheckpointedPosition::new(
            CheckpointedPosition::NO_OFFSET,
            3
        ))
    );
    block_on_close(&runtime, &mut reader);

    // A new reader restored from the snapshot reads the rest.
    let restored_context = Rc::new(TestingReaderContext::new());
    let mut restored = create_reader(&runtime, &restored_context);
    restored.add_splits(snapshot);
    restored.start();
    restored.notify_no_more_splits();
    assert_eq!(restored_context.get_num_split_requests(), 0);
    let mut second = CollectingOutput::new();
    poll_records(&runtime, &mut restored, &mut second, None);
    assert_eq!(*second.records.borrow(), LINES[3..]);
    block_on_close(&runtime, &mut restored);
}

#[test]
fn a_snapshot_before_any_record_keeps_the_split_without_a_position() {
    let runtime = runtime();
    let dir = TempDir::new("noposition");
    let context = Rc::new(TestingReaderContext::new());
    let mut reader = create_reader(&runtime, &context);
    reader.add_splits(vec![write_lines(&dir, "lines", &LINES)]);
    let snapshot = reader.snapshot_state(1);
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].split_id(), "split-lines");
    assert_eq!(snapshot[0].get_reader_position(), None);
    block_on_close(&runtime, &mut reader);
}

#[test]
fn the_fetch_size_option_changes_how_records_are_batched_not_which_are_read() {
    let runtime = runtime();
    let dir = TempDir::new("fetch");
    let mut config = Configuration::new();
    config.set_string(FETCH_IO_SIZE.key(), "1 b");
    let context = Rc::new(TestingReaderContext::with_configuration(config.clone()));
    let mut reader = FileSourceReader::new(
        runtime.handle().clone(),
        Rc::clone(&context) as Rc<dyn SourceReaderContext>,
        Arc::new(StreamFormatAdapter::new(Arc::new(
            TextLineInputFormat::new(),
        ))) as Arc<dyn BulkFormat<String, FileSourceSplit>>,
        config,
    )
    .unwrap();
    reader.add_splits(vec![write_lines(&dir, "lines", &LINES)]);
    reader.notify_no_more_splits();
    let mut output = CollectingOutput::new();
    poll_records(&runtime, &mut reader, &mut output, None);
    assert_eq!(*output.records.borrow(), LINES);
    runtime.block_on(reader.close());
}

#[test]
fn a_reader_option_that_is_invalid_is_rejected() {
    let runtime = runtime();
    let context = Rc::new(TestingReaderContext::new());
    let mut config = Configuration::new();
    config.set_string("source.reader.element.queue.capacity", "0");
    let error = FileSourceReader::new(
        runtime.handle().clone(),
        context as Rc<dyn SourceReaderContext>,
        Arc::new(StreamFormatAdapter::new(Arc::new(
            TextLineInputFormat::new(),
        ))) as Arc<dyn BulkFormat<String, FileSourceSplit>>,
        config,
    )
    .err()
    .expect("a zero queue capacity is refused");
    assert_eq!(error.to_string(), "capacity must be > 0");
    let _ = ConfigOptions::key("unused");
}
