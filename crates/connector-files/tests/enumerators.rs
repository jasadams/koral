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
// Ported from flink-connector-files src/test/.../impl/StaticFileSplitEnumeratorTest.java, ContinuousFileSplitEnumeratorTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The static and continuous split enumerators.

mod support;

use koral_connector_api::fs::Path;
use koral_connector_api::source::{SplitEnumerator, SplitEnumeratorContext};
use koral_connector_files::{
    ContinuousFileSplitEnumerator, FileEnumerator, FileSourceSplit, FileSplitAssigner,
    PendingSplitsCheckpoint, SimpleSplitAssigner, StaticFileSplitEnumerator,
};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use support::{TestingFileEnumerator, TestingSplitEnumeratorContext};

type Context = TestingSplitEnumeratorContext<FileSourceSplit>;

fn create_random_split() -> FileSourceSplit {
    static SPLIT_ID: AtomicUsize = AtomicUsize::new(1);
    FileSourceSplit::new(
        SPLIT_ID.fetch_add(1, Ordering::SeqCst).to_string(),
        Path::from_local_file(&std::env::temp_dir().join("foo")).unwrap(),
        0,
        0,
        0,
        0,
    )
}

fn split_ids(checkpoint: &PendingSplitsCheckpoint<FileSourceSplit>) -> Vec<String> {
    checkpoint
        .get_splits()
        .iter()
        .map(|split| koral_connector_api::source::SourceSplit::split_id(split).to_owned())
        .collect()
}

fn id_of(split: &FileSourceSplit) -> String {
    koral_connector_api::source::SourceSplit::split_id(split).to_owned()
}

// ---- StaticFileSplitEnumeratorTest ----

fn create_static_enumerator(
    context: &Arc<Context>,
    splits: Vec<FileSourceSplit>,
) -> StaticFileSplitEnumerator {
    StaticFileSplitEnumerator::new(
        Arc::clone(context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        Box::new(SimpleSplitAssigner::new(splits)),
    )
}

#[test]
fn test_checkpoint_no_split_requested() {
    let context = Arc::new(Context::new(4));
    let split = create_random_split();
    let mut enumerator = create_static_enumerator(&context, vec![split.clone()]);
    let checkpoint = enumerator.snapshot_state(1).unwrap();
    assert_eq!(split_ids(&checkpoint), [id_of(&split)]);
    assert!(checkpoint.get_already_processed_paths().is_empty());
}

#[test]
fn test_split_request_for_registered_reader() {
    let context = Arc::new(Context::new(4));
    let split = create_random_split();
    let mut enumerator = create_static_enumerator(&context, vec![split.clone()]);
    context.register_reader(3, "somehost");
    enumerator.add_reader(3);
    enumerator.handle_split_request(3, Some("somehost"));
    assert!(
        enumerator
            .snapshot_state(1)
            .unwrap()
            .get_splits()
            .is_empty()
    );
    let assignments = context.get_split_assignments();
    assert_eq!(
        assignments[&3]
            .assigned_splits
            .iter()
            .map(id_of)
            .collect::<Vec<_>>(),
        [id_of(&split)]
    );
}

#[test]
fn test_split_request_for_non_registered_reader() {
    let context = Arc::new(Context::new(4));
    let split = create_random_split();
    let mut enumerator = create_static_enumerator(&context, vec![split.clone()]);
    enumerator.handle_split_request(3, Some("somehost"));
    assert!(!context.get_split_assignments().contains_key(&3));
    assert_eq!(
        split_ids(&enumerator.snapshot_state(1).unwrap()),
        [id_of(&split)]
    );
}

#[test]
fn test_no_more_splits() {
    let context = Arc::new(Context::new(4));
    let split = create_random_split();
    let mut enumerator = create_static_enumerator(&context, vec![split.clone()]);
    context.register_reader(1, "somehost");
    enumerator.add_reader(1);
    enumerator.handle_split_request(1, Some("somehost"));
    enumerator.handle_split_request(1, Some("somehost"));
    let assignments = context.get_split_assignments();
    assert_eq!(
        assignments[&1]
            .assigned_splits
            .iter()
            .map(id_of)
            .collect::<Vec<_>>(),
        [id_of(&split)]
    );
    assert!(assignments[&1].received_no_more_splits_signal);
}

#[test]
fn a_static_enumerator_takes_splits_back_and_reassigns_them() {
    let context = Arc::new(Context::new(2));
    let split = create_random_split();
    let mut enumerator = create_static_enumerator(&context, vec![split.clone()]);
    context.register_reader(0, "h");
    enumerator.handle_split_request(0, None);
    assert!(
        enumerator
            .snapshot_state(1)
            .unwrap()
            .get_splits()
            .is_empty()
    );
    enumerator.add_splits_back(vec![split.clone()], 0);
    assert_eq!(
        split_ids(&enumerator.snapshot_state(2).unwrap()),
        [id_of(&split)]
    );
    enumerator.handle_split_request(0, None);
    assert_eq!(context.get_split_assignments()[&0].assigned_splits.len(), 2);
    assert!(enumerator.close().is_ok());
}

// ---- ContinuousFileSplitEnumeratorTest ----

fn create_continuous_enumerator(
    file_enumerator: impl FileEnumerator + 'static,
    context: &Arc<Context>,
) -> ContinuousFileSplitEnumerator {
    let mut enumerator = ContinuousFileSplitEnumerator::new(
        Arc::clone(context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        Box::new(file_enumerator),
        Box::new(SimpleSplitAssigner::new(Vec::new())),
        vec![Path::from_local_file(&std::env::temp_dir()).unwrap()],
        &[],
        10,
    );
    enumerator.start();
    enumerator
}

#[test]
fn test_discover_split_when_no_reader_registered() {
    let file_enumerator = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let mut enumerator = create_continuous_enumerator(file_enumerator.clone(), &context);
    let split = create_random_split();
    file_enumerator.add_splits(vec![split.clone()]);
    context.trigger_all_actions();
    assert_eq!(
        split_ids(&enumerator.snapshot_state(1).unwrap()),
        [id_of(&split)]
    );
}

#[test]
fn test_discover_when_reader_registered() {
    let file_enumerator = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let mut enumerator = create_continuous_enumerator(file_enumerator.clone(), &context);
    context.register_reader(2, "localhost");
    enumerator.add_reader(2);
    enumerator.handle_split_request(2, Some("localhost"));
    let split = create_random_split();
    file_enumerator.add_splits(vec![split.clone()]);
    context.trigger_all_actions();
    assert!(
        enumerator
            .snapshot_state(1)
            .unwrap()
            .get_splits()
            .is_empty()
    );
    assert_eq!(
        context.get_split_assignments()[&2]
            .assigned_splits
            .iter()
            .map(id_of)
            .collect::<Vec<_>>(),
        [id_of(&split)]
    );
}

#[test]
fn test_requesting_reader_unavailable_when_split_discovered() {
    let file_enumerator = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let mut enumerator = create_continuous_enumerator(file_enumerator.clone(), &context);
    context.register_reader(2, "localhost");
    enumerator.add_reader(2);
    enumerator.handle_split_request(2, Some("localhost"));
    context.unregister_reader(2);
    let split = create_random_split();
    file_enumerator.add_splits(vec![split.clone()]);
    context.trigger_all_actions();
    assert!(!context.get_split_assignments().contains_key(&2));
    assert_eq!(
        split_ids(&enumerator.snapshot_state(1).unwrap()),
        [id_of(&split)]
    );
}

// ---- Behaviour the Flink tests leave to the implementation ----

fn split_at(id: &str, file: &str) -> FileSourceSplit {
    FileSourceSplit::new(id, Path::new(file).unwrap(), 0, 1, 0, 1)
}

#[test]
fn a_path_seen_before_is_not_assigned_again() {
    let file_enumerator = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let mut enumerator = create_continuous_enumerator(file_enumerator.clone(), &context);
    file_enumerator.add_splits(vec![split_at("1", "file:/a"), split_at("2", "file:/b")]);
    context.trigger_all_actions();
    file_enumerator.add_splits(vec![split_at("3", "file:/a"), split_at("4", "file:/c")]);
    context.trigger_all_actions();
    let checkpoint = enumerator.snapshot_state(1).unwrap();
    let mut ids = split_ids(&checkpoint);
    ids.sort();
    assert_eq!(ids, ["1", "2", "4"]);
    let paths: Vec<String> = checkpoint
        .get_already_processed_paths()
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(paths, ["file:/a", "file:/b", "file:/c"]);
}

#[test]
fn the_paths_of_a_restored_enumerator_are_not_discovered_again() {
    let file_enumerator = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let mut enumerator = ContinuousFileSplitEnumerator::new(
        Arc::clone(&context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        Box::new(file_enumerator.clone()),
        Box::new(SimpleSplitAssigner::new(Vec::new())),
        vec![Path::new("file:/dir").unwrap()],
        &[Path::new("file:/a").unwrap(), Path::new("file:/a").unwrap()],
        10,
    );
    enumerator.start();
    file_enumerator.add_splits(vec![split_at("1", "file:/a"), split_at("2", "file:/b")]);
    context.trigger_all_actions();
    let checkpoint = enumerator.snapshot_state(1).unwrap();
    assert_eq!(split_ids(&checkpoint), ["2"]);
    assert_eq!(checkpoint.get_already_processed_paths().len(), 2);
}

#[test]
fn readers_awaiting_a_split_are_served_in_request_order() {
    let file_enumerator = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let mut enumerator = create_continuous_enumerator(file_enumerator.clone(), &context);
    for subtask in [3, 1, 2] {
        context.register_reader(subtask, "h");
        enumerator.handle_split_request(subtask, None);
    }
    // Asking again keeps the place in the queue.
    enumerator.handle_split_request(3, Some("again"));
    file_enumerator.add_splits(vec![split_at("1", "file:/a"), split_at("2", "file:/b")]);
    context.trigger_all_actions();
    let assignments = context.get_split_assignments();
    // The simple assigner hands out from the end of its list.
    assert_eq!(
        assignments[&3]
            .assigned_splits
            .iter()
            .map(id_of)
            .collect::<Vec<_>>(),
        ["2"]
    );
    assert_eq!(
        assignments[&1]
            .assigned_splits
            .iter()
            .map(id_of)
            .collect::<Vec<_>>(),
        ["1"]
    );
    assert!(!assignments.contains_key(&2));
    // The third reader is served when another split arrives.
    file_enumerator.add_splits(vec![split_at("5", "file:/e")]);
    context.trigger_all_actions();
    assert_eq!(
        context.get_split_assignments()[&2]
            .assigned_splits
            .iter()
            .map(id_of)
            .collect::<Vec<_>>(),
        ["5"]
    );
}

/// A file enumerator that fails once and then succeeds.
struct FailingOnce {
    failed: Arc<Mutex<bool>>,
    inner: TestingFileEnumerator,
}

impl FileEnumerator for FailingOnce {
    fn enumerate_splits(&mut self, paths: &[Path], min: i32) -> io::Result<Vec<FileSourceSplit>> {
        let mut failed = self.failed.lock().unwrap();
        if !*failed {
            *failed = true;
            return Err(io::Error::other("listing failed"));
        }
        drop(failed);
        self.inner.enumerate_splits(paths, min)
    }
}

#[test]
fn a_failed_discovery_is_skipped_and_the_next_one_goes_on() {
    let inner = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let mut enumerator = create_continuous_enumerator(
        FailingOnce {
            failed: Arc::new(Mutex::new(false)),
            inner: inner.clone(),
        },
        &context,
    );
    inner.add_splits(vec![split_at("1", "file:/a")]);
    context.trigger_all_actions();
    assert!(
        enumerator
            .snapshot_state(1)
            .unwrap()
            .get_splits()
            .is_empty()
    );
    context.trigger_all_actions();
    assert_eq!(split_ids(&enumerator.snapshot_state(2).unwrap()), ["1"]);
}

#[test]
fn splits_taken_back_are_assigned_to_the_next_request() {
    let file_enumerator = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let mut enumerator = create_continuous_enumerator(file_enumerator, &context);
    context.register_reader(0, "h");
    enumerator.add_splits_back(vec![split_at("9", "file:/z")], 0);
    enumerator.handle_split_request(0, None);
    assert_eq!(
        context.get_split_assignments()[&0]
            .assigned_splits
            .iter()
            .map(id_of)
            .collect::<Vec<_>>(),
        ["9"]
    );
    assert!(enumerator.close().is_ok());
}

#[test]
#[should_panic]
fn a_continuous_enumerator_needs_a_positive_discovery_interval() {
    let context = Arc::new(Context::new(1));
    let _ = ContinuousFileSplitEnumerator::new(
        context as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        Box::new(TestingFileEnumerator::new()),
        Box::new(SimpleSplitAssigner::new(Vec::new())) as Box<dyn FileSplitAssigner>,
        Vec::new(),
        &[],
        0,
    );
}

#[test]
fn a_reader_that_left_the_queue_head_is_skipped() {
    let file_enumerator = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let mut enumerator = create_continuous_enumerator(file_enumerator.clone(), &context);
    for subtask in [1, 2] {
        context.register_reader(subtask, "h");
        enumerator.handle_split_request(subtask, None);
    }
    context.unregister_reader(1);
    file_enumerator.add_splits(vec![split_at("1", "file:/a")]);
    context.trigger_all_actions();
    let assignments = context.get_split_assignments();
    assert!(!assignments.contains_key(&1));
    assert_eq!(
        assignments[&2]
            .assigned_splits
            .iter()
            .map(id_of)
            .collect::<Vec<_>>(),
        ["1"]
    );
}

/// An assigner that records the host of every request and hands out what it was given.
struct RecordingAssigner {
    requested_hosts: Arc<Mutex<Vec<Option<String>>>>,
    splits: Vec<FileSourceSplit>,
}

impl FileSplitAssigner for RecordingAssigner {
    fn get_next(&mut self, hostname: Option<&str>) -> Option<FileSourceSplit> {
        self.requested_hosts
            .lock()
            .unwrap()
            .push(hostname.map(str::to_owned));
        self.splits.pop()
    }

    fn add_splits(&mut self, splits: Vec<FileSourceSplit>) {
        self.splits.extend(splits);
    }

    fn remaining_splits(&self) -> Vec<FileSourceSplit> {
        self.splits.clone()
    }
}

#[test]
fn asking_again_replaces_the_hostname_of_the_waiting_reader() {
    let file_enumerator = TestingFileEnumerator::new();
    let context = Arc::new(Context::new(4));
    let requested_hosts = Arc::new(Mutex::new(Vec::new()));
    let mut enumerator = ContinuousFileSplitEnumerator::new(
        Arc::clone(&context) as Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        Box::new(file_enumerator.clone()),
        Box::new(RecordingAssigner {
            requested_hosts: Arc::clone(&requested_hosts),
            splits: Vec::new(),
        }),
        vec![Path::from_local_file(&std::env::temp_dir()).unwrap()],
        &[],
        10,
    );
    enumerator.start();
    context.register_reader(1, "a");
    enumerator.handle_split_request(1, Some("a"));
    enumerator.handle_split_request(1, Some("b"));
    requested_hosts.lock().unwrap().clear();
    file_enumerator.add_splits(vec![split_at("1", "file:/a")]);
    context.trigger_all_actions();
    // The split went to the reader, and the assigner was asked for the host given last.
    assert_eq!(*requested_hosts.lock().unwrap(), [Some("b".to_owned())]);
    assert_eq!(context.get_split_assignments()[&1].assigned_splits.len(), 1);
}
