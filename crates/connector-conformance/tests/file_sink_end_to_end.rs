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

// Modified for Koral from flink-connector-files StreamingExecutionFileSinkITCase.java and
// BatchExecutionFileSinkITCase.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The file sink behind the runtime: a `FileSink` of changes in `SinkWriterOperator`
//! with its `FileCommitter` in `CommitterOperator`, on real files, killed at the two points
//! where publication can go wrong:
//!
//! - **between the write and the commit**: the checkpoint is taken and the process dies with
//!   rows written after it and nothing committed. A second process restores the writer state
//!   and the committer state, and the rows are published exactly once: the rows written after
//!   the checkpoint are cut from the staging file and written again.
//! - **between the commit and the notification**: the committer publishes the file and the
//!   process dies before the checkpoint is recorded as complete. A second process restores from
//!   the checkpoint and commits the same committable again, which publishes nothing twice.
//!
//! The processes are real: the test binary runs itself and the child dies by `abort`. A row is
//! published when it is in a file that has its final name; staging files start with a dot.
//! - **in the middle of a commit**: two part files are committed by a committer that dies as it
//!   is handed the second. The restored committer is handed both committables again, once each,
//!   and the second file is published by the restore.
//!
//! A separate test shows that a commit asks the recoverable writer to clean up the recoverable
//! of an in-progress file that an earlier checkpoint left behind.
//!
//! `restores_a_checkpoint_in_one_process_as_in_two` runs the same two phases with fresh objects
//! in one process.

#[allow(dead_code)]
#[path = "support/transactional_sink.rs"]
mod transactional_sink;

use koral_connector_api::fs::{
    BlockLocation, CommitRecoverable, CommitRecoverableSerializer, FileStatus, FileSystem,
    FileSystemFactory, FileSystemKind, FsDataInputStream, FsOutputStream, Path,
    RecoverableCommitter, RecoverableFsDataOutputStream, RecoverableWriter, ResumeRecoverable,
    ResumeRecoverableSerializer, Uri, WriteMode,
};
use koral_connector_api::io::SimpleVersionedSerialization;
use koral_connector_api::{CommitRequest, Committer, Sink, SinkError, WriterInit};
use koral_connector_files::sink::filesystem::{
    DefaultRollingPolicy, OnCheckpointRollingPolicy, OutputFileConfig, PartFileInfo, RollingPolicy,
};
use koral_connector_files::sink::{Encoder, FileSink};
use koral_runtime::committable::{
    CommittableCollector, CommittableCollectorSerializer, CommittableMessage,
};
use koral_runtime::committer::CommitterOperator;
use koral_runtime::sink_writer::SinkWriterOperator;
use koral_runtime::test_utils::TestProcessingTimeService;
use koral_types::Change;
use std::io::{self, Write};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use transactional_sink::{changes, values};

const RETRIES: u32 = 3;

/// One line per row: the value.
struct RowsEncoder;

impl Encoder<Change> for RowsEncoder {
    fn encode(&self, element: &Change, stream: &mut dyn Write) -> io::Result<()> {
        for value in values(element) {
            writeln!(stream, "{value}")?;
        }
        Ok(())
    }
}

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "koral-file-sink-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Copy)]
enum Rolling {
    /// A part file stays open across checkpoints.
    Default,
    /// Every checkpoint closes the part file.
    OnCheckpoint,
    /// Every change goes to a part file of its own.
    EachChange,
}

/// A policy that opens a new part file for every element.
struct EachChangeRollingPolicy;

impl RollingPolicy<Change, String> for EachChangeRollingPolicy {
    fn should_roll_on_checkpoint(&self, _: &dyn PartFileInfo<String>) -> io::Result<bool> {
        Ok(true)
    }

    fn should_roll_on_event(&self, _: &dyn PartFileInfo<String>, _: &Change) -> io::Result<bool> {
        Ok(true)
    }

    fn should_roll_on_processing_time(
        &self,
        _: &dyn PartFileInfo<String>,
        _: i64,
    ) -> io::Result<bool> {
        Ok(false)
    }
}

fn file_sink(output: &std::path::Path, rolling: Rolling) -> FileSink<Change> {
    file_sink_at(Path::from_local_file(output).unwrap(), rolling)
}

fn file_sink_at(base: Path, rolling: Rolling) -> FileSink<Change> {
    let builder = FileSink::for_row_format(base, Arc::new(RowsEncoder))
        .with_output_file_config(OutputFileConfig::builder().with_part_prefix("part").build());
    match rolling {
        Rolling::Default => builder.with_rolling_policy(Arc::new(
            DefaultRollingPolicy::<Change, String>::builder().build(),
        )),
        Rolling::OnCheckpoint => {
            builder.with_rolling_policy(Arc::new(OnCheckpointRollingPolicy::build()))
        }
        Rolling::EachChange => builder.with_rolling_policy(Arc::new(EachChangeRollingPolicy)),
    }
    .with_bucket_assigner(Arc::new(
        koral_connector_files::sink::filesystem::BasePathBucketAssigner::new(),
    ))
    .build()
}

fn open_writer(
    sink: &FileSink<Change>,
    restored: Vec<Vec<u8>>,
    restored_checkpoint: Option<u64>,
) -> SinkWriterOperator {
    SinkWriterOperator::open(
        sink,
        WriterInit {
            subtask: 0,
            parallelism: 1,
            restored_checkpoint,
            restored,
        },
        true,
        Rc::new(TestProcessingTimeService::new()),
    )
    .unwrap()
}

/// What a committer wrapper does after it has passed some requests on.
#[derive(Clone, Copy)]
enum Crash {
    /// Nothing.
    Never,
    /// The process aborts as it is handed the request after the first `n`.
    AbortAfter(usize),
    /// The commit fails as it is handed the request after the first `n`.
    FailAfter(usize),
}

/// A committer that counts the requests it is handed and passes them to the file committer one
/// at a time, until it crashes.
struct ObservedCommitter {
    inner: Box<dyn Committer>,
    seen: Arc<AtomicUsize>,
    crash: Crash,
}

impl Committer for ObservedCommitter {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        for request in requests.iter_mut() {
            let seen = self.seen.fetch_add(1, Ordering::SeqCst);
            match self.crash {
                Crash::AbortAfter(n) if seen >= n => std::process::abort(),
                Crash::FailAfter(n) if seen >= n => return Err("the committer crashed".into()),
                _ => {}
            }
            self.inner.commit(std::slice::from_mut(request))?;
        }
        Ok(())
    }
}

fn open_committer(
    sink: &FileSink<Change>,
    restored: Option<(CommittableCollector, u64)>,
) -> CommitterOperator {
    open_observed_committer(sink, restored, Arc::default(), Crash::Never).unwrap()
}

fn open_observed_committer(
    sink: &FileSink<Change>,
    restored: Option<(CommittableCollector, u64)>,
    seen: Arc<AtomicUsize>,
    crash: Crash,
) -> Result<CommitterOperator, SinkError> {
    let inner = sink
        .create_committer(koral_connector_api::CommitterInit {
            restored_checkpoint: restored.as_ref().map(|(_, checkpoint)| *checkpoint),
        })
        .unwrap()
        .expect("the file sink has a committer");
    CommitterOperator::open(
        Box::new(ObservedCommitter { inner, seen, crash }),
        RETRIES,
        true,
        restored,
    )
}

fn feed(committer: &mut CommitterOperator, messages: Vec<CommittableMessage>) {
    for message in messages {
        committer.process_message(message).unwrap();
    }
}

/// The names of the files below `directory` with their rows, in name order. A staging file
/// starts with a dot.
fn files(directory: &std::path::Path) -> Vec<(String, Vec<i64>)> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        let rows = std::fs::read_to_string(entry.path())
            .unwrap()
            .lines()
            .map(|line| line.parse().unwrap())
            .collect();
        found.push((name, rows));
    }
    found.sort();
    found
}

fn published(directory: &std::path::Path) -> Vec<(String, Vec<i64>)> {
    files(directory)
        .into_iter()
        .filter(|(name, _)| !name.starts_with('.'))
        .collect()
}

fn staging(directory: &std::path::Path) -> Vec<String> {
    files(directory)
        .into_iter()
        .map(|(name, _)| name)
        .filter(|name| name.starts_with('.'))
        .collect()
}

/// The rows of each published file in the order they were written, the files in the order of
/// the first row they hold (the names of the part files carry a random id, and Flink's
/// readers promise no order between files, so the order of the files is not asserted).
fn published_parts(directory: &std::path::Path) -> Vec<Vec<i64>> {
    let mut parts: Vec<Vec<i64>> = published(directory)
        .into_iter()
        .map(|(_, rows)| rows)
        .collect();
    parts.sort();
    parts
}

fn serialize_collector(committer: &CommitterOperator) -> Vec<u8> {
    SimpleVersionedSerialization::write_version_and_serialize(
        &CommittableCollectorSerializer::new(),
        &committer.snapshot_state(),
    )
    .unwrap()
}

fn deserialize_collector(bytes: &[u8]) -> CommittableCollector {
    SimpleVersionedSerialization::read_version_and_deserialize(
        &CommittableCollectorSerializer::new(),
        bytes,
    )
    .unwrap()
}

/// What a checkpoint leaves on disk: the writer states and the committer state.
fn save_checkpoint(dir: &std::path::Path, states: &[Vec<u8>], committer_state: &[u8]) {
    let mut text = String::new();
    for state in states {
        text.push_str(&hex(state));
        text.push('\n');
    }
    std::fs::write(dir.join("writer-states.txt"), text).unwrap();
    std::fs::write(dir.join("committer-state.txt"), hex(committer_state)).unwrap();
}

fn load_checkpoint(dir: &std::path::Path) -> (Vec<Vec<u8>>, Vec<u8>) {
    let states = std::fs::read_to_string(dir.join("writer-states.txt"))
        .unwrap()
        .lines()
        .map(unhex)
        .collect();
    let committer_state = unhex(&std::fs::read_to_string(dir.join("committer-state.txt")).unwrap());
    (states, committer_state)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len() / 2)
        .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap())
        .collect()
}

// ---------------------------------------------------------------------------
// Killed between the write and the commit
// ---------------------------------------------------------------------------

/// Writes 1, 2 and 3, takes checkpoint 1, writes 4 and 5 after it and stops with nothing
/// committed.
fn write_then_die_before_commit(dir: &std::path::Path) {
    let output = dir.join("output");
    let sink = file_sink(&output, Rolling::Default);
    let mut writer = open_writer(&sink, vec![], None);
    let mut committer = open_committer(&sink, None);
    for change in changes(&[1, 2, 3], 0) {
        writer.process_element(&change, None).unwrap();
    }
    let messages = writer.prepare_snapshot_pre_barrier(1).unwrap();
    let states = writer.snapshot_state(1).unwrap();
    feed(&mut committer, messages);
    save_checkpoint(dir, &states, &serialize_collector(&committer));
    // The rows after the checkpoint are in the staging file when the process dies.
    for change in changes(&[4, 5], 10) {
        writer.process_element(&change, None).unwrap();
    }
    assert!(
        published(&output).is_empty(),
        "nothing is published before a commit"
    );
    assert_eq!(staging(&output).len(), 1);
}

/// Restores checkpoint 1, writes 4, 5 and 6 again and ends the input.
fn restore_and_finish_after_a_kill_before_commit(dir: &std::path::Path) {
    let output = dir.join("output");
    let sink = file_sink(&output, Rolling::Default);
    let (states, committer_state) = load_checkpoint(dir);
    let mut writer = open_writer(&sink, states, Some(1));
    let mut committer = open_committer(&sink, Some((deserialize_collector(&committer_state), 1)));
    for change in changes(&[4, 5, 6], 20) {
        writer.process_element(&change, None).unwrap();
    }
    let messages = writer.end_input().unwrap();
    feed(&mut committer, messages);
    committer.end_input().unwrap();
    writer.close().unwrap();
    committer.close().unwrap();
}

fn assert_restored_exactly_once_after_a_kill_before_commit(dir: &std::path::Path) {
    let output = dir.join("output");
    assert_eq!(
        published_parts(&output),
        vec![vec![1, 2, 3, 4, 5, 6]],
        "every row once, in order, and the rows written after the checkpoint are not kept twice"
    );
    assert!(staging(&output).is_empty(), "no staging file is left");
}

// ---------------------------------------------------------------------------
// Killed between the commit and the notification
// ---------------------------------------------------------------------------

/// Writes 1, 2 and 3, takes checkpoint 1, which closes the part file, and commits it. The
/// process dies before anything records the checkpoint as complete.
fn commit_then_die_before_notification(dir: &std::path::Path) {
    let output = dir.join("output");
    let sink = file_sink(&output, Rolling::OnCheckpoint);
    let mut writer = open_writer(&sink, vec![], None);
    let mut committer = open_committer(&sink, None);
    for change in changes(&[1, 2, 3], 0) {
        writer.process_element(&change, None).unwrap();
    }
    let messages = writer.prepare_snapshot_pre_barrier(1).unwrap();
    let states = writer.snapshot_state(1).unwrap();
    feed(&mut committer, messages);
    save_checkpoint(dir, &states, &serialize_collector(&committer));
    assert!(
        published(&output).is_empty(),
        "nothing is published before the commit"
    );
    let report = committer.notify_checkpoint_complete(1).unwrap();
    assert_eq!(report.committed, 1);
    assert_eq!(published_parts(&output), vec![vec![1, 2, 3]]);
}

/// Restores checkpoint 1 (which commits its committable again), then writes 4 and 5.
fn restore_and_finish_after_a_kill_before_notification(dir: &std::path::Path) {
    let output = dir.join("output");
    let sink = file_sink(&output, Rolling::OnCheckpoint);
    let (states, committer_state) = load_checkpoint(dir);
    let mut writer = open_writer(&sink, states, Some(1));
    let mut committer = open_committer(&sink, Some((deserialize_collector(&committer_state), 1)));
    for change in changes(&[4, 5], 20) {
        writer.process_element(&change, None).unwrap();
    }
    let messages = writer.prepare_snapshot_pre_barrier(2).unwrap();
    feed(&mut committer, messages);
    committer.notify_checkpoint_complete(2).unwrap();
    writer.close().unwrap();
    committer.close().unwrap();
}

fn assert_published_once_after_a_kill_before_notification(dir: &std::path::Path) {
    let output = dir.join("output");
    assert_eq!(
        published_parts(&output),
        vec![vec![1, 2, 3], vec![4, 5]],
        "one part file per checkpoint"
    );
    assert!(staging(&output).is_empty(), "no staging file is left");
}

// ---------------------------------------------------------------------------
// The children and the parents
// ---------------------------------------------------------------------------

const CHILD_DIR_ENV_VAR: &str = "KORAL_FILE_SINK_RESTART_CHILD_DIR";

#[test]
fn child_write_then_die_before_commit() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    write_then_die_before_commit(&PathBuf::from(dir));
    std::process::abort();
}

#[test]
fn child_restore_after_a_kill_before_commit() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    restore_and_finish_after_a_kill_before_commit(&PathBuf::from(dir));
}

#[test]
fn child_commit_then_die_before_notification() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    commit_then_die_before_notification(&PathBuf::from(dir));
    std::process::abort();
}

#[test]
fn child_restore_after_a_kill_before_notification() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    restore_and_finish_after_a_kill_before_notification(&PathBuf::from(dir));
}

fn run_child(test_name: &str, dir: &std::path::Path) -> (std::process::ExitStatus, String) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([test_name, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_DIR_ENV_VAR, dir)
        .output()
        .expect("the child process starts");
    let printed = format!(
        "--- stdout ---\n{}\n--- stderr ---\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (output.status, printed)
}

fn assert_killed_by_abort(status: std::process::ExitStatus, printed: &str) {
    assert!(
        !status.success(),
        "the first process dies: {status:?}\n{printed}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(6), "killed by SIGABRT\n{printed}");
    }
}

#[test]
fn a_kill_between_the_write_and_the_commit_publishes_every_row_once() {
    let scratch = ScratchDir::new("kill-before-commit");
    let (status, printed) = run_child("child_write_then_die_before_commit", &scratch.0);
    assert_killed_by_abort(status, &printed);
    let output = scratch.0.join("output");
    assert!(
        published(&output).is_empty(),
        "the dead process published nothing"
    );
    assert_eq!(
        files(&output)[0].1,
        vec![1, 2, 3, 4, 5],
        "the staging file holds the rows of the checkpoint and the rows after it"
    );

    let (status, printed) = run_child("child_restore_after_a_kill_before_commit", &scratch.0);
    assert!(
        status.success(),
        "the second process finishes: {status:?}\n{printed}"
    );
    assert_restored_exactly_once_after_a_kill_before_commit(&scratch.0);
}

#[test]
fn a_kill_between_the_commit_and_the_notification_publishes_every_row_once() {
    let scratch = ScratchDir::new("kill-before-notification");
    let (status, printed) = run_child("child_commit_then_die_before_notification", &scratch.0);
    assert_killed_by_abort(status, &printed);
    let output = scratch.0.join("output");
    assert_eq!(
        published_parts(&output),
        vec![vec![1, 2, 3]],
        "the commit happened"
    );

    let (status, printed) = run_child("child_restore_after_a_kill_before_notification", &scratch.0);
    assert!(
        status.success(),
        "the second process finishes: {status:?}\n{printed}"
    );
    assert_published_once_after_a_kill_before_notification(&scratch.0);
}

#[test]
fn restores_a_checkpoint_in_one_process_as_in_two() {
    let scratch = ScratchDir::new("one-process");
    let before_commit = scratch.0.join("before-commit");
    std::fs::create_dir_all(&before_commit).unwrap();
    write_then_die_before_commit(&before_commit);
    restore_and_finish_after_a_kill_before_commit(&before_commit);
    assert_restored_exactly_once_after_a_kill_before_commit(&before_commit);

    let before_notification = scratch.0.join("before-notification");
    std::fs::create_dir_all(&before_notification).unwrap();
    commit_then_die_before_notification(&before_notification);
    restore_and_finish_after_a_kill_before_notification(&before_notification);
    assert_published_once_after_a_kill_before_notification(&before_notification);
}

// ---------------------------------------------------------------------------
// Killed in the middle of a commit
// ---------------------------------------------------------------------------

/// Writes the changes 1 and 2 to two part files, takes checkpoint 1, and dies as the
/// committer is handed the second file: the first is published, the second is not.
fn commit_one_file_then_die(dir: &std::path::Path, crash: Crash) {
    let output = dir.join("output");
    let sink = file_sink(&output, Rolling::EachChange);
    let mut writer = open_writer(&sink, vec![], None);
    let mut committer = open_observed_committer(&sink, None, Arc::default(), Crash::Never).unwrap();
    for change in changes(&[1], 0).into_iter().chain(changes(&[2], 10)) {
        writer.process_element(&change, None).unwrap();
    }
    let messages = writer.prepare_snapshot_pre_barrier(1).unwrap();
    let states = writer.snapshot_state(1).unwrap();
    feed(&mut committer, messages);
    let collector = serialize_collector(&committer);
    save_checkpoint(dir, &states, &collector);
    // The committer that crashes is the one that commits.
    let mut crashing = open_observed_committer(
        &sink,
        Some((deserialize_collector(&collector), 0)),
        Arc::default(),
        crash,
    )
    .unwrap();
    let result = crashing.notify_checkpoint_complete(1);
    assert!(result.is_err(), "the commit does not complete");
}

/// Restores checkpoint 1: the restored committer is handed both committables, the first of
/// which is published already.
fn restore_after_a_kill_in_the_middle_of_a_commit(dir: &std::path::Path) {
    let output = dir.join("output");
    let sink = file_sink(&output, Rolling::EachChange);
    assert_eq!(
        published_parts(&output),
        vec![vec![1]],
        "the first file is published and the second is not"
    );
    let (states, committer_state) = load_checkpoint(dir);
    let writer = open_writer(&sink, states, Some(1));
    let seen = Arc::new(AtomicUsize::new(0));
    let committer = open_observed_committer(
        &sink,
        Some((deserialize_collector(&committer_state), 1)),
        Arc::clone(&seen),
        Crash::Never,
    )
    .unwrap();
    assert_eq!(
        seen.load(Ordering::SeqCst),
        2,
        "the restored committer commits both committables of checkpoint 1, once each"
    );
    assert_eq!(
        published_parts(&output),
        vec![vec![1], vec![2]],
        "the second file is published by the restore"
    );
    writer.close().unwrap();
    committer.close().unwrap();
    assert!(staging(&output).is_empty(), "no staging file is left");
}

#[test]
fn child_commit_one_file_then_die() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    commit_one_file_then_die(&PathBuf::from(dir), Crash::AbortAfter(1));
}

#[test]
fn child_restore_after_a_kill_in_the_middle_of_a_commit() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV_VAR) else {
        return;
    };
    restore_after_a_kill_in_the_middle_of_a_commit(&PathBuf::from(dir));
}

#[test]
fn a_kill_in_the_middle_of_a_commit_is_finished_by_the_restore() {
    let scratch = ScratchDir::new("kill-mid-commit");
    let (status, printed) = run_child("child_commit_one_file_then_die", &scratch.0);
    assert_killed_by_abort(status, &printed);
    let (status, printed) = run_child(
        "child_restore_after_a_kill_in_the_middle_of_a_commit",
        &scratch.0,
    );
    assert!(
        status.success(),
        "the second process finishes: {status:?}\n{printed}"
    );
}

#[test]
fn a_failed_commit_is_finished_by_the_restore_in_one_process() {
    let scratch = ScratchDir::new("fail-mid-commit");
    commit_one_file_then_die(&scratch.0, Crash::FailAfter(1));
    restore_after_a_kill_in_the_middle_of_a_commit(&scratch.0);
}

// ---------------------------------------------------------------------------
// The in-progress file of an earlier checkpoint is cleaned up by the commit
// ---------------------------------------------------------------------------

/// A local file system whose recoverable writer counts the cleanups of recoverable state. The
/// local writer's own cleanup does nothing, so the count is what shows that the committer asked.
struct CountingFileSystem {
    local: Arc<dyn FileSystem>,
    cleanups: Arc<AtomicUsize>,
}

struct CountingWriter {
    local: Arc<dyn RecoverableWriter>,
    cleanups: Arc<AtomicUsize>,
}

impl RecoverableWriter for CountingWriter {
    fn open(&self, path: &Path) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        self.local.open(path)
    }

    fn recover(
        &self,
        resumable: &dyn ResumeRecoverable,
    ) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        self.local.recover(resumable)
    }

    fn requires_cleanup_of_recoverable_state(&self) -> bool {
        self.local.requires_cleanup_of_recoverable_state()
    }

    fn cleanup_recoverable_state(&self, resumable: &dyn ResumeRecoverable) -> io::Result<bool> {
        self.cleanups.fetch_add(1, Ordering::SeqCst);
        self.local.cleanup_recoverable_state(resumable)
    }

    fn recover_for_commit(
        &self,
        resumable: &dyn CommitRecoverable,
    ) -> io::Result<Box<dyn RecoverableCommitter>> {
        self.local.recover_for_commit(resumable)
    }

    fn get_commit_recoverable_serializer(&self) -> CommitRecoverableSerializer {
        self.local.get_commit_recoverable_serializer()
    }

    fn get_resume_recoverable_serializer(&self) -> ResumeRecoverableSerializer {
        self.local.get_resume_recoverable_serializer()
    }

    fn supports_resume(&self) -> bool {
        self.local.supports_resume()
    }
}

impl FileSystem for CountingFileSystem {
    fn get_working_directory(&self) -> Path {
        self.local.get_working_directory()
    }

    fn get_home_directory(&self) -> Path {
        self.local.get_home_directory()
    }

    fn get_uri(&self) -> Uri {
        Uri::new(Some("countingfs"), None, "/").unwrap()
    }

    fn get_file_status(&self, f: &Path) -> io::Result<Arc<dyn FileStatus>> {
        self.local.get_file_status(f)
    }

    fn get_file_block_locations(
        &self,
        file: &dyn FileStatus,
        start: i64,
        len: i64,
    ) -> io::Result<Vec<Arc<dyn BlockLocation>>> {
        self.local.get_file_block_locations(file, start, len)
    }

    fn open_with_buffer_size(
        &self,
        f: &Path,
        buffer_size: usize,
    ) -> io::Result<Box<dyn FsDataInputStream>> {
        self.local.open_with_buffer_size(f, buffer_size)
    }

    fn open(&self, f: &Path) -> io::Result<Box<dyn FsDataInputStream>> {
        self.local.open(f)
    }

    fn list_status(&self, f: &Path) -> io::Result<Option<Vec<Arc<dyn FileStatus>>>> {
        self.local.list_status(f)
    }

    fn create_recoverable_writer(&self) -> io::Result<Arc<dyn RecoverableWriter>> {
        Ok(Arc::new(CountingWriter {
            local: self.local.create_recoverable_writer()?,
            cleanups: Arc::clone(&self.cleanups),
        }))
    }

    fn delete(&self, f: &Path, recursive: bool) -> io::Result<bool> {
        self.local.delete(f, recursive)
    }

    fn mkdirs(&self, f: &Path) -> io::Result<bool> {
        self.local.mkdirs(f)
    }

    fn create(&self, f: &Path, overwrite_mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>> {
        self.local.create(f, overwrite_mode)
    }

    fn rename(&self, src: &Path, dst: &Path) -> io::Result<bool> {
        self.local.rename(src, dst)
    }

    fn is_distributed_fs(&self) -> bool {
        false
    }

    fn get_kind(&self) -> FileSystemKind {
        FileSystemKind::FileSystem
    }
}

struct CountingFactory {
    cleanups: Arc<AtomicUsize>,
}

impl FileSystemFactory for CountingFactory {
    fn get_scheme(&self) -> &str {
        "countingfs"
    }

    fn create(&self, _fs_uri: &Uri) -> io::Result<Arc<dyn FileSystem>> {
        Ok(Arc::new(CountingFileSystem {
            local: <dyn FileSystem>::get_local_file_system(),
            cleanups: Arc::clone(&self.cleanups),
        }))
    }
}

/// With a part file that stays open across checkpoints, the snapshot of checkpoint 1 leaves
/// the file's recoverable to be cleaned up by the committable of checkpoint 2.
#[test]
fn the_in_progress_file_of_an_earlier_checkpoint_is_cleaned_up_when_the_next_one_commits() {
    let scratch = ScratchDir::new("cleanup");
    let cleanups = Arc::new(AtomicUsize::new(0));
    <dyn FileSystem>::register_factory(Arc::new(CountingFactory {
        cleanups: Arc::clone(&cleanups),
    }));
    let output = scratch.0.join("output");
    let base = Path::new(&format!("countingfs:{}", output.display())).unwrap();
    let sink = file_sink_at(base, Rolling::Default);
    let mut writer = open_writer(&sink, vec![], None);
    let mut committer = open_committer(&sink, None);

    for change in changes(&[1, 2], 0) {
        writer.process_element(&change, None).unwrap();
    }
    feed(
        &mut committer,
        writer.prepare_snapshot_pre_barrier(1).unwrap(),
    );
    writer.snapshot_state(1).unwrap();
    committer.notify_checkpoint_complete(1).unwrap();
    assert_eq!(
        cleanups.load(Ordering::SeqCst),
        0,
        "nothing to clean up yet"
    );

    for change in changes(&[3], 10) {
        writer.process_element(&change, None).unwrap();
    }
    feed(
        &mut committer,
        writer.prepare_snapshot_pre_barrier(2).unwrap(),
    );
    writer.snapshot_state(2).unwrap();
    committer.notify_checkpoint_complete(2).unwrap();
    assert_eq!(
        cleanups.load(Ordering::SeqCst),
        1,
        "the recoverable of checkpoint 1 is cleaned up by checkpoint 2"
    );
    <dyn FileSystem>::unregister_factory("countingfs");
    let _ = writer.close();
}
