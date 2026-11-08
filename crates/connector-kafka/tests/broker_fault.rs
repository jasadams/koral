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

//! Fault tests against a real broker: a job's checkpoint is the serialized enumerator state plus
//! the serialized splits its reader holds; the job is killed (the process dies by `abort`) or the
//! broker is restarted, the job restores from the checkpoint, and every record appears exactly
//! once in the records delivered before the checkpoint followed by the records read after the
//! restore.
//!
//! A record is "delivered" when it was emitted before the checkpoint. The records the first run
//! emitted after its checkpoint are lost with the process and read again after the restore.
//!
//! The job is the enumerator and the reader of one `KafkaSource` driven directly through their
//! public interfaces with a recording coordinator context. The runtime-driven version of these
//! scenarios (`SourceOperator`, `SourceCoordinator`, `CheckpointCoordinator`) is in the
//! conformance crate's `kafka_source_end_to_end.rs`.

mod support;

use support::job::{Checkpoint, Job};

use koral_connector_api::source::Source;
use koral_connector_kafka::enumerator::initializer;
use koral_connector_kafka::reader::DeserializationSchema;
use koral_connector_kafka::source::KafkaSource;
use koral_connector_kafka::split::KafkaPartitionSplit;
use koral_connector_kafka::types::{OffsetAndMetadata, TopicPartition};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::broker::Broker;
use support::context::MockSplitEnumeratorContext;
use support::runtime::TestRuntime;

const PARTITIONS: i32 = 3;
const RECORDS_PER_PARTITION: usize = 40;
const TOTAL: usize = PARTITIONS as usize * RECORDS_PER_PARTITION;
/// Records emitted before the checkpoint.
const RECORDS_BEFORE_CHECKPOINT: usize = 50;
/// Records the first run emits after its checkpoint and loses.
const RECORDS_AFTER_CHECKPOINT: usize = 9;

struct Utf8;

impl DeserializationSchema<String> for Utf8 {
    fn deserialize(&self, message: Option<&[u8]>) -> io::Result<Option<String>> {
        Ok(message.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
    }
}

fn record(partition: i32, sequence: usize) -> String {
    format!("p{partition}-r{sequence:03}")
}

fn produce_all(broker: &Broker, topic: &str) {
    broker.create_topic(topic, PARTITIONS as u32);
    let producer = broker.producer(&[]);
    for sequence in 0..RECORDS_PER_PARTITION {
        for partition in 0..PARTITIONS {
            broker.produce_unflushed(
                &producer,
                topic,
                partition,
                None,
                None,
                record(partition, sequence).as_bytes(),
            );
        }
    }
    broker.flush(&producer);
}

/// Every record exactly once, and each partition's records in order.
fn assert_every_record_exactly_once(records: &[String]) {
    assert_eq!(records.len(), TOTAL, "{records:?}");
    let mut per_partition: BTreeMap<i32, Vec<usize>> = BTreeMap::new();
    for record in records {
        let (partition, sequence) = record.split_once("-r").unwrap();
        per_partition
            .entry(partition[1..].parse().unwrap())
            .or_default()
            .push(sequence.parse().unwrap());
    }
    assert_eq!(per_partition.len(), PARTITIONS as usize);
    for (partition, sequences) in per_partition {
        assert_eq!(
            sequences,
            (0..RECORDS_PER_PARTITION).collect::<Vec<_>>(),
            "partition {partition}"
        );
    }
}

fn build_source(
    bootstrap: &str,
    topic: &str,
    group: &str,
    runtime: &TestRuntime,
) -> KafkaSource<String> {
    KafkaSource::<String>::builder()
        .set_bootstrap_servers(bootstrap)
        .set_group_id(group)
        .set_topics(vec![topic.to_owned()])
        .set_bounded(initializer::latest())
        .set_value_only_deserializer(Arc::new(Utf8))
        .set_runtime_handle(runtime.handle().clone())
        .build()
}

struct Phase1 {
    checkpoint: Checkpoint,
    delivered: Vec<String>,
    lost: Vec<String>,
}

fn phase_one(bootstrap: &str, topic: &str, group: &str) -> Phase1 {
    let runtime = TestRuntime::new();
    let source = build_source(bootstrap, topic, group, &runtime);
    let mut job = Job::start(source, runtime, None);
    assert!(!job.emit_until(RECORDS_BEFORE_CHECKPOINT));
    let (checkpoint, delivered) = job.checkpoint(1);
    assert!(delivered.len() >= RECORDS_BEFORE_CHECKPOINT);
    let after = job.records().len();
    assert!(!job.emit_until(after + RECORDS_AFTER_CHECKPOINT));
    let lost = job.records()[delivered.len()..].to_vec();
    assert!(lost.len() >= RECORDS_AFTER_CHECKPOINT);
    // Nothing is shut down in an orderly way: the caller drops or aborts the job.
    std::mem::forget(job);
    Phase1 {
        checkpoint,
        delivered,
        lost,
    }
}

fn phase_two(bootstrap: &str, topic: &str, group: &str, checkpoint: &Checkpoint) -> Vec<String> {
    let runtime = TestRuntime::new();
    let source = build_source(bootstrap, topic, group, &runtime);
    let mut job = Job::start(source, runtime, Some(checkpoint));
    job.emit_all();
    let records = job.records();
    job.close();
    records
}

fn unique(prefix: &str) -> String {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

// ------------------------------------------------------------------------------- in process

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_job_without_a_restore_reads_every_record_exactly_once() {
    let broker = Broker::start();
    let topic = unique("plain");
    produce_all(&broker, &topic);
    let runtime = TestRuntime::new();
    let source = build_source(&broker.bootstrap_servers(), &topic, &unique("g"), &runtime);
    let mut job = Job::start(source, runtime, None);
    job.emit_all();
    let records = job.records();
    job.close();
    assert_every_record_exactly_once(&records);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_restored_job_reads_every_record_exactly_once() {
    let broker = Broker::start();
    let topic = unique("restore");
    let group = unique("g");
    produce_all(&broker, &topic);
    let first = phase_one(&broker.bootstrap_servers(), &topic, &group);
    // the records the first run lost after its checkpoint are read again
    let second = phase_two(
        &broker.bootstrap_servers(),
        &topic,
        &group,
        &first.checkpoint,
    );
    for record in &first.lost {
        assert!(
            second.contains(record),
            "{record} is read again after the restore"
        );
    }
    let mut all = first.delivered.clone();
    all.extend(second);
    assert_every_record_exactly_once(&all);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input() {
    let broker = Broker::start();
    let topic = unique("early");
    let group = unique("g");
    produce_all(&broker, &topic);
    let runtime = TestRuntime::new();
    let source = build_source(&broker.bootstrap_servers(), &topic, &group, &runtime);
    // no discovery has run: the enumerator has no splits yet
    let context = Arc::new(MockSplitEnumeratorContext::<KafkaPartitionSplit>::new(1));
    let mut enumerator = source.create_enumerator(context).unwrap();
    enumerator.start();
    let state = enumerator.snapshot_state(1).unwrap();
    assert!(!state.initial_discovery_finished());
    let serializer = source.enumerator_checkpoint_serializer();
    let checkpoint = Checkpoint {
        id: 1,
        enumerator_state: serializer.serialize(&state).unwrap(),
        reader_splits: Vec::new(),
    };
    drop(enumerator);
    let records = phase_two(&broker.bootstrap_servers(), &topic, &group, &checkpoint);
    assert_every_record_exactly_once(&records);
    drop(runtime);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing() {
    let broker = Broker::start();
    let topic = unique("restart");
    produce_all(&broker, &topic);
    let runtime = TestRuntime::new();
    let source = build_source(&broker.bootstrap_servers(), &topic, &unique("g"), &runtime);
    let mut job = Job::start(source, runtime, None);
    assert!(!job.emit_until(RECORDS_BEFORE_CHECKPOINT));
    broker.restart();
    job.emit_all();
    let records = job.records();
    job.close();
    assert_every_record_exactly_once(&records);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing() {
    let broker = Broker::start();
    let topic = unique("restart-restore");
    let group = unique("g");
    produce_all(&broker, &topic);
    let first = phase_one(&broker.bootstrap_servers(), &topic, &group);
    broker.restart();
    let second = phase_two(
        &broker.bootstrap_servers(),
        &topic,
        &group,
        &first.checkpoint,
    );
    let mut all = first.delivered.clone();
    all.extend(second);
    assert_every_record_exactly_once(&all);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_completed_checkpoint_commits_its_offsets_to_the_broker() {
    let broker = Broker::start();
    let topic = unique("commit");
    let group = unique("g");
    produce_all(&broker, &topic);
    let runtime = TestRuntime::new();
    let source = build_source(&broker.bootstrap_servers(), &topic, &group, &runtime);
    let mut job = Job::start(source, runtime, None);
    assert!(!job.emit_until(RECORDS_BEFORE_CHECKPOINT));
    let (_, delivered) = job.checkpoint(1);
    // The checkpoint commits the next offset to read of every partition the source read from,
    // splits that finished before it included: the number of records of the partition that were
    // emitted, as the records of a fresh topic start at offset 0.
    let mut expected: BTreeMap<TopicPartition, i64> = BTreeMap::new();
    for record in &delivered {
        let (partition, _) = record.split_once("-r").unwrap();
        *expected
            .entry(TopicPartition::new(
                topic.clone(),
                partition[1..].parse().unwrap(),
            ))
            .or_default() += 1;
    }
    assert!(!expected.is_empty());
    // the commit runs on the fetcher thread; the task is queued behind the current fetch
    let admin = koral_connector_kafka::admin::RdKafkaAdmin::create(&{
        let mut props = koral_connector_kafka::types::Properties::new();
        props.set_property("bootstrap.servers", broker.bootstrap_servers());
        props
    })
    .unwrap();
    let partitions: Vec<TopicPartition> = (0..PARTITIONS)
        .map(|p| TopicPartition::new(topic.clone(), p))
        .collect();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // keep the reader running so that the fetcher thread serves the commit task
        let _ = job.emit_until(job.records().len() + 1);
        use koral_connector_kafka::admin::Admin;
        let committed: BTreeMap<TopicPartition, OffsetAndMetadata> = admin
            .list_consumer_group_offsets(Some(&group), &partitions)
            .unwrap()
            .into_iter()
            .filter_map(|(tp, offset)| offset.map(|o| (tp, o)))
            .collect();
        let committed_offsets: BTreeMap<TopicPartition, i64> = committed
            .iter()
            .map(|(tp, offset)| (tp.clone(), offset.offset()))
            .collect();
        if committed_offsets == expected {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the offsets were not committed: {committed:?} vs {expected:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    job.close();
}

// ----------------------------------------------------------------------------- two processes

const CHILD_DIR_ENV_VAR: &str = "KORAL_KAFKA_FAULT_CHILD_DIR";
const CHILD_BOOTSTRAP_ENV_VAR: &str = "KORAL_KAFKA_FAULT_CHILD_BOOTSTRAP";
const CHILD_TOPIC_ENV_VAR: &str = "KORAL_KAFKA_FAULT_CHILD_TOPIC";
const CHILD_GROUP_ENV_VAR: &str = "KORAL_KAFKA_FAULT_CHILD_GROUP";

/// The directory, bootstrap servers, topic and group a child run was started with; `None` when
/// the test binary runs a helper on its own, which then has nothing to do.
fn child_environment() -> Option<(PathBuf, String, String, String)> {
    let var = |name: &str| std::env::var(name).ok();
    Some((
        PathBuf::from(var(CHILD_DIR_ENV_VAR)?),
        var(CHILD_BOOTSTRAP_ENV_VAR)?,
        var(CHILD_TOPIC_ENV_VAR)?,
        var(CHILD_GROUP_ENV_VAR)?,
    ))
}

fn read_lines(path: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// The first run of the two-process tests; it does nothing unless `run_child` started it.
#[test]
#[ignore = "helper of the two-process tests"]
fn child_phase_one() {
    let Some((dir, bootstrap, topic, group)) = child_environment() else {
        return;
    };
    let first = phase_one(&bootstrap, &topic, &group);
    std::fs::write(dir.join("delivered.txt"), first.delivered.join("\n")).unwrap();
    std::fs::write(dir.join("lost.txt"), first.lost.join("\n")).unwrap();
    std::fs::write(dir.join("checkpoint.txt"), first.checkpoint.to_text()).unwrap();
    // Die without any orderly shutdown.
    std::process::abort();
}

/// The second run of the two-process tests; it does nothing unless `run_child` started it.
#[test]
#[ignore = "helper of the two-process tests"]
fn child_phase_two() {
    let Some((dir, bootstrap, topic, group)) = child_environment() else {
        return;
    };
    let checkpoint =
        Checkpoint::from_text(&std::fs::read_to_string(dir.join("checkpoint.txt")).unwrap());
    let records = phase_two(&bootstrap, &topic, &group, &checkpoint);
    std::fs::write(dir.join("restored.txt"), records.join("\n")).unwrap();
}

fn run_child(
    test_name: &str,
    dir: &std::path::Path,
    bootstrap: &str,
    topic: &str,
    group: &str,
) -> (std::process::ExitStatus, String) {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            test_name,
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_DIR_ENV_VAR, dir)
        .env(CHILD_BOOTSTRAP_ENV_VAR, bootstrap)
        .env(CHILD_TOPIC_ENV_VAR, topic)
        .env(CHILD_GROUP_ENV_VAR, group)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("the child process starts");
    // the pipes are read on their own threads, so that a child that fills one cannot block
    let mut stdout = child.stdout.take().expect("the child's stdout is piped");
    let mut stderr = child.stderr.take().expect("the child's stderr is piped");
    let read_stdout = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = std::io::Read::read_to_end(&mut stdout, &mut bytes);
        bytes
    });
    let read_stderr = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = std::io::Read::read_to_end(&mut stderr, &mut bytes);
        bytes
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(300);
    let status = loop {
        if let Some(status) = child
            .try_wait()
            .expect("the child process can be waited for")
        {
            break status;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child process {test_name} did not finish in 300 s");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    let printed = format!(
        "--- stdout ---\n{}\n--- stderr ---\n{}",
        String::from_utf8_lossy(&read_stdout.join().unwrap_or_default()),
        String::from_utf8_lossy(&read_stderr.join().unwrap_or_default())
    );
    (status, printed)
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(unique("koral-kafka-fault"));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn two_process_scenario(restart_broker_between: bool) {
    let broker = Broker::start();
    let topic = unique("two-process");
    let group = unique("g");
    produce_all(&broker, &topic);
    let scratch = Scratch::new();
    let bootstrap = broker.bootstrap_servers();

    let (status, printed) = run_child("child_phase_one", &scratch.0, &bootstrap, &topic, &group);
    assert!(
        !status.success(),
        "the first process dies abnormally: {status:?}\n{printed}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(6),
            "the first process is killed by SIGABRT\n{printed}"
        );
    }
    let delivered = read_lines(&scratch.0.join("delivered.txt"));
    let lost = read_lines(&scratch.0.join("lost.txt"));
    assert!(delivered.len() >= RECORDS_BEFORE_CHECKPOINT);
    assert!(lost.len() >= RECORDS_AFTER_CHECKPOINT);

    if restart_broker_between {
        broker.restart();
    }

    let (status, printed) = run_child("child_phase_two", &scratch.0, &bootstrap, &topic, &group);
    assert!(
        status.success(),
        "the second process finishes: {status:?}\n{printed}"
    );
    let restored = read_lines(&scratch.0.join("restored.txt"));
    for record in &lost {
        assert!(
            restored.contains(record),
            "{record} is read again after the restore"
        );
    }
    let mut all = delivered;
    all.extend(restored);
    assert_every_record_exactly_once(&all);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates() {
    two_process_scenario(false);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates() {
    two_process_scenario(true);
}
