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
// Tests of the Koral Kafka sink that Flink does not have: its exactly-once guarantee under crashes.

//! The exactly-once guarantee of the Kafka sink against a real broker, under crashes of real
//! operating-system processes.
//!
//! The first process runs a writer and dies by `abort` at a chosen point; the second restores the
//! writer state, commits the committables of the checkpoints that completed, and the test then
//! reads the topic with a `read_committed` consumer: every record of a completed checkpoint is
//! there exactly once, and no record of a transaction that no checkpoint completed is.
//!
//! These tests need podman; see `broker-tests`.

mod support;

use koral_connector_api::io::SimpleVersionedSerialization;
use koral_connector_api::sink::{CommitRequest, CommitState};
use koral_connector_kafka::sink::{
    DeliveryGuarantee, EndTransactionError, KafkaCommittable, KafkaCommittableSerializer,
    KafkaCommitter, KafkaSink, KafkaWriterState, KafkaWriterStateSerializer,
    PrecommittingStatefulSinkWriter, TransactionCoordinatorClient, TransactionEnder,
    build_transactional_id,
};
use koral_connector_kafka::test_utils::SharedBroker;
use std::path::{Path, PathBuf};
use std::time::Duration;
use support::broker::Broker;
use support::sink::{
    DummySinkWriterContext, bytes_int, create_sink_with, kafka_client_configuration,
};

static BROKER: SharedBroker = SharedBroker::new();

type Writer = Box<dyn PrecommittingStatefulSinkWriter<Option<i32>>>;

const CONTEXT: DummySinkWriterContext = DummySinkWriterContext;

fn unique(prefix: &str) -> String {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

/// A sink of integers with the given transactional id prefix.
fn sink(bootstrap: &str, topic: &str, prefix: &str) -> KafkaSink<Option<i32>> {
    create_sink_with(kafka_client_configuration(bootstrap), topic, |b| {
        b.set_delivery_guarantee(DeliveryGuarantee::ExactlyOnce)
            .set_transactional_id_prefix(prefix)
    })
}

fn write_all(writer: &mut Writer, values: std::ops::Range<i32>) {
    for value in values {
        writer.write(&Some(value), &CONTEXT).unwrap();
    }
}

/// What the runtime does at a checkpoint barrier: flush and pre-commit, then snapshot the state.
fn barrier(writer: &mut Writer, checkpoint: i64) -> (Vec<KafkaCommittable>, Vec<KafkaWriterState>) {
    writer.flush(false).unwrap();
    let committables = writer.prepare_commit().unwrap();
    let states = writer.snapshot_state(checkpoint).unwrap();
    (committables, states)
}

fn serialize_committable(committable: &KafkaCommittable) -> Vec<u8> {
    SimpleVersionedSerialization::write_version_and_serialize(
        &KafkaCommittableSerializer,
        committable,
    )
    .unwrap()
}

fn serialize_state(state: &KafkaWriterState) -> Vec<u8> {
    SimpleVersionedSerialization::write_version_and_serialize(&KafkaWriterStateSerializer, state)
        .unwrap()
}

fn deserialize_state(bytes: &[u8]) -> KafkaWriterState {
    SimpleVersionedSerialization::read_version_and_deserialize(&KafkaWriterStateSerializer, bytes)
        .unwrap()
}

fn save_lines(path: &Path, lines: &[Vec<u8>]) {
    std::fs::write(
        path,
        lines.iter().map(|l| hex(l)).collect::<Vec<_>>().join("\n"),
    )
    .unwrap();
}

fn load_lines(path: &Path) -> Vec<Vec<u8>> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|l| !l.is_empty())
        .map(unhex)
        .collect()
}

/// Commits committables the way the runtime's committer does: one `commit` call with every
/// request, repeated while a request asks to be tried again.
fn commit_all(sink: &KafkaSink<Option<i32>>, committables: &[Vec<u8>]) -> Vec<CommitState> {
    let mut committer = sink.create_kafka_committer().unwrap();
    let mut requests: Vec<CommitRequest> = committables
        .iter()
        .cloned()
        .map(CommitRequest::new)
        .collect();
    for _ in 0..5 {
        let mut pending: Vec<&mut CommitRequest> = requests
            .iter_mut()
            .filter(|r| matches!(r.state(), CommitState::Received | CommitState::Retry))
            .collect();
        if pending.is_empty() {
            break;
        }
        for request in &mut pending {
            request.select_for_attempt();
        }
        let mut batch: Vec<CommitRequest> = pending.iter().map(|r| (**r).clone()).collect();
        committer.commit(&mut batch).unwrap();
        for (request, done) in pending.into_iter().zip(batch) {
            *request = done;
        }
    }
    for request in &mut requests {
        request.commit_if_no_error();
    }
    requests.iter().map(CommitRequest::state).collect()
}

fn values(broker: &Broker, topic: &str, read_committed: bool) -> Vec<i32> {
    let mut values: Vec<i32> = broker
        .drain_topic(topic, read_committed)
        .iter()
        .map(|r| bytes_int(r.value.as_ref().unwrap()))
        .collect();
    values.sort_unstable();
    values
}

// ----------------------------------------------------------------------- the children

const ROLE: &str = "KORAL_SINK_FAULT_ROLE";
const DIR: &str = "KORAL_SINK_FAULT_DIR";
const BOOTSTRAP: &str = "KORAL_SINK_FAULT_BOOTSTRAP";
const TOPIC: &str = "KORAL_SINK_FAULT_TOPIC";
const PREFIX: &str = "KORAL_SINK_FAULT_PREFIX";

struct ChildEnv {
    dir: PathBuf,
    bootstrap: String,
    topic: String,
    prefix: String,
}

fn child_env(role: &str) -> Option<ChildEnv> {
    if std::env::var(ROLE).ok()? != role {
        return None;
    }
    let var = |name: &str| std::env::var(name).unwrap();
    Some(ChildEnv {
        dir: PathBuf::from(var(DIR)),
        bootstrap: var(BOOTSTRAP),
        topic: var(TOPIC),
        prefix: var(PREFIX),
    })
}

/// Writes `count` checkpoints of five records each (checkpoint `n` writes `5n-5..5n`), saves the
/// committable and the writer state of each, and then writes five more records into the open
/// transaction and flushes them, so that the transaction lingers. Dies without any shutdown.
#[test]
#[ignore = "helper of the two-process tests"]
fn child_writes_checkpoints_and_dies() {
    let Some(env) = child_env("writes") else {
        return;
    };
    let count: i32 = std::env::var("KORAL_SINK_FAULT_CHECKPOINTS")
        .unwrap()
        .parse()
        .unwrap();
    let sink = sink(&env.bootstrap, &env.topic, &env.prefix);
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    let mut committables = Vec::new();
    let mut last_states = Vec::new();
    for checkpoint in 1..=count {
        write_all(&mut writer, 5 * (checkpoint - 1)..5 * checkpoint);
        let (c, states) = barrier(&mut writer, i64::from(checkpoint));
        committables.extend(c.iter().map(serialize_committable));
        last_states = states.iter().map(serialize_state).collect();
        // the state of the checkpoint is what a checkpoint file would hold
        save_lines(&env.dir.join("committables.txt"), &committables);
        save_lines(&env.dir.join("states.txt"), &last_states);
    }
    let _ = last_states;
    // records of the checkpoint that does not complete: in an open transaction, on the broker
    write_all(&mut writer, 5 * count..5 * count + 5);
    writer.flush(false).unwrap();
    std::fs::write(env.dir.join("done.txt"), "written").unwrap();
    std::process::abort();
}

/// What the committer's `EndTxn` does at the point where the process dies.
#[derive(Clone, Copy, Debug)]
enum CrashPoint {
    /// Before the request for the transaction with this index is sent.
    BeforeEndTxn(usize),
    /// After the broker has committed the transaction with this index, before the committer
    /// has noted it.
    AfterEndTxn(usize),
}

struct CrashingEnder {
    inner: TransactionCoordinatorClient,
    crash: CrashPoint,
    seen: std::sync::atomic::AtomicUsize,
}

impl TransactionEnder for CrashingEnder {
    fn commit_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
    ) -> Result<(), EndTransactionError> {
        let index = self.seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if matches!(self.crash, CrashPoint::BeforeEndTxn(at) if at == index) {
            std::process::abort();
        }
        let result = self
            .inner
            .commit_transaction(transactional_id, producer_id, epoch);
        if matches!(self.crash, CrashPoint::AfterEndTxn(at) if at == index) {
            std::process::abort();
        }
        result
    }
}

/// Commits the saved committables with a committer that dies at a chosen point.
#[test]
#[ignore = "helper of the two-process tests"]
fn child_commits_and_dies() {
    let Some(env) = child_env("commits") else {
        return;
    };
    let crash = match std::env::var("KORAL_SINK_FAULT_CRASH")
        .unwrap()
        .split_once(':')
        .unwrap()
    {
        ("before", n) => CrashPoint::BeforeEndTxn(n.parse().unwrap()),
        ("after", n) => CrashPoint::AfterEndTxn(n.parse().unwrap()),
        other => panic!("{other:?}"),
    };
    let sink = sink(&env.bootstrap, &env.topic, &env.prefix);
    let mut committer = KafkaCommitter::new(
        sink.get_kafka_producer_config().clone(),
        env.prefix.clone(),
        false,
        Box::new(CrashingEnder {
            inner: TransactionCoordinatorClient::new(sink.get_kafka_producer_config()).unwrap(),
            crash,
            seen: std::sync::atomic::AtomicUsize::new(0),
        }),
    );
    let mut requests: Vec<CommitRequest> = load_lines(&env.dir.join("committables.txt"))
        .into_iter()
        .map(CommitRequest::new)
        .collect();
    use koral_connector_api::sink::Committer;
    committer.commit(&mut requests).unwrap();
    panic!("the committer was expected to die");
}

/// Restores the writer from the saved state at the given checkpoint, commits the saved
/// committables, replays records `replay` of the open checkpoint, and completes it.
#[test]
#[ignore = "helper of the two-process tests"]
fn child_restores_and_finishes() {
    let Some(env) = child_env("restores") else {
        return;
    };
    let restored: i64 = std::env::var("KORAL_SINK_FAULT_RESTORED")
        .unwrap()
        .parse()
        .unwrap();
    let replay_from: i32 = std::env::var("KORAL_SINK_FAULT_REPLAY_FROM")
        .unwrap()
        .parse()
        .unwrap();
    let replay_to: i32 = std::env::var("KORAL_SINK_FAULT_REPLAY_TO")
        .unwrap()
        .parse()
        .unwrap();
    let sink = sink(&env.bootstrap, &env.topic, &env.prefix);
    let states: Vec<KafkaWriterState> = load_lines(&env.dir.join("states.txt"))
        .iter()
        .map(|b| deserialize_state(b))
        .collect();
    // On restore, the writer comes first: it aborts the transactions that no checkpoint
    // completed, then the committer commits those of the completed checkpoints.
    let mut writer = sink
        .restore_kafka_writer(0, 1, Some(restored), states)
        .unwrap();
    let committables = load_lines(&env.dir.join("committables.txt"));
    let result = commit_all(&sink, &committables);
    assert!(
        result.iter().all(|s| *s == CommitState::Committed),
        "{result:?}"
    );
    // the source replays what came after the checkpoint
    write_all(&mut writer, replay_from..replay_to);
    let (c, _) = barrier(&mut writer, restored + 1);
    let committables: Vec<Vec<u8>> = c.iter().map(serialize_committable).collect();
    let result = commit_all(&sink, &committables);
    assert!(
        result.iter().all(|s| *s == CommitState::Committed),
        "{result:?}"
    );
    writer.close().unwrap();
    std::fs::write(env.dir.join("finished.txt"), "finished").unwrap();
}

// -------------------------------------------------------------------------- the parent

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(unique("koral-sink-fault"));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Scenario {
    broker: std::sync::Arc<Broker>,
    scratch: Scratch,
    topic: String,
    prefix: String,
}

impl Scenario {
    fn new(name: &str) -> Self {
        let broker = BROKER.acquire();
        let topic = unique(name);
        broker.create_topic(&topic, 3);
        Self {
            broker,
            scratch: Scratch::new(),
            topic,
            prefix: unique("prefix"),
        }
    }

    fn run(
        &self,
        test_name: &str,
        role: &str,
        extra: &[(&str, String)],
    ) -> std::process::ExitStatus {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                test_name,
                "--exact",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ROLE, role)
            .env(DIR, &self.scratch.0)
            .env(BOOTSTRAP, self.broker.bootstrap_servers())
            .env(TOPIC, &self.topic)
            .env(PREFIX, &self.prefix)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        for (key, value) in extra {
            command.env(key, value);
        }
        let output = command.output().expect("the child process runs");
        let status = output.status;
        if !status.success() {
            // a child that dies on purpose has no output worth showing; one that panics has
            let signal = {
                use std::os::unix::process::ExitStatusExt;
                status.signal()
            };
            if signal != Some(6) {
                eprintln!(
                    "child {test_name} failed: {status:?}\n{}\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
        status
    }

    fn assert_aborted(status: std::process::ExitStatus) {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(6),
            "the process dies by SIGABRT: {status:?}"
        );
    }

    fn writes(&self, checkpoints: i32) {
        Self::assert_aborted(self.run(
            "child_writes_checkpoints_and_dies",
            "writes",
            &[("KORAL_SINK_FAULT_CHECKPOINTS", checkpoints.to_string())],
        ));
        assert_eq!(
            std::fs::read_to_string(self.scratch.0.join("done.txt")).unwrap(),
            "written"
        );
    }

    fn restores(&self, restored: i64, replay: std::ops::Range<i32>) {
        let status = self.run(
            "child_restores_and_finishes",
            "restores",
            &[
                ("KORAL_SINK_FAULT_RESTORED", restored.to_string()),
                ("KORAL_SINK_FAULT_REPLAY_FROM", replay.start.to_string()),
                ("KORAL_SINK_FAULT_REPLAY_TO", replay.end.to_string()),
            ],
        );
        assert!(
            status.success(),
            "the restoring process finishes: {status:?}"
        );
        assert_eq!(
            std::fs::read_to_string(self.scratch.0.join("finished.txt")).unwrap(),
            "finished"
        );
    }

    fn transaction_id(&self, checkpoint: i64) -> String {
        build_transactional_id(&self.prefix, 0, checkpoint)
    }
}

/// Kill between the pre-commit of checkpoint 1 and its commit: a second process restores,
/// aborts the transaction of the records written after the checkpoint, commits the checkpoint's
/// transaction, and the source replays the records the first process had written after it. Every
/// record is there once.
#[test]
#[ignore = "needs podman"]
fn kill_between_precommit_and_commit_loses_and_duplicates_nothing() {
    let s = Scenario::new("between");
    s.writes(1);
    // before the restore: nothing is visible, 5 committed-to-be and 5 lingering records exist
    assert_eq!(values(&s.broker, &s.topic, true), Vec::<i32>::new());
    assert_eq!(values(&s.broker, &s.topic, false).len(), 10);
    assert_eq!(
        s.broker.transaction_state(&s.transaction_id(1)).as_deref(),
        Some("Ongoing")
    );
    assert_eq!(
        s.broker.transaction_state(&s.transaction_id(2)).as_deref(),
        Some("Ongoing")
    );

    s.restores(1, 5..10);
    assert_eq!(
        values(&s.broker, &s.topic, true),
        (0..10).collect::<Vec<_>>()
    );
    // the aborted copy of the lingering records is on the log but is not visible
    assert_eq!(values(&s.broker, &s.topic, false).len(), 15);
    assert!(matches!(
        s.broker.transaction_state(&s.transaction_id(1)).as_deref(),
        Some("CompleteCommit")
    ));
    assert!(!matches!(
        s.broker.transaction_state(&s.transaction_id(2)).as_deref(),
        Some("Ongoing")
    ));
}

/// The first process dies after three checkpoints were pre-committed and the committer committed
/// the first and the broker the second, but before the committer noted it: the second process
/// commits all three again. The second is a second commit of a committed transaction.
#[test]
#[ignore = "needs podman"]
fn kill_during_commit_after_the_broker_applied_it_loses_and_duplicates_nothing() {
    let s = Scenario::new("during-after");
    s.writes(3);
    Scenario::assert_aborted(s.run(
        "child_commits_and_dies",
        "commits",
        &[("KORAL_SINK_FAULT_CRASH", "after:1".to_owned())],
    ));
    // the broker committed the first two transactions, not the third
    assert_eq!(
        values(&s.broker, &s.topic, true),
        (0..10).collect::<Vec<_>>()
    );
    s.restores(3, 15..20);
    assert_eq!(
        values(&s.broker, &s.topic, true),
        (0..20).collect::<Vec<_>>()
    );
}

/// The first process dies before the request for the second transaction is sent.
#[test]
#[ignore = "needs podman"]
fn kill_during_commit_before_the_request_loses_and_duplicates_nothing() {
    let s = Scenario::new("during-before");
    s.writes(3);
    Scenario::assert_aborted(s.run(
        "child_commits_and_dies",
        "commits",
        &[("KORAL_SINK_FAULT_CRASH", "before:1".to_owned())],
    ));
    // the first transaction is committed, the others are prepared
    assert_eq!(
        values(&s.broker, &s.topic, true),
        (0..5).collect::<Vec<_>>()
    );
    s.restores(3, 15..20);
    assert_eq!(
        values(&s.broker, &s.topic, true),
        (0..20).collect::<Vec<_>>()
    );
}

/// Restoring from an earlier checkpoint than the last one written aborts the transactions of the
/// later checkpoints — they never completed — and commits those up to the restored one.
#[test]
#[ignore = "needs podman"]
fn a_restore_aborts_only_the_transactions_after_the_restored_checkpoint() {
    let s = Scenario::new("only-after");
    s.writes(3);
    s.restores_with_states(2, 2, 10..20);
}

impl Scenario {
    /// Restores from checkpoint `restored` using the saved committables of the first `kept` ones.
    fn restores_with_states(&self, restored: i64, kept: usize, replay: std::ops::Range<i32>) {
        let committables = load_lines(&self.scratch.0.join("committables.txt"));
        save_lines(
            &self.scratch.0.join("committables.txt"),
            &committables[..kept],
        );
        // the state of the restored checkpoint: the last states file is of checkpoint 3, so
        // take it from a restore of checkpoint 2, which holds transactions 1 and 2
        let state = KafkaWriterState::new(
            self.prefix.clone(),
            0,
            1,
            koral_connector_kafka::sink::TransactionOwnership::ImplicitBySubtaskId,
            vec![
                koral_connector_kafka::sink::CheckpointTransaction::new(self.transaction_id(1), 1),
                koral_connector_kafka::sink::CheckpointTransaction::new(self.transaction_id(2), 2),
            ],
        );
        save_lines(
            &self.scratch.0.join("states.txt"),
            &[serialize_state(&state)],
        );
        self.restores(restored, replay);
        // transactions 1 and 2 were committed; 3 and 4 (lingering) were aborted and replayed
        assert_eq!(
            values(&self.broker, &self.topic, true),
            (0..20).collect::<Vec<_>>()
        );
        assert!(!matches!(
            self.broker
                .transaction_state(&self.transaction_id(3))
                .as_deref(),
            Some("Ongoing")
        ));
        assert!(!matches!(
            self.broker
                .transaction_state(&self.transaction_id(4))
                .as_deref(),
            Some("Ongoing")
        ));
    }
}

// ---------------------------------------------------------------------- in one process

/// Committing a committed transaction again succeeds and publishes nothing twice.
#[test]
#[ignore = "needs podman"]
fn committing_twice_publishes_once() {
    let broker = BROKER.acquire();
    let topic = unique("twice");
    broker.create_topic(&topic, 3);
    let sink = sink(&broker.bootstrap_servers(), &topic, &unique("prefix"));
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    write_all(&mut writer, 0..5);
    let (committables, _) = barrier(&mut writer, 1);
    let bytes: Vec<Vec<u8>> = committables.iter().map(serialize_committable).collect();
    assert_eq!(commit_all(&sink, &bytes), vec![CommitState::Committed]);
    assert_eq!(commit_all(&sink, &bytes), vec![CommitState::Committed]);
    assert_eq!(values(&broker, &topic, true), (0..5).collect::<Vec<_>>());
    writer.close().unwrap();
}

/// A restore that takes over the transactional id fences the old producer: a committable of the
/// old transaction fails with a known reason and is not published.
#[test]
#[ignore = "needs podman"]
fn a_committable_of_a_transaction_that_was_taken_over_fails_with_a_known_reason() {
    let broker = BROKER.acquire();
    let topic = unique("taken-over");
    broker.create_topic(&topic, 3);
    let prefix = unique("prefix");
    let first = sink(&broker.bootstrap_servers(), &topic, &prefix);
    let mut writer = first.create_kafka_writer(0, 1).unwrap();
    write_all(&mut writer, 0..5);
    let (committables, _) = barrier(&mut writer, 1);
    let bytes: Vec<Vec<u8>> = committables.iter().map(serialize_committable).collect();
    drop(writer);
    // a restore that believes no checkpoint completed probes from the first id and aborts it
    let second = sink(&broker.bootstrap_servers(), &topic, &prefix);
    let recovered = second.restore_kafka_writer(0, 1, None, vec![]).unwrap();
    assert_eq!(commit_all(&second, &bytes), vec![CommitState::Failed]);
    assert_eq!(values(&broker, &topic, true), Vec::<i32>::new());
    drop(recovered);
}

/// A committable is still committable after the broker restarted: the transaction state is in
/// the broker's log.
#[test]
#[ignore = "needs podman"]
fn a_broker_restart_between_precommit_and_commit_loses_nothing() {
    let broker = Broker::start();
    let topic = unique("restart");
    broker.create_topic(&topic, 3);
    let sink = sink(&broker.bootstrap_servers(), &topic, &unique("prefix"));
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    write_all(&mut writer, 0..5);
    let (committables, _) = barrier(&mut writer, 1);
    let bytes: Vec<Vec<u8>> = committables.iter().map(serialize_committable).collect();
    broker.restart();
    assert_eq!(commit_all(&sink, &bytes), vec![CommitState::Committed]);
    assert_eq!(values(&broker, &topic, true), (0..5).collect::<Vec<_>>());
    let _ = writer.close();
}

/// A commit while the broker is down asks to be tried again, and succeeds when it is back.
#[test]
#[ignore = "needs podman"]
fn a_commit_while_the_broker_is_down_is_retried() {
    let broker = Broker::start();
    let topic = unique("down");
    broker.create_topic(&topic, 3);
    let mut properties = kafka_client_configuration(&broker.bootstrap_servers());
    properties.set_property("max.block.ms", "3000");
    let sink = create_sink_with(properties, &topic, |b| {
        b.set_delivery_guarantee(DeliveryGuarantee::ExactlyOnce)
    });
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    write_all(&mut writer, 0..5);
    let (committables, _) = barrier(&mut writer, 1);
    let bytes: Vec<Vec<u8>> = committables.iter().map(serialize_committable).collect();
    broker.stop();
    let mut committer = sink.create_kafka_committer().unwrap();
    let mut requests = [CommitRequest::new(bytes[0].clone())];
    committer.commit(&mut requests).unwrap();
    assert_eq!(requests[0].state(), CommitState::Retry);
    assert_eq!(requests[0].retries(), 1);
    broker.start_again();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(commit_all(&sink, &bytes), vec![CommitState::Committed]);
    assert_eq!(values(&broker, &topic, true), (0..5).collect::<Vec<_>>());
    let _ = writer.close();
}
