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
// Modified for Koral from flink-connector-kafka src/test/.../testutils/KafkaSourceTestEnv.java
// and flink-connector-kafka-base KafkaTestBase at v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! A real Apache Kafka broker in a podman container, for the tests that Flink runs against an
//! embedded broker, and the fault tests. Compiled only for the crate's own tests and for the
//! `test-utils` feature, which the conformance crate's end-to-end tests enable.
//!
//! The container is a single-node KRaft broker started from [`IMAGE`]. [`Broker`] removes its
//! container when dropped. `tests/broker-tests` runs the broker tests and removes any container a
//! killed test run left behind.

use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use std::net::TcpListener;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// The broker image: an Apache Kafka broker in KRaft mode. It is a broker release and does not
/// have to match the `kafka-clients` version the pinned Flink connector is built against.
pub const IMAGE: &str = "docker.io/apache/kafka:4.0.0";
/// Every container this harness starts has this name prefix, so a leftover can be found.
pub const CONTAINER_PREFIX: &str = "koral-connector-kafka-test-";
/// The label of every container this harness starts; `podman ps -a --filter label=...` lists them.
pub const CONTAINER_LABEL: &str = "koral-connector-kafka-tests=1";
/// The environment variable that names a run of the tests: when it is set, every container also
/// carries the label `koral-connector-kafka-run=<value>`, so that a script cleans up only its own.
pub const RUN_ENV_VAR: &str = "KORAL_KAFKA_TEST_RUN";

/// A port below the range the kernel hands out to client sockets (`ip_local_port_range`, from
/// 32768 on by default). A port taken from that range can be claimed by the outgoing connection
/// of some process while a stopped broker is away, and the restarted broker then cannot bind it.
fn free_port() -> u16 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    loop {
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_usize(COUNTER.fetch_add(1, Ordering::SeqCst));
        hasher.write_u32(std::process::id());
        let port = 10_240 + (hasher.finish() % 21_000) as u16;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

fn podman(args: &[&str]) -> Output {
    Command::new("podman")
        .args(args)
        .output()
        .expect("run podman")
}

fn podman_ok(args: &[&str]) -> String {
    let output = podman(args);
    assert!(
        output.status.success(),
        "podman {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// A broker that the tests of a file share: it starts with the first test that asks for it and
/// stops when the last one is done with it.
pub struct SharedBroker {
    slot: std::sync::Mutex<std::sync::Weak<Broker>>,
}

impl SharedBroker {
    pub const fn new() -> Self {
        Self {
            slot: std::sync::Mutex::new(std::sync::Weak::new()),
        }
    }

    pub fn acquire(&self) -> std::sync::Arc<Broker> {
        let mut slot = self
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(broker) = slot.upgrade() {
            return broker;
        }
        let broker = std::sync::Arc::new(Broker::start());
        *slot = std::sync::Arc::downgrade(&broker);
        broker
    }
}

impl Default for SharedBroker {
    fn default() -> Self {
        Self::new()
    }
}

/// A record read back from a topic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DrainedRecord {
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub timestamp: Option<i64>,
}

/// A running broker.
pub struct Broker {
    name: String,
    port: u16,
}

impl Broker {
    /// Starts a broker and waits until it serves metadata. The broker flushes its log after
    /// every message, as the fault tests want a record on disk before the test kills anything.
    pub fn start() -> Self {
        Self::start_with(true)
    }

    /// Starts a broker whose log flush is the broker's default (the operating system decides),
    /// which is what a throughput measurement means by a broker.
    pub fn start_for_throughput() -> Self {
        Self::start_with(false)
    }

    fn start_with(flush_every_message: bool) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let port = free_port();
        let controller_port = free_port();
        let name = format!(
            "{CONTAINER_PREFIX}{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::SeqCst)
        );
        let env = |key: &str, value: String| ["-e".to_owned(), format!("{key}={value}")];
        let mut args: Vec<String> = vec![
            "run".into(),
            "-d".into(),
            "--name".into(),
            name.clone(),
            "--label".into(),
            CONTAINER_LABEL.into(),
            "--network".into(),
            "host".into(),
        ];
        if let Ok(run) = std::env::var(RUN_ENV_VAR) {
            args.push("--label".into());
            args.push(format!("koral-connector-kafka-run={run}"));
        }
        for (key, value) in [
            ("KAFKA_NODE_ID", "1".to_owned()),
            ("KAFKA_PROCESS_ROLES", "broker,controller".to_owned()),
            (
                "KAFKA_LISTENERS",
                format!("PLAINTEXT://127.0.0.1:{port},CONTROLLER://127.0.0.1:{controller_port}"),
            ),
            (
                "KAFKA_ADVERTISED_LISTENERS",
                format!("PLAINTEXT://127.0.0.1:{port}"),
            ),
            ("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER".to_owned()),
            (
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT".to_owned(),
            ),
            (
                "KAFKA_CONTROLLER_QUORUM_VOTERS",
                format!("1@127.0.0.1:{controller_port}"),
            ),
            ("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT".to_owned()),
            ("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1".to_owned()),
            (
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR",
                "1".to_owned(),
            ),
            ("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1".to_owned()),
            ("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0".to_owned()),
            ("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false".to_owned()),
            // The tests produce records with timestamps in 1970 (`offset * 1000`). With the
            // default retention the broker's log cleaner, which first runs about 30 s after the
            // broker started, deletes such records as expired, and a slow test then finds its
            // partitions empty.
            ("KAFKA_LOG_RETENTION_MS", "-1".to_owned()),
            // the Kafka sink's default transaction timeout is one hour, above the broker's
            // default maximum of 15 minutes
            ("KAFKA_TRANSACTION_MAX_TIMEOUT_MS", "7200000".to_owned()),
        ] {
            args.extend(env(key, value));
        }
        if flush_every_message {
            args.extend(env("KAFKA_LOG_FLUSH_INTERVAL_MESSAGES", "1".to_owned()));
        }
        args.push(IMAGE.to_owned());
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        podman_ok(&arg_refs);
        let broker = Self { name, port };
        broker.wait_until_ready(Duration::from_secs(120));
        broker
    }

    pub fn bootstrap_servers(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    pub fn container_name(&self) -> &str {
        &self.name
    }

    fn wait_until_ready(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let consumer: Result<BaseConsumer, _> = ClientConfig::new()
                .set("bootstrap.servers", self.bootstrap_servers())
                .set("group.id", "readiness")
                .create();
            if let Ok(consumer) = consumer
                && consumer
                    .fetch_metadata(None, Duration::from_secs(2))
                    .is_ok_and(|metadata| !metadata.brokers().is_empty())
            {
                return;
            }
            if Instant::now() >= deadline {
                let log = podman(&["logs", "--tail", "40", &self.name]);
                panic!(
                    "the broker did not become ready; its log:\n{}{}",
                    String::from_utf8_lossy(&log.stdout),
                    String::from_utf8_lossy(&log.stderr)
                );
            }
            std::thread::sleep(Duration::from_millis(500));
        }
    }

    /// `podman restart`: the broker process restarts with its log directory intact.
    pub fn restart(&self) {
        podman_ok(&["restart", "-t", "5", &self.name]);
        self.wait_until_ready(Duration::from_secs(120));
    }

    /// Stops the broker without removing it.
    pub fn stop(&self) {
        podman_ok(&["stop", "-t", "5", &self.name]);
    }

    /// Starts a stopped broker again.
    pub fn start_again(&self) {
        podman_ok(&["start", &self.name]);
        self.wait_until_ready(Duration::from_secs(120));
    }

    fn exec_topics_tool(&self, args: &[&str]) -> String {
        let bootstrap = self.bootstrap_servers();
        let mut command = vec![
            "exec",
            &self.name,
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            &bootstrap,
        ];
        command.extend_from_slice(args);
        podman_ok(&command)
    }

    /// `createTestTopic(topic, numPartitions, 1)`: returns once the broker's metadata shows every
    /// partition with a leader.
    pub fn create_topic(&self, topic: &str, partitions: u32) {
        self.exec_topics_tool(&[
            "--create",
            "--topic",
            topic,
            "--partitions",
            &partitions.to_string(),
            "--replication-factor",
            "1",
        ]);
        self.wait_for_partitions(topic, partitions);
    }

    fn wait_for_partitions(&self, topic: &str, partitions: u32) {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", self.bootstrap_servers())
            .set("group.id", "metadata-wait")
            .create()
            .expect("create the metadata client");
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            if let Ok(metadata) = consumer.fetch_metadata(Some(topic), Duration::from_secs(5))
                && metadata.topics().iter().any(|t| {
                    t.name() == topic
                        && t.error().is_none()
                        && t.partitions().len() == partitions as usize
                        && t.partitions()
                            .iter()
                            .all(|p| p.error().is_none() && p.leader() >= 0)
                })
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "topic {topic} did not become available"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Adds partitions to an existing topic.
    pub fn alter_partitions(&self, topic: &str, partitions: u32) {
        self.exec_topics_tool(&[
            "--alter",
            "--topic",
            topic,
            "--partitions",
            &partitions.to_string(),
        ]);
        self.wait_for_partitions(topic, partitions);
    }

    /// `AdminClient.deleteRecords`, through the broker's own tool.
    pub fn delete_records(&self, offsets_json: &str) {
        let bootstrap = self.bootstrap_servers();
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let path = format!(
            "/tmp/delete-{}.json",
            COUNTER.fetch_add(1, Ordering::SeqCst)
        );
        podman_ok(&[
            "exec",
            &self.name,
            "sh",
            "-c",
            &format!(
                "echo '{offsets_json}' > {path} && /opt/kafka/bin/kafka-delete-records.sh --bootstrap-server {bootstrap} --offset-json-file {path}"
            ),
        ]);
    }

    pub fn delete_topic(&self, topic: &str) {
        self.exec_topics_tool(&["--delete", "--topic", topic]);
    }

    /// A producer, with the given extra properties.
    pub fn producer(&self, extra: &[(&str, &str)]) -> BaseProducer {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", self.bootstrap_servers());
        config.set("linger.ms", "0");
        for (key, value) in extra {
            config.set(*key, *value);
        }
        config.create().expect("create the producer")
    }

    /// Produces `value` to `partition` of `topic` with the timestamp `timestamp`, and waits for
    /// the delivery.
    pub fn produce(
        &self,
        producer: &BaseProducer,
        topic: &str,
        partition: i32,
        timestamp: Option<i64>,
        key: Option<&[u8]>,
        value: &[u8],
    ) {
        let mut record = BaseRecord::to(topic).partition(partition).payload(value);
        if let Some(key) = key {
            record = record.key(key);
        }
        if let Some(timestamp) = timestamp {
            record = record.timestamp(timestamp);
        }
        self.send_with_retry(producer, record);
        self.flush(producer);
    }

    /// Like [`Self::produce`] but leaves the delivery to a later [`Self::flush`].
    pub fn produce_unflushed(
        &self,
        producer: &BaseProducer,
        topic: &str,
        partition: i32,
        timestamp: Option<i64>,
        key: Option<&[u8]>,
        value: &[u8],
    ) {
        let mut record = BaseRecord::to(topic).partition(partition).payload(value);
        if let Some(key) = key {
            record = record.key(key);
        }
        if let Some(timestamp) = timestamp {
            record = record.timestamp(timestamp);
        }
        self.send_with_retry(producer, record);
    }

    /// Serves the delivery reports of `producer` without waiting for them, so that a producer
    /// that sends at its own pace does not wait for each acknowledgement.
    pub fn poll(&self, producer: &BaseProducer) {
        producer.poll(Duration::ZERO);
    }

    pub fn flush(&self, producer: &BaseProducer) {
        producer
            .flush(Duration::from_secs(30))
            .expect("flush the produced records");
    }

    fn send_with_retry<'a>(&self, producer: &BaseProducer, mut record: BaseRecord<'a, [u8], [u8]>) {
        loop {
            match producer.send(record) {
                Ok(()) => break,
                Err((error, returned)) => {
                    assert!(
                        matches!(
                            error,
                            rdkafka::error::KafkaError::MessageProduction(
                                rdkafka::types::RDKafkaErrorCode::QueueFull
                            )
                        ),
                        "produce failed: {error}"
                    );
                    producer.poll(Duration::from_millis(100));
                    record = returned;
                }
            }
        }
    }

    /// The state the broker's transaction coordinator holds for a transactional id, such as
    /// `Ongoing`, `CompleteCommit` or `CompleteAbort`; `None` if the id is unknown to it.
    pub fn transaction_state(&self, transactional_id: &str) -> Option<String> {
        let bootstrap = self.bootstrap_servers();
        let output = podman(&[
            "exec",
            &self.name,
            "/opt/kafka/bin/kafka-transactions.sh",
            "--bootstrap-server",
            &bootstrap,
            "list",
        ]);
        if !output.status.success() {
            return None;
        }
        // a header line, then one line per transaction:
        // TransactionalId, Coordinator, ProducerId, TransactionState
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| {
                let columns: Vec<&str> = line.split_whitespace().collect();
                (columns.len() == 4 && columns[0] == transactional_id)
                    .then(|| columns[3].to_owned())
            })
            .next()
    }

    /// Every record of the topic that a consumer reads from the beginning, partition by
    /// partition, with the given isolation level: `read_committed` reads up to the last stable
    /// offset.
    pub fn drain_topic(&self, topic: &str, read_committed: bool) -> Vec<DrainedRecord> {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", self.bootstrap_servers())
            .set("group.id", "drain")
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "true")
            .set(
                "isolation.level",
                if read_committed {
                    "read_committed"
                } else {
                    "read_uncommitted"
                },
            )
            .create()
            .expect("create the draining consumer");
        let metadata = consumer
            .fetch_metadata(Some(topic), Duration::from_secs(30))
            .expect("fetch the topic metadata");
        let partitions: Vec<i32> = metadata
            .topics()
            .iter()
            .filter(|t| t.name() == topic)
            .flat_map(|t| t.partitions().iter().map(|p| p.id()))
            .collect();
        let mut assignment = rdkafka::topic_partition_list::TopicPartitionList::new();
        for partition in &partitions {
            assignment
                .add_partition_offset(
                    topic,
                    *partition,
                    rdkafka::topic_partition_list::Offset::Beginning,
                )
                .expect("assign a partition");
        }
        consumer.assign(&assignment).expect("assign the partitions");
        let mut records = Vec::new();
        let mut at_end = std::collections::HashSet::new();
        let deadline = Instant::now() + Duration::from_secs(120);
        while at_end.len() < partitions.len() {
            assert!(Instant::now() < deadline, "draining {topic} timed out");
            match consumer.poll(Duration::from_millis(200)) {
                None => {}
                Some(Ok(message)) => {
                    use rdkafka::Message;
                    records.push(DrainedRecord {
                        partition: message.partition(),
                        offset: message.offset(),
                        key: message.key().map(<[u8]>::to_vec),
                        value: message.payload().map(<[u8]>::to_vec),
                        timestamp: message.timestamp().to_millis(),
                    });
                }
                Some(Err(rdkafka::error::KafkaError::PartitionEOF(partition))) => {
                    at_end.insert(partition);
                }
                Some(Err(error)) => panic!("draining {topic} failed: {error}"),
            }
        }
        records
    }

    /// A consumer that follows `topic` from the beginning of every partition and reports each
    /// record with the instant it arrived. Under `read_committed` a record of an open
    /// transaction is not delivered until its transaction commits.
    pub fn tail(&self, topic: &str, read_committed: bool) -> Tail {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", self.bootstrap_servers())
            .set("group.id", "tail")
            .set("enable.auto.commit", "false")
            .set("fetch.wait.max.ms", "5")
            .set(
                "isolation.level",
                if read_committed {
                    "read_committed"
                } else {
                    "read_uncommitted"
                },
            )
            .create()
            .expect("create the tailing consumer");
        let metadata = consumer
            .fetch_metadata(Some(topic), Duration::from_secs(30))
            .expect("fetch the topic metadata");
        let mut assignment = rdkafka::topic_partition_list::TopicPartitionList::new();
        for t in metadata.topics().iter().filter(|t| t.name() == topic) {
            for partition in t.partitions() {
                assignment
                    .add_partition_offset(
                        topic,
                        partition.id(),
                        rdkafka::topic_partition_list::Offset::Beginning,
                    )
                    .expect("assign a partition");
            }
        }
        consumer.assign(&assignment).expect("assign the partitions");
        Tail { consumer }
    }

    /// The offsets of the end of every partition, through the broker's own tool: the
    /// `OffsetSpec.latest()` of a `kafka-clients` admin client.
    pub fn get_offsets_tool(&self, topic: &str, time: &str) -> String {
        let bootstrap = self.bootstrap_servers();
        podman_ok(&[
            "exec",
            &self.name,
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            &bootstrap,
            "--topic",
            topic,
            "--time",
            time,
        ])
    }
}

// The broker image declares anonymous volumes; `rm -v` removes them with the container, as
// otherwise every broker leaves volumes behind until podman runs out of volume locks.
/// A consumer following a topic; see [`Broker::tail`].
pub struct Tail {
    consumer: BaseConsumer,
}

impl Tail {
    /// The next record and the instant it was received, waiting up to `timeout`.
    pub fn next(&self, timeout: Duration) -> Option<(DrainedRecord, Instant)> {
        use rdkafka::Message;
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.consumer.poll(remaining.min(Duration::from_millis(50))) {
                Some(Ok(message)) => {
                    return Some((
                        DrainedRecord {
                            partition: message.partition(),
                            offset: message.offset(),
                            key: message.key().map(<[u8]>::to_vec),
                            value: message.payload().map(<[u8]>::to_vec),
                            timestamp: message.timestamp().to_millis(),
                        },
                        Instant::now(),
                    ));
                }
                Some(Err(error)) => panic!("tailing failed: {error}"),
                None if Instant::now() >= deadline => return None,
                None => {}
            }
        }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = podman(&["rm", "-f", "-v", "-t", "0", &self.name]);
    }
}
