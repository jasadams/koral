//! The first real query, `INSERT INTO sink SELECT attr_1, attr_2 FROM source`, from one Kafka
//! topic to another, through the engine this build links (`koral::builtin_engine`) and, where a
//! process must die, through the `koral` binary.
//!
//! These tests need podman and the `apache/kafka` image and are ignored by default; see
//! `crates/connector-kafka/tests/broker-tests`, which runs them and removes the containers of
//! its run. Every broker container is labelled `koral-connector-kafka-tests=1` and is removed
//! when the test that started it ends.

use koral::{JobConfig, Outcome, StopHandle, builtin_engine};
use koral_connector_kafka::test_utils::{Broker, DrainedRecord, SharedBroker};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

static BROKER: SharedBroker = SharedBroker::new();

fn unique(prefix: &str) -> String {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

/// One produced record and the line the sink must hold for it.
struct Row {
    partition: i32,
    index: usize,
    source: String,
    expected: String,
}

/// Row `index` of `partition`: distinct `attr_1` and `attr_2`, a third column the query drops,
/// and every seventh row with CSV quoting in `attr_1` so exact values include the codec's work.
fn row(partition: i32, index: usize) -> Row {
    let a1 = format!("p{partition}-{index}");
    let a2 = format!("v{index}-{partition}");
    let id = partition as usize * 1_000_000 + index;
    let (source_a1, sink_a1) = if index % 7 == 3 {
        (
            format!("\"{a1}, \"\"q\"\"\""),
            format!("\"{a1}, \"\"q\"\"\""),
        )
    } else {
        (a1.clone(), a1)
    };
    Row {
        partition,
        index,
        source: format!("{id},{source_a1},{a2},dropped-{index}"),
        expected: format!("{sink_a1},{a2}"),
    }
}

fn rows(partitions: i32, from: usize, to: usize) -> Vec<Row> {
    (from..to)
        .flat_map(|i| (0..partitions).map(move |p| row(p, i)))
        .collect()
}

struct Topics {
    source: String,
    sink: String,
    prefix: String,
}

impl Topics {
    fn create(broker: &Broker, source_partitions: u32) -> Self {
        let topics = Self {
            source: unique("passthrough-in"),
            sink: unique("passthrough-out"),
            prefix: unique("passthrough-tx"),
        };
        broker.create_topic(&topics.source, source_partitions);
        broker.create_topic(&topics.sink, 1);
        topics
    }
}

fn produce(broker: &Broker, topic: &str, rows: &[Row]) {
    let producer = broker.producer(&[]);
    for row in rows {
        broker.produce_unflushed(
            &producer,
            topic,
            row.partition,
            None,
            None,
            row.source.as_bytes(),
        );
    }
    broker.flush(&producer);
}

fn script(broker: &Broker, topics: &Topics, bounded: bool) -> String {
    let bound = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TEMPORARY TABLE source (id BIGINT NOT NULL, attr_1 STRING, attr_2 STRING, \
         attr_3 STRING) WITH ('connector' = 'kafka', 'topic' = '{source}', 'format' = 'csv', \
         'properties.bootstrap.servers' = '{bootstrap}', 'properties.group.id' = 'passthrough', \
         'scan.startup.mode' = 'earliest-offset'{bound});\n\
         CREATE TEMPORARY TABLE sink (attr_1 STRING, attr_2 STRING) WITH ('connector' = 'kafka', \
         'topic' = '{sink}', 'format' = 'csv', 'properties.bootstrap.servers' = '{bootstrap}', \
         'sink.delivery-guarantee' = 'exactly-once', 'sink.transactional-id-prefix' = '{prefix}');\n\
         INSERT INTO sink SELECT attr_1, attr_2 FROM source;\n",
        source = topics.source,
        sink = topics.sink,
        prefix = topics.prefix,
        bootstrap = broker.bootstrap_servers(),
    )
}

fn lines(records: &[DrainedRecord]) -> Vec<String> {
    records
        .iter()
        .map(|record| {
            assert!(record.key.is_none(), "the sink table defines no key");
            let value = String::from_utf8(record.value.clone().expect("a record, not a tombstone"))
                .expect("CSV is UTF-8");
            // Flink's CSV serialization schema writes one record per message, without the
            // line terminator the file format would add.
            assert!(!value.ends_with('\n'), "{value:?}");
            value
        })
        .collect()
}

fn committed(broker: &Broker, topic: &str) -> Vec<String> {
    lines(&broker.drain_topic(topic, true))
}

fn uncommitted(broker: &Broker, topic: &str) -> usize {
    broker.drain_topic(topic, false).len()
}

/// The sink holds exactly the projections of `rows`: each once, none other, and the rows of one
/// source partition in the order they were produced. One value per record and no row-kind
/// marker: CSV carries none, so an insert-only job writes only the projected columns.
fn assert_exactly(sink: &[String], rows: &[Row]) {
    let expected: HashMap<&str, (i32, usize)> = rows
        .iter()
        .map(|r| (r.expected.as_str(), (r.partition, r.index)))
        .collect();
    assert_eq!(expected.len(), rows.len(), "the test rows are distinct");
    let mut seen = HashSet::new();
    let mut last: BTreeMap<i32, usize> = BTreeMap::new();
    for line in sink {
        let (partition, index) = *expected
            .get(line.as_str())
            .unwrap_or_else(|| panic!("the sink holds a record nobody produced: {line:?}"));
        assert!(seen.insert(line.clone()), "duplicate in the sink: {line:?}");
        if let Some(before) = last.insert(partition, index) {
            assert!(
                before < index,
                "partition {partition} reordered: {before} before {index}"
            );
        }
    }
    let missing: Vec<_> = expected.keys().filter(|k| !seen.contains(**k)).collect();
    assert!(missing.is_empty(), "lost records: {missing:?}");
    assert_eq!(sink.len(), rows.len());
}

fn wait_until(what: &str, timeout: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_bounded_passthrough_writes_exactly_the_projected_columns_once() {
    let broker = BROKER.acquire();
    let topics = Topics::create(&broker, 2);
    let rows = rows(2, 0, 200);
    produce(&broker, &topics.source, &rows);
    let directory = tempfile::tempdir().unwrap();

    let report = builtin_engine()
        .run_script(
            &script(&broker, &topics, true),
            &JobConfig::new(directory.path().join("job")),
            &StopHandle::new(),
        )
        .expect("the job runs");

    assert_eq!(report.outcome, Outcome::Finished);
    let sink = committed(&broker, &topics.sink);
    assert_exactly(&sink, &rows);
    // Nothing is left in an open or aborted transaction: what a read-uncommitted consumer sees
    // is what a committed one sees.
    assert_eq!(uncommitted(&broker, &topics.sink), rows.len());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn an_empty_bounded_source_finishes_and_writes_nothing() {
    let broker = BROKER.acquire();
    let topics = Topics::create(&broker, 1);
    let directory = tempfile::tempdir().unwrap();
    let report = builtin_engine()
        .run_script(
            &script(&broker, &topics, true),
            &JobConfig::new(directory.path().join("job")),
            &StopHandle::new(),
        )
        .expect("the job runs");
    assert_eq!(report.outcome, Outcome::Finished);
    assert!(committed(&broker, &topics.sink).is_empty());
}

struct Process {
    child: Child,
    log: PathBuf,
}

impl Process {
    fn spawn(
        directory: &Path,
        job: &Path,
        name: &str,
        script: &str,
        restore: bool,
        interval_ms: u32,
    ) -> Self {
        let script_path = directory.join(format!("{name}.sql"));
        std::fs::write(&script_path, script).unwrap();
        let log = directory.join(format!("{name}.log"));
        let file = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_koral"));
        command
            .args(["run", "--job-dir"])
            .arg(job)
            .args(["--checkpoint-interval-ms", &interval_ms.to_string()]);
        if restore {
            command.args(["--restore", "latest"]);
        }
        let child = command
            .arg(&script_path)
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .spawn()
            .expect("start the koral binary");
        Self { child, log }
    }

    fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success());
    }

    fn wait_for_exit(&mut self, timeout: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "the process did not exit; its output:\n{}",
                self.output()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn nothing_is_visible_until_a_checkpoint_completes_and_a_stop_completes_one() {
    let broker = BROKER.acquire();
    let topics = Topics::create(&broker, 1);
    let rows = rows(1, 0, 100);
    produce(&broker, &topics.source, &rows);
    let directory = tempfile::tempdir().unwrap();
    let job = directory.path().join("job");
    // The interval is 30 s: until the stop, the records wait in the open transaction.
    let mut process = Process::spawn(
        directory.path(),
        &job,
        "run",
        &script(&broker, &topics, false),
        false,
        30_000,
    );

    wait_until(
        "the records in the open transaction",
        Duration::from_secs(60),
        || uncommitted(&broker, &topics.sink) == rows.len(),
    );
    assert!(
        committed(&broker, &topics.sink).len() < rows.len(),
        "the commit came before any checkpoint"
    );
    process.signal("TERM");
    let status = process.wait_for_exit(Duration::from_secs(60));
    assert!(status.success(), "{}", process.output());
    assert!(
        process.output().starts_with("stopped:"),
        "{}",
        process.output()
    );
    assert_exactly(&committed(&broker, &topics.sink), &rows);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_job_killed_between_checkpoints_restores_without_loss_or_duplicates() {
    let broker = BROKER.acquire();
    let topics = Topics::create(&broker, 2);
    let first = rows(2, 0, 100);
    produce(&broker, &topics.source, &first);
    let directory = tempfile::tempdir().unwrap();
    let job = directory.path().join("job");
    let script = script(&broker, &topics, false);

    // First attempt: the first records are committed by a checkpoint, the next are written in
    // the open transaction of the following one, and the process dies (SIGKILL) there.
    let mut doomed = Process::spawn(directory.path(), &job, "first", &script, false, 3_000);
    wait_until(
        "the first checkpoint's commit",
        Duration::from_secs(60),
        || committed(&broker, &topics.sink).len() == first.len(),
    );
    let second = rows(2, 100, 200);
    produce(&broker, &topics.source, &second);
    wait_until(
        "the second batch in an open transaction",
        Duration::from_secs(60),
        || uncommitted(&broker, &topics.sink) > first.len(),
    );
    let before_kill = committed(&broker, &topics.sink).len();
    doomed.child.kill().unwrap();
    doomed.wait_for_exit(Duration::from_secs(10));
    assert_eq!(
        before_kill,
        first.len(),
        "the kill must come between checkpoints; the checkpoint interval is 3 s. Output:\n{}",
        doomed.output()
    );

    // Second attempt, restoring from the newest completed checkpoint; it gets a third batch.
    let third = rows(2, 200, 260);
    produce(&broker, &topics.source, &third);
    let mut restored = Process::spawn(directory.path(), &job, "second", &script, true, 3_000);
    let all: Vec<Row> = first.into_iter().chain(second).chain(third).collect();
    wait_until("every record committed", Duration::from_secs(120), || {
        committed(&broker, &topics.sink).len() >= all.len()
    });
    restored.signal("TERM");
    let status = restored.wait_for_exit(Duration::from_secs(60));
    assert!(status.success(), "{}", restored.output());

    assert_exactly(&committed(&broker, &topics.sink), &all);
}
