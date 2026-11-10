//! The passthrough script both Kafka tests run.
#![allow(dead_code)]

/// `INSERT INTO sink SELECT attr_1, attr_2 FROM source`, Kafka to Kafka with CSV and the
/// exactly-once sink. A bounded source ends at the latest offsets when the job starts.
pub fn script(bootstrap: &str, source: &str, sink: &str, prefix: &str, bounded: bool) -> String {
    script_with_query(
        bootstrap,
        source,
        sink,
        prefix,
        bounded,
        "SELECT attr_1, attr_2 FROM source",
    )
}

/// The same tables with another query into the two-column sink.
pub fn script_with_query(
    bootstrap: &str,
    source: &str,
    sink: &str,
    prefix: &str,
    bounded: bool,
    query: &str,
) -> String {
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
         INSERT INTO sink {query};\n"
    )
}

use koral_connector_kafka::test_utils::{Broker, DrainedRecord};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub fn unique(prefix: &str) -> String {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

/// One produced record and the line the sink must hold for it.
pub struct Row {
    pub partition: i32,
    pub index: usize,
    pub source: String,
    pub expected: String,
}

pub struct Topics {
    pub source: String,
    pub sink: String,
    pub prefix: String,
}

impl Topics {
    pub fn create(broker: &Broker, source_partitions: u32) -> Self {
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

pub fn produce(broker: &Broker, topic: &str, rows: &[Row]) {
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

pub fn lines(records: &[DrainedRecord]) -> Vec<String> {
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

pub fn committed(broker: &Broker, topic: &str) -> Vec<String> {
    lines(&broker.drain_topic(topic, true))
}

pub fn uncommitted(broker: &Broker, topic: &str) -> usize {
    broker.drain_topic(topic, false).len()
}

/// The sink holds exactly the projections of `rows`: each once, none other, and the rows of one
/// source partition in the order they were produced. One value per record and no row-kind
/// marker: CSV carries none, so an insert-only job writes only the projected columns.
pub fn assert_exactly(sink: &[String], rows: &[Row]) {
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

pub fn wait_until(what: &str, timeout: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

pub struct Process {
    pub child: Child,
    log: PathBuf,
}

impl Process {
    pub fn spawn(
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

    pub fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    pub fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success());
    }

    pub fn wait_for_exit(&mut self, timeout: Duration) -> std::process::ExitStatus {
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
