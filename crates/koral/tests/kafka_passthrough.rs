//! The first real query, `INSERT INTO sink SELECT attr_1, attr_2 FROM source`, from one Kafka
//! topic to another, through the engine this build links (`koral::builtin_engine`) and, where a
//! process must die, through the `koral` binary.
//!
//! These tests need podman and the `apache/kafka` image and are ignored by default; see
//! `crates/connector-kafka/tests/broker-tests`, which runs them and removes the containers of
//! its run. Every broker container is labelled `koral-connector-kafka-tests=1` and is removed
//! when the test that started it ends.

mod kafka_support;

use kafka_support::{
    Process, Row, Topics, assert_exactly, committed, produce, uncommitted, wait_until,
};
use koral::{JobConfig, Outcome, StopHandle, builtin_engine};
use koral_connector_kafka::test_utils::{Broker, SharedBroker};
use std::time::Duration;

static BROKER: SharedBroker = SharedBroker::new();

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

fn script(broker: &Broker, topics: &Topics, bounded: bool) -> String {
    kafka_support::script(
        &broker.bootstrap_servers(),
        &topics.source,
        &topics.sink,
        &topics.prefix,
        bounded,
    )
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
    let mut doomed = Process::spawn(directory.path(), &job, "first", &script, false, 8_000);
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
    doomed.child.kill().unwrap();
    doomed.wait_for_exit(Duration::from_secs(10));
    // The kill must come between checkpoints: the second batch is in an open transaction and
    // no checkpoint has committed it. (The interval is 8 s; if a loaded machine let a
    // checkpoint in before the kill, this fails and the test is run again.)
    assert_eq!(
        committed(&broker, &topics.sink).len(),
        first.len(),
        "a checkpoint committed the second batch before the kill. Output:\n{}",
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
