//! The Calc operator on a real Kafka broker: `WHERE` and computed columns from one topic to
//! another through the engine this build links, with the exactly-once sink. Rows of mixed shapes
//! go in; only the matching rows come out, with the computed values, once, across a checkpoint,
//! a killed process and a restore. The negative cases are a NULL predicate (a row whose predicate
//! is UNKNOWN does not pass), a type error (refused when the script is planned) and an
//! arithmetic error (fails the job, and nothing is committed).
//!
//! These tests need podman and the `apache/kafka` image and are ignored by default; see
//! `crates/connector-kafka/tests/broker-tests`.

mod kafka_support;

use kafka_support::{
    Process, Row, Topics, assert_exactly, committed, produce, uncommitted, wait_until,
};
use koral::{JobConfig, Outcome, RunError, StopHandle, builtin_engine};
use koral_connector_kafka::test_utils::{Broker, SharedBroker};
use std::time::Duration;

static BROKER: SharedBroker = SharedBroker::new();

const SELECT: &str = "SELECT UPPER(attr_1), id % 1000000 * 2 + 1, attr_2 || 'x', \
                      COALESCE(NULLIF(attr_3, 'dropped-1'), 'none') FROM source \
                      WHERE id % 1000000 % 3 <> 0 AND NULLIF(attr_2, 'v4-0') <> 'zzz'";

fn script_with(broker: &Broker, topics: &Topics, bounded: bool, query: &str) -> String {
    let bound = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    let (bootstrap, source, sink, prefix) = (
        broker.bootstrap_servers(),
        &topics.source,
        &topics.sink,
        &topics.prefix,
    );
    format!(
        "CREATE TEMPORARY TABLE source (id BIGINT NOT NULL, attr_1 STRING, attr_2 STRING, \
         attr_3 STRING) WITH ('connector' = 'kafka', 'topic' = '{source}', 'format' = 'csv', \
         'properties.bootstrap.servers' = '{bootstrap}', 'properties.group.id' = 'calc', \
         'scan.startup.mode' = 'earliest-offset'{bound});\n\
         CREATE TEMPORARY TABLE sink (a STRING, b INT, c STRING, d STRING) WITH \
         ('connector' = 'kafka', 'topic' = '{sink}', 'format' = 'csv', \
         'properties.bootstrap.servers' = '{bootstrap}', \
         'sink.delivery-guarantee' = 'exactly-once', 'sink.transactional-id-prefix' = '{prefix}');\n\
         INSERT INTO sink {query};\n"
    )
}

fn script(broker: &Broker, topics: &Topics, bounded: bool) -> String {
    script_with(broker, topics, bounded, SELECT)
}

/// Row `index` of `partition`. The query keeps the rows whose index is not a multiple of 3, and
/// drops the row `v4-0` through a NULL predicate (`NULLIF(attr_2, 'v4-0') <> 'zzz'` is UNKNOWN
/// there). Every seventh row has CSV quoting in `attr_1`.
fn row(partition: i32, index: usize) -> Row {
    let a1 = format!("p{partition}-{index}");
    let a2 = format!("v{index}-{partition}");
    let a3 = format!("dropped-{index}");
    let id = partition as usize * 1_000_000 + index;
    let quoted = index % 7 == 3;
    let source_a1 = if quoted {
        format!("\"{a1}, \"\"q\"\"\"")
    } else {
        a1.clone()
    };
    let upper = a1.to_uppercase();
    let sink_a1 = if quoted {
        format!("\"{upper}, \"\"Q\"\"\"")
    } else {
        upper
    };
    let d = if a3 == "dropped-1" { "none" } else { &a3 };
    Row {
        partition,
        index,
        source: format!("{id},{source_a1},{a2},{a3}"),
        expected: format!("{sink_a1},{},{a2}x,{d}", index * 2 + 1),
    }
}

fn rows(partitions: i32, from: usize, to: usize) -> Vec<Row> {
    (from..to)
        .flat_map(|i| (0..partitions).map(move |p| row(p, i)))
        .collect()
}

/// The rows the query lets through.
fn matching(all: &[Row]) -> Vec<&Row> {
    all.iter()
        .filter(|r| r.index % 3 != 0 && !(r.partition == 0 && r.index == 4))
        .collect()
}

fn owned(rows: Vec<&Row>) -> Vec<Row> {
    rows.into_iter()
        .map(|r| Row {
            partition: r.partition,
            index: r.index,
            source: r.source.clone(),
            expected: r.expected.clone(),
        })
        .collect()
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn only_matching_rows_reach_the_sink_with_their_computed_values() {
    let broker = BROKER.acquire();
    let topics = Topics::create(&broker, 2);
    let all = rows(2, 0, 200);
    produce(&broker, &topics.source, &all);
    let directory = tempfile::tempdir().unwrap();

    let report = builtin_engine()
        .run_script(
            &script(&broker, &topics, true),
            &JobConfig::new(directory.path().join("job")),
            &StopHandle::new(),
        )
        .expect("the job runs");

    assert_eq!(report.outcome, Outcome::Finished);
    let expected = owned(matching(&all));
    assert!(expected.len() < all.len() && expected.len() > 200);
    assert_exactly(&committed(&broker, &topics.sink), &expected);
    // Nothing is left in an open or aborted transaction.
    assert_eq!(uncommitted(&broker, &topics.sink), expected.len());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_filtered_job_killed_between_checkpoints_restores_without_loss_or_duplicates() {
    let broker = BROKER.acquire();
    let topics = Topics::create(&broker, 2);
    let first = rows(2, 0, 100);
    produce(&broker, &topics.source, &first);
    let directory = tempfile::tempdir().unwrap();
    let job = directory.path().join("job");
    let script = script(&broker, &topics, false);

    let first_matching = owned(matching(&first));
    let mut doomed = Process::spawn(directory.path(), &job, "first", &script, false, 8_000);
    wait_until(
        "the first checkpoint's commit",
        Duration::from_secs(60),
        || committed(&broker, &topics.sink).len() == first_matching.len(),
    );
    let second = rows(2, 100, 200);
    produce(&broker, &topics.source, &second);
    wait_until(
        "the second batch in an open transaction",
        Duration::from_secs(60),
        || uncommitted(&broker, &topics.sink) > first_matching.len(),
    );
    doomed.child.kill().unwrap();
    doomed.wait_for_exit(Duration::from_secs(10));
    assert_eq!(
        committed(&broker, &topics.sink).len(),
        first_matching.len(),
        "a checkpoint committed the second batch before the kill. Output:\n{}",
        doomed.output()
    );

    let third = rows(2, 200, 260);
    produce(&broker, &topics.source, &third);
    let mut restored = Process::spawn(directory.path(), &job, "second", &script, true, 3_000);
    let all: Vec<Row> = first.into_iter().chain(second).chain(third).collect();
    let expected = owned(matching(&all));
    wait_until(
        "every matching record committed",
        Duration::from_secs(120),
        || committed(&broker, &topics.sink).len() >= expected.len(),
    );
    restored.signal("TERM");
    let status = restored.wait_for_exit(Duration::from_secs(60));
    assert!(status.success(), "{}", restored.output());

    assert_exactly(&committed(&broker, &topics.sink), &expected);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_type_error_is_refused_when_the_script_is_planned_and_nothing_runs() {
    let broker = BROKER.acquire();
    let topics = Topics::create(&broker, 1);
    for (query, mention) in [
        (
            "SELECT attr_1, id, attr_2, attr_3 FROM source WHERE attr_1 + 1 > 2",
            "'+'",
        ),
        (
            "SELECT attr_1, id, attr_2, attr_3 FROM source WHERE id = attr_1",
            "cannot compare",
        ),
        (
            "SELECT attr_1, id, attr_2, attr_3 FROM source WHERE id",
            "condition",
        ),
    ] {
        let error = builtin_engine()
            .plan(&script_with(&broker, &topics, true, query))
            .map(|_| ())
            .expect_err("refused")
            .to_string();
        assert!(error.contains(mention), "{query}: {error}");
    }
    assert!(uncommitted(&broker, &topics.sink) == 0);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn an_arithmetic_error_fails_the_job_and_commits_nothing() {
    let broker = BROKER.acquire();
    let topics = Topics::create(&broker, 1);
    // Row 5 has id 5: the divisor `id - 5` is zero there.
    produce(&broker, &topics.source, &rows(1, 0, 50));
    let directory = tempfile::tempdir().unwrap();
    let query = "SELECT attr_1, 100 / (id % 1000000 - 5), attr_2, attr_3 FROM source";

    let error = builtin_engine()
        .run_script(
            &script_with(&broker, &topics, true, query),
            &JobConfig::new(directory.path().join("job")),
            &StopHandle::new(),
        )
        .expect_err("the job fails");

    assert!(
        matches!(&error, RunError::Failed(cause) if cause.contains("division by zero")),
        "{error}"
    );
    assert!(committed(&broker, &topics.sink).is_empty());
}

/// A source whose rows carry an event time, declared `WATERMARK FOR ts AS ts - INTERVAL '5'
/// SECOND`, into the two-column sink.
fn watermark_script(broker: &Broker, topics: &Topics, bounded: bool) -> String {
    let bound = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    let (bootstrap, source, sink, prefix) = (
        broker.bootstrap_servers(),
        &topics.source,
        &topics.sink,
        &topics.prefix,
    );
    format!(
        "CREATE TEMPORARY TABLE source (id BIGINT NOT NULL, attr_1 STRING, attr_2 STRING, \
         ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '5' SECOND) WITH \
         ('connector' = 'kafka', 'topic' = '{source}', 'format' = 'csv', \
         'properties.bootstrap.servers' = '{bootstrap}', 'properties.group.id' = 'wm', \
         'scan.startup.mode' = 'earliest-offset'{bound});\n\
         CREATE TEMPORARY TABLE sink (a STRING, b STRING) WITH ('connector' = 'kafka', \
         'topic' = '{sink}', 'format' = 'csv', 'properties.bootstrap.servers' = '{bootstrap}', \
         'sink.delivery-guarantee' = 'exactly-once', 'sink.transactional-id-prefix' = '{prefix}');\n\
         INSERT INTO sink SELECT attr_1, attr_2 FROM source;\n"
    )
}

/// Row `index`: the event time is `index` seconds after midnight of 2024-01-01.
fn timed_row(index: usize) -> Row {
    let (a1, a2) = (format!("a{index}"), format!("b{index}"));
    Row {
        partition: 0,
        index,
        source: format!(
            "{index},{a1},{a2},2024-01-01 00:{:02}:{:02}.000",
            index / 60,
            index % 60
        ),
        expected: format!("{a1},{a2}"),
    }
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_source_with_a_watermark_runs_on_a_real_broker_with_its_timers_and_stops_cleanly() {
    let broker = BROKER.acquire();
    let topics = Topics::create(&broker, 1);
    let rows: Vec<Row> = (0..150).map(timed_row).collect();
    produce(&broker, &topics.source, &rows);

    // Bounded: the assigner emits the final watermark when the input ends, and the job finishes.
    let directory = tempfile::tempdir().unwrap();
    let report = builtin_engine()
        .run_script(
            &watermark_script(&broker, &topics, true),
            &JobConfig::new(directory.path().join("bounded")),
            &StopHandle::new(),
        )
        .expect("the job runs");
    assert_eq!(report.outcome, Outcome::Finished);
    assert_exactly(&committed(&broker, &topics.sink), &rows);

    // Unbounded, in the binary: the periodic timer of the assigner runs in the real task, and a
    // stop with timers pending completes the job.
    let topics = Topics::create(&broker, 1);
    produce(&broker, &topics.source, &rows);
    let job = directory.path().join("unbounded");
    let mut process = Process::spawn(
        directory.path(),
        &job,
        "run",
        &watermark_script(&broker, &topics, false),
        false,
        2_000,
    );
    wait_until("every record committed", Duration::from_secs(60), || {
        committed(&broker, &topics.sink).len() == rows.len()
    });
    process.signal("TERM");
    let status = process.wait_for_exit(Duration::from_secs(60));
    assert!(status.success(), "{}", process.output());
    assert_exactly(&committed(&broker, &topics.sink), &rows);
}
