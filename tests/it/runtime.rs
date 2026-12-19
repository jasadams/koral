//! The runtime: a job's stages as parallel instances on threads (KOR-92).
//!
//! These tests set the cores themselves, so they mean the same at every `KORAL_TEST_CORES`.
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, config, create_topic, produce_json, read_all, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record, StartOffset};
use koral::state::StateStore;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// A job config on `cores` cores.
fn on(cores: usize, dir: &std::path::Path, interval_ms: u64) -> koral::JobConfig {
    let mut config = config(dir, interval_ms);
    config.cores = cores;
    config
}

async fn run(script: &str, config: &koral::JobConfig, wait: Duration) -> Result<koral::JobReport, anyhow::Error> {
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    tokio::time::timeout(wait, koral::run(job, config, stopped))
        .await
        .expect("the job should finish")
}

/// Every value of one partition of a topic, in order.
async fn read_partition(client: &Client, topic: &str, partition: i32) -> Vec<serde_json::Value> {
    let end = client
        .resolve_offset(topic, partition, StartOffset::Latest)
        .await
        .unwrap();
    let mut out = Vec::new();
    let mut offset = 0;
    while offset < end {
        let fetched = client
            .fetch(topic, partition, offset, 1 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        for r in fetched.records {
            out.push(serde_json::from_slice(&r.value.unwrap()).unwrap());
        }
    }
    out
}

/// `partitions` input partitions with `per` events each (`e<partition * 1000 + i>`).
async fn fill(client: &Client, input: &str, partitions: i32, per: u64) {
    create_topic(input, partitions).await;
    for partition in 0..partitions {
        let records: Vec<Record> = (0..per)
            .map(|i| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(
                    serde_json::json!({"event_id": format!("e{}", partition as u64 * 1000 + i)}).to_string(),
                )),
            })
            .collect();
        client.produce(input, partition as i32, &records).await.unwrap();
    }
}

fn pass_through(input: &str, output: &str, sink_options: &str) -> String {
    let b = broker();
    format!(
        "CREATE TEMPORARY TABLE events (
           event_id STRING NOT NULL, part INT METADATA FROM 'partition' VIRTUAL
         ) WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TEMPORARY TABLE out (event_id STRING NOT NULL, part INT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}'{sink_options});
         INSERT INTO out SELECT event_id, part FROM events;"
    )
}

/// Three source partitions at four cores: each of three instances reads one, the fourth has
/// no partition and is idle. Every row arrives once and each partition's rows keep their order.
#[tokio::test]
async fn a_three_partition_pass_through_at_four_cores_delivers_every_row_once_in_order() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 3, 400).await;
    let dir = tempfile::tempdir().unwrap();
    let report = run(
        &pass_through(&input, &output, ""),
        &on(4, dir.path(), 100),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert_eq!((report.rows_read, report.rows_written), (1200, 1200));
    // Every instance with a partition took rows; the one without took none.
    let by_instance: Vec<u64> = (0..4)
        .map(|i| {
            report
                .source_rows
                .iter()
                .find(|(name, _)| name.ends_with(&format!("@{i}")))
                .map(|(_, rows)| *rows)
                .unwrap_or_else(|| panic!("no report for instance {i}: {:?}", report.source_rows))
        })
        .collect();
    assert_eq!(by_instance, vec![400, 400, 400, 0], "{:?}", report.source_rows);
    let rows = read_all(&client, &output).await;
    assert_eq!(rows.len(), 1200, "every input row arrives once");
    for partition in 0..3i64 {
        let expected: Vec<String> = (0..400).map(|i| format!("e{}", partition * 1000 + i)).collect();
        let seen: Vec<String> = rows
            .iter()
            .filter(|r| r["part"].as_i64() == Some(partition))
            .map(|r| r["event_id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(seen, expected, "partition {partition} keeps its order");
    }
}

/// A sink with no key and no partitioner spreads its rows over every partition of its topic.
#[tokio::test]
async fn a_keyless_sink_with_no_partitioner_writes_every_partition() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 4, 2000).await;
    create_topic(&output, 4).await;
    let dir = tempfile::tempdir().unwrap();
    run(
        &pass_through(&input, &output, ""),
        &on(4, dir.path(), 100),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let mut total = 0;
    for partition in 0..4 {
        let rows = read_partition(&client, &output, partition).await;
        assert!(!rows.is_empty(), "partition {partition} of the output received no row");
        total += rows.len();
    }
    assert_eq!(total, 8000, "every row arrives once");
}

/// `'fixed'` sends writer `i`'s rows to partition `i % P`: at four cores, with four source
/// partitions, each reaches its own output partition; at one core everything lands in 0.
#[tokio::test]
async fn the_fixed_partitioner_keeps_each_writers_rows_in_its_partition() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 4, 300).await;
    create_topic(&output, 4).await;
    let dir = tempfile::tempdir().unwrap();
    let fixed = ", 'sink.partitioner' = 'fixed'";
    run(
        &pass_through(&input, &output, fixed),
        &on(4, dir.path(), 100),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    for partition in 0..4i64 {
        let rows = read_partition(&client, &output, partition as i32).await;
        assert_eq!(rows.len(), 300, "partition {partition}");
        assert!(
            rows.iter().all(|r| r["part"].as_i64() == Some(partition)),
            "output partition {partition} holds another source partition's rows"
        );
    }

    let output = topic("out");
    create_topic(&output, 4).await;
    let dir = tempfile::tempdir().unwrap();
    run(
        &pass_through(&input, &output, fixed),
        &on(1, dir.path(), 100),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert_eq!(
        read_partition(&client, &output, 0).await.len(),
        1200,
        "at one core: partition 0"
    );
    for partition in 1..4 {
        assert!(read_partition(&client, &output, partition).await.is_empty());
    }
}

/// One instance's error ends the job at four cores on the current-thread runtime, within a
/// timeout, with every thread gone: the state directory opens again at once, which it would not
/// with an instance still holding the store.
#[tokio::test(flavor = "current_thread")]
async fn one_instances_error_ends_the_job_at_four_cores_on_the_current_thread_runtime() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 3, 200).await;
    // Partition 2 holds a record that is not a JSON object: its instance fails to decode it.
    client
        .produce(
            &input,
            2,
            &[Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from_static(b"not json")),
            }],
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let error = run(
        &pass_through(&input, &output, ""),
        &on(4, dir.path(), 100),
        Duration::from_secs(30),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("decode events-"),
        "{error:#}"
    );
    StateStore::open(dir.path()).expect("every instance has left: the state store opens");
}

static COMMIT_FAILS: AtomicBool = AtomicBool::new(true);

fn fail_the_first_commit(point: &str) -> anyhow::Result<()> {
    if point == "commit" && COMMIT_FAILS.swap(false, Ordering::SeqCst) {
        anyhow::bail!("the commit failed");
    }
    Ok(())
}

/// A sum per key into a keyed sink.
fn sums(input: &str, output: &str, bounded: bool) -> String {
    let b = broker();
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TEMPORARY TABLE events (k STRING NOT NULL, v BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TEMPORARY TABLE totals (k STRING, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         INSERT INTO totals SELECT k, SUM(v) AS total FROM events GROUP BY k;"
    )
}

/// The last row per key of a keyed sink's topic (a tombstone deletes its key).
async fn latest(client: &Client, topic: &str) -> BTreeMap<String, i64> {
    let end = client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap();
    let mut out = BTreeMap::new();
    let mut offset = 0;
    while offset < end {
        let fetched = client
            .fetch(topic, 0, offset, 1 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        for record in fetched.records {
            let key: serde_json::Value = serde_json::from_slice(&record.key.unwrap()).unwrap();
            let key = key["k"].as_str().unwrap().to_string();
            match record.value {
                Some(value) => {
                    let row: serde_json::Value = serde_json::from_slice(&value).unwrap();
                    out.insert(key, row["total"].as_i64().unwrap());
                }
                None => {
                    out.remove(&key);
                }
            }
        }
    }
    out
}

/// A commit that fails fails the job, and a restart gives what an uninterrupted run gives.
#[tokio::test]
async fn a_failed_commit_fails_the_job_and_the_restart_is_exact() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("totals"));
    let rows: Vec<serde_json::Value> = (0..300)
        .map(|i| serde_json::json!({"k": format!("k{}", i % 7), "v": i}))
        .collect();
    produce_json(&client, &input, &rows).await;
    let dir = tempfile::tempdir().unwrap();
    let mut failing = on(4, dir.path(), 10);
    failing.hook = Some(fail_the_first_commit);
    let error = run(&sums(&input, &output, true), &failing, Duration::from_secs(60))
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("the commit failed"), "{error:#}");
    // Nothing was committed: the restart reads everything again.
    assert_eq!(StateStore::open(dir.path()).unwrap().offsets().unwrap().len(), 0);
    let report = run(
        &sums(&input, &output, true),
        &on(4, dir.path(), 10),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert_eq!(report.rows_read, 300);
    let mut expected: BTreeMap<String, i64> = BTreeMap::new();
    for i in 0..300i64 {
        *expected.entry(format!("k{}", i % 7)).or_default() += i;
    }
    assert_eq!(latest(&client, &output).await, expected);
}
