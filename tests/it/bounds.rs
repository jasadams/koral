//! The hard bound on what an instance holds: cached entries and pending rows stay within it
//! however slow the checkpoints are and however many windows close at once, and a run that
//! stops its input for a checkpoint gives the rows an uninterrupted one gives.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, config, create_topic, read_all, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// The most rows of input a source instance takes at once (`SLICE_ROWS`).
const SLICE: usize = 10_000;

const MINUTE: i64 = 60_000;
const DAY0: i64 = 1_796_860_800_000;

/// Produce `rows` rows to partition 0 of `topic`: row `i` has the key `key(i)` and the time
/// `time(i)`.
async fn produce(client: &Client, topic: &str, rows: usize, key: impl Fn(usize) -> usize, time: impl Fn(usize) -> i64) {
    for from in (0..rows).step_by(20_000) {
        let records: Vec<Record> = (from..rows.min(from + 20_000))
            .map(|i| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(format!(r#"{{"k":"k{}","v":1,"ts":{}}}"#, key(i), time(i)))),
            })
            .collect();
        client.produce(topic, 0, &records).await.unwrap();
    }
}

fn source(input: &str) -> String {
    format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');",
        b = broker()
    )
}

fn sink(name: &str, output: &str, columns: &str) -> String {
    format!(
        "CREATE TABLE {name} ({columns}) WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
             'properties.bootstrap.servers' = '{b}');",
        b = broker()
    )
}

fn slow_commits(point: &str) -> anyhow::Result<()> {
    if point == "commit" {
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

/// A million windows, all open until the input ends and then closed by one watermark step,
/// and a `GROUP BY` of the same million keys, while every checkpoint is slow to commit:
/// neither instance holds more groups than its cache and one slice, nor more pending rows
/// than three times the cache and what one slice or chunk adds.
#[tokio::test(flavor = "multi_thread")]
async fn a_million_keys_stay_within_the_bound_while_commits_are_slow() {
    const KEYS: usize = 1_000_000;
    const CACHE: usize = 10_000;
    let client = Client::new(&broker());
    let (input, windows, totals) = (topic("events"), topic("windows"), topic("totals"));
    for name in [&input, &windows, &totals] {
        create_topic(name, 1).await;
    }
    produce(&client, &input, KEYS, |i| i, |_| DAY0).await;
    let script = format!(
        "{}{}{}
         CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' HOUR) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         INSERT INTO windows SELECT k, n FROM w;
         INSERT INTO totals SELECT k, COUNT(*) FROM events GROUP BY k;",
        source(&input),
        sink("windows", &windows, "k STRING, n BIGINT"),
        sink("totals", &totals, "k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED"),
    );
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path(), 3_600_000);
    settings.cores = 1;
    settings.group_cache = CACHE;
    settings.hook = Some(slow_commits);
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let report = koral::run(job, &settings, stopped).await.unwrap();
    assert_eq!(report.rows_read, KEYS as u64);
    assert_eq!(report.rows_written, 2 * KEYS as u64, "each key's window and total");
    eprintln!("{report:?}");
    assert!(
        report.most_groups_in_memory <= CACHE + SLICE,
        "{} groups held",
        report.most_groups_in_memory
    );
    // A slice adds a timer for each window it opens, and a chunk of closes a delete for
    // each window and its timer.
    assert!(
        report.most_pending_writes <= 3 * CACHE + 2 * SLICE,
        "{} rows pending",
        report.most_pending_writes
    );
    assert!(
        report.largest_step_batch <= koral::pipeline::STEP_CHUNK_KEYS,
        "a step batch of {} rows",
        report.largest_step_batch
    );
}

/// Each window's count by its key and start, from the last row the sink has for it.
async fn counts(client: &Client, output: &str) -> BTreeMap<String, i64> {
    read_all(client, output)
        .await
        .iter()
        .map(|row| (format!("{} {}", row["k"], row["s"]), row["n"].as_i64().unwrap()))
        .collect()
}

fn windows_script(input: &str, output: &str) -> String {
    format!(
        "{}{}
         CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, w.start, n FROM w;",
        source(input),
        sink("out", output, "k STRING, s TIMESTAMP(3), n BIGINT"),
    )
}

static STORED: AtomicBool = AtomicBool::new(false);

/// Hold the job at the commit of the first checkpoint that stored input still to run.
fn hold_at_stored_input(point: &str) -> anyhow::Result<()> {
    if point == "stashed" && !STORED.swap(true, Ordering::SeqCst) {
        std::thread::sleep(Duration::from_secs(2));
    }
    Ok(())
}

/// A job ended after a checkpoint that stopped its input, and stored what it had read
/// ahead, runs that input before any step when it restarts: its windows count every row, as
/// an uninterrupted run's do.
#[tokio::test(flavor = "multi_thread")]
async fn input_stored_at_a_stop_runs_before_any_step_after_a_restart() {
    const ROWS: usize = 100_000;
    const KEYS: usize = 2_000;
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("windows"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    // Ten milliseconds a row, so a slice of input moves the watermark past whole windows.
    produce(&client, &input, ROWS, |i| i % KEYS, |i| DAY0 + 10 * i as i64).await;
    let script = windows_script(&input, &output);
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path(), 3_600_000);
    settings.cores = 1;
    settings.group_cache = 100;
    settings.hook = Some(hold_at_stored_input);
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let held = settings.clone();
    let running = tokio::spawn(async move { koral::run(job, &held, stopped).await });
    let started = std::time::Instant::now();
    while !STORED.load(Ordering::SeqCst) {
        assert!(started.elapsed() < Duration::from_secs(60), "no input was stored");
        assert!(!running.is_finished(), "the first run ended early");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    running.abort();
    let _ = running.await;
    settings.hook = None;
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    koral::run(job, &settings, stopped).await.unwrap();
    let mut expected = BTreeMap::new();
    for i in 0..ROWS {
        let window = (10 * i as i64) / MINUTE;
        *expected.entry((i % KEYS, window)).or_insert(0i64) += 1;
    }
    let got = counts(&client, &output).await;
    assert_eq!(got.len(), expected.len());
    for ((key, window), n) in expected {
        let start = crate::kafka::iso(DAY0 + window * MINUTE);
        let found = got
            .iter()
            .find(|(k, _)| k.starts_with(&format!("\"k{key}\" \"{start}")))
            .map(|(_, n)| *n);
        assert_eq!(found, Some(n), "k{key} at {start}");
    }
}

/// Two keyed stages whose caches hold one group each, over channels of one message: every
/// batch stops its input for a checkpoint, the stages wait on each other's barriers and the
/// job still ends, with the rows a run with room to spare writes.
#[tokio::test(flavor = "multi_thread")]
async fn two_keyed_stages_with_a_cache_of_one_finish_with_the_same_rows() {
    const ROWS: usize = 40_000;
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 2).await;
    produce(&client, &input, ROWS, |i| i % 500, |i| DAY0 + 10 * i as i64).await;
    let mut results = Vec::new();
    for cache in [1, koral::group::CACHE_GROUPS] {
        let output = topic("sizes");
        create_topic(&output, 1).await;
        let script = format!(
            "{}{}
             CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
             INSERT INTO out SELECT n, COUNT(*) AS windows FROM w GROUP BY n;",
            source(&input),
            sink("out", &output, "n BIGINT, windows BIGINT, PRIMARY KEY (n) NOT ENFORCED"),
        );
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config(dir.path(), 3_600_000);
        settings.cores = 4;
        settings.group_cache = cache;
        settings.channel_capacity = 1;
        let job = koral::plan(&script).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let report = tokio::time::timeout(Duration::from_secs(120), koral::run(job, &settings, stopped))
            .await
            .expect("the job finishes")
            .unwrap();
        assert_eq!(report.rows_read, ROWS as u64);
        let last: BTreeMap<i64, i64> = read_all(&client, &output)
            .await
            .iter()
            .map(|row| (row["n"].as_i64().unwrap(), row["windows"].as_i64().unwrap()))
            .collect();
        results.push((report.checkpoints, last));
    }
    assert!(
        results[0].0 > results[1].0,
        "the small cache took more checkpoints: {results:?}"
    );
    assert_eq!(results[0].1, results[1].1);
}
