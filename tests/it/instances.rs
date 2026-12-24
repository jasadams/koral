//! A first run at several instances, on a fresh state directory, gives the rows of a run at
//! one: windows, sessions and `GROUP BY`s over windows, with more open than the timer
//! buffer holds.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, config, create_topic, produce_json, read_all, topic};
use koral::kafka::Client;
use serde_json::json;

const MINUTE: i64 = 60_000;
const DAY0: i64 = 1_796_860_800_000;

#[tokio::test(flavor = "multi_thread")]
async fn windows_and_what_groups_them_give_the_same_rows_at_one_instance_and_at_four() {
    // Each instance's share of the keys is more than a timer buffer.
    const KEYS: usize = 5 * koral::timers::BUFFERED;
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    for minute in 0..3 {
        let rows: Vec<_> = (0..KEYS)
            .map(|i| json!({"k": format!("k{i}"), "ts": crate::kafka::iso(DAY0 + minute * 3 * MINUTE)}))
            .collect();
        for chunk in rows.chunks(5_000) {
            produce_json(&client, &input, chunk).await;
        }
    }
    let mut results = Vec::new();
    for cores in [1, 4] {
        let outputs = ["tumbling", "sessions", "per_window", "per_key"].map(topic);
        for output in &outputs {
            create_topic(output, 1).await;
        }
        let sink = |name: &str, output: &str, columns: &str| {
            format!(
                "CREATE TABLE {name} ({columns}) WITH ('connector' = 'kafka', 'topic' = '{output}',
                   'format' = 'json', 'properties.bootstrap.servers' = '{}');",
                broker()
            )
        };
        let script = format!(
            "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             {}{}{}{}
             CREATE VIEW t AS SELECT k, TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
             CREATE VIEW s AS SELECT k, SESSION(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
             INSERT INTO tumbling SELECT k, w.start, n FROM t;
             INSERT INTO sessions SELECT k, w.start, n FROM s;
             INSERT INTO per_window SELECT w.start, SUM(n) FROM t GROUP BY w;
             INSERT INTO per_key SELECT k, COUNT(*) FROM s GROUP BY k;",
            broker(),
            sink("tumbling", &outputs[0], "k STRING, s TIMESTAMP(3), n BIGINT"),
            sink("sessions", &outputs[1], "k STRING, s TIMESTAMP(3), n BIGINT"),
            sink("per_window", &outputs[2], "s TIMESTAMP(3), n BIGINT"),
            sink(
                "per_key",
                &outputs[3],
                "k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED"
            ),
        );
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config(dir.path(), 100);
        settings.cores = cores;
        // Small, so checkpoints commit every instance's timers while the input is read.
        settings.group_cache = 8_000;
        let job = koral::plan(&script).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let report = koral::run(job, &settings, stopped).await.unwrap();
        let mut rows = Vec::new();
        for output in &outputs {
            let mut written: Vec<String> = read_all(&client, output)
                .await
                .iter()
                .map(|row| row.to_string())
                .collect();
            written.sort();
            rows.push(written);
        }
        results.push((report.rows_written, rows));
    }
    for (name, n) in [("tumbling", 0), ("sessions", 1), ("per_window", 2), ("per_key", 3)] {
        assert_eq!(results[1].1[n].len(), results[0].1[n].len(), "rows written to {name}");
        assert!(results[1].1[n] == results[0].1[n], "the rows of {name} differ");
    }
    assert_eq!(results[0].1[0].len(), 3 * KEYS);
    assert_eq!(results[1].0, results[0].0);
}

/// A `GROUP BY` over a window's results, fed by one instance, writes a window's sum while
/// the job runs, as soon as a later row closes it: at one core as at four.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_over_windows_writes_while_the_job_runs_at_one_core_and_at_four() {
    let client = Client::new(&broker());
    for cores in [1, 4] {
        let (input, output) = (topic("events"), topic("sums"));
        create_topic(&input, 1).await;
        create_topic(&output, 1).await;
        let script = format!(
            "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
             CREATE TABLE out (s TIMESTAMP(3), n BIGINT) WITH ('connector' = 'kafka', 'topic' = '{output}',
               'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
             INSERT INTO out SELECT w.start, SUM(n) FROM w GROUP BY w;",
            b = broker()
        );
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config(dir.path(), 100);
        settings.cores = cores;
        let job = koral::plan(&script).await.unwrap();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
        let rows = |minute: i64, keys: &[&str]| -> Vec<serde_json::Value> {
            keys.iter()
                .map(|k| json!({"k": k, "ts": crate::kafka::iso(DAY0 + minute * MINUTE)}))
                .collect()
        };
        // Three rows of minute 0, then two of each later minute, each pair closing what
        // came before it.
        produce_json(&client, &input, &rows(0, &["a", "b", "c"])).await;
        for minute in 1..4 {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            produce_json(&client, &input, &rows(minute, &["a", "b"])).await;
        }
        let started = std::time::Instant::now();
        let sums = loop {
            let sums: Vec<i64> = read_all(&client, &output)
                .await
                .iter()
                .map(|row| row["n"].as_i64().unwrap())
                .collect();
            if sums.len() >= 3 || started.elapsed() > std::time::Duration::from_secs(20) {
                break sums;
            }
            assert!(!running.is_finished(), "the job ended early");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        // Each window's sum is its own key's row, and keys of different instances have
        // writers of their own: the rows are compared whatever order they arrived in.
        let mut sums = sums;
        sums.sort_unstable();
        assert_eq!(sums, [2, 2, 3], "{cores} cores, with the last minute still open");
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();
    }
}
