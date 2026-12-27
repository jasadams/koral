//! Windows with no key but time: one window of each time for all the input, stopped while
//! open and closed by a restarted job.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, create_topic, produce_json, read_all, run_bounded, run_then_stop, topic};
use koral::kafka::Client;
use serde_json::{Value, json};

const MINUTE: i64 = 60_000;
const DAY0: i64 = 1_796_860_800_000;

fn events(minutes: &[i64]) -> Vec<Value> {
    minutes
        .iter()
        .enumerate()
        .map(|(i, m)| json!({"k": format!("k{i}"), "ts": crate::kafka::iso(DAY0 + m * MINUTE)}))
        .collect()
}

/// Run `query`, which reads `events` and writes `(s, n)`, over `open` and stop it, then add
/// `later` and run it to the end of the input: the rows it wrote, as (start, count).
async fn stopped_then_closed(query: &str, open: &[i64], later: &[i64]) -> Vec<(String, i64)> {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("totals"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    let script = |bounded: &str| {
        format!(
            "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE out (s TIMESTAMP(3), n BIGINT) WITH ('connector' = 'kafka', 'topic' = '{output}',
               'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             {query}",
            b = broker()
        )
    };
    let dir = tempfile::tempdir().unwrap();
    produce_json(&client, &input, &events(open)).await;
    run_then_stop(&script(""), dir.path(), open.len() as u64).await;
    assert!(read_all(&client, &output).await.is_empty(), "the window is still open");
    produce_json(&client, &input, &events(later)).await;
    run_bounded(&script(", 'scan.bounded.mode' = 'latest-offset'"), dir.path()).await;
    read_all(&client, &output)
        .await
        .iter()
        .map(|row| {
            (
                row["s"].as_str().unwrap()[11..16].to_string(),
                row["n"].as_i64().unwrap(),
            )
        })
        .collect()
}

fn rows(expected: &[(&str, i64)]) -> Vec<(String, i64)> {
    expected.iter().map(|(s, n)| (s.to_string(), *n)).collect()
}

#[tokio::test]
async fn a_tumbling_window_with_no_key_restarts_open_and_closes_with_every_row() {
    let query = "CREATE VIEW w AS SELECT TUMBLE(INTERVAL '1' HOUR) AS w, COUNT(*) AS n FROM events GROUP BY w;
                 INSERT INTO out SELECT w.start, n FROM w;";
    let got = stopped_then_closed(query, &[0, 1, 2], &[3, 4, 120]).await;
    assert_eq!(got, rows(&[("00:00", 5), ("02:00", 1)]));
}

#[tokio::test]
async fn a_session_window_with_no_key_restarts_open_and_closes_with_every_row() {
    let query = "CREATE VIEW w AS SELECT SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY w;
                 INSERT INTO out SELECT w.start, n FROM w;";
    let got = stopped_then_closed(query, &[0, 10, 20], &[40, 50, 200]).await;
    assert_eq!(got, rows(&[("00:00", 5), ("03:20", 1)]));
}

#[tokio::test]
async fn a_group_by_over_windows_by_time_alone_restarts_with_its_groups_open() {
    let query = "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' HOUR) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
                 INSERT INTO out SELECT w.start, SUM(n) FROM w GROUP BY w;";
    let mut got = stopped_then_closed(query, &[0, 1, 2], &[3, 4, 120]).await;
    // Each window is its own group, which may be on another instance: either may be first.
    got.sort();
    assert_eq!(got, rows(&[("00:00", 5), ("02:00", 1)]));
}

/// Its closes feed a result on another key, so the step sorts the closed windows, whose
/// keys are empty.
#[tokio::test]
async fn keyless_windows_grouped_by_their_counts_restart_open_and_close() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("totals"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    let script = |bounded: &str| {
        format!(
            "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE out (n BIGINT, c BIGINT, PRIMARY KEY (n) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE VIEW h AS SELECT TUMBLE(INTERVAL '1' HOUR) AS w, COUNT(*) AS n FROM events GROUP BY w;
             INSERT INTO out SELECT n, COUNT(*) AS c FROM h GROUP BY n;",
            b = broker()
        )
    };
    let dir = tempfile::tempdir().unwrap();
    produce_json(&client, &input, &events(&[0, 1, 2])).await;
    run_then_stop(&script(""), dir.path(), 3).await;
    assert!(read_all(&client, &output).await.is_empty(), "the window is still open");
    produce_json(&client, &input, &events(&[3, 4, 120])).await;
    run_bounded(&script(", 'scan.bounded.mode' = 'latest-offset'"), dir.path()).await;
    let mut counts = std::collections::BTreeMap::new();
    for row in read_all(&client, &output).await {
        counts.insert(row["n"].as_i64().unwrap(), row["c"].as_i64().unwrap());
    }
    // One window of five rows, and one of one.
    assert_eq!(counts, [(1, 1), (5, 1)].into());
}
