//! Enrichment: a stream joined with a state table that no MERGE of the job writes.
//!
//! A state table belongs to one INSERT, so a job that only reads one finds it as an
//! earlier run of the same state directory left it: a first job fills it with a MERGE, a
//! second job enriches a stream from it.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::identity::{broker, read_all, run_bounded, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record};

const CUSTOMERS: usize = 50_000;

/// A source (read to its end) or a sink.
fn table(name: &str, columns: &str, topic: &str, source: bool) -> String {
    let bounded = if source {
        ", 'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE {name} ({columns}) WITH ('connector' = 'kafka', 'topic' = '{topic}', 'format' = 'json',
          'properties.bootstrap.servers' = '{}'{bounded});",
        broker()
    )
}

const STATE: &str = "CREATE STATE TABLE customers (k STRING, name STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;";

/// Fills `customers` from the `dim` topic.
fn fill_job(dim: &str, done: &str) -> String {
    format!(
        "{} {} {STATE}
        CREATE VIEW applied AS MERGE INTO customers AS t USING dim AS s ON t.k = s.k
          WHEN NOT MATCHED THEN INSERT (k, name) VALUES (s.k, s.name)
          RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO done SELECT r.source.k FROM applied r;",
        table("dim", "k STRING NOT NULL, name STRING NOT NULL", dim, true),
        table("done", "k STRING", done, false),
    )
}

/// Each event joined with its customer, as a LEFT or INNER JOIN.
fn enrich_job(events: &str, enriched: &str, join: &str) -> String {
    format!(
        "{} {} {STATE}
        INSERT INTO enriched SELECT e.id, e.k, c.name FROM events e {join} JOIN customers c ON c.k = e.k;",
        table("events", "id STRING NOT NULL, k STRING NOT NULL", events, true),
        table("enriched", "id STRING, k STRING, name STRING", enriched, false),
    )
}

async fn produce(client: &Client, topic: &str, rows: impl Iterator<Item = serde_json::Value>) {
    client.partitions(topic, true).await.unwrap();
    let rows: Vec<_> = rows.collect();
    for chunk in rows.chunks(500) {
        let records: Vec<Record> = chunk
            .iter()
            .map(|row| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(row.to_string())),
            })
            .collect();
        client.produce(topic, 0, &records).await.unwrap();
    }
}

/// `customers` are `c0` to `c{CUSTOMERS - 1}`; events name those and, one in ten, a key
/// that is not there.
fn customers(count: usize) -> impl Iterator<Item = serde_json::Value> {
    (0..count).map(|i| serde_json::json!({"k": format!("c{i}"), "name": format!("name {i}")}))
}

fn events(n: usize, seed: u64) -> Vec<(String, String)> {
    let mut state = seed;
    (0..n)
        .map(|i| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let pick = ((state >> 33) % (CUSTOMERS as u64 * 10 / 9)) as usize;
            (format!("e{i}"), format!("c{pick}"))
        })
        .collect()
}

fn name_of(k: &str) -> Option<String> {
    let i: usize = k[1..].parse().unwrap();
    (i < CUSTOMERS).then(|| format!("name {i}"))
}

/// Fill the state directory, produce `n` events and run an enrichment job over them.
/// Returns the elapsed time of the enrichment and checks every output row.
async fn enrich(n: usize, join: &str, label: &str) {
    let client = Client::new(&broker());
    let dir = tempfile::tempdir().unwrap();
    let (dim, done) = (topic("dim"), topic("done"));
    produce(&client, &dim, customers(CUSTOMERS)).await;
    run_bounded(&fill_job(&dim, &done), dir.path()).await;

    let (input, output) = (topic("events"), topic("enriched"));
    let events = events(n, 3);
    produce(
        &client,
        &input,
        events.iter().map(|(id, k)| serde_json::json!({"id": id, "k": k})),
    )
    .await;
    let started = std::time::Instant::now();
    let report = run_bounded(&enrich_job(&input, &output, join), dir.path()).await;
    let elapsed = started.elapsed();
    eprintln!(
        "{label}: {} events in {elapsed:?}: {:.0} events/s, {} rows written, {} checkpoints",
        report.rows_read,
        report.rows_read as f64 / elapsed.as_secs_f64(),
        report.rows_written,
        report.checkpoints
    );
    let expected: Vec<_> = events
        .iter()
        .filter_map(|(id, k)| {
            let name = name_of(k);
            (name.is_some() || join == "LEFT").then(|| serde_json::json!({"id": id, "k": k, "name": name}))
        })
        .collect();
    assert!(expected.iter().any(|r| r["name"].is_null()) == (join == "LEFT"));
    assert_eq!(report.rows_read, n as u64);
    assert_eq!(report.rows_written, expected.len() as u64);
    assert_eq!(read_all(&client, &output).await, expected);
}

#[tokio::test]
async fn an_enrichment_job_joins_every_event_with_its_row() {
    enrich(3000, "LEFT", "enrichment LEFT").await;
    enrich(3000, "INNER", "enrichment INNER").await;
}

/// Throughput, for the PR: `cargo test --release --test it enrichment_throughput -- --ignored --nocapture`.
/// Every output row is checked against the join computed here, so a broken run cannot
/// report a fast number.
#[tokio::test]
#[ignore]
async fn enrichment_throughput() {
    enrich(500_000, "LEFT", "enrichment").await;
}
