//! Enrichment: a stream joined with a state table that no MERGE of the job writes.
//!
//! A state table belongs to one INSERT, so a job that only reads one finds it as an
//! earlier run of the same state directory left it: a first job fills it with a MERGE, a
//! second job enriches a stream from it.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, produce_json, read_all, run_bounded, timed, topic};
use koral::kafka::Client;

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
    let rows: Vec<_> = rows.collect();
    for chunk in rows.chunks(5000) {
        produce_json(client, topic, chunk).await;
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
    let (report, timed) = timed(run_bounded(&enrich_job(&input, &output, join), dir.path())).await;
    eprintln!(
        "{label}: {} events in {:?}: {:.0} events/s, CPU/wall {:.2} ({:?} CPU, {:?} wall), {} rows written, {} checkpoints",
        report.rows_read,
        timed.wall,
        report.rows_read as f64 / timed.wall.as_secs_f64(),
        timed.cores(),
        timed.cpu,
        timed.wall,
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
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn enrichment_throughput() {
    enrich(500_000, "LEFT", "enrichment").await;
}

fn checksum(id: &str, k: &str, name: Option<&str>) -> u64 {
    // FNV-1a over the row's three values, summed over rows: independent of their order.
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in id
        .bytes()
        .chain([0])
        .chain(k.bytes())
        .chain([0])
        .chain(name.unwrap_or("\u{1}").bytes())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// An enrichment job over `n` events in an 8-partition topic: every source instance with a
/// partition takes rows, the output rows are checked by count and checksum (their order
/// across partitions is not fixed), and the CPU/wall the job reaches is reported.
async fn enrich_partitioned(n: usize, chunk: usize, label: &str) {
    use crate::kafka::create_topic;
    use koral::kafka::StartOffset;
    let client = Client::new(&broker());
    let dir = tempfile::tempdir().unwrap();
    let (dim, done) = (topic("dim"), topic("done"));
    produce(&client, &dim, customers(CUSTOMERS)).await;
    run_bounded(&fill_job(&dim, &done), dir.path()).await;

    let (input, output) = (topic("events"), topic("enriched"));
    create_topic(&input, 8).await;
    let events = events(n, 3);
    for (i, chunk) in events.chunks(chunk).enumerate() {
        let records: Vec<koral::kafka::Record> = chunk
            .iter()
            .map(|(id, k)| koral::kafka::Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(bytes::Bytes::from(serde_json::json!({"id": id, "k": k}).to_string())),
            })
            .collect();
        client.produce(&input, (i % 8) as i32, &records).await.unwrap();
    }
    let (report, timed) = timed(run_bounded(&enrich_job(&input, &output, "LEFT"), dir.path())).await;
    eprintln!(
        "{label}: {} events in {:?}: {:.0} events/s, CPU/wall {:.2} ({:?} CPU, {:?} wall), {} checkpoints; rows by source instance {:?}",
        report.rows_read,
        timed.wall,
        report.rows_read as f64 / timed.wall.as_secs_f64(),
        timed.cores(),
        timed.cpu,
        timed.wall,
        report.checkpoints,
        report.source_rows
    );
    assert_eq!(report.rows_read, n as u64);
    assert_eq!(report.rows_written, n as u64);
    let cores = crate::kafka::test_cores();
    let with_rows = report.source_rows.values().filter(|rows| **rows > 0).count();
    assert_eq!(
        with_rows,
        cores.min(8),
        "every source instance with a partition took rows"
    );
    // The rows written: count and checksum against the join computed here.
    let expected: u64 = events
        .iter()
        .map(|(id, k)| checksum(id, k, name_of(k).as_deref()))
        .fold(0, u64::wrapping_add);
    let (mut count, mut sum) = (0usize, 0u64);
    let end = client.resolve_offset(&output, 0, StartOffset::Latest).await.unwrap();
    let mut offset = 0;
    while offset < end {
        let fetched = client
            .fetch(&output, 0, offset, 8 << 20, std::time::Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        for record in fetched.records {
            let row: serde_json::Value = serde_json::from_slice(&record.value.unwrap()).unwrap();
            count += 1;
            sum = sum.wrapping_add(checksum(
                row["id"].as_str().unwrap(),
                row["k"].as_str().unwrap(),
                row["name"].as_str(),
            ));
        }
    }
    assert_eq!((count, sum), (n, expected), "the enriched rows");
}

/// The enrichment CPU line, for the PR: 5,000,000 events in an 8-partition topic:
/// `cargo test --release --test it enrichment_over_eight_partitions -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn enrichment_over_eight_partitions() {
    enrich_partitioned(5_000_000, 5000, "enrichment, 8 partitions").await;
}

/// The same over a few events, so the checks run in the ordinary suite.
#[tokio::test(flavor = "multi_thread")]
async fn an_enrichment_over_eight_partitions_enriches_every_event() {
    enrich_partitioned(20_000, 250, "enrichment, 8 partitions (small)").await;
}
