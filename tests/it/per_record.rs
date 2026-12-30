//! By default a continuous result emits a row for every record that changes it, the same
//! as feeding the pipeline one record at a time. Mini-batch mode (the setting on) is the
//! older batched behaviour.

use crate::windows::{MIN, SOURCE, pipeline, rows, text, try_advance};
use datafusion::arrow::array::Int64Array;
use koral::state::StateStore;

const HOUR: i64 = 60 * MIN;
const DAY: i64 = 24 * HOUR;
/// 2026-12-10 00:00 UTC.
const D0: i64 = 1_796_860_800_000;

const OUT: &str = "CREATE TABLE out (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";

/// Run `events` through `script` as one batch and one record at a time and return both
/// rows; they must be identical.
async fn batch_and_single(script: &str, events: &[(&str, i64, i64)]) -> (Vec<String>, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut whole = pipeline(script).await.unwrap();
    let batched = text(&whole.process(rows(events), &mut store).unwrap());
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut single = pipeline(script).await.unwrap();
    let mut one = Vec::new();
    for event in events {
        one.extend(text(&single.process(rows(&[*event]), &mut store).unwrap()));
    }
    (batched, one)
}

#[tokio::test]
async fn a_plain_group_by_gives_the_same_rows_for_one_batch_and_one_record_at_a_time() {
    let script = format!(
        "{SOURCE}{OUT}
         INSERT INTO out SELECT k, COUNT(*), SUM(v) FROM events GROUP BY k;"
    );
    let events = [
        ("a", 1, 0),
        ("a", 5, MIN),
        ("b", 2, MIN),
        ("a", 2, 2 * MIN),
        ("b", 3, 3 * MIN),
    ];
    let (batched, one) = batch_and_single(&script, &events).await;
    assert!(!one.is_empty());
    assert_eq!(batched, one);
}

#[tokio::test]
async fn a_group_by_over_changes_gives_the_same_rows_for_one_batch_and_one_record_at_a_time() {
    let script = format!(
        "{SOURCE}{OUT}
         CREATE VIEW by_value AS SELECT k, v, COUNT(*) AS c FROM events GROUP BY k, v;
         INSERT INTO out SELECT k, 0, SUM(v * c) FROM by_value GROUP BY k;"
    );
    let events = [
        ("a", 1, 0),
        ("a", 1, MIN),
        ("a", 2, 2 * MIN),
        ("b", 3, MIN),
        ("a", 4, 3 * MIN),
    ];
    let (batched, one) = batch_and_single(&script, &events).await;
    assert!(!one.is_empty());
    assert_eq!(batched, one);
}

#[tokio::test]
async fn a_merge_of_a_changing_result_gives_the_same_rows_for_one_batch_and_one_record_at_a_time() {
    let script = format!(
        "{SOURCE}{OUT}
         CREATE STATE TABLE snap (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k));
         CREATE VIEW cur AS SELECT k, MAX(v) AS n FROM events GROUP BY k;
         CREATE VIEW applied AS MERGE INTO snap AS t USING cur AS s ON t.k = s.k
           WHEN MATCHED THEN UPDATE SET n = t.n + 1
           WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (s.k, 1, 0)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.source.k, r.new.n, 0 FROM applied r;"
    );
    let events = [
        ("a", 1, 0),
        ("a", 2, MIN),
        ("b", 2, MIN),
        ("a", 3, 2 * MIN),
        ("b", 4, 3 * MIN),
    ];
    let (batched, one) = batch_and_single(&script, &events).await;
    assert!(!one.is_empty());
    assert_eq!(batched, one);
}

#[tokio::test]
async fn a_calendar_group_by_gives_the_same_rows_for_one_batch_and_one_record_at_a_time() {
    let script = format!(
        "{SOURCE}{OUT}
         INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()),
             SUM(v) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '6' DAY AND EVENT_DATE())
           FROM events GROUP BY k;"
    );
    let events = [
        ("a", 1, D0 + HOUR),
        ("a", 5, D0 + DAY + HOUR),
        ("a", 2, D0 + 2 * DAY + HOUR),
        ("b", 3, D0 + 3 * HOUR),
        ("a", 7, D0 + 2 * DAY + 2 * HOUR),
    ];
    let (batched, one) = batch_and_single(&script, &events).await;
    assert!(!one.is_empty());
    assert_eq!(batched, one);
}

/// Random input: few keys and values, so keys repeat within a batch and results change
/// and change back; rows up to `late` behind the newest; each with the watermark before it.
fn random_events(seed: u64, n: usize, step: i64, late: i64) -> (Vec<(String, i64, i64)>, Vec<i64>) {
    let mut state = seed;
    let mut next = move |m: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % m
    };
    let (mut newest, mut events, mut watermarks) = (D0, Vec::new(), Vec::new());
    for _ in 0..n {
        watermarks.push(newest - late);
        newest += next(step as u64) as i64;
        let behind = if next(10) == 0 {
            next(4 * late as u64) as i64
        } else {
            next(late as u64) as i64
        };
        let key = format!("k{}", next(8));
        events.push((key, next(9) as i64 - 3, newest - behind));
    }
    (events, watermarks)
}

/// The expected output is today's pipeline (mini-batch mode) fed literally one record at a
/// time. The default mode, fed the same records in batches of random sizes, must give the
/// same rows in the same order. Both are advanced after the same records.
async fn same_as_one_record_at_a_time(script: &str, step: i64, late: i64) {
    for seed in 1..=6u64 {
        let (events, watermarks) = random_events(seed, 400, step, late);
        let events: Vec<(&str, i64, i64)> = events.iter().map(|(k, v, t)| (k.as_str(), *v, *t)).collect();
        let slice = |from: usize, to: usize| {
            let mut input = rows(&events[from..to]);
            input.watermarks = Some(Int64Array::from(watermarks[from..to].to_vec()));
            input
        };
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let mut expected_store = StateStore::open(dirs[0].path()).unwrap();
        let mut got_store = StateStore::open(dirs[1].path()).unwrap();
        let mut expected = pipeline(script).await.unwrap();
        expected.set_mini_batch_enabled(true);
        let mut got = pipeline(script).await.unwrap();
        let (mut from, mut size, mut written) = (0, seed, 0);
        while from < events.len() {
            size = size.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let to = events.len().min(from + 1 + ((size >> 33) % 60) as usize);
            let mut want = Vec::new();
            for r in from..to {
                want.extend(text(&expected.process(slice(r, r + 1), &mut expected_store).unwrap()));
            }
            let have = text(&got.process(slice(from, to), &mut got_store).unwrap());
            assert_eq!(have, want, "seed {seed}, records {from}..{to}");
            let watermark = events[..to].iter().map(|e| e.2).max().unwrap() - late;
            let want = try_advance(&mut expected, watermark, &mut expected_store).unwrap();
            let have = try_advance(&mut got, watermark, &mut got_store).unwrap();
            assert_eq!(have, want, "seed {seed}, the advance after record {to}");
            written += want.len();
            from = to;
        }
        assert!(written > 0 || step < DAY / 24, "seed {seed}: nothing became due");
    }
}

#[tokio::test]
async fn random_batches_of_a_group_by_with_having_match_one_record_at_a_time() {
    let script = format!(
        "{SOURCE}{OUT}
         INSERT INTO out SELECT k, COUNT(*) + MIN(v) + MAX(v), SUM(v) FROM events GROUP BY k
           HAVING SUM(v) % 3 <> 0;"
    );
    same_as_one_record_at_a_time(&script, MIN, 2 * MIN).await;
}

#[tokio::test]
async fn random_batches_of_a_group_by_over_changes_match_one_record_at_a_time() {
    // Keys move between groups, so rows are retracted and groups leave the result.
    let script = format!(
        "{SOURCE}{OUT}
         CREATE VIEW latest AS SELECT k, CAST(LAST_VALUE(v ORDER BY ts) AS STRING) AS b, SUM(v) AS total
           FROM events GROUP BY k HAVING SUM(v) % 4 <> 0;
         INSERT INTO out SELECT b, COUNT(*) + MAX(total), SUM(total) + MAX(CHARACTER_LENGTH(k))
           FROM latest GROUP BY b HAVING COUNT(*) <> 2;"
    );
    same_as_one_record_at_a_time(&script, MIN, 2 * MIN).await;
}

#[tokio::test]
async fn random_batches_of_rolling_ranges_with_late_rows_match_one_record_at_a_time() {
    let script = format!(
        "{SOURCE}{OUT}
         INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()),
             SUM(v) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '2' DAY AND EVENT_DATE())
           FROM events GROUP BY k;"
    );
    same_as_one_record_at_a_time(&script, 2 * HOUR, DAY).await;
}

#[tokio::test]
async fn random_batches_of_a_merge_of_a_changing_result_match_one_record_at_a_time() {
    let script = format!(
        "{SOURCE}{OUT}
         CREATE STATE TABLE snap (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k));
         CREATE VIEW cur AS SELECT k, MAX(v) AS top, SUM(v) AS total FROM events GROUP BY k;
         CREATE VIEW applied AS MERGE INTO snap AS t USING cur AS s ON t.k = s.k
           WHEN MATCHED THEN UPDATE SET n = t.n + 1, total = s.total
           WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (s.k, 1, s.total)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.source.k, r.new.n, r.new.total FROM applied r;"
    );
    same_as_one_record_at_a_time(&script, MIN, 2 * MIN).await;
}

/// A crash after a row was sent to Kafka but before the next checkpoint: the replay reads
/// that row and the record that changes it back in one batch, and Kafka must end with the
/// changed-back row.
mod broker {
    use super::OUT;
    use crate::kafka::{broker, config, create_topic, iso, produce_json, read_all, run_bounded, topic};
    use crate::windows::{MIN, SOURCE, pipeline, rows, text};
    use bytes::Bytes;
    use koral::kafka::Client;
    use koral::state::StateStore;
    use std::collections::BTreeMap;
    use std::time::Duration;

    fn script(input: &str, output: &str) -> String {
        let b = broker();
        format!(
            "CREATE TABLE events (k STRING NOT NULL, status STRING NOT NULL, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
             CREATE TABLE out (k STRING, status STRING)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE STATE TABLE snap (k STRING, status STRING, PRIMARY KEY (k));
             CREATE VIEW cur AS SELECT k, LAST_VALUE(status ORDER BY ts) AS status FROM events GROUP BY k;
             CREATE VIEW applied AS MERGE INTO snap AS t USING cur AS s ON t.k = s.k
               WHEN MATCHED THEN UPDATE SET status = s.status
               WHEN NOT MATCHED THEN INSERT (k, status) VALUES (s.k, s.status)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.new.status FROM applied r;"
        )
    }

    /// The running job cuts a join's input into records where it reads it, so this one runs
    /// the job: each key's rows in Kafka are those of mini-batch mode fed one record at a
    /// time.
    #[tokio::test]
    async fn a_join_writes_the_rows_of_one_record_at_a_time() {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("out"));
        create_topic(&input, 1).await;
        create_topic(&output, 1).await;
        let query = "
             CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
             CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events WHERE v > 1 GROUP BY k;
             INSERT INTO out SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k;";
        let (events, _) = super::random_events(1, 400, MIN, 2 * MIN);
        let events: Vec<(&str, i64, i64)> = events.iter().map(|(k, v, t)| (k.as_str(), *v, *t)).collect();

        let state = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(state.path()).unwrap();
        let mut single = pipeline(&format!("{SOURCE}{OUT}{query}")).await.unwrap();
        single.set_mini_batch_enabled(true);
        let mut want = BTreeMap::<String, Vec<String>>::new();
        for event in &events {
            for row in text(&single.process(rows(&[*event]), &mut store).unwrap()) {
                want.entry(row.split('|').next().unwrap().to_string())
                    .or_default()
                    .push(row);
            }
        }

        let values: Vec<_> = events
            .iter()
            .map(|(k, v, t)| serde_json::json!({"k": k, "v": v, "ts": iso(*t)}))
            .collect();
        produce_json(&client, &input, &values).await;
        let b = broker();
        let script = format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             CREATE TABLE out (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');{query}"
        );
        let dir = tempfile::tempdir().unwrap();
        run_bounded(&script, dir.path()).await;
        let mut got = BTreeMap::<String, Vec<String>>::new();
        for row in read_all(&client, &output).await {
            let k = row["k"].as_str().unwrap().to_string();
            let total = row["total"].as_i64().map_or("NULL".to_string(), |t| t.to_string());
            got.entry(k.clone())
                .or_default()
                .push(format!("{k}|{}|{total}", row["n"].as_i64().unwrap()));
        }
        assert_eq!(got, want);
    }

    async fn start(
        script: &str,
        dir: &std::path::Path,
        interval_ms: u64,
    ) -> (
        tokio::sync::watch::Sender<bool>,
        tokio::task::JoinHandle<koral::Result<koral::JobReport>>,
    ) {
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(script).await.unwrap();
        let settings = config(dir, interval_ms);
        let running = tokio::spawn(async move { koral::run(plan, &settings, stopped).await });
        (stop, running)
    }

    async fn produce_status(client: &Client, input: &str, status: &str, ts: i64) {
        // The source parses JSON timestamps from ISO text.
        let value = serde_json::json!({"k": "a", "status": status, "ts": iso(ts)});
        let records = vec![koral::kafka::Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(value.to_string())),
        }];
        client.produce(input, 0, &records).await.unwrap();
    }

    async fn last_status(client: &Client, output: &str) -> Option<String> {
        let rows = read_all(client, output).await;
        rows.last().and_then(|r| r["status"].as_str()).map(str::to_string)
    }

    async fn until_status(client: &Client, output: &str, want: &str) {
        for _ in 0..600 {
            if last_status(client, output).await.as_deref() == Some(want) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the sink never reached {want}");
    }

    #[tokio::test]
    async fn a_crash_after_gold_replays_gold_and_bronze_together_and_kafka_ends_bronze() {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("out"));
        create_topic(&input, 1).await;
        create_topic(&output, 1).await;
        let dir = tempfile::tempdir().unwrap();
        let script = script(&input, &output);

        // A baseline in the state directory: the result and the table are bronze.
        let (stop, running) = start(&script, dir.path(), 100).await;
        produce_status(&client, &input, "bronze", 0).await;
        until_status(&client, &output, "bronze").await;
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();

        // Gold is processed and written to Kafka, then the job crashes before another
        // checkpoint.
        let (_stop, running) = start(&script, dir.path(), 3_600_000).await;
        produce_status(&client, &input, "gold", MIN).await;
        until_status(&client, &output, "gold").await;
        running.abort();
        let _ = running.await;

        // Back to bronze, then restart from the checkpoint before gold: the replay reads
        // gold and bronze together.
        produce_status(&client, &input, "bronze", 2 * MIN).await;
        let (stop, running) = start(&script, dir.path(), 300).await;
        // Wait until the restart has processed both and written the final bronze.
        let mut ended = false;
        for _ in 0..600 {
            let rows = read_all(&client, &output).await;
            if rows.len() >= 3 && rows.last().and_then(|r| r["status"].as_str()) == Some("bronze") {
                ended = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        stop.send(true).unwrap();
        let report = running.await.unwrap();
        assert!(report.is_ok(), "{report:?}");
        let rows = read_all(&client, &output).await;
        assert!(
            ended,
            "the replay did not write the changed-back row: {:?}",
            rows.iter().map(|r| r["status"].clone()).collect::<Vec<_>>()
        );
        assert_eq!(
            rows.last().and_then(|r| r["status"].as_str()),
            Some("bronze"),
            "Kafka's latest row: {:?}",
            rows.iter().map(|r| r["status"].clone()).collect::<Vec<_>>()
        );
    }
}
