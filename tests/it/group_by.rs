//! Continuously updated GROUP BY, run directly on rows (no broker).

use crate::windows::{MIN, SOURCE, pipeline, rows, text};
use koral::state::StateStore;

const OUT: &str = "CREATE TABLE out (
      k STRING, n BIGINT, big_sum BIGINT, distinct_v BIGINT, first_v BIGINT, last_v BIGINT,
      avg_v DOUBLE, ordered STRING, PRIMARY KEY (k) NOT ENFORCED)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";

fn script() -> String {
    format!(
        "{SOURCE}{OUT}
         INSERT INTO out SELECT k, COUNT(*), SUM(v) FILTER (WHERE v > 1), COUNT(DISTINCT v),
           FIRST_VALUE(v), LAST_VALUE(v), AVG(v), ARRAY_TO_STRING(ARRAY_AGG(v ORDER BY v), ',')
         FROM events GROUP BY k;"
    )
}

#[tokio::test]
async fn each_batch_emits_each_changed_group_once() {
    let mut pipeline = pipeline(&script()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // FIRST_VALUE/LAST_VALUE go by event time: a's earliest is v=3 (at 3), latest v=1 (at 10).
    let out = pipeline
        .process(
            rows(&[("a", 1, 10 * MIN), ("b", 2, 5 * MIN), ("a", 3, 3 * MIN)]),
            &mut store,
        )
        .unwrap();
    assert_eq!(text(&out), ["a|2|3|2|3|1|2.0|1,3", "b|1|2|1|2|2|2.0|2"]);
    // Only the groups this batch changes are emitted.
    let out = pipeline
        .process(rows(&[("a", 3, 20 * MIN), ("a", 0, MIN)]), &mut store)
        .unwrap();
    assert_eq!(text(&out), ["a|4|6|3|0|3|1.75|0,1,3,3"]);
}

#[tokio::test]
async fn groups_survive_eviction_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&script()).await.unwrap();
        // One group in memory at most: the others are read back from the store.
        pipeline.set_group_cache(1);
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline
            .process(rows(&[("a", 1, MIN), ("b", 2, MIN), ("c", 3, MIN)]), &mut store)
            .unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        let out = pipeline
            .process(rows(&[("a", 5, 2 * MIN), ("b", 6, 2 * MIN)]), &mut store)
            .unwrap();
        assert_eq!(text(&out), ["a|2|5|2|1|5|3.0|1,5", "b|2|8|2|2|6|4.0|2,6"]);
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        // Written after the last checkpoint, then the process stops: not kept.
        pipeline.process(rows(&[("c", 100, 3 * MIN)]), &mut store).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&script()).await.unwrap();
    pipeline.restore(&store).unwrap();
    let out = pipeline
        .process(rows(&[("c", 4, 4 * MIN), ("a", 7, 4 * MIN)]), &mut store)
        .unwrap();
    assert_eq!(
        text(&out),
        ["c|2|7|2|3|4|3.5|3,4", "a|3|12|3|1|7|4.333333333333333|1,5,7"]
    );
}

#[tokio::test]
async fn refuses_what_an_upsert_stream_cannot_do_yet() {
    let sink = |columns: &str| {
        format!("CREATE TABLE out ({columns}) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');")
    };
    for (columns, insert, reason) in [
        (
            "k STRING, n BIGINT",
            "SELECT k, COUNT(*) FROM events GROUP BY k",
            "needs PRIMARY KEY",
        ),
        (
            "k STRING, n BIGINT, PRIMARY KEY (n) NOT ENFORCED",
            "SELECT k, COUNT(*) FROM events GROUP BY k",
            "exactly the GROUP BY's keys",
        ),
        (
            "k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED",
            "SELECT UPPER(k), COUNT(*) FROM events GROUP BY k",
            "exactly the GROUP BY's keys",
        ),
        (
            "k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED",
            "SELECT k, COUNT(*) FROM events GROUP BY k HAVING COUNT(*) > 1",
            "HAVING after a continuously updated GROUP BY",
        ),
        (
            "n BIGINT, PRIMARY KEY (n) NOT ENFORCED",
            "SELECT COUNT(*) FROM events",
            "at least one key",
        ),
        (
            "k STRING, t TIMESTAMP(3), PRIMARY KEY (k) NOT ENFORCED",
            "SELECT k, EVENT_TIMESTAMP() FROM (SELECT k, COUNT(*) AS n FROM events GROUP BY k)",
            "GROUP BY's output",
        ),
    ] {
        let script = format!("{SOURCE}{}INSERT INTO out {insert};", sink(columns));
        let err = pipeline(&script).await.err().map(|e| format!("{e:#}"));
        let err = err.unwrap_or_else(|| panic!("{insert} should be refused"));
        assert!(err.contains(reason), "{insert}: {err}");
    }
    // A key must be NOT ENFORCED, as Flink requires.
    let enforced = format!(
        "{SOURCE}{}INSERT INTO out SELECT k FROM events;",
        sink("k STRING, PRIMARY KEY (k)")
    );
    assert!(pipeline(&enforced).await.is_err());
    // Without event time, FIRST_VALUE needs an explicit order.
    let untimed = "CREATE TABLE events (k STRING NOT NULL, v BIGINT) WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
         CREATE TABLE out (k STRING, f BIGINT, PRIMARY KEY (k) NOT ENFORCED) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, FIRST_VALUE(v) FROM events GROUP BY k;";
    let err = pipeline(untimed).await.err().unwrap().to_string();
    assert!(err.contains("needs ORDER BY"), "{err}");
}

mod broker {
    use crate::kafka::{broker, config, create_topic, run_bounded, run_then_stop, topic};
    use bytes::Bytes;
    use koral::kafka::{Client, Record, StartOffset};
    use std::collections::{BTreeMap, HashMap};
    use std::time::{Duration, Instant};

    fn job(input: &str, output: &str, bounded: bool) -> String {
        let b = broker();
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE totals (k STRING, n BIGINT, total BIGINT, top BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             INSERT INTO totals SELECT k, COUNT(*), SUM(v), MAX(v) FROM events GROUP BY k;"
        )
    }

    /// `n` events over `keys` keys, produced in batches of 2,000.
    async fn produce(client: &Client, topic: &str, from: usize, n: usize, keys: usize) -> Vec<(String, i64)> {
        client.partitions(topic, true).await.unwrap();
        let events: Vec<(String, i64)> = (from..from + n)
            .map(|i| (format!("key-{}", (i * 7919) % keys), (i % 1000) as i64))
            .collect();
        for chunk in events.chunks(2000) {
            let records: Vec<Record> = chunk
                .iter()
                .map(|(k, v)| Record {
                    offset: 0,
                    timestamp: crate::now_ms(),
                    key: None,
                    value: Some(Bytes::from(format!(r#"{{"k":"{k}","v":{v}}}"#))),
                })
                .collect();
            client.produce(topic, 0, &records).await.unwrap();
        }
        events
    }

    /// The independent model: per key, (count, sum, max).
    fn model(events: &[(String, i64)]) -> BTreeMap<String, (i64, i64, i64)> {
        let mut out: BTreeMap<String, (i64, i64, i64)> = BTreeMap::new();
        for (k, v) in events {
            let e = out.entry(k.clone()).or_insert((0, 0, i64::MIN));
            e.0 += 1;
            e.1 += v;
            e.2 = e.2.max(*v);
        }
        out
    }

    /// The latest row per key across all partitions, checking each key stays in one
    /// partition and that the record key is the row's key.
    async fn latest(client: &Client, topic: &str, partitions: i32) -> BTreeMap<String, (i64, i64, i64)> {
        let mut out = BTreeMap::new();
        let mut partition_of: HashMap<String, i32> = HashMap::new();
        for p in 0..partitions {
            let end = client.resolve_offset(topic, p, StartOffset::Latest).await.unwrap();
            let mut offset = 0;
            while offset < end {
                let fetched = client
                    .fetch(topic, p, offset, 8 << 20, Duration::from_millis(200))
                    .await
                    .unwrap();
                if let Some(next) = fetched.next_offset {
                    offset = next;
                }
                for r in fetched.records {
                    let row: serde_json::Value = serde_json::from_slice(r.value.as_ref().unwrap()).unwrap();
                    let key: serde_json::Value = serde_json::from_slice(r.key.as_ref().unwrap()).unwrap();
                    let k = row["k"].as_str().unwrap().to_string();
                    assert_eq!(key, serde_json::json!({"k": k}));
                    assert_eq!(
                        *partition_of.entry(k.clone()).or_insert(p),
                        p,
                        "{k} is in one partition"
                    );
                    out.insert(
                        k,
                        (
                            row["n"].as_i64().unwrap(),
                            row["total"].as_i64().unwrap(),
                            row["top"].as_i64().unwrap(),
                        ),
                    );
                }
            }
        }
        out
    }

    #[tokio::test]
    async fn totals_match_the_model_across_a_restart() {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("totals"));
        create_topic(&output, 3).await;
        let mut events = produce(&client, &input, 0, 20_000, 500).await;
        let dir = tempfile::tempdir().unwrap();
        run_then_stop(&job(&input, &output, false), dir.path(), 20_000).await;
        assert_eq!(latest(&client, &output, 3).await, model(&events));
        events.extend(produce(&client, &input, 20_000, 10_000, 700).await);
        run_bounded(&job(&input, &output, true), dir.path()).await;
        assert_eq!(latest(&client, &output, 3).await, model(&events));
    }

    /// Throughput, for the PR: `cargo test --release --test it throughput -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore]
    async fn throughput() {
        let client = Client::new(&broker());
        let input = topic("events");
        let (n, keys) = (1_000_000, 100_000);
        let events = produce(&client, &input, 0, n, keys).await;
        // Every group in memory; then a cache a tenth of the keys with a checkpoint every
        // 200 ms, so groups are written back, evicted and read again throughout.
        for (cache, interval_ms) in [(koral::group::CACHE_GROUPS, 10_000), (keys / 10, 200)] {
            let output = topic("totals");
            let dir = tempfile::tempdir().unwrap();
            let job = koral::plan(&job(&input, &output, true)).await.unwrap();
            let (_stop, stopped) = tokio::sync::watch::channel(false);
            let mut config = config(dir.path(), interval_ms);
            config.group_cache = cache;
            let started = Instant::now();
            let report = koral::run(job, &config, stopped).await.unwrap();
            let elapsed = started.elapsed();
            eprintln!(
                "GROUP BY, cache {cache}, checkpoint every {interval_ms} ms: {} events over {keys} keys in {elapsed:?}: {:.0} events/s, {} rows written, {} checkpoints",
                report.rows_read,
                report.rows_read as f64 / elapsed.as_secs_f64(),
                report.rows_written,
                report.checkpoints
            );
            assert_eq!(latest(&client, &output, 1).await, model(&events));
        }
    }
}
