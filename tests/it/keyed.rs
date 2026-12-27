//! Keyed stages on every core: exactness per key, rescaling, the switch phase, logged-key
//! routing and the checks a restart makes on stored instance watermarks (KOR-86).
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, config, create_topic, produce_json, read_all, topic};
use koral::kafka::{Client, StartOffset};
use koral::state::StateStore;
use serde_json::Value;
use std::collections::BTreeMap;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

fn config_at(dir: &std::path::Path, cores: usize, interval_ms: u64) -> koral::JobConfig {
    let mut config = config(dir, interval_ms);
    config.cores = cores;
    config
}

async fn run_at(
    script: &str,
    dir: &std::path::Path,
    cores: usize,
    interval_ms: u64,
) -> Result<koral::JobReport, anyhow::Error> {
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    let settings = config_at(dir, cores, interval_ms);
    tokio::time::timeout(Duration::from_secs(120), koral::run(job, &settings, stopped))
        .await
        .expect("the job finishes")
}

/// The last row per key of a keyed sink (a delete removes its key), reading partition 0.
pub(crate) async fn keyed_sink(client: &Client, topic: &str) -> BTreeMap<String, Value> {
    client.partitions(topic, true).await.unwrap();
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
            let key: Value = serde_json::from_slice(&record.key.expect("a keyed sink")).unwrap();
            let key = canonical(&key);
            match record.value {
                Some(value) => {
                    out.insert(key, serde_json::from_slice(&value).unwrap());
                }
                None => {
                    out.remove(&key);
                }
            }
        }
    }
    out
}

fn canonical(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut parts: Vec<String> = map
                .iter()
                .map(|(k, v)| format!("{}:{}", canonical(&Value::String(k.clone())), canonical(v)))
                .collect();
            parts.sort();
            format!("{{{}}}", parts.join(","))
        }
        other => other.to_string(),
    }
}

/// A single keyed GROUP BY with every aggregate kind, calendar maintenance and a key of
/// several column types (including NULL), reading a one-partition source.
fn every_aggregate_job(input: &str, output: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE events (s STRING, i BIGINT, d DOUBLE, b BOOLEAN, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TABLE out (s STRING, i BIGINT, b BOOLEAN, n BIGINT, ni BIGINT, sum BIGINT, avg DOUBLE,
             mn BIGINT, mx BIGINT, nd BIGINT, sd DOUBLE, arr STRING, first BIGINT, last BIGINT,
             today BIGINT, total BIGINT, PRIMARY KEY (s, i, b) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         INSERT INTO out SELECT s, i, b,
             COUNT(*), COUNT(i), SUM(i), AVG(d), MIN(i), MAX(i),
             COUNT(DISTINCT i), SUM(DISTINCT d),
             STRING_AGG(CAST(i AS STRING), ',' ORDER BY ts),
             FIRST_VALUE(i ORDER BY ts), LAST_VALUE(i ORDER BY ts),
             COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()),
             SUM(i) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE())
           FROM events GROUP BY s, i, b;",
        b = broker()
    )
}

fn aggregate_events() -> Vec<Value> {
    let base = 1_796_860_800_000i64;
    let mut rows = Vec::new();
    for i in 0..200i64 {
        let s = match i % 5 {
            0 => Value::Null,
            1 => Value::String(String::new()),
            2 => Value::String(format!("k{}", i % 11)),
            3 => Value::String(format!("s-{}", i % 7)),
            _ => Value::String("longer-string".to_string()),
        };
        let int = match i % 4 {
            0 => Some(i % 9),
            1 => Some(-(i % 5)),
            2 => None,
            _ => Some(1000 + i),
        };
        let b = match i % 3 {
            0 => Value::Null,
            1 => Value::Bool(true),
            _ => Value::Bool(false),
        };
        let ts = base + i * 60_000 + if i % 7 == 0 { 86_400_000 } else { 0 };
        rows.push(serde_json::json!({"s": s, "i": int, "d": if i % 6 == 0 { Value::Null } else { serde_json::json!((i as f64) * 0.5) }, "b": b, "ts": crate::kafka::iso(ts)}));
    }
    rows
}

#[tokio::test]
async fn every_aggregate_kind_is_exact_per_key_at_four_cores_against_one() {
    let client = Client::new(&broker());
    let rows = aggregate_events();
    let (want_topic, got_topic) = (topic("agg-one"), topic("agg-four"));
    create_topic(&want_topic, 1).await;
    create_topic(&got_topic, 1).await;
    let (input, two) = (topic("events"), topic("events-two"));
    create_topic(&input, 1).await;
    create_topic(&two, 1).await;
    produce_json(&client, &input, &rows).await;
    produce_json(&client, &two, &rows).await;
    let one_dir = tempfile::tempdir().unwrap();
    let four_dir = tempfile::tempdir().unwrap();
    let script_one = every_aggregate_job(&input, &want_topic, true);
    let script_four = every_aggregate_job(&two, &got_topic, true);
    run_at(&script_one, one_dir.path(), 1, 50).await.unwrap();
    let report = run_at(&script_four, four_dir.path(), 4, 50).await.unwrap();
    // Every keyed instance took and wrote rows.
    assert_eq!(report.keyed_rows.len(), 4, "{:?}", report.keyed_rows);
    assert!(report.keyed_rows.values().all(|n| *n > 0), "{:?}", report.keyed_rows);
    assert_eq!(report.keyed_written.len(), 4, "{:?}", report.keyed_written);
    let want = keyed_sink(&client, &want_topic).await;
    let got = keyed_sink(&client, &got_topic).await;
    assert_eq!(got.len(), want.len());
    assert_eq!(got, want, "each key's rows equal one core's");
}

/// A bounded GROUP BY job over one partition, used for restart and rescale tests.
fn count_job(input: &str, output: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TABLE out (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         INSERT INTO out SELECT k, COUNT(*), SUM(v) FROM events GROUP BY k;",
        b = broker()
    )
}

fn wave(from: i64, to: i64) -> Vec<Value> {
    (from..to)
        .map(|i| serde_json::json!({"k": format!("k{:03}", i % 37), "v": i}))
        .collect()
}

#[tokio::test]
async fn rescale_restarts_1_to_4_to_3_to_4_to_1_give_an_uninterrupted_runs_rows() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    let dir = tempfile::tempdir().unwrap();
    for (cores, range) in [(1, 0..150), (4, 150..300), (3, 300..450), (4, 450..600), (1, 600..750)] {
        produce_json(&client, &input, &wave(range.start, range.end)).await;
        run_at(&count_job(&input, &output, true), dir.path(), cores, 100)
            .await
            .unwrap();
    }
    // A fresh run over all the events at one core is the comparison.
    let (all_input, all_output) = (topic("events"), topic("out"));
    create_topic(&all_input, 1).await;
    create_topic(&all_output, 1).await;
    produce_json(&client, &all_input, &wave(0, 750)).await;
    let all_dir = tempfile::tempdir().unwrap();
    run_at(&count_job(&all_input, &all_output, true), all_dir.path(), 1, 100)
        .await
        .unwrap();
    assert_eq!(
        keyed_sink(&client, &output).await,
        keyed_sink(&client, &all_output).await,
        "each key's row equals the uninterrupted run's"
    );
}

#[tokio::test]
async fn unequal_stored_instance_watermarks_without_a_parked_step_are_refused_naming_the_stage() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    produce_json(&client, &input, &wave(0, 100)).await;
    let dir = tempfile::tempdir().unwrap();
    run_at(&count_job(&input, &output, true), dir.path(), 4, 100)
        .await
        .unwrap();
    // The clean checkpoint holds one watermark per instance of stage 1; make one differ.
    let mut store = StateStore::open(dir.path()).unwrap();
    let keys: Vec<String> = store.meta_keys("watermarks/0.0/1/").unwrap();
    assert!(keys.len() >= 4, "{keys:?}");
    let meta = [(keys[1].clone(), serde_json::to_vec(&Some(123_456i64)).unwrap())];
    store.checkpoint(&Default::default(), &meta).unwrap();
    drop(store);
    let err = run_at(&count_job(&input, &output, true), dir.path(), 4, 100)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("stage 1"), "{err}");
    assert!(err.contains("watermarks") || err.contains("watermark"), "{err}");
}

#[tokio::test]
async fn a_store_without_the_key_group_marker_needs_a_new_state_directory() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    produce_json(&client, &input, &wave(0, 10)).await;
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let offsets = koral::state::Offsets::from([("events".to_string(), BTreeMap::from([(0, 10)]))]);
    let meta = [("watermarks/events".to_string(), b"{}".to_vec())];
    store.checkpoint(&offsets, &meta).unwrap();
    drop(store);
    let err = run_at(&count_job(&input, &output, true), dir.path(), 1, 100)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("koral/key-groups"), "{err}");
    assert!(err.contains("needs a new state directory"), "{err}");
}

/// Hang guard for the progress waits in the empty-model GROUP BY test: far above any
/// normal run, only catches a stalled job.
const KEYED_TEST_HANG_GUARD: Duration = Duration::from_secs(300);

static KEYED_ROWS_READ: AtomicU64 = AtomicU64::new(0);

fn note_keyed_rows_read(point: &str) -> anyhow::Result<()> {
    if let Some(rows) = point.strip_prefix("rows-read:") {
        KEYED_ROWS_READ.store(rows.parse()?, Ordering::SeqCst);
    }
    Ok(())
}

/// A GROUP BY over changes on the same key as the GROUP BY before it: chained inside the
/// same stage, with keys entering, changing and leaving the result through HAVING.
#[tokio::test(flavor = "multi_thread")]
async fn group_by_over_changes_on_equal_keys_is_exact_per_key_at_four_cores() {
    let script = |input: &str, output: &str| {
        format!(
            "CREATE TABLE events (s STRING, i BIGINT, b BOOLEAN, v BIGINT NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
             CREATE TABLE out (s STRING, i BIGINT, b BOOLEAN, n BIGINT, total BIGINT, peak BIGINT,
                 PRIMARY KEY (s, i, b) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE VIEW per AS SELECT s, i, b, COUNT(*) AS c, SUM(v) AS total
               FROM events GROUP BY s, i, b HAVING COUNT(*) < 4;
             INSERT INTO out SELECT s, i, b, SUM(c) AS n, SUM(total) AS total, MAX(c) AS peak
               FROM per GROUP BY s, i, b;",
            b = broker()
        )
    };
    // 60 keys of several types, including NULL, in eight waves; a key's count crosses the
    // HAVING threshold, so the second GROUP BY sees updates and deletes on the same key.
    let rows: Vec<Vec<Value>> = (0..8i64)
        .map(|wave| {
            (0..50usize)
                .filter(|u| !(u + wave as usize * 3).is_multiple_of(4))
                .map(|u| {
                    let n = ((u as i64 + wave * 7) % 60) as usize;
                    let s = match n % 5 {
                        0 => Value::Null,
                        1 => Value::String(String::new()),
                        2 => Value::String(format!("k{}", n % 9)),
                        3 => Value::String(format!("s-{}", n % 7)),
                        _ => Value::String("longer-string".to_string()),
                    };
                    let i = match n % 4 {
                        0 => Some((n % 11) as i64),
                        1 => None,
                        2 => Some(-((n % 5) as i64)),
                        _ => Some(1000 + n as i64),
                    };
                    let b = match n % 3 {
                        0 => Value::Null,
                        1 => Value::Bool(true),
                        _ => Value::Bool(false),
                    };
                    serde_json::json!({"s": s, "i": i, "b": b, "v": (wave + 1) * 10 + u as i64})
                })
                .collect()
        })
        .collect();
    let model: BTreeMap<String, Value> = {
        let mut counts: BTreeMap<String, (Value, Value, Value, i64, i64)> = BTreeMap::new();
        for wave in &rows {
            for row in wave {
                let key = canonical(&serde_json::json!({
                    "s": row["s"], "i": row["i"], "b": row["b"]
                }));
                let entry = counts
                    .entry(key)
                    .or_insert_with(|| (row["s"].clone(), row["i"].clone(), row["b"].clone(), 0, 0));
                entry.3 += 1;
                entry.4 += row["v"].as_i64().unwrap();
            }
        }
        counts
            .into_iter()
            .filter(|(_, (_, _, _, c, _))| *c < 4)
            .map(|(key, (s, i, b, c, total))| {
                (
                    key,
                    serde_json::json!({"s": s, "i": i, "b": b, "n": c, "total": total, "peak": c}),
                )
            })
            .collect()
    };
    let run = |cores: usize| {
        let rows = rows.clone();
        let model = model.clone();
        async move {
            let client = Client::new(&broker());
            let input = topic("events");
            create_topic(&input, 1).await;
            let output = topic("out");
            create_topic(&output, 1).await;
            let dir = tempfile::tempdir().unwrap();
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let mut settings = config_at(dir.path(), cores, 60);
            settings.hook = Some(note_keyed_rows_read);
            KEYED_ROWS_READ.store(0, Ordering::SeqCst);
            let job = koral::plan(&script(&input, &output)).await.unwrap();
            let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
            // The model is empty (every key crosses HAVING's threshold), so the sink alone
            // cannot say the job has caught up: wait for the rows read to reach what was
            // produced, one wave at a time.
            let mut produced = 0u64;
            for wave in &rows {
                produce_json(&client, &input, wave).await;
                produced += wave.len() as u64;
                let started = Instant::now();
                while KEYED_ROWS_READ.load(Ordering::SeqCst) < produced {
                    if started.elapsed() >= KEYED_TEST_HANG_GUARD {
                        panic!(
                            "hang guard: the job read {} of {produced} produced rows",
                            KEYED_ROWS_READ.load(Ordering::SeqCst)
                        );
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            let started = Instant::now();
            while keyed_sink(&client, &output).await != model {
                if started.elapsed() >= KEYED_TEST_HANG_GUARD {
                    panic!("hang guard: keyed rows did not reach the model");
                }
                assert!(!running.is_finished(), "the job ended early");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            stop.send(true).unwrap();
            let report = tokio::time::timeout(KEYED_TEST_HANG_GUARD, running)
                .await
                .expect("hang guard: job stops")
                .unwrap()
                .unwrap();
            assert_eq!(report.rows_read, produced, "the job read its input");
            if cores == 4 {
                assert_eq!(report.keyed_rows.len(), 4, "{report:?}");
                assert!(report.keyed_rows.values().all(|n| *n > 0), "{report:?}");
            }
            keyed_sink(&client, &output).await
        }
    };
    let four = run(4).await;
    let one = run(1).await;
    assert_eq!(four, one, "each key's rows equal one core's");
}

#[tokio::test]
async fn a_store_missing_its_instance_watermarks_needs_a_new_state_directory() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    produce_json(&client, &input, &wave(0, 10)).await;
    let dir = tempfile::tempdir().unwrap();
    // A real checkpoint writes the query's definitions, formats and arrivals; remove only
    // the keyed stage's per-instance watermarks, so everything else about the store is valid.
    run_at(&count_job(&input, &output, true), dir.path(), 1, 100)
        .await
        .unwrap();
    let store = koral::state::Store::open(dir.path(), &Default::default()).unwrap();
    let offsets = store.offsets().unwrap();
    let removed: Vec<String> = store
        .meta_keys("watermarks/")
        .unwrap()
        .into_iter()
        .filter(|key| key.starts_with("watermarks/0.0/1/"))
        .collect();
    assert!(!removed.is_empty());
    store.commit(&[], &offsets, &[], &removed).unwrap();
    drop(store);
    let err = run_at(&count_job(&input, &output, true), dir.path(), 1, 100)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("stage 1"), "{err}");
    assert!(err.contains("watermarks") && err.contains("incomplete"), "{err}");
    assert!(err.contains("needs a new state directory"), "{err}");
}

/// A calendar GROUP BY job with a parameter for bounded input.
fn calendar_job(input: &str, output: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE events (u STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TABLE totals (u STRING, n BIGINT, PRIMARY KEY (u) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW daily AS SELECT u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
           FROM events WHERE u <> 'tick' GROUP BY u;
         INSERT INTO totals SELECT u, n FROM daily;",
        b = broker()
    )
}

const HOUR: i64 = 3_600_000;
const D0: i64 = 1_796_860_800_000;

fn day1(users: usize) -> Vec<Value> {
    (0..users)
        .map(|u| serde_json::json!({"u": format!("u{u}"), "v": 1, "ts": crate::kafka::iso(D0 + HOUR)}))
        .collect()
}

fn day2(users: usize) -> Vec<Value> {
    let mut rows: Vec<Value> = (0..users)
        .filter(|u| u % 2 == 0)
        .map(|u| serde_json::json!({"u": format!("u{u}"), "v": 1, "ts": crate::kafka::iso(D0 + 24 * HOUR + 2 * HOUR)}))
        .collect();
    rows.push(serde_json::json!({"u": "tick", "v": 0, "ts": crate::kafka::iso(D0 + 24 * HOUR + 3 * HOUR)}));
    rows
}

async fn stop_calendar_job(
    client: &Client,
    script: &str,
    dir: &std::path::Path,
    cores: usize,
    expected: &BTreeMap<String, i64>,
) -> koral::JobReport {
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    let mut settings = config_at(dir, cores, 150);
    settings.hook = None;
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    let started = std::time::Instant::now();
    loop {
        let got: BTreeMap<String, i64> = keyed_sink(client, &expected_output(script))
            .await
            .values()
            .filter_map(|row| Some((row["u"].as_str()?.to_string(), row["n"].as_i64()?)))
            .collect();
        if &got == expected {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "calendar job did not reach {expected:?}"
        );
        assert!(!running.is_finished(), "calendar job ended early");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(60), running)
        .await
        .expect("the job stops")
        .unwrap()
        .unwrap()
}

fn expected_output(script: &str) -> String {
    // The last single-quoted topic after 'topic' in the totals table.
    let marker = "CREATE TABLE totals";
    let rest = &script[script.find(marker).unwrap()..];
    let key = "'topic' = '";
    let at = rest.find(key).unwrap() + key.len();
    rest[at..].split('\'').next().unwrap().to_string()
}

#[tokio::test]
async fn a_restart_with_calendar_changes_pending_rescales_exactly() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("totals");
    create_topic(&output, 1).await;
    produce_json(&client, &input, &day1(80)).await;
    let dir = tempfile::tempdir().unwrap();
    let expected1: BTreeMap<String, i64> = (0..80).map(|u| (format!("u{u}"), 1)).collect();
    stop_calendar_job(
        &client,
        &calendar_job(&input, &output, false),
        dir.path(),
        4,
        &expected1,
    )
    .await;
    // Calendar changes are still scheduled for the next day.
    let store = StateStore::open(dir.path()).unwrap();
    let due = crate::timers(&store, "0.0").len();
    assert!(due >= 80, "the checkpoint holds no pending calendar changes: {due}");
    drop(store);

    produce_json(&client, &input, &day2(80)).await;
    let expected2: BTreeMap<String, i64> = (0..80)
        .map(|u| (format!("u{u}"), if u % 2 == 0 { 1 } else { 0 }))
        .collect();
    stop_calendar_job(
        &client,
        &calendar_job(&input, &output, false),
        dir.path(),
        3,
        &expected2,
    )
    .await;

    // An uninterrupted run at one core over the same two waves.
    let (all_input, all_output) = (topic("events"), topic("totals"));
    create_topic(&all_input, 1).await;
    create_topic(&all_output, 1).await;
    produce_json(&client, &all_input, &day1(80)).await;
    produce_json(&client, &all_input, &day2(80)).await;
    let again = tempfile::tempdir().unwrap();
    stop_calendar_job(
        &client,
        &calendar_job(&all_input, &all_output, false),
        again.path(),
        1,
        &expected2,
    )
    .await;
    assert_eq!(
        keyed_sink(&client, &output).await,
        keyed_sink(&client, &all_output).await,
        "each key's row equals the uninterrupted run's"
    );
}

/// A join side's interior GROUP BY whose key contains the join key but lists another
/// column before it restores its calendar schedule by the join key's groups after a
/// restart: the coarsened stage routes by the join key, so its due entries must be
/// filtered by that group, not by the interior key's leading column.
#[tokio::test]
async fn a_coarsened_interior_group_restores_its_calendar_schedule_by_the_join_key() {
    let join_calendar_job = |input: &str, output: &str, bounded: bool| {
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE events (u STRING NOT NULL, page STRING NOT NULL, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE totals (u STRING, n BIGINT, PRIMARY KEY (u) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE VIEW pages AS SELECT page, u,
                 COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS pn
               FROM events WHERE u <> 'tick' GROUP BY page, u;
             CREATE VIEW top AS SELECT u, MAX(pn) AS top FROM pages GROUP BY u;
             CREATE VIEW core AS SELECT u,
                 COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS cn
               FROM events WHERE u <> 'tick' GROUP BY u;
             INSERT INTO totals SELECT c.u, c.cn + COALESCE(t.top, 0)
               FROM core c LEFT JOIN top t ON t.u = c.u;",
            b = broker()
        )
    };
    let client = Client::new(&broker());
    let day1_rows: Vec<Value> = (0..80)
        .map(|u| serde_json::json!({"u": format!("u{u}"), "page": format!("p{}", u % 3), "ts": crate::kafka::iso(D0 + HOUR)}))
        .collect();
    let mut day2_rows: Vec<Value> = (0..80)
        .filter(|u| u % 2 == 0)
        .map(|u| serde_json::json!({"u": format!("u{u}"), "page": format!("p{}", u % 3), "ts": crate::kafka::iso(D0 + 24 * HOUR + 2 * HOUR)}))
        .collect();
    day2_rows
        .push(serde_json::json!({"u": "tick", "page": "tick", "ts": crate::kafka::iso(D0 + 24 * HOUR + 3 * HOUR)}));
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("totals");
    create_topic(&output, 1).await;
    produce_json(&client, &input, &day1_rows).await;
    let dir = tempfile::tempdir().unwrap();
    let expected1: BTreeMap<String, i64> = (0..80).map(|u| (format!("u{u}"), 2)).collect();
    stop_calendar_job(
        &client,
        &join_calendar_job(&input, &output, false),
        dir.path(),
        4,
        &expected1,
    )
    .await;
    produce_json(&client, &input, &day2_rows).await;
    let expected2: BTreeMap<String, i64> = (0..80)
        .map(|u| (format!("u{u}"), if u % 2 == 0 { 2 } else { 0 }))
        .collect();
    stop_calendar_job(
        &client,
        &join_calendar_job(&input, &output, false),
        dir.path(),
        3,
        &expected2,
    )
    .await;

    // An uninterrupted run at one core over the same two waves.
    let (all_input, all_output) = (topic("events"), topic("totals"));
    create_topic(&all_input, 1).await;
    create_topic(&all_output, 1).await;
    let mut all_rows = day1_rows;
    all_rows.extend(day2_rows);
    produce_json(&client, &all_input, &all_rows).await;
    let again = tempfile::tempdir().unwrap();
    stop_calendar_job(
        &client,
        &join_calendar_job(&all_input, &all_output, false),
        again.path(),
        1,
        &expected2,
    )
    .await;
    assert_eq!(
        keyed_sink(&client, &output).await,
        keyed_sink(&client, &all_output).await,
        "each key's row equals the uninterrupted run's"
    );
}

/// A fused interior GROUP BY is routed by the join key as evaluated on the rows the
/// join stage side receives, not by the terminal GROUP BY's column positions in the
/// interior GROUP BY's output schema.
#[tokio::test]
async fn a_coarsened_interior_group_routes_by_the_join_key() {
    let job = |input: &str, output: &str| {
        format!(
            "CREATE TABLE events (k1 STRING NOT NULL, k2 STRING NOT NULL, page STRING NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             CREATE TABLE out (k1 STRING, k2 STRING, c BIGINT, t BIGINT, PRIMARY KEY (k1, k2) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE VIEW core AS SELECT k1, k2, COUNT(*) AS c FROM events GROUP BY k1, k2;
             CREATE VIEW pages AS SELECT page, k2, k1, COUNT(*) AS p FROM events GROUP BY page, k2, k1;
             CREATE VIEW top AS SELECT k1, k2, MAX(p) AS t FROM pages GROUP BY k1, k2;
             INSERT INTO out SELECT c.k1, c.k2, c.c, t.t
               FROM core c LEFT JOIN top t ON t.k1 = c.k1 AND t.k2 = c.k2;",
            b = broker()
        )
    };
    let rows: Vec<Value> = (0..50)
        .map(|i| {
            serde_json::json!({
                "k1": format!("k{}", i % 10),
                "k2": format!("v{}", i / 10),
                "page": format!("p{}", i % 7)
            })
        })
        .collect();
    let client = Client::new(&broker());
    let (one_input, one_output) = (topic("events"), topic("out"));
    create_topic(&one_input, 1).await;
    create_topic(&one_output, 1).await;
    produce_json(&client, &one_input, &rows).await;
    let one_dir = tempfile::tempdir().unwrap();
    run_at(&job(&one_input, &one_output), one_dir.path(), 1, 50)
        .await
        .unwrap();
    let want = keyed_sink(&client, &one_output).await;
    let (four_input, four_output) = (topic("events"), topic("out"));
    create_topic(&four_input, 1).await;
    create_topic(&four_output, 1).await;
    produce_json(&client, &four_input, &rows).await;
    let four_dir = tempfile::tempdir().unwrap();
    run_at(&job(&four_input, &four_output), four_dir.path(), 4, 50)
        .await
        .unwrap();
    let got = keyed_sink(&client, &four_output).await;
    assert_eq!(got.len(), 50, "{got:?}");
    assert!(got.values().all(|row| row["c"] == 1 && row["t"] == 1), "{got:?}");
    assert_eq!(got, want, "each join key's row equals one core's");
}

#[tokio::test]
async fn a_checkpoint_stores_one_highest_arrival_counter() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    produce_json(&client, &input, &wave(0, 150)).await;
    let dir = tempfile::tempdir().unwrap();
    run_at(&count_job(&input, &output, true), dir.path(), 4, 100)
        .await
        .unwrap();
    let store = StateStore::open(dir.path()).unwrap();
    let keys = store.meta_keys("window/0.0/1/").unwrap();
    assert!(keys.iter().any(|k| k == "window/0.0/1/arrivals"), "{keys:?}");
    assert!(
        !keys.iter().any(|k| k.starts_with("window/0.0/1/arrivals/")),
        "{keys:?}"
    );
}

#[tokio::test]
async fn a_reemitted_key_reaches_its_owner_at_four_after_a_restart_from_two() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    let rows = wave(0, 120);
    produce_json(&client, &input, &rows).await;
    let dir = tempfile::tempdir().unwrap();
    let script = count_job(&input, &output, false);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script).await.unwrap();
    let settings = config_at(dir.path(), 2, 3_600_000);
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    // Wait until every key's row was written and logged, before any checkpoint.
    let started = std::time::Instant::now();
    while keyed_sink(&client, &output).await.len() < 37 {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the first run did not write its keys"
        );
        assert!(!running.is_finished(), "the first run ended");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    running.abort();
    let _ = running.await;
    let _ = stop.send(true);
    let logged = StateStore::open(dir.path()).unwrap().written("0.0").unwrap();
    assert_eq!(logged.len(), 37, "all keys were logged before the checkpoint");

    // Restart at four cores: each logged key is re-emitted by the instance owning its key
    // group, before input is read again.
    let expected = {
        use datafusion::common::ScalarValue;
        let mut counts = [0usize; 4];
        for i in 0..37usize {
            let key = format!("k{i:03}");
            let group = koral::keygroup::key_group(&[ScalarValue::Utf8(Some(key))]).unwrap();
            counts[koral::keygroup::owner(group, 4)] += 1;
        }
        counts
    };
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script).await.unwrap();
    let settings = config_at(dir.path(), 4, 3_600_000);
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    let started = std::time::Instant::now();
    loop {
        let records = client.resolve_offset(&output, 0, StartOffset::Latest).await.unwrap();
        // The re-emit first sends the checkpoint's rows (deletes for a crash before the
        // first checkpoint), then the replay writes the rows inserted again; wait for
        // both, not for the record count alone.
        if records >= 37 * 2 && keyed_sink(&client, &output).await.len() == 37 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the restart did not finish replay"
        );
        assert!(!running.is_finished(), "the restart ended early");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.send(true).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(60), running)
        .await
        .expect("the restart stops")
        .unwrap()
        .unwrap();
    let mut got = [0usize; 4];
    for (name, count) in &report.keyed_reemitted {
        let owner = name
            .rsplit('@')
            .next()
            .and_then(|tail| tail.parse::<usize>().ok())
            .unwrap_or_else(|| panic!("a keyed instance's name names its index: {name}"));
        assert!(owner < 4, "{name}");
        got[owner] += *count as usize;
    }
    assert_eq!(got, expected, "each logged key went to the owner of its key group at 4");
    assert_eq!(keyed_sink(&client, &output).await.len(), 37);
}

static LOG_BUF: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());

struct LogWriter;

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        LOG_BUF.lock().unwrap().push_str(&String::from_utf8_lossy(buf));
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Capture the job's info logs for the switch-phase test; the subscriber is global for this
/// test binary and other tests' logs may share the buffer.
fn capture_logs() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_writer(|| LogWriter)
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .try_init();
    });
}

static COMMITTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Tell the test the first checkpoint committed, and hold the commit thread briefly so the
/// test can stop the job at that checkpoint (still holding its parked step).
fn hold_after_a_commit(point: &str) -> anyhow::Result<()> {
    if point == "committed" && !COMMITTED.swap(true, std::sync::atomic::Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(400));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_from_a_parked_checkpoint_recovers_at_the_stored_parallelism_then_switches() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("totals");
    create_topic(&output, 1).await;
    let mut initial = day1(80);
    initial.extend(day2(0));
    produce_json(&client, &input, &initial).await;
    let dir = tempfile::tempdir().unwrap();
    let script = calendar_job(&input, &output, false);
    COMMITTED.store(false, std::sync::atomic::Ordering::SeqCst);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script).await.unwrap();
    let mut settings = config_at(dir.path(), 2, 3_600_000);
    settings.chunk_keys = 6;
    settings.group_cache = 8;
    settings.hook = Some(hold_after_a_commit);
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    let started = std::time::Instant::now();
    while !COMMITTED.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(started.elapsed() < Duration::from_secs(30), "no checkpoint committed");
        assert!(!running.is_finished(), "the first run ended early");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    running.abort();
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
    let _ = stop.send(true);
    {
        let store = StateStore::open(dir.path()).unwrap();
        let parallelism = u64::from_le_bytes(store.meta("koral/parallelism").unwrap().unwrap().try_into().unwrap());
        assert_eq!(parallelism, 2, "the checkpoint was cut at the stored parallelism");
        let unfinished = store.meta("koral/unfinished").unwrap().unwrap();
        assert_eq!(unfinished, vec![1], "the checkpoint holds the parked step");
    }
    // New input arrives before the restart: recovery at two finishes the parked step,
    // then the job switches to four and reads the new input there.
    let next = day2(80);
    produce_json(&client, &input, &next).await;
    let expected: BTreeMap<String, i64> = (0..80)
        .map(|u| (format!("u{u}"), if u % 2 == 0 { 1 } else { 0 }))
        .collect();
    capture_logs();
    LOG_BUF.lock().unwrap().clear();
    let report = stop_calendar_job(&client, &script, dir.path(), 4, &expected).await;
    let logs = LOG_BUF.lock().unwrap().clone();
    assert!(
        logs.contains("recovering at stored parallelism"),
        "the switch phase did not log recovery at the stored parallelism: {logs}"
    );
    assert!(
        logs.contains("switching to the requested parallelism"),
        "the switch phase did not log the switch: {logs}"
    );
    assert!(report.checkpoints >= 1, "{report:?}");
    assert!(report.rows_read >= 40, "{report:?}");
    let store = StateStore::open(dir.path()).unwrap();
    let parallelism = u64::from_le_bytes(store.meta("koral/parallelism").unwrap().unwrap().try_into().unwrap());
    assert_eq!(parallelism, 4, "the final checkpoint is at the requested parallelism");
    drop(store);
    // The same rows as an uninterrupted run at one core.
    let (all_input, all_output) = (topic("events"), topic("totals"));
    create_topic(&all_input, 1).await;
    create_topic(&all_output, 1).await;
    let mut all = initial.clone();
    all.extend(next);
    produce_json(&client, &all_input, &all).await;
    let again = tempfile::tempdir().unwrap();
    stop_calendar_job(
        &client,
        &calendar_job(&all_input, &all_output, false),
        again.path(),
        1,
        &expected,
    )
    .await;
    assert_eq!(
        keyed_sink(&client, &output).await,
        keyed_sink(&client, &all_output).await
    );
}

/// A join of two calendar GROUP BY sides whose earlier state-table MERGE stages feed
/// them: the join stage is stage 3, fed by stages 1 and 2 (not by the source), and runs
/// at one instance per core with two input channels per instance.
fn join_of_calendar_sides_job(input: &str, output: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE events (u STRING NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TABLE totals (u STRING, n BIGINT, PRIMARY KEY (u) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE hist_a (u STRING, flag BIGINT, PRIMARY KEY (u));
         CREATE STATE TABLE hist_b (u STRING, flag BIGINT, PRIMARY KEY (u));
         CREATE VIEW tagged_a AS MERGE INTO hist_a AS t USING events AS s ON t.u = s.u
           WHEN MATCHED THEN UPDATE SET flag = 1
           WHEN NOT MATCHED THEN INSERT (u, flag) VALUES (s.u, 1)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         CREATE VIEW core AS SELECT r.source.u AS u,
             COUNT(*) FILTER (WHERE CAST(r.source.ts AS DATE) = EVENT_DATE()) AS a
           FROM tagged_a r WHERE r.source.u <> 'tick' GROUP BY r.source.u;
         CREATE VIEW tagged_b AS MERGE INTO hist_b AS t USING events AS s ON t.u = s.u
           WHEN MATCHED THEN UPDATE SET flag = 1
           WHEN NOT MATCHED THEN INSERT (u, flag) VALUES (s.u, 1)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         CREATE VIEW other AS SELECT r.source.u AS u,
             COUNT(*) FILTER (WHERE CAST(r.source.ts AS DATE) = EVENT_DATE()) AS b
           FROM tagged_b r WHERE r.source.u <> 'tick' GROUP BY r.source.u;
         INSERT INTO totals SELECT c.u, c.a + COALESCE(o.b, 0) AS n
           FROM core c LEFT JOIN other o ON o.u = c.u;",
        b = broker()
    )
}

static JOIN_STAGE_COMMITTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Hold the run at the commit of a checkpoint that parked the join stage (stage 3 of
/// INSERT 0.0), so the test can abort it with that checkpoint as the last committed one.
fn hold_after_the_join_stage_parked(point: &str) -> anyhow::Result<()> {
    if point.starts_with("parked-committed:INSERT 0.0 stage 3 @")
        && !JOIN_STAGE_COMMITTED.swap(true, std::sync::atomic::Ordering::SeqCst)
    {
        std::thread::sleep(Duration::from_millis(400));
    }
    Ok(())
}

/// A checkpoint cut inside a parked step of a stage fed by earlier keyed stages (not by
/// the source) must finish that step on restart before reading input, and the restarted
/// run must give an uninterrupted run's rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_non_source_fed_stage_restores_its_parked_step_and_drains_it() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("totals");
    create_topic(&output, 1).await;
    let mut rows: Vec<Value> = (0..12)
        .map(|u| serde_json::json!({"u": format!("u{u}"), "ts": crate::kafka::iso(D0 + HOUR)}))
        .collect();
    rows.push(serde_json::json!({"u": "tick", "ts": crate::kafka::iso(D0 + 24 * HOUR + 3 * HOUR)}));
    produce_json(&client, &input, &rows).await;
    let dir = tempfile::tempdir().unwrap();
    JOIN_STAGE_COMMITTED.store(false, std::sync::atomic::Ordering::SeqCst);
    let script = join_of_calendar_sides_job(&input, &output, false);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script).await.unwrap();
    let mut settings = config_at(dir.path(), 2, 3_600_000);
    settings.chunk_keys = 2;
    settings.group_cache = 4;
    settings.hook = Some(hold_after_the_join_stage_parked);
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    let started = std::time::Instant::now();
    while !JOIN_STAGE_COMMITTED.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the join stage did not park and commit a checkpoint"
        );
        assert!(!running.is_finished(), "the first run ended early");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    running.abort();
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
    let _ = stop.send(true);
    {
        let store = StateStore::open(dir.path()).unwrap();
        assert_eq!(store.meta("koral/unfinished").unwrap().unwrap(), vec![1]);
        let parked: Vec<bool> = (0..2)
            .map(|p| {
                store
                    .meta(&format!("parked/0.0/3/{p}"))
                    .unwrap()
                    .is_some_and(|bytes| bytes.first() == Some(&1))
            })
            .collect();
        assert!(parked.iter().any(|p| *p), "no join-stage instance parked: {parked:?}");
    }
    // The tick moved the watermark into day 2: every key's calendar counts become zero, so
    // the restarted job must finish the parked step and write every key's new row.
    let expected: BTreeMap<String, i64> = (0..12).map(|u| (format!("u{u}"), 0)).collect();
    stop_calendar_job(&client, &script, dir.path(), 2, &expected).await;
    // The same rows as an uninterrupted run at one core.
    let (all_input, all_output) = (topic("events"), topic("totals"));
    create_topic(&all_input, 1).await;
    create_topic(&all_output, 1).await;
    produce_json(&client, &all_input, &rows).await;
    let again = tempfile::tempdir().unwrap();
    stop_calendar_job(
        &client,
        &join_of_calendar_sides_job(&all_input, &all_output, false),
        again.path(),
        1,
        &expected,
    )
    .await;
    assert_eq!(
        keyed_sink(&client, &output).await,
        keyed_sink(&client, &all_output).await,
        "the restarted run's rows equal an uninterrupted run's"
    );
}

fn pages_job(input: &str, output: &str) -> String {
    format!(
        "CREATE TABLE events (k STRING NOT NULL, page STRING NOT NULL, v BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
         CREATE TABLE out (k STRING, pages ARRAY<STRING>, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW counts AS SELECT k, page, COUNT(*) AS uses FROM events GROUP BY k, page;
         INSERT INTO out SELECT k, ARRAY_SLICE(ARRAY_AGG(page ORDER BY uses DESC, page), 1, 2) AS pages
           FROM counts GROUP BY k;",
        b = broker()
    )
}

fn pages_waves() -> Vec<Vec<Value>> {
    let mut state = 5u64;
    let mut next = |m: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % m
    };
    let mut waves = Vec::new();
    for _ in 0..8 {
        let mut wave = Vec::new();
        for k in 0..12 {
            if next(10) < 6 {
                wave.push(serde_json::json!({"k": format!("k{k}"), "page": format!("/p{}", next(4)), "v": 1}));
            }
        }
        waves.push(wave);
    }
    waves
}

fn pages_model(waves: &[Vec<Value>]) -> BTreeMap<String, Vec<String>> {
    let mut counts: BTreeMap<String, BTreeMap<String, i64>> = BTreeMap::new();
    for wave in waves {
        for e in wave {
            let k = e["k"].as_str().unwrap().to_string();
            let p = e["page"].as_str().unwrap().to_string();
            *counts.entry(k).or_default().entry(p).or_default() += 1;
        }
    }
    counts
        .into_iter()
        .map(|(k, pages)| {
            let mut pages: Vec<_> = pages.into_iter().collect();
            pages.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            (k, pages.into_iter().take(2).map(|(p, _)| p).collect())
        })
        .collect()
}

async fn run_pages_job(cores: usize, interval_ms: u64, cache: usize) {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let script = pages_job(&input, &output);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let mut settings = config_at(dir.path(), cores, interval_ms);
    settings.group_cache = cache;
    settings.hook = None;
    let job = koral::plan(&script).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    let waves = pages_waves();
    let model = pages_model(&waves);
    for (w, wave) in waves.iter().enumerate() {
        produce_json(&client, &input, wave).await;
        let started = std::time::Instant::now();
        loop {
            let got: BTreeMap<String, Vec<String>> = keyed_sink(&client, &output)
                .await
                .into_iter()
                .map(|(k, row)| {
                    (
                        k,
                        row["pages"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|p| p.as_str().unwrap().to_string())
                            .collect(),
                    )
                })
                .collect();
            // Compare only keys whose counts are final for this wave by recomputing.
            let partial = pages_model(&waves[..=w]);
            let want: BTreeMap<String, Vec<String>> = partial
                .iter()
                .map(|(k, pages)| {
                    (
                        format!("{{\"k\":{}}}", serde_json::to_string(k).unwrap()),
                        pages.clone(),
                    )
                })
                .collect();
            if got == want {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "wave {w}: pages {got:?}, want {want:?}"
            );
            assert!(!running.is_finished(), "the job ended early");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(interval_ms + 50)).await;
    }
    // Give a final checkpoint time, then stop.
    tokio::time::sleep(Duration::from_millis(interval_ms + 100)).await;
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("stops")
        .unwrap()
        .unwrap();
    let got: BTreeMap<String, Vec<String>> = keyed_sink(&client, &output)
        .await
        .into_iter()
        .map(|(k, row)| {
            (
                k.trim_start_matches("{\"k\":\"").trim_end_matches("\"}").to_string(),
                row["pages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| p.as_str().unwrap().to_string())
                    .collect(),
            )
        })
        .collect();
    assert_eq!(got, model);
}

#[tokio::test(flavor = "multi_thread")]
async fn group_by_over_changes_with_no_cache_is_exact_at_one_and_four_cores() {
    run_pages_job(1, 50, 0).await;
    run_pages_job(4, 50, 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pages_racing_with_no_cache() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let script = pages_job(&input, &output);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let mut settings = config_at(dir.path(), 1, 100);
    settings.group_cache = 0;
    settings.hook = None;
    let job = koral::plan(&script).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    let waves = pages_waves();
    let model = pages_model(&waves);
    for wave in &waves {
        produce_json(&client, &input, wave).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let started = std::time::Instant::now();
    loop {
        let got: BTreeMap<String, Vec<String>> = keyed_sink(&client, &output)
            .await
            .into_iter()
            .map(|(k, row)| {
                (
                    k,
                    row["pages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|p| p.as_str().unwrap().to_string())
                        .collect(),
                )
            })
            .collect();
        let want: BTreeMap<String, Vec<String>> = model
            .iter()
            .map(|(k, pages)| {
                (
                    format!("{{\"k\":{}}}", serde_json::to_string(k).unwrap()),
                    pages.clone(),
                )
            })
            .collect();
        if got == want {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "pages {got:?}, want {want:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();
}

fn join_three_job(input: &str, output: &str) -> String {
    format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (k STRING, n BIGINT, total BIGINT, top BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k HAVING COUNT(*) < 20;
         CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events GROUP BY k HAVING SUM(v) < 80;
         CREATE VIEW tops AS SELECT k, MAX(v) AS top FROM events GROUP BY k;
         INSERT INTO out SELECT c.k, c.n, s.total, t.top FROM core c
           LEFT JOIN sums s ON s.k = c.k LEFT JOIN tops t ON t.k = c.k;",
        b = broker()
    )
}

fn join_three_events() -> Vec<Value> {
    (0..900i64)
        .map(|i| {
            let k = format!("k{}", (i * 37) % 90);
            let v = (i * 13 % 41) - 15;
            serde_json::json!({"k": k, "v": v})
        })
        .collect()
}

async fn run_three_job(cores: usize) -> BTreeMap<String, Value> {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    produce_json(&client, &input, &join_three_events()).await;
    let dir = tempfile::tempdir().unwrap();
    let report = run_at(&join_three_job(&input, &output), dir.path(), cores, 100)
        .await
        .unwrap();
    if cores == 4 {
        assert_eq!(report.keyed_rows.len(), 4, "{:?}", report.keyed_rows);
        assert!(report.keyed_rows.values().all(|n| *n > 0), "{:?}", report.keyed_rows);
    }
    keyed_sink(&client, &output).await
}

#[tokio::test]
async fn a_three_sided_join_with_having_is_exact_per_key_at_four_cores() {
    assert_eq!(run_three_job(4).await, run_three_job(1).await);
}

fn merge_from_join_job(input: &str, output: &str) -> String {
    format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (k STRING, action STRING, n BIGINT, total BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE snap (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k));
         CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k HAVING COUNT(*) < 20;
         CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events GROUP BY k HAVING SUM(v) < 80;
         CREATE VIEW joined AS SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k;
         CREATE VIEW applied AS MERGE INTO snap AS t USING joined AS s ON t.k = s.k
           WHEN MATCHED THEN UPDATE SET n = s.n, total = s.total
           WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (s.k, s.n, s.total)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.source.k, r.action, r.new.n, r.new.total FROM applied r;",
        b = broker()
    )
}

fn snapshot_rows(dir: &std::path::Path) -> BTreeMap<String, Value> {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    let store = StateStore::open(dir).unwrap();
    let int = |v: &ScalarValue| match v {
        ScalarValue::Int64(Some(n)) => serde_json::json!(n),
        ScalarValue::Int64(None) => Value::Null,
        other => panic!("not an int: {other:?}"),
    };
    store
        .scan("snap")
        .unwrap()
        .into_iter()
        .map(|(_, row)| {
            let v = koral::state::decode(&row, &[DataType::Utf8, DataType::Int64, DataType::Int64]).unwrap();
            let k = v[0].to_string();
            (
                k.clone(),
                serde_json::json!({"k": k, "n": int(&v[1]), "total": int(&v[2])}),
            )
        })
        .collect()
}

fn by_key(rows: Vec<Value>) -> BTreeMap<String, Vec<Value>> {
    let mut out: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for row in rows {
        let k = row["k"].as_str().unwrap().to_string();
        out.entry(k).or_default().push(row);
    }
    out
}

async fn run_merge_from_join(
    cores: usize,
) -> (BTreeMap<String, Value>, BTreeMap<String, Vec<Value>>, koral::JobReport) {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    produce_json(&client, &input, &join_three_events()).await;
    let dir = tempfile::tempdir().unwrap();
    let report = run_at(&merge_from_join_job(&input, &output), dir.path(), cores, 100)
        .await
        .unwrap();
    if cores == 4 {
        assert_eq!(report.keyed_rows.len(), 4, "{report:?}");
        assert!(report.keyed_rows.values().all(|n| *n > 0), "{report:?}");
        assert!(
            report.keyed_written.values().filter(|n| **n > 0).count() >= 2,
            "{report:?}"
        );
    }
    let table = snapshot_rows(dir.path());
    let stream = by_key(read_all(&client, &output).await);
    (table, stream, report)
}

#[tokio::test]
async fn merge_from_a_joined_result_is_exact_per_key_at_four_cores() {
    let (table_one, stream_one, _) = run_merge_from_join(1).await;
    let (table_four, stream_four, _) = run_merge_from_join(4).await;
    assert_eq!(table_four, table_one, "the target's rows");
    assert_eq!(stream_four, stream_one, "each key's returned rows in order");
}

#[tokio::test]
async fn group_by_into_merge_is_exact_per_key_at_four_cores() {
    // A table of per-key counts merged into a state table.
    let script = |input: &str, output: &str| {
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             CREATE TABLE out (k STRING, action STRING, n BIGINT, total BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE STATE TABLE snap (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k));
             CREATE VIEW cur AS SELECT k, COUNT(*) AS n, SUM(v) AS total FROM events GROUP BY k;
             CREATE VIEW applied AS MERGE INTO snap AS t USING cur AS s ON t.k = s.k
               WHEN MATCHED THEN UPDATE SET n = s.n, total = s.total
               WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (s.k, s.n, s.total)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.action, r.new.n, r.new.total FROM applied r;",
            b = broker()
        )
    };
    let events = join_three_events();
    let run = |_cores: usize| {
        let events = events.clone();
        async move {
            let client = Client::new(&broker());
            let input = topic("events");
            create_topic(&input, 1).await;
            let output = topic("out");
            create_topic(&output, 1).await;
            produce_json(&client, &input, &events).await;
            let dir = tempfile::tempdir().unwrap();
            let report = run_at(&script(&input, &output), dir.path(), _cores, 100).await.unwrap();
            if _cores == 4 {
                assert_eq!(report.keyed_rows.len(), 4, "{report:?}");
                assert!(report.keyed_rows.values().all(|n| *n > 0), "{report:?}");
            }
            (snapshot_rows(dir.path()), by_key(read_all(&client, &output).await))
        }
    };
    let one = run(1).await;
    let four = run(4).await;
    assert_eq!(four.0, one.0, "target rows");
    assert_eq!(four.1, one.1, "returned rows per key");
}

#[tokio::test]
async fn a_typed_three_sided_left_inner_join_with_having_leave_and_reenter_is_exact_at_four_cores() {
    fn key_parts(n: usize) -> (Value, Value, Value) {
        let s = match n % 5 {
            0 => Value::Null,
            1 => Value::String(String::new()),
            2 => Value::String(format!("s{}", n % 7)),
            3 => Value::String(format!("t-{}", n % 3)),
            _ => Value::String("longer-string".to_string()),
        };
        let i = match n % 4 {
            0 => Value::Null,
            1 => Value::from((n % 5) as i64 - 2),
            2 => Value::from(1000 + n as i64),
            _ => Value::from(0),
        };
        let b = match n % 3 {
            0 => Value::Null,
            1 => Value::Bool(true),
            _ => Value::Bool(false),
        };
        (s, i, b)
    }
    let pattern = [5i64, 8, -8, 5, -10, 5, 8];
    let waves: Vec<Vec<Value>> = (0..7)
        .map(|w| {
            (0..60usize)
                .map(|n| {
                    let (s, i, b) = key_parts(n);
                    let v = pattern[(w + n) % pattern.len()];
                    serde_json::json!({"s": s, "i": i, "b": b, "v": v})
                })
                .collect()
        })
        .collect();
    // The model: every key has all three sides when its key has no NULL; SUM(v) crosses
    // 10 repeatedly so the sums side leaves and re-enters the result; every key has a top
    // below 20, so the INNER tops side keeps it.
    fn expected_from(state: &BTreeMap<String, (Value, Value, Value, i64, i64, i64)>) -> BTreeMap<String, Value> {
        state
            .iter()
            .filter_map(|(key, (s, i, b, n, total, top))| {
                if s.is_null() || i.is_null() || b.is_null() {
                    return None;
                }
                let total = (*total < 10).then_some(*total);
                Some((
                    key.clone(),
                    serde_json::json!({"s": s, "i": i, "b": b, "n": n, "total": total, "top": top}),
                ))
            })
            .collect()
    }
    let mut state: BTreeMap<String, (Value, Value, Value, i64, i64, i64)> = BTreeMap::new();
    let mut partials: Vec<BTreeMap<String, Value>> = Vec::new();
    let mut saw_reenter = false;
    let mut previous_above: BTreeMap<String, bool> = BTreeMap::new();
    for wave in &waves {
        for row in wave {
            let (s, i, b) = (row["s"].clone(), row["i"].clone(), row["b"].clone());
            let key = canonical(&serde_json::json!({"s": s, "i": i, "b": b}));
            let entry = state.entry(key).or_insert((s, i, b, 0, 0, i64::MIN));
            entry.3 += 1;
            entry.4 += row["v"].as_i64().unwrap();
            entry.5 = entry.5.max(row["v"].as_i64().unwrap());
        }
        for (key, entry) in &state {
            let above = entry.4 >= 10;
            if previous_above.get(key).copied() == Some(true) && !above {
                saw_reenter = true;
            }
            previous_above.insert(key.clone(), above);
        }
        partials.push(expected_from(&state));
    }
    assert!(saw_reenter, "no key left and re-entered through the sums HAVING");
    let expected = partials.last().expect("waves").clone();
    let script = |input: &str, output: &str| {
        format!(
            "CREATE TABLE events (s STRING, i BIGINT, b BOOLEAN, v BIGINT NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
             CREATE TABLE out (s STRING, i BIGINT, b BOOLEAN, n BIGINT, total BIGINT, top BIGINT,
                 PRIMARY KEY (s, i, b) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE VIEW core AS SELECT s, i, b, COUNT(*) AS n FROM events GROUP BY s, i, b;
             CREATE VIEW sums AS SELECT s, i, b, SUM(v) AS total FROM events GROUP BY s, i, b
               HAVING SUM(v) < 10;
             CREATE VIEW tops AS SELECT s, i, b, MAX(v) AS top FROM events GROUP BY s, i, b
               HAVING MAX(v) < 20;
             INSERT INTO out SELECT c.s, c.i, c.b, c.n, s.total, t.top FROM core c
               LEFT JOIN sums s ON s.s = c.s AND s.i = c.i AND s.b = c.b
               INNER JOIN tops t ON t.s = c.s AND t.i = c.i AND t.b = c.b;",
            b = broker()
        )
    };
    let run = |cores: usize| {
        let waves = waves.clone();
        let partials = partials.clone();
        async move {
            let client = Client::new(&broker());
            let input = topic("events");
            create_topic(&input, 1).await;
            let output = topic("out");
            create_topic(&output, 1).await;
            let dir = tempfile::tempdir().unwrap();
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let mut settings = config_at(dir.path(), cores, 80);
            settings.hook = None;
            let job = koral::plan(&script(&input, &output)).await.unwrap();
            let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
            for (wave, want) in waves.iter().zip(&partials) {
                produce_json(&client, &input, wave).await;
                let started = std::time::Instant::now();
                while keyed_sink(&client, &output).await != *want {
                    assert!(
                        started.elapsed() < Duration::from_secs(30),
                        "joined rows did not reach the next wave"
                    );
                    assert!(!running.is_finished(), "the job ended early");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            // The actual stream history must show a key whose sums side left the LEFT join
            // (total NULL) and came back (a number again).
            let mut totals: BTreeMap<String, Vec<Value>> = BTreeMap::new();
            for row in read_all(&client, &output).await {
                if row["s"].is_null() || row["i"].is_null() || row["b"].is_null() {
                    continue;
                }
                totals.entry(typed_key(&row)).or_default().push(row["total"].clone());
            }
            let saw_reenter = totals.values().any(|seq| {
                let mut phase = 0;
                for value in seq {
                    match (phase, value.is_null()) {
                        (0, false) => phase = 1,
                        (1, true) => phase = 2,
                        (2, false) => return true,
                        _ => {}
                    }
                }
                false
            });
            assert!(
                saw_reenter,
                "the emitted stream never showed a key leave and re-enter the sums side"
            );
            stop.send(true).unwrap();
            let report = tokio::time::timeout(Duration::from_secs(30), running)
                .await
                .expect("stops")
                .unwrap()
                .unwrap();
            if cores == 4 {
                assert_eq!(report.keyed_rows.len(), 4, "{report:?}");
                assert!(report.keyed_rows.values().all(|n| *n > 0), "{report:?}");
            }
            keyed_sink(&client, &output).await
        }
    };
    let four = run(4).await;
    let one = run(1).await;
    assert_eq!(four, expected);
    assert_eq!(four, one);
}

fn typed_events() -> Vec<Value> {
    (0..240usize)
        .map(|n| {
            let s = match n % 5 {
                0 => Value::Null,
                1 => Value::String(String::new()),
                2 => Value::String(format!("s{}", n % 7)),
                3 => Value::String(format!("t-{}", n % 3)),
                _ => Value::String("longer-string".to_string()),
            };
            let i = match n % 4 {
                0 => Value::Null,
                1 => Value::from((n % 5) as i64 - 2),
                2 => Value::from(1000 + n as i64),
                _ => Value::from(0),
            };
            let b = match n % 3 {
                0 => Value::Null,
                1 => Value::Bool(true),
                _ => Value::Bool(false),
            };
            serde_json::json!({"s": s, "i": i, "b": b, "v": (n % 11) as i64 - 5})
        })
        .collect()
}

fn typed_key(row: &Value) -> String {
    canonical(&serde_json::json!({"s": row["s"], "i": row["i"], "b": row["b"]}))
}

fn typed_snapshot(dir: &std::path::Path) -> BTreeMap<String, Value> {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    let store = StateStore::open(dir).unwrap();
    let value = |v: &ScalarValue| match v {
        ScalarValue::Utf8(Some(s)) => Value::String(s.clone()),
        ScalarValue::Utf8(None) => Value::Null,
        ScalarValue::Int64(Some(n)) => serde_json::json!(n),
        ScalarValue::Int64(None) => Value::Null,
        ScalarValue::Boolean(Some(b)) => Value::Bool(*b),
        ScalarValue::Boolean(None) => Value::Null,
        other => panic!("not a typed state value: {other:?}"),
    };
    store
        .scan("snap")
        .unwrap()
        .into_iter()
        .map(|(_, row)| {
            let v = koral::state::decode(
                &row,
                &[
                    DataType::Utf8,
                    DataType::Int64,
                    DataType::Boolean,
                    DataType::Int64,
                    DataType::Int64,
                ],
            )
            .unwrap();
            let (s, i, b) = (value(&v[0]), value(&v[1]), value(&v[2]));
            let key_value = serde_json::json!({"s": s, "i": i, "b": b});
            (
                canonical(&key_value),
                serde_json::json!({"s": s, "i": i, "b": b, "n": value(&v[3]), "total": value(&v[4])}),
            )
        })
        .collect()
}

fn typed_by_key(rows: Vec<Value>) -> BTreeMap<String, Vec<Value>> {
    let mut out: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for row in rows {
        out.entry(typed_key(&row)).or_default().push(row);
    }
    out
}

#[tokio::test]
async fn group_by_into_merge_with_null_and_typed_keys_is_exact_at_four_cores() {
    let script = |input: &str, output: &str| {
        format!(
            "CREATE TABLE events (s STRING, i BIGINT, b BOOLEAN, v BIGINT NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             CREATE TABLE out (s STRING, i BIGINT, b BOOLEAN, action STRING, n BIGINT, total BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE STATE TABLE snap (s STRING, i BIGINT, b BOOLEAN, n BIGINT, total BIGINT,
                 PRIMARY KEY (s, i, b));
             CREATE VIEW cur AS SELECT s, i, b, COUNT(*) AS n, SUM(v) AS total
               FROM events GROUP BY s, i, b;
             CREATE VIEW applied AS MERGE INTO snap AS t USING cur AS s
               ON t.s = s.s AND t.i = s.i AND t.b = s.b
               WHEN MATCHED THEN UPDATE SET n = s.n, total = s.total
               WHEN NOT MATCHED AND s.s IS NOT NULL AND s.i IS NOT NULL AND s.b IS NOT NULL
                 THEN INSERT (s, i, b, n, total) VALUES (s.s, s.i, s.b, s.n, s.total)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.s, r.source.i, r.source.b, r.action, r.new.n, r.new.total
               FROM applied r;",
            b = broker()
        )
    };
    let events = typed_events();
    let run = |cores: usize| {
        let events = events.clone();
        async move {
            let client = Client::new(&broker());
            let input = topic("events");
            create_topic(&input, 1).await;
            let output = topic("out");
            create_topic(&output, 1).await;
            produce_json(&client, &input, &events).await;
            let dir = tempfile::tempdir().unwrap();
            let report = run_at(&script(&input, &output), dir.path(), cores, 100).await.unwrap();
            if cores == 4 {
                assert_eq!(report.keyed_rows.len(), 4, "{report:?}");
                assert!(report.keyed_rows.values().all(|n| *n > 0), "{report:?}");
            }
            (
                typed_snapshot(dir.path()),
                typed_by_key(read_all(&client, &output).await),
            )
        }
    };
    let one = run(1).await;
    let four = run(4).await;
    assert!(!one.0.is_empty());
    assert_eq!(four.0, one.0, "target rows per typed key");
    assert_eq!(four.1, one.1, "returned rows per typed key, in order");
}

#[tokio::test]
async fn merge_from_a_typed_joined_result_is_exact_at_four_cores() {
    let script = |input: &str, output: &str| {
        format!(
            "CREATE TABLE events (s STRING, i BIGINT, b BOOLEAN, v BIGINT NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             CREATE TABLE out (s STRING, i BIGINT, b BOOLEAN, action STRING, n BIGINT, total BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE STATE TABLE snap (s STRING, i BIGINT, b BOOLEAN, n BIGINT, total BIGINT,
                 PRIMARY KEY (s, i, b));
             CREATE VIEW core AS SELECT s, i, b, COUNT(*) AS n FROM events GROUP BY s, i, b
               HAVING COUNT(*) < 10;
             CREATE VIEW sums AS SELECT s, i, b, SUM(v) AS total FROM events GROUP BY s, i, b
               HAVING SUM(v) < 50;
             CREATE VIEW joined AS SELECT c.s, c.i, c.b, c.n, s.total FROM core c
               LEFT JOIN sums s ON s.s = c.s AND s.i = c.i AND s.b = c.b;
             CREATE VIEW applied AS MERGE INTO snap AS t USING joined AS s
               ON t.s = s.s AND t.i = s.i AND t.b = s.b
               WHEN MATCHED THEN UPDATE SET n = s.n, total = s.total
               WHEN NOT MATCHED AND s.s IS NOT NULL AND s.i IS NOT NULL AND s.b IS NOT NULL
                 THEN INSERT (s, i, b, n, total) VALUES (s.s, s.i, s.b, s.n, s.total)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.s, r.source.i, r.source.b, r.action, r.new.n, r.new.total
               FROM applied r;",
            b = broker()
        )
    };
    let events = typed_events();
    let run = |cores: usize| {
        let events = events.clone();
        async move {
            let client = Client::new(&broker());
            let input = topic("events");
            create_topic(&input, 1).await;
            let output = topic("out");
            create_topic(&output, 1).await;
            produce_json(&client, &input, &events).await;
            let dir = tempfile::tempdir().unwrap();
            let report = run_at(&script(&input, &output), dir.path(), cores, 100).await.unwrap();
            if cores == 4 {
                assert_eq!(report.keyed_rows.len(), 4, "{report:?}");
                assert!(report.keyed_rows.values().all(|n| *n > 0), "{report:?}");
            }
            (
                typed_snapshot(dir.path()),
                typed_by_key(read_all(&client, &output).await),
            )
        }
    };
    let one = run(1).await;
    let four = run(4).await;
    assert!(!one.0.is_empty());
    assert_eq!(four.0, one.0, "target rows per typed key");
    assert_eq!(four.1, one.1, "returned rows per typed key, in order");
}

#[tokio::test]
async fn a_stream_sink_fed_by_a_keyed_stage_receives_rows_from_several_sink_instances() {
    // The MERGE of the joined result returns a stream; its join stage runs at four
    // instances, each handing its rows to its own sink instance.
    let (_, stream, report) = run_merge_from_join(4).await;
    assert!(
        report.keyed_written.values().filter(|n| **n > 0).count() >= 2,
        "the stream sink did not receive rows from several instances: {:?}",
        report.keyed_written
    );
    let (_, one, _) = run_merge_from_join(1).await;
    assert!(!stream.is_empty());
    // Each instance's rows are in order: a key's returned rows match one core's sequence.
    assert_eq!(stream, one);
}

async fn run_half_changes(cores: usize) -> (BTreeMap<String, Value>, koral::JobReport) {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
         CREATE TABLE out (c BIGINT, n BIGINT, PRIMARY KEY (c) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW per AS SELECT k, COUNT(*) AS c FROM events GROUP BY k;
         INSERT INTO out SELECT c, COUNT(*) FROM per GROUP BY c;",
        b = broker()
    );
    let dir = tempfile::tempdir().unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let mut settings = config_at(dir.path(), cores, 50);
    settings.hook = None;
    let job = koral::plan(&script).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    let mut counts = [0i64; 12];
    for w in 0..8i64 {
        let wave: Vec<Value> = (0..12i64)
            .filter(|i| w % 3 != 1 || i % 2 == 0)
            .map(|i| {
                counts[i as usize] += 1;
                serde_json::json!({"k": format!("k{i}"), "v": w})
            })
            .collect();
        produce_json(&client, &input, &wave).await;
        // A key moves from one count to another only when its waves are read apart, so
        // the next wave waits for this one's rows.
        let mut frequencies: BTreeMap<i64, i64> = BTreeMap::new();
        for n in counts {
            *frequencies.entry(n).or_default() += 1;
        }
        let expected: BTreeMap<String, Value> = frequencies
            .into_iter()
            .map(|(c, n)| (format!("{{\"c\":{c}}}"), serde_json::json!({"c": c, "n": n})))
            .collect();
        let started = std::time::Instant::now();
        while keyed_sink(&client, &output).await != expected {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "wave {w}: rows did not settle"
            );
            assert!(!running.is_finished(), "the job ended early");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    stop.send(true).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("stops")
        .unwrap()
        .unwrap();
    (keyed_sink(&client, &output).await, report)
}

#[tokio::test]
async fn group_by_over_changes_through_half_changes_is_exact_at_four_cores() {
    let (four, report) = run_half_changes(4).await;
    assert!(report.half_changes > 0, "{report:?}");
    let (one, _) = run_half_changes(1).await;
    assert_eq!(four, one);
}

static COMMITS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn count_commits(point: &str) -> anyhow::Result<()> {
    if point == "committed" {
        COMMITS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    Ok(())
}

#[tokio::test]
async fn group_cache_100_with_thousands_of_keys_at_four_cores_gives_the_same_rows() {
    const CACHE: usize = 100;
    const CHUNKS: usize = 5;
    let mut events: Vec<Value> = Vec::new();
    let mut buckets: [Vec<Value>; 4] = Default::default();
    for i in 0..1200usize {
        let u = format!("u{i}");
        let row = serde_json::json!({"u": u, "v": 1, "ts": crate::kafka::iso(D0 + HOUR)});
        let group = koral::keygroup::key_group(&[datafusion::common::ScalarValue::Utf8(Some(u.clone()))]).unwrap();
        buckets[koral::keygroup::owner(group, 4)].push(row.clone());
        events.push(row);
    }
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("totals");
    create_topic(&output, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let job = koral::plan(&calendar_job(&input, &output, false)).await.unwrap();
    let mut settings = config_at(dir.path(), 4, 3_600_000);
    settings.group_cache = CACHE;
    settings.chunk_keys = CHUNKS;
    settings.hook = Some(count_commits);
    COMMITS.store(0, std::sync::atomic::Ordering::SeqCst);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    let share = CACHE / 4;
    const WAVE_KEYS: usize = 25;
    let mut produced = 0i64;
    let mut wave = 0usize;
    loop {
        let from = wave * WAVE_KEYS;
        let batch: Vec<Value> = buckets
            .iter()
            .flat_map(|bucket| {
                bucket
                    .get(from..(from + WAVE_KEYS).min(bucket.len()))
                    .into_iter()
                    .flatten()
            })
            .cloned()
            .collect();
        if batch.is_empty() {
            break;
        }
        let commits = COMMITS.load(std::sync::atomic::Ordering::SeqCst);
        produced += batch.len() as i64;
        produce_json(&client, &input, &batch).await;
        let started = std::time::Instant::now();
        loop {
            let written = client.resolve_offset(&output, 0, StartOffset::Latest).await.unwrap();
            let over = (wave + 1) * WAVE_KEYS > share;
            let committed = !over || COMMITS.load(std::sync::atomic::Ordering::SeqCst) > commits;
            if written >= produced && committed {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "wave {wave} did not settle"
            );
            assert!(!running.is_finished(), "the job ended early");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        wave += 1;
    }
    produce_json(
        &client,
        &input,
        &[serde_json::json!({"u": "tick", "v": 0, "ts": crate::kafka::iso(D0 + 24 * HOUR + 3 * HOUR)})],
    )
    .await;
    let started = std::time::Instant::now();
    loop {
        let got = keyed_sink(&client, &output).await;
        if got.len() == 1200 && got.values().all(|row| row["n"] == 0) {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "calendar rows did not settle"
        );
        assert!(!running.is_finished(), "the job ended early");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.send(true).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(60), running)
        .await
        .expect("stops")
        .unwrap()
        .unwrap();
    assert_eq!(report.keyed_rows.len(), 4, "{report:?}");
    assert!(report.keyed_rows.values().all(|n| *n > 0), "{report:?}");
    assert!(
        report.most_groups_in_memory <= share + CHUNKS.max(WAVE_KEYS),
        "an instance held {} groups, over the shared cache of {CACHE} ({share} per instance plus one batch or chunk)",
        report.most_groups_in_memory
    );
    let four = keyed_sink(&client, &output).await;

    let (one_input, one_output) = (topic("events"), topic("totals"));
    create_topic(&one_input, 1).await;
    create_topic(&one_output, 1).await;
    let mut all = events;
    all.push(serde_json::json!({"u": "tick", "v": 0, "ts": crate::kafka::iso(D0 + 24 * HOUR + 3 * HOUR)}));
    produce_json(&client, &one_input, &all).await;
    let one_dir = tempfile::tempdir().unwrap();
    let one_job = koral::plan(&calendar_job(&one_input, &one_output, true)).await.unwrap();
    let mut one_settings = config_at(one_dir.path(), 1, 3_600_000);
    one_settings.group_cache = CACHE;
    one_settings.chunk_keys = CHUNKS;
    one_settings.hook = None;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    tokio::time::timeout(Duration::from_secs(60), koral::run(one_job, &one_settings, stopped))
        .await
        .expect("finishes")
        .unwrap();
    assert_eq!(four, keyed_sink(&client, &one_output).await);
}

#[tokio::test]
async fn keyed_to_keyed_half_change_edge_does_not_deadlock_at_eight_cores() {
    let client = Client::new(&broker());
    // Most of the keys hash to one of stage 1's eight instances, so that instance carries
    // most of the half-changes to the next stage.
    let mut chosen = Vec::new();
    let mut other = Vec::new();
    for i in 0..4000 {
        let k = format!("key-{i}");
        let group = koral::keygroup::key_group(&[datafusion::common::ScalarValue::Utf8(Some(k.clone()))]).unwrap();
        if koral::keygroup::owner(group, 8) == 0 {
            chosen.push(k);
        } else {
            other.push(k);
        }
    }
    chosen.truncate(80);
    other.truncate(20);
    let keys: Vec<String> = chosen.into_iter().chain(other).collect();
    let script_of = |input: &str, output: &str| {
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
             CREATE TABLE out (c BIGINT, n BIGINT, PRIMARY KEY (c) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE VIEW per AS SELECT k, COUNT(*) AS c FROM events GROUP BY k;
             INSERT INTO out SELECT c, COUNT(*) FROM per GROUP BY c;",
            b = broker()
        )
    };
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config_at(dir.path(), 8, 5);
    settings.channel_capacity = 1;
    settings.chunk_keys = 50;
    settings.group_cache = 100;
    settings.hook = None;
    let job = koral::plan(&script_of(&input, &output)).await.unwrap();
    let (stop, stopped_run) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped_run).await });
    let mut counts: BTreeMap<String, i64> = BTreeMap::new();
    let mut all = Vec::new();
    for w in 0..80i64 {
        let wave: Vec<Value> = keys
            .iter()
            .enumerate()
            .filter(|(i, _)| !(w as usize + i * 7).is_multiple_of(5))
            .map(|(_, k)| {
                *counts.entry(k.clone()).or_default() += 1;
                serde_json::json!({"k": k, "v": w})
            })
            .collect();
        if w % 4 == 0 {
            all.extend(wave.clone());
            produce_json(&client, &input, &wave).await;
            tokio::time::sleep(Duration::from_millis(8)).await;
        } else {
            all.extend(wave.clone());
            produce_json(&client, &input, &wave).await;
        }
    }
    let mut frequencies: BTreeMap<i64, i64> = BTreeMap::new();
    for c in counts.values() {
        *frequencies.entry(*c).or_default() += 1;
    }
    let expected: BTreeMap<String, Value> = frequencies
        .into_iter()
        .map(|(c, n)| (format!("{{\"c\":{c}}}"), serde_json::json!({"c": c, "n": n})))
        .collect();
    let started = std::time::Instant::now();
    while keyed_sink(&client, &output).await != expected {
        assert!(started.elapsed() < Duration::from_secs(30), "rows did not settle");
        assert!(!running.is_finished(), "job ended early");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.send(true).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("stops")
        .unwrap()
        .unwrap();
    assert!(report.checkpoints > 1, "{report:?}");
    // The same final rows as one core over the same input.
    let (one_input, one_output) = (topic("events"), topic("out"));
    create_topic(&one_input, 1).await;
    create_topic(&one_output, 1).await;
    let bounded = |input: &str, output: &str| {
        script_of(input, output).replace(
            "'scan.startup.mode' = 'earliest-offset'",
            "'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset'",
        )
    };
    let one_script = bounded(&one_input, &one_output);
    for chunk in all.chunks(2000) {
        produce_json(&client, &one_input, chunk).await;
    }
    let one = tempfile::tempdir().unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let one_settings = config_at(one.path(), 1, 5);
    let one_job = koral::plan(&one_script).await.unwrap();
    tokio::time::timeout(Duration::from_secs(60), koral::run(one_job, &one_settings, stopped))
        .await
        .expect("finishes")
        .unwrap();
    assert_eq!(
        keyed_sink(&client, &output).await,
        keyed_sink(&client, &one_output).await
    );
}

static BLOCK_BATCH: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static PAUSED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static RELEASE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Stop at the first batch a source takes, after re-emit and before any input is
/// processed, until the test releases it.
fn pause_before_input(point: &str) -> anyhow::Result<()> {
    if point == "batch" && BLOCK_BATCH.swap(false, std::sync::atomic::Ordering::SeqCst) {
        PAUSED.store(true, std::sync::atomic::Ordering::SeqCst);
        while !RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(2));
        }
        RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    }
    Ok(())
}

fn kill_job_script(input: &str, output: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TABLE out (k STRING, action STRING, n BIGINT, total BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE snap (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k));
         CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
         CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events GROUP BY k;
         CREATE VIEW joined AS SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k;
         CREATE VIEW applied AS MERGE INTO snap AS t USING joined AS s ON t.k = s.k
           WHEN MATCHED THEN UPDATE SET n = s.n, total = s.total
           WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (s.k, s.n, s.total)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.source.k, r.action, r.new.n, r.new.total FROM applied r;",
        b = broker()
    )
}

fn kill_wave(w: i64) -> Vec<Value> {
    (0..20)
        .map(|k| serde_json::json!({"k": format!("k{k}"), "v": w}))
        .collect()
}

fn target_model(waves: i64) -> BTreeMap<String, Value> {
    (0..20)
        .map(|k| {
            (
                format!("k{k}"),
                serde_json::json!({"k": format!("k{k}"), "n": waves, "total": (waves * (waves + 1)) / 2}),
            )
        })
        .collect()
}

async fn last_stream(client: &Client, output: &str) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    for row in read_all(client, output).await {
        out.insert(row["k"].as_str().unwrap().to_string(), row);
    }
    out
}

async fn wait_target(client: &Client, output: &str, want: &BTreeMap<String, Value>) {
    let started = std::time::Instant::now();
    loop {
        let last = last_stream(client, output).await;
        if want.iter().all(|(k, row)| {
            last.get(k)
                .is_some_and(|got| got["n"] == row["n"] && got["total"] == row["total"])
        }) {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "{output}: rows {last:?}, want {want:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

const KILL_CHILD_DIR: &str = "KORAL_KEYED_KILL_DIR";
const KILL_CHILD_INPUT: &str = "KORAL_KEYED_KILL_INPUT";
const KILL_CHILD_OUTPUT: &str = "KORAL_KEYED_KILL_OUTPUT";
const KILL_CHILD_CORES: &str = "KORAL_KEYED_KILL_CORES";

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_test_with_split_group_by_and_merge_from_join_alternates_four_and_two() {
    if let Ok(dir) = std::env::var(KILL_CHILD_DIR) {
        let input = std::env::var(KILL_CHILD_INPUT).unwrap();
        let output = std::env::var(KILL_CHILD_OUTPUT).unwrap();
        let cores: usize = std::env::var(KILL_CHILD_CORES).unwrap().parse().unwrap();
        let script = kill_job_script(&input, &output, false);
        let job = koral::plan(&script).await.unwrap();
        let settings = config_at(std::path::Path::new(&dir), cores, 3_600_000);
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        koral::run(job, &settings, stopped).await.unwrap();
        return;
    }
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let output = topic("out");
    create_topic(&output, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let script = kill_job_script(&input, &output, false);
    let child = |cores: usize| {
        Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "keyed::a_kill_test_with_split_group_by_and_merge_from_join_alternates_four_and_two",
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(KILL_CHILD_DIR, dir.path())
            .env(KILL_CHILD_INPUT, &input)
            .env(KILL_CHILD_OUTPUT, &output)
            .env(KILL_CHILD_CORES, cores.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn the job's process")
    };

    let start = |cores: usize, interval_ms: u64, hook: Option<fn(&str) -> anyhow::Result<()>>| {
        let script = script.clone();
        let dir = dir.path().to_path_buf();
        async move {
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let job = koral::plan(&script).await.unwrap();
            let mut settings = config_at(&dir, cores, interval_ms);
            settings.hook = hook;
            let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
            (stop, running)
        }
    };

    // Wave 0, cleanly checkpointed at four cores.
    produce_json(&client, &input, &kill_wave(1)).await;
    let (stop, running) = start(4, 50, None).await;
    wait_target(&client, &output, &target_model(1)).await;
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();

    // Wave 1 written at four cores, then the job is killed (SIGKILL) without checkpointing:
    // its keys are logged and the checkpoint still holds wave 0.
    produce_json(&client, &input, &kill_wave(2)).await;
    let mut running_child = child(4);
    wait_target(&client, &output, &target_model(2)).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    running_child.kill().expect("kill the job's process");
    running_child.wait().expect("wait for the killed process");
    let checkpoint = snapshot_rows(dir.path());
    assert_eq!(checkpoint, target_model(1), "the checkpoint holds wave 0");
    assert_eq!(
        StateStore::open(dir.path()).unwrap().written("0.0").unwrap().len(),
        20,
        "wave 1's keys were logged"
    );

    // Restart at two cores: before input is read, each logged key's row is the
    // checkpoint's. Then let the replay finish and stop cleanly at two cores.
    BLOCK_BATCH.store(true, std::sync::atomic::Ordering::SeqCst);
    PAUSED.store(false, std::sync::atomic::Ordering::SeqCst);
    RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    let (stop, running) = start(2, 3_600_000, Some(pause_before_input)).await;
    let started = std::time::Instant::now();
    while !PAUSED.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the restart never paused before input"
        );
        assert!(!running.is_finished(), "the restart ended early");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let replayed = last_stream(&client, &output).await;
    for (k, row) in &checkpoint {
        let got = &replayed[k];
        assert_eq!(got["n"], row["n"], "{k}: re-emitted before input was read");
        assert_eq!(got["total"], row["total"], "{k}: re-emitted before input was read");
    }
    RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
    wait_target(&client, &output, &target_model(2)).await;
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();
    assert_eq!(snapshot_rows(dir.path()), target_model(2));
    let correct = StateStore::open(dir.path()).unwrap();
    assert_eq!(
        u64::from_le_bytes(correct.meta("koral/parallelism").unwrap().unwrap().try_into().unwrap()),
        2
    );
    drop(correct);

    // Wave 2 written at two cores, then killed without checkpointing; restart at four.
    produce_json(&client, &input, &kill_wave(3)).await;
    let mut running_child = child(2);
    wait_target(&client, &output, &target_model(3)).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    running_child.kill().expect("kill the job's process");
    running_child.wait().expect("wait for the killed process");
    let checkpoint = snapshot_rows(dir.path());
    assert_eq!(checkpoint, target_model(2), "the checkpoint holds wave 1");
    BLOCK_BATCH.store(true, std::sync::atomic::Ordering::SeqCst);
    PAUSED.store(false, std::sync::atomic::Ordering::SeqCst);
    let (stop, running) = start(4, 100, Some(pause_before_input)).await;
    let started = std::time::Instant::now();
    while !PAUSED.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the restart never paused before input"
        );
        assert!(!running.is_finished(), "the restart ended early");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let replayed = last_stream(&client, &output).await;
    for (k, row) in &checkpoint {
        let got = &replayed[k];
        assert_eq!(got["n"], row["n"], "{k}: re-emitted before input was read");
        assert_eq!(got["total"], row["total"], "{k}: re-emitted before input was read");
    }
    RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
    wait_target(&client, &output, &target_model(3)).await;
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();
    assert_eq!(snapshot_rows(dir.path()), target_model(3));
    let final_store = StateStore::open(dir.path()).unwrap();
    assert_eq!(
        u64::from_le_bytes(
            final_store
                .meta("koral/parallelism")
                .unwrap()
                .unwrap()
                .try_into()
                .unwrap()
        ),
        4
    );
    drop(final_store);

    // An uninterrupted run at one core over the same waves.
    let (one_input, one_output) = (topic("events"), topic("out"));
    create_topic(&one_input, 1).await;
    create_topic(&one_output, 1).await;
    let mut all = kill_wave(1);
    all.extend(kill_wave(2));
    all.extend(kill_wave(3));
    produce_json(&client, &one_input, &all).await;
    let one = tempfile::tempdir().unwrap();
    let one_script = kill_job_script(&one_input, &one_output, true);
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&one_script).await.unwrap();
    let settings = config_at(one.path(), 1, 100);
    tokio::time::timeout(Duration::from_secs(60), koral::run(job, &settings, stopped))
        .await
        .expect("finishes")
        .unwrap();
    assert_eq!(snapshot_rows(one.path()), snapshot_rows(dir.path()));
    // The action differs by history (each wave updated a row that the one-batch run
    // inserted once); the final row values are the same.
    let values = |mut rows: BTreeMap<String, Value>| {
        rows.retain(|_, row| {
            row.as_object_mut().unwrap().remove("action");
            true
        });
        rows
    };
    assert_eq!(
        values(last_stream(&client, &output).await),
        values(last_stream(&client, &one_output).await)
    );
}

/// A session close and a core leave in the same watermark step follow the documented
/// saved-row guarantee: keys that stay in the joined result are exact, and a key that
/// leaves it at that event time keeps one of the outcomes its simultaneous changes allow
/// (the row before the rollover, or the closed session's average).
#[tokio::test]
async fn a_session_close_and_a_core_leave_follow_the_documented_saved_row_guarantee() {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    fn decode_snap(dir: &std::path::Path) -> BTreeMap<String, (i64, Option<f64>)> {
        let store = StateStore::open(dir).unwrap();
        let int = |v: &ScalarValue| match v {
            ScalarValue::Int64(Some(n)) => *n,
            other => panic!("unexpected n: {other:?}"),
        };
        let float = |v: &ScalarValue| match v {
            ScalarValue::Float64(v) => *v,
            other => panic!("unexpected avg: {other:?}"),
        };
        store
            .scan("snap")
            .unwrap()
            .into_iter()
            .map(|(_, row)| {
                let v = koral::state::decode(
                    &row,
                    &[DataType::Utf8, DataType::Utf8, DataType::Int64, DataType::Float64],
                )
                .unwrap();
                (format!("{}|{}", v[0], v[1]), (int(&v[2]), float(&v[3])))
            })
            .collect()
    }
    let script = |input: &str, out: &str| {
        format!(
            "CREATE TABLE events (t STRING NOT NULL, u STRING NOT NULL, session_id STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '1' SECOND)
               WITH ('connector'='kafka','topic'='{input}','format'='json','properties.bootstrap.servers'='{b}','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset');
             CREATE TABLE out (t STRING, u STRING, n BIGINT, avg_n DOUBLE, PRIMARY KEY (t,u) NOT ENFORCED)
               WITH ('connector'='kafka','topic'='{out}','format'='json','properties.bootstrap.servers'='{b}');
             CREATE STATE TABLE snap (t STRING, u STRING, n BIGINT, avg_n DOUBLE, PRIMARY KEY (t,u));
             CREATE VIEW core AS SELECT t, u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
               FROM events WHERE u <> 'tick' GROUP BY t, u
               HAVING COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) > 0;
             CREATE VIEW closed AS SELECT t, session_id, SESSION(INTERVAL '30' MINUTE) AS w,
                 FIRST_VALUE(u ORDER BY ts) AS u, COUNT(*) AS n
               FROM events WHERE u <> 'tick' GROUP BY t, session_id, w;
             CREATE VIEW sess AS SELECT t, u, AVG(CAST(n AS DOUBLE)) AS avg_n FROM closed GROUP BY t, u;
             CREATE VIEW joined AS SELECT c.t, c.u, c.n, s.avg_n FROM core c LEFT JOIN sess s ON c.t = s.t AND c.u = s.u;
             CREATE VIEW applied AS MERGE INTO snap AS target USING joined AS source
               ON target.t = source.t AND target.u = source.u
               WHEN MATCHED THEN UPDATE SET n = source.n, avg_n = source.avg_n
               WHEN NOT MATCHED AND source.t IS NOT NULL AND source.u IS NOT NULL
                 THEN INSERT (t, u, n, avg_n) VALUES (source.t, source.u, source.n, source.avg_n)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.t, r.source.u, r.new.n, r.new.avg_n FROM applied r;",
            b = broker()
        )
    };
    const D0: i64 = 1_796_860_800_000;
    const HOUR: i64 = 3_600_000;
    const DAY: i64 = 86_400_000;
    let mut rows = Vec::new();
    for u in 0..10 {
        rows.push(serde_json::json!({
            "t": "t1", "u": format!("u{u}"), "session_id": format!("s{u}"),
            "ts": crate::kafka::iso(D0 + HOUR + u * 60_000)
        }));
    }
    // Keys u5..u9 have two events on day 2, so they stay in `core` through the rollover:
    // their exact final row is (n=2, avg_n = (1 + 2) / 2 = 1.5).
    for u in 5..10 {
        for n in 0..2 {
            rows.push(serde_json::json!({
                "t": "t1", "u": format!("u{u}"), "session_id": format!("s{u}"),
                "ts": crate::kafka::iso(D0 + DAY + HOUR + n * 5 * 60_000)
            }));
        }
    }
    rows.push(serde_json::json!({"t": "tick", "u": "tick", "session_id": "tick", "ts": crate::kafka::iso(D0 + DAY + 2 * HOUR)}));
    for cores in [1usize, 4] {
        let client = Client::new(&broker());
        let input = topic("events");
        create_topic(&input, 1).await;
        let out = topic("out");
        create_topic(&out, 1).await;
        produce_json(&client, &input, &rows).await;
        let dir = tempfile::tempdir().unwrap();
        run_at(&script(&input, &out), dir.path(), cores, 100).await.unwrap();
        let snap = decode_snap(dir.path());
        let leaving = (0..5).map(|u| format!("t1|u{u}"));
        let staying = (5..10).map(|u| format!("t1|u{u}"));
        let mut keys = 0;
        for key in leaving {
            let got = snap
                .get(&key)
                .unwrap_or_else(|| panic!("cores {cores}: leaving key {key} has no saved row"));
            assert!(
                *got == (1, None) || *got == (1, Some(1.0)),
                "cores {cores}: leaving key {key} saved {got:?}, not one of the documented outcomes (1, NULL) or (1, 1.0)"
            );
            keys += 1;
        }
        for key in staying {
            assert_eq!(
                snap.get(&key),
                Some(&(2, Some(1.5))),
                "cores {cores}: staying key {key} is exact"
            );
            keys += 1;
        }
        assert_eq!(snap.len(), keys, "cores {cores}: one saved row per key");
    }
}

/// Wait until `out` holds the joined row (`n`, `top`) of every page in `pages`.
async fn wait_for_joined_rows(client: &Client, out: &str, pages: &[&String], n: i64, top: i64) {
    let started = Instant::now();
    loop {
        let written: std::collections::BTreeSet<String> = read_all(client, out)
            .await
            .iter()
            .filter(|row| row["n"] == n && row["top"] == top)
            .map(|row| row["k"].as_str().unwrap().to_string())
            .collect();
        let missing = pages
            .iter()
            .filter(|page| !written.contains(&page.to_lowercase()))
            .count();
        if missing == 0 {
            return;
        }
        assert!(
            started.elapsed() < KEYED_TEST_HANG_GUARD,
            "hang guard: {missing} of {} keys have no joined row ({n}, {top}) in the output",
            pages.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

static INTERIOR_PROBE_ROWS_READ: AtomicU64 = AtomicU64::new(0);

fn note_interior_probe_rows_read(point: &str) -> anyhow::Result<()> {
    if let Some(rows) = point.strip_prefix("rows-read:") {
        INTERIOR_PROBE_ROWS_READ.store(rows.parse()?, Ordering::SeqCst);
    }
    Ok(())
}

/// A join side's interior GROUP BY whose key does not contain the join key follows the
/// documented saved-row guarantee: keys that stay in the joined result are exact, and a
/// key that leaves it while the other side changes in the same batch keeps one of the
/// documented outcomes (the row before the batch, or its `n` from before mixed with its
/// updated `top`).
#[tokio::test(flavor = "multi_thread")]
async fn an_interior_key_not_containing_the_join_key_follows_the_documented_saved_row_guarantee() {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    fn decode_snap(dir: &std::path::Path) -> BTreeMap<String, (i64, i64)> {
        let store = StateStore::open(dir).unwrap();
        let int = |v: &ScalarValue| match v {
            ScalarValue::Int64(Some(n)) => *n,
            ScalarValue::Int64(None) => 0,
            other => panic!("unexpected value: {other:?}"),
        };
        store
            .scan("snap")
            .unwrap()
            .into_iter()
            .map(|(_, row)| {
                let v = koral::state::decode(&row, &[DataType::Utf8, DataType::Int64, DataType::Int64]).unwrap();
                (v[0].to_string(), (int(&v[1]), int(&v[2])))
            })
            .collect()
    }
    let script = |input: &str, out: &str| {
        format!(
            "CREATE TABLE events (page STRING NOT NULL)
               WITH ('connector'='kafka','topic'='{input}','format'='json','properties.bootstrap.servers'='{b}','scan.startup.mode'='earliest-offset');
             CREATE TABLE out (k STRING, n BIGINT, top BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector'='kafka','topic'='{out}','format'='json','properties.bootstrap.servers'='{b}');
             CREATE STATE TABLE snap (k STRING, n BIGINT, top BIGINT, PRIMARY KEY (k));
             CREATE VIEW core AS SELECT LOWER(page) AS k, COUNT(*) AS n FROM events GROUP BY LOWER(page) HAVING COUNT(*) < 3;
             CREATE VIEW page_counts AS SELECT page, COUNT(*) AS c FROM events GROUP BY page;
             CREATE VIEW top_pages AS SELECT LOWER(page) AS k, MAX(c) AS top FROM page_counts GROUP BY LOWER(page);
             CREATE VIEW joined AS SELECT c.k, c.n, t.top FROM core c LEFT JOIN top_pages t ON c.k = t.k;
             CREATE VIEW applied AS MERGE INTO snap AS target USING joined AS source ON target.k = source.k
               WHEN MATCHED THEN UPDATE SET n = source.n, top = source.top
               WHEN NOT MATCHED AND source.k IS NOT NULL THEN INSERT (k, n, top) VALUES (source.k, source.n, source.top)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.source.n, r.source.top FROM applied r;",
            b = broker()
        )
    };
    for cores in [1usize, 4] {
        let client = Client::new(&broker());
        let input = topic("events");
        create_topic(&input, 1).await;
        let out = topic("out");
        create_topic(&out, 1).await;
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config_at(dir.path(), cores, 50);
        settings.group_cache = 0;
        settings.hook = Some(note_interior_probe_rows_read);
        INTERIOR_PROBE_ROWS_READ.store(0, Ordering::SeqCst);
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let job = koral::plan(&script(&input, &out)).await.unwrap();
        let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
        let leaving: Vec<String> = (0..200).map(|i| format!("/P{i}")).collect();
        let stay_once: Vec<String> = (0..4).map(|i| format!("/O{i}")).collect();
        let stay_twice: Vec<String> = (0..4).map(|i| format!("/T{i}")).collect();
        let mut produced = 0u64;
        for wave in 0..3 {
            let pages: Vec<&String> = leaving
                .iter()
                .chain(stay_once.iter().filter(|_| wave == 0))
                .chain(stay_twice.iter().filter(|_| wave < 2))
                .collect();
            let values: Vec<Value> = pages.iter().map(|p| serde_json::json!({"page": p})).collect();
            produce_json(&client, &input, &values).await;
            produced += values.len() as u64;
            let started = Instant::now();
            while INTERIOR_PROBE_ROWS_READ.load(Ordering::SeqCst) < produced {
                if started.elapsed() >= KEYED_TEST_HANG_GUARD {
                    panic!(
                        "hang guard: the job read {} of {produced} produced rows",
                        INTERIOR_PROBE_ROWS_READ.load(Ordering::SeqCst)
                    );
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // Having read a wave is not having joined it: the max side has one stage more
            // than the count side, so the next wave waits for this one's joined rows. In
            // the last wave the leaving keys have left, so there is no row to wait for.
            match wave {
                0 => {
                    let every: Vec<&String> = leaving.iter().chain(&stay_once).chain(&stay_twice).collect();
                    wait_for_joined_rows(&client, &out, &every, 1, 1).await;
                }
                1 => {
                    let changed: Vec<&String> = leaving.iter().chain(&stay_twice).collect();
                    wait_for_joined_rows(&client, &out, &changed, 2, 2).await;
                }
                _ => {}
            }
        }
        stop.send(true).unwrap();
        tokio::time::timeout(KEYED_TEST_HANG_GUARD, running)
            .await
            .expect("hang guard: the job stops")
            .unwrap()
            .unwrap();
        let snap = decode_snap(dir.path());
        let mut keys = 0;
        for page in &leaving {
            let key = page.to_lowercase();
            let got = snap
                .get(&key)
                .unwrap_or_else(|| panic!("cores {cores}: leaving key {key} has no saved row"));
            assert!(
                *got == (2, 2) || *got == (2, 3),
                "cores {cores}: leaving key {key} saved {got:?}, not one of the documented outcomes (2, 2) or (2, 3)"
            );
            keys += 1;
        }
        for page in &stay_once {
            let key = page.to_lowercase();
            assert_eq!(
                snap.get(&key),
                Some(&(1, 1)),
                "cores {cores}: staying key {key} is exact"
            );
            keys += 1;
        }
        for page in &stay_twice {
            let key = page.to_lowercase();
            assert_eq!(
                snap.get(&key),
                Some(&(2, 2)),
                "cores {cores}: staying key {key} is exact"
            );
            keys += 1;
        }
        assert_eq!(snap.len(), keys, "cores {cores}: one saved row per key");
    }
}

/// A GROUP BY over changes on a constant that reads no column of the rows below it sends
/// nothing but its own row: at one instance and at four, alone, as two sides of a join and
/// into a MERGE, for each way a group is kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_a_constant_over_changes_runs_at_one_core_and_at_four() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 4).await;
    let rows: Vec<Value> = (0..600i64)
        .map(|i| serde_json::json!({"k": format!("k{}", i % 100), "v": i}))
        .collect();
    for chunk in rows.chunks(150) {
        produce_json(&client, &input, chunk).await;
    }
    let many = vec!["x"; 100].join(",");
    let shapes = [
        (
            "INSERT INTO out SELECT 'all' AS g, COUNT(*) AS n FROM per GROUP BY 1;",
            "n BIGINT",
            serde_json::json!({"g": "all", "n": 100}),
        ),
        (
            "INSERT INTO out SELECT 'all' AS g, MIN(7) AS n FROM per GROUP BY 1;",
            "n BIGINT",
            serde_json::json!({"g": "all", "n": 7}),
        ),
        (
            "INSERT INTO out SELECT 'all' AS g, STRING_AGG('x', ',') AS n FROM per GROUP BY 1;",
            "n STRING",
            serde_json::json!({"g": "all", "n": many}),
        ),
        (
            "CREATE VIEW counted AS SELECT 'all' AS g, COUNT(*) AS n FROM per GROUP BY 1;
             CREATE VIEW least AS SELECT 'all' AS g, MIN(7) AS m FROM per GROUP BY 1;
             INSERT INTO out SELECT c.g, c.n + l.m AS n FROM counted c LEFT JOIN least l ON l.g = c.g;",
            "n BIGINT",
            serde_json::json!({"g": "all", "n": 107}),
        ),
        (
            "CREATE VIEW counted AS SELECT 'all' AS g, COUNT(*) AS n FROM per GROUP BY 1;
             CREATE STATE TABLE snapshot (g STRING, n BIGINT, PRIMARY KEY (g)) PARTITION BY g;
             CREATE VIEW applied AS MERGE INTO snapshot AS target USING counted AS source ON target.g = source.g
               WHEN MATCHED THEN UPDATE SET n = source.n
               WHEN NOT MATCHED THEN INSERT (g, n) VALUES (source.g, source.n)
               RETURNING new AS new;
             INSERT INTO out SELECT r.new.g AS g, r.new.n AS n FROM applied r;",
            "n BIGINT",
            serde_json::json!({"g": "all", "n": 100}),
        ),
    ];
    for (shape, column, expected) in shapes {
        for cores in [1, 4] {
            let output = topic("out");
            create_topic(&output, 1).await;
            let script = format!(
                "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL)
                   WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                         'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                         'scan.bounded.mode' = 'latest-offset');
                 CREATE TABLE out (g STRING, {column}, PRIMARY KEY (g) NOT ENFORCED)
                   WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                         'properties.bootstrap.servers' = '{b}');
                 CREATE VIEW per AS SELECT k, SUM(v) AS total FROM events GROUP BY k;
                 {shape}",
                b = broker()
            );
            let dir = tempfile::tempdir().unwrap();
            run_at(&script, dir.path(), cores, 20).await.unwrap();
            let got = keyed_sink(&client, &output).await;
            assert_eq!(
                got.into_values().collect::<Vec<_>>(),
                std::slice::from_ref(&expected),
                "{shape} at {cores}"
            );
        }
    }
}
