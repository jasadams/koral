//! Windows and a `GROUP BY` of windows run at one instance per core (KOR-88): what a job
//! writes at four cores is what it writes at one, across restarts on another number of
//! cores too.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, config, create_topic, iso, produce_json, read_all, topic};
use crate::pieces::Child;
use koral::kafka::Client;
use serde_json::{Value, json};
use std::time::Duration;

const SECOND: i64 = 1_000;
const DAY0: i64 = 1_796_860_800_000;
/// The watermark's delay.
const DELAY: i64 = 5 * SECOND;

fn source(input: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '5' SECOND)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{}', 'scan.startup.mode' = 'earliest-offset'{bounded});",
        broker()
    )
}

fn sink(name: &str, output: &str, columns: &str) -> String {
    format!(
        "CREATE TABLE {name} ({columns}) WITH ('connector' = 'kafka', 'topic' = '{output}',
           'format' = 'json', 'properties.bootstrap.servers' = '{}');",
        broker()
    )
}

/// `count` events of `keys` keys, 50 ms apart, one in ten up to 90 seconds older than its
/// place: some behind the watermark, of which some still join a window that is open.
fn events(count: usize, keys: u64) -> Vec<(String, i64, i64)> {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    (0..count)
        .map(|i| {
            let mut time = DAY0 + i as i64 * 50;
            if next(10) == 0 {
                time -= next(90 * SECOND as u64) as i64;
            }
            (format!("k{}", next(keys)), i as i64, time)
        })
        .collect()
}

async fn produce(client: &Client, topic: &str, events: &[(String, i64, i64)]) {
    let rows: Vec<Value> = events
        .iter()
        .map(|(k, v, time)| json!({"k": k, "v": v, "ts": iso(*time)}))
        .collect();
    for chunk in rows.chunks(5_000) {
        produce_json(client, topic, chunk).await;
    }
}

async fn sorted(client: &Client, topic: &str) -> Vec<String> {
    let mut rows: Vec<String> = read_all(client, topic).await.iter().map(Value::to_string).collect();
    rows.sort();
    rows
}

async fn run(script: &str, dir: &std::path::Path, cores: usize) -> anyhow::Result<koral::JobReport> {
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap_or_else(|e| panic!("planning: {e:#}"));
    let mut settings = config(dir, 100);
    settings.cores = cores;
    // Small, so keys are evicted and read back while the windows are open.
    settings.group_cache = 1_000;
    tokio::time::timeout(Duration::from_secs(120), koral::run(job, &settings, stopped))
        .await
        .expect("the job finishes")
}

/// The stage `stage` of INSERT `insert` ran as four instances, each of which took rows.
fn assert_spread(report: &koral::JobReport, insert: usize, stage: usize) {
    let prefix = format!("INSERT {insert}.0 stage {stage} @");
    let took: Vec<_> = report
        .keyed_rows
        .iter()
        .filter(|(name, rows)| name.starts_with(&prefix) && **rows > 0)
        .collect();
    assert_eq!(took.len(), 4, "{prefix}: {:?}", report.keyed_rows);
}

/// The queries of [`same_at_one_and_four`]: a tumbling window, a session window and a
/// `GROUP BY` of each, into four sinks.
fn queries(outputs: &[String; 4]) -> String {
    format!(
        "{}{}{}{}
         CREATE VIEW t AS SELECT k, TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n, SUM(v) AS total FROM events GROUP BY k, w;
         CREATE VIEW s AS SELECT k, SESSION(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n, SUM(v) AS total FROM events GROUP BY k, w;
         INSERT INTO tumbling SELECT k, w.start, w.end, n, total FROM t;
         INSERT INTO sessions SELECT k, w.start, w.end, n, total FROM s;
         INSERT INTO per_window SELECT k, w.start, SUM(n) FROM t GROUP BY k, w;
         INSERT INTO per_minute SELECT w.start, SUM(total) FROM t GROUP BY w;",
        sink("tumbling", &outputs[0], "k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT, total BIGINT"),
        sink("sessions", &outputs[1], "k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT, total BIGINT"),
        sink("per_window", &outputs[2], "k STRING, s TIMESTAMP(3), n BIGINT"),
        sink("per_minute", &outputs[3], "s TIMESTAMP(3), total BIGINT"),
    )
}

fn outputs() -> [String; 4] {
    ["tumbling", "sessions", "per-window", "per-minute"].map(topic)
}

/// Late rows, rows behind the watermark that join an open window, and sessions that merge:
/// the same windows at four instances as at one.
#[tokio::test(flavor = "multi_thread")]
async fn sessions_tumbles_and_what_groups_them_are_exact_at_four_cores() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let rows = events(40_000, 3_000);
    produce(&client, &input, &rows).await;
    let mut seen = 0;
    let behind = rows
        .iter()
        .filter(|(_, _, time)| {
            let late = *time < seen - DELAY;
            seen = seen.max(*time);
            late
        })
        .count() as u64;
    let mut results = Vec::new();
    for cores in [1, 4] {
        let outputs = outputs();
        for output in &outputs {
            create_topic(output, 1).await;
        }
        let script = format!("{}{}", source(&input, true), queries(&outputs));
        let dir = tempfile::tempdir().unwrap();
        let report = run(&script, dir.path(), cores).await.unwrap();
        if cores == 4 {
            for insert in 0..4 {
                assert_spread(&report, insert, 1);
            }
        }
        let mut written = Vec::new();
        for output in &outputs {
            written.push(sorted(&client, output).await);
        }
        results.push((report.late_rows, written));
    }
    let (late, one) = &results[0];
    assert!(*late > 0, "no row was late");
    assert!(
        *late < 4 * behind,
        "no row behind the watermark joined a window: {late} of {behind}"
    );
    assert_eq!(results[1].0, *late, "rows late at four cores");
    for (n, rows) in results[1].1.iter().enumerate() {
        assert_eq!(rows.len(), one[n].len(), "rows written to sink {n}");
        assert!(*rows == one[n], "the rows of sink {n} differ");
    }
}

/// The key a window is computed by means the same where a row is sent and where it is
/// added.
async fn window_keyed_by(key: &str, compare: bool) {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let rows: Vec<_> = (0..30_000)
        .map(|i| (format!("k{}", i % 100), i, DAY0 + (i / 3_000) * 6 * 3_600 * SECOND))
        .collect();
    produce(&client, &input, &rows).await;
    let mut results = Vec::new();
    for cores in [1, 4] {
        let output = topic("keyed");
        create_topic(&output, 1).await;
        let script = format!(
            "{}{}
             INSERT INTO out SELECT b, w.start, n FROM (SELECT {key} AS b, TUMBLE(INTERVAL '1' HOUR) AS w,
               COUNT(*) AS n FROM events GROUP BY 1, 2);",
            source(&input, true),
            sink("out", &output, "b STRING, s TIMESTAMP(3), n BIGINT"),
        );
        let dir = tempfile::tempdir().unwrap();
        let report = run(&script, dir.path(), cores).await.unwrap();
        if cores == 4 {
            assert_spread(&report, 0, 1);
        }
        let written = sorted(&client, &output).await;
        let counted: i64 = written
            .iter()
            .map(|row| serde_json::from_str::<Value>(row).unwrap()["n"].as_i64().unwrap())
            .sum();
        assert_eq!(counted, rows.len() as i64, "rows counted at {cores} cores");
        // A key that meant one thing to the sender and another to the instance that owns
        // it would split a window in two, which the total does not show.
        let windows: std::collections::HashSet<String> = written
            .iter()
            .map(|row| {
                let row: Value = serde_json::from_str(row).unwrap();
                format!("{} {}", row["b"], row["s"])
            })
            .collect();
        assert_eq!(windows.len(), written.len(), "a window written twice at {cores} cores");
        results.push(written);
    }
    if compare {
        assert_eq!(results[1], results[0]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_window_keyed_by_event_date_gives_the_same_rows_at_one_instance_and_at_four() {
    window_keyed_by("CONCAT(k, CAST(EVENT_DATE() AS STRING))", true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_window_keyed_by_event_timestamp_gives_the_same_rows_at_one_instance_and_at_four() {
    window_keyed_by("CONCAT(k, CAST(EVENT_TIMESTAMP() AS STRING))", true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_window_keyed_by_random_counts_every_row_at_four_instances() {
    window_keyed_by("CONCAT(k, CAST(floor(random() * 3) AS STRING))", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_window_keyed_by_uuid_counts_every_row_at_four_instances() {
    window_keyed_by("CONCAT(k, SUBSTR(uuid(), 1, 1))", false).await;
}

/// Stop a job with windows open and start it again on another number of cores: its windows
/// are those of an uninterrupted run at one.
async fn restart(from: usize, to: usize) {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    // In order: a restart is not what decides which rows are late.
    let rows: Vec<_> = (0..40_000)
        .map(|i| (format!("k{}", (i * 7) % 3_000), i, DAY0 + i * 50))
        .collect();
    let (first, second) = rows.split_at(rows.len() / 2);
    let outputs = outputs();
    for output in &outputs {
        create_topic(output, 1).await;
    }
    let dir = tempfile::tempdir().unwrap();
    produce(&client, &input, first).await;
    // A bounded source's end closes every window: the first run is unbounded.
    let script = format!("{}{}", source(&input, false), queries(&outputs));
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script).await.unwrap();
    let mut settings = config(dir.path(), 100);
    settings.cores = from;
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    let started = std::time::Instant::now();
    // The tumbling minutes the watermark has passed are written; the rest are open.
    while read_all(&client, &outputs[0]).await.len() < 10_000 {
        assert!(started.elapsed() < Duration::from_secs(60), "no windows were written");
        assert!(!running.is_finished(), "the job ended early");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.send(true).unwrap();
    let before = running.await.unwrap().unwrap();
    produce(&client, &input, second).await;
    let script = format!("{}{}", source(&input, true), queries(&outputs));
    let after = run(&script, dir.path(), to).await.unwrap();
    let report = if from == 4 { &before } else { &after };
    for insert in 0..4 {
        assert_spread(report, insert, 1);
    }

    let again = self::outputs();
    for output in &again {
        create_topic(output, 1).await;
    }
    let dir = tempfile::tempdir().unwrap();
    run(&format!("{}{}", source(&input, true), queries(&again)), dir.path(), 1)
        .await
        .unwrap();
    for (n, (got, want)) in outputs.iter().zip(&again).enumerate() {
        let (got, want) = (sorted(&client, got).await, sorted(&client, want).await);
        assert_eq!(got.len(), want.len(), "rows written to sink {n}");
        assert!(got == want, "the rows of sink {n} differ");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_from_one_core_to_four_with_open_windows_is_exact() {
    restart(1, 4).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_from_four_cores_to_two_with_open_windows_is_exact() {
    restart(4, 2).await;
}

/// A window job's state directory written at four cores by a version that ran windows at
/// one instance holds that instance's watermark alone. It is refused, saying how to
/// upgrade, and nothing in it changes; one written at one core opens at any number.
#[tokio::test(flavor = "multi_thread")]
async fn a_state_directory_from_one_window_instance_is_refused_with_the_way_to_upgrade() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    produce(&client, &input, &events(2_000, 100)).await;
    let output = topic("tumbling");
    create_topic(&output, 1).await;
    let script = format!(
        "{}{}
         INSERT INTO out SELECT k, TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) FROM events GROUP BY k, w;",
        source(&input, true),
        sink(
            "out",
            &output,
            "k STRING, w STRUCT<start TIMESTAMP(3), end TIMESTAMP(3)>, n BIGINT"
        ),
    );
    let dir = tempfile::tempdir().unwrap();
    run(&script, dir.path(), 4).await.unwrap();
    // The stored parallelism stays 4; only the first window instance's watermark is left.
    let store = koral::state::Store::open(dir.path(), &Default::default()).unwrap();
    let offsets = store.offsets().unwrap();
    let removed: Vec<String> = (1..4).map(|i| format!("watermarks/0.0/1/{i}")).collect();
    for key in &removed {
        assert!(store.meta(key).unwrap().is_some(), "{key}");
    }
    store.commit(&[], &offsets, &[], &removed).unwrap();
    let kept = store.meta_keys("").unwrap();
    drop(store);
    for cores in [1, 4] {
        let error = format!("{:#}", run(&script, dir.path(), cores).await.unwrap_err());
        assert_eq!(
            error,
            "INSERT INTO out: an earlier version of Koral wrote this state directory with --cores 4 and ran stage 1's windows as one instance. To keep its state, run that version once on this directory with --cores 1 while at least one new record arrives, then start this version; otherwise start with a new --state-dir"
        );
    }
    let store = koral::state::Store::open(dir.path(), &Default::default()).unwrap();
    assert_eq!(store.meta_keys("").unwrap(), kept);
    assert_eq!(store.offsets().unwrap(), offsets);

    let dir = tempfile::tempdir().unwrap();
    run(&script, dir.path(), 1).await.unwrap();
    run(&script, dir.path(), 4).await.unwrap();
}

/// Set on the child: the job it runs, its state directory and the file it leaves when a
/// checkpoint that cut a parked step has committed.
const CHILD_DIR: &str = "KORAL_WINDOW_CORES_CHILD";
const CHILD_JOB: &str = "KORAL_WINDOW_CORES_JOB";
/// The kill test, as this binary addresses it, for the child to run.
const KILL_TEST: &str = "window_cores::a_window_batch_stopped_part_way_and_killed_keeps_its_computed_keys";
/// A parked step's rest, as [`koral`] stores it: the last number of an instance's queue.
const STEP_REST: &str = "18446744073709551615";
/// The first byte of the stored rest of a stopped batch whose rows have key values with
/// them.
const KEYED_REST: u8 = 12;

fn kill_config(dir: &std::path::Path) -> koral::JobConfig {
    koral::JobConfig {
        state_dir: dir.to_path_buf(),
        checkpoint_interval: Duration::from_millis(20),
        state_store: Default::default(),
        group_cache: 2_000,
        read_buffer_size: koral::connector::DEFAULT_READ_BUFFER_SIZE,
        mini_batch_enabled: false,
        cores: 4,
        // Fewer than the sessions one instance closes at once, and each chunk of them
        // more rows than an UNNEST hands on at a time.
        chunk_keys: 2_000,
        channel_capacity: 2,
        hook: Some(hold_at_a_parked_commit),
    }
}

fn marker(dir: &str) -> std::path::PathBuf {
    std::path::Path::new(dir).join("parked.marker")
}

/// In the child, hold the job at its first parked checkpoint to be killed there.
fn hold_at_a_parked_commit(point: &str) -> anyhow::Result<()> {
    if point == "parked-committed"
        && let Ok(dir) = std::env::var(CHILD_DIR)
    {
        std::fs::write(marker(&dir), point)?;
        std::thread::sleep(Duration::from_secs(600));
    }
    Ok(())
}

/// Run `script` in a process of its own and kill it at its first parked checkpoint.
/// `false` when the job finished without one.
async fn kill_at_a_parked_commit(script: &str, dir: &std::path::Path) -> bool {
    let marker = marker(dir.to_str().unwrap());
    let _ = std::fs::remove_file(&marker);
    let mut child = Child(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([KILL_TEST, "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD_DIR, dir)
            .env(CHILD_JOB, script)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    let started = std::time::Instant::now();
    while !marker.exists() {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "the job failed: {status}");
            return false;
        }
        assert!(started.elapsed() < Duration::from_secs(120), "no parked checkpoint");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    true
}

/// Each input or rest of one the checkpoint in `dir` holds to run, and its first byte.
fn stored_input(dir: &std::path::Path) -> Vec<(String, u8)> {
    let store = koral::state::Store::open(dir, &Default::default()).unwrap();
    store
        .meta_keys("channel/")
        .unwrap()
        .into_iter()
        .map(|key| {
            let tag = store.meta(&key).unwrap().unwrap()[0];
            (key, tag)
        })
        .collect()
}

/// A batch of rows that closes more sessions than one chunk stops part way, at four
/// instances: the rows it has yet to add keep their keys through the checkpoint, the kill
/// and the restart, with the rest of an `UNNEST` beside them, and every row of the input
/// comes out.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_batch_stopped_part_way_and_killed_keeps_its_computed_keys() {
    if let Ok(dir) = std::env::var(CHILD_DIR) {
        let script = std::env::var(CHILD_JOB).unwrap();
        let job = koral::plan(&script).await.expect("the child plans its job");
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        koral::run(job, &kill_config(std::path::Path::new(&dir)), stopped)
            .await
            .expect("the child runs its job");
        return;
    }
    const KEYS: i64 = 12_000;
    const EACH: i64 = 12;
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    let row = |k: String, v: i64, time: i64| (k, v, time);
    let mut rows: Vec<_> = (0..KEYS * EACH)
        .map(|v| row(format!("u{}", v % KEYS), v, DAY0 + v / KEYS * SECOND))
        .collect();
    // An hour on, every session so far closes, and the rows behind it in its batch wait.
    let later = DAY0 + 3_600 * SECOND;
    rows.push(row("tick".to_string(), KEYS * EACH, later));
    rows.extend((1..3_000).map(|i| row(format!("u{i}"), KEYS * EACH + i, later + i)));
    produce(&client, &input, &rows).await;
    for key in ["CONCAT('x', k)", "CONCAT(k, CAST(floor(random() * 2) AS STRING))"] {
        let output = topic("unnested");
        create_topic(&output, 1).await;
        let script = format!(
            "{}{}
             CREATE VIEW s AS SELECT {key} AS u, SESSION(INTERVAL '30' MINUTE) AS w, ARRAY_AGG(v) AS vs
               FROM events GROUP BY 1, 2;
             INSERT INTO out SELECT u, UNNEST(vs) FROM s;",
            source(&input, true),
            sink("out", &output, "u STRING, v BIGINT"),
        );
        let dir = tempfile::tempdir().unwrap();
        let (mut keyed, mut plain) = (false, false);
        for _ in 0..4 {
            if !kill_at_a_parked_commit(&script, dir.path()).await {
                break;
            }
            for (key, tag) in stored_input(dir.path()) {
                keyed |= tag == KEYED_REST;
                plain |= key.ends_with(STEP_REST) && tag != KEYED_REST;
            }
        }
        assert!(keyed, "no checkpoint held rows with their keys: {key}");
        assert!(plain, "no checkpoint held the rest of an UNNEST: {key}");
        let job = koral::plan(&script).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let report = tokio::time::timeout(
            Duration::from_secs(120),
            koral::run(job, &kill_config(dir.path()), stopped),
        )
        .await
        .expect("the job finishes")
        .unwrap();
        assert_eq!(report.late_rows, 0);
        let written = read_all(&client, &output).await;
        let mut values: Vec<i64> = written.iter().map(|row| row["v"].as_i64().unwrap()).collect();
        values.sort_unstable();
        values.dedup();
        assert_eq!(values, (0..KEYS * EACH + 3_000).collect::<Vec<_>>(), "{key}");
        if key.starts_with("CONCAT('x'") {
            for row in &written {
                let v = row["v"].as_i64().unwrap();
                let want = match v - KEYS * EACH {
                    0 => "xtick".to_string(),
                    i @ 1.. => format!("xu{i}"),
                    _ => format!("xu{}", v % KEYS),
                };
                assert_eq!(row["u"], want.as_str(), "row {v}");
            }
        }
    }
}
