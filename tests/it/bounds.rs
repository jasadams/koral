//! The hard bound on what an instance holds: cached entries and pending rows stay within it
//! however slow the checkpoints are and however many windows close at once, and a run that
//! stops its input for a checkpoint gives the rows an uninterrupted one gives.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, config, create_topic, read_all, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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

/// How a test closes its million windows.
#[derive(Clone, Copy, PartialEq)]
enum Closing {
    /// By one watermark step at the end of the input.
    Step,
    /// By one row, which closes them all.
    Row,
    /// By two hundred rows of one batch, each closing fewer windows than a chunk holds.
    Rows,
}

/// A million windows, and a `GROUP BY` of the same million keys, while every checkpoint is
/// slow to commit: no instance holds more groups than its cache and one slice, more pending
/// rows than three times the cache and what one slice or chunk adds, or closes more than a
/// chunk at a time.
async fn a_million_windows(closing: Closing) {
    const KEYS: usize = 1_000_000;
    const CACHE: usize = 10_000;
    const CLOSES: usize = 200;
    const SECOND: i64 = 1_000;
    let client = Client::new(&broker());
    let (input, windows, totals) = (topic("events"), topic("windows"), topic("totals"));
    for name in [&input, &windows, &totals] {
        create_topic(name, 1).await;
    }
    // Windows of a second, 5,000 keys in each of 200, with a watermark an hour behind.
    let spread = |i: usize| DAY0 + (i / (KEYS / CLOSES)) as i64 * SECOND;
    produce(&client, &input, KEYS, |i| i, spread).await;
    let extra = match closing {
        Closing::Step => 0,
        // Two rows three hours on, in one fetch: the first raises the watermark, and every
        // window before them closes as the second is added.
        Closing::Row => {
            produce(&client, &input, 2, |i| KEYS + i, |_| DAY0 + 180 * MINUTE).await;
            2
        }
        // Each row raises the watermark past one more second's windows.
        Closing::Rows => {
            let after = |i: usize| DAY0 + 60 * MINUTE + (i as i64 + 2) * SECOND;
            produce(&client, &input, CLOSES, |i| KEYS + i, after).await;
            CLOSES
        }
    };
    let rows = KEYS + extra;
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         {}{}
         CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         INSERT INTO windows SELECT k, n FROM w;
         INSERT INTO totals SELECT k, COUNT(*) FROM events GROUP BY k;",
        broker(),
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
    assert_eq!(report.rows_read, rows as u64);
    assert_eq!(report.rows_written, 2 * rows as u64, "each key's window and total");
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
    // Every key has its one window and its total, each of one row.
    for output in [&windows, &totals] {
        let mut counts = BTreeMap::new();
        for row in read_all(&client, output).await {
            counts.insert(row["k"].as_str().unwrap().to_string(), row["n"].as_i64());
        }
        assert_eq!(counts.len(), rows, "a key for each row");
        assert!(counts.values().all(|n| *n == Some(1)), "a count is wrong");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_million_windows_closed_by_a_watermark_step_stay_within_the_bound() {
    a_million_windows(Closing::Step).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_million_windows_closed_by_one_row_stay_within_the_bound() {
    a_million_windows(Closing::Row).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_million_windows_closed_by_many_rows_of_a_batch_stay_within_the_bound() {
    a_million_windows(Closing::Rows).await;
}

/// A batch with many small closes, one close larger than a chunk and rows after it: late
/// ones and ones that open new windows.
fn mixed_rows() -> Vec<(usize, i64)> {
    let mut rows = Vec::new();
    // Small closes: ten keys a minute.
    for minute in 0..20 {
        rows.extend((0..10).map(|k| (k, minute * MINUTE)));
    }
    // Many keys in one minute, closed together by the next row.
    rows.extend((0..1_000).map(|k| (k, 30 * MINUTE)));
    rows.push((1, 40 * MINUTE));
    // Behind the watermark now, and ahead of it.
    rows.extend((0..100).map(|k| (k, 30 * MINUTE)));
    rows.extend((0..300).map(|k| (k, 41 * MINUTE)));
    for minute in 50..60 {
        rows.extend((0..10).map(|k| (k, minute * MINUTE)));
    }
    rows
}

async fn produce_mixed(client: &Client) -> (String, usize) {
    let input = topic("events");
    create_topic(&input, 1).await;
    let rows = mixed_rows();
    produce(client, &input, rows.len(), |i| rows[i].0, |i| DAY0 + rows[i].1).await;
    (input, rows.len())
}

/// The windows of a job, and what a `GROUP BY` over them sums for each window.
fn mixed_script(input: &str, windows: &str, sums: &str) -> String {
    format!(
        "{}{}{}
         CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         INSERT INTO windows SELECT k, w.start, n FROM w;
         INSERT INTO sums SELECT w.start, SUM(n) FROM w GROUP BY w;",
        source(input),
        sink("windows", windows, "k STRING, s TIMESTAMP(3), n BIGINT"),
        sink("sums", sums, "s TIMESTAMP(3), n BIGINT"),
    )
}

/// A close larger than a chunk, run as a step, writes the rows a close taken whole writes,
/// in the same order.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_close_in_a_batch_writes_what_it_would_taken_whole() {
    let client = Client::new(&broker());
    let (input, rows) = produce_mixed(&client).await;
    let mut results = Vec::new();
    for chunk_keys in [50, 1_000_000] {
        let (windows, sums) = (topic("windows"), topic("sums"));
        create_topic(&windows, 1).await;
        create_topic(&sums, 1).await;
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config(dir.path(), 3_600_000);
        settings.cores = 1;
        settings.chunk_keys = chunk_keys;
        let job = koral::plan(&mixed_script(&input, &windows, &sums)).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let report = koral::run(job, &settings, stopped).await.unwrap();
        assert_eq!(report.rows_read, rows as u64);
        assert_eq!(report.late_rows, 2 * 100, "each INSERT drops the late rows");
        results.push((
            report.largest_step_batch,
            read_all(&client, &windows).await,
            read_all(&client, &sums).await,
        ));
    }
    assert_eq!(results[0].0, 50, "the large close ran as a step, in chunks");
    assert_eq!(results[0].1, results[1].1, "the windows");
    assert_eq!(results[0].2, results[1].2, "the sums over them");
}

/// Closes no larger than a chunk are taken as the batch is added: no step is run for them,
/// and no checkpoint stores any of the batch.
#[tokio::test(flavor = "multi_thread")]
async fn small_closes_in_a_batch_run_no_step_and_store_no_input() {
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    // A hundred minutes of fifty keys each: a close of fifty windows every fifty rows.
    let rows = 5_000;
    produce(&client, &input, rows, |i| i % 50, |i| DAY0 + (i / 50) as i64 * MINUTE).await;
    let output = topic("windows");
    create_topic(&output, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path(), 3_600_000);
    settings.cores = 1;
    settings.chunk_keys = 50;
    let job = koral::plan(&windows_script(&input, &output)).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let report = koral::run(job, &settings, stopped).await.unwrap();
    assert_eq!(report.rows_written, rows as u64);
    assert_eq!(report.largest_stash, 0, "no checkpoint was taken inside a close");
}

static PARKS: AtomicUsize = AtomicUsize::new(0);
static HELD: AtomicBool = AtomicBool::new(false);

/// Hold the job at the commit of the second checkpoint of a run that was cut inside a step.
fn hold_inside_a_step(point: &str) -> anyhow::Result<()> {
    if point == "parked-committed" && PARKS.fetch_add(1, Ordering::SeqCst) == 1 {
        HELD.store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_secs(2));
    }
    Ok(())
}

/// A job ended again and again in the middle of large closes that rows made, each time
/// with a checkpoint that stored the rows not yet added, ends with an uninterrupted run's
/// rows: what was added is not added again, and nothing is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_ended_inside_a_large_close_again_and_again_loses_and_repeats_nothing() {
    ended_inside_large_closes(None).await;
}

/// The same, where the windows' stage is fed by an earlier keyed stage, a `MERGE` on
/// another key, not by the source.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_ended_inside_a_large_close_of_a_stage_fed_by_a_keyed_stage() {
    ended_inside_large_closes(Some("ts")).await;
}

/// The same, where a `MERGE` on the windows' own key runs ahead of them in their stage:
/// the rows left when the batch stops go on from the windows, not through the `MERGE` again.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_ended_inside_a_large_close_behind_a_merge_in_the_same_stage() {
    ended_inside_large_closes(Some("k")).await;
}

/// `merged_on`: the key column of a `MERGE` the rows go through before the windows.
async fn ended_inside_large_closes(merged_on: Option<&str>) {
    const KEYS: usize = 3_000;
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    // Each minute every key has a row, and the first of them closes the minute before.
    let rows = 6 * KEYS;
    produce(
        &client,
        &input,
        rows,
        |i| i % KEYS,
        |i| DAY0 + (i / KEYS) as i64 * MINUTE,
    )
    .await;
    let output = topic("windows");
    create_topic(&output, 1).await;
    let script = match merged_on {
        Some(on) => format!(
            "{}{}
             CREATE STATE TABLE seen (k STRING, ts TIMESTAMP(3), PRIMARY KEY ({on}));
             CREATE VIEW merged AS MERGE INTO seen AS t USING events AS s ON t.{on} = s.{on}
               WHEN MATCHED THEN UPDATE SET {other} = s.{other}
               WHEN NOT MATCHED THEN INSERT (k, ts) VALUES (s.k, s.ts)
               RETURNING source AS source;
             CREATE VIEW w AS SELECT r.source.k AS k, TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n
               FROM merged r GROUP BY r.source.k, w;
             INSERT INTO out SELECT k, w.start, n FROM w;",
            source(&input),
            sink("out", &output, "k STRING, s TIMESTAMP(3), n BIGINT"),
            other = if on == "k" { "ts" } else { "k" },
        ),
        None => windows_script(&input, &output),
    };
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path(), 3_600_000);
    settings.cores = 1;
    settings.group_cache = 1_000;
    settings.chunk_keys = 100;
    settings.hook = Some(hold_inside_a_step);
    let mut ended = 0;
    loop {
        PARKS.store(0, Ordering::SeqCst);
        HELD.store(false, Ordering::SeqCst);
        let job = koral::plan(&script).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let held = settings.clone();
        let running = tokio::spawn(async move { koral::run(job, &held, stopped).await });
        let started = std::time::Instant::now();
        while !HELD.load(Ordering::SeqCst) && !running.is_finished() {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "the job neither ended nor parked"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if running.is_finished() {
            running.await.unwrap().unwrap();
            break;
        }
        running.abort();
        let _ = running.await;
        ended += 1;
        assert!(ended < 500, "the job makes no progress");
    }
    assert!(ended > 5, "the job was ended {ended} times");
    let got = counts(&client, &output).await;
    assert_eq!(got.len(), rows, "a window for each key and minute");
    assert!(got.values().all(|n| *n == 1), "a row was counted twice or lost");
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

/// A first run of a `GROUP BY` with a clock at several instances, each with more timers than
/// its buffer holds: each instance reads back its own key groups' timers only, so each key
/// is written once for its event and once when its day has passed.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_run_at_several_instances_reads_each_instance_its_own_timers() {
    const KEYS: usize = 6 * koral::timers::BUFFERED;
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("today"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    produce(&client, &input, KEYS, |i| i, |_| DAY0).await;
    let script = format!(
        "{}{}
         INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) FROM events GROUP BY k;",
        source(&input),
        sink("out", &output, "k STRING, today BIGINT, PRIMARY KEY (k) NOT ENFORCED"),
    );
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path(), 100);
    settings.cores = 2;
    // Small, so checkpoints commit both instances' timers while the input is read.
    settings.group_cache = 4_000;
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let report = koral::run(job, &settings, stopped).await.unwrap();
    assert_eq!(report.keyed_rows.len(), 2, "{report:?}");
    assert_eq!(report.rows_written, 2 * KEYS as u64);
}

/// Records that `UNNEST` expands into many rows each: what reaches a keyed stage is taken a
/// slice at a time, so its cache stays within the bound, for a `GROUP BY`, for windows and
/// for a join of two results.
#[tokio::test(flavor = "multi_thread")]
async fn rows_that_unnest_multiplies_stay_within_the_bound() {
    const RECORDS: usize = 3_000;
    const ELEMENTS: usize = 100;
    const CACHE: usize = 10_000;
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    for from in (0..RECORDS).step_by(500) {
        let records: Vec<Record> = (from..from + 500)
            .map(|r| {
                let tags: Vec<String> = (0..ELEMENTS).map(|e| format!("\"t{r}_{e}\"")).collect();
                Record {
                    offset: 0,
                    timestamp: crate::now_ms(),
                    key: None,
                    value: Some(Bytes::from(format!(r#"{{"tags":[{}],"ts":{DAY0}}}"#, tags.join(",")))),
                }
            })
            .collect();
        client.produce(&input, 0, &records).await.unwrap();
    }
    let queries = [
        ("GROUP BY", "INSERT INTO out SELECT tag, COUNT(*) FROM u GROUP BY tag;"),
        (
            "windows",
            "CREATE VIEW w AS SELECT tag, TUMBLE(INTERVAL '1' HOUR) AS w, COUNT(*) AS n FROM u GROUP BY tag, w;
             INSERT INTO out SELECT tag, n FROM w;",
        ),
        (
            "a join",
            "CREATE VIEW a AS SELECT tag, COUNT(*) AS n FROM u GROUP BY tag;
             CREATE VIEW b AS SELECT tag, COUNT(*) AS n FROM u GROUP BY tag;
             INSERT INTO out SELECT a.tag, b.n FROM a LEFT JOIN b ON b.tag = a.tag;",
        ),
    ];
    for (what, query) in queries {
        let output = topic("counts");
        create_topic(&output, 1).await;
        let script = format!(
            "CREATE TABLE events (tags ARRAY<STRING> NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             {}
             CREATE VIEW u AS SELECT UNNEST(tags) AS tag, ts FROM events;
             {query}",
            broker(),
            sink("out", &output, "tag STRING, n BIGINT, PRIMARY KEY (tag) NOT ENFORCED"),
        );
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config(dir.path(), 3_600_000);
        settings.cores = 1;
        settings.group_cache = CACHE;
        let job = koral::plan(&script).await.unwrap_or_else(|e| panic!("{what}: {e}"));
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let report = koral::run(job, &settings, stopped).await.unwrap();
        assert_eq!(report.rows_read, RECORDS as u64, "{what}");
        // A join's stage holds the groups of both sides.
        let sides = if what == "a join" { 2 } else { 1 };
        assert!(
            report.most_groups_in_memory <= sides * (CACHE + SLICE),
            "{what}: {} groups held",
            report.most_groups_in_memory
        );
        let mut counts = BTreeMap::new();
        for row in read_all(&client, &output).await {
            counts.insert(row["tag"].as_str().unwrap().to_string(), row["n"].as_i64());
        }
        assert_eq!(counts.len(), RECORDS * ELEMENTS, "{what}");
        assert!(counts.values().all(|n| *n == Some(1)), "{what}: a count is wrong");
    }
}

static FIRST_STOP: AtomicBool = AtomicBool::new(false);

fn wait_at_the_first_stop(point: &str) -> anyhow::Result<()> {
    if point == "stopped" && !FIRST_STOP.swap(true, Ordering::SeqCst) {
        std::thread::sleep(Duration::from_secs(1));
    }
    Ok(())
}

/// An instance that stopped its input for a checkpoint, then ran what it had stored and
/// heard no more, checkpoints again: the job does not stay marked as holding unfinished
/// work, which would refuse a restart at another number of cores.
#[tokio::test(flavor = "multi_thread")]
async fn stored_input_that_has_run_is_checkpointed_though_nothing_more_arrives() {
    const ROWS: usize = 30_000;
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("windows"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    // Rows that only open windows: nothing is written, and no window closes.
    produce(&client, &input, ROWS, |i| i, |_| DAY0).await;
    let script = windows_script(&input, &output).replace("'latest-offset'", "'unbounded'");
    let dir = tempfile::tempdir().unwrap();
    // Long enough that no checkpoint but the ones the stops ask for is taken while input
    // is read: one asked for by the interval would be followed by another anyway.
    let mut settings = config(dir.path(), 3_000);
    settings.cores = 1;
    settings.group_cache = 1_000;
    // Room for the source to send everything while the first stop waits, so nothing is
    // taken after a later checkpoint is asked for.
    settings.channel_capacity = 64;
    settings.hook = Some(wait_at_the_first_stop);
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    // Time for every row to be read and intervals to pass after it, on a loaded machine
    // too: 10 s was too short beside another test run.
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert!(!running.is_finished(), "the job ended early");
    running.abort();
    let _ = running.await;
    let store = koral::state::StateStore::open(dir.path()).unwrap();
    assert_eq!(
        store.offsets().unwrap()["events"][&0],
        ROWS as i64,
        "the input was read"
    );
    assert_eq!(store.meta("koral/unfinished").unwrap().unwrap(), vec![0]);
}

/// A join of two calendar `GROUP BY`s fed by the source, one side through an `UNNEST` that
/// makes several slices of a fetch and one side not, on a fetch that crosses midnight: the
/// rows of every slice are added before the day passes, as with fetches too small to cut.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_side_cut_into_slices_counts_as_uncut_across_midnight() {
    const RECORDS: usize = 1_000;
    const ELEMENTS: usize = 100;
    const USERS: usize = 50;
    let client = Client::new(&broker());
    let tags = vec!["\"t\""; ELEMENTS].join(",");
    // Half before midnight and half after it.
    let records: Vec<Record> = (0..RECORDS)
        .map(|i| {
            let ts = DAY0 + if i < RECORDS / 2 { 23 } else { 25 } * 60 * MINUTE;
            Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(format!(
                    r#"{{"u":"u{}","tags":[{tags}],"ts":{ts}}}"#,
                    i % USERS
                ))),
            }
        })
        .collect();
    let today = (RECORDS / 2 / USERS) as i64;
    let expected: BTreeMap<String, (i64, i64)> = (0..USERS)
        .map(|u| (format!("u{u}"), (today, today * ELEMENTS as i64)))
        .collect();
    for cores in [1, 4] {
        let mut finals = Vec::new();
        // All in one fetch, then fed a few records at a time.
        for few in [RECORDS, 20] {
            let (input, output) = (topic("events"), topic("today"));
            create_topic(&input, 1).await;
            create_topic(&output, 1).await;
            let script = format!(
                "CREATE TABLE events (u STRING NOT NULL, tags ARRAY<STRING> NOT NULL, ts TIMESTAMP(3) NOT NULL,
                     WATERMARK FOR ts AS ts)
                   WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                         'properties.bootstrap.servers' = '{}', 'scan.startup.mode' = 'earliest-offset');
                 {}
                 CREATE VIEW t AS SELECT u, UNNEST(tags) AS tag, ts FROM events;
                 CREATE VIEW a AS SELECT u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
                   FROM events GROUP BY u;
                 CREATE VIEW b AS SELECT u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS m
                   FROM t GROUP BY u;
                 INSERT INTO out SELECT a.u, a.n, b.m FROM a LEFT JOIN b ON b.u = a.u;",
                broker(),
                sink(
                    "out",
                    &output,
                    "u STRING, n BIGINT, m BIGINT, PRIMARY KEY (u) NOT ENFORCED"
                ),
            );
            if few == RECORDS {
                client.produce(&input, 0, &records).await.unwrap();
            }
            let dir = tempfile::tempdir().unwrap();
            let mut settings = config(dir.path(), 100);
            settings.cores = cores;
            let job = koral::plan(&script).await.unwrap();
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
            if few < RECORDS {
                for some in records.chunks(few) {
                    client.produce(&input, 0, some).await.unwrap();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            let started = std::time::Instant::now();
            let got = loop {
                let mut last = BTreeMap::new();
                for row in read_all(&client, &output).await {
                    let count = |column: &str| row[column].as_i64().unwrap_or(-1);
                    last.insert(row["u"].as_str().unwrap().to_string(), (count("n"), count("m")));
                }
                if last == expected || started.elapsed() > Duration::from_secs(30) {
                    break last;
                }
                assert!(!running.is_finished(), "the job ended early");
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            stop.send(true).unwrap();
            running.await.unwrap().unwrap();
            finals.push(got);
        }
        assert_eq!(finals[0], finals[1], "{cores} cores: cut and uncut");
        assert_eq!(finals[0], expected, "{cores} cores");
    }
}

static STOPPED_AFTER_UNNEST: AtomicBool = AtomicBool::new(false);
static STOPS_AFTER_UNNEST: AtomicUsize = AtomicUsize::new(0);
/// The `UNNEST`'s rows are a window stage's, not the source's.
static UNNEST_OF_WINDOWS: AtomicBool = AtomicBool::new(false);

/// Hold the first keyed stage the third time it is between two pieces: the windows' stage
/// parked with rows of its `UNNEST` still to hand on, or the `GROUP BY`'s, fed by the
/// source's, stopped with input still to run.
fn hold_after_the_unnest(point: &str) -> anyhow::Result<()> {
    let between = if UNNEST_OF_WINDOWS.load(Ordering::SeqCst) {
        "parked"
    } else {
        "stopped"
    };
    if point == between
        && std::thread::current().name() == Some("INSERT 0.0 stage 1 @0")
        && STOPS_AFTER_UNNEST.fetch_add(1, Ordering::SeqCst) == 2
    {
        STOPPED_AFTER_UNNEST.store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_secs(2));
    }
    Ok(())
}

/// Windows' rows, or the source's, that `UNNEST` multiplies ahead of a `GROUP BY` on their own
/// key: the `GROUP BY` is a stage of its own, fed at most a slice at a time, so it stops for
/// a checkpoint between pieces, and a job ended between two pieces counts every row once.
/// The windows' step parks between two pieces for the checkpoint the `GROUP BY` asks for, so
/// only the source's rows pile up ahead of one and stop the `GROUP BY`.
#[tokio::test(flavor = "multi_thread")]
async fn rows_unnest_makes_of_windows_are_cut_ahead_of_a_group_by_on_their_key() {
    const KEYS: usize = 3_000;
    const ELEMENTS: usize = 200;
    const CACHE: usize = 1_000;
    let client = Client::new(&broker());
    let input = topic("events");
    create_topic(&input, 1).await;
    produce(&client, &input, KEYS, |i| i, |_| DAY0).await;
    for (windows, ended) in [(true, false), (true, true), (false, false), (false, true)] {
        let output = topic("counts");
        create_topic(&output, 1).await;
        let lists = if windows {
            format!(
                "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' HOUR) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
                 CREATE VIEW u AS SELECT k, UNNEST(range(0, {ELEMENTS})) AS x FROM w;"
            )
        } else {
            format!("CREATE VIEW u AS SELECT k, UNNEST(range(0, {ELEMENTS})) AS x FROM events;")
        };
        let script = format!(
            "{}{}
             {lists}
             INSERT INTO out SELECT k, COUNT(*) FROM u GROUP BY k;",
            source(&input),
            sink("out", &output, "k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED"),
        );
        UNNEST_OF_WINDOWS.store(windows, Ordering::SeqCst);
        STOPS_AFTER_UNNEST.store(0, Ordering::SeqCst);
        STOPPED_AFTER_UNNEST.store(false, Ordering::SeqCst);
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config(dir.path(), 3_600_000);
        settings.cores = 1;
        settings.group_cache = CACHE;
        if ended {
            settings.hook = Some(hold_after_the_unnest);
            let job = koral::plan(&script).await.unwrap();
            let (_stop, stopped) = tokio::sync::watch::channel(false);
            let held = settings.clone();
            let running = tokio::spawn(async move { koral::run(job, &held, stopped).await });
            let started = std::time::Instant::now();
            while !STOPPED_AFTER_UNNEST.load(Ordering::SeqCst) {
                assert!(
                    started.elapsed() < Duration::from_secs(60),
                    "never held between two pieces"
                );
                assert!(
                    !running.is_finished(),
                    "the first run ended early: windows {windows}, {} stops",
                    STOPS_AFTER_UNNEST.load(Ordering::SeqCst)
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            running.abort();
            let _ = running.await;
            settings.hook = None;
            // The windows' stage, with rows of its UNNEST stored, is rebuilt at another number
            // of instances.
            settings.cores = 2;
        }
        let job = koral::plan(&script).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let report = koral::run(job, &settings, stopped).await.unwrap();
        if !ended {
            // Input stored by one stop is still to run at the next, and has left memory.
            assert!(
                windows || report.most_carried_rows > 0,
                "no input was carried: {report:?}"
            );
            assert_eq!(report.most_carried_rows_in_memory, 0, "{report:?}");
            let windowed = if windows { KEYS } else { 0 };
            assert_eq!(
                report.keyed_rows.values().sum::<u64>(),
                (windowed + KEYS * ELEMENTS) as u64
            );
            assert!(
                report.largest_message <= SLICE,
                "a message of {} rows",
                report.largest_message
            );
            assert!(
                report.most_groups_in_memory <= CACHE + SLICE,
                "{} groups held",
                report.most_groups_in_memory
            );
            assert!(
                report.most_pending_writes <= 3 * CACHE + 2 * SLICE,
                "{} rows pending",
                report.most_pending_writes
            );
        }
        // A restart deletes the keys the ended run had written and no checkpoint held,
        // before it counts them again.
        let counts = crate::kafka::keyed_values(&client, &output, "k", "n").await;
        assert_eq!(counts.len(), KEYS, "windows: {windows}, ended: {ended}");
        assert!(
            counts.values().all(|n| *n == ELEMENTS as i64),
            "windows: {windows}, ended: {ended}: {:?}",
            counts.values().find(|n| **n != ELEMENTS as i64)
        );
    }
}
