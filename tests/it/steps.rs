//! A step's rows move in bounded chunks of keys: see `Pipeline::advance` and
//! `STEP_CHUNK_KEYS`. These tests run real jobs against a broker and check that no batch a
//! step hands to its sink or to the operators after it holds more than one chunk's keys,
//! that the rows a job writes are the rows the same job writes with its chunk size above
//! its key count, and that a crash part-way through a step's chunks re-emits the logged
//! keys in chunks and ends with the same rows.

use crate::kafka::{broker, create_topic, read_all, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record, StartOffset};
use koral::pipeline::STEP_CHUNK_KEYS;
use koral::state::StateStore;
use std::collections::BTreeMap;
use std::time::Duration;

const DAY: i64 = 86_400_000;
const HOUR: i64 = 3_600_000;
const MIN: i64 = 60_000;
/// 2026-12-10 00:00 UTC: the day the users' events are on.
const D0: i64 = 1_796_860_800_000;
/// The keys the calendar and session jobs change at one step.
const KEYS: usize = 100_000;
/// The keys the crash test's job has: more than one chunk's, so its re-emit uses several.
const CRASH_KEYS: usize = 30_000;
/// The chunk size a test may set above the work a step has due: the same job, as one batch.
const ONE_BATCH: usize = 1_000_000;

/// One event: a user's value, and when it happened.
struct Event {
    u: String,
    v: i64,
    ts: i64,
}

fn events(from: usize, to: usize, ts: i64) -> Vec<Event> {
    (from..to)
        .map(|i| Event {
            u: format!("u{i:07}"),
            v: 1,
            ts,
        })
        .collect()
}

/// The tick event: its key is filtered out of every GROUP BY, so only its timestamp moves
/// the source's watermark to the next day.
fn tick(ts: i64) -> Event {
    Event {
        u: "tick".to_string(),
        v: 0,
        ts,
    }
}

async fn produce(client: &Client, topic: &str, events: &[Event]) {
    let records: Vec<Record> = events
        .iter()
        .map(|e| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(
                serde_json::json!({"u": e.u, "v": e.v, "ts": e.ts}).to_string(),
            )),
        })
        .collect();
    for chunk in records.chunks(2_000) {
        client.produce(topic, 0, chunk).await.unwrap();
    }
}

/// The job's tables and the calendar views two sides of a join read, and a MERGE of the
/// joined result into `profile_snapshot`, whose returned rows go to `updates`.
fn calendar_job(input: &str, updates: &str, bounded: bool) -> String {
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
         CREATE TABLE updates (u STRING, action STRING, n BIGINT, total BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{updates}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE profile_snapshot (u STRING, n BIGINT, total BIGINT, PRIMARY KEY (u));
         CREATE VIEW daily AS SELECT u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
           FROM events WHERE u <> 'tick' GROUP BY u;
         CREATE VIEW sums AS SELECT u, SUM(v) AS total FROM events WHERE u <> 'tick' GROUP BY u;
         CREATE VIEW combined AS SELECT d.u, d.n, s.total FROM daily d LEFT JOIN sums s ON s.u = d.u;
         CREATE VIEW applied AS MERGE INTO profile_snapshot AS target USING combined AS source
           ON target.u = source.u
           WHEN MATCHED THEN UPDATE SET n = source.n, total = source.total
           WHEN NOT MATCHED THEN INSERT (u, n, total) VALUES (source.u, source.n, source.total)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO updates SELECT r.source.u, r.action, r.new.n, r.new.total FROM applied r;",
        b = broker()
    )
}

/// The same job with a side that groups the session windows a bounded input closes at its
/// end, so one step closes the sessions of every key.
fn session_job(input: &str, updates: &str) -> String {
    format!(
        "CREATE TABLE events (u STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' MINUTE)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE updates (u STRING, action STRING, sessions BIGINT, average DOUBLE)
           WITH ('connector' = 'kafka', 'topic' = '{updates}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE profile_snapshot (u STRING, sessions BIGINT, average DOUBLE, PRIMARY KEY (u));
         CREATE VIEW sessions AS SELECT u, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
           FROM events WHERE u <> 'tick' GROUP BY u, w;
         CREATE VIEW per_user AS SELECT u, COUNT(*) AS sessions, AVG(CAST(n AS DOUBLE)) AS average
           FROM sessions GROUP BY u;
         CREATE VIEW core AS SELECT u, COUNT(*) AS total FROM events WHERE u <> 'tick' GROUP BY u;
         CREATE VIEW combined AS SELECT c.u, p.sessions, p.average FROM core c LEFT JOIN per_user p ON p.u = c.u;
         CREATE VIEW applied AS MERGE INTO profile_snapshot AS target USING combined AS source
           ON target.u = source.u
           WHEN MATCHED THEN UPDATE SET sessions = source.sessions, average = source.average
           WHEN NOT MATCHED THEN INSERT (u, sessions, average)
             VALUES (source.u, source.sessions, source.average)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO updates SELECT r.source.u, r.action, r.new.sessions, r.new.average FROM applied r;",
        b = broker()
    )
}

/// The shared configuration, with the test's chunk size.
fn config(dir: &std::path::Path, interval_ms: u64, chunk_keys: usize) -> koral::JobConfig {
    let mut config = crate::kafka::config(dir, interval_ms);
    config.chunk_keys = chunk_keys;
    config
}

/// The shared configuration with the test's chunk size and group cache.
fn config_with(dir: &std::path::Path, interval_ms: u64, chunk_keys: usize, cache: usize) -> koral::JobConfig {
    let mut config = config(dir, interval_ms, chunk_keys);
    config.group_cache = cache;
    config
}

/// Start an unbounded job whose state is in `dir`, with the test's chunk size and cache.
async fn start_unbounded(
    script: &str,
    dir: &std::path::Path,
    cache: usize,
) -> (
    tokio::sync::watch::Sender<bool>,
    tokio::task::JoinHandle<koral::Result<koral::JobReport>>,
) {
    let job = koral::plan(script).await.unwrap();
    let settings = config_with(dir, 24 * 3_600_000, STEP_CHUNK_KEYS, cache);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(async move { koral::run(job, &settings, stopped).await });
    (stop, running)
}

/// Run a bounded job to its end.
async fn run_bounded(script: &str, dir: &std::path::Path, chunk_keys: usize) -> koral::JobReport {
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    let config = config(dir, 3_600_000, chunk_keys);
    tokio::time::timeout(Duration::from_secs(180), koral::run(job, &config, stopped))
        .await
        .expect("the bounded job should finish")
        .unwrap()
}

/// The rows a topic holds, in the order they were written: one partition, so that is the
/// order the job wrote them in.
async fn stream(client: &Client, output: &str) -> Vec<String> {
    let mut out = Vec::new();
    for value in read_all(client, output).await {
        out.push(
            value
                .as_object()
                .expect("a row")
                .values()
                .map(|v| match v {
                    serde_json::Value::Null => "NULL".to_string(),
                    other => other.to_string(),
                })
                .collect::<Vec<_>>()
                .join("|"),
        );
    }
    out
}

/// The rows written for each key, in the order they were written for that key.
fn per_key(rows: &[String]) -> BTreeMap<String, Vec<String>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in rows {
        let key = row.split('|').next().unwrap().to_string();
        out.entry(key).or_default().push(row.clone());
    }
    out
}

/// The last row written for each key, in key order.
fn latest(rows: &[String]) -> BTreeMap<String, String> {
    let mut latest = BTreeMap::new();
    for row in rows {
        latest.insert(row.split('|').next().unwrap().to_string(), row.clone());
    }
    latest
}

/// `profile_snapshot`'s rows in a stopped job's state directory, as text in key order.
fn snapshot(dir: &std::path::Path, columns: &[datafusion::arrow::datatypes::DataType]) -> BTreeMap<String, String> {
    let store = StateStore::open(dir).unwrap();
    store
        .scan("profile_snapshot")
        .unwrap()
        .into_iter()
        .map(|(_, row)| {
            let values = koral::state::decode(&row, columns).unwrap();
            (
                values[0].to_string(),
                values.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("|"),
            )
        })
        .collect()
}

/// A hundred thousand keys' daily counts all change at one watermark step: the job's sink
/// rows and its snapshot rows are the same as the same job's with the chunk size above the
/// key count, and no batch of the step holds more than one chunk's keys.
#[tokio::test]
async fn a_calendar_step_over_many_keys_writes_the_rows_of_one_batch_in_chunks() {
    use datafusion::arrow::datatypes::DataType;
    let client = Client::new(&broker());
    let (input, updates) = (topic("events"), topic("updates"));
    create_topic(&input, 1).await;
    create_topic(&updates, 1).await;
    let mut all = events(0, KEYS, D0 + HOUR);
    // The next day: every user's daily count falls to nothing at one step.
    all.push(tick(D0 + DAY + 2 * HOUR));
    produce(&client, &input, &all).await;

    let script = calendar_job(&input, &updates, true);
    let chunked = tempfile::tempdir().unwrap();
    let one = tempfile::tempdir().unwrap();
    let chunked_report = run_bounded(&script, chunked.path(), STEP_CHUNK_KEYS).await;
    let chunked_rows = stream(&client, &updates).await;
    let chunked_snapshot = snapshot(chunked.path(), &[DataType::Utf8, DataType::Int64, DataType::Int64]);

    for value in read_all(&client, &updates).await {
        let _ = value;
    }
    // The second run reads the same input into a topic of its own, so its rows are its own.
    let one_input = topic("events");
    let one_updates = topic("updates");
    create_topic(&one_input, 1).await;
    create_topic(&one_updates, 1).await;
    produce(&client, &one_input, &all).await;
    let one_report = run_bounded(&calendar_job(&one_input, &one_updates, true), one.path(), ONE_BATCH).await;
    let one_rows = stream(&client, &one_updates).await;
    let one_snapshot = snapshot(one.path(), &[DataType::Utf8, DataType::Int64, DataType::Int64]);

    assert_eq!(chunked_snapshot.len(), KEYS, "every key is in the snapshot");
    assert_eq!(
        chunked_rows.len(),
        2 * KEYS,
        "each key is inserted once and updated once"
    );
    assert_eq!(
        per_key(&chunked_rows),
        per_key(&one_rows),
        "the sink's rows per key, in the order they were written"
    );
    assert_eq!(chunked_snapshot, one_snapshot, "the snapshot's rows");
    assert!(
        chunked_report.largest_step_batch <= STEP_CHUNK_KEYS,
        "a chunked step held {} rows at once",
        chunked_report.largest_step_batch
    );
    assert!(
        one_report.largest_step_batch > STEP_CHUNK_KEYS,
        "the comparison run held only {} rows at once, so it did not prove the bound",
        one_report.largest_step_batch
    );
}

/// The same with a session-window side: the bounded input's end closes every user's
/// session at one step, and the joined, merged rows are the chunk size above the key
/// count's.
#[tokio::test]
async fn a_session_window_step_over_many_keys_writes_the_rows_of_one_batch_in_chunks() {
    use datafusion::arrow::datatypes::DataType;
    let client = Client::new(&broker());
    let (input, updates) = (topic("events"), topic("updates"));
    create_topic(&input, 1).await;
    create_topic(&updates, 1).await;
    // Everyone's two events are inside one session, and every session is still open when
    // the input ends, so the end-of-time advance closes them all at one step.
    let mut all = events(0, KEYS, D0 + HOUR);
    all.extend(events(0, KEYS, D0 + HOUR + 5 * MIN));
    produce(&client, &input, &all).await;

    let chunked = tempfile::tempdir().unwrap();
    let one = tempfile::tempdir().unwrap();
    let chunked_report = run_bounded(&session_job(&input, &updates), chunked.path(), STEP_CHUNK_KEYS).await;
    let chunked_rows = stream(&client, &updates).await;
    let chunked_snapshot = snapshot(chunked.path(), &[DataType::Utf8, DataType::Int64, DataType::Float64]);

    let one_input = topic("events");
    let one_updates = topic("updates");
    create_topic(&one_input, 1).await;
    create_topic(&one_updates, 1).await;
    produce(&client, &one_input, &all).await;
    let one_report = run_bounded(&session_job(&one_input, &one_updates), one.path(), ONE_BATCH).await;
    let one_rows = stream(&client, &one_updates).await;
    let one_snapshot = snapshot(one.path(), &[DataType::Utf8, DataType::Int64, DataType::Float64]);

    assert_eq!(chunked_snapshot.len(), KEYS, "every key is in the snapshot");
    assert_eq!(
        per_key(&chunked_rows),
        per_key(&one_rows),
        "the sink's rows per key, in the order they were written"
    );
    assert_eq!(chunked_snapshot, one_snapshot, "the snapshot's rows");
    assert!(
        chunked_report.largest_step_batch <= STEP_CHUNK_KEYS,
        "a chunked step held {} rows at once",
        chunked_report.largest_step_batch
    );
    assert!(
        one_report.largest_step_batch > STEP_CHUNK_KEYS,
        "the comparison run held only {} rows at once, so it did not prove the bound",
        one_report.largest_step_batch
    );
}

/// Writing a keyed sink's latest row per key.
async fn keyed_table(client: &Client, output: &str) -> BTreeMap<String, String> {
    latest(&stream(client, output).await)
}

/// Wait until a topic holds at least `rows` records, or fail with what the job said if it
/// stopped first.
async fn until_rows_while(
    client: &Client,
    output: &str,
    rows: i64,
    job: &mut tokio::task::JoinHandle<koral::Result<koral::JobReport>>,
) {
    for i in 0..6_000 {
        let at = client.resolve_offset(output, 0, StartOffset::Latest).await.unwrap();
        if i % 50 == 0 {
            eprintln!("waiting for {output}: {at} of {rows} rows");
        }
        if at >= rows {
            return;
        }
        if job.is_finished() {
            match job.await.unwrap() {
                Ok(report) => panic!("the job stopped before {output} reached {rows} rows: {report:?}"),
                Err(error) => panic!("the job failed before {output} reached {rows} rows: {error:#}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{output} never reached {rows} rows");
}

/// A job killed after its log holds more than a chunk's keys re-emits them in chunks on
/// restart, and its final rows are an uninterrupted run's.
#[tokio::test]
async fn a_crash_mid_step_re_emits_its_logged_keys_in_chunks() {
    let client = Client::new(&broker());
    let (input, updates) = (topic("events"), topic("updates"));
    create_topic(&input, 1).await;
    create_topic(&updates, 1).await;
    let keys = CRASH_KEYS;
    let dir = tempfile::tempdir().unwrap();
    let settings = config(dir.path(), 24 * 3_600_000, STEP_CHUNK_KEYS);

    // The first wave is written, then the job stops cleanly and checkpoints: the
    // checkpoint holds every key's row, so the restart's re-emit writes rows for them.
    produce(&client, &input, &events(0, keys, D0 + HOUR)).await;
    let job = koral::plan(&calendar_job(&input, &updates, false)).await.unwrap();
    let (stop1, stopped1) = tokio::sync::watch::channel(false);
    let first = settings.clone();
    let mut running = tokio::spawn(async move { koral::run(job, &first, stopped1).await });
    until_rows_while(&client, &updates, keys as i64, &mut running).await;
    stop1.send(true).unwrap();
    let first = running.await.unwrap().unwrap();
    assert!(first.checkpoints > 0, "the clean stop checkpointed: {first:?}");

    // A second wave of the same keys is read after that checkpoint and before any other:
    // each key's row in the checkpoint, and its key in the log.
    produce(&client, &input, &events(0, keys, D0 + 2 * HOUR)).await;
    let job = koral::plan(&calendar_job(&input, &updates, false)).await.unwrap();
    let (stop2, stopped2) = tokio::sync::watch::channel(false);
    let second = settings.clone();
    let mut running = tokio::spawn(async move { koral::run(job, &second, stopped2).await });
    until_rows_while(&client, &updates, 2 * keys as i64, &mut running).await;
    running.abort();
    let _ = running.await;
    let _ = stop2.send(true);
    let logged = StateStore::open(dir.path()).unwrap().written("0.0").unwrap();
    assert!(
        logged.len() > STEP_CHUNK_KEYS,
        "the log holds {} keys, not more than one chunk's",
        logged.len()
    );

    // The restart writes the checkpoint's row for every logged key in chunks, replays the
    // second wave, and then the tick moves the watermark a day on and changes every key
    // at one step.
    produce(&client, &input, &[tick(D0 + DAY + 3 * HOUR)]).await;
    let job = koral::plan(&calendar_job(&input, &updates, false)).await.unwrap();
    let (stop3, stopped3) = tokio::sync::watch::channel(false);
    let third = settings.clone();
    let mut restart = tokio::spawn(async move { koral::run(job, &third, stopped3).await });
    // The first wave's inserts, the second's updates, the re-emit, the replay and the
    // step.
    until_rows_while(&client, &updates, 5 * keys as i64, &mut restart).await;
    let _ = stop3.send(true);
    let restart = match restart.await.unwrap() {
        Ok(report) => report,
        Err(error) => panic!("the restarted job failed: {error:#}"),
    };

    // An uninterrupted run of the same job writes the same rows per key.
    let (again_input, again_updates) = (topic("events"), topic("updates"));
    create_topic(&again_input, 1).await;
    create_topic(&again_updates, 1).await;
    let mut all = events(0, keys, D0 + HOUR);
    all.extend(events(0, keys, D0 + 2 * HOUR));
    all.push(tick(D0 + DAY + 3 * HOUR));
    produce(&client, &again_input, &all).await;
    let again = tempfile::tempdir().unwrap();
    run_bounded(
        &calendar_job(&again_input, &again_updates, true),
        again.path(),
        STEP_CHUNK_KEYS,
    )
    .await;

    assert!(
        restart.rows_written > 2 * STEP_CHUNK_KEYS as u64,
        "the restart wrote only {} rows",
        restart.rows_written
    );
    assert!(
        restart.largest_step_batch <= STEP_CHUNK_KEYS,
        "a restart step held {} rows at once",
        restart.largest_step_batch
    );
    assert_eq!(
        keyed_table(&client, &updates).await,
        keyed_table(&client, &again_updates).await,
        "every key's final row"
    );
    assert!(
        StateStore::open(dir.path()).unwrap().written("0.0").unwrap().is_empty(),
        "the checkpoint cleared the log"
    );
}

/// A step over more keys than the cache holds keeps the groups in memory within the cache
/// plus one chunk per side, the state writes within a chunk's keys times the writers per
/// key, and checkpoints between its chunks: the second run's day-rollover step changes
/// every key at once.
#[tokio::test]
async fn a_step_over_many_keys_keeps_groups_and_pending_writes_within_the_cache_and_one_chunk() {
    use datafusion::arrow::datatypes::DataType;
    let client = Client::new(&broker());
    let (input, updates) = (topic("events"), topic("updates"));
    create_topic(&input, 1).await;
    create_topic(&updates, 1).await;
    const CACHE: usize = 1_000;
    let dir = tempfile::tempdir().unwrap();
    let script = calendar_job(&input, &updates, false);

    // First run: every key's insert is written and checkpointed, then the job stops.
    produce(&client, &input, &events(0, KEYS, D0 + HOUR)).await;
    let (stop1, mut running) = start_unbounded(&script, dir.path(), CACHE).await;
    until_rows_while(&client, &updates, KEYS as i64, &mut running).await;
    stop1.send(true).unwrap();
    let first = running.await.unwrap().unwrap();
    assert!(first.checkpoints > 0, "the clean stop checkpointed: {first:?}");

    // The tick moves the watermark a day on: every key changes at one step, and the two
    // group sides hold ten chunks of keys, each larger than the cache.
    produce(&client, &input, &[tick(D0 + DAY + 2 * HOUR)]).await;
    let (stop2, mut running) = start_unbounded(&script, dir.path(), CACHE).await;
    until_rows_while(&client, &updates, 2 * KEYS as i64, &mut running).await;
    stop2.send(true).unwrap();
    let step = running.await.unwrap().unwrap();
    eprintln!("the largest stored input: {} rows", step.largest_stash);

    // Two group sides: each instance holds at most its shared cache share plus one chunk.
    let cores = crate::kafka::test_cores();
    let share = if CACHE == 0 { 0 } else { (CACHE / cores).max(1) };
    assert!(
        step.most_groups_in_memory <= 2 * (share + STEP_CHUNK_KEYS),
        "the step held {} groups in memory",
        step.most_groups_in_memory
    );
    // At this point (after the chunk, before its hand-off and the checkpoint that
    // follows) the overlay holds the MERGE target's rows; the group rows and due rows are
    // added by that checkpoint's snapshot. The bound allows for every per-key writer
    // whether measured before or after it, and the observed value is one chunk.
    assert!(
        step.most_pending_writes <= 5 * STEP_CHUNK_KEYS + 1_000,
        "the step held {} pending writes",
        step.most_pending_writes
    );
    let chunks_per_instance = KEYS.div_ceil(cores * STEP_CHUNK_KEYS).max(2);
    assert!(
        step.checkpoints >= (chunks_per_instance - 1) as u64,
        "the step committed only {} checkpoints between its chunks",
        step.checkpoints
    );

    // The rows are the same job's run as one batch over the whole input.
    let (one_input, one_updates) = (topic("events"), topic("updates"));
    create_topic(&one_input, 1).await;
    create_topic(&one_updates, 1).await;
    let mut all = events(0, KEYS, D0 + HOUR);
    all.push(tick(D0 + DAY + 2 * HOUR));
    produce(&client, &one_input, &all).await;
    let one = tempfile::tempdir().unwrap();
    run_bounded(&calendar_job(&one_input, &one_updates, true), one.path(), ONE_BATCH).await;
    assert_eq!(
        keyed_table(&client, &updates).await,
        keyed_table(&client, &one_updates).await,
        "every key's final row"
    );
    assert_eq!(
        snapshot(dir.path(), &[DataType::Utf8, DataType::Int64, DataType::Int64]),
        snapshot(one.path(), &[DataType::Utf8, DataType::Int64, DataType::Int64]),
        "the snapshot's rows"
    );
}

/// A job whose day step re-evaluates every key to the row it already has: a page's day
/// count changes at the boundary, but the user's row (the lifetime maximum) does not.
fn unchanged_day_job(input: &str, updates: &str) -> String {
    format!(
        "CREATE TABLE events (u STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
         CREATE TABLE updates (u STRING, action STRING, total BIGINT, big BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{updates}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE profile_snapshot (u STRING, total BIGINT, big BIGINT, PRIMARY KEY (u));
         CREATE VIEW per_page AS SELECT u, v, SUM(v) AS total,
             COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS today
           FROM events WHERE u <> 'tick' GROUP BY u, v;
         CREATE VIEW per_user AS SELECT u, MAX(total) AS total,
             COUNT(*) FILTER (WHERE today > 100) AS big
           FROM per_page GROUP BY u;
         CREATE VIEW applied AS MERGE INTO profile_snapshot AS target USING per_user AS source
           ON target.u = source.u
           WHEN MATCHED THEN UPDATE SET total = source.total, big = source.big
           WHEN NOT MATCHED THEN INSERT (u, total, big) VALUES (source.u, source.total, source.big)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO updates SELECT r.source.u, r.action, r.new.total, r.new.big FROM applied r;",
        b = broker()
    )
}

/// A step whose due keys re-evaluate to the rows they already have still returns its
/// chunks (which carry no rows), so the job checkpoints between them and bounds memory.
#[tokio::test]
async fn a_step_with_empty_chunks_still_checkpoints_and_bounds_memory() {
    let client = Client::new(&broker());
    let (input, updates) = (topic("events"), topic("updates"));
    create_topic(&input, 1).await;
    create_topic(&updates, 1).await;
    const CACHE: usize = 1_000;
    const KEYS: usize = 30_000;
    let dir = tempfile::tempdir().unwrap();
    let script = unchanged_day_job(&input, &updates);

    // The inserts: each user's lifetime maximum is written.
    produce(&client, &input, &events(0, KEYS, D0 + HOUR)).await;
    let (stop, mut running) = start_unbounded(&script, dir.path(), CACHE).await;
    until_rows_while(&client, &updates, KEYS as i64, &mut running).await;
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();

    // The next day's rollover changes each page's day count, so every user's group is
    // re-evaluated; the row it selects stays the same, so each chunk is empty and the
    // cache rule still checkpoints after it.
    produce(&client, &input, &[tick(D0 + DAY + 2 * HOUR)]).await;
    let (stop, running) = start_unbounded(&script, dir.path(), CACHE).await;
    for _ in 0..600 {
        if running.is_finished() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.send(true).unwrap();
    let day = running.await.unwrap().unwrap();
    eprintln!("the largest stored input: {} rows", day.largest_stash);
    assert_eq!(day.rows_written, 0, "the day's step changed no user: {day:?}");
    assert!(
        day.checkpoints >= 2,
        "the step committed {} checkpoints between its three chunks: {day:?}",
        day.checkpoints
    );
    assert!(
        day.most_groups_in_memory <= 2 * (CACHE + STEP_CHUNK_KEYS),
        "the empty step held {} groups in memory",
        day.most_groups_in_memory
    );
}

/// A batch that changes a GROUP BY but writes no row still reaches a checkpoint: a
/// `HAVING` that hides every row must not leave the cache and the offsets unrecorded.
#[tokio::test]
async fn a_batch_that_writes_no_row_still_checkpoints() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    const KEYS: usize = 5_000;
    // Five events for each key, next to each other, so the slice a source takes of a fetch
    // holds all of a key's: no key satisfies COUNT(*) < 4 in any batch, and no row is
    // written.
    let all: Vec<_> = (0..KEYS)
        .flat_map(|key| (0..5).flat_map(move |_| events(key, key + 1, D0 + HOUR)))
        .collect();
    produce(&client, &input, &all).await;
    let script = format!(
        "CREATE TABLE events (u STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (u STRING, n BIGINT, PRIMARY KEY (u) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         INSERT INTO out SELECT u, COUNT(*) AS n FROM events GROUP BY u HAVING COUNT(*) < 4;",
        b = broker()
    );
    let dir = tempfile::tempdir().unwrap();
    // A cache below the key count: the cache rule must checkpoint a batch that wrote no
    // row, or the groups would grow past it with nothing trimming them.
    let config = config_with(dir.path(), 3_600_000, STEP_CHUNK_KEYS, 1_000);
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let report = koral::run(job, &config, stopped).await.unwrap();
    assert_eq!(report.rows_read, 5 * KEYS as u64, "every event was read");
    assert_eq!(report.rows_written, 0, "no key satisfies the HAVING");
    assert!(
        report.checkpoints >= 1,
        "the batch changed every group but the job did not checkpoint and trim: {report:?}"
    );
}

/// A completed bounded run checkpoints the end of time; records added after it must
/// still be processed and their windows closed on the next run, not suppressed by the
/// pipeline watermark left at MAX.
#[tokio::test]
async fn a_restart_after_a_finished_bounded_run_reads_records_added_later() {
    use datafusion::arrow::datatypes::DataType;
    let client = Client::new(&broker());
    let (input, updates) = (topic("events"), topic("updates"));
    create_topic(&input, 1).await;
    create_topic(&updates, 1).await;
    let dir = tempfile::tempdir().unwrap();
    // First wave: one session per key, then the bounded source finishes and its end of
    // time closes every session.
    produce(&client, &input, &events(0, KEYS, D0 + HOUR)).await;
    run_bounded(&session_job(&input, &updates), dir.path(), STEP_CHUNK_KEYS).await;
    assert_eq!(
        keyed_table(&client, &updates).await.len(),
        KEYS,
        "the first wave's keys are written"
    );
    // Second wave: new keys, appended after the checkpoint.
    produce(&client, &input, &events(KEYS, 2 * KEYS, D0 + 2 * HOUR)).await;
    run_bounded(&session_job(&input, &updates), dir.path(), STEP_CHUNK_KEYS).await;

    // A fresh run over both waves is the comparison.
    let (again_input, again_updates) = (topic("events"), topic("updates"));
    create_topic(&again_input, 1).await;
    create_topic(&again_updates, 1).await;
    let mut all = events(0, KEYS, D0 + HOUR);
    all.extend(events(KEYS, 2 * KEYS, D0 + 2 * HOUR));
    produce(&client, &again_input, &all).await;
    let again = tempfile::tempdir().unwrap();
    run_bounded(
        &session_job(&again_input, &again_updates),
        again.path(),
        STEP_CHUNK_KEYS,
    )
    .await;
    // The MERGE's action differs by history: the first run's keys get their final row
    // from its end-of-time step (an update), while the fresh run closes the first wave's
    // sessions inside the input batch (an insert). Compare the row's values: its key,
    // sessions and average.
    let values = |rows: BTreeMap<String, String>| {
        rows.into_iter()
            .map(|(key, row)| {
                let fields: Vec<&str> = row.split('|').collect();
                (key, format!("{}|{}|{}", fields[0], fields[2], fields[3]))
            })
            .collect::<BTreeMap<_, _>>()
    };
    let got = values(keyed_table(&client, &updates).await);
    let want = values(keyed_table(&client, &again_updates).await);
    let diff: Vec<_> = got
        .iter()
        .filter(|(k, v)| want.get(*k) != Some(*v))
        .take(3)
        .map(|(k, v)| (k.clone(), v.clone(), want.get(k).cloned()))
        .collect();
    assert_eq!(
        got, want,
        "every key's final row, including the keys added after the first run finished; first differences: {diff:?}"
    );
    assert_eq!(
        snapshot(dir.path(), &[DataType::Utf8, DataType::Int64, DataType::Float64]),
        snapshot(again.path(), &[DataType::Utf8, DataType::Int64, DataType::Float64]),
        "the snapshot's rows"
    );
}

/// A job killed between two chunks of one step: the logged chunks' keys re-emit on
/// restart, the step replays, and the final rows are an uninterrupted run's.
#[tokio::test]
async fn a_crash_between_a_step_s_chunks_re_emits_and_ends_with_the_same_rows() {
    let client = Client::new(&broker());
    let (input, updates) = (topic("events"), topic("updates"));
    create_topic(&input, 1).await;
    create_topic(&updates, 1).await;
    let keys = KEYS;
    // Small enough that the day-rollover step is many chunks, so a poll can stop the job
    // between two of them.
    let chunk = 5_000;
    let dir = tempfile::tempdir().unwrap();
    let settings = config(dir.path(), 24 * 3_600_000, chunk);

    // The inserts are written and checkpointed, so the restart's re-emit has their rows.
    produce(&client, &input, &events(0, keys, D0 + HOUR)).await;
    let job = koral::plan(&calendar_job(&input, &updates, false)).await.unwrap();
    let (stop1, stopped1) = tokio::sync::watch::channel(false);
    let first = settings.clone();
    let mut running = tokio::spawn(async move { koral::run(job, &first, stopped1).await });
    until_rows_while(&client, &updates, keys as i64, &mut running).await;
    stop1.send(true).unwrap();
    let first = running.await.unwrap().unwrap();
    assert!(first.checkpoints > 0, "the clean stop checkpointed: {first:?}");

    // The tick moves the watermark a day on, so every key changes in one step. Stop once
    // the first chunk of that step is written, before the step finishes.
    produce(&client, &input, &[tick(D0 + DAY + 2 * HOUR)]).await;
    let job = koral::plan(&calendar_job(&input, &updates, false)).await.unwrap();
    let (stop2, stopped2) = tokio::sync::watch::channel(false);
    let second = settings.clone();
    let mut running = tokio::spawn(async move { koral::run(job, &second, stopped2).await });
    until_rows_while(&client, &updates, (keys + chunk) as i64, &mut running).await;
    running.abort();
    let _ = running.await;
    let _ = stop2.send(true);
    let logged = StateStore::open(dir.path()).unwrap().written("0.0").unwrap();
    assert!(
        !logged.is_empty() && logged.len() < keys,
        "the step wrote {} of {keys} keys: it must have been stopped part-way",
        logged.len()
    );

    // The restart re-emits the logged chunks (their checkpoint rows), replays the tick and
    // runs the step again.
    let job = koral::plan(&calendar_job(&input, &updates, false)).await.unwrap();
    let (stop3, stopped3) = tokio::sync::watch::channel(false);
    let third = settings.clone();
    let mut restart = tokio::spawn(async move { koral::run(job, &third, stopped3).await });
    until_rows_while(&client, &updates, 2 * keys as i64, &mut restart).await;
    let _ = stop3.send(true);
    restart.await.unwrap().unwrap();

    // An uninterrupted run of the same job writes the same rows per key.
    let (again_input, again_updates) = (topic("events"), topic("updates"));
    create_topic(&again_input, 1).await;
    create_topic(&again_updates, 1).await;
    let mut all = events(0, keys, D0 + HOUR);
    all.push(tick(D0 + DAY + 2 * HOUR));
    produce(&client, &again_input, &all).await;
    let again = tempfile::tempdir().unwrap();
    run_bounded(&calendar_job(&again_input, &again_updates, true), again.path(), chunk).await;
    assert_eq!(
        keyed_table(&client, &updates).await,
        keyed_table(&client, &again_updates).await,
        "every key's final row"
    );
}
