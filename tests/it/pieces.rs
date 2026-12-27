//! A step, a one-batch step and an `UNNEST` (in an input batch, in a step, or in a close a
//! batch makes) are each cut into pieces. A job ended or killed between two of them ends with an uninterrupted run's rows, for a GROUP BY, a join side,
//! a HAVING and a MERGE.
//!
//! The kill is a SIGKILL of this test binary, re-run as the job's process.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.
#![cfg(unix)]

use crate::kafka::{broker, config, create_topic, read_all, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

const DAY0: i64 = 1_796_860_800_000;
/// The most rows of input an instance takes at once (`SLICE_ROWS`).
const SLICE: usize = 10_000;
/// How much work a test's input holds: the windows of one key or the keys of the one-batch
/// input, and the lengths of the `UNNEST` input's lists.
#[derive(Clone, Copy)]
struct Size {
    windows: usize,
    lists: &'static [usize],
}

/// Enough for a few pieces, one list of each input being empty or short.
const SMALL: Size = Size {
    windows: 6_000,
    lists: &[12_000, 0, 12_000, 7],
};
/// Far more due work than the cache holds.
const LARGE: Size = Size {
    windows: 100_000,
    lists: &[100_000, 0, 7],
};
/// The timers of a step taken at once.
const CHUNK: usize = 1_000;
/// The entries kept in memory.
const CACHE: usize = 500;

const CHILD: &str = "KORAL_PIECES_CHILD";
const CHILD_SCRIPT: &str = "KORAL_PIECES_SCRIPT";
const MARKER: &str = "KORAL_PIECES_MARKER";
const TEST: &str = "pieces::a_job_killed_between_pieces_ends_with_an_uninterrupted_run_s_rows";

/// What a job works through in pieces.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Input {
    /// Every window of one key, all due at the end of the input.
    OneKey,
    /// Windows of many keys, grouped behind a filter by a key the windows do not give.
    OneBatch,
    /// Lists that `UNNEST` in a stage held together by a state table used on both sides.
    Unnest,
    /// The same stage with a window before the `UNNEST`: the lists are what a step's one
    /// chunk closes, and it stops between pieces more than once.
    StepUnnest,
    /// The same, with a list a second and no allowed lateness, so each list's row closes the
    /// window before it in the middle of a batch.
    CloseUnnest,
}

impl Input {
    fn unnests(self) -> bool {
        matches!(self, Input::Unnest | Input::StepUnnest | Input::CloseUnnest)
    }

    /// Whether its pieces are what a stopped step's chunk leaves.
    fn steps_unnest(self) -> bool {
        matches!(self, Input::StepUnnest | Input::CloseUnnest)
    }
}

#[derive(Clone, Copy, Debug)]
enum Query {
    GroupBy,
    JoinSide,
    Having,
    Merge,
}

const INPUTS: [Input; 5] = [
    Input::OneKey,
    Input::OneBatch,
    Input::Unnest,
    Input::StepUnnest,
    Input::CloseUnnest,
];
const QUERIES: [Query; 4] = [Query::GroupBy, Query::JoinSide, Query::Having, Query::Merge];

async fn produce(input: Input, size: Size) -> String {
    let client = Client::new(&broker());
    let name = topic("events");
    create_topic(&name, 1).await;
    let values: Vec<String> = match input {
        Input::OneKey => (0..size.windows)
            .map(|i| format!(r#"{{"k":"g","ts":{}}}"#, DAY0 + i as i64 * 1_000))
            .collect(),
        Input::OneBatch => (0..size.windows)
            .map(|i| format!(r#"{{"k":"x{}-{i}","ts":{}}}"#, i % 3, DAY0 + i as i64 * 1_000))
            .collect(),
        Input::Unnest | Input::StepUnnest | Input::CloseUnnest => size
            .lists
            .iter()
            .enumerate()
            .map(|(i, n)| {
                let apart = if input == Input::CloseUnnest { 1_000 } else { 0 };
                format!(r#"{{"k":"k{i}","n":{n},"ts":{}}}"#, DAY0 + i as i64 * apart)
            })
            .collect(),
    };
    let records: Vec<Record> = values
        .into_iter()
        .map(|value| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(value)),
        })
        .collect();
    for chunk in records.chunks(2_000) {
        client.produce(&name, 0, chunk).await.unwrap();
    }
    name
}

/// The job's script, writing `(id, v)` to `output`.
fn script(input: Input, query: Query, events: &str, output: &str) -> String {
    let columns = match input {
        Input::Unnest | Input::StepUnnest | Input::CloseUnnest => "k STRING NOT NULL, n BIGINT NOT NULL",
        _ => "k STRING NOT NULL",
    };
    // How far behind the watermark stays: with no lateness, windows close as rows arrive.
    let late = if input == Input::CloseUnnest { 0 } else { 365 };
    let tables = format!(
        "CREATE TABLE events ({columns}, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '{late}' DAY)
           WITH ('connector' = 'kafka', 'topic' = '{events}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (id STRING, v BIGINT, PRIMARY KEY (id) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');",
        b = broker()
    );
    // The rows the query reads, as `(id, n)`, and the state it keeps them with.
    let rows = match input {
        Input::OneKey => "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n
               FROM events GROUP BY k, w;
             CREATE VIEW r AS SELECT k AS id, n FROM w;"
            .to_string(),
        Input::OneBatch => "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n
               FROM events GROUP BY k, w;
             CREATE VIEW f AS SELECT k, n FROM w WHERE n > 0;
             CREATE VIEW r AS SELECT SUBSTR(k, 1, 2) AS id, n FROM f;"
            .to_string(),
        // The MERGE before the `UNNEST` and the lookup after it hold them in one stage.
        Input::Unnest | Input::StepUnnest | Input::CloseUnnest => {
            let lists = if input == Input::Unnest {
                "CREATE VIEW l AS SELECT f.source.k AS k, f.source.n AS n FROM first f;"
            } else {
                "CREATE VIEW l AS SELECT f.source.k AS k, TUMBLE(INTERVAL '1' SECOND) AS w, MAX(f.source.n) AS n
                   FROM first f GROUP BY f.source.k, w;"
            };
            format!(
                "CREATE STATE TABLE seen (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
                 CREATE VIEW first AS MERGE INTO seen AS t USING events AS s ON t.k = s.k
                   WHEN MATCHED THEN UPDATE SET v = s.n
                   WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.n)
                   RETURNING source AS source;
                 {lists}
                 CREATE VIEW u AS SELECT k, UNNEST(range(0, n)) AS x FROM l;
                 CREATE VIEW r AS SELECT CONCAT(u.k, '-', CAST(u.x AS STRING)) AS id, 1 AS n
                   FROM u LEFT JOIN seen t ON t.k = u.k;"
            )
        }
    };
    // A continuously updated GROUP BY cannot be followed by the lookup that holds the stage
    // together, so behind an `UNNEST` the GROUP BY and the HAVING are over windows.
    let result = match (input, query) {
        (Input::Unnest | Input::StepUnnest | Input::CloseUnnest, Query::GroupBy) => {
            "CREATE VIEW w AS SELECT id, TUMBLE(INTERVAL '1' SECOND) AS w, SUM(n) AS v FROM r GROUP BY id, w;
             CREATE VIEW res AS SELECT id, v FROM w;"
        }
        (Input::Unnest | Input::StepUnnest | Input::CloseUnnest, Query::Having) => {
            "CREATE VIEW w AS SELECT id, TUMBLE(INTERVAL '1' SECOND) AS w, SUM(n) AS v FROM r
               GROUP BY id, w HAVING SUM(n) > 0;
             CREATE VIEW res AS SELECT id, v FROM w;"
        }
        // Each element merged by itself, in the UNNEST's stage.
        (Input::Unnest | Input::StepUnnest | Input::CloseUnnest, _) => "CREATE VIEW res AS SELECT id, n AS v FROM r;",
        (_, Query::GroupBy | Query::Merge) => "CREATE VIEW res AS SELECT id, SUM(n) AS v FROM r GROUP BY id;",
        (_, Query::JoinSide) => {
            "CREATE VIEW a AS SELECT id, SUM(n) AS s FROM r GROUP BY id;
             CREATE VIEW c AS SELECT id, COUNT(*) AS c FROM r GROUP BY id;
             CREATE VIEW res AS SELECT a.id AS id, a.s * 1000000 + c.c AS v FROM a LEFT JOIN c ON c.id = a.id;"
        }
        (_, Query::Having) => "CREATE VIEW res AS SELECT id, SUM(n) AS v FROM r GROUP BY id HAVING SUM(n) > 0;",
    };
    let insert = match query {
        Query::Merge => {
            "CREATE STATE TABLE totals (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
             CREATE VIEW merged AS MERGE INTO totals AS t USING res AS s ON t.k = s.id
               WHEN MATCHED THEN UPDATE SET v = s.v
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.id, s.v)
               RETURNING source AS source;
             INSERT INTO out SELECT m.source.id, m.source.v FROM merged m;"
        }
        _ => "INSERT INTO out SELECT id, v FROM res;",
    };
    format!("{tables}\n{rows}\n{result}\n{insert}")
}

/// The rows an uninterrupted run ends with.
fn expected(input: Input, query: Query, size: Size) -> BTreeMap<String, Option<i64>> {
    let keys: Vec<(String, i64)> = match input {
        Input::OneKey => vec![("g".to_string(), size.windows as i64)],
        Input::OneBatch => (0..3)
            .map(|i| (format!("x{i}"), (size.windows as i64 + 2 - i) / 3))
            .collect(),
        Input::Unnest | Input::StepUnnest | Input::CloseUnnest => size
            .lists
            .iter()
            .enumerate()
            .flat_map(|(i, &n)| (0..n).map(move |x| (format!("k{i}-{x}"), 1)))
            .collect(),
    };
    keys.into_iter()
        .map(|(key, n)| match query {
            Query::JoinSide => (key, Some(n * 1_000_000 + n)),
            _ => (key, Some(n)),
        })
        .collect()
}

/// The last value written for each id: NULL where the last row is a side's that had not
/// arrived.
async fn last_values(client: &Client, output: &str) -> BTreeMap<String, Option<i64>> {
    read_all(client, output)
        .await
        .into_iter()
        .map(|row| {
            let id = row["id"]
                .as_str()
                .unwrap_or_else(|| panic!("a row without an id: {row}"));
            (id.to_string(), row["v"].as_i64())
        })
        .collect()
}

fn settings(dir: &Path) -> koral::JobConfig {
    let mut settings = config(dir, 3_600_000);
    settings.cores = 1;
    settings.group_cache = CACHE;
    settings.chunk_keys = CHUNK;
    settings
}

/// A point after a checkpoint that holds work not yet run.
fn holds_work(point: &str) -> bool {
    point == "stashed" || point == "parked-committed"
}

static HELD: AtomicBool = AtomicBool::new(false);
static SEEN: AtomicUsize = AtomicUsize::new(0);
/// Set when a run was ended on a checkpoint holding input not yet run.
static STASHED: AtomicBool = AtomicBool::new(false);

/// Set when a run restored what a parked step had left of an `UNNEST`.
static RESTORED: AtomicBool = AtomicBool::new(false);

/// Where a run says it restored such a rest.
const RESTORE: &str = "restored-step-rest";

/// Set while a run is to be cut at a checkpoint holding the rest of a batch, and no other.
static WANT_STASHED: AtomicBool = AtomicBool::new(false);
const CHILD_WANTS_STASHED: &str = "KORAL_PIECES_WANT_STASHED";

/// Whether to cut a run at `point`, which `seen` counts the chances of: the second
/// checkpoint that holds work, or, where a cut must leave input behind and none has yet,
/// the first that does.
fn cuts_here(point: &str, wants_stashed: bool, seen: &AtomicUsize) -> bool {
    if wants_stashed {
        point == "stashed"
    } else {
        holds_work(point) && seen.fetch_add(1, Ordering::SeqCst) == 1
    }
}

/// Hold the job between two pieces, at a checkpoint that holds work.
fn hold(point: &str) -> anyhow::Result<()> {
    if point == RESTORE {
        RESTORED.store(true, Ordering::SeqCst);
    }
    if cuts_here(point, WANT_STASHED.load(Ordering::SeqCst), &SEEN) {
        if point == "stashed" {
            STASHED.store(true, Ordering::SeqCst);
        }
        HELD.store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(500));
    }
    Ok(())
}

/// What cut a run short.
struct Cuts {
    times: usize,
    /// A cut left input in the checkpoint: the rest of a batch that stopped.
    stashed: bool,
    /// A later run restored what a parked step had left of an `UNNEST`.
    restored: bool,
}

/// Run the job, ending it between pieces over and over until it finishes.
async fn run_ended(script: &str, dir: &Path, leaving_input: bool) -> Cuts {
    STASHED.store(false, Ordering::SeqCst);
    RESTORED.store(false, Ordering::SeqCst);
    let mut settings = settings(dir);
    settings.hook = Some(hold);
    let mut ended = 0;
    loop {
        SEEN.store(0, Ordering::SeqCst);
        HELD.store(false, Ordering::SeqCst);
        WANT_STASHED.store(leaving_input && !STASHED.load(Ordering::SeqCst), Ordering::SeqCst);
        let job = koral::plan(script).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let held = settings.clone();
        let running = tokio::spawn(async move { koral::run(job, &held, stopped).await });
        let started = std::time::Instant::now();
        while !HELD.load(Ordering::SeqCst) && !running.is_finished() {
            assert!(started.elapsed() < Duration::from_secs(120), "the job stalled");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if running.is_finished() {
            running.await.unwrap().unwrap();
            return Cuts {
                times: ended,
                stashed: STASHED.load(Ordering::SeqCst),
                restored: RESTORED.load(Ordering::SeqCst),
            };
        }
        running.abort();
        let _ = running.await;
        ended += 1;
        assert!(ended < 200, "the job makes no progress");
    }
}

/// In the child: say a checkpoint holds work, and wait to be killed.
fn mark_and_wait(point: &str) -> anyhow::Result<()> {
    static SEEN: AtomicUsize = AtomicUsize::new(0);
    if point == RESTORE {
        std::fs::write(restored_marker(), point)?;
    }
    if cuts_here(point, std::env::var_os(CHILD_WANTS_STASHED).is_some(), &SEEN) {
        std::fs::write(std::env::var_os(MARKER).expect("a marker"), point)?;
        std::thread::sleep(Duration::from_secs(600));
    }
    Ok(())
}

/// The file a child leaves when it restored a step's rest.
fn restored_marker() -> std::path::PathBuf {
    Path::new(&std::env::var_os(MARKER).expect("a marker")).with_extension("restored")
}

async fn run_child(dir: &Path) {
    let script = std::env::var(CHILD_SCRIPT).unwrap();
    let mut settings = settings(dir);
    settings.hook = Some(mark_and_wait);
    let job = koral::plan(&script).await.expect("the child plans its job");
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    koral::run(job, &settings, stopped)
        .await
        .expect("the child runs its job");
}

/// The job's process, killed and waited for when dropped.
pub(crate) struct Child(pub(crate) std::process::Child);

impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Run the job in a process of its own, killing it between pieces over and over until it
/// finishes.
async fn run_killed(script: &str, dir: &Path, leaving_input: bool) -> Cuts {
    let marker = dir.join("held.marker");
    let mut cuts = Cuts {
        times: 0,
        stashed: false,
        restored: false,
    };
    loop {
        let _ = std::fs::remove_file(&marker);
        let mut command = std::process::Command::new(std::env::current_exe().expect("the test binary's path"));
        command
            .args([TEST, "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD, dir.join("state"))
            .env(CHILD_SCRIPT, script)
            .env(MARKER, &marker)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit());
        if leaving_input && !cuts.stashed {
            command.env(CHILD_WANTS_STASHED, "1");
        }
        let mut child = Child(command.spawn().expect("spawn the child"));
        let started = std::time::Instant::now();
        let status = loop {
            if marker.exists() {
                break None;
            }
            if let Some(status) = child.0.try_wait().unwrap() {
                break Some(status);
            }
            assert!(started.elapsed() < Duration::from_secs(300), "the child stalled");
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        match status {
            Some(status) => {
                assert!(status.success(), "the child failed: {status:?}");
                cuts.restored = marker.with_extension("restored").exists();
                return cuts;
            }
            None => {
                drop(child);
                cuts.stashed |= std::fs::read(&marker).is_ok_and(|point| point == b"stashed");
                cuts.times += 1;
                assert!(cuts.times < 200, "the job makes no progress");
            }
        }
    }
}

/// Every input and query: the rows of an uninterrupted run, and of one ended or killed
/// between pieces.
async fn check(kill: bool) {
    let client = Client::new(&broker());
    for input in INPUTS {
        let events = produce(input, SMALL).await;
        for query in QUERIES {
            // A join of results cannot read a state table, so no join side has an `UNNEST`
            // in a stage that stops.
            if input.unnests() && matches!(query, Query::JoinSide) {
                continue;
            }
            let what = format!("{input:?} {query:?}, killed: {kill}");
            let want = expected(input, query, SMALL);
            let output = topic("uninterrupted");
            create_topic(&output, 1).await;
            let dir = tempfile::tempdir().unwrap();
            let job = koral::plan(&script(input, query, &events, &output))
                .await
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            let (_stop, stopped) = tokio::sync::watch::channel(false);
            koral::run(job, &settings(dir.path()), stopped).await.unwrap();
            assert_eq!(last_values(&client, &output).await, want, "{what}: uninterrupted");

            let output = topic("interrupted");
            create_topic(&output, 1).await;
            let dir = tempfile::tempdir().unwrap();
            let script = script(input, query, &events, &output);
            // An `UNNEST`'s pieces are resumed from what the checkpoint holds of the batch.
            let leaving_input = input == Input::Unnest;
            let cuts = if kill {
                run_killed(&script, dir.path(), leaving_input).await
            } else {
                run_ended(&script, dir.path(), leaving_input).await
            };
            assert!(cuts.times > 1, "{what}: cut short {} times", cuts.times);
            assert!(
                !leaving_input || cuts.stashed,
                "{what}: never ended between two pieces of a batch"
            );
            assert!(
                !input.steps_unnest() || cuts.restored,
                "{what}: no restart found a step's rest in the checkpoint"
            );
            assert_eq!(last_values(&client, &output).await, want, "{what}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_ended_between_pieces_ends_with_an_uninterrupted_run_s_rows() {
    check(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_killed_between_pieces_ends_with_an_uninterrupted_run_s_rows() {
    if let Ok(dir) = std::env::var(CHILD) {
        run_child(Path::new(&dir)).await;
        return;
    }
    check(true).await;
}

/// A step, a one-batch step and an `UNNEST` with far more due work than the cache holds keep
/// their keys in memory and their pending rows within the bound, and write the rows a run
/// with a large cache writes.
#[tokio::test(flavor = "multi_thread")]
async fn work_far_larger_than_the_cache_stays_within_the_bound() {
    const BOUNDED: usize = 10_000;
    let client = Client::new(&broker());
    for input in INPUTS {
        let events = produce(input, LARGE).await;
        let want = expected(input, Query::GroupBy, LARGE);
        for cache in [BOUNDED, 10_000_000] {
            let what = format!("{input:?} with a cache of {cache}");
            let output = topic("bounded");
            create_topic(&output, 1).await;
            let dir = tempfile::tempdir().unwrap();
            let mut settings = config(dir.path(), 3_600_000);
            settings.cores = 1;
            settings.group_cache = cache;
            let job = koral::plan(&script(input, Query::GroupBy, &events, &output))
                .await
                .unwrap();
            let (_stop, stopped) = tokio::sync::watch::channel(false);
            let report = koral::run(job, &settings, stopped).await.unwrap();
            assert_eq!(last_values(&client, &output).await, want, "{what}");
            if cache == BOUNDED {
                assert!(
                    report.most_groups_in_memory <= cache + SLICE,
                    "{what}: {} groups held",
                    report.most_groups_in_memory
                );
                assert!(
                    report.most_pending_writes <= 3 * cache + 2 * SLICE,
                    "{what}: {} rows pending",
                    report.most_pending_writes
                );
            }
        }
    }
}

/// The writes of a row-wise stage's `UNNEST` count against the bound though a condition of
/// the stage drops every row afterwards: many lists, each shorter than a piece.
#[tokio::test(flavor = "multi_thread")]
async fn writes_of_rows_a_condition_drops_stay_within_the_bound() {
    const LISTS: usize = 20;
    const ELEMENTS: usize = 3_000;
    let client = Client::new(&broker());
    let events = topic("events");
    create_topic(&events, 1).await;
    let records: Vec<Record> = (0..LISTS)
        .map(|i| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(format!(r#"{{"k":"k{i}","n":{ELEMENTS},"ts":{DAY0}}}"#))),
        })
        .collect();
    client.produce(&events, 0, &records).await.unwrap();
    let output = topic("out");
    create_topic(&output, 1).await;
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL, n BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = '{events}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (id STRING, v BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE seen (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
         CREATE STATE TABLE items (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
         CREATE VIEW first AS MERGE INTO seen AS t USING events AS s ON t.k = s.k
           WHEN MATCHED THEN UPDATE SET v = s.n
           WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.n)
           RETURNING source AS source;
         CREATE VIEW u AS SELECT f.source.k AS k, UNNEST(range(0, f.source.n)) AS x FROM first f;
         CREATE VIEW r AS SELECT CONCAT(u.k, '-', CAST(u.x AS STRING)) AS id FROM u;
         CREATE VIEW m AS MERGE INTO items AS t USING r AS s ON t.k = s.id
           WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.id, 1)
           RETURNING source AS source, new AS new;
         CREATE VIEW none AS SELECT m.source.id AS id, m.new.v AS v FROM m WHERE m.new.v < 0;
         INSERT INTO out SELECT n.id, n.v FROM none n LEFT JOIN seen t ON t.k = n.id;",
        b = broker()
    );
    let dir = tempfile::tempdir().unwrap();
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let report = koral::run(job, &settings(dir.path()), stopped).await.unwrap();
    assert_eq!(report.rows_written, 0);
    assert!(
        report.most_pending_writes <= 3 * CACHE + 2 * SLICE,
        "{} rows pending",
        report.most_pending_writes
    );
    let store = koral::state::StateStore::open(dir.path()).unwrap();
    assert_eq!(store.scan("items").unwrap().len(), LISTS * ELEMENTS);
}

/// An `UNNEST` after a window of a stage held together by a state table: the windows close
/// in one step at the end of the input, or (a window a second) in the middle of an input
/// batch. Either way their rows' `UNNEST` stops between pieces.
#[tokio::test(flavor = "multi_thread")]
async fn unnest_of_rows_a_step_makes_stays_within_the_bound() {
    unnest_after_a_window(0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unnest_of_windows_a_batch_closes_stays_within_the_bound() {
    unnest_after_a_window(1_000).await;
}

/// `apart` is the event time between one list and the next, in milliseconds.
async fn unnest_after_a_window(apart: i64) {
    const LISTS: usize = 20;
    const ELEMENTS: usize = 3_000;
    let client = Client::new(&broker());
    let events = topic("events");
    create_topic(&events, 1).await;
    let records: Vec<Record> = (0..LISTS)
        .map(|i| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(format!(
                r#"{{"k":"k{i}","n":{ELEMENTS},"ts":{}}}"#,
                DAY0 + i as i64 * apart
            ))),
        })
        .collect();
    client.produce(&events, 0, &records).await.unwrap();
    let output = topic("out");
    create_topic(&output, 1).await;
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL, n BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = '{events}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (id STRING, v BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE seen (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
         CREATE STATE TABLE items (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
         CREATE VIEW first AS MERGE INTO seen AS t USING events AS s ON t.k = s.k
           WHEN MATCHED THEN UPDATE SET v = s.n
           WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.n)
           RETURNING source AS source;
         CREATE VIEW w AS SELECT f.source.k AS k, TUMBLE(INTERVAL '1' SECOND) AS w, MAX(f.source.n) AS n
           FROM first f GROUP BY f.source.k, w;
         CREATE VIEW u AS SELECT k, UNNEST(range(0, n)) AS x FROM w;
         CREATE VIEW r AS SELECT CONCAT(u.k, '-', CAST(u.x AS STRING)) AS id FROM u;
         CREATE VIEW m AS MERGE INTO items AS t USING r AS s ON t.k = s.id
           WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.id, 1)
           RETURNING source AS source, new AS new;
         INSERT INTO out SELECT x.source.id, x.new.v FROM m x LEFT JOIN seen t ON t.k = x.source.id;",
        b = broker()
    );
    let dir = tempfile::tempdir().unwrap();
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let report = koral::run(job, &settings(dir.path()), stopped).await.unwrap();
    assert_eq!(report.rows_written, (LISTS * ELEMENTS) as u64);
    assert!(
        report.most_pending_writes <= 3 * CACHE + 2 * SLICE,
        "{} rows pending",
        report.most_pending_writes
    );
    let store = koral::state::StateStore::open(dir.path()).unwrap();
    assert_eq!(store.scan("items").unwrap().len(), LISTS * ELEMENTS);
}
