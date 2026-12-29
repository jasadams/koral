//! A step killed part-way, or killed while its restart drains and re-emits, ends with an
//! uninterrupted run's rows; and two INSERTs on one source both have their batch when the
//! first one's step checkpoints mid-way.
//!
//! The test binary re-runs itself as the job's process, so the kill is a SIGKILL that
//! leaves what the process had handed to the OS.
#![cfg(unix)]

use crate::kafka::{broker, create_topic, read_all, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record, StartOffset};
use koral::state::StateStore;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Set on the child: the job to run and the state directory to run it into.
const CHILD: &str = "KORAL_STEP_KILL_CHILD";
const CHILD_JOB: &str = "KORAL_STEP_KILL_JOB";
const CHILD_INPUT: &str = "KORAL_STEP_KILL_INPUT";
const CHILD_OUTPUT: &str = "KORAL_STEP_KILL_OUTPUT";
const CHILD_OUTPUT2: &str = "KORAL_STEP_KILL_OUTPUT2";
/// The test the child runs, as this binary addresses it.
const TEST: &str = "step_kill::a_step_killed_mid_way_or_during_its_restart_ends_with_an_uninterrupted_run_s_rows";

const DAY: i64 = 86_400_000;
const HOUR: i64 = 3_600_000;
/// 2026-12-10 00:00 UTC.
const D0: i64 = 1_796_860_800_000;
/// The keys the job's calendar step changes at once.
const KEYS: usize = 30_000;
/// The keys one chunk of a step carries in this test.
const CHUNK: usize = 2_000;
/// The groups each side keeps in memory.
const CACHE: usize = 1_000;
/// The checkpoint interval: long, so only the cache rule checkpoints inside a step.
const INTERVAL: Duration = Duration::from_secs(60);
/// Hang guard for waits on the child's progress: far above any normal run, only catches
/// a stalled child.
const STEP_KILL_HANG_GUARD: Duration = Duration::from_secs(300);

/// The calendar job: two sides (a calendar GROUP BY and a sum), a join, a MERGE into a
/// state table, and its RETURNING rows to a stream.
fn calendar_script(input: &str, output: &str) -> String {
    format!(
        "CREATE TABLE events (u STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
         CREATE TABLE updates (u STRING, action STRING, n BIGINT, total BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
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

/// The calendar job with a session window side: the tick makes every key's calendar count
/// due in one step and closes every key's session in the same step, so a step holds window
/// work in an earlier stage of one lane while the calendar GROUP BY of another lane is
/// mid-step, and a park gives the closed sessions back to their window.
fn window_script(input: &str, output: &str) -> String {
    format!(
        "CREATE TABLE events (u STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
         CREATE TABLE updates (u STRING, action STRING, n BIGINT, total BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE profile_snapshot (u STRING, n BIGINT, total BIGINT, PRIMARY KEY (u));
         CREATE VIEW daily AS SELECT u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
           FROM events WHERE u <> 'tick' GROUP BY u;
         CREATE VIEW sessions AS SELECT u, SESSION(INTERVAL '30' MINUTE) AS w, SUM(v) AS spent
           FROM events WHERE u <> 'tick' GROUP BY u, w;
         CREATE VIEW sums AS SELECT u, SUM(spent) AS total FROM sessions GROUP BY u;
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

/// Two INSERTs on one source, each a calendar GROUP BY (so each has work at the same
/// watermark), into keyed sinks of their own. The tick is a key of both, so an INSERT
/// whose batch was skipped loses its row.
fn two_insert_script(input: &str, output: &str, output2: &str) -> String {
    format!(
        "CREATE TABLE events (u STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
         CREATE TABLE first (u STRING, n BIGINT, PRIMARY KEY (u) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE TABLE second (u STRING, total BIGINT, PRIMARY KEY (u) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output2}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW daily AS SELECT u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
           FROM events GROUP BY u;
         CREATE VIEW sums AS SELECT u, SUM(v) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS total
           FROM events GROUP BY u;
         INSERT INTO first SELECT u, n FROM daily;
         INSERT INTO second SELECT u, total FROM sums;",
        b = broker()
    )
}

/// The job the child runs, from its environment.
fn child_script() -> String {
    let input = std::env::var(CHILD_INPUT).unwrap();
    let output = std::env::var(CHILD_OUTPUT).unwrap();
    match std::env::var(CHILD_JOB).unwrap().as_str() {
        "one" => calendar_script(&input, &output),
        "window" => window_script(&input, &output),
        "two" => two_insert_script(&input, &output, &std::env::var(CHILD_OUTPUT2).unwrap()),
        other => panic!("unknown child job {other}"),
    }
}

/// Written by the child when a checkpoint cut inside a parked step has committed, so the
/// parent knows the kill will leave that checkpoint and an unfinished step behind.
const PARKED_COMMIT: &str = "KORAL_STEP_KILL_PARKED_COMMIT";
const PARKED_MARKER: &str = "parked-commit.marker";

fn note_parked_commit(point: &str) -> anyhow::Result<()> {
    if point == "parked-committed"
        && let Some(path) = std::env::var_os(PARKED_COMMIT)
    {
        std::fs::write(path, b"committed")?;
    }
    Ok(())
}

/// Run in the child: the job until it is killed.
async fn run_child(dir: &Path) {
    let script = child_script();
    let config = koral::JobConfig {
        state_dir: dir.to_path_buf(),
        checkpoint_interval: INTERVAL,
        state_store: Default::default(),
        group_cache: CACHE,
        read_buffer_size: koral::connector::DEFAULT_READ_BUFFER_SIZE,
        cores: crate::kafka::test_cores(),
        chunk_keys: CHUNK,
        channel_capacity: 2,
        hook: Some(note_parked_commit),
    };
    let job = koral::plan(&script).await.expect("the child plans its job");
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    koral::run(job, &config, stopped).await.expect("the child runs its job");
}

/// A child process that is stopped on drop, before the test's TempDir is dropped, even
/// when the parent panics.
struct Child {
    process: std::process::Child,
    killed: bool,
}

impl Child {
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.process.try_wait()
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        if !self.killed {
            let _ = self.process.kill();
            let _ = self.process.wait();
            self.killed = true;
        }
    }
}

/// The child's job for this test.
fn start_child(job: &str, dir: &Path, input: &str, output: &str, output2: Option<&str>) -> Child {
    let marker = dir.join(PARKED_MARKER);
    let _ = std::fs::remove_file(&marker);
    let mut command = std::process::Command::new(std::env::current_exe().expect("the test binary's path"));
    command
        .args([TEST, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD, dir)
        .env(CHILD_JOB, job)
        .env(CHILD_INPUT, input)
        .env(CHILD_OUTPUT, output)
        .env(PARKED_COMMIT, &marker)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::inherit());
    if let Some(output2) = output2 {
        command.env(CHILD_OUTPUT2, output2);
    }
    Child {
        process: command.spawn().expect("spawn the child"),
        killed: false,
    }
}

/// A deterministic random source: xorshift64, seeded from the clock and printed once.
struct XorShift(u64);

impl XorShift {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

/// One event: a user's value and when it happened.
fn events(from: usize, to: usize, ts: i64) -> Vec<(String, i64, i64)> {
    (from..to).map(|i| (format!("u{i:07}"), 1, ts)).collect()
}

async fn produce(client: &Client, topic: &str, events: &[(String, i64, i64)]) {
    let records: Vec<Record> = events
        .iter()
        .map(|(u, v, ts)| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(serde_json::json!({"u": u, "v": v, "ts": ts}).to_string())),
        })
        .collect();
    for chunk in records.chunks(2_000) {
        client.produce(topic, 0, chunk).await.unwrap();
    }
}

/// The rows a topic holds so far.
async fn rows(client: &Client, topic: &str) -> i64 {
    client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap()
}

/// Wait until a topic holds `want` rows, failing if the child stops first.
async fn wait_rows(client: &Client, output: &str, want: i64, child: &mut Child, context: &str) {
    let started = std::time::Instant::now();
    loop {
        if rows(client, output).await >= want {
            return;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("{context}: the child stopped before {output} reached {want} rows ({status:?})");
        }
        if started.elapsed() >= STEP_KILL_HANG_GUARD {
            panic!("hang guard: {context}: {output} never reached {want} rows");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Wait until the child has written `want` rows and a parked checkpoint has committed,
/// failing if the child stops first.
async fn wait_parked_commit(client: &Client, output: &str, want: i64, child: &mut Child, dir: &Path, context: &str) {
    let marker = dir.join(PARKED_MARKER);
    let started = std::time::Instant::now();
    loop {
        if rows(client, output).await >= want && marker.exists() {
            return;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("{context}: the child stopped before a parked checkpoint committed ({status:?})");
        }
        if started.elapsed() >= STEP_KILL_HANG_GUARD {
            panic!("hang guard: {context}: no parked checkpoint committed with {want} rows");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// SIGKILL the child and wait for it.
fn kill(child: &mut Child) {
    child.process.kill().expect("kill the child");
    child.process.wait().expect("wait for the child");
    child.killed = true;
}

/// The last row written for each key, in key order. The key column is `u` in these
/// jobs; the row's text is its values in the sink's column order, the same for both runs
/// compared.
fn keyed(rows: &[serde_json::Value]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for row in rows {
        let row = row.as_object().expect("a row");
        let text = row
            .values()
            .map(|v| match v {
                serde_json::Value::Null => "NULL".to_string(),
                other => other.to_string(),
            })
            .collect::<Vec<_>>()
            .join("|");
        let key = row
            .get("u")
            .and_then(|value| value.as_str())
            .expect("a u column")
            .to_string();
        out.insert(key, text);
    }
    out
}

/// `profile_snapshot`'s rows, as text in key order.
fn snapshot(dir: &Path) -> BTreeMap<String, String> {
    use datafusion::arrow::datatypes::DataType;
    let store = StateStore::open(dir).unwrap();
    store
        .scan("profile_snapshot")
        .unwrap()
        .into_iter()
        .map(|(_, row)| {
            let values = koral::state::decode(&row, &[DataType::Utf8, DataType::Int64, DataType::Int64]).unwrap();
            (
                values[0].to_string(),
                values.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("|"),
            )
        })
        .collect()
}

/// The watermarks a checkpoint stored for the stages of the keys under `prefix`
/// (`watermarks/<insert>/<stage>/<instance>`).
fn stored_watermarks(dir: &Path, prefix: &str) -> Vec<i64> {
    let store = StateStore::open(dir).unwrap();
    store
        .meta_keys(prefix)
        .unwrap()
        .iter()
        // The stage's watermark, not the one its channels stood at (which input read ahead
        // takes past the step's).
        .filter(|key| !key.ends_with("/valve"))
        .filter_map(|key| {
            let bytes = store.meta(key).unwrap()?;
            serde_json::from_slice::<Option<i64>>(&bytes).unwrap()
        })
        .collect()
}

/// The checkpoint's own watermark of the job's stages: the highest, which the start-up
/// drain advances to and a parked key's due time is at or below.
fn checkpoint_watermark(dir: &Path) -> Option<i64> {
    stored_watermarks(dir, "watermarks/0.0/").into_iter().max()
}

/// The unfinished work a killed run's store holds at a step to `watermark`: due keys at
/// or below it in any of the job's group tables. A checkpoint taken inside a step stores
/// the keys the step had not run; a finished step's next changes are all above it.
fn due_keys(dir: &Path, watermark: i64) -> usize {
    let store = StateStore::open(dir).unwrap();
    let mut due = 0;
    for insert in ["0.0", "0.0.s0", "0.0.s1", "0.0.1"] {
        due += crate::timers(&store, insert)
            .iter()
            .filter(|&&time| time <= watermark)
            .count();
    }
    due
}

/// How many input rows the job in one [`run_to_rest`] has read, and the hook that counts
/// them. Each test that runs to rest has its own, as tests run side by side.
#[derive(Clone, Copy)]
struct Reading {
    rows: &'static AtomicU64,
    hook: fn(&str) -> anyhow::Result<()>,
}

/// The jobs' one input partition has one source instance, whose count is the job's.
fn note_read(rows: &AtomicU64, point: &str) -> anyhow::Result<()> {
    if let Some(n) = point.strip_prefix("rows-read:") {
        rows.fetch_max(n.parse()?, Ordering::SeqCst);
    }
    Ok(())
}

macro_rules! reading {
    ($name:ident, $rows:ident, $hook:ident) => {
        static $rows: AtomicU64 = AtomicU64::new(0);

        fn $hook(point: &str) -> anyhow::Result<()> {
            note_read(&$rows, point)
        }

        const $name: Reading = Reading {
            rows: &$rows,
            hook: $hook,
        };
    };
}

reading!(CALENDAR_READING, CALENDAR_ROWS, note_calendar_read);
reading!(WINDOW_READING, WINDOW_ROWS, note_window_read);
reading!(TWO_INSERT_READING, TWO_INSERT_ROWS, note_two_insert_read);
reading!(RESTART_STOP_READING, RESTART_STOP_ROWS, note_restart_stop_read);

/// Run the job in this process until it has read all of `input` its checkpoint does not
/// cover, then stop it: a clean stop finishes every step those rows made due, and
/// checkpoints.
async fn run_to_rest(script: &str, dir: &Path, client: &Client, input: &str, reading: Reading) -> koral::JobReport {
    let unread = crate::kill::unread_rows(client, dir, input, 1).await;
    let config = koral::JobConfig {
        state_dir: dir.to_path_buf(),
        checkpoint_interval: INTERVAL,
        state_store: Default::default(),
        group_cache: CACHE,
        read_buffer_size: koral::connector::DEFAULT_READ_BUFFER_SIZE,
        cores: crate::kafka::test_cores(),
        chunk_keys: CHUNK,
        channel_capacity: 2,
        hook: Some(reading.hook),
    };
    reading.rows.store(0, Ordering::SeqCst);
    let job = koral::plan(script).await.unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    let started = std::time::Instant::now();
    while reading.rows.load(Ordering::SeqCst) < unread && !running.is_finished() {
        assert!(
            started.elapsed() < STEP_KILL_HANG_GUARD,
            "hang guard: the job read {} of {unread} unread rows",
            reading.rows.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.send(true).unwrap();
    running.await.unwrap().unwrap()
}

/// Run a job in this process until its first `want` rows are written, then stop it
/// cleanly: the inserts, before the tick that makes the calendar step.
async fn run_until(script: &str, dir: &Path, client: &Client, output: &str, want: i64) {
    let config = koral::JobConfig {
        state_dir: dir.to_path_buf(),
        checkpoint_interval: INTERVAL,
        state_store: Default::default(),
        group_cache: CACHE,
        read_buffer_size: koral::connector::DEFAULT_READ_BUFFER_SIZE,
        cores: crate::kafka::test_cores(),
        chunk_keys: CHUNK,
        channel_capacity: 2,
        hook: None,
    };
    let job = koral::plan(script).await.unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    while rows(client, output).await < want {
        if running.is_finished() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();
}

/// The last row per key of a topic, in key order.
async fn keyed_table(client: &Client, output: &str) -> BTreeMap<String, String> {
    keyed(&read_all(client, output).await)
}

/// The first few keys two keyed results differ on, so a failure names them instead of
/// printing every row.
fn assert_keyed(got: &BTreeMap<String, String>, want: &BTreeMap<String, String>, context: &str) {
    let mut diffs: Vec<String> = Vec::new();
    for (key, row) in got {
        match want.get(key) {
            Some(other) if other == row => {}
            Some(other) => diffs.push(format!("{key}: {row} != {other}")),
            None => diffs.push(format!("{key}: {row} is not in the uninterrupted run")),
        }
    }
    for key in want.keys() {
        if !got.contains_key(key) {
            diffs.push(format!("{key}: missing"));
        }
    }
    let first: Vec<&String> = diffs.iter().take(8).collect();
    assert!(
        diffs.is_empty(),
        "{context}: {} keys differ; the first: {first:?}",
        diffs.len()
    );
}

async fn step_kill_rounds(job: &str, make_script: fn(&str, &str) -> String, what: &str, reading: Reading) {
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_nanos() as u64
        | 1;
    eprintln!("step kill test: seed {seed}");
    let mut random = XorShift(seed);
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("updates"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let script = make_script(&input, &output);

    // The inserts are written and checkpointed, then the tick moves the watermark a day
    // on, so every key changes in one step.
    produce(&client, &input, &events(0, KEYS, D0 + HOUR)).await;
    run_until(&script, dir.path(), &client, &output, KEYS as i64).await;
    produce(&client, &input, &[("tick".to_string(), 0, D0 + DAY + 2 * HOUR)]).await;

    // Round A: kill inside the step, after at least three of its chunks were written, so
    // a checkpoint recorded the tick while the step was unfinished.
    let mut child = start_child(job, dir.path(), &input, &output, None);
    let want = KEYS as i64 + 3 * CHUNK as i64 + random.below(CHUNK as u64) as i64;
    wait_parked_commit(&client, &output, want, &mut child, dir.path(), "round A").await;
    kill(&mut child);
    let offset = {
        let store = StateStore::open(dir.path()).unwrap();
        store
            .offsets()
            .unwrap()
            .get("events")
            .and_then(|p| p.get(&0))
            .copied()
            .unwrap_or(0)
    };
    assert!(
        offset > KEYS as i64,
        "the checkpoint's offset {offset} is not past the tick at {KEYS}: no checkpoint was taken inside the step"
    );
    let w = checkpoint_watermark(dir.path()).expect("the checkpoint stored its source watermark");
    assert!(
        due_keys(dir.path(), w) > 0,
        "the checkpoint holds no unfinished due keys"
    );

    // Round B: kill inside the restart's re-emit and drain.
    let logged = StateStore::open(dir.path()).unwrap().written("0.0").unwrap().len();
    assert!(logged > 0, "the killed step logged no keys");
    let base = rows(&client, &output).await;
    let mut child = start_child(job, dir.path(), &input, &output, None);
    let want = base + logged as i64 + CHUNK as i64 + random.below(CHUNK as u64) as i64;
    wait_rows(&client, &output, want, &mut child, "round B").await;
    kill(&mut child);

    // Rounds C: kill at a random moment of the restart, the re-emit, the drain and the
    // commits.
    for _ in 0..5 {
        let mut child = start_child(job, dir.path(), &input, &output, None);
        tokio::time::sleep(Duration::from_millis(random.below(2_000))).await;
        kill(&mut child);
    }

    // The final run finishes the step, the replay and every logged key.
    run_to_rest(&script, dir.path(), &client, &input, reading).await;
    let logged = StateStore::open(dir.path()).unwrap().written("0.0").unwrap();
    assert!(logged.is_empty(), "the clean stop left {} logged keys", logged.len());

    // An uninterrupted run writes the same rows per key and the same snapshot.
    let (again_input, again_output) = (topic("events"), topic("updates"));
    create_topic(&again_input, 1).await;
    create_topic(&again_output, 1).await;
    let mut all = events(0, KEYS, D0 + HOUR);
    all.push(("tick".to_string(), 0, D0 + DAY + 2 * HOUR));
    produce(&client, &again_input, &all).await;
    let again = tempfile::tempdir().unwrap();
    run_to_rest(
        &make_script(&again_input, &again_output),
        again.path(),
        &client,
        &again_input,
        reading,
    )
    .await;
    assert_keyed(
        &keyed_table(&client, &output).await,
        &keyed_table(&client, &again_output).await,
        what,
    );
    assert_eq!(snapshot(dir.path()), snapshot(again.path()), "the snapshot's rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_step_killed_mid_way_or_during_its_restart_ends_with_an_uninterrupted_run_s_rows() {
    if let Some(dir) = std::env::var_os(CHILD) {
        run_child(Path::new(&dir)).await;
        return;
    }
    step_kill_rounds("one", calendar_script, "the calendar job's rows", CALENDAR_READING).await;
}

/// Fails the job once the window stage's checkpoint inside its step has committed, which
/// leaves the store a kill at that moment would.
fn fail_at_the_window_stage_s_parked_commit(point: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        point != "parked-committed:INSERT 0.0 stage 1 @0",
        "the test's failure after the window stage's parked commit"
    );
    Ok(())
}

/// A restart can leave a later stage behind the sources with nothing marked for a
/// checkpoint: the window stage was cut after its step's last chunk, so it resumes with no
/// work, and only the sources' first watermark moves the join on, by a day for every key.
/// Stopped at once, the job still runs that step and checkpoints it.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_stopped_as_it_restarts_runs_the_step_a_later_stage_was_behind_on() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("updates"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let script = window_script(&input, &output);
    produce(&client, &input, &events(0, KEYS, D0 + HOUR)).await;
    run_until(&script, dir.path(), &client, &output, KEYS as i64).await;
    produce(&client, &input, &[("tick".to_string(), 0, D0 + DAY + 2 * HOUR)]).await;

    // One chunk holds every due window, so the window stage parks with nothing left to do.
    let config = |hook| koral::JobConfig {
        state_dir: dir.path().to_path_buf(),
        checkpoint_interval: INTERVAL,
        state_store: Default::default(),
        group_cache: CACHE,
        read_buffer_size: koral::connector::DEFAULT_READ_BUFFER_SIZE,
        cores: crate::kafka::test_cores(),
        chunk_keys: KEYS,
        channel_capacity: 2,
        hook,
    };
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let failed = koral::run(job, &config(Some(fail_at_the_window_stage_s_parked_commit)), stopped)
        .await
        .expect_err("the hook fails the job");
    assert!(format!("{failed:#}").contains("the test's failure"), "{failed:#}");
    // The join may have logged and sent rows before the failure reached it. A restart
    // re-sends them and removes the logs before anything else; a kill just then leaves
    // this store.
    StateStore::open(dir.path()).unwrap().clear_written().unwrap();
    let new_day = checkpoint_watermark(dir.path()).expect("the window stage's watermark");
    let behind = stored_watermarks(dir.path(), "watermarks/0.0/2/");
    assert!(
        !behind.is_empty() && behind.iter().all(|&watermark| watermark < new_day),
        "the join is not behind {new_day}: {behind:?}"
    );

    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(true);
    koral::run(job, &config(None), stopped).await.unwrap();

    let after = stored_watermarks(dir.path(), "watermarks/0.0/2/");
    assert!(
        !after.is_empty() && after.iter().all(|&watermark| watermark == new_day),
        "the clean stop did not checkpoint the join's step to {new_day}: {after:?}"
    );

    // And its rows are an uninterrupted run's. The snapshot holds only what a checkpoint
    // committed, so it has the new day's counts only if the step ran and was kept.
    let (again_input, again_output) = (topic("events"), topic("updates"));
    create_topic(&again_input, 1).await;
    create_topic(&again_output, 1).await;
    let mut all = events(0, KEYS, D0 + HOUR);
    all.push(("tick".to_string(), 0, D0 + DAY + 2 * HOUR));
    produce(&client, &again_input, &all).await;
    let again = tempfile::tempdir().unwrap();
    run_to_rest(
        &window_script(&again_input, &again_output),
        again.path(),
        &client,
        &again_input,
        RESTART_STOP_READING,
    )
    .await;
    assert_keyed(
        &keyed_table(&client, &output).await,
        &keyed_table(&client, &again_output).await,
        "the stopped job's rows",
    );
    assert_keyed(
        &snapshot(dir.path()),
        &snapshot(again.path()),
        "the stopped job's snapshot",
    );
}

/// The same kills with a session window side: the closed sessions are window work of an
/// earlier stage that a park hands back, while a later stage's calendar GROUP BY is mid-step.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_killed_with_window_work_handed_back_ends_with_an_uninterrupted_run_s_rows() {
    if let Some(dir) = std::env::var_os(CHILD) {
        run_child(Path::new(&dir)).await;
        return;
    }
    step_kill_rounds("window", window_script, "the window job's rows", WINDOW_READING).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_step_that_checkpoints_mid_way_leaves_the_other_insert_s_batch_for_the_restart() {
    if std::env::var_os(CHILD).is_some() {
        return;
    }
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_nanos() as u64
        | 1;
    eprintln!("two insert kill test: seed {seed}");
    let mut random = XorShift(seed);
    let client = Client::new(&broker());
    let (input, first, second) = (topic("events"), topic("first"), topic("second"));
    create_topic(&input, 1).await;
    create_topic(&first, 1).await;
    create_topic(&second, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let script = two_insert_script(&input, &first, &second);

    // One batch carries the events and the tick that moves the watermark to the next day.
    let mut all = events(0, KEYS, D0 + HOUR);
    all.push(("tick".to_string(), 1, D0 + DAY + 2 * HOUR));
    produce(&client, &input, &all).await;

    // Kill after the first INSERT's step checkpointed some of its chunks, before the
    // second INSERT's step ran.
    let mut child = start_child("two", dir.path(), &input, &first, Some(&second));
    let want = KEYS as i64 + 3 * CHUNK as i64 + random.below(CHUNK as u64) as i64;
    wait_parked_commit(&client, &first, want, &mut child, dir.path(), "two INSERTs").await;
    kill(&mut child);
    let offset = {
        let store = StateStore::open(dir.path()).unwrap();
        store
            .offsets()
            .unwrap()
            .get("events")
            .and_then(|p| p.get(&0))
            .copied()
            .unwrap_or(0)
    };
    assert!(
        offset > KEYS as i64,
        "the checkpoint's offset {offset} is not past the whole batch: no checkpoint was taken inside the first step"
    );
    let w = checkpoint_watermark(dir.path()).expect("the checkpoint stored its source watermark");
    assert!(
        due_keys(dir.path(), w) > 0,
        "the checkpoint holds no unfinished due keys"
    );

    // The restart finishes both INSERTs' steps and replays the batch they may not have
    // processed.
    run_to_rest(&script, dir.path(), &client, &input, TWO_INSERT_READING).await;

    // An uninterrupted run of the same job writes the same rows to both sinks.
    let (again_input, again_first, again_second) = (topic("events"), topic("first"), topic("second"));
    create_topic(&again_input, 1).await;
    create_topic(&again_first, 1).await;
    create_topic(&again_second, 1).await;
    produce(&client, &again_input, &all).await;
    let again = tempfile::tempdir().unwrap();
    run_to_rest(
        &two_insert_script(&again_input, &again_first, &again_second),
        again.path(),
        &client,
        &again_input,
        TWO_INSERT_READING,
    )
    .await;
    let first_rows = keyed_table(&client, &first).await;
    let second_rows = keyed_table(&client, &second).await;
    assert_keyed(
        &first_rows,
        &keyed_table(&client, &again_first).await,
        "the first INSERT's rows",
    );
    assert_keyed(
        &second_rows,
        &keyed_table(&client, &again_second).await,
        "the second INSERT's rows",
    );
    assert!(
        first_rows.contains_key("tick") && second_rows.contains_key("tick"),
        "both INSERTs wrote the tick's key (first {}, second {})",
        first_rows.contains_key("tick"),
        second_rows.contains_key("tick")
    );
}
