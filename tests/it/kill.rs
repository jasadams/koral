//! Kill tests at four cores: a job in a child process is SIGKILLed at named points of a
//! checkpoint and of a restart, at random times, and with input still arriving; after the
//! kills, a last run finishes the job, and its keyed results equal an uninterrupted run's.
//!
//! The child's test hook ([`koral::JobConfig::hook`]) prints a marker line when the job
//! reaches the point named in `KORAL_KILL_AT` and then waits there for the kill, so the kill
//! falls inside the window it names.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, create_topic, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record, StartOffset};
use koral::state::StateStore;
use std::collections::BTreeMap;
use std::io::BufRead;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CHILD: &str = "KORAL_KILL_CHILD";
const CHILD_INPUT: &str = "KORAL_KILL_INPUT";
const CHILD_DAILY: &str = "KORAL_KILL_DAILY";
const CHILD_SUMS: &str = "KORAL_KILL_SUMS";
const KILL_AT: &str = "KORAL_KILL_AT";

const DAY: i64 = 86_400_000;
const HOUR: i64 = 3_600_000;
/// Midnight, 2026-12-10 UTC.
const D0: i64 = 1_796_860_800_000;

/// The checkpoint interval and the sizes that make steps long and parkable.
const INTERVAL: Duration = Duration::from_millis(20);
const CHUNK: usize = 50;
const CACHE: usize = 200;
const USERS: usize = 3_000;

/// A calendar count and a session sum per user, into keyed sinks: both have steps at the
/// watermark's day change, and the sessions are windows whose late rows are dropped.
fn script(input: &str, daily: &str, sums: &str, bounded: bool) -> String {
    let b = broker();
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
         CREATE TABLE daily_out (u STRING, n BIGINT, PRIMARY KEY (u) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{daily}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE TABLE sums_out (u STRING, total BIGINT, PRIMARY KEY (u) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{sums}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW daily AS SELECT u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
           FROM events WHERE u <> 'tick' GROUP BY u;
         CREATE VIEW sessions AS SELECT u, SESSION(INTERVAL '30' MINUTE) AS w, SUM(v) AS spent
           FROM events WHERE u <> 'tick' GROUP BY u, w;
         CREATE VIEW sums AS SELECT u, SUM(spent) AS total FROM sessions GROUP BY u;
         INSERT INTO daily_out SELECT u, n FROM daily;
         INSERT INTO sums_out SELECT u, total FROM sums;"
    )
}

fn config(dir: &Path) -> koral::JobConfig {
    koral::JobConfig {
        state_dir: dir.to_path_buf(),
        checkpoint_interval: INTERVAL,
        group_cache: CACHE,
        cores: 4,
        chunk_keys: CHUNK,
        key_group_owners: 1,
        channel_capacity: 2,
        hook: None,
    }
}

static HITS: AtomicU64 = AtomicU64::new(0);

/// The child's hook: at the point `KORAL_KILL_AT` names, say so and wait for the kill.
fn wait_for_the_kill(point: &str) -> anyhow::Result<()> {
    if std::env::var(KILL_AT).is_ok_and(|at| at == point) && HITS.fetch_add(1, Ordering::SeqCst) == 0 {
        // The test harness has printed the test's name without a line end: start a line.
        println!("\nMARKER {point}");
        loop {
            std::thread::sleep(Duration::from_secs(3600));
        }
    }
    Ok(())
}

/// Run in the child: the job, unbounded, until it is killed.
async fn run_child(dir: &Path) {
    let (input, daily, sums) = (
        std::env::var(CHILD_INPUT).unwrap(),
        std::env::var(CHILD_DAILY).unwrap(),
        std::env::var(CHILD_SUMS).unwrap(),
    );
    let mut config = config(dir);
    config.hook = Some(wait_for_the_kill);
    let job = koral::plan(&script(&input, &daily, &sums, false))
        .await
        .expect("the child plans its job");
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    koral::run(job, &config, stopped).await.expect("the child runs its job");
}

/// What a round's child did before it was killed.
struct Round {
    /// The marker line the child printed, if it reached its point.
    marker: Option<String>,
    /// The checkpoint held input that a parked step read ahead.
    stored_input: bool,
}

/// Start the child, kill it at `at` (or after `random` if it names no point, or if the point
/// is not reached in time), and look at what it left.
fn kill_round(
    test: &str,
    dir: &Path,
    input: &str,
    daily: &str,
    sums: &str,
    at: Option<&str>,
    after: Duration,
) -> Round {
    let mut command = std::process::Command::new(std::env::current_exe().expect("the test binary's path"));
    command
        .args([test, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD, dir)
        .env(CHILD_INPUT, input)
        .env(CHILD_DAILY, daily)
        .env(CHILD_SUMS, sums)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null());
    if let Some(at) = at {
        command.env(KILL_AT, at);
    }
    let mut child = command.spawn().expect("spawn the child");
    let stdout = child.stdout.take().expect("the child's stdout");
    let marked = Arc::new(std::sync::Mutex::new(None::<String>));
    let seen = marked.clone();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Some(point) = line.strip_prefix("MARKER ") {
                *seen.lock().unwrap() = Some(point.to_string());
            }
        }
    });
    let started = Instant::now();
    let limit = if at.is_some() { Duration::from_secs(20) } else { after };
    loop {
        if marked.lock().unwrap().is_some() {
            // The child waits at its point: give the instances a moment to settle, then kill.
            std::thread::sleep(Duration::from_millis(20));
            break;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("the child ended by itself ({status:?})");
        }
        if started.elapsed() >= limit {
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    child.kill().expect("kill the child");
    child.wait().expect("wait for the child");
    let marker = marked.lock().unwrap().clone();
    let store = StateStore::open(dir).expect("the killed job's store opens");
    let stored_input = !store.meta_keys("channel/").unwrap().is_empty();
    Round { marker, stored_input }
}

struct XorShift(u64);

impl XorShift {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

fn iso(ms: i64) -> String {
    let secs = ms / 1000;
    let days = secs.div_euclid(86_400);
    let rest = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60
    )
}

async fn produce(client: &Client, input: &str, partition: i32, rows: Vec<(String, i64, i64)>) {
    let records: Vec<Record> = rows
        .into_iter()
        .map(|(u, v, ts)| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(
                serde_json::json!({"u": u, "v": v, "ts": iso(ts)}).to_string(),
            )),
        })
        .collect();
    client.produce(input, partition, &records).await.unwrap();
}

/// Day 1's events for every user and a tick into every partition that moves the watermark
/// into day 2.
async fn first_day(client: &Client, input: &str, partitions: i32) {
    for partition in 0..partitions {
        let mut rows = Vec::new();
        for u in (0..USERS).filter(|u| *u % partitions as usize == partition as usize) {
            for n in 0..3 {
                rows.push((format!("u{u}"), 1, D0 + HOUR + n * 60_000));
            }
        }
        rows.push(("tick".to_string(), 0, D0 + DAY + 2 * HOUR));
        produce(client, input, partition, rows).await;
    }
}

/// The last value per key of a keyed sink's topic (a tombstone deletes the key).
async fn keyed(client: &Client, topic: &str, column: &str) -> BTreeMap<String, i64> {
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
            let key: serde_json::Value = serde_json::from_slice(&record.key.unwrap()).unwrap();
            let key = key["u"].as_str().unwrap().to_string();
            match record.value {
                Some(value) => {
                    let row: serde_json::Value = serde_json::from_slice(&value).unwrap();
                    out.insert(key, row[column].as_i64().unwrap());
                }
                None => {
                    out.remove(&key);
                }
            }
        }
    }
    out
}

/// Run the bounded job over what the input topic holds, to its end.
async fn finish(dir: &Path, input: &str, daily: &str, sums: &str, cores: usize) -> koral::JobReport {
    let mut config = config(dir);
    config.cores = cores;
    config.checkpoint_interval = Duration::from_millis(200);
    let job = koral::plan(&script(input, daily, sums, true)).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    tokio::time::timeout(Duration::from_secs(300), koral::run(job, &config, stopped))
        .await
        .expect("the finishing run ends")
        .unwrap()
}

const TEST: &str =
    "kill::a_job_killed_at_every_point_of_a_checkpoint_and_a_restart_ends_with_an_uninterrupted_runs_rows";
const LATE_TEST: &str = "kill::late_rows_that_straddle_a_kill_are_as_late_as_in_an_uninterrupted_run";

/// Four partitions of input keep arriving while the job is killed at each point of a checkpoint
/// (every instance has cut it, before the commit; after the commit, before the instances are
/// told), while a step is parked, during a restart's re-emit, and at random times. The last run
/// finishes the job: its keyed results equal an uninterrupted run's.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_killed_at_every_point_of_a_checkpoint_and_a_restart_ends_with_an_uninterrupted_runs_rows() {
    if let Some(dir) = std::env::var_os(CHILD) {
        run_child(Path::new(&dir)).await;
        return;
    }
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_nanos() as u64
        | 1;
    eprintln!("kill test: seed {seed}");
    let mut random = XorShift(seed);
    let client = Client::new(&broker());
    let (input, daily, sums) = (topic("events"), topic("daily"), topic("sums"));
    create_topic(&input, 4).await;
    first_day(&client, &input, 4).await;
    let dir = tempfile::tempdir().unwrap();

    // Day 2's events keep arriving, in every partition, while the rounds run.
    let feeding = Arc::new(AtomicBool::new(true));
    let feeder = {
        let (client, input, feeding) = (Client::new(&broker()), input.clone(), feeding.clone());
        let mut feed = XorShift(seed ^ 0x9e37_79b9);
        tokio::spawn(async move {
            while feeding.load(Ordering::SeqCst) {
                for partition in 0..4 {
                    let rows = (0..100)
                        .map(|_| {
                            let user = feed.below(USERS as u64);
                            (
                                format!("u{user}"),
                                1,
                                D0 + DAY + 3 * HOUR + feed.below(20) as i64 * 60_000,
                            )
                        })
                        .collect();
                    produce(&client, &input, partition, rows).await;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };

    let plan: Vec<Option<&str>> = vec![
        Some("committed"),
        Some("acks"),
        Some("parked"),
        None,
        Some("committed"),
        Some("reemit"),
        None,
        Some("parked"),
        Some("acks"),
        Some("reemit"),
        None,
        Some("committed"),
    ];
    let mut reached: BTreeMap<String, usize> = BTreeMap::new();
    let mut with_stored_input = 0;
    for (n, at) in plan.iter().enumerate() {
        let after = Duration::from_millis(300 + random.below(1500));
        let (test_dir, i, d, s) = (dir.path().to_path_buf(), input.clone(), daily.clone(), sums.clone());
        let at = *at;
        let round = tokio::task::spawn_blocking(move || kill_round(TEST, &test_dir, &i, &d, &s, at, after))
            .await
            .unwrap();
        eprintln!(
            "round {n}: kill at {at:?}: reached {:?}, stored input {}",
            round.marker, round.stored_input
        );
        if let Some(marker) = round.marker {
            *reached.entry(marker).or_default() += 1;
        }
        with_stored_input += usize::from(round.stored_input);
    }
    feeding.store(false, Ordering::SeqCst);
    feeder.await.unwrap();
    for point in ["acks", "committed", "parked", "reemit"] {
        assert!(
            reached.contains_key(point),
            "no round was killed at {point}: {reached:?}"
        );
    }
    assert!(
        with_stored_input > 0,
        "no round was killed with input stored by a checkpoint"
    );

    // The last run finishes the job from the killed runs' checkpoint.
    finish(dir.path(), &input, &daily, &sums, 4).await;
    // An uninterrupted run over the same input, on one core and on four.
    let (daily_one, sums_one) = (topic("daily"), topic("sums"));
    finish(tempfile::tempdir().unwrap().path(), &input, &daily_one, &sums_one, 1).await;
    let expected_daily = keyed(&client, &daily_one, "n").await;
    let expected_sums = keyed(&client, &sums_one, "total").await;
    assert!(expected_daily.len() >= USERS && expected_sums.len() >= USERS);
    assert_eq!(keyed(&client, &daily, "n").await, expected_daily, "the daily counts");
    assert_eq!(keyed(&client, &sums, "total").await, expected_sums, "the session sums");
}

/// One partition, so lateness is exact: day 1's events and the tick that ends it are read, the
/// job is killed, and late rows (day 1's, behind the tick) are produced after it. The restarted
/// job drops as many as an uninterrupted run, and its rows are the same.
#[tokio::test(flavor = "multi_thread")]
async fn late_rows_that_straddle_a_kill_are_as_late_as_in_an_uninterrupted_run() {
    if let Some(dir) = std::env::var_os(CHILD) {
        run_child(Path::new(&dir)).await;
        return;
    }
    let client = Client::new(&broker());
    let (input, daily, sums) = (topic("events"), topic("daily"), topic("sums"));
    create_topic(&input, 1).await;
    first_day(&client, &input, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let (test_dir, i, d, s) = (dir.path().to_path_buf(), input.clone(), daily.clone(), sums.clone());
    let round = tokio::task::spawn_blocking(move || {
        kill_round(LATE_TEST, &test_dir, &i, &d, &s, Some("committed"), Duration::ZERO)
    })
    .await
    .unwrap();
    assert_eq!(round.marker.as_deref(), Some("committed"));
    // Rows of day 1, behind the tick: late for the session windows once the watermark has
    // moved on, however the run is cut.
    let late: Vec<(String, i64, i64)> = (0..200)
        .map(|u| (format!("u{u}"), 5, D0 + 3 * HOUR))
        .chain((0..100).map(|u| (format!("u{u}"), 1, D0 + DAY + 3 * HOUR)))
        .collect();
    produce(&client, &input, 0, late).await;

    let killed = finish(dir.path(), &input, &daily, &sums, 4).await;
    let (daily_one, sums_one) = (topic("daily"), topic("sums"));
    let uninterrupted = finish(tempfile::tempdir().unwrap().path(), &input, &daily_one, &sums_one, 1).await;
    assert!(uninterrupted.late_rows > 0, "the uninterrupted run dropped no late row");
    assert_eq!(killed.late_rows, uninterrupted.late_rows, "rows dropped as late");
    assert_eq!(
        keyed(&client, &daily, "n").await,
        keyed(&client, &daily_one, "n").await,
        "the daily counts"
    );
    assert_eq!(
        keyed(&client, &sums, "total").await,
        keyed(&client, &sums_one, "total").await,
        "the session sums"
    );
}
