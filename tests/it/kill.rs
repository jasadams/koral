//! Kill tests at four cores: a job in a child process is SIGKILLed at named points of a
//! checkpoint and of a restart, at random times, and with input still arriving; after the
//! kills, a last run finishes the job, and its keyed results equal an uninterrupted run's.
//!
//! The child's test hook ([`koral::JobConfig::hook`]) prints a marker line when the job
//! reaches the point named in `KORAL_KILL_AT` and then waits there for the kill, so the kill
//! falls inside the window it names.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, create_topic, iso, keyed_values, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record};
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
const CHILD_WINDOWS: &str = "KORAL_KILL_WINDOWS";
const CHILD_FEED: &str = "KORAL_KILL_FEED";
const KILL_STAGE: &str = "KORAL_KILL_STAGE";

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
         CREATE TABLE histogram_out (bucket STRING, users BIGINT, PRIMARY KEY (bucket) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{daily}-histogram', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW daily AS SELECT u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
           FROM events WHERE u <> 'tick' GROUP BY u;
         CREATE VIEW sessions AS SELECT u, SESSION(INTERVAL '30' MINUTE) AS w, SUM(v) AS spent
           FROM events WHERE u <> 'tick' GROUP BY u, w;
         CREATE VIEW sums AS SELECT u, SUM(spent) AS total FROM sessions GROUP BY u;
         CREATE VIEW histogram AS SELECT CAST(n AS STRING) AS bucket, COUNT(*) AS users FROM daily GROUP BY CAST(n AS STRING);
         INSERT INTO histogram_out SELECT bucket, users FROM histogram;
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
        channel_capacity: 2,
        hook: None,
    }
}

static HITS: AtomicU64 = AtomicU64::new(0);
static FED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// Set in the test process when the child says it took its first batch.
static CHILD_PARKED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static PARKED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// Source instances that took a batch not yet cut into a checkpoint, by instance index.
static PENDING_BATCHES: AtomicU64 = AtomicU64::new(0);
/// Source instances whose batch has been included in a checkpoint that committed, by
/// instance index.
static INCLUDED_BATCHES: AtomicU64 = AtomicU64::new(0);
/// The latest checkpoint had every source's batch included, ready to kill after its
/// commit.
static COMMITTED_BATCHES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The source instance a source thread belongs to ("source events @0" holds partition 0).
fn source_instance_of(name: &str) -> Option<u32> {
    let (_, index) = name.rsplit_once('@')?;
    index.parse().ok()
}

/// The child's hook: at the point `KORAL_KILL_AT` names, say so and wait for the kill.
fn wait_for_the_kill(point: &str) -> anyhow::Result<()> {
    if point == "batch"
        && let Some(name) = std::thread::current().name()
        && let Some(instance) = source_instance_of(name)
    {
        PENDING_BATCHES.fetch_or(1_u64 << instance, Ordering::SeqCst);
    }
    if point == "source-cut" {
        // A source cut includes the batch its instance had taken, if any: it only handles
        // a trigger after it has sent that batch on. Keep the instance marked once a
        // checkpoint carrying its batch has cut, even while the other instance's batch is
        // still to arrive in a later checkpoint.
        let name = std::thread::current().name().map(str::to_string);
        if let Some(instance) = name.as_deref().and_then(source_instance_of) {
            let bit = 1_u64 << instance;
            if PENDING_BATCHES.fetch_and(!bit, Ordering::SeqCst) & bit != 0 {
                INCLUDED_BATCHES.fetch_or(bit, Ordering::SeqCst);
            }
        }
    }
    if point == "acks" {
        // Every source has cut and acked this checkpoint: once both partitions' sources
        // have included a batch in an acked checkpoint, the commit can be the kill point.
        let ready = INCLUDED_BATCHES.load(Ordering::SeqCst) & 0b11 == 0b11;
        COMMITTED_BATCHES.store(ready, Ordering::SeqCst);
    }
    if point == "parked" {
        // A test that names a stage parks that stage only; every other parked hook is
        // left for a test whose marker is not tied to one stage.
        let stage = std::env::var(KILL_STAGE).ok();
        let thread = std::thread::current();
        if stage.as_deref().is_none_or(|stage| thread.name() == Some(stage)) {
            PARKED.store(true, Ordering::SeqCst);
        }
    }
    // A restart test feeds input once the job has taken its first batch: say so.
    if point == "batch" && std::env::var_os(CHILD_FEED).is_some() && !FED.swap(true, Ordering::SeqCst) {
        println!("\nSEEN batch");
    }
    let at = std::env::var(KILL_AT).unwrap_or_default();
    let reached = match at.as_str() {
        // A checkpoint that was cut inside a parked step has committed.
        "parked-committed" => point == "committed" && PARKED.load(Ordering::SeqCst),
        // A checkpoint that holds input a parked step read ahead has committed.
        "parked-stashed" => point == "stashed" && PARKED.load(Ordering::SeqCst),
        // Both source instances of a two-partition input included their batch in a
        // checkpoint that has committed.
        "two-sources-committed" => point == "committed" && COMMITTED_BATCHES.swap(false, Ordering::SeqCst),
        _ => at == point,
    };
    if reached && HITS.fetch_add(1, Ordering::SeqCst) == 0 {
        // The test harness has printed the test's name without a line end: start a line.
        println!("\nMARKER {at}");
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
    let script = if std::env::var_os(CHILD_WINDOWS).is_some() {
        windows_script(&input, &daily, false)
    } else {
        script(&input, &daily, &sums, false)
    };
    let job = koral::plan(&script).await.expect("the child plans its job");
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
    if test == WINDOWS_TEST {
        command.env(CHILD_WINDOWS, "1");
    }
    if test == PARKED_RESTART_TEST {
        command.env(CHILD_FEED, "1").env(KILL_STAGE, "INSERT 1.0 stage 1 @0");
    }
    let mut child = command.spawn().expect("spawn the child");
    let stdout = child.stdout.take().expect("the child's stdout");
    let marked = Arc::new(std::sync::Mutex::new(None::<String>));
    let seen = marked.clone();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines().map_while(Result::ok) {
            if line.contains("SEEN batch") {
                CHILD_PARKED.store(true, Ordering::SeqCst);
            }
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
    // KORAL_KILL_SEED replays a run.
    let seed = std::env::var("KORAL_KILL_SEED").ok().map_or_else(
        || {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("the clock is after 1970")
                .as_nanos() as u64
                | 1
        },
        |seed| seed.parse().expect("KORAL_KILL_SEED is a number"),
    );
    eprintln!("kill test: seed {seed} (KORAL_KILL_SEED={seed} replays it)");
    let mut random = XorShift(seed);
    let client = Client::new(&broker());
    let (input, daily, sums) = (topic("events"), topic("daily"), topic("sums"));
    create_topic(&input, 4).await;
    first_day(&client, &input, 4).await;
    let dir = tempfile::tempdir().unwrap();

    // Day 2's events keep arriving, in every partition, while the rounds run.
    let feeding = Arc::new(AtomicBool::new(true));
    let (ready, ready_rx) = tokio::sync::oneshot::channel();
    let feeder = {
        let (client, input, feeding) = (Client::new(&broker()), input.clone(), feeding.clone());
        let mut feed = XorShift(seed ^ 0x9e37_79b9);
        tokio::spawn(async move {
            let mut ready = Some(ready);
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
                if let Some(ready) = ready.take() {
                    let _ = ready.send(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    // Day 2's rows are in the input before the killed rounds begin, and keep arriving.
    ready_rx.await.expect("the feeder produced its first rows");

    let plan: Vec<Option<&str>> = vec![
        Some("stashed"),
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
        // More tries at the points that need a step in flight when the job restarts.
        Some("parked"),
        Some("parked"),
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
    let expected_daily = keyed_values(&client, &daily_one, "u", "n").await;
    let expected_sums = keyed_values(&client, &sums_one, "u", "total").await;
    assert!(expected_daily.len() >= USERS && expected_sums.len() >= USERS);
    assert_eq!(
        keyed_values(&client, &daily, "u", "n").await,
        expected_daily,
        "the daily counts"
    );
    assert_eq!(
        keyed_values(&client, &sums, "u", "total").await,
        expected_sums,
        "the session sums"
    );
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
        keyed_values(&client, &daily, "u", "n").await,
        keyed_values(&client, &daily_one, "u", "n").await,
        "the daily counts"
    );
    assert_eq!(
        keyed_values(&client, &sums, "u", "total").await,
        keyed_values(&client, &sums_one, "u", "total").await,
        "the session sums"
    );
}

const WINDOWS_TEST: &str = "kill::a_window_after_a_stage_killed_inside_a_step_gets_the_rows_of_an_uninterrupted_run";

/// A window over a window on another key, then a total per key: two keyed stages that read
/// the watermark, the second fed by the first.
fn windows_script(input: &str, totals: &str, bounded: bool) -> String {
    let b = broker();
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TABLE totals (k STRING, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{totals}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW tens AS SELECT k, v, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, v, w;
         CREATE VIEW hrs AS SELECT k, TUMBLE(INTERVAL '60' MINUTE) AS w2, SUM(n) AS m FROM tens GROUP BY k, w2;
         INSERT INTO totals SELECT k, SUM(m) AS total FROM hrs GROUP BY k;"
    )
}

/// The first window stage is killed inside the step that closes its windows, after the
/// checkpoint that cut it there committed: the second window must wait, at the restart, for
/// what the first sends, not close its own windows at the source's watermark first (which
/// would leave the first's remaining rows late).
#[tokio::test(flavor = "multi_thread")]
async fn a_window_after_a_stage_killed_inside_a_step_gets_the_rows_of_an_uninterrupted_run() {
    if let Some(dir) = std::env::var_os(CHILD) {
        run_child(Path::new(&dir)).await;
        return;
    }
    let client = Client::new(&broker());
    let (input, totals) = (topic("events"), topic("totals"));
    create_topic(&input, 1).await;
    let mut rows: Vec<serde_json::Value> = (0..USERS)
        .map(|u| serde_json::json!({"k": format!("k{u}"), "v": 1, "ts": iso(D0 + 5 * 60_000)}))
        .collect();
    rows.push(serde_json::json!({"k": "tick", "v": 1, "ts": iso(D0 + 90 * 60_000)}));
    crate::kafka::produce_json(&client, &input, &rows).await;
    let dir = tempfile::tempdir().unwrap();
    let (test_dir, i, t) = (dir.path().to_path_buf(), input.clone(), totals.clone());
    let round = tokio::task::spawn_blocking(move || {
        kill_round(
            WINDOWS_TEST,
            &test_dir,
            &i,
            &t,
            "unused",
            Some("parked-committed"),
            Duration::ZERO,
        )
    })
    .await
    .unwrap();
    assert_eq!(round.marker.as_deref(), Some("parked-committed"));
    let mut config = config(dir.path());
    config.checkpoint_interval = Duration::from_millis(200);
    let job = koral::plan(&windows_script(&input, &totals, true)).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    tokio::time::timeout(Duration::from_secs(120), koral::run(job, &config, stopped))
        .await
        .expect("the finishing run ends")
        .unwrap();
    let once = topic("totals");
    let mut config = crate::kill::config(tempfile::tempdir().unwrap().path());
    config.cores = 1;
    let job = koral::plan(&windows_script(&input, &once, true)).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let dir_one = tempfile::tempdir().unwrap();
    config.state_dir = dir_one.path().to_path_buf();
    tokio::time::timeout(Duration::from_secs(120), koral::run(job, &config, stopped))
        .await
        .expect("the uninterrupted run ends")
        .unwrap();
    let expected = keyed_values(&client, &once, "k", "total").await;
    assert_eq!(expected.len(), USERS + 1);
    assert!(expected.values().all(|total| *total == 1));
    assert_eq!(keyed_values(&client, &totals, "k", "total").await, expected);
}

const RESTART_TEST: &str =
    "kill::late_rows_into_one_of_two_active_partitions_after_a_restart_are_as_late_as_in_an_uninterrupted_run";

/// Wait until a keyed topic stops changing for a while, and say what it holds.
async fn settled(client: &Client, topic: &str, key: &str, value: &str) -> BTreeMap<String, i64> {
    let mut last = keyed_values(client, topic, key, value).await;
    let mut still = 0;
    while still < 8 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let now = keyed_values(client, topic, key, value).await;
        if now == last {
            still += 1;
        } else {
            last = now;
            still = 0;
        }
    }
    last
}

/// How many input batches a test job's `"batch"` hook has seen.
#[derive(Clone, Copy)]
struct Progress {
    hook: fn(&str) -> anyhow::Result<()>,
    batches: &'static AtomicU64,
}

impl Progress {
    fn reset(&self) {
        self.batches.store(0, Ordering::SeqCst);
    }

    /// Wait until the job has taken at least `want` source batches.
    async fn wait_for(&self, want: u64, what: &str) {
        let started = Instant::now();
        while self.batches.load(Ordering::SeqCst) < want {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "{what}: saw {} of {want} source batches",
                self.batches.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

static RESTART_BATCHES: AtomicU64 = AtomicU64::new(0);
static PARKED_BATCHES: AtomicU64 = AtomicU64::new(0);

fn note_restart_progress(point: &str) -> anyhow::Result<()> {
    if point == "batch" {
        RESTART_BATCHES.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

fn note_parked_progress(point: &str) -> anyhow::Result<()> {
    if point == "batch" {
        PARKED_BATCHES.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

static RESTART_PROGRESS: Progress = Progress {
    hook: note_restart_progress,
    batches: &RESTART_BATCHES,
};
static PARKED_PROGRESS: Progress = Progress {
    hook: note_parked_progress,
    batches: &PARKED_BATCHES,
};

/// Run the job unbounded until its output stops changing, give it `then_late` rows if there
/// are any and let it rest again, then stop it. With `progress`, wait for `initial` source
/// batches before settling, and for a source batch after the late rows before stopping.
async fn run_to_rest(
    dir: &Path,
    input: &str,
    outputs: (&str, &str),
    cores: usize,
    client: &Client,
    then_late: Option<Vec<(String, i64, i64)>>,
    sync: Option<(Progress, u64)>,
) -> koral::JobReport {
    let (progress, initial) = match sync {
        Some((progress, initial)) => (Some(progress), initial),
        None => (None, 0),
    };
    let (daily, sums) = outputs;
    let mut config = config(dir);
    config.cores = cores;
    config.checkpoint_interval = Duration::from_millis(100);
    if let Some(progress) = progress {
        progress.reset();
        config.hook = Some(progress.hook);
    }
    let job = koral::plan(&script(input, daily, sums, false)).await.unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    if let Some(progress) = progress
        && initial != 0
    {
        progress.wait_for(initial, "the job's first input").await;
    }
    settled(client, sums, "u", "total").await;
    settled(client, daily, "u", "n").await;
    match then_late {
        Some(late) => {
            if let Some(progress) = progress {
                progress.reset();
            }
            produce(client, input, 0, late).await;
            if let Some(progress) = progress {
                progress.wait_for(1, "the restarted job's late rows").await;
            } else {
                tokio::time::sleep(Duration::from_secs(1)).await;
                settled(client, sums, "u", "total").await;
            }
        }
        None => {
            if let Some(progress) = progress {
                progress.wait_for(1, "the killed job's late rows").await;
            }
        }
    }
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(60), running)
        .await
        .expect("the job stops")
        .unwrap()
        .unwrap()
}

/// Late rows of day 1, for the users of partition 0.
fn late_rows() -> Vec<(String, i64, i64)> {
    (0..200)
        .filter(|u| u % 2 == 0)
        .map(|u| (format!("u{u}"), 5, D0 + 3 * HOUR))
        .collect()
}

/// Two partitions that both have input, one of them quiet after the kill: the restarted
/// instance's channels start where they stood, so a late row of the busy partition is judged
/// against the quiet one's watermark, as in an uninterrupted run (and not against the
/// beginning of time, which would let it in).
#[tokio::test(flavor = "multi_thread")]
async fn late_rows_into_one_of_two_active_partitions_after_a_restart_are_as_late_as_in_an_uninterrupted_run() {
    if let Some(dir) = std::env::var_os(CHILD) {
        run_child(Path::new(&dir)).await;
        return;
    }
    let client = Client::new(&broker());
    let (input, daily, sums) = (topic("events"), topic("daily"), topic("sums"));
    create_topic(&input, 2).await;
    first_day(&client, &input, 2).await;
    let dir = tempfile::tempdir().unwrap();
    let (test_dir, i, d, s) = (dir.path().to_path_buf(), input.clone(), daily.clone(), sums.clone());
    // Let the child read both partitions and checkpoint them, then kill it.
    let round = tokio::task::spawn_blocking(move || {
        kill_round(
            RESTART_TEST,
            &test_dir,
            &i,
            &d,
            &s,
            Some("two-sources-committed"),
            Duration::ZERO,
        )
    })
    .await
    .unwrap();
    assert_eq!(round.marker.as_deref(), Some("two-sources-committed"));
    let offsets = StateStore::open(dir.path()).unwrap().offsets().unwrap();
    for partition in 0..2 {
        let end = client
            .resolve_offset(&input, partition, koral::kafka::StartOffset::Latest)
            .await
            .unwrap();
        assert_eq!(
            offsets["events"].get(&partition).copied(),
            Some(end),
            "the killed job had not checkpointed partition {partition}"
        );
    }
    produce(&client, &input, 0, late_rows()).await;
    let killed = run_to_rest(
        dir.path(),
        &input,
        (&daily, &sums),
        4,
        &client,
        None,
        Some((RESTART_PROGRESS, 0)),
    )
    .await;

    // An uninterrupted run reads day 1 of an input like the first, rests, and is then given
    // the same late rows.
    let (input_one, daily_one, sums_one) = (topic("events"), topic("daily"), topic("sums"));
    create_topic(&input_one, 2).await;
    first_day(&client, &input_one, 2).await;
    let dir_one = tempfile::tempdir().unwrap();
    let uninterrupted = run_to_rest(
        dir_one.path(),
        &input_one,
        (&daily_one, &sums_one),
        1,
        &client,
        Some(late_rows()),
        Some((RESTART_PROGRESS, 2)),
    )
    .await;
    assert!(uninterrupted.late_rows > 0, "the uninterrupted run dropped no late row");
    assert_eq!(killed.late_rows, uninterrupted.late_rows, "rows dropped as late");
    assert_eq!(
        keyed_values(&client, &sums, "u", "total").await,
        keyed_values(&client, &sums_one, "u", "total").await,
        "the session sums"
    );
}

const PARKED_RESTART_TEST: &str = "kill::late_rows_behind_what_a_killed_step_read_ahead_are_late_after_the_restart";

/// One partition's rows of a kind of event: the user, the value and the time.
type Rows = Vec<(String, i64, i64)>;

/// Day 2's events for every user, from both partitions, in rounds, five minutes later each.
fn day_two_rows(round: u64) -> Rows {
    (0..100)
        .map(|i| {
            let user = (round * 7919 + i * 31) % USERS as u64;
            (format!("u{user}"), 1, D0 + DAY + 3 * HOUR + round as i64 * 5 * 60_000)
        })
        .collect()
}

/// A job killed after the commit of a checkpoint cut inside a step, whose instance had read
/// ahead input that moved the watermark past the step's: late rows that fall between the two
/// are late after the restart, as in a run that was never killed, though one of the two
/// partitions sends nothing to say where its watermark stands.
#[tokio::test(flavor = "multi_thread")]
async fn late_rows_behind_what_a_killed_step_read_ahead_are_late_after_the_restart() {
    if let Some(dir) = std::env::var_os(CHILD) {
        run_child(Path::new(&dir)).await;
        return;
    }
    let client = Client::new(&broker());
    let (input, daily, sums) = (topic("events"), topic("daily"), topic("sums"));
    create_topic(&input, 2).await;
    first_day(&client, &input, 2).await;
    let dir = tempfile::tempdir().unwrap();
    // Day 2's events arrive while the day change's step runs: a fixed run of rounds, so
    // both runs see the same input and its bytes stay below one fetch per partition.
    let fed: Arc<std::sync::Mutex<Vec<(i32, Rows)>>> = Arc::default();
    let feeder = {
        let (client, input, fed) = (Client::new(&broker()), input.clone(), fed.clone());
        tokio::spawn(async move {
            // Wait until the child has taken its first batch (day 1), so that day 2 arrives
            // while the step that day 1's tick makes due runs.
            while !CHILD_PARKED.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for round in 0..10 {
                for partition in 0..2 {
                    let rows = day_two_rows(round);
                    produce(&client, &input, partition, rows.clone()).await;
                    fed.lock().unwrap().push((partition, rows));
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    let (test_dir, i, d, s) = (dir.path().to_path_buf(), input.clone(), daily.clone(), sums.clone());
    let round = tokio::task::spawn_blocking(move || {
        kill_round(
            PARKED_RESTART_TEST,
            &test_dir,
            &i,
            &d,
            &s,
            Some("parked-stashed"),
            Duration::ZERO,
        )
    })
    .await
    .unwrap();
    feeder.await.unwrap();
    assert_eq!(round.marker.as_deref(), Some("parked-stashed"));
    // The checkpoint that was killed holds input the parked step read ahead beside it.
    assert!(
        round.stored_input,
        "the killed checkpoint held no input beside the parked step"
    );
    eprintln!("killed with input stored beside the step: {}", round.stored_input);
    let stage = {
        let store = StateStore::open(dir.path()).unwrap();
        store
            .meta_keys("watermarks/1.0/")
            .unwrap()
            .iter()
            .filter_map(|key| {
                let bytes = store.meta(key).unwrap()?;
                serde_json::from_slice::<Option<i64>>(&bytes).unwrap()
            })
            .max()
            .expect("the stage stored its watermark")
    };
    // Rows ten minutes past the step's watermark, whose sessions end before the input read
    // ahead raised it: late once the stage has caught up with that input, however it got there.
    let late: Rows = (0..200)
        .filter(|u| u % 2 == 0)
        .map(|u| (format!("u{u}"), 5, stage + 10 * 60_000))
        .collect();
    // The restarted job catches up with day 2's input first (the late rows then meet the
    // watermark of both partitions, as in the uninterrupted run), and is then given them.
    let killed = run_to_rest(
        dir.path(),
        &input,
        (&daily, &sums),
        4,
        &client,
        Some(late.clone()),
        Some((PARKED_PROGRESS, 0)),
    )
    .await;

    // The uninterrupted run reads the same rows in the same phases.
    let (input_one, daily_one, sums_one) = (topic("events"), topic("daily"), topic("sums"));
    create_topic(&input_one, 2).await;
    first_day(&client, &input_one, 2).await;
    let fed = fed.lock().unwrap().clone();
    for (partition, rows) in fed {
        produce(&client, &input_one, partition, rows).await;
    }
    let dir_one = tempfile::tempdir().unwrap();
    let uninterrupted = run_to_rest(
        dir_one.path(),
        &input_one,
        (&daily_one, &sums_one),
        1,
        &client,
        Some(late),
        Some((PARKED_PROGRESS, 0)),
    )
    .await;
    assert!(uninterrupted.late_rows > 0, "the uninterrupted run dropped no late row");
    assert_eq!(killed.late_rows, uninterrupted.late_rows, "rows dropped as late");
    assert_eq!(
        keyed_values(&client, &sums, "u", "total").await,
        keyed_values(&client, &sums_one, "u", "total").await,
        "the session sums"
    );
}
