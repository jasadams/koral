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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CHILD: &str = "KORAL_KILL_CHILD";
const CHILD_INPUT: &str = "KORAL_KILL_INPUT";
const CHILD_DAILY: &str = "KORAL_KILL_DAILY";
const CHILD_SUMS: &str = "KORAL_KILL_SUMS";
const KILL_AT: &str = "KORAL_KILL_AT";
const CHILD_WINDOWS: &str = "KORAL_KILL_WINDOWS";
const CHILD_OVER: &str = "KORAL_KILL_OVER";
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

/// Hang guard for waits on a test job's progress or a child's marker: far above any normal
/// run, only catches a stalled child or job.
const KILL_TEST_HANG_GUARD: Duration = Duration::from_secs(300);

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
        state_store: Default::default(),
        group_cache: CACHE,
        read_buffer_size: koral::connector::DEFAULT_READ_BUFFER_SIZE,
        cores: 4,
        chunk_keys: CHUNK,
        channel_capacity: 2,
        hook: None,
    }
}

static HITS: AtomicU64 = AtomicU64::new(0);
static FED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// Set in the test process when the parked-restart child asks for day 2.
static CHILD_PARKED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// Set in the test process when an `a_job_killed_at_every_point...` child says it took its first batch.
static JOB_CHILD_PARKED: AtomicBool = AtomicBool::new(false);
/// Batches taken by the source instances of a two-partition input, by instance index.
static BATCHES_TAKEN: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];
/// Which of those instances have cut a checkpoint, a bit each.
static PARTITIONS_CUT: AtomicU64 = AtomicU64::new(0);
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

/// What the child killed at "parked-stashed" does for day 2 of both partitions to be read
/// ahead beside day 1's step. A checkpoint that queues input pauses the sources until it has
/// run, so both partitions' sources must send day 2 before any stage can cut:
///
/// - they wait for each other with day 1's batch, so no checkpoint is triggered before both
///   have it;
/// - instance 2, which owns no partition, holds its barrier back, so no stage can cut, until
///   both have taken day 2;
/// - the test produces day 2 once both have sent their barriers, so it comes behind them.
///
/// Returns true when the test is to produce it.
fn hold_for_day_two(point: &str) -> bool {
    let Some(instance) = std::thread::current().name().and_then(source_instance_of) else {
        return false;
    };
    let wait_until = |reached: fn(u64, u64) -> bool| {
        while !reached(
            BATCHES_TAKEN[0].load(Ordering::SeqCst),
            BATCHES_TAKEN[1].load(Ordering::SeqCst),
        ) {
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    match (point, instance) {
        ("batch", 0 | 1) => {
            if BATCHES_TAKEN[instance as usize].fetch_add(1, Ordering::SeqCst) == 0 {
                wait_until(|a, b| a >= 1 && b >= 1);
            }
        }
        ("source-barrier", 2) => wait_until(|a, b| a >= 2 && b >= 2),
        ("source-cut", 0 | 1) => {
            let bit = 1_u64 << instance;
            return PARTITIONS_CUT.fetch_or(bit, Ordering::SeqCst) | bit == 0b11;
        }
        _ => {}
    }
    false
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
    let at = std::env::var(KILL_AT).unwrap_or_default();
    // A restart test feeds input once the job has taken its first batch, or at
    // "parked-stashed" once both partition sources have sent their first barriers: say so.
    let feed_now = if at == "parked-stashed" {
        hold_for_day_two(point)
    } else {
        point == "batch"
    };
    if feed_now && std::env::var_os(CHILD_FEED).is_some() && !FED.swap(true, Ordering::SeqCst) {
        println!("\nSEEN batch");
    }
    // A test that names a stage waits for that stage's parked step only.
    let stage = std::env::var(KILL_STAGE).ok();
    let parked = |what: &str| {
        point
            .strip_prefix(what)
            .and_then(|rest| rest.strip_prefix(':'))
            .is_some_and(|name| stage.as_deref().is_none_or(|stage| name == stage))
    };
    let reached = match at.as_str() {
        // A checkpoint that was cut inside a parked step has committed.
        "parked-committed" => parked("parked-committed"),
        // A checkpoint that holds input a parked step read ahead has committed.
        "parked-stashed" => parked("parked-stashed"),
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
    let script = if std::env::var_os(CHILD_OVER).is_some() {
        over_script(&input, &daily, false)
    } else if std::env::var_os(CHILD_WINDOWS).is_some() {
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

/// Start the child, kill it at `at` (or after `after` if it names no point), and look at what
/// it left. A child that does not reach `at` within the hang guard is killed and the test
/// fails.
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
    if test == OVER_TEST {
        command.env(CHILD_OVER, "1");
    }
    if test == TEST || test == PARKED_RESTART_TEST {
        command.env(CHILD_FEED, "1");
    }
    if test == PARKED_RESTART_TEST {
        command.env(KILL_STAGE, "INSERT 1.0 stage 1 @0");
    }
    if test == TEST {
        JOB_CHILD_PARKED.store(false, Ordering::SeqCst);
    }
    let mut child = command.spawn().expect("spawn the child");
    let stdout = child.stdout.take().expect("the child's stdout");
    let marked = Arc::new(std::sync::Mutex::new(None::<String>));
    let seen = marked.clone();
    let child_test = test.to_string();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines().map_while(Result::ok) {
            if line.contains("SEEN batch") {
                if child_test == TEST {
                    JOB_CHILD_PARKED.store(true, Ordering::SeqCst);
                } else {
                    CHILD_PARKED.store(true, Ordering::SeqCst);
                }
            }
            if let Some(point) = line.strip_prefix("MARKER ") {
                *seen.lock().unwrap() = Some(point.to_string());
            }
        }
    });
    let started = Instant::now();
    loop {
        if marked.lock().unwrap().is_some() {
            break;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("the child ended by itself ({status:?})");
        }
        if at.is_some() {
            if started.elapsed() >= KILL_TEST_HANG_GUARD {
                child.kill().expect("kill the child");
                child.wait().expect("wait for the child");
                panic!("hang guard: the child never reached its marker {at:?}");
            }
        } else if started.elapsed() >= after {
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

/// One round of day 2's events into every partition of a four-partition input.
async fn produce_day_two_round(client: &Client, input: &str, feed: &mut XorShift) {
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
        produce(client, input, partition, rows).await;
    }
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
    tokio::time::timeout(KILL_TEST_HANG_GUARD, koral::run(job, &config, stopped))
        .await
        .expect("hang guard: the finishing run ends")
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

    // Day 2's events keep arriving, in every partition, while the rounds run: one round
    // before they begin and one more while each killed child is starting and being killed.
    // The feeder is paced by the rounds, so a slow kill round cannot grow the input without
    // bound.
    let (advance, mut advance_rx) = tokio::sync::mpsc::unbounded_channel::<usize>();
    let feeder = {
        let (client, input) = (Client::new(&broker()), input.clone());
        let mut feed = XorShift(seed ^ 0x9e37_79b9);
        tokio::spawn(async move {
            // Wait until the first child has taken its first batch (day 1), so day 2
            // arrives while the step that day 1's tick makes due runs.
            let started = Instant::now();
            while !JOB_CHILD_PARKED.load(Ordering::SeqCst) {
                if started.elapsed() >= KILL_TEST_HANG_GUARD {
                    panic!("hang guard: the first child took no batch");
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            produce_day_two_round(&client, &input, &mut feed).await;
            let mut produced = 1usize;
            while let Some(target) = advance_rx.recv().await {
                while produced < target {
                    produce_day_two_round(&client, &input, &mut feed).await;
                    produced += 1;
                }
            }
        })
    };

    let plan: Vec<Option<&str>> = vec![
        Some("stashed"),
        Some("committed"),
        Some("acks"),
        Some("parked"),
        Some("committed"),
        Some("reemit"),
        Some("parked"),
        Some("acks"),
        Some("reemit"),
        Some("committed"),
        // More tries at the points that need a step in flight when the job restarts.
        Some("parked"),
        Some("parked"),
        // Input stopped at a full cache, before and after its checkpoint is asked for.
        Some("stopped"),
        Some("stopped"),
        // The random times come last. A child killed at a random time runs for as long as
        // that takes and may finish the job's one large step, after which no step parks: a
        // later "parked" round would wait for a point that cannot happen.
        None,
        None,
        None,
    ];
    let mut reached: BTreeMap<String, usize> = BTreeMap::new();
    let mut with_stored_input = 0;
    for (n, at) in plan.iter().enumerate() {
        let after = Duration::from_millis(300 + random.below(1500));
        let (test_dir, i, d, s) = (dir.path().to_path_buf(), input.clone(), daily.clone(), sums.clone());
        let at = *at;
        let round = tokio::task::spawn_blocking(move || kill_round(TEST, &test_dir, &i, &d, &s, at, after));
        // Let the feeder add this round's day-2 rows while the child runs.
        advance.send(n + 2).unwrap();
        let round = round.await.unwrap();
        eprintln!(
            "round {n}: kill at {at:?}: reached {:?}, stored input {}",
            round.marker, round.stored_input
        );
        if let Some(marker) = round.marker {
            *reached.entry(marker).or_default() += 1;
        }
        with_stored_input += usize::from(round.stored_input);
    }
    drop(advance);
    feeder.await.unwrap();
    for point in ["acks", "committed", "parked", "reemit", "stopped"] {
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

/// How many input rows a test job's source instances have read, by thread name.
fn note_kill_progress(
    point: &str,
    rows: &Mutex<BTreeMap<String, u64>>,
    cuts: &Mutex<BTreeMap<String, u64>>,
    committed: &AtomicU64,
) -> anyhow::Result<()> {
    if let Some(n) = point.strip_prefix("rows-read:") {
        let n: u64 = n.parse()?;
        let name = std::thread::current().name().unwrap_or("source").to_string();
        rows.lock().unwrap().insert(name, n);
    } else if point == "source-cut" {
        let name = std::thread::current().name().unwrap_or("source").to_string();
        let n = rows.lock().unwrap().get(&name).copied().unwrap_or(0);
        cuts.lock().unwrap().insert(name, n);
    } else if point == "committed" {
        let total: u64 = cuts.lock().unwrap().values().sum();
        committed.store(total, Ordering::SeqCst);
    }
    Ok(())
}

/// A test job's progress: the rows read by each source instance, and the most rows any
/// committed checkpoint has included.
#[derive(Clone, Copy)]
struct Progress {
    hook: fn(&str) -> anyhow::Result<()>,
    rows: &'static Mutex<BTreeMap<String, u64>>,
    cuts: &'static Mutex<BTreeMap<String, u64>>,
    committed_rows: &'static AtomicU64,
}

impl Progress {
    fn reset(&self) {
        self.rows.lock().unwrap().clear();
        self.cuts.lock().unwrap().clear();
        self.committed_rows.store(0, Ordering::SeqCst);
    }

    /// Wait until a committed checkpoint includes at least `want` rows this job read.
    async fn wait_for_committed_rows(&self, want: u64, what: &str) {
        let started = Instant::now();
        while self.committed_rows.load(Ordering::SeqCst) < want {
            if started.elapsed() >= KILL_TEST_HANG_GUARD {
                panic!(
                    "hang guard: {what}: a checkpoint committed {} of {want} rows",
                    self.committed_rows.load(Ordering::SeqCst)
                );
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

static RESTART_ROWS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static RESTART_CUTS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static RESTART_COMMITTED_ROWS: AtomicU64 = AtomicU64::new(0);
static PARKED_ROWS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static PARKED_CUTS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static PARKED_COMMITTED_ROWS: AtomicU64 = AtomicU64::new(0);

fn note_restart_progress(point: &str) -> anyhow::Result<()> {
    note_kill_progress(point, &RESTART_ROWS, &RESTART_CUTS, &RESTART_COMMITTED_ROWS)
}

fn note_parked_progress(point: &str) -> anyhow::Result<()> {
    note_kill_progress(point, &PARKED_ROWS, &PARKED_CUTS, &PARKED_COMMITTED_ROWS)
}

static RESTART_PROGRESS: Progress = Progress {
    hook: note_restart_progress,
    rows: &RESTART_ROWS,
    cuts: &RESTART_CUTS,
    committed_rows: &RESTART_COMMITTED_ROWS,
};
static PARKED_PROGRESS: Progress = Progress {
    hook: note_parked_progress,
    rows: &PARKED_ROWS,
    cuts: &PARKED_CUTS,
    committed_rows: &PARKED_COMMITTED_ROWS,
};

/// The rows a topic holds across its partitions.
async fn topic_rows(client: &Client, topic: &str, partitions: i32) -> u64 {
    let mut total = 0u64;
    for partition in 0..partitions {
        total += client
            .resolve_offset(topic, partition, koral::kafka::StartOffset::Latest)
            .await
            .unwrap() as u64;
    }
    total
}

/// The rows of `input` this job has not checkpointed yet.
pub(crate) async fn unread_rows(client: &Client, dir: &Path, input: &str, partitions: i32) -> u64 {
    let offsets = StateStore::open(dir).unwrap().offsets().unwrap();
    let mut total = 0u64;
    for partition in 0..partitions {
        let end = client
            .resolve_offset(input, partition, koral::kafka::StartOffset::Latest)
            .await
            .unwrap() as u64;
        let done = offsets
            .get("events")
            .and_then(|p| p.get(&partition))
            .copied()
            .unwrap_or(0) as u64;
        total += end - done;
    }
    total
}

/// Run the job unbounded until a checkpoint has committed all `initial_rows` it must read,
/// give it `then_late` rows if there are any and wait for a checkpoint to commit them,
/// then stop it.
#[allow(clippy::too_many_arguments)]
async fn run_to_rest(
    dir: &Path,
    input: &str,
    outputs: (&str, &str),
    cores: usize,
    client: &Client,
    then_late: Option<Vec<(String, i64, i64)>>,
    progress: Progress,
    initial_rows: u64,
) -> koral::JobReport {
    let (daily, sums) = outputs;
    let mut config = config(dir);
    config.cores = cores;
    config.checkpoint_interval = Duration::from_millis(100);
    progress.reset();
    config.hook = Some(progress.hook);
    let job = koral::plan(&script(input, daily, sums, false)).await.unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    progress
        .wait_for_committed_rows(initial_rows, "the job's first input")
        .await;
    if let Some(late) = then_late {
        let late_rows = late.len() as u64;
        produce(client, input, 0, late).await;
        progress
            .wait_for_committed_rows(initial_rows + late_rows, "the job's late rows")
            .await;
    }
    stop.send(true).unwrap();
    tokio::time::timeout(KILL_TEST_HANG_GUARD, running)
        .await
        .expect("hang guard: the job stops")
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
    let initial_rows = unread_rows(&client, dir.path(), &input, 2).await;
    let killed = run_to_rest(
        dir.path(),
        &input,
        (&daily, &sums),
        4,
        &client,
        None,
        RESTART_PROGRESS,
        initial_rows,
    )
    .await;

    // An uninterrupted run reads day 1 of an input like the first, rests, and is then given
    // the same late rows.
    let (input_one, daily_one, sums_one) = (topic("events"), topic("daily"), topic("sums"));
    create_topic(&input_one, 2).await;
    first_day(&client, &input_one, 2).await;
    let dir_one = tempfile::tempdir().unwrap();
    let initial_rows = topic_rows(&client, &input_one, 2).await;
    let uninterrupted = run_to_rest(
        dir_one.path(),
        &input_one,
        (&daily_one, &sums_one),
        1,
        &client,
        Some(late_rows()),
        RESTART_PROGRESS,
        initial_rows,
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
            // Wait until the child's partition sources have sent their first barriers behind
            // day 1, so that day 2 comes behind them and is read ahead (see
            // `hold_for_day_two`).
            let started = Instant::now();
            while !CHILD_PARKED.load(Ordering::SeqCst) {
                if started.elapsed() >= KILL_TEST_HANG_GUARD {
                    panic!("hang guard: the child asked for no day 2");
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for round in 0..5 {
                for partition in 0..2 {
                    let rows = day_two_rows(round);
                    produce(&client, &input, partition, rows.clone()).await;
                    fed.lock().unwrap().push((partition, rows));
                }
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
    // More day 2 input arrives after the kill, so the restart has rows to catch up with
    // before it is given the late rows.
    {
        let client = Client::new(&broker());
        for round in 5..10 {
            for partition in 0..2 {
                let rows = day_two_rows(round);
                produce(&client, &input, partition, rows.clone()).await;
                fed.lock().unwrap().push((partition, rows));
            }
        }
    }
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
    let initial_rows = unread_rows(&client, dir.path(), &input, 2).await;
    let killed = run_to_rest(
        dir.path(),
        &input,
        (&daily, &sums),
        4,
        &client,
        Some(late.clone()),
        PARKED_PROGRESS,
        initial_rows,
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
    let initial_rows = topic_rows(&client, &input_one, 2).await;
    let uninterrupted = run_to_rest(
        dir_one.path(),
        &input_one,
        (&daily_one, &sums_one),
        1,
        &client,
        Some(late),
        PARKED_PROGRESS,
        initial_rows,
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

const OVER_TEST: &str = "kill::group_bys_over_changes_killed_between_and_inside_batches_give_a_fresh_computations_rows";

/// Each user's total, and on it a GROUP BY over changes of every kind, on keys that are not
/// the user's: the totals move users between groups, so their changes cross instances in
/// halves. `out` names the sinks.
fn over_script(input: &str, out: &str, bounded: bool) -> String {
    let b = broker();
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    let sink = |name: &str, columns: &str| {
        format!(
            "CREATE TABLE {name} (g STRING, {columns}, PRIMARY KEY (g) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{out}-{name}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');"
        )
    };
    format!(
        "CREATE TABLE events (u STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         {}{}{}
         CREATE VIEW per AS SELECT u, SUM(v) AS total FROM events GROUP BY u;
         INSERT INTO totals SELECT CAST(total % 7 AS STRING) AS g, COUNT(*) AS n, SUM(total) AS s,
           CAST(AVG(total) * 1000 AS BIGINT) AS a FROM per GROUP BY CAST(total % 7 AS STRING);
         INSERT INTO extremes SELECT CAST(total % 5 AS STRING) AS g, MIN(total) AS lo, MAX(total) AS hi
           FROM per GROUP BY CAST(total % 5 AS STRING);
         INSERT INTO members SELECT CAST(total % 2 AS STRING) AS g, COUNT(DISTINCT total) AS d,
           CAST(CHARACTER_LENGTH(STRING_AGG(CONCAT(u, '=', CAST(total AS STRING)), ',' ORDER BY u)) AS BIGINT) AS l,
           COUNT(*) AS n FROM per GROUP BY CAST(total % 2 AS STRING);",
        sink("totals", "n BIGINT, s BIGINT, a BIGINT"),
        sink("extremes", "lo BIGINT, hi BIGINT"),
        sink("members", "d BIGINT, l BIGINT, n BIGINT"),
    )
}

/// The job is killed after a checkpoint commits, after every instance has cut one, and at
/// random times, while changes keep arriving, and the last run finishes it: each sink holds
/// what a computation from the input gives.
#[tokio::test(flavor = "multi_thread")]
async fn group_bys_over_changes_killed_between_and_inside_batches_give_a_fresh_computations_rows() {
    if let Some(dir) = std::env::var_os(CHILD) {
        run_child(Path::new(&dir)).await;
        return;
    }
    let client = Client::new(&broker());
    let (input, out) = (topic("events"), topic("over"));
    create_topic(&input, 4).await;
    let mut random = XorShift(0x9e37_79b9_7f4a_7c15);
    let mut totals: BTreeMap<String, i64> = BTreeMap::new();
    let dir = tempfile::tempdir().unwrap();
    let plan = [
        Some("committed"),
        Some("acks"),
        None,
        Some("committed"),
        None,
        Some("acks"),
        None,
    ];
    for (n, at) in plan.into_iter().enumerate() {
        // Every user first, then changes to some of them, each to its user's partition.
        let users: Vec<usize> = match n {
            0 => (0..USERS).collect(),
            _ => (0..2_000).map(|_| random.below(USERS as u64) as usize).collect(),
        };
        let mut rows = vec![Vec::new(); 4];
        for u in users {
            let v = 1 + random.below(5) as i64;
            *totals.entry(format!("u{u}")).or_default() += v;
            rows[u % 4].push((format!("u{u}"), v, D0 + HOUR));
        }
        for (partition, rows) in rows.into_iter().enumerate() {
            for chunk in rows.chunks(500) {
                produce(&client, &input, partition as i32, chunk.to_vec()).await;
            }
        }
        let after = Duration::from_millis(300 + random.below(700));
        let (test_dir, i, o) = (dir.path().to_path_buf(), input.clone(), out.clone());
        let round = tokio::task::spawn_blocking(move || kill_round(OVER_TEST, &test_dir, &i, &o, "", at, after))
            .await
            .unwrap();
        assert!(
            at.is_none() || round.marker.as_deref() == at,
            "round {n}: {:?}",
            round.marker
        );
    }

    // The last run is at another parallelism than the killed ones.
    let mut settings = config(dir.path());
    settings.cores = 3;
    let job = koral::plan(&over_script(&input, &out, true)).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    tokio::time::timeout(KILL_TEST_HANG_GUARD, koral::run(job, &settings, stopped))
        .await
        .expect("hang guard: the finishing run ends")
        .unwrap();

    type Model = BTreeMap<String, Vec<(String, i64)>>;
    type Of<'a> = dyn Fn(&[(String, i64)]) -> i64 + 'a;
    let grouped = |by: i64| {
        let mut groups: Model = BTreeMap::new();
        for (u, &total) in &totals {
            groups
                .entry((total % by).to_string())
                .or_default()
                .push((u.clone(), total));
        }
        groups
    };
    let check = async |sink: &str, by: i64, column: &str, of: &Of<'_>| {
        let expected: BTreeMap<String, i64> = grouped(by).iter().map(|(g, m)| (g.clone(), of(m))).collect();
        let got = keyed_values(&client, &format!("{out}-{sink}"), "g", column).await;
        assert_eq!(got, expected, "{sink}.{column}");
    };
    let sum = |m: &[(String, i64)]| m.iter().map(|(_, t)| t).sum::<i64>();
    check("totals", 7, "n", &|m| m.len() as i64).await;
    check("totals", 7, "s", &sum).await;
    check("totals", 7, "a", &|m| (sum(m) as f64 / m.len() as f64 * 1000.0) as i64).await;
    check("extremes", 5, "lo", &|m| m.iter().map(|(_, t)| *t).min().unwrap()).await;
    check("extremes", 5, "hi", &|m| m.iter().map(|(_, t)| *t).max().unwrap()).await;
    check("members", 2, "d", &|m| {
        m.iter()
            .map(|(_, t)| t)
            .collect::<std::collections::BTreeSet<_>>()
            .len() as i64
    })
    .await;
    check("members", 2, "l", &|m| {
        let listed: usize = m.iter().map(|(u, t)| u.len() + 1 + t.to_string().len()).sum();
        (listed + m.len() - 1) as i64
    })
    .await;
    check("members", 2, "n", &|m| m.len() as i64).await;
}
