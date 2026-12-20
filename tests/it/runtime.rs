//! The runtime: a job's stages as parallel instances on threads (KOR-92).
//!
//! These tests set the cores themselves, so they mean the same at every `KORAL_TEST_CORES`.
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, config, create_topic, iso, keyed_values, produce_json, read_all, read_partition, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record};
use koral::state::StateStore;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// A job config on `cores` cores.
fn on(cores: usize, dir: &std::path::Path, interval_ms: u64) -> koral::JobConfig {
    let mut config = config(dir, interval_ms);
    config.cores = cores;
    config
}

/// Hang guard for the progress waits in these tests: far above any normal run, only
/// catches a stalled job.
const RUNTIME_TEST_HANG_GUARD: Duration = Duration::from_secs(300);

/// Wait for a hook to report a progress point, failing only at the hang guard.
async fn wait_for_flag(flag: &'static AtomicBool, what: &str) {
    let started = Instant::now();
    while !flag.load(Ordering::SeqCst) {
        if started.elapsed() >= RUNTIME_TEST_HANG_GUARD {
            panic!("hang guard: {what} never reached its point");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[derive(Clone, Copy)]
struct FeedPacing {
    committed_rows: &'static AtomicU64,
    rows_read: &'static AtomicU64,
    rounds_per_batch: u64,
}

struct FeedGate {
    /// The keyed step must have parked before day 2's rows are produced.
    parked: &'static AtomicBool,
    /// Set after the first batch of day 2's rows has been produced.
    started: Option<&'static AtomicBool>,
    /// When present, produce one bounded batch at a time, waiting for a checkpoint that
    /// has committed all rows produced so far before producing the next batch.
    pacing: Option<FeedPacing>,
}

async fn run(script: &str, config: &koral::JobConfig, wait: Duration) -> Result<koral::JobReport, anyhow::Error> {
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    tokio::time::timeout(wait, koral::run(job, config, stopped))
        .await
        .expect("the job should finish")
}

/// `partitions` input partitions with `per` events each (`e<partition * 1000 + i>`).
async fn fill(client: &Client, input: &str, partitions: i32, per: u64) {
    create_topic(input, partitions).await;
    for partition in 0..partitions {
        let records: Vec<Record> = (0..per)
            .map(|i| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(
                    serde_json::json!({"event_id": format!("e{}", partition as u64 * 1000 + i)}).to_string(),
                )),
            })
            .collect();
        client.produce(input, partition, &records).await.unwrap();
    }
}

fn pass_through(input: &str, output: &str, sink_options: &str) -> String {
    pass_through_script(input, output, sink_options, true)
}

fn pass_through_script(input: &str, output: &str, sink_options: &str, bounded: bool) -> String {
    let b = broker();
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TEMPORARY TABLE events (
           event_id STRING NOT NULL, part INT METADATA FROM 'partition' VIRTUAL
         ) WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TEMPORARY TABLE out (event_id STRING NOT NULL, part INT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}'{sink_options});
         INSERT INTO out SELECT event_id, part FROM events;"
    )
}

/// Three source partitions at four cores: each of three instances reads one, the fourth has
/// no partition and is idle. Every row arrives once and each partition's rows keep their order.
#[tokio::test]
async fn a_three_partition_pass_through_at_four_cores_delivers_every_row_once_in_order() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 3, 400).await;
    let dir = tempfile::tempdir().unwrap();
    let report = run(
        &pass_through(&input, &output, ""),
        &on(4, dir.path(), 100),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert_eq!((report.rows_read, report.rows_written), (1200, 1200));
    // Every instance with a partition took rows; the one without took none.
    let by_instance: Vec<u64> = (0..4)
        .map(|i| {
            report
                .source_rows
                .iter()
                .find(|(name, _)| name.ends_with(&format!("@{i}")))
                .map(|(_, rows)| *rows)
                .unwrap_or_else(|| panic!("no report for instance {i}: {:?}", report.source_rows))
        })
        .collect();
    assert_eq!(by_instance, vec![400, 400, 400, 0], "{:?}", report.source_rows);
    let rows = read_all(&client, &output).await;
    assert_eq!(rows.len(), 1200, "every input row arrives once");
    for partition in 0..3i64 {
        let expected: Vec<String> = (0..400).map(|i| format!("e{}", partition * 1000 + i)).collect();
        let seen: Vec<String> = rows
            .iter()
            .filter(|r| r["part"].as_i64() == Some(partition))
            .map(|r| r["event_id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(seen, expected, "partition {partition} keeps its order");
    }
}

/// A sink with no key and no partitioner spreads its rows over every partition of its topic.
#[tokio::test]
async fn a_keyless_sink_with_no_partitioner_writes_every_partition() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 4, 2000).await;
    create_topic(&output, 4).await;
    let dir = tempfile::tempdir().unwrap();
    run(
        &pass_through(&input, &output, ""),
        &on(4, dir.path(), 100),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let mut total = 0;
    for partition in 0..4 {
        let rows = read_partition(&client, &output, partition).await;
        assert!(!rows.is_empty(), "partition {partition} of the output received no row");
        total += rows.len();
    }
    assert_eq!(total, 8000, "every row arrives once");
}

/// `'fixed'` sends writer `i`'s rows to partition `i % P`: at four cores, with four source
/// partitions, each reaches its own output partition; at one core everything lands in 0.
#[tokio::test]
async fn the_fixed_partitioner_keeps_each_writers_rows_in_its_partition() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 4, 300).await;
    create_topic(&output, 4).await;
    let dir = tempfile::tempdir().unwrap();
    let fixed = ", 'sink.partitioner' = 'fixed'";
    run(
        &pass_through(&input, &output, fixed),
        &on(4, dir.path(), 100),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    for partition in 0..4i64 {
        let rows = read_partition(&client, &output, partition as i32).await;
        assert_eq!(rows.len(), 300, "partition {partition}");
        assert!(
            rows.iter().all(|r| r["part"].as_i64() == Some(partition)),
            "output partition {partition} holds another source partition's rows"
        );
    }

    let output = topic("out");
    create_topic(&output, 4).await;
    let dir = tempfile::tempdir().unwrap();
    run(
        &pass_through(&input, &output, fixed),
        &on(1, dir.path(), 100),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert_eq!(
        read_partition(&client, &output, 0).await.len(),
        1200,
        "at one core: partition 0"
    );
    for partition in 1..4 {
        assert!(read_partition(&client, &output, partition).await.is_empty());
    }
}

/// One instance's error ends the job at four cores on the current-thread runtime, within a
/// timeout, with every thread gone: the state directory opens again at once, which it would not
/// with an instance still holding the store.
#[tokio::test(flavor = "current_thread")]
async fn one_instances_error_ends_the_job_at_four_cores_on_the_current_thread_runtime() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 3, 200).await;
    // Partition 2 holds a record that is not a JSON object: its instance fails to decode it.
    client
        .produce(
            &input,
            2,
            &[Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from_static(b"not json")),
            }],
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let error = run(
        &pass_through(&input, &output, ""),
        &on(4, dir.path(), 100),
        Duration::from_secs(30),
    )
    .await
    .unwrap_err();
    assert!(format!("{error:#}").contains("decode events-"), "{error:#}");
    StateStore::open(dir.path()).expect("every instance has left: the state store opens");
}

static COMMIT_FAILS: AtomicBool = AtomicBool::new(true);

fn fail_the_first_commit(point: &str) -> anyhow::Result<()> {
    if point == "commit" && COMMIT_FAILS.swap(false, Ordering::SeqCst) {
        anyhow::bail!("the commit failed");
    }
    Ok(())
}

/// A sum per key into a keyed sink.
fn sums(input: &str, output: &str, bounded: bool) -> String {
    let b = broker();
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TEMPORARY TABLE events (k STRING NOT NULL, v BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TEMPORARY TABLE totals (k STRING, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         INSERT INTO totals SELECT k, SUM(v) AS total FROM events GROUP BY k;"
    )
}

/// A commit that fails fails the job, and a restart gives what an uninterrupted run gives.
#[tokio::test]
async fn a_failed_commit_fails_the_job_and_the_restart_is_exact() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("totals"));
    let rows: Vec<serde_json::Value> = (0..300)
        .map(|i| serde_json::json!({"k": format!("k{}", i % 7), "v": i}))
        .collect();
    produce_json(&client, &input, &rows).await;
    let dir = tempfile::tempdir().unwrap();
    let mut failing = on(4, dir.path(), 10);
    failing.hook = Some(fail_the_first_commit);
    let error = run(&sums(&input, &output, true), &failing, Duration::from_secs(60))
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("the commit failed"), "{error:#}");
    // Nothing was committed: the restart reads everything again.
    assert_eq!(StateStore::open(dir.path()).unwrap().offsets().unwrap().len(), 0);
    let report = run(
        &sums(&input, &output, true),
        &on(4, dir.path(), 10),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert_eq!(report.rows_read, 300);
    let mut expected: BTreeMap<String, i64> = BTreeMap::new();
    for i in 0..300i64 {
        *expected.entry(format!("k{}", i % 7)).or_default() += i;
    }
    assert_eq!(keyed_values(&client, &output, "k", "total").await, expected);
}

static COMMITTING: AtomicBool = AtomicBool::new(false);

/// Make each commit take a second and a half, and say so while it lasts.
fn a_slow_commit(point: &str) -> anyhow::Result<()> {
    if point == "commit" {
        COMMITTING.store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(1500));
        COMMITTING.store(false, Ordering::SeqCst);
    }
    Ok(())
}

/// Rows keep reaching the sink while a checkpoint is being committed: the instances do not
/// wait for the commit, and the output is the uninterrupted run's.
#[tokio::test(flavor = "multi_thread")]
async fn rows_reach_the_sink_during_a_commit_and_the_output_is_whole() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 2, 100).await;
    let dir = tempfile::tempdir().unwrap();
    let mut slow = on(4, dir.path(), 20);
    slow.hook = Some(a_slow_commit);
    let unbounded = pass_through_script(&input, &output, "", false);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&unbounded).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &slow, stopped).await });
    // The first commit starts: its hook holds it.
    let started = std::time::Instant::now();
    while !COMMITTING.load(Ordering::SeqCst) {
        assert!(started.elapsed() < Duration::from_secs(30), "no commit started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // More input arrives while it is held; its rows reach the output before the commit ends.
    let more: Vec<Record> = (0..50)
        .map(|i| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(
                serde_json::json!({"event_id": format!("late{i}")}).to_string(),
            )),
        })
        .collect();
    client.produce(&input, 0, &more).await.unwrap();
    let mut reached_during_the_commit = false;
    while started.elapsed() < Duration::from_secs(30) {
        let mut seen = 0;
        for partition in 0..1 {
            seen += read_partition(&client, &output, partition)
                .await
                .iter()
                .filter(|r| r["event_id"].as_str().unwrap().starts_with("late"))
                .count();
        }
        if seen == 50 {
            reached_during_the_commit = COMMITTING.load(Ordering::SeqCst);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        reached_during_the_commit,
        "the rows did not reach the sink while the commit was held"
    );
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("the job stops")
        .unwrap()
        .unwrap();
    let mut ids: Vec<String> = read_all(&client, &output)
        .await
        .iter()
        .map(|r| r["event_id"].as_str().unwrap().to_string())
        .collect();
    ids.sort();
    let mut expected: Vec<String> = (0..2)
        .flat_map(|p| (0..100).map(move |i| format!("e{}", p * 1000 + i)))
        .chain((0..50).map(|i| format!("late{i}")))
        .collect();
    expected.sort();
    assert_eq!(ids, expected, "every row once");
}

/// A calendar GROUP BY over a source with a watermark: each user's count of today's
/// events changes to 0 when the watermark passes the day. The stage before it holds no
/// watermark and has no window, so its edge to the GROUP BY carries one mark per batch.
fn calendar(input: &str, output: &str, bounded: bool) -> String {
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
         CREATE TABLE totals (u STRING, n BIGINT, PRIMARY KEY (u) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW daily AS SELECT u, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
           FROM events GROUP BY u;
         INSERT INTO totals SELECT u, n FROM daily;"
    )
}

const DAY: i64 = 86_400_000;
/// Midnight, 2026-12-10 UTC.
const D0: i64 = 1_796_860_800_000;

/// Produce `users` users' events into `partitions` partitions of a new topic, a few per
/// user, all on the first day, then a tick row into every partition that moves the watermark
/// into the next day.
async fn calendar_input(client: &Client, partitions: i32, users: usize) -> String {
    let input = topic("events");
    create_topic(&input, partitions).await;
    for partition in 0..partitions {
        let mut rows: Vec<serde_json::Value> = Vec::new();
        for u in (0..users).filter(|u| *u % partitions as usize == partition as usize) {
            for n in 0..3 {
                rows.push(serde_json::json!({"u": format!("u{u}"), "v": n, "ts": iso(D0 + 3_600_000 + n * 60_000)}));
            }
        }
        rows.push(serde_json::json!({"u": format!("tick{partition}"), "v": 0, "ts": iso(D0 + DAY + 2 * 3_600_000)}));
        let records: Vec<Record> = rows
            .iter()
            .map(|v| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(v.to_string())),
            })
            .collect();
        client.produce(&input, partition, &records).await.unwrap();
    }
    input
}

async fn run_calendar(input: &str, cores: usize) -> BTreeMap<String, i64> {
    let client = Client::new(&broker());
    let output = topic("totals");
    let dir = tempfile::tempdir().unwrap();
    let mut config = on(cores, dir.path(), 50);
    config.chunk_keys = 50;
    run(&calendar(input, &output, true), &config, Duration::from_secs(120))
        .await
        .unwrap();
    keyed_values(&client, &output, "u", "n").await
}

/// A stage that holds a watermark behind an edge that sends one mark per batch still
/// advances and steps at four cores, with instances that have no partition, as at one.
#[tokio::test]
async fn a_calendar_group_by_steps_at_four_cores_as_at_one_with_idle_instances() {
    let client = Client::new(&broker());
    // One partition: three of the four source instances are idle.
    let input = calendar_input(&client, 1, 300).await;
    let one = run_calendar(&input, 1).await;
    let four = run_calendar(&input, 4).await;
    assert_eq!(one.len(), 301, "300 users and the tick's");
    assert!(
        one.values().filter(|n| **n == 0).count() >= 300,
        "the day passed: every user's count is back to 0"
    );
    assert_eq!(four, one);
    // Three partitions, each with a tick: the watermark follows the lowest of them, and the
    // final rows are the same.
    let input = calendar_input(&client, 3, 300).await;
    let one = run_calendar(&input, 1).await;
    let four = run_calendar(&input, 4).await;
    assert_eq!(four, one);
    assert!(one.values().filter(|n| **n == 0).count() >= 300);
}

/// Capacity 1 channels, eight cores, a checkpoint every 5 ms, a calendar step that a
/// checkpoint parks over and over, and rows still arriving from eight partitions while it
/// runs (so the parked instance reads them ahead, and stores them): the job finishes with the
/// rows an uninterrupted run gives.
#[tokio::test(flavor = "multi_thread")]
async fn eight_cores_with_capacity_one_channels_and_constant_checkpoints_finish_with_the_rows_of_one_core() {
    let client = Client::new(&broker());
    let input = calendar_input(&client, 8, 4000).await;
    let output = topic("totals");
    let dir = tempfile::tempdir().unwrap();
    let mut stress = on(8, dir.path(), 5);
    stress.chunk_keys = 50;
    stress.channel_capacity = 1;
    stress.group_cache = 100;
    stress.hook = Some(note_eight_step);
    EIGHT_STEP_PARKED.store(false, Ordering::SeqCst);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&calendar(&input, &output, false)).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &stress, stopped).await });
    // Day 2's events keep arriving in every partition while the day change's step runs.
    let gate = FeedGate {
        parked: &EIGHT_STEP_PARKED,
        started: None,
        pacing: None,
    };
    let expected = feed_day_two(&client, &input, 8, 4000, 40, &gate).await;
    let started = Instant::now();
    while keyed_values(&client, &output, "u", "n").await != expected {
        if started.elapsed() >= RUNTIME_TEST_HANG_GUARD {
            panic!("hang guard: the job did not reach the rows of one core");
        }
        assert!(!running.is_finished(), "the job ended early");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    stop.send(true).unwrap();
    let report = tokio::time::timeout(RUNTIME_TEST_HANG_GUARD, running)
        .await
        .expect("hang guard: the job stops")
        .unwrap()
        .unwrap();
    eprintln!(
        "deadlock stress: {} checkpoints, largest stored input {} rows",
        report.checkpoints, report.largest_stash
    );
    assert!(report.checkpoints > 2, "{} checkpoints", report.checkpoints);
    assert!(
        report.largest_stash > 0,
        "no checkpoint stored any input: the stress did not park a step with input flowing"
    );
    // The rows of one core, from a run on one core over the same input.
    let one_core = one_core_rows(&client, &input, &expected).await;
    assert_eq!(keyed_values(&client, &output, "u", "n").await, one_core);
}

/// Day 2's events for `users` users, `rounds` rounds of 100 per partition, produced while a
/// job runs, after its keyed step has parked. Returns the rows (the user's count of day 2's
/// events) a job gives when done.
async fn feed_day_two(
    client: &Client,
    input: &str,
    partitions: i32,
    users: u64,
    rounds: u64,
    gate: &FeedGate,
) -> BTreeMap<String, i64> {
    wait_for_flag(gate.parked, "feed_day_two's step").await;
    let mut expected: BTreeMap<String, i64> = (0..users).map(|u| (format!("u{u}"), 0)).collect();
    for p in 0..partitions {
        expected.insert(format!("tick{p}"), 1);
    }
    let start_rows = gate.pacing.map_or(0, |pacing| pacing.rows_read.load(Ordering::SeqCst));
    let mut produced = 0u64;
    let mut round = 0u64;
    let mut first = true;
    while round < rounds {
        let batch = match gate.pacing {
            Some(pacing) => pacing.rounds_per_batch.max(1).min(rounds - round),
            None => rounds - round,
        };
        let mut batches: Vec<Vec<Record>> = vec![Vec::new(); partitions as usize];
        for round_index in round..round + batch {
            for partition in 0..partitions {
                for i in 0..100u64 {
                    let user = (round_index * 7919 + i * 31 + partition as u64 * 131) % users;
                    *expected.get_mut(&format!("u{user}")).unwrap() += 1;
                    batches[partition as usize].push(Record {
                        offset: 0,
                        timestamp: crate::now_ms(),
                        key: None,
                        value: Some(Bytes::from(
                            serde_json::json!({"u": format!("u{user}"), "v": 1, "ts": iso(D0 + DAY + 3 * 3_600_000)})
                                .to_string(),
                        )),
                    });
                }
            }
        }
        for (partition, records) in batches.iter().enumerate() {
            client.produce(input, partition as i32, records).await.unwrap();
        }
        produced += batch * partitions as u64 * 100;
        round += batch;
        if first {
            if let Some(started) = gate.started {
                started.store(true, Ordering::SeqCst);
            }
            first = false;
        }
        if round < rounds
            && let Some(pacing) = gate.pacing
        {
            let want = start_rows + produced;
            let started = Instant::now();
            while pacing.committed_rows.load(Ordering::SeqCst) < want {
                if started.elapsed() >= RUNTIME_TEST_HANG_GUARD {
                    panic!(
                        "hang guard: checkpoint committed {} of {want} day-2 rows",
                        pacing.committed_rows.load(Ordering::SeqCst)
                    );
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
    expected
}

/// Run the calendar job on one core over the input a topic holds, until it gives `expected`
/// (and say what it gave).
async fn one_core_rows(client: &Client, input: &str, expected: &BTreeMap<String, i64>) -> BTreeMap<String, i64> {
    let output = topic("one-core");
    let dir = tempfile::tempdir().unwrap();
    let mut config = on(1, dir.path(), 200);
    config.chunk_keys = 50;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&calendar(input, &output, false)).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    let started = Instant::now();
    let mut got = keyed_values(client, &output, "u", "n").await;
    while &got != expected {
        if started.elapsed() >= RUNTIME_TEST_HANG_GUARD {
            panic!(
                "hang guard: one core reached {} of {} expected rows",
                got.len(),
                expected.len()
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        got = keyed_values(client, &output, "u", "n").await;
    }
    stop.send(true).unwrap();
    tokio::time::timeout(RUNTIME_TEST_HANG_GUARD, running)
        .await
        .expect("hang guard: the one-core job stops")
        .unwrap()
        .unwrap();
    got
}

static HOLD_THE_COMMIT_REPORT: AtomicBool = AtomicBool::new(true);
static HELD: AtomicBool = AtomicBool::new(false);

/// Hold the job's thread for a second and a half after a commit, before it tells the
/// instances: time for an instance to fail meanwhile.
fn hold_after_the_first_commit(point: &str) -> anyhow::Result<()> {
    if point == "committed" && HOLD_THE_COMMIT_REPORT.swap(false, Ordering::SeqCst) {
        HELD.store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(1500));
    }
    Ok(())
}

/// An instance fails while the job is between a commit and telling the instances: the job's
/// error is that instance's own, not that it could not be sent a message.
#[tokio::test(flavor = "multi_thread")]
async fn an_instance_that_failed_meanwhile_is_the_error_not_that_it_is_gone() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 1, 50).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = on(4, dir.path(), 20);
    config.hook = Some(hold_after_the_first_commit);
    let unbounded = pass_through_script(&input, &output, "", false);
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&unbounded).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    let started = std::time::Instant::now();
    while !HELD.load(Ordering::SeqCst) {
        assert!(started.elapsed() < Duration::from_secs(30), "no commit finished");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    client
        .produce(
            &input,
            0,
            &[Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from_static(b"not json")),
            }],
        )
        .await
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("the job ends")
        .unwrap()
        .unwrap_err();
    let text = format!("{error:#}");
    assert!(text.contains("decode events-") && !text.contains("is gone"), "{text}");
}

static BATCHES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static SECOND_BATCH_HELD: AtomicBool = AtomicBool::new(false);

/// Hold the second batch a source instance takes, after it has taken it and before it
/// has run it.
fn hold_the_second_batch(point: &str) -> anyhow::Result<()> {
    if point == "batch" && BATCHES.fetch_add(1, Ordering::SeqCst) == 1 {
        SECOND_BATCH_HELD.store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(800));
    }
    Ok(())
}

/// A stop that arrives while a source instance holds a batch it has taken: the last
/// checkpoint includes that batch, so a restart reads nothing again and writes nothing twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_while_a_batch_is_in_hand_checkpoints_it() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("out"));
    fill(&client, &input, 1, 50).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = on(1, dir.path(), 20);
    config.hook = Some(hold_the_second_batch);
    let unbounded = pass_through_script(&input, &output, "", false);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&unbounded).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    while read_all(&client, &output).await.len() < 50 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Let the first batch's checkpoint commit, then give the job a second batch.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let more: Vec<Record> = (0..30)
        .map(|i| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(
                serde_json::json!({"event_id": format!("more{i}")}).to_string(),
            )),
        })
        .collect();
    client.produce(&input, 0, &more).await.unwrap();
    let started = std::time::Instant::now();
    while !SECOND_BATCH_HELD.load(Ordering::SeqCst) {
        assert!(started.elapsed() < Duration::from_secs(30), "no second batch");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("the job stops")
        .unwrap()
        .unwrap();
    // Everything was read and checkpointed: a bounded restart takes no row.
    let report = run(
        &pass_through(&input, &output, ""),
        &on(1, dir.path(), 20),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert_eq!(report.rows_read, 0, "the stop's checkpoint left rows to read again");
    assert_eq!(read_all(&client, &output).await.len(), 80, "every row once");
}

static EIGHT_STEP_PARKED: AtomicBool = AtomicBool::new(false);

fn note_eight_step(point: &str) -> anyhow::Result<()> {
    if point == "parked" {
        EIGHT_STEP_PARKED.store(true, Ordering::SeqCst);
    }
    Ok(())
}

static LONG_STEP_PARKED: AtomicBool = AtomicBool::new(false);
static LONG_STEP_PARKED_ACTIVE: AtomicBool = AtomicBool::new(false);
static LONG_STEP_ROWS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static LONG_STEP_CUT_ROWS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static LONG_STEP_ROWS_READ: AtomicU64 = AtomicU64::new(0);
static LONG_STEP_COMMITTED_ROWS: AtomicU64 = AtomicU64::new(0);

fn thread_name() -> String {
    std::thread::current().name().unwrap_or("source").to_string()
}

/// Hold each commit of a checkpoint cut inside the parked step for 300 ms, so input
/// arrives while it is being committed, and record the rows each committed checkpoint
/// includes.
fn a_commit_of_300_ms(point: &str) -> anyhow::Result<()> {
    if point == "commit" {
        if LONG_STEP_PARKED_ACTIVE.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(300));
        }
    } else if point == "parked" {
        LONG_STEP_PARKED.store(true, Ordering::SeqCst);
        LONG_STEP_PARKED_ACTIVE.store(true, Ordering::SeqCst);
    } else if point == "source-cut" {
        let name = thread_name();
        let rows = LONG_STEP_ROWS.lock().unwrap().get(&name).copied().unwrap_or(0);
        LONG_STEP_CUT_ROWS.lock().unwrap().insert(name, rows);
    } else if point == "committed" {
        LONG_STEP_PARKED_ACTIVE.store(false, Ordering::SeqCst);
        let rows: u64 = LONG_STEP_CUT_ROWS.lock().unwrap().values().sum();
        LONG_STEP_COMMITTED_ROWS.store(rows, Ordering::SeqCst);
    } else if let Some(rows) = point.strip_prefix("rows-read:") {
        let rows: u64 = rows.parse()?;
        let name = thread_name();
        let total = {
            let mut rows_by_source = LONG_STEP_ROWS.lock().unwrap();
            rows_by_source.insert(name, rows);
            rows_by_source.values().sum()
        };
        LONG_STEP_ROWS_READ.store(total, Ordering::SeqCst);
    }
    Ok(())
}

/// A long calendar step on four cores, a cache so small that every chunk is over it, a long
/// checkpoint interval (so only the cache asks for checkpoints), and input arriving all the
/// while through capacity-1 channels in batches bounded by the committed checkpoints.
/// Returns the job's report and the rows it gave.
async fn long_step_with_input_arriving(rounds: u64) -> koral::JobReport {
    let client = Client::new(&broker());
    let input = calendar_input(&client, 4, 4000).await;
    let output = topic("totals");
    let dir = tempfile::tempdir().unwrap();
    let mut config = on(4, dir.path(), 60_000);
    config.chunk_keys = 50;
    config.channel_capacity = 1;
    config.group_cache = 100;
    config.hook = Some(a_commit_of_300_ms);
    LONG_STEP_PARKED.store(false, Ordering::SeqCst);
    LONG_STEP_PARKED_ACTIVE.store(false, Ordering::SeqCst);
    LONG_STEP_ROWS.lock().unwrap().clear();
    LONG_STEP_CUT_ROWS.lock().unwrap().clear();
    LONG_STEP_ROWS_READ.store(0, Ordering::SeqCst);
    LONG_STEP_COMMITTED_ROWS.store(0, Ordering::SeqCst);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&calendar(&input, &output, false)).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    let gate = FeedGate {
        parked: &LONG_STEP_PARKED,
        started: None,
        pacing: Some(FeedPacing {
            committed_rows: &LONG_STEP_COMMITTED_ROWS,
            rows_read: &LONG_STEP_ROWS_READ,
            rounds_per_batch: 15,
        }),
    };
    let expected = feed_day_two(&client, &input, 4, 4000, rounds, &gate).await;
    let started = Instant::now();
    while keyed_values(&client, &output, "u", "n").await != expected {
        if started.elapsed() >= RUNTIME_TEST_HANG_GUARD {
            panic!("hang guard: the long step did not reach its rows");
        }
        assert!(!running.is_finished(), "the job ended early");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    stop.send(true).unwrap();
    tokio::time::timeout(RUNTIME_TEST_HANG_GUARD, running)
        .await
        .expect("hang guard: the job stops")
        .unwrap()
        .unwrap()
}

/// A step parked over its cache share reads no channel until a checkpoint is triggered, and a
/// checkpoint's stored input leaves memory once it is committed: input that arrives through a
/// long step, over many checkpoints, is held a checkpoint's worth at a time. The rows are exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_step_reads_nothing_before_a_trigger_and_holds_one_checkpoints_input_in_memory() {
    let report = long_step_with_input_arriving(600).await;
    eprintln!(
        "long step: {} checkpoints, {} rows stored at most, {} of them in memory at most, {} read before a trigger",
        report.checkpoints, report.largest_stash, report.largest_resident_stash, report.stashed_before_a_trigger
    );
    assert_eq!(report.stashed_before_a_trigger, 0, "rows read before any trigger");
    assert!(
        report.largest_stash > 1000,
        "the step stored no input: {}",
        report.largest_stash
    );
    assert!(
        report.largest_resident_stash * 3 <= report.largest_stash,
        "{} of {} stored rows were in memory at once",
        report.largest_resident_stash,
        report.largest_stash
    );
}

static PARKED_AND_WAITING: AtomicBool = AtomicBool::new(false);
static PARKED_FEED_STARTED: AtomicBool = AtomicBool::new(false);

/// Hold each commit for 600 ms, so a step parks while one is in flight (no trigger can come
/// before it ends), and note that a step parked.
fn note_the_park(point: &str) -> anyhow::Result<()> {
    match point {
        "commit" => std::thread::sleep(Duration::from_millis(600)),
        "parked" => PARKED_AND_WAITING.store(true, Ordering::SeqCst),
        _ => {}
    }
    Ok(())
}

/// A stop that arrives while a step waits for a trigger ends the job: the sources, blocked
/// sending to the waiting instance, are let go by a checkpoint it asks for.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_while_a_parked_step_waits_for_a_trigger_ends_the_job() {
    let client = Client::new(&broker());
    let input = calendar_input(&client, 4, 4000).await;
    let output = topic("totals");
    let dir = tempfile::tempdir().unwrap();
    let mut config = on(4, dir.path(), 60_000);
    config.chunk_keys = 50;
    config.channel_capacity = 1;
    config.group_cache = 100;
    config.hook = Some(note_the_park);
    PARKED_AND_WAITING.store(false, Ordering::SeqCst);
    PARKED_FEED_STARTED.store(false, Ordering::SeqCst);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&calendar(&input, &output, false)).await.unwrap();
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    // A backlog behind the step: the sources block sending it.
    let feeder = {
        let (client, input) = (Client::new(&broker()), input.clone());
        tokio::spawn(async move {
            let gate = FeedGate {
                parked: &PARKED_AND_WAITING,
                started: Some(&PARKED_FEED_STARTED),
                pacing: None,
            };
            feed_day_two(&client, &input, 4, 4000, 40, &gate).await
        })
    };
    wait_for_flag(&PARKED_AND_WAITING, "a parked step").await;
    wait_for_flag(&PARKED_FEED_STARTED, "the feeder's first day-2 batch").await;
    stop.send(true).unwrap();
    tokio::time::timeout(RUNTIME_TEST_HANG_GUARD, running)
        .await
        .expect("hang guard: the job ends after a stop that arrived while a step waited for a trigger")
        .unwrap()
        .unwrap();
    feeder.abort();
}
