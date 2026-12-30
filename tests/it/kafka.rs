//! End-to-end tests against a real broker (Kascada or Apache Kafka).
//!
//! Set KORAL_TEST_BROKER to its address, for example `localhost:9092`.

use bytes::{Bytes, BytesMut};
use datafusion::arrow::array::{RecordBatch, StringArray};
use koral::kafka::{Client, Record, StartOffset};
use std::time::Duration;

pub(crate) fn broker() -> String {
    std::env::var("KORAL_TEST_BROKER")
        .expect("set KORAL_TEST_BROKER to a Kafka-compatible broker, for example localhost:9092")
}

pub(crate) fn topic(name: &str) -> String {
    format!("{name}-{}", uuid::Uuid::new_v4().simple())
}

pub(crate) async fn produce_json(client: &Client, topic: &str, values: &[serde_json::Value]) {
    client.partitions(topic, true).await.unwrap();
    let records: Vec<Record> = values
        .iter()
        .map(|v| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(v.to_string())),
        })
        .collect();
    client.produce(topic, 0, &records).await.unwrap();
}

pub(crate) async fn read_all(client: &Client, topic: &str) -> Vec<serde_json::Value> {
    // Tests may poll an output topic before the job's sink has created it.
    client.partitions(topic, true).await.unwrap();
    let end = client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap();
    let mut out = Vec::new();
    let mut offset = 0;
    while offset < end {
        let fetched = client
            .fetch(topic, 0, offset, 1 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        for r in fetched.records {
            // A deleted key is a record with no value: it has no row to return.
            let Some(value) = r.value else {
                continue;
            };
            out.push(serde_json::from_slice(&value).unwrap());
        }
    }
    out
}

fn event(i: u64, kind: &str) -> serde_json::Value {
    serde_json::json!({
        "event_id": format!("e{i}"), "tenant_id": format!("t{}", i % 3), "event_type": kind,
        "user_id": if i.is_multiple_of(2) { serde_json::Value::Null } else { format!("u{i}").into() },
        "unused_field": "ignored"
    })
}

fn script(input: &str, output: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TEMPORARY TABLE events (
           event_id STRING NOT NULL, tenant_id STRING NOT NULL, event_type STRING NOT NULL, user_id STRING
         ) WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TEMPORARY TABLE clicks (event_id STRING NOT NULL, tenant STRING NOT NULL, user_id STRING)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         INSERT INTO clicks SELECT event_id, UPPER(tenant_id), user_id FROM events WHERE event_type = 'click';",
        b = broker()
    )
}

/// The cores a test's job runs on: `KORAL_TEST_CORES` when set (the suite runs at 1, at 4
/// and at the machine's cores), else every core.
pub(crate) fn test_cores() -> usize {
    match std::env::var("KORAL_TEST_CORES") {
        Ok(cores) => cores.parse().expect("KORAL_TEST_CORES is a number of cores"),
        Err(_) => std::thread::available_parallelism()
            .map(|cores| cores.get())
            .unwrap_or(1),
    }
}

pub(crate) fn config(dir: &std::path::Path, interval_ms: u64) -> koral::JobConfig {
    koral::JobConfig {
        state_dir: dir.to_path_buf(),
        checkpoint_interval: Duration::from_millis(interval_ms),
        state_store: Default::default(),
        group_cache: koral::group::CACHE_GROUPS,
        read_buffer_size: koral::connector::DEFAULT_READ_BUFFER_SIZE,
        mini_batch_enabled: false,
        cores: crate::kafka::test_cores(),
        chunk_keys: koral::pipeline::STEP_CHUNK_KEYS,
        channel_capacity: 2,
        hook: Some(note_a_batch),
    }
}

pub(crate) async fn run_bounded(script: &str, dir: &std::path::Path) -> koral::JobReport {
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), koral::run(job, &config(dir, 100), stopped))
        .await
        .expect("bounded job should finish")
        .unwrap()
}

/// A time in milliseconds since the epoch as the `TIMESTAMP` text a job's JSON takes.
pub(crate) fn iso(ms: i64) -> String {
    let secs = ms / 1000;
    let days = secs.div_euclid(86_400);
    let rest = secs.rem_euclid(86_400);
    // 1970-01-01 plus `days`, by the civil-from-days algorithm.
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

/// The last integer `value` per `key` of a keyed sink's topic (partition 0): a record with
/// no value deletes its key.
pub(crate) async fn keyed_values(
    client: &Client,
    topic: &str,
    key: &str,
    value: &str,
) -> std::collections::BTreeMap<String, i64> {
    let end = client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap();
    let mut out = std::collections::BTreeMap::new();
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
            let record_key: serde_json::Value = serde_json::from_slice(&record.key.unwrap()).unwrap();
            let record_key = record_key[key].as_str().unwrap().to_string();
            match record.value {
                Some(bytes) => {
                    let row: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                    out.insert(record_key, row[value].as_i64().unwrap());
                }
                None => {
                    out.remove(&record_key);
                }
            }
        }
    }
    out
}

/// A benchmark's timed section: its wall time and the process's user+system CPU time.
/// ([`timed`] prints the same over the steady-state phase, from the first batch a source
/// instance took to the last, with the load average.)
#[derive(Clone, Copy, Debug)]
pub(crate) struct Timed {
    pub wall: Duration,
    pub cpu: Duration,
    /// Wall and CPU time over the steady-state phase, when the test hook saw batches.
    pub steady_wall: Option<Duration>,
    pub steady_cpu: Option<Duration>,
    /// The 1-minute load average when the timed section started.
    pub load: f64,
}

impl Timed {
    /// CPU time divided by wall time: the cores the process used on average.
    pub fn cores(&self) -> f64 {
        self.cpu.as_secs_f64() / self.wall.as_secs_f64()
    }

    /// CPU time divided by wall time over the steady-state phase.
    pub fn steady_cores(&self) -> f64 {
        self.steady_cpu
            .zip(self.steady_wall)
            .map_or(0.0, |(cpu, wall)| cpu.as_secs_f64() / wall.as_secs_f64())
    }
}

/// When a benchmark's section is timed, the time and CPU at the first and the last batch a
/// source instance took.
type Moment = (std::time::Instant, Duration);
static STEADY: std::sync::Mutex<Option<(Moment, Moment)>> = std::sync::Mutex::new(None);
static STEADY_ARMED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The job's test hook that notes batches while a benchmark's section is timed; any other
/// time it does nothing.
pub(crate) fn note_a_batch(point: &str) -> anyhow::Result<()> {
    if point == "batch" && STEADY_ARMED.load(std::sync::atomic::Ordering::Acquire) {
        let now = (std::time::Instant::now(), process_cpu());
        let mut steady = STEADY.lock().unwrap();
        match &mut *steady {
            None => *steady = Some((now, now)),
            Some((_, last)) => *last = now,
        }
    }
    Ok(())
}

/// The system's 1-minute load average.
fn load_average() -> f64 {
    let mut load = [0f64; 3];
    let got = unsafe { libc::getloadavg(load.as_mut_ptr(), 3) };
    if got < 1 { f64::NAN } else { load[0] }
}

/// Time `future` with its wall time and the process's user+system CPU time, so a
/// benchmark's CPU/wall covers exactly the section that gives its events-per-second
/// figure, not the setup or fill before it; and the same over the steady-state phase.
pub(crate) async fn timed<F: std::future::Future>(future: F) -> (F::Output, Timed) {
    let load = load_average();
    *STEADY.lock().unwrap() = None;
    STEADY_ARMED.store(true, std::sync::atomic::Ordering::Release);
    let before = process_cpu();
    let started = std::time::Instant::now();
    let output = future.await;
    let wall = started.elapsed();
    let cpu = process_cpu().saturating_sub(before);
    STEADY_ARMED.store(false, std::sync::atomic::Ordering::Release);
    let steady = STEADY
        .lock()
        .unwrap()
        .take()
        .map(|((at_first, cpu_first), (at_last, cpu_last))| {
            (at_last.duration_since(at_first), cpu_last.saturating_sub(cpu_first))
        });
    if let Some((steady_wall, steady_cpu)) = steady {
        eprintln!(
            "steady state (first batch taken to last): {steady_wall:?} wall, {steady_cpu:?} CPU, CPU/wall {:.2}; load average at the start {load:.1}",
            steady_cpu.as_secs_f64() / steady_wall.as_secs_f64()
        );
    }
    (
        output,
        Timed {
            wall,
            cpu,
            steady_wall: steady.map(|(wall, _)| wall),
            steady_cpu: steady.map(|(_, cpu)| cpu),
            load,
        },
    )
}

/// The calling process's user and system CPU time so far, summed over all its threads.
///
/// Linux's `getrusage(RUSAGE_SELF)` counts every thread. macOS's counts one thread only
/// (two one-second busy threads report about one second), so there this sums each live
/// thread's own user and system time from Mach instead. The threads a job uses belong to
/// the test's tokio runtime and its blocking pool, which are alive for the whole section,
/// so none of the counted CPU is lost when a task ends.
#[cfg(not(target_os = "macos"))]
fn process_cpu() -> Duration {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    assert_eq!(status, 0, "getrusage(RUSAGE_SELF) failed");
    let usage = unsafe { usage.assume_init() };
    let time = |t: libc::timeval| Duration::from_secs(t.tv_sec as u64) + Duration::from_micros(t.tv_usec as u64);
    time(usage.ru_utime) + time(usage.ru_stime)
}

// libc deprecates mach_task_self() in favour of the mach2 crate; this benchmark-only
// helper needs nothing else from Mach, so it keeps the binding rather than a new
// dependency.
#[allow(deprecated)]
#[cfg(target_os = "macos")]
fn process_cpu() -> Duration {
    #[repr(C)]
    struct TimeValue {
        seconds: i32,
        microseconds: i32,
    }
    #[repr(C)]
    struct ThreadBasicInfo {
        user_time: TimeValue,
        system_time: TimeValue,
        cpu_usage: i32,
        policy: i32,
        run_state: i32,
        flags: i32,
        suspend_count: i32,
        sleep_time: i32,
    }
    const THREAD_BASIC_INFO: libc::c_int = 3;
    // sizeof(thread_basic_info): two time values and six integer fields, in natural_t.
    const THREAD_BASIC_INFO_COUNT: u32 = 10;
    const KERN_SUCCESS: libc::kern_return_t = 0;
    unsafe extern "C" {
        fn task_threads(
            task: libc::mach_port_t,
            threads: *mut *mut libc::mach_port_t,
            count: *mut u32,
        ) -> libc::kern_return_t;
        fn thread_info(
            thread: libc::mach_port_t,
            flavor: libc::c_int,
            info: *mut libc::c_int,
            count: *mut u32,
        ) -> libc::kern_return_t;
        fn task_info(
            task: libc::mach_port_t,
            flavor: libc::c_int,
            info: *mut libc::c_int,
            count: *mut u32,
        ) -> libc::kern_return_t;
        fn mach_port_deallocate(task: libc::mach_port_t, name: libc::mach_port_t) -> libc::kern_return_t;
        fn vm_deallocate(
            target: libc::mach_port_t,
            address: libc::vm_address_t,
            size: libc::vm_size_t,
        ) -> libc::kern_return_t;
    }
    let task = unsafe { libc::mach_task_self() };
    // The time of the threads that have ended (a job's instances end with it) is only in
    // the task's own total, which Mach keeps for terminated threads.
    #[repr(C)]
    struct TaskBasicInfo {
        virtual_size: u64,
        resident_size: u64,
        resident_size_max: u64,
        user_time: TimeValue,
        system_time: TimeValue,
        policy: i32,
        suspend_count: i32,
    }
    const MACH_TASK_BASIC_INFO: libc::c_int = 20;
    const MACH_TASK_BASIC_INFO_COUNT: u32 = 12;
    let mut ended = std::mem::MaybeUninit::<TaskBasicInfo>::uninit();
    let mut ended_size = MACH_TASK_BASIC_INFO_COUNT;
    let status = unsafe { task_info(task, MACH_TASK_BASIC_INFO, ended.as_mut_ptr().cast(), &mut ended_size) };
    assert_eq!(status, KERN_SUCCESS, "task_info");
    let ended = unsafe { ended.assume_init() };
    let mut threads: *mut libc::mach_port_t = std::ptr::null_mut();
    let mut count: u32 = 0;
    let status = unsafe { task_threads(task, &mut threads, &mut count) };
    assert_eq!(status, KERN_SUCCESS, "task_threads");
    let time = |t: TimeValue| Duration::from_secs(t.seconds as u64) + Duration::from_micros(t.microseconds as u64);
    let mut cpu = time(ended.user_time) + time(ended.system_time);
    for i in 0..count {
        let thread = unsafe { *threads.add(i as usize) };
        let mut info = std::mem::MaybeUninit::<ThreadBasicInfo>::uninit();
        let mut size = THREAD_BASIC_INFO_COUNT;
        let status = unsafe { thread_info(thread, THREAD_BASIC_INFO, info.as_mut_ptr().cast(), &mut size) };
        if status == KERN_SUCCESS {
            let info = unsafe { info.assume_init() };
            cpu += time(info.user_time) + time(info.system_time);
        }
        unsafe { mach_port_deallocate(task, thread) };
    }
    unsafe {
        vm_deallocate(
            task,
            threads as libc::vm_address_t,
            (count as usize * std::mem::size_of::<libc::mach_port_t>()) as libc::vm_size_t,
        )
    };
    cpu
}

/// A benchmark's CPU time counts threads that ended during it: two threads that each work
/// a fixed amount, joined before the second reading, add what they used (however loaded the
/// machine is, a fixed amount of work is the same CPU time).
#[test]
fn process_cpu_counts_threads_that_have_ended() {
    let before = process_cpu();
    let busy = || {
        std::thread::spawn(|| {
            let mut x = 0u64;
            for i in 0..400_000_000u64 {
                x = x.wrapping_add(std::hint::black_box(i));
            }
            x
        })
    };
    let (a, b) = (busy(), busy());
    a.join().unwrap();
    b.join().unwrap();
    let counted = process_cpu().saturating_sub(before);
    assert!(
        counted >= Duration::from_millis(150) && counted < Duration::from_secs(60),
        "two ended busy threads counted {counted:?}"
    );
}

#[tokio::test]
async fn filters_and_projects_json_events() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    let events: Vec<_> = (0..20)
        .map(|i| event(i, if i % 4 == 0 { "view" } else { "click" }))
        .collect();
    produce_json(&client, &input, &events).await;
    let dir = tempfile::tempdir().unwrap();
    let report = run_bounded(&script(&input, &output, true), dir.path()).await;
    assert_eq!(report.rows_read, 20);
    assert_eq!(report.rows_written, 15);
    let out = read_all(&client, &output).await;
    let expected: Vec<_> = (0..20u64)
        .filter(|i| i % 4 != 0)
        .map(|i| {
            serde_json::json!({
                "event_id": format!("e{i}"),
                "tenant": format!("T{}", i % 3),
                "user_id": if i.is_multiple_of(2) { serde_json::Value::Null } else { format!("u{i}").into() },
            })
        })
        .collect();
    assert_eq!(out, expected);
}

/// A job that reads a topic another of its INSERTs writes does not wait for itself: its
/// sinks are opened, creating their topics, before its sources wait for theirs.
#[tokio::test]
async fn a_job_reading_its_own_output_topic_does_not_wait_for_itself() {
    let client = Client::new(&broker());
    let (input, middle, output) = (topic("events"), topic("middle"), topic("clicks"));
    produce_json(&client, &input, &(0..3).map(|i| event(i, "click")).collect::<Vec<_>>()).await;
    let b = broker();
    let columns = "event_id STRING NOT NULL, tenant_id STRING NOT NULL, event_type STRING NOT NULL, user_id STRING";
    let script = format!(
        "CREATE TABLE events ({columns}) WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
             'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
         CREATE TABLE middle ({columns}) WITH ('connector' = 'kafka', 'topic' = '{middle}', 'format' = 'json',
             'properties.bootstrap.servers' = '{b}');
         CREATE TABLE clicks (event_id STRING) WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
             'properties.bootstrap.servers' = '{b}');
         INSERT INTO middle SELECT * FROM events;
         INSERT INTO clicks SELECT event_id FROM middle;"
    );
    let dir = tempfile::tempdir().unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script).await.unwrap();
    let job_config = config(dir.path(), 60_000);
    let running = tokio::spawn(async move { koral::run(job, &job_config, stopped).await });
    for _ in 0..200 {
        if read_all(&client, &output).await.len() >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!running.is_finished(), "the job runs: {:?}", running.await);
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();
    assert_eq!(read_all(&client, &output).await.len(), 3);
}

/// A job may start before whatever writes its input has created the topic: it waits for
/// the topic, then reads it from the start, rather than failing.
#[tokio::test]
async fn an_unbounded_job_waits_for_its_source_topic() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    let dir = tempfile::tempdir().unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script(&input, &output, false)).await.unwrap();
    let first = config(dir.path(), 60_000);
    let running = tokio::spawn(async move { koral::run(job, &first, stopped).await });
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!running.is_finished(), "the job waits rather than failing");
    produce_json(&client, &input, &(0..3).map(|i| event(i, "click")).collect::<Vec<_>>()).await;
    while read_all(&client, &output).await.len() < 3 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.send(true).unwrap();
    assert_eq!(running.await.unwrap().unwrap().rows_written, 3);

    // Stopped while still waiting: it ends cleanly, having done nothing.
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script(&topic("never"), &output, false)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let second = config(dir.path(), 60_000);
    let running = tokio::spawn(async move { koral::run(job, &second, stopped).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.send(true).unwrap();
    assert_eq!(running.await.unwrap().unwrap().rows_read, 0);
}

#[tokio::test]
async fn a_restarted_job_resumes_from_its_checkpoint() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    produce_json(&client, &input, &(0..10).map(|i| event(i, "click")).collect::<Vec<_>>()).await;
    let dir = tempfile::tempdir().unwrap();

    // An unbounded job, stopped cleanly once it has written everything so far.
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script(&input, &output, false)).await.unwrap();
    let config = config(dir.path(), 60_000);
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    while read_all(&client, &output).await.len() < 10 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.send(true).unwrap();
    let first = running.await.unwrap().unwrap();
    assert_eq!(first.rows_written, 10);

    // New input, then the job again: it continues where it stopped.
    produce_json(
        &client,
        &input,
        &(10..15).map(|i| event(i, "click")).collect::<Vec<_>>(),
    )
    .await;
    let second = run_bounded(&script(&input, &output, true), dir.path()).await;
    assert_eq!(second.rows_read, 5);
    let ids: Vec<_> = read_all(&client, &output)
        .await
        .iter()
        .map(|v| v["event_id"].clone())
        .collect();
    let expected: Vec<serde_json::Value> = (0..15).map(|i| format!("e{i}").into()).collect();
    assert_eq!(ids, expected, "every row exactly once after a clean stop");
}

/// A quiet job still checkpoints on its interval: its last batch's input is committed
/// while no new input arrives, so a crash right after does not read it again.
#[tokio::test]
async fn a_quiet_job_still_checkpoints_on_its_interval() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    produce_json(&client, &input, &(0..10).map(|i| event(i, "click")).collect::<Vec<_>>()).await;
    let dir = tempfile::tempdir().unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script(&input, &output, false)).await.unwrap();
    let job_config = config(dir.path(), 10_000);
    let running = tokio::spawn(async move { koral::run(job, &job_config, stopped).await });
    while read_all(&client, &output).await.len() < 10 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // No further input: the 10 s interval must commit the batch taken above. Opening the
    // job takes far less than 10 s, so only a wake while quiet can checkpoint it.
    tokio::time::sleep(Duration::from_millis(12_000)).await;
    running.abort();
    let _ = running.await;
    drop(stop);

    // A restarted bounded job resumes after the quiet checkpoint, so it reads nothing.
    let second = run_bounded(&script(&input, &output, true), dir.path()).await;
    assert_eq!(second.rows_read, 0, "the quiet checkpoint covered every row");
    assert_eq!(read_all(&client, &output).await.len(), 10, "no row is written again");
}

#[tokio::test]
async fn a_crashed_job_loses_nothing() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    produce_json(&client, &input, &(0..10).map(|i| event(i, "click")).collect::<Vec<_>>()).await;
    let dir = tempfile::tempdir().unwrap();

    // Run until the output is written, then abort without the final checkpoint.
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script(&input, &output, false)).await.unwrap();
    let config = config(dir.path(), 3_600_000);
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    while read_all(&client, &output).await.len() < 10 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    running.abort();
    let _ = running.await;

    produce_json(
        &client,
        &input,
        &(10..12).map(|i| event(i, "click")).collect::<Vec<_>>(),
    )
    .await;
    run_bounded(&script(&input, &output, true), dir.path()).await;
    let ids: Vec<String> = read_all(&client, &output)
        .await
        .iter()
        .map(|v| v["event_id"].as_str().unwrap().to_string())
        .collect();
    for i in 0..12 {
        assert!(ids.contains(&format!("e{i}")), "e{i} was lost");
    }
    // No checkpoint was taken, so the replay repeats the first ten rows: at-least-once.
    assert_eq!(ids.len(), 22);
}

#[tokio::test]
async fn reads_lz4_compressed_batches() {
    use kafka_protocol::records::*;
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    client.partitions(&input, true).await.unwrap();
    // Encode an LZ4 batch the way Arcstream's producer sends them.
    let records: Vec<_> = (0..5)
        .map(|i| kafka_protocol::records::Record {
            transactional: false,
            control: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset: i,
            sequence: i as i32,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(event(i as u64, "click").to_string())),
            headers: Default::default(),
            delete_horizon: false,
        })
        .collect();
    let mut batch = BytesMut::new();
    let compress = |input: &mut BytesMut, out: &mut BytesMut, _c: Compression| -> anyhow::Result<()> {
        use std::io::Write;
        let mut e = lz4_flex::frame::FrameEncoder::new(Vec::new());
        e.write_all(input)?;
        out.extend_from_slice(&e.finish()?);
        Ok(())
    };
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::Lz4,
    };
    RecordBatchEncoder::encode_with_custom_compression(&mut batch, records.iter(), &options, Some(compress)).unwrap();
    produce_raw(&input, batch.freeze()).await;
    let dir = tempfile::tempdir().unwrap();
    let report = run_bounded(&script(&input, &output, true), dir.path()).await;
    assert_eq!((report.rows_read, report.rows_written), (5, 5));
}

/// Produce an already-encoded record batch, bypassing the client's encoder.
async fn produce_raw(topic: &str, batch: Bytes) {
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    use kafka_protocol::messages::*;
    use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut p = PartitionProduceData::default();
    p.index = 0;
    p.records = Some(batch);
    let mut t = TopicProduceData::default();
    t.name = TopicName(StrBytes::from_string(topic.to_string()));
    t.partition_data.push(p);
    let mut request = ProduceRequest::default();
    request.acks = -1;
    request.timeout_ms = 5_000;
    request.topic_data.push(t);
    let mut header = RequestHeader::default();
    header.request_api_key = ProduceRequest::KEY;
    header.request_api_version = 8;
    header.correlation_id = 1;
    let mut buf = BytesMut::new();
    header.encode(&mut buf, ProduceRequest::header_version(8)).unwrap();
    request.encode(&mut buf, 8).unwrap();
    let mut stream = tokio::net::TcpStream::connect(broker()).await.unwrap();
    stream.write_i32(buf.len() as i32).await.unwrap();
    stream.write_all(&buf).await.unwrap();
    let len = stream.read_i32().await.unwrap();
    let mut body = vec![0u8; len as usize];
    stream.read_exact(&mut body).await.unwrap();
    let mut body = Bytes::from(body);
    ResponseHeader::decode(&mut body, ProduceResponse::header_version(8)).unwrap();
    let response = ProduceResponse::decode(&mut body, 8).unwrap();
    assert_eq!(response.responses[0].partition_responses[0].error_code, 0);
}

#[tokio::test]
async fn a_null_in_a_not_null_column_fails_clearly() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    produce_json(&client, &input, &[event(1, "click")]).await;
    let dir = tempfile::tempdir().unwrap();
    // event_id is NOT NULL in the sink; feed it user_id, which is NULL for even events.
    let bad = script(&input, &output, true).replace("SELECT event_id, UPPER", "SELECT user_id AS id, UPPER");
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&bad).await.unwrap();
    // e1 has a user ID, so produce one without.
    produce_json(&client, &input, &[event(2, "click")]).await;
    let err = koral::run(job, &config(dir.path(), 100), stopped).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("'event_id' of clicks is NOT NULL"),
        "{err:#}"
    );
}

#[tokio::test]
async fn a_source_on_a_missing_topic_fails_clearly() {
    let (input, output) = (topic("missing"), topic("clicks"));
    let dir = tempfile::tempdir().unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script(&input, &output, true)).await.unwrap();
    let err = koral::run(job, &config(dir.path(), 100), stopped).await.unwrap_err();
    assert!(format!("{err:#}").contains("UnknownTopicOrPartition"), "{err:#}");
}

/// Arcstream's unified and merges jobs, run on rows shaped like the identity job's output.
#[tokio::test]
async fn arcstream_unified_and_merges_jobs() {
    let client = Client::new(&broker());
    let capture = topic("identity-capture");
    let (unified, merges) = (topic("unified-events"), topic("identity-merges"));
    let rows: Vec<_> = (0..6)
        .map(|i| {
            serde_json::json!({
                "event_id": format!("e{i}"), "event_type": "page_view", "tenant_id": "acme",
                "event_time": format!("2026-12-09T10:00:0{i}Z"), "canonical_id": format!("c{}", i / 2),
                "anonymous_id": format!("a{i}"), "user_id": null, "session_id": "s1",
                "page_url": "/home", "referrer": null, "element_id": null, "feature_name": null,
                "device_type": "desktop", "browser": "firefox", "os": "linux", "country": "AU",
                "properties": "{}", "user_binding": null,
                "merge_old": if i == 3 { serde_json::Value::from("a3") } else { serde_json::Value::Null },
            })
        })
        .collect();
    produce_json(&client, &capture, &rows).await;
    let load = |file: &str, out: &str, out_topic: &str| {
        std::fs::read_to_string(format!("examples/arcstream/{file}"))
            .unwrap()
            .replace("redpanda:9092", &broker())
            .replace("'identity-capture'", &format!("'{capture}'"))
            .replace(&format!("'{out}'"), &format!("'{out_topic}'"))
            .replace(
                "'earliest-offset'",
                "'earliest-offset', 'scan.bounded.mode' = 'latest-offset'",
            )
    };
    let dir = tempfile::tempdir().unwrap();
    run_bounded(&load("unified.sql", "unified-events", &unified), &dir.path().join("u")).await;
    run_bounded(&load("merges.sql", "identity-merges", &merges), &dir.path().join("m")).await;

    let unified_rows = read_all(&client, &unified).await;
    assert_eq!(unified_rows.len(), 6);
    let mut expected = rows[2].clone();
    let fields = expected.as_object_mut().unwrap();
    fields.remove("merge_old");
    fields.remove("user_binding");
    assert_eq!(unified_rows[2], expected);
    assert_eq!(
        read_all(&client, &merges).await,
        vec![serde_json::json!({
            "old_canonical_id": "a3", "canonical_id": "c1", "tenant_id": "acme", "merged_at": "2026-12-09T10:00:03Z"
        })]
    );
}

/// A producer setting on a table that is only read would be ignored, so the job is refused.
#[tokio::test]
async fn producer_settings_on_a_source_are_refused() {
    let (input, output) = (topic("events"), topic("clicks"));
    for option in [
        "batch.size",
        "linger.ms",
        "max.request.size",
        "buffer.memory",
        "delivery.timeout.ms",
        "request.timeout.ms",
        "compression.type",
    ] {
        let bad = script(&input, &output, true).replacen(
            "'format' = 'json',",
            &format!("'format' = 'json', 'properties.{option}' = '1',"),
            1,
        );
        let dir = tempfile::tempdir().unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let job = koral::plan(&bad).await.unwrap();
        let err = koral::run(job, &config(dir.path(), 100), stopped).await.unwrap_err();
        let err = format!("{err:#}");
        assert!(
            err.contains(&format!(
                "table events: 'properties.{option}' applies to a table that is written to"
            )),
            "{err}"
        );
    }
}

/// A table one INSERT writes and another reads takes producer settings. Its rows, with
/// NULLs, empty strings and values far above the batch size, come through both writes as
/// they were, whatever the settings.
#[tokio::test]
async fn a_table_written_and_read_takes_producer_settings_and_keeps_every_value() {
    let client = Client::new(&broker());
    let (input, middle, output) = (topic("events"), topic("middle"), topic("out"));
    let large = "é".repeat(200_000);
    let rows = [
        serde_json::json!({"k": "a", "v": ""}),
        serde_json::json!({"k": "b", "v": null}),
        serde_json::json!({"k": "c", "v": large}),
        serde_json::json!({"k": "d", "v": "plain"}),
    ];
    for settings in [
        "'properties.batch.size' = '0', 'properties.linger.ms' = '0'",
        "'properties.batch.size' = '1024', 'properties.linger.ms' = '20',
         'properties.max.request.size' = '1000000', 'properties.buffer.memory' = '2000000'",
        "'properties.batch.size' = '1024', 'properties.linger.ms' = '20',
         'properties.max.request.size' = '1000000', 'properties.buffer.memory' = '2000000',
         'properties.compression.type' = 'lz4'",
    ] {
        let (input, middle, output) = (
            format!("{input}-{}", settings.len()),
            format!("{middle}-{}", settings.len()),
            format!("{output}-{}", settings.len()),
        );
        produce_json(&client, &input, &rows).await;
        let table = |name: &str, topic: &str, options: &str| {
            format!(
                "CREATE TABLE {name} (k STRING NOT NULL, v STRING) WITH ('connector' = 'kafka',
                   'topic' = '{topic}', 'format' = 'json', 'properties.bootstrap.servers' = '{}'{options});",
                broker()
            )
        };
        let script = format!(
            "{} {} {}
             INSERT INTO middle SELECT k, v FROM events;
             INSERT INTO out SELECT k, v FROM middle;",
            table("events", &input, ""),
            table("middle", &middle, &format!(", {settings}")),
            table("out", &output, &format!(", {settings}")),
        );
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let job = koral::plan(&script).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let config = config(dir.path(), 100);
        let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
        let written = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let written = read_all(&client, &output).await;
                if written.len() >= rows.len() {
                    return written;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("every row comes through");
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();
        assert_eq!(written, rows, "{settings}");
    }
}

/// The batches the broker stored for a partition, read without decoding them.
async fn stored_batches(topic: &str, partition: i32) -> Vec<Bytes> {
    use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
    use kafka_protocol::messages::*;
    use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut p = FetchPartition::default();
    p.partition = partition;
    p.fetch_offset = 0;
    p.current_leader_epoch = -1;
    p.log_start_offset = -1;
    p.partition_max_bytes = 32 * 1024 * 1024;
    let mut t = FetchTopic::default();
    t.topic = TopicName(StrBytes::from_string(topic.to_string()));
    t.partitions.push(p);
    let mut request = FetchRequest::default();
    request.replica_id = BrokerId(-1);
    request.max_wait_ms = 100;
    request.min_bytes = 1;
    request.max_bytes = 32 * 1024 * 1024;
    request.isolation_level = 1;
    request.session_epoch = -1;
    request.topics.push(t);
    let mut header = RequestHeader::default();
    header.request_api_key = FetchRequest::KEY;
    header.request_api_version = 11;
    header.correlation_id = 1;
    header.client_id = Some(StrBytes::from_static_str("koral-test"));
    let mut buf = BytesMut::new();
    header.encode(&mut buf, FetchRequest::header_version(11)).unwrap();
    request.encode(&mut buf, 11).unwrap();
    let mut stream = tokio::net::TcpStream::connect(broker()).await.unwrap();
    stream.write_i32(buf.len() as i32).await.unwrap();
    stream.write_all(&buf).await.unwrap();
    let len = stream.read_i32().await.unwrap();
    let mut body = vec![0u8; len as usize];
    stream.read_exact(&mut body).await.unwrap();
    let mut body = Bytes::from(body);
    ResponseHeader::decode(&mut body, FetchResponse::header_version(11)).unwrap();
    let response = FetchResponse::decode(&mut body, 11).unwrap();
    let data = &response.responses[0].partitions[0];
    assert_eq!(data.error_code, 0, "fetch {topic}-{partition}");
    let mut records = data.records.clone().unwrap_or_default();
    let mut batches = Vec::new();
    while records.len() >= 12 {
        let length = i32::from_be_bytes(records[8..12].try_into().unwrap()) as usize;
        if records.len() < 12 + length {
            break;
        }
        batches.push(records.split_to(12 + length));
    }
    batches
}

/// Every supported codec stores batches with that codec in the attributes, and Koral reads
/// the same rows back: keys, values and deletes, including a one-record batch, an
/// incompressible batch and a batch of a few megabytes.
#[tokio::test]
async fn compressed_sinks_store_the_codec_and_koral_reads_keys_and_deletes_back() {
    use datafusion::arrow::array::BooleanArray;
    use koral::connector::{Clients, KafkaSink};
    let client = Client::new(&broker());
    // A few megabytes of a repeated value, and random letters that LZ4 cannot shrink.
    let large = "abcdefgh".repeat(250_000);
    let mut state = 0x1234_5678_9abc_def0u64;
    let random: String = (0..200_000)
        .map(|_| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (b'a' + ((state >> 33) % 26) as u8) as char
        })
        .collect();
    let expected = vec![
        (Some(r#"{"k":"k1"}"#.into()), Some(r#"{"k":"k1","v":"alpha"}"#.into())),
        (Some(r#"{"k":"k2"}"#.into()), Some(r#"{"k":"k2","v":"beta"}"#.into())),
        (Some(r#"{"k":"k3"}"#.into()), Some(r#"{"k":"k3","v":"gamma"}"#.into())),
        (Some(r#"{"k":"k1"}"#.into()), None),
        (
            Some(r#"{"k":"k4"}"#.into()),
            Some(format!(r#"{{"k":"k4","v":"{random}"}}"#)),
        ),
        (
            Some(r#"{"k":"k5"}"#.into()),
            Some(format!(r#"{{"k":"k5","v":"{large}"}}"#)),
        ),
    ];
    for (codec, option, id) in [
        ("none", ", 'properties.compression.type' = 'none'", 0),
        ("lz4", ", 'properties.compression.type' = 'lz4'", 3),
        ("snappy", ", 'properties.compression.type' = 'snappy'", 2),
        ("gzip", ", 'properties.compression.type' = 'gzip'", 1),
        ("zstd", ", 'properties.compression.type' = 'zstd'", 4),
        ("default", "", 4),
    ] {
        let output = topic(&format!("compressed-{codec}"));
        create_topic_with_configs(&output, 1, &[("max.message.bytes", "16777216")]).await;
        let script = format!(
            "CREATE TEMPORARY TABLE src (k STRING NOT NULL, v STRING)
               WITH ('connector' = 'kafka', 'topic' = '{}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{}');
             CREATE TABLE out (k STRING NOT NULL, v STRING, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{}'{option});
             INSERT INTO out SELECT k, v FROM src;",
            topic("unused"),
            broker(),
            broker()
        );
        let job = koral::plan(&script).await.unwrap();
        let mut clients = Clients::default();
        let sink = KafkaSink::open(&job.tables["out"], &mut clients).await.unwrap();
        let schema = job.tables["out"].schema.clone();
        let column = |index: usize, values: Vec<Option<&str>>| {
            let array = StringArray::from(values);
            datafusion::arrow::compute::cast(&array, schema.field(index).data_type()).unwrap()
        };
        // One record in its own batch.
        let one = RecordBatch::try_new(
            schema.clone(),
            vec![column(0, vec![Some("k1")]), column(1, vec![Some("alpha")])],
        )
        .unwrap();
        sink.write(&one, None).await.unwrap();
        sink.flush().await.unwrap();
        // Normal rows, a delete, random bytes, then a few megabytes in a batch of its own.
        let keys = column(0, vec![Some("k2"), Some("k3"), Some("k1"), Some("k4"), Some("k5")]);
        let values = column(
            1,
            vec![
                Some("beta"),
                Some("gamma"),
                Some("delta"),
                Some(random.as_str()),
                Some(large.as_str()),
            ],
        );
        let deleted = BooleanArray::from(vec![false, false, true, false, false]);
        let rest = RecordBatch::try_new(schema, vec![keys, values]).unwrap();
        sink.write(&rest, Some(&deleted)).await.unwrap();
        sink.flush().await.unwrap();
        drop(sink);
        let batches = stored_batches(&output, 0).await;
        assert!(
            batches.len() >= 3,
            "{codec}: {} batches, expected the one-row, random and large batches",
            batches.len()
        );
        for stored in &batches {
            let attributes = i16::from_be_bytes([stored[21], stored[22]]);
            assert_eq!(attributes & 7, id, "{codec}: stored codec");
        }
        let fetched = client
            .fetch(&output, 0, 0, 16 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        let records: Vec<(Option<String>, Option<String>)> = fetched
            .records
            .into_iter()
            .map(|r| {
                (
                    r.key.map(|k| String::from_utf8(k.to_vec()).unwrap()),
                    r.value.map(|v| String::from_utf8(v.to_vec()).unwrap()),
                )
            })
            .collect();
        assert_eq!(records, expected, "{codec}");
    }
}

/// Compression does not get a batch past the broker's own message size limit: an
/// incompressible record above it still fails the send.
#[tokio::test]
async fn compression_still_respects_the_brokers_message_size_limit() {
    use koral::connector::{Clients, KafkaSink};
    let output = topic("compressed-too-large");
    let script = format!(
        "CREATE TEMPORARY TABLE src (v STRING) WITH ('connector' = 'kafka', 'topic' = '{}',
           'format' = 'json', 'properties.bootstrap.servers' = '{}');
         CREATE TABLE out (v STRING) WITH ('connector' = 'kafka', 'topic' = '{output}',
           'format' = 'json', 'properties.bootstrap.servers' = '{}',
           'properties.compression.type' = 'lz4', 'properties.linger.ms' = '0');
         INSERT INTO out SELECT v FROM src;",
        topic("unused"),
        broker(),
        broker()
    );
    let job = koral::plan(&script).await.unwrap();
    let mut clients = Clients::default();
    let sink = KafkaSink::open(&job.tables["out"], &mut clients).await.unwrap();
    // 2 MiB of pseudo-random letters, which LZ4 cannot shrink under the broker's ~1 MiB
    // default message.max.bytes.
    let mut state = 0x1234_5678_9abc_def0u64;
    let value: String = (0..2 * 1024 * 1024)
        .map(|_| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (b'a' + ((state >> 33) % 26) as u8) as char
        })
        .collect();
    let schema = job.tables["out"].schema.clone();
    let values = StringArray::from(vec![Some(value)]);
    let values = datafusion::arrow::compute::cast(&values, schema.field(0).data_type()).unwrap();
    let batch = RecordBatch::try_new(schema, vec![values]).unwrap();
    sink.write(&batch, None).await.unwrap();
    let err = sink.flush().await.unwrap_err();
    assert!(format!("{err:#}").contains("produce"), "{err:#}");
}

/// A row too large for `max.request.size` stops the job with an error naming the option.
#[tokio::test]
async fn a_row_above_max_request_size_stops_the_job() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    let mut row = event(1, "click");
    row["event_id"] = "x".repeat(2_000).into();
    produce_json(&client, &input, &[row]).await;
    let script = script(&input, &output, true);
    let at = script.find(&output).unwrap();
    let (before, after) = script.split_at(at);
    let small = format!(
        "{before}{}",
        after.replacen(
            "'format' = 'json',",
            "'format' = 'json', 'properties.max.request.size' = '1000', 'properties.compression.type' = 'none',",
            1
        )
    );
    let dir = tempfile::tempdir().unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&small).await.unwrap();
    let err = koral::run(job, &config(dir.path(), 100), stopped).await.unwrap_err();
    let err = format!("{err:#}");
    assert!(err.contains("'properties.max.request.size' (1000 bytes)"), "{err}");
}

/// Create a topic with several partitions.
pub(crate) async fn create_topic(name: &str, partitions: i32) {
    create_topic_with_configs(name, partitions, &[]).await;
}

/// Create a topic with several partitions and topic configuration entries.
async fn create_topic_with_configs(name: &str, partitions: i32, configs: &[(&str, &str)]) {
    use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
    use kafka_protocol::messages::*;
    use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut t = CreatableTopic::default();
    t.name = TopicName(StrBytes::from_string(name.to_string()));
    t.num_partitions = partitions;
    t.replication_factor = 1;
    t.configs = configs
        .iter()
        .map(|(key, value)| {
            let mut c = CreatableTopicConfig::default();
            c.name = StrBytes::from_string((*key).to_string());
            c.value = Some(StrBytes::from_string((*value).to_string()));
            c
        })
        .collect();
    let mut request = CreateTopicsRequest::default();
    request.topics.push(t);
    request.timeout_ms = 10_000;
    let mut header = RequestHeader::default();
    header.request_api_key = CreateTopicsRequest::KEY;
    header.request_api_version = 5;
    header.correlation_id = 1;
    let mut buf = BytesMut::new();
    header.encode(&mut buf, CreateTopicsRequest::header_version(5)).unwrap();
    request.encode(&mut buf, 5).unwrap();
    let mut stream = tokio::net::TcpStream::connect(broker()).await.unwrap();
    stream.write_i32(buf.len() as i32).await.unwrap();
    stream.write_all(&buf).await.unwrap();
    let len = stream.read_i32().await.unwrap();
    let mut body = vec![0u8; len as usize];
    stream.read_exact(&mut body).await.unwrap();
    let mut body = Bytes::from(body);
    ResponseHeader::decode(&mut body, CreateTopicsResponse::header_version(5)).unwrap();
    let response = CreateTopicsResponse::decode(&mut body, 5).unwrap();
    assert_eq!(response.topics[0].error_code, 0, "create topic {name}");
    // Kafka creates topics asynchronously: wait until every partition has a leader.
    // (The topic exists now, so allowing creation only makes the client wait for it.)
    let client = Client::new(&broker());
    assert_eq!(client.partitions(name, true).await.unwrap(), partitions);
}

/// Every value of one partition of a topic, in order.
pub(crate) async fn read_partition(client: &Client, topic: &str, partition: i32) -> Vec<serde_json::Value> {
    let end = client
        .resolve_offset(topic, partition, StartOffset::Latest)
        .await
        .unwrap();
    let mut out = Vec::new();
    let mut offset = 0;
    while offset < end {
        let fetched = client
            .fetch(topic, partition, offset, 1 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        for r in fetched.records {
            let Some(value) = r.value else {
                continue;
            };
            out.push(serde_json::from_slice(&value).unwrap());
        }
    }
    out
}

#[tokio::test]
async fn a_large_fetch_is_read_in_full() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    // Small records, so one fetch holds far more than the JSON decoder's default batch of 1024.
    let events: Vec<_> = (0..3000).map(|i| event(i, "click")).collect();
    for chunk in events.chunks(1000) {
        produce_json(&client, &input, chunk).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let report = run_bounded(&script(&input, &output, true), dir.path()).await;
    assert_eq!((report.rows_read, report.rows_written), (3000, 3000));
    assert_eq!(read_all(&client, &output).await.len(), 3000);
}

/// The job's read buffer size and the two table fetch limits apply to a real job, and an
/// invalid fetch limit is refused at start-up.
#[tokio::test]
async fn read_buffer_size_and_fetch_limits_apply_to_a_real_job() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    let events: Vec<_> = (0..2000).map(|i| event(i, "click")).collect();
    for chunk in events.chunks(100) {
        produce_json(&client, &input, chunk).await;
    }
    let bounded = script(&input, &output, true).replacen(
        "'format' = 'json',",
        "'format' = 'json', 'properties.max.partition.fetch.bytes' = '16384', 'properties.fetch.max.bytes' = '32768',",
        1,
    );
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path(), 100);
    cfg.read_buffer_size = 32 * 1024;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&bounded).await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(60), koral::run(job, &cfg, stopped))
        .await
        .expect("bounded job finishes")
        .unwrap();
    assert_eq!((report.rows_read, report.rows_written), (2000, 2000));
    assert!(
        report.largest_read_held > 0 && report.largest_read_held <= cfg.read_buffer_size + 64 * 1024,
        "held {} for a {}-byte limit",
        report.largest_read_held,
        cfg.read_buffer_size
    );
    assert_eq!(read_all(&client, &output).await.len(), 2000);

    for key in ["properties.max.partition.fetch.bytes", "properties.fetch.max.bytes"] {
        let dir = tempfile::tempdir().unwrap();
        let bad = script(&input, &output, true).replacen(
            "'format' = 'json',",
            &format!("'format' = 'json', '{key}' = '0',"),
            1,
        );
        let job = koral::plan(&bad).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let error = koral::run(job, &config(dir.path(), 100), stopped)
            .await
            .expect_err("an invalid fetch limit is refused");
        assert!(format!("{error:#}").contains(key), "{error:#}");
    }
}

#[tokio::test]
async fn a_record_that_is_not_exactly_one_json_object_fails() {
    for bad in [
        "",
        "   ",
        "{\"event_id\":\"a\",\"tenant_id\":\"t\",\"event_type\":\"click\"}{\"event_id\":\"b\",\"tenant_id\":\"t\",\"event_type\":\"click\"}",
    ] {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("clicks"));
        client.partitions(&input, true).await.unwrap();
        let record = Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(bad)),
        };
        client.produce(&input, 0, &[record]).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let job = koral::plan(&script(&input, &output, true)).await.unwrap();
        let err = koral::run(job, &config(dir.path(), 100), stopped).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("not exactly one JSON object"),
            "{bad:?}: {err:#}"
        );
    }
}

#[tokio::test]
async fn table_names_are_case_insensitive_unless_quoted() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    produce_json(&client, &input, &[event(1, "click")]).await;
    let dir = tempfile::tempdir().unwrap();
    let mixed = script(&input, &output, true)
        .replace("TABLE events", "TABLE Events")
        .replace("FROM events", "FROM EVENTS")
        .replace("INSERT INTO clicks", "INSERT INTO Clicks");
    let report = run_bounded(&mixed, dir.path()).await;
    assert_eq!(report.rows_written, 1);
}

#[tokio::test]
async fn round_robin_spreads_rows_one_at_a_time() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    create_topic(&output, 3).await;
    produce_json(&client, &input, &(0..7).map(|i| event(i, "click")).collect::<Vec<_>>()).await;
    let dir = tempfile::tempdir().unwrap();
    let job = script(&input, &output, true).replace(
        "'format' = 'json', 'properties.bootstrap.servers'",
        "'format' = 'json', 'sink.partitioner' = 'round-robin', 'properties.bootstrap.servers'",
    );
    assert!(job.contains("round-robin"));
    run_bounded(&job, dir.path()).await;
    let ids = |rows: Vec<serde_json::Value>| {
        rows.iter()
            .map(|r| r["event_id"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(read_partition(&client, &output, 0).await), ["e0", "e3", "e6"]);
    assert_eq!(ids(read_partition(&client, &output, 1).await), ["e1", "e4"]);
    assert_eq!(ids(read_partition(&client, &output, 2).await), ["e2", "e5"]);
}

#[tokio::test]
async fn a_partition_missing_from_the_checkpoint_is_read_from_the_start() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    create_topic(&input, 2).await;
    for (partition, ids) in [(0, 0..3), (1, 3..5)] {
        let records: Vec<Record> = ids
            .map(|i| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(event(i, "click").to_string())),
            })
            .collect();
        client.produce(&input, partition, &records).await.unwrap();
    }
    // A checkpoint written before partition 1 existed: partition 0 fully read.
    let dir = tempfile::tempdir().unwrap();
    let mut store = koral::state::StateStore::open(dir.path()).unwrap();
    let offsets = koral::state::Offsets::from([("events".to_string(), std::collections::BTreeMap::from([(0, 3)]))]);
    let meta = [
        (
            "koral/key-groups".to_string(),
            (koral::keygroup::MAX_KEY_GROUPS as u64).to_le_bytes().to_vec(),
        ),
        (
            "koral/parallelism".to_string(),
            (test_cores() as u64).to_le_bytes().to_vec(),
        ),
        ("koral/unfinished".to_string(), vec![0]),
    ];
    store.checkpoint(&offsets, &meta).unwrap();
    drop(store);
    let job = script(&input, &output, true).replace("'earliest-offset'", "'latest-offset'");
    let report = run_bounded(&job, dir.path()).await;
    assert_eq!(
        report.rows_written, 2,
        "partition 1 is read from its start despite latest-offset"
    );
}

/// Write to freshly created topics straight away. On Apache Kafka a new partition's
/// leader is often named before it serves requests, so the client must retry.
#[tokio::test]
async fn writes_to_brand_new_topics_succeed() {
    let client = Client::new(&broker());
    for _ in 0..10 {
        let name = topic("fresh");
        create_topic_without_waiting(&name, 3).await;
        for partition in 0..3 {
            let record = Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from_static(b"{}")),
            };
            client.produce(&name, partition, &[record]).await.unwrap();
        }
    }
}

async fn create_topic_without_waiting(name: &str, partitions: i32) {
    use kafka_protocol::messages::create_topics_request::CreatableTopic;
    use kafka_protocol::messages::*;
    use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut t = CreatableTopic::default();
    t.name = TopicName(StrBytes::from_string(name.to_string()));
    t.num_partitions = partitions;
    t.replication_factor = 1;
    let mut request = CreateTopicsRequest::default();
    request.topics.push(t);
    request.timeout_ms = 10_000;
    let mut header = RequestHeader::default();
    header.request_api_key = CreateTopicsRequest::KEY;
    header.request_api_version = 5;
    header.correlation_id = 1;
    let mut buf = BytesMut::new();
    header.encode(&mut buf, CreateTopicsRequest::header_version(5)).unwrap();
    request.encode(&mut buf, 5).unwrap();
    let mut stream = tokio::net::TcpStream::connect(broker()).await.unwrap();
    stream.write_i32(buf.len() as i32).await.unwrap();
    stream.write_all(&buf).await.unwrap();
    let len = stream.read_i32().await.unwrap();
    let mut body = vec![0u8; len as usize];
    stream.read_exact(&mut body).await.unwrap();
    let mut body = Bytes::from(body);
    ResponseHeader::decode(&mut body, CreateTopicsResponse::header_version(5)).unwrap();
    let response = CreateTopicsResponse::decode(&mut body, 5).unwrap();
    assert_eq!(response.topics[0].error_code, 0, "create topic {name}");
}

#[tokio::test]
async fn reads_record_metadata_and_generated_columns() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("meta"));
    let written = crate::now_ms();
    client.partitions(&input, true).await.unwrap();
    let records: Vec<Record> = [event(1, "click"), event(2, "view")]
        .iter()
        .map(|v| Record {
            offset: 0,
            timestamp: written,
            key: None,
            value: Some(Bytes::from(v.to_string())),
        })
        .collect();
    client.produce(&input, 0, &records).await.unwrap();
    let b = broker();
    let script = format!(
        "CREATE TABLE events (
           event_id STRING NOT NULL, tenant_id STRING NOT NULL,
           shouting STRING GENERATED ALWAYS AS (UPPER(tenant_id)) STORED,
           seq BIGINT METADATA FROM 'offset',
           part INT METADATA FROM 'partition' VIRTUAL,
           written TIMESTAMP(3) METADATA FROM 'timestamp'
         ) WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (event_id STRING, shouting STRING, seq BIGINT, part INT, written BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         INSERT INTO out SELECT event_id, shouting, seq, part, CAST(written AS BIGINT) FROM events;"
    );
    let dir = tempfile::tempdir().unwrap();
    run_bounded(&script, dir.path()).await;
    assert_eq!(
        read_all(&client, &output).await,
        [
            serde_json::json!({"event_id": "e1", "shouting": "T1", "seq": 0, "part": 0, "written": written}),
            serde_json::json!({"event_id": "e2", "shouting": "T2", "seq": 1, "part": 0, "written": written}),
        ]
    );
}

/// Readers run one per source partition: every input row arrives once, and each source
/// partition's rows keep their order in the sink (checked with `partition` and `offset`).
#[tokio::test]
async fn a_partitioned_source_keeps_each_partitions_order() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("ordered"));
    create_topic(&input, 3).await;
    for partition in 0..3 {
        let records: Vec<Record> = (0..40)
            .map(|i| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(event(partition as u64 * 100 + i, "click").to_string())),
            })
            .collect();
        client.produce(&input, partition, &records).await.unwrap();
    }
    let b = broker();
    let script = format!(
        "CREATE TEMPORARY TABLE events (
           event_id STRING NOT NULL, part INT METADATA FROM 'partition' VIRTUAL,
           seq BIGINT METADATA FROM 'offset'
         ) WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TEMPORARY TABLE out (event_id STRING NOT NULL, part INT NOT NULL, seq BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         INSERT INTO out SELECT event_id, part, seq FROM events;"
    );
    let dir = tempfile::tempdir().unwrap();
    let report = run_bounded(&script, dir.path()).await;
    assert_eq!(report.rows_read, 120);
    assert_eq!(report.rows_written, 120);
    let rows = read_all(&client, &output).await;
    assert_eq!(rows.len(), 120, "every input row arrives once");
    for partition in 0..3 {
        let expected: Vec<String> = (0..40).map(|i| format!("e{}", partition * 100 + i)).collect();
        let seen: Vec<String> = rows
            .iter()
            .filter(|r| r["part"].as_i64() == Some(partition))
            .map(|r| r["event_id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(seen, expected, "partition {partition} keeps its order");
    }
}

/// `--cores 0` is refused before the job opens anything.
#[tokio::test]
async fn zero_cores_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let job = koral::plan(&script(&topic("unused"), &topic("unused"), true))
        .await
        .unwrap();
    let mut job_config = config(dir.path(), 100);
    job_config.cores = 0;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let err = koral::run(job, &job_config, stopped).await.unwrap_err();
    assert!(format!("{err:#}").contains("--cores must be at least 1"), "{err:#}");
}

/// A send the broker refuses (a record over its maximum message size) fails the flush
/// and every later write, against a real broker.
#[tokio::test]
async fn a_send_the_broker_refuses_fails_the_flush_and_every_later_write() {
    let (input, output) = (topic("events"), topic("refused"));
    let b = broker();
    let script = format!(
        "CREATE TEMPORARY TABLE events (event_id STRING NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE TEMPORARY TABLE out (event_id STRING NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'properties.compression.type' = 'none');
         INSERT INTO out SELECT event_id FROM events;"
    );
    let job = koral::plan(&script).await.unwrap();
    let mut clients = koral::connector::Clients::default();
    let sink = koral::connector::KafkaSink::open(&job.tables["out"], &mut clients)
        .await
        .unwrap();
    let schema = job.tables["out"].schema.clone();
    let values = StringArray::from(vec!["x".repeat(2 * 1024 * 1024)]);
    let values = datafusion::arrow::compute::cast(&values, schema.field(0).data_type()).unwrap();
    let batch = RecordBatch::try_new(schema, vec![values]).unwrap();
    sink.write(&batch, None).await.unwrap();
    let err = sink.flush().await.unwrap_err();
    assert!(
        format!("{err:#}").contains("produce"),
        "the refused send fails the flush: {err:#}"
    );
    let err = sink.write(&batch, None).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("produce"),
        "every later write fails: {err:#}"
    );
}

async fn produce_to(client: &Client, topic: &str, partition: i32, values: &[serde_json::Value]) {
    let records: Vec<Record> = values
        .iter()
        .map(|v| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: Some(Bytes::from(v.to_string())),
        })
        .collect();
    client.produce(topic, partition, &records).await.unwrap();
}

/// A row of the window tests' source: key and event time in minutes past 10:00.
fn at(k: &str, minute: u32) -> serde_json::Value {
    serde_json::json!({"k": k, "ts": format!("2026-12-09T{:02}:{:02}:00", 10 + minute / 60, minute % 60)})
}

fn window_job(input: &str, output: &str, group: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TABLE out (k STRING, n BIGINT, start_at STRING)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW w AS SELECT k, {group} AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, n, CAST(w.start AS STRING) FROM w;",
        b = broker()
    )
}

fn sorted(mut rows: Vec<serde_json::Value>) -> Vec<serde_json::Value> {
    rows.sort_by_key(|r| r.to_string());
    rows
}

fn window_row(k: &str, n: i64, start: &str) -> serde_json::Value {
    serde_json::json!({"k": k, "n": n, "start_at": format!("2026-12-09T{start}:00")})
}

#[tokio::test]
async fn tumbling_windows_close_as_event_time_passes() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("windows"));
    produce_json(
        &client,
        &input,
        &[at("a", 1), at("b", 3), at("a", 9), at("a", 10), at("b", 25)],
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    run_bounded(
        &window_job(&input, &output, "TUMBLE(INTERVAL '10 minutes')", true),
        dir.path(),
    )
    .await;
    assert_eq!(
        sorted(read_all(&client, &output).await),
        sorted(vec![
            window_row("a", 2, "10:00"),
            window_row("b", 1, "10:00"),
            window_row("a", 1, "10:10"),
            window_row("b", 1, "10:20"),
        ])
    );
}

/// Two windows over bounded input: the first window's last closes reach the second window
/// when the input ends, instead of being judged against the end of time and dropped.
#[tokio::test]
async fn a_bounded_input_closes_windows_through_a_second_window() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("windows"));
    produce_json(
        &client,
        &input,
        &[at("a", 0), at("b", 0), at("a", 1), at("a", 2), at("b", 45), at("a", 60)],
    )
    .await;
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (k STRING, s STRING, e STRING, n BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         CREATE VIEW second AS SELECT k, SESSION(INTERVAL '30 minutes') AS w2, SUM(n) AS n
           FROM first GROUP BY k, w2;
         INSERT INTO out SELECT k, CAST(w2.start AS STRING), CAST(w2.end AS STRING), n FROM second;",
        b = broker()
    );
    let dir = tempfile::tempdir().unwrap();
    let report = run_bounded(&script, dir.path()).await;
    assert_eq!(report.rows_read, 6);
    assert_eq!(report.rows_written, 4);
    let row = |k: &str, s: &str, e: &str, n: i64| serde_json::json!({"k": k, "s": s, "e": e, "n": n});
    assert_eq!(
        sorted(read_all(&client, &output).await),
        sorted(vec![
            row("b", "2026-12-09T10:29:59.999", "2026-12-09T10:59:59.999", 1),
            row("a", "2026-12-09T10:31:59.999", "2026-12-09T11:01:59.999", 3),
            row("b", "2026-12-09T11:14:59.999", "2026-12-09T11:44:59.999", 1),
            row("a", "2026-12-09T11:29:59.999", "2026-12-09T11:59:59.999", 1),
        ])
    );
}

/// A partition that has had no data yet holds the watermark back, so a backlog in one
/// partition does not make another partition's rows late.
#[tokio::test]
async fn every_partition_holds_back_the_watermark() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("windows"));
    create_topic(&input, 2).await;
    let hours: Vec<_> = (0..10).map(|i| at("a", i * 20)).collect();
    produce_to(&client, &input, 0, &hours).await;
    produce_to(&client, &input, 1, &[at("b", 0), at("b", 1)]).await;
    let dir = tempfile::tempdir().unwrap();
    run_bounded(
        &window_job(&input, &output, "SESSION(INTERVAL '30 minutes')", true),
        dir.path(),
    )
    .await;
    assert_eq!(
        sorted(read_all(&client, &output).await),
        sorted(vec![window_row("a", 10, "10:00"), window_row("b", 2, "10:00")])
    );
}

/// Run an unbounded job until its rows are read, then stop it cleanly.
pub(crate) async fn run_then_stop(script: &str, dir: &std::path::Path, rows: u64) {
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    let config = config(dir, 100);
    let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
    tokio::time::sleep(Duration::from_secs(2)).await;
    // If the job already ended, its own result below says why.
    let _ = stop.send(true);
    let report = running.await.unwrap().unwrap();
    assert_eq!(report.rows_read, rows, "the job read its input before it was stopped");
}

/// Open windows restored from a checkpoint are emitted when the restarted source is
/// already at its bounded end.
#[tokio::test]
async fn restored_windows_close_when_the_source_is_already_finished() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("windows"));
    produce_json(&client, &input, &[at("a", 0), at("a", 5)]).await;
    let dir = tempfile::tempdir().unwrap();
    let group = "SESSION(INTERVAL '30 minutes')";
    run_then_stop(&window_job(&input, &output, group, false), dir.path(), 2).await;
    assert!(read_all(&client, &output).await.is_empty(), "the session is still open");
    run_bounded(&window_job(&input, &output, group, true), dir.path()).await;
    assert_eq!(read_all(&client, &output).await, [window_row("a", 2, "10:00")]);
}

/// A restored window emitted by a run that starts at its bounded end is checkpointed
/// with that run: a third run must not emit it again.
#[tokio::test]
async fn restored_windows_are_checkpointed_once_emitted() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("windows"));
    produce_json(&client, &input, &[at("a", 0), at("a", 5)]).await;
    let dir = tempfile::tempdir().unwrap();
    let group = "SESSION(INTERVAL '30 minutes')";
    run_then_stop(&window_job(&input, &output, group, false), dir.path(), 2).await;
    assert!(read_all(&client, &output).await.is_empty(), "the session is still open");
    let second = run_bounded(&window_job(&input, &output, group, true), dir.path()).await;
    assert_eq!(second.rows_written, 1);
    assert_eq!(read_all(&client, &output).await, [window_row("a", 2, "10:00")]);
    let third = run_bounded(&window_job(&input, &output, group, true), dir.path()).await;
    assert_eq!(
        third.rows_written, 0,
        "the emitted window was checkpointed with its run"
    );
    assert_eq!(
        read_all(&client, &output).await,
        [window_row("a", 2, "10:00")],
        "the window was emitted again on the third run"
    );
}

/// Restored windows close as soon as their own source is at its end, even while
/// another source of the same job still runs and has no data.
#[tokio::test]
async fn restored_windows_close_while_another_source_runs() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("windows"));
    produce_json(&client, &input, &[at("a", 0), at("a", 5)]).await;
    let dir = tempfile::tempdir().unwrap();
    let group = "SESSION(INTERVAL '30 minutes')";
    run_then_stop(&window_job(&input, &output, group, false), dir.path(), 2).await;
    assert!(read_all(&client, &output).await.is_empty(), "the session is still open");
    // The same window INSERT, already at its bounded end, plus a second source with no
    // data: the window must close while that source is still idle.
    let (idle, idle_out) = (topic("idle"), topic("idle-out"));
    // An unbounded source waits for its topic, so create the quiet one before starting.
    client.partitions(&idle, true).await.unwrap();
    let b = broker();
    let mut script = window_job(&input, &output, group, true);
    script.push_str(&format!(
        " CREATE TABLE idle_events (k STRING NOT NULL)
            WITH ('connector' = 'kafka', 'topic' = '{idle}', 'format' = 'json',
                  'properties.bootstrap.servers' = '{b}');
          CREATE TABLE idle_out (k STRING)
            WITH ('connector' = 'kafka', 'topic' = '{idle_out}', 'format' = 'json',
                  'properties.bootstrap.servers' = '{b}');
          INSERT INTO idle_out SELECT k FROM idle_events;"
    ));
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script).await.unwrap();
    let job_config = config(dir.path(), 10_000);
    let running = tokio::spawn(async move { koral::run(job, &job_config, stopped).await });
    let mut emitted = Vec::new();
    for _ in 0..100 {
        emitted = read_all(&client, &output).await;
        if !emitted.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        emitted,
        [window_row("a", 2, "10:00")],
        "the restored window closes while the other source is idle"
    );
    let _ = stop.send(true);
    running.await.unwrap().unwrap();
}

/// One record through a caught-up job on an 8-partition topic stays quick: an idle
/// partition's long poll must not hold up another partition's fetch or the sink's send.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_through_a_caught_up_partitioned_job_is_quick() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("clicks"));
    create_topic(&input, 8).await;
    let dir = tempfile::tempdir().unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script(&input, &output, false)).await.unwrap();
    let job_config = config(dir.path(), 10_000);
    let running = tokio::spawn(async move { koral::run(job, &job_config, stopped).await });
    tokio::time::sleep(Duration::from_secs(3)).await;
    for i in 0..4u64 {
        let started = std::time::Instant::now();
        produce_to(&client, &input, (i % 8) as i32, &[event(i, "click")]).await;
        while read_all(&client, &output).await.len() < (i + 1) as usize {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "record {i} took {elapsed:?}: an idle partition must not stall a caught-up job"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let _ = stop.send(true);
    let report = running.await.unwrap().unwrap();
    assert_eq!(report.rows_read, 4);
}

/// Two INSERTs into one sink keep their window state apart across a restart.
#[tokio::test]
async fn inserts_into_one_sink_keep_their_own_window_state() {
    let client = Client::new(&broker());
    let (first, second, output) = (topic("first"), topic("second"), topic("windows"));
    let script = |bounded: bool| {
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE first (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{first}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE second (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{second}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE out (k STRING, n BIGINT, start_at STRING)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE VIEW w1 AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n FROM first GROUP BY k, w;
             CREATE VIEW w2 AS SELECT k, SESSION(INTERVAL '10 minutes') AS w, COUNT(*) AS n FROM second GROUP BY k, w;
             INSERT INTO out SELECT k, n, CAST(w.start AS STRING) FROM w1;
             INSERT INTO out SELECT k, n, CAST(w.start AS STRING) FROM w2;",
            b = broker()
        )
    };
    produce_json(&client, &first, &[at("a", 0)]).await;
    produce_json(&client, &second, &[at("b", 0)]).await;
    let dir = tempfile::tempdir().unwrap();
    run_then_stop(&script(false), dir.path(), 2).await;
    produce_json(&client, &first, &[at("a", 20)]).await;
    produce_json(&client, &second, &[at("b", 5)]).await;
    run_bounded(&script(true), dir.path()).await;
    assert_eq!(
        sorted(read_all(&client, &output).await),
        sorted(vec![window_row("a", 2, "10:00"), window_row("b", 2, "10:00")])
    );
}

#[tokio::test]
async fn a_written_table_may_not_declare_source_columns() {
    let (input, output) = (topic("events"), topic("out"));
    let b = broker();
    let script = format!(
        "CREATE TABLE events (k STRING) WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
           'properties.bootstrap.servers' = '{b}', 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (k STRING, seq BIGINT METADATA FROM 'offset')
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         INSERT INTO out SELECT k, 1 FROM events;"
    );
    Client::new(&b).partitions(&input, true).await.unwrap();
    let job = koral::plan(&script).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let dir = tempfile::tempdir().unwrap();
    let err = koral::run(job, &config(dir.path(), 100), stopped).await.unwrap_err();
    assert!(err.to_string().contains("apply to sources"), "{err}");
}

/// Each branch of a UNION ALL runs as its own pipeline into the one sink.
#[tokio::test]
async fn union_all_branches_feed_one_sink() {
    let client = Client::new(&broker());
    let (events, other, output) = (topic("events"), topic("other"), topic("union"));
    produce_json(&client, &events, &[at("a", 0), at("a", 5), at("b", 50)]).await;
    produce_json(&client, &other, &[at("z", 1)]).await;
    let b = broker();
    let source = |name: &str, topic: &str| {
        format!(
            "CREATE TABLE {name} (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{topic}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');"
        )
    };
    let script = format!(
        "{}{}
         CREATE TABLE out (what STRING, k STRING, n BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW short AS SELECT k, SESSION(INTERVAL '1 minute') AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         CREATE VIEW long AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         CREATE VIEW flattened AS
           SELECT 'short' AS what, k, n FROM short
           UNION ALL SELECT 'long', k, n FROM long
           UNION ALL SELECT 'plain', k, 1 FROM other;
         INSERT INTO out SELECT what, UPPER(k), n FROM flattened WHERE k <> 'b';",
        source("events", &events),
        source("other", &other)
    );
    let dir = tempfile::tempdir().unwrap();
    run_bounded(&script, dir.path()).await;
    let row = |what: &str, k: &str, n: i64| serde_json::json!({"what": what, "k": k, "n": n});
    assert_eq!(
        sorted(read_all(&client, &output).await),
        sorted(vec![
            row("short", "A", 1),
            row("short", "A", 1),
            row("long", "A", 2),
            row("plain", "Z", 1)
        ])
    );
}

/// Windowed branches of one INSERT keep their own state across a restart.
#[tokio::test]
async fn union_all_window_state_survives_a_restart() {
    let client = Client::new(&broker());
    let (events, output) = (topic("events"), topic("union"));
    let b = broker();
    let script = |bounded: bool| {
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{events}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE out (what STRING, k STRING, n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE VIEW day AS SELECT k, SESSION(INTERVAL '1 day') AS w, COUNT(*) AS n FROM events GROUP BY k, w;
             CREATE VIEW week AS SELECT k, SESSION(INTERVAL '7 days') AS w, COUNT(*) AS n FROM events GROUP BY k, w;
             INSERT INTO out SELECT 'day', k, n FROM day UNION ALL SELECT 'week', k, n FROM week;"
        )
    };
    produce_json(&client, &events, &[at("a", 0), at("a", 30)]).await;
    let dir = tempfile::tempdir().unwrap();
    run_then_stop(&script(false), dir.path(), 2).await;
    assert!(
        read_all(&client, &output).await.is_empty(),
        "multi-day sessions are still open"
    );
    produce_json(&client, &events, &[at("a", 60)]).await;
    run_bounded(&script(true), dir.path()).await;
    let row = |what: &str, n: i64| serde_json::json!({"what": what, "k": "a", "n": n});
    assert_eq!(
        sorted(read_all(&client, &output).await),
        sorted(vec![row("day", 3), row("week", 3)])
    );
}

#[tokio::test]
async fn union_all_is_refused_where_splitting_it_would_be_wrong() {
    let tables = "CREATE TABLE a (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = 'a', 'format' = 'json');
         CREATE TABLE b (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = 'b', 'format' = 'json');
         CREATE TABLE out (k STRING, n BIGINT) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE STATE TABLE names (k STRING, name STRING NOT NULL, PRIMARY KEY (k));
         CREATE VIEW u AS SELECT k, ts FROM a UNION ALL SELECT k, ts FROM b;";
    let refused = |insert: &str| {
        let script = format!("{tables}{insert}");
        async move {
            let job = koral::plan(&script).await.unwrap();
            let dir = tempfile::tempdir().unwrap();
            let (_stop, stopped) = tokio::sync::watch::channel(false);
            koral::run(job, &config(dir.path(), 100), stopped)
                .await
                .unwrap_err()
                .to_string()
        }
    };
    // One window over both sources: splitting would count each source on its own.
    let err = refused(
        "CREATE VIEW w AS SELECT 'all' AS k, TUMBLE(INTERVAL '1 hour') AS w, COUNT(*) AS n FROM u GROUP BY w;
         INSERT INTO out SELECT k, n FROM w;",
    )
    .await;
    assert!(err.contains("GROUP BY over a UNION ALL"), "{err}");
    let err = refused("INSERT INTO out SELECT u.k, LENGTH(n.name) FROM u LEFT JOIN names n ON n.k = u.k;").await;
    assert!(err.contains("more than one branch of a UNION ALL"), "{err}");
}
