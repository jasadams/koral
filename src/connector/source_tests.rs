//! A job whose source cannot be read, against the scripted cluster.

use super::{Decoding, Incoming, KafkaSink, KafkaSource, ReadBatch};
use crate::connector::Clients;
use crate::job::{JobConfig, JobReport, run};
use crate::kafka::test_broker::{FakeCluster, FakeFetch, batch_at, control_at, fake_batch, transactional_batch_at};
use crate::sql::Job;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::DataType;
use kafka_protocol::records::Compression;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Run a job that copies two records, stop it once its reader has been at what follows
/// them for `stuck`, and return its report and how long it took to stop.
async fn stopped_while_reading(cluster: &mut FakeCluster, stuck: Duration) -> (JobReport, Duration) {
    let table = |name: &str| {
        format!(
            "CREATE TABLE {name} (k STRING NOT NULL) WITH ('connector' = 'kafka', 'topic' = '{name}', \
             'format' = 'json', 'properties.bootstrap.servers' = '{}');",
            cluster.bootstrap()
        )
    };
    let script = format!(
        "{}{} INSERT INTO out SELECT k FROM events;",
        table("events"),
        table("out")
    );
    let dir = tempfile::tempdir().unwrap();
    let config = JobConfig {
        state_dir: dir.path().to_path_buf(),
        checkpoint_interval: Duration::from_millis(100),
        state_store: Default::default(),
        group_cache: 1000,
        read_buffer_size: crate::connector::DEFAULT_READ_BUFFER_SIZE,
        mini_batch_enabled: false,
        cores: 1,
        chunk_keys: crate::pipeline::STEP_CHUNK_KEYS,
        channel_capacity: 2,
        hook: None,
    };
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = crate::sql::plan(&script).await.unwrap();
    // Not spawned: the two run side by side here.
    let running = async { (run(job, &config, stopped).await.unwrap(), Instant::now()) };
    let driving = async {
        let mut written = 0;
        while written < 2 {
            let call = cluster.call().await;
            written += call.records();
            call.ack();
        }
        tokio::time::sleep(stuck).await;
        stop.send(true).unwrap();
        Instant::now()
    };
    let ((report, finished), asked) =
        tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(running, driving) })
            .await
            .expect("the job stops");
    assert!(finished >= asked, "the job stopped by itself");
    (report, finished - asked)
}

/// A job retrying a fetch checkpoints as one with an idle source does, and stops when told.
#[tokio::test]
async fn a_job_whose_fetches_fail_checkpoints_as_an_idle_one_does_and_stops_when_told() {
    let mut idle = FakeCluster::start(1, 1).await;
    idle.answer_fetches_after(0);
    let (quiet, _) = stopped_while_reading(&mut idle, Duration::from_secs(1)).await;

    let mut cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    let not_leader = kafka_protocol::ResponseError::NotLeaderOrFollower.code();
    cluster.fail_fetches_past_the_records(not_leader);
    let (report, took) = stopped_while_reading(&mut cluster, Duration::from_secs(1)).await;
    assert!(cluster.fetches() > 3, "{}", cluster.fetches());
    assert!(took < Duration::from_secs(10), "{took:?}");
    assert_eq!((report.rows_read, report.rows_written), (2, 2));
    // One or two for what was read (the interval may fall inside its one batch) and the one
    // that closes the job: neither takes more while there is nothing new.
    assert!(
        (2..=3).contains(&report.checkpoints) && (2..=3).contains(&quiet.checkpoints),
        "{} {}",
        report.checkpoints,
        quiet.checkpoints
    );
}

/// Told to stop while a request is waiting for an answer that does not come, the job does
/// not wait for it.
#[tokio::test]
async fn a_job_waiting_for_a_fetch_that_is_not_answered_stops_when_told() {
    let mut cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.fail_fetches_past_the_records(kafka_protocol::ResponseError::NotLeaderOrFollower.code());
    cluster.leave_fetches_unanswered_after(1);
    let (report, took) = stopped_while_reading(&mut cluster, Duration::from_millis(500)).await;
    assert!(took < Duration::from_secs(10), "{took:?}");
    assert_eq!(report.rows_written, 2);
}

fn json_rows(from: usize, count: usize, width: usize) -> Vec<String> {
    (from..from + count).map(|i| format!("{i:0>width$}")).collect()
}

fn as_json(values: &[String]) -> Vec<String> {
    values.iter().map(|v| serde_json::json!({"k": v}).to_string()).collect()
}

fn joined(parts: &[bytes::Bytes]) -> bytes::Bytes {
    let mut all = Vec::new();
    for part in parts {
        all.extend_from_slice(part);
    }
    bytes::Bytes::from(all)
}

async fn table_job(cluster: &FakeCluster, options: &str, bounded: bool) -> Job {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL) WITH ('connector' = 'kafka', 'topic' = 'events', \
         'format' = 'json', 'properties.bootstrap.servers' = '{}', 'scan.startup.mode' = 'earliest-offset'{bounded}{options}); \
         CREATE TABLE out (k STRING NOT NULL) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', \
         'properties.bootstrap.servers' = '{}'); \
         INSERT INTO out SELECT k FROM events WHERE k = 'never';",
        cluster.bootstrap(),
        cluster.bootstrap()
    );
    crate::sql::plan(&script).await.unwrap()
}

async fn open_source(job: &Job, restored: Option<&BTreeMap<i32, i64>>, limit: usize) -> KafkaSource {
    open_source_cores(job, restored, limit, 1).await
}

async fn open_source_cores(
    job: &Job,
    restored: Option<&BTreeMap<i32, i64>>,
    limit: usize,
    cores: usize,
) -> KafkaSource {
    let table = &job.tables["events"];
    let state = job.context.state();
    let mut clients = Clients::default();
    KafkaSource::open(
        table,
        &mut clients,
        restored,
        None,
        &state,
        Decoding {
            budget: Arc::new(tokio::sync::Semaphore::new(cores)),
            instances: 1,
            read_buffer_size: limit,
            cores,
        },
    )
    .await
    .unwrap()
    .remove(0)
}

async fn next_incoming(source: &KafkaSource) -> Option<Incoming> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match source.inbox().try_recv() {
            Ok(incoming) => return Some(incoming),
            Err(crossbeam_channel::TryRecvError::Empty) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Err(_) => return None,
        }
    }
}

fn row_values(batch: &ReadBatch) -> Vec<String> {
    let column = datafusion::arrow::compute::cast(batch.batch.column(0), &DataType::Utf8).unwrap();
    let column = column.as_string::<i32>();
    (0..batch.batch.num_rows())
        .map(|i| column.value(i).to_string())
        .collect()
}

/// Drain a bounded source to its end, taking every batch and returning its rows.
async fn drain_source(source: &mut KafkaSource) -> Vec<String> {
    let mut values = Vec::new();
    loop {
        let incoming = next_incoming(source).await.expect("the reader delivers");
        let Incoming { partition, batch, held } = incoming;
        drop(held);
        match batch {
            None => break,
            Some(Err(e)) => panic!("{e:#}"),
            Some(Ok(batch)) => {
                values.extend(row_values(&batch));
                let _ = source.take(partition, batch);
            }
        }
    }
    values
}

/// A checkpoint taken while a fetch is partly unpacked stores only the offsets of slices
/// the instance took; a restart from that offset replays the untaken rest with nothing lost.
#[tokio::test]
async fn a_checkpoint_and_restart_while_a_fetch_is_partly_unpacked_loses_nothing() {
    let values = json_rows(0, 6, 200);
    let raw = as_json(&values);
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    let records = joined(&[
        batch_at(0, &raw[0..2]),
        batch_at(2, &raw[2..4]),
        batch_at(4, &raw[4..6]),
    ]);
    cluster.script(
        vec![FakeFetch {
            records,
            aborted: vec![],
        }],
        6,
    );
    let job = table_job(&cluster, "", true).await;
    // Small enough that one decoded slice fills the reader's budget and it stops before
    // unpacking the next record batch.
    let mut source = open_source(&job, None, 100).await;
    let incoming = next_incoming(&source).await.expect("first slice arrives");
    let Incoming { partition, batch, held } = incoming;
    let batch = batch.unwrap().unwrap();
    assert_eq!(row_values(&batch), values[0..2]);
    assert_eq!(batch.next, 2);
    let _ = source.take(partition, batch);
    assert_eq!(source.offsets[&0], 2);
    // The reader waits at the budget with the rest of the fetch still compressed and
    // unpacked batches not started, so only one fetch was made.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(source.inbox().try_recv().is_err(), "the reader went past its budget");
    assert_eq!(cluster.fetch_requests().len(), 1);
    let restored = BTreeMap::from([(0, source.offsets[&0])]);
    drop(held);
    drop(source);

    // Restart from the checkpointed offset: the broker returns the remaining batches.
    let rest = joined(&[batch_at(2, &raw[2..4]), batch_at(4, &raw[4..6])]);
    cluster.script(
        vec![FakeFetch {
            records: rest,
            aborted: vec![],
        }],
        6,
    );
    let mut restarted = open_source(&job, Some(&restored), 1 << 20).await;
    let rows = drain_source(&mut restarted).await;
    assert_eq!(rows, values[2..6]);
    assert_eq!(restarted.offsets[&0], 6);
    assert!(
        cluster
            .fetch_requests()
            .last()
            .is_some_and(|(_, _, offset)| *offset == 2),
        "{:?}",
        cluster.fetch_requests()
    );
}

/// Held unpacked bytes stay bounded by the read limit on a highly compressible topic,
/// and one batch larger than the limit is still read.
#[tokio::test(flavor = "multi_thread")]
async fn the_read_limit_bounds_a_compressible_topic_and_reads_an_oversized_batch() {
    let limit = 512 * 1024;
    let values = json_rows(0, 5_000, 1_000);
    let raw = as_json(&values);
    let mut base = 0i64;
    let mut batches = Vec::new();
    for chunk in raw.chunks(20) {
        let bytes = fake_batch(base, chunk, Compression::Zstd);
        base += chunk.len() as i64;
        batches.push(bytes);
    }
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: joined(&batches),
            aborted: vec![],
        }],
        5_000,
    );
    let job = table_job(&cluster, "", true).await;
    let mut source = open_source(&job, None, limit).await;
    let rows = drain_source(&mut source).await;
    assert_eq!(rows, values);
    let peak = source.peak_read_held();
    assert!(peak > 0);
    assert!(
        peak <= limit + 64 * 1024,
        "held {peak} unpacked bytes for a {limit}-byte limit"
    );
    let uncompressed: usize = raw.iter().map(|v| v.len()).sum();
    assert!(peak < uncompressed / 4, "held {peak} of {uncompressed} bytes");

    // A single record batch larger than the limit is still read.
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: fake_batch(0, &raw, Compression::Zstd),
            aborted: vec![],
        }],
        5_000,
    );
    let job = table_job(&cluster, "", true).await;
    let mut source = open_source(&job, None, 4 * 1024).await;
    let rows = drain_source(&mut source).await;
    assert_eq!(rows, values);
    assert!(
        source.peak_read_held() > 4 * 1024,
        "the oversized batch was accounted: {}",
        source.peak_read_held()
    );
}

/// A fetch with only control records advances the offset, and aborted transactions are
/// dropped across record batches unpacked at different times.
#[tokio::test]
async fn control_only_fetches_and_aborted_transactions_stay_right_through_the_reader() {
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![
            FakeFetch {
                records: control_at(0, 7, false),
                aborted: vec![],
            },
            FakeFetch {
                records: batch_at(1, &[r#"{"k":"a"}"#.into(), r#"{"k":"b"}"#.into()]),
                aborted: vec![(7, 0)],
            },
        ],
        3,
    );
    let job = table_job(&cluster, "", true).await;
    let mut source = open_source(&job, None, 1 << 20).await;
    let rows = drain_source(&mut source).await;
    assert_eq!(rows, vec!["a", "b"]);
    assert_eq!(source.offsets[&0], 3);

    // One fetch holding an aborted transactional batch, its abort marker, and a later
    // committed batch of the same producer, unpacked one record batch at a time.
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    let records = joined(&[
        transactional_batch_at(0, &[r#"{"k":"old1"}"#.into(), r#"{"k":"old2"}"#.into()], 7),
        control_at(2, 7, true),
        transactional_batch_at(3, &[r#"{"k":"new1"}"#.into(), r#"{"k":"new2"}"#.into()], 7),
    ]);
    cluster.script(
        vec![FakeFetch {
            records,
            aborted: vec![(7, 0)],
        }],
        5,
    );
    let job = table_job(&cluster, "", true).await;
    let mut source = open_source(&job, None, 1 << 20).await;
    let rows = drain_source(&mut source).await;
    assert_eq!(rows, vec!["new1", "new2"]);
    assert_eq!(source.offsets[&0], 5);
}

/// A bounded read whose end offset falls in the middle of a record batch stops there.
#[tokio::test]
async fn a_bounded_end_in_the_middle_of_a_batch_stops_the_read_there() {
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: batch_at(
                0,
                &[r#"{"k":"a"}"#.into(), r#"{"k":"b"}"#.into(), r#"{"k":"c"}"#.into()],
            ),
            aborted: vec![],
        }],
        2,
    );
    let job = table_job(&cluster, "", true).await;
    let mut source = open_source(&job, None, 1 << 20).await;
    let rows = drain_source(&mut source).await;
    assert_eq!(rows, vec!["a", "b"]);
    assert_eq!(source.offsets[&0], 2);
}

/// The two fetch limits are table options with Kafka's defaults, reach the fetch
/// requests, and invalid values are refused before a job reads.
#[tokio::test]
async fn fetch_limits_reach_the_fetch_requests_and_invalid_values_are_refused() {
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: batch_at(0, &[r#"{"k":"a"}"#.into(), r#"{"k":"b"}"#.into()]),
            aborted: vec![],
        }],
        2,
    );
    let job = table_job(
        &cluster,
        ", 'properties.fetch.max.bytes' = '1234', 'properties.max.partition.fetch.bytes' = '456'",
        true,
    )
    .await;
    let mut source = open_source(&job, None, 1 << 20).await;
    let rows = drain_source(&mut source).await;
    assert_eq!(rows, vec!["a", "b"]);
    assert_eq!(cluster.fetch_requests(), vec![(1234, 456, 0)]);

    // Defaults are Kafka's: fetch.max.bytes 52428800, max.partition.fetch.bytes 1048576.
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: batch_at(0, &[r#"{"k":"a"}"#.into()]),
            aborted: vec![],
        }],
        1,
    );
    let job = table_job(&cluster, "", true).await;
    let mut source = open_source(&job, None, 1 << 20).await;
    let rows = drain_source(&mut source).await;
    assert_eq!(rows, vec!["a"]);
    assert_eq!(cluster.fetch_requests(), vec![(52_428_800, 1_048_576, 0)]);

    for (key, bad) in [
        ("properties.fetch.max.bytes", "0"),
        ("properties.fetch.max.bytes", "-1"),
        ("properties.fetch.max.bytes", "abc"),
        ("properties.fetch.max.bytes", "2147483648"),
        ("properties.max.partition.fetch.bytes", "0"),
        ("properties.max.partition.fetch.bytes", "-5"),
        ("properties.max.partition.fetch.bytes", "nope"),
    ] {
        let cluster = FakeCluster::start(1, 1).await;
        cluster.answer_fetches_after(0);
        let job = table_job(&cluster, &format!(", '{key}' = '{bad}'"), true).await;
        let table = &job.tables["events"];
        let state = job.context.state();
        let mut clients = Clients::default();
        let error = KafkaSource::open(
            table,
            &mut clients,
            None,
            None,
            &state,
            Decoding {
                budget: Arc::new(tokio::sync::Semaphore::new(1)),
                instances: 1,
                read_buffer_size: 1024,
                cores: 1,
            },
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("{key} = {bad} was accepted"));
        assert!(format!("{error:#}").contains(key), "{error:#}");
    }
}

/// A zero read buffer is refused before a job opens its state.
#[tokio::test]
async fn a_zero_read_buffer_size_is_refused_at_start_up() {
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    let job = table_job(&cluster, "", true).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("never");
    let config = JobConfig {
        state_dir: path.clone(),
        checkpoint_interval: Duration::from_millis(100),
        state_store: Default::default(),
        group_cache: 1000,
        read_buffer_size: 0,
        mini_batch_enabled: false,
        cores: 1,
        chunk_keys: crate::pipeline::STEP_CHUNK_KEYS,
        channel_capacity: 2,
        hook: None,
    };
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let error = run(job, &config, stopped).await.err().unwrap();
    assert!(format!("{error:#}").contains("--read-buffer-size"), "{error:#}");
    assert!(!path.exists());
}

/// A reader waiting at its budget does not block a checkpoint barrier or a stop.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_waiting_for_room_does_not_block_a_barrier_or_a_stop() {
    use std::sync::atomic::{AtomicBool, Ordering};
    // A checkpoint is due only once the source has taken rows, so its first barrier says
    // that rows were read, however slow the machine.
    static READ: AtomicBool = AtomicBool::new(false);
    fn slow_barrier(point: &str) -> anyhow::Result<()> {
        if point == "source-barrier" {
            READ.store(true, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    }
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    let values = json_rows(0, 2_000, 200);
    let records = joined(&[fake_batch(0, &as_json(&values), Compression::Zstd)]);
    cluster.script(
        vec![FakeFetch {
            records,
            aborted: vec![],
        }],
        2_000,
    );
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL) WITH ('connector' = 'kafka', 'topic' = 'events', \
         'format' = 'json', 'properties.bootstrap.servers' = '{}', 'scan.startup.mode' = 'earliest-offset'); \
         CREATE TABLE out (k STRING NOT NULL) WITH ('connector' = 'kafka', 'topic' = 'out', \
         'format' = 'json', 'properties.bootstrap.servers' = '{}'); \
         INSERT INTO out SELECT k FROM events WHERE k = 'never';",
        cluster.bootstrap(),
        cluster.bootstrap()
    );
    let dir = tempfile::tempdir().unwrap();
    let config = JobConfig {
        state_dir: dir.path().to_path_buf(),
        checkpoint_interval: Duration::from_millis(20),
        state_store: Default::default(),
        group_cache: 1000,
        read_buffer_size: 1024,
        mini_batch_enabled: false,
        cores: 1,
        chunk_keys: crate::pipeline::STEP_CHUNK_KEYS,
        channel_capacity: 2,
        hook: Some(slow_barrier),
    };
    let job = crate::sql::plan(&script).await.unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let stopper = tokio::spawn(async move {
        while !READ.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = stop.send(true);
    });
    let report = tokio::time::timeout(Duration::from_secs(15), run(job, &config, stopped))
        .await
        .expect("the job stops while the reader waits for room")
        .unwrap();
    stopper.await.unwrap();
    assert!(report.largest_read_held > 0);
}

/// Invalid fetch limits are refused before an unbounded source waits for its topic.
#[tokio::test]
async fn invalid_fetch_limits_are_refused_before_waiting_for_an_unbounded_topic() {
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.unknown_topic("events");
    for (key, bad) in [
        ("properties.fetch.max.bytes", "abc"),
        ("properties.max.partition.fetch.bytes", "0"),
    ] {
        let script = format!(
            "CREATE TABLE events (k STRING NOT NULL) WITH ('connector' = 'kafka', 'topic' = 'events', \
             'format' = 'json', 'properties.bootstrap.servers' = '{}', 'scan.startup.mode' = 'earliest-offset', \
             '{key}' = '{bad}'); \
             CREATE TABLE out (k STRING NOT NULL) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', \
             'properties.bootstrap.servers' = '{}'); \
             INSERT INTO out SELECT k FROM events;",
            cluster.bootstrap(),
            cluster.bootstrap()
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("never");
        let config = JobConfig {
            state_dir: path.clone(),
            checkpoint_interval: Duration::from_millis(100),
            state_store: Default::default(),
            group_cache: 1000,
            read_buffer_size: 1 << 20,
            mini_batch_enabled: false,
            cores: 1,
            chunk_keys: crate::pipeline::STEP_CHUNK_KEYS,
            channel_capacity: 2,
            hook: None,
        };
        let job = crate::sql::plan(&script).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let error = tokio::time::timeout(Duration::from_secs(5), run(job, &config, stopped))
            .await
            .expect("refused instead of waiting for the topic")
            .err()
            .unwrap();
        assert!(format!("{error:#}").contains(key), "{key} = {bad}: {error:#}");
    }
}

/// Fetch limits belong to sources: a table that is only written to refuses them at
/// start-up, while a table both read and written keeps them for its source side.
#[tokio::test]
async fn fetch_limits_are_refused_on_a_written_table() {
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    for (key, value) in [
        ("properties.max.partition.fetch.bytes", "1024"),
        ("properties.max.partition.fetch.bytes", "0"),
        ("properties.fetch.max.bytes", "1024"),
        ("properties.fetch.max.bytes", "0"),
    ] {
        let script = format!(
            "CREATE TABLE events (k STRING) WITH ('connector' = 'kafka', 'topic' = 'events', 'format' = 'json', \
             'properties.bootstrap.servers' = '{}'); \
             CREATE TABLE out (k STRING) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', \
             'properties.bootstrap.servers' = '{}', '{key}' = '{value}'); \
             INSERT INTO out SELECT k FROM events;",
            cluster.bootstrap(),
            cluster.bootstrap()
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        let job = crate::sql::plan(&script).await.unwrap();
        let config = JobConfig {
            state_dir: path.clone(),
            checkpoint_interval: Duration::from_millis(100),
            state_store: Default::default(),
            group_cache: 1000,
            read_buffer_size: 1 << 20,
            mini_batch_enabled: false,
            cores: 1,
            chunk_keys: crate::pipeline::STEP_CHUNK_KEYS,
            channel_capacity: 2,
            hook: None,
        };
        let mut clients = Clients::default();
        let direct = KafkaSink::open_instances(&job.tables["out"], &mut clients, 1)
            .await
            .err()
            .unwrap_or_else(|| panic!("{key} = {value} was accepted by open_instances"));
        assert!(
            format!("{direct:#}").contains("only written to"),
            "{key} = {value}: {direct:#}"
        );
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let error = run(job, &config, stopped).await.err().unwrap();
        let text = format!("{error:#}");
        assert!(
            text.contains(key) && text.contains("only written to"),
            "{key} = {value}: {text}"
        );
    }
    // A table that is both read and written keeps the limits for its source side.
    cluster.script(vec![], 0);
    let script = format!(
        "CREATE TABLE both (k STRING) WITH ('connector' = 'kafka', 'topic' = 'both', 'format' = 'json', \
         'properties.bootstrap.servers' = '{}', 'properties.fetch.max.bytes' = '1024', \
         'properties.max.partition.fetch.bytes' = '512'); \
         INSERT INTO both SELECT k FROM both;",
        cluster.bootstrap()
    );
    let job = crate::sql::plan(&script).await.unwrap();
    let mut clients = Clients::default();
    KafkaSink::open_instances_for_job(&job.tables["both"], &mut clients, 1, true)
        .await
        .expect("a written table that is also read keeps its source fetch limits");
    let mut clients = Clients::default();
    let error = KafkaSink::open_instances(&job.tables["both"], &mut clients, 1)
        .await
        .err()
        .expect("the direct sink API still refuses fetch limits on a written table");
    assert!(format!("{error:#}").contains("only written to"), "{error:#}");
}

/// Many tiny record batches are decoded together in one piece and sliced up to a slice,
/// not turned into one downstream batch each.
#[tokio::test]
async fn many_tiny_record_batches_are_decoded_in_one_piece_and_sliced() {
    let values = json_rows(0, 10_010, 4);
    let raw = as_json(&values);
    let var = |v: &[String]| v.to_vec();
    let mut batches = Vec::new();
    let mut base = 0i64;
    for chunk in raw.chunks(10).take(1001) {
        let chunk = var(chunk);
        batches.push(batch_at(base, &chunk));
        base += chunk.len() as i64;
    }
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: joined(&batches),
            aborted: vec![],
        }],
        10_010,
    );
    let job = table_job(&cluster, "", true).await;
    let mut source = open_source(&job, None, 1 << 20).await;
    let mut delivered = 0usize;
    let mut rows = Vec::new();
    loop {
        let incoming = next_incoming(&source).await.expect("the reader delivers");
        let Incoming { partition, batch, held } = incoming;
        drop(held);
        match batch {
            None => break,
            Some(Err(e)) => panic!("{e:#}"),
            Some(Ok(batch)) => {
                delivered += 1;
                rows.extend(row_values(&batch));
                let _ = source.take(partition, batch);
            }
        }
    }
    assert_eq!(delivered, 2, "10,010 rows arrive as two slices, not 1,001 batches");
    assert_eq!(rows, values);
}

/// Control-only fetches still count their unpacked bytes, so a stalled instance does not
/// let the reader queue an unbounded number of empty batches.
#[tokio::test]
async fn control_only_batches_are_bounded_by_the_read_limit() {
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    let fetches: Vec<_> = (0..10)
        .map(|offset| FakeFetch {
            records: control_at(offset, 7, false),
            aborted: vec![],
        })
        .collect();
    cluster.script(fetches, 10);
    let script = format!(
        "CREATE TABLE events (k BYTES NOT NULL) WITH ('connector' = 'kafka', 'topic' = 'events', 'format' = 'raw', \
         'properties.bootstrap.servers' = '{}', 'scan.startup.mode' = 'earliest-offset', \
         'scan.bounded.mode' = 'latest-offset'); \
         CREATE TABLE out (k BYTES NOT NULL) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'raw', \
         'properties.bootstrap.servers' = '{}'); \
         INSERT INTO out SELECT k FROM events WHERE k = 'never';",
        cluster.bootstrap(),
        cluster.bootstrap()
    );
    let job = crate::sql::plan(&script).await.unwrap();
    // Each control batch unpacks to fewer than 200 bytes; three fill the budget. The empty
    // BYTES batch also has an offsets buffer, which must be charged too.
    let source = open_source(&job, None, 200).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while cluster.fetch_requests().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let asked = cluster.fetch_requests().len();
    assert!(
        asked > 0 && asked < 10,
        "the reader fetched {asked} of 10 empty batches"
    );
    drop(source);
}

/// A piece stops unpacking when the bytes held reach the limit, so it overshoots by at
/// most the one record batch that crossed it, and it decodes in several chunks.
#[tokio::test]
async fn the_read_limit_holds_with_several_chunks_decoding() {
    let limit = 512 * 1024;
    let values = json_rows(0, 800, 1_000);
    let raw = as_json(&values);
    let mut batches = Vec::new();
    let mut base = 0i64;
    let mut largest = 0usize;
    for chunk in raw.chunks(200) {
        largest = largest.max(chunk.iter().map(|v| v.len()).sum::<usize>());
        batches.push(batch_at(base, chunk));
        base += chunk.len() as i64;
    }
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: joined(&batches),
            aborted: vec![],
        }],
        800,
    );
    let job = table_job(&cluster, "", true).await;
    // Three chunks decode the piece in parallel; the piece holds three batches.
    let mut source = open_source_cores(&job, None, limit, 3).await;
    let rows = drain_source(&mut source).await;
    assert_eq!(rows, values);
    let peak = source.peak_read_held();
    assert!(peak > limit, "the piece went over the limit by its last batch: {peak}");
    assert!(
        peak <= limit + largest + 8 * 1024,
        "held {peak} unpacked bytes for a {limit}-byte limit and a {largest}-byte batch"
    );
}

/// Rows from a piece decoded in several parallel chunks arrive in offset order.
#[tokio::test]
async fn rows_from_a_piece_decoded_in_several_chunks_arrive_in_offset_order() {
    let values = json_rows(0, 300, 100);
    let raw = as_json(&values);
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: batch_at(0, &raw),
            aborted: vec![],
        }],
        300,
    );
    let job = table_job(&cluster, "", true).await;
    let mut source = open_source_cores(&job, None, 1 << 20, 4).await;
    let rows = drain_source(&mut source).await;
    assert_eq!(rows, values);
}

/// An error in a middle decoding chunk fails the whole piece, names its partition and
/// offset, and delivers no row of it.
#[tokio::test]
async fn an_error_in_a_middle_chunk_fails_the_read_with_its_partition_and_offset() {
    let values = json_rows(0, 300, 100);
    let mut raw = as_json(&values);
    // All records have the same size: with 3 chunks, record 150 is in the middle chunk.
    let bad = 150;
    raw[bad] = "x".repeat(raw[bad].len());
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: batch_at(0, &raw),
            aborted: vec![],
        }],
        300,
    );
    let job = table_job(&cluster, "", true).await;
    let mut source = open_source_cores(&job, None, 1 << 20, 3).await;
    let mut rows = Vec::new();
    let mut error = None;
    loop {
        let Some(incoming) = next_incoming(&source).await else {
            break;
        };
        let Incoming { partition, batch, held } = incoming;
        drop(held);
        match batch {
            None => break,
            Some(Err(e)) => {
                error = Some(format!("{e:#}"));
                assert!(next_incoming(&source).await.is_none(), "nothing follows an error");
                break;
            }
            Some(Ok(batch)) => {
                rows.extend(row_values(&batch));
                let _ = source.take(partition, batch);
            }
        }
    }
    let error = error.expect("the bad middle chunk fails");
    assert!(error.contains("decode events-0 at offset 0"), "{error}");
    assert!(rows.is_empty(), "no row of the failed piece arrives: {rows:?}");
}

/// A stalled instance with a full buffer carries on once it takes a slice.
#[tokio::test]
async fn a_stalled_instance_with_a_full_buffer_carries_on_when_it_takes_a_slice() {
    let values = json_rows(0, 400, 100);
    let raw = as_json(&values);
    let mut batches = Vec::new();
    let mut base = 0i64;
    for chunk in raw.chunks(100) {
        batches.push(batch_at(base, chunk));
        base += chunk.len() as i64;
    }
    let cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.script(
        vec![FakeFetch {
            records: joined(&batches),
            aborted: vec![],
        }],
        400,
    );
    let job = table_job(&cluster, "", true).await;
    let limit = 25 * 1024;
    let mut source = open_source(&job, None, limit).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while source.inbox().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!source.inbox().is_empty(), "the first slice waits in the inbox");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(source.inbox().len(), 1, "the full buffer stops the reader");
    let rows = tokio::time::timeout(Duration::from_secs(5), drain_source(&mut source))
        .await
        .expect("taking a slice lets the reader go on");
    assert_eq!(rows, values);
}
