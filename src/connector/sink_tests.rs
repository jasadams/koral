//! What a sink's writer sends, and when, against a scripted cluster (`kafka::test_broker`):
//! the real writer, producer and wire protocol.

use super::{Clients, KafkaSink, TableDef, murmur2};
use crate::kafka::test_broker::{Call, FakeCluster};
use crate::sql::ColumnSource;
use datafusion::arrow::array::{BooleanArray, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const NOT_LEADER: i16 = 6;
const MESSAGE_TOO_LARGE: i16 = 10;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Utf8, true),
    ]))
}

/// A sink table of the cluster; with `keyed`, `k` is its PRIMARY KEY.
fn table(cluster: &FakeCluster, keyed: bool, options: &[(&str, &str)]) -> TableDef {
    let mut map: BTreeMap<String, String> = [
        ("connector", "kafka"),
        ("topic", "out"),
        ("format", "json"),
        ("properties.bootstrap.servers", &cluster.bootstrap()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for (k, v) in options {
        map.insert(k.to_string(), v.to_string());
    }
    TableDef {
        name: "out".to_string(),
        schema: schema(),
        options: map,
        primary_key: None,
        upsert_key: keyed.then(|| vec![0]),
        columns: vec![ColumnSource::Value, ColumnSource::Value],
        event_time: None,
    }
}

async fn sinks(cluster: &FakeCluster, keyed: bool, options: &[(&str, &str)], writers: usize) -> Vec<KafkaSink> {
    let table = table(cluster, keyed, options);
    KafkaSink::open_instances(&table, &mut Clients::default(), writers)
        .await
        .unwrap()
}

async fn sink(cluster: &FakeCluster, keyed: bool, options: &[(&str, &str)]) -> Arc<KafkaSink> {
    Arc::new(sinks(cluster, keyed, options, 1).await.remove(0))
}

/// A key whose records go to `partition` of `partitions`.
fn key_for(partition: i32, partitions: i32) -> String {
    (0..)
        .map(|i| format!("k{i}"))
        .find(|k| {
            let json = format!("{{\"k\":\"{k}\"}}");
            (murmur2(json.as_bytes()) & 0x7fff_ffff) as i32 % partitions == partition
        })
        .unwrap()
}

fn rows(rows: &[(&str, &str)]) -> RecordBatch {
    let keys: StringArray = rows.iter().map(|r| Some(r.0)).collect();
    let values: StringArray = rows.iter().map(|r| Some(r.1)).collect();
    RecordBatch::try_new(schema(), vec![Arc::new(keys), Arc::new(values)]).unwrap()
}

/// One row for each of `partitions` partitions of a keyed sink, each with value `value`.
fn one_each(partitions: i32, value: &str) -> RecordBatch {
    let keys: Vec<String> = (0..partitions).map(|p| key_for(p, partitions)).collect();
    rows(&keys.iter().map(|k| (k.as_str(), value)).collect::<Vec<_>>())
}

async fn write(sink: &KafkaSink, batch: &RecordBatch) {
    tokio::time::timeout(Duration::from_secs(10), sink.write(batch, None))
        .await
        .expect("the writer takes the batch")
        .unwrap();
}

/// Flush in a task, so the test can answer the requests it waits for.
fn flushing(sink: &Arc<KafkaSink>) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let sink = sink.clone();
    tokio::spawn(async move { sink.flush().await })
}

async fn flushed(flush: tokio::task::JoinHandle<anyhow::Result<()>>) -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(10), flush)
        .await
        .expect("the flush returns")
        .unwrap()
}

/// The `v` values of the rows a request carries for `partition`.
fn values(call: &Call, partition: i32) -> Vec<String> {
    call.partition(partition)
        .records
        .iter()
        .map(|r| {
            let json: serde_json::Value = serde_json::from_slice(r.value.as_ref().unwrap()).unwrap();
            json["v"].as_str().unwrap().to_string()
        })
        .collect()
}

#[tokio::test]
async fn one_request_to_a_broker_carries_a_batch_for_each_of_its_partitions() {
    let mut cluster = FakeCluster::start(1, 4).await;
    let sink = sink(&cluster, true, &[]).await;
    write(&sink, &one_each(4, "a")).await;
    let flush = flushing(&sink);
    let call = cluster.call().await;
    assert_eq!(call.partition_ids(), vec![0, 1, 2, 3]);
    call.ack();
    flushed(flush).await.unwrap();
}

#[tokio::test]
async fn each_writer_has_its_own_connection() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let writers = sinks(&cluster, false, &[], 2).await;
    write(&writers[0], &rows(&[("a", "1")])).await;
    let first = cluster.call().await;
    // The first writer's request is unanswered; the second's arrives all the same.
    write(&writers[1], &rows(&[("b", "2")])).await;
    let second = cluster.call().await;
    assert_ne!(first.connection, second.connection);
    first.ack();
    second.ack();
}

#[tokio::test]
async fn many_small_batches_are_taken_while_a_request_is_unanswered() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, false, &[]).await;
    write(&sink, &rows(&[("a", "0")])).await;
    let held = cluster.call().await;
    // The backlog is bounded in bytes, so how many hand-overs it takes does not matter.
    for i in 1..50 {
        write(&sink, &rows(&[("a", &i.to_string())])).await;
    }
    held.ack();
    let flush = flushing(&sink);
    let next = cluster.call().await;
    assert_eq!(next.records(), 49, "the backlog goes in one batch");
    next.ack();
    flushed(flush).await.unwrap();
}

#[tokio::test]
async fn a_writer_stops_taking_rows_when_its_buffer_is_full() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(
        &cluster,
        false,
        &[
            ("properties.batch.size", "1000"),
            ("properties.buffer.memory", "4000"),
            ("properties.compression.type", "none"),
        ],
    )
    .await;
    let wide = "x".repeat(900);
    write(&sink, &rows(&[("a", &wide)])).await;
    let held = cluster.call().await;
    let mut taken = 1;
    loop {
        let batch = rows(&[("a", &wide)]);
        match tokio::time::timeout(Duration::from_millis(200), sink.write(&batch, None)).await {
            Ok(result) => result.unwrap(),
            Err(_) => break,
        }
        taken += 1;
        assert!(taken < 100, "the writer never stopped taking rows");
    }
    // About 1,000 bytes each: the hand-over that crosses the 4,000 is the last one taken.
    assert!((4..=6).contains(&taken), "{taken} rows were taken");
    held.ack();
    let flush = flushing(&sink);
    let mut sent = 1;
    while sent < taken {
        let call = cluster.call().await;
        sent += call.records();
        call.ack();
    }
    // The write abandoned above may or may not have reached the writer.
    drop(flush);
}

#[tokio::test]
async fn a_batch_below_batch_size_waits_linger_and_a_flush_does_not() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(
        &cluster,
        false,
        &[
            ("properties.linger.ms", "600000"),
            ("properties.delivery.timeout.ms", "700000"),
        ],
    )
    .await;
    write(&sink, &rows(&[("a", "1")])).await;
    cluster.quiet(Duration::from_millis(300)).await;
    let flush = flushing(&sink);
    cluster.call().await.ack();
    flushed(flush).await.unwrap();
}

#[tokio::test]
async fn a_batch_goes_when_it_is_linger_ms_old() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, false, &[("properties.linger.ms", "400")]).await;
    let written = std::time::Instant::now();
    write(&sink, &rows(&[("a", "1")])).await;
    let call = cluster.call().await;
    assert!(
        written.elapsed() >= Duration::from_millis(400),
        "{:?}",
        written.elapsed()
    );
    call.ack();
}

#[tokio::test]
async fn a_full_batch_goes_at_once() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(
        &cluster,
        false,
        &[
            ("properties.linger.ms", "600000"),
            ("properties.delivery.timeout.ms", "700000"),
            ("properties.batch.size", "200"),
            ("properties.compression.type", "none"),
        ],
    )
    .await;
    let wide = "x".repeat(200);
    write(&sink, &rows(&[("a", &wide)])).await;
    cluster.call().await.ack();
}

#[tokio::test]
async fn batch_size_zero_sends_one_record_in_each_batch() {
    let cluster = FakeCluster::start(1, 1).await;
    let sink = sink(
        &cluster,
        false,
        &[("properties.batch.size", "0"), ("properties.compression.type", "none")],
    )
    .await;
    let (seen, _serving) = cluster.serve_all();
    write(&sink, &rows(&[("a", "1"), ("b", "2"), ("c", "3")])).await;
    flushed(flushing(&sink)).await.unwrap();
    let seen = seen.lock().unwrap();
    let records: Vec<usize> = seen.iter().flatten().map(|p| p.records.len()).collect();
    assert_eq!(records, vec![1, 1, 1]);
}

#[tokio::test]
async fn keyless_rows_change_partition_after_batch_size_bytes() {
    let cluster = FakeCluster::start(1, 4).await;
    let sink = sink(
        &cluster,
        false,
        &[
            ("properties.batch.size", "1400"),
            ("properties.linger.ms", "600000"),
            ("properties.delivery.timeout.ms", "700000"),
            ("properties.compression.type", "none"),
        ],
    )
    .await;
    let (seen, _serving) = cluster.serve_all();
    let wide = "x".repeat(300);
    for i in 0..16 {
        write(&sink, &rows(&[(&i.to_string(), &wide)])).await;
    }
    flushed(flushing(&sink)).await.unwrap();
    let mut by_row = BTreeMap::new();
    for sent in seen.lock().unwrap().iter().flatten() {
        for r in &sent.records {
            let json: serde_json::Value = serde_json::from_slice(r.value.as_ref().unwrap()).unwrap();
            by_row.insert(json["k"].as_str().unwrap().parse::<u32>().unwrap(), sent.partition);
        }
    }
    // A record is about 325 bytes, so a batch of 1,400 holds four: four to each partition
    // in turn.
    let partitions: Vec<i32> = by_row.into_values().collect();
    assert_eq!(partitions, vec![0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3]);
}

/// A full batch is left whole: nothing of it spills into a small batch of its own.
#[tokio::test]
async fn keyless_rows_fill_each_batch_before_moving_on() {
    let cluster = FakeCluster::start(1, 4).await;
    let sink = sink(
        &cluster,
        false,
        &[
            ("properties.batch.size", "2000"),
            ("properties.linger.ms", "600000"),
            ("properties.delivery.timeout.ms", "700000"),
            ("properties.compression.type", "none"),
        ],
    )
    .await;
    let (seen, _serving) = cluster.serve_all();
    let wide = "x".repeat(100);
    let keys: Vec<String> = (0..400).map(|i| format!("{i:04}")).collect();
    let batch = rows(&keys.iter().map(|k| (k.as_str(), wide.as_str())).collect::<Vec<_>>());
    write(&sink, &batch).await;
    flushed(flushing(&sink)).await.unwrap();
    let batches: Vec<usize> = seen.lock().unwrap().iter().flatten().map(|p| p.records.len()).collect();
    let largest = *batches.iter().max().unwrap();
    assert!(largest > 1, "{batches:?}");
    let short = batches.iter().filter(|records| **records < largest).count();
    assert!(short <= 1, "only the last batch is not full: {batches:?}");
}

#[tokio::test]
async fn keyless_rows_below_batch_size_stay_on_one_partition() {
    let cluster = FakeCluster::start(1, 4).await;
    let writers = sinks(&cluster, false, &[], 3).await;
    let (seen, _serving) = cluster.serve_all();
    let writer = &writers[2];
    for i in 0..5 {
        write(writer, &rows(&[(&i.to_string(), "v")])).await;
        writer.flush().await.unwrap();
    }
    let partitions: Vec<i32> = seen.lock().unwrap().iter().flatten().map(|p| p.partition).collect();
    assert_eq!(partitions, vec![2; 5], "writer i starts at partition i % P");
}

#[tokio::test]
async fn fixed_keeps_a_writer_on_its_partition_and_round_robin_moves_after_every_row() {
    let cluster = FakeCluster::start(1, 4).await;
    let fixed = sinks(
        &cluster,
        false,
        &[("sink.partitioner", "fixed"), ("properties.batch.size", "0")],
        6,
    )
    .await;
    let round = sinks(&cluster, false, &[("sink.partitioner", "round-robin")], 1).await;
    let (seen, _serving) = cluster.serve_all();
    let partitions = || -> Vec<i32> {
        let mut all: Vec<i32> = seen.lock().unwrap().drain(..).flatten().map(|p| p.partition).collect();
        all.sort();
        all
    };
    for (writer, partition) in [(0, 0), (1, 1), (5, 1), (4, 0)] {
        write(&fixed[writer], &rows(&[("a", "1"), ("b", "2"), ("c", "3")])).await;
        fixed[writer].flush().await.unwrap();
        assert_eq!(partitions(), vec![partition; 3], "writer {writer}");
    }
    write(&round[0], &rows(&[("a", "1"), ("b", "2"), ("c", "3")])).await;
    round[0].flush().await.unwrap();
    assert_eq!(partitions(), vec![0, 1, 2]);
}

#[tokio::test]
async fn a_request_takes_at_most_max_request_size_and_partitions_take_turns() {
    let mut cluster = FakeCluster::start(1, 4).await;
    let sink = sink(
        &cluster,
        true,
        &[
            ("properties.max.request.size", "2500"),
            ("properties.linger.ms", "600000"),
            ("properties.delivery.timeout.ms", "700000"),
            ("properties.compression.type", "none"),
        ],
    )
    .await;
    let wide = "x".repeat(900);
    write(&sink, &one_each(4, &wide)).await;
    let flush = flushing(&sink);
    let first = cluster.call().await;
    let second_expected: Vec<i32> = (0..4).filter(|p| !first.partition_ids().contains(p)).collect();
    assert_eq!(first.partitions.len(), 2);
    assert!(first.partitions.iter().map(|p| p.bytes).sum::<usize>() <= 2500);
    first.ack();
    let second = cluster.call().await;
    assert_eq!(second.partition_ids(), second_expected);
    second.ack();
    flushed(flush).await.unwrap();
}

#[tokio::test]
async fn a_batch_larger_than_max_request_size_goes_alone() {
    let mut cluster = FakeCluster::start(1, 2).await;
    let sink = sink(
        &cluster,
        true,
        &[
            ("properties.max.request.size", "1500"),
            ("properties.batch.size", "100000"),
            ("properties.compression.type", "none"),
        ],
    )
    .await;
    let wide = "x".repeat(900);
    let (a, b) = (key_for(0, 2), key_for(1, 2));
    // Two records of one partition share a batch above the request limit.
    write(&sink, &rows(&[(&a, &wide), (&a, &wide), (&b, &wide)])).await;
    let flush = flushing(&sink);
    let mut seen = Vec::new();
    for _ in 0..2 {
        let call = cluster.call().await;
        assert_eq!(call.partitions.len(), 1);
        seen.push((call.partition_ids()[0], call.records()));
        call.ack();
    }
    seen.sort();
    assert_eq!(seen, vec![(0, 2), (1, 1)]);
    flushed(flush).await.unwrap();
}

#[tokio::test]
async fn a_record_above_a_limit_stops_the_writer_naming_the_option() {
    for option in ["properties.max.request.size", "properties.buffer.memory"] {
        let cluster = FakeCluster::start(1, 1).await;
        let sink = sink(
            &cluster,
            false,
            &[
                ("properties.batch.size", "0"),
                (option, "500"),
                ("properties.compression.type", "none"),
            ],
        )
        .await;
        write(&sink, &rows(&[("a", &"x".repeat(1000))])).await;
        let err = format!("{:#}", flushed(flushing(&sink)).await.unwrap_err());
        assert!(err.contains(&format!("'{option}'")), "{err}");
        assert!(err.contains("500"), "{err}");
        let err = sink.write(&rows(&[("a", "1")]), None).await.unwrap_err();
        assert!(format!("{err:#}").contains(option), "{err:#}");
    }
}

#[tokio::test]
async fn a_retried_batch_is_resent_before_anything_newer_of_its_partition() {
    let mut cluster = FakeCluster::start(1, 2).await;
    let sink = sink(&cluster, true, &[]).await;
    write(&sink, &one_each(2, "old")).await;
    let first = cluster.call().await;
    assert_eq!(first.partition_ids(), vec![0, 1]);
    first.fail(&[(0, NOT_LEADER)]);
    write(&sink, &one_each(2, "new")).await;
    // Partition 1 carries on while partition 0 waits to be resent.
    let other = cluster.call().await;
    assert_eq!(other.partition_ids(), vec![1]);
    assert_eq!(values(&other, 1), ["new"]);
    other.ack();
    let flush = flushing(&sink);
    let resent = cluster.call().await;
    assert_eq!(resent.partition_ids(), vec![0]);
    assert_eq!(values(&resent, 0), ["old"], "nothing newer goes with the resent batch");
    cluster.quiet(Duration::from_millis(100)).await;
    resent.ack();
    let newer = cluster.call().await;
    assert_eq!(values(&newer, 0), ["new"]);
    assert!(!flush.is_finished(), "a batch is unacknowledged");
    newer.ack();
    flushed(flush).await.unwrap();
}

#[tokio::test]
async fn each_partition_goes_to_its_leader_and_a_moved_leader_resends_only_that_partition() {
    let mut cluster = FakeCluster::start(2, 4).await;
    let sink = sink(&cluster, true, &[]).await;
    write(&sink, &one_each(4, "a")).await;
    // Neither broker has answered when both requests are here.
    let mut calls = [cluster.call().await, cluster.call().await];
    calls.sort_by_key(|c| c.broker);
    let [zero, one] = calls;
    assert_eq!((zero.broker, zero.partition_ids()), (0, vec![0, 2]));
    assert_eq!((one.broker, one.partition_ids()), (1, vec![1, 3]));
    one.ack();
    let flush = flushing(&sink);
    // Partition 0 moves to broker 1 while broker 0 holds its batch.
    cluster.set_leader(0, 1);
    zero.fail(&[(0, NOT_LEADER)]);
    let resent = cluster.call().await;
    assert_eq!((resent.broker, resent.partition_ids()), (1, vec![0]));
    assert_eq!(values(&resent, 0), ["a"]);
    resent.ack();
    flushed(flush).await.unwrap();
    cluster.quiet(Duration::from_millis(400)).await;
}

#[tokio::test]
async fn a_dropped_connection_resends_the_batch_on_a_new_one() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, false, &[]).await;
    write(&sink, &rows(&[("a", "1")])).await;
    let flush = flushing(&sink);
    let first = cluster.call().await;
    let connection = first.connection;
    first.disconnect();
    let resent = cluster.call().await;
    assert_ne!(resent.connection, connection);
    assert_eq!(resent.records(), 1);
    resent.ack();
    flushed(flush).await.unwrap();
}

#[tokio::test]
async fn a_flush_waits_for_every_row_handed_over_before_it() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, false, &[]).await;
    write(&sink, &rows(&[("a", "1")])).await;
    let first = cluster.call().await;
    write(&sink, &rows(&[("a", "2")])).await;
    let flush = flushing(&sink);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!flush.is_finished(), "the first request is unanswered");
    first.ack();
    let second = cluster.call().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!flush.is_finished(), "the second request is unanswered");
    second.ack();
    flushed(flush).await.unwrap();
}

#[tokio::test]
async fn an_error_that_is_not_retried_fails_the_flush_and_every_later_write() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, false, &[]).await;
    write(&sink, &rows(&[("a", "1")])).await;
    let flush = flushing(&sink);
    cluster.call().await.fail(&[(0, MESSAGE_TOO_LARGE)]);
    let err = format!("{:#}", flushed(flush).await.unwrap_err());
    assert!(err.contains("MessageTooLarge"), "{err}");
    let err = sink.write(&rows(&[("a", "2")]), None).await.unwrap_err();
    assert!(format!("{err:#}").contains("MessageTooLarge"), "{err:#}");
    cluster.quiet(Duration::from_millis(400)).await;
}

/// A write still waiting for room in the buffer is told of the failure that ends the wait.
#[tokio::test]
async fn a_write_waiting_for_room_is_told_when_the_send_fails() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(
        &cluster,
        false,
        &[
            ("properties.batch.size", "500"),
            ("properties.buffer.memory", "1000"),
            ("properties.compression.type", "none"),
        ],
    )
    .await;
    let wide = "x".repeat(1000 - 200);
    write(&sink, &rows(&[("a", &wide)])).await;
    let held = cluster.call().await;
    write(&sink, &rows(&[("a", &wide)])).await;
    let batch = rows(&[("a", "1")]);
    let waiting = sink.write(&batch, None);
    tokio::pin!(waiting);
    tokio::select! {
        result = &mut waiting => panic!("a write completed with the buffer full: {result:?}"),
        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
    }
    held.fail(&[(0, MESSAGE_TOO_LARGE)]);
    let err = tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the write is answered")
        .unwrap_err();
    assert!(format!("{err:#}").contains("MessageTooLarge"), "{err:#}");
}

/// A broker that takes requests and never answers does not leave the job hanging: each
/// request times out and is tried again until the batch's delivery time is over.
#[tokio::test]
async fn a_produce_request_that_is_never_answered_stops_the_job() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, false, &[]).await;
    write(&sink, &rows(&[("a", "1")])).await;
    let _held = cluster.call().await;
    // Nothing more happens by itself, so the paused clock runs to the next timeout.
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let err = tokio::time::timeout(Duration::from_secs(600), sink.flush())
        .await
        .expect("the flush fails rather than hanging")
        .unwrap_err();
    let waited = started.elapsed();
    let err = format!("{err:#}");
    assert!(err.contains("'properties.delivery.timeout.ms' (120000 ms)"), "{err}");
    assert!(err.contains(&cluster.bootstrap()) && err.contains("out-0"), "{err}");
    assert!(
        (Duration::from_secs(119)..Duration::from_secs(130)).contains(&waited),
        "{waited:?}"
    );
}

/// A leader that stops answering anything, and is replaced, costs one request's time: the
/// batch goes to the new leader, before anything newer, and nothing is lost. The stalled
/// broker is also the one the job was given to find the cluster by.
#[tokio::test]
async fn a_silent_leader_that_is_replaced_is_survived() {
    silent_leader(FakeCluster::start(2, 1).await, "127.0.0.1").await;
}

/// The same when the job was given another name for that broker than the cluster's own.
#[tokio::test]
async fn a_silent_leader_known_by_another_name_is_survived() {
    silent_leader(FakeCluster::start(2, 1).await, "localhost").await;
}

async fn silent_leader(mut cluster: FakeCluster, host: &str) {
    let bootstrap = cluster.bootstrap().replace("127.0.0.1", host);
    let sink = sink(
        &cluster,
        false,
        &[
            ("properties.bootstrap.servers", &bootstrap),
            ("properties.request.timeout.ms", "500"),
            ("properties.delivery.timeout.ms", "20000"),
        ],
    )
    .await;
    write(&sink, &rows(&[("a", "1")])).await;
    let silent = cluster.call().await;
    assert_eq!((silent.broker, silent.timeout_ms), (0, 500));
    let sent = std::time::Instant::now();
    cluster.stall_metadata(0);
    cluster.set_leader(0, 1);
    write(&sink, &rows(&[("a", "2")])).await;
    let flush = flushing(&sink);
    let resent = cluster.call().await;
    assert!(sent.elapsed() >= Duration::from_millis(400), "{:?}", sent.elapsed());
    assert_eq!(resent.broker, 1);
    assert_eq!(values(&resent, 0), ["1"]);
    resent.ack();
    let newer = cluster.call().await;
    assert_eq!(values(&newer, 0), ["2"]);
    newer.ack();
    flushed(flush).await.unwrap();
}

/// `delivery.timeout.ms` bounds how long the job waits, and the error names it.
#[tokio::test]
async fn a_batch_not_written_within_delivery_timeout_ms_stops_the_job() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(
        &cluster,
        false,
        &[
            ("properties.request.timeout.ms", "200"),
            ("properties.delivery.timeout.ms", "1000"),
        ],
    )
    .await;
    let written = std::time::Instant::now();
    write(&sink, &rows(&[("a", "1")])).await;
    let _held = cluster.call().await;
    let err = format!("{:#}", flushed(flushing(&sink)).await.unwrap_err());
    assert!(written.elapsed() >= Duration::from_millis(1000));
    assert!(written.elapsed() < Duration::from_secs(5), "{:?}", written.elapsed());
    assert!(err.contains("'properties.delivery.timeout.ms' (1000 ms)"), "{err}");
    assert!(err.contains(&cluster.bootstrap()) && err.contains("out-0"), "{err}");
}

/// A batch the writer takes but cannot encode fails at the next flush, and every later
/// write fails too: the acknowledgement of a write only means the writer took it.
#[tokio::test]
async fn an_encoding_failure_fails_the_flush_and_every_later_write() {
    let cluster = FakeCluster::start(1, 1).await;
    let mut table = table(&cluster, true, &[]);
    // A key column the batch does not have: the writer cannot encode its keys.
    table.upsert_key = Some(vec![7]);
    let sink = KafkaSink::open(&table, &mut Clients::default()).await.unwrap();
    write(&sink, &rows(&[("a", "1")])).await;
    assert!(sink.flush().await.is_err());
    assert!(sink.write(&rows(&[("a", "2")]), None).await.is_err());
}

#[tokio::test]
async fn keys_deletes_and_empty_and_large_values_are_sent_as_they_are() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, true, &[]).await;
    let large = "é".repeat(100_000);
    let batch = rows(&[("a", ""), ("b", &large), ("c", "gone")]);
    let deleted = BooleanArray::from(vec![false, false, true]);
    sink.write(&batch, Some(&deleted)).await.unwrap();
    let flush = flushing(&sink);
    let call = cluster.call().await;
    let records = &call.partition(0).records;
    let keys: Vec<&[u8]> = records.iter().map(|r| r.key.as_deref().unwrap()).collect();
    assert_eq!(keys, [br#"{"k":"a"}"#, br#"{"k":"b"}"#, br#"{"k":"c"}"#]);
    assert_eq!(
        call.partition(0).values(),
        vec![
            Some(r#"{"k":"a","v":""}"#.to_string()),
            Some(format!(r#"{{"k":"b","v":"{large}"}}"#)),
            None,
        ]
    );
    let offsets: Vec<i64> = records.iter().map(|r| r.offset).collect();
    assert_eq!(offsets, [0, 1, 2]);
    call.ack();
    flushed(flush).await.unwrap();
}

/// How many records each batch carries for a repeated payload under `options`.
async fn batch_record_counts(options: &[(&str, &str)]) -> Vec<usize> {
    let cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, false, options).await;
    let (seen, _serving) = cluster.serve_all();
    let value = "a".repeat(500);
    let keys: Vec<String> = (0..30).map(|i| i.to_string()).collect();
    let batch = rows(&keys.iter().map(|k| (k.as_str(), value.as_str())).collect::<Vec<_>>());
    write(&sink, &batch).await;
    flushed(flushing(&sink)).await.unwrap();
    let seen = seen.lock().unwrap();
    let sent: Vec<&crate::kafka::test_broker::Sent> = seen.iter().flatten().collect();
    assert!(sent.iter().all(|s| s.bytes < 2000), "compressed batch sizes");
    sent.iter().map(|s| s.records.len()).collect()
}

/// Compression does not change how a batch is cut: it is filled to `batch.size` in
/// uncompressed bytes, and only then compressed.
#[tokio::test]
async fn compression_leaves_batch_size_counting_uncompressed_bytes() {
    let plain = batch_record_counts(&[
        ("properties.batch.size", "2000"),
        ("properties.compression.type", "none"),
    ])
    .await;
    assert!(plain.len() > 1 && plain.iter().sum::<usize>() == 30, "{plain:?}");
    assert!(
        plain[0] < 30,
        "without compression the payload fills more than one batch"
    );
    for codec in ["lz4", "snappy", "gzip", "zstd"] {
        let compressed = batch_record_counts(&[
            ("properties.batch.size", "2000"),
            ("properties.compression.type", codec),
        ])
        .await;
        assert_eq!(compressed, plain, "{codec}");
    }
}

/// `max.request.size` and `buffer.memory` are checked on a record's uncompressed size,
/// as Kafka's producer does, so a record that compresses well is still refused.
#[tokio::test]
async fn size_limits_count_a_record_uncompressed_with_compression() {
    for option in ["properties.max.request.size", "properties.buffer.memory"] {
        let cluster = FakeCluster::start(1, 1).await;
        let sink = sink(
            &cluster,
            false,
            &[
                ("properties.compression.type", "lz4"),
                ("properties.batch.size", "0"),
                (option, "500"),
            ],
        )
        .await;
        write(&sink, &rows(&[("a", &"a".repeat(1000))])).await;
        let err = format!("{:#}", flushed(flushing(&sink)).await.unwrap_err());
        assert!(err.contains(&format!("'{option}' (500 bytes)")), "{err}");
    }
}

/// Compression does not let the uncompressed backlog pass `buffer.memory`: a compressible
/// row still counts by its uncompressed size, so a writer stops taking rows at the same
/// point as without compression.
#[tokio::test]
async fn compression_does_not_let_the_backlog_pass_buffer_memory() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(
        &cluster,
        false,
        &[
            ("properties.compression.type", "lz4"),
            ("properties.batch.size", "1000"),
            ("properties.buffer.memory", "4000"),
        ],
    )
    .await;
    let wide = "x".repeat(900);
    write(&sink, &rows(&[("a", &wide)])).await;
    let held = cluster.call().await;
    let mut taken = 1;
    loop {
        let batch = rows(&[("a", &wide)]);
        match tokio::time::timeout(Duration::from_millis(200), sink.write(&batch, None)).await {
            Ok(result) => result.unwrap(),
            Err(_) => break,
        }
        taken += 1;
        assert!(taken < 100, "the writer never stopped taking rows");
    }
    // About 1,000 uncompressed bytes each: the hand-over that crosses 4,000 is the last.
    assert!((4..=6).contains(&taken), "{taken} rows were taken");
    held.ack();
    let flush = flushing(&sink);
    let mut sent = 1;
    while sent < taken {
        let call = cluster.call().await;
        sent += call.records();
        call.ack();
    }
    drop(flush);
}

/// Batches are packed into a request by their compressed bytes on the wire: four
/// compressible batches whose uncompressed bytes exceed `max.request.size` share one
/// request.
#[tokio::test]
async fn a_request_packs_batches_by_their_compressed_bytes() {
    let mut cluster = FakeCluster::start(1, 4).await;
    let sink = sink(
        &cluster,
        true,
        &[
            ("properties.compression.type", "lz4"),
            ("properties.max.request.size", "2500"),
            ("properties.linger.ms", "600000"),
            ("properties.delivery.timeout.ms", "700000"),
        ],
    )
    .await;
    let wide = "a".repeat(900);
    write(&sink, &one_each(4, &wide)).await;
    let flush = flushing(&sink);
    let call = cluster.call().await;
    assert_eq!(call.partition_ids(), vec![0, 1, 2, 3]);
    let compressed: usize = call.partitions.iter().map(|p| p.bytes).sum();
    assert!(compressed <= 2500, "{compressed}");
    call.ack();
    flushed(flush).await.unwrap();
}

/// A table without `properties.compression.type` writes zstd batches: the stored
/// batch's codec bits say so, and its records decode.
#[tokio::test]
async fn a_table_without_compression_type_writes_zstd_batches() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, false, &[]).await;
    write(&sink, &rows(&[("a", "1"), ("b", "2")])).await;
    let flush = flushing(&sink);
    let call = cluster.call().await;
    assert_eq!(call.partition(0).codec, 4, "the default codec is zstd");
    assert_eq!(values(&call, 0), ["1", "2"]);
    call.ack();
    flushed(flush).await.unwrap();
}

/// `properties.compression.type = 'none'` writes uncompressed batches, with codec bits 0.
#[tokio::test]
async fn compression_type_none_writes_uncompressed_batches() {
    let mut cluster = FakeCluster::start(1, 1).await;
    let sink = sink(&cluster, false, &[("properties.compression.type", "none")]).await;
    write(&sink, &rows(&[("a", "1"), ("b", "2")])).await;
    let flush = flushing(&sink);
    let call = cluster.call().await;
    assert_eq!(call.partition(0).codec, 0, "none leaves the codec bits zero");
    assert_eq!(values(&call, 0), ["1", "2"]);
    call.ack();
    flushed(flush).await.unwrap();
}

#[tokio::test]
async fn bad_producer_settings_are_refused_when_the_sink_opens() {
    let cluster = FakeCluster::start(1, 1).await;
    let refused = async |options: &[(&str, &str)]| {
        let table = table(&cluster, false, options);
        let Err(err) = KafkaSink::open(&table, &mut Clients::default()).await else {
            panic!("{options:?} was accepted");
        };
        format!("{err:#}")
    };
    for option in [
        "properties.batch.size",
        "properties.linger.ms",
        "properties.max.request.size",
        "properties.buffer.memory",
        "properties.delivery.timeout.ms",
        "properties.request.timeout.ms",
    ] {
        for value in ["-1", "1.5", "16k", ""] {
            let err = refused(&[(option, value)]).await;
            assert!(err.contains("table out") && err.contains(option), "{err}");
            assert!(err.contains("whole number"), "{err}");
        }
    }
    let err = refused(&[("properties.batch.size", "2000"), ("properties.buffer.memory", "1999")]).await;
    assert!(
        err.contains("properties.batch.size") && err.contains("properties.buffer.memory"),
        "{err}"
    );
    // A delivery time that is set must cover linger and one request.
    for options in [
        &[("properties.delivery.timeout.ms", "30004")][..],
        &[
            ("properties.delivery.timeout.ms", "120000"),
            ("properties.request.timeout.ms", "119996"),
        ],
        &[
            ("properties.delivery.timeout.ms", "120000"),
            ("properties.linger.ms", "90001"),
        ],
    ] {
        let err = refused(options).await;
        assert!(err.contains("table out: 'properties.delivery.timeout.ms'"), "{err}");
        assert!(err.contains("properties.request.timeout.ms"), "{err}");
    }
    // One that is not set is raised to cover them, and otherwise stays at its default.
    for (options, delivery) in [
        (&[("properties.delivery.timeout.ms", "30005")][..], 30_005),
        (&[("properties.request.timeout.ms", "119995")], 120_000),
        (&[("properties.request.timeout.ms", "119996")], 120_001),
        (&[("properties.linger.ms", "90001")], 120_001),
    ] {
        let table = table(&cluster, false, options);
        assert!(
            KafkaSink::open(&table, &mut Clients::default()).await.is_ok(),
            "{options:?}"
        );
        let config = super::producer_config(&table).unwrap();
        assert_eq!(config.delivery_timeout, Duration::from_millis(delivery), "{options:?}");
    }
    let err = refused(&[("properties.acks", "1")]).await;
    assert!(err.contains("'properties.acks' is not supported"), "{err}");
    for value in ["brotli", "zst", "LZ4", ""] {
        let err = refused(&[("properties.compression.type", value)]).await;
        assert!(
            err.contains("table out") && err.contains("'properties.compression.type'"),
            "{err}"
        );
        assert!(err.contains("supported values are"), "{err}");
    }
    for codec in ["none", "lz4", "snappy", "gzip", "zstd"] {
        let table = table(&cluster, false, &[("properties.compression.type", codec)]);
        assert!(
            KafkaSink::open(&table, &mut Clients::default()).await.is_ok(),
            "{codec}"
        );
    }
}
