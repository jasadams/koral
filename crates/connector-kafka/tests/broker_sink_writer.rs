// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Ported from src/test/.../sink/{KafkaWriterITCase,ExactlyOnceKafkaWriterITCase,KafkaWriterFaultToleranceITCase}.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The Kafka writers against a real broker: the standalone writer, the exactly-once writer with
//! its lingering transactions, its async error propagation and its close, and the writer when
//! the broker goes away.
//!
//! These tests need podman; see `broker-tests`.

mod support;

use koral_connector_api::sink::SinkError;
use koral_connector_kafka::sink::{
    CheckpointTransaction, DeliveryGuarantee, ExactlyOnceKafkaWriter, KafkaCommittable,
    KafkaCommittableSerializer, KafkaSink, KafkaWriterState, PrecommittingStatefulSinkWriter,
    TransactionAbortStrategyImpl, TransactionCoordinatorClient, TransactionNamingStrategyImpl,
    TransactionOwnership, build_transactional_id,
};
use koral_connector_kafka::test_utils::SharedBroker;
use koral_connector_kafka::types::Properties;
use rdkafka::ClientConfig;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use std::sync::Arc;
use std::time::Duration;
use support::broker::Broker;
use support::sink::{
    DummySinkWriterContext, bytes_int, create_sink, create_sink_with, int_bytes,
    kafka_client_configuration,
};

type Writer = Box<dyn PrecommittingStatefulSinkWriter<Option<i32>>>;

const CONTEXT: DummySinkWriterContext = DummySinkWriterContext;

static BROKER: SharedBroker = SharedBroker::new();

fn new_topic(broker: &Broker, name: &str) -> String {
    let topic = format!("{name}-{}", std::process::id());
    broker.create_topic(&topic, 10);
    topic
}

fn root_cause(error: &SinkError) -> String {
    let mut root: &dyn std::error::Error = &**error;
    while let Some(source) = root.source() {
        root = source;
    }
    root.to_string()
}

fn exactly_once(
    builder: koral_connector_kafka::sink::KafkaSinkBuilder<Option<i32>>,
) -> koral_connector_kafka::sink::KafkaSinkBuilder<Option<i32>> {
    builder.set_delivery_guarantee(DeliveryGuarantee::ExactlyOnce)
}

fn commit(sink: &KafkaSink<Option<i32>>, committable: &KafkaCommittable) {
    TransactionCoordinatorClient::new(sink.get_kafka_producer_config())
        .unwrap()
        .commit_transaction(
            committable.get_transactional_id(),
            committable.get_producer_id(),
            committable.get_epoch(),
        )
        .unwrap();
}

/// `ExactlyOnceKafkaWriterITCase.onCheckpointBarrier`.
fn on_checkpoint_barrier(
    writer: &mut Writer,
    checkpoint_id: i64,
) -> (KafkaWriterState, KafkaCommittable) {
    // constant number to force the same partition
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    let mut committables = writer.prepare_commit().unwrap();
    assert_eq!(committables.len(), 1);
    let mut states = writer.snapshot_state(checkpoint_id).unwrap();
    assert_eq!(states.len(), 1);
    (states.remove(0), committables.remove(0))
}

// ---------------------------------------------------------------- KafkaWriterITCase

/// `KafkaWriterITCase.testIncreasingRecordBasedCounters`: the counters of records written; the
/// byte and error counters belong to the metrics, which are not ported.
#[test]
#[ignore = "needs podman"]
fn test_increasing_record_based_counters() {
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "testIncreasingRecordBasedCounters");
    let sink = create_sink(&broker.bootstrap_servers(), &topic, |b| {
        b.set_delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
    });
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    writer.write(&Some(0), &CONTEXT).unwrap();
    writer.flush(false).unwrap(); // ensure data is actually written
    assert_eq!(broker.drain_topic(&topic, false).len(), 1);

    // elements for which the serializer returns null should be silently skipped
    writer.write(&None, &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    assert_eq!(broker.drain_topic(&topic, false).len(), 1);

    // but elements for which a non-null producer record is returned should count
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    let records = broker.drain_topic(&topic, false);
    assert_eq!(records.len(), 2);
    let mut values: Vec<i32> = records
        .iter()
        .map(|r| bytes_int(r.value.as_ref().unwrap()))
        .collect();
    values.sort_unstable();
    assert_eq!(values, vec![0, 1]);
    writer.close().unwrap();
}

/// `KafkaWriterITCase.useSameProducerForNonTransactional` for the two guarantees that are not
/// exactly-once.
#[test]
#[ignore = "needs podman"]
fn use_same_producer_for_non_transactional() {
    let broker = BROKER.acquire();
    for guarantee in [DeliveryGuarantee::None, DeliveryGuarantee::AtLeastOnce] {
        let topic = new_topic(&broker, &format!("useSameProducer{}", guarantee.name()));
        let sink = create_sink(&broker.bootstrap_servers(), &topic, |b| {
            b.set_delivery_guarantee(guarantee)
        });
        let mut writer = sink.create_kafka_writer(0, 1).unwrap();
        writer.flush(false).unwrap();
        let committables = writer.prepare_commit().unwrap();
        writer.snapshot_state(0).unwrap();
        assert_eq!(committables.len(), 0);
        writer.close().unwrap();
    }
}

/// The delivery guarantee decides whether a checkpoint flushes: `NONE` does not, so its records
/// are only in the producer's queue, which `flush(true)` empties.
#[test]
#[ignore = "needs podman"]
fn only_at_least_once_and_exactly_once_flush_at_a_checkpoint() {
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "flushPolicy");
    let mut props = kafka_client_configuration(&broker.bootstrap_servers());
    props.set_property("linger.ms", "20000");
    props.set_property("delivery.timeout.ms", "60000");
    for (guarantee, flushed) in [
        (DeliveryGuarantee::None, false),
        (DeliveryGuarantee::AtLeastOnce, true),
    ] {
        let sink = create_sink_with(props.clone(), &topic, |b| {
            b.set_delivery_guarantee(guarantee)
        });
        let mut writer = sink.create_kafka_writer(0, 1).unwrap();
        let before = broker.drain_topic(&topic, false).len();
        writer.write(&Some(7), &CONTEXT).unwrap();
        writer.flush(false).unwrap();
        let after = broker.drain_topic(&topic, false).len();
        assert_eq!(after - before, usize::from(flushed), "{}", guarantee.name());
        writer.flush(true).unwrap();
        assert_eq!(broker.drain_topic(&topic, false).len() - before, 1);
        writer.close().unwrap();
    }
}

// ----------------------------------------------------- ExactlyOnceKafkaWriterITCase

/// `triggerProducerException`: a second producer takes over the transactional id of the
/// writer's current producer, which fences the writer's, and the writer writes into the fenced
/// producer.
fn trigger_producer_exception(
    writer: &mut dyn PrecommittingStatefulSinkWriter<Option<i32>>,
    sink: &KafkaSink<Option<i32>>,
    transactional_id: &str,
    topic: &str,
) {
    let producer: BaseProducer = ClientConfig::new()
        .set(
            "bootstrap.servers",
            sink.get_kafka_producer_config()
                .get_property("bootstrap.servers")
                .unwrap(),
        )
        .set("transactional.id", transactional_id)
        .create()
        .unwrap();
    producer.init_transactions(Duration::from_secs(30)).unwrap();
    producer.begin_transaction().unwrap();
    producer
        .send(BaseRecord::<(), [u8]>::to(topic).payload(b"1".as_slice()))
        .map_err(|e| e.0)
        .unwrap();
    producer
        .commit_transaction(Duration::from_secs(30))
        .unwrap();
    writer.write(&Some(1), &CONTEXT).unwrap();
}

fn is_fenced(cause: &str) -> bool {
    cause.contains("Fenced") || cause.contains("InvalidProducerEpoch") || cause.contains("fenced")
}

fn eos_writer_with_transaction_id(
    broker: &Broker,
    name: &str,
) -> (
    ExactlyOnceKafkaWriter<Option<i32>>,
    KafkaSink<Option<i32>>,
    String,
    String,
) {
    let topic = new_topic(broker, name);
    let sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
    let prefix = sink.get_transactional_id_prefix().unwrap().to_owned();
    let mut writer = ExactlyOnceKafkaWriter::new(
        DeliveryGuarantee::ExactlyOnce,
        sink.get_kafka_producer_config().clone(),
        prefix.clone(),
        0,
        1,
        None,
        Arc::new(support::sink::IntegerRecordSerializer {
            topic: topic.clone(),
        }),
        TransactionAbortStrategyImpl::Probing,
        TransactionNamingStrategyImpl::Incrementing,
        Vec::new(),
    )
    .unwrap();
    writer.initialize().unwrap();
    let transactional_id = build_transactional_id(&prefix, 0, 1);
    (writer, sink, topic, transactional_id)
}

/// `testFlushAsyncErrorPropagationAndErrorCounter`.
#[test]
#[ignore = "needs podman"]
fn test_flush_async_error_propagation() {
    let broker = BROKER.acquire();
    let (mut writer, sink, topic, id) = eos_writer_with_transaction_id(&broker, "flushAsync");
    trigger_producer_exception(&mut writer, &sink, &id, &topic);
    // test flush
    let error = writer.flush(false).unwrap_err();
    assert!(is_fenced(&root_cause(&error)), "{}", root_cause(&error));
    // the exception is not thrown again
    writer.write(&Some(1), &CONTEXT).unwrap();
    // async exception is checked and thrown on close
    let error = writer.close().unwrap_err();
    assert!(is_fenced(&root_cause(&error)), "{}", root_cause(&error));
}

/// `testWriteAsyncErrorPropagationAndErrorCounter`.
#[test]
#[ignore = "needs podman"]
fn test_write_async_error_propagation() {
    let broker = BROKER.acquire();
    let (mut writer, sink, topic, id) = eos_writer_with_transaction_id(&broker, "writeAsync");
    trigger_producer_exception(&mut writer, &sink, &id, &topic);
    // to ensure that the exceptional send request has completed
    wait_until_the_failed_send_has_completed(&writer);
    let error = writer.write(&Some(1), &CONTEXT).unwrap_err();
    assert!(is_fenced(&root_cause(&error)), "{}", root_cause(&error));
    // the exception is not thrown again
    writer.write(&Some(1), &CONTEXT).unwrap();
    // async exception is checked and thrown on close
    let error = writer.close().unwrap_err();
    assert!(is_fenced(&root_cause(&error)), "{}", root_cause(&error));
}

/// The failed send is reported by the producer's callback, on its own thread: to ensure that it
/// has completed, the producer is flushed, as in the Flink tests.
fn wait_until_the_failed_send_has_completed(writer: &ExactlyOnceKafkaWriter<Option<i32>>) {
    writer.get_current_producer().unwrap().flush().unwrap();
}

/// `testCloseAsyncErrorPropagationAndErrorCounter`.
#[test]
#[ignore = "needs podman"]
fn test_close_async_error_propagation() {
    let broker = BROKER.acquire();
    let (mut writer, sink, topic, id) = eos_writer_with_transaction_id(&broker, "closeAsync");
    trigger_producer_exception(&mut writer, &sink, &id, &topic);
    wait_until_the_failed_send_has_completed(&writer);
    let error = writer
        .close()
        .expect_err("close should throw the exception from the callback");
    assert!(is_fenced(&root_cause(&error)), "{}", root_cause(&error));
}

/// `shouldAbortLingeringTransactions`.
#[test]
#[ignore = "needs podman"]
fn should_abort_lingering_transactions() {
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "shouldAbortLingeringTransactions");
    let failed_sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
    let mut failed_writer = failed_sink.create_kafka_writer(0, 1).unwrap();
    let old_prefix = failed_sink
        .get_transactional_id_prefix()
        .unwrap()
        .to_owned();
    // create two lingering transactions
    on_checkpoint_barrier(&mut failed_writer, 1);
    on_checkpoint_barrier(&mut failed_writer, 2);
    for id in 1..=2 {
        assert_eq!(
            broker
                .transaction_state(&build_transactional_id(&old_prefix, 0, id))
                .as_deref(),
            Some("Ongoing")
        );
    }
    // use state to ensure that the new writer knows about the old prefix
    let state = KafkaWriterState::new(
        old_prefix.clone(),
        0,
        1,
        TransactionOwnership::ImplicitBySubtaskId,
        vec![],
    );
    let sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
    let mut recovered_writer = sink.restore_kafka_writer(0, 1, None, vec![state]).unwrap();
    for id in 1..=2 {
        // aborted by the producer that took over the id, which then left it empty
        assert!(
            matches!(
                broker
                    .transaction_state(&build_transactional_id(&old_prefix, 0, id))
                    .as_deref(),
                Some("Empty" | "CompleteAbort")
            ),
            "transaction {id}"
        );
    }
    recovered_writer.write(&Some(1), &CONTEXT).unwrap();
    recovered_writer.flush(false).unwrap();
    let committables = recovered_writer.prepare_commit().unwrap();
    recovered_writer.snapshot_state(1).unwrap();
    assert_eq!(committables.len(), 1);
    commit(&sink, &committables[0]);
    let records = broker.drain_topic(&topic, true);
    assert_eq!(records.len(), 1);
    recovered_writer.close().unwrap();
    failed_writer.close().unwrap();
}

/// `shouldNotAbortPrecommittedTransactions`, for `INCREMENTING`: the transactions of the
/// restored checkpoint and the ones before are not touched, the ones after are aborted.
#[test]
#[ignore = "needs podman"]
fn should_not_abort_precommitted_transactions() {
    for restored_checkpoint in 1..=3i64 {
        let broker = BROKER.acquire();
        let topic = new_topic(&broker, &format!("shouldNotAbort{restored_checkpoint}"));
        let failed_sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
        let mut failed_writer = failed_sink.create_kafka_writer(0, 1).unwrap();
        let prefix = failed_sink
            .get_transactional_id_prefix()
            .unwrap()
            .to_owned();
        // three precommitted transactions, ids 1, 2 and 3; id 4 is the open one
        let mut states = Vec::new();
        let mut committables = Vec::new();
        for checkpoint in 1..=3 {
            let (state, committable) = on_checkpoint_barrier(&mut failed_writer, checkpoint);
            states.push(state);
            committables.push(committable);
        }
        // a varying number of checkpoints has completed
        let state = states[usize::try_from(restored_checkpoint).unwrap() - 1].clone();
        let sink = create_sink_with(
            failed_sink.get_kafka_producer_config().clone(),
            &topic,
            |b| exactly_once(b).set_transactional_id_prefix(prefix.clone()),
        );
        drop(failed_writer);
        let mut recovered_writer = sink
            .restore_kafka_writer(0, 1, Some(restored_checkpoint), vec![state])
            .unwrap();
        for (index, committable) in committables.iter().enumerate() {
            let id = i64::try_from(index).unwrap() + 1;
            let state = broker.transaction_state(committable.get_transactional_id());
            if id <= restored_checkpoint {
                assert_eq!(
                    state.as_deref(),
                    Some("Ongoing"),
                    "id {id}, restored {restored_checkpoint}"
                );
                commit(&sink, committable);
            } else {
                assert!(
                    matches!(state.as_deref(), Some("Empty" | "CompleteAbort")),
                    "id {id}, restored {restored_checkpoint}: {state:?}"
                );
            }
        }
        let records = broker.drain_topic(&topic, true);
        assert_eq!(records.len(), usize::try_from(restored_checkpoint).unwrap());
        recovered_writer.close().unwrap();
    }
}

/// `prepareCommitForEmptyTransaction`: with nothing written, no committable is emitted and the
/// transaction is not left ongoing.
#[test]
#[ignore = "needs podman"]
fn prepare_commit_for_empty_transaction() {
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "prepareCommitForEmptyTransaction");
    let sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    // no data written to current transaction
    writer.flush(false).unwrap();
    assert!(writer.prepare_commit().unwrap().is_empty());
    let states = writer.snapshot_state(1).unwrap();
    // the empty transaction is not in the state
    assert_eq!(states.len(), 1);
    assert!(states[0].get_precommitted_transactional_ids().is_empty());
    writer.close().unwrap();
}

/// A pre-committed transaction has no producer any more: the committable names it, and the
/// client is closed (its transaction stays open on the broker).
#[test]
#[ignore = "needs podman"]
fn pre_commit_closes_the_producer_and_leaves_the_transaction_open() {
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "preCommitClosesTheProducer");
    let sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
    let prefix = sink.get_transactional_id_prefix().unwrap().to_owned();
    let mut writer = ExactlyOnceKafkaWriter::new(
        DeliveryGuarantee::ExactlyOnce,
        sink.get_kafka_producer_config().clone(),
        prefix.clone(),
        0,
        1,
        None,
        Arc::new(support::sink::IntegerRecordSerializer {
            topic: topic.clone(),
        }),
        TransactionAbortStrategyImpl::Probing,
        TransactionNamingStrategyImpl::Incrementing,
        Vec::new(),
    )
    .unwrap();
    writer.initialize().unwrap();
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    assert!(!writer.get_current_producer().unwrap().is_closed());
    let committables = writer.prepare_commit().unwrap();
    assert_eq!(committables.len(), 1);
    assert!(writer.get_current_producer().unwrap().is_closed());
    assert!(writer.get_current_producer().unwrap().is_precommitted());
    assert_eq!(
        broker
            .transaction_state(committables[0].get_transactional_id())
            .as_deref(),
        Some("Ongoing")
    );
    writer.close().unwrap();
    // closing a writer that pre-committed does not abort the transaction
    assert_eq!(
        broker
            .transaction_state(committables[0].get_transactional_id())
            .as_deref(),
        Some("Ongoing")
    );
    commit(&sink, &committables[0]);
    assert_eq!(values_of(&broker, &topic), vec![1]);
}

fn values_of(broker: &Broker, topic: &str) -> Vec<i32> {
    let mut values: Vec<i32> = broker
        .drain_topic(topic, true)
        .iter()
        .map(|r| bytes_int(r.value.as_ref().unwrap()))
        .collect();
    values.sort_unstable();
    values
}

/// `flush` returns after the delivery callback of every record has returned, not only after the
/// client reports its queue empty: the error of a record is then waiting for the writer's next
/// check, which is what an at-least-once checkpoint relies on.
#[test]
#[ignore = "needs podman"]
fn flush_waits_for_the_delivery_callbacks() {
    use koral_connector_kafka::sink::{
        DeliveryCallback, FlinkKafkaInternalProducer, ProducerRecord,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "flushWaitsForCallbacks");
    let started = Arc::new(AtomicBool::new(false));
    let finished = Arc::new(AtomicBool::new(false));
    let callback: DeliveryCallback = {
        let (started, finished) = (started.clone(), finished.clone());
        Arc::new(move |_| {
            started.store(true, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(1500));
            finished.store(true, Ordering::SeqCst);
        })
    };
    let mut producer = FlinkKafkaInternalProducer::new(
        &kafka_client_configuration(&broker.bootstrap_servers()),
        callback,
    )
    .unwrap();
    producer
        .send(&ProducerRecord::new(topic, b"x".to_vec()))
        .unwrap();
    // the callback runs on the producer's thread; flush is called while it is still running
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !started.load(Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < deadline,
            "the record is delivered"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!finished.load(Ordering::SeqCst));
    producer.flush().unwrap();
    assert!(
        finished.load(Ordering::SeqCst),
        "flush returned before the callback did"
    );
    producer.close();
}

/// The partitions of a topic come from the cluster; a topic that does not exist is an error and
/// not an empty list of partitions.
#[test]
#[ignore = "needs podman"]
fn the_partitions_of_a_missing_topic_are_an_error() {
    use koral_connector_kafka::sink::{DefaultKafkaSinkContext, KafkaSinkContext};
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "partitionsOfATopic");
    let mut properties = kafka_client_configuration(&broker.bootstrap_servers());
    properties.set_property("max.block.ms", "3000");
    let context = DefaultKafkaSinkContext::new(0, 1, properties);
    assert_eq!(
        context.get_partitions_for_topic(&topic).unwrap(),
        (0..10).collect::<Vec<_>>()
    );
    let error = context
        .get_partitions_for_topic("no-such-topic-anywhere")
        .unwrap_err();
    assert!(
        error.to_string().contains("not present in metadata"),
        "{error}"
    );
}

/// The records the close aborts fail without failing the close: `ExactlyOnceKafkaWriterTest.
/// testCloseIgnoresAbortTriggeredAsyncError` with a real producer, whose abort purges the records
/// that are still queued.
#[test]
#[ignore = "needs podman"]
fn close_ignores_the_failure_of_the_records_it_aborts() {
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "closeIgnoresAbortTriggeredError");
    let mut properties = kafka_client_configuration(&broker.bootstrap_servers());
    // the records are still in the producer's queue when the close aborts the transaction
    properties.set_property("linger.ms", "30000");
    properties.set_property("delivery.timeout.ms", "120000");
    let sink = create_sink_with(properties, &topic, exactly_once);
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.write(&Some(2), &CONTEXT).unwrap();
    writer.close().unwrap();
    assert_eq!(values_of(&broker, &topic), Vec::<i32>::new());
}

/// `testAbortOnClose`: open transactions are aborted on close such that successive writes
/// succeed.
#[test]
#[ignore = "needs podman"]
fn test_abort_on_close() {
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "testAbortOnClose");
    let sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
    let first_prefix = sink.get_transactional_id_prefix().unwrap().to_owned();
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    writer.write(&Some(1), &CONTEXT).unwrap();
    // the record is in an open transaction
    assert_eq!(broker.drain_topic(&topic, true).len(), 0);
    writer.flush(false).unwrap();
    writer.close().unwrap();
    assert_eq!(
        broker
            .transaction_state(&build_transactional_id(&first_prefix, 0, 1))
            .as_deref(),
        Some("CompleteAbort")
    );
    drop(writer);

    let sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    writer.write(&Some(2), &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    let committables = writer.prepare_commit().unwrap();
    writer.snapshot_state(1).unwrap();
    // commit here, which would only succeed if the first transaction was aborted
    assert_eq!(committables.len(), 1);
    commit(&sink, &committables[0]);
    let records = broker.drain_topic(&topic, true);
    assert_eq!(records.len(), 1);
    assert_eq!(bytes_int(records[0].value.as_ref().unwrap()), 2);
    writer.close().unwrap();
}

/// What `usePooledProducerForTransactional` and `shouldSkipIdsOfCommitterForPooledTransactions`
/// check about the writer state: the transactions that are ongoing are in the snapshot until the
/// committer says they have finished, and the ids follow the checkpoint ids.
#[test]
#[ignore = "needs podman"]
fn finished_transactions_leave_the_writer_state() {
    use koral_connector_kafka::sink::{BackchannelFactory, TransactionFinished};
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "finishedTransactions");
    let sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
    let prefix = sink.get_transactional_id_prefix().unwrap().to_owned();
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    let channel = BackchannelFactory::get_instance()
        .get_writable_backchannel(0, &prefix)
        .unwrap();
    assert!(channel.is_established());

    let (state1, committable1) = on_checkpoint_barrier(&mut writer, 1);
    assert_eq!(
        committable1.get_transactional_id(),
        build_transactional_id(&prefix, 0, 1)
    );
    assert_eq!(
        state1.get_precommitted_transactional_ids(),
        &[CheckpointTransaction::new(
            build_transactional_id(&prefix, 0, 1),
            1
        )]
    );
    let (state2, committable2) = on_checkpoint_barrier(&mut writer, 2);
    assert_eq!(
        committable2.get_transactional_id(),
        build_transactional_id(&prefix, 0, 2)
    );
    assert_eq!(state2.get_precommitted_transactional_ids().len(), 2);

    // the committer commits the first transaction and says so
    commit(&sink, &committable1);
    channel.send(TransactionFinished::successful(
        committable1.get_transactional_id(),
    ));
    let (state3, _) = on_checkpoint_barrier(&mut writer, 3);
    let ids: Vec<&str> = state3
        .get_precommitted_transactional_ids()
        .iter()
        .map(CheckpointTransaction::get_transactional_id)
        .collect();
    // the second, and the third that the checkpoint itself pre-committed
    assert_eq!(
        ids,
        vec![
            committable2.get_transactional_id().to_owned(),
            build_transactional_id(&prefix, 0, 3)
        ]
    );

    // a failed finish of the third forgets it and, as a later checkpoint's, the second
    channel.send(TransactionFinished::erroneously(build_transactional_id(
        &prefix, 0, 3,
    )));
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    writer.prepare_commit().unwrap();
    let states = writer.snapshot_state(4).unwrap();
    assert!(
        states[0]
            .get_precommitted_transactional_ids()
            .iter()
            .all(|t| t.get_checkpoint_id() == 4)
    );
    writer.close().unwrap();
}

/// A restore that skipped checkpoints leaves gaps in the transactional ids; the writer
/// initializes the ids in between, so that a later probe finds no gap.
#[test]
#[ignore = "needs podman"]
fn transactional_ids_after_aborted_checkpoints_leave_no_gap() {
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "idGaps");
    let sink = create_sink(&broker.bootstrap_servers(), &topic, exactly_once);
    let prefix = sink.get_transactional_id_prefix().unwrap().to_owned();
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    // checkpoint 1 completed; checkpoints 2 to 4 were aborted: the next snapshot is of 5
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    writer.prepare_commit().unwrap();
    writer.snapshot_state(5).unwrap();
    for id in 1..=6 {
        assert!(
            broker
                .transaction_state(&build_transactional_id(&prefix, 0, id))
                .is_some(),
            "id {id}"
        );
    }
    writer.close().unwrap();
}

/// A record is written to the partition `kafka-clients` would choose for its key: the
/// `murmur2` hash of the key modulo the number of partitions. The expected partitions are
/// `Utils.toPositive(Utils.murmur2(key)) % 10` as the Flink classes' Kafka client computes them.
#[test]
#[ignore = "needs podman"]
fn the_default_partitioner_chooses_the_partition_kafka_clients_would() {
    use koral_connector_kafka::sink::{
        KafkaRecordSerializationSchema, KafkaSinkContext, ProducerRecord,
    };
    struct Keyed {
        topic: String,
    }
    impl KafkaRecordSerializationSchema<Vec<u8>> for Keyed {
        fn serialize(
            &self,
            element: &Vec<u8>,
            _: &dyn KafkaSinkContext,
            _: Option<i64>,
        ) -> Result<Option<ProducerRecord>, SinkError> {
            Ok(Some(ProducerRecord {
                topic: self.topic.clone(),
                partition: None,
                timestamp: None,
                key: Some(element.clone()),
                value: Some(element.clone()),
                headers: Vec::new(),
            }))
        }
    }
    let broker = BROKER.acquire();
    let topic = new_topic(&broker, "defaultPartitioner");
    let mut expected: std::collections::BTreeMap<Vec<u8>, i32> = Default::default();
    for line in include_str!("fixtures/flink_sink_cases.txt").lines() {
        let fields: Vec<&str> = line.split('\t').collect();
        if fields[0] == "partition" && fields[1] == "10" {
            let key: Vec<u8> = (0..fields[2].len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&fields[2][i..i + 2], 16).unwrap())
                .collect();
            expected.insert(key, fields[3].parse().unwrap());
        }
    }
    assert!(expected.len() >= 10);
    let sink = KafkaSink::<Vec<u8>>::builder()
        .set_kafka_producer_config(&kafka_client_configuration(&broker.bootstrap_servers()))
        .set_delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
        .set_record_serializer(Arc::new(Keyed {
            topic: topic.clone(),
        }))
        .build();
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    for key in expected.keys() {
        writer.write(key, &CONTEXT).unwrap();
    }
    writer.flush(false).unwrap();
    writer.close().unwrap();
    let mut actual: std::collections::BTreeMap<Vec<u8>, i32> = Default::default();
    for record in broker.drain_topic(&topic, false) {
        actual.insert(record.key.unwrap(), record.partition);
    }
    assert_eq!(actual, expected);
}

// ----------------------------------------- KafkaWriterFaultToleranceITCase (own broker)

fn fault_tolerance_properties(bootstrap_servers: &str) -> Properties {
    let mut properties = kafka_client_configuration(bootstrap_servers);
    // reduce the default values for the test case
    properties.set_property("retries", "0");
    properties.set_property("request.timeout.ms", "1000");
    properties.set_property("max.block.ms", "1000");
    // the delivery timeout has to be greater than the request timeout
    properties.set_property("delivery.timeout.ms", "1500");
    properties
}

fn is_unavailable(cause: &str) -> bool {
    [
        "MessageTimedOut",
        "AllBrokersDown",
        "BrokerTransportFailure",
        "Local: Message timed out",
        "Transport",
    ]
    .iter()
    .any(|needle| cause.contains(needle))
}

/// `testWriteExceptionWhenKafkaUnavailable`.
#[test]
#[ignore = "needs podman"]
fn test_write_exception_when_kafka_unavailable() {
    use koral_connector_kafka::sink::KafkaWriter;
    let broker = Broker::start();
    let topic = new_topic(&broker, "testWriteException");
    let mut writer = KafkaWriter::new(
        DeliveryGuarantee::AtLeastOnce,
        fault_tolerance_properties(&broker.bootstrap_servers()),
        0,
        1,
        Arc::new(support::sink::IntegerRecordSerializer { topic }),
    )
    .unwrap();
    writer.initialize().unwrap();
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    broker.stop();
    // the record is queued and fails when it times out
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.get_current_producer().unwrap().flush().unwrap();
    let error = writer.write(&Some(1), &CONTEXT).unwrap_err();
    assert!(
        is_unavailable(&root_cause(&error)),
        "{}",
        root_cause(&error)
    );
    broker.start_again();
    let _ = writer.close();
}

/// `testFlushExceptionWhenKafkaUnavailable`.
#[test]
#[ignore = "needs podman"]
fn test_flush_exception_when_kafka_unavailable() {
    let broker = Broker::start();
    let topic = new_topic(&broker, "testFlushException");
    let sink = create_sink_with(
        fault_tolerance_properties(&broker.bootstrap_servers()),
        &topic,
        |b| b.set_delivery_guarantee(DeliveryGuarantee::AtLeastOnce),
    );
    let mut writer = sink.create_kafka_writer(0, 1).unwrap();
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    broker.stop();
    writer.write(&Some(2), &CONTEXT).unwrap();
    let error = writer.flush(false).unwrap_err();
    assert!(
        is_unavailable(&root_cause(&error)),
        "{}",
        root_cause(&error)
    );
    broker.start_again();
    let _ = writer.close();
}

/// `testCloseExceptionWhenKafkaUnavailable`.
#[test]
#[ignore = "needs podman"]
fn test_close_exception_when_kafka_unavailable() {
    use koral_connector_kafka::sink::KafkaWriter;
    let broker = Broker::start();
    let topic = new_topic(&broker, "testCloseException");
    let mut writer = KafkaWriter::new(
        DeliveryGuarantee::AtLeastOnce,
        fault_tolerance_properties(&broker.bootstrap_servers()),
        0,
        1,
        Arc::new(support::sink::IntegerRecordSerializer { topic }),
    )
    .unwrap();
    writer.initialize().unwrap();
    writer.write(&Some(1), &CONTEXT).unwrap();
    writer.flush(false).unwrap();
    broker.stop();
    writer.write(&Some(2), &CONTEXT).unwrap();
    // to ensure that the failed send has completed
    writer.get_current_producer().unwrap().flush().unwrap();
    // closing the writer throws the asynchronous exception
    let error = writer.close().unwrap_err();
    assert!(
        is_unavailable(&root_cause(&error)),
        "{}",
        root_cause(&error)
    );
    broker.start_again();
}

// silence unused imports of items the tests above use only on some paths
const _: fn() = || {
    let _ = Arc::new(0);
    let _ = int_bytes(0);
    let _ = KafkaCommittableSerializer;
};
