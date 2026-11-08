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
// Ported from flink-connector-kafka src/test/.../source/KafkaSourceITCase.java (KafkaSpecificTests)
// at v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The source's end-to-end behaviour against a real broker, with the enumerator and the reader
//! driven directly.
//!
//! `KafkaSourceITCase` runs a Flink job on a `StreamExecutionEnvironment`; the job runtime is not
//! part of this crate, so the scenarios run on [`Job`]. The runtime-driven scenarios are in the
//! conformance crate's `kafka_source_end_to_end.rs`. Not ported: `IntegrationTests`
//! (`SourceTestSuiteBase`, the connector testing framework), `testPerPartitionWatermark` (the
//! watermark strategy runs in the runtime's source operator; the reader only attaches the record
//! timestamp, which `test_timestamp` checks) and the object-reuse variants (a Java deserializer
//! optimisation; Rust moves the record). `testRedundantParallelism` runs at the enumerator, where
//! the signal to a reader without splits is decided.
//! The transactional-message test uses a producer with `transactional.id`.

mod support;

use koral_connector_api::source::{Boundedness, SourceSplit};
use koral_connector_kafka::enumerator::initializer;
use koral_connector_kafka::reader::{
    Collector, DeserializationSchema, KafkaRecordDeserializationSchema, value_only,
};
use koral_connector_kafka::source::KafkaSource;
use koral_connector_kafka::split::KafkaPartitionSplit;
use koral_connector_kafka::types::{ConsumerRecord, TopicPartition};
use rdkafka::producer::{BaseRecord, Producer};
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use support::job::Job;
use support::runtime::TestRuntime;
use support::test_env::{
    NUM_PARTITIONS, NUM_RECORDS_PER_PARTITION, SharedEnv, TestEnv, TestRecord,
};

const TOPIC1: &str = "KafkaSourceITCase1";
const TOPIC2: &str = "KafkaSourceITCase2";

static ENV: SharedEnv = SharedEnv::new();

fn env() -> Arc<TestEnv> {
    ENV.acquire(|env| {
        env.setup_topic(TOPIC1, true, true, |env, topic| {
            env.get_records_for_topic_without_timestamp(topic)
        });
        env.setup_topic(TOPIC2, true, true, |env, topic| {
            env.get_records_for_topic_without_timestamp(topic)
        });
    })
}

/// `PartitionAndValue`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PartitionAndValue {
    tp: String,
    value: i32,
}

/// `TestingKafkaRecordDeserializationSchema`.
struct TestingKafkaRecordDeserializationSchema;

impl KafkaRecordDeserializationSchema<PartitionAndValue>
    for TestingKafkaRecordDeserializationSchema
{
    fn deserialize(
        &self,
        record: &ConsumerRecord,
        out: &mut dyn Collector<PartitionAndValue>,
    ) -> io::Result<()> {
        out.collect(PartitionAndValue {
            tp: TopicPartition::new(record.topic.clone(), record.partition).to_string(),
            value: i32::from_be_bytes(record.value.as_deref().unwrap().try_into().unwrap()),
        })
    }
}

struct IntegerDeserializer;

impl DeserializationSchema<i32> for IntegerDeserializer {
    fn deserialize(&self, message: Option<&[u8]>) -> io::Result<Option<i32>> {
        Ok(Some(i32::from_be_bytes(
            message.unwrap().try_into().map_err(io::Error::other)?,
        )))
    }
}

fn builder(
    env: &TestEnv,
    topics: &[&str],
    runtime: &TestRuntime,
) -> koral_connector_kafka::source::KafkaSourceBuilder<PartitionAndValue> {
    KafkaSource::<PartitionAndValue>::builder()
        .set_bootstrap_servers(&env.broker.bootstrap_servers())
        .set_topics(topics.iter().map(|t| (*t).to_owned()).collect())
        .set_deserializer(Arc::new(TestingKafkaRecordDeserializationSchema))
        .set_starting_offsets(initializer::earliest())
        .set_bounded(initializer::latest())
        .set_runtime_handle(runtime.handle().clone())
}

fn run(
    source: KafkaSource<PartitionAndValue>,
    runtime: TestRuntime,
) -> Vec<(PartitionAndValue, Option<i64>)> {
    let mut job = Job::start(source, runtime, None);
    job.emit_all();
    let records = job.records_with_timestamps();
    job.close();
    records
}

/// `executeAndVerify`: expected elements from partition P are an integer sequence from P.
fn execute_and_verify(records: &[(PartitionAndValue, Option<i64>)]) {
    let mut result_per_partition: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
    for (record, _) in records {
        result_per_partition
            .entry(&record.tp)
            .or_default()
            .push(record.value);
    }
    for (tp, values) in result_per_partition {
        let first_expected_value: i32 = tp[tp.rfind('-').unwrap() + 1..].parse().unwrap();
        for (i, value) in values.iter().enumerate() {
            assert_eq!(
                *value,
                first_expected_value + i32::try_from(i).unwrap(),
                "The {i}-th value for partition {tp} should be {}",
                first_expected_value + i32::try_from(i).unwrap()
            );
        }
    }
}

fn unique(prefix: &str) -> String {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_timestamp() {
    let env = env();
    let topic = unique("testTimestamp");
    let current_timestamp = 1_700_000_000_000i64;
    env.broker.create_topic(&topic, 1);
    env.produce_to_kafka(&[
        TestRecord {
            topic: topic.clone(),
            partition: 0,
            timestamp: Some(current_timestamp + 1),
            key: "key0".into(),
            value: 0,
        },
        TestRecord {
            topic: topic.clone(),
            partition: 0,
            timestamp: Some(current_timestamp + 2),
            key: "key1".into(),
            value: 1,
        },
        TestRecord {
            topic: topic.clone(),
            partition: 0,
            timestamp: Some(current_timestamp + 3),
            key: "key2".into(),
            value: 2,
        },
    ]);
    let runtime = TestRuntime::new();
    let source = builder(&env, &[&topic], &runtime)
        .set_group_id("testTimestampAndWatermark")
        .build();
    let records = run(source, runtime);
    // Verify that the timestamp is attached to every record.
    let timestamps: Vec<Option<i64>> = records.iter().map(|(_, t)| *t).collect();
    assert_eq!(
        timestamps,
        vec![
            Some(current_timestamp + 1),
            Some(current_timestamp + 2),
            Some(current_timestamp + 3)
        ]
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_basic_read() {
    let env = env();
    let runtime = TestRuntime::new();
    let source = builder(&env, &[TOPIC1, TOPIC2], &runtime)
        .set_group_id("testBasicRead")
        .build();
    let records = run(source, runtime);
    execute_and_verify(&records);
    // every partition of both topics is read from its earliest offset to its end
    let expected: usize = 2
        * (0..NUM_PARTITIONS as i64)
            .map(|p| (NUM_RECORDS_PER_PARTITION - p) as usize)
            .sum::<usize>();
    assert_eq!(records.len(), expected);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_value_only_deserializer() {
    let env = env();
    let runtime = TestRuntime::new();
    let source = KafkaSource::<i32>::builder()
        .set_bootstrap_servers(&env.broker.bootstrap_servers())
        .set_group_id("testValueOnlyDeserializer")
        .set_topics(vec![TOPIC1.to_owned(), TOPIC2.to_owned()])
        .set_deserializer(value_only(Arc::new(IntegerDeserializer)))
        .set_starting_offsets(initializer::earliest())
        .set_bounded(initializer::latest())
        .set_runtime_handle(runtime.handle().clone())
        .build();
    let mut job = Job::start(source, runtime, None);
    job.emit_all();
    let actual_sum: i32 = job.records().iter().sum();
    job.close();
    // Values in a partition start from the partition id and end with NUM_RECORDS_PER_PARTITION - 1;
    // there are two topics.
    let mut expected_sum = 0;
    for partition in 0..NUM_PARTITIONS as i32 {
        for value in partition..NUM_RECORDS_PER_PARTITION as i32 {
            expected_sum += value;
        }
    }
    assert_eq!(actual_sum, expected_sum * 2);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_basic_read_without_group_id() {
    let env = env();
    let runtime = TestRuntime::new();
    let source = builder(&env, &[TOPIC1, TOPIC2], &runtime).build();
    let records = run(source, runtime);
    execute_and_verify(&records);
    assert!(!records.is_empty());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_consuming_empty_topic() {
    let env = env();
    let empty_topic = unique("emptyTopic");
    env.broker.create_topic(&empty_topic, 3);
    let runtime = TestRuntime::new();
    let source = builder(&env, &[&empty_topic], &runtime)
        .set_group_id("empty-topic-test")
        .build();
    assert!(run(source, runtime).is_empty());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_consuming_topic_with_empty_partitions() {
    let env = env();
    let topic = unique("topicWithEmptyPartitions");
    env.create_test_topic(&topic);
    // Only keep records in partition 5
    let partition_with_records = 5;
    let records: Vec<TestRecord> = env
        .get_records_for_topic_without_timestamp(&topic)
        .into_iter()
        .filter(|r| r.partition == partition_with_records)
        .collect();
    env.produce_to_kafka(&records);
    env.broker.delete_records(&format!(
        r#"{{"partitions":[{{"topic":"{topic}","partition":{partition_with_records},"offset":{partition_with_records}}}],"version":1}}"#
    ));
    let runtime = TestRuntime::new();
    let source = builder(&env, &[&topic], &runtime)
        .set_group_id("topic-with-empty-partition-test")
        .build();
    let result = run(source, runtime);
    execute_and_verify(&result);
    assert_eq!(
        result.len(),
        (NUM_RECORDS_PER_PARTITION - i64::from(partition_with_records)) as usize
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_consuming_transactional_message() {
    let env = env();
    let topic = unique("transactionalTopic");
    env.create_test_topic(&topic);
    let producer = env
        .broker
        .producer(&[("transactional.id", &topic), ("enable.idempotence", "true")]);
    producer.init_transactions(Duration::from_secs(30)).unwrap();
    producer.begin_transaction().unwrap();
    for record in env.get_records_for_topic(&topic) {
        let key = record.key.clone();
        let value = record.value.to_be_bytes();
        let mut r = BaseRecord::to(&topic)
            .partition(record.partition)
            .key(key.as_bytes())
            .payload(&value);
        if let Some(timestamp) = record.timestamp {
            r = r.timestamp(timestamp);
        }
        producer.send(r).map_err(|(e, _)| e).unwrap();
    }
    producer.flush(Duration::from_secs(30)).unwrap();
    producer
        .commit_transaction(Duration::from_secs(30))
        .unwrap();
    // After the earliest offsets are set up the records before the partition number are deleted
    // from each partition; the transaction markers follow the records.
    env.setup_earliest_offsets(&topic);
    let runtime = TestRuntime::new();
    let source = builder(&env, &[&topic], &runtime)
        .set_group_id("topic-with-transactional-message-test")
        .build();
    let result = run(source, runtime);
    execute_and_verify(&result);
    assert_eq!(
        result.len(),
        (0..NUM_PARTITIONS as i64)
            .map(|p| (NUM_RECORDS_PER_PARTITION - p) as usize)
            .sum::<usize>()
    );
}

/// Records of an aborted transaction are read by the default (uncommitted) consumer and skipped by
/// a `read_committed` one, and both reach the end of the partition behind the transaction
/// markers.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_aborted_transaction_follows_the_consumers_isolation_level() {
    let env = env();
    for (isolation_level, expected) in [
        (None, vec![0, 1, 2, 10, 11]),
        (Some("read_committed"), vec![0, 1, 2]),
    ] {
        let topic = unique("abortedTopic");
        env.broker.create_topic(&topic, 1);
        let producer = env
            .broker
            .producer(&[("transactional.id", &topic), ("enable.idempotence", "true")]);
        producer.init_transactions(Duration::from_secs(30)).unwrap();
        let send = |values: &[i32]| {
            for value in values {
                let bytes = value.to_be_bytes();
                producer
                    .send(BaseRecord::<(), _>::to(&topic).partition(0).payload(&bytes))
                    .map_err(|(e, _)| e)
                    .unwrap();
            }
            producer.flush(Duration::from_secs(30)).unwrap();
        };
        producer.begin_transaction().unwrap();
        send(&[0, 1, 2]);
        producer
            .commit_transaction(Duration::from_secs(30))
            .unwrap();
        producer.begin_transaction().unwrap();
        send(&[10, 11]);
        producer.abort_transaction(Duration::from_secs(30)).unwrap();
        let runtime = TestRuntime::new();
        let mut source = KafkaSource::<i32>::builder()
            .set_bootstrap_servers(&env.broker.bootstrap_servers())
            .set_group_id("aborted")
            .set_topics(vec![topic.clone()])
            .set_deserializer(value_only(Arc::new(IntegerDeserializer)))
            .set_bounded(initializer::latest())
            .set_runtime_handle(runtime.handle().clone());
        if let Some(level) = isolation_level {
            source = source.set_property("isolation.level", level);
        }
        let mut job = Job::start(source.build(), runtime, None);
        job.emit_all();
        assert_eq!(job.records(), expected, "{isolation_level:?}");
        job.close();
    }
}

/// `testRedundantParallelism`: the reader that no split is assigned to is also signalled that no
/// more splits are coming.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_redundant_parallelism() {
    use koral_connector_api::source::SplitEnumerator;
    use koral_connector_kafka::enumerator::KafkaSourceEnumerator;
    use support::context::MockSplitEnumeratorContext;
    let env = env();
    let parallelism = NUM_PARTITIONS as usize + 1;
    let context = Arc::new(MockSplitEnumeratorContext::<KafkaPartitionSplit>::new(
        parallelism,
    ));
    let mut props = env.standard_props();
    props.set_property("group.id", "testRedundantParallelism");
    props.set_property("partition.discovery.interval.ms", "-1");
    let mut enumerator = KafkaSourceEnumerator::new(
        Arc::from(
            koral_connector_kafka::enumerator::subscriber::get_topic_list_subscriber(vec![
                TOPIC1.to_owned(),
            ]),
        ),
        Arc::from(initializer::earliest()),
        Arc::from(initializer::latest()),
        props,
        context.clone(),
        Boundedness::Bounded,
    )
    .unwrap();
    enumerator.start();
    for reader in 0..parallelism {
        context.register_reader(reader, "location");
        enumerator.add_reader(reader);
    }
    context.run_next_one_time_callable();
    context.run_next_one_time_callable();
    let mut signalled = context.get_no_more_splits_signals();
    signalled.sort_unstable();
    signalled.dedup();
    assert_eq!(signalled, (0..parallelism).collect::<Vec<_>>());
    let assigned: usize = context
        .get_splits_assignment_sequence()
        .iter()
        .flat_map(|assignment| assignment.values())
        .map(Vec::len)
        .sum();
    assert_eq!(assigned, NUM_PARTITIONS as usize);
    let _ =
        SourceSplit::split_id(&KafkaPartitionSplit::new(TopicPartition::new("t", 0), 0).unwrap());
    let _ = enumerator.close();
}
