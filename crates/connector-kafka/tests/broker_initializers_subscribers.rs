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
// Ported from flink-connector-kafka src/test/.../source/enumerator/initializer/OffsetsInitializerTest.java
// and enumerator/subscriber/KafkaSubscriberTest.java at v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The offsets initializers and the subscribers against a real broker.
//!
//! `KafkaSubscriberTest`'s topic-pattern case and the dataset identifier assertions are not
//! ported: the pattern subscriber needs a regular-expression engine and lineage has no
//! counterpart. The broker is a container; run these tests with the script in
//! `tests/broker-tests`.

mod support;

use koral_connector_kafka::admin::{Admin, ClientErrorKind, any_cause_is};
use koral_connector_kafka::enumerator::PartitionOffsetsRetrieverImpl;
use koral_connector_kafka::enumerator::initializer::{self, PartitionOffsetsRetriever};
use koral_connector_kafka::enumerator::subscriber;
use koral_connector_kafka::split::COMMITTED_OFFSET;
use koral_connector_kafka::split::EARLIEST_OFFSET;
use koral_connector_kafka::types::{OffsetResetStrategy, TopicPartition};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use support::test_env::{GROUP_ID, NUM_RECORDS_PER_PARTITION, SharedEnv, TestEnv};

static ENV: SharedEnv = SharedEnv::new();

const TOPIC: &str = "topic";
const TOPIC2: &str = "topic2";
const EMPTY_TOPIC3: &str = "topic3";
const TOPIC1_SUB: &str = "topic1";
const PATTERN_TOPIC: &str = "pattern-topic";

fn env() -> Arc<TestEnv> {
    ENV.acquire(|env| {
        env.setup_topic(TOPIC, true, true, |env, topic| {
            env.get_records_for_topic(topic)
        });
        env.setup_topic(TOPIC2, false, false, |env, topic| {
            env.get_records_for_topic(topic)
        });
        env.create_test_topic(EMPTY_TOPIC3);
        env.create_test_topic(TOPIC1_SUB);
        env.create_test_topic(PATTERN_TOPIC);
    })
}

fn retriever(env: &TestEnv) -> PartitionOffsetsRetrieverImpl {
    let admin: Arc<dyn Admin> = Arc::new(env.get_admin_client());
    PartitionOffsetsRetrieverImpl::new(admin, Some(GROUP_ID.to_owned()))
}

// ------------------------------------------------------------------ OffsetsInitializerTest

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_earliest_offsets_initializer() {
    let env = env();
    let retriever = retriever(&env);
    let initializer = initializer::earliest();
    let partitions = env.get_partitions_for_topic(TOPIC);
    let offsets = initializer
        .get_partition_offsets(&partitions, &retriever)
        .unwrap();
    assert_eq!(offsets.len(), partitions.len());
    for tp in &partitions {
        assert!(offsets.contains_key(tp));
    }
    for offset in offsets.values() {
        assert_eq!(*offset, EARLIEST_OFFSET);
    }
    assert_eq!(
        initializer.get_auto_offset_reset_strategy(),
        OffsetResetStrategy::Earliest
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_latest_offsets_initializer() {
    let env = env();
    let retriever = retriever(&env);
    let initializer = initializer::latest();
    let partitions = env.get_partitions_for_topic(TOPIC);
    let offsets = initializer
        .get_partition_offsets(&partitions, &retriever)
        .unwrap();
    assert_eq!(offsets.len(), partitions.len());
    for tp in &partitions {
        assert!(offsets.contains_key(tp));
    }
    for offset in offsets.values() {
        assert_eq!(*offset, NUM_RECORDS_PER_PARTITION);
    }
    assert_eq!(
        initializer.get_auto_offset_reset_strategy(),
        OffsetResetStrategy::Latest
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_committed_group_offsets_initializer() {
    let env = env();
    let retriever = retriever(&env);
    let initializer = initializer::committed_offsets();
    let partitions = env.get_partitions_for_topic(TOPIC);
    let offsets = initializer
        .get_partition_offsets(&partitions, &retriever)
        .unwrap();
    assert_eq!(offsets.len(), partitions.len());
    for offset in offsets.values() {
        assert_eq!(*offset, COMMITTED_OFFSET);
    }
    assert_eq!(
        initializer.get_auto_offset_reset_strategy(),
        OffsetResetStrategy::None
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_timestamp_offsets_initializer() {
    let env = env();
    let retriever = retriever(&env);
    let initializer = initializer::timestamp(2001);
    let partitions = env.get_partitions_for_topic(TOPIC);
    let offsets = initializer
        .get_partition_offsets(&partitions, &retriever)
        .unwrap();
    for (tp, offset) in &offsets {
        let expected_offset = if tp.partition() > 2 {
            i64::from(tp.partition())
        } else {
            3
        };
        assert_eq!(*offset, expected_offset, "{tp}");
    }
    assert_eq!(
        initializer.get_auto_offset_reset_strategy(),
        OffsetResetStrategy::Latest
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_timestamp_offsets_initializer_for_empty_partitions() {
    let env = env();
    let retriever = retriever(&env);
    let initializer = initializer::timestamp(2001);
    let partitions = env.get_partitions_for_topic(EMPTY_TOPIC3);
    let expected_offsets: HashMap<TopicPartition, i64> =
        partitions.iter().map(|tp| (tp.clone(), 0)).collect();
    // offsets are equal to 0 since the timestamp is out of range.
    assert_eq!(
        initializer
            .get_partition_offsets(&partitions, &retriever)
            .unwrap(),
        expected_offsets
    );
    assert_eq!(
        initializer.get_auto_offset_reset_strategy(),
        OffsetResetStrategy::Latest
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_specific_offsets_initializer() {
    let env = env();
    let retriever = retriever(&env);
    let mut partitions = env.get_partitions_for_topic(TOPIC);
    let committed_offsets = TestEnv::get_committed_offsets(&partitions);
    let mut specified_offsets: HashMap<TopicPartition, i64> = partitions
        .iter()
        .map(|tp| (tp.clone(), i64::from(tp.partition())))
        .collect();
    // Remove the specified offsets for partition 0.
    let partition_set_to_committed = TopicPartition::new(TOPIC, 0);
    specified_offsets.remove(&partition_set_to_committed);
    let initializer = initializer::offsets(specified_offsets.clone());
    assert_eq!(
        initializer.get_auto_offset_reset_strategy(),
        OffsetResetStrategy::Earliest
    );
    // The partition without committed offset should fallback to offset reset strategy.
    let partition_set_to_earliest = TopicPartition::new(TOPIC2, 0);
    partitions.push(partition_set_to_earliest.clone());
    let offsets = initializer
        .get_partition_offsets(&partitions, &retriever)
        .unwrap();
    for tp in &partitions {
        let offset = offsets[tp];
        let expected_offset = if *tp == partition_set_to_committed {
            committed_offsets[tp].offset()
        } else if *tp == partition_set_to_earliest {
            0
        } else {
            specified_offsets[tp]
        };
        assert_eq!(offset, expected_offset, "{tp} has incorrect offset.");
    }
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_specified_offsets_initializer_without_offset_reset_strategy() {
    let env = env();
    let retriever = retriever(&env);
    let initializer = initializer::offsets_with(HashMap::new(), OffsetResetStrategy::None);
    let error = initializer
        .get_partition_offsets(&env.get_partitions_for_topic(TOPIC), &retriever)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("Cannot find initial offsets for partitions: [")
    );
}

// ------------------------------------------------------------------- KafkaSubscriberTest

fn partition_set(partitions: Vec<TopicPartition>) -> HashSet<TopicPartition> {
    partitions.into_iter().collect()
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_topic_list_subscriber() {
    let env = env();
    let admin = env.get_admin_client();
    let topics = [TOPIC1_SUB, PATTERN_TOPIC];
    let subscriber =
        subscriber::get_topic_list_subscriber(topics.iter().map(|t| (*t).to_owned()).collect());
    let subscribed_partitions = subscriber.get_subscribed_topic_partitions(&admin).unwrap();
    assert_eq!(
        subscribed_partitions,
        partition_set(env.get_partitions_for_topics(&topics))
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_non_existing_topic() {
    let env = env();
    let admin = env.get_admin_client();
    let non_existing_topic = TopicPartition::new("removed", 0);
    let subscriber =
        subscriber::get_topic_list_subscriber(vec![non_existing_topic.topic().to_owned()]);
    let error = subscriber
        .get_subscribed_topic_partitions(&admin)
        .unwrap_err();
    // isInstanceOf(RuntimeException) and a cause UnknownTopicOrPartitionException
    assert!(
        any_cause_is(&error, ClientErrorKind::UnknownTopicOrPartition) || {
            let inner = error
                .get_ref()
                .expect("the error carries the runtime exception");
            any_cause_is(inner, ClientErrorKind::UnknownTopicOrPartition)
        },
        "{error:?}"
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_partition_set_subscriber() {
    let env = env();
    let admin = env.get_admin_client();
    let topics = [TOPIC1_SUB, PATTERN_TOPIC];
    let mut partitions = partition_set(env.get_partitions_for_topics(&topics));
    partitions.remove(&TopicPartition::new(TOPIC1_SUB, 1));
    let subscriber = subscriber::get_partition_set_subscriber(partitions.clone());
    let subscribed_partitions = subscriber.get_subscribed_topic_partitions(&admin).unwrap();
    assert_eq!(subscribed_partitions, partitions);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_non_existing_partition() {
    let env = env();
    let admin = env.get_admin_client();
    let non_existing_partition = TopicPartition::new(TOPIC1_SUB, i32::MAX);
    let subscriber =
        subscriber::get_partition_set_subscriber([non_existing_partition.clone()].into());
    let error = subscriber
        .get_subscribed_topic_partitions(&admin)
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("Partition '{non_existing_partition}' does not exist on Kafka brokers")
    );
}

// ------------------------------------------------------------ against the JDK admin client

/// The offsets `OffsetSpec.earliest()`, `latest()` and `forTimestamp(ts)` give while a transaction
/// is open and after another was aborted, as the `kafka-clients` admin client of the broker's own
/// `kafka-get-offsets` tool reports them: the end is the high watermark, not the last stable
/// offset, and a timestamp finds the first record at or after it.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn the_offsets_match_the_jdk_admin_client_with_open_and_aborted_transactions() {
    use rdkafka::producer::{BaseRecord, Producer};
    use std::time::Duration;
    let env = env();
    let topic = "offsets-against-the-jdk-admin";
    env.broker.create_topic(topic, 1);
    let producer = env.broker.producer(&[
        ("transactional.id", "offsets-against-the-jdk-admin"),
        ("enable.idempotence", "true"),
    ]);
    producer.init_transactions(Duration::from_secs(30)).unwrap();
    let send = |timestamp: i64, text: &str| {
        producer
            .send(
                BaseRecord::<(), _>::to(topic)
                    .partition(0)
                    .timestamp(timestamp)
                    .payload(text),
            )
            .map_err(|(e, _)| e)
            .unwrap();
        producer.flush(Duration::from_secs(30)).unwrap();
    };
    producer.begin_transaction().unwrap();
    send(1000, "a");
    send(2000, "b");
    producer
        .commit_transaction(Duration::from_secs(30))
        .unwrap();
    producer.begin_transaction().unwrap();
    send(3000, "aborted");
    producer.abort_transaction(Duration::from_secs(30)).unwrap();
    producer.begin_transaction().unwrap();
    send(4000, "open");
    // the transaction stays open: the last stable offset is behind the high watermark

    let tp = TopicPartition::new(topic, 0);
    let retriever = retriever(&env);
    let from_tool = |time: &str| -> i64 {
        let output = env.broker.get_offsets_tool(topic, time);
        output.trim().rsplit(':').next().unwrap().parse().unwrap()
    };
    let end = retriever.end_offsets(std::slice::from_ref(&tp)).unwrap()[&tp];
    assert_eq!(end, from_tool("-1"), "latest");
    let beginning = retriever
        .beginning_offsets(std::slice::from_ref(&tp))
        .unwrap()[&tp];
    assert_eq!(beginning, from_tool("-2"), "earliest");
    // Timestamp lookups are compared on a topic without transactions: the markers of a
    // transaction carry the broker's wall-clock time, which makes the log's timestamps
    // non-monotonic and the answer of the broker's time index depend on timing.
    let plain = "offsets-against-the-jdk-admin-plain";
    env.broker.create_topic(plain, 1);
    let plain_producer = env.broker.producer(&[]);
    // recent timestamps, one second apart: the broker treats very old ones as expired data
    let base = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        - 60_000;
    for (index, text) in ["a", "b", "c", "d"].into_iter().enumerate() {
        plain_producer
            .send(
                BaseRecord::<(), _>::to(plain)
                    .partition(0)
                    .timestamp(base + 1000 * (index as i64 + 1))
                    .payload(text),
            )
            .map_err(|(e, _)| e)
            .unwrap();
        plain_producer.flush(Duration::from_secs(30)).unwrap();
    }
    let plain_tp = TopicPartition::new(plain, 0);
    for offset in [
        -1000i64, 1000, 1500, 2000, 2500, 3000, 3500, 4000, 4001, 9999,
    ] {
        let timestamp = base + offset;
        let found = retriever
            .offsets_for_times(&[(plain_tp.clone(), timestamp)].into())
            .unwrap()
            .get(&plain_tp)
            .map(|found| found.offset());
        // the tool prints no offset when no record is at or after the timestamp
        let output = env.broker.get_offsets_tool(plain, &timestamp.to_string());
        let from_java: i64 = output
            .trim()
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap_or(-1);
        assert_eq!(
            found.unwrap_or(-1).max(-1),
            from_java.max(-1),
            "timestamp {timestamp}: the tool printed {output:?}"
        );
    }
    producer.abort_transaction(Duration::from_secs(30)).unwrap();
}
