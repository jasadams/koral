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
// Modified for Koral from flink-connector-kafka src/test/.../testutils/KafkaSourceTestEnv.java
// at v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `KafkaSourceTestEnv`: the broker, its topics and the records the Kafka source tests share.
#![allow(dead_code)]

use super::broker::Broker;
use koral_connector_kafka::admin::RdKafkaAdmin;
use koral_connector_kafka::types::{OffsetAndMetadata, Properties, TopicPartition};
use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

pub const GROUP_ID: &str = "KafkaSourceTestEnv";
pub const NUM_PARTITIONS: u32 = 10;
pub const NUM_RECORDS_PER_PARTITION: i64 = 10;

/// A producer record with the test env's `String` key and `Integer` value.
#[derive(Clone, Debug)]
pub struct TestRecord {
    pub topic: String,
    pub partition: i32,
    pub timestamp: Option<i64>,
    pub key: String,
    pub value: i32,
}

/// The broker and the helpers of `KafkaSourceTestEnv`.
pub struct TestEnv {
    pub broker: Broker,
}

impl TestEnv {
    pub fn new() -> Self {
        Self {
            broker: Broker::start(),
        }
    }

    /// The properties of the shared broker, `standardProps`.
    pub fn standard_props(&self) -> Properties {
        let mut props = Properties::new();
        props.set_property("bootstrap.servers", self.broker.bootstrap_servers());
        props
    }

    /// `getAdminClient`.
    pub fn get_admin_client(&self) -> RdKafkaAdmin {
        let mut props = self.standard_props();
        props.set_property("group.id", GROUP_ID);
        RdKafkaAdmin::create(&props).expect("create the admin client")
    }

    pub fn consumer(&self) -> BaseConsumer {
        self.consumer_for_group(GROUP_ID)
    }

    pub fn consumer_for_group(&self, group_id: &str) -> BaseConsumer {
        ClientConfig::new()
            .set("bootstrap.servers", self.broker.bootstrap_servers())
            .set("group.id", group_id)
            .set("enable.auto.commit", "false")
            .create()
            .expect("create the test consumer")
    }

    // ------------------- topic information helpers -------------------

    pub fn get_partitions_for_topics(&self, topics: &[&str]) -> Vec<TopicPartition> {
        topics
            .iter()
            .flat_map(|topic| self.get_partitions_for_topic(topic))
            .collect()
    }

    pub fn get_partitions_for_topic(&self, topic: &str) -> Vec<TopicPartition> {
        let consumer = self.consumer();
        let metadata = consumer
            .fetch_metadata(Some(topic), Duration::from_secs(30))
            .expect("fetch the topic metadata");
        let mut partitions: Vec<TopicPartition> = metadata
            .topics()
            .iter()
            .filter(|t| t.name() == topic)
            .flat_map(|t| {
                t.partitions()
                    .iter()
                    .map(|p| TopicPartition::new(topic, p.id()))
            })
            .collect();
        partitions.sort();
        partitions
    }

    pub fn get_earliest_offset(tp: &TopicPartition) -> i64 {
        i64::from(tp.partition())
    }

    pub fn get_committed_offsets(
        partitions: &[TopicPartition],
    ) -> HashMap<TopicPartition, OffsetAndMetadata> {
        partitions
            .iter()
            .map(|tp| {
                (
                    tp.clone(),
                    OffsetAndMetadata::new(i64::from(tp.partition()) + 2),
                )
            })
            .collect()
    }

    pub fn get_records_for_partition(tp: &TopicPartition) -> Vec<TestRecord> {
        (0..NUM_RECORDS_PER_PARTITION)
            .map(|i| TestRecord {
                topic: tp.topic().to_owned(),
                partition: tp.partition(),
                // librdkafka reads a producer timestamp of 0 as "use the current time", so
                // the record Flink gives timestamp 0 gets 1 here
                timestamp: Some((i * 1000).max(1)),
                key: tp.to_string(),
                value: i32::try_from(i).unwrap(),
            })
            .collect()
    }

    pub fn get_records_for_partition_without_timestamp(tp: &TopicPartition) -> Vec<TestRecord> {
        (0..NUM_RECORDS_PER_PARTITION)
            .map(|i| TestRecord {
                topic: tp.topic().to_owned(),
                partition: tp.partition(),
                timestamp: None,
                key: tp.to_string(),
                value: i32::try_from(i).unwrap(),
            })
            .collect()
    }

    pub fn get_records_for_topic(&self, topic: &str) -> Vec<TestRecord> {
        self.get_partitions_for_topic(topic)
            .iter()
            .flat_map(Self::get_records_for_partition)
            .collect()
    }

    pub fn get_records_for_topic_without_timestamp(&self, topic: &str) -> Vec<TestRecord> {
        self.get_partitions_for_topic(topic)
            .iter()
            .flat_map(Self::get_records_for_partition_without_timestamp)
            .collect()
    }

    // --------------- topic manipulation helpers ---------------

    pub fn create_test_topic(&self, topic: &str) {
        self.broker.create_topic(topic, NUM_PARTITIONS);
    }

    /// `setupEarliestOffsets`: deletes records to move the start of every partition.
    pub fn setup_earliest_offsets(&self, topic: &str) {
        let partitions = self.get_partitions_for_topic(topic);
        let entries: Vec<String> = partitions
            .iter()
            .map(|tp| {
                format!(
                    r#"{{"topic":"{}","partition":{},"offset":{}}}"#,
                    tp.topic(),
                    tp.partition(),
                    Self::get_earliest_offset(tp)
                )
            })
            .collect();
        self.broker.delete_records(&format!(
            r#"{{"partitions":[{}],"version":1}}"#,
            entries.join(",")
        ));
    }

    /// `setupCommittedOffsets`: commits `partition + 2` for every partition of the topic under
    /// the env's group and checks that the broker reports them.
    pub fn setup_committed_offsets(&self, topic: &str) {
        let partitions = self.get_partitions_for_topic(topic);
        let committed = Self::get_committed_offsets(&partitions);
        let consumer = self.consumer();
        let mut tpl = TopicPartitionList::new();
        for (tp, offset) in &committed {
            tpl.add_partition_offset(tp.topic(), tp.partition(), Offset::Offset(offset.offset()))
                .unwrap();
        }
        consumer
            .commit(&tpl, CommitMode::Sync)
            .expect("commit the offsets");
        let mut query = TopicPartitionList::new();
        for tp in committed.keys() {
            query.add_partition(tp.topic(), tp.partition());
        }
        let verify = consumer
            .committed_offsets(query, Duration::from_secs(30))
            .unwrap();
        for element in verify.elements() {
            let tp = TopicPartition::new(element.topic(), element.partition());
            assert_eq!(
                element.offset(),
                Offset::Offset(committed[&tp].offset()),
                "The offsets are not committed"
            );
        }
    }

    pub fn produce_to_kafka(&self, records: &[TestRecord]) {
        let producer = self.broker.producer(&[]);
        for record in records {
            let key = record.key.as_bytes();
            let value = record.value.to_be_bytes();
            self.broker.produce_unflushed(
                &producer,
                &record.topic,
                record.partition,
                record.timestamp,
                Some(key),
                &value,
            );
        }
        self.broker.flush(&producer);
    }

    /// `setupTopic`.
    pub fn setup_topic(
        &self,
        topic: &str,
        setup_earliest_offsets: bool,
        setup_committed_offsets: bool,
        generate: fn(&TestEnv, &str) -> Vec<TestRecord>,
    ) {
        self.create_test_topic(topic);
        self.produce_to_kafka(&generate(self, topic));
        if setup_earliest_offsets {
            self.setup_earliest_offsets(topic);
        }
        if setup_committed_offsets {
            self.setup_committed_offsets(topic);
        }
    }
}

/// A broker shared by the tests of one file while any of them runs, as a JUnit class shares its
/// embedded broker; the container is removed when the last test finishes.
pub struct SharedEnv {
    slot: Mutex<Weak<TestEnv>>,
}

impl SharedEnv {
    pub const fn new() -> Self {
        Self {
            slot: Mutex::new(Weak::new()),
        }
    }

    pub fn acquire(&self, setup: impl FnOnce(&TestEnv)) -> Arc<TestEnv> {
        let mut slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(env) = slot.upgrade() {
            return env;
        }
        let env = TestEnv::new();
        setup(&env);
        let env = Arc::new(env);
        *slot = Arc::downgrade(&env);
        env
    }
}

/// `Math.abs(tp.hashCode()) % numSubtasks`, with `TopicPartition.hashCode` as Kafka defines it.
pub fn owner_of(tp: &TopicPartition, num_subtasks: i32) -> i32 {
    let hash = 31i32
        .wrapping_mul(31i32.wrapping_add(tp.partition()))
        .wrapping_add(koral_connector_kafka::types::java_string_hash_code(
            tp.topic(),
        ));
    hash.wrapping_abs() % num_subtasks
}

impl TestEnv {
    /// `getSplitsByOwners`.
    pub fn get_splits_by_owners(
        &self,
        topics: &[&str],
        num_subtasks: i32,
    ) -> HashMap<i32, HashMap<String, koral_connector_kafka::split::KafkaPartitionSplit>> {
        use koral_connector_kafka::split::KafkaPartitionSplit;
        let mut splits_by_owners: HashMap<i32, HashMap<String, KafkaPartitionSplit>> =
            HashMap::new();
        for topic in topics {
            for tp in self.get_partitions_for_topic(topic) {
                let owner_reader = owner_of(&tp, num_subtasks);
                let split = KafkaPartitionSplit::with_stopping_offset(
                    tp.clone(),
                    Self::get_earliest_offset(&tp),
                    NUM_RECORDS_PER_PARTITION,
                )
                .unwrap();
                splits_by_owners
                    .entry(owner_reader)
                    .or_default()
                    .insert(KafkaPartitionSplit::to_split_id(&tp), split);
            }
        }
        splits_by_owners
    }

    pub fn get_earliest_offsets(partitions: &[TopicPartition]) -> HashMap<TopicPartition, i64> {
        partitions
            .iter()
            .map(|tp| (tp.clone(), Self::get_earliest_offset(tp)))
            .collect()
    }
}
