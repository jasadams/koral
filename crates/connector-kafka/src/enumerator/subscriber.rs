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
// Modified for Koral from source/enumerator/subscriber/{KafkaSubscriber,TopicListSubscriber,PartitionSetSubscriber}.java and util/AdminUtils.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The subscribers: how the enumerator finds the partitions to read.

use crate::admin::{Admin, RuntimeError, TopicDescription};
use crate::types::TopicPartition;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;

/// Flink `KafkaSubscriber`.
pub trait KafkaSubscriber: Send + Sync {
    /// The set of partitions subscribed, as they exist on the brokers now.
    ///
    /// Flink throws a `RuntimeException` on a client failure or a missing partition; the
    /// enumerator calls this inside `callAsync`, so it is an `io::Error`.
    fn get_subscribed_topic_partitions(
        &self,
        admin_client: &dyn Admin,
    ) -> io::Result<HashSet<TopicPartition>>;

    /// `getClass().getSimpleName()`, which the builder puts in its "already set" message.
    fn simple_name(&self) -> &'static str;
}

/// `KafkaSubscriber.getTopicListSubscriber(topics)`.
pub fn get_topic_list_subscriber(topics: Vec<String>) -> Box<dyn KafkaSubscriber> {
    Box::new(TopicListSubscriber { topics })
}

/// `KafkaSubscriber.getPartitionSetSubscriber(partitions)`.
pub fn get_partition_set_subscriber(
    partitions: HashSet<TopicPartition>,
) -> Box<dyn KafkaSubscriber> {
    Box::new(PartitionSetSubscriber {
        subscribed_partitions: partitions,
    })
}

/// `AdminUtils.getTopicMetadata(admin, topicNames)`.
pub fn get_topic_metadata(
    admin: &dyn Admin,
    topic_names: &[String],
) -> Result<BTreeMap<String, TopicDescription>, RuntimeError> {
    admin.describe_topics(topic_names).map_err(|error| {
        let names: BTreeSet<&str> = topic_names.iter().map(String::as_str).collect();
        RuntimeError::with_cause(
            format!(
                "Failed to get metadata for topics [{}].",
                names.into_iter().collect::<Vec<_>>().join(", ")
            ),
            error,
        )
    })
}

struct TopicListSubscriber {
    topics: Vec<String>,
}

impl KafkaSubscriber for TopicListSubscriber {
    fn get_subscribed_topic_partitions(
        &self,
        admin_client: &dyn Admin,
    ) -> io::Result<HashSet<TopicPartition>> {
        let distinct: BTreeSet<String> = self.topics.iter().cloned().collect();
        let distinct: Vec<String> = distinct.into_iter().collect();
        let topic_metadata =
            get_topic_metadata(admin_client, &distinct).map_err(io::Error::other)?;
        let mut subscribed_partitions = HashSet::new();
        for topic in topic_metadata.values() {
            for partition in topic.partitions() {
                subscribed_partitions.insert(TopicPartition::new(topic.name(), *partition));
            }
        }
        Ok(subscribed_partitions)
    }

    fn simple_name(&self) -> &'static str {
        "TopicListSubscriber"
    }
}

struct PartitionSetSubscriber {
    subscribed_partitions: HashSet<TopicPartition>,
}

impl KafkaSubscriber for PartitionSetSubscriber {
    fn get_subscribed_topic_partitions(
        &self,
        admin_client: &dyn Admin,
    ) -> io::Result<HashSet<TopicPartition>> {
        let topic_names: BTreeSet<String> = self
            .subscribed_partitions
            .iter()
            .map(|tp| tp.topic().to_owned())
            .collect();
        let topic_names: Vec<String> = topic_names.into_iter().collect();
        let topic_metadata =
            get_topic_metadata(admin_client, &topic_names).map_err(io::Error::other)?;
        let mut existing_subscribed_partitions = HashSet::new();
        for subscribed_partition in &self.subscribed_partitions {
            let exists = topic_metadata
                .get(subscribed_partition.topic())
                .is_some_and(|topic| partition_exists_in_topic(subscribed_partition, topic));
            if exists {
                existing_subscribed_partitions.insert(subscribed_partition.clone());
            } else {
                return Err(io::Error::other(RuntimeError::new(format!(
                    "Partition '{subscribed_partition}' does not exist on Kafka brokers"
                ))));
            }
        }
        Ok(existing_subscribed_partitions)
    }

    fn simple_name(&self) -> &'static str {
        "PartitionSetSubscriber"
    }
}

fn partition_exists_in_topic(partition: &TopicPartition, topic: &TopicDescription) -> bool {
    // Flink compares the partition count with the id, so partition ids are taken to be
    // 0..count.
    i64::try_from(topic.partitions().len())
        .is_ok_and(|count| count > i64::from(partition.partition()))
}
