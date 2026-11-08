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
// Modified for Koral from the kafka-clients Admin operations the connector calls (util/AdminUtils.java, source/enumerator/KafkaSourceEnumerator.PartitionOffsetsRetrieverImpl); the librdkafka binding implements them
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The Kafka admin operations the source uses, and their `rdkafka` implementation.
//!
//! Flink passes a `kafka-clients` `AdminClient` to the subscribers and builds the offsets
//! retriever on top of it. [`Admin`] is the narrow part of that interface the source calls:
//! describing topics, listing a group's committed offsets and listing partition offsets by
//! [`OffsetSpec`]. [`RdKafkaAdmin`] implements it with a `librdkafka` client.

use crate::client_config::to_client_config;
use crate::retry::{API_TIMEOUT, retrying};
use crate::types::{OffsetAndMetadata, Properties, TopicPartition};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// The timeout of one query, and of the retries of a retriable failure.
const ADMIN_TIMEOUT: Duration = API_TIMEOUT;

/// The classes of Kafka client failure the connector's own code or tests look for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientErrorKind {
    /// `UnknownTopicOrPartitionException`.
    UnknownTopicOrPartition,
    /// Any other client or broker failure.
    Other,
}

/// A failure reported by the Kafka client.
#[derive(Clone, Debug)]
pub struct ClientError {
    kind: ClientErrorKind,
    message: String,
}

impl ClientError {
    pub fn new(kind: ClientErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn kind(&self) -> ClientErrorKind {
        self.kind
    }
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ClientError {}

/// A `RuntimeException` with a message and an optional cause, as Flink's utilities throw.
#[derive(Debug)]
pub struct RuntimeError {
    message: String,
    cause: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl RuntimeError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            cause: None,
        }
    }

    pub fn with_cause(
        message: impl Into<String>,
        cause: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            message: message.into(),
            cause: Some(Box::new(cause)),
        }
    }
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RuntimeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause.as_deref().map(|cause| cause as _)
    }
}

/// `true` when `error` or one of its causes is a [`ClientError`] of `kind`
/// (AssertJ's `anyCauseMatches`).
pub fn any_cause_is(error: &(dyn std::error::Error + 'static), kind: ClientErrorKind) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(candidate) = current {
        if candidate
            .downcast_ref::<ClientError>()
            .is_some_and(|client| client.kind() == kind)
        {
            return true;
        }
        current = candidate.source();
    }
    false
}

/// `TopicDescription`: the name and the partitions of a topic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicDescription {
    name: String,
    partitions: Vec<i32>,
}

impl TopicDescription {
    pub fn new(name: impl Into<String>, partitions: Vec<i32>) -> Self {
        Self {
            name: name.into(),
            partitions,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The partition ids, ascending.
    pub fn partitions(&self) -> &[i32] {
        &self.partitions
    }
}

/// `OffsetSpec`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OffsetSpec {
    Earliest,
    Latest,
    ForTimestamp(i64),
}

/// `ListOffsetsResult.ListOffsetsResultInfo`: the offset found, the timestamp of the record at
/// it when the client reports one, and the leader epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListOffsetsResultInfo {
    pub offset: i64,
    pub timestamp: i64,
    pub leader_epoch: Option<i32>,
}

/// The part of `org.apache.kafka.clients.admin.Admin` the source calls.
pub trait Admin: Send + Sync {
    /// `describeTopics(topics).allTopicNames().get()`: fails as a whole, with an
    /// [`UnknownTopicOrPartition`](ClientErrorKind::UnknownTopicOrPartition) error when a topic
    /// does not exist.
    fn describe_topics(
        &self,
        topics: &[String],
    ) -> Result<BTreeMap<String, TopicDescription>, ClientError>;

    /// `listConsumerGroupOffsets({groupId: topicPartitions(partitions)}).partitionsToOffsetAndMetadata().get()`:
    /// a partition without a committed offset maps to `None`.
    fn list_consumer_group_offsets(
        &self,
        group_id: Option<&str>,
        partitions: &[TopicPartition],
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, ClientError>;

    /// `listOffsets(specs).all().get()`.
    fn list_offsets(
        &self,
        specs: &HashMap<TopicPartition, OffsetSpec>,
    ) -> Result<HashMap<TopicPartition, ListOffsetsResultInfo>, ClientError>;

    /// `close()`.
    fn close(&self) {}
}

/// `AdminClient.listOffsets` always reads uncommitted offsets (`ListOffsetsOptions` defaults to
/// `READ_UNCOMMITTED`), whatever `isolation.level` the source's consumers are given; `librdkafka`
/// derives the watermark and timestamp lookups from the client's own `isolation.level`.
fn admin_client_config(properties: &Properties) -> rdkafka::ClientConfig {
    let mut config = to_client_config(properties);
    config.set("isolation.level", "read_uncommitted");
    config
}

fn client_error(context: &str, error: &KafkaError) -> ClientError {
    let unknown = matches!(
        error.rdkafka_error_code(),
        Some(RDKafkaErrorCode::UnknownTopicOrPartition | RDKafkaErrorCode::UnknownTopic)
    );
    ClientError::new(
        if unknown {
            ClientErrorKind::UnknownTopicOrPartition
        } else {
            ClientErrorKind::Other
        },
        format!("{context}: {error}"),
    )
}

/// The number of [`RdKafkaAdmin`] clients that were created and not yet closed
/// (`@VisibleForTesting`).
static LIVE_ADMIN_CLIENTS: AtomicUsize = AtomicUsize::new(0);

/// The number of admin clients that are open across the process.
#[doc(hidden)]
pub fn live_admin_clients() -> usize {
    LIVE_ADMIN_CLIENTS.load(Ordering::SeqCst)
}

/// [`Admin`] over a `librdkafka` client.
///
/// `kafka-clients`' `AdminClient` has no `librdkafka` counterpart for describing topics,
/// listing offsets or listing a group's offsets. The metadata, watermark, timestamp-lookup
/// and committed-offset calls of a consumer-type client that never subscribes or assigns
/// answer the same broker requests.
pub struct RdKafkaAdmin {
    /// `None` once the admin client was closed.
    client: Mutex<Option<Arc<BaseConsumer>>>,
    properties: Properties,
    /// One client per consumer group whose offsets were asked for: `librdkafka` reads committed
    /// offsets of the client's own `group.id`, `listConsumerGroupOffsets` takes the group.
    group_clients: Mutex<HashMap<String, Arc<BaseConsumer>>>,
}

impl RdKafkaAdmin {
    /// Creates the client from the source properties, as `AdminClient.create(props)`.
    pub fn create(properties: &Properties) -> Result<Self, ClientError> {
        let client = admin_client_config(properties)
            .create::<BaseConsumer>()
            .map_err(|error| client_error("Failed to create the Kafka admin client", &error))?;
        LIVE_ADMIN_CLIENTS.fetch_add(1, Ordering::SeqCst);
        Ok(Self {
            client: Mutex::new(Some(Arc::new(client))),
            properties: properties.clone(),
            group_clients: Mutex::new(HashMap::new()),
        })
    }

    fn client(&self) -> Result<Arc<BaseConsumer>, ClientError> {
        self.client
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| ClientError::new(ClientErrorKind::Other, "The admin client is closed"))
    }

    fn client_for_group(&self, group_id: &str) -> Result<Arc<BaseConsumer>, ClientError> {
        // a closed admin client does not open new clients
        self.client()?;
        let mut clients = self
            .group_clients
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(client) = clients.get(group_id) {
            return Ok(Arc::clone(client));
        }
        let mut properties = self.properties.clone();
        properties.set_property("group.id", group_id);
        let client: Arc<BaseConsumer> =
            Arc::new(admin_client_config(&properties).create().map_err(|error| {
                client_error("Failed to create the Kafka admin client", &error)
            })?);
        clients.insert(group_id.to_owned(), Arc::clone(&client));
        Ok(client)
    }
}

impl Admin for RdKafkaAdmin {
    fn describe_topics(
        &self,
        topics: &[String],
    ) -> Result<BTreeMap<String, TopicDescription>, ClientError> {
        let mut descriptions = BTreeMap::new();
        let client = self.client()?;
        for topic in topics {
            let metadata = retrying(ADMIN_TIMEOUT, || {
                client.fetch_metadata(Some(topic), Duration::from_secs(10))
            })
            .map_err(|error| client_error("Failed to describe the topic", &error))?;
            let found = metadata
                .topics()
                .iter()
                .find(|candidate| candidate.name() == topic)
                .ok_or_else(|| {
                    ClientError::new(
                        ClientErrorKind::UnknownTopicOrPartition,
                        "This server does not host this topic-partition.",
                    )
                })?;
            if let Some(code) = found.error() {
                let unknown = matches!(
                    RDKafkaErrorCode::from(code),
                    RDKafkaErrorCode::UnknownTopicOrPartition | RDKafkaErrorCode::UnknownTopic
                );
                return Err(ClientError::new(
                    if unknown {
                        ClientErrorKind::UnknownTopicOrPartition
                    } else {
                        ClientErrorKind::Other
                    },
                    format!(
                        "Failed to describe the topic {topic}: {}",
                        RDKafkaErrorCode::from(code)
                    ),
                ));
            }
            let mut partitions: Vec<i32> = found.partitions().iter().map(|p| p.id()).collect();
            partitions.sort_unstable();
            descriptions.insert(
                topic.clone(),
                TopicDescription::new(topic.clone(), partitions),
            );
        }
        Ok(descriptions)
    }

    fn list_consumer_group_offsets(
        &self,
        group_id: Option<&str>,
        partitions: &[TopicPartition],
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, ClientError> {
        let group_id = group_id.ok_or_else(|| {
            ClientError::new(
                ClientErrorKind::Other,
                "The consumer group id must not be null",
            )
        })?;
        let client = self.client_for_group(group_id)?;
        let mut requested = TopicPartitionList::new();
        for tp in partitions {
            requested.add_partition(tp.topic(), tp.partition());
        }
        let committed = retrying(ADMIN_TIMEOUT, || {
            client.committed_offsets(requested.clone(), Duration::from_secs(10))
        })
        .map_err(|error| client_error("Failed to fetch committed offsets", &error))?;
        let mut offsets = HashMap::new();
        for element in committed.elements() {
            let tp = TopicPartition::new(element.topic(), element.partition());
            let committed = match element.offset() {
                Offset::Offset(offset) => Some(OffsetAndMetadata::new(offset)),
                _ => None,
            };
            offsets.insert(tp, committed);
        }
        Ok(offsets)
    }

    fn list_offsets(
        &self,
        specs: &HashMap<TopicPartition, OffsetSpec>,
    ) -> Result<HashMap<TopicPartition, ListOffsetsResultInfo>, ClientError> {
        let client = self.client()?;
        let mut result = HashMap::new();
        let mut by_timestamp = TopicPartitionList::new();
        let mut timestamps = HashMap::new();
        for (tp, spec) in specs {
            match spec {
                OffsetSpec::Earliest | OffsetSpec::Latest => {
                    let (low, high) = retrying(ADMIN_TIMEOUT, || {
                        client.fetch_watermarks(tp.topic(), tp.partition(), Duration::from_secs(10))
                    })
                    .map_err(|error| client_error("Failed to list offsets", &error))?;
                    let offset = if matches!(spec, OffsetSpec::Earliest) {
                        low
                    } else {
                        high
                    };
                    result.insert(
                        tp.clone(),
                        ListOffsetsResultInfo {
                            offset,
                            timestamp: -1,
                            leader_epoch: None,
                        },
                    );
                }
                OffsetSpec::ForTimestamp(timestamp) => {
                    by_timestamp
                        .add_partition_offset(
                            tp.topic(),
                            tp.partition(),
                            Offset::Offset(*timestamp),
                        )
                        .map_err(|error| client_error("Failed to list offsets", &error))?;
                    timestamps.insert(tp.clone(), *timestamp);
                }
            }
        }
        if by_timestamp.count() > 0 {
            let found = retrying(ADMIN_TIMEOUT, || {
                client.offsets_for_times(by_timestamp.clone(), Duration::from_secs(10))
            })
            .map_err(|error| client_error("Failed to list offsets", &error))?;
            for element in found.elements() {
                let tp = TopicPartition::new(element.topic(), element.partition());
                let offset = match element.offset() {
                    Offset::Offset(offset) => offset,
                    _ => -1,
                };
                let timestamp = timestamps.get(&tp).copied().unwrap_or(-1);
                result.insert(
                    tp,
                    ListOffsetsResultInfo {
                        offset,
                        timestamp,
                        leader_epoch: None,
                    },
                );
            }
        }
        Ok(result)
    }

    /// `close()`: closes the client, and the clients opened for consumer groups, at once; the
    /// calls that follow fail.
    fn close(&self) {
        let client = self
            .client
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if client.is_some() {
            LIVE_ADMIN_CLIENTS.fetch_sub(1, Ordering::SeqCst);
        }
        self.group_clients
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

impl Drop for RdKafkaAdmin {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closing_the_admin_client_releases_its_clients_and_fails_later_calls() {
        let mut props = Properties::new();
        props.set_property("bootstrap.servers", "127.0.0.1:1");
        let before = live_admin_clients();
        let admin = RdKafkaAdmin::create(&props).unwrap();
        assert!(live_admin_clients() > before);
        admin.close();
        assert_eq!(live_admin_clients(), before);
        // closing twice is harmless
        admin.close();
        assert_eq!(live_admin_clients(), before);
        let error = admin.describe_topics(&["t".to_owned()]).unwrap_err();
        assert!(error.to_string().contains("closed"), "{error}");
        assert!(admin.list_offsets(&HashMap::new()).is_err());
        assert!(
            admin
                .list_consumer_group_offsets(Some("g"), &[])
                .unwrap_err()
                .to_string()
                .contains("closed")
        );
    }
}
