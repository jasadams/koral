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
// Modified for Koral from the kafka-clients value types the connector exchanges with the Kafka client: TopicPartition, OffsetAndMetadata, OffsetAndTimestamp, OffsetResetStrategy, ConsumerRecord and java.util.Properties
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The Kafka client value types the Flink connector exchanges with `kafka-clients`.

use std::collections::BTreeMap;
use std::fmt;
use std::io;

/// `org.apache.kafka.common.TopicPartition`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicPartition {
    topic: String,
    partition: i32,
}

impl TopicPartition {
    pub fn new(topic: impl Into<String>, partition: i32) -> Self {
        Self {
            topic: topic.into(),
            partition,
        }
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn partition(&self) -> i32 {
        self.partition
    }
}

impl fmt::Display for TopicPartition {
    /// `topic-partition`, the text Flink uses as the split id.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.topic, self.partition)
    }
}

/// Java's `String.hashCode`, over UTF-16 code units with `int` wraparound.
pub fn java_string_hash_code(value: &str) -> i32 {
    value.encode_utf16().fold(0i32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(i32::from(unit))
    })
}

/// `org.apache.kafka.clients.consumer.OffsetAndMetadata`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OffsetAndMetadata {
    offset: i64,
    metadata: String,
}

impl OffsetAndMetadata {
    /// `new OffsetAndMetadata(offset)`: empty metadata.
    pub fn new(offset: i64) -> Self {
        Self {
            offset,
            metadata: String::new(),
        }
    }

    pub fn offset(&self) -> i64 {
        self.offset
    }

    pub fn metadata(&self) -> &str {
        &self.metadata
    }
}

/// `org.apache.kafka.clients.consumer.OffsetAndTimestamp`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OffsetAndTimestamp {
    offset: i64,
    timestamp: i64,
    leader_epoch: Option<i32>,
}

impl OffsetAndTimestamp {
    /// Kafka's constructor rejects a negative offset or timestamp with an
    /// `IllegalArgumentException`; its only caller here runs inside `callAsync`, so
    /// the failure is an `io::Error` with Kafka's message.
    pub fn new(offset: i64, timestamp: i64, leader_epoch: Option<i32>) -> io::Result<Self> {
        if offset < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Invalid negative offset",
            ));
        }
        if timestamp < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Invalid negative timestamp",
            ));
        }
        Ok(Self {
            offset,
            timestamp,
            leader_epoch,
        })
    }

    pub fn offset(&self) -> i64 {
        self.offset
    }

    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    pub fn leader_epoch(&self) -> Option<i32> {
        self.leader_epoch
    }
}

/// `org.apache.kafka.clients.consumer.OffsetResetStrategy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OffsetResetStrategy {
    Latest,
    Earliest,
    None,
}

impl OffsetResetStrategy {
    /// The enum constant's `name()`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Latest => "LATEST",
            Self::Earliest => "EARLIEST",
            Self::None => "NONE",
        }
    }
}

/// `org.apache.kafka.common.record.TimestampType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampType {
    NoTimestampType,
    CreateTime,
    LogAppendTime,
}

/// One header of a record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub key: String,
    pub value: Option<Vec<u8>>,
}

/// `ConsumerRecord<byte[], byte[]>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumerRecord {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub timestamp_type: TimestampType,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<Header>,
    pub leader_epoch: Option<i32>,
}

impl ConsumerRecord {
    pub fn topic_partition(&self) -> TopicPartition {
        TopicPartition::new(self.topic.clone(), self.partition)
    }
}

/// `java.util.Properties` as used for Kafka configuration: string keys and values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Properties {
    entries: BTreeMap<String, String>,
}

impl Properties {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_property(&self, key: &str) -> Option<&str> {
        self.entries.get(key).map(String::as_str)
    }

    pub fn set_property(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.entries.insert(key.into(), value.into());
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.entries.contains_key(key)
    }

    /// `stringPropertyNames()`.
    pub fn string_property_names(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(String::as_str)
    }

    /// `putAll`.
    pub fn put_all(&mut self, other: &Properties) {
        for (key, value) in &other.entries {
            self.entries.insert(key.clone(), value.clone());
        }
    }
}
