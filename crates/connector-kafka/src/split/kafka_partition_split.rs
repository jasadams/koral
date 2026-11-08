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
// Modified for Koral from source/split/KafkaPartitionSplit.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use crate::types::TopicPartition;
use koral_connector_api::source::SourceSplit;
use std::fmt;
use std::io;

/// `NO_STOPPING_OFFSET`.
pub const NO_STOPPING_OFFSET: i64 = i64::MIN;
/// Deprecated `LATEST_OFFSET`, kept for the history state (see Flink's FLINK-28303).
pub const LATEST_OFFSET: i64 = -1;
/// `EARLIEST_OFFSET`.
pub const EARLIEST_OFFSET: i64 = -2;
/// `COMMITTED_OFFSET`.
pub const COMMITTED_OFFSET: i64 = -3;
/// `MIGRATED`: the offset has not been initialized yet in the enumerator state.
pub const MIGRATED: i64 = i64::MIN;

/// Flink `KafkaPartitionSplit`: a Kafka partition and its starting and stopping offsets.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct KafkaPartitionSplit {
    tp: TopicPartition,
    split_id: String,
    starting_offset: i64,
    stopping_offset: i64,
}

impl KafkaPartitionSplit {
    /// `new KafkaPartitionSplit(tp, startingOffset)`.
    pub fn new(tp: TopicPartition, starting_offset: i64) -> io::Result<Self> {
        Self::with_stopping_offset(tp, starting_offset, NO_STOPPING_OFFSET)
    }

    /// `new KafkaPartitionSplit(tp, startingOffset, stoppingOffset)`.
    ///
    /// Flink throws a `FlinkRuntimeException` for an invalid offset. The enumerator
    /// builds splits inside a `callAsync` callable whose failure is delivered to its
    /// handler, and a corrupt checkpoint is read through an `IOException`-returning
    /// deserializer, so the failure is an `io::Error` carrying Flink's message.
    pub fn with_stopping_offset(
        tp: TopicPartition,
        starting_offset: i64,
        stopping_offset: i64,
    ) -> io::Result<Self> {
        verify_initial_offset(&tp, starting_offset, stopping_offset)?;
        let split_id = Self::to_split_id(&tp);
        Ok(Self {
            tp,
            split_id,
            starting_offset,
            stopping_offset,
        })
    }

    pub fn get_topic(&self) -> &str {
        self.tp.topic()
    }

    pub fn get_partition(&self) -> i32 {
        self.tp.partition()
    }

    pub fn get_topic_partition(&self) -> &TopicPartition {
        &self.tp
    }

    pub fn get_starting_offset(&self) -> i64 {
        self.starting_offset
    }

    /// `getStoppingOffset()`: a non-negative offset, `LATEST_OFFSET` or `COMMITTED_OFFSET`.
    pub fn get_stopping_offset(&self) -> Option<i64> {
        if self.stopping_offset >= 0
            || self.stopping_offset == LATEST_OFFSET
            || self.stopping_offset == COMMITTED_OFFSET
        {
            Some(self.stopping_offset)
        } else {
            None
        }
    }

    /// `toSplitId`.
    pub fn to_split_id(tp: &TopicPartition) -> String {
        tp.to_string()
    }

    /// `isMigrated`.
    pub fn is_migrated(&self) -> bool {
        self.starting_offset == MIGRATED
    }
}

impl SourceSplit for KafkaPartitionSplit {
    fn split_id(&self) -> &str {
        &self.split_id
    }
}

impl fmt::Display for KafkaPartitionSplit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "[Partition: {}, StartingOffset: {}, StoppingOffset: {}]",
            self.tp, self.starting_offset, self.stopping_offset
        )
    }
}

fn is_valid_starting_marker(offset: i64) -> bool {
    matches!(
        offset,
        EARLIEST_OFFSET | LATEST_OFFSET | COMMITTED_OFFSET | MIGRATED
    )
}

fn is_valid_stopping_marker(offset: i64) -> bool {
    matches!(
        offset,
        LATEST_OFFSET | COMMITTED_OFFSET | NO_STOPPING_OFFSET
    )
}

fn verify_initial_offset(
    tp: &TopicPartition,
    starting_offset: i64,
    stopping_offset: i64,
) -> io::Result<()> {
    if starting_offset < 0 && !is_valid_starting_marker(starting_offset) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "Invalid starting offset {starting_offset} is specified for partition {tp}. \
                 It should either be non-negative or be one of the \
                 [{LATEST_OFFSET}(earliest), {EARLIEST_OFFSET}(latest), {COMMITTED_OFFSET}(committed)]."
            ),
        ));
    }
    if stopping_offset < 0 && !is_valid_stopping_marker(stopping_offset) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "Illegal stopping offset {stopping_offset} is specified for partition {tp}. \
                 It should either be non-negative or be one of the \
                 [{LATEST_OFFSET}(latest), {COMMITTED_OFFSET}(committed), \
                 {NO_STOPPING_OFFSET}(Long.MIN_VALUE, no_stopping_offset)]."
            ),
        ));
    }
    Ok(())
}
