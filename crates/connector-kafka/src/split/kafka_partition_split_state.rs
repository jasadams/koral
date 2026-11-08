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
// Modified for Koral from source/split/KafkaPartitionSplitState.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use super::{KafkaPartitionSplit, NO_STOPPING_OFFSET};
use crate::types::TopicPartition;

/// Flink `KafkaPartitionSplitState`: a split that tracks a mutable current offset.
///
/// Flink extends `KafkaPartitionSplit`; Rust has no inheritance, so the state holds the
/// split it was created from and exposes the same accessors.
#[derive(Clone, Debug)]
pub struct KafkaPartitionSplitState {
    split: KafkaPartitionSplit,
    current_offset: i64,
}

impl KafkaPartitionSplitState {
    pub fn new(partition_split: &KafkaPartitionSplit) -> Self {
        Self {
            split: partition_split.clone(),
            current_offset: partition_split.get_starting_offset(),
        }
    }

    pub fn get_current_offset(&self) -> i64 {
        self.current_offset
    }

    pub fn set_current_offset(&mut self, current_offset: i64) {
        self.current_offset = current_offset;
    }

    pub fn get_topic_partition(&self) -> &TopicPartition {
        self.split.get_topic_partition()
    }

    pub fn get_starting_offset(&self) -> i64 {
        self.split.get_starting_offset()
    }

    pub fn get_stopping_offset(&self) -> Option<i64> {
        self.split.get_stopping_offset()
    }

    /// Uses the current offset as the starting offset of a new split.
    ///
    /// Panics with Flink's message when the current offset is not a valid starting offset:
    /// the offset starts as the split's own starting offset and only ever moves to a
    /// record's offset plus one, and the checkpoint caller catches nothing.
    pub fn to_kafka_partition_split(&self) -> KafkaPartitionSplit {
        KafkaPartitionSplit::with_stopping_offset(
            self.split.get_topic_partition().clone(),
            self.current_offset,
            self.split
                .get_stopping_offset()
                .unwrap_or(NO_STOPPING_OFFSET),
        )
        .unwrap_or_else(|error| panic!("{error}"))
    }
}
