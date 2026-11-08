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
// Modified for Koral from source/enumerator/initializer/{OffsetsInitializer,OffsetsInitializerValidator,ReaderHandledOffsetsInitializer,SpecifiedOffsetsInitializer,TimestampOffsetsInitializer,LatestOffsetsInitializer,NoStoppingOffsetsInitializer}.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The offsets initializers: how the enumerator (or the reader) resolves the starting and
//! stopping offset of every partition.

use crate::split::{COMMITTED_OFFSET, EARLIEST_OFFSET};
use crate::types::{OffsetAndTimestamp, OffsetResetStrategy, Properties, TopicPartition};
use std::collections::HashMap;
use std::io;

/// `OffsetsInitializer.PartitionOffsetsRetriever`: the offset queries an initializer can make.
///
/// Flink's implementation throws a `FlinkRuntimeException` on a client failure; the
/// initializers run inside the enumerator's `callAsync` callable, so a failure is an
/// `io::Error`.
pub trait PartitionOffsetsRetriever {
    fn committed_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> io::Result<HashMap<TopicPartition, i64>>;

    fn end_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> io::Result<HashMap<TopicPartition, i64>>;

    fn beginning_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> io::Result<HashMap<TopicPartition, i64>>;

    fn offsets_for_times(
        &self,
        timestamps_to_search: &HashMap<TopicPartition, i64>,
    ) -> io::Result<HashMap<TopicPartition, OffsetAndTimestamp>>;
}

/// Flink `OffsetsInitializer`.
pub trait OffsetsInitializer: Send + Sync {
    /// The starting or stopping offset of each partition.
    fn get_partition_offsets(
        &self,
        partitions: &[TopicPartition],
        partition_offsets_retriever: &dyn PartitionOffsetsRetriever,
    ) -> io::Result<HashMap<TopicPartition, i64>>;

    /// The auto offset reset strategy matching this initializer.
    ///
    /// `NoStoppingOffsetsInitializer` throws `UnsupportedOperationException`; it is only
    /// ever used as a stopping initializer, so nothing ported calls it there, and it panics.
    fn get_auto_offset_reset_strategy(&self) -> OffsetResetStrategy;

    /// `OffsetsInitializerValidator.validate`, for the initializers that implement it.
    fn validate(&self, _kafka_source_properties: &Properties) -> Result<(), String> {
        Ok(())
    }
}

/// `OffsetsInitializer.committedOffsets()`.
pub fn committed_offsets() -> Box<dyn OffsetsInitializer> {
    committed_offsets_with(OffsetResetStrategy::None)
}

/// `OffsetsInitializer.committedOffsets(offsetResetStrategy)`.
pub fn committed_offsets_with(
    offset_reset_strategy: OffsetResetStrategy,
) -> Box<dyn OffsetsInitializer> {
    Box::new(ReaderHandledOffsetsInitializer::new(
        COMMITTED_OFFSET,
        offset_reset_strategy,
    ))
}

/// `OffsetsInitializer.timestamp(timestamp)`.
pub fn timestamp(timestamp: i64) -> Box<dyn OffsetsInitializer> {
    Box::new(TimestampOffsetsInitializer {
        starting_timestamp: timestamp,
    })
}

/// `OffsetsInitializer.earliest()`.
pub fn earliest() -> Box<dyn OffsetsInitializer> {
    Box::new(ReaderHandledOffsetsInitializer::new(
        EARLIEST_OFFSET,
        OffsetResetStrategy::Earliest,
    ))
}

/// `OffsetsInitializer.latest()`.
pub fn latest() -> Box<dyn OffsetsInitializer> {
    Box::new(LatestOffsetsInitializer)
}

/// `OffsetsInitializer.offsets(offsets)`.
pub fn offsets(offsets: HashMap<TopicPartition, i64>) -> Box<dyn OffsetsInitializer> {
    offsets_with(offsets, OffsetResetStrategy::Earliest)
}

/// `OffsetsInitializer.offsets(offsets, offsetResetStrategy)`.
pub fn offsets_with(
    offsets: HashMap<TopicPartition, i64>,
    offset_reset_strategy: OffsetResetStrategy,
) -> Box<dyn OffsetsInitializer> {
    Box::new(SpecifiedOffsetsInitializer {
        initial_offsets: offsets,
        offset_reset_strategy,
    })
}

/// Flink `NoStoppingOffsetsInitializer`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoStoppingOffsetsInitializer;

impl OffsetsInitializer for NoStoppingOffsetsInitializer {
    fn get_partition_offsets(
        &self,
        _partitions: &[TopicPartition],
        _partition_offsets_retriever: &dyn PartitionOffsetsRetriever,
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        Ok(HashMap::new())
    }

    fn get_auto_offset_reset_strategy(&self) -> OffsetResetStrategy {
        panic!(
            "The NoStoppingOffsetsInitializer does not have an OffsetResetStrategy. It should only be used to end offset."
        )
    }
}

struct LatestOffsetsInitializer;

impl OffsetsInitializer for LatestOffsetsInitializer {
    fn get_partition_offsets(
        &self,
        partitions: &[TopicPartition],
        partition_offsets_retriever: &dyn PartitionOffsetsRetriever,
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        partition_offsets_retriever.end_offsets(partitions)
    }

    fn get_auto_offset_reset_strategy(&self) -> OffsetResetStrategy {
        OffsetResetStrategy::Latest
    }
}

struct ReaderHandledOffsetsInitializer {
    starting_offset: i64,
    offset_reset_strategy: OffsetResetStrategy,
}

impl ReaderHandledOffsetsInitializer {
    fn new(starting_offset: i64, offset_reset_strategy: OffsetResetStrategy) -> Self {
        Self {
            starting_offset,
            offset_reset_strategy,
        }
    }
}

impl OffsetsInitializer for ReaderHandledOffsetsInitializer {
    fn get_partition_offsets(
        &self,
        partitions: &[TopicPartition],
        _partition_offsets_retriever: &dyn PartitionOffsetsRetriever,
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        Ok(partitions
            .iter()
            .map(|tp| (tp.clone(), self.starting_offset))
            .collect())
    }

    fn get_auto_offset_reset_strategy(&self) -> OffsetResetStrategy {
        self.offset_reset_strategy
    }

    fn validate(&self, kafka_source_properties: &Properties) -> Result<(), String> {
        if self.starting_offset == COMMITTED_OFFSET
            && !kafka_source_properties.contains_key("group.id")
        {
            return Err(
                "Property group.id is required when using committed offset for offsets initializer"
                    .to_owned(),
            );
        }
        Ok(())
    }
}

struct SpecifiedOffsetsInitializer {
    initial_offsets: HashMap<TopicPartition, i64>,
    offset_reset_strategy: OffsetResetStrategy,
}

impl OffsetsInitializer for SpecifiedOffsetsInitializer {
    fn get_partition_offsets(
        &self,
        partitions: &[TopicPartition],
        partition_offsets_retriever: &dyn PartitionOffsetsRetriever,
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        let mut offsets = HashMap::new();
        let mut to_lookup: Vec<TopicPartition> = Vec::new();
        for tp in partitions {
            match self.initial_offsets.get(tp) {
                Some(offset) => {
                    offsets.insert(tp.clone(), *offset);
                }
                None => to_lookup.push(tp.clone()),
            }
        }
        if !to_lookup.is_empty() {
            // First check the committed offsets.
            let committed_offsets = partition_offsets_retriever.committed_offsets(&to_lookup)?;
            offsets.extend(
                committed_offsets
                    .iter()
                    .map(|(tp, offset)| (tp.clone(), *offset)),
            );
            to_lookup.retain(|tp| !committed_offsets.contains_key(tp));
            match self.offset_reset_strategy {
                OffsetResetStrategy::Earliest => {
                    offsets.extend(partition_offsets_retriever.beginning_offsets(&to_lookup)?);
                }
                OffsetResetStrategy::Latest => {
                    offsets.extend(partition_offsets_retriever.end_offsets(&to_lookup)?);
                }
                OffsetResetStrategy::None => {
                    return Err(io::Error::other(format!(
                        "Cannot find initial offsets for partitions: {}",
                        format_partitions(&to_lookup)
                    )));
                }
            }
        }
        Ok(offsets)
    }

    fn get_auto_offset_reset_strategy(&self) -> OffsetResetStrategy {
        self.offset_reset_strategy
    }

    fn validate(&self, kafka_source_properties: &Properties) -> Result<(), String> {
        let mut specified: Vec<_> = self.initial_offsets.iter().collect();
        specified.sort_by(|a, b| a.0.cmp(b.0));
        for (tp, offset) in specified {
            if *offset == COMMITTED_OFFSET && !kafka_source_properties.contains_key("group.id") {
                return Err(format!(
                    "Property group.id is required because partition {tp} is initialized with committed offset"
                ));
            }
        }
        Ok(())
    }
}

fn format_partitions(partitions: &[TopicPartition]) -> String {
    let rendered: Vec<String> = partitions.iter().map(ToString::to_string).collect();
    format!("[{}]", rendered.join(", "))
}

struct TimestampOffsetsInitializer {
    starting_timestamp: i64,
}

impl OffsetsInitializer for TimestampOffsetsInitializer {
    fn get_partition_offsets(
        &self,
        partitions: &[TopicPartition],
        partition_offsets_retriever: &dyn PartitionOffsetsRetriever,
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        // First get the current end offsets of the partitions. This is going to be used in case
        // we cannot find a suitable offsets based on the timestamp, i.e. the message meeting the
        // requirement of the timestamp have not been produced to Kafka yet, in this case, we just
        // use the latest offset. We need to get the latest offsets before querying offsets by
        // time to ensure that no message is going to be missed.
        let end_offsets = partition_offsets_retriever.end_offsets(partitions)?;
        let starting_timestamps: HashMap<TopicPartition, i64> = partitions
            .iter()
            .map(|tp| (tp.clone(), self.starting_timestamp))
            .collect();
        let found = partition_offsets_retriever.offsets_for_times(&starting_timestamps)?;
        let mut initial_offsets = HashMap::new();
        for tp in partitions {
            // offset may not have been resolved
            match found.get(tp) {
                Some(offset_and_timestamp) => {
                    initial_offsets.insert(tp.clone(), offset_and_timestamp.offset());
                }
                None => {
                    // Flink's `HashMap.put` of `endOffsets.get(tp)` stores a null (and later
                    // fails to unbox it) for a partition the retriever did not answer.
                    let end = end_offsets.get(tp).ok_or_else(|| {
                        io::Error::other(format!("No end offset was returned for partition {tp}"))
                    })?;
                    initial_offsets.insert(tp.clone(), *end);
                }
            }
        }
        Ok(initial_offsets)
    }

    fn get_auto_offset_reset_strategy(&self) -> OffsetResetStrategy {
        OffsetResetStrategy::Latest
    }
}
