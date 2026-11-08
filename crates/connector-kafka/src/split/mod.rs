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
// Modified for Koral from source/split/KafkaPartitionSplit.java, KafkaPartitionSplitSerializer.java and KafkaPartitionSplitState.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The Kafka partition split, its serializer and its mutable state.

mod kafka_partition_split;
mod kafka_partition_split_serializer;
mod kafka_partition_split_state;

pub use kafka_partition_split::{
    COMMITTED_OFFSET, EARLIEST_OFFSET, KafkaPartitionSplit, LATEST_OFFSET, MIGRATED,
    NO_STOPPING_OFFSET,
};
pub use kafka_partition_split_serializer::KafkaPartitionSplitSerializer;
pub use kafka_partition_split_state::KafkaPartitionSplitState;
