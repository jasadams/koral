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
// Modified for Koral from source/split/KafkaPartitionSplitSerializer.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use super::{KafkaPartitionSplit, NO_STOPPING_OFFSET};
use crate::types::TopicPartition;
use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use koral_connector_api::io::SimpleVersionedSerializer;
use std::io;

const CURRENT_VERSION: i32 = 0;

/// Flink `KafkaPartitionSplitSerializer`.
#[derive(Clone, Copy, Debug, Default)]
pub struct KafkaPartitionSplitSerializer;

impl SimpleVersionedSerializer<KafkaPartitionSplit> for KafkaPartitionSplitSerializer {
    fn version(&self) -> i32 {
        CURRENT_VERSION
    }

    fn serialize(&self, split: &KafkaPartitionSplit) -> io::Result<Vec<u8>> {
        let mut out = DataOutputSerializer::new();
        out.write_utf(split.get_topic())?;
        out.write_int(split.get_partition());
        out.write_long(split.get_starting_offset());
        out.write_long(split.get_stopping_offset().unwrap_or(NO_STOPPING_OFFSET));
        Ok(out.into_vec())
    }

    /// Like Flink, the bytes after the stopping offset are not examined.
    fn deserialize(&self, _version: i32, serialized: &[u8]) -> io::Result<KafkaPartitionSplit> {
        let mut input = DataInputDeserializer::new(serialized);
        let topic = input.read_utf()?;
        let partition = input.read_int()?;
        let offset = input.read_long()?;
        let stopping_offset = input.read_long()?;
        KafkaPartitionSplit::with_stopping_offset(
            TopicPartition::new(topic, partition),
            offset,
            stopping_offset,
        )
    }
}
