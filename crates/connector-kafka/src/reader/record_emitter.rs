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
// Modified for Koral from source/reader/KafkaRecordEmitter.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use super::deserializer::{Collector, KafkaRecordDeserializationSchema};
use crate::admin::RuntimeError;
use crate::split::KafkaPartitionSplitState;
use crate::types::ConsumerRecord;
use koral_connector_base::source::{RecordEmitter, SourceOutput, SplitStateHandle};
use std::io;
use std::marker::PhantomData;
use std::sync::Arc;

/// Flink `KafkaRecordEmitter`: deserializes a record and moves the split state past it.
pub struct KafkaRecordEmitter<T> {
    deserialization_schema: Arc<dyn KafkaRecordDeserializationSchema<T>>,
    marker: PhantomData<fn() -> T>,
}

impl<T> KafkaRecordEmitter<T> {
    pub fn new(deserialization_schema: Arc<dyn KafkaRecordDeserializationSchema<T>>) -> Self {
        Self {
            deserialization_schema,
            marker: PhantomData,
        }
    }
}

/// `SourceOutputWrapper`: collects every record with the timestamp of the Kafka record.
struct SourceOutputWrapper<'a, T> {
    source_output: &'a mut dyn SourceOutput<T>,
    timestamp: i64,
}

impl<T> Collector<T> for SourceOutputWrapper<'_, T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.source_output
            .collect_with_timestamp(record, self.timestamp)
    }
}

impl<T> RecordEmitter<ConsumerRecord, T, KafkaPartitionSplitState> for KafkaRecordEmitter<T> {
    fn emit_record(
        &mut self,
        consumer_record: ConsumerRecord,
        output: &mut dyn SourceOutput<T>,
        split_state: SplitStateHandle<KafkaPartitionSplitState>,
    ) -> io::Result<()> {
        let mut wrapper = SourceOutputWrapper {
            source_output: output,
            timestamp: consumer_record.timestamp,
        };
        self.deserialization_schema
            .deserialize(&consumer_record, &mut wrapper)
            .map_err(|error| {
                io::Error::other(RuntimeError::with_cause(
                    "Failed to deserialize consumer record due to",
                    error,
                ))
            })?;
        split_state
            .borrow_mut()
            .set_current_offset(consumer_record.offset + 1);
        Ok(())
    }
}
