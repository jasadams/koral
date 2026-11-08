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
// limitations under the License.
// Modified for Koral from streaming/connectors/kafka/table/DynamicKafkaRecordSerializationSchema.java
// and streaming/connectors/kafka/partitioner/FlinkFixedPartitioner.java at flink-connector-kafka
// v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `DynamicKafkaRecordSerializationSchema`: a row becomes a Kafka record.
//!
//! Not ported: the `topic`, `timestamp` and `headers` writable metadata, a topic list or
//! pattern (a sink writes one topic), and the dataset facets.

use crate::sink::{
    KafkaPartitioner, KafkaRecordSerializationSchema, KafkaSinkContext, ProducerRecord,
};
use koral_connector_api::RowKind;
use koral_connector_api::SinkError;
use koral_table_factory::connector::format::RowSerializer;
use koral_table_factory::data::GenericRowData;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

/// Flink's `DynamicKafkaRecordSerializationSchema` over [`GenericRowData`].
pub struct DynamicKafkaRecordSerializationSchema {
    topic: String,
    partitioner: Option<Arc<dyn KafkaPartitioner<GenericRowData>>>,
    key_serialization: Option<RowSerializer>,
    value_serialization: RowSerializer,
    key_projection: Vec<usize>,
    value_projection: Vec<usize>,
    upsert_mode: bool,
}

impl DynamicKafkaRecordSerializationSchema {
    /// The preconditions are Flink's `Preconditions.checkArgument`s, here errors.
    pub fn new(
        topic: String,
        partitioner: Option<Arc<dyn KafkaPartitioner<GenericRowData>>>,
        key_serialization: Option<RowSerializer>,
        value_serialization: RowSerializer,
        key_projection: Vec<usize>,
        value_projection: Vec<usize>,
        upsert_mode: bool,
    ) -> Result<Self, String> {
        if upsert_mode && (key_serialization.is_none() || key_projection.is_empty()) {
            return Err("Key must be set in upsert mode for serialization schema.".to_owned());
        }
        if topic.is_empty() {
            return Err("Either Topic or Topic Pattern must be set.".to_owned());
        }
        Ok(Self {
            topic,
            partitioner,
            key_serialization,
            value_serialization,
            key_projection,
            value_projection,
            upsert_mode,
        })
    }

    /// `createProjectedRow`.
    fn projected_row(row: &GenericRowData, kind: RowKind, projection: &[usize]) -> GenericRowData {
        let mut projected = GenericRowData::of_kind(kind, projection.len());
        for (position, source) in projection.iter().enumerate() {
            projected.set_field(position, row.field(*source).cloned());
        }
        projected
    }

    fn extract_partition(
        &self,
        row: &GenericRowData,
        key: Option<&[u8]>,
        value: &[u8],
        context: &dyn KafkaSinkContext,
    ) -> Result<Option<i32>, SinkError> {
        // Flink evaluates the partitions of the topic for every record; here only a
        // partitioner that is set needs them.
        let Some(partitioner) = &self.partitioner else {
            return Ok(None);
        };
        let partitions = context.get_partitions_for_topic(&self.topic)?;
        Ok(Some(partitioner.partition(
            row,
            key,
            value,
            &self.topic,
            &partitions,
        )))
    }
}

impl KafkaRecordSerializationSchema<GenericRowData> for DynamicKafkaRecordSerializationSchema {
    fn open(&self, sink_context: &dyn KafkaSinkContext) -> Result<(), SinkError> {
        if let Some(partitioner) = &self.partitioner {
            partitioner.open(
                sink_context.get_parallel_instance_id(),
                sink_context.get_number_of_parallel_instances(),
            );
        }
        Ok(())
    }

    fn serialize(
        &self,
        consumed_row: &GenericRowData,
        context: &dyn KafkaSinkContext,
        _timestamp: Option<i64>,
    ) -> Result<Option<ProducerRecord>, SinkError> {
        // Shortcut in case no input projection is required.
        let Some(key_serialization) = &self.key_serialization else {
            let value_serialized = self.value_serialization.serialize(consumed_row)?;
            let partition =
                self.extract_partition(consumed_row, None, &value_serialized, context)?;
            return Ok(Some(ProducerRecord {
                topic: self.topic.clone(),
                partition,
                timestamp: None,
                key: None,
                value: Some(value_serialized),
                headers: Vec::new(),
            }));
        };
        let key_row = Self::projected_row(consumed_row, RowKind::Insert, &self.key_projection);
        let key_serialized = key_serialization.serialize(&key_row)?;
        let kind = consumed_row.row_kind();
        let value_serialized = if self.upsert_mode {
            if kind == RowKind::Delete || kind == RowKind::UpdateBefore {
                // Transform the message into the tombstone message.
                None
            } else {
                // Make the message an INSERT to comply with the INSERT-only format.
                let value_row =
                    Self::projected_row(consumed_row, RowKind::Insert, &self.value_projection);
                Some(self.value_serialization.serialize(&value_row)?)
            }
        } else {
            let value_row = Self::projected_row(consumed_row, kind, &self.value_projection);
            Some(self.value_serialization.serialize(&value_row)?)
        };
        let partition = self.extract_partition(
            consumed_row,
            Some(&key_serialized),
            value_serialized.as_deref().unwrap_or_default(),
            context,
        )?;
        Ok(Some(ProducerRecord {
            topic: self.topic.clone(),
            partition,
            timestamp: None,
            key: Some(key_serialized),
            value: value_serialized,
            headers: Vec::new(),
        }))
    }

    fn get_topic_names(&self) -> Option<Vec<String>> {
        Some(vec![self.topic.clone()])
    }

    fn is_kafka_dataset_facet_provider(&self) -> bool {
        true
    }
}

/// Flink's `FlinkFixedPartitioner`: each parallel instance writes to one partition.
#[derive(Default)]
pub struct FlinkFixedPartitioner {
    parallel_instance_id: AtomicI32,
}

impl FlinkFixedPartitioner {
    pub fn new() -> Self {
        Self {
            parallel_instance_id: AtomicI32::new(-1),
        }
    }
}

impl<T> KafkaPartitioner<T> for FlinkFixedPartitioner {
    fn open(&self, parallel_instance_id: i32, parallel_instances: i32) {
        assert!(
            parallel_instance_id >= 0,
            "Id of this subtask cannot be negative."
        );
        assert!(
            parallel_instances > 0,
            "Number of subtasks must be larger than 0."
        );
        self.parallel_instance_id
            .store(parallel_instance_id, Ordering::SeqCst);
    }

    fn partition(
        &self,
        _record: &T,
        _key: Option<&[u8]>,
        _value: &[u8],
        _target_topic: &str,
        partitions: &[i32],
    ) -> i32 {
        assert!(
            !partitions.is_empty(),
            "Partitions of the target topic is empty."
        );
        let id = self.parallel_instance_id.load(Ordering::SeqCst);
        partitions[(id.max(0) as usize) % partitions.len()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use koral_table_factory::connector::format::{RowDataSerializationSchema, SchemaError};

    struct Constant;
    impl RowDataSerializationSchema for Constant {
        fn serialize(&self, _: &GenericRowData) -> Result<Vec<u8>, SchemaError> {
            Ok(b"v".to_vec())
        }
    }

    struct Context(Vec<i32>);
    impl KafkaSinkContext for Context {
        fn get_parallel_instance_id(&self) -> i32 {
            2
        }
        fn get_number_of_parallel_instances(&self) -> i32 {
            4
        }
        fn get_partitions_for_topic(&self, _topic: &str) -> Result<Vec<i32>, SinkError> {
            Ok(self.0.clone())
        }
    }

    #[test]
    fn the_fixed_partitioner_gives_each_instance_one_partition() {
        let partitioner = FlinkFixedPartitioner::new();
        KafkaPartitioner::<GenericRowData>::open(&partitioner, 2, 4);
        let row = GenericRowData::new(0);
        for (partitions, expected) in [
            (vec![5, 6, 7], 7),
            (vec![9], 9),
            (vec![1, 2], 1),
            (vec![0, 1, 2, 3, 4, 5], 2),
        ] {
            assert_eq!(
                partitioner.partition(&row, None, b"", "t", &partitions),
                expected
            );
        }
    }

    #[test]
    #[should_panic(expected = "Partitions of the target topic is empty.")]
    fn the_fixed_partitioner_refuses_a_topic_without_partitions() {
        FlinkFixedPartitioner::new().partition(&GenericRowData::new(0), None, b"", "t", &[]);
    }

    #[test]
    #[should_panic(expected = "Id of this subtask cannot be negative.")]
    fn the_fixed_partitioner_refuses_a_negative_instance_id() {
        KafkaPartitioner::<GenericRowData>::open(&FlinkFixedPartitioner::new(), -1, 1);
    }

    #[test]
    fn the_partitioner_is_opened_with_the_sink_instance_and_its_choice_reaches_the_record() {
        let schema = DynamicKafkaRecordSerializationSchema::new(
            "t".to_owned(),
            Some(Arc::new(FlinkFixedPartitioner::new())),
            None,
            Arc::new(Constant),
            Vec::new(),
            vec![0],
            false,
        )
        .unwrap();
        let context = Context(vec![5, 6, 7]);
        schema.open(&context).unwrap();
        let record = schema
            .serialize(&GenericRowData::new(1), &context, None)
            .unwrap()
            .unwrap();
        // Instance 2 of 4 over three partitions.
        assert_eq!(record.partition, Some(7));
        assert_eq!(record.value.as_deref(), Some(&b"v"[..]));
        assert_eq!(record.key, None);
        assert_eq!(record.topic, "t");
    }
}
