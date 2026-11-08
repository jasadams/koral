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
// Modified for Koral from source/reader/deserializer/{KafkaRecordDeserializationSchema,KafkaValueOnlyDeserializationSchemaWrapper}.java, flink-core api/common/serialization/DeserializationSchema.java and util/Collector.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use crate::types::ConsumerRecord;
use std::io;
use std::sync::Arc;

/// Flink `org.apache.flink.util.Collector`: where a schema puts the records it produces.
///
/// `flink-core`'s interface returns nothing; the collector of the Kafka source forwards to a
/// `SourceOutput`, whose `collect` returns an `io::Result`, so this one does too.
pub trait Collector<T> {
    fn collect(&mut self, record: T) -> io::Result<()>;
}

/// Flink `DeserializationSchema`: turns the value bytes of a record into a record.
///
/// `flink-core`'s `InitializationContext` carries a metric group and a class loader, which
/// this port has neither of, so `open` takes nothing, and `getProducedType`'s `TypeInformation`
/// has no counterpart. `isEndOfStream` is not read by the Kafka source.
pub trait DeserializationSchema<T>: Send + Sync {
    /// `open`; the default does nothing.
    fn open(&self) -> io::Result<()> {
        Ok(())
    }

    /// `deserialize(byte[] message)`: `None` is Flink's `null` result, which the collector
    /// skips. The message is `None` for a record with no value (a tombstone).
    fn deserialize(&self, message: Option<&[u8]>) -> io::Result<Option<T>>;

    /// `deserialize(byte[] message, Collector<T> out)`: the default collects a non-null result.
    fn deserialize_into(
        &self,
        message: Option<&[u8]>,
        out: &mut dyn Collector<T>,
    ) -> io::Result<()> {
        if let Some(record) = self.deserialize(message)? {
            out.collect(record)?;
        }
        Ok(())
    }
}

/// Flink `KafkaRecordDeserializationSchema`.
///
/// A source holds one schema and every reader of it shares that value, where Flink serializes a
/// copy to each task; so the trait takes `&self` and is `Send + Sync`, and a schema with state
/// keeps it behind interior mutability.
pub trait KafkaRecordDeserializationSchema<T>: Send + Sync {
    /// `open`; the default does nothing.
    fn open(&self) -> io::Result<()> {
        Ok(())
    }

    /// `deserialize`.
    fn deserialize(&self, record: &ConsumerRecord, out: &mut dyn Collector<T>) -> io::Result<()>;
}

/// `KafkaRecordDeserializationSchema.valueOnly(valueDeserializationSchema)`.
///
/// The overloads taking a `kafka-clients` `Deserializer` class are not ported: they instantiate
/// a class by name, which Rust cannot do.
pub fn value_only<T: 'static>(
    value_deserialization_schema: Arc<dyn DeserializationSchema<T>>,
) -> Arc<dyn KafkaRecordDeserializationSchema<T>> {
    Arc::new(KafkaValueOnlyDeserializationSchemaWrapper::new(
        value_deserialization_schema,
    ))
}

/// Flink `KafkaValueOnlyDeserializationSchemaWrapper`.
pub struct KafkaValueOnlyDeserializationSchemaWrapper<T> {
    deserialization_schema: Arc<dyn DeserializationSchema<T>>,
}

impl<T> KafkaValueOnlyDeserializationSchemaWrapper<T> {
    pub fn new(deserialization_schema: Arc<dyn DeserializationSchema<T>>) -> Self {
        Self {
            deserialization_schema,
        }
    }
}

impl<T> KafkaRecordDeserializationSchema<T> for KafkaValueOnlyDeserializationSchemaWrapper<T> {
    fn open(&self) -> io::Result<()> {
        self.deserialization_schema.open()
    }

    fn deserialize(&self, message: &ConsumerRecord, out: &mut dyn Collector<T>) -> io::Result<()> {
        self.deserialization_schema
            .deserialize_into(message.value.as_deref(), out)
    }
}
