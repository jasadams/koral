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
// Modified for Koral from streaming/connectors/kafka/table/DynamicKafkaDeserializationSchema.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `DynamicKafkaDeserializationSchema`: the key and the value of a record become one row.
//!
//! Not ported: connector and format metadata columns, the cluster-id mask of the dynamic
//! source, and the `Collector` overloads: a message is one row (see
//! [`RowDataDeserializationSchema`]), so a record yields at most one row.

use super::bridge::{RecordIdentityMapper, change_batch_of_row};
use super::row_arrow::RowCodec;
use crate::reader::{Collector, KafkaRecordDeserializationSchema};
use crate::types::ConsumerRecord;
use koral_connector_api::RowKind;
use koral_table_factory::connector::format::RowDeserializer;
use koral_table_factory::data::GenericRowData;
use koral_types::ChangeBatch;
use std::io;
use std::sync::Arc;

/// Flink's `DynamicKafkaDeserializationSchema` over [`GenericRowData`].
pub struct DynamicKafkaDeserializationSchema {
    physical_arity: usize,
    key_deserialization: Option<RowDeserializer>,
    key_projection: Vec<usize>,
    value_deserialization: RowDeserializer,
    value_projection: Vec<usize>,
    upsert_mode: bool,
}

impl DynamicKafkaDeserializationSchema {
    /// The constructor's precondition in upsert mode is Flink's `Preconditions.checkArgument`
    /// and so a panic there; here it is an error.
    pub fn new(
        physical_arity: usize,
        key_deserialization: Option<RowDeserializer>,
        key_projection: Vec<usize>,
        value_deserialization: RowDeserializer,
        value_projection: Vec<usize>,
        upsert_mode: bool,
    ) -> Result<Self, String> {
        if upsert_mode && (key_deserialization.is_none() || key_projection.is_empty()) {
            return Err("Key must be set in upsert mode for deserialization schema.".to_owned());
        }
        Ok(Self {
            physical_arity,
            key_deserialization,
            key_projection,
            value_deserialization,
            value_projection,
            upsert_mode,
        })
    }

    /// `deserialize(record, collector)`: the rows of a record. A key that decodes to no row
    /// drops the record, as the buffering collector of Flink emits nothing for it.
    pub fn deserialize_rows(&self, record: &ConsumerRecord) -> io::Result<Vec<GenericRowData>> {
        // Shortcut in case no output projection is required.
        let Some(key_deserialization) = &self.key_deserialization else {
            return Ok(self
                .value_deserialization
                .deserialize(record.value.as_deref())
                .map_err(io::Error::other)?
                .into_iter()
                .collect());
        };
        // Buffer the key row(s).
        let key_rows: Vec<GenericRowData> = key_deserialization
            .deserialize(record.key.as_deref())
            .map_err(io::Error::other)?
            .into_iter()
            .collect();
        let value_row = if record.value.is_none() && self.upsert_mode {
            // Collect tombstone messages in upsert mode by hand.
            None
        } else {
            match self
                .value_deserialization
                .deserialize(record.value.as_deref())
                .map_err(io::Error::other)?
            {
                Some(row) => Some(row),
                // The format returned null: the collector is not called.
                None => return Ok(Vec::new()),
            }
        };
        // No key defined: emit the value alone; otherwise one row per key row.
        let mut out = Vec::new();
        if self.key_projection.is_empty() {
            out.push(self.emit_row(None, value_row.as_ref())?);
        } else {
            for key_row in &key_rows {
                out.push(self.emit_row(Some(key_row), value_row.as_ref())?);
            }
        }
        Ok(out)
    }

    fn emit_row(
        &self,
        key_row: Option<&GenericRowData>,
        value_row: Option<&GenericRowData>,
    ) -> io::Result<GenericRowData> {
        let kind = match value_row {
            None if self.upsert_mode => RowKind::Delete,
            None => {
                return Err(io::Error::other(
                    "Invalid null value received in non-upsert mode. Could not to set row kind for output record.",
                ));
            }
            Some(row) => row.row_kind(),
        };
        let mut produced = GenericRowData::of_kind(kind, self.physical_arity);
        if let Some(key_row) = key_row {
            for (position, target) in self.key_projection.iter().enumerate() {
                produced.set_field(*target, key_row.field(position).cloned());
            }
        }
        if let Some(value_row) = value_row {
            for (position, target) in self.value_projection.iter().enumerate() {
                produced.set_field(*target, value_row.field(position).cloned());
            }
        }
        Ok(produced)
    }
}

/// The record deserializer of the table source: a record becomes a [`ChangeBatch`] whose
/// identity comes from the position of the record.
pub struct ChangeBatchDeserializationSchema {
    rows: DynamicKafkaDeserializationSchema,
    codec: RowCodec,
    identity: Arc<dyn RecordIdentityMapper>,
}

impl ChangeBatchDeserializationSchema {
    pub fn new(
        rows: DynamicKafkaDeserializationSchema,
        codec: RowCodec,
        identity: Arc<dyn RecordIdentityMapper>,
    ) -> Self {
        Self {
            rows,
            codec,
            identity,
        }
    }
}

impl KafkaRecordDeserializationSchema<ChangeBatch> for ChangeBatchDeserializationSchema {
    fn deserialize(
        &self,
        record: &ConsumerRecord,
        out: &mut dyn Collector<ChangeBatch>,
    ) -> io::Result<()> {
        let mut rows = self.rows.deserialize_rows(record)?;
        if rows.len() > 1 {
            // One change has one identity, and a record has one position.
            return Err(io::Error::other(
                "A record produced more than one row, which one position cannot identify.",
            ));
        }
        let Some(row) = rows.pop() else {
            return Ok(());
        };
        let identity = self
            .identity
            .identify(&record.topic, record.partition, record.offset)
            .map_err(io::Error::other)?;
        out.collect(change_batch_of_row(&self.codec, &row, identity).map_err(io::Error::other)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use koral_table_factory::connector::format::{RowDataDeserializationSchema, SchemaError};

    struct Fixed;
    impl RowDataDeserializationSchema for Fixed {
        fn deserialize(&self, _: Option<&[u8]>) -> Result<Option<GenericRowData>, SchemaError> {
            Ok(Some(GenericRowData::new(1)))
        }
    }

    fn schema(upsert: bool) -> DynamicKafkaDeserializationSchema {
        DynamicKafkaDeserializationSchema::new(
            2,
            Some(Arc::new(Fixed)),
            vec![0],
            Arc::new(Fixed),
            vec![1],
            upsert,
        )
        .unwrap()
    }

    /// Flink's collector throws this when a format collects a null row without upsert mode. The
    /// row-level format interface cannot collect a null (no row is "no row"), so the branch is
    /// reached only through `emit_row`, which this checks against Flink's message.
    #[test]
    fn a_null_value_row_is_an_error_without_upsert_and_a_delete_with_it() {
        let key = GenericRowData::new(1);
        let error = schema(false).emit_row(Some(&key), None).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Invalid null value received in non-upsert mode. Could not to set row kind for output record."
        );
        let delete = schema(true).emit_row(Some(&key), None).unwrap();
        assert_eq!(delete.row_kind(), RowKind::Delete);
    }

    #[test]
    fn upsert_mode_needs_a_key() {
        for (key, projection) in [
            (None, vec![0]),
            (Some(Arc::new(Fixed) as RowDeserializer), vec![]),
        ] {
            let error = DynamicKafkaDeserializationSchema::new(
                2,
                key,
                projection,
                Arc::new(Fixed),
                vec![1],
                true,
            )
            .err()
            .unwrap();
            assert_eq!(
                error,
                "Key must be set in upsert mode for deserialization schema."
            );
        }
    }
}
