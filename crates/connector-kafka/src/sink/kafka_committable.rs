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
// Modified for Koral from sink/KafkaCommittable.java, sink/KafkaCommittableSerializer.java and its test
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! What the committer needs to commit a transaction a writer prepared.

use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use koral_connector_api::io::SimpleVersionedSerializer;
use std::fmt;
use std::io;

/// The producer id and epoch of a transaction with its transactional id: everything the
/// committer needs to end the transaction from any process. Flink's committable also carries
/// the writer's live producer when the committer runs beside it; this port commits through the
/// broker's transaction coordinator in every case, so it has no such field.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct KafkaCommittable {
    producer_id: i64,
    epoch: i16,
    transactional_id: String,
}

impl KafkaCommittable {
    pub fn new(producer_id: i64, epoch: i16, transactional_id: impl Into<String>) -> Self {
        Self {
            producer_id,
            epoch,
            transactional_id: transactional_id.into(),
        }
    }

    pub fn get_producer_id(&self) -> i64 {
        self.producer_id
    }

    pub fn get_epoch(&self) -> i16 {
        self.epoch
    }

    pub fn get_transactional_id(&self) -> &str {
        &self.transactional_id
    }
}

impl fmt::Display for KafkaCommittable {
    /// Flink prints `producer=null` for a committable restored from a checkpoint, which every
    /// committable here is.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "KafkaCommittable{{producerId={}, epoch={}, transactionalId='{}', producer=null}}",
            self.producer_id, self.epoch, self.transactional_id
        )
    }
}

/// `KafkaCommittableSerializer`: version 1, the epoch, the producer id and the transactional id.
#[derive(Clone, Copy, Debug, Default)]
pub struct KafkaCommittableSerializer;

impl SimpleVersionedSerializer<KafkaCommittable> for KafkaCommittableSerializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, state: &KafkaCommittable) -> io::Result<Vec<u8>> {
        let mut out = DataOutputSerializer::new();
        out.write_short(state.get_epoch());
        out.write_long(state.get_producer_id());
        out.write_utf(state.get_transactional_id())?;
        Ok(out.into_vec())
    }

    /// Like Flink, the version is not examined and the bytes after the transactional id are not
    /// either.
    fn deserialize(&self, _version: i32, serialized: &[u8]) -> io::Result<KafkaCommittable> {
        let mut input = DataInputDeserializer::new(serialized);
        let epoch = input.read_short()?;
        let producer_id = input.read_long()?;
        let transactional_id = input.read_utf()?;
        Ok(KafkaCommittable::new(producer_id, epoch, transactional_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `KafkaCommittableSerializerTest.testCommittableSerDe`.
    #[test]
    fn test_committable_ser_de() {
        let committable = KafkaCommittable::new(1, 5, "test-id");
        let serialized = KafkaCommittableSerializer.serialize(&committable).unwrap();
        assert_eq!(
            KafkaCommittableSerializer
                .deserialize(1, &serialized)
                .unwrap(),
            committable
        );
    }

    #[test]
    fn the_layout_is_the_epoch_then_the_producer_id_then_the_id() {
        let serialized = KafkaCommittableSerializer
            .serialize(&KafkaCommittable::new(0x0102_0304_0506_0708, 0x0a0b, "x"))
            .unwrap();
        assert_eq!(
            serialized,
            vec![0x0a, 0x0b, 1, 2, 3, 4, 5, 6, 7, 8, 0, 1, b'x']
        );
    }

    #[test]
    fn a_truncated_committable_is_an_error() {
        assert!(
            KafkaCommittableSerializer
                .deserialize(1, &[0, 1, 2])
                .is_err()
        );
    }
}
