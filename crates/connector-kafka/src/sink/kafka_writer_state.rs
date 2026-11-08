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
// Modified for Koral from sink/KafkaWriterState.java, sink/KafkaWriterStateSerializer.java and their tests
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The state of the Kafka writer, used to capture information about transactions.

use super::checkpoint_transaction::CheckpointTransaction;
use super::transaction_ownership::TransactionOwnership;
use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use koral_connector_api::io::SimpleVersionedSerializer;
use std::fmt;
use std::io;

/// `KafkaWriterState.UNKNOWN`: the value a state written before version 2 has for the owned
/// subtask id and the total number of owned subtasks.
pub const UNKNOWN: i32 = -1;

/// The state of the Kafka writer. Used to capture information regarding transactions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaWriterState {
    transactional_id_prefix: String,
    owned_subtask_id: i32,
    total_number_of_owned_subtasks: i32,
    transaction_ownership: TransactionOwnership,
    precommitted_transactional_ids: Vec<CheckpointTransaction>,
}

impl KafkaWriterState {
    pub fn new(
        transactional_id_prefix: impl Into<String>,
        owned_subtask_id: i32,
        total_number_of_owned_subtasks: i32,
        transaction_ownership: TransactionOwnership,
        precommitted_transactional_ids: Vec<CheckpointTransaction>,
    ) -> Self {
        Self {
            transactional_id_prefix: transactional_id_prefix.into(),
            owned_subtask_id,
            total_number_of_owned_subtasks,
            transaction_ownership,
            precommitted_transactional_ids,
        }
    }

    pub fn get_transactional_id_prefix(&self) -> &str {
        &self.transactional_id_prefix
    }

    pub fn get_owned_subtask_id(&self) -> i32 {
        self.owned_subtask_id
    }

    pub fn get_total_number_of_owned_subtasks(&self) -> i32 {
        self.total_number_of_owned_subtasks
    }

    pub fn get_precommitted_transactional_ids(&self) -> &[CheckpointTransaction] {
        &self.precommitted_transactional_ids
    }

    pub fn get_transaction_ownership(&self) -> TransactionOwnership {
        self.transaction_ownership
    }
}

/// `Collection.toString()`: the elements in square brackets, separated by a comma and a space.
pub(crate) fn collection_to_string<T: fmt::Display>(items: &[T]) -> String {
    let items: Vec<String> = items.iter().map(ToString::to_string).collect();
    format!("[{}]", items.join(", "))
}

impl fmt::Display for KafkaWriterState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "KafkaWriterState{{transactionalIdPrefix='{}', ownedSubtaskId={}, totalNumberOfOwnedSubtasks={}, transactionOwnership={}, precommittedTransactionalIds={}}}",
            self.transactional_id_prefix,
            self.owned_subtask_id,
            self.total_number_of_owned_subtasks,
            self.transaction_ownership.name(),
            collection_to_string(&self.precommitted_transactional_ids)
        )
    }
}

/// `KafkaWriterStateSerializer`: version 2 is written; versions 0 to 2 are read.
#[derive(Clone, Copy, Debug, Default)]
pub struct KafkaWriterStateSerializer;

impl SimpleVersionedSerializer<KafkaWriterState> for KafkaWriterStateSerializer {
    fn version(&self) -> i32 {
        2
    }

    fn serialize(&self, state: &KafkaWriterState) -> io::Result<Vec<u8>> {
        let mut out = DataOutputSerializer::new();
        out.write_utf(state.get_transactional_id_prefix())?;
        out.write_int(state.get_owned_subtask_id());
        out.write_int(state.get_total_number_of_owned_subtasks());
        out.write_int(state.get_transaction_ownership().ordinal());
        out.write_int(
            i32::try_from(state.get_precommitted_transactional_ids().len())
                .map_err(io::Error::other)?,
        );
        for transaction in state.get_precommitted_transactional_ids() {
            out.write_utf(transaction.get_transactional_id())?;
            out.write_long(transaction.get_checkpoint_id());
        }
        Ok(out.into_vec())
    }

    fn deserialize(&self, version: i32, serialized: &[u8]) -> io::Result<KafkaWriterState> {
        if version > 2 {
            return Err(io::Error::other(format!("Unknown version: {version}")));
        }
        let mut input = DataInputDeserializer::new(serialized);
        let transactional_id_prefix = input.read_utf()?;
        let mut owned_subtask_id = UNKNOWN;
        let mut total_number_of_owned_subtasks = UNKNOWN;
        let mut transaction_ownership = TransactionOwnership::ImplicitBySubtaskId;
        let mut precommitted = Vec::new();
        if version == 2 {
            owned_subtask_id = input.read_int()?;
            total_number_of_owned_subtasks = input.read_int()?;
            let ordinal = input.read_int()?;
            transaction_ownership =
                TransactionOwnership::from_ordinal(ordinal).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Index {ordinal} out of bounds for length 2"),
                    )
                })?;
            let used_transaction_ids_size = input.read_int()?;
            for _ in 0..used_transaction_ids_size {
                let transactional_id = input.read_utf()?;
                precommitted.push(CheckpointTransaction::new(
                    transactional_id,
                    input.read_long()?,
                ));
            }
        }
        Ok(KafkaWriterState::new(
            transactional_id_prefix,
            owned_subtask_id,
            total_number_of_owned_subtasks,
            transaction_ownership,
            precommitted,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `KafkaWriterStateSerializerTest.testStateSerDe`.
    #[test]
    fn test_state_ser_de() {
        let state = KafkaWriterState::new(
            "idPrefix",
            0,
            1,
            TransactionOwnership::ImplicitBySubtaskId,
            vec![
                CheckpointTransaction::new("id1", 5),
                CheckpointTransaction::new("id2", 6),
            ],
        );
        let serialized = KafkaWriterStateSerializer.serialize(&state).unwrap();
        assert_eq!(
            KafkaWriterStateSerializer
                .deserialize(2, &serialized)
                .unwrap(),
            state
        );
    }

    #[test]
    fn a_version_one_state_has_only_its_prefix() {
        let mut out = DataOutputSerializer::new();
        out.write_utf("old").unwrap();
        let state = KafkaWriterStateSerializer
            .deserialize(1, out.as_slice())
            .unwrap();
        assert_eq!(
            state,
            KafkaWriterState::new(
                "old",
                UNKNOWN,
                UNKNOWN,
                TransactionOwnership::ImplicitBySubtaskId,
                vec![]
            )
        );
    }

    #[test]
    fn an_unknown_version_and_an_unknown_ownership_are_errors() {
        assert_eq!(
            KafkaWriterStateSerializer
                .deserialize(3, &[])
                .unwrap_err()
                .to_string(),
            "Unknown version: 3"
        );
        let mut out = DataOutputSerializer::new();
        out.write_utf("p").unwrap();
        out.write_int(0);
        out.write_int(1);
        out.write_int(2);
        out.write_int(0);
        assert_eq!(
            KafkaWriterStateSerializer
                .deserialize(2, out.as_slice())
                .unwrap_err()
                .to_string(),
            "Index 2 out of bounds for length 2"
        );
    }

    #[test]
    fn the_text_of_a_state_is_flinks() {
        let state = KafkaWriterState::new(
            "p",
            1,
            4,
            TransactionOwnership::ExplicitByWriterState,
            vec![
                CheckpointTransaction::new("a", 1),
                CheckpointTransaction::new("b", 2),
            ],
        );
        assert_eq!(
            state.to_string(),
            "KafkaWriterState{transactionalIdPrefix='p', ownedSubtaskId=1, totalNumberOfOwnedSubtasks=4, transactionOwnership=EXPLICIT_BY_WRITER_STATE, precommittedTransactionalIds=[CheckpointTransaction{transactionalId='a', checkpointId=1}, CheckpointTransaction{transactionalId='b', checkpointId=2}]}"
        );
    }
}
