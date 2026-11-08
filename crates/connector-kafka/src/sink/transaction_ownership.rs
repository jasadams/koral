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
// Modified for Koral from sink/internal/TransactionOwnership.java and its tests
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! Who owns which Kafka transaction.
//!
//! A subtask that owns a transactional id is responsible for committing and aborting the
//! transactions having that id. Only that subtask may create new ids. Transactional ids have the
//! form `transactionalIdPrefix-subtaskId-counter`: the prefix is given by the user, the subtask
//! id is defined by the ownership model and the counter by the transaction naming strategy.
//!
//! For all strategies ownership is extrapolated for subtask ids beyond the currently known
//! subtasks. This is necessary for intermediate upscaling where no checkpoint has been taken:
//! an application that checkpointed with 3 subtasks is upscaled to 5 and fails, and is resumed
//! from the checkpoint with 3 subtasks again; these 3 must take ownership of the remaining 2.

use super::IllegalStateException;
use super::kafka_writer_state::{KafkaWriterState, UNKNOWN, collection_to_string};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TransactionOwnership {
    /// The ownership is determined by the current subtask id. Ownership is extrapolated by
    /// extracting the original subtask id of the ongoing transactions and applying modulo on the
    /// current parallelism.
    ImplicitBySubtaskId,
    /// The ownership is determined by the writer state that is recovered. Each writer may have
    /// several states each with a different subtask id (when downscaling). The maximum
    /// parallelism that has been observed is stored in the state and used to extrapolate
    /// ownership.
    ///
    /// The model assumes that state is assigned first to lower subtask ids and then to higher
    /// ones (in the upscaling case from oldP to newP only tasks `[0; oldP)` are assigned) and
    /// that it is uniformly assigned (in the upscaling case none has more than one state).
    ExplicitByWriterState,
}

impl TransactionOwnership {
    /// The enum constant's `ordinal()`.
    pub fn ordinal(self) -> i32 {
        match self {
            Self::ImplicitBySubtaskId => 0,
            Self::ExplicitByWriterState => 1,
        }
    }

    /// `values()[ordinal]`.
    pub fn from_ordinal(ordinal: i32) -> Option<Self> {
        match ordinal {
            0 => Some(Self::ImplicitBySubtaskId),
            1 => Some(Self::ExplicitByWriterState),
            _ => None,
        }
    }

    /// The enum constant's `name()`.
    pub fn name(self) -> &'static str {
        match self {
            Self::ImplicitBySubtaskId => "IMPLICIT_BY_SUBTASK_ID",
            Self::ExplicitByWriterState => "EXPLICIT_BY_WRITER_STATE",
        }
    }

    /// Returns the owned subtask ids for this subtask.
    pub fn get_owned_subtask_ids(
        self,
        current_subtask_id: i32,
        _current_parallelism: i32,
        recovered_states: &[KafkaWriterState],
    ) -> Result<Vec<i32>, IllegalStateException> {
        match self {
            Self::ImplicitBySubtaskId => {
                if !recovered_states.is_empty() {
                    self.check_for_migration(recovered_states)?;
                }
                Ok(vec![current_subtask_id])
            }
            Self::ExplicitByWriterState => {
                if recovered_states.is_empty() {
                    return Ok(vec![current_subtask_id]);
                }
                let mut owned_subtask_ids: Vec<i32> = recovered_states
                    .iter()
                    .map(KafkaWriterState::get_owned_subtask_id)
                    .collect();
                owned_subtask_ids.sort_unstable();
                assert_known(owned_subtask_ids[0])?;
                let max_parallelism = recovered_states[0].get_total_number_of_owned_subtasks();
                // Assumption of the ownership model: state is distributed consecutively across
                // the subtasks starting with subtask 0.
                if current_subtask_id >= max_parallelism {
                    return Err(IllegalStateException::new(
                        "State not consecutively assigned",
                    ));
                }
                Ok(owned_subtask_ids)
            }
        }
    }

    /// Returns the total number of owned subtasks across all subtasks.
    pub fn get_total_number_of_owned_subtasks(
        self,
        _current_subtask_id: i32,
        current_parallelism: i32,
        recovered_states: &[KafkaWriterState],
    ) -> Result<i32, IllegalStateException> {
        match self {
            Self::ImplicitBySubtaskId => Ok(current_parallelism),
            Self::ExplicitByWriterState => {
                if recovered_states.is_empty() {
                    return Ok(current_parallelism);
                }
                let num_subtasks: BTreeSet<i32> = recovered_states
                    .iter()
                    .map(KafkaWriterState::get_total_number_of_owned_subtasks)
                    .collect();
                if num_subtasks.len() != 1 {
                    return Err(IllegalStateException::new(format!(
                        "Writer states not in sync {}",
                        collection_to_string(recovered_states)
                    )));
                }
                let total_number_of_owned_subtasks = *num_subtasks.iter().next().unwrap_or(&0);
                assert_known(total_number_of_owned_subtasks)?;
                if current_parallelism >= total_number_of_owned_subtasks
                    && recovered_states.len() != 1
                {
                    // Assumption of the ownership model: state is distributed consecutively
                    // across the subtasks starting with subtask 0.
                    return Err(IllegalStateException::new("Not uniformly assigned"));
                }
                Ok(total_number_of_owned_subtasks.max(current_parallelism))
            }
        }
    }

    fn check_for_migration(
        self,
        recovered_states: &[KafkaWriterState],
    ) -> Result<(), IllegalStateException> {
        let old_ownership = recovered_states[0].get_transaction_ownership();
        if old_ownership != self {
            return Err(IllegalStateException::new(
                "Attempted to switch the transaction naming strategy back to INCREMENTING which may result in data loss.",
            ));
        }
        Ok(())
    }
}

fn assert_known(ownership_value: i32) -> Result<(), IllegalStateException> {
    if ownership_value == UNKNOWN {
        return Err(IllegalStateException::new(
            "Attempted to migrate from flink-connector-kafka 3.X directly to a naming strategy that uses the new writer state. Please first migrate to a flink-connector-kafka 4.X with INCREMENTING.",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIX: &str = "prefix";

    fn state(owned: i32, total: i32, ownership: TransactionOwnership) -> KafkaWriterState {
        KafkaWriterState::new(PREFIX, owned, total, ownership, vec![])
    }

    fn sorted(mut ids: Vec<i32>) -> Vec<i32> {
        ids.sort_unstable();
        ids
    }

    mod implicit {
        use super::*;
        const OWNERSHIP: TransactionOwnership = TransactionOwnership::ImplicitBySubtaskId;

        #[test]
        fn test_no_recovered_states() {
            assert_eq!(OWNERSHIP.get_owned_subtask_ids(2, 4, &[]).unwrap(), vec![2]);
            assert_eq!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(2, 4, &[])
                    .unwrap(),
                4
            );
        }

        #[test]
        fn test_one_recovered_state_with_unknown_values() {
            let states = [state(UNKNOWN, UNKNOWN, OWNERSHIP)];
            assert_eq!(
                OWNERSHIP.get_owned_subtask_ids(2, 4, &states).unwrap(),
                vec![2]
            );
            assert_eq!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(2, 4, &states)
                    .unwrap(),
                4
            );
        }

        #[test]
        fn test_one_recovered_state() {
            let states = [state(1, 2, OWNERSHIP)];
            assert_eq!(
                OWNERSHIP.get_owned_subtask_ids(2, 4, &states).unwrap(),
                vec![2]
            );
            assert_eq!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(2, 4, &states)
                    .unwrap(),
                4
            );
        }

        #[test]
        fn test_one_recovered_state_from_pooling_with_downscaling() {
            let states = [state(1, 2, TransactionOwnership::ExplicitByWriterState)];
            let error = OWNERSHIP.get_owned_subtask_ids(2, 3, &states).unwrap_err();
            assert!(error.to_string().contains(
                "Attempted to switch the transaction naming strategy back to INCREMENTING"
            ));
        }

        #[test]
        fn test_two_recovered_states() {
            let states = [state(1, 4, OWNERSHIP), state(3, 4, OWNERSHIP)];
            assert_eq!(
                OWNERSHIP.get_owned_subtask_ids(2, 3, &states).unwrap(),
                vec![2]
            );
            assert_eq!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(2, 3, &states)
                    .unwrap(),
                3
            );
        }

        #[test]
        fn test_two_recovered_states_from_pooling() {
            let states = [
                state(1, 4, TransactionOwnership::ExplicitByWriterState),
                state(3, 4, TransactionOwnership::ExplicitByWriterState),
            ];
            let error = OWNERSHIP.get_owned_subtask_ids(2, 3, &states).unwrap_err();
            assert!(error.to_string().contains(
                "Attempted to switch the transaction naming strategy back to INCREMENTING"
            ));
        }
    }

    mod explicit {
        use super::*;
        const OWNERSHIP: TransactionOwnership = TransactionOwnership::ExplicitByWriterState;

        #[test]
        fn test_no_recovered_states() {
            assert_eq!(OWNERSHIP.get_owned_subtask_ids(2, 4, &[]).unwrap(), vec![2]);
            assert_eq!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(2, 4, &[])
                    .unwrap(),
                4
            );
        }

        #[test]
        fn test_one_recovered_state_with_unknown_values() {
            let states = [state(UNKNOWN, UNKNOWN, OWNERSHIP)];
            assert!(
                OWNERSHIP
                    .get_owned_subtask_ids(2, 4, &states)
                    .unwrap_err()
                    .to_string()
                    .contains("migrate")
            );
            assert!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(2, 4, &states)
                    .unwrap_err()
                    .to_string()
                    .contains("migrate")
            );
        }

        #[test]
        fn test_one_recovered_state() {
            let states = [state(1, 4, OWNERSHIP)];
            assert_eq!(
                OWNERSHIP.get_owned_subtask_ids(2, 3, &states).unwrap(),
                vec![1]
            );
            assert_eq!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(2, 3, &states)
                    .unwrap(),
                4
            );
        }

        #[test]
        fn test_non_consecutive() {
            let states = [state(1, 2, OWNERSHIP)];
            assert!(
                OWNERSHIP
                    .get_owned_subtask_ids(3, 4, &states)
                    .unwrap_err()
                    .to_string()
                    .contains("State not consecutively assigned")
            );
            assert_eq!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(3, 4, &states)
                    .unwrap(),
                4
            );
        }

        #[test]
        fn test_non_uniform() {
            let states = [state(1, 4, OWNERSHIP), state(3, 4, OWNERSHIP)];
            assert_eq!(
                sorted(OWNERSHIP.get_owned_subtask_ids(3, 4, &states).unwrap()),
                vec![1, 3]
            );
            assert!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(3, 4, &states)
                    .unwrap_err()
                    .to_string()
                    .contains("Not uniformly assigned")
            );
        }

        #[test]
        fn test_two_recovered_states() {
            let states = [state(1, 4, OWNERSHIP), state(3, 4, OWNERSHIP)];
            assert_eq!(
                sorted(OWNERSHIP.get_owned_subtask_ids(2, 3, &states).unwrap()),
                vec![1, 3]
            );
            assert_eq!(
                OWNERSHIP
                    .get_total_number_of_owned_subtasks(2, 3, &states)
                    .unwrap(),
                4
            );
        }

        #[test]
        fn states_that_disagree_on_the_total_are_not_in_sync() {
            let states = [state(1, 4, OWNERSHIP), state(3, 6, OWNERSHIP)];
            let error = OWNERSHIP
                .get_total_number_of_owned_subtasks(2, 3, &states)
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .starts_with("Writer states not in sync [KafkaWriterState{")
            );
        }
    }
}
