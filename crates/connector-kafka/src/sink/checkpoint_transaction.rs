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
// Modified for Koral from sink/internal/CheckpointTransaction.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! A transactional id with the checkpoint it was used for.

use std::fmt;

/// An immutable transactional id and checkpoint id. The writer keeps the transactions that are
/// in flight as these; the checkpoint id subsumes committed transactions. The derived order is
/// `ProducerPoolImpl`'s comparator: the checkpoint id, then the transactional id.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CheckpointTransaction {
    checkpoint_id: i64,
    transactional_id: String,
}

impl CheckpointTransaction {
    pub fn new(transactional_id: impl Into<String>, checkpoint_id: i64) -> Self {
        Self {
            checkpoint_id,
            transactional_id: transactional_id.into(),
        }
    }

    pub fn get_checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    pub fn get_transactional_id(&self) -> &str {
        &self.transactional_id
    }
}

impl fmt::Display for CheckpointTransaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CheckpointTransaction{{transactionalId='{}', checkpointId={}}}",
            self.transactional_id, self.checkpoint_id
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orders_by_checkpoint_then_transactional_id() {
        let mut all = [
            CheckpointTransaction::new("b", 1),
            CheckpointTransaction::new("a", 2),
            CheckpointTransaction::new("a", 1),
        ];
        all.sort();
        assert_eq!(
            all.iter()
                .map(|t| (t.get_checkpoint_id(), t.get_transactional_id()))
                .collect::<Vec<_>>(),
            vec![(1, "a"), (1, "b"), (2, "a")]
        );
    }

    #[test]
    fn to_string_is_flinks() {
        assert_eq!(
            CheckpointTransaction::new("id1", 5).to_string(),
            "CheckpointTransaction{transactionalId='id1', checkpointId=5}"
        );
    }
}
