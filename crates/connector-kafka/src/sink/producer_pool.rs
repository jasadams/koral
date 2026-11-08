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
// Modified for Koral from sink/internal/ProducerPool.java and sink/internal/ProducerPoolImpl.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The transactions the writer has handed to the committer and not heard back about.
//!
//! Flink's `ProducerPoolImpl` keeps the producers of these transactions and recycles a producer
//! for a later transaction once its transaction has finished. A `librdkafka` producer cannot be
//! given a new transactional id, and one whose transaction another process ends cannot be reused,
//! so this port keeps no producers: every transaction has a producer of its own, which is closed
//! when the writer pre-commits the transaction, and the pool only keeps the bookkeeping that
//! Flink puts in the writer state: which transactions are ongoing.

use super::IllegalStateException;
use super::checkpoint_transaction::CheckpointTransaction;
use std::collections::BTreeMap;

/// The ongoing transactions of a writer, by transactional id and by checkpoint.
#[derive(Debug, Default)]
pub struct ProducerPool {
    by_transactional_id: BTreeMap<String, CheckpointTransaction>,
    /// Ordered by checkpoint id, then transactional id.
    transactional_ids_by_checkpoint: BTreeMap<CheckpointTransaction, String>,
}

impl ProducerPool {
    /// `new ProducerPoolImpl(config, init, precommittedTransactions)`: the transactions of the
    /// recovered state are ongoing, without a producer.
    pub fn new(precommitted_transactions: &[CheckpointTransaction]) -> Self {
        let mut pool = Self::default();
        for transaction in precommitted_transactions {
            pool.transactional_ids_by_checkpoint.insert(
                transaction.clone(),
                transaction.get_transactional_id().to_owned(),
            );
            pool.by_transactional_id.insert(
                transaction.get_transactional_id().to_owned(),
                transaction.clone(),
            );
        }
        pool
    }

    /// The bookkeeping of `getTransactionalProducer`: the transaction is ongoing from the moment
    /// its producer exists, because initializing the producer may be interrupted.
    pub fn track(
        &mut self,
        transactional_id: &str,
        checkpoint_id: i64,
    ) -> Result<(), IllegalStateException> {
        let transaction = CheckpointTransaction::new(transactional_id, checkpoint_id);
        if let Some(existing) = self
            .by_transactional_id
            .insert(transactional_id.to_owned(), transaction.clone())
        {
            return Err(IllegalStateException::new(format!(
                "Transaction {transactional_id} already ongoing existing producer {existing}; new producer {transaction}"
            )));
        }
        self.transactional_ids_by_checkpoint
            .insert(transaction, transactional_id.to_owned());
        Ok(())
    }

    /// `recycleByTransactionId`: the committer says that the transaction has finished.
    pub fn recycle_by_transaction_id(&mut self, transactional_id: &str, _success: bool) {
        let Some(entry) = self.by_transactional_id.remove(transactional_id) else {
            // An unmatched transaction is expected during a rescale; the next checkpoint's
            // finished transaction subsumes it.
            return;
        };
        let finished_checkpoint_id = entry.get_checkpoint_id();
        let has_transactions_from_previous_checkpoint = self
            .transactional_ids_by_checkpoint
            .keys()
            .next()
            .is_some_and(|first| first.get_checkpoint_id() != finished_checkpoint_id);
        self.transactional_ids_by_checkpoint.remove(&entry);
        // In rare cases (a non-chained committer or recovery) some transactions are not detected
        // to be finished. Committables are processed in order of the checkpoint id, so a
        // finished transaction of checkpoint C implies that all C' < C are finished. Entries are
        // primarily sorted by checkpoint id.
        if has_transactions_from_previous_checkpoint {
            let subsumed: Vec<CheckpointTransaction> = self
                .transactional_ids_by_checkpoint
                .keys()
                .take_while(|transaction| transaction.get_checkpoint_id() < finished_checkpoint_id)
                .cloned()
                .collect();
            for transaction in subsumed {
                if let Some(id) = self.transactional_ids_by_checkpoint.remove(&transaction) {
                    self.by_transactional_id.remove(&id);
                }
            }
        }
    }

    /// `recycle(producer)`: the transaction of a producer that is not used any more.
    pub fn recycle(&mut self, transactional_id: &str) {
        if let Some(entry) = self.by_transactional_id.remove(transactional_id) {
            self.transactional_ids_by_checkpoint.remove(&entry);
        }
    }

    /// `getOngoingTransactions`, ordered by checkpoint id and then transactional id.
    pub fn get_ongoing_transactions(&self) -> Vec<CheckpointTransaction> {
        self.transactional_ids_by_checkpoint
            .keys()
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(pool: &ProducerPool) -> Vec<(String, i64)> {
        pool.get_ongoing_transactions()
            .iter()
            .map(|t| (t.get_transactional_id().to_owned(), t.get_checkpoint_id()))
            .collect()
    }

    #[test]
    fn recovered_transactions_are_ongoing() {
        let pool = ProducerPool::new(&[
            CheckpointTransaction::new("b", 2),
            CheckpointTransaction::new("a", 1),
        ]);
        assert_eq!(ids(&pool), vec![("a".into(), 1), ("b".into(), 2)]);
    }

    #[test]
    fn a_transaction_that_is_tracked_twice_is_an_illegal_state() {
        let mut pool = ProducerPool::default();
        pool.track("t", 1).unwrap();
        let error = pool.track("t", 2).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Transaction t already ongoing existing producer CheckpointTransaction{transactionalId='t', checkpointId=1}; new producer CheckpointTransaction{transactionalId='t', checkpointId=2}"
        );
    }

    #[test]
    fn a_finished_transaction_leaves_the_ongoing_ones() {
        let mut pool = ProducerPool::default();
        pool.track("a", 1).unwrap();
        pool.track("b", 2).unwrap();
        pool.recycle_by_transaction_id("b", true);
        // the earlier checkpoint's transaction is subsumed by the later one finishing
        assert_eq!(ids(&pool), vec![]);
    }

    #[test]
    fn a_finished_transaction_does_not_subsume_later_ones() {
        let mut pool = ProducerPool::default();
        pool.track("a", 1).unwrap();
        pool.track("b", 2).unwrap();
        pool.recycle_by_transaction_id("a", true);
        assert_eq!(ids(&pool), vec![("b".into(), 2)]);
    }

    #[test]
    fn an_unmatched_transaction_changes_nothing() {
        let mut pool = ProducerPool::default();
        pool.track("a", 1).unwrap();
        pool.recycle_by_transaction_id("other", true);
        assert_eq!(ids(&pool), vec![("a".into(), 1)]);
    }

    #[test]
    fn several_transactions_of_one_checkpoint_are_kept_until_each_finishes() {
        let mut pool = ProducerPool::default();
        pool.track("a", 1).unwrap();
        pool.track("b", 1).unwrap();
        pool.recycle_by_transaction_id("a", false);
        assert_eq!(ids(&pool), vec![("b".into(), 1)]);
    }

    #[test]
    fn recycling_a_producer_forgets_its_transaction() {
        let mut pool = ProducerPool::default();
        pool.track("a", 0).unwrap();
        pool.recycle("a");
        assert_eq!(ids(&pool), vec![]);
        pool.track("a", 0).unwrap();
    }
}
