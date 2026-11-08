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
// Modified for Koral from sink/internal/TransactionAbortStrategyImpl.java and its tests
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! How a writer aborts the transactions a previous run left open.

use super::transactional_id_factory::build_transactional_id;
use koral_connector_api::SinkError;
use std::collections::BTreeSet;

/// Implementations of an abort strategy for transactions left over from previous runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TransactionAbortStrategyImpl {
    /// Starts with aborting a set of known transactional ids from the recovered state and then
    /// continues guessing if more transactions may have been opened between this run and the
    /// last successful checkpoint. This also accounts for rescaling in between the attempts.
    ///
    /// The probing is not side-effect free, which leads to an ever-increasing search space for the
    /// next probing attempt in case of a restart loop. It fixes itself on the next successful
    /// checkpoints. Use it only with a strict restart policy.
    Probing,
    /// Lists the open transactions of the target topics and aborts those this subtask owns.
    Listing,
}

/// Context for the [`TransactionAbortStrategyImpl`].
///
/// Flink's `getTransactionAborter()` returns a function; here the context aborts itself, because
/// a strategy that holds the aborter would hold the context mutably while it reads from it.
pub trait TransactionAbortStrategyContext {
    /// Returns the list of all open transactions for the topics retrieved through introspection.
    fn get_open_transactions_for_topics(&mut self) -> Result<Vec<String>, SinkError>;

    fn get_current_subtask_id(&self) -> i32;

    fn get_current_parallelism(&self) -> i32;

    /// A subtask must abort transactions that it owns and must not abort any transaction that it
    /// does not own. The writer state holds the old subtask id and the maximum parallelism when
    /// it was snapshotted; on recovery the new assignee takes the ownership; a downscale gives
    /// one subtask several old ids; intermediate attempts may produce transactions above the
    /// current parallelism, whose ids are distributed round robin using modulo.
    fn owns_transactional_id(&self, transactional_id: &str) -> bool;

    fn get_prefixes_to_abort(&self) -> &BTreeSet<String>;

    /// The transactional ids that must not be aborted because they are part of the committer
    /// state.
    fn get_precommitted_transactional_ids(&self) -> &BTreeSet<String>;

    fn get_start_checkpoint_id(&self) -> i64;

    /// `getTransactionAborter().abortTransaction(transactionalId)`: aborts the transaction and
    /// returns the epoch of the producer that did; an epoch of 0 says the id was unused before.
    fn abort_transaction(&mut self, transactional_id: &str) -> Result<i32, SinkError>;
}

impl TransactionAbortStrategyImpl {
    /// Aborts all transactions that have been created by this subtask in a previous run.
    pub fn abort_transactions(
        self,
        context: &mut dyn TransactionAbortStrategyContext,
    ) -> Result<(), SinkError> {
        match self {
            Self::Probing => {
                let prefixes: Vec<String> =
                    context.get_prefixes_to_abort().iter().cloned().collect();
                for prefix in &prefixes {
                    abort_transactions_with_prefix(prefix, context)?;
                }
                Ok(())
            }
            Self::Listing => {
                let open_transactions_for_topics = context.get_open_transactions_for_topics()?;
                if open_transactions_for_topics.is_empty() {
                    return Ok(());
                }
                let open_transactions_for_subtask: Vec<&String> = open_transactions_for_topics
                    .iter()
                    // ignore transactions from other applications
                    .filter(|name| has_known_prefix(name, &*context))
                    // look only at transactions owned by this subtask
                    .filter(|name| context.owns_transactional_id(name))
                    .collect();
                // look only at transactions coming from this application;
                // remove transactions that are owned by the committer
                for name in open_transactions_for_subtask {
                    if context.get_precommitted_transactional_ids().contains(name) {
                        continue;
                    }
                    context.abort_transaction(name)?;
                }
                Ok(())
            }
        }
    }

    /// The enum constant's `name()`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Probing => "PROBING",
            Self::Listing => "LISTING",
        }
    }
}

fn has_known_prefix(name: &str, context: &dyn TransactionAbortStrategyContext) -> bool {
    context
        .get_prefixes_to_abort()
        .iter()
        .any(|prefix| name.starts_with(prefix.as_str()))
}

/// Aborts all transactions that have been created by this subtask in a previous run, and those
/// of subtasks that may have been removed by downscaling.
///
/// When Flink downscales X subtasks to Y subtasks, subtask i is responsible for cleaning all
/// subtasks j in `[0; X)` where `j % Y = i`. Downscaling to 2, subtask 0 cleans all even and
/// subtask 1 all odd subtasks.
fn abort_transactions_with_prefix(
    prefix: &str,
    context: &mut dyn TransactionAbortStrategyContext,
) -> Result<(), SinkError> {
    let mut subtask_id = context.get_current_subtask_id();
    loop {
        if abort_transaction_of_subtask(prefix, subtask_id, context)? == 0 {
            // If no transaction was aborted for the current subtask, assume that no such subtask
            // existed and no subtask with a higher number either.
            return Ok(());
        }
        // Java `int` arithmetic
        subtask_id = subtask_id.wrapping_add(context.get_current_parallelism());
    }
}

/// Aborts all transactions that have been created by a subtask in a previous run after the given
/// checkpoint id. Transaction ids are assumed to be used consecutively, so it stops as soon as it
/// notices that a particular transaction id was unused.
fn abort_transaction_of_subtask(
    prefix: &str,
    subtask_id: i32,
    context: &mut dyn TransactionAbortStrategyContext,
) -> Result<i32, SinkError> {
    let mut num_transaction_aborted = 0;
    let mut checkpoint_id = context.get_start_checkpoint_id();
    loop {
        // initTransactions fences all old transactions with the same id by bumping the epoch
        let transactional_id = build_transactional_id(prefix, subtask_id, checkpoint_id);
        let epoch = context.abort_transaction(&transactional_id)?;
        // An epoch of 0 indicates that the id was unused before. The check works beyond
        // transaction log timeouts and depends only on the retention of the transaction topic
        // (typically 7d): a transaction that is not in that topic any more is not lingering
        // either. It ceases to work only if the transaction log timeout equals the topic
        // retention and the application was not restarted for that period; then the first
        // transactions vanish from the topic while later ones still linger until Kafka cleans
        // them up.
        if epoch == 0 {
            return Ok(num_transaction_aborted);
        }
        checkpoint_id += 1;
        num_transaction_aborted += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::super::transactional_id_factory::extract_subtask_id;
    use super::*;

    const PREFIX: &str = "prefix";
    /// `CheckpointIDCounter.INITIAL_CHECKPOINT_ID`.
    const INITIAL_CHECKPOINT_ID: i64 = 1;

    struct TestContext {
        owned_subtask_ids: BTreeSet<i32>,
        precommitted_transactional_ids: BTreeSet<String>,
        aborted_transactions: Vec<String>,
        open_transactional_ids: Vec<String>,
        current_subtask_id: i32,
        current_parallelism: i32,
        max_parallelism: i32,
        prefix: String,
        prefixes_to_abort: BTreeSet<String>,
        start_checkpoint_id: i64,
    }

    impl TestContext {
        fn new() -> Self {
            Self {
                owned_subtask_ids: BTreeSet::new(),
                precommitted_transactional_ids: BTreeSet::new(),
                aborted_transactions: Vec::new(),
                open_transactional_ids: Vec::new(),
                current_subtask_id: 0,
                current_parallelism: 0,
                max_parallelism: 0,
                prefix: PREFIX.to_owned(),
                prefixes_to_abort: BTreeSet::from([PREFIX.to_owned()]),
                start_checkpoint_id: INITIAL_CHECKPOINT_ID,
            }
        }

        fn add_precommitted_transactional_ids(
            &mut self,
            old_subtask_id: i32,
            checkpoint_id: i64,
        ) -> String {
            let transactional_id = self.add_open_transaction(old_subtask_id, checkpoint_id);
            self.precommitted_transactional_ids
                .insert(transactional_id.clone());
            transactional_id
        }

        fn add_open_transaction(&mut self, old_subtask_id: i32, checkpoint_id: i64) -> String {
            let transactional_id =
                build_transactional_id(&self.prefix, old_subtask_id, checkpoint_id);
            self.open_transactional_ids.push(transactional_id.clone());
            transactional_id
        }

        fn set_subtask_id_and_parallelism(&mut self, subtask_id: i32, parallelism: i32) {
            self.current_subtask_id = subtask_id;
            self.current_parallelism = parallelism;
        }

        /// `setOwnedSubtaskIdsAndMaxParallelism(int...)`: all but the last are owned subtask ids,
        /// the last is the maximum parallelism.
        fn set_owned_subtask_ids_and_max_parallelism(&mut self, values: &[i32]) {
            let (max, owned) = values.split_last().unwrap();
            self.owned_subtask_ids.extend(owned.iter().copied());
            self.max_parallelism = *max;
        }

        fn aborted_sorted(&self) -> Vec<String> {
            let mut aborted = self.aborted_transactions.clone();
            aborted.sort();
            aborted
        }
    }

    impl TransactionAbortStrategyContext for TestContext {
        fn get_open_transactions_for_topics(&mut self) -> Result<Vec<String>, SinkError> {
            Ok(self.open_transactional_ids.clone())
        }

        fn get_current_subtask_id(&self) -> i32 {
            self.current_subtask_id
        }

        fn get_current_parallelism(&self) -> i32 {
            self.current_parallelism
        }

        fn owns_transactional_id(&self, transactional_id: &str) -> bool {
            self.owned_subtask_ids
                .contains(&(extract_subtask_id(transactional_id) % self.max_parallelism))
        }

        fn get_prefixes_to_abort(&self) -> &BTreeSet<String> {
            &self.prefixes_to_abort
        }

        fn get_precommitted_transactional_ids(&self) -> &BTreeSet<String> {
            &self.precommitted_transactional_ids
        }

        fn get_start_checkpoint_id(&self) -> i64 {
            self.start_checkpoint_id
        }

        fn abort_transaction(&mut self, transactional_id: &str) -> Result<i32, SinkError> {
            self.aborted_transactions.push(transactional_id.to_owned());
            Ok(0)
        }
    }

    fn expected(ids: &[&String]) -> Vec<String> {
        let mut ids: Vec<String> = ids.iter().map(|id| (*id).clone()).collect();
        ids.sort();
        ids
    }

    /// `TransactionAbortStrategyImplTest.Listing.testDownscale`.
    #[test]
    fn listing_test_downscale() {
        let mut c = TestContext::new();
        c.set_subtask_id_and_parallelism(0, 2);
        c.set_owned_subtask_ids_and_max_parallelism(&[0, 1, 4]);
        c.add_precommitted_transactional_ids(0, 1);
        c.add_precommitted_transactional_ids(1, 1);
        c.add_open_transaction(2, 1); // not owned
        let t02 = c.add_open_transaction(0, 2);
        let t12 = c.add_open_transaction(1, 2);
        c.add_open_transaction(2, 2); // not owned
        TransactionAbortStrategyImpl::Listing
            .abort_transactions(&mut c)
            .unwrap();
        assert_eq!(c.aborted_sorted(), expected(&[&t02, &t12]));
    }

    /// `Listing.testDownscaleWithUnsafeTransactionalIds`.
    #[test]
    fn listing_test_downscale_with_unsafe_transactional_ids() {
        let mut c = TestContext::new();
        c.set_subtask_id_and_parallelism(1, 2);
        c.set_owned_subtask_ids_and_max_parallelism(&[2, 3, 4]);
        c.add_open_transaction(1, 1); // not owned
        c.add_precommitted_transactional_ids(2, 1);
        c.add_precommitted_transactional_ids(3, 1);
        c.add_open_transaction(1, 2); // not owned
        let t22 = c.add_open_transaction(2, 2);
        let t32 = c.add_open_transaction(3, 2);
        TransactionAbortStrategyImpl::Listing
            .abort_transactions(&mut c)
            .unwrap();
        assert_eq!(c.aborted_sorted(), expected(&[&t22, &t32]));
    }

    /// `Listing.testDownscaleWithIntermediateUpscale`.
    #[test]
    fn listing_test_downscale_with_intermediate_upscale() {
        let mut c = TestContext::new();
        c.set_subtask_id_and_parallelism(0, 2);
        c.set_owned_subtask_ids_and_max_parallelism(&[0, 1, 4]);
        c.add_precommitted_transactional_ids(0, 1);
        c.add_precommitted_transactional_ids(1, 1);
        let t02 = c.add_open_transaction(0, 2);
        let t12 = c.add_open_transaction(1, 2);
        let t52 = c.add_open_transaction(5, 2);
        c.add_open_transaction(6, 2); // not owned
        TransactionAbortStrategyImpl::Listing
            .abort_transactions(&mut c)
            .unwrap();
        assert_eq!(c.aborted_sorted(), expected(&[&t02, &t12, &t52]));
    }

    /// `Listing.testUpscale`.
    #[test]
    fn listing_test_upscale() {
        let mut c = TestContext::new();
        c.set_subtask_id_and_parallelism(0, 4);
        c.set_owned_subtask_ids_and_max_parallelism(&[0, 2]);
        c.add_precommitted_transactional_ids(0, 1);
        c.add_open_transaction(1, 1); // not owned
        let t02 = c.add_open_transaction(0, 2);
        c.add_open_transaction(1, 2); // not owned
        TransactionAbortStrategyImpl::Listing
            .abort_transactions(&mut c)
            .unwrap();
        assert_eq!(c.aborted_sorted(), expected(&[&t02]));
    }

    /// `Listing.testUpscaleWithIntermediateUpscale`.
    #[test]
    fn listing_test_upscale_with_intermediate_upscale() {
        let mut c = TestContext::new();
        c.set_subtask_id_and_parallelism(0, 4);
        c.set_owned_subtask_ids_and_max_parallelism(&[0, 2]);
        c.add_precommitted_transactional_ids(0, 1);
        let t02 = c.add_open_transaction(0, 2);
        let t42 = c.add_open_transaction(4, 2);
        c.add_open_transaction(5, 2); // not owned
        TransactionAbortStrategyImpl::Listing
            .abort_transactions(&mut c)
            .unwrap();
        assert_eq!(c.aborted_sorted(), expected(&[&t02, &t42]));
    }

    /// `Listing.testUpscaleWithNoState`.
    #[test]
    fn listing_test_upscale_with_no_state() {
        let mut c = TestContext::new();
        c.set_subtask_id_and_parallelism(3, 4);
        c.set_owned_subtask_ids_and_max_parallelism(&[3, 4]);
        let t31 = c.add_open_transaction(3, 1);
        let t32 = c.add_open_transaction(3, 2);
        TransactionAbortStrategyImpl::Listing
            .abort_transactions(&mut c)
            .unwrap();
        assert_eq!(c.aborted_sorted(), expected(&[&t31, &t32]));
    }

    #[test]
    fn listing_ignores_transactions_of_other_applications() {
        let mut c = TestContext::new();
        c.set_subtask_id_and_parallelism(0, 1);
        c.set_owned_subtask_ids_and_max_parallelism(&[0, 1]);
        c.open_transactional_ids.push("other-0-1".to_owned());
        let ours = c.add_open_transaction(0, 1);
        TransactionAbortStrategyImpl::Listing
            .abort_transactions(&mut c)
            .unwrap();
        assert_eq!(c.aborted_transactions, vec![ours]);
    }

    /// An aborter that reports a growing epoch for the first ids of each subtask and 0 after.
    struct Probe {
        base: TestContext,
        /// transaction ids that were used before (answer with epoch 1)
        used: BTreeSet<String>,
    }

    impl TransactionAbortStrategyContext for Probe {
        fn get_open_transactions_for_topics(&mut self) -> Result<Vec<String>, SinkError> {
            self.base.get_open_transactions_for_topics()
        }
        fn get_current_subtask_id(&self) -> i32 {
            self.base.current_subtask_id
        }
        fn get_current_parallelism(&self) -> i32 {
            self.base.current_parallelism
        }
        fn owns_transactional_id(&self, id: &str) -> bool {
            self.base.owns_transactional_id(id)
        }
        fn get_prefixes_to_abort(&self) -> &BTreeSet<String> {
            &self.base.prefixes_to_abort
        }
        fn get_precommitted_transactional_ids(&self) -> &BTreeSet<String> {
            &self.base.precommitted_transactional_ids
        }
        fn get_start_checkpoint_id(&self) -> i64 {
            self.base.start_checkpoint_id
        }
        fn abort_transaction(&mut self, id: &str) -> Result<i32, SinkError> {
            self.base.aborted_transactions.push(id.to_owned());
            Ok(i32::from(self.used.contains(id)))
        }
    }

    fn probe(subtask: i32, parallelism: i32, start: i64, used: &[&str]) -> Probe {
        let mut base = TestContext::new();
        base.set_subtask_id_and_parallelism(subtask, parallelism);
        base.start_checkpoint_id = start;
        Probe {
            base,
            used: used.iter().map(|id| (*id).to_owned()).collect(),
        }
    }

    #[test]
    fn probing_aborts_consecutive_ids_until_one_is_unused_and_then_the_next_subtask() {
        // Subtask 0 of 2 owns 0, 2, ...: it aborts prefix-0-5, -6 (used) then -7 (unused); then
        // subtask 2: prefix-2-5 (used), -6 (unused); then subtask 4: prefix-4-5 (unused): stop.
        let mut p = probe(0, 2, 5, &["prefix-0-5", "prefix-0-6", "prefix-2-5"]);
        TransactionAbortStrategyImpl::Probing
            .abort_transactions(&mut p)
            .unwrap();
        assert_eq!(
            p.base.aborted_transactions,
            vec![
                "prefix-0-5",
                "prefix-0-6",
                "prefix-0-7",
                "prefix-2-5",
                "prefix-2-6",
                "prefix-4-5"
            ]
        );
    }

    #[test]
    fn probing_stops_at_once_when_the_first_id_was_never_used() {
        let mut p = probe(1, 3, 1, &[]);
        TransactionAbortStrategyImpl::Probing
            .abort_transactions(&mut p)
            .unwrap();
        assert_eq!(p.base.aborted_transactions, vec!["prefix-1-1"]);
    }

    #[test]
    fn probing_visits_every_prefix_to_abort() {
        let mut p = probe(0, 1, 1, &[]);
        p.base.prefixes_to_abort.insert("old".to_owned());
        TransactionAbortStrategyImpl::Probing
            .abort_transactions(&mut p)
            .unwrap();
        assert_eq!(p.base.aborted_transactions, vec!["old-0-1", "prefix-0-1"]);
    }

    #[test]
    fn an_abort_that_fails_fails_the_strategy() {
        struct Failing;
        impl TransactionAbortStrategyContext for Failing {
            fn get_open_transactions_for_topics(&mut self) -> Result<Vec<String>, SinkError> {
                Ok(vec![])
            }
            fn get_current_subtask_id(&self) -> i32 {
                0
            }
            fn get_current_parallelism(&self) -> i32 {
                1
            }
            fn owns_transactional_id(&self, _: &str) -> bool {
                true
            }
            fn get_prefixes_to_abort(&self) -> &BTreeSet<String> {
                static EMPTY: std::sync::OnceLock<BTreeSet<String>> = std::sync::OnceLock::new();
                EMPTY.get_or_init(|| BTreeSet::from(["p".to_owned()]))
            }
            fn get_precommitted_transactional_ids(&self) -> &BTreeSet<String> {
                static EMPTY: std::sync::OnceLock<BTreeSet<String>> = std::sync::OnceLock::new();
                EMPTY.get_or_init(BTreeSet::new)
            }
            fn get_start_checkpoint_id(&self) -> i64 {
                1
            }
            fn abort_transaction(&mut self, _: &str) -> Result<i32, SinkError> {
                Err("the broker is down".into())
            }
        }
        let error = TransactionAbortStrategyImpl::Probing
            .abort_transactions(&mut Failing)
            .unwrap_err();
        assert_eq!(error.to_string(), "the broker is down");
    }
}
