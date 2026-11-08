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
// Modified for Koral from sink/TransactionNamingStrategy.java and sink/internal/TransactionNamingStrategyImpl.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! How a writer names its transactions.
//!
//! Naming has implications on the resource consumption on the broker, because each unique
//! transaction name requires the broker to keep some metadata in memory for 7 days. All naming
//! strategies use the format `transactionalIdPrefix-subtask-offset` where the offset is
//! calculated differently.

use super::transaction_abort_strategy::TransactionAbortStrategyImpl;
use super::transaction_ownership::TransactionOwnership;
use std::collections::BTreeSet;

/// `TransactionNamingStrategy`: the public strategies, each with its naming implementation and
/// the abort strategy that goes with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TransactionNamingStrategy {
    /// The offset of the transaction name is a monotonically increasing number that mostly
    /// corresponds to the checkpoint id. Wasteful in terms of resource consumption on the
    /// broker; the behaviour of flink-connector-kafka 3.X. Switching to this strategy from
    /// [`Pooling`](Self::Pooling) is not supported.
    Incrementing,
    /// Reuses transaction names. More resource-friendly than [`Incrementing`](Self::Incrementing)
    /// on the broker. It requires Kafka 3.0+ and additional read permissions on the target
    /// topics.
    Pooling,
}

impl TransactionNamingStrategy {
    /// `TransactionNamingStrategy.DEFAULT`: [`Incrementing`](Self::Incrementing).
    pub const DEFAULT: Self = Self::Incrementing;

    /// The abort strategy of this naming strategy.
    pub fn get_abort_impl(self) -> TransactionAbortStrategyImpl {
        match self {
            Self::Incrementing => TransactionAbortStrategyImpl::Probing,
            Self::Pooling => TransactionAbortStrategyImpl::Listing,
        }
    }

    /// The backing implementation of this naming strategy.
    pub fn get_impl(self) -> TransactionNamingStrategyImpl {
        match self {
            Self::Incrementing => TransactionNamingStrategyImpl::Incrementing,
            Self::Pooling => TransactionNamingStrategyImpl::Pooling,
        }
    }

    /// The enum constant's `name()`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Incrementing => "INCREMENTING",
            Self::Pooling => "POOLING",
        }
    }
}

/// Implementation of [`TransactionNamingStrategy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TransactionNamingStrategyImpl {
    Incrementing,
    Pooling,
}

/// Context for the [`TransactionNamingStrategyImpl`]. Flink's context hands out its
/// `FlinkKafkaInternalProducer`; the producer type is the context's.
pub trait TransactionNamingStrategyContext {
    type Producer;
    type Error;

    fn build_transactional_id(&self, offset: i64) -> String;

    fn get_next_checkpoint_id(&self) -> i64;

    fn get_ongoing_transactions(&self) -> &BTreeSet<String>;

    fn get_last_checkpoint_id(&self) -> i64;

    fn get_producer(&mut self, transactional_id: &str) -> Result<Self::Producer, Self::Error>;

    fn recycle(&mut self, producer: Self::Producer);
}

impl TransactionNamingStrategyImpl {
    pub fn requires_known_topics(self) -> bool {
        matches!(self, Self::Pooling)
    }

    pub fn get_ownership(self) -> TransactionOwnership {
        match self {
            Self::Incrementing => TransactionOwnership::ImplicitBySubtaskId,
            Self::Pooling => TransactionOwnership::ExplicitByWriterState,
        }
    }

    /// Returns a producer that will not clash with any ongoing transactions.
    ///
    /// `Incrementing` creates a new producer for each checkpoint, so that new transactions do
    /// not clash with transactions created during previous checkpoints (`initTransactions`
    /// assures that a new producer id and epoch are obtained). In case checkpoints have been
    /// aborted, Flink creates non-consecutive transaction ids, so all gaps are filled with
    /// initialized (empty) transactions.
    pub fn get_transactional_producer<C: TransactionNamingStrategyContext>(
        self,
        context: &mut C,
    ) -> Result<C::Producer, C::Error> {
        match self {
            Self::Incrementing => {
                let expected_checkpoint_id = context.get_next_checkpoint_id();
                let last_checkpoint_id = context.get_last_checkpoint_id();
                assert!(
                    expected_checkpoint_id > last_checkpoint_id,
                    "Expected {expected_checkpoint_id} > {last_checkpoint_id}"
                );
                let mut checkpoint_id = last_checkpoint_id + 1;
                while checkpoint_id < expected_checkpoint_id {
                    let id = context.build_transactional_id(checkpoint_id);
                    let producer = context.get_producer(&id)?;
                    context.recycle(producer);
                    checkpoint_id += 1;
                }
                let id = context.build_transactional_id(expected_checkpoint_id);
                context.get_producer(&id)
            }
            Self::Pooling => {
                let mut offset = 0;
                loop {
                    let candidate = context.build_transactional_id(offset);
                    if !context.get_ongoing_transactions().contains(&candidate) {
                        return context.get_producer(&candidate);
                    }
                    offset += 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Recorder {
        next: i64,
        last: i64,
        ongoing: BTreeSet<String>,
        produced: Vec<String>,
        recycled: Vec<String>,
    }

    impl TransactionNamingStrategyContext for Recorder {
        type Producer = String;
        type Error = String;

        fn build_transactional_id(&self, offset: i64) -> String {
            format!("p-0-{offset}")
        }
        fn get_next_checkpoint_id(&self) -> i64 {
            self.next
        }
        fn get_ongoing_transactions(&self) -> &BTreeSet<String> {
            &self.ongoing
        }
        fn get_last_checkpoint_id(&self) -> i64 {
            self.last
        }
        fn get_producer(&mut self, id: &str) -> Result<String, String> {
            self.produced.push(id.to_owned());
            Ok(id.to_owned())
        }
        fn recycle(&mut self, producer: String) {
            self.recycled.push(producer);
        }
    }

    fn recorder(next: i64, last: i64, ongoing: &[&str]) -> Recorder {
        Recorder {
            next,
            last,
            ongoing: ongoing.iter().map(|id| (*id).to_owned()).collect(),
            produced: vec![],
            recycled: vec![],
        }
    }

    #[test]
    fn the_defaults_and_pairings() {
        assert_eq!(
            TransactionNamingStrategy::DEFAULT,
            TransactionNamingStrategy::Incrementing
        );
        assert_eq!(
            TransactionNamingStrategy::Incrementing.get_abort_impl(),
            TransactionAbortStrategyImpl::Probing
        );
        assert_eq!(
            TransactionNamingStrategy::Pooling.get_abort_impl(),
            TransactionAbortStrategyImpl::Listing
        );
        assert_eq!(
            TransactionNamingStrategy::Incrementing
                .get_impl()
                .get_ownership(),
            TransactionOwnership::ImplicitBySubtaskId
        );
        assert_eq!(
            TransactionNamingStrategy::Pooling
                .get_impl()
                .get_ownership(),
            TransactionOwnership::ExplicitByWriterState
        );
        assert!(!TransactionNamingStrategyImpl::Incrementing.requires_known_topics());
        assert!(TransactionNamingStrategyImpl::Pooling.requires_known_topics());
    }

    #[test]
    fn incrementing_uses_the_next_checkpoint_id() {
        let mut c = recorder(4, 3, &[]);
        let producer = TransactionNamingStrategyImpl::Incrementing
            .get_transactional_producer(&mut c)
            .unwrap();
        assert_eq!(producer, "p-0-4");
        assert!(c.recycled.is_empty());
    }

    #[test]
    fn incrementing_initializes_the_gap_left_by_aborted_checkpoints() {
        let mut c = recorder(6, 3, &[]);
        let producer = TransactionNamingStrategyImpl::Incrementing
            .get_transactional_producer(&mut c)
            .unwrap();
        assert_eq!(producer, "p-0-6");
        assert_eq!(c.produced, vec!["p-0-4", "p-0-5", "p-0-6"]);
        assert_eq!(c.recycled, vec!["p-0-4", "p-0-5"]);
    }

    #[test]
    #[should_panic(expected = "Expected 3 > 3")]
    fn incrementing_requires_a_later_checkpoint() {
        let mut c = recorder(3, 3, &[]);
        let _ = TransactionNamingStrategyImpl::Incrementing.get_transactional_producer(&mut c);
    }

    #[test]
    fn pooling_takes_the_first_offset_that_is_not_ongoing() {
        let mut c = recorder(9, 8, &["p-0-0", "p-0-1", "p-0-3"]);
        let producer = TransactionNamingStrategyImpl::Pooling
            .get_transactional_producer(&mut c)
            .unwrap();
        assert_eq!(producer, "p-0-2");
        assert_eq!(c.produced, vec!["p-0-2"]);
    }

    #[test]
    fn a_producer_that_cannot_be_created_is_the_error() {
        struct Failing(Recorder);
        impl TransactionNamingStrategyContext for Failing {
            type Producer = String;
            type Error = String;
            fn build_transactional_id(&self, offset: i64) -> String {
                self.0.build_transactional_id(offset)
            }
            fn get_next_checkpoint_id(&self) -> i64 {
                self.0.next
            }
            fn get_ongoing_transactions(&self) -> &BTreeSet<String> {
                &self.0.ongoing
            }
            fn get_last_checkpoint_id(&self) -> i64 {
                self.0.last
            }
            fn get_producer(&mut self, _: &str) -> Result<String, String> {
                Err("init_transactions failed".to_owned())
            }
            fn recycle(&mut self, _: String) {}
        }
        let error = TransactionNamingStrategyImpl::Incrementing
            .get_transactional_producer(&mut Failing(recorder(2, 1, &[])))
            .unwrap_err();
        assert_eq!(error, "init_transactions failed");
    }
}
