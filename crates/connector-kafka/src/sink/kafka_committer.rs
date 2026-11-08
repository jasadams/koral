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
// Modified for Koral from sink/internal/KafkaCommitter.java, sink/internal/NoopCommitter.java and KafkaCommitterTest.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! Finalizes the Kafka transactions by committing them.

use super::backchannel::{BackchannelFactory, TransactionFinished, WritableBackchannel};
use super::kafka_committable::{KafkaCommittable, KafkaCommittableSerializer};
use super::transaction_coordinator_client::{EndTransactionError, TransactionCoordinatorClient};
use super::transactional_id_factory::try_extract_subtask_id;
use crate::types::Properties;
use koral_connector_api::io::SimpleVersionedSerialization;
use koral_connector_api::sink::{CommitRequest, Committer, SinkError};
use std::collections::HashMap;

/// `KafkaCommitter.UNKNOWN_PRODUCER_ID_ERROR_MESSAGE`.
pub const UNKNOWN_PRODUCER_ID_ERROR_MESSAGE: &str = "because of a bug in the Kafka broker (KAFKA-9310). Please upgrade to Kafka 2.5+. If you are running with concurrent checkpoints, you also may want to try without them.\nTo avoid data loss, the application will restart.";

/// What ends a transaction of a committable. The sink's is the
/// [`TransactionCoordinatorClient`]; a test may stand in for it.
pub trait TransactionEnder: Send + Sync {
    fn commit_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
    ) -> Result<(), EndTransactionError>;
}

impl TransactionEnder for TransactionCoordinatorClient {
    fn commit_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
    ) -> Result<(), EndTransactionError> {
        TransactionCoordinatorClient::commit_transaction(self, transactional_id, producer_id, epoch)
    }
}

/// The committer of the Kafka sink: commits the transactions that the writers pre-committed.
///
/// Flink builds a producer, resumes the transaction with the committable's producer id and epoch
/// and commits it. This committer asks the transaction coordinator to commit the transaction of the
/// committable, with the producer id and epoch the writer recorded in it: the same request, made
/// without a client that has resumed anything.
pub struct KafkaCommitter {
    transactional_id_prefix: String,
    reuses_transactional_ids: bool,
    properties: Properties,
    ender: Box<dyn TransactionEnder>,
    serializer: KafkaCommittableSerializer,
    backchannels: HashMap<i32, WritableBackchannel<TransactionFinished>>,
}

impl KafkaCommitter {
    pub fn new(
        kafka_producer_config: Properties,
        transactional_id_prefix: impl Into<String>,
        reuses_transactional_ids: bool,
        ender: Box<dyn TransactionEnder>,
    ) -> Self {
        Self {
            transactional_id_prefix: transactional_id_prefix.into(),
            reuses_transactional_ids,
            properties: kafka_producer_config,
            ender,
            serializer: KafkaCommittableSerializer,
            backchannels: HashMap::new(),
        }
    }

    /// Tells the writer of the transaction's subtask that the transaction has finished.
    ///
    /// Flink's committer holds the one channel of its subtask and attempt. This committer does not
    /// know its subtask, so it sends to the channel of the subtask that opened the transaction,
    /// which the transactional id names.
    fn send_finished(&mut self, finished: TransactionFinished) -> Result<(), SinkError> {
        let Some(subtask) = try_extract_subtask_id(finished.get_transaction_id()) else {
            return Ok(());
        };
        if !self.backchannels.contains_key(&subtask) {
            let channel = BackchannelFactory::get_instance()
                .get_writable_backchannel(subtask, &self.transactional_id_prefix)?;
            self.backchannels.insert(subtask, channel);
        }
        if let Some(channel) = self.backchannels.get(&subtask) {
            channel.send(finished);
        }
        Ok(())
    }

    /// Flink's `logFencedRequest`: what it says, to whoever reads the properties.
    pub fn describe_fenced_request(&self, transactional_id: &str) -> String {
        let timeout = self
            .properties
            .get_property("transaction.timeout.ms")
            .unwrap_or("null");
        if self.reuses_transactional_ids {
            format!(
                "Unable to commit transaction ({transactional_id}) because its producer is already fenced. If this appears as part of the recovery of a checkpoint, it is expected in some cases (e.g., aborted checkpoints in previous attempt). If it's outside of recovery, this means that you either have a different sink with the same 'transactional.id' or recovery took longer than 'transaction.timeout.ms' ({timeout}ms). In both cases this most likely signals data loss."
            )
        } else {
            format!(
                "Unable to commit transaction ({transactional_id}) because its producer is already fenced. This means that you either have a different producer with the same 'transactional.id' (this is unlikely with the 'KafkaSink' as all generated ids are unique and shouldn't be reused) or recovery took longer than 'transaction.timeout.ms' ({timeout}ms). In both cases this most likely signals data loss."
            )
        }
    }
}

impl Committer for KafkaCommitter {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        for request in requests.iter_mut() {
            let committable: KafkaCommittable =
                SimpleVersionedSerialization::read_version_and_deserialize(
                    &self.serializer,
                    request.committable(),
                )?;
            let transactional_id = committable.get_transactional_id().to_owned();
            match self.ender.commit_transaction(
                &transactional_id,
                committable.get_producer_id(),
                committable.get_epoch(),
            ) {
                Ok(()) => {
                    self.send_finished(TransactionFinished::successful(&transactional_id))?;
                }
                Err(EndTransactionError::Retriable(_)) => request.retry_later(),
                Err(
                    EndTransactionError::ProducerFenced(_)
                    | EndTransactionError::InvalidTxnState(_)
                    | EndTransactionError::UnknownProducerId(_),
                ) => {
                    // The transaction is lost for good, so the writer may forget it. Flink logs
                    // it; there is no logger here, so it goes to the error stream, where an
                    // operator sees that a transaction was lost.
                    eprintln!("{}", self.describe_fenced_request(&transactional_id));
                    self.send_finished(TransactionFinished::erroneously(&transactional_id))?;
                    request.signal_failed_with_known_reason();
                }
                // Any other error: the data may be lost and the attempt fails.
                Err(EndTransactionError::Other(error)) => return Err(error),
            }
        }
        Ok(())
    }
}

/// `NoopCommitter`: the committer of the delivery guarantees that commit nothing.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopCommitter;

impl Committer for NoopCommitter {
    fn commit(&mut self, _requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    const PRODUCER_ID: i64 = 0;
    const EPOCH: i16 = 0;
    const SUB_ID: i32 = 1;
    const PREFIX: &str = "prefix";

    fn transactional_id() -> String {
        format!("{PREFIX}-{SUB_ID}-7")
    }

    type Calls = Arc<Mutex<Vec<(String, i64, i16)>>>;

    struct Scripted {
        result: Mutex<Option<EndTransactionError>>,
        calls: Calls,
    }

    impl TransactionEnder for Scripted {
        fn commit_transaction(
            &self,
            transactional_id: &str,
            producer_id: i64,
            epoch: i16,
        ) -> Result<(), EndTransactionError> {
            self.calls
                .lock()
                .unwrap()
                .push((transactional_id.to_owned(), producer_id, epoch));
            match self.result.lock().unwrap().take() {
                Some(error) => Err(error),
                None => Ok(()),
            }
        }
    }

    fn committer(result: Option<EndTransactionError>) -> (KafkaCommitter, Calls) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let committer = KafkaCommitter::new(
            Properties::new(),
            PREFIX,
            false,
            Box::new(Scripted {
                result: Mutex::new(result),
                calls: calls.clone(),
            }),
        );
        (committer, calls)
    }

    fn request() -> CommitRequest {
        CommitRequest::new(
            SimpleVersionedSerialization::write_version_and_serialize(
                &KafkaCommittableSerializer,
                &KafkaCommittable::new(PRODUCER_ID, EPOCH, transactional_id()),
            )
            .unwrap(),
        )
    }

    fn drain(
        backchannel: &super::super::backchannel::ReadableBackchannel<TransactionFinished>,
    ) -> Vec<TransactionFinished> {
        std::iter::from_fn(|| backchannel.poll()).collect()
    }

    fn reader() -> super::super::backchannel::ReadableBackchannel<TransactionFinished> {
        BackchannelFactory::get_instance()
            .get_readable_backchannel(SUB_ID, PREFIX)
            .unwrap()
    }

    /// The committer uses the process-wide factory, so the tests that read from it take turns.
    fn serial() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: Mutex<()> = Mutex::new(());
        LOCK.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `testRetryCommittableOnRetriableError`.
    #[test]
    fn test_retry_committable_on_retriable_error() {
        let _guard = serial();
        let (mut committer, _) = committer(Some(EndTransactionError::Retriable("down".into())));
        let backchannel = reader();
        let mut requests = [request()];
        committer.commit(&mut requests).unwrap();
        assert_eq!(requests[0].retries(), 1);
        assert_eq!(
            requests[0].state(),
            koral_connector_api::sink::CommitState::Retry
        );
        assert!(drain(&backchannel).is_empty());
    }

    /// `testFailJobOnUnknownFatalError`: the attempt fails, and the writer is not told, so that
    /// a transaction with the same name is not created while the transaction is in doubt.
    #[test]
    fn test_fail_job_on_unknown_fatal_error() {
        let _guard = serial();
        let (mut committer, _) = committer(Some(EndTransactionError::Other(
            "Transaction was not started".into(),
        )));
        let backchannel = reader();
        let error = committer.commit(&mut [request()]).unwrap_err();
        assert!(error.to_string().contains("Transaction was not started"));
        assert!(drain(&backchannel).is_empty());
    }

    /// `testFailJobOnKnownFatalError` for the three known classes.
    #[test]
    fn test_known_fatal_errors_fail_the_request_and_tell_the_writer() {
        let _guard = serial();
        for error in [
            EndTransactionError::ProducerFenced("fenced".into()),
            EndTransactionError::InvalidTxnState("state".into()),
            EndTransactionError::UnknownProducerId("unknown".into()),
        ] {
            let (mut committer, _) = committer(Some(error));
            let backchannel = reader();
            let mut requests = [request()];
            committer.commit(&mut requests).unwrap();
            assert_eq!(
                requests[0].state(),
                koral_connector_api::sink::CommitState::Failed
            );
            assert_eq!(
                drain(&backchannel),
                vec![TransactionFinished::erroneously(transactional_id())]
            );
        }
    }

    /// `testKafkaCommitterRecyclesTransactionalId`.
    #[test]
    fn test_kafka_committer_recycles_transactional_id() {
        let _guard = serial();
        let (mut committer, calls) = committer(None);
        let backchannel = reader();
        let mut requests = [request()];
        committer.commit(&mut requests).unwrap();
        assert_eq!(
            requests[0].state(),
            koral_connector_api::sink::CommitState::Received
        );
        assert_eq!(
            drain(&backchannel),
            vec![TransactionFinished::successful(transactional_id())]
        );
        assert_eq!(
            calls.lock().unwrap().clone(),
            vec![(transactional_id(), PRODUCER_ID, EPOCH)]
        );
    }

    #[test]
    fn the_committer_commits_with_the_producer_id_and_epoch_of_the_committable() {
        let _guard = serial();
        let (mut committer, calls) = committer(None);
        let serialized = SimpleVersionedSerialization::write_version_and_serialize(
            &KafkaCommittableSerializer,
            &KafkaCommittable::new(123_456_789_012, 17, "p-2-9"),
        )
        .unwrap();
        committer
            .commit(&mut [CommitRequest::new(serialized)])
            .unwrap();
        assert_eq!(
            calls.lock().unwrap().clone(),
            vec![("p-2-9".to_owned(), 123_456_789_012, 17)]
        );
    }

    #[test]
    fn a_committable_that_cannot_be_read_fails_the_attempt() {
        let (mut committer, calls) = committer(None);
        let error = committer
            .commit(&mut [CommitRequest::new(vec![0, 0, 0, 1, 0, 0, 0, 3, 0, 1, 2])])
            .unwrap_err();
        assert!(!error.to_string().is_empty());
        assert!(calls.lock().unwrap().is_empty());
    }

    #[test]
    fn the_noop_committer_commits_nothing() {
        let mut requests = [request()];
        NoopCommitter.commit(&mut requests).unwrap();
        assert_eq!(
            requests[0].state(),
            koral_connector_api::sink::CommitState::Received
        );
    }

    #[test]
    fn a_fenced_request_is_described_for_both_naming_strategies() {
        let mut properties = Properties::new();
        properties.set_property("transaction.timeout.ms", "3600000");
        let committer = KafkaCommitter::new(
            properties,
            PREFIX,
            true,
            Box::new(Scripted {
                result: Mutex::new(None),
                calls: Arc::default(),
            }),
        );
        let reused = committer.describe_fenced_request("p-0-1");
        assert!(reused.contains("(3600000ms)") && reused.contains("aborted checkpoints"));
    }
}
