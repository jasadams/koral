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
// Modified for Koral from sink/ExactlyOnceKafkaWriter.java and its tests
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! Writes records to Kafka in transactions that are committed when a checkpoint completes.

use super::IllegalStateException;
use super::backchannel::{BackchannelFactory, ReadableBackchannel, TransactionFinished};
use super::checkpoint_transaction::CheckpointTransaction;
use super::delivery_guarantee::DeliveryGuarantee;
use super::flink_kafka_internal_producer::{DeliveryCallback, FlinkKafkaInternalProducer};
use super::kafka_committable::KafkaCommittable;
use super::kafka_writer::{CausedError, KafkaWriter, PrecommittingStatefulSinkWriter};
use super::kafka_writer_state::KafkaWriterState;
use super::producer_pool::ProducerPool;
use super::record_serialization_schema::KafkaRecordSerializationSchema;
use super::transaction_abort_strategy::{
    TransactionAbortStrategyContext, TransactionAbortStrategyImpl,
};
use super::transaction_naming_strategy::{
    TransactionNamingStrategyContext, TransactionNamingStrategyImpl,
};
use super::transaction_ownership::TransactionOwnership;
use super::transactional_id_factory::{build_transactional_id, extract_subtask_id};
use crate::types::Properties;
use koral_connector_api::sink::{SinkError, SinkWriterContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use std::collections::BTreeSet;
use std::sync::Arc;

/// `CheckpointIDCounter.INITIAL_CHECKPOINT_ID`.
const INITIAL_CHECKPOINT_ID: i64 = 1;

/// The exactly-once writer: every checkpoint interval is one Kafka transaction.
///
/// A checkpoint closes the interval's transaction (`prepare_commit` hands its producer id and
/// epoch to the committer, which ends it) and opens the next one, with a new producer under a
/// new transactional id. Flink recycles the producer of a finished transaction for a later one;
/// a `librdkafka` producer is bound to its transactional id for its whole life and its transaction
/// is ended by someone else, so each transaction has its own producer, closed at pre-commit.
pub struct ExactlyOnceKafkaWriter<IN> {
    base: KafkaWriter<IN>,
    transactional_id_prefix: String,
    transaction_abort_strategy: TransactionAbortStrategyImpl,
    transaction_naming_strategy: TransactionNamingStrategyImpl,
    recovered_states: Vec<KafkaWriterState>,
    restored_checkpoint_id: i64,
    producer_pool: ProducerPool,
    backchannel: Option<ReadableBackchannel<TransactionFinished>>,
    last_checkpoint_id: i64,
    parallel_instance_id: i32,
    parallel_instances: i32,
    total_number_of_owned_subtasks: i32,
    owned_subtask_ids: Vec<i32>,
}

/// The naming strategy's view of the writer.
struct NamingContext<'a> {
    transactional_id_prefix: &'a str,
    subtask_id: i32,
    ongoing_transactions: BTreeSet<String>,
    last_checkpoint_id: i64,
    next_checkpoint_id: i64,
    producer_pool: &'a mut ProducerPool,
    kafka_producer_config: &'a Properties,
    callback: &'a dyn Fn(&str) -> DeliveryCallback,
}

impl TransactionNamingStrategyContext for NamingContext<'_> {
    type Producer = FlinkKafkaInternalProducer;
    type Error = SinkError;

    fn build_transactional_id(&self, offset: i64) -> String {
        build_transactional_id(self.transactional_id_prefix, self.subtask_id, offset)
    }

    fn get_next_checkpoint_id(&self) -> i64 {
        self.next_checkpoint_id
    }

    fn get_ongoing_transactions(&self) -> &BTreeSet<String> {
        &self.ongoing_transactions
    }

    fn get_last_checkpoint_id(&self) -> i64 {
        self.last_checkpoint_id
    }

    fn get_producer(
        &mut self,
        transactional_id: &str,
    ) -> Result<FlinkKafkaInternalProducer, SinkError> {
        get_transactional_producer(
            self.producer_pool,
            self.kafka_producer_config,
            self.callback,
            transactional_id,
            self.next_checkpoint_id,
        )
    }

    fn recycle(&mut self, mut producer: FlinkKafkaInternalProducer) {
        if let Some(id) = producer.get_transactional_id() {
            self.producer_pool.recycle(id);
        }
        producer.close();
    }
}

/// `ProducerPoolImpl.getTransactionalProducer(transactionalId, checkpointId)`: the transaction is
/// tracked before the producer is initialized, because initializing may be interrupted.
fn get_transactional_producer(
    producer_pool: &mut ProducerPool,
    kafka_producer_config: &Properties,
    callback: &dyn Fn(&str) -> DeliveryCallback,
    transactional_id: &str,
    checkpoint_id: i64,
) -> Result<FlinkKafkaInternalProducer, SinkError> {
    let producer = FlinkKafkaInternalProducer::new_transactional(
        kafka_producer_config,
        transactional_id,
        callback(transactional_id),
    )?;
    producer_pool.track(transactional_id, checkpoint_id)?;
    producer.init_transactions()?;
    Ok(producer)
}

/// The abort strategy's view of the writer.
struct AbortContext<'a> {
    producer_pool: &'a mut ProducerPool,
    kafka_producer_config: &'a Properties,
    callback: &'a dyn Fn(&str) -> DeliveryCallback,
    current_subtask_id: i32,
    current_parallelism: i32,
    owned_subtask_ids: BTreeSet<i32>,
    total_number_of_owned_subtasks: i32,
    prefixes_to_abort: BTreeSet<String>,
    start_checkpoint_id: i64,
    precommitted_transactional_ids: BTreeSet<String>,
}

impl TransactionAbortStrategyContext for AbortContext<'_> {
    fn get_open_transactions_for_topics(&mut self) -> Result<Vec<String>, SinkError> {
        Err(Box::new(IllegalStateException::new(
            "Listing the open transactions of the target topics is not supported by this Kafka client",
        )))
    }

    fn get_current_subtask_id(&self) -> i32 {
        self.current_subtask_id
    }

    fn get_current_parallelism(&self) -> i32 {
        self.current_parallelism
    }

    fn owns_transactional_id(&self, transactional_id: &str) -> bool {
        // Only the subtask that owns a respective state with oldSubtaskId can abort it. For
        // upscaling: use the modulo operator to extrapolate ownership.
        self.owned_subtask_ids
            .contains(&(extract_subtask_id(transactional_id) % self.total_number_of_owned_subtasks))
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

    /// `initTransactions` on a producer with the transactional id fences and aborts every
    /// earlier transaction of the id; the epoch it gets says whether the id was ever used.
    fn abort_transaction(&mut self, transactional_id: &str) -> Result<i32, SinkError> {
        let mut producer = get_transactional_producer(
            self.producer_pool,
            self.kafka_producer_config,
            self.callback,
            transactional_id,
            0,
        )?;
        producer.flush()?;
        let epoch = producer.get_epoch()?;
        self.producer_pool.recycle(transactional_id);
        producer.close();
        Ok(i32::from(epoch))
    }
}

impl<IN> ExactlyOnceKafkaWriter<IN> {
    /// Creates the writer; call [`initialize`](Self::initialize) before use. Fails where the
    /// recovered states do not fit the transaction naming strategy.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        delivery_guarantee: DeliveryGuarantee,
        kafka_producer_config: Properties,
        transactional_id_prefix: impl Into<String>,
        subtask_id: i32,
        number_of_parallel_subtasks: i32,
        restored_checkpoint_id: Option<i64>,
        record_serializer: Arc<dyn KafkaRecordSerializationSchema<IN>>,
        transaction_abort_strategy: TransactionAbortStrategyImpl,
        transaction_naming_strategy: TransactionNamingStrategyImpl,
        recovered_states: Vec<KafkaWriterState>,
    ) -> Result<Self, SinkError> {
        let transactional_id_prefix = transactional_id_prefix.into();
        let base = KafkaWriter::new(
            delivery_guarantee,
            kafka_producer_config,
            subtask_id,
            number_of_parallel_subtasks,
            record_serializer,
        )?;
        // Flink opens the serializer in the constructor of the base class and once more here.
        base.record_serializer
            .open(&base.kafka_sink_context)
            .map_err(|cause| {
                Box::new(CausedError::new("Cannot initialize schema.", cause)) as SinkError
            })?;
        let ownership: TransactionOwnership = transaction_naming_strategy.get_ownership();
        let owned_subtask_ids = ownership.get_owned_subtask_ids(
            subtask_id,
            number_of_parallel_subtasks,
            &recovered_states,
        )?;
        let total_number_of_owned_subtasks = ownership.get_total_number_of_owned_subtasks(
            subtask_id,
            number_of_parallel_subtasks,
            &recovered_states,
        )?;
        let restored_checkpoint_id = restored_checkpoint_id.unwrap_or(INITIAL_CHECKPOINT_ID - 1);
        let precommitted: Vec<CheckpointTransaction> = recovered_states
            .iter()
            .flat_map(|state| state.get_precommitted_transactional_ids().iter().cloned())
            .collect();
        let producer_pool = ProducerPool::new(&precommitted);
        let backchannel = BackchannelFactory::get_instance()
            .get_readable_backchannel(subtask_id, &transactional_id_prefix)?;
        Ok(Self {
            base,
            transactional_id_prefix,
            transaction_abort_strategy,
            transaction_naming_strategy,
            recovered_states,
            restored_checkpoint_id,
            producer_pool,
            backchannel: Some(backchannel),
            last_checkpoint_id: restored_checkpoint_id,
            parallel_instance_id: subtask_id,
            parallel_instances: number_of_parallel_subtasks,
            total_number_of_owned_subtasks,
            owned_subtask_ids,
        })
    }

    /// `initialize`: aborts the lingering transactions of the previous execution and starts the
    /// transaction of the first checkpoint. A failure closes the writer, so that no producer leaks.
    pub fn initialize(&mut self) -> Result<(), SinkError> {
        let result = self
            .abort_lingering_transactions(self.restored_checkpoint_id + 1)
            .and_then(|()| self.start_transaction(self.restored_checkpoint_id + 1));
        match result {
            Ok(producer) => {
                self.base.current_producer = Some(producer);
                Ok(())
            }
            Err(error) => {
                // The error that closes the writer is the one that is reported.
                let _ = self.close();
                Err(error)
            }
        }
    }

    pub fn get_transactional_id_prefix(&self) -> &str {
        &self.transactional_id_prefix
    }

    pub fn get_producer_pool(&self) -> &ProducerPool {
        &self.producer_pool
    }

    /// The producer of the transaction in progress.
    pub fn get_current_producer(&self) -> Option<&FlinkKafkaInternalProducer> {
        self.base.current_producer.as_ref()
    }

    /// Replaces the producer of the transaction in progress.
    pub fn set_current_producer(&mut self, producer: FlinkKafkaInternalProducer) {
        self.base.current_producer = Some(producer);
    }

    pub fn get_base(&self) -> &KafkaWriter<IN> {
        &self.base
    }

    fn make_callback(&self) -> impl Fn(&str) -> DeliveryCallback + use<IN> {
        let state = self.base.callback_state.clone();
        move |producer: &str| state.callback(producer.to_owned())
    }

    fn start_transaction(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<FlinkKafkaInternalProducer, SinkError> {
        let callback = self.make_callback();
        let ongoing: BTreeSet<String> = self
            .producer_pool
            .get_ongoing_transactions()
            .iter()
            .map(|transaction| transaction.get_transactional_id().to_owned())
            .collect();
        let mut context = NamingContext {
            transactional_id_prefix: &self.transactional_id_prefix,
            subtask_id: self.owned_subtask_ids[0],
            ongoing_transactions: ongoing,
            last_checkpoint_id: self.last_checkpoint_id,
            next_checkpoint_id: checkpoint_id,
            producer_pool: &mut self.producer_pool,
            kafka_producer_config: &self.base.kafka_producer_config,
            callback: &callback,
        };
        let mut producer = self
            .transaction_naming_strategy
            .get_transactional_producer(&mut context)?;
        self.last_checkpoint_id = checkpoint_id;
        producer.begin_transaction()?;
        Ok(producer)
    }

    fn abort_lingering_transactions(&mut self, start_checkpoint_id: i64) -> Result<(), SinkError> {
        let mut prefixes_to_abort = BTreeSet::from([self.transactional_id_prefix.clone()]);
        if let Some(last_state) = self.recovered_states.first()
            && last_state.get_transactional_id_prefix() != self.transactional_id_prefix
        {
            // The prefix of the previous execution has changed.
            prefixes_to_abort.insert(last_state.get_transactional_id_prefix().to_owned());
        }
        let precommitted_transactional_ids: BTreeSet<String> = self
            .recovered_states
            .iter()
            .flat_map(|state| {
                state
                    .get_precommitted_transactional_ids()
                    .iter()
                    .map(|transaction| transaction.get_transactional_id().to_owned())
            })
            .collect();
        let callback = self.make_callback();
        let mut context = AbortContext {
            producer_pool: &mut self.producer_pool,
            kafka_producer_config: &self.base.kafka_producer_config,
            callback: &callback,
            current_subtask_id: self.parallel_instance_id,
            current_parallelism: self.parallel_instances,
            owned_subtask_ids: self.owned_subtask_ids.iter().copied().collect(),
            total_number_of_owned_subtasks: self.total_number_of_owned_subtasks,
            prefixes_to_abort,
            start_checkpoint_id,
            precommitted_transactional_ids,
        };
        self.transaction_abort_strategy
            .abort_transactions(&mut context)
    }

    fn create_snapshots(
        &self,
        ongoing_transactions: Vec<CheckpointTransaction>,
    ) -> Vec<KafkaWriterState> {
        self.owned_subtask_ids
            .iter()
            .enumerate()
            .map(|(index, &owned_subtask)| {
                KafkaWriterState::new(
                    self.transactional_id_prefix.clone(),
                    owned_subtask,
                    self.total_number_of_owned_subtasks,
                    self.transaction_naming_strategy.get_ownership(),
                    // new transactions are only created with the first owned subtask id
                    if index == 0 {
                        ongoing_transactions.clone()
                    } else {
                        Vec::new()
                    },
                )
            })
            .collect()
    }

    /// Aborts the transaction in progress if the broker knows it, that is, if a record was sent.
    /// A producer that was pre-committed may be in a batch execution's last interval; aborting it
    /// would lose its data. This may leave the transaction open if an error happens between
    /// `prepare_commit` and `snapshot_state`; aborting here is best effort and the recovery
    /// cleans the transaction up.
    fn abort_current_producer(&mut self) -> Result<(), SinkError> {
        let Some(producer) = self.base.current_producer.as_mut() else {
            return Ok(());
        };
        if producer.has_records_in_transaction() {
            match producer.abort_transaction() {
                Ok(()) => {}
                Err(error) => {
                    // ProducerFencedException: another producer took the transactional id.
                    let fenced = error.downcast_ref::<KafkaError>().is_some_and(is_fenced);
                    if !fenced {
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    }
}

fn is_fenced(error: &KafkaError) -> bool {
    match error {
        KafkaError::Transaction(error) => matches!(
            error.code(),
            RDKafkaErrorCode::Fenced | RDKafkaErrorCode::ProducerFenced
        ),
        _ => false,
    }
}

impl<IN> PrecommittingStatefulSinkWriter<IN> for ExactlyOnceKafkaWriter<IN> {
    fn write(&mut self, element: &IN, context: &dyn SinkWriterContext) -> Result<(), SinkError> {
        self.base.write(element, context)
    }

    fn flush(&mut self, end_of_input: bool) -> Result<(), SinkError> {
        self.base.flush(end_of_input)
    }

    fn prepare_commit(&mut self) -> Result<Vec<KafkaCommittable>, SinkError> {
        let producer = self.base.current_producer()?;
        // only return a KafkaCommittable if the current transaction has been written some data
        if producer.has_records_in_transaction() {
            // A closed client purges what it still holds; the operator flushes before it asks for
            // the committables, and this makes the same true for every other caller.
            producer.flush()?;
            let identity = producer.get_producer_id_and_epoch(Some("InTransaction"))?;
            let transactional_id = producer
                .get_transactional_id()
                .ok_or("The producer of an exactly-once writer has no transactional id")?
                .to_owned();
            let committable =
                KafkaCommittable::new(identity.producer_id, identity.epoch, transactional_id);
            producer.precommit_transaction();
            // Everything is acknowledged (the writer flushed before) and the committable names the
            // transaction; the client is not needed any more, and the transaction stays open.
            producer.close();
            return Ok(vec![committable]);
        }
        // otherwise, the producer is recycled
        let transactional_id = producer.get_transactional_id().map(str::to_owned);
        producer.close();
        if let Some(transactional_id) = transactional_id {
            self.producer_pool.recycle(&transactional_id);
        }
        Ok(Vec::new())
    }

    fn snapshot_state(&mut self, checkpoint_id: i64) -> Result<Vec<KafkaWriterState>, SinkError> {
        // recycle committed producers
        while let Some(finished) = self
            .backchannel
            .as_ref()
            .and_then(ReadableBackchannel::poll)
        {
            self.producer_pool
                .recycle_by_transaction_id(finished.get_transaction_id(), finished.is_success());
        }
        // persist the ongoing transactions into the state; these will not be aborted on restart
        let ongoing_transactions = self.producer_pool.get_ongoing_transactions();
        let producer = self.start_transaction(checkpoint_id + 1)?;
        self.base.current_producer = Some(producer);
        Ok(self.create_snapshots(ongoing_transactions))
    }

    fn close(&mut self) -> Result<(), SinkError> {
        self.base.mark_closed();
        let mut first_error: Option<SinkError> = None;
        let mut keep = |result: Result<(), SinkError>| {
            if let Err(error) = result
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        };
        keep(self.abort_current_producer());
        // the pool holds no producers; the backchannel is closed by dropping it
        self.backchannel = None;
        keep(self.base.close());
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::flink_kafka_internal_producer::DeliveryFailure;
    use super::super::record_serialization_schema::{KafkaSinkContext, ProducerRecord};
    use super::*;

    struct Fixed;

    impl KafkaRecordSerializationSchema<i32> for Fixed {
        fn serialize(
            &self,
            _element: &i32,
            _context: &dyn KafkaSinkContext,
            _timestamp: Option<i64>,
        ) -> Result<Option<ProducerRecord>, SinkError> {
            Ok(Some(ProducerRecord::new("topic", Vec::new())))
        }
    }

    fn properties() -> Properties {
        let mut properties = Properties::new();
        properties.set_property("bootstrap.servers", "localhost:1234");
        properties
    }

    fn writer(prefix: &str) -> ExactlyOnceKafkaWriter<i32> {
        ExactlyOnceKafkaWriter::new(
            DeliveryGuarantee::ExactlyOnce,
            properties(),
            prefix,
            0,
            1,
            None,
            Arc::new(Fixed),
            TransactionAbortStrategyImpl::Probing,
            TransactionNamingStrategyImpl::Incrementing,
            Vec::new(),
        )
        .unwrap()
    }

    fn failure(code: RDKafkaErrorCode) -> DeliveryFailure {
        DeliveryFailure::new("topic-0@-1", KafkaError::MessageProduction(code))
    }

    /// `ExactlyOnceKafkaWriterTest.testCloseIgnoresAbortTriggeredAsyncError`: an error that the
    /// close itself triggers is ignored, and counts as nothing.
    #[test]
    fn test_close_ignores_abort_triggered_async_error() {
        let mut writer = writer("test-prefix-ignore");
        let callback = writer.base.callback_state.callback("mock");
        writer.set_current_producer(
            FlinkKafkaInternalProducer::new(&properties(), callback.clone()).unwrap(),
        );
        // what an abort during the close completes the callback with
        writer.base.callback_state.mark_closed();
        callback(Some(failure(
            RDKafkaErrorCode::TransactionCoordinatorFenced,
        )));
        PrecommittingStatefulSinkWriter::close(&mut writer).unwrap();
    }

    /// `ExactlyOnceKafkaWriterTest.testClosePropagatesAsyncErrorReportedBeforeClose`.
    #[test]
    fn test_close_propagates_async_error_reported_before_close() {
        let mut writer = writer("test-prefix-propagate");
        let callback = writer.base.callback_state.callback("mock");
        writer.set_current_producer(
            FlinkKafkaInternalProducer::new(&properties(), callback.clone()).unwrap(),
        );
        callback(Some(failure(RDKafkaErrorCode::ProducerFenced)));
        let error = PrecommittingStatefulSinkWriter::close(&mut writer).unwrap_err();
        let mut root: &dyn std::error::Error = &*error;
        while let Some(source) = root.source() {
            root = source;
        }
        assert!(root.to_string().contains("ProducerFenced"), "{root}");
        assert!(writer.base.current_producer.is_none());
    }

    #[test]
    fn two_writers_of_one_prefix_and_subtask_are_a_duplicate() {
        let _first = writer("test-prefix-duplicate");
        let error = ExactlyOnceKafkaWriter::new(
            DeliveryGuarantee::ExactlyOnce,
            properties(),
            "test-prefix-duplicate",
            0,
            1,
            None,
            Arc::new(Fixed),
            TransactionAbortStrategyImpl::Probing,
            TransactionNamingStrategyImpl::Incrementing,
            Vec::new(),
        )
        .err()
        .unwrap();
        assert!(error.to_string().contains("duplicate"), "{error}");
    }

    #[test]
    fn the_writer_opens_the_serializer_twice_like_flink() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Counting(Arc<AtomicUsize>);
        impl KafkaRecordSerializationSchema<i32> for Counting {
            fn open(&self, _: &dyn KafkaSinkContext) -> Result<(), SinkError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            fn serialize(
                &self,
                _: &i32,
                _: &dyn KafkaSinkContext,
                _: Option<i64>,
            ) -> Result<Option<ProducerRecord>, SinkError> {
                Ok(None)
            }
        }
        let opened = Arc::new(AtomicUsize::new(0));
        let _writer = ExactlyOnceKafkaWriter::new(
            DeliveryGuarantee::ExactlyOnce,
            properties(),
            "test-prefix-open",
            0,
            1,
            None,
            Arc::new(Counting(opened.clone())),
            TransactionAbortStrategyImpl::Probing,
            TransactionNamingStrategyImpl::Incrementing,
            Vec::new(),
        )
        .unwrap();
        assert_eq!(opened.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_failure_to_open_the_serializer_is_cannot_initialize_schema() {
        struct Failing;
        impl KafkaRecordSerializationSchema<i32> for Failing {
            fn open(&self, _: &dyn KafkaSinkContext) -> Result<(), SinkError> {
                Err("boom".into())
            }
            fn serialize(
                &self,
                _: &i32,
                _: &dyn KafkaSinkContext,
                _: Option<i64>,
            ) -> Result<Option<ProducerRecord>, SinkError> {
                Ok(None)
            }
        }
        let error = ExactlyOnceKafkaWriter::new(
            DeliveryGuarantee::ExactlyOnce,
            properties(),
            "test-prefix-failing",
            0,
            1,
            None,
            Arc::new(Failing),
            TransactionAbortStrategyImpl::Probing,
            TransactionNamingStrategyImpl::Incrementing,
            Vec::new(),
        )
        .err()
        .unwrap();
        assert_eq!(error.to_string(), "Cannot initialize schema.");
        assert_eq!(error.source().unwrap().to_string(), "boom");
    }
}
