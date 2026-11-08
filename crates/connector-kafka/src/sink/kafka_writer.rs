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
// Modified for Koral from sink/KafkaWriter.java, sink/DefaultKafkaSinkContext.java and sink/TwoPhaseCommittingStatefulSink.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! Writes records to a Kafka topic without transactions.

use super::delivery_guarantee::DeliveryGuarantee;
use super::flink_kafka_internal_producer::{
    DeliveryCallback, DeliveryFailure, FlinkKafkaInternalProducer, max_block, to_producer_config,
};
use super::kafka_committable::KafkaCommittable;
use super::kafka_committer::UNKNOWN_PRODUCER_ID_ERROR_MESSAGE;
use super::kafka_writer_state::KafkaWriterState;
use super::record_serialization_schema::{KafkaRecordSerializationSchema, KafkaSinkContext};
use crate::types::Properties;
use koral_connector_api::sink::{SinkError, SinkWriterContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseProducer, Producer};
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// Flink's `TwoPhaseCommittingStatefulSink.PrecommittingStatefulSinkWriter`.
pub trait PrecommittingStatefulSinkWriter<IN> {
    fn write(&mut self, element: &IN, context: &dyn SinkWriterContext) -> Result<(), SinkError>;

    fn flush(&mut self, end_of_input: bool) -> Result<(), SinkError>;

    fn prepare_commit(&mut self) -> Result<Vec<KafkaCommittable>, SinkError>;

    fn snapshot_state(&mut self, checkpoint_id: i64) -> Result<Vec<KafkaWriterState>, SinkError>;

    fn close(&mut self) -> Result<(), SinkError>;
}

/// An error with a message of its own and a cause: a Java exception with a cause.
#[derive(Debug)]
pub struct CausedError {
    message: String,
    cause: SinkError,
}

impl CausedError {
    pub fn new(message: impl Into<String>, cause: SinkError) -> Self {
        Self {
            message: message.into(),
            cause,
        }
    }
}

impl fmt::Display for CausedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CausedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.cause)
    }
}

/// `DefaultKafkaSinkContext`: the partitions of a topic are fetched once from the cluster.
pub struct DefaultKafkaSinkContext {
    subtask_id: i32,
    number_of_parallel_instances: i32,
    kafka_producer_config: Properties,
    cached_partitions: Mutex<HashMap<String, Vec<i32>>>,
}

impl DefaultKafkaSinkContext {
    pub fn new(
        subtask_id: i32,
        number_of_parallel_instances: i32,
        kafka_producer_config: Properties,
    ) -> Self {
        Self {
            subtask_id,
            number_of_parallel_instances,
            kafka_producer_config,
            cached_partitions: Mutex::new(HashMap::new()),
        }
    }

    fn fetch_partitions_for_topic(&self, topic: &str) -> Result<Vec<i32>, SinkError> {
        let producer: BaseProducer =
            to_producer_config(&self.kafka_producer_config, None).create()?;
        let max_block = max_block(&self.kafka_producer_config)?;
        let metadata = crate::retry::retrying(max_block, || {
            producer
                .client()
                .fetch_metadata(Some(topic), Duration::from_secs(10))
        })?;
        let found = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .ok_or_else(|| format!("Topic {topic} not present in metadata"))?;
        if let Some(code) = found.error() {
            return Err(format!(
                "Topic {topic} not present in metadata: {}",
                RDKafkaErrorCode::from(code)
            )
            .into());
        }
        let mut partitions: Vec<i32> = found.partitions().iter().map(|p| p.id()).collect();
        if partitions.is_empty() {
            return Err(format!("Topic {topic} has no partitions").into());
        }
        partitions.sort_unstable();
        Ok(partitions)
    }
}

impl KafkaSinkContext for DefaultKafkaSinkContext {
    fn get_parallel_instance_id(&self) -> i32 {
        self.subtask_id
    }

    fn get_number_of_parallel_instances(&self) -> i32 {
        self.number_of_parallel_instances
    }

    fn get_partitions_for_topic(&self, topic: &str) -> Result<Vec<i32>, SinkError> {
        if let Some(partitions) = self
            .cached_partitions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(topic)
        {
            return Ok(partitions.clone());
        }
        let partitions = self.fetch_partitions_for_topic(topic)?;
        self.cached_partitions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(topic.to_owned(), partitions.clone());
        Ok(partitions)
    }
}

/// What the delivery callbacks of a writer's producers share with the writer: the first error of
/// an asynchronous send, whether the writer is closed, and how many records were acknowledged.
#[derive(Default)]
pub struct WriterCallbackState {
    async_producer_exception: Mutex<Option<(String, DeliveryFailure)>>,
    closed: AtomicBool,
    num_records_sent: AtomicU64,
}

impl WriterCallbackState {
    /// `WriterCallback.onCompletion`. `producer` names the producer that sent the record.
    pub fn on_completion(&self, producer: &str, failure: Option<DeliveryFailure>) {
        let Some(failure) = failure else {
            self.num_records_sent.fetch_add(1, Ordering::Relaxed);
            return;
        };
        if self.closed.load(Ordering::SeqCst) {
            // Completed exceptionally, but shutdown was already initiated.
            return;
        }
        // Propagate the first exception since the amount of exceptions could be large. This is
        // done in the producer's IO thread because flush() guarantees that the callback has run:
        // the exception is immediately available to fail the checkpoint.
        let mut slot = self
            .async_producer_exception
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some((producer.to_owned(), failure));
        }
    }

    /// `decorateException`, when the exception is reported: by then the client has told why it
    /// failed.
    fn decorate_exception(producer: &str, failure: DeliveryFailure) -> SinkError {
        let metadata = failure.metadata.clone();
        let (error, reason) = failure.resolve();
        let mut message = format!("Failed to send data to Kafka {metadata} with {producer} ");
        if matches!(
            error,
            KafkaError::MessageProduction(RDKafkaErrorCode::UnknownProducerId)
        ) {
            message.push_str(UNKNOWN_PRODUCER_ID_ERROR_MESSAGE);
        }
        let cause: SinkError = match reason {
            Some(reason) => Box::new(CausedError::new(
                format!("{error}: {reason}"),
                Box::new(error),
            )),
            None => Box::new(error),
        };
        Box::new(CausedError::new(message, cause))
    }

    /// A callback for a producer called `producer`.
    pub fn callback(self: &Arc<Self>, producer: impl Into<String>) -> DeliveryCallback {
        let state = self.clone();
        let producer = producer.into();
        Arc::new(move |failure| state.on_completion(&producer, failure))
    }

    pub fn mark_closed(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }

    /// `checkAsyncException`: the first failed send since the last check, as an error.
    pub fn check_async_exception(&self) -> Result<(), SinkError> {
        let exception = self
            .async_producer_exception
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match exception {
            // reset, since the writer could be closed later on
            Some((producer, failure)) => Err(Box::new(CausedError::new(
                "One or more Kafka Producer send requests have encountered exception",
                Self::decorate_exception(&producer, failure),
            ))),
            None => Ok(()),
        }
    }

    pub fn get_num_records_sent(&self) -> u64 {
        self.num_records_sent.load(Ordering::Relaxed)
    }
}

/// `KafkaWriter`: writes records to a Kafka topic without transactions.
pub struct KafkaWriter<IN> {
    delivery_guarantee: DeliveryGuarantee,
    pub(super) kafka_producer_config: Properties,
    pub(super) record_serializer: Arc<dyn KafkaRecordSerializationSchema<IN>>,
    pub(super) callback_state: Arc<WriterCallbackState>,
    pub(super) kafka_sink_context: DefaultKafkaSinkContext,
    pub(super) current_producer: Option<FlinkKafkaInternalProducer>,
    num_records_out: u64,
}

impl<IN> KafkaWriter<IN> {
    /// Creates a Kafka writer; opening the serializer is part of it. Call
    /// [`initialize`](Self::initialize) before use.
    pub fn new(
        delivery_guarantee: DeliveryGuarantee,
        kafka_producer_config: Properties,
        subtask_id: i32,
        number_of_parallel_subtasks: i32,
        record_serializer: Arc<dyn KafkaRecordSerializationSchema<IN>>,
    ) -> Result<Self, SinkError> {
        let kafka_sink_context = DefaultKafkaSinkContext::new(
            subtask_id,
            number_of_parallel_subtasks,
            kafka_producer_config.clone(),
        );
        record_serializer
            .open(&kafka_sink_context)
            .map_err(|cause| {
                Box::new(CausedError::new("Cannot initialize schema.", cause)) as SinkError
            })?;
        Ok(Self {
            delivery_guarantee,
            kafka_producer_config,
            record_serializer,
            callback_state: Arc::new(WriterCallbackState::default()),
            kafka_sink_context,
            current_producer: None,
            num_records_out: 0,
        })
    }

    /// `initialize`: creates the producer. A failure closes the writer first, so that no
    /// producer leaks.
    pub fn initialize(&mut self) -> Result<(), SinkError> {
        match FlinkKafkaInternalProducer::new(
            &self.kafka_producer_config,
            self.callback_state.callback("FlinkKafkaInternalProducer"),
        ) {
            Ok(producer) => {
                self.current_producer = Some(producer);
                Ok(())
            }
            Err(error) => {
                let _ = self.close_producer();
                Err(error)
            }
        }
    }

    /// `getCurrentProducer`.
    pub fn get_current_producer(&self) -> Option<&FlinkKafkaInternalProducer> {
        self.current_producer.as_ref()
    }

    pub fn get_num_records_sent(&self) -> u64 {
        self.callback_state.get_num_records_sent()
    }

    pub fn get_num_records_out(&self) -> u64 {
        self.num_records_out
    }

    pub(super) fn current_producer(
        &mut self,
    ) -> Result<&mut FlinkKafkaInternalProducer, SinkError> {
        self.current_producer
            .as_mut()
            .ok_or_else(|| "The writer has no producer".into())
    }

    pub fn write(
        &mut self,
        element: &IN,
        context: &dyn SinkWriterContext,
    ) -> Result<(), SinkError> {
        self.callback_state.check_async_exception()?;
        let record = self.record_serializer.serialize(
            element,
            &self.kafka_sink_context,
            context.timestamp(),
        )?;
        if let Some(record) = record {
            self.current_producer()?.send(&record)?;
            self.num_records_out += 1;
        }
        Ok(())
    }

    pub fn flush(&mut self, end_of_input: bool) -> Result<(), SinkError> {
        if self.delivery_guarantee != DeliveryGuarantee::None || end_of_input {
            self.current_producer()?.flush()?;
        }
        self.callback_state.check_async_exception()
    }

    pub fn mark_closed(&self) {
        self.callback_state.mark_closed();
    }

    /// Closes the current producer; the producer's transaction, if any, stays as it is.
    pub(super) fn close_producer(&mut self) -> Result<(), SinkError> {
        if let Some(mut producer) = self.current_producer.take() {
            producer.close();
            assert!(
                producer.is_closed(),
                "Could not close current producer {producer}"
            );
        }
        Ok(())
    }

    /// `close`: marks the writer closed, closes the producer and rethrows an asynchronous
    /// error that was reported before the close.
    pub fn close(&mut self) -> Result<(), SinkError> {
        self.mark_closed();
        self.close_producer()?;
        // Rethrow exception for the case in which close is called before write() and flush().
        self.callback_state.check_async_exception()
    }
}

impl<IN> PrecommittingStatefulSinkWriter<IN> for KafkaWriter<IN> {
    fn write(&mut self, element: &IN, context: &dyn SinkWriterContext) -> Result<(), SinkError> {
        KafkaWriter::write(self, element, context)
    }

    fn flush(&mut self, end_of_input: bool) -> Result<(), SinkError> {
        KafkaWriter::flush(self, end_of_input)
    }

    fn prepare_commit(&mut self) -> Result<Vec<KafkaCommittable>, SinkError> {
        Ok(Vec::new())
    }

    fn snapshot_state(&mut self, _checkpoint_id: i64) -> Result<Vec<KafkaWriterState>, SinkError> {
        Ok(Vec::new())
    }

    fn close(&mut self) -> Result<(), SinkError> {
        KafkaWriter::close(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure(error: KafkaError) -> DeliveryFailure {
        DeliveryFailure::new("t-0@-1", error)
    }

    fn sink_error(error: &SinkError) -> Vec<String> {
        let mut messages = vec![error.to_string()];
        let mut source = error.source();
        while let Some(cause) = source {
            messages.push(cause.to_string());
            source = cause.source();
        }
        messages
    }

    #[test]
    fn the_first_failed_send_is_reported_once() {
        let state = WriterCallbackState::default();
        state.on_completion("p", None);
        assert!(state.check_async_exception().is_ok());
        state.on_completion(
            "p",
            Some(failure(KafkaError::MessageProduction(
                RDKafkaErrorCode::MessageTimedOut,
            ))),
        );
        state.on_completion(
            "p",
            Some(failure(KafkaError::MessageProduction(
                RDKafkaErrorCode::BrokerNotAvailable,
            ))),
        );
        let error = state.check_async_exception().unwrap_err();
        let messages = sink_error(&error);
        assert_eq!(
            messages[0],
            "One or more Kafka Producer send requests have encountered exception"
        );
        assert_eq!(messages[1], "Failed to send data to Kafka t-0@-1 with p ");
        assert!(messages[2].contains("MessageTimedOut"), "{messages:?}");
        // the exception is reset by the check
        assert!(state.check_async_exception().is_ok());
        assert_eq!(state.get_num_records_sent(), 1);
    }

    #[test]
    fn an_unknown_producer_id_error_says_what_to_do() {
        let state = WriterCallbackState::default();
        state.on_completion(
            "p",
            Some(failure(KafkaError::MessageProduction(
                RDKafkaErrorCode::UnknownProducerId,
            ))),
        );
        let messages = sink_error(&state.check_async_exception().unwrap_err());
        assert!(
            messages[1].ends_with(UNKNOWN_PRODUCER_ID_ERROR_MESSAGE),
            "{messages:?}"
        );
    }

    /// `ExactlyOnceKafkaWriterTest.testCloseIgnoresAbortTriggeredAsyncError`: a failure that
    /// completes after the writer is marked closed is ignored.
    #[test]
    fn a_failure_after_the_writer_is_closed_is_ignored() {
        let state = WriterCallbackState::default();
        state.mark_closed();
        state.on_completion(
            "p",
            Some(failure(KafkaError::MessageProduction(
                RDKafkaErrorCode::TransactionCoordinatorFenced,
            ))),
        );
        assert!(state.check_async_exception().is_ok());
    }

    /// `ExactlyOnceKafkaWriterTest.testClosePropagatesAsyncErrorReportedBeforeClose`.
    #[test]
    fn a_failure_reported_before_the_close_is_propagated_by_it() {
        let state = Arc::new(WriterCallbackState::default());
        state.callback("p")(Some(failure(KafkaError::MessageProduction(
            RDKafkaErrorCode::ProducerFenced,
        ))));
        let error = state.check_async_exception().unwrap_err();
        assert!(
            sink_error(&error)
                .last()
                .is_some_and(|root| root.contains("ProducerFenced"))
        );
    }
}
