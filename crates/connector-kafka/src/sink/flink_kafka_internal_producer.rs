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
// Modified for Koral from sink/internal/FlinkKafkaInternalProducer.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The producer the sink writes with.
//!
//! Flink's `FlinkKafkaInternalProducer` is a `KafkaProducer` that tracks which part of a
//! transaction it is in and reaches into the client's private transaction manager to read the
//! producer id and epoch and to resume a transaction. Here it wraps a `librdkafka` producer
//! (`rdkafka`'s `ThreadedProducer`): the state is tracked the same way, the producer id and epoch
//! are read from `librdkafka`'s statistics, and resuming is not possible (see
//! [`TransactionCoordinatorClient`](super::TransactionCoordinatorClient), which ends a
//! transaction of another producer).

use super::record_serialization_schema::ProducerRecord;
use crate::types::Properties;
use koral_connector_api::SinkError;
use rdkafka::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header as KafkaHeader, Message, OwnedHeaders};
use rdkafka::producer::{BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer};
use rdkafka::statistics::Statistics;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// Properties Kafka's producer reads that `librdkafka` neither knows nor needs: it rejects
/// unknown properties, and the others are Flink's own.
const NOT_FOR_LIBRDKAFKA: &[&str] = &[
    "key.serializer",
    "value.serializer",
    "max.block.ms",
    "flink.disable-metrics",
    "register.producer.metrics",
];

/// How often `librdkafka` reports its statistics, which are the only place its producer id and
/// epoch can be read from. 100 ms is the smallest interval it allows.
const STATISTICS_INTERVAL_MS: &str = "100";
const DEFAULT_MAX_BLOCK_MS: u64 = 60_000;

/// The properties of a `librdkafka` producer for Kafka producer `properties`.
///
/// `enable.idempotence` and the Java-compatible `murmur2_random` partitioner are what
/// `kafka-clients` defaults to; `librdkafka` defaults to neither.
pub(crate) fn to_producer_config(
    properties: &Properties,
    transactional_id: Option<&str>,
) -> ClientConfig {
    let mut config = ClientConfig::new();
    for key in properties.string_property_names() {
        if NOT_FOR_LIBRDKAFKA.contains(&key) {
            continue;
        }
        config.set(key, properties.get_property(key).unwrap_or_default());
    }
    if !properties.contains_key("enable.idempotence") {
        // `kafka-clients` enables idempotence unless the user configured something it cannot
        // be combined with, in which case it silently stays off.
        let conflicting = properties
            .get_property("retries")
            .or_else(|| properties.get_property("message.send.max.retries"))
            .is_some_and(|retries| retries.trim() == "0")
            || properties
                .get_property("acks")
                .or_else(|| properties.get_property("request.required.acks"))
                .is_some_and(|acks| !matches!(acks.trim(), "all" | "-1"))
            || properties
                .get_property("max.in.flight.requests.per.connection")
                .or_else(|| properties.get_property("max.in.flight"))
                .and_then(|value| value.trim().parse::<i64>().ok())
                .is_some_and(|in_flight| in_flight > 5);
        if !conflicting {
            config.set("enable.idempotence", "true");
        }
    }
    if !properties.contains_key("delivery.timeout.ms")
        && !properties.contains_key("message.timeout.ms")
    {
        // `kafka-clients` gives up on a record after 120 s; `librdkafka` defaults to the
        // transaction timeout, which is an hour for this sink.
        config.set("delivery.timeout.ms", "120000");
    }
    if !properties.contains_key("partitioner") {
        config.set("partitioner", "murmur2_random");
    }
    if let Some(transactional_id) = transactional_id {
        config.set("transactional.id", transactional_id);
        config.set("statistics.interval.ms", STATISTICS_INTERVAL_MS);
    }
    config
}

/// `max.block.ms`: how long the producer's blocking calls wait. An invalid value is an error, as
/// in `kafka-clients`; a value above a year is a year, which no deadline arithmetic overflows on.
pub(crate) fn max_block(properties: &Properties) -> Result<Duration, SinkError> {
    const LONGEST: u64 = 365 * 24 * 60 * 60 * 1000;
    let millis = match properties.get_property("max.block.ms") {
        Some(value) => value
            .trim()
            .parse::<u64>()
            .map_err(|_| format!("Invalid value {value} for configuration max.block.ms"))?,
        None => DEFAULT_MAX_BLOCK_MS,
    };
    Ok(Duration::from_millis(millis.min(LONGEST)))
}

/// What a delivery that failed tells the writer: the record's location (`RecordMetadata`'s text)
/// and the client error.
#[derive(Debug)]
pub struct DeliveryFailure {
    pub metadata: String,
    pub error: KafkaError,
    /// Why the client failed, when the error is the client's own and not the record's.
    pub reason: Option<String>,
    /// The producer's callbacks, which know the client's own error: it can arrive after the
    /// failure of the record it caused.
    source: Option<Arc<ProducerEvents>>,
}

impl DeliveryFailure {
    /// A failure of a record, without a producer to ask for more.
    pub fn new(metadata: impl Into<String>, error: KafkaError) -> Self {
        Self {
            metadata: metadata.into(),
            error,
            reason: None,
            source: None,
        }
    }

    /// The error and the reason of the failure, as far as the producer knows them now: a record
    /// that the client failed because it failed fatally carries the client's error.
    pub fn resolve(self) -> (KafkaError, Option<String>) {
        match &self.source {
            Some(events) => events.attribute(self.error),
            None => (self.error, self.reason),
        }
    }
}

/// An error of the client itself and the reason it gave.
#[derive(Clone, Debug)]
struct ClientError {
    error: KafkaError,
    reason: String,
}

/// Flink's `Callback.onCompletion`: `None` is a record that was acknowledged.
pub type DeliveryCallback = Arc<dyn Fn(Option<DeliveryFailure>) + Send + Sync>;

#[derive(Default)]
struct StatsSnapshot {
    /// The number of reports seen.
    sequence: u64,
    producer_id: i64,
    producer_epoch: i64,
    txn_state: String,
}

/// The `librdkafka` callbacks of one producer.
pub struct ProducerEvents {
    callback: DeliveryCallback,
    last_client_error: Mutex<Option<ClientError>>,
    stats: Mutex<StatsSnapshot>,
    stats_changed: Condvar,
}

impl fmt::Debug for ProducerEvents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProducerEvents")
    }
}

impl ClientContext for ProducerEvents {
    /// `librdkafka` reports a fatal error of the producer, such as a producer that was fenced,
    /// here and fails the records it holds with "purged"; the error says why.
    fn error(&self, error: KafkaError, reason: &str) {
        *self
            .last_client_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(ClientError {
            error,
            reason: reason.to_owned(),
        });
    }

    fn stats(&self, statistics: Statistics) {
        let mut stats = self.stats.lock().unwrap_or_else(PoisonError::into_inner);
        stats.sequence += 1;
        if let Some(eos) = statistics.eos {
            stats.producer_id = eos.producer_id;
            stats.producer_epoch = eos.producer_epoch;
            stats.txn_state = eos.txn_state;
        }
        self.stats_changed.notify_all();
    }
}

impl ProducerContext for ProducerEvents {
    type DeliveryOpaque = ();

    fn delivery(&self, _delivery_result: &DeliveryResult<'_>, _: ()) {
        // delivered through `ProducerEventsHandle`, which has the shared pointer
    }
}

impl ProducerEvents {
    fn deliver(self: &Arc<Self>, delivery_result: &DeliveryResult<'_>) {
        match delivery_result {
            Ok(_) => (self.callback)(None),
            Err((error, message)) => {
                (self.callback)(Some(DeliveryFailure {
                    metadata: format!(
                        "{}-{}@{}",
                        message.topic(),
                        message.partition(),
                        message.offset()
                    ),
                    error: error.clone(),
                    reason: None,
                    source: Some(self.clone()),
                }));
            }
        }
    }

    /// A record that the client failed because it failed fatally (it was purged, or it was
    /// refused because the client is in a fatal state) carries the client's error and the
    /// reason it gave, which say what happened.
    pub(crate) fn attribute(&self, error: KafkaError) -> (KafkaError, Option<String>) {
        if let KafkaError::MessageProduction(
            RDKafkaErrorCode::PurgeQueue
            | RDKafkaErrorCode::PurgeInflight
            | RDKafkaErrorCode::Fatal,
        ) = error
            && let Some(client) = self.client_error()
        {
            return (client.error, Some(client.reason));
        }
        (error, None)
    }

    fn client_error(&self) -> Option<ClientError> {
        self.last_client_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Where the producer is in a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionState {
    NotInTransaction,
    InTransaction,
    DataInTransaction,
    Precommitted,
}

impl TransactionState {
    fn name(self) -> &'static str {
        match self {
            Self::NotInTransaction => "NOT_IN_TRANSACTION",
            Self::InTransaction => "IN_TRANSACTION",
            Self::DataInTransaction => "DATA_IN_TRANSACTION",
            Self::Precommitted => "PRECOMMITTED",
        }
    }
}

/// What `librdkafka` reports of the producer's identity at a point of time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerIdAndEpoch {
    pub producer_id: i64,
    pub epoch: i16,
    /// `librdkafka`'s transactional state, such as `Ready` or `InTransaction`.
    pub transaction_state: String,
}

/// Calls a transactional operation again while it fails with a retriable error and the deadline
/// has not passed.
fn retry_transactional(
    deadline: Instant,
    mut operation: impl FnMut() -> Result<(), KafkaError>,
) -> Result<(), SinkError> {
    loop {
        match operation() {
            Ok(()) => return Ok(()),
            Err(KafkaError::Transaction(error))
                if error.is_retriable() && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(error) => return Err(Box::new(error)),
        }
    }
}

static NEXT_IDENTITY: AtomicU64 = AtomicU64::new(1);

/// A producer that tracks its transaction state and can tell its producer id and epoch.
pub struct FlinkKafkaInternalProducer {
    client: Option<ThreadedProducer<ProducerEventsHandle>>,
    events: Arc<ProducerEvents>,
    transactional_id: Option<String>,
    transaction_state: TransactionState,
    closed: bool,
    max_block: Duration,
    identity: u64,
}

impl FlinkKafkaInternalProducer {
    /// A non-transactional producer.
    pub fn new(properties: &Properties, callback: DeliveryCallback) -> Result<Self, SinkError> {
        Self::create(properties, None, callback)
    }

    /// A producer with a transactional id.
    pub fn new_transactional(
        properties: &Properties,
        transactional_id: &str,
        callback: DeliveryCallback,
    ) -> Result<Self, SinkError> {
        Self::create(properties, Some(transactional_id), callback)
    }

    fn create(
        properties: &Properties,
        transactional_id: Option<&str>,
        callback: DeliveryCallback,
    ) -> Result<Self, SinkError> {
        let events = Arc::new(ProducerEvents {
            callback,
            last_client_error: Mutex::new(None),
            stats: Mutex::new(StatsSnapshot {
                sequence: 0,
                producer_id: -1,
                producer_epoch: -1,
                txn_state: String::new(),
            }),
            stats_changed: Condvar::new(),
        });
        let client = to_producer_config(properties, transactional_id)
            .create_with_context::<_, ThreadedProducer<_>>(ProducerEventsHandle(events.clone()))?;
        Ok(Self {
            client: Some(client),
            events,
            transactional_id: transactional_id.map(str::to_owned),
            transaction_state: TransactionState::NotInTransaction,
            closed: false,
            max_block: max_block(properties)?,
            identity: NEXT_IDENTITY.fetch_add(1, Ordering::Relaxed),
        })
    }

    fn client(&self) -> Result<&ThreadedProducer<ProducerEventsHandle>, SinkError> {
        self.client
            .as_ref()
            .ok_or_else(|| format!("{self} is closed").into())
    }

    /// `send`: queues the record; blocks while the client's queue is full, for `max.block.ms`.
    pub fn send(&mut self, record: &ProducerRecord) -> Result<(), SinkError> {
        if self.is_in_transaction() {
            self.transaction_state = TransactionState::DataInTransaction;
        }
        let deadline = Instant::now() + self.max_block;
        let client = self.client()?;
        let mut headers = None;
        if !record.headers.is_empty() {
            let mut owned = OwnedHeaders::new_with_capacity(record.headers.len());
            for header in &record.headers {
                owned = owned.insert(KafkaHeader {
                    key: header.key.as_str(),
                    value: header.value.as_deref(),
                });
            }
            headers = Some(owned);
        }
        let mut base = BaseRecord::<[u8], [u8]> {
            topic: &record.topic,
            partition: record.partition,
            payload: record.value.as_deref(),
            key: record.key.as_deref(),
            timestamp: record.timestamp,
            headers,
            delivery_opaque: (),
        };
        loop {
            // counted before the record is queued: its callback may run before `send` returns
            match client.send(base) {
                Ok(()) => return Ok(()),
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned)) => {
                    if Instant::now() >= deadline {
                        return Err(format!(
                            "Failed to allocate memory within the configured max blocking time {} ms.",
                            self.max_block.as_millis()
                        )
                        .into());
                    }
                    client.poll(Duration::from_millis(50));
                    base = returned;
                }
                // `KafkaProducer.doSend` completes the callback with an `ApiException` (a
                // fenced producer, a record that is too large, a topic that does not exist)
                // and does not throw it; the writer reports it on its next check.
                Err((error @ KafkaError::MessageProduction(_), _)) => {
                    (self.events.callback)(Some(DeliveryFailure {
                        metadata: format!("{}-{}@-1", record.topic, record.partition.unwrap_or(-1)),
                        error,
                        reason: None,
                        source: Some(self.events.clone()),
                    }));
                    return Ok(());
                }
                Err((error, _)) => return Err(Box::new(error)),
            }
        }
    }

    /// `flush`: waits until every queued record has been acknowledged or has failed and its
    /// delivery callback has returned (`rd_kafka_flush` returns when the client holds no message
    /// any more, and the client releases a message after its delivery callback), so that a
    /// failure is waiting for the writer's next check.
    ///
    /// `librdkafka` fails the flush of a producer that failed fatally, such as one that was
    /// fenced; the failure is in the callbacks of the records it purged, which is where `flush`
    /// of the Java producer leaves it.
    pub fn flush(&self) -> Result<(), SinkError> {
        let client = self.client()?;
        if let Err(error) = client.flush(rdkafka::util::Timeout::Never)
            && self.events.client_error().is_none()
        {
            return Err(Box::new(error));
        }
        // the client's own error arrives on its own thread; a failed record names it
        if client.client().fatal_error().is_some() {
            let wait = Instant::now() + Duration::from_secs(5);
            while self.events.client_error().is_none() && Instant::now() < wait {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        Ok(())
    }

    /// `initTransactions`: obtains a producer id and epoch and aborts a transaction another
    /// producer with this transactional id left open. Blocks for `max.block.ms`; `librdkafka`
    /// returns the retriable failures of the transaction coordinator to its caller, which
    /// `kafka-clients` retries itself.
    pub fn init_transactions(&self) -> Result<(), SinkError> {
        let client = self.client()?;
        let deadline = Instant::now() + self.max_block;
        retry_transactional(deadline, || client.init_transactions(self.max_block))
    }

    /// `beginTransaction`.
    pub fn begin_transaction(&mut self) -> Result<(), SinkError> {
        self.client()?.begin_transaction()?;
        self.transaction_state = TransactionState::InTransaction;
        Ok(())
    }

    /// `abortTransaction`.
    pub fn abort_transaction(&mut self) -> Result<(), SinkError> {
        assert!(self.is_in_transaction(), "Transaction was not started");
        self.transaction_state = TransactionState::NotInTransaction;
        let client = self.client()?;
        let deadline = Instant::now() + self.max_block;
        retry_transactional(deadline, || client.abort_transaction(self.max_block))
    }

    pub fn is_in_transaction(&self) -> bool {
        self.transaction_state != TransactionState::NotInTransaction
    }

    pub fn has_records_in_transaction(&self) -> bool {
        self.transaction_state == TransactionState::DataInTransaction
    }

    pub fn is_precommitted(&self) -> bool {
        self.transaction_state == TransactionState::Precommitted
    }

    pub fn precommit_transaction(&mut self) {
        assert!(
            self.has_records_in_transaction(),
            "Transaction was not started"
        );
        self.transaction_state = TransactionState::Precommitted;
    }

    /// Closes the client; the open transaction stays open on the broker, to be ended through its
    /// committable or aborted by whoever takes over the transactional id.
    pub fn close(&mut self) {
        if !self.closed {
            self.closed = true;
            self.client = None;
        }
    }

    /// The identity of this producer object, which is in its `toString`.
    pub fn identity(&self) -> u64 {
        self.identity
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    pub fn get_transactional_id(&self) -> Option<&str> {
        self.transactional_id.as_deref()
    }

    /// The producer id and epoch of the transaction: the ones `librdkafka` reported in the
    /// first statistics report that came after this call. They are fixed from the end of
    /// `init_transactions` on, so the wait is for a report that cannot predate them. Fails if the
    /// client reports no producer id, or `expected_state` and the client is in another state.
    pub fn get_producer_id_and_epoch(
        &self,
        expected_state: Option<&str>,
    ) -> Result<ProducerIdAndEpoch, SinkError> {
        self.client()?;
        let wait_until = Instant::now() + self.max_block;
        let mut stats = self
            .events
            .stats
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let after = stats.sequence;
        loop {
            // a report generated before `init_transactions` finished has no producer id yet
            if stats.sequence > after && stats.producer_id >= 0 && stats.producer_epoch >= 0 {
                if let Some(expected) = expected_state
                    && stats.txn_state != expected
                {
                    return Err(format!(
                        "{self} is in transactional state {}, not {expected}",
                        stats.txn_state
                    )
                    .into());
                }
                return Ok(ProducerIdAndEpoch {
                    producer_id: stats.producer_id,
                    epoch: i16::try_from(stats.producer_epoch)
                        .map_err(|_| format!("{self} has the epoch {}", stats.producer_epoch))?,
                    transaction_state: stats.txn_state.clone(),
                });
            }
            let left = wait_until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(format!("{self} reported no statistics within max.block.ms").into());
            }
            stats = self
                .events
                .stats_changed
                .wait_timeout(stats, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// `getEpoch`.
    pub fn get_epoch(&self) -> Result<i16, SinkError> {
        Ok(self.get_producer_id_and_epoch(None)?.epoch)
    }

    /// `getProducerId`.
    pub fn get_producer_id(&self) -> Result<i64, SinkError> {
        Ok(self.get_producer_id_and_epoch(None)?.producer_id)
    }
}

/// `ProducerContext` is implemented by value; this lets the producer and the wrapper share one
/// `ProducerEvents`.
struct ProducerEventsHandle(Arc<ProducerEvents>);

impl ClientContext for ProducerEventsHandle {
    fn error(&self, error: KafkaError, reason: &str) {
        self.0.error(error, reason);
    }

    fn stats(&self, statistics: Statistics) {
        self.0.stats(statistics);
    }
}

impl ProducerContext for ProducerEventsHandle {
    type DeliveryOpaque = ();

    fn delivery(&self, delivery_result: &DeliveryResult<'_>, _: ()) {
        self.0.deliver(delivery_result);
    }
}

impl fmt::Display for FlinkKafkaInternalProducer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.transactional_id {
            Some(id) => write!(
                f,
                "FlinkKafkaInternalProducer@{}{{transactionalId='{id}', transactionState={}, closed={}}}",
                self.identity,
                self.transaction_state.name(),
                self.closed
            ),
            None => write!(
                f,
                "FlinkKafkaInternalProducer@{}{{transactionalId='null', transactionState={}, closed={}}}",
                self.identity,
                self.transaction_state.name(),
                self.closed
            ),
        }
    }
}

impl Drop for FlinkKafkaInternalProducer {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_config_has_the_defaults_of_kafka_clients_and_not_its_java_only_properties() {
        let mut properties = Properties::new();
        properties.set_property("bootstrap.servers", "h:1");
        properties.set_property("key.serializer", "x");
        properties.set_property("value.serializer", "y");
        properties.set_property("max.block.ms", "5");
        properties.set_property("flink.disable-metrics", "true");
        properties.set_property("register.producer.metrics", "false");
        let config = to_producer_config(&properties, None);
        assert_eq!(config.get("bootstrap.servers"), Some("h:1"));
        assert_eq!(config.get("enable.idempotence"), Some("true"));
        assert_eq!(config.get("partitioner"), Some("murmur2_random"));
        assert_eq!(config.get("transactional.id"), None);
        assert_eq!(config.get("statistics.interval.ms"), None);
        for key in NOT_FOR_LIBRDKAFKA {
            assert_eq!(config.get(key), None, "{key}");
        }
        let config = to_producer_config(&properties, Some("p-0-1"));
        assert_eq!(config.get("transactional.id"), Some("p-0-1"));
        assert_eq!(config.get("statistics.interval.ms"), Some("100"));
    }

    #[test]
    fn idempotence_stays_off_when_the_user_configured_something_it_cannot_be_combined_with() {
        for (key, value) in [
            ("retries", "0"),
            ("message.send.max.retries", "0"),
            ("acks", "1"),
            ("acks", "0"),
            ("max.in.flight.requests.per.connection", "6"),
        ] {
            let mut properties = Properties::new();
            properties.set_property(key, value);
            assert_eq!(
                to_producer_config(&properties, None).get("enable.idempotence"),
                None,
                "{key}={value}"
            );
        }
        for (key, value) in [
            ("retries", "3"),
            ("acks", "all"),
            ("acks", "-1"),
            ("max.in.flight.requests.per.connection", "5"),
        ] {
            let mut properties = Properties::new();
            properties.set_property(key, value);
            assert_eq!(
                to_producer_config(&properties, None).get("enable.idempotence"),
                Some("true"),
                "{key}={value}"
            );
        }
    }

    #[test]
    fn a_record_times_out_after_two_minutes_unless_the_user_says_otherwise() {
        let mut properties = Properties::new();
        properties.set_property("transaction.timeout.ms", "3600000");
        let config = to_producer_config(&properties, Some("p-0-1"));
        assert_eq!(config.get("delivery.timeout.ms"), Some("120000"));
        properties.set_property("message.timeout.ms", "5000");
        assert_eq!(
            to_producer_config(&properties, None).get("delivery.timeout.ms"),
            None
        );
        let mut properties = Properties::new();
        properties.set_property("delivery.timeout.ms", "7000");
        assert_eq!(
            to_producer_config(&properties, None).get("delivery.timeout.ms"),
            Some("7000")
        );
    }

    #[test]
    fn what_the_user_sets_wins() {
        let mut properties = Properties::new();
        properties.set_property("enable.idempotence", "false");
        properties.set_property("partitioner", "random");
        let config = to_producer_config(&properties, None);
        assert_eq!(config.get("enable.idempotence"), Some("false"));
        assert_eq!(config.get("partitioner"), Some("random"));
    }

    #[test]
    fn max_block_is_read_and_checked() {
        let mut properties = Properties::new();
        assert_eq!(max_block(&properties).unwrap(), Duration::from_secs(60));
        properties.set_property("max.block.ms", "250");
        assert_eq!(max_block(&properties).unwrap(), Duration::from_millis(250));
        properties.set_property("max.block.ms", "9223372036854775807");
        assert!(max_block(&properties).unwrap() < Duration::from_secs(366 * 24 * 3600));
        properties.set_property("max.block.ms", "soon");
        assert!(max_block(&properties).is_err());
    }
}
