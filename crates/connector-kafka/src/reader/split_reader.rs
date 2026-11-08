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
// Modified for Koral from source/reader/KafkaPartitionSplitReader.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use crate::admin::{ClientError, ClientErrorKind, RuntimeError};
use crate::client_config::to_consumer_config;
use crate::retry::{API_TIMEOUT, is_retriable, retrying};
use crate::split::{COMMITTED_OFFSET, EARLIEST_OFFSET, KafkaPartitionSplit, LATEST_OFFSET};
use crate::types::{
    ConsumerRecord, Header, OffsetAndMetadata, Properties, TimestampType, TopicPartition,
};
use koral_connector_base::source::{Records, RecordsWithSplitIds, SplitReader, SplitsChange};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Headers, Message, Timestamp};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// `POLL_TIMEOUT`.
const POLL_TIMEOUT: Duration = Duration::from_millis(10_000);
/// How often a blocking poll looks for a wakeup. `librdkafka` has no `wakeup()`, so a poll is
/// made of short polls.
const WAKEUP_CHECK_INTERVAL: Duration = Duration::from_millis(50);
/// How long one query may take before it is retried.
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);
/// `kafka-clients`' `max.poll.records` default.
const DEFAULT_MAX_POLL_RECORDS: usize = 500;

/// `OffsetCommitCallback`: called with the offsets that were committed and the failure, if any.
pub type OffsetCommitCallback =
    Box<dyn FnOnce(&HashMap<TopicPartition, OffsetAndMetadata>, Option<&ClientError>) + Send>;

/// The number of `KafkaPartitionSplitReader` consumers that were created and not yet closed
/// (`@VisibleForTesting`: lets a test see that every retired fetcher closed its consumer).
static LIVE_CONSUMERS: AtomicUsize = AtomicUsize::new(0);

/// The number of `KafkaPartitionSplitReader`s that were created and not yet dropped
/// (`@VisibleForTesting`: lets a test see that a retired fetcher releases its reader).
static LIVE_READERS: AtomicUsize = AtomicUsize::new(0);

/// The number of times [`SplitReader::close`] closed an open consumer (`@VisibleForTesting`).
static CLOSED_CONSUMERS: AtomicUsize = AtomicUsize::new(0);

/// How often a reader's `close` closed its consumer across the process.
#[doc(hidden)]
pub fn closed_consumers() -> usize {
    CLOSED_CONSUMERS.load(Ordering::SeqCst)
}

/// The number of readers that exist across the process.
#[doc(hidden)]
pub fn live_readers() -> usize {
    LIVE_READERS.load(Ordering::SeqCst)
}

/// The number of consumers that are open across all readers of the process.
#[doc(hidden)]
pub fn live_consumers() -> usize {
    LIVE_CONSUMERS.load(Ordering::SeqCst)
}

fn client_error(error: &KafkaError) -> ClientError {
    ClientError::new(ClientErrorKind::Other, error.to_string())
}

fn io_error(context: &str, error: &KafkaError) -> io::Error {
    io::Error::other(RuntimeError::with_cause(context, client_error(error)))
}

struct State {
    /// The stopping offsets of the assigned splits.
    stopping_offsets: HashMap<TopicPartition, i64>,
    /// Tracking empty splits that have not been added to the finished splits in `fetch()`.
    empty_splits: HashSet<String>,
    /// The offset every partition was assigned at; `librdkafka` reports a position only once a
    /// partition is fetching.
    start_positions: HashMap<TopicPartition, i64>,
}

/// Flink `KafkaPartitionSplitReader`: reads Kafka partitions with one consumer.
pub struct KafkaPartitionSplitReader {
    /// `None` once [`SplitReader::close`] closed the consumer.
    consumer: Mutex<Option<Arc<BaseConsumer>>>,
    group_id: Option<String>,
    auto_offset_reset: String,
    max_poll_records: usize,
    wakeup: AtomicBool,
    state: Mutex<State>,
}

impl Drop for KafkaPartitionSplitReader {
    /// A reader that was never closed (its fetcher never ran) still releases its consumer.
    fn drop(&mut self) {
        let consumer = self
            .consumer
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if consumer.is_some() {
            LIVE_CONSUMERS.fetch_sub(1, Ordering::SeqCst);
        }
        LIVE_READERS.fetch_sub(1, Ordering::SeqCst);
    }
}

impl KafkaPartitionSplitReader {
    /// Creates the reader and its consumer for the subtask `subtask_id`.
    ///
    /// The client id is the configured prefix, a dash and the subtask index. `rack_id`
    /// becomes the client's rack when it is not empty.
    pub fn new(props: &Properties, subtask_id: usize, rack_id: Option<&str>) -> io::Result<Self> {
        let prefix = props
            .get_property("client.id.prefix")
            .map_or_else(|| "null".to_owned(), str::to_owned);
        let consumer: BaseConsumer =
            to_consumer_config(props, &format!("{prefix}-{subtask_id}"), rack_id)
                .create()
                .map_err(|error| io_error("Failed to create the Kafka consumer", &error))?;
        let max_poll_records = match props.get_property("max.poll.records") {
            None => DEFAULT_MAX_POLL_RECORDS,
            Some(value) => value
                .parse::<usize>()
                .ok()
                .filter(|records| *records > 0)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("Invalid value {value} for configuration max.poll.records"),
                    )
                })?,
        };
        LIVE_CONSUMERS.fetch_add(1, Ordering::SeqCst);
        LIVE_READERS.fetch_add(1, Ordering::SeqCst);
        Ok(Self {
            consumer: Mutex::new(Some(Arc::new(consumer))),
            group_id: props.get_property("group.id").map(str::to_owned),
            // `kafka-clients`' default reset policy is `latest`
            auto_offset_reset: props
                .get_property("auto.offset.reset")
                .unwrap_or("latest")
                .to_owned(),
            max_poll_records,
            wakeup: AtomicBool::new(false),
            state: Mutex::new(State {
                stopping_offsets: HashMap::new(),
                empty_splits: HashSet::new(),
                start_positions: HashMap::new(),
            }),
        })
    }

    /// `consumer().position(tp)` (`@VisibleForTesting`): the offset the next record of `tp` is
    /// read from.
    #[doc(hidden)]
    pub fn position(&self, tp: &TopicPartition) -> io::Result<i64> {
        let positions = self.consumer_positions()?;
        self.get_consumer_position(&self.lock(), &positions, tp)
    }

    /// The open consumer; fails once the reader was closed.
    fn consumer(&self) -> io::Result<Arc<BaseConsumer>> {
        self.consumer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| io::Error::other("The Kafka consumer is closed"))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `notifyCheckpointComplete`: commits the offsets and then calls the callback with the
    /// outcome.
    ///
    /// `KafkaConsumer.commitAsync` returns at once and calls the callback from a later `poll`.
    /// `librdkafka` reports the result of an asynchronous `rd_kafka_commit` only through an
    /// offset commit callback configured on the client, which `rust-rdkafka` never sets (its
    /// commit events carry only the automatic commits), so an asynchronous commit's completion
    /// cannot be observed. The commit is synchronous instead and runs on the fetcher thread,
    /// between two fetches, as the commit task does in Flink.
    pub fn notify_checkpoint_complete(
        &self,
        offsets_to_commit: HashMap<TopicPartition, OffsetAndMetadata>,
        offset_commit_callback: OffsetCommitCallback,
    ) {
        let mut tpl = TopicPartitionList::new();
        for (tp, offset) in &offsets_to_commit {
            if let Err(error) = tpl.add_partition_offset(
                tp.topic(),
                tp.partition(),
                Offset::Offset(offset.offset()),
            ) {
                offset_commit_callback(&offsets_to_commit, Some(&client_error(&error)));
                return;
            }
        }
        let consumer = match self.consumer() {
            Ok(consumer) => consumer,
            Err(error) => {
                offset_commit_callback(
                    &offsets_to_commit,
                    Some(&ClientError::new(ClientErrorKind::Other, error.to_string())),
                );
                return;
            }
        };
        match consumer.commit(&tpl, CommitMode::Sync) {
            Ok(()) => offset_commit_callback(&offsets_to_commit, None),
            Err(error) => offset_commit_callback(&offsets_to_commit, Some(&client_error(&error))),
        }
    }

    /// `getConsumerPosition` with `retryOnWakeup`: a wakeup pending when the call starts is
    /// consumed, as the `WakeupException` it would throw is caught and the call retried.
    fn consume_pending_wakeup(&self) {
        self.wakeup.store(false, Ordering::SeqCst);
    }

    fn assignment(&self) -> io::Result<Vec<TopicPartition>> {
        let assignment = self
            .consumer()?
            .assignment()
            .map_err(|error| io_error("Failed to read the consumer assignment", &error))?;
        let mut partitions: Vec<TopicPartition> = assignment
            .elements()
            .iter()
            .map(|element| TopicPartition::new(element.topic(), element.partition()))
            .collect();
        partitions.sort();
        Ok(partitions)
    }

    /// The positions the consumer reports for the partitions it is fetching.
    fn consumer_positions(&self) -> io::Result<HashMap<TopicPartition, i64>> {
        let positions = self
            .consumer()?
            .position()
            .map_err(|error| io_error("Failed to read the consumer position", &error))?;
        Ok(positions
            .elements()
            .iter()
            .filter_map(|element| match element.offset() {
                Offset::Offset(offset) => Some((
                    TopicPartition::new(element.topic(), element.partition()),
                    offset,
                )),
                _ => None,
            })
            .collect())
    }

    /// `getConsumerPosition(tp, msg)`.
    fn get_consumer_position(
        &self,
        state: &State,
        positions: &HashMap<TopicPartition, i64>,
        tp: &TopicPartition,
    ) -> io::Result<i64> {
        self.consume_pending_wakeup();
        positions
            .get(tp)
            .or_else(|| state.start_positions.get(tp))
            .copied()
            .ok_or_else(|| io::Error::other(format!("No position is known for partition {tp}")))
    }

    fn get_stopping_offset(state: &State, tp: &TopicPartition) -> i64 {
        state.stopping_offsets.get(tp).copied().unwrap_or(i64::MAX)
    }

    fn unassign_partitions(&self, partitions_to_unassign: &[TopicPartition]) -> io::Result<()> {
        if partitions_to_unassign.is_empty() {
            return Ok(());
        }
        let mut tpl = TopicPartitionList::new();
        for tp in partitions_to_unassign {
            tpl.add_partition(tp.topic(), tp.partition());
        }
        self.consumer()?
            .incremental_unassign(&tpl)
            .map_err(|error| io_error("Failed to unassign partitions", &error))
    }

    /// The offset a partition's `OffsetSpec.latest()` consumer query returns: the end of the
    /// log for a consumer reading uncommitted records, the last stable offset otherwise.
    fn consumer_end_offset(&self, tp: &TopicPartition) -> io::Result<i64> {
        let mut query = TopicPartitionList::new();
        query
            .add_partition_offset(tp.topic(), tp.partition(), Offset::End)
            .map_err(|error| io_error("Failed to look up the end offset", &error))?;
        let consumer = self.consumer()?;
        let found = retrying(API_TIMEOUT, || {
            consumer.offsets_for_times(query.clone(), QUERY_TIMEOUT)
        })
        .map_err(|error| io_error("Failed to look up the end offset", &error))?;
        found
            .elements()
            .iter()
            .find_map(|element| match element.offset() {
                Offset::Offset(offset) => Some(offset),
                _ => None,
            })
            .ok_or_else(|| io::Error::other(format!("No end offset was returned for {tp}")))
    }

    fn consumer_beginning_offset(&self, tp: &TopicPartition) -> io::Result<i64> {
        let consumer = self.consumer()?;
        retrying(API_TIMEOUT, || {
            consumer.fetch_watermarks(tp.topic(), tp.partition(), QUERY_TIMEOUT)
        })
        .map(|(low, _)| low)
        .map_err(|error| io_error("Failed to look up the beginning offset", &error))
    }

    fn committed_offset(&self, tp: &TopicPartition) -> io::Result<Option<i64>> {
        self.consume_pending_wakeup();
        let mut query = TopicPartitionList::new();
        query.add_partition(tp.topic(), tp.partition());
        let consumer = self.consumer()?;
        let committed = retrying(API_TIMEOUT, || {
            consumer.committed_offsets(query.clone(), QUERY_TIMEOUT)
        })
        .map_err(|error| io_error("Failed to fetch the committed offset", &error))?;
        Ok(committed
            .elements()
            .iter()
            .find_map(|element| match element.offset() {
                Offset::Offset(offset) => Some(offset),
                _ => None,
            }))
    }

    /// The offset a partition assigned with the starting offset `starting_offset` reads from: the
    /// position `KafkaConsumer.position` resolves after the seek or the first fetch.
    fn resolve_starting_offset(
        &self,
        tp: &TopicPartition,
        starting_offset: i64,
    ) -> io::Result<i64> {
        match starting_offset {
            EARLIEST_OFFSET => self.consumer_beginning_offset(tp),
            LATEST_OFFSET => self.consumer_end_offset(tp),
            COMMITTED_OFFSET => {
                // Do nothing in Flink: the consumer first tries the committed offset of the
                // partition and then its offset reset policy.
                if let Some(committed) = self.committed_offset(tp)? {
                    return Ok(committed);
                }
                match self.auto_offset_reset.as_str() {
                    "earliest" | "smallest" | "beginning" => self.consumer_beginning_offset(tp),
                    "latest" | "largest" | "end" => self.consumer_end_offset(tp),
                    _ => Err(io::Error::other(format!(
                        "Undefined offset with no reset policy for partitions: [{tp}]"
                    ))),
                }
            }
            offset => Ok(offset),
        }
    }

    fn mark_empty_splits_as_finished(
        state: &mut State,
        records_by_splits: &mut KafkaPartitionSplitRecords,
    ) {
        // Some splits are discovered as empty when handling split additions. These splits should
        // be added to finished splits to clean up states in split fetcher and source reader.
        if !state.empty_splits.is_empty() {
            records_by_splits
                .finished_splits
                .extend(state.empty_splits.drain());
        }
    }

    fn poll_records(&self) -> io::Result<Option<Vec<ConsumerRecord>>> {
        let deadline = Instant::now() + POLL_TIMEOUT;
        let consumer = self.consumer()?;
        loop {
            // `consumer.wakeup()`: the pending wakeup makes this poll return at once.
            if self.wakeup.swap(false, Ordering::SeqCst) {
                return Ok(None);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            let slice = remaining.min(WAKEUP_CHECK_INTERVAL);
            match consumer.poll(slice) {
                Some(Ok(message)) => {
                    let mut records = vec![to_consumer_record(&message)];
                    while records.len() < self.max_poll_records {
                        match consumer.poll(Duration::ZERO) {
                            Some(Ok(message)) => records.push(to_consumer_record(&message)),
                            Some(Err(error)) if is_transient(&error) => {}
                            Some(Err(error)) => return Err(consumption_error(&error)),
                            None => break,
                        }
                    }
                    return Ok(Some(records));
                }
                Some(Err(error)) if is_transient(&error) => {}
                Some(Err(error)) => return Err(consumption_error(&error)),
                None => {}
            }
            if remaining.is_zero() {
                return Ok(Some(Vec::new()));
            }
        }
    }
}

/// `librdkafka` reports the broker conditions `kafka-clients` retries internally as errors from
/// `poll`; they are not failures of the fetch.
fn is_transient(error: &KafkaError) -> bool {
    is_retriable(error)
        || matches!(
            error.rdkafka_error_code(),
            Some(RDKafkaErrorCode::UnknownTopicOrPartition | RDKafkaErrorCode::UnknownTopic)
        )
}

fn consumption_error(error: &KafkaError) -> io::Error {
    io::Error::other(client_error(error))
}

fn to_consumer_record(message: &rdkafka::message::BorrowedMessage<'_>) -> ConsumerRecord {
    let (timestamp, timestamp_type) = match message.timestamp() {
        Timestamp::NotAvailable => (-1, TimestampType::NoTimestampType),
        Timestamp::CreateTime(timestamp) => (timestamp, TimestampType::CreateTime),
        Timestamp::LogAppendTime(timestamp) => (timestamp, TimestampType::LogAppendTime),
    };
    ConsumerRecord {
        topic: message.topic().to_owned(),
        partition: message.partition(),
        offset: message.offset(),
        timestamp,
        timestamp_type,
        key: message.key().map(<[u8]>::to_vec),
        value: message.payload().map(<[u8]>::to_vec),
        headers: message
            .headers()
            .map(|headers| {
                headers
                    .iter()
                    .map(|header| Header {
                        key: header.key.to_owned(),
                        value: header.value.map(<[u8]>::to_vec),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        leader_epoch: None,
    }
}

impl SplitReader<ConsumerRecord, KafkaPartitionSplit> for KafkaPartitionSplitReader {
    fn fetch(&self) -> io::Result<Records<ConsumerRecord>> {
        let assignment = self.assignment()?;
        // `poll` throws `WakeupException` after a wakeup, and `IllegalStateException` when
        // the consumer is not assigned any partitions. This happens if all assigned partitions
        // are invalid or empty (starting offset >= stopping offset). The empty partitions are
        // marked as finished and an empty record container returned; the split fetcher manager
        // closes this consumer.
        let polled = if assignment.is_empty() {
            None
        } else {
            self.poll_records()?
        };
        let Some(consumer_records) = polled else {
            let mut records_by_splits = KafkaPartitionSplitRecords::new(Vec::new());
            Self::mark_empty_splits_as_finished(&mut self.lock(), &mut records_by_splits);
            return Ok(Box::new(records_by_splits));
        };
        let mut records_by_splits = KafkaPartitionSplitRecords::new(consumer_records);
        let mut finished_partitions: Vec<TopicPartition> = Vec::new();
        {
            let mut state = self.lock();
            let positions = self.consumer_positions()?;
            for tp in self.assignment()? {
                let stopping_offset = Self::get_stopping_offset(&state, &tp);
                let consumer_position = self.get_consumer_position(&state, &positions, &tp)?;
                // Stop fetching when the consumer's position reaches the stoppingOffset.
                // Control messages may follow the last record; therefore, using the last
                // record's offset as a stopping condition could result in indefinite blocking.
                if consumer_position >= stopping_offset {
                    records_by_splits.set_partition_stopping_offset(&tp, stopping_offset);
                    finished_partitions.push(tp.clone());
                    records_by_splits.add_finished_split(KafkaPartitionSplit::to_split_id(&tp));
                }
            }
            Self::mark_empty_splits_as_finished(&mut state, &mut records_by_splits);
        }
        // Unassign the partitions that have finished.
        self.unassign_partitions(&finished_partitions)?;
        Ok(Box::new(records_by_splits))
    }

    fn handle_splits_changes(
        &self,
        splits_change: SplitsChange<'_, KafkaPartitionSplit>,
    ) -> io::Result<()> {
        // Get all the partition assignments and stopping offsets.
        let SplitsChange::Addition(splits) = splits_change else {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "The SplitChange type of SplitsRemoval is not supported.",
            ));
        };
        let already_assigned: HashSet<TopicPartition> = self.assignment()?.into_iter().collect();
        let mut new_partition_assignments: Vec<(TopicPartition, i64)> = Vec::new();
        let mut partitions_stopping_at_latest: Vec<TopicPartition> = Vec::new();
        let mut partitions_stopping_at_committed: HashSet<TopicPartition> = HashSet::new();
        {
            let mut state = self.lock();
            // Parse the starting and stopping offsets.
            for split in splits {
                let tp = split.get_topic_partition().clone();
                new_partition_assignments.push((tp.clone(), split.get_starting_offset()));
                if let Some(stopping_offset) = split.get_stopping_offset() {
                    if stopping_offset >= 0 {
                        state.stopping_offsets.insert(tp, stopping_offset);
                    } else if stopping_offset == LATEST_OFFSET {
                        partitions_stopping_at_latest.push(tp);
                    } else if stopping_offset == COMMITTED_OFFSET {
                        partitions_stopping_at_committed.insert(tp);
                    } else {
                        // This should not happen.
                        return Err(io::Error::other(format!(
                            "Invalid stopping offset {stopping_offset} for partition {tp}"
                        )));
                    }
                }
            }
        }
        // Assign new partitions, each at the offset its starting offset stands for.
        let mut to_unassign: Vec<TopicPartition> = Vec::new();
        let mut assignment = TopicPartitionList::new();
        let mut start_positions: Vec<(TopicPartition, i64)> = Vec::new();
        for (tp, starting_offset) in &new_partition_assignments {
            let resolved = self.resolve_starting_offset(tp, *starting_offset)?;
            if already_assigned.contains(tp) {
                to_unassign.push(tp.clone());
            }
            assignment
                .add_partition_offset(tp.topic(), tp.partition(), Offset::Offset(resolved))
                .map_err(|error| io_error("Failed to assign partitions", &error))?;
            start_positions.push((tp.clone(), resolved));
        }
        self.unassign_partitions(&to_unassign)?;
        if assignment.count() > 0 {
            self.consumer()?
                .incremental_assign(&assignment)
                .map_err(|error| io_error("Failed to assign partitions", &error))?;
        }
        self.lock().start_positions.extend(start_positions);
        // Setup the stopping offsets.
        self.acquire_and_set_stopping_offsets(
            &partitions_stopping_at_latest,
            &partitions_stopping_at_committed,
        )?;
        // After acquiring the starting and stopping offsets, remove the empty splits if
        // necessary.
        self.remove_empty_splits()
    }

    fn wake_up(&self) {
        self.wakeup.store(true, Ordering::SeqCst);
    }

    fn pause_or_resume_splits(
        &self,
        splits_to_pause: &[Arc<KafkaPartitionSplit>],
        splits_to_resume: &[Arc<KafkaPartitionSplit>],
    ) -> io::Result<()> {
        let list = |splits: &[Arc<KafkaPartitionSplit>]| {
            let mut tpl = TopicPartitionList::new();
            for split in splits {
                tpl.add_partition(split.get_topic(), split.get_partition());
            }
            tpl
        };
        self.consumer()?
            .resume(&list(splits_to_resume))
            .map_err(|error| io_error("Failed to resume partitions", &error))?;
        self.consumer()?
            .pause(&list(splits_to_pause))
            .map_err(|error| io_error("Failed to pause partitions", &error))
    }

    fn close(&self) -> io::Result<()> {
        // `consumer.close()`: runs on the fetcher thread when the fetcher shuts down. Every
        // commit completed in its task, so nothing else uses the consumer; the last reference
        // dropped here destroys the client and its connections.
        let consumer = self
            .consumer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if consumer.is_some() {
            LIVE_CONSUMERS.fetch_sub(1, Ordering::SeqCst);
            CLOSED_CONSUMERS.fetch_add(1, Ordering::SeqCst);
        }
        drop(consumer);
        Ok(())
    }
}

impl KafkaPartitionSplitReader {
    fn acquire_and_set_stopping_offsets(
        &self,
        partitions_stopping_at_latest: &[TopicPartition],
        partitions_stopping_at_committed: &HashSet<TopicPartition>,
    ) -> io::Result<()> {
        let mut end_offsets = Vec::new();
        for tp in partitions_stopping_at_latest {
            end_offsets.push((tp.clone(), self.consumer_end_offset(tp)?));
        }
        let mut committed = Vec::new();
        let mut sorted: Vec<&TopicPartition> = partitions_stopping_at_committed.iter().collect();
        sorted.sort();
        for tp in sorted {
            match self.committed_offset(tp)? {
                Some(offset) => committed.push((tp.clone(), offset)),
                None => {
                    return Err(io::Error::other(format!(
                        "Partition {tp} should stop at committed offset. But there is no committed offset of this partition for group {}",
                        self.group_id.as_deref().unwrap_or("null")
                    )));
                }
            }
        }
        let mut state = self.lock();
        state.stopping_offsets.extend(end_offsets);
        state.stopping_offsets.extend(committed);
        Ok(())
    }

    fn remove_empty_splits(&self) -> io::Result<()> {
        let mut empty_partitions: Vec<TopicPartition> = Vec::new();
        {
            let state = self.lock();
            let positions = self.consumer_positions()?;
            // If none of the partitions have any records,
            for tp in self.assignment()? {
                let starting_offset = self.get_consumer_position(&state, &positions, &tp)?;
                if starting_offset >= Self::get_stopping_offset(&state, &tp) {
                    empty_partitions.push(tp);
                }
            }
        }
        if !empty_partitions.is_empty() {
            // Add empty partitions to empty split set for later cleanup in fetch()
            self.lock().empty_splits.extend(
                empty_partitions
                    .iter()
                    .map(KafkaPartitionSplit::to_split_id),
            );
            // Un-assign partitions from Kafka consumer
            self.unassign_partitions(&empty_partitions)?;
        }
        Ok(())
    }
}

/// Flink's private `KafkaPartitionSplitRecords`.
struct KafkaPartitionSplitRecords {
    finished_splits: HashSet<String>,
    stopping_offsets: HashMap<TopicPartition, i64>,
    records_by_partition: Vec<(TopicPartition, VecDeque<ConsumerRecord>)>,
    next_partition: usize,
    current_topic_partition: Option<TopicPartition>,
    current_split_id: Option<String>,
    record_iterator: VecDeque<ConsumerRecord>,
    current_split_stopping_offset: Option<i64>,
}

impl KafkaPartitionSplitRecords {
    fn new(consumer_records: Vec<ConsumerRecord>) -> Self {
        let mut records_by_partition: Vec<(TopicPartition, VecDeque<ConsumerRecord>)> = Vec::new();
        for record in consumer_records {
            let tp = record.topic_partition();
            match records_by_partition
                .iter_mut()
                .find(|(existing, _)| *existing == tp)
            {
                Some((_, records)) => records.push_back(record),
                None => records_by_partition.push((tp, VecDeque::from([record]))),
            }
        }
        Self {
            finished_splits: HashSet::new(),
            stopping_offsets: HashMap::new(),
            records_by_partition,
            next_partition: 0,
            current_topic_partition: None,
            current_split_id: None,
            record_iterator: VecDeque::new(),
            current_split_stopping_offset: None,
        }
    }

    fn set_partition_stopping_offset(
        &mut self,
        topic_partition: &TopicPartition,
        stopping_offset: i64,
    ) {
        self.stopping_offsets
            .insert(topic_partition.clone(), stopping_offset);
    }

    fn add_finished_split(&mut self, split_id: String) {
        self.finished_splits.insert(split_id);
    }
}

impl RecordsWithSplitIds<ConsumerRecord> for KafkaPartitionSplitRecords {
    fn next_split(&mut self) -> Option<&str> {
        if let Some((tp, records)) = self.records_by_partition.get_mut(self.next_partition) {
            self.next_partition += 1;
            self.current_topic_partition = Some(tp.clone());
            self.record_iterator = std::mem::take(records);
            self.current_split_stopping_offset =
                Some(self.stopping_offsets.get(tp).copied().unwrap_or(i64::MAX));
            self.current_split_id = Some(tp.to_string());
            self.current_split_id.as_deref()
        } else {
            self.current_topic_partition = None;
            self.record_iterator = VecDeque::new();
            self.current_split_stopping_offset = None;
            self.current_split_id = None;
            None
        }
    }

    /// # Panics
    ///
    /// Panics when `next_split` did not return a split, like Flink's `NullPointerException`
    /// from `Preconditions.checkNotNull`.
    fn next_record_from_split(&mut self) -> Option<ConsumerRecord> {
        assert!(
            self.current_topic_partition.is_some(),
            "Make sure nextSplit() did not return null before iterate over the records split."
        );
        let stopping_offset = self
            .current_split_stopping_offset
            .expect("set together with the current partition");
        // Only emit records before stopping offset
        match self.record_iterator.pop_front() {
            Some(record) if record.offset < stopping_offset => Some(record),
            _ => None,
        }
    }

    fn finished_splits(&self) -> &HashSet<String> {
        &self.finished_splits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poll_errors_that_name_a_transient_broker_condition_are_skipped() {
        for code in [
            // retriable broker and connection conditions
            RDKafkaErrorCode::AllBrokersDown,
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::Resolve,
            RDKafkaErrorCode::OperationTimedOut,
            RDKafkaErrorCode::LeaderNotAvailable,
            RDKafkaErrorCode::NotLeaderForPartition,
            RDKafkaErrorCode::RequestTimedOut,
            RDKafkaErrorCode::NetworkException,
            RDKafkaErrorCode::BrokerNotAvailable,
            RDKafkaErrorCode::CoordinatorNotAvailable,
            RDKafkaErrorCode::NotCoordinator,
            // a topic that metadata does not know yet
            RDKafkaErrorCode::UnknownTopicOrPartition,
            RDKafkaErrorCode::UnknownTopic,
        ] {
            assert!(
                is_transient(&KafkaError::MessageConsumption(code)),
                "{code:?}"
            );
        }
        for code in [
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::GroupAuthorizationFailed,
            RDKafkaErrorCode::OffsetOutOfRange,
        ] {
            assert!(
                !is_transient(&KafkaError::MessageConsumption(code)),
                "{code:?}"
            );
        }
    }
}
