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
// Modified for Koral from source/enumerator/KafkaSourceEnumerator.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use super::initializer::{OffsetsInitializer, PartitionOffsetsRetriever};
use super::subscriber::KafkaSubscriber;
use super::{KafkaSourceEnumState, initializer};
use crate::admin::{Admin, ListOffsetsResultInfo, OffsetSpec, RdKafkaAdmin, RuntimeError};
use crate::source::KafkaSourceOptions;
use crate::split::{KafkaPartitionSplit, NO_STOPPING_OFFSET};
use crate::types::{OffsetAndTimestamp, Properties, TopicPartition, java_string_hash_code};
use koral_connector_api::source::{
    Boundedness, SourceError, SourceEvent, SplitEnumerator, SplitEnumeratorContext,
    SplitEnumeratorContextExt, SplitsAssignment,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// `KafkaSourceEnumerator.SplitOwnerSelector`: selects the target reader for a split while it
/// is enqueued in pending assignments. It is invoked on the coordinator thread.
pub type SplitOwnerSelector = Arc<dyn Fn(&KafkaPartitionSplit, i32) -> i32 + Send + Sync>;

/// Creates the admin client, as `AdminClient.create(props)` in `start()`.
pub type AdminFactory = Arc<dyn Fn(&Properties) -> io::Result<Arc<dyn Admin>> + Send + Sync>;

/// The default [`AdminFactory`]: a `librdkafka` client.
pub fn rdkafka_admin_factory() -> AdminFactory {
    Arc::new(|properties| {
        let admin = RdKafkaAdmin::create(properties).map_err(io::Error::other)?;
        Ok(Arc::new(admin) as Arc<dyn Admin>)
    })
}

/// `KafkaSourceEnumerator.PartitionChange`: the newly added partitions and removed partitions.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionChange {
    initial_partitions: BTreeSet<TopicPartition>,
    new_partitions: BTreeSet<TopicPartition>,
    removed_partitions: BTreeSet<TopicPartition>,
}

impl PartitionChange {
    pub fn get_initial_partitions(&self) -> &BTreeSet<TopicPartition> {
        &self.initial_partitions
    }

    pub fn get_new_partitions(&self) -> &BTreeSet<TopicPartition> {
        &self.new_partitions
    }

    pub fn get_removed_partitions(&self) -> &BTreeSet<TopicPartition> {
        &self.removed_partitions
    }

    pub fn is_empty(&self) -> bool {
        self.initial_partitions.is_empty()
            && self.new_partitions.is_empty()
            && self.removed_partitions.is_empty()
    }
}

/// The mutable state the enumerator and its `callAsync` handlers share. Every access is on the
/// coordinator thread, as in Flink; the mutex only gives the handlers shared ownership.
struct State {
    /// Partitions that have been assigned to readers.
    assigned_splits: BTreeMap<TopicPartition, KafkaPartitionSplit>,
    /// The splits that have been discovered during initialization but not assigned to readers
    /// yet.
    unassigned_splits: BTreeMap<TopicPartition, KafkaPartitionSplit>,
    /// The discovered and initialized partition splits that are waiting for owner reader to be
    /// ready.
    pending_partition_split_assignment: BTreeMap<usize, Vec<KafkaPartitionSplit>>,
    // This flag will be marked as true if periodically partition discovery is disabled AND the
    // initializing partition discovery has finished.
    no_more_new_partition_splits: bool,
    // this flag will be marked as true if initial partitions are discovered after enumerator
    // starts
    initial_discovery_finished: bool,
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What the handlers need besides the state.
struct Shared {
    subscriber: Arc<dyn KafkaSubscriber>,
    starting_offset_initializer: Arc<dyn OffsetsInitializer>,
    stopping_offset_initializer: Arc<dyn OffsetsInitializer>,
    new_discovery_offsets_initializer: Arc<dyn OffsetsInitializer>,
    context: Arc<dyn SplitEnumeratorContext<KafkaPartitionSplit>>,
    boundedness: Boundedness,
    split_owner_selector: SplitOwnerSelector,
    partition_discovery_interval_ms: i64,
    group_id: Option<String>,
    state: Mutex<State>,
}

/// Flink `KafkaSourceEnumerator`.
///
/// A core part of the enumerator is handling discovered splits. The following lifecycle applies
/// to splits:
///
/// 1. [`Self::get_subscribed_topic_partitions`] initially or periodically retrieves a list of
///    topic partitions in the worker thread.
/// 2. Partitions are consolidated in `check_partition_changes` in the coordinator thread.
/// 3. New partitions result in new splits, initialized through `initialize_partition_splits`,
///    where start/offsets are resolved in the worker thread through the
///    [`PartitionOffsetsRetrieverImpl`], which communicates with the broker.
/// 4. The new, initialized splits are put into the unassigned splits and the pending assignment
///    in `handle_partition_split_changes` in the coordinator thread.
/// 5. `assign_pending_partition_splits` eventually assigns the pending splits to readers, at
///    which point they move from the unassigned into the assigned splits.
/// 6. Checkpointing is performed on the unassigned and the assigned splits. The pending
///    assignment is ephemeral (FLINK-21817).
/// 7. In case of state migration, the start offset of unassigned splits may not be
///    initialized, so these partitions are reinjected into the discovery process during
///    `check_partition_changes`.
pub struct KafkaSourceEnumerator {
    shared: Arc<Shared>,
    properties: Properties,
    admin_factory: AdminFactory,
    admin_client: Option<Arc<dyn Admin>>,
}

impl KafkaSourceEnumerator {
    /// The constructor without restored state or a custom owner selector.
    pub fn new(
        subscriber: Arc<dyn KafkaSubscriber>,
        starting_offset_initializer: Arc<dyn OffsetsInitializer>,
        stopping_offset_initializer: Arc<dyn OffsetsInitializer>,
        properties: Properties,
        context: Arc<dyn SplitEnumeratorContext<KafkaPartitionSplit>>,
        boundedness: Boundedness,
    ) -> Result<Self, SourceError> {
        Self::with_state(
            subscriber,
            starting_offset_initializer,
            stopping_offset_initializer,
            properties,
            context,
            boundedness,
            &KafkaSourceEnumState::new(Vec::new(), false),
            None,
        )
    }

    /// The full constructor.
    ///
    /// Flink throws `NumberFormatException` for an unparsable `partition.discovery.interval.ms`
    /// and `IllegalStateException` for two splits of one partition in the restored state; the
    /// source creates enumerators in a call that returns `Result`, so both are errors here.
    #[expect(clippy::too_many_arguments, reason = "Flink's constructor parameters")]
    pub fn with_state(
        subscriber: Arc<dyn KafkaSubscriber>,
        starting_offset_initializer: Arc<dyn OffsetsInitializer>,
        stopping_offset_initializer: Arc<dyn OffsetsInitializer>,
        properties: Properties,
        context: Arc<dyn SplitEnumeratorContext<KafkaPartitionSplit>>,
        boundedness: Boundedness,
        kafka_source_enum_state: &KafkaSourceEnumState,
        split_owner_selector: Option<SplitOwnerSelector>,
    ) -> Result<Self, SourceError> {
        let split_owner_selector = split_owner_selector.unwrap_or_else(|| {
            Arc::new(|split: &KafkaPartitionSplit, num_readers: i32| {
                get_split_owner(split.get_topic_partition(), num_readers)
            })
        });
        let partition_discovery_interval_ms =
            KafkaSourceOptions::get_partition_discovery_interval_ms(&properties)?;
        let group_id = properties.get_property("group.id").map(str::to_owned);
        let assigned_splits = index_by_partition(kafka_source_enum_state.assigned_splits())?;
        let unassigned_splits = index_by_partition(kafka_source_enum_state.unassigned_splits())?;
        Ok(Self {
            shared: Arc::new(Shared {
                subscriber,
                starting_offset_initializer,
                stopping_offset_initializer,
                new_discovery_offsets_initializer: Arc::from(initializer::earliest()),
                context,
                boundedness,
                split_owner_selector,
                partition_discovery_interval_ms,
                group_id,
                state: Mutex::new(State {
                    assigned_splits,
                    unassigned_splits,
                    pending_partition_split_assignment: BTreeMap::new(),
                    no_more_new_partition_splits: false,
                    initial_discovery_finished: kafka_source_enum_state
                        .initial_discovery_finished(),
                }),
            }),
            properties,
            admin_factory: rdkafka_admin_factory(),
            admin_client: None,
        })
    }

    /// Replaces the factory of the admin client the enumerator creates in `start`.
    pub fn with_admin_factory(mut self, admin_factory: AdminFactory) -> Self {
        self.admin_factory = admin_factory;
        self
    }

    /// `getKafkaAdminClient`: a copy of the properties with the enumerator's client id.
    fn get_kafka_admin_client(&self) -> io::Result<Arc<dyn Admin>> {
        let mut admin_client_props = Properties::new();
        admin_client_props.put_all(&self.properties);
        // set client id prefix
        let client_id_prefix = admin_client_props
            .get_property("client.id.prefix")
            .map_or_else(|| "null".to_owned(), str::to_owned);
        admin_client_props.set_property(
            "client.id",
            format!("{client_id_prefix}-enumerator-admin-client"),
        );
        (self.admin_factory)(&admin_client_props)
    }

    /// `getPartitionChange` (`@VisibleForTesting`).
    #[doc(hidden)]
    pub fn get_partition_change(
        &self,
        fetched_partitions: &HashSet<TopicPartition>,
        initial_discovery: bool,
    ) -> PartitionChange {
        Self::partition_change(
            &lock(&self.shared.state),
            fetched_partitions,
            initial_discovery,
        )
    }

    fn partition_change(
        state: &State,
        fetched_partitions: &HashSet<TopicPartition>,
        initial_discovery: bool,
    ) -> PartitionChange {
        let mut removed_partitions = BTreeSet::new();
        let mut new_partitions: BTreeSet<TopicPartition> =
            fetched_partitions.iter().cloned().collect();
        let mut dedup_or_mark_as_removed = |tp: &TopicPartition| {
            if !new_partitions.remove(tp) {
                removed_partitions.insert(tp.clone());
            }
        };
        for tp in state.assigned_splits.keys() {
            dedup_or_mark_as_removed(tp);
        }
        for splits in state.pending_partition_split_assignment.values() {
            for split in splits {
                dedup_or_mark_as_removed(split.get_topic_partition());
            }
        }
        let mut initial_partitions = BTreeSet::new();
        if initial_discovery {
            initial_partitions.extend(std::mem::take(&mut new_partitions));
        }
        // migration path, ensure that partitions without offset are properly initialized
        for split in state.unassigned_splits.values() {
            if split.is_migrated() {
                initial_partitions.insert(split.get_topic_partition().clone());
            }
        }
        PartitionChange {
            initial_partitions,
            new_partitions,
            removed_partitions,
        }
    }

    /// `getPendingPartitionSplitAssignment` (`@VisibleForTesting`): a copy of the pending
    /// assignment.
    #[doc(hidden)]
    pub fn get_pending_partition_split_assignment(
        &self,
    ) -> BTreeMap<usize, Vec<KafkaPartitionSplit>> {
        lock(&self.shared.state)
            .pending_partition_split_assignment
            .clone()
    }

    /// The `noMoreNewPartitionSplits` flag, which Flink's tests read by reflection.
    #[doc(hidden)]
    pub fn is_no_more_new_partition_splits(&self) -> bool {
        lock(&self.shared.state).no_more_new_partition_splits
    }

    /// The properties of the admin client `start` created, which Flink's tests read from the
    /// client by reflection.
    #[doc(hidden)]
    pub fn admin_client_is_created(&self) -> bool {
        self.admin_client.is_some()
    }

    /// Puts splits into the pending assignment without selecting an owner, for the tests that
    /// Flink writes against the live map `getPendingPartitionSplitAssignment` returns.
    #[doc(hidden)]
    pub fn put_pending_partition_split_assignment(
        &self,
        reader: usize,
        splits: Vec<KafkaPartitionSplit>,
    ) {
        lock(&self.shared.state)
            .pending_partition_split_assignment
            .insert(reader, splits);
    }

    /// List subscribed topic partitions on Kafka brokers.
    ///
    /// NOTE: This runs only in the worker executor thread, because it requires network I/O with
    /// Kafka brokers.
    fn get_subscribed_topic_partitions(
        subscriber: &dyn KafkaSubscriber,
        admin_client: &dyn Admin,
    ) -> io::Result<HashSet<TopicPartition>> {
        subscriber.get_subscribed_topic_partitions(admin_client)
    }

    /// Check if there's any partition changes within subscribed topic partitions fetched by
    /// worker thread, and invoke `initialize_partition_splits` in worker thread to initialize
    /// splits for new partitions.
    ///
    /// NOTE: This runs only in the coordinator executor thread. Flink throws a
    /// `FlinkRuntimeException` for a worker failure from this handler; the handler panics with
    /// the same message, which fails the job as the thrown exception does.
    fn check_partition_changes(
        shared: &Arc<Shared>,
        admin_client: &Arc<dyn Admin>,
        fetched_partitions: io::Result<HashSet<TopicPartition>>,
    ) {
        let fetched_partitions = fetched_partitions.unwrap_or_else(|error| {
            panic!("Failed to list subscribed topic partitions due to {error}")
        });
        let partition_change = {
            let state = lock(&shared.state);
            Self::partition_change(
                &state,
                &fetched_partitions,
                !state.initial_discovery_finished,
            )
        };
        // A bounded source must reach `handle_partition_split_changes` even when nothing changed,
        // as that is where its readers are signalled. After a restore every subscribed partition
        // is already assigned, so the change is empty. This is Flink's FLINK-31006 repair
        // (apache/flink-connector-kafka commit 01e1a774, after the v5.0.0 pin): at the pin the
        // empty change returns here and a restored bounded source never finishes.
        let bounded_one_time_discovery = shared.boundedness == Boundedness::Bounded
            && shared.partition_discovery_interval_ms <= 0;
        if partition_change.is_empty() && !bounded_one_time_discovery {
            return;
        }
        let worker_shared = Arc::clone(shared);
        let worker_admin = Arc::clone(admin_client);
        let handler_shared = Arc::clone(shared);
        shared.context.call_async(
            move || {
                Self::initialize_partition_splits(&worker_shared, &worker_admin, &partition_change)
            },
            move |result| Self::handle_partition_split_changes(&handler_shared, result),
        );
    }

    /// Initialize splits for newly discovered partitions.
    ///
    /// The enumerator is responsible for fetching offsets when initializing splits if it uses a
    /// timestamp to initialize offsets, or specified offsets but the offset is not provided for
    /// the newly discovered partitions. Otherwise offsets are initialized by readers.
    ///
    /// NOTE: This runs only in the worker executor thread, because it potentially requires
    /// network I/O with Kafka brokers for fetching offsets.
    fn initialize_partition_splits(
        shared: &Shared,
        admin_client: &Arc<dyn Admin>,
        partition_change: &PartitionChange,
    ) -> io::Result<Vec<KafkaPartitionSplit>> {
        let new_partitions: Vec<TopicPartition> = partition_change
            .get_new_partitions()
            .iter()
            .cloned()
            .collect();
        let initial_partitions: Vec<TopicPartition> = partition_change
            .get_initial_partitions()
            .iter()
            .cloned()
            .collect();
        // initial partitions use OffsetsInitializer specified by the user while new partitions
        // use EARLIEST
        let mut starting_offsets: Vec<(TopicPartition, i64)> = Vec::new();
        let mut stopping_offsets: HashMap<TopicPartition, i64> = HashMap::new();
        if !new_partitions.is_empty() {
            Self::init_offsets(
                shared,
                admin_client,
                &new_partitions,
                shared.new_discovery_offsets_initializer.as_ref(),
                &mut starting_offsets,
                &mut stopping_offsets,
            )?;
        }
        if !initial_partitions.is_empty() {
            Self::init_offsets(
                shared,
                admin_client,
                &initial_partitions,
                shared.starting_offset_initializer.as_ref(),
                &mut starting_offsets,
                &mut stopping_offsets,
            )?;
        }
        let mut partition_splits: Vec<KafkaPartitionSplit> = Vec::new();
        for (tp, starting_offset) in starting_offsets {
            let stopping_offset = stopping_offsets
                .get(&tp)
                .copied()
                .unwrap_or(NO_STOPPING_OFFSET);
            let split =
                KafkaPartitionSplit::with_stopping_offset(tp, starting_offset, stopping_offset)?;
            if !partition_splits.contains(&split) {
                partition_splits.push(split);
            }
        }
        Ok(partition_splits)
    }

    fn init_offsets(
        shared: &Shared,
        admin_client: &Arc<dyn Admin>,
        partitions: &[TopicPartition],
        start_offset_initializer: &dyn OffsetsInitializer,
        starting_offsets: &mut Vec<(TopicPartition, i64)>,
        stopping_offsets: &mut HashMap<TopicPartition, i64>,
    ) -> io::Result<()> {
        let offsets_retriever =
            PartitionOffsetsRetrieverImpl::new(Arc::clone(admin_client), shared.group_id.clone());
        let started =
            start_offset_initializer.get_partition_offsets(partitions, &offsets_retriever)?;
        let mut started: Vec<_> = started.into_iter().collect();
        started.sort_by(|a, b| a.0.cmp(&b.0));
        for (tp, offset) in started {
            // `LinkedHashMap.putAll` keeps the position of a key that is already present.
            match starting_offsets
                .iter_mut()
                .find(|(existing, _)| *existing == tp)
            {
                Some(entry) => entry.1 = offset,
                None => starting_offsets.push((tp, offset)),
            }
        }
        stopping_offsets.extend(
            shared
                .stopping_offset_initializer
                .get_partition_offsets(partitions, &offsets_retriever)?,
        );
        Ok(())
    }

    /// Mark partition splits initialized by `initialize_partition_splits` as pending and try to
    /// assign pending splits to registered readers.
    ///
    /// NOTE: This runs only in the coordinator executor thread. A worker failure panics with
    /// Flink's message, as in `check_partition_changes`.
    fn handle_partition_split_changes(
        shared: &Arc<Shared>,
        result: io::Result<Vec<KafkaPartitionSplit>>,
    ) {
        let new_partition_splits = result
            .unwrap_or_else(|error| panic!("Failed to initialize partition splits due to {error}"));
        let readers = {
            let mut state = lock(&shared.state);
            state.initial_discovery_finished = true;
            if shared.partition_discovery_interval_ms <= 0 {
                // Partition discovery is disabled.
                state.no_more_new_partition_splits = true;
            }
            for split in &new_partition_splits {
                state
                    .unassigned_splits
                    .insert(split.get_topic_partition().clone(), split.clone());
            }
            // TODO (Flink): Handle removed partitions.
            Self::add_partition_split_change_to_pending_assignments(
                shared,
                &mut state,
                &new_partition_splits,
            );
            shared
                .context
                .registered_readers()
                .keys()
                .copied()
                .collect::<Vec<_>>()
        };
        Self::assign_pending_partition_splits(shared, &readers);
    }

    // This method should only be invoked in the coordinator executor thread.
    fn add_partition_split_change_to_pending_assignments(
        shared: &Shared,
        state: &mut State,
        new_partition_splits: &[KafkaPartitionSplit],
    ) {
        let num_readers = i32::try_from(shared.context.current_parallelism())
            .expect("the parallelism fits an int");
        let mut sorted_splits: Vec<&KafkaPartitionSplit> = new_partition_splits.iter().collect();
        sorted_splits.sort_by(|a, b| {
            a.get_topic_partition()
                .topic()
                .cmp(b.get_topic_partition().topic())
                .then(a.get_partition().cmp(&b.get_partition()))
        });
        for split in sorted_splits {
            let owner_reader = (shared.split_owner_selector)(split, num_readers);
            // Flink's `checkState`.
            assert!(
                owner_reader >= 0 && owner_reader < num_readers,
                "Invalid split owner {owner_reader} for split {split} with current parallelism {num_readers}"
            );
            let pending = state
                .pending_partition_split_assignment
                .entry(usize::try_from(owner_reader).expect("checked above"))
                .or_default();
            if !pending.contains(split) {
                pending.push(split.clone());
            }
        }
    }

    // This method should only be invoked in the coordinator executor thread.
    fn assign_pending_partition_splits(shared: &Shared, pending_readers: &[usize]) {
        let mut incremental_assignment: BTreeMap<usize, Vec<KafkaPartitionSplit>> = BTreeMap::new();
        {
            let mut state = lock(&shared.state);
            // Check if there's any pending splits for given readers
            for &pending_reader in pending_readers {
                Self::check_reader_registered(shared, pending_reader);
                // Remove pending assignment for the reader
                let pending_assignment_for_reader = state
                    .pending_partition_split_assignment
                    .remove(&pending_reader);
                if let Some(pending) =
                    pending_assignment_for_reader.filter(|splits| !splits.is_empty())
                {
                    // Mark pending partitions as already assigned
                    for split in &pending {
                        state
                            .assigned_splits
                            .insert(split.get_topic_partition().clone(), split.clone());
                        state.unassigned_splits.remove(split.get_topic_partition());
                    }
                    // Put pending assignment into incremental assignment
                    incremental_assignment
                        .entry(pending_reader)
                        .or_default()
                        .extend(pending);
                }
            }
        }
        // Assign pending splits to readers
        if !incremental_assignment.is_empty() {
            shared
                .context
                .assign_splits(SplitsAssignment::new(incremental_assignment));
        }
        // If periodically partition discovery is disabled and the initializing discovery has
        // done, signal NoMoreSplitsEvent to pending readers
        let no_more = lock(&shared.state).no_more_new_partition_splits;
        if no_more && shared.boundedness == Boundedness::Bounded {
            for &reader in pending_readers {
                shared.context.signal_no_more_splits(reader);
            }
        }
    }

    fn check_reader_registered(shared: &Shared, reader_id: usize) {
        // Flink's `IllegalStateException`.
        assert!(
            shared.context.registered_readers().contains_key(&reader_id),
            "Reader {reader_id} is not registered to source coordinator"
        );
    }

    /// `getSplitOwner` (`@VisibleForTesting`): the index of the target subtask that a specific
    /// Kafka partition should be assigned to.
    ///
    /// The resulting distribution of partitions of a single topic is uniform across subtasks and
    /// round-robin: strictly clockwise with respect to ascending subtask indices, using the
    /// partition id as the offset from a starting index (the index of the subtask which
    /// partition 0 of the topic is assigned to, determined using the topic name).
    #[doc(hidden)]
    pub fn get_split_owner(tp: &TopicPartition, num_readers: i32) -> i32 {
        get_split_owner(tp, num_readers)
    }
}

/// `getSplitOwner`.
fn get_split_owner(tp: &TopicPartition, num_readers: i32) -> i32 {
    let start_index =
        (java_string_hash_code(tp.topic()).wrapping_mul(31) & 0x7FFF_FFFF) % num_readers;
    // here, the assumption is that the id of Kafka partitions are always ascending starting
    // from 0, and therefore can be used directly as the offset clockwise from the start index
    start_index.wrapping_add(tp.partition()) % num_readers
}

fn index_by_partition(
    splits: Vec<KafkaPartitionSplit>,
) -> Result<BTreeMap<TopicPartition, KafkaPartitionSplit>, SourceError> {
    let mut indexed = BTreeMap::new();
    for split in splits {
        let tp = split.get_topic_partition().clone();
        // `Collectors.toMap` throws `IllegalStateException` for a duplicate key.
        if let Some(existing) = indexed.insert(tp.clone(), split.clone()) {
            return Err(format!(
                "Duplicate key {tp} (attempted merging values {existing} and {split})"
            )
            .into());
        }
    }
    Ok(indexed)
}

impl SplitEnumerator<KafkaPartitionSplit, KafkaSourceEnumState> for KafkaSourceEnumerator {
    /// Start the enumerator.
    ///
    /// Depending on `partition.discovery.interval.ms`, the enumerator triggers a one-time
    /// partition discovery, or schedules a callable for discovering partitions periodically.
    ///
    /// Flink's `AdminClient.create` throws when the client cannot be created; nothing catches
    /// it, so it panics with the message.
    fn start(&mut self) {
        let admin_client = self
            .get_kafka_admin_client()
            .unwrap_or_else(|error| panic!("Failed to create the Kafka admin client: {error}"));
        self.admin_client = Some(Arc::clone(&admin_client));
        let shared = Arc::clone(&self.shared);
        // Find splits where the start offset has been initialized but not yet assigned to
        // readers. These splits must not be reinitialized to keep offsets consistent with first
        // discovery.
        {
            let mut state = lock(&shared.state);
            let preinitialized_splits: Vec<KafkaPartitionSplit> = state
                .unassigned_splits
                .values()
                .filter(|split| !split.is_migrated())
                .cloned()
                .collect();
            if !preinitialized_splits.is_empty() {
                Self::add_partition_split_change_to_pending_assignments(
                    &shared,
                    &mut state,
                    &preinitialized_splits,
                );
            }
        }
        let subscriber = Arc::clone(&shared.subscriber);
        let handler_shared = Arc::clone(&shared);
        let worker_admin = Arc::clone(&admin_client);
        let handler_admin = Arc::clone(&admin_client);
        if shared.partition_discovery_interval_ms > 0 {
            let interval = Duration::from_millis(
                u64::try_from(shared.partition_discovery_interval_ms).unwrap_or(1),
            );
            shared.context.call_async_periodic(
                move || {
                    Self::get_subscribed_topic_partitions(
                        subscriber.as_ref(),
                        worker_admin.as_ref(),
                    )
                },
                move |result| {
                    Self::check_partition_changes(&handler_shared, &handler_admin, result)
                },
                Duration::ZERO,
                interval,
            );
        } else {
            shared.context.call_async(
                move || {
                    Self::get_subscribed_topic_partitions(
                        subscriber.as_ref(),
                        worker_admin.as_ref(),
                    )
                },
                move |result| {
                    Self::check_partition_changes(&handler_shared, &handler_admin, result)
                },
            );
        }
    }

    fn handle_split_request(&mut self, _subtask_id: usize, _requester_hostname: Option<&str>) {
        // the kafka source pushes splits eagerly, rather than act upon split requests
    }

    fn add_splits_back(&mut self, splits: Vec<KafkaPartitionSplit>, subtask_id: usize) {
        {
            let mut state = lock(&self.shared.state);
            for split in &splits {
                state
                    .unassigned_splits
                    .insert(split.get_topic_partition().clone(), split.clone());
                state.assigned_splits.remove(split.get_topic_partition());
            }
            Self::add_partition_split_change_to_pending_assignments(
                &self.shared,
                &mut state,
                &splits,
            );
        }
        // If the failed subtask has already restarted, we need to assign pending splits to it
        if self
            .shared
            .context
            .registered_readers()
            .contains_key(&subtask_id)
        {
            Self::assign_pending_partition_splits(&self.shared, &[subtask_id]);
        }
    }

    fn add_reader(&mut self, subtask_id: usize) {
        Self::assign_pending_partition_splits(&self.shared, &[subtask_id]);
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Result<KafkaSourceEnumState, SourceError> {
        let state = lock(&self.shared.state);
        Ok(KafkaSourceEnumState::from_assigned_and_unassigned(
            state.assigned_splits.values().cloned(),
            state.unassigned_splits.values().cloned(),
            state.initial_discovery_finished,
        ))
    }

    fn handle_source_event(&mut self, _subtask_id: usize, _source_event: Box<dyn SourceEvent>) {}

    fn close(&mut self) -> io::Result<()> {
        if let Some(admin_client) = self.admin_client.take() {
            admin_client.close();
        }
        Ok(())
    }
}

/// `KafkaSourceEnumerator.PartitionOffsetsRetrieverImpl`: the offsets retriever over an admin
/// client.
pub struct PartitionOffsetsRetrieverImpl {
    admin_client: Arc<dyn Admin>,
    group_id: Option<String>,
}

impl PartitionOffsetsRetrieverImpl {
    pub fn new(admin_client: Arc<dyn Admin>, group_id: Option<String>) -> Self {
        Self {
            admin_client,
            group_id,
        }
    }

    fn list_offsets(
        &self,
        topic_partition_offsets: &HashMap<TopicPartition, OffsetSpec>,
    ) -> io::Result<HashMap<TopicPartition, ListOffsetsResultInfo>> {
        self.admin_client
            .list_offsets(topic_partition_offsets)
            .map_err(|error| {
                let mut specs: Vec<_> = topic_partition_offsets.iter().collect();
                specs.sort_by(|a, b| a.0.cmp(b.0));
                let rendered: Vec<String> = specs
                    .iter()
                    .map(|(tp, spec)| format!("{tp}={}", offset_spec_text(**spec)))
                    .collect();
                io::Error::other(RuntimeError::with_cause(
                    format!(
                        "Failed to list offsets for topic partitions: {{{}}} due to",
                        rendered.join(", ")
                    ),
                    error,
                ))
            })
    }

    fn list_offsets_for_spec(
        &self,
        partitions: &[TopicPartition],
        offset_spec: OffsetSpec,
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        let specs: HashMap<TopicPartition, OffsetSpec> = partitions
            .iter()
            .map(|partition| (partition.clone(), offset_spec))
            .collect();
        Ok(self
            .list_offsets(&specs)?
            .into_iter()
            .map(|(tp, info)| (tp, info.offset))
            .collect())
    }
}

fn offset_spec_text(spec: OffsetSpec) -> String {
    match spec {
        OffsetSpec::Earliest => "EarliestSpec".to_owned(),
        OffsetSpec::Latest => "LatestSpec".to_owned(),
        OffsetSpec::ForTimestamp(timestamp) => format!("TimestampSpec({timestamp})"),
    }
}

impl PartitionOffsetsRetriever for PartitionOffsetsRetrieverImpl {
    fn committed_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        let committed = self
            .admin_client
            .list_consumer_group_offsets(self.group_id.as_deref(), partitions)
            .map_err(|error| {
                io::Error::other(RuntimeError::with_cause(
                    format!(
                        "Failed to fetch committed offsets for consumer group {} due to",
                        self.group_id.as_deref().unwrap_or("null")
                    ),
                    error,
                ))
            })?;
        Ok(committed
            .into_iter()
            .filter_map(|(tp, offset_and_metadata)| {
                offset_and_metadata.map(|oam| (tp, oam.offset()))
            })
            .collect())
    }

    fn end_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        self.list_offsets_for_spec(partitions, OffsetSpec::Latest)
    }

    fn beginning_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        self.list_offsets_for_spec(partitions, OffsetSpec::Earliest)
    }

    fn offsets_for_times(
        &self,
        timestamps_to_search: &HashMap<TopicPartition, i64>,
    ) -> io::Result<HashMap<TopicPartition, OffsetAndTimestamp>> {
        let specs: HashMap<TopicPartition, OffsetSpec> = timestamps_to_search
            .iter()
            .map(|(tp, timestamp)| (tp.clone(), OffsetSpec::ForTimestamp(*timestamp)))
            .collect();
        let mut result = HashMap::new();
        for (tp, info) in self.list_offsets(&specs)? {
            // OffsetAndTimestamp cannot be initialized with a negative offset, which is
            // possible if the timestamp does not correspond to an offset and the topic
            // partition is empty
            if info.offset >= 0 {
                result.insert(
                    tp,
                    OffsetAndTimestamp::new(info.offset, info.timestamp, info.leader_epoch)?,
                );
            }
        }
        Ok(result)
    }
}
