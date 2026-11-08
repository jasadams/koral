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
// Ported from flink-connector-kafka src/test/.../source/enumerator/KafkaSourceEnumeratorTest.java
// at v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The enumerator against a real broker with a recording context.
//!
//! Flink's test subscribes with a `TopicPatternSubscriber` "so that no exception if a subscribed
//! topic hasn't been created yet". That subscriber needs a regular-expression engine and is not
//! ported, so [`ExistingTopicsSubscriber`] does the same for the exact names the pattern joins:
//! it describes each topic and skips the ones the broker does not have.
//! `testKafkaClientProperties` reads the Java admin client's fields by reflection; here the
//! factory records the properties it is asked to create the client from.

mod support;

use koral_connector_api::source::{Boundedness, ReaderInfo, SplitEnumerator, SplitsAssignment};
use koral_connector_kafka::admin::{Admin, ClientErrorKind, RdKafkaAdmin};
use koral_connector_kafka::enumerator::initializer::{
    self, NoStoppingOffsetsInitializer, OffsetsInitializer, PartitionOffsetsRetriever,
};
use koral_connector_kafka::enumerator::subscriber::KafkaSubscriber;
use koral_connector_kafka::enumerator::{
    AdminFactory, KafkaSourceEnumState, KafkaSourceEnumerator, PartitionOffsetsRetrieverImpl,
};
use koral_connector_kafka::source::{CLIENT_ID_PREFIX, PARTITION_DISCOVERY_INTERVAL_MS};
use koral_connector_kafka::split::{EARLIEST_OFFSET, KafkaPartitionSplit, MIGRATED};
use koral_connector_kafka::types::{OffsetResetStrategy, Properties, TopicPartition};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};
use support::context::MockSplitEnumeratorContext;
use support::test_env::{GROUP_ID, NUM_PARTITIONS, NUM_RECORDS_PER_PARTITION, SharedEnv, TestEnv};

const NUM_SUBTASKS: usize = 3;
const DYNAMIC_TOPIC_NAME: &str = "dynamic_topic";
const NUM_PARTITIONS_DYNAMIC_TOPIC: i32 = 4;
const TOPIC1: &str = "topic";
const TOPIC2: &str = "pattern-topic";
const READER0: usize = 0;
const READER1: usize = 1;
const READER2: usize = 2;
const PARTITION_DISCOVERY_CALLABLE_INDEX: usize = 0;
const ENABLE_PERIODIC_PARTITION_DISCOVERY: bool = true;
const DISABLE_PERIODIC_PARTITION_DISCOVERY: bool = false;
/// The topic that never exists, which the tests subscribe to when Flink's `includeDynamicTopic`
/// is true and not under test: the broker is shared by parallel tests, so the one test that
/// creates a dynamic topic uses a topic of its own.
const PERIODIC_DYNAMIC_TOPIC_NAME: &str = "dynamic_topic_periodic";

static ENV: SharedEnv = SharedEnv::new();

type Context = MockSplitEnumeratorContext<KafkaPartitionSplit>;

fn pre_existing_topics() -> Vec<&'static str> {
    vec![TOPIC1, TOPIC2]
}

fn env() -> Arc<TestEnv> {
    ENV.acquire(|env| {
        env.setup_topic(TOPIC1, true, true, |env, topic| {
            env.get_records_for_topic(topic)
        });
        env.setup_topic(TOPIC2, true, true, |env, topic| {
            env.get_records_for_topic(topic)
        });
    })
}

fn retriever(env: &TestEnv) -> PartitionOffsetsRetrieverImpl {
    let admin: Arc<dyn Admin> = Arc::new(env.get_admin_client());
    PartitionOffsetsRetrieverImpl::new(admin, Some(GROUP_ID.to_owned()))
}

fn specific_offsets(env: &TestEnv) -> HashMap<TopicPartition, i64> {
    let retriever = retriever(env);
    let partitions = env.get_partitions_for_topics(&pre_existing_topics());
    let mut specific_offsets = HashMap::new();
    for (tp, end) in retriever.end_offsets(&partitions).unwrap() {
        let divisor = i64::from(tp.partition()) + 1;
        specific_offsets.insert(tp, end / divisor);
    }
    assert_eq!(specific_offsets.len(), 2 * NUM_PARTITIONS as usize);
    specific_offsets
}

/// The `TopicPatternSubscriber` of Flink's test, for exact topic names.
struct ExistingTopicsSubscriber {
    topics: Vec<String>,
}

impl KafkaSubscriber for ExistingTopicsSubscriber {
    fn get_subscribed_topic_partitions(
        &self,
        admin: &dyn Admin,
    ) -> io::Result<HashSet<TopicPartition>> {
        let mut subscribed = HashSet::new();
        for topic in &self.topics {
            match admin.describe_topics(std::slice::from_ref(topic)) {
                Ok(descriptions) => {
                    for description in descriptions.values() {
                        for partition in description.partitions() {
                            subscribed.insert(TopicPartition::new(description.name(), *partition));
                        }
                    }
                }
                Err(error) if error.kind() == ClientErrorKind::UnknownTopicOrPartition => {}
                Err(error) => return Err(io::Error::other(error)),
            }
        }
        Ok(subscribed)
    }

    fn simple_name(&self) -> &'static str {
        "ExistingTopicsSubscriber"
    }
}

/// `try (KafkaSourceEnumerator enumerator = ...)`.
struct Enumerator(KafkaSourceEnumerator);

impl Deref for Enumerator {
    type Target = KafkaSourceEnumerator;
    fn deref(&self) -> &KafkaSourceEnumerator {
        &self.0
    }
}

impl DerefMut for Enumerator {
    fn deref_mut(&mut self) -> &mut KafkaSourceEnumerator {
        &mut self.0
    }
}

impl Drop for Enumerator {
    fn drop(&mut self) {
        let _ = self.0.close();
    }
}

#[derive(Clone, Copy, Debug)]
enum StandardOffsetsInitializer {
    Earliest,
    Latest,
    Specific,
    Committed,
}

const STANDARD_OFFSETS_INITIALIZERS: [StandardOffsetsInitializer; 4] = [
    StandardOffsetsInitializer::Earliest,
    StandardOffsetsInitializer::Latest,
    StandardOffsetsInitializer::Specific,
    StandardOffsetsInitializer::Committed,
];

impl StandardOffsetsInitializer {
    fn offsets_initializer(self, env: &TestEnv) -> Arc<dyn OffsetsInitializer> {
        match self {
            Self::Earliest => Arc::from(initializer::earliest()),
            Self::Latest => Arc::from(initializer::latest()),
            Self::Specific => Arc::from(initializer::offsets_with(
                specific_offsets(env),
                OffsetResetStrategy::None,
            )),
            Self::Committed => Arc::from(initializer::committed_offsets()),
        }
    }
}

fn earliest() -> Arc<dyn OffsetsInitializer> {
    Arc::from(initializer::earliest())
}

#[allow(clippy::too_many_arguments)]
fn create_enumerator_full(
    env: &TestEnv,
    enum_context: Arc<Context>,
    partition_discovery_interval_ms: i64,
    topics_to_subscribe: &[String],
    assigned_splits: Vec<KafkaPartitionSplit>,
    unassigned_initial_splits: Vec<KafkaPartitionSplit>,
    override_properties: &Properties,
    starting_offsets_initializer: Arc<dyn OffsetsInitializer>,
    admin_factory: Option<AdminFactory>,
) -> Enumerator {
    create_enumerator_bounded(
        env,
        enum_context,
        partition_discovery_interval_ms,
        topics_to_subscribe,
        assigned_splits,
        unassigned_initial_splits,
        override_properties,
        starting_offsets_initializer,
        admin_factory,
        Boundedness::ContinuousUnbounded,
        false,
    )
}

/// Create the enumerator, controlling the boundedness of the source.
#[allow(clippy::too_many_arguments)]
fn create_enumerator_bounded(
    env: &TestEnv,
    enum_context: Arc<dyn koral_connector_api::source::SplitEnumeratorContext<KafkaPartitionSplit>>,
    partition_discovery_interval_ms: i64,
    topics_to_subscribe: &[String],
    assigned_splits: Vec<KafkaPartitionSplit>,
    unassigned_initial_splits: Vec<KafkaPartitionSplit>,
    override_properties: &Properties,
    starting_offsets_initializer: Arc<dyn OffsetsInitializer>,
    admin_factory: Option<AdminFactory>,
    boundedness: Boundedness,
    initial_discovery_finished: bool,
) -> Enumerator {
    let subscriber: Arc<dyn KafkaSubscriber> = Arc::new(ExistingTopicsSubscriber {
        topics: topics_to_subscribe.to_vec(),
    });
    let stopping_offsets_initializer: Arc<dyn OffsetsInitializer> =
        Arc::new(NoStoppingOffsetsInitializer);
    let mut props = env.standard_props();
    props.set_property("group.id", GROUP_ID);
    props.set_property(
        "key.deserializer",
        "org.apache.kafka.common.serialization.StringDeserializer",
    );
    props.set_property(
        "value.deserializer",
        "org.apache.kafka.common.serialization.StringDeserializer",
    );
    props.put_all(override_properties);
    props.set_property(
        PARTITION_DISCOVERY_INTERVAL_MS.key(),
        partition_discovery_interval_ms.to_string(),
    );
    let enumerator = KafkaSourceEnumerator::with_state(
        subscriber,
        starting_offsets_initializer,
        stopping_offsets_initializer,
        props,
        enum_context,
        boundedness,
        &KafkaSourceEnumState::from_assigned_and_unassigned(
            assigned_splits,
            unassigned_initial_splits,
            initial_discovery_finished,
        ),
        None,
    )
    .unwrap();
    Enumerator(match admin_factory {
        Some(factory) => enumerator.with_admin_factory(factory),
        None => enumerator,
    })
}

fn create_enumerator(
    env: &TestEnv,
    enum_context: Arc<Context>,
    enable_periodic_partition_discovery: bool,
) -> Enumerator {
    create_enumerator_with(
        env,
        enum_context,
        if enable_periodic_partition_discovery {
            1
        } else {
            -1
        },
        None,
        earliest(),
    )
}

fn create_enumerator_with(
    env: &TestEnv,
    enum_context: Arc<Context>,
    partition_discovery_interval_ms: i64,
    dynamic_topic: Option<&str>,
    starting_offsets_initializer: Arc<dyn OffsetsInitializer>,
) -> Enumerator {
    let mut topics: Vec<String> = pre_existing_topics()
        .iter()
        .map(|t| (*t).to_owned())
        .collect();
    if let Some(dynamic_topic) = dynamic_topic {
        topics.push(dynamic_topic.to_owned());
    }
    create_enumerator_full(
        env,
        enum_context,
        partition_discovery_interval_ms,
        &topics,
        Vec::new(),
        Vec::new(),
        &Properties::new(),
        starting_offsets_initializer,
        None,
    )
}

fn new_context() -> Arc<Context> {
    Arc::new(MockSplitEnumeratorContext::new(NUM_SUBTASKS))
}

// -------------- some common startup sequence ---------------

fn start_enumerator_and_register_readers(
    env: &TestEnv,
    context: &Context,
    enumerator: &mut Enumerator,
    offsets_initializer: &dyn OffsetsInitializer,
) {
    // Start the enumerator and it should schedule a one time task to discover and assign
    // partitions.
    enumerator.start();
    // register reader 0 before the partition discovery.
    register_reader(context, enumerator, READER0);
    assert!(context.get_splits_assignment_sequence().is_empty());
    // Run the partition discover callable and check the partition assignment.
    run_periodic_partition_discovery(context);
    verify_last_readers_assignments_with(
        env,
        context,
        &[READER0],
        &pre_existing_topics(),
        1,
        offsets_initializer,
    );
    // Register reader 1 after first partition discovery.
    register_reader(context, enumerator, READER1);
    verify_last_readers_assignments_with(
        env,
        context,
        &[READER1],
        &pre_existing_topics(),
        2,
        offsets_initializer,
    );
}

fn register_reader(context: &Context, enumerator: &mut Enumerator, reader: usize) {
    context.register_reader(reader, "location 0");
    enumerator.add_reader(reader);
}

fn verify_last_readers_assignments(
    env: &TestEnv,
    context: &Context,
    readers: &[usize],
    topics: &[&str],
    expected_assignment_seq_size: usize,
) {
    verify_last_readers_assignments_with(
        env,
        context,
        readers,
        topics,
        expected_assignment_seq_size,
        initializer::earliest().as_ref(),
    );
}

fn verify_last_readers_assignments_with(
    env: &TestEnv,
    context: &Context,
    readers: &[usize],
    topics: &[&str],
    expected_assignment_seq_size: usize,
    offsets_initializer: &dyn OffsetsInitializer,
) {
    verify_assignments(
        &get_expected_assignments(
            env,
            &readers.iter().copied().collect(),
            topics,
            offsets_initializer,
        ),
        &context.get_splits_assignment_sequence()[expected_assignment_seq_size - 1],
    );
}

fn sorted_labels(splits: &[KafkaPartitionSplit]) -> Vec<String> {
    let mut labels: Vec<String> = splits.iter().map(ToString::to_string).collect();
    labels.sort();
    labels
}

/// `containsExactlyInAnyOrderElementsOf`.
fn assert_in_any_order(
    actual: &[KafkaPartitionSplit],
    expected: &[KafkaPartitionSplit],
    what: &str,
) {
    assert_eq!(sorted_labels(actual), sorted_labels(expected), "{what}");
}

fn verify_assignments(
    expected_assignments: &BTreeMap<usize, Vec<KafkaPartitionSplit>>,
    actual_assignments: &BTreeMap<usize, Vec<KafkaPartitionSplit>>,
) {
    assert_eq!(
        actual_assignments.keys().collect::<Vec<_>>(),
        expected_assignments.keys().collect::<Vec<_>>()
    );
    for (reader, actual) in actual_assignments {
        assert_in_any_order(
            actual,
            &expected_assignments[reader],
            &format!("Assignment for reader {reader}"),
        );
    }
}

fn get_expected_assignments(
    env: &TestEnv,
    readers: &HashSet<usize>,
    topics: &[&str],
    starting_offsets_initializer: &dyn OffsetsInitializer,
) -> BTreeMap<usize, Vec<KafkaPartitionSplit>> {
    let mut expected_assignments: BTreeMap<usize, Vec<KafkaPartitionSplit>> = BTreeMap::new();
    let mut all_partitions: Vec<KafkaPartitionSplit> = Vec::new();
    for topic in topics
        .iter()
        .filter(|topic| !pre_existing_topics().contains(topic))
    {
        for i in 0..NUM_PARTITIONS_DYNAMIC_TOPIC {
            let tp = TopicPartition::new(*topic, i);
            all_partitions.push(create_split(env, &tp, starting_offsets_initializer));
        }
    }
    for tp in env.get_partitions_for_topics(&pre_existing_topics()) {
        if topics.contains(&tp.topic()) {
            all_partitions.push(create_split(env, &tp, starting_offsets_initializer));
        }
    }
    for split in all_partitions {
        let owner_reader = usize::try_from(KafkaSourceEnumerator::get_split_owner(
            split.get_topic_partition(),
            i32::try_from(NUM_SUBTASKS).unwrap(),
        ))
        .unwrap();
        if readers.contains(&owner_reader) {
            expected_assignments
                .entry(owner_reader)
                .or_default()
                .push(split);
        }
    }
    expected_assignments
}

fn create_split(
    env: &TestEnv,
    tp: &TopicPartition,
    starting_offsets_initializer: &dyn OffsetsInitializer,
) -> KafkaPartitionSplit {
    let retriever = retriever(env);
    let offsets = starting_offsets_initializer
        .get_partition_offsets(std::slice::from_ref(tp), &retriever)
        .unwrap();
    KafkaPartitionSplit::new(tp.clone(), offsets[tp]).unwrap()
}

fn get_all_assign_splits(context: &Context, topics: &[&str]) -> Vec<KafkaPartitionSplit> {
    context
        .get_splits_assignment_sequence()
        .iter()
        .flat_map(|assignment| assignment.values().flatten())
        .filter(|split| topics.contains(&split.get_topic()))
        .cloned()
        .collect()
}

fn as_enum_state(
    assignments: &BTreeMap<usize, Vec<KafkaPartitionSplit>>,
) -> Vec<KafkaPartitionSplit> {
    assignments.values().flatten().cloned().collect()
}

fn run_one_time_partition_discovery(context: &Context) {
    // Fetch potential topic descriptions
    context.run_next_one_time_callable();
    // Initialize offsets for discovered partitions
    if context.number_of_one_time_callables() > 0 {
        context.run_next_one_time_callable();
    }
}

fn run_periodic_partition_discovery(context: &Context) {
    // Fetch potential topic descriptions
    context.run_periodic_callable(PARTITION_DISCOVERY_CALLABLE_INDEX);
    // Initialize offsets for discovered partitions
    if context.number_of_one_time_callables() > 0 {
        context.run_next_one_time_callable();
    }
}

// ------------------------------------------------------------------------------------ tests

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_start_with_discover_partitions_once() {
    let env = env();
    let context = new_context();
    let mut enumerator =
        create_enumerator(&env, context.clone(), DISABLE_PERIODIC_PARTITION_DISCOVERY);
    // Start the enumerator and it should schedule a one time task to discover and assign
    // partitions.
    enumerator.start();
    assert_eq!(context.number_of_periodic_callables(), 0);
    assert_eq!(
        context.number_of_one_time_callables(),
        1,
        "A one time partition discovery callable should have been scheduled"
    );
    // enumerator just start noMoreNewPartitionSplits will be false
    assert!(!enumerator.is_no_more_new_partition_splits());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_start_with_periodic_partition_discovery() {
    let env = env();
    let context = new_context();
    let mut enumerator =
        create_enumerator(&env, context.clone(), ENABLE_PERIODIC_PARTITION_DISCOVERY);
    enumerator.start();
    assert_eq!(context.number_of_one_time_callables(), 0);
    assert_eq!(
        context.number_of_periodic_callables(),
        1,
        "A periodic partition discovery callable should have been scheduled"
    );
    assert!(!enumerator.is_no_more_new_partition_splits());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_discover_partitions_triggers_assignments() {
    let env = env();
    let context = new_context();
    let mut enumerator =
        create_enumerator(&env, context.clone(), DISABLE_PERIODIC_PARTITION_DISCOVERY);
    // Start the enumerator and it should schedule a one time task to discover and assign
    // partitions.
    enumerator.start();
    // register reader 0.
    register_reader(&context, &mut enumerator, READER0);
    register_reader(&context, &mut enumerator, READER1);
    assert!(context.get_splits_assignment_sequence().is_empty());
    // Run the partition discover callable and check the partition assignment.
    run_one_time_partition_discovery(&context);
    // Verify assignments for reader 0.
    verify_last_readers_assignments(
        &env,
        &context,
        &[READER0, READER1],
        &pre_existing_topics(),
        1,
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_reader_registration_triggers_assignments() {
    let env = env();
    let context = new_context();
    let mut enumerator =
        create_enumerator(&env, context.clone(), DISABLE_PERIODIC_PARTITION_DISCOVERY);
    enumerator.start();
    run_one_time_partition_discovery(&context);
    assert!(context.get_splits_assignment_sequence().is_empty());
    register_reader(&context, &mut enumerator, READER0);
    verify_last_readers_assignments(&env, &context, &[READER0], &pre_existing_topics(), 1);
    register_reader(&context, &mut enumerator, READER1);
    verify_last_readers_assignments(&env, &context, &[READER1], &pre_existing_topics(), 2);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_run_with_discover_partitions_once_to_check_no_more_split() {
    let env = env();
    let context = new_context();
    let mut enumerator =
        create_enumerator(&env, context.clone(), DISABLE_PERIODIC_PARTITION_DISCOVERY);
    enumerator.start();
    assert_eq!(
        context.number_of_one_time_callables(),
        1,
        "A one time partition discovery callable should have been scheduled"
    );
    assert_eq!(context.number_of_periodic_callables(), 0);
    // Run the partition discover callable and check the partition assignment.
    run_one_time_partition_discovery(&context);
    // enumerator noMoreNewPartitionSplits first will be false, when execute
    // handlePartitionSplitChanges will be set true
    assert!(enumerator.is_no_more_new_partition_splits());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_run_with_periodic_partition_discovery_once_to_check_no_more_split() {
    let env = env();
    let context = new_context();
    let mut enumerator =
        create_enumerator(&env, context.clone(), ENABLE_PERIODIC_PARTITION_DISCOVERY);
    enumerator.start();
    assert_eq!(context.number_of_one_time_callables(), 0);
    assert_eq!(
        context.number_of_periodic_callables(),
        1,
        "A periodic partition discovery callable should have been scheduled"
    );
    // Run the partition discover callable and check the partition assignment.
    run_periodic_partition_discovery(&context);
    // enumerator noMoreNewPartitionSplits first will be false, even when execute
    // handlePartitionSplitChanges it still be false
    assert!(!enumerator.is_no_more_new_partition_splits());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_run_with_discover_partitions_once_with_zero_ms_to_check_no_more_split() {
    let env = env();
    let context = new_context();
    // set partitionDiscoveryIntervalMs = 0
    let mut enumerator = create_enumerator_with(&env, context.clone(), 0, None, earliest());
    // Start the enumerator, and it should schedule a one time task to discover and assign
    // partitions.
    enumerator.start();
    assert_eq!(
        context.number_of_one_time_callables(),
        1,
        "A one time partition discovery callable should have been scheduled"
    );
    assert_eq!(context.number_of_periodic_callables(), 0);
    // Run the partition discover callable and check the partition assignment.
    run_one_time_partition_discovery(&context);
    // enumerator noMoreNewPartitionSplits first will be false, when execute
    // handlePartitionSplitChanges will be set true
    assert!(enumerator.is_no_more_new_partition_splits());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_discover_partitions_periodically() {
    let env = env();
    let context = new_context();
    let latest: Arc<dyn OffsetsInitializer> = Arc::from(initializer::latest());
    let mut enumerator = create_enumerator_with(
        &env,
        context.clone(),
        1,
        Some(PERIODIC_DYNAMIC_TOPIC_NAME),
        Arc::clone(&latest),
    );
    start_enumerator_and_register_readers(&env, &context, &mut enumerator, latest.as_ref());
    // invoke partition discovery callable again and there should be no new assignments.
    run_periodic_partition_discovery(&context);
    assert_eq!(
        context.get_splits_assignment_sequence().len(),
        2,
        "No assignments should be made because there is no partition change"
    );
    // create the dynamic topic.
    env.broker.create_topic(
        PERIODIC_DYNAMIC_TOPIC_NAME,
        NUM_PARTITIONS_DYNAMIC_TOPIC as u32,
    );
    // invoke partition discovery callable again.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        run_periodic_partition_discovery(&context);
        if context.get_splits_assignment_sequence().len() < 3 {
            assert!(
                std::time::Instant::now() < deadline,
                "the new partitions were not discovered in time"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        } else {
            break;
        }
    }
    // later elements are initialized with EARLIEST
    verify_last_readers_assignments_with(
        &env,
        &context,
        &[READER0, READER1],
        &[PERIODIC_DYNAMIC_TOPIC_NAME],
        3,
        initializer::earliest().as_ref(),
    );
    // new partitions use EARLIEST_OFFSET, while initial partitions use LATEST_OFFSET
    let initial_partition_assign = get_all_assign_splits(&context, &pre_existing_topics());
    assert!(!initial_partition_assign.is_empty());
    for split in &initial_partition_assign {
        assert_eq!(split.get_starting_offset(), NUM_RECORDS_PER_PARTITION);
    }
    let new_partition_assign = get_all_assign_splits(&context, &[PERIODIC_DYNAMIC_TOPIC_NAME]);
    assert!(!new_partition_assign.is_empty());
    for split in &new_partition_assign {
        assert_eq!(split.get_starting_offset(), EARLIEST_OFFSET);
    }
    drop(enumerator);
    env.broker.delete_topic(PERIODIC_DYNAMIC_TOPIC_NAME);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn should_lazily_initialize_split_offsets_on_migration() {
    struct FixedOffsets {
        unassigned2: TopicPartition,
        migrated_offset2: i64,
    }
    impl OffsetsInitializer for FixedOffsets {
        fn get_partition_offsets(
            &self,
            _partitions: &[TopicPartition],
            _retriever: &dyn PartitionOffsetsRetriever,
        ) -> io::Result<HashMap<TopicPartition, i64>> {
            Ok([(self.unassigned2.clone(), self.migrated_offset2)].into())
        }

        fn get_auto_offset_reset_strategy(&self) -> OffsetResetStrategy {
            OffsetResetStrategy::None
        }
    }
    let env = env();
    let assigned1 = TopicPartition::new(TOPIC1, 0);
    let assigned2 = TopicPartition::new(TOPIC1, 1);
    let unassigned1 = TopicPartition::new(TOPIC2, 0);
    let unassigned2 = TopicPartition::new(TOPIC2, 1);
    let migrated_offset2 = 22;
    let offsets_initializer: Arc<dyn OffsetsInitializer> = Arc::new(FixedOffsets {
        unassigned2: unassigned2.clone(),
        migrated_offset2,
    });
    let context = new_context();
    let split =
        |tp: &TopicPartition, offset: i64| KafkaPartitionSplit::new(tp.clone(), offset).unwrap();
    let mut enumerator = create_enumerator_full(
        &env,
        context.clone(),
        0,
        &pre_existing_topics()
            .iter()
            .map(|t| (*t).to_owned())
            .collect::<Vec<_>>(),
        vec![split(&assigned1, MIGRATED), split(&assigned2, 2)],
        vec![split(&unassigned1, 1), split(&unassigned2, MIGRATED)],
        &Properties::new(),
        offsets_initializer,
        None,
    );
    let state = enumerator.snapshot_state(1).unwrap();
    assert_in_any_order(
        &state.assigned_splits(),
        &[split(&assigned1, MIGRATED), split(&assigned2, 2)],
        "assigned",
    );
    assert_in_any_order(
        &state.unassigned_splits(),
        &[split(&unassigned1, 1), split(&unassigned2, MIGRATED)],
        "unassigned",
    );
    enumerator.start();
    run_one_time_partition_discovery(&context);
    let state2 = enumerator.snapshot_state(1).unwrap();
    // verify that only unassigned splits are migrated; assigned splits are tracked by the
    // reader, so any initialization on enumerator would be discarded
    assert_in_any_order(
        &state2.assigned_splits(),
        &[split(&assigned1, MIGRATED), split(&assigned2, 2)],
        "assigned after discovery",
    );
    assert_in_any_order(
        &state2.unassigned_splits(),
        &[
            split(&unassigned1, 1),
            split(&unassigned2, migrated_offset2),
        ],
        "unassigned after discovery",
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_add_splits_back() {
    for initializer_kind in STANDARD_OFFSETS_INITIALIZERS {
        let env = env();
        let offsets_initializer = initializer_kind.offsets_initializer(&env);
        let context = new_context();
        let mut enumerator = create_enumerator_with(
            &env,
            context.clone(),
            1,
            Some(DYNAMIC_TOPIC_NAME),
            Arc::clone(&offsets_initializer),
        );
        start_enumerator_and_register_readers(
            &env,
            &context,
            &mut enumerator,
            offsets_initializer.as_ref(),
        );
        // READER2 not yet assigned
        let unassigned_splits = enumerator
            .get_pending_partition_split_assignment()
            .get(&READER2)
            .cloned()
            .unwrap_or_default();
        assert_in_any_order(
            &enumerator.snapshot_state(1).unwrap().unassigned_splits(),
            &unassigned_splits,
            &format!("{initializer_kind:?}"),
        );
        // Simulate a reader failure.
        context.unregister_reader(READER0);
        let assigned_splits = context.get_splits_assignment_sequence()[0][&READER0].clone();
        let advanced_splits: Vec<KafkaPartitionSplit> = assigned_splits
            .iter()
            .map(|split| {
                KafkaPartitionSplit::new(
                    split.get_topic_partition().clone(),
                    split.get_starting_offset() + 1,
                )
                .unwrap()
            })
            .collect();
        enumerator.add_splits_back(advanced_splits.clone(), READER0);
        assert_eq!(
            context.get_splits_assignment_sequence().len(),
            2,
            "The added back splits should have not been assigned"
        );
        let state = enumerator.snapshot_state(2).unwrap();
        let mut expected_unassigned = advanced_splits.clone();
        expected_unassigned.extend(unassigned_splits.clone()); // READER0 + READER2
        assert_in_any_order(
            &state.unassigned_splits(),
            &expected_unassigned,
            "unassigned",
        );
        let assigned_now = state.assigned_splits();
        for split in &advanced_splits {
            assert!(!assigned_now.contains(split));
            // a partition is either assigned or unassigned, never both
            assert!(
                assigned_now
                    .iter()
                    .all(|assigned| assigned.get_topic_partition() != split.get_topic_partition()),
                "{split} is also in the assigned splits"
            );
        }
        // Simulate a reader recovery.
        register_reader(&context, &mut enumerator, READER0);
        verify_assignments(
            &[(READER0, advanced_splits.clone())].into(),
            &context.get_splits_assignment_sequence()[2],
        );
        assert_in_any_order(
            &enumerator.snapshot_state(3).unwrap().unassigned_splits(),
            &unassigned_splits,
            "unassigned after recovery",
        );
    }
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_work_with_preexisting_assignments() {
    let env = env();
    let preexisting_assignments;
    {
        let context1 = new_context();
        let mut enumerator =
            create_enumerator(&env, context1.clone(), ENABLE_PERIODIC_PARTITION_DISCOVERY);
        start_enumerator_and_register_readers(
            &env,
            &context1,
            &mut enumerator,
            initializer::earliest().as_ref(),
        );
        preexisting_assignments = as_enum_state(&context1.get_splits_assignment_sequence()[0]);
    }
    let context2 = new_context();
    let mut enumerator = create_enumerator_full(
        &env,
        context2.clone(),
        1,
        &pre_existing_topics()
            .iter()
            .map(|t| (*t).to_owned())
            .collect::<Vec<_>>(),
        preexisting_assignments,
        Vec::new(),
        &Properties::new(),
        earliest(),
        None,
    );
    enumerator.start();
    run_periodic_partition_discovery(&context2);
    register_reader(&context2, &mut enumerator, READER0);
    assert!(context2.get_splits_assignment_sequence().is_empty());
    register_reader(&context2, &mut enumerator, READER1);
    verify_last_readers_assignments(&env, &context2, &[READER1], &pre_existing_topics(), 1);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_kafka_client_properties() {
    let env = env();
    let mut properties = Properties::new();
    let client_id_prefix = "test-prefix";
    let default_timeout_ms = 99999;
    properties.set_property(CLIENT_ID_PREFIX.key(), client_id_prefix);
    properties.set_property("request.timeout.ms", default_timeout_ms.to_string());
    let seen: Arc<Mutex<Vec<Properties>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&seen);
    let factory: AdminFactory = Arc::new(move |props| {
        recorded.lock().unwrap().push(props.clone());
        Ok(Arc::new(RdKafkaAdmin::create(props).map_err(io::Error::other)?) as Arc<dyn Admin>)
    });
    let context = new_context();
    let mut enumerator = create_enumerator_full(
        &env,
        context,
        1,
        &pre_existing_topics()
            .iter()
            .map(|t| (*t).to_owned())
            .collect::<Vec<_>>(),
        Vec::new(),
        Vec::new(),
        &properties,
        earliest(),
        Some(factory),
    );
    enumerator.start();
    assert!(enumerator.admin_client_is_created());
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let client_id = seen[0].get_property("client.id").expect("a client id");
    assert!(client_id.starts_with(client_id_prefix), "{client_id}");
    assert_eq!(client_id, "test-prefix-enumerator-admin-client");
    assert_eq!(
        seen[0].get_property("request.timeout.ms"),
        Some(default_timeout_ms.to_string().as_str())
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_snapshot_state() {
    for initializer_kind in STANDARD_OFFSETS_INITIALIZERS {
        let env = env();
        let offsets_initializer = initializer_kind.offsets_initializer(&env);
        let context = new_context();
        let mut enumerator = create_enumerator_with(
            &env,
            context.clone(),
            -1,
            Some(DYNAMIC_TOPIC_NAME),
            Arc::clone(&offsets_initializer),
        );
        enumerator.start();
        // Step1: Before first discovery, so the state should be empty
        let state1 = enumerator.snapshot_state(1).unwrap();
        assert!(state1.assigned_splits().is_empty());
        assert!(state1.unassigned_splits().is_empty());
        assert!(!state1.initial_discovery_finished());
        register_reader(&context, &mut enumerator, READER0);
        register_reader(&context, &mut enumerator, READER1);
        // Step2: First partition discovery after start, but no assignments to readers
        context.run_next_one_time_callable();
        let state2 = enumerator.snapshot_state(2).unwrap();
        assert!(state2.assigned_splits().is_empty());
        assert!(state2.unassigned_splits().is_empty());
        assert!(!state2.initial_discovery_finished());
        // Step3: Assign partials partitions to reader0 and reader1
        context.run_next_one_time_callable();
        // The state should contain splits assigned to READER0 and READER1, but no READER2
        // register. Thus, both assignedPartitions and unassignedInitialPartitions are not empty.
        let state3 = enumerator.snapshot_state(2).unwrap();
        let expected = get_expected_assignments(
            &env,
            &[READER0, READER1].into_iter().collect(),
            &pre_existing_topics(),
            offsets_initializer.as_ref(),
        );
        let all_from_assignment: Vec<KafkaPartitionSplit> =
            expected.values().flatten().cloned().collect();
        assert_in_any_order(
            &state3.assigned_splits(),
            &all_from_assignment,
            &format!("{initializer_kind:?}"),
        );
        assert!(!state3.assigned_splits().is_empty());
        assert!(!state3.unassigned_splits().is_empty());
        assert!(state3.initial_discovery_finished());
        // Step3: register READER2, then all partitions are assigned
        register_reader(&context, &mut enumerator, READER2);
        let state4 = enumerator.snapshot_state(3).unwrap();
        let mut all = state3.assigned_splits();
        all.extend(state3.unassigned_splits());
        assert_in_any_order(&state4.assigned_splits(), &all, "state4 assigned");
        assert!(state4.unassigned_splits().is_empty());
        assert!(state4.initial_discovery_finished());
    }
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_partition_change_checking() {
    let env = env();
    let context = new_context();
    let mut enumerator =
        create_enumerator(&env, context.clone(), DISABLE_PERIODIC_PARTITION_DISCOVERY);
    enumerator.start();
    run_one_time_partition_discovery(&context);
    register_reader(&context, &mut enumerator, READER0);
    verify_last_readers_assignments(&env, &context, &[READER0], &pre_existing_topics(), 1);
    // All partitions of TOPIC1 and TOPIC2 should have been discovered now
    // Check partition change using only DYNAMIC_TOPIC_NAME-0
    let new_partition = TopicPartition::new(DYNAMIC_TOPIC_NAME, 0);
    let fetched_partitions: HashSet<TopicPartition> = [new_partition.clone()].into();
    let partition_change = enumerator.get_partition_change(&fetched_partitions, false);
    // Since enumerator never met DYNAMIC_TOPIC_NAME-0, it should be mark as a new partition
    let expected_new_partitions = [new_partition].into_iter().collect();
    // All existing topics are not in the fetchedPartitions, so they should be marked as removed
    let mut expected_removed_partitions = std::collections::BTreeSet::new();
    for i in 0..NUM_PARTITIONS as i32 {
        expected_removed_partitions.insert(TopicPartition::new(TOPIC1, i));
        expected_removed_partitions.insert(TopicPartition::new(TOPIC2, i));
    }
    assert_eq!(
        partition_change.get_new_partitions(),
        &expected_new_partitions
    );
    assert!(partition_change.get_initial_partitions().is_empty());
    assert_eq!(
        partition_change.get_removed_partitions(),
        &expected_removed_partitions
    );
}

// ------------------------------------------------------------ FLINK-31006 (after the v5.0.0 pin)

/// Records the order in which splits are assigned and no-more-splits is signalled.
struct RecordingSplitEnumeratorContext {
    inner: Context,
    events: Mutex<Vec<String>>,
}

impl RecordingSplitEnumeratorContext {
    fn new(parallelism: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: MockSplitEnumeratorContext::new(parallelism),
            events: Mutex::new(Vec::new()),
        })
    }
}

impl koral_connector_api::source::SplitEnumeratorContext<KafkaPartitionSplit>
    for RecordingSplitEnumeratorContext
{
    fn send_event_to_source_reader(
        &self,
        subtask_id: usize,
        event: Box<dyn koral_connector_api::source::SourceEvent>,
    ) {
        self.inner.send_event_to_source_reader(subtask_id, event);
    }

    fn current_parallelism(&self) -> usize {
        self.inner.current_parallelism()
    }

    fn registered_readers(&self) -> BTreeMap<usize, ReaderInfo<KafkaPartitionSplit>> {
        self.inner.registered_readers()
    }

    fn assign_splits(&self, assignment: SplitsAssignment<KafkaPartitionSplit>) {
        for subtask in assignment.assignment().keys() {
            self.events
                .lock()
                .unwrap()
                .push(format!("assignSplits:{subtask}"));
        }
        self.inner.assign_splits(assignment);
    }

    fn signal_no_more_splits(&self, subtask: usize) {
        self.events
            .lock()
            .unwrap()
            .push(format!("signalNoMoreSplits:{subtask}"));
        self.inner.signal_no_more_splits(subtask);
    }

    fn run_in_coordinator_thread(&self, runnable: Box<dyn FnOnce() + Send + 'static>) {
        self.inner.run_in_coordinator_thread(runnable);
    }

    fn call_async_boxed(
        &self,
        callable: koral_connector_api::source::BoxedCallable,
        handler: koral_connector_api::source::BoxedHandler,
    ) {
        self.inner.call_async_boxed(callable, handler);
    }

    fn call_async_periodic_boxed(
        &self,
        callable: koral_connector_api::source::BoxedPeriodicCallable,
        handler: koral_connector_api::source::BoxedHandler,
        initial_delay: std::time::Duration,
        period: std::time::Duration,
    ) {
        self.inner
            .call_async_periodic_boxed(callable, handler, initial_delay, period);
    }
}

fn register_reader_in(
    context: &RecordingSplitEnumeratorContext,
    enumerator: &mut Enumerator,
    reader: usize,
) {
    context.inner.register_reader(reader, "location 0");
    enumerator.add_reader(reader);
}

fn run_one_time_discovery_of(context: &RecordingSplitEnumeratorContext) {
    run_one_time_partition_discovery(&context.inner);
}

/// A bounded enumerator whose one-time discovery finds no partition change must still tell its
/// readers that no more splits are coming, both when it is restored with every subscribed
/// partition already assigned and when it starts without any partition to subscribe to.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_bounded_enumerator_signals_no_more_splits_without_partition_changes() {
    let env = env();
    let cases: Vec<(&str, Vec<String>, Vec<KafkaPartitionSplit>, bool)> = vec![
        (
            "restored with every partition assigned",
            pre_existing_topics()
                .iter()
                .map(|t| (*t).to_owned())
                .collect(),
            env.get_partitions_for_topics(&pre_existing_topics())
                .into_iter()
                .map(|tp| KafkaPartitionSplit::new(tp, 0).unwrap())
                .collect(),
            true,
        ),
        (
            "started without any partition",
            vec!["topic-that-does-not-exist".to_owned()],
            Vec::new(),
            false,
        ),
    ];
    for (description, topics, restored_assigned_splits, initial_discovery_finished) in cases {
        let context = RecordingSplitEnumeratorContext::new(NUM_SUBTASKS);
        let mut enumerator = create_enumerator_bounded(
            &env,
            context.clone(),
            -1,
            &topics,
            restored_assigned_splits,
            Vec::new(),
            &Properties::new(),
            earliest(),
            None,
            Boundedness::Bounded,
            initial_discovery_finished,
        );
        enumerator.start();
        // A reader that registers before the discovery callback returns.
        register_reader_in(&context, &mut enumerator, READER0);
        run_one_time_discovery_of(&context);
        // A reader that registers after it.
        register_reader_in(&context, &mut enumerator, READER1);
        assert_eq!(
            *context.events.lock().unwrap(),
            vec![
                "signalNoMoreSplits:0".to_owned(),
                "signalNoMoreSplits:1".to_owned()
            ],
            "{description}: each reader is told exactly once that the input ended, nothing else"
        );
    }
}

/// An unbounded source with one-time discovery must keep returning early on an empty partition
/// change: it has nothing to tell its readers, and treating the empty change as a finished
/// discovery would make a later restore initialise the partitions that appeared meanwhile from
/// the earliest offset instead of the configured one.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_unbounded_source_keeps_skipping_an_empty_partition_change() {
    let env = env();
    let context = new_context();
    let mut enumerator = create_enumerator_bounded(
        &env,
        context.clone(),
        -1,
        &["topic-that-does-not-exist".to_owned()],
        Vec::new(),
        Vec::new(),
        &Properties::new(),
        earliest(),
        None,
        Boundedness::ContinuousUnbounded,
        false,
    );
    enumerator.start();
    register_reader(&context, &mut enumerator, READER0);
    run_one_time_partition_discovery(&context);
    assert!(
        !enumerator
            .snapshot_state(1)
            .unwrap()
            .initial_discovery_finished(),
        "An empty change must not mark the discovery as finished"
    );
}

/// A restored bounded enumerator must not tell a reader that the input ended before the
/// discovery that follows the restore has assigned that reader its splits.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_restored_bounded_enumerator_assigns_before_it_signals() {
    let env = env();
    // Only TOPIC1 was assigned before the savepoint; TOPIC2 stands in for the partitions that
    // appeared while the job was down and that only the post-restore discovery can find.
    let restored_assigned_splits: Vec<KafkaPartitionSplit> = env
        .get_partitions_for_topics(&[TOPIC1])
        .into_iter()
        .map(|tp| KafkaPartitionSplit::new(tp, 0).unwrap())
        .collect();
    assert!(!restored_assigned_splits.is_empty());
    let context = RecordingSplitEnumeratorContext::new(NUM_SUBTASKS);
    let mut enumerator = create_enumerator_bounded(
        &env,
        context.clone(),
        -1,
        &pre_existing_topics()
            .iter()
            .map(|t| (*t).to_owned())
            .collect::<Vec<_>>(),
        restored_assigned_splits,
        Vec::new(),
        &Properties::new(),
        earliest(),
        None,
        Boundedness::Bounded,
        true,
    );
    enumerator.start();
    // Registers before the discovery callback, which is the ordering a restore produces.
    register_reader_in(&context, &mut enumerator, READER0);
    run_one_time_discovery_of(&context);
    assert_eq!(
        *context.events.lock().unwrap(),
        vec![
            "assignSplits:0".to_owned(),
            "signalNoMoreSplits:0".to_owned()
        ],
        "The reader must get its new splits before it is told the input ended"
    );
}

/// A bounded source whose partitions are discovered periodically is not finished by an empty
/// change: it cannot know that no partition will appear.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_bounded_enumerator_with_periodic_discovery_does_not_signal_on_an_empty_change() {
    let env = env();
    let context = RecordingSplitEnumeratorContext::new(NUM_SUBTASKS);
    let restored_assigned_splits: Vec<KafkaPartitionSplit> = env
        .get_partitions_for_topics(&pre_existing_topics())
        .into_iter()
        .map(|tp| KafkaPartitionSplit::new(tp, 0).unwrap())
        .collect();
    let mut enumerator = create_enumerator_bounded(
        &env,
        context.clone(),
        1,
        &pre_existing_topics()
            .iter()
            .map(|t| (*t).to_owned())
            .collect::<Vec<_>>(),
        restored_assigned_splits,
        Vec::new(),
        &Properties::new(),
        earliest(),
        None,
        Boundedness::Bounded,
        false,
    );
    enumerator.start();
    register_reader_in(&context, &mut enumerator, READER0);
    run_periodic_partition_discovery(&context.inner);
    assert!(
        context.events.lock().unwrap().is_empty(),
        "{:?}",
        context.events.lock().unwrap()
    );
    // the empty change did not mark the discovery as finished, as for an unbounded source
    assert!(
        !enumerator
            .snapshot_state(1)
            .unwrap()
            .initial_discovery_finished()
    );
}

// ------------------------------------------------------------ failures of the discovery

/// An admin client whose calls fail, to see what the enumerator does with a failed discovery.
struct FailingAdmin {
    inner: Arc<dyn Admin>,
    fail_describe: bool,
    fail_list_offsets: bool,
    /// How many times this admin client was closed.
    closes: Arc<std::sync::atomic::AtomicUsize>,
}

impl Admin for FailingAdmin {
    fn close(&self) {
        self.closes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.close();
    }

    fn describe_topics(
        &self,
        topics: &[String],
    ) -> Result<
        BTreeMap<String, koral_connector_kafka::admin::TopicDescription>,
        koral_connector_kafka::admin::ClientError,
    > {
        if self.fail_describe {
            return Err(koral_connector_kafka::admin::ClientError::new(
                ClientErrorKind::Other,
                "the broker is gone",
            ));
        }
        self.inner.describe_topics(topics)
    }

    fn list_consumer_group_offsets(
        &self,
        group_id: Option<&str>,
        partitions: &[TopicPartition],
    ) -> Result<
        HashMap<TopicPartition, Option<koral_connector_kafka::types::OffsetAndMetadata>>,
        koral_connector_kafka::admin::ClientError,
    > {
        self.inner.list_consumer_group_offsets(group_id, partitions)
    }

    fn list_offsets(
        &self,
        specs: &HashMap<TopicPartition, koral_connector_kafka::admin::OffsetSpec>,
    ) -> Result<
        HashMap<TopicPartition, koral_connector_kafka::admin::ListOffsetsResultInfo>,
        koral_connector_kafka::admin::ClientError,
    > {
        if self.fail_list_offsets {
            return Err(koral_connector_kafka::admin::ClientError::new(
                ClientErrorKind::Other,
                "the offsets cannot be listed",
            ));
        }
        self.inner.list_offsets(specs)
    }
}

fn failing_admin_factory(fail_describe: bool, fail_list_offsets: bool) -> AdminFactory {
    counting_admin_factory(
        fail_describe,
        fail_list_offsets,
        Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    )
}

fn counting_admin_factory(
    fail_describe: bool,
    fail_list_offsets: bool,
    closes: Arc<std::sync::atomic::AtomicUsize>,
) -> AdminFactory {
    Arc::new(move |props| {
        Ok(Arc::new(FailingAdmin {
            inner: Arc::new(RdKafkaAdmin::create(props).map_err(io::Error::other)?),
            fail_describe,
            fail_list_offsets,
            closes: Arc::clone(&closes),
        }) as Arc<dyn Admin>)
    })
}

/// The panic message of `run`, or `None` when it returned.
fn panic_message(run: impl FnOnce()) -> Option<String> {
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)).err()?;
    Some(
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default(),
    )
}

/// A discovery that fails fails the job, as the `FlinkRuntimeException` of Flink's handler does;
/// a bounded source must not finish with an empty input instead.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_a_failed_partition_discovery_fails_the_enumerator() {
    let env = env();
    for (boundedness, interval) in [
        (Boundedness::Bounded, -1),
        (Boundedness::ContinuousUnbounded, 1),
    ] {
        let context = RecordingSplitEnumeratorContext::new(NUM_SUBTASKS);
        let mut enumerator = create_enumerator_bounded(
            &env,
            context.clone(),
            interval,
            &pre_existing_topics()
                .iter()
                .map(|t| (*t).to_owned())
                .collect::<Vec<_>>(),
            Vec::new(),
            Vec::new(),
            &Properties::new(),
            earliest(),
            Some(failing_admin_factory(true, false)),
            boundedness,
            false,
        );
        enumerator.start();
        register_reader_in(&context, &mut enumerator, READER0);
        let message = panic_message(|| {
            if interval > 0 {
                run_periodic_partition_discovery(&context.inner);
            } else {
                run_one_time_discovery_of(&context);
            }
        })
        .unwrap_or_else(|| panic!("{boundedness:?}: the failed discovery did not fail"));
        assert!(
            message.contains("Failed to list subscribed topic partitions due to"),
            "{message}"
        );
        assert!(
            context.events.lock().unwrap().is_empty(),
            "no reader was told anything"
        );
        assert!(
            !enumerator
                .snapshot_state(1)
                .unwrap()
                .initial_discovery_finished()
        );
    }
}

/// The same for the lookup of the offsets of the discovered partitions.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_a_failed_offset_lookup_of_the_discovered_partitions_fails_the_enumerator() {
    let env = env();
    let context = RecordingSplitEnumeratorContext::new(NUM_SUBTASKS);
    let mut enumerator = create_enumerator_bounded(
        &env,
        context.clone(),
        -1,
        &pre_existing_topics()
            .iter()
            .map(|t| (*t).to_owned())
            .collect::<Vec<_>>(),
        Vec::new(),
        Vec::new(),
        &Properties::new(),
        Arc::from(koral_connector_kafka::enumerator::initializer::timestamp(0)),
        Some(failing_admin_factory(false, true)),
        Boundedness::Bounded,
        false,
    );
    enumerator.start();
    register_reader_in(&context, &mut enumerator, READER0);
    let message = panic_message(|| run_one_time_discovery_of(&context))
        .expect("the failed lookup did not fail");
    assert!(
        message.contains("Failed to initialize partition splits due to"),
        "{message}"
    );
    assert!(context.events.lock().unwrap().is_empty());
}

/// Closing the enumerator closes its admin client.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_closing_the_enumerator_closes_its_admin_client() {
    use std::sync::atomic::Ordering;
    let env = env();
    let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let context = new_context();
    let mut enumerator = create_enumerator_full(
        &env,
        context,
        -1,
        &pre_existing_topics()
            .iter()
            .map(|t| (*t).to_owned())
            .collect::<Vec<_>>(),
        Vec::new(),
        Vec::new(),
        &Properties::new(),
        earliest(),
        Some(counting_admin_factory(false, false, Arc::clone(&closes))),
    );
    enumerator.start();
    assert!(enumerator.admin_client_is_created());
    assert_eq!(closes.load(Ordering::SeqCst), 0);
    enumerator.close().unwrap();
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}
