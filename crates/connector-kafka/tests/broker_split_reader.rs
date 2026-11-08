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
// Ported from flink-connector-kafka src/test/.../source/reader/KafkaPartitionSplitReaderTest.java
// at v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The split reader against a real broker.
//!
//! Not ported: `testNumBytesInCounter` and `testPendingRecordsGauge` (metrics are deferred).
//! `testConsumerClientRackSupplier` and `testSetConsumerClientRackIgnoresNullAndEmpty` call a
//! helper that only exists to examine Java's `ConsumerConfig`; their counterparts are in
//! `client_config.rs`. The expected record timestamp of the record at offset 0 is 1, not 0 (see
//! `support/test_env.rs`).

mod support;

use koral_connector_base::source::{SplitReader, SplitsChange};
use koral_connector_kafka::reader::KafkaPartitionSplitReader;
use koral_connector_kafka::split::{
    COMMITTED_OFFSET, EARLIEST_OFFSET, KafkaPartitionSplit, LATEST_OFFSET, NO_STOPPING_OFFSET,
};
use koral_connector_kafka::types::{ConsumerRecord, Properties, TopicPartition};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use support::test_env::{GROUP_ID, NUM_RECORDS_PER_PARTITION, SharedEnv, TestEnv};

const NUM_SUBTASKS: i32 = 3;
const TOPIC1: &str = "topic1";
const TOPIC2: &str = "topic2";
const TOPIC3: &str = "topic3";

static ENV: SharedEnv = SharedEnv::new();

struct Fixture {
    env: Arc<TestEnv>,
    splits_by_owners: HashMap<i32, HashMap<String, KafkaPartitionSplit>>,
    earliest_offsets: HashMap<TopicPartition, i64>,
}

fn fixture() -> Fixture {
    let env = ENV.acquire(|env| {
        env.setup_topic(TOPIC1, true, true, |env, topic| {
            env.get_records_for_topic(topic)
        });
        env.setup_topic(TOPIC2, true, true, |env, topic| {
            env.get_records_for_topic(topic)
        });
        env.create_test_topic(TOPIC3);
    });
    let splits_by_owners = env.get_splits_by_owners(&[TOPIC1, TOPIC2], NUM_SUBTASKS);
    let earliest_offsets =
        TestEnv::get_earliest_offsets(&env.get_partitions_for_topics(&[TOPIC1, TOPIC2]));
    Fixture {
        env,
        splits_by_owners,
        earliest_offsets,
    }
}

fn create_reader(env: &TestEnv) -> KafkaPartitionSplitReader {
    create_reader_with(env, &Properties::new())
}

fn create_reader_with(
    env: &TestEnv,
    additional_properties: &Properties,
) -> KafkaPartitionSplitReader {
    let mut props = env.standard_props();
    props.set_property("group.id", GROUP_ID);
    props.set_property(
        "key.deserializer",
        "org.apache.kafka.common.serialization.ByteArrayDeserializer",
    );
    props.set_property(
        "value.deserializer",
        "org.apache.kafka.common.serialization.ByteArrayDeserializer",
    );
    props.set_property("auto.offset.reset", "none");
    props.put_all(additional_properties);
    KafkaPartitionSplitReader::new(&props, 0, None).unwrap()
}

fn assign_splits(
    reader: &KafkaPartitionSplitReader,
    splits: &HashMap<String, KafkaPartitionSplit>,
) {
    let arcs: Vec<Arc<KafkaPartitionSplit>> = splits.values().cloned().map(Arc::new).collect();
    reader
        .handle_splits_changes(SplitsChange::Addition(&arcs))
        .unwrap();
}

fn add_splits(
    reader: &KafkaPartitionSplitReader,
    splits: Vec<KafkaPartitionSplit>,
) -> io_result::Result {
    let arcs: Vec<Arc<KafkaPartitionSplit>> = splits.into_iter().map(Arc::new).collect();
    reader.handle_splits_changes(SplitsChange::Addition(&arcs))
}

mod io_result {
    pub type Result = std::io::Result<()>;
}

fn verify_consumed(
    split: &KafkaPartitionSplit,
    expected_starting_offset: i64,
    consumed: &[ConsumerRecord],
) -> bool {
    let mut expected_offset = expected_starting_offset;
    for record in consumed {
        let expected_value = i32::try_from(expected_offset).unwrap();
        let expected_timestamp = (expected_offset * 1000).max(1);
        let value = i32::from_be_bytes(record.value.as_deref().unwrap().try_into().unwrap());
        assert_eq!(value, expected_value);
        assert_eq!(record.offset, expected_offset);
        assert_eq!(record.timestamp, expected_timestamp);
        expected_offset += 1;
    }
    match split.get_stopping_offset() {
        Some(stopping_offset) => expected_offset == stopping_offset,
        None => false,
    }
}

fn assign_splits_and_fetch_until_finish(
    fixture: &Fixture,
    reader: &KafkaPartitionSplitReader,
    reader_id: i32,
) {
    let splits = &fixture.splits_by_owners[&reader_id];
    assign_splits(reader, splits);
    let mut num_consumed_records: HashMap<String, usize> = HashMap::new();
    let mut finished_splits: HashSet<String> = HashSet::new();
    while finished_splits.len() < splits.len() {
        let mut records_by_split_ids = reader.fetch().unwrap();
        while let Some(split_id) = records_by_split_ids.next_split().map(str::to_owned) {
            // Collect the records in this split.
            let mut split_fetch: Vec<ConsumerRecord> = Vec::new();
            while let Some(record) = records_by_split_ids.next_record_from_split() {
                split_fetch.push(record);
            }
            // Compute the expected next offset for the split.
            let tp = splits[&split_id].get_topic_partition();
            let earliest_offset = fixture.earliest_offsets[tp];
            let num_consumed_records_for_split =
                num_consumed_records.get(&split_id).copied().unwrap_or(0);
            let expected_starting_offset =
                earliest_offset + i64::try_from(num_consumed_records_for_split).unwrap();
            // verify the consumed records.
            if verify_consumed(&splits[&split_id], expected_starting_offset, &split_fetch) {
                finished_splits.insert(split_id.clone());
            }
            *num_consumed_records.entry(split_id).or_default() += split_fetch.len();
        }
    }
    // Verify the number of records consumed from each split.
    for (split_id, record_count) in &num_consumed_records {
        let tp = splits[split_id].get_topic_partition();
        let earliest_offset = fixture.earliest_offsets[tp];
        let expected_record_count = NUM_RECORDS_PER_PARTITION - earliest_offset;
        assert_eq!(
            i64::try_from(*record_count).unwrap(),
            expected_record_count,
            "{} should have {expected_record_count} records.",
            splits[split_id]
        );
    }
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_handle_split_change_and_fetch() {
    let fixture = fixture();
    let reader = create_reader(&fixture.env);
    assign_splits_and_fetch_until_finish(&fixture, &reader, 0);
    assign_splits_and_fetch_until_finish(&fixture, &reader, 1);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_wake_up() {
    let fixture = fixture();
    let reader = Arc::new(create_reader(&fixture.env));
    let non_existing_topic_partition = TopicPartition::new("NotExist", 0);
    add_splits(
        &reader,
        vec![KafkaPartitionSplit::new(non_existing_topic_partition, 0).unwrap()],
    )
    .unwrap();
    let finished = Arc::new(AtomicBool::new(false));
    let error = Arc::new(std::sync::Mutex::new(None));
    let thread_reader = Arc::clone(&reader);
    let thread_finished = Arc::clone(&finished);
    let thread_error = Arc::clone(&error);
    let t = std::thread::Builder::new()
        .name("testWakeUp-thread".to_owned())
        .spawn(move || {
            if let Err(e) = thread_reader.fetch() {
                *thread_error.lock().unwrap() = Some(e.to_string());
            }
            thread_finished.store(true, Ordering::SeqCst);
        })
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !finished.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        reader.wake_up();
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(
        finished.load(Ordering::SeqCst),
        "the fetch did not return after wake_up"
    );
    t.join().unwrap();
    assert_eq!(*error.lock().unwrap(), None);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_wakeup_then_assign() {
    let fixture = fixture();
    let reader = create_reader(&fixture.env);
    // Assign splits with records
    assign_splits(&reader, &fixture.splits_by_owners[&0]);
    // Run a fetch operation, and it should not block
    reader.fetch().unwrap();
    // Wake the reader up then assign a new split. This assignment should not throw
    // WakeupException.
    reader.wake_up();
    let tp = TopicPartition::new(TOPIC1, 0);
    add_splits(
        &reader,
        vec![KafkaPartitionSplit::new(tp, EARLIEST_OFFSET).unwrap()],
    )
    .unwrap();
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_assign_empty_split() {
    let fixture = fixture();
    let reader = create_reader(&fixture.env);
    let normal_split = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC1, 0),
        EARLIEST_OFFSET,
        NO_STOPPING_OFFSET,
    )
    .unwrap();
    let empty_split = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC2, 0),
        NUM_RECORDS_PER_PARTITION,
        NUM_RECORDS_PER_PARTITION,
    )
    .unwrap();
    let empty_split_with_zero_stopping_offset =
        KafkaPartitionSplit::with_stopping_offset(TopicPartition::new(TOPIC3, 0), 0, 0).unwrap();
    add_splits(
        &reader,
        vec![
            normal_split,
            empty_split.clone(),
            empty_split_with_zero_stopping_offset.clone(),
        ],
    )
    .unwrap();
    // Fetch and check empty splits is added to finished splits
    let records_with_split_ids = reader.fetch().unwrap();
    assert!(records_with_split_ids.finished_splits().contains(
        koral_connector_api::source::SourceSplit::split_id(&empty_split)
    ));
    assert!(records_with_split_ids.finished_splits().contains(
        koral_connector_api::source::SourceSplit::split_id(&empty_split_with_zero_stopping_offset)
    ));
    // Assign another valid split to avoid consumer.poll() blocking
    let another_normal_split = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC1, 1),
        EARLIEST_OFFSET,
        NO_STOPPING_OFFSET,
    )
    .unwrap();
    add_splits(&reader, vec![another_normal_split]).unwrap();
    // Fetch again and check empty split set is cleared
    let records_with_split_ids = reader.fetch().unwrap();
    assert!(records_with_split_ids.finished_splits().is_empty());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_using_committed_offsets_with_none_offset_reset_strategy() {
    let fixture = fixture();
    let mut props = Properties::new();
    props.set_property("group.id", "using-committed-offset-with-none-offset-reset");
    let reader = create_reader_with(&fixture.env, &props);
    // We expect that there is a committed offset, but the group does not actually have a
    // committed offset, and the offset reset strategy is none (Throw exception to the consumer
    // if no previous offset is found for the consumer's group); So it is expected to throw an
    // exception that missing the committed offset.
    let error = add_splits(
        &reader,
        vec![KafkaPartitionSplit::new(TopicPartition::new(TOPIC1, 0), COMMITTED_OFFSET).unwrap()],
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Undefined offset with no reset policy for partition"),
        "{error}"
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_using_committed_offsets_with_earliest_or_latest_offset_reset_strategy() {
    for (offset_reset_strategy, expected_offset) in [("earliest", 0), ("latest", 10)] {
        let fixture = fixture();
        let mut props = Properties::new();
        props.set_property("auto.offset.reset", offset_reset_strategy);
        props.set_property("group.id", "using-committed-offset");
        let reader = create_reader_with(&fixture.env, &props);
        // Add committed offset split
        let partition = TopicPartition::new(TOPIC1, 0);
        add_splits(
            &reader,
            vec![KafkaPartitionSplit::new(partition.clone(), COMMITTED_OFFSET).unwrap()],
        )
        .unwrap();
        // Verify that the current offset of the consumer is the expected offset
        assert_eq!(
            reader.position(&partition).unwrap(),
            expected_offset,
            "{offset_reset_strategy}"
        );
    }
}

/// The committed offset of a partition is where a split starting at `COMMITTED_OFFSET` begins, and
/// the offset reset strategy is not consulted.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_using_committed_offsets_starts_at_the_committed_offset() {
    use rdkafka::consumer::{CommitMode, Consumer};
    use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
    let fixture = fixture();
    let partition = TopicPartition::new(TOPIC1, 3);
    // a group of its own, so that no other reader's offsets move the committed offset
    let group = "committed-start-test";
    let mut commit = TopicPartitionList::new();
    commit
        .add_partition_offset(partition.topic(), partition.partition(), Offset::Offset(5))
        .unwrap();
    fixture
        .env
        .consumer_for_group(group)
        .commit(&commit, CommitMode::Sync)
        .unwrap();
    for offset_reset_strategy in ["earliest", "latest", "none"] {
        let mut props = Properties::new();
        props.set_property("auto.offset.reset", offset_reset_strategy);
        props.set_property("group.id", group);
        let reader = create_reader_with(&fixture.env, &props);
        add_splits(
            &reader,
            vec![KafkaPartitionSplit::new(partition.clone(), COMMITTED_OFFSET).unwrap()],
        )
        .unwrap();
        assert_eq!(
            reader.position(&partition).unwrap(),
            5,
            "{offset_reset_strategy}"
        );
    }
}

/// Adds a split for a partition that is already assigned: the partition restarts at the new
/// starting offset, as `KafkaConsumer.assign` followed by a seek does.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_adding_an_assigned_partition_again_restarts_it_at_the_new_offset() {
    let fixture = fixture();
    let reader = create_reader(&fixture.env);
    let tp = TopicPartition::new(TOPIC1, 4);
    add_splits(
        &reader,
        vec![KafkaPartitionSplit::new(tp.clone(), 0).unwrap()],
    )
    .unwrap();
    assert_eq!(reader.position(&tp).unwrap(), 0);
    add_splits(
        &reader,
        vec![KafkaPartitionSplit::new(tp.clone(), 7).unwrap()],
    )
    .unwrap();
    assert_eq!(reader.position(&tp).unwrap(), 7);
}

/// A split stops at its stopping offset: the records before it are emitted, the record at it is
/// not, and the split is reported finished once the consumer has passed it. A second fetch does
/// not report it again.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_a_split_stops_at_its_stopping_offset_and_is_finished_once() {
    let fixture = fixture();
    let reader = create_reader(&fixture.env);
    // topic1 partition 9 holds offsets 9 only (earliest 9, end 10); partition 2 holds 2..10
    let stops_early =
        KafkaPartitionSplit::with_stopping_offset(TopicPartition::new(TOPIC1, 2), 2, 5).unwrap();
    let stops_at_end =
        KafkaPartitionSplit::with_stopping_offset(TopicPartition::new(TOPIC1, 3), 3, 10).unwrap();
    add_splits(&reader, vec![stops_early.clone(), stops_at_end.clone()]).unwrap();
    let mut emitted: HashMap<String, Vec<i64>> = HashMap::new();
    let mut finished: Vec<String> = Vec::new();
    while finished.len() < 2 {
        let mut records = reader.fetch().unwrap();
        while let Some(split_id) = records.next_split().map(str::to_owned) {
            while let Some(record) = records.next_record_from_split() {
                emitted
                    .entry(split_id.clone())
                    .or_default()
                    .push(record.offset);
            }
        }
        finished.extend(records.finished_splits().iter().cloned());
    }
    finished.sort();
    let mut expected_finished = vec![
        koral_connector_api::source::SourceSplit::split_id(&stops_early).to_owned(),
        koral_connector_api::source::SourceSplit::split_id(&stops_at_end).to_owned(),
    ];
    expected_finished.sort();
    assert_eq!(finished, expected_finished);
    assert_eq!(
        emitted[koral_connector_api::source::SourceSplit::split_id(&stops_early)],
        vec![2, 3, 4]
    );
    assert_eq!(
        emitted[koral_connector_api::source::SourceSplit::split_id(&stops_at_end)],
        (3..10).collect::<Vec<_>>()
    );
    // Assign another valid split to avoid consumer.poll() blocking, then check that the finished
    // splits are not reported again: they were unassigned.
    let another = KafkaPartitionSplit::new(TopicPartition::new(TOPIC1, 5), 5).unwrap();
    add_splits(&reader, vec![another]).unwrap();
    let records = reader.fetch().unwrap();
    assert!(
        records.finished_splits().is_empty(),
        "{:?}",
        records.finished_splits()
    );
}

/// The deprecated starting offset `LATEST_OFFSET` starts at the end of the partition.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_the_deprecated_latest_offset_starts_at_the_end() {
    let fixture = fixture();
    let reader = create_reader(&fixture.env);
    let tp = TopicPartition::new(TOPIC1, 6);
    add_splits(
        &reader,
        vec![KafkaPartitionSplit::new(tp.clone(), LATEST_OFFSET).unwrap()],
    )
    .unwrap();
    assert_eq!(reader.position(&tp).unwrap(), NUM_RECORDS_PER_PARTITION);
}

/// A split that is the only one and is empty finishes at once: it is not assigned, so the poll
/// timeout is not waited for.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_an_empty_split_alone_finishes_without_waiting_for_the_poll_timeout() {
    let fixture = fixture();
    let reader = create_reader(&fixture.env);
    let empty = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC2, 1),
        NUM_RECORDS_PER_PARTITION,
        NUM_RECORDS_PER_PARTITION,
    )
    .unwrap();
    add_splits(&reader, vec![empty.clone()]).unwrap();
    let started = std::time::Instant::now();
    let records = reader.fetch().unwrap();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "the fetch waited {:?}",
        started.elapsed()
    );
    assert!(
        records
            .finished_splits()
            .contains(koral_connector_api::source::SourceSplit::split_id(&empty))
    );
}

/// Pausing a split stops its records, and resuming brings them back.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_pausing_stops_the_records_and_resuming_brings_them_back() {
    let fixture = fixture();
    let reader = Arc::new(create_reader(&fixture.env));
    let split = KafkaPartitionSplit::new(TopicPartition::new(TOPIC1, 1), 1).unwrap();
    add_splits(&reader, vec![split.clone()]).unwrap();
    let arc = Arc::new(split);
    reader
        .pause_or_resume_splits(std::slice::from_ref(&arc), &[])
        .unwrap();
    // a fetch of a paused split returns no records; wake it up after a moment
    let fetching = Arc::clone(&reader);
    let handle = std::thread::spawn(move || {
        let mut records = fetching.fetch().unwrap();
        let mut count = 0;
        while records.next_split().is_some() {
            while records.next_record_from_split().is_some() {
                count += 1;
            }
        }
        count
    });
    std::thread::sleep(std::time::Duration::from_millis(2500));
    reader.wake_up();
    assert_eq!(handle.join().unwrap(), 0, "a paused split yields records");
    reader
        .pause_or_resume_splits(&[], std::slice::from_ref(&arc))
        .unwrap();
    let mut count = 0;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while count < 9 && std::time::Instant::now() < deadline {
        let mut records = reader.fetch().unwrap();
        while records.next_split().is_some() {
            while records.next_record_from_split().is_some() {
                count += 1;
            }
        }
    }
    assert_eq!(count, 9);
}
