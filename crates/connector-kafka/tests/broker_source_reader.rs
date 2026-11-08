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
// Ported from flink-connector-kafka src/test/.../source/reader/KafkaSourceReaderTest.java and
// flink-connector-test-utils SourceReaderTestBase.java at v5.0.0
// (2960af0eb26dfac3e224f5edf1db6f867888c62f) and c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The source reader against a real broker.
//!
//! Not ported: `testKafkaSourceMetrics` (metrics are deferred).
//! `testRead`, `testAddSplitToExistingFetcher`, `testPollingFromEmptyQueue`,
//! `testAvailableOnEmptyQueue` and `testSnapshot` are `SourceReaderTestBase`'s tests, which
//! `KafkaSourceReaderTest` inherits.

mod support;

use koral_connector_api::config::Configuration;
use koral_connector_api::io::InputStatus;
use koral_connector_api::source::{SourceReader, SourceReaderContext};
use koral_connector_kafka::admin::Admin;
use koral_connector_kafka::enumerator::initializer;
use koral_connector_kafka::reader::{DeserializationSchema, KafkaSourceReader, value_only};
use koral_connector_kafka::source::{COMMIT_OFFSETS_ON_CHECKPOINT, KafkaSource};
use koral_connector_kafka::split::{EARLIEST_OFFSET, KafkaPartitionSplit, NO_STOPPING_OFFSET};
use koral_connector_kafka::types::{OffsetAndMetadata, Properties, TopicPartition};
use std::collections::{HashMap, HashSet};
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::context::TestingReaderContext;
use support::output::RecordingOutput;
use support::runtime::TestRuntime;
use support::test_env::{NUM_PARTITIONS, SharedEnv, TestEnv, TestRecord};

const TOPIC: &str = "KafkaSourceReaderTest";
const NUM_RECORDS_PER_SPLIT: i64 = 10;
const NUM_SPLITS: usize = NUM_PARTITIONS as usize;
const TOTAL_NUM_RECORDS: usize = NUM_SPLITS * NUM_RECORDS_PER_SPLIT as usize;

static ENV: SharedEnv = SharedEnv::new();

fn env() -> Arc<TestEnv> {
    ENV.acquire(|env| {
        env.broker.create_topic(TOPIC, NUM_PARTITIONS);
        // The offsets topic is created on first use; wait until the coordinator answers so the
        // tests do not see an unavailable coordinator.
        let admin = env.get_admin_client();
        let deadline = Instant::now() + Duration::from_secs(60);
        while admin
            .list_consumer_group_offsets(Some("AnyGroup"), &[TopicPartition::new(TOPIC, 0)])
            .is_err()
        {
            assert!(
                Instant::now() < deadline,
                "Waiting for offsets topic creation failed."
            );
            std::thread::sleep(Duration::from_millis(200));
        }
        let mut records = Vec::new();
        for part in 0..NUM_PARTITIONS as i32 {
            for i in 0..NUM_RECORDS_PER_SPLIT as i32 {
                records.push(TestRecord {
                    topic: TOPIC.to_owned(),
                    partition: part,
                    timestamp: None,
                    key: format!("{TOPIC}-{part}"),
                    value: part * NUM_RECORDS_PER_SPLIT as i32 + i,
                });
            }
        }
        env.produce_to_kafka(&records);
    })
}

struct IntegerSchema;

impl DeserializationSchema<i32> for IntegerSchema {
    fn deserialize(&self, message: Option<&[u8]>) -> io::Result<Option<i32>> {
        let bytes = message.ok_or_else(|| io::Error::other("no value"))?;
        Ok(Some(i32::from_be_bytes(
            bytes.try_into().map_err(io::Error::other)?,
        )))
    }
}

/// `ValidatingSourceOutput`.
type Output = RecordingOutput<i32>;

fn validate(output: &Output) {
    let values = output.values();
    let distinct: HashSet<i32> = values.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        TOTAL_NUM_RECORDS,
        "Should be {TOTAL_NUM_RECORDS} distinct elements in total"
    );
    assert_eq!(
        values.len(),
        TOTAL_NUM_RECORDS,
        "Should be {TOTAL_NUM_RECORDS} elements in total"
    );
    assert_eq!(
        *values.iter().min().unwrap(),
        0,
        "The min value should be 0"
    );
    assert_eq!(
        *values.iter().max().unwrap(),
        i32::try_from(TOTAL_NUM_RECORDS).unwrap() - 1,
        "The max value should be {}",
        TOTAL_NUM_RECORDS - 1
    );
}

struct Harness {
    env: Arc<TestEnv>,
    runtime: TestRuntime,
}

impl Harness {
    fn new() -> Self {
        Self {
            env: env(),
            runtime: TestRuntime::new(),
        }
    }

    fn create_reader(&self, bounded: bool, group_id: &str) -> KafkaSourceReader<i32> {
        let mut props = Properties::new();
        props.set_property("group.id", group_id);
        self.create_reader_full(
            bounded,
            Rc::new(TestingReaderContext::new(0, Configuration::new())),
            |_| {},
            &props,
            None,
        )
    }

    fn create_reader_full(
        &self,
        bounded: bool,
        context: Rc<dyn SourceReaderContext>,
        split_finished_hook: impl Fn(&[String]) + Send + Sync + 'static,
        props: &Properties,
        rack_id_supplier: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    ) -> KafkaSourceReader<i32> {
        let mut builder = KafkaSource::<i32>::builder()
            .set_client_id_prefix("KafkaSourceReaderTest")
            .set_deserializer(value_only(Arc::new(IntegerSchema)))
            .set_partitions([TopicPartition::new("AnyTopic", 0)].into())
            .set_property("bootstrap.servers", &self.env.broker.bootstrap_servers())
            .set_property("enable.auto.commit", "false")
            .set_properties(props)
            .set_runtime_handle(self.runtime.handle().clone());
        if bounded {
            builder = builder.set_bounded(initializer::latest());
        }
        if let Some(supplier) = rack_id_supplier {
            builder = builder.set_rack_id_supplier(supplier);
        }
        builder
            .build()
            .create_reader_with_hook(context, split_finished_hook)
            .unwrap()
    }

    fn default_reader(&self) -> KafkaSourceReader<i32> {
        self.create_reader(true, "KafkaSourceReaderTestGroup")
    }

    fn close(&self, mut reader: KafkaSourceReader<i32>) {
        self.runtime.block_on(reader.close());
    }

    fn committed_offsets(&self, group_id: &str) -> HashMap<TopicPartition, OffsetAndMetadata> {
        let admin = self.env.get_admin_client();
        let partitions: Vec<TopicPartition> = (0..NUM_PARTITIONS as i32)
            .map(|p| TopicPartition::new(TOPIC, p))
            .collect();
        admin
            .list_consumer_group_offsets(Some(group_id), &partitions)
            .unwrap()
            .into_iter()
            .filter_map(|(tp, offset)| offset.map(|o| (tp, o)))
            .collect()
    }
}

fn get_split(split_id: i32, bounded: bool) -> KafkaPartitionSplit {
    let stopping_offset = if bounded {
        NUM_RECORDS_PER_SPLIT
    } else {
        NO_STOPPING_OFFSET
    };
    KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC, split_id),
        0,
        stopping_offset,
    )
    .unwrap()
}

fn get_splits(num_splits: usize, bounded: bool) -> Vec<KafkaPartitionSplit> {
    (0..num_splits as i32)
        .map(|i| get_split(i, bounded))
        .collect()
}

fn poll_until(
    reader: &mut KafkaSourceReader<i32>,
    output: &mut Output,
    mut condition: impl FnMut(&mut KafkaSourceReader<i32>, &Output) -> bool,
    error_message: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        reader.poll_next(output).unwrap();
        if condition(reader, output) {
            return;
        }
        assert!(Instant::now() < deadline, "{error_message}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn consume_records(
    harness: &Harness,
    splits: Vec<KafkaPartitionSplit>,
    output: &mut Output,
    n: usize,
) -> KafkaSourceReader<i32> {
    let mut reader = harness.default_reader();
    // Add splits to start the fetcher.
    reader.add_splits(splits);
    // Poll all the n records of the single split.
    while output.len() < n {
        reader.poll_next(output).unwrap();
    }
    reader
}

// ------------------------------------------------------------------------ SourceReaderTestBase

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_read() {
    let harness = Harness::new();
    let mut reader = harness.default_reader();
    reader.add_splits(get_splits(NUM_SPLITS, true));
    let mut output = Output::new();
    while output.len() < TOTAL_NUM_RECORDS {
        reader.poll_next(&mut output).unwrap();
    }
    validate(&output);
    harness.close(reader);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_add_split_to_existing_fetcher() {
    let harness = Harness::new();
    let mut output = Output::new();
    // Add a split to start the fetcher.
    let splits = vec![get_split(0, true)];
    // Poll 5 records and let it block on the element queue which only have capacity of 1;
    let mut reader = consume_records(&harness, splits, &mut output, 5);
    let new_splits: Vec<KafkaPartitionSplit> =
        (1..NUM_SPLITS as i32).map(|i| get_split(i, true)).collect();
    reader.add_splits(new_splits);
    while output.len() < NUM_RECORDS_PER_SPLIT as usize * NUM_SPLITS {
        reader.poll_next(&mut output).unwrap();
    }
    validate(&output);
    harness.close(reader);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_polling_from_empty_queue() {
    let harness = Harness::new();
    let mut output = Output::new();
    let splits = vec![get_split(0, true)];
    // Consumer all the records in the split.
    let mut reader = consume_records(
        &harness,
        splits,
        &mut output,
        NUM_RECORDS_PER_SPLIT as usize,
    );
    // Now let the main thread poll again.
    assert_eq!(
        reader.poll_next(&mut output).unwrap(),
        InputStatus::NothingAvailable,
        "The status should be NothingAvailable"
    );
    harness.close(reader);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_available_on_empty_queue() {
    let harness = Harness::new();
    // Consumer all the records in the split.
    let mut reader = harness.default_reader();
    let future = reader.is_available();
    // There should be no records ready for poll: the future is not ready yet.
    let mut future = Box::pin(future);
    let ready = harness.runtime.block_on(async {
        tokio::time::timeout(Duration::from_millis(200), &mut future)
            .await
            .is_ok()
    });
    assert!(!ready, "There should be no records ready for poll.");
    // Add a split to the reader so there are more records to be read.
    reader.add_splits(vec![get_split(0, true)]);
    // The future should be completed fairly soon.
    harness
        .runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(30), future).await })
        .expect("the reader became available");
    harness.close(reader);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_snapshot() {
    let harness = Harness::new();
    let mut output = Output::new();
    // Add a split to start the fetcher.
    let splits = get_splits(NUM_SPLITS, false);
    let mut reader = consume_records(&harness, splits, &mut output, TOTAL_NUM_RECORDS);
    let state = reader.snapshot_state(1);
    assert_eq!(
        state.len(),
        NUM_SPLITS,
        "The snapshot should only have 10 splits. "
    );
    for split in &state {
        assert_eq!(
            split.get_starting_offset(),
            NUM_RECORDS_PER_SPLIT,
            "The first four splits should have been fully consumed."
        );
    }
    harness.close(reader);
}

// ------------------------------------------------------------------------ KafkaSourceReaderTest

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_commit_offsets_without_alive_fetchers() {
    let harness = Harness::new();
    let group_id = "testCommitOffsetsWithoutAliveFetchers";
    let mut reader = harness.create_reader(false, group_id);
    let split = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC, 0),
        0,
        NUM_RECORDS_PER_SPLIT,
    )
    .unwrap();
    reader.add_splits(vec![split]);
    reader.notify_no_more_splits();
    let mut output = Output::new();
    loop {
        let status = reader.poll_next(&mut output).unwrap();
        if status == InputStatus::NothingAvailable {
            break;
        }
    }
    poll_until(
        &mut reader,
        &mut output,
        |reader, _| reader.get_num_alive_fetchers() == 0,
        "The split fetcher did not exit before timeout.",
    );
    reader.snapshot_state(100);
    reader.notify_checkpoint_complete(100).unwrap();
    // Due to a bug in KafkaConsumer, when the consumer closes, the offset commit callback won't
    // be fired, so the offsetsToCommit map won't be cleaned. To make the test stable, we add a
    // split whose starting offset is the log end offset, so the split fetcher won't become idle
    // and exit after commitOffsetAsync is invoked from notifyCheckpointComplete().
    reader.add_splits(vec![
        KafkaPartitionSplit::new(TopicPartition::new(TOPIC, 0), NUM_RECORDS_PER_SPLIT).unwrap(),
    ]);
    poll_until(
        &mut reader,
        &mut output,
        |reader, _| reader.get_offsets_to_commit().is_empty(),
        "The offset commit did not finish before timeout.",
    );
    // the commit of the finished split removed its offset from the finished-split offsets
    assert!(reader.get_offsets_of_finished_splits().is_empty());
    harness.close(reader);
    // Verify the committed offsets.
    let committed_offsets = harness.committed_offsets(group_id);
    assert_eq!(committed_offsets.len(), 1);
    assert!(
        committed_offsets
            .values()
            .all(|o| o.offset() == NUM_RECORDS_PER_SPLIT)
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_commit_empty_offsets() {
    let harness = Harness::new();
    let group_id = "testCommitEmptyOffsets";
    let mut reader = harness.create_reader(false, group_id);
    reader.snapshot_state(100);
    reader.snapshot_state(101);
    reader.snapshot_state(102);
    // After each snapshot, a new entry should have been added to the offsets-to-commit cache
    // for the checkpoint
    let expected: std::collections::BTreeMap<u64, HashMap<TopicPartition, OffsetAndMetadata>> = [
        (100, HashMap::new()),
        (101, HashMap::new()),
        (102, HashMap::new()),
    ]
    .into();
    assert_eq!(reader.get_offsets_to_commit(), expected);
    // only notify up to checkpoint 101L; all offsets prior to 101L should be evicted from cache,
    // leaving only 102L
    reader.notify_checkpoint_complete(101).unwrap();
    let expected_after_notify: std::collections::BTreeMap<
        u64,
        HashMap<TopicPartition, OffsetAndMetadata>,
    > = [(102, HashMap::new())].into();
    assert_eq!(reader.get_offsets_to_commit(), expected_after_notify);
    harness.close(reader);
    // Verify the committed offsets.
    assert!(harness.committed_offsets(group_id).is_empty());
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_offset_commit_on_checkpoint_complete() {
    let harness = Harness::new();
    let group_id = "testOffsetCommitOnCheckpointComplete";
    let mut reader = harness.create_reader(false, group_id);
    reader.add_splits(get_splits(NUM_SPLITS, false));
    let mut output = Output::new();
    let mut checkpoint_id = 0u64;
    loop {
        checkpoint_id += 1;
        reader.poll_next(&mut output).unwrap();
        // Create a checkpoint for each message consumption, but not complete them.
        reader.snapshot_state(checkpoint_id);
        if output.len() >= TOTAL_NUM_RECORDS {
            break;
        }
    }
    // The completion of the last checkpoint should subsume all the previous checkpoints.
    assert_eq!(
        reader.get_offsets_to_commit().len(),
        usize::try_from(checkpoint_id).unwrap()
    );
    let last_checkpoint_id = checkpoint_id;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        reader
            .notify_checkpoint_complete(last_checkpoint_id)
            .unwrap();
        if reader.get_offsets_to_commit().is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "The offset commit did not finish before timeout."
        );
        std::thread::sleep(Duration::from_secs(1));
    }
    harness.close(reader);
    // Verify the committed offsets.
    let committed_offsets = harness.committed_offsets(group_id);
    assert_eq!(committed_offsets.len(), NUM_SPLITS);
    assert!(
        committed_offsets
            .values()
            .all(|o| o.offset() == NUM_RECORDS_PER_SPLIT)
    );
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_not_commit_offsets_for_uninitialized_splits() {
    let harness = Harness::new();
    let checkpoint_id = 1234;
    let mut reader = harness.default_reader();
    let split = KafkaPartitionSplit::new(TopicPartition::new(TOPIC, 0), EARLIEST_OFFSET).unwrap();
    reader.add_splits(vec![split]);
    reader.snapshot_state(checkpoint_id);
    assert_eq!(reader.get_offsets_to_commit().len(), 1);
    assert!(reader.get_offsets_to_commit()[&checkpoint_id].is_empty());
    harness.close(reader);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_disable_offset_commit() {
    let harness = Harness::new();
    let mut properties = Properties::new();
    properties.set_property(COMMIT_OFFSETS_ON_CHECKPOINT.key(), "false");
    let mut reader = harness.create_reader_full(
        false,
        Rc::new(TestingReaderContext::new(0, Configuration::new())),
        |_| {},
        &properties,
        None,
    );
    reader.add_splits(get_splits(NUM_SPLITS, false));
    let mut output = Output::new();
    let mut checkpoint_id = 0;
    loop {
        checkpoint_id += 1;
        reader.poll_next(&mut output).unwrap();
        // Create a checkpoint for each message consumption, but not complete them.
        reader.snapshot_state(checkpoint_id);
        // Offsets to commit should be always empty because offset commit is disabled
        assert!(reader.get_offsets_to_commit().is_empty());
        if output.len() >= TOTAL_NUM_RECORDS {
            break;
        }
    }
    harness.close(reader);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_assigning_empty_splits() {
    let harness = Harness::new();
    // Normal split with NUM_RECORDS_PER_SPLIT records
    let normal_split =
        KafkaPartitionSplit::with_stopping_offset(TopicPartition::new(TOPIC, 0), 0, 10).unwrap();
    // Empty split with no record
    let empty_split = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC, 1),
        NUM_RECORDS_PER_SPLIT,
        NUM_RECORDS_PER_SPLIT,
    )
    .unwrap();
    // Split finished hook for listening finished splits
    let finished_splits = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook_splits = Arc::clone(&finished_splits);
    let mut reader = harness.create_reader_full(
        true,
        Rc::new(TestingReaderContext::new(0, Configuration::new())),
        move |ids| hook_splits.lock().unwrap().extend(ids.iter().cloned()),
        &{
            let mut props = Properties::new();
            props.set_property("group.id", "KafkaSourceReaderTestGroup");
            props
        },
        None,
    );
    reader.add_splits(vec![normal_split.clone(), empty_split.clone()]);
    let mut output = Output::new();
    poll_until(
        &mut reader,
        &mut output,
        |reader, _| reader.get_num_alive_fetchers() == 0,
        "The split fetcher did not exit before timeout.",
    );
    let mut finished = finished_splits.lock().unwrap().clone();
    finished.sort();
    let mut expected = vec![
        KafkaPartitionSplit::to_split_id(normal_split.get_topic_partition()),
        KafkaPartitionSplit::to_split_id(empty_split.get_topic_partition()),
    ];
    expected.sort();
    assert_eq!(finished, expected);
    drop(finished_splits);
    harness.close(reader);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_assigning_empty_split_only() {
    let harness = Harness::new();
    // Empty split with no record
    let empty_split0 = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC, 0),
        NUM_RECORDS_PER_SPLIT,
        NUM_RECORDS_PER_SPLIT,
    )
    .unwrap();
    let empty_split1 = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC, 1),
        NUM_RECORDS_PER_SPLIT,
        NUM_RECORDS_PER_SPLIT,
    )
    .unwrap();
    let finished_splits = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook_splits = Arc::clone(&finished_splits);
    let mut props = Properties::new();
    props.set_property("group.id", "KafkaSourceReaderTestGroup");
    let mut reader = harness.create_reader_full(
        true,
        Rc::new(TestingReaderContext::new(0, Configuration::new())),
        move |ids| hook_splits.lock().unwrap().extend(ids.iter().cloned()),
        &props,
        None,
    );
    reader.add_splits(vec![empty_split0.clone(), empty_split1.clone()]);
    let mut output = Output::new();
    poll_until(
        &mut reader,
        &mut output,
        |reader, _| reader.get_num_alive_fetchers() == 0,
        "The split fetcher did not exit before timeout.",
    );
    assert_eq!(reader.get_num_alive_fetchers(), 0);
    let mut finished = finished_splits.lock().unwrap().clone();
    finished.sort();
    let mut expected = vec![
        koral_connector_api::source::SourceSplit::split_id(&empty_split0).to_owned(),
        koral_connector_api::source::SourceSplit::split_id(&empty_split1).to_owned(),
    ];
    expected.sort();
    assert_eq!(finished, expected);
    harness.close(reader);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_supports_pausing_or_resuming_splits() {
    let harness = Harness::new();
    let finished_splits = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook_splits = Arc::clone(&finished_splits);
    let mut props = Properties::new();
    props.set_property("group.id", "groupId");
    let mut reader = harness.create_reader_full(
        true,
        Rc::new(TestingReaderContext::new(0, Configuration::new())),
        move |ids| hook_splits.lock().unwrap().extend(ids.iter().cloned()),
        &props,
        None,
    );
    let split1 = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC, 0),
        0,
        NUM_RECORDS_PER_SPLIT,
    )
    .unwrap();
    let split2 = KafkaPartitionSplit::with_stopping_offset(
        TopicPartition::new(TOPIC, 1),
        0,
        NUM_RECORDS_PER_SPLIT,
    )
    .unwrap();
    let id1 = koral_connector_api::source::SourceSplit::split_id(&split1).to_owned();
    let id2 = koral_connector_api::source::SourceSplit::split_id(&split2).to_owned();
    reader.add_splits(vec![split1, split2]);
    let mut output = Output::new();
    reader.pause_or_resume_splits(std::slice::from_ref(&id1), &[]);
    let (check1, check2) = (id2.clone(), id1.clone());
    let finished_view = Arc::clone(&finished_splits);
    poll_until(
        &mut reader,
        &mut output,
        |_, output| {
            finished_view.lock().unwrap().contains(&check1)
                && output.len() == NUM_RECORDS_PER_SPLIT as usize
        },
        "The split fetcher did not exit before timeout.",
    );
    reader.pause_or_resume_splits(&[], std::slice::from_ref(&id1));
    let finished_view = Arc::clone(&finished_splits);
    poll_until(
        &mut reader,
        &mut output,
        |_, output| {
            finished_view.lock().unwrap().contains(&check2)
                && output.len() == NUM_RECORDS_PER_SPLIT as usize * 2
        },
        "The split fetcher did not exit before timeout.",
    );
    let mut finished = finished_splits.lock().unwrap().clone();
    finished.sort();
    let mut expected = vec![id1, id2];
    expected.sort();
    assert_eq!(finished, expected);
    harness.close(reader);
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_that_reader_does_not_call_rack_id_supplier_on_init() {
    let harness = Harness::new();
    let called = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&called);
    let reader = harness.create_reader_full(
        false,
        Rc::new(TestingReaderContext::new(0, Configuration::new())),
        |_| {},
        &Properties::new(),
        Some(Arc::new(move || {
            flag.store(true, Ordering::SeqCst);
            "dummy".to_owned()
        })),
    );
    harness.close(reader);
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_that_reader_does_call_rack_id_supplier_on_split_assignment() {
    let harness = Harness::new();
    let called = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&called);
    let mut reader = harness.create_reader_full(
        false,
        Rc::new(TestingReaderContext::new(0, Configuration::new())),
        |_| {},
        &Properties::new(),
        Some(Arc::new(move || {
            flag.store(true, Ordering::SeqCst);
            "use1-az1".to_owned()
        })),
    );
    reader.add_splits(vec![
        KafkaPartitionSplit::new(TopicPartition::new(TOPIC, 1), 1).unwrap(),
    ]);
    harness.close(reader);
    assert!(called.load(Ordering::SeqCst));
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_a_failed_offset_commit_does_not_fail_the_checkpoint_and_the_offsets_are_committed_later() {
    let harness = Harness::new();
    let group_id = "testFailedCommit";
    // a short commit timeout, so that the commit against the stopped broker fails soon
    let mut props = Properties::new();
    props.set_property("group.id", group_id);
    props.set_property("socket.timeout.ms", "3000");
    props.set_property("session.timeout.ms", "6000");
    props.set_property("heartbeat.interval.ms", "1000");
    let mut reader = harness.create_reader_full(
        false,
        Rc::new(TestingReaderContext::new(0, Configuration::new())),
        |_| {},
        &props,
        None,
    );
    reader.add_splits(get_splits(NUM_SPLITS, false));
    let mut output = Output::new();
    poll_until(
        &mut reader,
        &mut output,
        |_, output| output.len() >= TOTAL_NUM_RECORDS,
        "the records were not read",
    );
    reader.snapshot_state(1);
    assert_eq!(reader.get_offsets_to_commit().len(), 1);

    // The broker is gone when checkpoint 1 completes: the completion itself succeeds, as Flink's
    // does, and the commit fails in the background.
    harness.env.broker.stop();
    reader
        .notify_checkpoint_complete(1)
        .expect("a failing commit does not fail the checkpoint");
    poll_until(
        &mut reader,
        &mut output,
        |reader, _| reader.get_commits_failed() > 0,
        "the failing commit did not finish",
    );
    assert_eq!(reader.get_commits_succeeded(), 0);
    assert!(
        reader.get_offsets_to_commit().contains_key(&1),
        "the offsets of the failed commit stay until a later commit succeeds"
    );

    // The broker is back; the next checkpoint's commit covers the failed one.
    harness.env.broker.start_again();
    reader.snapshot_state(2);
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        reader.notify_checkpoint_complete(2).unwrap();
        poll_until(&mut reader, &mut output, |_, _| true, "poll");
        if reader.get_offsets_to_commit().is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the commit of checkpoint 2 did not succeed"
        );
        std::thread::sleep(Duration::from_secs(1));
    }
    assert!(reader.get_commits_succeeded() > 0);
    harness.close(reader);
    let committed_offsets = harness.committed_offsets(group_id);
    assert_eq!(committed_offsets.len(), NUM_SPLITS);
    assert!(
        committed_offsets
            .values()
            .all(|o| o.offset() == NUM_RECORDS_PER_SPLIT)
    );
}

/// A finished split whose offset is 0 still has its offset committed: Flink commits the offset of
/// every finished split that is not negative.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_a_finished_empty_split_at_offset_zero_commits_offset_zero() {
    let harness = Harness::new();
    let mut props = Properties::new();
    props.set_property("group.id", "testFinishedEmptySplitAtZero");
    let mut reader = harness.create_reader_full(
        true,
        Rc::new(TestingReaderContext::new(0, Configuration::new())),
        |_| {},
        &props,
        None,
    );
    let empty =
        KafkaPartitionSplit::with_stopping_offset(TopicPartition::new(TOPIC, 2), 0, 0).unwrap();
    reader.add_splits(vec![empty]);
    let mut output = Output::new();
    poll_until(
        &mut reader,
        &mut output,
        |reader, _| reader.get_num_alive_fetchers() == 0,
        "The split fetcher did not exit before timeout.",
    );
    assert_eq!(
        reader.get_offsets_of_finished_splits(),
        HashMap::from([(TopicPartition::new(TOPIC, 2), OffsetAndMetadata::new(0))])
    );
    reader.snapshot_state(7);
    assert_eq!(
        reader.get_offsets_to_commit()[&7],
        HashMap::from([(TopicPartition::new(TOPIC, 2), OffsetAndMetadata::new(0))])
    );
    harness.close(reader);
}

/// Flink commits the offsets of a checkpoint when the checkpoint completes
/// (`notifyCheckpointComplete`), not when the state is snapshotted: until the notification the
/// broker still holds the offsets of the previous commit, however long the fetcher runs.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn test_offsets_are_committed_at_checkpoint_completion_and_not_at_the_snapshot() {
    use rdkafka::consumer::{CommitMode, Consumer};
    use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
    let harness = Harness::new();
    let group_id = "testCommitAtCompletion";
    // the previous commit of the group: offset 1 of every partition
    let mut previous = TopicPartitionList::new();
    for partition in 0..NUM_PARTITIONS as i32 {
        previous
            .add_partition_offset(TOPIC, partition, Offset::Offset(1))
            .unwrap();
    }
    harness
        .env
        .consumer_for_group(group_id)
        .commit(&previous, CommitMode::Sync)
        .unwrap();
    let previous_offsets: HashMap<TopicPartition, i64> = (0..NUM_PARTITIONS as i32)
        .map(|partition| (TopicPartition::new(TOPIC, partition), 1))
        .collect();
    let committed = |harness: &Harness| -> HashMap<TopicPartition, i64> {
        harness
            .committed_offsets(group_id)
            .into_iter()
            .map(|(tp, offset)| (tp, offset.offset()))
            .collect()
    };
    assert_eq!(committed(&harness), previous_offsets);

    let mut props = Properties::new();
    props.set_property("group.id", group_id);
    let mut reader = harness.create_reader_full(
        false,
        Rc::new(TestingReaderContext::new(0, Configuration::new())),
        |_| {},
        &props,
        None,
    );
    reader.add_splits(get_splits(NUM_SPLITS, false));
    let mut output = Output::new();
    poll_until(
        &mut reader,
        &mut output,
        |_, output| output.len() >= TOTAL_NUM_RECORDS,
        "the records were not read",
    );
    let expected: HashMap<TopicPartition, i64> = (0..NUM_PARTITIONS as i32)
        .map(|partition| (TopicPartition::new(TOPIC, partition), NUM_RECORDS_PER_SPLIT))
        .collect();
    // A first checkpoint completes: the commit works and its connection is warm.
    reader.snapshot_state(1);
    assert_eq!(committed(&harness), previous_offsets);
    reader.notify_checkpoint_complete(1).unwrap();
    poll_until(
        &mut reader,
        &mut output,
        |_, _| committed(&harness) == expected,
        "the offsets were not committed when the checkpoint completed",
    );
    // The group goes back to its previous offsets, and the next checkpoint is only snapshotted:
    // however long the fetcher runs with the broker up, nothing is committed.
    let mut reset = TopicPartitionList::new();
    for partition in 0..NUM_PARTITIONS as i32 {
        reset
            .add_partition_offset(TOPIC, partition, Offset::Offset(1))
            .unwrap();
    }
    harness
        .env
        .consumer_for_group(group_id)
        .commit(&reset, CommitMode::Sync)
        .unwrap();
    assert_eq!(committed(&harness), previous_offsets);
    reader.snapshot_state(2);
    let quiet_until = Instant::now() + Duration::from_secs(8);
    while Instant::now() < quiet_until {
        reader.poll_next(&mut output).unwrap();
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        committed(&harness),
        previous_offsets,
        "the offsets were committed before the checkpoint completed"
    );
    assert_eq!(reader.get_commits_succeeded(), 1);

    reader.notify_checkpoint_complete(2).unwrap();
    poll_until(
        &mut reader,
        &mut output,
        |_, _| committed(&harness) == expected,
        "the offsets were not committed when the second checkpoint completed",
    );
    harness.close(reader);
}
