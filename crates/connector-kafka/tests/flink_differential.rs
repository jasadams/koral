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
// Modified for Koral from flink-connector-kafka at v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! Differential checks against the unmodified Flink classes.
//!
//! `fixtures/flink_source_cases.txt` is the output of `fixtures/DiffGen.java`, which was
//! compiled with JDK 25 against the unmodified `KafkaPartitionSplit`,
//! `KafkaPartitionSplitSerializer`, `KafkaSourceEnumState`, `KafkaSourceEnumStateSerializer`, the
//! offsets initializers and `KafkaSourceEnumerator` sources of `flink-connector-kafka` v5.0.0,
//! `kafka-clients` 4.2.0 and `flink-core`/`flink-connector-base` 2.1.0. Every record is one line;
//! strings are hexadecimal UTF-8 so that topic names with NUL and supplementary characters
//! survive. The Rust port computes each case and must produce the same bytes, text and
//! decisions.

use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::source::Boundedness;
use koral_connector_kafka::enumerator::initializer::{
    self, NoStoppingOffsetsInitializer, OffsetsInitializer, PartitionOffsetsRetriever,
};
use koral_connector_kafka::enumerator::subscriber;
use koral_connector_kafka::enumerator::{
    KafkaSourceEnumState, KafkaSourceEnumStateSerializer, KafkaSourceEnumerator,
};
use koral_connector_kafka::split::{
    COMMITTED_OFFSET, KafkaPartitionSplit, KafkaPartitionSplitSerializer, MIGRATED,
};
use koral_connector_kafka::types::{
    OffsetAndTimestamp, OffsetResetStrategy, Properties, TopicPartition, java_string_hash_code,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::Arc;

mod support;
use support::context::MockSplitEnumeratorContext;

const CASES: &str = include_str!("fixtures/flink_source_cases.txt");

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len() / 2)
        .map(|i| u8::from_str_radix(&text[i * 2..i * 2 + 2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn text(hex_text: &str) -> String {
    String::from_utf8(unhex(hex_text)).unwrap()
}

fn records(kind: &str) -> Vec<Vec<&'static str>> {
    CASES
        .lines()
        .filter_map(|line| {
            let mut fields = line.split('\t');
            (fields.next() == Some(kind)).then(|| line.split('\t').skip(1).collect())
        })
        .collect()
}

/// Java's `Throwable.toString()` of the cases without a cause: `ClassName: message`.
fn java_message(error_hex: &str) -> (String, String) {
    let full = text(error_hex);
    let (class, message) = full.split_once(": ").expect("class and message");
    (class.to_owned(), message.to_owned())
}

#[test]
fn splits_match_flink_for_every_offset_combination() {
    let serializer = KafkaPartitionSplitSerializer;
    let cases = records("split");
    assert_eq!(cases.len(), 5 * 3 * 9 * 9);
    let mut ok = 0;
    let mut err = 0;
    for case in cases {
        let topic = text(case[0]);
        let partition: i32 = case[1].parse().unwrap();
        let start: i64 = case[2].parse().unwrap();
        let stop: i64 = case[3].parse().unwrap();
        let result = KafkaPartitionSplit::with_stopping_offset(
            TopicPartition::new(topic.clone(), partition),
            start,
            stop,
        );
        if case[4] == "ok" {
            ok += 1;
            let split = result.unwrap_or_else(|e| panic!("{case:?}: {e}"));
            assert_eq!(
                hex(&serializer.serialize(&split).unwrap()),
                case[5],
                "{case:?}"
            );
            assert_eq!(split.to_string(), text(case[6]), "{case:?}");
            let expected_stop = match case[7] {
                "none" => None,
                other => Some(other.parse::<i64>().unwrap()),
            };
            assert_eq!(split.get_stopping_offset(), expected_stop, "{case:?}");
            assert_eq!(split.is_migrated(), case[8] == "true", "{case:?}");
            assert_eq!(
                koral_connector_api::source::SourceSplit::split_id(&split),
                text(case[9]),
                "{case:?}"
            );
            let back = serializer
                .deserialize(serializer.version(), &unhex(case[5]))
                .unwrap();
            assert_eq!(back, split, "{case:?}");
        } else {
            err += 1;
            let (class, message) = java_message(case[5]);
            assert_eq!(class, "FlinkRuntimeException");
            let error = result.expect_err(&format!("{case:?}"));
            assert_eq!(error.to_string(), message, "{case:?}");
        }
    }
    assert!(ok > 0 && err > 0);
}

#[test]
fn split_serializer_edge_cases_match_flink() {
    let serializer = KafkaPartitionSplitSerializer;
    let two = records("split2");
    let split = KafkaPartitionSplit::new(TopicPartition::new("t", 3), 9).unwrap();
    assert_eq!(hex(&serializer.serialize(&split).unwrap()), two[0][0]);
    let ok = KafkaPartitionSplit::with_stopping_offset(TopicPartition::new("t", 1), 3, 8).unwrap();
    let mut trailing = serializer.serialize(&ok).unwrap();
    trailing.extend_from_slice(&[0, 0, 0]);
    // the bytes after the stopping offset are ignored, and so is the version
    assert_eq!(
        serializer.deserialize(0, &trailing).unwrap().to_string(),
        records("split-trailing")[0][0]
    );
    assert_eq!(
        serializer
            .deserialize(99, &serializer.serialize(&ok).unwrap())
            .unwrap()
            .to_string(),
        records("split-version")[0][0]
    );
    let serialized = serializer.serialize(&ok).unwrap();
    let truncated = serializer
        .deserialize(0, &serialized[..serialized.len() - 1])
        .unwrap_err();
    assert_eq!(truncated.kind(), io::ErrorKind::UnexpectedEof);
    assert_eq!(records("split-truncated")[0][..2], ["err", "EOFException"]);
}

fn describe(state: &KafkaSourceEnumState) -> String {
    fn split_str(split: &KafkaPartitionSplit) -> String {
        format!(
            "{}:{}@{}..{}",
            hex(split.get_topic().as_bytes()),
            split.get_partition(),
            split.get_starting_offset(),
            split
                .get_stopping_offset()
                .map_or("none".to_owned(), |o| o.to_string())
        )
    }
    let mut assigned: Vec<String> = state.assigned_splits().iter().map(split_str).collect();
    let mut unassigned: Vec<String> = state.unassigned_splits().iter().map(split_str).collect();
    assigned.sort();
    unassigned.sort();
    format!(
        "assigned=[{}] unassigned=[{}] done={}",
        assigned.join(", "),
        unassigned.join(", "),
        state.initial_discovery_finished()
    )
}

fn sample() -> Vec<KafkaPartitionSplit> {
    vec![
        KafkaPartitionSplit::with_stopping_offset(TopicPartition::new("topic-0", 0), 5, 100)
            .unwrap(),
        KafkaPartitionSplit::new(TopicPartition::new("topic-0", 1), MIGRATED).unwrap(),
        KafkaPartitionSplit::new(TopicPartition::new("t\u{e9}", 2), -2).unwrap(),
        KafkaPartitionSplit::with_stopping_offset(
            TopicPartition::new("topic-1", 7),
            0,
            COMMITTED_OFFSET,
        )
        .unwrap(),
    ]
}

fn split_label(split: &KafkaPartitionSplit) -> String {
    format!(
        "{}:{}@{}..{}",
        hex(split.get_topic().as_bytes()),
        split.get_partition(),
        split.get_starting_offset(),
        split
            .get_stopping_offset()
            .map_or("none".to_owned(), |o| o.to_string())
    )
}

#[test]
fn single_entry_enumerator_states_serialize_to_flinks_bytes() {
    let serializer = KafkaSourceEnumStateSerializer;
    let splits = sample();
    for case in records("enum-single-v3") {
        let split = splits.iter().find(|s| split_label(s) == case[0]).unwrap();
        let done = case[2] == "true";
        let state = if case[1] == "ASSIGNED" {
            KafkaSourceEnumState::from_assigned_and_unassigned(vec![split.clone()], vec![], done)
        } else {
            KafkaSourceEnumState::from_assigned_and_unassigned(vec![], vec![split.clone()], done)
        };
        assert_eq!(
            hex(&serializer.serialize(&state).unwrap()),
            case[3],
            "{case:?}"
        );
        let back = serializer.deserialize(3, &unhex(case[3])).unwrap();
        assert_eq!(describe(&back), describe(&state), "{case:?}");
    }
    for case in records("enum-single-v2") {
        let split = splits.iter().find(|s| split_label(s) == case[0]).unwrap();
        let done = case[2] == "true";
        let status = if case[1] == "ASSIGNED" {
            koral_connector_kafka::enumerator::AssignmentStatus::Assigned
        } else {
            koral_connector_kafka::enumerator::AssignmentStatus::Unassigned
        };
        let entry =
            koral_connector_kafka::enumerator::SplitAndAssignmentStatus::new(split.clone(), status);
        assert_eq!(
            hex(&KafkaSourceEnumStateSerializer::serialize_v2(&[entry], done).unwrap()),
            case[3],
            "{case:?}"
        );
        // version 2 does not store offsets: the restored split is migrated
        let back = serializer.deserialize(2, &unhex(case[3])).unwrap();
        let restored: Vec<_> = back
            .splits()
            .iter()
            .map(|s| {
                (
                    s.split().get_topic_partition().clone(),
                    s.split().is_migrated(),
                )
            })
            .collect();
        assert_eq!(restored, vec![(split.get_topic_partition().clone(), true)]);
        assert_eq!(back.initial_discovery_finished(), done);
    }
    for case in records("enum-single-v1") {
        let split = splits.iter().find(|s| split_label(s) == case[0]).unwrap();
        assert_eq!(
            hex(
                &KafkaSourceEnumStateSerializer::serialize_v1(std::slice::from_ref(split)).unwrap()
            ),
            case[1],
            "{case:?}"
        );
    }
}

#[test]
fn flinks_multi_entry_states_deserialize_to_the_same_content() {
    let serializer = KafkaSourceEnumStateSerializer;
    for case in records("enum-v3") {
        let state = serializer.deserialize(3, &unhex(case[1])).unwrap();
        let expected = records("enum-v3-back")
            .into_iter()
            .find(|c| c[0] == case[0])
            .unwrap()[1];
        assert_eq!(describe(&state), expected);
    }
    for (version, back) in [(1, "enum-v1"), (0, "enum-v0")] {
        let bytes = records(back)[0][0];
        let expected = records(&format!("{back}-back"))[0][0];
        let state = serializer.deserialize(version, &unhex(bytes)).unwrap();
        assert_eq!(describe(&state), expected);
    }
    // a version 0 state that lists a subtask twice keeps the later entry, as `Map.put` does
    let duplicate = records("enum-v0-duplicate-subtask")[0][0];
    let state = serializer.deserialize(0, &unhex(duplicate)).unwrap();
    assert_eq!(
        describe(&state),
        records("enum-v0-duplicate-subtask-back")[0][0]
    );
    for case in records("enum-v2") {
        let state = serializer.deserialize(2, &unhex(case[1])).unwrap();
        let expected = records("enum-v2-back")
            .into_iter()
            .find(|c| c[0] == case[0])
            .unwrap()[1];
        assert_eq!(describe(&state), expected);
    }
    let empty = records("enum-v3-empty")[0][0];
    assert_eq!(
        hex(&serializer
            .serialize(&KafkaSourceEnumState::new(Vec::new(), false))
            .unwrap()),
        empty
    );
}

#[test]
fn enumerator_state_errors_match_flink() {
    let serializer = KafkaSourceEnumStateSerializer;
    let splits = sample();
    let state = KafkaSourceEnumState::from_assigned_and_unassigned(
        splits[..2].to_vec(),
        splits[2..].to_vec(),
        true,
    );
    let b3 = serializer.serialize(&state).unwrap();
    let expect = |name: &str| -> (String, String) {
        let case = &records(name)[0];
        assert_eq!(case[0], "err");
        java_message(case[1])
    };

    let mut trailing = b3.clone();
    trailing.push(0);
    let (_, message) = expect("enum-err-trailing-v3");
    assert_eq!(
        serializer
            .deserialize(3, &trailing)
            .unwrap_err()
            .to_string(),
        message
    );

    let sas: Vec<_> = splits[..3]
        .iter()
        .map(|s| {
            koral_connector_kafka::enumerator::SplitAndAssignmentStatus::new(
                s.clone(),
                koral_connector_kafka::enumerator::AssignmentStatus::Assigned,
            )
        })
        .collect();
    let mut v2 = KafkaSourceEnumStateSerializer::serialize_v2(&sas, true).unwrap();
    v2.push(0);
    let (_, message) = expect("enum-err-trailing-v2");
    assert_eq!(
        serializer.deserialize(2, &v2).unwrap_err().to_string(),
        message
    );

    let mut v1 = KafkaSourceEnumStateSerializer::serialize_v1(&splits).unwrap();
    v1.extend_from_slice(&[0, 0]);
    let (_, message) = expect("enum-err-trailing-v1");
    assert_eq!(
        serializer.deserialize(1, &v1).unwrap_err().to_string(),
        message
    );

    let (_, message) = expect("enum-err-version4");
    assert_eq!(
        serializer.deserialize(4, &b3).unwrap_err().to_string(),
        message
    );
    let (_, message) = expect("enum-err-version-1");
    assert_eq!(
        serializer.deserialize(-1, &b3).unwrap_err().to_string(),
        message
    );

    // a negative count of subtasks or of assigned splits in a version 0 state
    for (name, bytes) in [
        (
            "enum-err-v0-negative-subtasks",
            vec![0xff, 0xff, 0xff, 0xff, 0, 0, 0, 1],
        ),
        (
            "enum-err-v0-negative-splits",
            vec![0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 7, 0xff, 0xff, 0xff, 0xff],
        ),
    ] {
        let (class, message) = expect(name);
        assert_eq!(class, "IllegalArgumentException");
        assert_eq!(
            serializer.deserialize(0, &bytes).unwrap_err().to_string(),
            message,
            "{name}"
        );
    }

    let truncated = serializer.deserialize(3, &b3[..b3.len() - 1]).unwrap_err();
    assert_eq!(truncated.kind(), io::ErrorKind::UnexpectedEof);
    assert_eq!(expect("enum-err-v3-truncated").0, "EOFException");

    let mut v2_bad = KafkaSourceEnumStateSerializer::serialize_v2(&sas[..1], true).unwrap();
    let last_status_byte = v2_bad.len() - 2;
    v2_bad[last_status_byte] = 9;
    let (class, message) = expect("enum-err-status-v2");
    assert_eq!(class, "IllegalArgumentException");
    assert_eq!(
        serializer.deserialize(2, &v2_bad).unwrap_err().to_string(),
        message
    );

    // a split with an invalid starting offset: -5 for topic-1:7
    let single =
        KafkaSourceEnumState::from_assigned_and_unassigned(vec![splits[3].clone()], vec![], true);
    let mut bad = serializer.serialize(&single).unwrap();
    let offset_position = 4 + 4 + 4 + 2 + 7 + 4;
    bad[offset_position..offset_position + 8].copy_from_slice(&(-5i64).to_be_bytes());
    let (class, message) = expect("enum-err-invalid-offset");
    assert_eq!(class, "FlinkRuntimeException");
    assert_eq!(
        serializer.deserialize(3, &bad).unwrap_err().to_string(),
        message
    );
}

/// The scripted retriever `DiffGen.FakeRetriever` is.
struct FakeRetriever {
    committed: HashMap<TopicPartition, i64>,
}

impl PartitionOffsetsRetriever for FakeRetriever {
    fn committed_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        Ok(partitions
            .iter()
            .filter_map(|tp| self.committed.get(tp).map(|o| (tp.clone(), *o)))
            .collect())
    }

    fn end_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        Ok(partitions
            .iter()
            .map(|tp| (tp.clone(), 100 + i64::from(tp.partition())))
            .collect())
    }

    fn beginning_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> io::Result<HashMap<TopicPartition, i64>> {
        Ok(partitions
            .iter()
            .map(|tp| (tp.clone(), 1 + i64::from(tp.partition())))
            .collect())
    }

    fn offsets_for_times(
        &self,
        timestamps: &HashMap<TopicPartition, i64>,
    ) -> io::Result<HashMap<TopicPartition, OffsetAndTimestamp>> {
        let mut found = HashMap::new();
        for (tp, timestamp) in timestamps {
            if tp.partition() % 2 == 0 {
                found.insert(
                    tp.clone(),
                    OffsetAndTimestamp::new(50 + i64::from(tp.partition()), *timestamp, None)?,
                );
            }
        }
        Ok(found)
    }
}

fn label(tp: &TopicPartition) -> String {
    format!("{}:{}", hex(tp.topic().as_bytes()), tp.partition())
}

fn render(offsets: &HashMap<TopicPartition, i64>) -> String {
    let sorted: BTreeMap<String, i64> = offsets.iter().map(|(tp, o)| (label(tp), *o)).collect();
    let entries: Vec<String> = sorted.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("{{{}}}", entries.join(", "))
}

#[test]
fn offsets_initializers_match_flink() {
    let committed: HashMap<TopicPartition, i64> = [
        (TopicPartition::new("a", 0), 10),
        (TopicPartition::new("a", 1), 20),
    ]
    .into();
    let retriever = FakeRetriever { committed };
    let parts = vec![
        TopicPartition::new("a", 0),
        TopicPartition::new("a", 1),
        TopicPartition::new("a", 2),
        TopicPartition::new("b", 3),
        TopicPartition::new("b", 4),
    ];
    let specified: HashMap<TopicPartition, i64> = [
        (TopicPartition::new("a", 1), 7),
        (TopicPartition::new("b", 3), -3),
    ]
    .into();
    let cases: Vec<(&str, Box<dyn OffsetsInitializer>, Vec<TopicPartition>)> = vec![
        ("init-earliest", initializer::earliest(), parts.clone()),
        ("init-latest", initializer::latest(), parts.clone()),
        (
            "init-committed",
            initializer::committed_offsets(),
            parts.clone(),
        ),
        (
            "init-committed-earliest",
            initializer::committed_offsets_with(OffsetResetStrategy::Earliest),
            parts.clone(),
        ),
        (
            "init-timestamp",
            initializer::timestamp(2001),
            parts.clone(),
        ),
        (
            "init-offsets-default",
            initializer::offsets(specified.clone()),
            parts.clone(),
        ),
        (
            "init-offsets-latest",
            initializer::offsets_with(specified.clone(), OffsetResetStrategy::Latest),
            parts.clone(),
        ),
        (
            "init-offsets-none",
            initializer::offsets_with(specified.clone(), OffsetResetStrategy::None),
            parts.clone(),
        ),
        (
            "init-offsets-none-all-resolved",
            initializer::offsets_with(specified.clone(), OffsetResetStrategy::None),
            parts[..2].to_vec(),
        ),
        (
            "init-offsets-empty-none",
            initializer::offsets_with(HashMap::new(), OffsetResetStrategy::None),
            parts.clone(),
        ),
        ("init-empty-partitions", initializer::latest(), Vec::new()),
    ];
    for (name, init, partitions) in cases {
        let case = &records(name)[0];
        assert_eq!(
            case[0],
            init.get_auto_offset_reset_strategy().name(),
            "{name}"
        );
        match init.get_partition_offsets(&partitions, &retriever) {
            Ok(offsets) => {
                assert_eq!(case[1], "ok", "{name}");
                assert_eq!(render(&offsets), case[2], "{name}");
            }
            Err(error) => {
                assert_eq!(case[1], "err", "{name}");
                let (class, message) = java_message(case[2]);
                assert_eq!(class, "IllegalStateException");
                assert_eq!(error.to_string(), message, "{name}");
            }
        }
    }
    // the no-stopping initializer
    assert_eq!(records("init-nostop")[0][0], "{}");
    let none = NoStoppingOffsetsInitializer;
    assert!(
        none.get_partition_offsets(&parts, &retriever)
            .unwrap()
            .is_empty()
    );
    let (class, message) = java_message(records("init-nostop-strategy")[0][0]);
    assert_eq!(class, "UnsupportedOperationException");
    let panic = std::panic::catch_unwind(|| none.get_auto_offset_reset_strategy()).unwrap_err();
    let panic_message = match panic.downcast::<String>() {
        Ok(text) => *text,
        Err(other) => (*other.downcast::<&str>().expect("a text panic payload")).to_owned(),
    };
    assert_eq!(panic_message, message);
}

#[test]
fn offsets_initializer_validation_matches_flink() {
    let no_group = Properties::new();
    let mut with_group = Properties::new();
    with_group.set_property("group.id", "g");
    let with_committed: HashMap<TopicPartition, i64> =
        [(TopicPartition::new("a", 1), COMMITTED_OFFSET)].into();
    let specified: HashMap<TopicPartition, i64> = [
        (TopicPartition::new("a", 1), 7),
        (TopicPartition::new("b", 3), -3),
    ]
    .into();
    let cases: Vec<(&str, Box<dyn OffsetsInitializer>, &Properties)> = vec![
        (
            "validate-committed-nogroup",
            initializer::committed_offsets(),
            &no_group,
        ),
        (
            "validate-committed-group",
            initializer::committed_offsets(),
            &with_group,
        ),
        (
            "validate-earliest-nogroup",
            initializer::earliest(),
            &no_group,
        ),
        (
            "validate-specified-nogroup",
            initializer::offsets(with_committed.clone()),
            &no_group,
        ),
        (
            "validate-specified-group",
            initializer::offsets(with_committed),
            &with_group,
        ),
        (
            "validate-specified-plain",
            initializer::offsets(specified),
            &no_group,
        ),
    ];
    for (name, init, props) in cases {
        let case = &records(name)[0];
        match init.validate(props) {
            Ok(()) => assert_eq!(case[0], "ok", "{name}"),
            Err(message) => {
                assert_eq!(case[0], "err", "{name}");
                let (class, expected) = java_message(case[1]);
                assert_eq!(class, "IllegalStateException");
                assert_eq!(message, expected, "{name}");
            }
        }
    }
}

#[test]
fn split_owner_matches_flink() {
    let cases = records("owner");
    assert_eq!(cases.len(), 66);
    for case in cases {
        let topic = text(case[0]);
        let readers: i32 = case[1].parse().unwrap();
        assert_eq!(java_string_hash_code(&topic).to_string(), case[3]);
        let owners: Vec<String> = [0, 1, 2, 5, 9, 1000]
            .iter()
            .map(|p| {
                KafkaSourceEnumerator::get_split_owner(
                    &TopicPartition::new(topic.clone(), *p),
                    readers,
                )
                .to_string()
            })
            .collect();
        assert_eq!(format!("{},", owners.join(",")), case[2], "{case:?}");
    }
}

fn tps(set: &std::collections::BTreeSet<TopicPartition>) -> String {
    let labels: std::collections::BTreeSet<String> = set.iter().map(label).collect();
    format!("[{}]", labels.into_iter().collect::<Vec<_>>().join(", "))
}

#[test]
fn partition_change_matches_flink() {
    let a0 = TopicPartition::new("a", 0);
    let a1 = TopicPartition::new("a", 1);
    let a2 = TopicPartition::new("a", 2);
    let b0 = TopicPartition::new("b", 0);
    let c0 = TopicPartition::new("c", 0);
    let assigned = vec![
        KafkaPartitionSplit::new(a0.clone(), 3).unwrap(),
        KafkaPartitionSplit::new(a1.clone(), 4).unwrap(),
    ];
    let unassigned = vec![
        KafkaPartitionSplit::new(b0.clone(), MIGRATED).unwrap(),
        KafkaPartitionSplit::new(c0.clone(), 9).unwrap(),
    ];
    let state = KafkaSourceEnumState::from_assigned_and_unassigned(assigned, unassigned, false);
    let mut props = Properties::new();
    props.set_property("group.id", "g");
    let cases = records("pchange");
    assert_eq!(cases.len(), 10);
    for case in cases {
        let initial = case[0] == "true";
        let variant: usize = case[1].parse().unwrap();
        let context = Arc::new(MockSplitEnumeratorContext::<KafkaPartitionSplit>::new(1));
        let enumerator = KafkaSourceEnumerator::with_state(
            Arc::from(subscriber::get_topic_list_subscriber(vec!["a".into()])),
            Arc::from(initializer::earliest()),
            Arc::from(initializer::latest()),
            props.clone(),
            context,
            Boundedness::Bounded,
            &state,
            None,
        )
        .unwrap();
        if variant >= 3 {
            enumerator.put_pending_partition_split_assignment(
                0,
                vec![KafkaPartitionSplit::new(a2.clone(), 0).unwrap()],
            );
        }
        let fetched: HashSet<TopicPartition> = match variant {
            0 => [a0.clone(), a1.clone(), a2.clone(), b0.clone(), c0.clone()].into(),
            1 => [a0.clone(), b0.clone()].into(),
            2 => HashSet::new(),
            3 => [a0.clone(), a1.clone(), a2.clone()].into(),
            _ => [a2.clone(), TopicPartition::new("d", 5)].into(),
        };
        let change = enumerator.get_partition_change(&fetched, initial);
        assert_eq!(tps(change.get_initial_partitions()), case[2], "{case:?}");
        assert_eq!(tps(change.get_new_partitions()), case[3], "{case:?}");
        assert_eq!(tps(change.get_removed_partitions()), case[4], "{case:?}");
        assert_eq!(change.is_empty(), case[5] == "true", "{case:?}");
    }
}
