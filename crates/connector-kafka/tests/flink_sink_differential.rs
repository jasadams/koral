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
// Differential checks of the Koral Kafka sink against the Flink classes.

//! Differential checks of the sink against the unmodified Flink classes.
//!
//! `fixtures/flink_sink_cases.txt` is the output of `fixtures/SinkDiffGen.java`, which was
//! compiled with JDK 25 against the unmodified `sink` package of `flink-connector-kafka` v5.0.0,
//! `kafka-clients` 4.2.0 and `flink-core`/`flink-connector-base` 2.1.0. Every record is one
//! tab separated line; strings are hexadecimal UTF-8 (`.` is the empty string, `-` is null). The
//! port computes each case and must produce the same bytes, text and decisions.

use koral_connector_api::SinkError;
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_kafka::sink::{
    CheckpointTransaction, DeliveryGuarantee, KafkaCommittable, KafkaCommittableSerializer,
    KafkaPartitioner, KafkaRecordSerializationSchema, KafkaRecordSerializationSchemaBuilder,
    KafkaSinkBuilder, KafkaSinkContext, KafkaWriterState, KafkaWriterStateSerializer,
    ProducerRecord, SerializationSchema, SimpleStringSchema, TopicSelector,
    TransactionAbortStrategyContext, TransactionAbortStrategyImpl, TransactionNamingStrategy,
    TransactionNamingStrategyContext, TransactionNamingStrategyImpl, TransactionOwnership,
    build_transactional_id, extract_prefix, extract_subtask_id,
};
use koral_connector_kafka::types::{Header, Properties};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const CASES: &str = include_str!("fixtures/flink_sink_cases.txt");

fn hex(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return ".".to_owned();
    }
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn opt_hex(bytes: Option<&[u8]>) -> String {
    bytes.map_or_else(|| "-".to_owned(), hex)
}

fn unhex(text: &str) -> Vec<u8> {
    if text == "." || text == "-" {
        return Vec::new();
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn t(text: &str) -> String {
    hex(text.as_bytes())
}

fn untext(text: &str) -> String {
    String::from_utf8(unhex(text)).unwrap()
}

fn lines(kind: &str) -> impl Iterator<Item = Vec<&'static str>> + '_ {
    CASES.lines().filter_map(move |line| {
        let fields: Vec<&str> = line.split('\t').collect();
        (fields[0] == kind).then_some(fields)
    })
}

/// What a closure panics with, quiet.
fn panic_message<T>(f: impl FnOnce() -> T + std::panic::UnwindSafe) -> Result<T, String> {
    std::panic::catch_unwind(f).map_err(|payload| {
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_else(|| "panic".to_owned())
    })
}

fn quiet() {
    std::panic::set_hook(Box::new(|_| {}));
}

fn ownership_of(ordinal: &str) -> TransactionOwnership {
    TransactionOwnership::from_ordinal(ordinal.parse().unwrap()).unwrap()
}

fn id_list(items: &[String]) -> String {
    format!(
        "[{}]",
        items.iter().map(|id| t(id)).collect::<Vec<_>>().join(",")
    )
}

fn parse_id_list(text: &str) -> Vec<String> {
    let inner = &text[1..text.len() - 1];
    if inner.is_empty() {
        return Vec::new();
    }
    inner.split(',').map(untext).collect()
}

// ------------------------------------------------------------------------------ committables

#[test]
fn committables_serialize_and_print_like_flink() {
    let mut count = 0;
    for f in lines("committable") {
        let committable =
            KafkaCommittable::new(f[2].parse().unwrap(), f[1].parse().unwrap(), untext(f[3]));
        let bytes = KafkaCommittableSerializer.serialize(&committable).unwrap();
        assert_eq!(hex(&bytes), f[4], "{f:?}");
        assert_eq!(t(&committable.to_string()), f[5], "{f:?}");
        assert_eq!(
            KafkaCommittableSerializer.deserialize(1, &bytes).unwrap(),
            committable
        );
        count += 1;
    }
    assert_eq!(count, 378);
}

#[test]
fn malformed_committables_are_read_or_refused_like_flink() {
    let mut count = 0;
    for f in lines("committable-de") {
        let result = KafkaCommittableSerializer.deserialize(1, &unhex(f[1]));
        match f[2] {
            "OK" => {
                let c = result.unwrap_or_else(|e| panic!("{f:?}: {e}"));
                assert_eq!(c.get_epoch().to_string(), f[3], "{f:?}");
                assert_eq!(c.get_producer_id().to_string(), f[4], "{f:?}");
                assert_eq!(t(c.get_transactional_id()), f[5], "{f:?}");
            }
            _ => assert!(result.is_err(), "{f:?}"),
        }
        count += 1;
    }
    assert_eq!(count, 9);
}

// ---------------------------------------------------------------------------- writer states

fn parse_precommitted(text: &str) -> Vec<CheckpointTransaction> {
    let inner = &text[1..text.len() - 1];
    if inner.is_empty() {
        return Vec::new();
    }
    inner
        .split(',')
        .map(|item| {
            let (id, checkpoint) = item.rsplit_once(':').unwrap();
            CheckpointTransaction::new(untext(id), checkpoint.parse().unwrap())
        })
        .collect()
}

#[test]
fn writer_states_serialize_and_print_like_flink() {
    let mut count = 0;
    for f in lines("state") {
        let state = KafkaWriterState::new(
            untext(f[1]),
            f[2].parse().unwrap(),
            f[3].parse().unwrap(),
            ownership_of(f[4]),
            parse_precommitted(f[5]),
        );
        let bytes = KafkaWriterStateSerializer.serialize(&state).unwrap();
        assert_eq!(hex(&bytes), f[6], "{f:?}");
        assert_eq!(t(&state.to_string()), f[7], "{f:?}");
        assert_eq!(
            KafkaWriterStateSerializer.deserialize(2, &bytes).unwrap(),
            state
        );
        count += 1;
    }
    assert_eq!(count, 192);
}

#[test]
fn writer_states_are_read_at_every_version_like_flink() {
    let mut count = 0;
    for f in lines("state-de") {
        let version: i32 = f[1].parse().unwrap();
        let result = KafkaWriterStateSerializer.deserialize(version, &unhex(f[2]));
        match f[3] {
            "OK" => {
                let state = result.unwrap_or_else(|e| panic!("{f:?}: {e}"));
                assert_eq!(t(&state.to_string()), f[4], "{f:?}");
            }
            _ => {
                let error = result.unwrap_err();
                // Java names the message only where the class throws the exception itself
                if f[5] != "-" {
                    assert_eq!(t(&error.to_string()), f[5], "{f:?}");
                }
            }
        }
        count += 1;
    }
    assert_eq!(count, 70);
}

// ------------------------------------------------------------------------ transactional ids

#[test]
fn transactional_ids_are_built_like_flink() {
    let mut count = 0;
    for f in lines("txid-build") {
        let id =
            build_transactional_id(&untext(f[1]), f[2].parse().unwrap(), f[3].parse().unwrap());
        assert_eq!(t(&id), f[4], "{f:?}");
        count += 1;
    }
    assert_eq!(count, 180);
}

/// `Integer.parseInt` accepts every Unicode decimal digit; the port accepts ASCII digits only.
/// Transactional ids are written by the sink, with ASCII digits.
const NON_ASCII_DIGITS: &[&str] = &["p-٣-2"];

fn java_result<T: ToString>(result: Result<T, String>) -> String {
    match result {
        Ok(value) => format!("OK:{}", value.to_string()),
        Err(message) => format!("ERR:{}", t(&message)),
    }
}

/// The part of the fixture's `OK:..`/`ERR:Class:message` that the port can tell.
fn without_class(result: &str) -> String {
    match result.strip_prefix("ERR:") {
        Some(rest) => format!("ERR:{}", rest.split_once(':').unwrap().1),
        None => result.to_owned(),
    }
}

#[test]
fn transactional_ids_are_taken_apart_like_flink() {
    quiet();
    let mut count = 0;
    for f in lines("txid-extract") {
        let name = untext(f[1]);
        if NON_ASCII_DIGITS.contains(&name.as_str()) {
            continue;
        }
        let subtask = java_result(panic_message(|| extract_subtask_id(&name)));
        assert_eq!(subtask, without_class(f[2]), "{f:?}");
        let prefix = match panic_message(|| extract_prefix(&name)) {
            Ok(prefix) => format!("OK:{}", t(&prefix)),
            Err(message) => format!("ERR:{}", t(&message)),
        };
        assert_eq!(prefix, without_class(f[3]), "{f:?}");
        count += 1;
    }
    assert_eq!(count, 39);
}

// --------------------------------------------------------------------------------- ownership

#[test]
fn transaction_ownership_decides_like_flink() {
    let mut count = 0;
    for f in lines("ownership") {
        let ownership = ownership_of(f[1]);
        let subtask: i32 = f[2].parse().unwrap();
        let parallelism: i32 = f[3].parse().unwrap();
        let inner = &f[4][1..f[4].len() - 1];
        let states: Vec<KafkaWriterState> = if inner.is_empty() {
            Vec::new()
        } else {
            inner
                .split(',')
                .map(|s| {
                    let parts: Vec<&str> = s.split(':').collect();
                    KafkaWriterState::new(
                        "p",
                        parts[0].parse().unwrap(),
                        parts[1].parse().unwrap(),
                        ownership_of(parts[2]),
                        Vec::new(),
                    )
                })
                .collect()
        };
        let owned = match ownership.get_owned_subtask_ids(subtask, parallelism, &states) {
            Ok(mut ids) => {
                ids.sort_unstable();
                format!(
                    "OK:[{}]",
                    ids.iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                )
            }
            Err(error) => format!("ERR:IllegalStateException:{}", t(&error.to_string())),
        };
        assert_eq!(owned, f[5], "{f:?}");
        let total =
            match ownership.get_total_number_of_owned_subtasks(subtask, parallelism, &states) {
                Ok(total) => format!("OK:{total}"),
                Err(error) => format!("ERR:IllegalStateException:{}", t(&error.to_string())),
            };
        assert_eq!(total, f[6], "{f:?}");
        count += 1;
    }
    assert_eq!(count, 2744);
}

// -------------------------------------------------------------------------------- abort

#[derive(Default)]
struct Ctx {
    subtask: i32,
    parallelism: i32,
    start: i64,
    prefixes: BTreeSet<String>,
    owned: BTreeSet<i32>,
    max_parallelism: i32,
    precommitted: BTreeSet<String>,
    open: Vec<String>,
    used: BTreeSet<String>,
    aborted: Vec<String>,
}

impl TransactionAbortStrategyContext for Ctx {
    fn get_open_transactions_for_topics(&mut self) -> Result<Vec<String>, SinkError> {
        Ok(self.open.clone())
    }

    fn get_current_subtask_id(&self) -> i32 {
        self.subtask
    }

    fn get_current_parallelism(&self) -> i32 {
        self.parallelism
    }

    fn owns_transactional_id(&self, id: &str) -> bool {
        self.owned
            .contains(&(extract_subtask_id(id) % self.max_parallelism))
    }

    fn get_prefixes_to_abort(&self) -> &BTreeSet<String> {
        &self.prefixes
    }

    fn get_precommitted_transactional_ids(&self) -> &BTreeSet<String> {
        &self.precommitted
    }

    fn get_start_checkpoint_id(&self) -> i64 {
        self.start
    }

    fn abort_transaction(&mut self, id: &str) -> Result<i32, SinkError> {
        self.aborted.push(id.to_owned());
        Ok(i32::from(self.used.contains(id)))
    }
}

#[test]
fn the_probing_abort_strategy_aborts_like_flink() {
    let mut count = 0;
    for f in lines("probing") {
        let mut c = Ctx {
            subtask: f[1].parse().unwrap(),
            parallelism: f[2].parse().unwrap(),
            start: f[3].parse().unwrap(),
            max_parallelism: 1,
            ..Ctx::default()
        };
        c.prefixes.insert("p".to_owned());
        for range in f[4].split(',').filter(|r| !r.is_empty()) {
            let parts: Vec<i64> = range.split(':').map(|n| n.parse().unwrap()).collect();
            for checkpoint in parts[1]..parts[2] {
                c.used.insert(build_transactional_id(
                    "p",
                    i32::try_from(parts[0]).unwrap(),
                    checkpoint,
                ));
            }
        }
        TransactionAbortStrategyImpl::Probing
            .abort_transactions(&mut c)
            .unwrap();
        assert_eq!(id_list(&c.aborted), f[5], "{f:?}");
        count += 1;
    }
    assert_eq!(count, 135);
}

#[test]
fn the_probing_abort_strategy_aborts_every_prefix_like_flink() {
    let mut c = Ctx {
        subtask: 1,
        parallelism: 2,
        start: 3,
        max_parallelism: 1,
        ..Ctx::default()
    };
    c.prefixes.insert("new".to_owned());
    c.prefixes.insert("old".to_owned());
    for (prefix, subtask, from, to) in [("old", 1, 3, 6), ("old", 3, 3, 4), ("new", 1, 3, 4)] {
        for checkpoint in from..to {
            c.used
                .insert(build_transactional_id(prefix, subtask, checkpoint));
        }
    }
    TransactionAbortStrategyImpl::Probing
        .abort_transactions(&mut c)
        .unwrap();
    let mut aborted = c.aborted.clone();
    aborted.sort();
    let f = lines("probing-two-prefixes").next().unwrap();
    assert_eq!(id_list(&aborted), f[1]);
}

#[test]
fn the_listing_abort_strategy_aborts_like_flink() {
    let mut count = 0;
    for f in lines("listing") {
        let owned: Vec<i32> = f[1][1..f[1].len() - 1]
            .split(", ")
            .map(|n| n.parse().unwrap())
            .collect();
        let shape: i32 = f[3].parse().unwrap();
        let mut c = Ctx {
            subtask: 0,
            parallelism: 2,
            start: 1,
            max_parallelism: f[2].parse().unwrap(),
            owned: owned.into_iter().collect(),
            open: parse_id_list(f[4]),
            precommitted: parse_id_list(f[5]).into_iter().collect(),
            ..Ctx::default()
        };
        c.prefixes.insert("p".to_owned());
        if shape >= 3 {
            c.prefixes.insert("q".to_owned());
        }
        TransactionAbortStrategyImpl::Listing
            .abort_transactions(&mut c)
            .unwrap();
        assert_eq!(id_list(&c.aborted), f[6], "{f:?}");
        count += 1;
    }
    assert_eq!(count, 60);
    let mut c = Ctx {
        max_parallelism: 1,
        ..Ctx::default()
    };
    c.prefixes.insert("p".to_owned());
    TransactionAbortStrategyImpl::Listing
        .abort_transactions(&mut c)
        .unwrap();
    assert_eq!(
        c.aborted.len().to_string(),
        lines("listing-empty").next().unwrap()[1]
    );
}

// -------------------------------------------------------------------------------- naming

struct NamingCtx {
    next: i64,
    last: i64,
    ongoing: BTreeSet<String>,
    events: Vec<String>,
}

impl TransactionNamingStrategyContext for NamingCtx {
    type Producer = ();
    type Error = ();

    fn build_transactional_id(&self, offset: i64) -> String {
        build_transactional_id("p", 0, offset)
    }

    fn get_next_checkpoint_id(&self) -> i64 {
        self.next
    }

    fn get_ongoing_transactions(&self) -> &BTreeSet<String> {
        &self.ongoing
    }

    fn get_last_checkpoint_id(&self) -> i64 {
        self.last
    }

    fn get_producer(&mut self, id: &str) -> Result<(), ()> {
        self.events.push(format!("get:{id}"));
        Ok(())
    }

    fn recycle(&mut self, _: ()) {
        self.events.push("recycle".to_owned());
    }
}

#[test]
fn the_naming_strategies_name_transactions_like_flink() {
    quiet();
    let mut count = 0;
    for f in lines("naming-incrementing") {
        let mut c = NamingCtx {
            next: f[2].parse().unwrap(),
            last: f[1].parse().unwrap(),
            ongoing: BTreeSet::new(),
            events: Vec::new(),
        };
        let result = match panic_message(std::panic::AssertUnwindSafe(|| {
            TransactionNamingStrategyImpl::Incrementing.get_transactional_producer(&mut c)
        })) {
            Ok(_) => "OK".to_owned(),
            Err(message) => format!("ERR:IllegalStateException:{}", t(&message)),
        };
        assert_eq!(result, without_class_naming(f[3]), "{f:?}");
        assert_eq!(id_list(&c.events), f[4], "{f:?}");
        count += 1;
    }
    assert_eq!(count, 35);
    for f in lines("naming-pooling") {
        let mut c = NamingCtx {
            next: 0,
            last: 0,
            ongoing: f[1]
                .split(',')
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect(),
            events: Vec::new(),
        };
        TransactionNamingStrategyImpl::Pooling
            .get_transactional_producer(&mut c)
            .unwrap();
        assert_eq!(id_list(&c.events), f[2], "{f:?}");
    }
    let flags = lines("naming-flags").next().unwrap();
    assert_eq!(
        TransactionNamingStrategyImpl::Incrementing
            .requires_known_topics()
            .to_string(),
        flags[1]
    );
    assert_eq!(
        TransactionNamingStrategyImpl::Pooling
            .requires_known_topics()
            .to_string(),
        flags[2]
    );
    assert_eq!(
        TransactionNamingStrategyImpl::Incrementing
            .get_ownership()
            .name(),
        flags[3]
    );
    assert_eq!(
        TransactionNamingStrategyImpl::Pooling
            .get_ownership()
            .name(),
        flags[4]
    );
    assert_eq!(
        TransactionNamingStrategy::Incrementing
            .get_abort_impl()
            .name(),
        flags[5]
    );
    assert_eq!(
        TransactionNamingStrategy::Pooling.get_abort_impl().name(),
        flags[6]
    );
    assert_eq!(TransactionNamingStrategy::DEFAULT.name(), flags[7]);
}

fn without_class_naming(result: &str) -> String {
    without_class(result).replacen("ERR:", "ERR:IllegalStateException:", 1)
}

// -------------------------------------------------------------------------------- schema

struct Sc;

impl KafkaSinkContext for Sc {
    fn get_parallel_instance_id(&self) -> i32 {
        0
    }

    fn get_number_of_parallel_instances(&self) -> i32 {
        1
    }

    fn get_partitions_for_topic(&self, _: &str) -> Result<Vec<i32>, SinkError> {
        Ok((0..8).collect())
    }
}

struct SumPartitioner;

impl KafkaPartitioner<String> for SumPartitioner {
    fn partition(
        &self,
        record: &String,
        key: Option<&[u8]>,
        value: &[u8],
        topic: &str,
        partitions: &[i32],
    ) -> i32 {
        // Java's `String.length()` counts UTF-16 code units
        let length = record.encode_utf16().count()
            + key.unwrap().len()
            + value.len()
            + topic.encode_utf16().count();
        partitions[length % partitions.len()]
    }
}

fn string_schema() -> Arc<dyn SerializationSchema<String>> {
    Arc::new(SimpleStringSchema)
}

#[test]
fn the_record_serialization_schema_builds_records_like_flink() {
    let plain = KafkaRecordSerializationSchemaBuilder::<String>::new()
        .set_topic("t")
        .set_value_serialization_schema(string_schema())
        .build();
    let keyed = KafkaRecordSerializationSchemaBuilder::<String>::new()
        .set_topic("t")
        .set_value_serialization_schema(string_schema())
        .set_key_serialization_schema(string_schema())
        .set_partitioner(Arc::new(SumPartitioner))
        .set_header_provider(Arc::new(|e: &String| {
            vec![
                Header {
                    key: "h".to_owned(),
                    value: Some(e.as_bytes().to_vec()),
                },
                Header {
                    key: "n".to_owned(),
                    value: None,
                },
            ]
        }))
        .build();
    struct Selector;
    impl TopicSelector<String> for Selector {
        fn apply(&self, e: &String) -> String {
            if e.is_empty() {
                "empty".to_owned()
            } else {
                format!("t-{}", e.encode_utf16().count())
            }
        }
    }
    let selected = KafkaRecordSerializationSchemaBuilder::<String>::new()
        .set_topic_selector(Arc::new(Selector))
        .set_value_serialization_schema(string_schema())
        .build();
    for schema in [&plain, &keyed, &selected] {
        schema.open(&Sc).unwrap();
    }
    let mut count = 0;
    for f in lines("schema") {
        let schema = match f[1] {
            "plain" => &plain,
            "keyed" => &keyed,
            _ => &selected,
        };
        let timestamp = (f[3] != "-").then(|| f[3].parse::<i64>().unwrap());
        let r: ProducerRecord = schema
            .serialize(&untext(f[2]), &Sc, timestamp)
            .unwrap()
            .unwrap();
        assert_eq!(t(&r.topic), f[4], "{f:?}");
        assert_eq!(
            r.partition.map_or("-".to_owned(), |p| p.to_string()),
            f[5],
            "{f:?}"
        );
        assert_eq!(
            r.timestamp.map_or("-".to_owned(), |p| p.to_string()),
            f[6],
            "{f:?}"
        );
        assert_eq!(opt_hex(r.key.as_deref()), f[7], "{f:?}");
        assert_eq!(opt_hex(r.value.as_deref()), f[8], "{f:?}");
        let headers: String = format!(
            "[{}]",
            r.headers
                .iter()
                .map(|h| format!("{}={};", t(&h.key), opt_hex(h.value.as_deref())))
                .collect::<String>()
        );
        assert_eq!(headers, f[9], "{f:?}");
        count += 1;
    }
    assert_eq!(count, 72);
    assert_eq!(
        plain.is_kafka_dataset_facet_provider().to_string(),
        lines("schema-flags").next().unwrap()[1]
    );
}

// -------------------------------------------------------------------------------- builder

fn schema() -> Arc<dyn KafkaRecordSerializationSchema<String>> {
    KafkaRecordSerializationSchemaBuilder::<String>::new()
        .set_topic("t")
        .set_value_serialization_schema(string_schema())
        .build()
}

struct Opaque;

impl KafkaRecordSerializationSchema<String> for Opaque {
    fn serialize(
        &self,
        _: &String,
        _: &dyn KafkaSinkContext,
        _: Option<i64>,
    ) -> Result<Option<ProducerRecord>, SinkError> {
        Ok(None)
    }
}

fn base() -> KafkaSinkBuilder<String> {
    KafkaSinkBuilder::<String>::new()
        .set_bootstrap_servers("s")
        .set_record_serializer(schema())
}

fn eos(b: KafkaSinkBuilder<String>) -> KafkaSinkBuilder<String> {
    b.set_delivery_guarantee(DeliveryGuarantee::ExactlyOnce)
}

#[test]
fn the_sink_builder_builds_and_refuses_like_flink() {
    quiet();
    type Build = Box<dyn FnOnce() -> Properties + std::panic::UnwindSafe>;
    let cases: Vec<(&str, Build)> = vec![
        (
            "basic",
            Box::new(|| base().build().get_kafka_producer_config().clone()),
        ),
        (
            "no-servers",
            Box::new(|| {
                KafkaSinkBuilder::<String>::new()
                    .set_record_serializer(schema())
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "no-serializer",
            Box::new(|| {
                KafkaSinkBuilder::<String>::new()
                    .set_bootstrap_servers("s")
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "eos-no-prefix",
            Box::new(|| eos(base()).build().get_kafka_producer_config().clone()),
        ),
        (
            "eos-prefix",
            Box::new(|| {
                eos(base())
                    .set_transactional_id_prefix("p")
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "alo-prefix",
            Box::new(|| {
                base()
                    .set_delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
                    .set_transactional_id_prefix("p")
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "prefix-64000",
            Box::new(|| {
                base()
                    .set_transactional_id_prefix("x".repeat(64000))
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "prefix-64001",
            Box::new(|| {
                base()
                    .set_transactional_id_prefix("x".repeat(64001))
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "prefix-multibyte-64000",
            Box::new(|| {
                base()
                    .set_transactional_id_prefix("é".repeat(32000))
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "prefix-multibyte-64002",
            Box::new(|| {
                base()
                    .set_transactional_id_prefix("é".repeat(32001))
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "pooling-facet",
            Box::new(|| {
                eos(base())
                    .set_transactional_id_prefix("p")
                    .set_transaction_naming_strategy(TransactionNamingStrategy::Pooling)
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "pooling-opaque",
            Box::new(|| {
                eos(KafkaSinkBuilder::<String>::new()
                    .set_bootstrap_servers("s")
                    .set_record_serializer(Arc::new(Opaque)))
                .set_transactional_id_prefix("p")
                .set_transaction_naming_strategy(TransactionNamingStrategy::Pooling)
                .build()
                .get_kafka_producer_config()
                .clone()
            }),
        ),
        (
            "pooling-opaque-alo",
            Box::new(|| {
                KafkaSinkBuilder::<String>::new()
                    .set_bootstrap_servers("s")
                    .set_record_serializer(Arc::new(Opaque))
                    .set_delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
                    .set_transactional_id_prefix("p")
                    .set_transaction_naming_strategy(TransactionNamingStrategy::Pooling)
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "props-order",
            Box::new(|| {
                let mut conf = Properties::new();
                conf.set_property("k1", "v1");
                conf.set_property("k2", "v2");
                base()
                    .set_property("k1", "incorrect")
                    .set_kafka_producer_config(&conf)
                    .set_property("k2", "correct")
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
        (
            "props-bootstrap-from-config",
            Box::new(|| {
                let mut conf = Properties::new();
                conf.set_property("bootstrap.servers", "viaConfig");
                KafkaSinkBuilder::<String>::new()
                    .set_record_serializer(schema())
                    .set_kafka_producer_config(&conf)
                    .build()
                    .get_kafka_producer_config()
                    .clone()
            }),
        ),
    ];
    let expected: BTreeMap<&str, Vec<&str>> = lines("builder").map(|f| (f[1], f)).collect();
    assert_eq!(expected.len(), cases.len());
    for (name, build) in cases {
        let f = &expected[name];
        match (f[2], panic_message(build)) {
            ("OK", Ok(config)) => {
                let dump: Vec<String> = config
                    .string_property_names()
                    .map(|k| format!("{}={}", t(k), t(config.get_property(k).unwrap())))
                    .collect();
                // the properties are kept sorted by name
                assert_eq!(dump.join(","), f[3], "{name}");
            }
            ("ERR", Err(message)) => {
                assert_eq!(t(&message), f[3].split_once(':').unwrap().1, "{name}");
            }
            (kind, other) => panic!("{name}: expected {kind}, got {other:?}"),
        }
    }
}
