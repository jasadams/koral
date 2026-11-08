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
// Differential checks of the Koral Kafka table connector against the Flink classes.

//! Differential checks of the table connector against the unmodified Flink classes.
//!
//! `fixtures/flink_table_cases.txt` is the output of `fixtures/TableDiffGen.java`, which ran the
//! unmodified `KafkaConnectorOptionsUtil`, `DynamicKafkaRecordSerializationSchema` and
//! `DynamicKafkaDeserializationSchema` of `flink-connector-kafka` v5.0.0 (commit
//! 2960af0eb26dfac3e224f5edf1db6f867888c62f) on JDK 25 with Flink 2.1.0 and `kafka-clients` 4.2.0
//! (the commands are in the README). Every line is one case, tab separated; strings are
//! hexadecimal UTF-8 (`.` is the empty string, `-` is null). The port computes each case and must
//! give the same result, message for message.
//!
//! Cases the port answers differently on purpose are counted and named at the end of each
//! family; the test fails when a family skips more than its stated reasons allow.

mod table_support;

use koral_connector_api::RowKind;
use koral_connector_api::SinkError;
use koral_connector_api::config::Configuration;
use koral_connector_kafka::sink::{
    KafkaRecordSerializationSchema, KafkaSinkContext, ProducerRecord,
};
use koral_connector_kafka::table::options::{
    create_key_format_projection, create_value_format_projection, parse_specific_offsets,
    validate_delivery_guarantee, validate_table_sink_options, validate_table_source_options,
};
use koral_connector_kafka::table::{
    DynamicKafkaDeserializationSchema, DynamicKafkaRecordSerializationSchema,
};
use koral_connector_kafka::types::{ConsumerRecord, TimestampType};
use koral_table_factory::connector::format::{RowDeserializer, RowSerializer};
use koral_table_factory::data::{GenericRowData, StringData, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use table_support::{StubCodec, kind_of, row_text, schema};

const CASES: &str = include_str!("fixtures/flink_table_cases.txt");

fn unhex(text: &str) -> String {
    if text == "." || text == "-" {
        return String::new();
    }
    let bytes: Vec<u8> = (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect();
    String::from_utf8(bytes).unwrap()
}

fn hex(text: &str) -> String {
    if text.is_empty() {
        return ".".to_owned();
    }
    text.bytes().map(|b| format!("{b:02x}")).collect()
}

fn options(encoded: &str) -> BTreeMap<String, String> {
    if encoded == "-" {
        return BTreeMap::new();
    }
    encoded
        .split(',')
        .map(|pair| {
            let (key, value) = pair.split_once(':').unwrap();
            (unhex(key), unhex(value))
        })
        .collect()
}

fn config(encoded: &str) -> Configuration {
    Configuration::from_map(options(encoded))
}

fn lines(family: &str) -> impl Iterator<Item = Vec<&'static str>> + '_ {
    CASES
        .lines()
        .map(|line| line.split('\t').collect::<Vec<_>>())
        .filter(move |fields| fields[0] == family)
}

/// What the Java side recorded: `ERR:<hex>` is a contract error with a message; `EXC:` is an
/// incidental Java exception (Flink's configuration layer), where only "it fails" is compared.
enum Expected {
    Ok(String),
    Err(String),
    Exc,
}

fn expected(result: &str) -> Expected {
    if let Some(message) = result.strip_prefix("ERR:") {
        Expected::Err(unhex(message))
    } else if result.starts_with("EXC:") {
        Expected::Exc
    } else {
        Expected::Ok(result.to_owned())
    }
}

#[test]
fn parse_specific_offsets_agrees_with_flink() {
    let mut count = 0;
    for fields in lines("P") {
        let input = unhex(fields[1]);
        let actual = match parse_specific_offsets(&input, "scan.startup.specific-offsets") {
            Ok(map) => Expected::Ok(format!(
                "OK:{}",
                map.iter()
                    .map(|(p, o)| format!("{p}:{o}"))
                    .collect::<Vec<_>>()
                    .join(";")
            )),
            Err(e) => Expected::Err(e.message().to_owned()),
        };
        match (expected(fields[2]), actual) {
            (Expected::Ok(a), Expected::Ok(b)) => assert_eq!(a, b, "{input:?}"),
            (Expected::Err(a), Expected::Err(b)) => assert_eq!(a, b, "{input:?}"),
            _ => panic!("{input:?}: {}", fields[2]),
        }
        count += 1;
    }
    assert_eq!(count, 657);
}

#[test]
fn option_validation_agrees_with_flink() {
    let (mut count, mut skipped_pattern, mut config_layer) = (0, 0, 0);
    for fields in lines("V") {
        let tag = fields[1];
        if tag.starts_with('x') {
            // `topic-pattern` without `topic`: Flink accepts it, the port refuses it.
            skipped_pattern += 1;
            continue;
        }
        let config = config(fields[2]);
        let actual = match tag {
            "source" => validate_table_source_options(&config),
            "sink" => validate_table_sink_options(&config),
            "delivery" => validate_delivery_guarantee(&config),
            other => panic!("{other}"),
        };
        match (expected(fields[3]), actual) {
            (Expected::Ok(_), Ok(())) => {}
            (Expected::Err(message), Err(e)) => {
                assert_eq!(message, e.message(), "{tag} {}", fields[2]);
            }
            (Expected::Exc, Err(_)) => config_layer += 1,
            (expected_result, actual) => panic!(
                "{tag} {}: expected {}, got {actual:?}",
                fields[2],
                match expected_result {
                    Expected::Ok(_) => "OK".to_owned(),
                    Expected::Err(m) => m,
                    Expected::Exc => "a failure".to_owned(),
                }
            ),
        }
        count += 1;
    }
    assert_eq!(skipped_pattern, 178);
    assert_eq!(count + skipped_pattern, 863);
    assert!(
        config_layer > 0,
        "the configuration layer's failures are compared too"
    );
}

#[test]
fn format_projections_agree_with_flink() {
    let mut count = 0;
    for fields in lines("K") {
        let names: Vec<String> = fields[2].split(',').map(unhex).collect();
        let columns: Vec<_> = names
            .iter()
            .map(|n| (n.as_str(), arrow_schema::DataType::Int32, true))
            .collect();
        let physical = schema(&columns);
        let config = config(fields[3]);
        let result = if fields[1] == "key" {
            create_key_format_projection(&config, &physical)
        } else {
            create_value_format_projection(&config, &physical)
        };
        match (expected(fields[4]), result) {
            (Expected::Ok(text), Ok(projection)) => {
                let actual = format!(
                    "OK:{}",
                    projection
                        .iter()
                        .map(usize::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                );
                assert_eq!(text, actual, "{} {} {}", fields[1], fields[2], fields[3]);
            }
            (Expected::Err(message), Err(e)) => {
                assert_eq!(
                    message,
                    e.message(),
                    "{} {} {}",
                    fields[1],
                    fields[2],
                    fields[3]
                );
            }
            (Expected::Exc, Err(_)) => {}
            (_, actual) => panic!("{fields:?}: {actual:?}"),
        }
        count += 1;
    }
    assert_eq!(count, 802);
}

struct Context;

impl KafkaSinkContext for Context {
    fn get_parallel_instance_id(&self) -> i32 {
        0
    }
    fn get_number_of_parallel_instances(&self) -> i32 {
        1
    }
    fn get_partitions_for_topic(&self, _topic: &str) -> Result<Vec<i32>, SinkError> {
        Ok(vec![0, 1, 2])
    }
}

fn projection(text: &str) -> Vec<usize> {
    if text == "-" {
        Vec::new()
    } else {
        text.split(',').map(|p| p.parse().unwrap()).collect()
    }
}

fn kind_named(name: &str) -> RowKind {
    match name {
        "INSERT" => RowKind::Insert,
        "UPDATE_BEFORE" => RowKind::UpdateBefore,
        "UPDATE_AFTER" => RowKind::UpdateAfter,
        "DELETE" => RowKind::Delete,
        other => panic!("{other}"),
    }
}

fn record_text(record: &ProducerRecord) -> String {
    let bytes = |b: &Option<Vec<u8>>| {
        b.as_ref().map_or_else(
            || "-".to_owned(),
            |b| hex(&String::from_utf8(b.clone()).unwrap()),
        )
    };
    format!(
        "topic={};key={};value={};partition={};timestamp={}",
        hex(&record.topic),
        bytes(&record.key),
        bytes(&record.value),
        record
            .partition
            .map_or_else(|| "-".to_owned(), |p| p.to_string()),
        record
            .timestamp
            .map_or_else(|| "-".to_owned(), |p| p.to_string()),
    )
}

#[test]
fn record_serialization_agrees_with_flink() {
    let mut count = 0;
    for fields in lines("S") {
        let upsert = fields[1] == "1";
        let arity: usize = fields[2].parse().unwrap();
        let key_projection = projection(fields[3]);
        let value_projection = projection(fields[4]);
        let has_key = fields[5] == "1";
        let kind = kind_named(fields[6]);
        let hex_fields: Vec<&str> = fields[7].split(',').collect();
        assert_eq!(hex_fields.len(), arity);

        let codec: RowSerializer = Arc::new(StubCodec);
        let result = DynamicKafkaRecordSerializationSchema::new(
            "t".to_owned(),
            None,
            has_key.then(|| Arc::clone(&codec)),
            codec,
            key_projection,
            value_projection,
            upsert,
        )
        .and_then(|schema| {
            let mut row = GenericRowData::of_kind(kind, arity);
            for (position, field) in hex_fields.iter().enumerate() {
                if *field != "-" {
                    row.set_field(
                        position,
                        Some(Value::String(StringData::from_string(unhex(field)))),
                    );
                }
            }
            schema
                .serialize(&row, &Context, None)
                .map_err(|e| e.to_string())
        });
        let line = fields.join(" ");
        match (expected(fields[8]), result) {
            (Expected::Ok(text), Ok(Some(record))) => {
                assert_eq!(text, record_text(&record), "{line}")
            }
            (Expected::Err(message), Err(actual)) => assert_eq!(message, actual, "{line}"),
            (Expected::Exc, Err(_)) => {}
            (_, actual) => panic!("{line}: {actual:?}"),
        }
        count += 1;
    }
    assert_eq!(count, 743);
}

fn record(key: Option<&str>, value: Option<&str>) -> ConsumerRecord {
    ConsumerRecord {
        topic: "t".into(),
        partition: 0,
        offset: 0,
        timestamp: 0,
        timestamp_type: TimestampType::NoTimestampType,
        key: key.map(|k| k.as_bytes().to_vec()),
        value: value.map(|v| v.as_bytes().to_vec()),
        headers: Vec::new(),
        leader_epoch: None,
    }
}

#[test]
fn record_deserialization_agrees_with_flink() {
    let (mut compared, mut multi_row, mut null_collect) = (0, 0, 0);
    let mut total = 0;
    for family in ["D", "D2"] {
        for fields in lines(family) {
            total += 1;
            let upsert = fields[1] == "1";
            let arity: usize = fields[2].parse().unwrap();
            let key_projection = projection(fields[3]);
            let value_projection = projection(fields[4]);
            let has_key = fields[5] == "1";
            let key = (fields[6] != "-").then(|| unhex(fields[6]));
            let value = (fields[7] != "-").then(|| unhex(fields[7]));
            if key.as_deref().is_some_and(|k| k.contains('~'))
                || value.as_deref().is_some_and(|v| v.contains('~'))
            {
                // A message with several rows: a message is one row here (documented).
                multi_row += 1;
                continue;
            }
            if family == "D2" && !upsert && value.is_none() {
                // The format collects a null row: the row-level interface has no way to say it
                // (a null message is "no row"). Flink's outcomes are the error of a null in
                // non-upsert mode (tested in the unit tests) or a null row.
                null_collect += 1;
                continue;
            }
            let codec: RowDeserializer = Arc::new(StubCodec);
            let result = DynamicKafkaDeserializationSchema::new(
                arity,
                has_key.then(|| Arc::clone(&codec)),
                key_projection,
                codec,
                value_projection,
                upsert,
            )
            .and_then(|schema| {
                schema
                    .deserialize_rows(&record(key.as_deref(), value.as_deref()))
                    .map_err(|e| e.to_string())
            });
            let line = fields.join(" ");
            match (expected(fields[8]), result) {
                (Expected::Ok(text), Ok(rows)) => {
                    let actual = if rows.is_empty() {
                        "NONE".to_owned()
                    } else {
                        rows.iter().map(row_text).collect::<Vec<_>>().join(";")
                    };
                    assert_eq!(text, actual, "{line}");
                }
                (Expected::Err(message), Err(actual)) => assert_eq!(message, actual, "{line}"),
                (Expected::Exc, Err(_)) => {}
                (_, actual) => panic!("{line}: {actual:?}"),
            }
            compared += 1;
        }
    }
    assert_eq!(total, 1026 + 293);
    assert_eq!(compared + multi_row + null_collect, total);
    assert!(compared > 800, "{compared}");
    let _ = kind_of;
}
