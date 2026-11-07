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
// Modified for Koral from flink-runtime runtime/state/
// OperatorBackendSerializationProxy.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// This is a new Koral format (version 1), not a byte-compatible port of
// Flink's version 6/`TypeSerializerSnapshot`-based proxy, so there is no
// single pinned test class to map; these tests cover the write/read round
// trip and the deferred-feature rejections ("write the empty forms, reject
// anything else on read") the format itself must enforce.

use koral_runtime::state::{
    OperatorStateDistributionMode, read_operator_backend_serialization_proxy,
    write_operator_backend_serialization_proxy,
};

#[test]
fn an_empty_proxy_round_trips() {
    let bytes = write_operator_backend_serialization_proxy(&[]).unwrap();
    let states = read_operator_backend_serialization_proxy(&bytes).unwrap();
    assert_eq!(states, vec![]);
}

/// Pins the exact byte layout: a big-endian u32 version, a u8 compression
/// flag, a big-endian u16 operator-state count, then per state a big-endian
/// u16 name length, the name's UTF-8 bytes and a mode byte, and finally a
/// big-endian u16 broadcast-state count.
#[test]
fn the_byte_layout_is_pinned() {
    let states = vec![
        (
            "b".to_owned(),
            OperatorStateDistributionMode::SplitDistribute,
        ),
        (
            "a".to_owned(),
            OperatorStateDistributionMode::SplitDistribute,
        ),
    ];
    let bytes = write_operator_backend_serialization_proxy(&states).unwrap();
    assert_eq!(
        bytes,
        vec![
            0x00, 0x00, 0x00, 0x01, // version = 1
            0x00, // using_compression = false
            0x00, 0x02, // operator state count = 2
            0x00, 0x01, b'b', 0x00, // "b", mode = SplitDistribute (0)
            0x00, 0x01, b'a', 0x00, // "a", mode = SplitDistribute (0)
            0x00, 0x00, // broadcast state count = 0
        ]
    );
    assert_eq!(
        read_operator_backend_serialization_proxy(&bytes).unwrap(),
        states
    );
}

#[test]
fn registered_states_round_trip_in_order() {
    let states = vec![
        (
            "b".to_owned(),
            OperatorStateDistributionMode::SplitDistribute,
        ),
        (
            "a".to_owned(),
            OperatorStateDistributionMode::SplitDistribute,
        ),
    ];
    let bytes = write_operator_backend_serialization_proxy(&states).unwrap();
    let decoded = read_operator_backend_serialization_proxy(&bytes).unwrap();
    assert_eq!(decoded, states, "registration order, not sorted order");
}

#[test]
fn an_unsupported_version_is_rejected() {
    let mut bytes = write_operator_backend_serialization_proxy(&[]).unwrap();
    bytes[0..4].copy_from_slice(&2u32.to_be_bytes());
    let error = read_operator_backend_serialization_proxy(&bytes).unwrap_err();
    assert!(error.to_string().contains("version"), "{error}");
}

#[test]
fn a_set_compression_flag_is_rejected() {
    let mut bytes = write_operator_backend_serialization_proxy(&[]).unwrap();
    bytes[4] = 1;
    let error = read_operator_backend_serialization_proxy(&bytes).unwrap_err();
    assert!(error.to_string().contains("compress"), "{error}");
}

#[test]
fn a_non_zero_broadcast_state_count_is_rejected() {
    let mut bytes = write_operator_backend_serialization_proxy(&[]).unwrap();
    let last_two = bytes.len() - 2;
    bytes[last_two..].copy_from_slice(&1u16.to_be_bytes());
    let error = read_operator_backend_serialization_proxy(&bytes).unwrap_err();
    assert!(error.to_string().contains("broadcast"), "{error}");
}

#[test]
fn a_union_or_broadcast_mode_on_a_state_is_rejected() {
    // Byte layout for one state named "s": 4 (version) + 1 (compression) +
    // 2 (state count) + 2 (name length) + 1 (the name byte) = the mode
    // byte's index.
    const MODE_BYTE_INDEX: usize = 10;

    for (mode, expected_byte, expected_message) in [
        (OperatorStateDistributionMode::SplitDistribute, 0u8, None),
        (OperatorStateDistributionMode::Union, 1u8, Some("union")),
        (
            OperatorStateDistributionMode::Broadcast,
            2u8,
            Some("broadcast"),
        ),
    ] {
        let bytes = write_operator_backend_serialization_proxy(&[("s".to_owned(), mode)]).unwrap();
        assert_eq!(
            bytes[MODE_BYTE_INDEX], expected_byte,
            "{mode:?} writes ordinal {expected_byte}"
        );
        match expected_message {
            None => {
                assert_eq!(
                    read_operator_backend_serialization_proxy(&bytes).unwrap(),
                    vec![("s".to_owned(), mode)]
                );
            }
            Some(message) => {
                let error = read_operator_backend_serialization_proxy(&bytes).unwrap_err();
                assert!(error.to_string().contains(message), "{mode:?}: {error}");
            }
        }
    }
}

#[test]
fn an_unknown_mode_byte_is_rejected() {
    const MODE_BYTE_INDEX: usize = 10;
    let mut bytes = write_operator_backend_serialization_proxy(&[(
        "s".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    bytes[MODE_BYTE_INDEX] = 7;
    let error = read_operator_backend_serialization_proxy(&bytes).unwrap_err();
    assert!(error.to_string().contains("unknown"), "{error}");
}

#[test]
fn a_duplicate_state_name_is_rejected_on_write() {
    let states = vec![
        (
            "s".to_owned(),
            OperatorStateDistributionMode::SplitDistribute,
        ),
        (
            "s".to_owned(),
            OperatorStateDistributionMode::SplitDistribute,
        ),
    ];
    let error = write_operator_backend_serialization_proxy(&states).unwrap_err();
    assert!(error.to_string().contains("duplicate"), "{error}");
}

#[test]
fn a_duplicate_state_name_is_rejected_on_read() {
    // Two states both named "s", crafted directly since
    // `write_operator_backend_serialization_proxy` itself refuses to
    // produce this.
    let mut bytes = write_operator_backend_serialization_proxy(&[(
        "s".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    bytes[4..6].copy_from_slice(&2u16.to_be_bytes()); // state count = 2
    let insert_at = bytes.len() - 2; // just before the broadcast count
    bytes.splice(insert_at..insert_at, [0x00, 0x01, b's', 0x00]); // a second "s"
    let error = read_operator_backend_serialization_proxy(&bytes).unwrap_err();
    assert!(error.to_string().contains("duplicate"), "{error}");
}

#[test]
fn more_than_65535_states_is_rejected() {
    let states: Vec<_> = (0..70_000)
        .map(|i| {
            (
                i.to_string(),
                OperatorStateDistributionMode::SplitDistribute,
            )
        })
        .collect();
    let error = write_operator_backend_serialization_proxy(&states).unwrap_err();
    assert!(
        error.to_string().contains("operator state count"),
        "{error}"
    );
}

#[test]
fn a_name_longer_than_65535_bytes_is_rejected() {
    let long_name = "x".repeat(70_000);
    let error = write_operator_backend_serialization_proxy(&[(
        long_name,
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap_err();
    assert!(error.to_string().contains("string length"), "{error}");
}

fn distinct_names(count: usize) -> Vec<(String, OperatorStateDistributionMode)> {
    (0..count)
        .map(|i| {
            (
                i.to_string(),
                OperatorStateDistributionMode::SplitDistribute,
            )
        })
        .collect()
}

#[test]
fn exactly_65535_states_is_accepted_but_65536_is_rejected() {
    let bytes = write_operator_backend_serialization_proxy(&distinct_names(65535)).unwrap();
    assert_eq!(
        read_operator_backend_serialization_proxy(&bytes)
            .unwrap()
            .len(),
        65535
    );

    let error = write_operator_backend_serialization_proxy(&distinct_names(65536)).unwrap_err();
    assert!(
        error.to_string().contains("operator state count"),
        "{error}"
    );
}

#[test]
fn an_exactly_65535_byte_name_is_accepted_but_65536_is_rejected() {
    let name_65535 = "x".repeat(65535);
    let bytes = write_operator_backend_serialization_proxy(&[(
        name_65535.clone(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    assert_eq!(
        read_operator_backend_serialization_proxy(&bytes).unwrap(),
        vec![(name_65535, OperatorStateDistributionMode::SplitDistribute)]
    );

    let name_65536 = "x".repeat(65536);
    let error = write_operator_backend_serialization_proxy(&[(
        name_65536,
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap_err();
    assert!(error.to_string().contains("string length"), "{error}");
}

/// The name's length is measured in bytes, not characters: "é" is one
/// character but two UTF-8 bytes, so measuring by `chars().count()` instead
/// of `len()` would write the wrong length prefix.
#[test]
fn a_multibyte_names_length_is_measured_in_bytes() {
    let states = vec![(
        "é".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )];
    let bytes = write_operator_backend_serialization_proxy(&states).unwrap();
    // version(4) + compression(1) + state count(2) = 7, then the name
    // length prefix.
    assert_eq!(&bytes[7..9], &2u16.to_be_bytes(), "\"é\" is 2 UTF-8 bytes");
    assert_eq!(
        read_operator_backend_serialization_proxy(&bytes).unwrap(),
        states
    );
}

#[test]
fn trailing_bytes_are_rejected() {
    let mut bytes = write_operator_backend_serialization_proxy(&[]).unwrap();
    bytes.push(0);
    let error = read_operator_backend_serialization_proxy(&bytes).unwrap_err();
    assert!(error.to_string().contains("trailing"), "{error}");
}

#[test]
fn a_truncated_proxy_is_rejected() {
    let bytes = write_operator_backend_serialization_proxy(&[(
        "state".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    for end in 0..bytes.len() {
        assert!(
            read_operator_backend_serialization_proxy(&bytes[..end]).is_err(),
            "truncated at {end} should be rejected"
        );
    }
}

#[test]
fn a_non_utf8_name_is_rejected() {
    let mut bytes = write_operator_backend_serialization_proxy(&[(
        "s".to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    // Byte layout: 4 (version) + 1 (compression) + 2 (state count) + 2 (name
    // length) + 1 (the name byte) + 1 (mode) + 2 (broadcast count).
    let name_byte_index = 4 + 1 + 2 + 2;
    bytes[name_byte_index] = 0xff;
    let error = read_operator_backend_serialization_proxy(&bytes).unwrap_err();
    assert!(error.to_string().contains("UTF-8"), "{error}");
}
