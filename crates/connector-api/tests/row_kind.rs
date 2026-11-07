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
// Modified for Koral from flink-core types/RowKind.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d. No RowKindTest exists at that revision.

use koral_connector_api::{RowKind, UnsupportedRowKindByte};

const ALL: [(RowKind, &str, i8, &str); 4] = [
    (RowKind::Insert, "+I", 0, "INSERT"),
    (RowKind::UpdateBefore, "-U", 1, "UPDATE_BEFORE"),
    (RowKind::UpdateAfter, "+U", 2, "UPDATE_AFTER"),
    (RowKind::Delete, "-D", 3, "DELETE"),
];

#[test]
fn short_strings_bytes_and_names_match_flink() {
    for (kind, short, byte, name) in ALL {
        assert_eq!(kind.short_string(), short);
        assert_eq!(kind.to_byte_value(), byte);
        assert_eq!(kind.to_string(), name);
        assert_eq!(RowKind::from_byte_value(byte), Ok(kind));
    }
}

#[test]
fn every_other_byte_is_rejected_with_flinks_text() {
    for value in i8::MIN..=i8::MAX {
        let result = RowKind::from_byte_value(value);
        if (0..=3).contains(&value) {
            assert_eq!(result.unwrap().to_byte_value(), value);
        } else {
            let error = result.unwrap_err();
            assert_eq!(error, UnsupportedRowKindByte(value));
            assert_eq!(
                error.to_string(),
                format!("Unsupported byte value '{value}' for row kind.")
            );
        }
    }
}

#[test]
fn the_ordering_is_the_declaration_order() {
    let mut kinds = [
        RowKind::Delete,
        RowKind::UpdateAfter,
        RowKind::Insert,
        RowKind::UpdateBefore,
    ];
    kinds.sort();
    assert_eq!(
        kinds,
        [
            RowKind::Insert,
            RowKind::UpdateBefore,
            RowKind::UpdateAfter,
            RowKind::Delete
        ]
    );
}
