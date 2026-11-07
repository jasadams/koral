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
// Modified for Koral from flink-core util/AbstractIDTest.java and
// runtime/jobgraph/JobVertexID.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Skipped upstream case: testOldAbstractIDDeserialization restores a Java
// serialization stream; Rust has no Java serialization and the port never
// serializes ids with a Java codec.

use koral_runtime::jobgraph::{AbstractId, ExecutionState, JobVertexId};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

fn hash_of(value: &AbstractId) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

#[test]
fn abstract_id_round_trips_through_copy_bytes_and_parts() {
    let original = AbstractId::new_random();
    let copy = AbstractId::from_bytes(original.bytes());
    let parts = AbstractId::from_parts(original.lower_part(), original.upper_part());
    assert_eq!(copy, original);
    assert_eq!(parts, original);
    assert_eq!(
        AbstractId::from_hex_string(&original.to_hex_string()).unwrap(),
        original
    );
    // Upstream testSerialization: a copy shares equality and hash.
    assert_eq!(hash_of(&copy), hash_of(&original));
}

#[test]
fn abstract_id_pins_the_upstream_byte_and_hex_layout() {
    let id = AbstractId::from_parts(42, 1337);
    assert_eq!(
        id.bytes(),
        [0, 0, 0, 0, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 5, 57]
    );
    assert_eq!(id.to_hex_string(), "000000000000002a0000000000000539");
    assert_eq!(id.lower_part(), 42);
    assert_eq!(id.upper_part(), 1337);
}

#[test]
fn abstract_id_compares_upper_then_lower_with_signed_parts() {
    let id1 = AbstractId::from_parts(0, 0);
    let id2 = AbstractId::from_parts(1, 0);
    let id3 = AbstractId::from_parts(0, 1);
    let id4 = AbstractId::from_parts((-1i64) as u64, 0);
    let id5 = AbstractId::from_parts(0, (-1i64) as u64);
    let id6 = AbstractId::from_parts((-1i64) as u64, (-1i64) as u64);
    let id7 = AbstractId::from_parts(i64::MAX as u64, i64::MAX as u64);
    let id8 = AbstractId::from_parts(i64::MIN as u64, i64::MIN as u64);
    let id9 = AbstractId::from_parts(i64::MAX as u64, i64::MIN as u64);
    let id10 = AbstractId::from_parts(i64::MIN as u64, i64::MAX as u64);

    let less = [
        (id1, id2),
        (id1, id3),
        (id1, id7),
        (id9, id10),
        (id8, id9),
        (id8, id10),
    ];
    for (left, right) in less {
        assert!(left < right, "{left} < {right}");
        assert!(right > left);
    }
    let greater = [
        (id1, id4),
        (id1, id5),
        (id1, id6),
        (id2, id5),
        (id3, id5),
        (id2, id6),
        (id3, id6),
        (id1, id8),
        (id7, id8),
        (id7, id9),
        (id7, id10),
    ];
    for (left, right) in greater {
        assert!(left > right, "{left} > {right}");
        assert!(right < left);
    }
}

#[test]
fn job_vertex_id_hex_round_trips() {
    let original = JobVertexId::from_parts(42, 1337);
    assert_eq!(original.to_hex_string(), "000000000000002a0000000000000539");
    assert_eq!(original.inner(), AbstractId::from_parts(42, 1337));
    assert_eq!(
        JobVertexId::from_hex_string(&original.to_hex_string()).unwrap(),
        original
    );
    assert_eq!(JobVertexId::from_bytes(original.bytes()), original);
    assert!(JobVertexId::from_hex_string("not-hex").is_err());
}

#[test]
fn execution_state_terminal_states_match_upstream() {
    assert!(!ExecutionState::Created.is_terminal());
    assert!(!ExecutionState::Running.is_terminal());
    assert!(ExecutionState::Finished.is_terminal());
    assert!(ExecutionState::Canceled.is_terminal());
    assert!(ExecutionState::Failed.is_terminal());
}

/// `AbstractID.toHexString` writes the lower part into the first eight bytes and the
/// upper part into the last eight, so an `OperatorId` prints its lower part first and
/// agrees with the `AbstractId` built from the same two parts.
#[test]
fn an_operator_id_prints_its_lower_part_first_like_an_abstract_id() {
    use koral_runtime::jobgraph::OperatorId;
    let id = OperatorId::from_parts(1, 2);
    assert_eq!(id.to_string(), "00000000000000010000000000000002");
    let negative = OperatorId::from_parts(-1, 0);
    assert_eq!(negative.to_string(), "ffffffffffffffff0000000000000000");
    let abstract_id = AbstractId::from_parts(1, 2);
    assert_eq!(abstract_id.to_string(), id.to_string());
}

/// `JobId` prints like `AbstractID.toHexString` too: lower part first.
#[test]
fn a_job_id_prints_its_lower_part_first_like_an_abstract_id() {
    use koral_runtime::coordination::JobId;
    let id = JobId::new((2u128 << 64) | 1);
    assert_eq!(id.to_string(), "00000000000000010000000000000002");
    assert_eq!(id.to_string(), AbstractId::from_parts(1, 2).to_string());
}
