// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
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
// Modified for Koral: ported from flink-core
// core/io/SimpleVersionedSerializationTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d, replacing the DataInputView /
// DataOutputView buffers with byte slices.

//! Flink's `SimpleVersionedSerializationTest`.

use koral_connector_api::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use std::io;

const VERSION: i32 = i32::MAX / 2;

struct TestStringSerializer;

impl SimpleVersionedSerializer<String> for TestStringSerializer {
    fn version(&self) -> i32 {
        VERSION
    }

    fn serialize(&self, value: &String) -> io::Result<Vec<u8>> {
        Ok(value.as_bytes().to_vec())
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<String> {
        assert_eq!(version, VERSION);
        Ok(String::from_utf8(bytes.to_vec()).expect("the test datum is UTF-8"))
    }
}

#[test]
fn test_serialization_round_trip() {
    let serializer = TestStringSerializer;
    let test_string = "dugfakgs".to_owned();

    let bytes =
        SimpleVersionedSerialization::write_version_and_serialize(&serializer, &test_string)
            .expect("serialize");

    let deserialized =
        SimpleVersionedSerialization::read_version_and_deserialize(&serializer, &bytes)
            .expect("deserialize");
    assert_eq!(deserialized, test_string);
}

#[test]
fn test_serialize_empty() {
    struct EmptySerializer;

    impl SimpleVersionedSerializer<String> for EmptySerializer {
        fn version(&self) -> i32 {
            42
        }

        fn serialize(&self, _value: &String) -> io::Result<Vec<u8>> {
            Ok(Vec::new())
        }

        fn deserialize(&self, version: i32, serialized: &[u8]) -> io::Result<String> {
            assert_eq!(version, 42);
            assert!(serialized.is_empty());
            Ok("beeeep!".to_owned())
        }
    }

    let bytes = SimpleVersionedSerialization::write_version_and_serialize(
        &EmptySerializer,
        &"abc".to_owned(),
    )
    .expect("serialize");

    assert_eq!(bytes.len(), 8);
    let deserialized =
        SimpleVersionedSerialization::read_version_and_deserialize(&EmptySerializer, &bytes)
            .expect("deserialize");
    assert_eq!(deserialized, "beeeep!");
}

#[test]
fn test_list_serialization_round_trip() {
    let serializer = TestStringSerializer;
    let data = vec!["beeep!".to_owned(), "beep!!!".to_owned()];

    let bytes = SimpleVersionedSerialization::write_version_and_serialize_list(&serializer, &data)
        .expect("serialize");

    let deserialized =
        SimpleVersionedSerialization::read_version_and_deserialize_list(&serializer, &bytes)
            .expect("deserialize");
    assert_eq!(deserialized, data);
}

#[test]
#[should_panic(expected = "byte array below minimum length")]
fn test_underflow() {
    let _ = SimpleVersionedSerialization::read_version_and_deserialize(
        &TestStringSerializer,
        &[0u8; 7],
    );
}
