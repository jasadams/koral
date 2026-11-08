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
// Modified for Koral from flink-file-sink-common .../bucketassigners/SimpleVersionedStringSerializer.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `SimpleVersionedStringSerializer`.

use crate::charset::Charset;
use koral_connector_api::io::SimpleVersionedSerializer;
use std::io;

/// Flink `SimpleVersionedStringSerializer`: a string as a little-endian length and its UTF-8
/// bytes, version 1.
#[derive(Clone, Copy, Debug, Default)]
pub struct SimpleVersionedStringSerializer;

/// `SimpleVersionedStringSerializer.INSTANCE`.
pub const INSTANCE: SimpleVersionedStringSerializer = SimpleVersionedStringSerializer;

impl SimpleVersionedSerializer<String> for SimpleVersionedStringSerializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, value: &String) -> io::Result<Vec<u8>> {
        let bytes = value.as_bytes();
        // `Integer.BYTES + serialized.length` and `putInt(length)`: a string beyond the range of
        // an `int` fails in Java with a `NegativeArraySizeException` or an overflow.
        let length = i32::try_from(bytes.len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "java.lang.NegativeArraySizeException",
            )
        })?;
        let mut out = Vec::with_capacity(4 + bytes.len());
        out.extend_from_slice(&length.to_le_bytes());
        out.extend_from_slice(bytes);
        Ok(out)
    }

    fn deserialize(&self, version: i32, serialized: &[u8]) -> io::Result<String> {
        match version {
            1 => deserialize_v1(serialized),
            _ => Err(io::Error::other(format!(
                "Unrecognized version or corrupt state: {version}"
            ))),
        }
    }
}

/// `deserializeV1`: Java throws unchecked exceptions for a truncated or negative length; the
/// errors here are `InvalidData` carrying the text of the Java exception.
fn deserialize_v1(serialized: &[u8]) -> io::Result<String> {
    let Some(header) = serialized.first_chunk::<4>() else {
        return Err(invalid("java.nio.BufferUnderflowException"));
    };
    let length = i32::from_le_bytes(*header);
    if length < 0 {
        return Err(invalid(&format!(
            "java.lang.NegativeArraySizeException: {length}"
        )));
    }
    let end = 4 + length as usize;
    let Some(bytes) = serialized.get(4..end) else {
        return Err(invalid("java.nio.BufferUnderflowException"));
    };
    let mut text = String::new();
    Charset::Utf8.decode(bytes, true, &mut text);
    Ok(text)
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
