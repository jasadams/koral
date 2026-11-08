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
// Modified for Koral from flink-core core/io/{InputStatus,
// SimpleVersionedSerializer,SimpleVersionedSerialization}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `flink-core` `core.io`: versioned serialization and input status.

use std::io;

/// The status of a call to a source reader's `poll_next`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputStatus {
    /// More data is available and the input can be polled immediately again.
    MoreAvailable,
    /// No data is currently available.
    NothingAvailable,
    /// The bounded input has ended.
    EndOfInput,
}

/// Flink `SimpleVersionedSerializer`: a serializer with a schema version.
pub trait SimpleVersionedSerializer<E> {
    /// Flink `getVersion`.
    fn version(&self) -> i32;

    /// Flink `serialize`.
    fn serialize(&self, value: &E) -> io::Result<Vec<u8>>;

    /// Flink `deserialize`.
    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<E>;
}

/// Flink `SimpleVersionedSerialization`.
///
/// Flink writes into and reads from its `DataOutputView` / `DataInputView`
/// streams and also has byte-array forms for single data. Rust has no stream
/// types at this boundary, so the byte-array forms are the whole API; the encoded
/// layout is identical (big-endian version, big-endian length, then the datum
/// bytes).
///
/// Flink's `writeVersionAndSerializeList` serializes each datum twice and writes
/// the second result with the first call's length. This port serializes once; the
/// bytes are identical for every deterministic serializer, which is the contract
/// connectors must satisfy.
pub struct SimpleVersionedSerialization;

impl SimpleVersionedSerialization {
    /// Serializes the version and datum into a new byte array.
    pub fn write_version_and_serialize<E>(
        serializer: &dyn SimpleVersionedSerializer<E>,
        datum: &E,
    ) -> io::Result<Vec<u8>> {
        let data = serializer.serialize(datum)?;
        let length = i32::try_from(data.len())
            .map_err(|_| io::Error::other("serialized datum exceeds the i32 length field"))?;
        let mut out = Vec::with_capacity(data.len() + 8);
        out.extend_from_slice(&serializer.version().to_be_bytes());
        out.extend_from_slice(&length.to_be_bytes());
        out.extend_from_slice(&data);
        Ok(out)
    }

    /// `writeVersionAndSerialize(serializer, datum, out)`: appends the version, the length and the
    /// serialized datum to `out`.
    pub fn write_version_and_serialize_to<E>(
        serializer: &dyn SimpleVersionedSerializer<E>,
        datum: &E,
        out: &mut crate::data::DataOutputSerializer,
    ) -> io::Result<()> {
        out.write(&Self::write_version_and_serialize(serializer, datum)?);
        Ok(())
    }

    /// `readVersionAndDeSerialize(serializer, in)`: reads the version, the length and the datum
    /// from the current position of `input`.
    pub fn read_version_and_deserialize_from<E>(
        serializer: &dyn SimpleVersionedSerializer<E>,
        input: &mut crate::data::DataInputDeserializer<'_>,
    ) -> io::Result<E> {
        let version = input.read_int()?;
        let length = input.read_int()?;
        let length = usize::try_from(length)
            .map_err(|_| io::Error::other("corrupt data, negative length field"))?;
        let data = input.read_fully(length)?;
        serializer.deserialize(version, &data)
    }

    /// Serializes the version and a list of data into a new byte array.
    pub fn write_version_and_serialize_list<E>(
        serializer: &dyn SimpleVersionedSerializer<E>,
        data: &[E],
    ) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        out.extend_from_slice(&serializer.version().to_be_bytes());
        let count = i32::try_from(data.len())
            .map_err(|_| io::Error::other("list exceeds the i32 length field"))?;
        out.extend_from_slice(&count.to_be_bytes());
        for datum in data {
            let serialized = serializer.serialize(datum)?;
            let length = i32::try_from(serialized.len())
                .map_err(|_| io::Error::other("serialized datum exceeds the i32 length field"))?;
            out.extend_from_slice(&length.to_be_bytes());
            out.extend_from_slice(&serialized);
        }
        Ok(out)
    }

    /// Deserializes the version and datum from a byte array.
    pub fn read_version_and_deserialize<E>(
        serializer: &dyn SimpleVersionedSerializer<E>,
        bytes: &[u8],
    ) -> io::Result<E> {
        assert!(
            bytes.len() >= 8,
            "byte array below minimum length (8 bytes)"
        );
        let version = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        let length = i32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        let data_only = &bytes[8..];
        let length = usize::try_from(length)
            .map_err(|_| io::Error::other("corrupt data, negative length field"))?;
        if length != data_only.len() {
            return Err(io::Error::other(format!(
                "corrupt data, conflicting lengths. Length fields: {length}, data: {}",
                data_only.len()
            )));
        }
        serializer.deserialize(version, data_only)
    }

    /// Deserializes the version and a list of data from a byte array.
    pub fn read_version_and_deserialize_list<E>(
        serializer: &dyn SimpleVersionedSerializer<E>,
        bytes: &[u8],
    ) -> io::Result<Vec<E>> {
        let mut input = bytes;
        let version = read_i32(&mut input)?;
        let data_size = read_i32(&mut input)?;
        let count = usize::try_from(data_size)
            .map_err(|_| io::Error::other("corrupt data, negative list length"))?;
        let mut data = Vec::new();
        for _ in 0..count {
            let datum_size = read_i32(&mut input)?;
            let datum_size = usize::try_from(datum_size)
                .map_err(|_| io::Error::other("corrupt data, negative datum length"))?;
            if input.len() < datum_size {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "corrupt data, datum is shorter than its length field",
                ));
            }
            let (datum, rest) = input.split_at(datum_size);
            data.push(serializer.deserialize(version, datum)?);
            input = rest;
        }
        Ok(data)
    }
}

fn read_i32(input: &mut &[u8]) -> io::Result<i32> {
    if input.len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "not enough bytes for an i32",
        ));
    }
    let (head, rest) = input.split_at(4);
    *input = rest;
    Ok(i32::from_be_bytes([head[0], head[1], head[2], head[3]]))
}
