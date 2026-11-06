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

//! Flink `OperatorBackendSerializationProxy`: the metadata written inside an
//! operator state stream, ahead of the partition data itself, naming each
//! registered state and how it is distributed on restore.
//!
//! This is a new Koral version 1 format, not a byte-compatible port of
//! Flink's version 6: there are no Java `TypeSerializerSnapshot`s (a Koral
//! decision, see docs/flink-port.md), so each state is just its name and
//! `OperatorStateDistributionMode`. Compression and broadcast state are
//! deferred; their slots are always written empty (`false`/`0`), and reading
//! anything else is an error, matching the "write the empty forms, reject
//! anything else on read" rule for every deferred feature in this scope.
//! Only `SplitDistribute` is ever written for a state's mode, and reading
//! any other mode is likewise rejected. A duplicate state name is rejected
//! on both write and read, matching Flink's registry, which cannot hold two
//! states under the same name.
//!
//! The header is self-describing (every field's length is implied by the
//! fields read before it), so [`read_operator_backend_serialization_proxy_header`]
//! reads it straight off a stream and stops exactly where the header ends,
//! with the state partition bytes immediately following in the same stream,
//! as Flink writes them. [`read_operator_backend_serialization_proxy`] is the
//! same parse over an owned byte buffer, for the case (every test here, and
//! any future standalone use) where the header is the whole buffer; it adds
//! the one check that only makes sense with a bounded buffer, that no bytes
//! are left over.

use crate::state::storage::OperatorStateDistributionMode;
use std::io;

/// Koral's `OperatorBackendSerializationProxy` version 1.
pub const OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION: u32 = 1;

/// Writes the proxy: version, the always-empty compression flag, every
/// registered operator state's name and mode in the given order, and the
/// always-empty broadcast state count.
pub fn write_operator_backend_serialization_proxy(
    operator_states: &[(String, OperatorStateDistributionMode)],
) -> io::Result<Vec<u8>> {
    let mut seen = std::collections::HashSet::with_capacity(operator_states.len());
    for (name, _) in operator_states {
        if !seen.insert(name.as_str()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("duplicate operator state name {name:?}"),
            ));
        }
    }
    let mut out = Vec::new();
    out.extend_from_slice(&OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION.to_be_bytes());
    out.push(0); // using_compression: always false.
    push_u16_len(&mut out, operator_states.len(), "operator state count")?;
    for (name, mode) in operator_states {
        push_string(&mut out, name)?;
        out.push(*mode as u8);
    }
    push_u16_len(&mut out, 0, "broadcast state count")?; // always empty.
    Ok(out)
}

/// Reads the proxy header straight off a stream, stopping exactly where the
/// header ends. The state partition bytes, if any, immediately follow in the
/// same stream and are left untouched.
pub fn read_operator_backend_serialization_proxy_header<R: io::Read>(
    input: &mut R,
) -> io::Result<Vec<(String, OperatorStateDistributionMode)>> {
    let version = read_u32(input, "version")?;
    if version != OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "unsupported operator backend serialization proxy version {version}, expected {OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION}"
            ),
        ));
    }
    let using_compression = read_u8(input, "using_compression")?;
    if using_compression != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "compressed operator state is not supported",
        ));
    }
    let operator_state_count = read_u16_len(input, "operator state count")?;
    let mut operator_states = Vec::with_capacity(operator_state_count);
    let mut seen_names = std::collections::HashSet::with_capacity(operator_state_count);
    for _ in 0..operator_state_count {
        let name = read_string(input, "operator state name")?;
        if !seen_names.insert(name.clone()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("duplicate operator state name {name:?}"),
            ));
        }
        let mode_byte = read_u8(input, "operator state mode")?;
        let mode = match mode_byte {
            0 => OperatorStateDistributionMode::SplitDistribute,
            1 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "union operator state is not supported",
                ));
            }
            2 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "broadcast operator state is not supported",
                ));
            }
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown operator state distribution mode {other}"),
                ));
            }
        };
        operator_states.push((name, mode));
    }
    let broadcast_state_count = read_u16_len(input, "broadcast state count")?;
    if broadcast_state_count != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "broadcast operator state is not supported",
        ));
    }
    Ok(operator_states)
}

/// Reads the proxy back into its registered operator states, in the order
/// they were written. The given bytes must be exactly one header, with
/// nothing before or after it; see
/// [`read_operator_backend_serialization_proxy_header`] for a header
/// immediately followed by state partition bytes in the same stream.
pub fn read_operator_backend_serialization_proxy(
    bytes: &[u8],
) -> io::Result<Vec<(String, OperatorStateDistributionMode)>> {
    let mut input = bytes;
    let operator_states = read_operator_backend_serialization_proxy_header(&mut input)?;
    if !input.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing bytes after the operator backend serialization proxy",
        ));
    }
    Ok(operator_states)
}

fn push_u16_len(out: &mut Vec<u8>, value: usize, field: &str) -> io::Result<()> {
    let value = u16::try_from(value).map_err(|_| {
        io::Error::other(format!(
            "operator backend serialization proxy {field} exceeds the u16 length field"
        ))
    })?;
    out.extend_from_slice(&value.to_be_bytes());
    Ok(())
}

fn push_string(out: &mut Vec<u8>, value: &str) -> io::Result<()> {
    push_u16_len(out, value.len(), "string length")?;
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn read_u32<R: io::Read>(input: &mut R, field: &str) -> io::Result<u32> {
    let mut head = [0u8; 4];
    input.read_exact(&mut head).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field}"),
        )
    })?;
    Ok(u32::from_be_bytes(head))
}

fn read_u8<R: io::Read>(input: &mut R, field: &str) -> io::Result<u8> {
    let mut head = [0u8; 1];
    input.read_exact(&mut head).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field}"),
        )
    })?;
    Ok(head[0])
}

fn read_u16_len<R: io::Read>(input: &mut R, field: &str) -> io::Result<usize> {
    let mut head = [0u8; 2];
    input.read_exact(&mut head).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("not enough bytes for the {field}"),
        )
    })?;
    Ok(u16::from_be_bytes(head) as usize)
}

fn read_string<R: io::Read>(input: &mut R, field: &str) -> io::Result<String> {
    let length = read_u16_len(input, &format!("{field} length"))?;
    let mut bytes = vec![0u8; length];
    input.read_exact(&mut bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("{field} is shorter than its length field"),
        )
    })?;
    String::from_utf8(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, format!("{field} is not UTF-8")))
}
