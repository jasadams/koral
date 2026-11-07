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
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `types.RowKind`: the kind of a change a row carries in a changelog.

use std::fmt;

/// Flink `RowKind`. The derived ordering is the declaration order, which is the
/// ordinal order Java's `EnumSet` iterates in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RowKind {
    Insert,
    UpdateBefore,
    UpdateAfter,
    Delete,
}

/// The byte value that names no row kind. Flink throws
/// `UnsupportedOperationException`; the byte comes from serialized data, which is
/// untrusted, so it is returned instead of panicking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnsupportedRowKindByte(pub i8);

impl fmt::Display for UnsupportedRowKindByte {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "Unsupported byte value '{}' for row kind.",
            self.0
        )
    }
}

impl std::error::Error for UnsupportedRowKindByte {}

impl RowKind {
    /// Flink `shortString`.
    pub const fn short_string(self) -> &'static str {
        match self {
            Self::Insert => "+I",
            Self::UpdateBefore => "-U",
            Self::UpdateAfter => "+U",
            Self::Delete => "-D",
        }
    }

    /// Flink `toByteValue`.
    pub const fn to_byte_value(self) -> i8 {
        match self {
            Self::Insert => 0,
            Self::UpdateBefore => 1,
            Self::UpdateAfter => 2,
            Self::Delete => 3,
        }
    }

    /// Flink `fromByteValue`.
    pub const fn from_byte_value(value: i8) -> Result<Self, UnsupportedRowKindByte> {
        match value {
            0 => Ok(Self::Insert),
            1 => Ok(Self::UpdateBefore),
            2 => Ok(Self::UpdateAfter),
            3 => Ok(Self::Delete),
            other => Err(UnsupportedRowKindByte(other)),
        }
    }
}

impl fmt::Display for RowKind {
    /// The Java enum constant name, which is Flink's `toString`.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Insert => "INSERT",
            Self::UpdateBefore => "UPDATE_BEFORE",
            Self::UpdateAfter => "UPDATE_AFTER",
            Self::Delete => "DELETE",
        })
    }
}
