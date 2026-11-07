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
// Modified for Koral from flink-table-common table/connector/ChangelogMode.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `ChangelogMode`: the kinds of change a source produces or a sink accepts. It
//! is a declaration only; row batches are unchanged.

use koral_connector_api::RowKind;
use std::collections::BTreeSet;
use std::fmt;

/// Flink `ChangelogMode`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ChangelogMode {
    kinds: BTreeSet<RowKind>,
    key_only_deletes: bool,
}

impl ChangelogMode {
    fn of(kinds: &[RowKind], key_only_deletes: bool) -> Self {
        Self {
            kinds: kinds.iter().copied().collect(),
            key_only_deletes,
        }
    }

    /// Flink `insertOnly`.
    pub fn insert_only() -> Self {
        Self::of(&[RowKind::Insert], false)
    }

    /// Flink `upsert()`: key-only deletes.
    pub fn upsert() -> Self {
        Self::upsert_with_key_only_deletes(true)
    }

    /// Flink `upsert(boolean keyOnlyDeletes)`.
    pub fn upsert_with_key_only_deletes(key_only_deletes: bool) -> Self {
        Self::of(
            &[RowKind::Insert, RowKind::UpdateAfter, RowKind::Delete],
            key_only_deletes,
        )
    }

    /// Flink `all`.
    pub fn all() -> Self {
        Self::of(
            &[
                RowKind::Insert,
                RowKind::UpdateBefore,
                RowKind::UpdateAfter,
                RowKind::Delete,
            ],
            false,
        )
    }

    /// Flink `newBuilder`.
    pub fn new_builder() -> ChangelogModeBuilder {
        ChangelogModeBuilder::default()
    }

    /// Flink `getContainedKinds`, in ordinal order.
    pub fn contained_kinds(&self) -> &BTreeSet<RowKind> {
        &self.kinds
    }

    /// Flink `contains`.
    pub fn contains(&self, kind: RowKind) -> bool {
        self.kinds.contains(&kind)
    }

    /// Flink `containsOnly`.
    pub fn contains_only(&self, kind: RowKind) -> bool {
        self.kinds.len() == 1 && self.kinds.contains(&kind)
    }

    /// Flink `keyOnlyDeletes`.
    pub fn key_only_deletes(&self) -> bool {
        self.key_only_deletes
    }
}

impl fmt::Display for ChangelogMode {
    /// Flink `toString`: the kinds in ordinal order, with `~DELETE` for key-only deletes.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[")?;
        for (index, kind) in self.kinds.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            if self.key_only_deletes && *kind == RowKind::Delete {
                formatter.write_str("~DELETE")?;
            } else {
                write!(formatter, "{kind}")?;
            }
        }
        formatter.write_str("]")
    }
}

/// Flink `ChangelogMode.Builder`.
#[derive(Clone, Debug, Default)]
pub struct ChangelogModeBuilder {
    kinds: BTreeSet<RowKind>,
    key_only_deletes: bool,
}

impl ChangelogModeBuilder {
    /// Flink `addContainedKind`.
    pub fn add_contained_kind(mut self, kind: RowKind) -> Self {
        self.kinds.insert(kind);
        self
    }

    /// Flink `keyOnlyDeletes`.
    pub fn key_only_deletes(mut self, flag: bool) -> Self {
        self.key_only_deletes = flag;
        self
    }

    /// Flink `build`; an empty mode is an uncaught `IllegalArgumentException`, so it
    /// panics.
    pub fn build(self) -> ChangelogMode {
        assert!(
            !self.kinds.is_empty(),
            "At least one kind of row should be contained in a changelog."
        );
        ChangelogMode {
            kinds: self.kinds,
            key_only_deletes: self.key_only_deletes,
        }
    }
}
