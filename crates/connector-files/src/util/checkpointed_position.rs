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
// Modified for Koral from flink-connector-files util/CheckpointedPosition.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use std::fmt;

/// The offset marking a position without a byte offset.
pub const NO_OFFSET: i64 = -1;

/// Flink `CheckpointedPosition`: a position in a split, an offset into the file plus a
/// number of records to skip after that offset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CheckpointedPosition {
    offset: i64,
    records_after_offset: i64,
}

impl CheckpointedPosition {
    /// `NO_OFFSET`.
    pub const NO_OFFSET: i64 = NO_OFFSET;

    /// Creates a position.
    ///
    /// # Panics
    ///
    /// Panics when `offset` is below `NO_OFFSET` or `records_after_offset` is negative,
    /// like Java's `IllegalArgumentException`.
    pub fn new(offset: i64, records_after_offset: i64) -> Self {
        assert!(offset >= -1, "offset must be >= 0 or NO_OFFSET");
        assert!(records_after_offset >= 0, "recordsAfterOffset must be >= 0");
        Self {
            offset,
            records_after_offset,
        }
    }

    /// `getOffset`.
    pub fn get_offset(&self) -> i64 {
        self.offset
    }

    /// `getRecordsAfterOffset`.
    pub fn get_records_after_offset(&self) -> i64 {
        self.records_after_offset
    }
}

impl fmt::Display for CheckpointedPosition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.offset == NO_OFFSET {
            write!(
                formatter,
                "CheckpointedPosition: offset=NO_OFFSET, recordsToSkip={}",
                self.records_after_offset
            )
        } else {
            write!(
                formatter,
                "CheckpointedPosition: offset={}, recordsToSkip={}",
                self.offset, self.records_after_offset
            )
        }
    }
}
