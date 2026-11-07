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
// Modified for Koral from flink-connector-files util/RecordAndPosition.java,
// util/MutableRecordAndPosition.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

use super::checkpointed_position::NO_OFFSET as CHECKPOINTED_NO_OFFSET;
use std::fmt;

/// Flink `RecordAndPosition`: a record with the position to restore from after it.
///
/// Java returns one reused mutable instance from every `next()`. Here a record is
/// moved to the caller, so each call yields an owned value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordAndPosition<E> {
    record: E,
    offset: i64,
    record_skip_count: i64,
}

impl<E> RecordAndPosition<E> {
    /// `NO_OFFSET`.
    pub const NO_OFFSET: i64 = CHECKPOINTED_NO_OFFSET;

    /// Creates a record with its position.
    pub fn new(record: E, offset: i64, record_skip_count: i64) -> Self {
        Self {
            record,
            offset,
            record_skip_count,
        }
    }

    /// `getRecord`.
    pub fn get_record(&self) -> &E {
        &self.record
    }

    /// The record, consuming the value.
    pub fn into_record(self) -> E {
        self.record
    }

    /// `getOffset`.
    pub fn get_offset(&self) -> i64 {
        self.offset
    }

    /// `getRecordSkipCount`.
    pub fn get_record_skip_count(&self) -> i64 {
        self.record_skip_count
    }

    /// The record with the same position, mapped. Used where Java overwrites the
    /// `record` field of a reused instance.
    pub fn map<O>(self, mapper: impl FnOnce(E) -> O) -> RecordAndPosition<O> {
        RecordAndPosition {
            record: mapper(self.record),
            offset: self.offset,
            record_skip_count: self.record_skip_count,
        }
    }
}

impl<E: fmt::Display> fmt::Display for RecordAndPosition<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} @ {} + {}",
            self.record, self.offset, self.record_skip_count
        )
    }
}

/// Flink `MutableRecordAndPosition`: a position tracker whose record is replaced for
/// every element.
#[derive(Clone, Debug)]
pub struct MutableRecordAndPosition<E> {
    record: Option<E>,
    offset: i64,
    record_skip_count: i64,
}

impl<E> Default for MutableRecordAndPosition<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E> MutableRecordAndPosition<E> {
    /// An empty tracker at offset zero.
    pub fn new() -> Self {
        Self {
            record: None,
            offset: 0,
            record_skip_count: 0,
        }
    }

    /// `set`.
    pub fn set(&mut self, record: Option<E>, offset: i64, record_skip_count: i64) {
        self.record = record;
        self.offset = offset;
        self.record_skip_count = record_skip_count;
    }

    /// `setPosition`.
    pub fn set_position(&mut self, offset: i64, record_skip_count: i64) {
        self.offset = offset;
        self.record_skip_count = record_skip_count;
    }

    /// `setNext`: the next record, one more record skipped.
    pub fn set_next(&mut self, record: E) {
        self.record = Some(record);
        self.record_skip_count += 1;
    }

    /// `getOffset`.
    pub fn get_offset(&self) -> i64 {
        self.offset
    }

    /// `getRecordSkipCount`.
    pub fn get_record_skip_count(&self) -> i64 {
        self.record_skip_count
    }

    /// `getRecord`.
    pub fn get_record(&self) -> Option<&E> {
        self.record.as_ref()
    }

    /// Moves the current record out together with its position; `None` when no record
    /// has been set. Java hands out the mutable instance itself.
    pub fn take(&mut self) -> Option<RecordAndPosition<E>> {
        let record = self.record.take()?;
        Some(RecordAndPosition::new(
            record,
            self.offset,
            self.record_skip_count,
        ))
    }
}
