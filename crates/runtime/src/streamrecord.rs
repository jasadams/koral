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
// Modified for Koral from flink-runtime
// streaming/runtime/streamrecord/StreamRecord.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamRecord`: one value in a data stream with an optional
//! timestamp.

use koral_connector_api::eventtime::NO_TIMESTAMP;

/// One value in a data stream, with an optional event-time timestamp.
///
/// Flink carries the "timestamp set" bit separately from the timestamp value;
/// this port stores it as `Option<i64>` so the unset value cannot collide with a
/// real timestamp. [`Self::timestamp`] still returns `NO_TIMESTAMP`
/// (`Long.MIN_VALUE`) for the unset case, as Flink's `getTimestamp` does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamRecord<T> {
    value: T,
    timestamp: Option<i64>,
}

impl<T> StreamRecord<T> {
    /// Creates a record without a timestamp, as Flink's one-argument constructor.
    pub fn new(value: T) -> Self {
        Self {
            value,
            timestamp: None,
        }
    }

    /// Creates a record with the given timestamp, as Flink's two-argument
    /// constructor.
    pub fn with_timestamp(value: T, timestamp: i64) -> Self {
        Self {
            value,
            timestamp: Some(timestamp),
        }
    }

    /// The wrapped value.
    pub fn value(&self) -> &T {
        &self.value
    }

    /// Consumes this record and returns its value.
    pub fn into_value(self) -> T {
        self.value
    }

    /// The timestamp in milliseconds, or [`NO_TIMESTAMP`] when unset.
    pub fn timestamp(&self) -> i64 {
        self.timestamp.unwrap_or(NO_TIMESTAMP)
    }

    /// Whether a timestamp is set.
    pub fn has_timestamp(&self) -> bool {
        self.timestamp.is_some()
    }

    /// Sets the timestamp, as Flink's `setTimestamp`.
    pub fn set_timestamp(&mut self, timestamp: i64) {
        self.timestamp = Some(timestamp);
    }

    /// Erases the timestamp, as Flink's `eraseTimestamp`.
    pub fn erase_timestamp(&mut self) {
        self.timestamp = None;
    }

    /// Copies this record with a new value, keeping the timestamp fields.
    pub fn copy(&self, value_copy: T) -> Self {
        Self {
            value: value_copy,
            timestamp: self.timestamp,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::StreamRecord;
    use koral_connector_api::eventtime::NO_TIMESTAMP;

    #[test]
    fn an_unset_timestamp_reads_as_no_timestamp() {
        let record = StreamRecord::new(7);
        assert!(!record.has_timestamp());
        assert_eq!(record.timestamp(), NO_TIMESTAMP);
    }

    #[test]
    fn a_set_timestamp_survives_a_value_copy() {
        let record = StreamRecord::with_timestamp(7, 123);
        let copy = record.copy(8);
        assert!(copy.has_timestamp());
        assert_eq!(copy.timestamp(), 123);
        assert_eq!(*copy.value(), 8);
    }

    #[test]
    fn setting_and_erasing_a_timestamp_round_trips() {
        let mut record = StreamRecord::new(7);
        record.set_timestamp(9);
        assert_eq!(record.timestamp(), 9);
        record.erase_timestamp();
        assert!(!record.has_timestamp());
        assert_eq!(record.timestamp(), NO_TIMESTAMP);
    }

    #[test]
    fn copying_an_unset_timestamp_keeps_it_unset() {
        let record = StreamRecord::new(7);
        let copy = record.copy(8);
        assert!(!copy.has_timestamp());
        assert_eq!(copy.timestamp(), NO_TIMESTAMP);
    }
}
