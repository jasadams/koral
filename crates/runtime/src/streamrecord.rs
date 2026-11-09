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

use crate::watermarkstatus::WatermarkStatus;
use koral_connector_api::eventtime::{NO_TIMESTAMP, Watermark};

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

/// Flink's `StreamElement`: what travels in a data stream between operators.
///
/// Flink's class has a record, a watermark, a watermark status, a latency marker and (experimental)
/// record attributes. Latency markers and record attributes are not ported: the first belongs to
/// the deferred metrics, and the second is experimental and unused by the operators ported so far.
/// A checkpoint barrier and the end of the input are not stream elements in Flink either: they are
/// events of the network layer (`AbstractEvent`), and inside a chain they are the operator
/// lifecycle (`prepareSnapshotPreBarrier`, `snapshotState`, `endInput`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamElement<T> {
    Record(StreamRecord<T>),
    Watermark(Watermark),
    WatermarkStatus(WatermarkStatus),
}

impl<T> StreamElement<T> {
    /// Flink `isRecord`.
    pub fn is_record(&self) -> bool {
        matches!(self, Self::Record(_))
    }

    /// Flink `isWatermark`.
    pub fn is_watermark(&self) -> bool {
        matches!(self, Self::Watermark(_))
    }

    /// Flink `isWatermarkStatus`.
    pub fn is_watermark_status(&self) -> bool {
        matches!(self, Self::WatermarkStatus(_))
    }

    /// Flink `asRecord`; Flink throws a `ClassCastException` for another element, this is `None`.
    pub fn as_record(&self) -> Option<&StreamRecord<T>> {
        match self {
            Self::Record(record) => Some(record),
            _ => None,
        }
    }

    /// Flink `asWatermark`.
    pub fn as_watermark(&self) -> Option<Watermark> {
        match self {
            Self::Watermark(watermark) => Some(*watermark),
            _ => None,
        }
    }

    /// Flink `asWatermarkStatus`.
    pub fn as_watermark_status(&self) -> Option<WatermarkStatus> {
        match self {
            Self::WatermarkStatus(status) => Some(*status),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{StreamElement, StreamRecord};
    use crate::watermarkstatus::WatermarkStatus;
    use koral_connector_api::eventtime::{NO_TIMESTAMP, Watermark};

    #[test]
    fn an_element_is_exactly_one_kind() {
        let record = StreamElement::Record(StreamRecord::new(1));
        let watermark = StreamElement::<i32>::Watermark(Watermark::new(2));
        let status = StreamElement::<i32>::WatermarkStatus(WatermarkStatus::Idle);
        assert!(record.is_record() && !record.is_watermark() && !record.is_watermark_status());
        assert!(watermark.is_watermark() && !watermark.is_record());
        assert!(status.is_watermark_status() && !status.is_record());
        assert_eq!(record.as_record().map(|r| *r.value()), Some(1));
        assert_eq!(watermark.as_watermark(), Some(Watermark::new(2)));
        assert_eq!(status.as_watermark_status(), Some(WatermarkStatus::Idle));
        assert_eq!(record.as_watermark(), None);
    }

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
