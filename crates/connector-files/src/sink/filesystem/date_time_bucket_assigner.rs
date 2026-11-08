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
// Modified for Koral from flink-file-sink-common .../bucketassigners/DateTimeBucketAssigner.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `DateTimeBucketAssigner`.

use super::{
    BucketAssigner, BucketAssignerContext, BucketIdSerializer, DateTimeFormatter, PatternError,
    SimpleVersionedStringSerializer, ZoneId,
};
use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, OnceLock};

const DEFAULT_FORMAT_STRING: &str = "yyyy-MM-dd--HH";

/// Flink `DateTimeBucketAssigner`: the bucket of an element is the processing time formatted by
/// a `DateTimeFormatter` pattern in a time zone, `yyyy-MM-dd--HH` and the system time zone by
/// default.
///
/// As in Flink the pattern is compiled at the first element, so a bad pattern is reported by
/// [`BucketAssigner::get_bucket_id`], which panics where Java throws an unchecked
/// `IllegalArgumentException`.
pub struct DateTimeBucketAssigner<T> {
    format_string: String,
    zone_id: ZoneId,
    date_time_formatter: OnceLock<Result<DateTimeFormatter, PatternError>>,
    element: PhantomData<fn(&T)>,
}

impl<T> DateTimeBucketAssigner<T> {
    /// The constructor without arguments: `yyyy-MM-dd--HH` in the system time zone.
    pub fn new() -> Self {
        Self::with_format_string(DEFAULT_FORMAT_STRING)
    }

    /// The constructor with a format string, in the system time zone.
    pub fn with_format_string(format_string: impl Into<String>) -> Self {
        Self::with_format_string_and_zone_id(format_string, ZoneId::system_default())
    }

    /// The constructor with a time zone: `yyyy-MM-dd--HH`.
    pub fn with_zone_id(zone_id: ZoneId) -> Self {
        Self::with_format_string_and_zone_id(DEFAULT_FORMAT_STRING, zone_id)
    }

    /// The constructor with a format string and a time zone.
    pub fn with_format_string_and_zone_id(
        format_string: impl Into<String>,
        zone_id: ZoneId,
    ) -> Self {
        Self {
            format_string: format_string.into(),
            zone_id,
            date_time_formatter: OnceLock::new(),
            element: PhantomData,
        }
    }
}

impl<T> Default for DateTimeBucketAssigner<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> BucketAssigner<T, String> for DateTimeBucketAssigner<T> {
    fn get_bucket_id(&self, _element: &T, context: &dyn BucketAssignerContext) -> String {
        let formatter = self.date_time_formatter.get_or_init(|| {
            DateTimeFormatter::of_pattern(&self.format_string)
                .map(|formatter| formatter.with_zone(self.zone_id.clone()))
        });
        match formatter {
            Ok(formatter) => formatter.format_epoch_millis(context.current_processing_time()),
            Err(error) => panic!("{error}"),
        }
    }

    fn get_serializer(&self) -> BucketIdSerializer<String> {
        Arc::new(SimpleVersionedStringSerializer)
    }
}

impl<T> fmt::Display for DateTimeBucketAssigner<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "DateTimeBucketAssigner{{formatString='{}', zoneId={}}}",
            self.format_string, self.zone_id
        )
    }
}
