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
// Modified for Koral from flink-core util/clock/{Clock,RelativeClock,
// SystemClock}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `flink-core` `util.clock`.

pub mod clock {
    use std::sync::OnceLock;
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    /// The process-wide relative-time origin. Flink's `SystemClock` reads
    /// `System.nanoTime()`, which every component in the process shares; a
    /// per-instance origin would put two clocks on different timelines.
    static RELATIVE_ORIGIN: OnceLock<Instant> = OnceLock::new();

    /// A clock that gives access to absolute and relative time.
    ///
    /// Flink's `Clock` extends `RelativeClock`; Rust flattens that inheritance
    /// into one trait with the same three readings.
    pub trait Clock: Send + Sync {
        /// The current absolute time, in milliseconds.
        fn absolute_time_millis(&self) -> i64;

        /// The current relative time, in milliseconds.
        fn relative_time_millis(&self) -> i64;

        /// The current relative time, in nanoseconds.
        fn relative_time_nanos(&self) -> i64;
    }

    /// Flink `SystemClock`: the process's wall and monotonic clocks.
    ///
    /// Relative readings share one process-wide origin, which has no absolute
    /// meaning, exactly as `System.nanoTime()` has none.
    #[derive(Clone, Copy, Debug, Default)]
    pub struct SystemClock;

    impl SystemClock {
        pub fn new() -> Self {
            Self
        }
    }

    fn relative_nanos() -> i64 {
        let origin = RELATIVE_ORIGIN.get_or_init(Instant::now);
        i64::try_from(origin.elapsed().as_nanos()).expect("the process uptime fits a Java long")
    }

    impl Clock for SystemClock {
        fn absolute_time_millis(&self) -> i64 {
            match SystemTime::now().duration_since(UNIX_EPOCH) {
                Ok(duration) => i64::try_from(duration.as_millis())
                    .expect("the current epoch time fits a Java long"),
                Err(error) => -i64::try_from(error.duration().as_millis())
                    .expect("the current epoch time fits a Java long"),
            }
        }

        fn relative_time_millis(&self) -> i64 {
            relative_nanos() / 1_000_000
        }

        fn relative_time_nanos(&self) -> i64 {
            relative_nanos()
        }
    }
}

/// Flink's `UUID.randomUUID().toString()`, built from the operating system's random source.
///
/// Built from `getrandom`, with `uuid` only formatting the bytes, so that `uuid`'s own
/// random-number features and their separate `getrandom` major version are not pulled in.
pub fn random_uuid_string() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("the operating-system random source is available");
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}
