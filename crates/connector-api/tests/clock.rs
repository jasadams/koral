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
// Modified for Koral: covers flink-core util/clock/SystemClock semantics at
// c48b1f17.

//! `SystemClock` readings shared by every component in one process.

use koral_connector_api::util::clock::{Clock, SystemClock};

#[test]
fn every_system_clock_shares_one_relative_timeline() {
    let first = SystemClock::new();
    let before = first.relative_time_nanos();
    let second = SystemClock::new();
    let after = second.relative_time_nanos();

    assert!(after >= before);
    // A second clock constructed later cannot read older than the first.
    assert!(
        after - before < 60_000_000_000,
        "two clocks must not start on separate timelines"
    );
}

#[test]
fn relative_millis_and_nanos_agree() {
    let clock = SystemClock::new();
    let nanos = clock.relative_time_nanos();
    let millis = clock.relative_time_millis();

    assert!(nanos >= 0);
    // Two readings; allow the one-millisecond boundary they may straddle.
    assert!((nanos / 1_000_000 - millis).abs() <= 1);
}

#[test]
fn absolute_time_follows_the_wall_clock() {
    let clock = SystemClock::new();
    let first = clock.absolute_time_millis();
    let second = SystemClock::new().absolute_time_millis();

    assert!(first > 0, "a post-epoch wall clock is positive");
    assert!(second >= first);
    assert!(second - first < 60_000);
}
