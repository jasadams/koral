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
// Modified for Koral from flink-runtime checkpoint/
// {CheckpointIDCounterTestBase,StandaloneCheckpointIDCounterTest}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use koral_runtime::checkpoint::{CheckpointIdCounter, StandaloneCheckpointIdCounter};
use koral_runtime::jobgraph::JobStatus;
use std::collections::BTreeSet;
use std::sync::Arc;

#[test]
fn counter_is_never_negative_and_starts_at_one() {
    let counter = StandaloneCheckpointIdCounter::new();
    counter.start().unwrap();
    assert!(counter.get() >= 0);
    assert_eq!(counter.get(), 1);
    counter
        .shutdown(JobStatus::Finished)
        .get_timeout(std::time::Duration::from_secs(1))
        .unwrap();
}

#[test]
fn serial_increment_get_and_set() {
    let counter = StandaloneCheckpointIdCounter::new();
    counter.start().unwrap();
    assert_eq!(counter.get_and_increment().unwrap(), 1);
    assert_eq!(counter.get(), 2);
    assert_eq!(counter.get_and_increment().unwrap(), 2);
    assert_eq!(counter.get(), 3);
    counter.set_count(100).unwrap();
    assert_eq!(counter.get_and_increment().unwrap(), 100);
    assert_eq!(counter.get_last(), 100);
}

#[test]
fn concurrent_increments_hand_out_every_id_once() {
    let counter = Arc::new(StandaloneCheckpointIdCounter::new());
    let mut handles = Vec::new();
    for _ in 0..8 {
        let counter = Arc::clone(&counter);
        handles.push(std::thread::spawn(move || {
            let mut ids: Vec<i64> = Vec::new();
            for _ in 0..500 {
                let id = counter.get_and_increment().unwrap();
                if let Some(previous) = ids.last() {
                    assert!(
                        id > *previous,
                        "thread ids must increase: {previous} then {id}"
                    );
                }
                ids.push(id);
            }
            ids
        }));
    }
    let mut ids = BTreeSet::new();
    for handle in handles {
        for id in handle.join().unwrap() {
            assert!(ids.insert(id), "duplicate id {id}");
        }
    }
    assert_eq!(ids, (1..=4000).collect::<BTreeSet<_>>());
}
