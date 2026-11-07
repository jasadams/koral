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
// Ported from flink-connector-files src/test/.../assigners/LocalityAwareSplitAssignerTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The split assigners.
//!
//! Flink collects the splits in a `HashSet` of objects and removes the assigned ones by
//! identity; here the set holds split ids.

mod support;

use koral_connector_api::fs::Path;
use koral_connector_api::source::SourceSplit;
use koral_connector_files::{
    FileSourceSplit, FileSplitAssigner, LocalityAwareSplitAssigner, SimpleSplitAssigner,
};
use std::collections::{HashMap, HashSet};
use support::Random;

fn create_split(id: usize, hosts: &[&str]) -> FileSourceSplit {
    FileSourceSplit::with_hostnames(
        id.to_string(),
        Path::new("file:/tmp").unwrap(),
        0,
        1024,
        0,
        1024,
        hosts.iter().map(|host| (*host).to_owned()).collect(),
    )
}

fn ids(splits: &[FileSourceSplit]) -> HashSet<String> {
    splits
        .iter()
        .map(|split| split.split_id().to_owned())
        .collect()
}

#[test]
fn test_assignment_with_null_host() {
    let num_splits = 50;
    let hosts: [&[&str]; 2] = [&["localhost"], &[]];
    let splits: Vec<_> = (0..num_splits)
        .map(|i| create_split(i, hosts[i % hosts.len()]))
        .collect();
    let mut remaining = ids(&splits);
    let mut ia = LocalityAwareSplitAssigner::new(splits);
    while let Some(split) = ia.get_next(None) {
        assert!(remaining.remove(split.split_id()));
    }
    assert!(remaining.is_empty());
    assert!(ia.get_next(Some("")).is_none());
    assert_eq!(ia.get_number_of_remote_assignments(), num_splits as i32);
    assert_eq!(ia.get_number_of_local_assignments(), 0);
}

#[test]
fn test_assignment_all_for_same_host() {
    let num_splits = 50;
    let splits: Vec<_> = (0..num_splits)
        .map(|i| create_split(i, &["testhost"]))
        .collect();
    let mut remaining = ids(&splits);
    let mut ia = LocalityAwareSplitAssigner::new(splits);
    while let Some(split) = ia.get_next(Some("testhost")) {
        assert!(remaining.remove(split.split_id()));
    }
    assert!(remaining.is_empty());
    assert!(ia.get_next(Some("")).is_none());
    assert_eq!(ia.get_number_of_remote_assignments(), 0);
    assert_eq!(ia.get_number_of_local_assignments(), num_splits as i32);
}

#[test]
fn test_assignment_all_for_remote_host() {
    let hosts = ["host1", "host1", "host1", "host2", "host2", "host3"];
    let num_splits = 10 * hosts.len();
    let splits: Vec<_> = (0..num_splits)
        .map(|i| create_split(i, &[hosts[i % hosts.len()]]))
        .collect();
    let mut remaining = ids(&splits);
    let mut ia = LocalityAwareSplitAssigner::new(splits);
    while let Some(split) = ia.get_next(Some("testhost")) {
        assert!(remaining.remove(split.split_id()));
    }
    assert!(remaining.is_empty());
    assert!(ia.get_next(Some("anotherHost")).is_none());
    assert_eq!(ia.get_number_of_remote_assignments(), num_splits as i32);
    assert_eq!(ia.get_number_of_local_assignments(), 0);
}

#[test]
fn test_assignment_some_for_remote_host() {
    let hosts = ["host1", "host2", "host3"];
    let num_local_host1_splits = 20;
    let num_local_host2_splits = 10;
    let num_remote_splits = 30;
    let num_local_splits = num_local_host1_splits + num_local_host2_splits;
    let mut split_cnt = 0;
    let mut splits = Vec::new();
    for _ in 0..num_local_host1_splits {
        splits.push(create_split(split_cnt, &["host1"]));
        split_cnt += 1;
    }
    for _ in 0..num_local_host2_splits {
        splits.push(create_split(split_cnt, &["host2"]));
        split_cnt += 1;
    }
    for _ in 0..num_remote_splits {
        splits.push(create_split(split_cnt, &["remoteHost"]));
        split_cnt += 1;
    }
    let mut remaining = ids(&splits);
    let mut ia = LocalityAwareSplitAssigner::new(splits);
    let mut i = 0;
    while let Some(split) = ia.get_next(Some(hosts[i % hosts.len()])) {
        i += 1;
        assert!(remaining.remove(split.split_id()));
    }
    assert!(remaining.is_empty());
    assert!(ia.get_next(Some("anotherHost")).is_none());
    assert_eq!(ia.get_number_of_remote_assignments(), num_remote_splits);
    assert_eq!(ia.get_number_of_local_assignments(), num_local_splits);
}

#[test]
fn test_assignment_multi_local_host() {
    let local_hosts = ["local1", "local2", "local3"];
    let remote_hosts = ["remote1", "remote2", "remote3"];
    let requesting_hosts = ["local3", "local2", "local1", "other"];
    let num_three_local_splits = 10;
    let num_two_local_splits = 10;
    let num_one_local_splits = 10;
    let num_local_splits = 30;
    let num_remote_splits = 10;
    let num_splits = 40;
    let three_local_hosts = local_hosts;
    let two_local_hosts = [local_hosts[0], local_hosts[1], remote_hosts[0]];
    let one_local_host = [local_hosts[0], remote_hosts[0], remote_hosts[1]];
    let no_local_host = remote_hosts;

    let mut split_cnt = 0;
    let mut splits = Vec::new();
    for (count, hosts) in [
        (num_three_local_splits, &three_local_hosts),
        (num_two_local_splits, &two_local_hosts),
        (num_one_local_splits, &one_local_host),
        (num_remote_splits, &no_local_host),
    ] {
        for _ in 0..count {
            splits.push(create_split(split_cnt, hosts));
            split_cnt += 1;
        }
    }
    let mut remaining = ids(&splits);
    let mut ia = LocalityAwareSplitAssigner::new(splits);
    for i in 0..num_splits {
        let host = requesting_hosts[i % requesting_hosts.len()];
        let split = ia.get_next(Some(host)).expect("a split is left");
        assert!(remaining.remove(split.split_id()));
        let expected: &[&str] = if host == local_hosts[0] {
            &one_local_host
        } else if host == local_hosts[1] {
            &two_local_hosts
        } else if host == local_hosts[2] {
            &three_local_hosts
        } else {
            &no_local_host
        };
        assert_eq!(split.hostnames(), expected);
    }
    assert!(remaining.is_empty());
    assert!(ia.get_next(Some("anotherHost")).is_none());
    assert_eq!(ia.get_number_of_remote_assignments(), num_remote_splits);
    assert_eq!(ia.get_number_of_local_assignments(), num_local_splits);
}

#[test]
fn test_assignment_mixed_local_host() {
    let hosts = ["host1", "host1", "host1", "host2", "host2", "host3"];
    let num_splits = 10 * hosts.len();
    let splits: Vec<_> = (0..num_splits)
        .map(|i| create_split(i, &[hosts[i % hosts.len()]]))
        .collect();
    let mut remaining = ids(&splits);
    let mut ia = LocalityAwareSplitAssigner::new(splits);
    let mut i = 0;
    while let Some(split) = ia.get_next(Some(hosts[i % hosts.len()])) {
        i += 1;
        assert!(remaining.remove(split.split_id()));
    }
    assert!(remaining.is_empty());
    assert!(ia.get_next(Some("anotherHost")).is_none());
    assert_eq!(ia.get_number_of_remote_assignments(), 0);
    assert_eq!(ia.get_number_of_local_assignments(), num_splits as i32);
}

#[test]
fn test_assignment_of_many_splits_randomly() {
    let num_splits = 1000;
    let split_hosts: Vec<String> = (0..256).map(|i| format!("localHost{i}")).collect();
    let requesting_hosts: Vec<String> = (0..256)
        .map(|i| {
            if i % 2 == 0 {
                format!("localHost{i}")
            } else {
                format!("remoteHost{i}")
            }
        })
        .collect();
    let mut rand = Random::new(0x5EED_1234);
    let mut splits = Vec::new();
    for i in 0..num_splits {
        let mut hosts = Vec::new();
        while hosts.len() < 3 {
            let host = &split_hosts[rand.next_usize(split_hosts.len())];
            if !hosts.contains(&host.as_str()) {
                hosts.push(host.as_str());
            }
        }
        splits.push(create_split(i, &hosts));
    }
    let mut remaining = ids(&splits);
    let mut ia = LocalityAwareSplitAssigner::new(splits);
    for _ in 0..num_splits {
        let split = ia
            .get_next(Some(
                &requesting_hosts[rand.next_usize(requesting_hosts.len())],
            ))
            .expect("a split is left");
        assert!(remaining.remove(split.split_id()));
    }
    assert!(remaining.is_empty());
    assert!(ia.get_next(Some("testHost")).is_none());
}

// ---- Behaviour the Flink tests leave to the implementation ----

#[test]
fn host_names_are_matched_without_domain_and_case() {
    let splits = vec![
        create_split(0, &["Node1.Example.COM"]),
        create_split(1, &["other"]),
    ];
    let mut ia = LocalityAwareSplitAssigner::new(splits);
    let local = ia.get_next(Some("node1.cluster.local")).unwrap();
    assert_eq!(local.split_id(), "0");
    assert_eq!(ia.get_number_of_local_assignments(), 1);
    // A whitespace-only host is a request without locality.
    let remote = ia.get_next(Some(" \t")).unwrap();
    assert_eq!(remote.split_id(), "1");
    assert_eq!(ia.get_number_of_remote_assignments(), 1);
}

#[test]
fn the_remaining_splits_are_the_unassigned_ones_including_added_ones() {
    let mut ia =
        LocalityAwareSplitAssigner::new(vec![create_split(0, &["a"]), create_split(1, &["b"])]);
    assert_eq!(ia.get_next(Some("b")).unwrap().split_id(), "1");
    ia.add_splits(vec![create_split(2, &["b"])]);
    let remaining: HashSet<String> = ids(&ia.remaining_splits());
    assert_eq!(remaining, HashSet::from(["0".to_owned(), "2".to_owned()]));
    // The split added after the chooser of host b was built, and the one for host a, are both
    // handed out.
    let mut assigned = HashMap::new();
    while let Some(split) = ia.get_next(Some("b")) {
        *assigned.entry(split.split_id().to_owned()).or_insert(0) += 1;
    }
    assert_eq!(assigned.len(), 2);
    assert!(ia.remaining_splits().is_empty());
}

#[test]
fn the_simple_assigner_hands_out_from_the_end() {
    let mut assigner = SimpleSplitAssigner::new(vec![create_split(0, &[]), create_split(1, &[])]);
    assert_eq!(assigner.remaining_splits().len(), 2);
    assert_eq!(assigner.get_next(Some("any")).unwrap().split_id(), "1");
    assigner.add_splits(vec![create_split(2, &[]), create_split(3, &[])]);
    assert_eq!(assigner.get_next(None).unwrap().split_id(), "3");
    assert_eq!(assigner.get_next(None).unwrap().split_id(), "2");
    assert_eq!(assigner.get_next(None).unwrap().split_id(), "0");
    assert!(assigner.get_next(None).is_none());
    assert!(assigner.remaining_splits().is_empty());
}

#[test]
fn the_simple_assigner_prints_its_splits() {
    let assigner = SimpleSplitAssigner::new(vec![create_split(0, &[])]);
    assert_eq!(
        assigner.to_string(),
        "SimpleSplitAssigner [FileSourceSplit: file:/tmp [0, 1024) (no host info) ID=0 position=null]"
    );
}

#[test]
fn the_split_local_to_fewer_hosts_is_chosen_first() {
    // A host's list of local splits is built at its first request and counts the split for
    // that host. After h2 asked, the split shared with h2 counts twice for h1.
    for order in [[0, 1, 2], [2, 1, 0], [1, 0, 2], [1, 2, 0]] {
        let all = [
            create_split(0, &["h1", "h2"]),
            create_split(1, &["h1"]),
            create_split(2, &["h2"]),
        ];
        let splits: Vec<_> = order.iter().map(|&index| all[index].clone()).collect();
        let mut assigner = LocalityAwareSplitAssigner::new(splits);
        let taken_by_h2 = assigner.get_next(Some("h2")).unwrap();
        assert_ne!(taken_by_h2.split_id(), "1");
        if order == [2, 0, 1] {
            // h2 takes the first of its splits; the shared one is left, counted twice for h1.
            assert_eq!(taken_by_h2.split_id(), "2");
        }
        assert_eq!(assigner.get_next(Some("h1")).unwrap().split_id(), "1");
        assert_eq!(assigner.get_number_of_local_assignments(), 2);
    }
}

#[test]
fn a_split_that_became_local_to_more_hosts_is_left_for_later() {
    let mut assigner = LocalityAwareSplitAssigner::new(vec![
        create_split(1, &["h1"]),
        create_split(3, &["h2"]),
        create_split(0, &["h1", "h2"]),
        create_split(2, &["h1"]),
    ]);
    // The list of h1 puts the splits last added first.
    assert_eq!(assigner.get_next(Some("h1")).unwrap().split_id(), "2");
    // Building the list of h2 counts split 0 for a second host.
    assert_eq!(assigner.get_next(Some("h2")).unwrap().split_id(), "3");
    // Split 0 leads the list of h1 but is local to two hosts now: split 1 goes first.
    assert_eq!(assigner.get_next(Some("h1")).unwrap().split_id(), "1");
    assert_eq!(assigner.get_next(Some("h1")).unwrap().split_id(), "0");
    assert_eq!(assigner.get_number_of_local_assignments(), 4);
}
