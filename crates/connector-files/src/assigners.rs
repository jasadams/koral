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
// Modified for Koral from flink-connector-files assigners/FileSplitAssigner.java,
// assigners/SimpleSplitAssigner.java, assigners/LocalityAwareSplitAssigner.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `org.apache.flink.connector.file.src.assigners`: how an enumerator hands
//! splits to readers.

use crate::split::FileSourceSplit;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

/// Flink `FileSplitAssigner`: picks the next split for a reader.
pub trait FileSplitAssigner: Send {
    /// `getNext`: the next split for a reader on `hostname`, if any is left.
    fn get_next(&mut self, hostname: Option<&str>) -> Option<FileSourceSplit>;

    /// `addSplits`: adds splits, for example returned by a failed reader.
    fn add_splits(&mut self, splits: Vec<FileSourceSplit>);

    /// `remainingSplits`: the splits not yet assigned.
    fn remaining_splits(&self) -> Vec<FileSourceSplit>;
}

/// Flink `FileSplitAssigner.Provider`.
#[derive(Clone)]
pub struct FileSplitAssignerProvider(
    Arc<dyn Fn(Vec<FileSourceSplit>) -> Box<dyn FileSplitAssigner> + Send + Sync>,
);

impl FileSplitAssignerProvider {
    /// A provider from a factory function.
    pub fn new(
        create: impl Fn(Vec<FileSourceSplit>) -> Box<dyn FileSplitAssigner> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(create))
    }

    /// `create`.
    pub fn create(&self, initial_splits: Vec<FileSourceSplit>) -> Box<dyn FileSplitAssigner> {
        (self.0)(initial_splits)
    }
}

/// Flink `SimpleSplitAssigner`: hands out the splits from the end of the list, ignoring
/// locality.
#[derive(Debug)]
pub struct SimpleSplitAssigner {
    splits: Vec<FileSourceSplit>,
}

impl SimpleSplitAssigner {
    /// An assigner over `splits`.
    pub fn new(splits: Vec<FileSourceSplit>) -> Self {
        Self { splits }
    }
}

impl FileSplitAssigner for SimpleSplitAssigner {
    fn get_next(&mut self, _hostname: Option<&str>) -> Option<FileSourceSplit> {
        self.splits.pop()
    }

    fn add_splits(&mut self, new_splits: Vec<FileSourceSplit>) {
        self.splits.extend(new_splits);
    }

    fn remaining_splits(&self) -> Vec<FileSourceSplit> {
        self.splits.clone()
    }
}

impl std::fmt::Display for SimpleSplitAssigner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let splits: Vec<String> = self.splits.iter().map(ToString::to_string).collect();
        write!(formatter, "SimpleSplitAssigner [{}]", splits.join(", "))
    }
}

/// `NetUtils.getHostnameFromFQDN` lower-cased with `Locale.US`.
fn normalize_host_name(host_name: &str) -> String {
    host_name
        .split('.')
        .next()
        .unwrap_or(host_name)
        .to_lowercase()
}

/// Java's `Character.isWhitespace` for the `StringUtils.isNullOrWhitespaceOnly` check.
fn is_null_or_whitespace_only(text: Option<&str>) -> bool {
    text.is_none_or(|text| {
        text.chars().all(|character| {
            matches!(
                character,
                '\t' | '\n' | '\u{000B}' | '\u{000C}' | '\r' | '\u{001C}'..='\u{001F}'
            ) || (character.is_whitespace()
                && !matches!(character, '\u{0085}' | '\u{00A0}' | '\u{2007}' | '\u{202F}'))
        })
    })
}

fn is_local(host: &str, hosts: &[String]) -> bool {
    hosts.iter().any(|candidate| candidate == host)
}

/// A split with the bookkeeping of the locality-aware assigner (`SplitWithInfo`).
struct SplitWithInfo {
    split: FileSourceSplit,
    normalized_hosts: Vec<String>,
    local_count: i32,
}

/// Flink `LocalityAwareSplitAssigner.LocatableSplitChooser`: cycles through splits
/// ordered by how few hosts they are local to.
struct LocatableSplitChooser {
    splits: VecDeque<usize>,
    min_local_count: i32,
    next_min_local_count: i32,
    /// A Java `int`: it can go below zero when splits are added to an exhausted cycle.
    element_cycle_count: i64,
}

impl LocatableSplitChooser {
    fn new() -> Self {
        Self {
            splits: VecDeque::new(),
            min_local_count: -1,
            next_min_local_count: -1,
            element_cycle_count: 0,
        }
    }

    fn add_input_split(&mut self, index: usize, local_count: i32) {
        if self.min_local_count == -1 {
            // first split
            self.min_local_count = local_count;
            self.element_cycle_count = 1;
            self.splits.push_front(index);
        } else if local_count < self.min_local_count {
            // split with new min local count
            self.next_min_local_count = self.min_local_count;
            self.min_local_count = local_count;
            // all other splits have more local host than this one
            self.element_cycle_count = 1;
            self.splits.push_front(index);
        } else if local_count == self.min_local_count {
            // split with equal min local count
            self.element_cycle_count += 1;
            self.splits.push_front(index);
        } else {
            if local_count < self.next_min_local_count {
                // split with new next min local count
                self.next_min_local_count = local_count;
            }
            // split with local count larger than min local count
            self.splits.push_back(index);
        }
    }

    fn get_next_unassigned_min_local_count_split(
        &mut self,
        infos: &[SplitWithInfo],
        unassigned: &BTreeSet<usize>,
    ) -> Option<usize> {
        if self.splits.is_empty() {
            return None;
        }
        loop {
            self.element_cycle_count -= 1;
            // take first split of the list
            let mut chosen = self.splits.pop_front();
            if let Some(index) = chosen {
                if unassigned.contains(&index) {
                    let local_count = infos[index].local_count;
                    // check if local count is larger than the minimum local count
                    if local_count > self.min_local_count {
                        // exceeded the min local count, put the split to the end of the list
                        self.splits.push_back(index);
                        // update the next min local count
                        if self.next_min_local_count == -1
                            || local_count < self.next_min_local_count
                        {
                            self.next_min_local_count = local_count;
                        }
                        chosen = None;
                    }
                } else {
                    // split was already assigned
                    chosen = None;
                }
            }
            if self.element_cycle_count == 0 {
                // one full cycle, but no split with min local count found: update the min
                // local count and the cycle count for the next cycle
                self.min_local_count = self.next_min_local_count;
                self.next_min_local_count = -1;
                self.element_cycle_count = self.splits.len() as i64;
            }
            if chosen.is_some() {
                return chosen;
            }
            if self.element_cycle_count <= 0 {
                return None;
            }
        }
    }
}

/// Flink `LocalityAwareSplitAssigner`: prefers splits whose blocks are on the requesting
/// host, then splits that are local to the fewest hosts.
///
/// Java keeps the unassigned splits in an identity `HashSet`, whose iteration order is
/// unspecified; here they are held in insertion order.
pub struct LocalityAwareSplitAssigner {
    infos: Vec<SplitWithInfo>,
    unassigned: BTreeSet<usize>,
    local_per_host: HashMap<String, LocatableSplitChooser>,
    remote_split_chooser: LocatableSplitChooser,
    local_assignments: i64,
    remote_assignments: i64,
}

impl LocalityAwareSplitAssigner {
    /// An assigner over `splits`.
    pub fn new(splits: Vec<FileSourceSplit>) -> Self {
        let mut infos = Vec::with_capacity(splits.len());
        let mut unassigned = BTreeSet::new();
        for split in splits {
            unassigned.insert(infos.len());
            infos.push(Self::info(split));
        }
        let mut remote_split_chooser = LocatableSplitChooser::new();
        for &index in &unassigned {
            remote_split_chooser.add_input_split(index, infos[index].local_count);
        }
        Self {
            infos,
            unassigned,
            local_per_host: HashMap::new(),
            remote_split_chooser,
            local_assignments: 0,
            remote_assignments: 0,
        }
    }

    fn info(split: FileSourceSplit) -> SplitWithInfo {
        let normalized_hosts = split
            .hostnames()
            .iter()
            .map(|host| normalize_host_name(host))
            .collect();
        SplitWithInfo {
            split,
            normalized_hosts,
            local_count: 0,
        }
    }

    fn get_remote_split(&mut self) -> Option<FileSourceSplit> {
        let index = self
            .remote_split_chooser
            .get_next_unassigned_min_local_count_split(&self.infos, &self.unassigned)?;
        assert!(
            self.unassigned.remove(&index),
            "Selected split has already been assigned. This should not happen!"
        );
        self.remote_assignments += 1;
        Some(self.infos[index].split.clone())
    }

    fn build_chooser_for_host(&mut self, host: &str) -> LocatableSplitChooser {
        let mut new_chooser = LocatableSplitChooser::new();
        for &index in &self.unassigned {
            let info = &mut self.infos[index];
            if is_local(host, &info.normalized_hosts) {
                info.local_count += 1;
                new_chooser.add_input_split(index, info.local_count);
            }
        }
        new_chooser
    }

    /// `getNumberOfLocalAssignments`.
    pub fn get_number_of_local_assignments(&self) -> i32 {
        i32::try_from(self.local_assignments).expect("the count fits an int")
    }

    /// `getNumberOfRemoteAssignments`.
    pub fn get_number_of_remote_assignments(&self) -> i32 {
        i32::try_from(self.remote_assignments).expect("the count fits an int")
    }
}

impl FileSplitAssigner for LocalityAwareSplitAssigner {
    fn get_next(&mut self, host: Option<&str>) -> Option<FileSourceSplit> {
        if is_null_or_whitespace_only(host) {
            return self.get_remote_split();
        }
        let host = normalize_host_name(host.unwrap_or_default());
        if !self.local_per_host.contains_key(&host) {
            let chooser = self.build_chooser_for_host(&host);
            self.local_per_host.insert(host.clone(), chooser);
        }
        let chooser = self.local_per_host.get_mut(&host)?;
        if let Some(index) =
            chooser.get_next_unassigned_min_local_count_split(&self.infos, &self.unassigned)
        {
            assert!(
                self.unassigned.remove(&index),
                "Selected split has already been assigned. This should not happen!"
            );
            self.local_assignments += 1;
            return Some(self.infos[index].split.clone());
        }
        self.get_remote_split()
    }

    fn add_splits(&mut self, splits: Vec<FileSourceSplit>) {
        for split in splits {
            let index = self.infos.len();
            self.infos.push(Self::info(split));
            self.remote_split_chooser
                .add_input_split(index, self.infos[index].local_count);
            self.unassigned.insert(index);
        }
    }

    fn remaining_splits(&self) -> Vec<FileSourceSplit> {
        self.unassigned
            .iter()
            .map(|&index| self.infos[index].split.clone())
            .collect()
    }
}
