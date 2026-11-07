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
// Modified for Koral from flink-connector-files impl/ContinuousFileSplitEnumerator.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::assigners::FileSplitAssigner;
use crate::enumerate::FileEnumerator;
use crate::pending_splits_checkpoint::PendingSplitsCheckpoint;
use crate::split::FileSourceSplit;
use koral_connector_api::fs::Path;
use koral_connector_api::source::SplitEnumeratorContextExt;
use koral_connector_api::source::{
    SourceError, SourceEvent, SplitEnumerator, SplitEnumeratorContext,
};
use std::collections::HashSet;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// The mutable state shared between the enumerator and its discovery handler.
struct State {
    split_assigner: Box<dyn FileSplitAssigner>,
    /// `pathsAlreadyProcessed`, with the order the paths were added in so that a snapshot
    /// is deterministic (a Java `HashSet` iterates in an unspecified order).
    paths_already_processed: HashSet<Path>,
    processed_in_order: Vec<Path>,
    /// `readersAwaitingSplit`, a `LinkedHashMap` from subtask to its requester hostname.
    readers_awaiting_split: Vec<(usize, Option<String>)>,
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Flink `ContinuousFileSplitEnumerator`: periodically discovers new files and assigns their
/// splits to the readers that ask.
///
/// Java also implements the marker `SupportsBatchSnapshot`, which Koral has no use for.
pub struct ContinuousFileSplitEnumerator {
    context: Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
    enumerator: Option<Box<dyn FileEnumerator>>,
    state: Arc<Mutex<State>>,
    paths: Vec<Path>,
    discovery_interval: i64,
}

impl ContinuousFileSplitEnumerator {
    /// An enumerator discovering the splits of `paths` every `discovery_interval`
    /// milliseconds.
    ///
    /// # Panics
    ///
    /// Panics when `discovery_interval` is not positive, like Java's
    /// `IllegalArgumentException`.
    pub fn new(
        context: Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        enumerator: Box<dyn FileEnumerator>,
        split_assigner: Box<dyn FileSplitAssigner>,
        paths: Vec<Path>,
        already_discovered_paths: &[Path],
        discovery_interval: i64,
    ) -> Self {
        assert!(discovery_interval > 0);
        let mut paths_already_processed = HashSet::new();
        let mut processed_in_order = Vec::new();
        for path in already_discovered_paths {
            if paths_already_processed.insert(path.clone()) {
                processed_in_order.push(path.clone());
            }
        }
        Self {
            context,
            enumerator: Some(enumerator),
            state: Arc::new(Mutex::new(State {
                split_assigner,
                paths_already_processed,
                processed_in_order,
                readers_awaiting_split: Vec::new(),
            })),
            paths,
            discovery_interval,
        }
    }

    fn process_discovered_splits(
        context: &Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        state: &Mutex<State>,
        result: io::Result<Vec<FileSourceSplit>>,
    ) {
        // Java logs "Failed to enumerate files" and carries on with the next discovery.
        let Ok(splits) = result else {
            return;
        };
        let mut state = lock(state);
        let mut new_splits = Vec::new();
        for split in splits {
            if state.paths_already_processed.insert(split.path().clone()) {
                state.processed_in_order.push(split.path().clone());
                new_splits.push(split);
            }
        }
        state.split_assigner.add_splits(new_splits);
        Self::assign_splits(context, &mut state);
    }

    fn assign_splits(
        context: &Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        state: &mut State,
    ) {
        // Every entry visited is removed or ends the loop, so the front is always next.
        while let Some((awaiting_subtask, hostname)) = state.readers_awaiting_split.first().cloned()
        {
            // if the reader that requested another split has failed in the meantime, remove
            // it from the list of waiting readers
            if !context.registered_readers().contains_key(&awaiting_subtask) {
                state.readers_awaiting_split.remove(0);
                continue;
            }
            match state.split_assigner.get_next(hostname.as_deref()) {
                Some(next_split) => {
                    context.assign_split(next_split, awaiting_subtask);
                    state.readers_awaiting_split.remove(0);
                }
                None => break,
            }
        }
    }
}

impl SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>
    for ContinuousFileSplitEnumerator
{
    fn start(&mut self) {
        let Some(mut enumerator) = self.enumerator.take() else {
            return;
        };
        let paths = self.paths.clone();
        let context = Arc::clone(&self.context);
        let state = Arc::clone(&self.state);
        let interval = Duration::from_millis(u64::try_from(self.discovery_interval).unwrap_or(1));
        self.context.call_async_periodic(
            move || enumerator.enumerate_splits(&paths, 1),
            move |result| Self::process_discovered_splits(&context, &state, result),
            interval,
            interval,
        );
    }

    fn close(&mut self) -> io::Result<()> {
        // no resources to close
        Ok(())
    }

    fn add_reader(&mut self, _subtask_id: usize) {
        // this source is purely lazy-pull-based, nothing to do upon registration
    }

    fn handle_split_request(&mut self, subtask_id: usize, requester_hostname: Option<&str>) {
        let mut state = lock(&self.state);
        let hostname = requester_hostname.map(str::to_owned);
        match state
            .readers_awaiting_split
            .iter_mut()
            .find(|(subtask, _)| *subtask == subtask_id)
        {
            Some(entry) => entry.1 = hostname,
            None => state.readers_awaiting_split.push((subtask_id, hostname)),
        }
        Self::assign_splits(&self.context, &mut state);
    }

    fn handle_source_event(&mut self, _subtask_id: usize, _source_event: Box<dyn SourceEvent>) {
        // Java logs "Received unrecognized event"; no logging facade is available.
    }

    fn add_splits_back(&mut self, splits: Vec<FileSourceSplit>, _subtask_id: usize) {
        lock(&self.state).split_assigner.add_splits(splits);
    }

    fn snapshot_state(
        &mut self,
        _checkpoint_id: u64,
    ) -> Result<PendingSplitsCheckpoint<FileSourceSplit>, SourceError> {
        let state = lock(&self.state);
        Ok(
            PendingSplitsCheckpoint::from_collection_snapshot_with_paths(
                &state.split_assigner.remaining_splits(),
                &state.processed_in_order,
            ),
        )
    }
}
