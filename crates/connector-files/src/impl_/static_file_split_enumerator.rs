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
// Modified for Koral from flink-connector-files impl/StaticFileSplitEnumerator.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::assigners::FileSplitAssigner;
use crate::pending_splits_checkpoint::PendingSplitsCheckpoint;
use crate::split::FileSourceSplit;
use koral_connector_api::source::SplitEnumerator;
use koral_connector_base::source::{SourceError, SourceEvent, SplitEnumeratorContext};
use std::io;
use std::sync::Arc;

/// Flink `StaticFileSplitEnumerator`: assigns a fixed set of splits to readers on request
/// and then signals that there are no more.
///
/// Java also implements the marker `SupportsBatchSnapshot`, which Koral has no use for.
pub struct StaticFileSplitEnumerator {
    context: Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
    split_assigner: Box<dyn FileSplitAssigner>,
}

impl StaticFileSplitEnumerator {
    /// An enumerator assigning the splits of `split_assigner` through `context`.
    pub fn new(
        context: Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        split_assigner: Box<dyn FileSplitAssigner>,
    ) -> Self {
        Self {
            context,
            split_assigner,
        }
    }
}

impl SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>
    for StaticFileSplitEnumerator
{
    fn start(&mut self) {
        // no resources to start
    }

    fn close(&mut self) -> io::Result<()> {
        // no resources to close
        Ok(())
    }

    fn add_reader(&mut self, _subtask_id: usize) {
        // this source is purely lazy-pull-based, nothing to do upon registration
    }

    fn handle_split_request(&mut self, subtask: usize, hostname: Option<&str>) {
        if !self.context.registered_readers().contains_key(&subtask) {
            // reader failed between sending the request and now. skip this request.
            return;
        }
        match self.split_assigner.get_next(hostname) {
            Some(split) => self.context.assign_split(split, subtask),
            None => self.context.signal_no_more_splits(subtask),
        }
    }

    fn handle_source_event(&mut self, _subtask_id: usize, _source_event: Box<dyn SourceEvent>) {
        // Java logs "Received unrecognized event"; no logging facade is available.
    }

    fn add_splits_back(&mut self, splits: Vec<FileSourceSplit>, _subtask_id: usize) {
        self.split_assigner.add_splits(splits);
    }

    fn snapshot_state(
        &mut self,
        _checkpoint_id: u64,
    ) -> Result<PendingSplitsCheckpoint<FileSourceSplit>, SourceError> {
        Ok(PendingSplitsCheckpoint::from_collection_snapshot(
            &self.split_assigner.remaining_splits(),
        ))
    }
}
