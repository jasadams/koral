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
// Modified for Koral from flink-connector-files impl/FileRecords.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::reader::RecordIterator;
use crate::util::RecordAndPosition;
use koral_connector_base::source::RecordsWithSplitIds;
use std::collections::HashSet;

/// Flink `FileRecords`: the batch of records of one split, or the notice that a split
/// finished, handed from the fetcher to the reader.
pub struct FileRecords<T> {
    split_id: Option<String>,
    /// The id `next_split` returned, kept so it can be borrowed.
    returned_split_id: Option<String>,
    records_for_split: Option<Box<dyn RecordIterator<T>>>,
    /// Whether the records belong to the split `next_split` returned last.
    records_for_split_current: bool,
    finished_splits: HashSet<String>,
}

impl<T> FileRecords<T> {
    /// `forRecords`: the records of a split.
    pub fn for_records(
        split_id: impl Into<String>,
        records_for_split: Box<dyn RecordIterator<T>>,
    ) -> Self {
        Self {
            split_id: Some(split_id.into()),
            returned_split_id: None,
            records_for_split: Some(records_for_split),
            records_for_split_current: false,
            finished_splits: HashSet::new(),
        }
    }

    /// `finishedSplit`: the notice that a split has no more records.
    pub fn finished_split(split_id: impl Into<String>) -> Self {
        Self {
            split_id: None,
            returned_split_id: None,
            records_for_split: None,
            records_for_split_current: false,
            finished_splits: HashSet::from([split_id.into()]),
        }
    }
}

impl<T: Send> RecordsWithSplitIds<RecordAndPosition<T>> for FileRecords<T> {
    fn next_split(&mut self) -> Option<&str> {
        self.returned_split_id = self.split_id.take();
        self.records_for_split_current = self.returned_split_id.is_some();
        self.returned_split_id.as_deref()
    }

    /// # Panics
    ///
    /// Panics when no split is current, like Java's `IllegalStateException`.
    fn next_record_from_split(&mut self) -> Option<RecordAndPosition<T>> {
        assert!(self.records_for_split_current, "IllegalStateException");
        self.records_for_split
            .as_mut()
            .and_then(|records| records.next())
    }

    fn finished_splits(&self) -> &HashSet<String> {
        &self.finished_splits
    }

    fn recycle(&mut self) {
        if let Some(records) = self.records_for_split.as_mut() {
            records.release_batch();
        }
    }
}
