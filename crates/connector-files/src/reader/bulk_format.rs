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
// Modified for Koral from flink-connector-files reader/BulkFormat.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::split::AsFileSourceSplit;
use crate::util::{Closeable, RecordAndPosition};
use koral_connector_api::config::Configuration;
use std::io;

/// Flink `BulkFormat.RecordIterator`: the records of one batch.
///
/// A batch is `Send` because it crosses from the fetcher thread to the reader.
pub trait RecordIterator<T>: Send {
    /// `next`: the next record of the batch, or `None` after the last one.
    fn next(&mut self) -> Option<RecordAndPosition<T>>;

    /// `releaseBatch`: signals that the batch is no longer used.
    fn release_batch(&mut self);
}

/// Flink `BulkFormat.Reader`: reads batches of records.
pub trait BulkFormatReader<T>: Closeable + Send {
    /// `readBatch`: the next batch, or `None` at the end of the split.
    fn read_batch(&mut self) -> io::Result<Option<Box<dyn RecordIterator<T>>>>;
}

/// Flink `BulkFormat`: reads batches of records from the splits of a file source.
///
/// Flink's `ResultTypeQueryable#getProducedType` is not part of the trait: Koral has no
/// `TypeInformation`; the record type is the type parameter.
pub trait BulkFormat<T, SplitT: AsFileSourceSplit>: Send + Sync {
    /// `createReader`: a reader for the split, from its start.
    fn create_reader(
        &self,
        config: &Configuration,
        split: &SplitT,
    ) -> io::Result<Box<dyn BulkFormatReader<T>>>;

    /// `restoreReader`: a reader positioned at the split's checkpointed position.
    fn restore_reader(
        &self,
        config: &Configuration,
        split: &SplitT,
    ) -> io::Result<Box<dyn BulkFormatReader<T>>>;

    /// `isSplittable`.
    fn is_splittable(&self) -> bool;
}
