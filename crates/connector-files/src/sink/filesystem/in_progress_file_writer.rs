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
// Modified for Koral from flink-file-sink-common streaming/api/functions/sink/filesystem/
// InProgressFileWriter.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `InProgressFileWriter` with its `PendingFileRecoverable` and `InProgressFileRecoverable`.

use super::PartFileInfo;
use koral_connector_api::fs::Path;
use std::any::Any;
use std::fmt::Debug;
use std::io;
use std::sync::Arc;

/// Flink `InProgressFileWriter.PendingFileRecoverable`: what committing a closed part file needs.
///
/// `as_any` is Java's `instanceof` and cast; `equals` is Java's `equals`.
pub trait PendingFileRecoverable: Send + Sync + Debug {
    /// `getPath`: the path the file is published at, if known.
    fn get_path(&self) -> Option<&Path>;

    /// `getSize`: the size of the file, or `-1` when it is not known.
    fn get_size(&self) -> i64;

    /// The recoverable as `Any`, for a bucket writer to downcast to its own type.
    fn as_any(&self) -> &dyn Any;

    /// Java's `equals`.
    fn equals(&self, other: &dyn PendingFileRecoverable) -> bool;
}

/// Flink `InProgressFileWriter.InProgressFileRecoverable`: what resuming an open part file
/// needs, which is also enough to commit it.
pub trait InProgressFileRecoverable: PendingFileRecoverable {}

/// Flink `InProgressFileWriter<IN, BucketID>`: writes the elements of one part file.
///
/// Flink's default `write(IN)` that reads the system clock belongs to the compaction
/// interfaces and is not ported.
pub trait InProgressFileWriter<IN, BucketId>: PartFileInfo<BucketId> {
    /// `write`: writes `element`, which was received at `current_time`.
    fn write(&mut self, element: &IN, current_time: i64) -> io::Result<()>;

    /// `persist`: makes what was written so far recoverable.
    fn persist(&mut self) -> io::Result<Arc<dyn InProgressFileRecoverable>>;

    /// `closeForCommit`: closes the file for a commit that the recoverable can finish.
    fn close_for_commit(&mut self) -> io::Result<Arc<dyn PendingFileRecoverable>>;

    /// `dispose`: releases the file without committing it.
    fn dispose(&mut self);
}
