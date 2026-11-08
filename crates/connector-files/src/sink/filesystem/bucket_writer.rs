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
// BucketWriter.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `BucketWriter`: opens, resumes and recovers part files.

use super::{
    InProgressFileRecoverable, InProgressFileWriter, PendingFileRecoverable, WriterProperties,
};
use koral_connector_api::fs::Path;
use std::io;

/// Flink `BucketWriter.PendingFile`: a closed part file that is published by a commit.
pub trait PendingFile {
    /// `commit`.
    fn commit(&self) -> io::Result<()>;

    /// `commitAfterRecovery`: the commit may already have happened.
    fn commit_after_recovery(&self) -> io::Result<()>;
}

/// Flink `BucketWriter<IN, BucketID>`.
///
/// Flink's `openNewCompactingFile` belongs to compaction, which is deferred, and is not ported.
pub trait BucketWriter<IN, BucketId>: Send + Sync {
    /// `openNewInProgressFile`.
    fn open_new_in_progress_file(
        &self,
        bucket_id: &BucketId,
        path: &Path,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>>;

    /// `resumeInProgressFileFrom`.
    fn resume_in_progress_file_from(
        &self,
        bucket_id: &BucketId,
        in_progress_file_snapshot: &dyn InProgressFileRecoverable,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>>;

    /// `getProperties`.
    fn get_properties(&self) -> WriterProperties;

    /// `recoverPendingFile`. Panics for a recoverable of another writer, where Java throws
    /// `IllegalArgumentException`.
    fn recover_pending_file(
        &self,
        pending_file_recoverable: &dyn PendingFileRecoverable,
    ) -> io::Result<Box<dyn PendingFile>>;

    /// `cleanupInProgressFileRecoverable`.
    fn cleanup_in_progress_file_recoverable(
        &self,
        in_progress_file_recoverable: &dyn InProgressFileRecoverable,
    ) -> io::Result<bool>;
}
