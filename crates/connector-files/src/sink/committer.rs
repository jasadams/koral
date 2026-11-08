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
// Modified for Koral from flink-connector-files file/sink/committer/FileCommitter.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `FileCommitter`: publishes the part files that the writers closed.

use super::{FileSinkCommittable, FileSinkCommittableSerializer};
use crate::sink::filesystem::BucketWriter;
use koral_connector_api::fs::FileSystem;
use koral_connector_api::io::SimpleVersionedSerialization;
use koral_connector_api::sink::{CommitRequest, Committer, SinkError};
use std::sync::Arc;

/// Flink `FileCommitter`.
///
/// Flink's committer receives `CommitRequest<FileSinkCommittable>`; the Koral committer
/// contract carries the serialized committable, so [`FileCommitter::commit_committable`] is
/// Flink's per-request body and the [`Committer`] implementation decodes each request with
/// [`FileSinkCommittableSerializer`], versioned as the writer wrote it.
pub struct FileCommitter<IN> {
    bucket_writer: Arc<dyn BucketWriter<IN, String>>,
    serializer: FileSinkCommittableSerializer,
}

impl<IN> FileCommitter<IN> {
    /// The constructor.
    pub fn new(bucket_writer: Arc<dyn BucketWriter<IN, String>>) -> Self {
        let properties = bucket_writer.get_properties();
        let serializer = FileSinkCommittableSerializer::new(
            properties.get_pending_file_recoverable_serializer(),
            properties.get_in_progress_file_recoverable_serializer(),
        );
        Self {
            bucket_writer,
            serializer,
        }
    }

    /// The body of `commit` for one request.
    pub fn commit_committable(&self, committable: &FileSinkCommittable) -> std::io::Result<()> {
        if let Some(pending_file) = committable.get_pending_file() {
            self.bucket_writer
                .recover_pending_file(pending_file.as_ref())?
                .commit_after_recovery()?;
        }
        if let Some(in_progress_file) = committable.get_in_progress_file_to_cleanup() {
            self.bucket_writer
                .cleanup_in_progress_file_recoverable(in_progress_file.as_ref())?;
        }
        if let Some(committed_file_to_cleanup) = committable.get_compacted_file_to_cleanup() {
            // A failure to remove a compacted file is not an error: the file remains and is
            // not visible.
            let _ = <dyn FileSystem>::get(committed_file_to_cleanup.to_uri())
                .and_then(|file_system| file_system.delete(committed_file_to_cleanup, false));
        }
        Ok(())
    }
}

impl<IN: 'static> Committer for FileCommitter<IN> {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        for request in requests.iter() {
            let committable = SimpleVersionedSerialization::read_version_and_deserialize(
                &self.serializer,
                request.committable(),
            )?;
            self.commit_committable(&committable)?;
        }
        Ok(())
    }
}
