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
// Modified for Koral from flink-connector-files file/sink/writer/FileWriterBucket.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `FileWriterBucket`: the part files of one bucket.

use super::FileWriterBucketState;
use crate::sink::FileSinkCommittable;
use crate::sink::filesystem::{
    BucketWriter, InProgressFileRecoverable, InProgressFileWriter, OutputFileConfig,
    PendingFileRecoverable, RollingPolicy,
};
use koral_connector_api::fs::Path;
use koral_connector_api::util::random_uuid_string;
use std::io;
use std::sync::Arc;

/// Flink `FileWriterBucket<IN>`.
pub struct FileWriterBucket<IN> {
    bucket_id: String,
    bucket_path: Path,
    bucket_writer: Arc<dyn BucketWriter<IN, String>>,
    rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
    output_file_config: OutputFileConfig,
    unique_id: String,
    pending_files: Vec<Arc<dyn PendingFileRecoverable>>,
    part_counter: i64,
    in_progress_file_to_cleanup: Option<Arc<dyn InProgressFileRecoverable>>,
    in_progress_part: Option<Box<dyn InProgressFileWriter<IN, String>>>,
}

impl<IN> FileWriterBucket<IN> {
    fn construct(
        bucket_id: String,
        bucket_path: Path,
        bucket_writer: Arc<dyn BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
        output_file_config: OutputFileConfig,
    ) -> Self {
        Self {
            bucket_id,
            bucket_path,
            bucket_writer,
            rolling_policy,
            output_file_config,
            unique_id: random_uuid_string(),
            pending_files: Vec::new(),
            part_counter: 0,
            in_progress_file_to_cleanup: None,
            in_progress_part: None,
        }
    }

    /// `getNew`.
    pub fn get_new(
        bucket_id: String,
        bucket_path: Path,
        bucket_writer: Arc<dyn BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
        output_file_config: OutputFileConfig,
    ) -> Self {
        Self::construct(
            bucket_id,
            bucket_path,
            bucket_writer,
            rolling_policy,
            output_file_config,
        )
    }

    /// `restore`.
    pub fn restore(
        bucket_writer: Arc<dyn BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
        bucket_state: &FileWriterBucketState,
        output_file_config: OutputFileConfig,
    ) -> io::Result<Self> {
        let mut bucket = Self::construct(
            bucket_state.get_bucket_id().to_owned(),
            bucket_state.get_bucket_path().clone(),
            bucket_writer,
            rolling_policy,
            output_file_config,
        );
        bucket.restore_in_progress_file(bucket_state)?;
        bucket.cache_recovered_pending_files(bucket_state);
        Ok(bucket)
    }

    fn restore_in_progress_file(&mut self, state: &FileWriterBucketState) -> io::Result<()> {
        let Some(in_progress_file_recoverable) = state.get_in_progress_file_recoverable() else {
            return Ok(());
        };
        // Flink asks the properties again for every restored bucket.
        if self.bucket_writer.get_properties().supports_resume() {
            self.in_progress_part = Some(self.bucket_writer.resume_in_progress_file_from(
                &self.bucket_id,
                in_progress_file_recoverable.as_ref(),
                state.get_in_progress_file_creation_time(),
            )?);
        } else {
            let pending: Arc<dyn InProgressFileRecoverable> =
                Arc::clone(in_progress_file_recoverable);
            self.pending_files.push(upcast(pending));
        }
        Ok(())
    }

    fn cache_recovered_pending_files(&mut self, state: &FileWriterBucketState) {
        for restored_pending_recoverables in state
            .get_pending_file_recoverables_per_checkpoint()
            .values()
        {
            self.pending_files
                .extend(restored_pending_recoverables.iter().cloned());
        }
    }

    /// `getBucketId`.
    pub fn get_bucket_id(&self) -> &str {
        &self.bucket_id
    }

    /// `getBucketPath`.
    pub fn get_bucket_path(&self) -> &Path {
        &self.bucket_path
    }

    /// `getPartCounter`.
    pub fn get_part_counter(&self) -> i64 {
        self.part_counter
    }

    /// `isActive`.
    pub fn is_active(&self) -> bool {
        self.in_progress_part.is_some()
            || self.in_progress_file_to_cleanup.is_some()
            || !self.pending_files.is_empty()
    }

    /// `merge`: takes over the files of another bucket with the same path. Panics where Java's
    /// `checkState` throws.
    pub fn merge(&mut self, mut bucket: FileWriterBucket<IN>) -> io::Result<()> {
        assert!(
            bucket.bucket_path == self.bucket_path,
            "java.lang.IllegalStateException"
        );
        bucket.close_part_file()?;
        self.pending_files.append(&mut bucket.pending_files);
        Ok(())
    }

    /// `write`.
    pub fn write(&mut self, element: &IN, current_time: i64) -> io::Result<()> {
        let roll = match &self.in_progress_part {
            None => true,
            Some(part) => self
                .rolling_policy
                .should_roll_on_event(part.as_ref(), element)?,
        };
        if roll {
            let part = self.roll_part_file(current_time)?;
            self.in_progress_part = Some(part);
        }
        self.in_progress_part
            .as_mut()
            .expect("a part file is open")
            .write(element, current_time)
    }

    /// `prepareCommit`.
    pub fn prepare_commit(&mut self, end_of_input: bool) -> io::Result<Vec<FileSinkCommittable>> {
        let roll = match &self.in_progress_part {
            // The policy is asked first, as in Flink, so that its effects and errors are seen
            // at the end of the input too.
            Some(part) => {
                self.rolling_policy
                    .should_roll_on_checkpoint(part.as_ref())?
                    || end_of_input
            }
            None => false,
        };
        if roll {
            self.close_part_file()?;
        }
        let mut committables: Vec<FileSinkCommittable> = self
            .pending_files
            .drain(..)
            .map(|pending_file| {
                FileSinkCommittable::for_pending_file(&self.bucket_id, pending_file)
            })
            .collect();
        if let Some(in_progress_file_to_cleanup) = self.in_progress_file_to_cleanup.take() {
            committables.push(FileSinkCommittable::for_in_progress_file_to_cleanup(
                &self.bucket_id,
                in_progress_file_to_cleanup,
            ));
        }
        Ok(committables)
    }

    /// `snapshotState`.
    pub fn snapshot_state(&mut self) -> io::Result<FileWriterBucketState> {
        let mut in_progress_file_recoverable = None;
        let mut in_progress_file_creation_time = i64::MAX;
        if let Some(part) = &mut self.in_progress_part {
            let recoverable = part.persist()?;
            self.in_progress_file_to_cleanup = Some(Arc::clone(&recoverable));
            in_progress_file_recoverable = Some(recoverable);
            in_progress_file_creation_time = part.get_creation_time();
        }
        Ok(FileWriterBucketState::new(
            self.bucket_id.clone(),
            self.bucket_path.clone(),
            in_progress_file_creation_time,
            in_progress_file_recoverable,
        ))
    }

    /// `onProcessingTime`.
    pub fn on_processing_time(&mut self, timestamp: i64) -> io::Result<()> {
        let roll = match &self.in_progress_part {
            Some(part) => self
                .rolling_policy
                .should_roll_on_processing_time(part.as_ref(), timestamp)?,
            None => false,
        };
        if roll {
            self.close_part_file()?;
        }
        Ok(())
    }

    fn roll_part_file(
        &mut self,
        current_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, String>>> {
        self.close_part_file()?;
        let part_file_path = self.assemble_new_part_path()?;
        self.bucket_writer
            .open_new_in_progress_file(&self.bucket_id, &part_file_path, current_time)
    }

    fn assemble_new_part_path(&mut self) -> io::Result<Path> {
        let current_part_counter = self.part_counter;
        self.part_counter += 1;
        Ok(Path::with_child(
            &self.bucket_path,
            &format!(
                "{}-{}-{}{}",
                self.output_file_config.get_part_prefix(),
                self.unique_id,
                current_part_counter,
                self.output_file_config.get_part_suffix()
            ),
        )?)
    }

    fn close_part_file(&mut self) -> io::Result<()> {
        if let Some(part) = &mut self.in_progress_part {
            let pending_file_recoverable = part.close_for_commit()?;
            self.pending_files.push(pending_file_recoverable);
            self.in_progress_part = None;
        }
        Ok(())
    }

    /// `disposePartFile`.
    pub fn dispose_part_file(&mut self) {
        if let Some(part) = &mut self.in_progress_part {
            part.dispose();
        }
    }

    /// `getUniqueId`.
    pub fn get_unique_id(&self) -> &str {
        &self.unique_id
    }

    /// `getInProgressPart`.
    pub fn get_in_progress_part(&self) -> Option<&dyn InProgressFileWriter<IN, String>> {
        self.in_progress_part.as_deref()
    }

    /// `getPendingFiles`.
    pub fn get_pending_files(&self) -> &[Arc<dyn PendingFileRecoverable>] {
        &self.pending_files
    }
}

/// An in-progress file recoverable as the pending file recoverable it is, as Java's
/// `InProgressFileRecoverable extends PendingFileRecoverable` lets it be.
fn upcast(recoverable: Arc<dyn InProgressFileRecoverable>) -> Arc<dyn PendingFileRecoverable> {
    recoverable
}
