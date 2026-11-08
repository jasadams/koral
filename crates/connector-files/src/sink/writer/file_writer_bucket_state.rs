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
// Modified for Koral from flink-connector-files file/sink/writer/{FileWriterBucketState,
// FileWriterBucketStateSerializer}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `FileWriterBucketState` and its serializer.

use crate::sink::filesystem::{
    InProgressFileRecoverable, InProgressFileRecoverableSerializer,
    OutputStreamBasedInProgressFileRecoverable,
    OutputStreamBasedInProgressFileRecoverableSerializer, OutputStreamBasedPendingFileRecoverable,
    OutputStreamBasedPendingFileRecoverableSerializer, PendingFileRecoverable,
    PendingFileRecoverableSerializer, SimpleVersionedStringSerializer,
};
use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use koral_connector_api::fs::Path;
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::sync::Arc;

/// Flink `FileWriterBucketState`: what a bucket keeps across a restart.
///
/// Flink keeps the pending files of old versions in a `HashMap` by checkpoint id, whose
/// iteration order is unspecified; the map here is ordered by checkpoint id.
#[derive(Clone)]
pub struct FileWriterBucketState {
    bucket_id: String,
    bucket_path: Path,
    in_progress_file_creation_time: i64,
    in_progress_file_recoverable: Option<Arc<dyn InProgressFileRecoverable>>,
    pending_file_recoverables_per_checkpoint: BTreeMap<i64, Vec<Arc<dyn PendingFileRecoverable>>>,
}

impl FileWriterBucketState {
    /// The constructor without pending files of old versions.
    pub fn new(
        bucket_id: impl Into<String>,
        bucket_path: Path,
        in_progress_file_creation_time: i64,
        in_progress_file_recoverable: Option<Arc<dyn InProgressFileRecoverable>>,
    ) -> Self {
        Self::with_pending_file_recoverables(
            bucket_id,
            bucket_path,
            in_progress_file_creation_time,
            in_progress_file_recoverable,
            BTreeMap::new(),
        )
    }

    /// The constructor with the pending files of old versions, by checkpoint id.
    pub fn with_pending_file_recoverables(
        bucket_id: impl Into<String>,
        bucket_path: Path,
        in_progress_file_creation_time: i64,
        in_progress_file_recoverable: Option<Arc<dyn InProgressFileRecoverable>>,
        pending_file_recoverables_per_checkpoint: BTreeMap<
            i64,
            Vec<Arc<dyn PendingFileRecoverable>>,
        >,
    ) -> Self {
        Self {
            bucket_id: bucket_id.into(),
            bucket_path,
            in_progress_file_creation_time,
            in_progress_file_recoverable,
            pending_file_recoverables_per_checkpoint,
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

    /// `getInProgressFileCreationTime`.
    pub fn get_in_progress_file_creation_time(&self) -> i64 {
        self.in_progress_file_creation_time
    }

    /// `getInProgressFileRecoverable`.
    pub fn get_in_progress_file_recoverable(&self) -> Option<&Arc<dyn InProgressFileRecoverable>> {
        self.in_progress_file_recoverable.as_ref()
    }

    /// `hasInProgressFileRecoverable`.
    pub fn has_in_progress_file_recoverable(&self) -> bool {
        self.in_progress_file_recoverable.is_some()
    }

    /// `getPendingFileRecoverablesPerCheckpoint`.
    pub fn get_pending_file_recoverables_per_checkpoint(
        &self,
    ) -> &BTreeMap<i64, Vec<Arc<dyn PendingFileRecoverable>>> {
        &self.pending_file_recoverables_per_checkpoint
    }
}

impl fmt::Display for FileWriterBucketState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "BucketState for bucketId={} and bucketPath={}",
            self.bucket_id, self.bucket_path
        )?;
        if self.has_in_progress_file_recoverable() {
            write!(
                formatter,
                ", has open part file created @ {}",
                self.in_progress_file_creation_time
            )?;
        }
        if !self.pending_file_recoverables_per_checkpoint.is_empty() {
            formatter.write_str(", has pending files for checkpoints: {")?;
            for checkpoint_id in self.pending_file_recoverables_per_checkpoint.keys() {
                write!(formatter, "{checkpoint_id} ")?;
            }
            formatter.write_str("}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for FileWriterBucketState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

/// The function that reads a pending file recoverable of an old state version.
type PendingFileParser<'a> = dyn Fn(i32, &[u8]) -> io::Result<Arc<dyn PendingFileRecoverable>> + 'a;

/// Flink `FileWriterBucketStateSerializer`: version 3.
pub struct FileWriterBucketStateSerializer {
    in_progress_file_recoverable_serializer: InProgressFileRecoverableSerializer,
    pending_file_recoverable_serializer: PendingFileRecoverableSerializer,
}

impl FileWriterBucketStateSerializer {
    const MAGIC_NUMBER: i32 = 0x1e764b79;

    /// The constructor.
    pub fn new(
        in_progress_file_recoverable_serializer: InProgressFileRecoverableSerializer,
        pending_file_recoverable_serializer: PendingFileRecoverableSerializer,
    ) -> Self {
        Self {
            in_progress_file_recoverable_serializer,
            pending_file_recoverable_serializer,
        }
    }

    fn validate_magic_number(input: &mut DataInputDeserializer<'_>) -> io::Result<()> {
        let magic_number = input.read_int()?;
        if magic_number != Self::MAGIC_NUMBER {
            return Err(io::Error::other(format!(
                "Corrupt data: Unexpected magic number {:08X}",
                magic_number as u32
            )));
        }
        Ok(())
    }

    /// `getResumableSerializer`: the cast of Java's `(OutputStreamBasedInProgressFile
    /// RecoverableSerializer)`, a `ClassCastException` for the serializer of another writer.
    fn get_resumable_serializer(&self) -> koral_connector_api::fs::ResumeRecoverableSerializer {
        self.in_progress_file_recoverable_serializer
            .as_any()
            .downcast_ref::<OutputStreamBasedInProgressFileRecoverableSerializer>()
            .unwrap_or_else(|| panic!("java.lang.ClassCastException"))
            .get_resume_serializer()
    }

    /// `getCommitableSerializer`.
    fn get_commitable_serializer(&self) -> koral_connector_api::fs::CommitRecoverableSerializer {
        self.pending_file_recoverable_serializer
            .as_any()
            .downcast_ref::<OutputStreamBasedPendingFileRecoverableSerializer>()
            .unwrap_or_else(|| panic!("java.lang.ClassCastException"))
            .get_commit_serializer()
    }

    /// `internalDeserialize`.
    fn internal_deserialize(
        input: &mut DataInputDeserializer<'_>,
        in_progress_file_parser: &dyn Fn(
            &mut DataInputDeserializer<'_>,
        ) -> io::Result<Arc<dyn InProgressFileRecoverable>>,
        pending_file_parser: Option<&PendingFileParser<'_>>,
    ) -> io::Result<FileWriterBucketState> {
        let bucket_id = SimpleVersionedSerialization::read_version_and_deserialize_from(
            &SimpleVersionedStringSerializer,
            input,
        )?;
        let bucket_path = input.read_utf()?;
        let creation_time = input.read_long()?;
        let current = if input.read_boolean()? {
            Some(in_progress_file_parser(input)?)
        } else {
            None
        };
        let mut pending_file_recoverables_per_checkpoint = BTreeMap::new();
        if let Some(pending_file_parser) = pending_file_parser {
            let pending_file_recoverable_serializer_version = input.read_int()?;
            let num_checkpoints = input.read_int()?;
            for _ in 0..num_checkpoints {
                let checkpoint_id = input.read_long()?;
                let number_of_pending_file_recoverables = input.read_int()?;
                // `new ArrayList<>(n)` refuses a negative capacity.
                if number_of_pending_file_recoverables < 0 {
                    return Err(io::Error::other(format!(
                        "java.lang.IllegalArgumentException: Illegal Capacity: {number_of_pending_file_recoverables}"
                    )));
                }
                let mut pending_file_recoverables = Vec::new();
                for _ in 0..number_of_pending_file_recoverables {
                    let length = input.read_int()?;
                    let length = usize::try_from(length).map_err(|_| {
                        io::Error::other(format!("java.lang.NegativeArraySizeException: {length}"))
                    })?;
                    let bytes = input.read_fully(length)?;
                    pending_file_recoverables.push(pending_file_parser(
                        pending_file_recoverable_serializer_version,
                        &bytes,
                    )?);
                }
                pending_file_recoverables_per_checkpoint
                    .insert(checkpoint_id, pending_file_recoverables);
            }
        }
        Ok(FileWriterBucketState::with_pending_file_recoverables(
            bucket_id,
            Path::new(&bucket_path)?,
            creation_time,
            current,
            pending_file_recoverables_per_checkpoint,
        ))
    }
}

impl SimpleVersionedSerializer<FileWriterBucketState> for FileWriterBucketStateSerializer {
    fn version(&self) -> i32 {
        3
    }

    fn serialize(&self, state: &FileWriterBucketState) -> io::Result<Vec<u8>> {
        let mut out = DataOutputSerializer::new();
        out.write_int(Self::MAGIC_NUMBER);
        SimpleVersionedSerialization::write_version_and_serialize_to(
            &SimpleVersionedStringSerializer,
            &state.get_bucket_id().to_owned(),
            &mut out,
        )?;
        out.write_utf(&state.get_bucket_path().to_string())?;
        out.write_long(state.get_in_progress_file_creation_time());
        match state.get_in_progress_file_recoverable() {
            Some(in_progress_file_recoverable) => {
                out.write_boolean(true);
                SimpleVersionedSerialization::write_version_and_serialize_to(
                    self.in_progress_file_recoverable_serializer.as_ref(),
                    in_progress_file_recoverable,
                    &mut out,
                )?;
            }
            None => out.write_boolean(false),
        }
        Ok(out.into_vec())
    }

    fn deserialize(&self, version: i32, serialized: &[u8]) -> io::Result<FileWriterBucketState> {
        let mut input = DataInputDeserializer::new(serialized);
        match version {
            1 => {
                Self::validate_magic_number(&mut input)?;
                let commitable_serializer = self.get_commitable_serializer();
                let resumable_serializer = self.get_resumable_serializer();
                Self::internal_deserialize(
                    &mut input,
                    &|input| {
                        let resume =
                            SimpleVersionedSerialization::read_version_and_deserialize_from(
                                resumable_serializer.as_ref(),
                                input,
                            )?;
                        Ok(Arc::new(OutputStreamBasedInProgressFileRecoverable::new(
                            resume, None,
                        )))
                    },
                    Some(&|version, bytes| {
                        Ok(Arc::new(OutputStreamBasedPendingFileRecoverable::new(
                            commitable_serializer.deserialize(version, bytes)?,
                            None,
                            -1,
                        )))
                    }),
                )
            }
            2 => {
                Self::validate_magic_number(&mut input)?;
                Self::internal_deserialize(
                    &mut input,
                    &|input| {
                        SimpleVersionedSerialization::read_version_and_deserialize_from(
                            self.in_progress_file_recoverable_serializer.as_ref(),
                            input,
                        )
                    },
                    Some(&|version, bytes| {
                        self.pending_file_recoverable_serializer
                            .deserialize(version, bytes)
                    }),
                )
            }
            3 => {
                Self::validate_magic_number(&mut input)?;
                Self::internal_deserialize(
                    &mut input,
                    &|input| {
                        SimpleVersionedSerialization::read_version_and_deserialize_from(
                            self.in_progress_file_recoverable_serializer.as_ref(),
                            input,
                        )
                    },
                    None,
                )
            }
            _ => Err(io::Error::other(format!(
                "Unrecognized version or corrupt state: {version}"
            ))),
        }
    }
}
