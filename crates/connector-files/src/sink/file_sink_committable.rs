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
// Modified for Koral from flink-connector-files file/sink/{FileSinkCommittable,
// FileSinkCommittableSerializer}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `FileSinkCommittable` and its serializer.

use crate::sink::filesystem::{
    InProgressFileRecoverable, InProgressFileRecoverableSerializer, PendingFileRecoverable,
    PendingFileRecoverableSerializer,
};
use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use koral_connector_api::fs::Path;
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use std::fmt;
use std::io;
use std::sync::Arc;

/// Flink `FileSinkCommittable`: what a committer does for one file of a bucket: commit a
/// pending file, clean up an in-progress file, or clean up a compacted file.
///
/// Only one of the three is set by the constructors. Java's class is `Serializable`; this one is
/// serialized by [`FileSinkCommittableSerializer`].
#[derive(Clone)]
pub struct FileSinkCommittable {
    bucket_id: String,
    pending_file: Option<Arc<dyn PendingFileRecoverable>>,
    in_progress_file_to_cleanup: Option<Arc<dyn InProgressFileRecoverable>>,
    compacted_file_to_cleanup: Option<Path>,
}

impl FileSinkCommittable {
    /// The constructor of a committable that commits a pending file.
    pub fn for_pending_file(
        bucket_id: impl Into<String>,
        pending_file: Arc<dyn PendingFileRecoverable>,
    ) -> Self {
        Self {
            bucket_id: bucket_id.into(),
            pending_file: Some(pending_file),
            in_progress_file_to_cleanup: None,
            compacted_file_to_cleanup: None,
        }
    }

    /// The constructor of a committable that cleans up an in-progress file.
    pub fn for_in_progress_file_to_cleanup(
        bucket_id: impl Into<String>,
        in_progress_file_to_cleanup: Arc<dyn InProgressFileRecoverable>,
    ) -> Self {
        Self {
            bucket_id: bucket_id.into(),
            pending_file: None,
            in_progress_file_to_cleanup: Some(in_progress_file_to_cleanup),
            compacted_file_to_cleanup: None,
        }
    }

    /// The constructor of a committable that cleans up a compacted file.
    pub fn for_compacted_file_to_cleanup(
        bucket_id: impl Into<String>,
        compacted_file_to_cleanup: Path,
    ) -> Self {
        Self {
            bucket_id: bucket_id.into(),
            pending_file: None,
            in_progress_file_to_cleanup: None,
            compacted_file_to_cleanup: Some(compacted_file_to_cleanup),
        }
    }

    /// Flink's package-private constructor with all three.
    pub(crate) fn new(
        bucket_id: String,
        pending_file: Option<Arc<dyn PendingFileRecoverable>>,
        in_progress_file_to_cleanup: Option<Arc<dyn InProgressFileRecoverable>>,
        compacted_file_to_cleanup: Option<Path>,
    ) -> Self {
        Self {
            bucket_id,
            pending_file,
            in_progress_file_to_cleanup,
            compacted_file_to_cleanup,
        }
    }

    /// `getBucketId`.
    pub fn get_bucket_id(&self) -> &str {
        &self.bucket_id
    }

    /// `hasPendingFile`.
    pub fn has_pending_file(&self) -> bool {
        self.pending_file.is_some()
    }

    /// `getPendingFile`.
    pub fn get_pending_file(&self) -> Option<&Arc<dyn PendingFileRecoverable>> {
        self.pending_file.as_ref()
    }

    /// `hasInProgressFileToCleanup`.
    pub fn has_in_progress_file_to_cleanup(&self) -> bool {
        self.in_progress_file_to_cleanup.is_some()
    }

    /// `getInProgressFileToCleanup`.
    pub fn get_in_progress_file_to_cleanup(&self) -> Option<&Arc<dyn InProgressFileRecoverable>> {
        self.in_progress_file_to_cleanup.as_ref()
    }

    /// `hasCompactedFileToCleanup`.
    pub fn has_compacted_file_to_cleanup(&self) -> bool {
        self.compacted_file_to_cleanup.is_some()
    }

    /// `getCompactedFileToCleanup`.
    pub fn get_compacted_file_to_cleanup(&self) -> Option<&Path> {
        self.compacted_file_to_cleanup.as_ref()
    }
}

impl PartialEq for FileSinkCommittable {
    fn eq(&self, other: &Self) -> bool {
        fn same<T: ?Sized>(
            left: &Option<Arc<T>>,
            right: &Option<Arc<T>>,
            equals: impl Fn(&T, &T) -> bool,
        ) -> bool {
            match (left, right) {
                (None, None) => true,
                (Some(left), Some(right)) => equals(left, right),
                _ => false,
            }
        }
        self.bucket_id == other.bucket_id
            && same(&self.pending_file, &other.pending_file, |left, right| {
                left.equals(right)
            })
            && same(
                &self.in_progress_file_to_cleanup,
                &other.in_progress_file_to_cleanup,
                |left, right| {
                    let (left, right): (&dyn PendingFileRecoverable, &dyn PendingFileRecoverable) =
                        (left, right);
                    left.equals(right)
                },
            )
            && self.compacted_file_to_cleanup == other.compacted_file_to_cleanup
    }
}

impl fmt::Debug for FileSinkCommittable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "FileSinkCommittable{{bucketId='{}, pendingFile={:?}, inProgressFileToCleanup={:?}, \
             compactedFileToCleanup={:?}}}",
            self.bucket_id,
            self.pending_file,
            self.in_progress_file_to_cleanup,
            self.compacted_file_to_cleanup
        )
    }
}

/// Flink `FileSinkCommittableSerializer`: version 2.
pub struct FileSinkCommittableSerializer {
    pending_file_serializer: PendingFileRecoverableSerializer,
    in_progress_file_serializer: InProgressFileRecoverableSerializer,
}

impl FileSinkCommittableSerializer {
    const MAGIC_NUMBER: i32 = 0x1e765c80;

    /// The constructor.
    pub fn new(
        pending_file_serializer: PendingFileRecoverableSerializer,
        in_progress_file_serializer: InProgressFileRecoverableSerializer,
    ) -> Self {
        Self {
            pending_file_serializer,
            in_progress_file_serializer,
        }
    }

    fn read_pending(
        &self,
        input: &mut DataInputDeserializer<'_>,
    ) -> io::Result<Option<Arc<dyn PendingFileRecoverable>>> {
        if input.read_boolean()? {
            Ok(Some(
                SimpleVersionedSerialization::read_version_and_deserialize_from(
                    self.pending_file_serializer.as_ref(),
                    input,
                )?,
            ))
        } else {
            Ok(None)
        }
    }

    fn read_in_progress(
        &self,
        input: &mut DataInputDeserializer<'_>,
    ) -> io::Result<Option<Arc<dyn InProgressFileRecoverable>>> {
        if input.read_boolean()? {
            Ok(Some(
                SimpleVersionedSerialization::read_version_and_deserialize_from(
                    self.in_progress_file_serializer.as_ref(),
                    input,
                )?,
            ))
        } else {
            Ok(None)
        }
    }
}

fn validate_magic_number(input: &mut DataInputDeserializer<'_>) -> io::Result<()> {
    let magic_number = input.read_int()?;
    if magic_number != FileSinkCommittableSerializer::MAGIC_NUMBER {
        return Err(io::Error::other(format!(
            "Corrupt data: Unexpected magic number {:08X}",
            magic_number as u32
        )));
    }
    Ok(())
}

impl SimpleVersionedSerializer<FileSinkCommittable> for FileSinkCommittableSerializer {
    fn version(&self) -> i32 {
        2
    }

    fn serialize(&self, committable: &FileSinkCommittable) -> io::Result<Vec<u8>> {
        let mut out = DataOutputSerializer::new();
        out.write_int(Self::MAGIC_NUMBER);
        out.write_utf(committable.get_bucket_id())?;
        match committable.get_pending_file() {
            Some(pending_file) => {
                out.write_boolean(true);
                SimpleVersionedSerialization::write_version_and_serialize_to(
                    self.pending_file_serializer.as_ref(),
                    pending_file,
                    &mut out,
                )?;
            }
            None => out.write_boolean(false),
        }
        match committable.get_in_progress_file_to_cleanup() {
            Some(in_progress_file) => {
                out.write_boolean(true);
                SimpleVersionedSerialization::write_version_and_serialize_to(
                    self.in_progress_file_serializer.as_ref(),
                    in_progress_file,
                    &mut out,
                )?;
            }
            None => out.write_boolean(false),
        }
        match committable.get_compacted_file_to_cleanup() {
            Some(path) => {
                out.write_boolean(true);
                out.write_utf(&path.to_uri().to_uri_string())?;
            }
            None => out.write_boolean(false),
        }
        Ok(out.into_vec())
    }

    fn deserialize(&self, version: i32, serialized: &[u8]) -> io::Result<FileSinkCommittable> {
        let mut input = DataInputDeserializer::new(serialized);
        match version {
            1 => {
                validate_magic_number(&mut input)?;
                let pending_file = self.read_pending(&mut input)?;
                let in_progress_file_to_cleanup = self.read_in_progress(&mut input)?;
                Ok(FileSinkCommittable::new(
                    String::new(),
                    pending_file,
                    in_progress_file_to_cleanup,
                    None,
                ))
            }
            2 => {
                validate_magic_number(&mut input)?;
                let bucket_id = input.read_utf()?;
                let pending_file = self.read_pending(&mut input)?;
                let in_progress_file_to_cleanup = self.read_in_progress(&mut input)?;
                let compacted = if input.read_boolean()? {
                    Some(Path::new(&input.read_utf()?)?)
                } else {
                    None
                };
                Ok(FileSinkCommittable::new(
                    bucket_id,
                    pending_file,
                    in_progress_file_to_cleanup,
                    compacted,
                ))
            }
            _ => Err(io::Error::other(format!(
                "Unrecognized version or corrupt state: {version}"
            ))),
        }
    }
}
