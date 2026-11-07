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
// Modified for Koral from flink-connector-files PendingSplitsCheckpoint.java,
// PendingSplitsCheckpointSerializer.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::split::AsFileSourceSplit;
use koral_connector_api::fs::Path;
use koral_connector_api::io::SimpleVersionedSerializer;
use std::fmt;
use std::io;
use std::sync::{Arc, OnceLock};

/// Flink `PendingSplitsCheckpoint`: the splits an enumerator has not assigned and the
/// paths it has already processed.
#[derive(Debug)]
pub struct PendingSplitsCheckpoint<SplitT: AsFileSourceSplit> {
    splits: Vec<SplitT>,
    already_processed_paths: Vec<Path>,
    serialized_form_cache: OnceLock<Vec<u8>>,
}

impl<SplitT: AsFileSourceSplit> PendingSplitsCheckpoint<SplitT> {
    fn new(splits: Vec<SplitT>, already_processed_paths: Vec<Path>) -> Self {
        Self {
            splits,
            already_processed_paths,
            serialized_form_cache: OnceLock::new(),
        }
    }

    /// `getSplits`.
    pub fn get_splits(&self) -> &[SplitT] {
        &self.splits
    }

    /// `getAlreadyProcessedPaths`.
    pub fn get_already_processed_paths(&self) -> &[Path] {
        &self.already_processed_paths
    }

    /// `fromCollectionSnapshot(splits)`: a copy of the splits and no processed paths.
    pub fn from_collection_snapshot(splits: &[SplitT]) -> Self {
        Self::new(splits.to_vec(), Vec::new())
    }

    /// `fromCollectionSnapshot(splits, alreadyProcessedPaths)`.
    pub fn from_collection_snapshot_with_paths(
        splits: &[SplitT],
        already_processed_paths: &[Path],
    ) -> Self {
        Self::new(splits.to_vec(), already_processed_paths.to_vec())
    }

    /// `reusingCollection`: takes the collections without copying them.
    pub(crate) fn reusing_collection(
        splits: Vec<SplitT>,
        already_processed_paths: Vec<Path>,
    ) -> Self {
        Self::new(splits, already_processed_paths)
    }
}

impl<SplitT: AsFileSourceSplit + fmt::Display> fmt::Display for PendingSplitsCheckpoint<SplitT> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let list = |items: Vec<String>| format!("[{}]", items.join(", "));
        write!(
            formatter,
            "PendingSplitsCheckpoint:\n\t\t Pending Splits: {}\n\t\t Processed Paths: {}\n",
            list(self.splits.iter().map(ToString::to_string).collect()),
            list(
                self.already_processed_paths
                    .iter()
                    .map(ToString::to_string)
                    .collect()
            ),
        )
    }
}

const VERSION: i32 = 1;
const VERSION_1_MAGIC_NUMBER: u32 = 0xDEAD_BEEF;

/// Flink `PendingSplitsCheckpointSerializer`.
pub struct PendingSplitsCheckpointSerializer<SplitT: AsFileSourceSplit> {
    split_serializer: Arc<dyn SimpleVersionedSerializer<SplitT> + Send + Sync>,
}

impl<SplitT: AsFileSourceSplit> PendingSplitsCheckpointSerializer<SplitT> {
    /// A serializer that stores splits with `split_serializer`.
    pub fn new(split_serializer: Arc<dyn SimpleVersionedSerializer<SplitT> + Send + Sync>) -> Self {
        Self { split_serializer }
    }
}

fn length_field(length: usize) -> io::Result<[u8; 4]> {
    i32::try_from(length)
        .map(i32::to_le_bytes)
        .map_err(|_| io::Error::other("a serialized part exceeds the i32 length field"))
}

impl<SplitT: AsFileSourceSplit> SimpleVersionedSerializer<PendingSplitsCheckpoint<SplitT>>
    for PendingSplitsCheckpointSerializer<SplitT>
{
    fn version(&self) -> i32 {
        VERSION
    }

    fn serialize(&self, checkpoint: &PendingSplitsCheckpoint<SplitT>) -> io::Result<Vec<u8>> {
        if let Some(cached) = checkpoint.serialized_form_cache.get() {
            return Ok(cached.clone());
        }
        let serialized_splits = checkpoint
            .get_splits()
            .iter()
            .map(|split| self.split_serializer.serialize(split))
            .collect::<io::Result<Vec<_>>>()?;
        let serialized_paths: Vec<Vec<u8>> = checkpoint
            .get_already_processed_paths()
            .iter()
            .map(|path| path.to_string().into_bytes())
            .collect();
        let mut result = Vec::new();
        result.extend_from_slice(&VERSION_1_MAGIC_NUMBER.to_le_bytes());
        result.extend_from_slice(&self.split_serializer.version().to_le_bytes());
        result.extend_from_slice(&length_field(serialized_splits.len())?);
        result.extend_from_slice(&length_field(serialized_paths.len())?);
        for bytes in serialized_splits.iter().chain(&serialized_paths) {
            result.extend_from_slice(&length_field(bytes.len())?);
            result.extend_from_slice(bytes);
        }
        let _ = checkpoint.serialized_form_cache.set(result.clone());
        Ok(result)
    }

    fn deserialize(
        &self,
        version: i32,
        serialized: &[u8],
    ) -> io::Result<PendingSplitsCheckpoint<SplitT>> {
        if version == 1 {
            return self.deserialize_v1(serialized);
        }
        Err(io::Error::other(format!("Unknown version: {version}")))
    }
}

/// Reads little-endian fields, failing like `ByteBuffer` with a `BufferUnderflowException`.
struct Cursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, count: usize) -> io::Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(count)
            .filter(|&end| end <= self.bytes.len());
        let Some(end) = end else {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "BufferUnderflowException",
            ));
        };
        let slice = &self.bytes[self.position..end];
        self.position = end;
        Ok(slice)
    }

    fn int(&mut self) -> io::Result<i32> {
        let bytes = self.take(4)?;
        Ok(i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn length(&mut self) -> io::Result<usize> {
        let length = self.int()?;
        usize::try_from(length).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("NegativeArraySizeException: {length}"),
            )
        })
    }
}

impl<SplitT: AsFileSourceSplit> PendingSplitsCheckpointSerializer<SplitT> {
    fn deserialize_v1(&self, serialized: &[u8]) -> io::Result<PendingSplitsCheckpoint<SplitT>> {
        let mut cursor = Cursor {
            bytes: serialized,
            position: 0,
        };
        let magic = cursor.int()? as u32;
        if magic != VERSION_1_MAGIC_NUMBER {
            return Err(io::Error::other(format!(
                "Invalid magic number for PendingSplitsCheckpoint. Expected: {VERSION_1_MAGIC_NUMBER:X} , found {magic:X}"
            )));
        }
        let split_serializer_version = cursor.int()?;
        let num_splits = cursor.length()?;
        let num_paths = cursor.length()?;
        let mut splits = Vec::new();
        for _ in 0..num_splits {
            let length = cursor.length()?;
            let bytes = cursor.take(length)?;
            splits.push(
                self.split_serializer
                    .deserialize(split_serializer_version, bytes)?,
            );
        }
        let mut paths = Vec::new();
        for _ in 0..num_paths {
            let length = cursor.length()?;
            let bytes = cursor.take(length)?;
            paths.push(Path::new(&String::from_utf8_lossy(bytes))?);
        }
        Ok(PendingSplitsCheckpoint::reusing_collection(splits, paths))
    }
}
