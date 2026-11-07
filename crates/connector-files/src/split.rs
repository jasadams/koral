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
// Modified for Koral from flink-connector-files FileSourceSplit.java,
// FileSourceSplitState.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::util::CheckpointedPosition;
use koral_connector_api::fs::Path;
use koral_connector_api::source::SourceSplit;
use std::fmt;
use std::sync::OnceLock;

/// Flink `FileSourceSplit`: a region of a file, `[offset, offset + length)`.
///
/// Java stores the bytes of the last serialization or deserialization in a transient
/// field; here that cache is private to the serializer.
#[derive(Debug)]
pub struct FileSourceSplit {
    id: String,
    file_path: Path,
    offset: i64,
    length: i64,
    file_modification_time: i64,
    file_size: i64,
    hostnames: Vec<String>,
    reader_position: Option<CheckpointedPosition>,
    pub(crate) serialized_form_cache: OnceLock<Vec<u8>>,
}

impl FileSourceSplit {
    /// A split without host information.
    pub fn new(
        id: impl Into<String>,
        file_path: Path,
        offset: i64,
        length: i64,
        file_modification_time: i64,
        file_size: i64,
    ) -> Self {
        Self::with_hostnames(
            id,
            file_path,
            offset,
            length,
            file_modification_time,
            file_size,
            Vec::new(),
        )
    }

    /// A split on the given hosts.
    pub fn with_hostnames(
        id: impl Into<String>,
        file_path: Path,
        offset: i64,
        length: i64,
        file_modification_time: i64,
        file_size: i64,
        hostnames: Vec<String>,
    ) -> Self {
        Self::with_reader_position(
            id,
            file_path,
            offset,
            length,
            file_modification_time,
            file_size,
            hostnames,
            None,
        )
    }

    /// A split on the given hosts with the position its reader had reached.
    ///
    /// # Panics
    ///
    /// Panics when `offset` or `length` is negative, like Java's
    /// `IllegalArgumentException`.
    #[expect(
        clippy::too_many_arguments,
        reason = "Flink's FileSourceSplit constructor takes these parameters"
    )]
    pub fn with_reader_position(
        id: impl Into<String>,
        file_path: Path,
        offset: i64,
        length: i64,
        file_modification_time: i64,
        file_size: i64,
        hostnames: Vec<String>,
        reader_position: Option<CheckpointedPosition>,
    ) -> Self {
        assert!(offset >= 0, "offset must be >= 0");
        assert!(length >= 0, "length must be >= 0");
        Self {
            id: id.into(),
            file_path,
            offset,
            length,
            file_modification_time,
            file_size,
            hostnames,
            reader_position,
            serialized_form_cache: OnceLock::new(),
        }
    }

    /// `path`.
    pub fn path(&self) -> &Path {
        &self.file_path
    }

    /// `offset`.
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// `length`.
    pub fn length(&self) -> i64 {
        self.length
    }

    /// `fileModificationTime`.
    pub fn file_modification_time(&self) -> i64 {
        self.file_modification_time
    }

    /// `fileSize`.
    pub fn file_size(&self) -> i64 {
        self.file_size
    }

    /// `hostnames`.
    pub fn hostnames(&self) -> &[String] {
        &self.hostnames
    }

    /// `getReaderPosition`.
    pub fn get_reader_position(&self) -> Option<CheckpointedPosition> {
        self.reader_position
    }

    /// `updateWithCheckpointedPosition`: the same split with another reader position.
    pub fn update_with_checkpointed_position(
        &self,
        position: Option<CheckpointedPosition>,
    ) -> Self {
        Self::with_reader_position(
            self.id.clone(),
            self.file_path.clone(),
            self.offset,
            self.length,
            self.file_modification_time,
            self.file_size,
            self.hostnames.clone(),
            position,
        )
    }
}

impl Clone for FileSourceSplit {
    fn clone(&self) -> Self {
        let cache = OnceLock::new();
        if let Some(bytes) = self.serialized_form_cache.get() {
            let _ = cache.set(bytes.clone());
        }
        Self {
            id: self.id.clone(),
            file_path: self.file_path.clone(),
            offset: self.offset,
            length: self.length,
            file_modification_time: self.file_modification_time,
            file_size: self.file_size,
            hostnames: self.hostnames.clone(),
            reader_position: self.reader_position,
            serialized_form_cache: cache,
        }
    }
}

/// Value equality over every field except the private serialized-form cache. Java's
/// `FileSourceSplit` defines no `equals` and is compared by reference; the runtime's source
/// coordinator compares splits (`PartialEq`) when it tracks assignments.
impl PartialEq for FileSourceSplit {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.file_path == other.file_path
            && self.offset == other.offset
            && self.length == other.length
            && self.file_modification_time == other.file_modification_time
            && self.file_size == other.file_size
            && self.hostnames == other.hostnames
            && self.reader_position == other.reader_position
    }
}

impl Eq for FileSourceSplit {}

impl SourceSplit for FileSourceSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}

impl fmt::Display for FileSourceSplit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hosts = if self.hostnames.is_empty() {
            "(no host info)".to_owned()
        } else {
            format!(" hosts=[{}]", self.hostnames.join(", "))
        };
        let position = self
            .reader_position
            .map_or_else(|| "null".to_owned(), |position| position.to_string());
        write!(
            formatter,
            "FileSourceSplit: {} [{}, {}) {} ID={} position={}",
            self.file_path,
            self.offset,
            self.offset + self.length,
            hosts,
            self.id,
            position
        )
    }
}

/// Java's `SplitT extends FileSourceSplit`: a split type that is, or extends, a
/// [`FileSourceSplit`].
pub trait AsFileSourceSplit: SourceSplit + Clone {
    /// The file split this split extends.
    fn as_file_source_split(&self) -> &FileSourceSplit;

    /// The cast of a file split to this type, as in the unchecked casts of
    /// `AbstractFileSource`.
    fn from_file_source_split(split: FileSourceSplit) -> Self;

    /// The file split this split extends, consuming the split.
    fn into_file_source_split(self) -> FileSourceSplit;

    /// `updateWithCheckpointedPosition`: the same split of the same type with another
    /// reader position.
    fn update_with_checkpointed_position(&self, position: Option<CheckpointedPosition>) -> Self;
}

impl AsFileSourceSplit for FileSourceSplit {
    fn as_file_source_split(&self) -> &FileSourceSplit {
        self
    }

    fn from_file_source_split(split: FileSourceSplit) -> Self {
        split
    }

    fn into_file_source_split(self) -> FileSourceSplit {
        self
    }

    fn update_with_checkpointed_position(&self, position: Option<CheckpointedPosition>) -> Self {
        FileSourceSplit::update_with_checkpointed_position(self, position)
    }
}

/// Flink `FileSourceSplitState`: the mutable state of a split being read, its position.
#[derive(Debug)]
pub struct FileSourceSplitState<SplitT: AsFileSourceSplit> {
    split: SplitT,
    offset: i64,
    records_to_skip_after_offset: i64,
}

impl<SplitT: AsFileSourceSplit> FileSourceSplitState<SplitT> {
    /// The state of `split`, at its reader position or at the start.
    pub fn new(split: SplitT) -> Self {
        let (offset, records_to_skip_after_offset) =
            match split.as_file_source_split().get_reader_position() {
                Some(position) => (position.get_offset(), position.get_records_after_offset()),
                None => (CheckpointedPosition::NO_OFFSET, 0),
            };
        Self {
            split,
            offset,
            records_to_skip_after_offset,
        }
    }

    /// `getOffset`.
    pub fn get_offset(&self) -> i64 {
        self.offset
    }

    /// `getRecordsToSkipAfterOffset`.
    pub fn get_records_to_skip_after_offset(&self) -> i64 {
        self.records_to_skip_after_offset
    }

    /// `setOffset`.
    pub fn set_offset(&mut self, offset: i64) {
        self.offset = offset;
    }

    /// `setRecordsToSkipAfterOffset`.
    pub fn set_records_to_skip_after_offset(&mut self, records_to_skip_after_offset: i64) {
        self.records_to_skip_after_offset = records_to_skip_after_offset;
    }

    /// `setPosition(long, long)`.
    pub fn set_position(&mut self, offset: i64, records_to_skip_after_offset: i64) {
        self.offset = offset;
        self.records_to_skip_after_offset = records_to_skip_after_offset;
    }

    /// `setPosition(CheckpointedPosition)`.
    pub fn set_checkpointed_position(&mut self, position: CheckpointedPosition) {
        self.offset = position.get_offset();
        self.records_to_skip_after_offset = position.get_records_after_offset();
    }

    /// `toFileSourceSplit`: the split updated with the position, which is absent while the
    /// reader has not produced one.
    pub fn to_file_source_split(&self) -> SplitT {
        let position = if self.offset == CheckpointedPosition::NO_OFFSET
            && self.records_to_skip_after_offset == 0
        {
            None
        } else {
            Some(CheckpointedPosition::new(
                self.offset,
                self.records_to_skip_after_offset,
            ))
        };
        self.split.update_with_checkpointed_position(position)
    }
}
