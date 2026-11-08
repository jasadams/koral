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
// Modified for Koral from flink-connector-files FileSource.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `flink-connector-files`: [`FileSource`] reads files, bounded or continuously
//! monitored, as splits that checkpoint and restore with their reader positions, and
//! [`sink::FileSink`] writes rows and bulk formats to files that are published exactly once.
//!
//! See the crate README for the mapping of every Flink class, the ported tests and the
//! differences from Flink.
#![forbid(unsafe_code)]

mod assigners;
mod charset;
mod compression;
mod enumerate;
mod impl_;
mod pending_splits_checkpoint;
mod reader;
pub mod sink;
mod source;
mod split;
mod split_serializer;
mod util;

pub use assigners::{
    FileSplitAssigner, FileSplitAssignerProvider, LocalityAwareSplitAssigner, SimpleSplitAssigner,
};
pub use charset::decode_utf8_like_java;
pub use compression::{get_common_suffixes, get_decompressor_suffix_for_file_name};
pub use enumerate::{
    BlockSplittingRecursiveAllDirEnumerator, BlockSplittingRecursiveEnumerator, DefaultFileFilter,
    FileEnumerator, FileEnumeratorProvider, FileFilter, NonSplittingRecursiveAllDirEnumerator,
    NonSplittingRecursiveEnumerator,
};
pub use impl_::{
    ContinuousFileSplitEnumerator, FileRecords, FileSourceReader, StaticFileSplitEnumerator,
    StreamFormatAdapter,
};
pub use pending_splits_checkpoint::{PendingSplitsCheckpoint, PendingSplitsCheckpointSerializer};
pub use reader::{
    BulkFormat, BulkFormatReader, FETCH_IO_SIZE, RecordIterator, SimpleStreamFormat, StreamFormat,
    StreamFormatReader, TextLineInputFormat, TextLineReader,
};
pub use source::{
    AbstractFileSource, ContinuousEnumerationSettings, FileSource, FileSourceBuilder,
};
pub use split::{AsFileSourceSplit, FileSourceSplit, FileSourceSplitState};
pub use split_serializer::FileSourceSplitSerializer;
pub use util::{
    ArrayResultIterator, CheckpointedPosition, Closeable, IteratorResultIterator,
    MutableRecordAndPosition, NO_OFFSET, Pool, RecordAndPosition,
    RecordMapperWrapperRecordIterator, Recycler, SingletonResultIterator,
    do_with_cleanup_on_exception, for_each_remaining, wrap_reader,
};
