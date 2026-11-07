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
// Modified for Koral from flink-connector-files reader/StreamFormat.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::util::{CheckpointedPosition, Closeable};
use koral_connector_api::config::{ConfigOption, ConfigOptions, Configuration, MemorySize};
use koral_connector_api::fs::FsDataInputStream;
use std::io;
use std::sync::LazyLock;

/// `StreamFormat.FETCH_IO_SIZE`: the approximate number of bytes per fetch that is passed
/// from the I/O thread to the file reader (default 1 MiB). Options carry no description
/// here: `ConfigOptions` has no `withDescription`.
pub static FETCH_IO_SIZE: LazyLock<ConfigOption<MemorySize>> = LazyLock::new(|| {
    ConfigOptions::key("source.file.stream.io-fetch-size")
        .memory_type()
        .default_value(MemorySize::of_mebi_bytes(1))
});

/// Flink `StreamFormat.Reader`: reads individual records from a stream.
pub trait StreamFormatReader<T>: Closeable + Send {
    /// `read`: the next record, or `None` at the end of the stream.
    fn read(&mut self) -> io::Result<Option<T>>;

    /// `getCheckpointedPosition`: the position of the next record, when the reader can
    /// tell. The default cannot.
    fn get_checkpointed_position(&self) -> Option<CheckpointedPosition> {
        None
    }
}

/// Flink `StreamFormat`: a reader format for individual records from a stream.
///
/// The format is a configuration holder and factory; the work is done by the
/// [`StreamFormatReader`] it creates over the stream. Flink's `getProducedType` is not
/// part of the trait (Koral has no `TypeInformation`).
pub trait StreamFormat<T>: Send + Sync {
    /// `createReader`: a reader over a fresh stream. For a splittable format the stream is
    /// positioned at the start of the split, otherwise at zero. `file_len` is the length of
    /// the file and `split_end` the exclusive end of the split.
    fn create_reader(
        &self,
        config: &Configuration,
        stream: Box<dyn FsDataInputStream>,
        file_len: i64,
        split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<T>>>;

    /// `restoreReader`: a reader restored from a checkpointed offset. The stream is at the
    /// start of the split, not at `restored_offset`.
    fn restore_reader(
        &self,
        config: &Configuration,
        stream: Box<dyn FsDataInputStream>,
        restored_offset: i64,
        file_len: i64,
        split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<T>>>;

    /// `isSplittable`.
    fn is_splittable(&self) -> bool;
}
