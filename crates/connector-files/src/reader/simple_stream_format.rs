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
// Modified for Koral from flink-connector-files reader/SimpleStreamFormat.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use super::{StreamFormat, StreamFormatReader};
use koral_connector_api::config::Configuration;
use koral_connector_api::fs::FsDataInputStream;
use std::io;

/// Flink `SimpleStreamFormat`: a stream format that is not splittable and makes no
/// difference between fresh and restored readers.
///
/// Java's abstract class provides the final `isSplittable`, `createReader` and
/// `restoreReader`; a blanket implementation of [`StreamFormat`] supplies them for every
/// type implementing this trait.
pub trait SimpleStreamFormat<T>: Send + Sync {
    /// `createReader(Configuration, FSDataInputStream)`: called for new readers and for
    /// restored ones; a restored stream is positioned at the checkpointed offset.
    fn create_reader(
        &self,
        config: &Configuration,
        stream: Box<dyn FsDataInputStream>,
    ) -> io::Result<Box<dyn StreamFormatReader<T>>>;
}

fn check_not_split(file_len: i64, split_end: i64) -> io::Result<()> {
    if split_end != file_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "SimpleStreamFormat is not splittable, but found split end ({split_end}) different from file length ({file_len})"
            ),
        ));
    }
    Ok(())
}

impl<T, F: SimpleStreamFormat<T>> StreamFormat<T> for F {
    fn create_reader(
        &self,
        config: &Configuration,
        mut stream: Box<dyn FsDataInputStream>,
        file_len: i64,
        split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<T>>> {
        check_not_split(file_len, split_end)?;
        let stream_pos = stream.get_pos()?;
        if stream_pos != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "SimpleStreamFormat is not splittable, but found non-zero stream position ({stream_pos})"
                ),
            ));
        }
        SimpleStreamFormat::create_reader(self, config, stream)
    }

    fn restore_reader(
        &self,
        config: &Configuration,
        mut stream: Box<dyn FsDataInputStream>,
        restored_offset: i64,
        file_len: i64,
        split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<T>>> {
        check_not_split(file_len, split_end)?;
        stream.seek(u64::try_from(restored_offset).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "Seek position is negative")
        })?)?;
        SimpleStreamFormat::create_reader(self, config, stream)
    }

    fn is_splittable(&self) -> bool {
        false
    }
}
