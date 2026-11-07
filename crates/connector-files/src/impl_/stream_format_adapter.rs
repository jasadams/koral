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
// Modified for Koral from flink-connector-files impl/StreamFormatAdapter.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::compression::get_decompressor_suffix_for_file_name;
use crate::reader::{
    BulkFormat, BulkFormatReader, FETCH_IO_SIZE, RecordIterator, StreamFormat, StreamFormatReader,
};
use crate::split::FileSourceSplit;
use crate::util::{CheckpointedPosition, Closeable, IteratorResultIterator};
use koral_connector_api::config::Configuration;
use koral_connector_api::fs::{FsDataInputStream, Path};
use std::io::{self, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

/// Flink `StreamFormatAdapter`: reads a [`StreamFormat`] as a [`BulkFormat`], batching the
/// records by the volume of data read.
pub struct StreamFormatAdapter<T> {
    stream_format: Arc<dyn StreamFormat<T>>,
}

impl<T> StreamFormatAdapter<T> {
    /// An adapter over `stream_format`.
    pub fn new(stream_format: Arc<dyn StreamFormat<T>>) -> Self {
        Self { stream_format }
    }
}

/// `MathUtils.checkedDownCast`.
fn checked_down_cast(value: i64) -> io::Result<i32> {
    i32::try_from(value).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("Cannot downcast long value {value} to integer."),
        )
    })
}

fn open_stream(
    file: &Path,
    config: &Configuration,
    seek_position: i64,
) -> io::Result<(Box<dyn FsDataInputStream>, Arc<BatchTracker>)> {
    let fs = file.get_file_system()?;
    let file_length = fs.get_file_status(file)?.get_len();
    let fetch_size = checked_down_cast(
        config
            .get(&FETCH_IO_SIZE)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?
            .map_or(0, |size| size.get_bytes()),
    )?;
    if fetch_size <= 0 {
        // Java's IllegalConfigurationException.
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "The fetch size ({}) must be > 0, but is {fetch_size}",
                FETCH_IO_SIZE.key()
            ),
        ));
    }
    // The decompressors are not ported: reading the compressed bytes as plain data would
    // yield wrong records.
    if let Some(suffix) = get_decompressor_suffix_for_file_name(file.get_path()) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "{file} ends with '{suffix}', a compressed format; decompression is not supported"
            ),
        ));
    }
    let mut in_stream = fs.open(file)?;
    in_stream.seek(
        u64::try_from(seek_position).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "Seek position is negative")
        })?,
    )?;
    let tracker = Arc::new(BatchTracker {
        file_length,
        batch_size: fetch_size,
        remaining_in_batch: AtomicI64::new(0),
    });
    let stream = TrackingFsDataInputStream {
        stream: in_stream,
        tracker: Arc::clone(&tracker),
    };
    Ok((Box::new(stream), tracker))
}

impl<T: Send + 'static> BulkFormat<T, FileSourceSplit> for StreamFormatAdapter<T> {
    fn create_reader(
        &self,
        config: &Configuration,
        split: &FileSourceSplit,
    ) -> io::Result<Box<dyn BulkFormatReader<T>>> {
        let (tracking_stream, tracker) = open_stream(split.path(), config, split.offset())?;
        let split_end = split.offset() + split.length();
        let stream_reader = self.stream_format.create_reader(
            config,
            tracking_stream,
            tracker.file_length,
            split_end,
        )?;
        Ok(Box::new(AdapterReader::new(
            stream_reader,
            tracker,
            CheckpointedPosition::NO_OFFSET,
            0,
        )))
    }

    fn restore_reader(
        &self,
        config: &Configuration,
        split: &FileSourceSplit,
    ) -> io::Result<Box<dyn BulkFormatReader<T>>> {
        let checkpointed_position = split
            .get_reader_position()
            .expect("a split to restore has a reader position");
        let (tracking_stream, tracker) = open_stream(split.path(), config, split.offset())?;
        let split_end = split.offset() + split.length();
        let mut stream_reader =
            if checkpointed_position.get_offset() == CheckpointedPosition::NO_OFFSET {
                self.stream_format.create_reader(
                    config,
                    tracking_stream,
                    tracker.file_length,
                    split_end,
                )?
            } else {
                self.stream_format.restore_reader(
                    config,
                    tracking_stream,
                    checkpointed_position.get_offset(),
                    tracker.file_length,
                    split_end,
                )?
            };
        let mut to_skip = checkpointed_position.get_records_after_offset();
        while to_skip > 0 {
            match stream_reader.read() {
                Ok(Some(_)) => to_skip -= 1,
                Ok(None) => break,
                Err(error) => {
                    // doWithCleanupOnException(streamReader, ...)
                    let _ = stream_reader.close();
                    return Err(error);
                }
            }
        }
        Ok(Box::new(AdapterReader::new(
            stream_reader,
            tracker,
            checkpointed_position.get_offset(),
            checkpointed_position.get_records_after_offset(),
        )))
    }

    fn is_splittable(&self) -> bool {
        self.stream_format.is_splittable()
    }
}

/// Flink `StreamFormatAdapter.Reader`.
struct AdapterReader<T> {
    reader: Box<dyn StreamFormatReader<T>>,
    tracker: Arc<BatchTracker>,
    last_offset: i64,
    last_records_after_offset: i64,
}

impl<T> AdapterReader<T> {
    fn new(
        reader: Box<dyn StreamFormatReader<T>>,
        tracker: Arc<BatchTracker>,
        initial_offset: i64,
        initial_skip_count: i64,
    ) -> Self {
        Self {
            reader,
            tracker,
            last_offset: initial_offset,
            last_records_after_offset: initial_skip_count,
        }
    }

    fn update_checkpointed_position(&mut self) {
        if let Some(position) = self.reader.get_checkpointed_position() {
            self.last_offset = position.get_offset();
            self.last_records_after_offset = position.get_records_after_offset();
        }
    }
}

impl<T: Send + 'static> BulkFormatReader<T> for AdapterReader<T> {
    fn read_batch(&mut self) -> io::Result<Option<Box<dyn RecordIterator<T>>>> {
        self.update_checkpointed_position();
        self.tracker.new_batch();
        let mut result = Vec::new();
        while self.tracker.has_remaining_in_batch() {
            match self.reader.read()? {
                Some(next) => result.push(next),
                None => break,
            }
        }
        if result.is_empty() {
            return Ok(None);
        }
        let count = i64::try_from(result.len()).expect("a batch length fits an i64");
        let iter = IteratorResultIterator::new(
            result.into_iter(),
            self.last_offset,
            self.last_records_after_offset,
        );
        self.last_records_after_offset += count;
        Ok(Some(Box::new(iter)))
    }
}

impl<T> Closeable for AdapterReader<T> {
    /// Closes the reader, which owns the stream and releases it.
    fn close(&mut self) -> io::Result<()> {
        self.reader.close()
    }
}

/// The batch accounting of `TrackingFsDataInputStream`, shared between the stream the
/// format reads and the adapter reader that decides when a batch ends.
struct BatchTracker {
    file_length: i64,
    batch_size: i32,
    remaining_in_batch: AtomicI64,
}

impl BatchTracker {
    fn has_remaining_in_batch(&self) -> bool {
        self.remaining_in_batch.load(Ordering::Relaxed) > 0
    }

    fn new_batch(&self) {
        self.remaining_in_batch
            .store(i64::from(self.batch_size), Ordering::Relaxed);
    }
}

/// Flink `TrackingFsDataInputStream`: counts how much was requested of the stream, so that
/// batch sizes depend on the volume of data consumed rather than on a record count. As in
/// Java, a read counts the bytes asked for, not the bytes returned.
struct TrackingFsDataInputStream {
    stream: Box<dyn FsDataInputStream>,
    tracker: Arc<BatchTracker>,
}

impl Read for TrackingFsDataInputStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.tracker.remaining_in_batch.fetch_sub(
            i64::try_from(buffer.len()).unwrap_or(i64::MAX),
            Ordering::Relaxed,
        );
        self.stream.read(buffer)
    }
}

impl FsDataInputStream for TrackingFsDataInputStream {
    fn seek(&mut self, desired: u64) -> io::Result<()> {
        self.stream.seek(desired)?;
        // after each seek, we need to start a new batch
        self.tracker.remaining_in_batch.store(0, Ordering::Relaxed);
        Ok(())
    }

    fn get_pos(&mut self) -> io::Result<u64> {
        self.stream.get_pos()
    }
}
