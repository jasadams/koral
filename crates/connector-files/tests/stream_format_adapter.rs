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
// Ported from flink-connector-files src/test/.../impl/AdapterTestBase.java, StreamFormatAdapterTest.java, TestIntReader.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The adapter that reads a stream format as a bulk format.
//!
//! The Java base class is generic in the format type and shared with Hive's adapter test;
//! only the stream format instantiation exists here.

mod support;

use koral_connector_api::config::{Configuration, MemorySize};
use koral_connector_api::fs::{FsDataInputStream, Path};
use koral_connector_files::{
    BulkFormat, BulkFormatReader, CheckpointedPosition, Closeable, FETCH_IO_SIZE, FileSourceSplit,
    SimpleStreamFormat, StreamFormat, StreamFormatAdapter, StreamFormatReader,
};
use std::collections::VecDeque;
use std::io::{self, Read};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use support::{CloseTestingInputStream, TempDir, TestFileStatus, TestingFileSystem, unique_scheme};

const NUM_NUMBERS: usize = 100;
const FILE_LEN: i64 = 4 * NUM_NUMBERS as i64;

struct TestFile {
    _dir: TempDir,
    path: Path,
}

fn write_test_file() -> TestFile {
    let dir = TempDir::new("adapter");
    let file = dir.join("testFile");
    let mut bytes = Vec::new();
    for i in 0..NUM_NUMBERS as i32 {
        bytes.extend_from_slice(&i.to_be_bytes());
    }
    std::fs::write(&file, bytes).unwrap();
    let path = Path::from_local_file(&file).unwrap();
    TestFile { _dir: dir, path }
}

// ---- TestIntReader ----

const SKIPS_PER_OFFSET: i64 = 7;

struct TestIntReader {
    stream: Box<dyn FsDataInputStream>,
    end_offset: i64,
    current_offset: i64,
    current_skip_count: i64,
    checkpointed: bool,
}

impl TestIntReader {
    fn new(
        mut stream: Box<dyn FsDataInputStream>,
        end_offset: i64,
        checkpoints_position: bool,
    ) -> io::Result<Self> {
        let current_offset = stream.get_pos()? as i64;
        Ok(Self {
            stream,
            end_offset,
            current_offset,
            current_skip_count: 0,
            checkpointed: checkpoints_position,
        })
    }

    fn increment_position(&mut self) {
        self.current_skip_count += 1;
        if self.current_skip_count >= SKIPS_PER_OFFSET {
            self.current_offset += 4 * self.current_skip_count;
            self.current_skip_count = 0;
        }
    }
}

impl Closeable for TestIntReader {
    fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl StreamFormatReader<i32> for TestIntReader {
    fn read(&mut self) -> io::Result<Option<i32>> {
        if self.stream.get_pos()? as i64 >= self.end_offset {
            return Ok(None);
        }
        let mut bytes = [0_u8; 4];
        match self.stream.read_exact(&mut bytes) {
            Ok(()) => {
                self.increment_position();
                Ok(Some(i32::from_be_bytes(bytes)))
            }
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn get_checkpointed_position(&self) -> Option<CheckpointedPosition> {
        self.checkpointed
            .then(|| CheckpointedPosition::new(self.current_offset, self.current_skip_count))
    }
}

// ---- The formats ----

struct CheckpointedIntFormat;

impl StreamFormat<i32> for CheckpointedIntFormat {
    fn create_reader(
        &self,
        _config: &Configuration,
        mut stream: Box<dyn FsDataInputStream>,
        file_len: i64,
        split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<i32>>> {
        assert_eq!(file_len % 4, 0, "invalid file length");
        let curr_pos = stream.get_pos()? as i64;
        let start = if curr_pos == 0 {
            0
        } else {
            curr_pos + 4 - curr_pos % 4
        };
        let end = if split_end == file_len {
            file_len
        } else {
            split_end + 4 - split_end % 4
        };
        stream.seek(start as u64)?;
        Ok(Box::new(TestIntReader::new(stream, end, true)?))
    }

    fn restore_reader(
        &self,
        _config: &Configuration,
        mut stream: Box<dyn FsDataInputStream>,
        restored_offset: i64,
        file_len: i64,
        split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<i32>>> {
        assert_eq!(file_len % 4, 0, "invalid file length");
        let end = if split_end == file_len {
            file_len
        } else {
            split_end + 4 - split_end % 4
        };
        stream.seek(restored_offset as u64)?;
        Ok(Box::new(TestIntReader::new(stream, end, true)?))
    }

    fn is_splittable(&self) -> bool {
        true
    }
}

struct NonCheckpointedIntFormat;

impl SimpleStreamFormat<i32> for NonCheckpointedIntFormat {
    fn create_reader(
        &self,
        _config: &Configuration,
        stream: Box<dyn FsDataInputStream>,
    ) -> io::Result<Box<dyn StreamFormatReader<i32>>> {
        Ok(Box::new(TestIntReader::new(stream, i64::MAX, false)?))
    }
}

struct FailingInstantiationFormat;

impl StreamFormat<i32> for FailingInstantiationFormat {
    fn create_reader(
        &self,
        _config: &Configuration,
        _stream: Box<dyn FsDataInputStream>,
        _file_len: i64,
        _split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<i32>>> {
        Err(io::Error::other("test exception"))
    }

    fn restore_reader(
        &self,
        _config: &Configuration,
        _stream: Box<dyn FsDataInputStream>,
        _restored_offset: i64,
        _file_len: i64,
        _split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<i32>>> {
        Err(io::Error::other("test exception"))
    }

    fn is_splittable(&self) -> bool {
        false
    }
}

// ---- AdapterTestBase ----

fn build_splits(test_path: &Path, num_splits: usize) -> VecDeque<FileSourceSplit> {
    let mut splits = VecDeque::new();
    let range_for_split = FILE_LEN / num_splits as i64;
    for i in 0..num_splits - 1 {
        splits.push_back(FileSourceSplit::new(
            format!("ID-{i}"),
            test_path.clone(),
            i as i64 * range_for_split,
            range_for_split,
            0,
            FILE_LEN,
        ));
    }
    let start_of_last = (num_splits as i64 - 1) * range_for_split;
    splits.push_back(FileSourceSplit::new(
        format!("ID-{}", num_splits - 1),
        test_path.clone(),
        start_of_last,
        FILE_LEN - start_of_last,
        0,
        FILE_LEN,
    ));
    splits
}

fn read_numbers(
    mut current_reader: Option<Box<dyn BulkFormatReader<i32>>>,
    mut current_split: Option<FileSourceSplit>,
    format: &dyn BulkFormat<i32, FileSourceSplit>,
    more_splits: &mut VecDeque<FileSourceSplit>,
    config: &Configuration,
    result: &mut Vec<i32>,
    mut num: usize,
) -> Option<FileSourceSplit> {
    let mut offset = i64::MIN;
    let mut skip = i64::MIN;
    while num > 0 {
        if current_reader.is_none() {
            let split = more_splits.pop_front().expect("another split is left");
            current_reader = Some(format.create_reader(config, &split).unwrap());
            current_split = Some(split);
        }
        let reader = current_reader.as_mut().unwrap();
        while num > 0 {
            let Some(mut next_batch) = reader.read_batch().unwrap() else {
                break;
            };
            while num > 0 {
                let Some(next) = next_batch.next() else {
                    break;
                };
                num -= 1;
                result.push(*next.get_record());
                offset = next.get_offset();
                skip = next.get_record_skip_count();
            }
        }
        current_reader.take().unwrap().close().unwrap();
    }
    current_split.map(|split| {
        split.update_with_checkpointed_position(Some(CheckpointedPosition::new(offset, skip)))
    })
}

fn verify_int_list_result(result: &[i32]) {
    assert_eq!(result.len(), NUM_NUMBERS, "wrong result size");
    for (expected, next) in result.iter().enumerate() {
        assert_eq!(*next, expected as i32, "Wrong result: {result:?}");
    }
}

fn config_with_fetch_size(bytes: i64) -> Configuration {
    let mut config = Configuration::new();
    config.set(&FETCH_IO_SIZE, MemorySize::new(bytes)).unwrap();
    config
}

fn test_reading(
    test_path: &Path,
    format: Arc<dyn StreamFormat<i32>>,
    num_splits: usize,
    recover_after_records: &[usize],
) {
    let mut boundaries = recover_after_records.to_vec();
    boundaries.push(NUM_NUMBERS);
    let config = config_with_fetch_size(10);
    let adapter = StreamFormatAdapter::new(format);
    let mut splits = build_splits(test_path, num_splits);
    let mut result = Vec::new();
    let mut current_split: Option<FileSourceSplit> = None;
    let mut current_reader: Option<Box<dyn BulkFormatReader<i32>>> = None;
    for next_record_to_recover in boundaries {
        let to_read = next_record_to_recover - result.len();
        let to_recover_from = read_numbers(
            current_reader.take(),
            current_split.take(),
            &adapter,
            &mut splits,
            &config,
            &mut result,
            to_read,
        );
        current_reader = to_recover_from
            .as_ref()
            .map(|split| adapter.restore_reader(&config, split).unwrap());
        current_split = to_recover_from;
    }
    verify_int_list_result(&result);
}

#[test]
fn test_recover_checkpointed_format_one_split() {
    let file = write_test_file();
    test_reading(&file.path, Arc::new(CheckpointedIntFormat), 1, &[5, 44]);
}

#[test]
fn test_recover_checkpointed_format_multiple_splits() {
    let file = write_test_file();
    test_reading(
        &file.path,
        Arc::new(CheckpointedIntFormat),
        3,
        &[11, 33, 56],
    );
}

#[test]
fn test_recover_non_checkpointed_format_one_split() {
    let file = write_test_file();
    test_reading(&file.path, Arc::new(NonCheckpointedIntFormat), 1, &[5, 44]);
}

#[test]
fn test_closes_stream_if_reader_creation_fails() {
    let scheme = unique_scheme("testfs");
    let test_path = Path::new(&format!("{scheme}:///testpath-1")).unwrap();
    let (stream, closed) = CloseTestingInputStream::new();
    let test_fs = TestingFileSystem::create_for_file_status(
        &scheme,
        vec![TestFileStatus::for_file_with_stream(
            test_path.clone(),
            1024,
            Box::new(stream),
        )],
    );
    test_fs.register();
    let adapter = StreamFormatAdapter::new(Arc::new(FailingInstantiationFormat));
    let error = adapter
        .create_reader(
            &Configuration::new(),
            &FileSourceSplit::new("id", test_path, 0, 1024, 0, 1024),
        )
        .err()
        .expect("the format fails");
    assert_eq!(error.to_string(), "test exception");
    assert!(closed.load(Ordering::SeqCst));
    test_fs.unregister();
}

#[test]
fn test_closes_stream_if_reader_restore_fails() {
    let scheme = unique_scheme("testfs");
    let test_path = Path::new(&format!("{scheme}:///testpath-1")).unwrap();
    let (stream, closed) = CloseTestingInputStream::new();
    let test_fs = TestingFileSystem::create_for_file_status(
        &scheme,
        vec![TestFileStatus::for_file_with_stream(
            test_path.clone(),
            1024,
            Box::new(stream),
        )],
    );
    test_fs.register();
    let adapter = StreamFormatAdapter::new(Arc::new(FailingInstantiationFormat));
    let split = FileSourceSplit::with_reader_position(
        "id",
        test_path,
        0,
        1024,
        0,
        1024,
        Vec::new(),
        Some(CheckpointedPosition::new(0, 5)),
    );
    let error = adapter
        .restore_reader(&Configuration::new(), &split)
        .err()
        .expect("the format fails");
    assert_eq!(error.to_string(), "test exception");
    assert!(closed.load(Ordering::SeqCst));
    test_fs.unregister();
}

// ---- StreamFormatAdapterTest ----

fn simple_read_test(batch_size: i64) {
    let file = write_test_file();
    let config = config_with_fetch_size(batch_size);
    let format = StreamFormatAdapter::new(Arc::new(CheckpointedIntFormat));
    let mut reader = format
        .create_reader(
            &config,
            &FileSourceSplit::new("test-id", file.path.clone(), 0, FILE_LEN, 0, FILE_LEN),
        )
        .unwrap();
    let mut result = Vec::new();
    let mut batches = 0;
    while let Some(mut batch) = reader.read_batch().unwrap() {
        batches += 1;
        while let Some(record) = batch.next() {
            result.push(*record.get_record());
        }
        batch.release_batch();
    }
    verify_int_list_result(&result);
    // A batch ends once the bytes requested of the stream reach the fetch size: whole
    // records of four bytes each.
    let records_per_batch = (batch_size as usize).div_ceil(4).max(1);
    assert_eq!(
        batches,
        NUM_NUMBERS.div_ceil(records_per_batch),
        "batch size {batch_size}"
    );
}

#[test]
fn test_read_small_batch_size() {
    simple_read_test(1);
}

#[test]
fn test_batch_size_matches_one_record() {
    simple_read_test(4);
}

#[test]
fn test_batch_size_is_record_multiple() {
    simple_read_test(20);
}

#[test]
fn test_read_empty_file() {
    let dir = TempDir::new("empty");
    let empty_file = dir.join("testFile-empty");
    std::fs::File::create(&empty_file).unwrap();
    let format = StreamFormatAdapter::new(Arc::new(CheckpointedIntFormat));
    let mut reader = format
        .create_reader(
            &Configuration::new(),
            &FileSourceSplit::new(
                "test-id",
                Path::from_local_file(&empty_file).unwrap(),
                0,
                0,
                0,
                0,
            ),
        )
        .unwrap();
    assert!(reader.read_batch().unwrap().is_none());
}

// ---- Behaviour the Flink tests leave to the implementation ----

#[test]
fn batches_carry_the_position_before_their_first_record() {
    let file = write_test_file();
    let config = config_with_fetch_size(20);
    let format = StreamFormatAdapter::new(Arc::new(CheckpointedIntFormat));
    let mut reader = format
        .create_reader(
            &config,
            &FileSourceSplit::new("s", file.path.clone(), 0, FILE_LEN, 0, FILE_LEN),
        )
        .unwrap();
    // The first batch starts at the position the reader reports before it reads: offset
    // zero and no records after it.
    let mut batch = reader.read_batch().unwrap().unwrap();
    let first = batch.next().unwrap();
    assert_eq!((first.get_offset(), first.get_record_skip_count()), (0, 1));
    // A batch of 20 bytes holds five records.
    for _ in 0..4 {
        batch.next().unwrap();
    }
    assert!(batch.next().is_none());
    // The next batch starts at the position reported after those five (the test reader
    // moves its offset only after seven records).
    let mut batch = reader.read_batch().unwrap().unwrap();
    let sixth = batch.next().unwrap();
    assert_eq!((sixth.get_offset(), sixth.get_record_skip_count()), (0, 6));
    for _ in 0..4 {
        batch.next().unwrap();
    }
    let mut batch = reader.read_batch().unwrap().unwrap();
    let eleventh = batch.next().unwrap();
    // After ten records the reader's offset advanced by one group of seven.
    assert_eq!(
        (eleventh.get_offset(), eleventh.get_record_skip_count()),
        (28, 4)
    );
}

#[test]
fn a_non_positive_fetch_size_is_refused() {
    let file = write_test_file();
    let format = StreamFormatAdapter::new(Arc::new(CheckpointedIntFormat));
    let split = FileSourceSplit::new("s", file.path.clone(), 0, FILE_LEN, 0, FILE_LEN);
    let bytes = 0;
    let error = format
        .create_reader(&config_with_fetch_size(bytes), &split)
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        format!("The fetch size (source.file.stream.io-fetch-size) must be > 0, but is {bytes}")
    );
    let error = format
        .create_reader(&config_with_fetch_size(1 << 31), &split)
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "Cannot downcast long value 2147483648 to integer."
    );
}

#[test]
fn a_compressed_file_is_refused_instead_of_read_as_plain_data() {
    let dir = TempDir::new("compressed");
    for name in [
        "data.gz",
        "data.gzip",
        "data.deflate",
        "data.bz2",
        "data.xz",
    ] {
        let file = dir.join(name);
        std::fs::write(&file, [0_u8; 8]).unwrap();
        let format = StreamFormatAdapter::new(Arc::new(CheckpointedIntFormat));
        let error = format
            .create_reader(
                &Configuration::new(),
                &FileSourceSplit::new("s", Path::from_local_file(&file).unwrap(), 0, 8, 0, 8),
            )
            .err()
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported, "{name}");
        assert!(
            error.to_string().contains("decompression is not supported"),
            "{name}: {error}"
        );
    }
}

#[test]
fn a_missing_file_is_not_found() {
    let dir = TempDir::new("missing");
    let format = StreamFormatAdapter::new(Arc::new(CheckpointedIntFormat));
    let error = format
        .create_reader(
            &Configuration::new(),
            &FileSourceSplit::new(
                "s",
                Path::from_local_file(&dir.join("absent")).unwrap(),
                0,
                8,
                0,
                8,
            ),
        )
        .err()
        .unwrap();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

#[test]
fn restoring_without_an_offset_reads_again_from_the_start_and_skips_records() {
    let file = write_test_file();
    let format = StreamFormatAdapter::new(Arc::new(NonCheckpointedIntFormat));
    let split = FileSourceSplit::with_reader_position(
        "s",
        file.path.clone(),
        0,
        FILE_LEN,
        0,
        FILE_LEN,
        Vec::new(),
        Some(CheckpointedPosition::new(
            CheckpointedPosition::NO_OFFSET,
            10,
        )),
    );
    let mut reader = format
        .restore_reader(&Configuration::new(), &split)
        .unwrap();
    let mut batch = reader.read_batch().unwrap().unwrap();
    let first = batch.next().unwrap();
    assert_eq!(*first.get_record(), 10);
    assert_eq!(
        (first.get_offset(), first.get_record_skip_count()),
        (-1, 11)
    );
}

#[test]
fn a_restore_skipping_past_the_end_of_the_file_yields_no_records() {
    let file = write_test_file();
    let format = StreamFormatAdapter::new(Arc::new(NonCheckpointedIntFormat));
    let split = FileSourceSplit::with_reader_position(
        "s",
        file.path.clone(),
        0,
        FILE_LEN,
        0,
        FILE_LEN,
        Vec::new(),
        Some(CheckpointedPosition::new(
            CheckpointedPosition::NO_OFFSET,
            1000,
        )),
    );
    let mut reader = format
        .restore_reader(&Configuration::new(), &split)
        .unwrap();
    assert!(reader.read_batch().unwrap().is_none());
}

#[test]
fn the_adapter_reports_whether_the_format_is_splittable() {
    assert!(StreamFormatAdapter::new(Arc::new(CheckpointedIntFormat)).is_splittable());
    assert!(!StreamFormatAdapter::new(Arc::new(NonCheckpointedIntFormat)).is_splittable());
}

/// A format whose reader seeks while reading its second record.
struct SeekingFormat;

struct SeekingReader {
    stream: Box<dyn FsDataInputStream>,
    reads: usize,
}

impl Closeable for SeekingReader {
    fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl StreamFormatReader<usize> for SeekingReader {
    fn read(&mut self) -> io::Result<Option<usize>> {
        self.reads += 1;
        if self.reads > 5 {
            return Ok(None);
        }
        if self.reads == 2 {
            self.stream.seek(0)?;
        }
        Ok(Some(self.reads))
    }
}

impl StreamFormat<usize> for SeekingFormat {
    fn create_reader(
        &self,
        _config: &Configuration,
        stream: Box<dyn FsDataInputStream>,
        _file_len: i64,
        _split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<usize>>> {
        Ok(Box::new(SeekingReader { stream, reads: 0 }))
    }

    fn restore_reader(
        &self,
        config: &Configuration,
        stream: Box<dyn FsDataInputStream>,
        _restored_offset: i64,
        file_len: i64,
        split_end: i64,
    ) -> io::Result<Box<dyn StreamFormatReader<usize>>> {
        self.create_reader(config, stream, file_len, split_end)
    }

    fn is_splittable(&self) -> bool {
        false
    }
}

#[test]
fn a_seek_ends_the_batch() {
    // After each seek a new batch has to start, however little was read, so the batch
    // holds the records up to and including the one read when the stream was sought.
    let file = write_test_file();
    let adapter = StreamFormatAdapter::new(Arc::new(SeekingFormat));
    let mut reader = adapter
        .create_reader(
            &Configuration::new(),
            &FileSourceSplit::new("s", file.path.clone(), 0, FILE_LEN, 0, FILE_LEN),
        )
        .unwrap();
    let mut batches = Vec::new();
    while let Some(mut batch) = reader.read_batch().unwrap() {
        let mut records = Vec::new();
        while let Some(record) = batch.next() {
            records.push(record.into_record());
        }
        batches.push(records);
    }
    assert_eq!(batches, [vec![1, 2], vec![3, 4, 5]]);
}
