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

//! Test doubles of the sink tests: Flink's `NoOpRecoverable*`, `NoOpCommitter`, `NoOpBucketWriter`,
//! `FileSinkTestUtils` and a manually triggered processing time service.

#![allow(dead_code)]

use koral_connector_api::fs::{
    CommitRecoverable, CommitRecoverableSerializer, FsOutputStream, Path, RecoverableCommitter,
    RecoverableFsDataOutputStream, RecoverableWriter, ResumeRecoverable,
    ResumeRecoverableSerializer,
};
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::processing_time::{
    ProcessingTimeCallback, ProcessingTimeService, TimerHandle,
};
use koral_connector_api::sink::SinkWriterContext;
use koral_connector_files::sink::filesystem::{
    BucketAssigner, BucketAssignerContext, BucketIdSerializer, BucketWriter,
    InProgressFileRecoverable, InProgressFileWriter, PartFileInfo, PendingFile,
    PendingFileRecoverable, RollingPolicy, SIMPLE_VERSIONED_STRING_SERIALIZER, WriterProperties,
};
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;
use std::sync::Arc;

/// Flink `NoOpRecoverable`.
#[derive(Debug)]
pub struct NoOpRecoverable;

impl CommitRecoverable for NoOpRecoverable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, other: &dyn CommitRecoverable) -> bool {
        other.as_any().is::<NoOpRecoverable>()
    }
}

impl ResumeRecoverable for NoOpRecoverable {}

/// Flink `NoOpCommitter`.
pub struct NoOpCommitter;

impl RecoverableCommitter for NoOpCommitter {
    fn commit(&self) -> io::Result<()> {
        Ok(())
    }

    fn commit_after_recovery(&self) -> io::Result<()> {
        Ok(())
    }

    fn get_recoverable(&self) -> Arc<dyn CommitRecoverable> {
        Arc::new(NoOpRecoverable)
    }
}

/// Flink `NoOpRecoverableFsDataOutputStream`. Java's `persist` returns `null`; a recoverable
/// that is not null is the only value Rust can carry.
pub struct NoOpRecoverableFsDataOutputStream;

impl io::Write for NoOpRecoverableFsDataOutputStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl FsOutputStream for NoOpRecoverableFsDataOutputStream {
    fn pos(&self) -> io::Result<i64> {
        Ok(0)
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }

    fn close(self: Box<Self>) -> io::Result<()> {
        Ok(())
    }
}

impl RecoverableFsDataOutputStream for NoOpRecoverableFsDataOutputStream {
    fn persist(&mut self) -> io::Result<Arc<dyn ResumeRecoverable>> {
        Ok(Arc::new(NoOpRecoverable))
    }

    fn close_for_commit(self: Box<Self>) -> io::Result<Box<dyn RecoverableCommitter>> {
        Ok(Box::new(NoOpCommitter))
    }
}

/// Flink `BaseStubWriter` of `FileWriterBucketTest`, over `NoOpRecoverableWriter`.
pub struct StubWriter {
    pub supports_resume: bool,
}

struct NoOpSerializer;

impl SimpleVersionedSerializer<Arc<dyn CommitRecoverable>> for NoOpSerializer {
    fn version(&self) -> i32 {
        1
    }
    fn serialize(&self, _value: &Arc<dyn CommitRecoverable>) -> io::Result<Vec<u8>> {
        Ok(Vec::new())
    }
    fn deserialize(&self, _version: i32, _bytes: &[u8]) -> io::Result<Arc<dyn CommitRecoverable>> {
        Ok(Arc::new(NoOpRecoverable))
    }
}

impl SimpleVersionedSerializer<Arc<dyn ResumeRecoverable>> for NoOpSerializer {
    fn version(&self) -> i32 {
        1
    }
    fn serialize(&self, _value: &Arc<dyn ResumeRecoverable>) -> io::Result<Vec<u8>> {
        Ok(Vec::new())
    }
    fn deserialize(&self, _version: i32, _bytes: &[u8]) -> io::Result<Arc<dyn ResumeRecoverable>> {
        Ok(Arc::new(NoOpRecoverable))
    }
}

impl RecoverableWriter for StubWriter {
    fn open(&self, _path: &Path) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        Ok(Box::new(NoOpRecoverableFsDataOutputStream))
    }

    fn recover(
        &self,
        _resumable: &dyn ResumeRecoverable,
    ) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        Ok(Box::new(NoOpRecoverableFsDataOutputStream))
    }

    fn requires_cleanup_of_recoverable_state(&self) -> bool {
        false
    }

    fn cleanup_recoverable_state(&self, _resumable: &dyn ResumeRecoverable) -> io::Result<bool> {
        Ok(false)
    }

    fn recover_for_commit(
        &self,
        resumable: &dyn CommitRecoverable,
    ) -> io::Result<Box<dyn RecoverableCommitter>> {
        assert!(resumable.as_any().is::<NoOpRecoverable>());
        Ok(Box::new(NoOpCommitter))
    }

    fn get_commit_recoverable_serializer(&self) -> CommitRecoverableSerializer {
        Arc::new(NoOpSerializer)
    }

    fn get_resume_recoverable_serializer(&self) -> ResumeRecoverableSerializer {
        Arc::new(NoOpSerializer)
    }

    fn supports_resume(&self) -> bool {
        self.supports_resume
    }
}

/// Flink `FileSinkTestUtils.StringIdentityBucketAssigner`.
pub struct StringIdentityBucketAssigner;

impl BucketAssigner<String, String> for StringIdentityBucketAssigner {
    fn get_bucket_id(&self, element: &String, _context: &dyn BucketAssignerContext) -> String {
        element.clone()
    }

    fn get_serializer(&self) -> BucketIdSerializer<String> {
        Arc::new(koral_connector_files::sink::filesystem::SimpleVersionedStringSerializer)
    }
}

/// A `SinkWriter.Context` with a watermark and an optional timestamp (`ContextImpl`).
pub struct ContextImpl {
    pub watermark: i64,
    pub timestamp: Option<i64>,
}

impl ContextImpl {
    pub fn new() -> Self {
        Self {
            watermark: 0,
            timestamp: Some(0),
        }
    }
}

impl SinkWriterContext for ContextImpl {
    fn current_watermark(&self) -> i64 {
        self.watermark
    }

    fn timestamp(&self) -> Option<i64> {
        self.timestamp
    }
}

/// The time, the registration order and the callback of a timer.
type Timer = (i64, u64, Box<dyn ProcessingTimeCallback>);

/// `FileWriterTest.ManuallyTriggeredProcessingTimeService`: a timer at or before now fires at
/// once, a later one when time advances to it.
pub struct ManuallyTriggeredProcessingTimeService {
    now: Cell<i64>,
    timers: RefCell<Vec<Timer>>,
    sequence: Cell<u64>,
}

impl ManuallyTriggeredProcessingTimeService {
    pub fn new() -> Rc<Self> {
        Rc::new(Self {
            now: Cell::new(0),
            timers: RefCell::new(Vec::new()),
            sequence: Cell::new(0),
        })
    }

    /// `advanceTo`.
    pub fn advance_to(&self, time: i64) {
        if time > self.now.get() {
            self.now.set(time);
            loop {
                let next = {
                    let mut timers = self.timers.borrow_mut();
                    let due = timers
                        .iter()
                        .enumerate()
                        .filter(|(_, timer)| timer.0 <= time)
                        .min_by_key(|(_, timer)| (timer.0, timer.1))
                        .map(|(index, _)| index);
                    due.map(|index| timers.remove(index))
                };
                match next {
                    Some((_, _, mut callback)) => callback.on_processing_time(time),
                    None => break,
                }
            }
        }
    }

    /// `getNumActiveTimers`.
    pub fn num_active_timers(&self) -> usize {
        self.timers.borrow().len()
    }
}

struct NoHandle;

impl TimerHandle for NoHandle {
    fn cancel(&self) -> bool {
        false
    }

    fn is_cancelled(&self) -> bool {
        false
    }
}

impl ProcessingTimeService for ManuallyTriggeredProcessingTimeService {
    fn get_current_processing_time(&self) -> i64 {
        self.now.get()
    }

    fn register_timer(
        &self,
        time: i64,
        mut callback: Box<dyn ProcessingTimeCallback>,
    ) -> Box<dyn TimerHandle> {
        if time <= self.now.get() {
            callback.on_processing_time(self.now.get());
        } else {
            let sequence = self.sequence.get();
            self.sequence.set(sequence + 1);
            self.timers.borrow_mut().push((time, sequence, callback));
        }
        Box::new(NoHandle)
    }
}

/// `FileSinkTestUtils.TestPendingFileRecoverable`.
#[derive(Debug, Clone)]
pub struct TestPendingFileRecoverable {
    pub path: Option<Path>,
    pub size: i64,
}

impl TestPendingFileRecoverable {
    pub fn empty() -> Self {
        Self {
            path: None,
            size: -1,
        }
    }

    fn value(&self) -> String {
        format!(
            "{},{}",
            self.size,
            self.path
                .as_ref()
                .map(|path| path.to_uri().to_uri_string())
                .unwrap_or_default()
        )
    }

    fn parse(value: &str) -> Self {
        let mut parts = value.split(',');
        let size = parts.next().unwrap().parse().unwrap();
        let path = parts
            .next()
            .filter(|path| !path.is_empty())
            .map(|path| Path::new(path).unwrap());
        Self { path, size }
    }
}

impl PendingFileRecoverable for TestPendingFileRecoverable {
    fn get_path(&self) -> Option<&Path> {
        self.path.as_ref()
    }

    fn get_size(&self) -> i64 {
        self.size
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, other: &dyn PendingFileRecoverable) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| other.size == self.size && other.path == self.path)
    }
}

/// `FileSinkTestUtils.TestInProgressFileRecoverable`.
#[derive(Debug, Clone)]
pub struct TestInProgressFileRecoverable(pub TestPendingFileRecoverable);

impl TestInProgressFileRecoverable {
    pub fn empty() -> Self {
        Self(TestPendingFileRecoverable::empty())
    }
}

impl PendingFileRecoverable for TestInProgressFileRecoverable {
    fn get_path(&self) -> Option<&Path> {
        self.0.path.as_ref()
    }

    fn get_size(&self) -> i64 {
        self.0.size
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, other: &dyn PendingFileRecoverable) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| other.0.size == self.0.size && other.0.path == self.0.path)
    }
}

impl InProgressFileRecoverable for TestInProgressFileRecoverable {}

/// `FileSinkTestUtils.SimpleVersionedWrapperSerializer` for the pending recoverable.
pub struct PendingWrapperSerializer;

impl SimpleVersionedSerializer<Arc<dyn PendingFileRecoverable>> for PendingWrapperSerializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, value: &Arc<dyn PendingFileRecoverable>) -> io::Result<Vec<u8>> {
        let value = value
            .as_any()
            .downcast_ref::<TestPendingFileRecoverable>()
            .expect("Only subclass of StringValue is supported");
        SIMPLE_VERSIONED_STRING_SERIALIZER.serialize(&value.value())
    }

    fn deserialize(
        &self,
        _version: i32,
        serialized: &[u8],
    ) -> io::Result<Arc<dyn PendingFileRecoverable>> {
        let value = SIMPLE_VERSIONED_STRING_SERIALIZER
            .deserialize(SIMPLE_VERSIONED_STRING_SERIALIZER.version(), serialized)?;
        Ok(Arc::new(TestPendingFileRecoverable::parse(&value)))
    }
}

/// `FileSinkTestUtils.SimpleVersionedWrapperSerializer` for the in-progress recoverable.
pub struct InProgressWrapperSerializer;

impl SimpleVersionedSerializer<Arc<dyn InProgressFileRecoverable>> for InProgressWrapperSerializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, value: &Arc<dyn InProgressFileRecoverable>) -> io::Result<Vec<u8>> {
        let pending: &dyn PendingFileRecoverable = value.as_ref();
        let value = pending
            .as_any()
            .downcast_ref::<TestInProgressFileRecoverable>()
            .expect("Only subclass of StringValue is supported");
        SIMPLE_VERSIONED_STRING_SERIALIZER.serialize(&value.0.value())
    }

    fn deserialize(
        &self,
        _version: i32,
        serialized: &[u8],
    ) -> io::Result<Arc<dyn InProgressFileRecoverable>> {
        let value = SIMPLE_VERSIONED_STRING_SERIALIZER
            .deserialize(SIMPLE_VERSIONED_STRING_SERIALIZER.version(), serialized)?;
        Ok(Arc::new(TestInProgressFileRecoverable(
            TestPendingFileRecoverable::parse(&value),
        )))
    }
}

/// Flink `NoOpBucketWriter`, whose methods are overridden by the tests that use it.
pub struct NoOpBucketWriter;

impl BucketWriter<String, String> for NoOpBucketWriter {
    fn open_new_in_progress_file(
        &self,
        _bucket_id: &String,
        _path: &Path,
        _creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<String, String>>> {
        unimplemented!("NoOpBucketWriter returns null")
    }

    fn resume_in_progress_file_from(
        &self,
        _bucket_id: &String,
        _in_progress_file_snapshot: &dyn InProgressFileRecoverable,
        _creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<String, String>>> {
        unimplemented!("NoOpBucketWriter returns null")
    }

    fn get_properties(&self) -> WriterProperties {
        unimplemented!("NoOpBucketWriter returns null")
    }

    fn recover_pending_file(
        &self,
        _pending_file_recoverable: &dyn PendingFileRecoverable,
    ) -> io::Result<Box<dyn PendingFile>> {
        unimplemented!("NoOpBucketWriter returns null")
    }

    fn cleanup_in_progress_file_recoverable(
        &self,
        _in_progress_file_recoverable: &dyn InProgressFileRecoverable,
    ) -> io::Result<bool> {
        Ok(false)
    }
}

/// Flink `PartSizeAndCheckpointRollingPolicy`.
pub struct PartSizeAndCheckpointRollingPolicy {
    pub max_part_size: i64,
    pub rolling_on_checkpoint: bool,
}

impl<IN, BucketId> RollingPolicy<IN, BucketId> for PartSizeAndCheckpointRollingPolicy {
    fn should_roll_on_checkpoint(
        &self,
        _part_file_state: &dyn PartFileInfo<BucketId>,
    ) -> io::Result<bool> {
        Ok(self.rolling_on_checkpoint)
    }

    fn should_roll_on_event(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
        _element: &IN,
    ) -> io::Result<bool> {
        Ok(part_file_state.get_size()? >= self.max_part_size)
    }

    fn should_roll_on_processing_time(
        &self,
        _part_file_state: &dyn PartFileInfo<BucketId>,
        _current_time: i64,
    ) -> io::Result<bool> {
        Ok(false)
    }
}

/// A stream that counts its closes, over [`NoOpRecoverableFsDataOutputStream`]'s behaviour.
pub struct CloseCountingStream {
    pub closes: Arc<std::sync::atomic::AtomicUsize>,
}

impl io::Write for CloseCountingStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl FsOutputStream for CloseCountingStream {
    fn pos(&self) -> io::Result<i64> {
        Ok(0)
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }

    fn close(self: Box<Self>) -> io::Result<()> {
        self.closes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

impl RecoverableFsDataOutputStream for CloseCountingStream {
    fn persist(&mut self) -> io::Result<Arc<dyn ResumeRecoverable>> {
        Ok(Arc::new(NoOpRecoverable))
    }

    fn close_for_commit(self: Box<Self>) -> io::Result<Box<dyn RecoverableCommitter>> {
        Ok(Box::new(NoOpCommitter))
    }
}

/// A recoverable writer whose streams count their closes.
pub struct CloseCountingWriter {
    pub closes: Arc<std::sync::atomic::AtomicUsize>,
}

impl RecoverableWriter for CloseCountingWriter {
    fn open(&self, _path: &Path) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        Ok(Box::new(CloseCountingStream {
            closes: Arc::clone(&self.closes),
        }))
    }

    fn recover(
        &self,
        _resumable: &dyn ResumeRecoverable,
    ) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        self.open(&Path::new("file:///unused").unwrap())
    }

    fn requires_cleanup_of_recoverable_state(&self) -> bool {
        false
    }

    fn cleanup_recoverable_state(&self, _resumable: &dyn ResumeRecoverable) -> io::Result<bool> {
        Ok(false)
    }

    fn recover_for_commit(
        &self,
        _resumable: &dyn CommitRecoverable,
    ) -> io::Result<Box<dyn RecoverableCommitter>> {
        Ok(Box::new(NoOpCommitter))
    }

    fn get_commit_recoverable_serializer(&self) -> CommitRecoverableSerializer {
        Arc::new(NoOpSerializer)
    }

    fn get_resume_recoverable_serializer(&self) -> ResumeRecoverableSerializer {
        Arc::new(NoOpSerializer)
    }

    fn supports_resume(&self) -> bool {
        true
    }
}
