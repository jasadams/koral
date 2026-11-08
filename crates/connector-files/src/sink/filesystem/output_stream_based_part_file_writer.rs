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
// Modified for Koral from flink-file-sink-common streaming/api/functions/sink/filesystem/
// {AbstractPartFileWriter,OutputStreamBasedPartFileWriter}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `OutputStreamBasedPartFileWriter` and `AbstractPartFileWriter`: the part file writer
//! over a [`RecoverableFsDataOutputStream`], its recoverables and their serializers, and the
//! bucket writer that the row-wise and bulk writers share.
//!
//! Flink's two abstract methods `openNew` and `resumeFrom` of `OutputStreamBasedBucketWriter`
//! are the [`PartWriterFactory`] trait, and the subclasses are [`OutputStreamBasedBucketWriter`]
//! with the factory of [`RowWiseBucketWriter`](super::RowWiseBucketWriter) or
//! [`BulkBucketWriter`](super::BulkBucketWriter).
//!
//! The compaction methods (`asOutputStream`, `ensureWriteType`, `openNewCompactingFile`) are not
//! ported; see the README.

use super::{
    BucketWriter, InProgressFileRecoverable, InProgressFileWriter, PartFileInfo, PendingFile,
    PendingFileRecoverable, WriterProperties,
};
use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use koral_connector_api::fs::{
    CommitRecoverable, CommitRecoverableSerializer, Path, RecoverableCommitter,
    RecoverableFsDataOutputStream, RecoverableWriter, ResumeRecoverable,
    ResumeRecoverableSerializer,
};
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use std::any::Any;
use std::cell::RefCell;
use std::io::{self, Write};
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

/// The open stream of a part file, shared by the part file writer and the bulk writer that
/// Flink's `BulkWriter.Factory.create(FSDataOutputStream)` gives it, as the Java object is.
///
/// After `closeForCommit` or `dispose` the stream is gone, and a write fails with an
/// `IOException`-like error.
#[derive(Clone)]
pub struct PartOutputStream {
    stream: Rc<RefCell<Option<Box<dyn RecoverableFsDataOutputStream>>>>,
}

fn closed() -> io::Error {
    io::Error::other("Stream closed.")
}

impl PartOutputStream {
    fn new(stream: Box<dyn RecoverableFsDataOutputStream>) -> Self {
        Self {
            stream: Rc::new(RefCell::new(Some(stream))),
        }
    }

    /// `getPos`.
    pub fn pos(&self) -> io::Result<i64> {
        match &*self.stream.borrow() {
            Some(stream) => stream.pos(),
            None => Err(closed()),
        }
    }

    /// `sync`.
    pub fn sync(&self) -> io::Result<()> {
        match &*self.stream.borrow() {
            Some(stream) => stream.sync(),
            None => Err(closed()),
        }
    }

    fn take(&self) -> io::Result<Box<dyn RecoverableFsDataOutputStream>> {
        self.stream.borrow_mut().take().ok_or_else(closed)
    }
}

impl Write for PartOutputStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match &mut *self.stream.borrow_mut() {
            Some(stream) => stream.write(buffer),
            None => Err(closed()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut *self.stream.borrow_mut() {
            Some(stream) => stream.flush(),
            None => Err(closed()),
        }
    }
}

/// Flink `AbstractPartFileWriter` and the state of `OutputStreamBasedPartFileWriter`: the
/// bookkeeping every row-wise and bulk part writer shares.
pub struct OutputStreamBasedPartFileWriter<BucketId> {
    bucket_id: BucketId,
    creation_time: i64,
    last_update_time: i64,
    current_part_stream: PartOutputStream,
    target_path: Option<Path>,
}

impl<BucketId> OutputStreamBasedPartFileWriter<BucketId> {
    /// The constructor.
    pub fn new(
        bucket_id: BucketId,
        path: Option<Path>,
        recoverable_fs_data_output_stream: Box<dyn RecoverableFsDataOutputStream>,
        create_time: i64,
    ) -> Self {
        Self {
            bucket_id,
            creation_time: create_time,
            last_update_time: create_time,
            current_part_stream: PartOutputStream::new(recoverable_fs_data_output_stream),
            target_path: path,
        }
    }

    /// The stream, to hand to a bulk writer.
    pub fn stream(&self) -> PartOutputStream {
        self.current_part_stream.clone()
    }

    /// `markWrite`.
    pub fn mark_write(&mut self, now: i64) {
        self.last_update_time = now;
    }

    /// `persist`.
    pub fn persist(&mut self) -> io::Result<Arc<dyn InProgressFileRecoverable>> {
        let resume = match &mut *self.current_part_stream.stream.borrow_mut() {
            Some(stream) => stream.persist()?,
            None => return Err(closed()),
        };
        Ok(Arc::new(OutputStreamBasedInProgressFileRecoverable::new(
            resume,
            self.target_path.clone(),
        )))
    }

    /// `closeForCommit`.
    pub fn close_for_commit(&mut self) -> io::Result<Arc<dyn PendingFileRecoverable>> {
        let size = self.current_part_stream.pos()?;
        let committer = self.current_part_stream.take()?.close_for_commit()?;
        Ok(Arc::new(OutputStreamBasedPendingFileRecoverable::new(
            committer.get_recoverable(),
            self.target_path.clone(),
            size,
        )))
    }

    /// `dispose`: `IOUtils.closeQuietly` of the stream.
    pub fn dispose(&mut self) {
        if let Some(stream) = self.current_part_stream.stream.borrow_mut().take() {
            let _ = stream.close();
        }
    }
}

impl<BucketId> PartFileInfo<BucketId> for OutputStreamBasedPartFileWriter<BucketId> {
    fn get_bucket_id(&self) -> &BucketId {
        &self.bucket_id
    }

    fn get_creation_time(&self) -> i64 {
        self.creation_time
    }

    fn get_size(&self) -> io::Result<i64> {
        self.current_part_stream.pos()
    }

    fn get_last_update_time(&self) -> i64 {
        self.last_update_time
    }
}

/// Flink `OutputStreamBasedPartFileWriter.OutputStreamBasedPendingFileRecoverable`.
#[derive(Clone, Debug)]
pub struct OutputStreamBasedPendingFileRecoverable {
    commit_recoverable: Arc<dyn CommitRecoverable>,
    target_path: Option<Path>,
    file_size: i64,
}

impl OutputStreamBasedPendingFileRecoverable {
    /// The constructor with a path and a size; Flink's deprecated one with only the
    /// recoverable is `new(commit_recoverable, None, -1)`.
    pub fn new(
        commit_recoverable: Arc<dyn CommitRecoverable>,
        target_path: Option<Path>,
        file_size: i64,
    ) -> Self {
        Self {
            commit_recoverable,
            target_path,
            file_size,
        }
    }

    /// `getCommitRecoverable`.
    pub fn get_commit_recoverable(&self) -> &Arc<dyn CommitRecoverable> {
        &self.commit_recoverable
    }
}

impl PartialEq for OutputStreamBasedPendingFileRecoverable {
    fn eq(&self, other: &Self) -> bool {
        self.file_size == other.file_size
            && self
                .commit_recoverable
                .equals(other.commit_recoverable.as_ref())
            && self.target_path == other.target_path
    }
}

impl PendingFileRecoverable for OutputStreamBasedPendingFileRecoverable {
    fn get_path(&self) -> Option<&Path> {
        self.target_path.as_ref()
    }

    fn get_size(&self) -> i64 {
        self.file_size
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, other: &dyn PendingFileRecoverable) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| other == self)
    }
}

/// Flink `OutputStreamBasedPartFileWriter.OutputStreamBasedInProgressFileRecoverable`.
#[derive(Clone, Debug)]
pub struct OutputStreamBasedInProgressFileRecoverable {
    resume_recoverable: Arc<dyn ResumeRecoverable>,
    target_path: Option<Path>,
}

impl OutputStreamBasedInProgressFileRecoverable {
    /// The constructor with a path; Flink's deprecated one with only the recoverable is
    /// `new(resume_recoverable, None)`.
    pub fn new(resume_recoverable: Arc<dyn ResumeRecoverable>, target_path: Option<Path>) -> Self {
        Self {
            resume_recoverable,
            target_path,
        }
    }

    /// `getResumeRecoverable`.
    pub fn get_resume_recoverable(&self) -> &Arc<dyn ResumeRecoverable> {
        &self.resume_recoverable
    }
}

impl PartialEq for OutputStreamBasedInProgressFileRecoverable {
    fn eq(&self, other: &Self) -> bool {
        let this: &dyn CommitRecoverable = self.resume_recoverable.as_ref();
        let that: &dyn CommitRecoverable = other.resume_recoverable.as_ref();
        this.equals(that) && self.target_path == other.target_path
    }
}

impl PendingFileRecoverable for OutputStreamBasedInProgressFileRecoverable {
    fn get_path(&self) -> Option<&Path> {
        self.target_path.as_ref()
    }

    fn get_size(&self) -> i64 {
        -1
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, other: &dyn PendingFileRecoverable) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| other == self)
    }
}

impl InProgressFileRecoverable for OutputStreamBasedInProgressFileRecoverable {}

fn validate_magic_number(input: &mut DataInputDeserializer<'_>, expected: i32) -> io::Result<()> {
    let magic_number = input.read_int()?;
    if magic_number != expected {
        return Err(io::Error::other(format!(
            "Corrupt data: Unexpected magic number {:08X}",
            magic_number as u32
        )));
    }
    Ok(())
}

fn unrecognized_version(version: i32) -> io::Error {
    io::Error::other(format!("Unrecognized version or corrupt state: {version}"))
}

fn read_optional_path(input: &mut DataInputDeserializer<'_>) -> io::Result<Option<Path>> {
    if input.read_boolean()? {
        Ok(Some(Path::new(&input.read_utf()?)?))
    } else {
        Ok(None)
    }
}

fn write_optional_path(out: &mut DataOutputSerializer, path: Option<&Path>) -> io::Result<()> {
    out.write_boolean(path.is_some());
    if let Some(path) = path {
        out.write_utf(&path.to_uri().to_uri_string())?;
    }
    Ok(())
}

/// Flink `OutputStreamBasedInProgressFileRecoverableSerializer`: version 2.
pub struct OutputStreamBasedInProgressFileRecoverableSerializer {
    resume_serializer: ResumeRecoverableSerializer,
}

impl OutputStreamBasedInProgressFileRecoverableSerializer {
    const MAGIC_NUMBER: i32 = 0xb3a4073d_u32 as i32;

    /// The constructor.
    pub fn new(resume_serializer: ResumeRecoverableSerializer) -> Self {
        Self { resume_serializer }
    }

    /// `getResumeRecoverableSerializer`.
    pub fn get_resume_serializer(&self) -> ResumeRecoverableSerializer {
        Arc::clone(&self.resume_serializer)
    }
}

impl SimpleVersionedSerializer<Arc<dyn InProgressFileRecoverable>>
    for OutputStreamBasedInProgressFileRecoverableSerializer
{
    fn version(&self) -> i32 {
        2
    }

    fn serialize(&self, value: &Arc<dyn InProgressFileRecoverable>) -> io::Result<Vec<u8>> {
        let recoverable = cast_in_progress(value.as_ref());
        let mut out = DataOutputSerializer::new();
        out.write_int(Self::MAGIC_NUMBER);
        write_optional_path(&mut out, recoverable.target_path.as_ref())?;
        SimpleVersionedSerialization::write_version_and_serialize_to(
            self.resume_serializer.as_ref(),
            &recoverable.resume_recoverable,
            &mut out,
        )?;
        Ok(out.into_vec())
    }

    fn deserialize(
        &self,
        version: i32,
        serialized: &[u8],
    ) -> io::Result<Arc<dyn InProgressFileRecoverable>> {
        let mut input = DataInputDeserializer::new(serialized);
        match version {
            1 => {
                validate_magic_number(&mut input, Self::MAGIC_NUMBER)?;
                let resume = SimpleVersionedSerialization::read_version_and_deserialize_from(
                    self.resume_serializer.as_ref(),
                    &mut input,
                )?;
                Ok(Arc::new(OutputStreamBasedInProgressFileRecoverable::new(
                    resume, None,
                )))
            }
            2 => {
                validate_magic_number(&mut input, Self::MAGIC_NUMBER)?;
                let path = read_optional_path(&mut input)?;
                let resume = SimpleVersionedSerialization::read_version_and_deserialize_from(
                    self.resume_serializer.as_ref(),
                    &mut input,
                )?;
                Ok(Arc::new(OutputStreamBasedInProgressFileRecoverable::new(
                    resume, path,
                )))
            }
            _ => Err(unrecognized_version(version)),
        }
    }
}

/// Flink `OutputStreamBasedPendingFileRecoverableSerializer`: version 2.
pub struct OutputStreamBasedPendingFileRecoverableSerializer {
    commit_serializer: CommitRecoverableSerializer,
}

impl OutputStreamBasedPendingFileRecoverableSerializer {
    const MAGIC_NUMBER: i32 = 0x2c853c89;

    /// The constructor.
    pub fn new(commit_serializer: CommitRecoverableSerializer) -> Self {
        Self { commit_serializer }
    }

    /// `getCommitRecoverableSerializer`.
    pub fn get_commit_serializer(&self) -> CommitRecoverableSerializer {
        Arc::clone(&self.commit_serializer)
    }
}

impl SimpleVersionedSerializer<Arc<dyn PendingFileRecoverable>>
    for OutputStreamBasedPendingFileRecoverableSerializer
{
    fn version(&self) -> i32 {
        2
    }

    fn serialize(&self, value: &Arc<dyn PendingFileRecoverable>) -> io::Result<Vec<u8>> {
        let recoverable = cast_pending(value.as_ref());
        let mut out = DataOutputSerializer::new();
        out.write_int(Self::MAGIC_NUMBER);
        write_optional_path(&mut out, recoverable.target_path.as_ref())?;
        out.write_long(recoverable.file_size);
        SimpleVersionedSerialization::write_version_and_serialize_to(
            self.commit_serializer.as_ref(),
            &recoverable.commit_recoverable,
            &mut out,
        )?;
        Ok(out.into_vec())
    }

    fn deserialize(
        &self,
        version: i32,
        serialized: &[u8],
    ) -> io::Result<Arc<dyn PendingFileRecoverable>> {
        let mut input = DataInputDeserializer::new(serialized);
        match version {
            1 => {
                validate_magic_number(&mut input, Self::MAGIC_NUMBER)?;
                let commit = SimpleVersionedSerialization::read_version_and_deserialize_from(
                    self.commit_serializer.as_ref(),
                    &mut input,
                )?;
                Ok(Arc::new(OutputStreamBasedPendingFileRecoverable::new(
                    commit, None, -1,
                )))
            }
            2 => {
                validate_magic_number(&mut input, Self::MAGIC_NUMBER)?;
                let path = read_optional_path(&mut input)?;
                let size = input.read_long()?;
                let commit = SimpleVersionedSerialization::read_version_and_deserialize_from(
                    self.commit_serializer.as_ref(),
                    &mut input,
                )?;
                Ok(Arc::new(OutputStreamBasedPendingFileRecoverable::new(
                    commit, path, size,
                )))
            }
            _ => Err(unrecognized_version(version)),
        }
    }
}

/// The cast of Java's `(OutputStreamBasedInProgressFileRecoverable) recoverable`: a
/// `ClassCastException` for a recoverable of another bucket writer.
fn cast_in_progress(
    recoverable: &dyn InProgressFileRecoverable,
) -> &OutputStreamBasedInProgressFileRecoverable {
    let pending: &dyn PendingFileRecoverable = recoverable;
    pending
        .as_any()
        .downcast_ref::<OutputStreamBasedInProgressFileRecoverable>()
        .unwrap_or_else(|| panic!("java.lang.ClassCastException: {recoverable:?}"))
}

/// The cast of Java's `(OutputStreamBasedPendingFileRecoverable) recoverable`.
fn cast_pending(
    recoverable: &dyn PendingFileRecoverable,
) -> &OutputStreamBasedPendingFileRecoverable {
    recoverable
        .as_any()
        .downcast_ref::<OutputStreamBasedPendingFileRecoverable>()
        .unwrap_or_else(|| panic!("java.lang.ClassCastException: {recoverable:?}"))
}

/// Flink `OutputStreamBasedPendingFile`.
struct OutputStreamBasedPendingFile {
    committer: Box<dyn RecoverableCommitter>,
}

impl PendingFile for OutputStreamBasedPendingFile {
    fn commit(&self) -> io::Result<()> {
        self.committer.commit()
    }

    fn commit_after_recovery(&self) -> io::Result<()> {
        self.committer.commit_after_recovery()
    }
}

/// The two abstract methods of Flink's `OutputStreamBasedBucketWriter`: how a part file writer
/// is made over a stream, new or resumed.
pub trait PartWriterFactory<IN, BucketId>: Send + Sync {
    /// `openNew`.
    fn open_new(
        &self,
        bucket_id: &BucketId,
        stream: Box<dyn RecoverableFsDataOutputStream>,
        path: &Path,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>>;

    /// `resumeFrom`.
    fn resume_from(
        &self,
        bucket_id: &BucketId,
        stream: Box<dyn RecoverableFsDataOutputStream>,
        path: Option<&Path>,
        resumable: &dyn ResumeRecoverable,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>>;
}

/// Flink `OutputStreamBasedBucketWriter`: the bucket writer over a [`RecoverableWriter`].
pub struct OutputStreamBasedBucketWriter<IN, BucketId, F> {
    recoverable_writer: Arc<dyn RecoverableWriter>,
    factory: F,
    types: PhantomData<fn(&IN, &BucketId)>,
}

impl<IN, BucketId, F> OutputStreamBasedBucketWriter<IN, BucketId, F> {
    /// The constructor.
    pub fn with_factory(recoverable_writer: Arc<dyn RecoverableWriter>, factory: F) -> Self {
        Self {
            recoverable_writer,
            factory,
            types: PhantomData,
        }
    }
}

impl<IN, BucketId, F> BucketWriter<IN, BucketId> for OutputStreamBasedBucketWriter<IN, BucketId, F>
where
    F: PartWriterFactory<IN, BucketId>,
{
    fn open_new_in_progress_file(
        &self,
        bucket_id: &BucketId,
        path: &Path,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>> {
        self.factory.open_new(
            bucket_id,
            self.recoverable_writer.open(path)?,
            path,
            creation_time,
        )
    }

    fn resume_in_progress_file_from(
        &self,
        bucket_id: &BucketId,
        in_progress_file_recoverable: &dyn InProgressFileRecoverable,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>> {
        let recoverable = cast_in_progress(in_progress_file_recoverable);
        let resumable = recoverable.get_resume_recoverable();
        let stream = self.recoverable_writer.recover(resumable.as_ref())?;
        self.factory.resume_from(
            bucket_id,
            stream,
            recoverable.target_path.as_ref(),
            resumable.as_ref(),
            creation_time,
        )
    }

    fn get_properties(&self) -> WriterProperties {
        // The recoverable writer's serializers are shared, so that a state or a committable
        // written by one bucket writer is read by another.
        WriterProperties::new(
            Arc::new(OutputStreamBasedInProgressFileRecoverableSerializer::new(
                self.recoverable_writer.get_resume_recoverable_serializer(),
            )),
            Arc::new(OutputStreamBasedPendingFileRecoverableSerializer::new(
                self.recoverable_writer.get_commit_recoverable_serializer(),
            )),
            self.recoverable_writer.supports_resume(),
        )
    }

    fn recover_pending_file(
        &self,
        pending_file_recoverable: &dyn PendingFileRecoverable,
    ) -> io::Result<Box<dyn PendingFile>> {
        let any = pending_file_recoverable.as_any();
        let committer = if let Some(pending) =
            any.downcast_ref::<OutputStreamBasedPendingFileRecoverable>()
        {
            self.recoverable_writer
                .recover_for_commit(pending.get_commit_recoverable().as_ref())?
        } else if let Some(in_progress) =
            any.downcast_ref::<OutputStreamBasedInProgressFileRecoverable>()
        {
            let resumable: &dyn CommitRecoverable = in_progress.get_resume_recoverable().as_ref();
            self.recoverable_writer.recover_for_commit(resumable)?
        } else {
            panic!("can not recover from the pendingFileRecoverable");
        };
        Ok(Box::new(OutputStreamBasedPendingFile { committer }))
    }

    fn cleanup_in_progress_file_recoverable(
        &self,
        in_progress_file_recoverable: &dyn InProgressFileRecoverable,
    ) -> io::Result<bool> {
        let recoverable = cast_in_progress(in_progress_file_recoverable);
        self.recoverable_writer
            .cleanup_recoverable_state(recoverable.get_resume_recoverable().as_ref())
    }
}
