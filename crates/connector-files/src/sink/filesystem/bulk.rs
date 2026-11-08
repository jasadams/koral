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
// {BulkPartWriter,BulkBucketWriter}.java and flink-core api/common/serialization/BulkWriter.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `BulkWriter`, `BulkPartWriter` and `BulkBucketWriter`: part files that a format writer
//! writes as a whole, and that cannot be resumed.

use super::{
    InProgressFileRecoverable, InProgressFileWriter, OutputStreamBasedBucketWriter,
    OutputStreamBasedPartFileWriter, PartFileInfo, PartOutputStream, PartWriterFactory,
    PendingFileRecoverable,
};
use koral_connector_api::fs::{
    Path, RecoverableFsDataOutputStream, RecoverableWriter, ResumeRecoverable,
};
use std::io;
use std::sync::Arc;

/// Flink `BulkWriter<T>`: a format writer over an output stream.
pub trait BulkWriter<T> {
    /// `addElement`.
    fn add_element(&mut self, element: &T) -> io::Result<()>;

    /// `flush`.
    fn flush(&mut self) -> io::Result<()>;

    /// `finish`: finishes the file without closing the stream.
    fn finish(&mut self) -> io::Result<()>;
}

/// Flink `BulkWriter.Factory<T>`: creates a writer over the stream of a part file.
pub trait BulkWriterFactory<T>: Send + Sync {
    /// `create`.
    fn create(&self, out: PartOutputStream) -> io::Result<Box<dyn BulkWriter<T>>>;
}

/// Flink `BulkPartWriter`.
pub struct BulkPartWriter<IN, BucketId> {
    base: OutputStreamBasedPartFileWriter<BucketId>,
    writer: Box<dyn BulkWriter<IN>>,
}

impl<IN, BucketId> BulkPartWriter<IN, BucketId> {
    /// The constructor.
    pub fn new(
        bucket_id: BucketId,
        path: Option<Path>,
        current_part_stream: Box<dyn RecoverableFsDataOutputStream>,
        writer_factory: &dyn BulkWriterFactory<IN>,
        creation_time: i64,
    ) -> io::Result<Self> {
        let base = OutputStreamBasedPartFileWriter::new(
            bucket_id,
            path,
            current_part_stream,
            creation_time,
        );
        let writer = writer_factory.create(base.stream())?;
        Ok(Self { base, writer })
    }
}

impl<IN, BucketId> PartFileInfo<BucketId> for BulkPartWriter<IN, BucketId> {
    fn get_bucket_id(&self) -> &BucketId {
        self.base.get_bucket_id()
    }

    fn get_creation_time(&self) -> i64 {
        self.base.get_creation_time()
    }

    fn get_size(&self) -> io::Result<i64> {
        self.base.get_size()
    }

    fn get_last_update_time(&self) -> i64 {
        self.base.get_last_update_time()
    }
}

impl<IN, BucketId> InProgressFileWriter<IN, BucketId> for BulkPartWriter<IN, BucketId> {
    fn write(&mut self, element: &IN, current_time: i64) -> io::Result<()> {
        self.writer.add_element(element)?;
        self.base.mark_write(current_time);
        Ok(())
    }

    /// Java throws an `UnsupportedOperationException`, which no caller catches.
    fn persist(&mut self) -> io::Result<Arc<dyn InProgressFileRecoverable>> {
        panic!(
            "java.lang.UnsupportedOperationException: Bulk Part Writers do not support \"pause and resume\" operations."
        );
    }

    fn close_for_commit(&mut self) -> io::Result<Arc<dyn PendingFileRecoverable>> {
        self.writer.flush()?;
        self.writer.finish()?;
        self.base.close_for_commit()
    }

    fn dispose(&mut self) {
        self.base.dispose();
    }
}

/// The part writer factory of [`BulkBucketWriter`].
pub struct BulkPartWriterFactory<IN> {
    writer_factory: Arc<dyn BulkWriterFactory<IN>>,
}

impl<IN: 'static, BucketId: Clone + 'static> PartWriterFactory<IN, BucketId>
    for BulkPartWriterFactory<IN>
{
    fn open_new(
        &self,
        bucket_id: &BucketId,
        stream: Box<dyn RecoverableFsDataOutputStream>,
        path: &Path,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>> {
        Ok(Box::new(BulkPartWriter::new(
            bucket_id.clone(),
            Some(path.clone()),
            stream,
            self.writer_factory.as_ref(),
            creation_time,
        )?))
    }

    fn resume_from(
        &self,
        bucket_id: &BucketId,
        stream: Box<dyn RecoverableFsDataOutputStream>,
        path: Option<&Path>,
        _resumable: &dyn ResumeRecoverable,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>> {
        Ok(Box::new(BulkPartWriter::new(
            bucket_id.clone(),
            path.cloned(),
            stream,
            self.writer_factory.as_ref(),
            creation_time,
        )?))
    }
}

/// Flink `BulkBucketWriter`.
pub type BulkBucketWriter<IN, BucketId> =
    OutputStreamBasedBucketWriter<IN, BucketId, BulkPartWriterFactory<IN>>;

impl<IN, BucketId> BulkBucketWriter<IN, BucketId> {
    /// The constructor: a bucket writer over `recoverable_writer` that writes with the writers
    /// of `writer_factory`.
    pub fn new(
        recoverable_writer: Arc<dyn RecoverableWriter>,
        writer_factory: Arc<dyn BulkWriterFactory<IN>>,
    ) -> Self {
        OutputStreamBasedBucketWriter::with_factory(
            recoverable_writer,
            BulkPartWriterFactory { writer_factory },
        )
    }
}
