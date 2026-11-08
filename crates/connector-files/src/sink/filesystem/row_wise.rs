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
// {RowWisePartWriter,RowWiseBucketWriter}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `RowWisePartWriter` and `RowWiseBucketWriter`: part files of elements that an
//! [`Encoder`] writes one by one.

use super::{
    InProgressFileRecoverable, InProgressFileWriter, OutputStreamBasedBucketWriter,
    OutputStreamBasedPartFileWriter, PartFileInfo, PartOutputStream, PartWriterFactory,
    PendingFileRecoverable,
};
use crate::sink::Encoder;
use koral_connector_api::fs::{
    Path, RecoverableFsDataOutputStream, RecoverableWriter, ResumeRecoverable,
};
use std::io;
use std::sync::Arc;

/// Flink `RowWisePartWriter`.
pub struct RowWisePartWriter<IN, BucketId> {
    base: OutputStreamBasedPartFileWriter<BucketId>,
    stream: PartOutputStream,
    encoder: Arc<dyn Encoder<IN>>,
}

impl<IN, BucketId> RowWisePartWriter<IN, BucketId> {
    /// The constructor.
    pub fn new(
        bucket_id: BucketId,
        path: Option<Path>,
        current_part_stream: Box<dyn RecoverableFsDataOutputStream>,
        encoder: Arc<dyn Encoder<IN>>,
        creation_time: i64,
    ) -> Self {
        let base = OutputStreamBasedPartFileWriter::new(
            bucket_id,
            path,
            current_part_stream,
            creation_time,
        );
        let stream = base.stream();
        Self {
            base,
            stream,
            encoder,
        }
    }
}

impl<IN, BucketId> PartFileInfo<BucketId> for RowWisePartWriter<IN, BucketId> {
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

impl<IN, BucketId> InProgressFileWriter<IN, BucketId> for RowWisePartWriter<IN, BucketId> {
    fn write(&mut self, element: &IN, current_time: i64) -> io::Result<()> {
        self.encoder.encode(element, &mut self.stream)?;
        self.base.mark_write(current_time);
        Ok(())
    }

    fn persist(&mut self) -> io::Result<Arc<dyn InProgressFileRecoverable>> {
        self.base.persist()
    }

    fn close_for_commit(&mut self) -> io::Result<Arc<dyn PendingFileRecoverable>> {
        self.base.close_for_commit()
    }

    fn dispose(&mut self) {
        self.base.dispose();
    }
}

/// The part writer factory of [`RowWiseBucketWriter`].
pub struct RowWisePartWriterFactory<IN> {
    encoder: Arc<dyn Encoder<IN>>,
}

impl<IN: 'static, BucketId: Clone + 'static> PartWriterFactory<IN, BucketId>
    for RowWisePartWriterFactory<IN>
{
    fn open_new(
        &self,
        bucket_id: &BucketId,
        stream: Box<dyn RecoverableFsDataOutputStream>,
        path: &Path,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>> {
        Ok(Box::new(RowWisePartWriter::new(
            bucket_id.clone(),
            Some(path.clone()),
            stream,
            Arc::clone(&self.encoder),
            creation_time,
        )))
    }

    fn resume_from(
        &self,
        bucket_id: &BucketId,
        stream: Box<dyn RecoverableFsDataOutputStream>,
        path: Option<&Path>,
        _resumable: &dyn ResumeRecoverable,
        creation_time: i64,
    ) -> io::Result<Box<dyn InProgressFileWriter<IN, BucketId>>> {
        Ok(Box::new(RowWisePartWriter::new(
            bucket_id.clone(),
            path.cloned(),
            stream,
            Arc::clone(&self.encoder),
            creation_time,
        )))
    }
}

/// Flink `RowWiseBucketWriter`.
pub type RowWiseBucketWriter<IN, BucketId> =
    OutputStreamBasedBucketWriter<IN, BucketId, RowWisePartWriterFactory<IN>>;

impl<IN, BucketId> RowWiseBucketWriter<IN, BucketId> {
    /// The constructor: a bucket writer over `recoverable_writer` that writes with `encoder`.
    pub fn new(
        recoverable_writer: Arc<dyn RecoverableWriter>,
        encoder: Arc<dyn Encoder<IN>>,
    ) -> Self {
        OutputStreamBasedBucketWriter::with_factory(
            recoverable_writer,
            RowWisePartWriterFactory { encoder },
        )
    }
}
