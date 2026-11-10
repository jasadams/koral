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
// Modified for Koral from flink-connector-files file/sink/FileSink.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `FileSink`: the row-format and bulk-format file sinks and their builders.
//!
//! Compaction (`enableCompact`, `disableCompact`, `addPreCommitTopology`) is deferred; see the
//! README. A [`FileSink`] of [`Change`] implements the Koral [`Sink`] contract: its writer
//! states and committables are bytes, written and read with their serializer's version.

use super::committer::FileCommitter;
use super::file_sink_committable::{FileSinkCommittable, FileSinkCommittableSerializer};
use super::filesystem::{
    BucketAssigner, BucketWriter, BulkBucketWriter, BulkWriterFactory, CheckpointRollingPolicy,
    DateTimeBucketAssigner, DefaultRollingPolicy, OnCheckpointRollingPolicy, OutputFileConfig,
    RollOnEveryCheckpoint, RollingPolicy, RowWiseBucketWriter,
};
use super::serialization::Encoder;
use super::writer::{
    DefaultFileWriterBucketFactory, FileWriter, FileWriterBucketFactory, FileWriterBucketState,
    FileWriterBucketStateSerializer,
};
use koral_connector_api::fs::{FileSystem, Path};
use koral_connector_api::io::{SimpleVersionedSerialization, SimpleVersionedSerializer};
use koral_connector_api::processing_time::ProcessingTimeService;
use koral_connector_api::sink::{
    Committer, CommitterInit, Sink, SinkError, SinkWriter, SinkWriterContext, WriterInit,
};
use koral_types::Change;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

/// `BucketsBuilder.DEFAULT_BUCKET_CHECK_INTERVAL`: one minute.
const DEFAULT_BUCKET_CHECK_INTERVAL: i64 = 60 * 1000;

/// Flink `FileSink.BucketsBuilder`, which is private in Flink: how a sink makes its writer,
/// committer and serializers.
trait BucketsBuilder<IN>: Send + Sync {
    fn create_writer(
        &self,
        processing_time_service: Rc<dyn ProcessingTimeService>,
    ) -> io::Result<FileWriter<IN>>;

    fn create_bucket_writer(&self) -> io::Result<Arc<dyn BucketWriter<IN, String>>>;
}

/// Flink `FileSink<IN>`.
pub struct FileSink<IN> {
    buckets_builder: Box<dyn BucketsBuilder<IN>>,
}

impl<IN: 'static> FileSink<IN> {
    fn new(buckets_builder: Box<dyn BucketsBuilder<IN>>) -> Self {
        Self { buckets_builder }
    }

    /// `createWriter` and `restoreWriter`: a writer that starts from `recovered_state`.
    pub fn restore_writer(
        &self,
        processing_time_service: Rc<dyn ProcessingTimeService>,
        recovered_state: &[FileWriterBucketState],
    ) -> io::Result<FileWriter<IN>> {
        let mut writer = self
            .buckets_builder
            .create_writer(processing_time_service)?;
        writer.initialize_state(recovered_state)?;
        Ok(writer)
    }

    /// `createWriter`.
    pub fn create_file_writer(
        &self,
        processing_time_service: Rc<dyn ProcessingTimeService>,
    ) -> io::Result<FileWriter<IN>> {
        self.restore_writer(processing_time_service, &[])
    }

    /// `getWriterStateSerializer`. Java wraps the `IOException` in an unchecked
    /// `FlinkRuntimeException`; the error here has its message, `Could not create writer
    /// state serializer.`, and the `IOException` as its source.
    pub fn get_writer_state_serializer(&self) -> io::Result<FileWriterBucketStateSerializer> {
        let properties = self
            .buckets_builder
            .create_bucket_writer()
            .map_err(|cause| runtime_exception("Could not create writer state serializer.", cause))?
            .get_properties();
        Ok(FileWriterBucketStateSerializer::new(
            properties.get_in_progress_file_recoverable_serializer(),
            properties.get_pending_file_recoverable_serializer(),
        ))
    }

    /// `createCommitter`.
    pub fn create_file_committer(&self) -> io::Result<FileCommitter<IN>> {
        Ok(FileCommitter::new(
            self.buckets_builder.create_bucket_writer()?,
        ))
    }

    /// `getCommittableSerializer`. Java wraps the `IOException` in an unchecked
    /// `FlinkRuntimeException`; the error here has its message, `Could not create committable
    /// serializer.`, and the `IOException` as its source.
    pub fn get_committable_serializer(&self) -> io::Result<FileSinkCommittableSerializer> {
        let properties = self
            .buckets_builder
            .create_bucket_writer()
            .map_err(|cause| runtime_exception("Could not create committable serializer.", cause))?
            .get_properties();
        Ok(FileSinkCommittableSerializer::new(
            properties.get_pending_file_recoverable_serializer(),
            properties.get_in_progress_file_recoverable_serializer(),
        ))
    }

    /// `createBucketWriter` of the builder.
    pub fn create_bucket_writer(&self) -> io::Result<Arc<dyn BucketWriter<IN, String>>> {
        self.buckets_builder.create_bucket_writer()
    }

    /// `forRowFormat`.
    pub fn for_row_format(
        base_path: Path,
        encoder: Arc<dyn Encoder<IN>>,
    ) -> DefaultRowFormatBuilder<IN> {
        DefaultRowFormatBuilder::new(base_path, encoder, Arc::new(DateTimeBucketAssigner::new()))
    }

    /// `forBulkFormat`.
    pub fn for_bulk_format(
        base_path: Path,
        bulk_writer_factory: Arc<dyn BulkWriterFactory<IN>>,
    ) -> DefaultBulkFormatBuilder<IN> {
        DefaultBulkFormatBuilder::new(
            base_path,
            bulk_writer_factory,
            Arc::new(DateTimeBucketAssigner::new()),
        )
    }
}

/// Java's `FlinkRuntimeException` wrapping an `IOException`.
#[derive(Debug)]
struct FlinkRuntimeException {
    message: &'static str,
    cause: io::Error,
}

impl std::fmt::Display for FlinkRuntimeException {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.message)
    }
}

impl std::error::Error for FlinkRuntimeException {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

fn runtime_exception(message: &'static str, cause: io::Error) -> io::Error {
    io::Error::other(FlinkRuntimeException { message, cause })
}

/// `FileSystem.get(basePath.toUri()).createRecoverableWriter()`.
fn create_recoverable_writer(
    base_path: &Path,
) -> io::Result<Arc<dyn koral_connector_api::fs::RecoverableWriter>> {
    <dyn FileSystem>::get(base_path.to_uri())?.create_recoverable_writer()
}

/// Flink `FileSink.RowFormatBuilder` and `DefaultRowFormatBuilder`.
pub struct DefaultRowFormatBuilder<IN> {
    base_path: Path,
    bucket_check_interval: i64,
    encoder: Arc<dyn Encoder<IN>>,
    bucket_factory: Arc<dyn FileWriterBucketFactory<IN>>,
    bucket_assigner: Arc<dyn BucketAssigner<IN, String>>,
    rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
    output_file_config: OutputFileConfig,
}

/// Flink's `RowFormatBuilder` has the same name as its default subclass here.
pub type RowFormatBuilder<IN> = DefaultRowFormatBuilder<IN>;

impl<IN: 'static> DefaultRowFormatBuilder<IN> {
    fn new(
        base_path: Path,
        encoder: Arc<dyn Encoder<IN>>,
        bucket_assigner: Arc<dyn BucketAssigner<IN, String>>,
    ) -> Self {
        Self {
            base_path,
            bucket_check_interval: DEFAULT_BUCKET_CHECK_INTERVAL,
            encoder,
            bucket_assigner,
            rolling_policy: Arc::new(DefaultRollingPolicy::<IN, String>::builder().build()),
            bucket_factory: Arc::new(DefaultFileWriterBucketFactory),
            output_file_config: OutputFileConfig::builder().build(),
        }
    }

    /// `withBucketCheckInterval`.
    pub fn with_bucket_check_interval(mut self, interval: i64) -> Self {
        self.bucket_check_interval = interval;
        self
    }

    /// `withBucketAssigner`.
    pub fn with_bucket_assigner(mut self, assigner: Arc<dyn BucketAssigner<IN, String>>) -> Self {
        self.bucket_assigner = assigner;
        self
    }

    /// `withRollingPolicy`.
    pub fn with_rolling_policy(mut self, policy: Arc<dyn RollingPolicy<IN, String>>) -> Self {
        self.rolling_policy = policy;
        self
    }

    /// `withOutputFileConfig`.
    pub fn with_output_file_config(mut self, output_file_config: OutputFileConfig) -> Self {
        self.output_file_config = output_file_config;
        self
    }

    /// The `FileWriterBucketFactory` constructor argument of the protected constructor.
    pub fn with_bucket_factory<F: FileWriterBucketFactory<IN> + 'static>(
        mut self,
        bucket_factory: F,
    ) -> Self {
        self.bucket_factory = Arc::new(bucket_factory);
        self
    }

    /// `build`.
    pub fn build(self) -> FileSink<IN> {
        FileSink::new(Box::new(self))
    }
}

impl<IN: 'static> BucketsBuilder<IN> for DefaultRowFormatBuilder<IN> {
    fn create_writer(
        &self,
        processing_time_service: Rc<dyn ProcessingTimeService>,
    ) -> io::Result<FileWriter<IN>> {
        Ok(FileWriter::new(
            self.base_path.clone(),
            Arc::clone(&self.bucket_assigner),
            Arc::clone(&self.bucket_factory),
            self.create_bucket_writer()?,
            Arc::clone(&self.rolling_policy),
            self.output_file_config.clone(),
            processing_time_service,
            self.bucket_check_interval,
        ))
    }

    fn create_bucket_writer(&self) -> io::Result<Arc<dyn BucketWriter<IN, String>>> {
        Ok(Arc::new(RowWiseBucketWriter::new(
            create_recoverable_writer(&self.base_path)?,
            Arc::clone(&self.encoder),
        )))
    }
}

/// Flink `FileSink.BulkFormatBuilder` and `DefaultBulkFormatBuilder`.
pub struct DefaultBulkFormatBuilder<IN> {
    base_path: Path,
    bucket_check_interval: i64,
    writer_factory: Arc<dyn BulkWriterFactory<IN>>,
    bucket_factory: Arc<dyn FileWriterBucketFactory<IN>>,
    bucket_assigner: Arc<dyn BucketAssigner<IN, String>>,
    rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
    output_file_config: OutputFileConfig,
    custom_bucket_factory: bool,
}

/// Flink's `BulkFormatBuilder` has the same name as its default subclass here.
pub type BulkFormatBuilder<IN> = DefaultBulkFormatBuilder<IN>;

impl<IN: 'static> DefaultBulkFormatBuilder<IN> {
    fn new(
        base_path: Path,
        writer_factory: Arc<dyn BulkWriterFactory<IN>>,
        bucket_assigner: Arc<dyn BucketAssigner<IN, String>>,
    ) -> Self {
        Self {
            base_path,
            bucket_check_interval: DEFAULT_BUCKET_CHECK_INTERVAL,
            writer_factory,
            bucket_assigner,
            rolling_policy: Arc::new(OnCheckpointRollingPolicy::build()),
            bucket_factory: Arc::new(DefaultFileWriterBucketFactory),
            output_file_config: OutputFileConfig::builder().build(),
            custom_bucket_factory: false,
        }
    }

    /// `withBucketCheckInterval`.
    pub fn with_bucket_check_interval(mut self, interval: i64) -> Self {
        self.bucket_check_interval = interval;
        self
    }

    /// `withBucketAssigner`.
    pub fn with_bucket_assigner(mut self, assigner: Arc<dyn BucketAssigner<IN, String>>) -> Self {
        self.bucket_assigner = assigner;
        self
    }

    /// `withRollingPolicy`: a bulk file rolls on every checkpoint, so the policy is a
    /// [`CheckpointRollingPolicy`], and is used as a [`RollingPolicy`] that rolls on every
    /// checkpoint.
    pub fn with_rolling_policy<P>(mut self, rolling_policy: P) -> Self
    where
        P: CheckpointRollingPolicy<IN, String> + 'static,
    {
        self.rolling_policy = Arc::new(RollOnEveryCheckpoint(rolling_policy));
        self
    }

    /// `withOutputFileConfig`.
    pub fn with_output_file_config(mut self, output_file_config: OutputFileConfig) -> Self {
        self.output_file_config = output_file_config;
        self
    }

    /// `withNewBucketAssigner`: the same builder with another bucket assigner. Panics where
    /// Java's `checkState` throws, after a customized bucket factory.
    pub fn with_new_bucket_assigner(self, assigner: Arc<dyn BucketAssigner<IN, String>>) -> Self {
        assert!(
            !self.custom_bucket_factory,
            "newBuilderWithBucketAssigner() cannot be called after specifying a customized bucket factory"
        );
        self.with_bucket_assigner(assigner)
    }

    /// The `FileWriterBucketFactory` constructor argument of the protected constructor.
    ///
    /// `withNewBucketAssigner` refuses a builder that was given a factory whose type is not
    /// exactly [`DefaultFileWriterBucketFactory`], as Java compares the class. The factory is
    /// taken by value so that its type is known; no other type can pass for the default.
    pub fn with_bucket_factory<F: FileWriterBucketFactory<IN> + 'static>(
        mut self,
        bucket_factory: F,
    ) -> Self {
        self.custom_bucket_factory =
            std::any::TypeId::of::<F>() != std::any::TypeId::of::<DefaultFileWriterBucketFactory>();
        self.bucket_factory = Arc::new(bucket_factory);
        self
    }

    /// `build`.
    pub fn build(self) -> FileSink<IN> {
        FileSink::new(Box::new(self))
    }
}

impl<IN: 'static> BucketsBuilder<IN> for DefaultBulkFormatBuilder<IN> {
    fn create_writer(
        &self,
        processing_time_service: Rc<dyn ProcessingTimeService>,
    ) -> io::Result<FileWriter<IN>> {
        Ok(FileWriter::new(
            self.base_path.clone(),
            Arc::clone(&self.bucket_assigner),
            Arc::clone(&self.bucket_factory),
            self.create_bucket_writer()?,
            Arc::clone(&self.rolling_policy),
            self.output_file_config.clone(),
            processing_time_service,
            self.bucket_check_interval,
        ))
    }

    fn create_bucket_writer(&self) -> io::Result<Arc<dyn BucketWriter<IN, String>>> {
        Ok(Arc::new(BulkBucketWriter::new(
            create_recoverable_writer(&self.base_path)?,
            Arc::clone(&self.writer_factory),
        )))
    }
}

/// The Koral sink contract for a file sink of changes.
impl Sink for FileSink<Change> {
    fn create_writer(
        &self,
        init: WriterInit,
        processing_time_service: Rc<dyn ProcessingTimeService>,
    ) -> Result<Box<dyn SinkWriter>, SinkError> {
        let serializer = self.get_writer_state_serializer()?;
        let mut recovered = Vec::with_capacity(init.restored.len());
        for bytes in &init.restored {
            recovered.push(SimpleVersionedSerialization::read_version_and_deserialize(
                &serializer,
                bytes,
            )?);
        }
        let writer = self.restore_writer(processing_time_service, &recovered)?;
        Ok(Box::new(ChangeFileWriter {
            writer,
            state_serializer: serializer,
            committable_serializer: self.get_committable_serializer()?,
        }))
    }

    fn create_committer(
        &self,
        _init: CommitterInit,
    ) -> Result<Option<Box<dyn Committer>>, SinkError> {
        Ok(Some(Box::new(self.create_file_committer()?)))
    }

    fn as_supports_committer(&self) -> Option<&dyn koral_connector_api::SupportsCommitter> {
        Some(self)
    }
}

impl koral_connector_api::SupportsCommitter for FileSink<Change> {}

/// The [`SinkWriter`] of a [`FileWriter`] of changes: states and committables are
/// written as bytes with their serializer's version.
struct ChangeFileWriter {
    writer: FileWriter<Change>,
    state_serializer: FileWriterBucketStateSerializer,
    committable_serializer: FileSinkCommittableSerializer,
}

impl SinkWriter for ChangeFileWriter {
    fn write(&mut self, change: &Change, context: &dyn SinkWriterContext) -> Result<(), SinkError> {
        Ok(self.writer.write(change, context)?)
    }

    fn flush(&mut self, end_of_input: bool) -> Result<(), SinkError> {
        Ok(self.writer.flush(end_of_input)?)
    }

    fn snapshot_state(&mut self, checkpoint: u64) -> Result<Vec<Vec<u8>>, SinkError> {
        let checkpoint_id = i64::try_from(checkpoint)?;
        let states = self.writer.snapshot_state(checkpoint_id)?;
        let mut serialized = Vec::with_capacity(states.len());
        for state in &states {
            serialized.push(SimpleVersionedSerialization::write_version_and_serialize(
                &self.state_serializer as &dyn SimpleVersionedSerializer<FileWriterBucketState>,
                state,
            )?);
        }
        Ok(serialized)
    }

    fn prepare_commit(&mut self) -> Result<Vec<Vec<u8>>, SinkError> {
        let committables = self.writer.prepare_commit()?;
        let mut serialized = Vec::with_capacity(committables.len());
        for committable in &committables {
            serialized.push(SimpleVersionedSerialization::write_version_and_serialize(
                &self.committable_serializer as &dyn SimpleVersionedSerializer<FileSinkCommittable>,
                committable,
            )?);
        }
        Ok(serialized)
    }

    fn close(mut self: Box<Self>) -> Result<(), SinkError> {
        self.writer.close();
        Ok(())
    }
}
