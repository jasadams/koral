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
// Modified for Koral from flink-connector-files AbstractFileSource.java,
// FileSource.java, ContinuousEnumerationSettings.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::assigners::{FileSplitAssignerProvider, LocalityAwareSplitAssigner};
use crate::enumerate::{
    BlockSplittingRecursiveEnumerator, FileEnumeratorProvider, NonSplittingRecursiveEnumerator,
};
use crate::impl_::{
    ContinuousFileSplitEnumerator, FileSourceReader, StaticFileSplitEnumerator, StreamFormatAdapter,
};
use crate::pending_splits_checkpoint::{
    PendingSplitsCheckpoint, PendingSplitsCheckpointSerializer,
};
use crate::reader::{BulkFormat, StreamFormat};
use crate::split::FileSourceSplit;
use crate::split_serializer::FileSourceSplitSerializer;
use koral_connector_api::fs::Path;
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::source::{
    Boundedness, Source, SourceError, SourceReader, SourceReaderContext, SplitEnumerator,
    SplitEnumeratorContext,
};
use std::collections::HashSet;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;

/// Flink `ContinuousEnumerationSettings`: how a continuously monitoring source rediscovers
/// files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContinuousEnumerationSettings {
    discovery_interval: Duration,
}

impl ContinuousEnumerationSettings {
    /// Settings discovering new files every `discovery_interval`.
    pub fn new(discovery_interval: Duration) -> Self {
        Self { discovery_interval }
    }

    /// `getDiscoveryInterval`.
    pub fn get_discovery_interval(&self) -> Duration {
        self.discovery_interval
    }
}

/// Java's `Duration.toString`: `PT0S`, `PT10S`, `PT1M30.5S`, `PT1H`. A `Duration` of more than
/// `i64::MAX` seconds, which Java's `Duration` cannot hold, prints the same way with its
/// full number of seconds.
fn iso_duration(duration: Duration) -> String {
    let total = duration.as_secs();
    let (hours, minutes, seconds) = (total / 3600, total % 3600 / 60, total % 60);
    let nanos = duration.subsec_nanos();
    if total == 0 && nanos == 0 {
        return "PT0S".to_owned();
    }
    let mut text = "PT".to_owned();
    if hours != 0 {
        text.push_str(&format!("{hours}H"));
    }
    if minutes != 0 {
        text.push_str(&format!("{minutes}M"));
    }
    if seconds != 0 || nanos != 0 {
        text.push_str(&seconds.to_string());
        if nanos != 0 {
            let fraction = format!("{nanos:09}");
            text.push('.');
            text.push_str(fraction.trim_end_matches('0'));
        }
        text.push('S');
    }
    text
}

impl fmt::Display for ContinuousEnumerationSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "ContinuousEnumerationSettings{{discoveryInterval={}}}",
            iso_duration(self.discovery_interval)
        )
    }
}

/// Java's `FlinkRuntimeException` wrapping an `IOException`.
#[derive(Debug)]
struct FlinkRuntimeException {
    message: &'static str,
    cause: std::io::Error,
}

impl fmt::Display for FlinkRuntimeException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.message)
    }
}

impl std::error::Error for FlinkRuntimeException {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

/// Flink `AbstractFileSource`: the base of the file sources, holding the paths, the
/// enumerator and assigner factories, the reader format and the optional continuous
/// monitoring settings.
///
/// Flink's class is generic in its split type and casts the file split enumerators to it;
/// that is sound only for [`FileSourceSplit`] itself, which is the type used here.
pub struct AbstractFileSource<T: Send + 'static> {
    input_paths: Vec<Path>,
    enumerator_factory: FileEnumeratorProvider,
    assigner_factory: FileSplitAssignerProvider,
    reader_format: Arc<dyn BulkFormat<T, FileSourceSplit>>,
    continuous_enumeration_settings: Option<ContinuousEnumerationSettings>,
    runtime_handle: Option<Handle>,
}

impl<T: Send + 'static> AbstractFileSource<T> {
    /// Creates the source base.
    ///
    /// # Panics
    ///
    /// Panics when `input_paths` is empty, like Java's `IllegalArgumentException`.
    pub fn new(
        input_paths: Vec<Path>,
        file_enumerator: FileEnumeratorProvider,
        split_assigner: FileSplitAssignerProvider,
        reader_format: Arc<dyn BulkFormat<T, FileSourceSplit>>,
        continuous_enumeration_settings: Option<ContinuousEnumerationSettings>,
    ) -> Self {
        assert!(!input_paths.is_empty());
        Self {
            input_paths,
            enumerator_factory: file_enumerator,
            assigner_factory: split_assigner,
            reader_format,
            continuous_enumeration_settings,
            runtime_handle: None,
        }
    }

    /// The Tokio runtime the reader's fetcher tasks run on. Flink's reader creates its own
    /// thread; here the runtime is supplied. Without one, [`Source::create_reader`] uses the
    /// runtime of the calling thread.
    pub fn with_runtime_handle(mut self, handle: Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// `getEnumeratorFactory`.
    pub fn get_enumerator_factory(&self) -> &FileEnumeratorProvider {
        &self.enumerator_factory
    }

    /// `getAssignerFactory`.
    pub fn get_assigner_factory(&self) -> &FileSplitAssignerProvider {
        &self.assigner_factory
    }

    /// `getContinuousEnumerationSettings`.
    pub fn get_continuous_enumeration_settings(&self) -> Option<&ContinuousEnumerationSettings> {
        self.continuous_enumeration_settings.as_ref()
    }

    /// The input paths.
    pub fn input_paths(&self) -> &[Path] {
        &self.input_paths
    }

    /// `getBoundedness`.
    pub fn get_boundedness(&self) -> Boundedness {
        if self.continuous_enumeration_settings.is_none() {
            Boundedness::Bounded
        } else {
            Boundedness::ContinuousUnbounded
        }
    }

    /// `createReader`.
    pub fn create_reader(
        &self,
        reader_context: Rc<dyn SourceReaderContext>,
    ) -> Result<Box<dyn SourceReader<T, FileSourceSplit>>, SourceError> {
        let handle = match &self.runtime_handle {
            Some(handle) => handle.clone(),
            None => Handle::try_current().map_err(|_| {
                SourceError::from("no Tokio runtime: supply one with with_runtime_handle")
            })?,
        };
        let config = reader_context.configuration();
        Ok(Box::new(FileSourceReader::new(
            handle,
            reader_context,
            Arc::clone(&self.reader_format),
            config,
        )?))
    }

    /// `createEnumerator`.
    pub fn create_enumerator(
        &self,
        enum_context: Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
    ) -> Result<
        Box<dyn SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>>,
        SourceError,
    > {
        let mut enumerator = self.enumerator_factory.create();
        let parallelism = i32::try_from(enum_context.current_parallelism()).unwrap_or(i32::MAX);
        let splits = enumerator
            .enumerate_splits(&self.input_paths, parallelism)
            .map_err(|cause| FlinkRuntimeException {
                message: "Could not enumerate file splits",
                cause,
            })?;
        Ok(self.create_split_enumerator(enum_context, enumerator, splits, None))
    }

    /// `restoreEnumerator`.
    pub fn restore_enumerator(
        &self,
        enum_context: Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        checkpoint: PendingSplitsCheckpoint<FileSourceSplit>,
    ) -> Result<
        Box<dyn SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>>,
        SourceError,
    > {
        let enumerator = self.enumerator_factory.create();
        let splits = checkpoint.get_splits().to_vec();
        Ok(self.create_split_enumerator(
            enum_context,
            enumerator,
            splits,
            Some(checkpoint.get_already_processed_paths().to_vec()),
        ))
    }

    /// `getEnumeratorCheckpointSerializer`.
    pub fn get_enumerator_checkpoint_serializer(
        &self,
        split_serializer: Arc<dyn SimpleVersionedSerializer<FileSourceSplit> + Send + Sync>,
    ) -> Arc<dyn SimpleVersionedSerializer<PendingSplitsCheckpoint<FileSourceSplit>> + Send + Sync>
    {
        Arc::new(PendingSplitsCheckpointSerializer::new(split_serializer))
    }

    fn create_split_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        enumerator: Box<dyn crate::enumerate::FileEnumerator>,
        splits: Vec<FileSourceSplit>,
        already_processed_paths: Option<Vec<Path>>,
    ) -> Box<dyn SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>> {
        let already_processed_paths =
            already_processed_paths.unwrap_or_else(|| splits_to_paths(&splits));
        let split_assigner = self.assigner_factory.create(splits);
        match &self.continuous_enumeration_settings {
            None => Box::new(StaticFileSplitEnumerator::new(context, split_assigner)),
            Some(settings) => Box::new(ContinuousFileSplitEnumerator::new(
                context,
                enumerator,
                split_assigner,
                self.input_paths.clone(),
                &already_processed_paths,
                i64::try_from(settings.get_discovery_interval().as_millis()).unwrap_or(i64::MAX),
            )),
        }
    }
}

/// `splitsToPaths`: the distinct paths of the splits, in order of first appearance (Java
/// collects them in a `HashSet`).
fn splits_to_paths(splits: &[FileSourceSplit]) -> Vec<Path> {
    let mut seen = HashSet::new();
    let mut paths = Vec::new();
    for split in splits {
        if seen.insert(split.path().clone()) {
            paths.push(split.path().clone());
        }
    }
    paths
}

/// Flink `FileSource`: a unified source that reads files, bounded or continuously
/// monitored, from the splits found by a file enumerator.
pub struct FileSource<T: Send + 'static> {
    base: AbstractFileSource<T>,
}

impl<T: Send + 'static> std::ops::Deref for FileSource<T> {
    type Target = AbstractFileSource<T>;

    fn deref(&self) -> &AbstractFileSource<T> {
        &self.base
    }
}

impl<T: Send + 'static> FileSource<T> {
    /// `DEFAULT_SPLIT_ASSIGNER`.
    pub fn default_split_assigner() -> FileSplitAssignerProvider {
        FileSplitAssignerProvider::new(|splits| Box::new(LocalityAwareSplitAssigner::new(splits)))
    }

    /// `DEFAULT_SPLITTABLE_FILE_ENUMERATOR`.
    pub fn default_splittable_file_enumerator() -> FileEnumeratorProvider {
        FileEnumeratorProvider::new(|| Box::new(BlockSplittingRecursiveEnumerator::new()))
    }

    /// `DEFAULT_NON_SPLITTABLE_FILE_ENUMERATOR`.
    pub fn default_non_splittable_file_enumerator() -> FileEnumeratorProvider {
        FileEnumeratorProvider::new(|| Box::new(NonSplittingRecursiveEnumerator::new()))
    }

    /// `forRecordStreamFormat`: a builder for a source reading the files at `paths` with a
    /// stream format.
    pub fn for_record_stream_format(
        stream_format: Arc<dyn StreamFormat<T>>,
        paths: Vec<Path>,
    ) -> FileSourceBuilder<T> {
        Self::for_bulk_file_format(Arc::new(StreamFormatAdapter::new(stream_format)), paths)
    }

    /// `forBulkFileFormat`: a builder for a source reading the files at `paths` with a bulk
    /// format.
    ///
    /// # Panics
    ///
    /// Panics when `paths` is empty, like Java's `IllegalArgumentException`.
    pub fn for_bulk_file_format(
        bulk_format: Arc<dyn BulkFormat<T, FileSourceSplit>>,
        paths: Vec<Path>,
    ) -> FileSourceBuilder<T> {
        assert!(!paths.is_empty(), "paths must not be empty");
        FileSourceBuilder::new(paths, bulk_format)
    }

    /// `inferParallelism`: the number of splits the enumerator finds, at most
    /// `parallelism_inference_upper_bound`. Flink passes a `DynamicParallelismInference.Context`
    /// that carries the bound; Koral has no such interface.
    pub fn infer_parallelism(
        &self,
        parallelism_inference_upper_bound: i32,
    ) -> Result<i32, SourceError> {
        let mut file_enumerator = self.get_enumerator_factory().create();
        let splits = file_enumerator
            .enumerate_splits(self.input_paths(), parallelism_inference_upper_bound)
            .map_err(|cause| FlinkRuntimeException {
                message: "Could not enumerate file splits",
                cause,
            })?;
        let count = i32::try_from(splits.len()).unwrap_or(i32::MAX);
        Ok(count.min(parallelism_inference_upper_bound))
    }
}

impl<T: Send + 'static> Source for FileSource<T> {
    type Record = T;
    type Split = FileSourceSplit;
    type EnumCheckpoint = PendingSplitsCheckpoint<FileSourceSplit>;

    fn boundedness(&self) -> Boundedness {
        self.base.get_boundedness()
    }

    fn create_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
    ) -> Result<
        Box<dyn SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>>,
        SourceError,
    > {
        self.base.create_enumerator(context)
    }

    fn restore_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<FileSourceSplit>>,
        checkpoint: PendingSplitsCheckpoint<FileSourceSplit>,
    ) -> Result<
        Box<dyn SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>>,
        SourceError,
    > {
        self.base.restore_enumerator(context, checkpoint)
    }

    fn create_reader(
        &self,
        context: Rc<dyn SourceReaderContext>,
    ) -> Result<Box<dyn SourceReader<T, FileSourceSplit>>, SourceError> {
        self.base.create_reader(context)
    }

    fn split_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<FileSourceSplit> + Send + Sync> {
        Arc::new(FileSourceSplitSerializer)
    }

    fn enumerator_checkpoint_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<PendingSplitsCheckpoint<FileSourceSplit>> + Send + Sync>
    {
        self.base
            .get_enumerator_checkpoint_serializer(self.split_serializer())
    }
}

/// Flink `FileSource.FileSourceBuilder` with the methods of `AbstractFileSourceBuilder`.
pub struct FileSourceBuilder<T: Send + 'static> {
    input_paths: Vec<Path>,
    reader_format: Arc<dyn BulkFormat<T, FileSourceSplit>>,
    file_enumerator: FileEnumeratorProvider,
    split_assigner: FileSplitAssignerProvider,
    continuous_source_settings: Option<ContinuousEnumerationSettings>,
    runtime_handle: Option<Handle>,
}

impl<T: Send + 'static> FileSourceBuilder<T> {
    fn new(input_paths: Vec<Path>, reader_format: Arc<dyn BulkFormat<T, FileSourceSplit>>) -> Self {
        let file_enumerator = if reader_format.is_splittable() {
            FileSource::<T>::default_splittable_file_enumerator()
        } else {
            FileSource::<T>::default_non_splittable_file_enumerator()
        };
        Self {
            input_paths,
            reader_format,
            file_enumerator,
            split_assigner: FileSource::<T>::default_split_assigner(),
            continuous_source_settings: None,
            runtime_handle: None,
        }
    }

    /// `monitorContinuously`: makes the source check for new files every
    /// `discovery_interval`, which makes it unbounded.
    ///
    /// # Panics
    ///
    /// Panics when `discovery_interval` is zero, like Java's `IllegalArgumentException`.
    pub fn monitor_continuously(mut self, discovery_interval: Duration) -> Self {
        assert!(
            !discovery_interval.is_zero(),
            "discoveryInterval must be > 0"
        );
        self.continuous_source_settings =
            Some(ContinuousEnumerationSettings::new(discovery_interval));
        self
    }

    /// `processStaticFileSet`: makes the source read the files found at start and finish.
    pub fn process_static_file_set(mut self) -> Self {
        self.continuous_source_settings = None;
        self
    }

    /// `setFileEnumerator`.
    pub fn set_file_enumerator(mut self, file_enumerator: FileEnumeratorProvider) -> Self {
        self.file_enumerator = file_enumerator;
        self
    }

    /// `setSplitAssigner`.
    pub fn set_split_assigner(mut self, split_assigner: FileSplitAssignerProvider) -> Self {
        self.split_assigner = split_assigner;
        self
    }

    /// The Tokio runtime the reader's fetcher tasks run on; see
    /// [`AbstractFileSource::with_runtime_handle`].
    pub fn set_runtime_handle(mut self, handle: Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// `build`.
    pub fn build(self) -> FileSource<T> {
        let mut base = AbstractFileSource::new(
            self.input_paths,
            self.file_enumerator,
            self.split_assigner,
            self.reader_format,
            self.continuous_source_settings,
        );
        base.runtime_handle = self.runtime_handle;
        FileSource { base }
    }
}
