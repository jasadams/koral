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
// Modified for Koral from flink-connector-files impl/FileSourceReader.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use super::{FileSourceRecordEmitter, FileSourceSplitReader};
use crate::reader::BulkFormat;
use crate::split::{AsFileSourceSplit, FileSourceSplitState};
use crate::util::RecordAndPosition;
use koral_connector_api::config::{ConfigError, Configuration};
use koral_connector_base::source::{
    InputStatus, ReaderOutput, SingleThreadMultiplexSourceReaderBase, SourceError, SourceEvent,
    SourceReader, SourceReaderContext, SourceReaderHooks, SplitReader, SplitStateHandle,
};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use tokio::runtime::Handle;

/// The abstract methods of `SourceReaderBase` that Flink's `FileSourceReader` overrides.
struct FileSourceReaderHooks {
    context: Rc<dyn SourceReaderContext>,
}

impl<SplitT: AsFileSourceSplit> SourceReaderHooks<SplitT, FileSourceSplitState<SplitT>>
    for FileSourceReaderHooks
{
    fn on_split_finished(
        &mut self,
        _finished_split_ids: HashMap<String, SplitStateHandle<FileSourceSplitState<SplitT>>>,
    ) {
        self.context.send_split_request();
    }

    fn initialized_state(&mut self, split: &SplitT) -> FileSourceSplitState<SplitT> {
        FileSourceSplitState::new(split.clone())
    }

    fn to_split_type(
        &mut self,
        _split_id: &str,
        split_state: &mut FileSourceSplitState<SplitT>,
    ) -> SplitT {
        split_state.to_file_source_split()
    }
}

type Base<T, SplitT> = SingleThreadMultiplexSourceReaderBase<
    RecordAndPosition<T>,
    T,
    SplitT,
    FileSourceSplitState<SplitT>,
    FileSourceReaderHooks,
    FileSourceRecordEmitter<T, SplitT>,
>;

/// Flink `FileSourceReader`: the source reader of the file source, reading the splits with
/// a [`BulkFormat`] and requesting a new split whenever one is finished.
pub struct FileSourceReader<T: Send + 'static, SplitT: AsFileSourceSplit> {
    base: Base<T, SplitT>,
    context: Rc<dyn SourceReaderContext>,
}

impl<T: Send + 'static, SplitT: AsFileSourceSplit> FileSourceReader<T, SplitT> {
    /// Creates a reader whose fetcher runs on `handle`, with the reader options read from
    /// `config`.
    pub fn new(
        handle: Handle,
        reader_context: Rc<dyn SourceReaderContext>,
        reader_format: Arc<dyn BulkFormat<T, SplitT>>,
        config: Configuration,
    ) -> Result<Self, ConfigError> {
        let split_reader_config = config.clone();
        let base = SingleThreadMultiplexSourceReaderBase::from_configuration(
            handle,
            move || {
                Arc::new(FileSourceSplitReader::new(
                    split_reader_config.clone(),
                    Arc::clone(&reader_format),
                )) as Arc<dyn SplitReader<RecordAndPosition<T>, SplitT>>
            },
            FileSourceRecordEmitter::new(),
            FileSourceReaderHooks {
                context: Rc::clone(&reader_context),
            },
            &config,
            Rc::clone(&reader_context),
        )?;
        Ok(Self {
            base,
            context: reader_context,
        })
    }
}

impl<T: Send + 'static, SplitT: AsFileSourceSplit> SourceReader<T, SplitT>
    for FileSourceReader<T, SplitT>
{
    fn start(&mut self) {
        // We request a split only if we did not get splits during the checkpoint restore.
        // Otherwise, reader restarts will keep requesting more and more splits.
        if self.base.get_number_of_currently_assigned_splits() == 0 {
            self.context.send_split_request();
        }
    }

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<T>) -> Result<InputStatus, SourceError> {
        SourceReader::poll_next(&mut self.base, output)
    }

    fn snapshot_state(&mut self, checkpoint_id: u64) -> Vec<SplitT> {
        SourceReader::snapshot_state(&mut self.base, checkpoint_id)
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        SourceReader::is_available(&self.base)
    }

    fn add_splits(&mut self, splits: Vec<SplitT>) {
        SourceReader::add_splits(&mut self.base, splits);
    }

    fn notify_no_more_splits(&mut self) {
        SourceReader::notify_no_more_splits(&mut self.base);
    }

    fn handle_source_events(&mut self, source_event: Box<dyn SourceEvent>) -> io::Result<()> {
        SourceReader::handle_source_events(&mut self.base, source_event)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> io::Result<()> {
        SourceReader::notify_checkpoint_complete(&mut self.base, checkpoint_id)
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> io::Result<()> {
        SourceReader::notify_checkpoint_aborted(&mut self.base, checkpoint_id)
    }

    fn pause_or_resume_splits(&self, splits_to_pause: &[String], splits_to_resume: &[String]) {
        SourceReader::pause_or_resume_splits(&self.base, splits_to_pause, splits_to_resume);
    }

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        SourceReader::close(&mut self.base)
    }
}
