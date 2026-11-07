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
// Modified for Koral from flink-connector-files impl/FileSourceSplitReader.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use super::FileRecords;
use crate::reader::{BulkFormat, BulkFormatReader};
use crate::split::AsFileSourceSplit;
use crate::util::RecordAndPosition;
use koral_connector_api::config::Configuration;
use koral_connector_base::source::{Records, SplitReader, SplitsChange};
use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

struct State<T, SplitT> {
    splits: VecDeque<Arc<SplitT>>,
    current_reader: Option<Box<dyn BulkFormatReader<T>>>,
    current_split_id: Option<String>,
}

/// Flink `FileSourceSplitReader`: reads the assigned splits one after the other with a
/// [`BulkFormat`].
pub(crate) struct FileSourceSplitReader<T, SplitT: AsFileSourceSplit> {
    config: Configuration,
    reader_factory: Arc<dyn BulkFormat<T, SplitT>>,
    state: Mutex<State<T, SplitT>>,
}

impl<T, SplitT: AsFileSourceSplit> FileSourceSplitReader<T, SplitT> {
    pub(crate) fn new(
        config: Configuration,
        reader_factory: Arc<dyn BulkFormat<T, SplitT>>,
    ) -> Self {
        Self {
            config,
            reader_factory,
            state: Mutex::new(State {
                splits: VecDeque::new(),
                current_reader: None,
                current_split_id: None,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State<T, SplitT>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn check_split_or_start_next(&self, state: &mut State<T, SplitT>) -> io::Result<()> {
        // the reader is the cue that we are currently reading a split
        if state.current_reader.is_some() {
            return Ok(());
        }
        let Some(next_split) = state.splits.pop_front() else {
            return Err(io::Error::other(
                "Cannot fetch from another split - no split remaining",
            ));
        };
        state.current_split_id = Some(next_split.split_id().to_owned());
        let position = next_split.as_file_source_split().get_reader_position();
        state.current_reader = Some(if position.is_some() {
            self.reader_factory
                .restore_reader(&self.config, &next_split)?
        } else {
            self.reader_factory
                .create_reader(&self.config, &next_split)?
        });
        Ok(())
    }

    fn finish_split(state: &mut State<T, SplitT>) -> io::Result<Records<RecordAndPosition<T>>>
    where
        T: Send + 'static,
    {
        // Close first: when closing fails the reader stays, as in Flink.
        if let Some(reader) = state.current_reader.as_mut() {
            reader.close()?;
        }
        state.current_reader = None;
        let split_id = state
            .current_split_id
            .take()
            .ok_or_else(|| io::Error::other("no current split to finish"))?;
        Ok(Box::new(FileRecords::<T>::finished_split(split_id)))
    }
}

impl<T: Send + 'static, SplitT: AsFileSourceSplit> SplitReader<RecordAndPosition<T>, SplitT>
    for FileSourceSplitReader<T, SplitT>
{
    fn fetch(&self) -> io::Result<Records<RecordAndPosition<T>>> {
        let mut state = self.lock();
        self.check_split_or_start_next(&mut state)?;
        let next_batch = state
            .current_reader
            .as_mut()
            .expect("a reader was just started")
            .read_batch()?;
        match next_batch {
            None => Self::finish_split(&mut state),
            Some(batch) => {
                let split_id = state
                    .current_split_id
                    .clone()
                    .expect("a split is current while its reader exists");
                Ok(Box::new(FileRecords::for_records(split_id, batch)))
            }
        }
    }

    fn handle_splits_changes(&self, changes: SplitsChange<'_, SplitT>) -> io::Result<()> {
        match changes {
            SplitsChange::Addition(splits) => {
                self.lock().splits.extend(splits.iter().cloned());
                Ok(())
            }
            SplitsChange::Removal(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "The SplitChange type of SplitsRemoval is not supported.",
            )),
        }
    }

    fn wake_up(&self) {}

    fn close(&self) -> io::Result<()> {
        let mut state = self.lock();
        match state.current_reader.as_mut() {
            Some(reader) => reader.close(),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::split::FileSourceSplit;
    use crate::util::Closeable;
    use koral_connector_api::fs::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct EmptyReader {
        closes: Arc<AtomicUsize>,
    }

    impl Closeable for EmptyReader {
        fn close(&mut self) -> io::Result<()> {
            if self.closes.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(io::Error::other("close failed"))
            } else {
                Ok(())
            }
        }
    }

    impl BulkFormatReader<u8> for EmptyReader {
        fn read_batch(&mut self) -> io::Result<Option<Box<dyn crate::reader::RecordIterator<u8>>>> {
            Ok(None)
        }
    }

    struct EmptyFormat {
        closes: Arc<AtomicUsize>,
    }

    impl BulkFormat<u8, FileSourceSplit> for EmptyFormat {
        fn create_reader(
            &self,
            _config: &Configuration,
            _split: &FileSourceSplit,
        ) -> io::Result<Box<dyn BulkFormatReader<u8>>> {
            Ok(Box::new(EmptyReader {
                closes: Arc::clone(&self.closes),
            }))
        }

        fn restore_reader(
            &self,
            config: &Configuration,
            split: &FileSourceSplit,
        ) -> io::Result<Box<dyn BulkFormatReader<u8>>> {
            self.create_reader(config, split)
        }

        fn is_splittable(&self) -> bool {
            false
        }
    }

    /// When closing the reader of a finished split fails, the reader stays and the split is
    /// finished by the next fetch, whose close succeeds. The split reader is private to the
    /// crate, so this test runs with the library tests (`cargo test -p koral-connector-files
    /// --lib`), not with the integration test binaries.
    #[test]
    fn a_failed_close_keeps_the_reader_for_the_next_fetch() {
        let closes = Arc::new(AtomicUsize::new(0));
        let reader = FileSourceSplitReader::new(
            Configuration::new(),
            Arc::new(EmptyFormat {
                closes: Arc::clone(&closes),
            }),
        );
        let split = FileSourceSplit::new("s", Path::new("file:/f").unwrap(), 0, 1, 0, 1);
        reader
            .handle_splits_changes(SplitsChange::Addition(&[Arc::new(split)]))
            .unwrap();
        assert_eq!(reader.fetch().err().unwrap().to_string(), "close failed");
        let finished = reader.fetch().unwrap();
        assert_eq!(finished.finished_splits().len(), 1);
        assert_eq!(closes.load(Ordering::SeqCst), 2);
    }
}
