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
// Modified for Koral from source/reader/KafkaSourceReader.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use super::fetcher_manager::{KafkaSourceFetcherManager, OffsetCommitter};
use super::record_emitter::KafkaRecordEmitter;
use super::split_reader::KafkaPartitionSplitReader;
use crate::source::{
    COMMIT_OFFSETS_ON_CHECKPOINT, RackIdSupplier, get_boolean_option_from_configuration,
};
use crate::split::{KafkaPartitionSplit, KafkaPartitionSplitState};
use crate::types::{ConsumerRecord, OffsetAndMetadata, Properties, TopicPartition};
use koral_connector_api::config::{ConfigError, Configuration};
use koral_connector_base::source::{
    InputStatus, ReaderOutput, SingleThreadFetcherManager, SingleThreadMultiplexSourceReaderBase,
    SourceError, SourceEvent, SourceReader, SourceReaderContext, SourceReaderHooks,
    SourceReaderOptions, SplitStateHandle,
};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::runtime::Handle;

type Offsets = HashMap<TopicPartition, OffsetAndMetadata>;

/// The state the hooks, `snapshot_state`, `notify_checkpoint_complete` and the commit callbacks
/// share. Flink's maps are concurrent because the main thread and the split fetcher thread, in
/// the callback, both use them.
struct CommitState {
    /// `offsetsToCommit`, a synchronized sorted map.
    offsets_to_commit: Mutex<BTreeMap<u64, Offsets>>,
    /// `offsetsOfFinishedSplits`.
    offsets_of_finished_splits: Mutex<HashMap<TopicPartition, OffsetAndMetadata>>,
    /// How many offset commits succeeded and failed: Flink's `commitsSucceeded` and
    /// `commitsFailed` metrics, which are deferred, kept as plain counters.
    commits_succeeded: AtomicUsize,
    commits_failed: AtomicUsize,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl CommitState {
    fn remove_all_offsets_to_commit_up_to_checkpoint(&self, checkpoint_id: u64) {
        let mut offsets_to_commit = lock(&self.offsets_to_commit);
        while let Some(first) = offsets_to_commit.keys().next().copied() {
            if first > checkpoint_id {
                break;
            }
            offsets_to_commit.remove(&first);
        }
    }
}

/// The abstract methods of `SourceReaderBase` that `KafkaSourceReader` overrides.
struct KafkaSourceReaderHooks {
    commit_state: Arc<CommitState>,
}

impl SourceReaderHooks<KafkaPartitionSplit, KafkaPartitionSplitState> for KafkaSourceReaderHooks {
    fn on_split_finished(
        &mut self,
        finished_split_ids: HashMap<String, SplitStateHandle<KafkaPartitionSplitState>>,
    ) {
        let mut finished = lock(&self.commit_state.offsets_of_finished_splits);
        for split_state in finished_split_ids.values() {
            let split_state = split_state.borrow();
            if split_state.get_current_offset() >= 0 {
                finished.insert(
                    split_state.get_topic_partition().clone(),
                    OffsetAndMetadata::new(split_state.get_current_offset()),
                );
            }
        }
    }

    fn initialized_state(&mut self, split: &KafkaPartitionSplit) -> KafkaPartitionSplitState {
        KafkaPartitionSplitState::new(split)
    }

    fn to_split_type(
        &mut self,
        _split_id: &str,
        split_state: &mut KafkaPartitionSplitState,
    ) -> KafkaPartitionSplit {
        split_state.to_kafka_partition_split()
    }
}

type Base<T> = SingleThreadMultiplexSourceReaderBase<
    ConsumerRecord,
    T,
    KafkaPartitionSplit,
    KafkaPartitionSplitState,
    KafkaSourceReaderHooks,
    KafkaRecordEmitter<T>,
>;

/// Flink `KafkaSourceReader`: reads Kafka partitions and commits the checkpointed offsets back
/// to the cluster once a checkpoint completes.
pub struct KafkaSourceReader<T: 'static> {
    base: Base<T>,
    committer: OffsetCommitter,
    commit_state: Arc<CommitState>,
    commit_offsets_on_checkpoint: bool,
}

impl<T: 'static> KafkaSourceReader<T> {
    /// Creates the reader. `config` is the source properties as a configuration, from which
    /// the reader options and `commit.offsets.on.checkpoint` are read.
    ///
    /// The element queue and the fetcher manager use their default options, as Flink's
    /// `KafkaSourceFetcherManager` passes a fresh `Configuration` to its superclass; `config` only
    /// configures the reader.
    pub fn new(
        handle: Handle,
        props: Properties,
        record_emitter: KafkaRecordEmitter<T>,
        config: &Configuration,
        context: Rc<dyn SourceReaderContext>,
        rack_id_supplier: Option<RackIdSupplier>,
        split_finished_hook: impl Fn(&[String]) + Send + Sync + 'static,
    ) -> Result<Self, ConfigError> {
        let defaults = SourceReaderOptions::new(&Configuration::new())?;
        let queue_capacity = usize::try_from(defaults.element_queue_capacity)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| ConfigError::new("capacity must be > 0"))?;
        let subtask_id = context.index_of_subtask();
        let (manager, committer) = KafkaSourceFetcherManager::create(
            handle,
            move || {
                // the supplier is called when a fetcher is created, not when the reader is
                let rack_id = rack_id_supplier.as_ref().map(|supplier| supplier());
                KafkaPartitionSplitReader::new(&props, subtask_id, rack_id.as_deref())
                    .unwrap_or_else(|error| panic!("{error}"))
            },
            queue_capacity,
            false,
            split_finished_hook,
        );
        Self::from_manager(manager, committer, record_emitter, config, context)
    }

    fn from_manager(
        manager: SingleThreadFetcherManager<ConsumerRecord, KafkaPartitionSplit>,
        committer: OffsetCommitter,
        record_emitter: KafkaRecordEmitter<T>,
        config: &Configuration,
        context: Rc<dyn SourceReaderContext>,
    ) -> Result<Self, ConfigError> {
        let options = SourceReaderOptions::new(config)?;
        let close_timeout =
            Duration::from_millis(u64::try_from(options.source_reader_close_timeout).unwrap_or(0));
        let commit_state = Arc::new(CommitState {
            offsets_to_commit: Mutex::new(BTreeMap::new()),
            offsets_of_finished_splits: Mutex::new(HashMap::new()),
            commits_succeeded: AtomicUsize::new(0),
            commits_failed: AtomicUsize::new(0),
        });
        let commit_offsets_on_checkpoint =
            get_boolean_option_from_configuration(config, &COMMIT_OFFSETS_ON_CHECKPOINT)?;
        // Flink warns that "Offset commit on checkpoint is disabled. Consuming offset will not
        // be reported back to Kafka cluster." when it is off; no logging facade is available.
        let base = SingleThreadMultiplexSourceReaderBase::from_manager(
            manager,
            record_emitter,
            KafkaSourceReaderHooks {
                commit_state: Arc::clone(&commit_state),
            },
            context,
            close_timeout,
        );
        Ok(Self {
            base,
            committer,
            commit_state,
            commit_offsets_on_checkpoint,
        })
    }

    /// `getOffsetsToCommit` (`@VisibleForTesting`).
    #[doc(hidden)]
    pub fn get_offsets_to_commit(&self) -> BTreeMap<u64, Offsets> {
        lock(&self.commit_state.offsets_to_commit).clone()
    }

    /// The number of offset commits that succeeded.
    #[doc(hidden)]
    pub fn get_commits_succeeded(&self) -> usize {
        self.commit_state.commits_succeeded.load(Ordering::SeqCst)
    }

    /// The number of offset commits that failed.
    #[doc(hidden)]
    pub fn get_commits_failed(&self) -> usize {
        self.commit_state.commits_failed.load(Ordering::SeqCst)
    }

    /// `getNumAliveFetchers` (`@VisibleForTesting`).
    #[doc(hidden)]
    pub fn get_num_alive_fetchers(&self) -> usize {
        self.base.split_fetcher_manager().num_alive_fetchers()
    }

    /// `offsetsOfFinishedSplits` (`@VisibleForTesting` in spirit: Flink's tests reach it by
    /// reflection-free package access).
    #[doc(hidden)]
    pub fn get_offsets_of_finished_splits(&self) -> HashMap<TopicPartition, OffsetAndMetadata> {
        lock(&self.commit_state.offsets_of_finished_splits).clone()
    }
}

impl<T: 'static> SourceReader<T, KafkaPartitionSplit> for KafkaSourceReader<T> {
    fn start(&mut self) {
        SourceReader::start(&mut self.base);
    }

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<T>) -> Result<InputStatus, SourceError> {
        SourceReader::poll_next(&mut self.base, output)
    }

    fn snapshot_state(&mut self, checkpoint_id: u64) -> Vec<KafkaPartitionSplit> {
        let splits = SourceReader::snapshot_state(&mut self.base, checkpoint_id);
        if !self.commit_offsets_on_checkpoint {
            return splits;
        }
        let finished = lock(&self.commit_state.offsets_of_finished_splits).clone();
        let mut offsets_to_commit = lock(&self.commit_state.offsets_to_commit);
        if splits.is_empty() && finished.is_empty() {
            offsets_to_commit.insert(checkpoint_id, HashMap::new());
        } else {
            let offsets_map = offsets_to_commit.entry(checkpoint_id).or_default();
            // Put the offsets of the active splits.
            for split in &splits {
                // If the checkpoint is triggered before the partition starting offsets is
                // retrieved, do not commit the offsets for those partitions.
                if split.get_starting_offset() >= 0 {
                    offsets_map.insert(
                        split.get_topic_partition().clone(),
                        OffsetAndMetadata::new(split.get_starting_offset()),
                    );
                }
            }
            // Put offsets of all the finished splits.
            offsets_map.extend(finished);
        }
        splits
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        SourceReader::is_available(&self.base)
    }

    fn add_splits(&mut self, splits: Vec<KafkaPartitionSplit>) {
        SourceReader::add_splits(&mut self.base, splits);
    }

    fn notify_no_more_splits(&mut self) {
        SourceReader::notify_no_more_splits(&mut self.base);
    }

    fn handle_source_events(&mut self, source_event: Box<dyn SourceEvent>) -> io::Result<()> {
        SourceReader::handle_source_events(&mut self.base, source_event)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> io::Result<()> {
        if !self.commit_offsets_on_checkpoint {
            return Ok(());
        }
        let committed_partitions = lock(&self.commit_state.offsets_to_commit)
            .get(&checkpoint_id)
            .cloned();
        let Some(committed_partitions) = committed_partitions else {
            // Offsets for the checkpoint have already been committed.
            return Ok(());
        };
        if committed_partitions.is_empty() {
            // There are no offsets to commit for the checkpoint.
            self.commit_state
                .remove_all_offsets_to_commit_up_to_checkpoint(checkpoint_id);
            return Ok(());
        }
        let commit_state = Arc::clone(&self.commit_state);
        let committed = committed_partitions.clone();
        self.committer.commit_offsets(
            self.base.split_fetcher_manager_mut(),
            committed_partitions,
            Box::new(move |_, error| {
                // The offset commit here is needed by the external monitoring. It won't break
                // Flink job's correctness if we fail to commit the offset here: Flink logs a
                // warning for a failure and records the commit metrics, which are deferred.
                if error.is_some() {
                    // Flink logs "Failed to commit consumer offsets for checkpoint N" and keeps
                    // the offsets: they stay in `offsetsToCommit` until a later checkpoint's
                    // commit succeeds and removes everything up to its own id.
                    commit_state.commits_failed.fetch_add(1, Ordering::SeqCst);
                } else {
                    commit_state
                        .commits_succeeded
                        .fetch_add(1, Ordering::SeqCst);
                    // If the finished topic partition has been committed, we remove it from the
                    // offsets of the finished splits map.
                    lock(&commit_state.offsets_of_finished_splits)
                        .retain(|tp, _| !committed.contains_key(tp));
                    commit_state.remove_all_offsets_to_commit_up_to_checkpoint(checkpoint_id);
                }
            }),
        );
        Ok(())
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
