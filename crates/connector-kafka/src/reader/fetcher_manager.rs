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
// Modified for Koral from source/reader/fetcher/KafkaSourceFetcherManager.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use super::split_reader::KafkaPartitionSplitReader;
pub use super::split_reader::OffsetCommitCallback;
use crate::split::KafkaPartitionSplit;
use crate::types::{ConsumerRecord, OffsetAndMetadata, TopicPartition};
use koral_connector_base::source::{
    SingleThreadFetcherManager, SplitFetcher, SplitFetcherTask, SplitReader,
};
use std::collections::HashMap;
use std::io;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use tokio::runtime::Handle;

type Manager = SingleThreadFetcherManager<ConsumerRecord, KafkaPartitionSplit>;
/// The readers by fetcher id. A reader is held weakly: the fetcher owns it, and a retired
/// fetcher releases it (after closing its consumer).
type Readers = Arc<Mutex<Vec<Weak<KafkaPartitionSplitReader>>>>;

/// Flink `KafkaSourceFetcherManager`: a single-thread fetcher manager that can also commit the
/// offsets of its reader's consumer on the fetcher thread.
///
/// Flink subclasses `SingleThreadFetcherManager`; here the manager is created together with the
/// [`OffsetCommitter`] that reaches the readers it creates, because a fetcher does not hand out
/// its concrete reader.
pub struct KafkaSourceFetcherManager;

impl KafkaSourceFetcherManager {
    /// Creates the manager. `split_reader_supplier` is called once per fetcher.
    pub fn create(
        handle: Handle,
        split_reader_supplier: impl Fn() -> KafkaPartitionSplitReader + Send + Sync + 'static,
        queue_capacity: NonZeroUsize,
        allow_unaligned_source_splits: bool,
        split_finished_hook: impl Fn(&[String]) + Send + Sync + 'static,
    ) -> (Manager, OffsetCommitter) {
        let readers: Readers = Arc::new(Mutex::new(Vec::new()));
        let registry = Arc::clone(&readers);
        let manager = SingleThreadFetcherManager::new(
            handle,
            move || {
                let reader = Arc::new(split_reader_supplier());
                // the manager numbers the fetchers it starts in the order it creates readers
                registry
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(Arc::downgrade(&reader));
                reader as Arc<dyn SplitReader<ConsumerRecord, KafkaPartitionSplit>>
            },
            queue_capacity,
            allow_unaligned_source_splits,
        )
        .with_split_finished_hook(split_finished_hook);
        (manager, OffsetCommitter { readers })
    }
}

/// `KafkaSourceFetcherManager.commitOffsets`.
pub struct OffsetCommitter {
    readers: Readers,
}

impl OffsetCommitter {
    /// Commits `offsets_to_commit` on the fetcher thread, starting a fetcher when none runs.
    pub fn commit_offsets(
        &self,
        manager: &mut Manager,
        offsets_to_commit: HashMap<TopicPartition, OffsetAndMetadata>,
        callback: OffsetCommitCallback,
    ) {
        if offsets_to_commit.is_empty() {
            return;
        }
        match manager.running_fetcher() {
            // The fetcher thread is still running. This should be the majority of the cases.
            Some(split_fetcher) => {
                self.enqueue_offsets_commit_task(&split_fetcher, offsets_to_commit, callback);
            }
            None => {
                let split_fetcher = manager.start_fetcher(Vec::new());
                self.enqueue_offsets_commit_task(&split_fetcher, offsets_to_commit, callback);
            }
        }
    }

    fn enqueue_offsets_commit_task(
        &self,
        split_fetcher: &SplitFetcher<ConsumerRecord, KafkaPartitionSplit>,
        offsets_to_commit: HashMap<TopicPartition, OffsetAndMetadata>,
        callback: OffsetCommitCallback,
    ) {
        // The commit goes to the running fetcher, whose reader is alive.
        let kafka_reader = self.readers.lock().unwrap_or_else(PoisonError::into_inner)
            [split_fetcher.id()]
        .upgrade()
        .expect("the reader of a running fetcher is alive");
        split_fetcher.enqueue_task(Arc::new(CommitOffsetsTask {
            kafka_reader,
            payload: Mutex::new(Some((offsets_to_commit, callback))),
        }));
    }
}

/// The `SplitFetcherTask` that calls `notifyCheckpointComplete` on the reader.
struct CommitOffsetsTask {
    kafka_reader: Arc<KafkaPartitionSplitReader>,
    payload: Mutex<
        Option<(
            HashMap<TopicPartition, OffsetAndMetadata>,
            OffsetCommitCallback,
        )>,
    >,
}

impl SplitFetcherTask for CommitOffsetsTask {
    fn run(&self) -> io::Result<bool> {
        if let Some((offsets, callback)) = self
            .payload
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            self.kafka_reader
                .notify_checkpoint_complete(offsets, callback);
        }
        Ok(true)
    }

    fn wake_up(&self) {}
}
