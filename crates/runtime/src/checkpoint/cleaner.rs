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
// Modified for Koral from flink-runtime checkpoint/CheckpointsCleaner.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's asynchronous completed-checkpoint cleaner.

use crate::checkpoint::completed::{Checkpoint, CompletedCheckpoint};
use crate::concurrent::CompletableFuture;
use crate::coordination::panic_message;
use crate::executor_notifier::Executor;
use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard};

/// Flink's default parallel-cleanup mode.
pub const DEFAULT_PARALLEL_MODE: bool = true;

struct CleanerState {
    number_of_checkpoints_to_clean: usize,
    clean_up_future: Option<CompletableFuture<()>>,
    subsumed_checkpoints: Vec<Arc<CompletedCheckpoint>>,
}

/// Flink `CheckpointsCleaner`.
///
/// Cleanup work runs on the injected executor; this crate creates no threads.
/// The parallel mode retains Flink's two paths: the parallel path uses the
/// checkpoint's `discard_async`, the serial path runs `discard` in one task.
#[derive(Clone)]
pub struct CheckpointsCleaner {
    parallel_mode: bool,
    state: Arc<Mutex<CleanerState>>,
}

impl CheckpointsCleaner {
    pub fn new() -> Self {
        Self::with_parallel_mode(DEFAULT_PARALLEL_MODE)
    }

    pub fn with_parallel_mode(parallel_mode: bool) -> Self {
        Self {
            parallel_mode,
            state: Arc::new(Mutex::new(CleanerState {
                number_of_checkpoints_to_clean: 0,
                clean_up_future: None,
                subsumed_checkpoints: Vec::new(),
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, CleanerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The number of checkpoints whose cleanup has not completed.
    pub fn number_of_checkpoints_to_clean(&self) -> usize {
        self.lock().number_of_checkpoints_to_clean
    }

    /// Cleans one checkpoint, optionally running `post_clean_action` after the
    /// discard future completes (or submitting it directly when retained).
    pub fn clean_checkpoint<C: Checkpoint + 'static>(
        &self,
        checkpoint: &Arc<C>,
        should_discard: bool,
        post_clean_action: Arc<dyn Fn() + Send + Sync>,
        executor: Arc<dyn Executor>,
    ) {
        let checkpoint = Self::as_checkpoint(checkpoint);
        assert!(
            self.try_clean_checkpoint(&checkpoint, should_discard, post_clean_action, executor),
            "CheckpointsCleaner has already been closed"
        );
    }

    fn as_checkpoint<C: Checkpoint + 'static>(checkpoint: &Arc<C>) -> Arc<dyn Checkpoint> {
        let owned: Arc<C> = Arc::clone(checkpoint);
        owned
    }

    /// The per-checkpoint form used by subsumed cleanup: returns `false` for a
    /// closed cleaner instead of panicking, so the checkpoint can be retained.
    fn try_clean_checkpoint(
        &self,
        checkpoint: &Arc<dyn Checkpoint>,
        should_discard: bool,
        post_clean_action: Arc<dyn Fn() + Send + Sync>,
        executor: Arc<dyn Executor>,
    ) -> bool {
        if !should_discard {
            executor.execute(Box::new(move || post_clean_action()));
            return true;
        }
        {
            let mut state = self.lock();
            if state.clean_up_future.is_some() {
                return false;
            }
            state.number_of_checkpoints_to_clean += 1;
        }
        let discard = Arc::clone(checkpoint).mark_as_discarded();
        let cleaner = self.clone();
        let post = Arc::clone(&post_clean_action);
        let future = if self.parallel_mode {
            let future = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                discard.discard_async(Arc::clone(&executor))
            }));
            match future {
                Ok(future) => future,
                Err(_) => {
                    cleaner.decrement();
                    post();
                    return true;
                }
            }
        } else {
            let future = CompletableFuture::new();
            let completion = future.clone();
            let scheduled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                executor.execute(Box::new(move || {
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        discard.discard()
                    }));
                    match outcome {
                        Ok(Ok(())) => completion.complete(()),
                        Ok(Err(error)) => completion.complete_exceptionally(error.to_string()),
                        Err(payload) => completion.complete_exceptionally(panic_message(payload)),
                    }
                }));
            }));
            if scheduled.is_err() {
                cleaner.decrement();
                post();
                return true;
            }
            future
        };
        future.when_complete(Box::new(move |_| {
            cleaner.decrement();
            post();
        }));
        true
    }

    /// Adds a checkpoint removed by subsumption for a later bounded cleanup.
    pub fn add_subsumed_checkpoint(&self, checkpoint: Arc<CompletedCheckpoint>) {
        self.lock().subsumed_checkpoints.push(checkpoint);
    }

    /// Cleans subsumed checkpoints below `up_to` that are not still in use.
    pub fn clean_subsumed_checkpoints(
        &self,
        up_to: i64,
        still_in_use: &HashSet<i64>,
        post_clean_action: Arc<dyn Fn() + Send + Sync>,
        executor: Arc<dyn Executor>,
    ) {
        let checkpoints = std::mem::take(&mut self.lock().subsumed_checkpoints);
        let mut retained = Vec::new();
        for checkpoint in checkpoints {
            if checkpoint.checkpoint_id() < up_to
                && !still_in_use.contains(&checkpoint.checkpoint_id())
            {
                let dyn_checkpoint = Self::as_checkpoint(&checkpoint);
                let cleaned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.try_clean_checkpoint(
                        &dyn_checkpoint,
                        checkpoint.should_be_discarded_on_subsume(),
                        Arc::clone(&post_clean_action),
                        Arc::clone(&executor),
                    )
                }));
                match cleaned {
                    Ok(true) => {}
                    // Closed while draining or a per-checkpoint panic: keep the
                    // checkpoint for a cleaner that can still process it.
                    Ok(false) | Err(_) => retained.push(checkpoint),
                }
            } else {
                retained.push(checkpoint);
            }
        }
        self.lock().subsumed_checkpoints.extend(retained);
    }

    /// Discards a checkpoint whose storing failed.
    pub fn clean_checkpoint_on_failed_storing(
        &self,
        checkpoint: &Arc<CompletedCheckpoint>,
        executor: Arc<dyn Executor>,
    ) {
        self.clean_checkpoint(checkpoint, true, Arc::new(|| {}), executor);
    }

    /// Completes when every pending cleanup has finished and marks the cleaner
    /// closed for new checkpoints.
    pub fn close_async(&self) -> CompletableFuture<()> {
        let (future, complete_now) = {
            let mut state = self.lock();
            let future = state
                .clean_up_future
                .get_or_insert_with(CompletableFuture::new)
                .clone();
            state.subsumed_checkpoints.clear();
            (future, state.number_of_checkpoints_to_clean == 0)
        };
        if complete_now {
            future.complete(());
        }
        future
    }

    fn decrement(&self) {
        let to_complete = {
            let mut state = self.lock();
            state.number_of_checkpoints_to_clean -= 1;
            if state.number_of_checkpoints_to_clean == 0 {
                state.clean_up_future.clone()
            } else {
                None
            }
        };
        if let Some(future) = to_complete {
            future.complete(());
        }
    }
}

impl Default for CheckpointsCleaner {
    fn default() -> Self {
        Self::new()
    }
}
