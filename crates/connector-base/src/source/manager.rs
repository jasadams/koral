// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from reader/fetcher/{SplitFetcherManager,
// SingleThreadFetcherManager}.java at the module's Flink pin.

use super::fetcher::{ErrorHandler, FetcherResult, FinishedHook, Runner};
use super::{Records, SourceSplit, SplitFetcher, SplitReader};
use crate::handover::Handover;
use std::collections::HashMap;
use std::fmt;
use std::io;
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};

/// Snapshot of the first and suppressed native errors, as in checkErrors().
#[derive(Clone, Debug)]
pub struct FetcherErrors(Vec<Arc<io::Error>>);

impl FetcherErrors {
    pub fn causes(&self) -> &[Arc<io::Error>] {
        &self.0
    }
}

impl fmt::Display for FetcherErrors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "one or more fetchers have encountered an exception: {}",
            self.0[0]
        )
    }
}

impl std::error::Error for FetcherErrors {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0[0].as_ref())
    }
}

struct Shared<E, S: SourceSplit> {
    queue: Handover<Records<E>>,
    active: Mutex<HashMap<usize, SplitFetcher<E, S>>>,
    to_shutdown: AtomicUsize,
    errors: Mutex<Vec<Arc<io::Error>>>,
}

impl<E, S: SourceSplit> Shared<E, S> {
    fn error(&self, error: io::Error) -> Arc<io::Error> {
        let error = Arc::new(error);
        self.errors.lock().unwrap().push(error.clone());
        self.queue.notify_available();
        error
    }
}

/// Owns native fetchers and their typed Tokio join results. Rust composition
/// replaces the abstract manager's threading-policy subclass: start_fetcher is
/// the create/add/start sequence available to a concrete assignment policy.
/// No runtime, executor pool or engine bootstrap is created here.
#[must_use = "keep the manager and supplied runtime alive until fetchers have been joined"]
pub struct SplitFetcherManager<E, S: SourceSplit> {
    handle: Handle,
    factory: Box<dyn Fn() -> Arc<dyn SplitReader<E, S>> + Send + Sync>,
    shared: Arc<Shared<E, S>>,
    workers: JoinSet<FetcherResult>,
    drainer: Option<oneshot::Receiver<()>>,
    next_id: usize,
    closed: bool,
    allow_unaligned: bool,
    finished: FinishedHook,
}

impl<E: 'static, S: SourceSplit> SplitFetcherManager<E, S> {
    pub fn new(
        handle: Handle,
        factory: impl Fn() -> Arc<dyn SplitReader<E, S>> + Send + Sync + 'static,
        queue_capacity: NonZeroUsize,
        allow_unaligned_source_splits: bool,
    ) -> Self {
        Self {
            handle,
            factory: Box::new(factory),
            shared: Arc::new(Shared {
                queue: Handover::new(queue_capacity),
                active: Mutex::new(HashMap::new()),
                to_shutdown: AtomicUsize::new(0),
                errors: Mutex::new(Vec::new()),
            }),
            workers: JoinSet::new(),
            drainer: None,
            next_id: 0,
            closed: false,
            allow_unaligned: allow_unaligned_source_splits,
            finished: Arc::new(|_| {}),
        }
    }

    pub fn with_split_finished_hook(
        mut self,
        hook: impl Fn(&[String]) + Send + Sync + 'static,
    ) -> Self {
        self.finished = Arc::new(hook);
        self
    }

    /// Create a native reader, enqueue its initial assignments, then start it.
    /// There is deliberately no configured live-fetcher/producer ceiling.
    /// Panics if the manager is closed, just as upstream createSplitFetcher fails.
    pub fn start_fetcher(&mut self, splits: Vec<S>) -> SplitFetcher<E, S> {
        assert!(!self.closed, "the split fetcher manager has closed");
        self.reap_terminated();
        let reader = (self.factory)();
        let id = self.next_id;
        self.next_id += 1;
        self.shared.to_shutdown.fetch_add(1, Ordering::SeqCst);
        let errors = self.shared.clone();
        let error_handler: ErrorHandler = Arc::new(move |error| errors.error(error));
        let shared = self.shared.clone();
        let runner = Runner::new(
            id,
            self.shared.queue.clone(),
            reader,
            self.handle.clone(),
            error_handler,
            Box::new(move |producer| {
                shared.active.lock().unwrap().remove(&id);
                producer.release();
                shared.to_shutdown.fetch_sub(1, Ordering::SeqCst);
                shared.queue.notify_available();
            }),
            self.finished.clone(),
            self.allow_unaligned,
        );
        let fetcher = runner.fetcher();
        self.shared
            .active
            .lock()
            .unwrap()
            .insert(id, fetcher.clone());
        fetcher.add_splits(splits);
        self.workers
            .spawn_blocking_on(move || runner.run(), &self.handle);
        fetcher
    }

    fn reap_terminated(&mut self) {
        while let Some(result) = self.workers.try_join_next() {
            if let Err(error) = result {
                self.shared.error(io::Error::other(error));
            }
        }
    }

    pub fn queue(&self) -> &Handover<Records<E>> {
        &self.shared.queue
    }

    pub fn check_errors(&self) -> Result<(), FetcherErrors> {
        let errors = self.shared.errors.lock().unwrap();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(FetcherErrors(errors.clone()))
        }
    }

    pub fn num_alive_fetchers(&self) -> usize {
        self.shared.active.lock().unwrap().len()
    }

    /// Includes idle fetchers removed from the active assignment map, up to
    /// actual native close and producer-state release.
    pub fn num_fetchers_to_shutdown(&self) -> usize {
        self.shared.to_shutdown.load(Ordering::SeqCst)
    }

    /// Completed tasks remain owned until reaped/joined; this is not an active
    /// assignment count or a participant-closed declaration.
    pub fn num_unjoined_fetchers(&self) -> usize {
        self.workers.len()
    }

    pub fn running_fetcher(&self) -> Option<SplitFetcher<E, S>> {
        self.shared.active.lock().unwrap().values().next().cloned()
    }

    pub fn pause_or_resume_splits(&self, pause: &[String], resume: &[String]) {
        // ConcurrentHashMap iteration in Java does not hold a global map lock
        // while entering fetcher controls and reentrant native wake callbacks.
        let fetchers: Vec<_> = self
            .shared
            .active
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        for fetcher in fetchers {
            let assigned = fetcher.assigned_splits();
            let pause: Vec<_> = pause
                .iter()
                .filter_map(|id| assigned.get(id).cloned())
                .collect();
            let resume: Vec<_> = resume
                .iter()
                .filter_map(|id| assigned.get(id).cloned())
                .collect();
            if !pause.is_empty() || !resume.is_empty() {
                fetcher.pause_or_resume_splits(pause, resume);
            }
        }
    }

    /// Remove idle fetchers from assignment immediately, but keep their tasks
    /// owned until final synchronization-batch recycling and native close finish.
    pub fn maybe_shutdown_finished_fetchers(&mut self) -> bool {
        self.reap_terminated();
        let fetchers: Vec<_> = self
            .shared
            .active
            .lock()
            .unwrap()
            .iter()
            .map(|(id, fetcher)| (*id, fetcher.clone()))
            .collect();
        for (id, fetcher) in fetchers {
            if fetcher.is_idle() {
                fetcher.shutdown_waiting_for_records(true);
                self.shared.active.lock().unwrap().remove(&id);
            }
        }
        self.shared.active.lock().unwrap().is_empty()
    }

    /// Upstream helper close(timeout): signal shutdown and drain/recycle queued
    /// batches while waiting. A timeout logs and returns, WITHOUT declaring native
    /// termination and WITHOUT losing ownership of unfinished tasks. Call again
    /// to continue joining them. Cancellation also leaves task ownership here.
    pub async fn close(&mut self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        self.closed = true;
        let fetchers: Vec<_> = self
            .shared
            .active
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        for fetcher in fetchers {
            fetcher.shutdown();
        }
        let _ = timeout_at(deadline, async {
            loop {
                // A cancelled/timed-out wait retains this sole owner, including
                // any batch still inside native recycle. Never start its successor
                // until its actual completion has been signalled and reaped.
                if self.drainer.is_none()
                    && self.shared.to_shutdown.load(Ordering::SeqCst) > 0
                    && Instant::now() < deadline
                {
                    let shared = self.shared.clone();
                    let handle = self.handle.clone();
                    let (completed, drainer) = oneshot::channel();
                    // Upstream submits the drain task to its cached executor, which
                    // always has capacity while retired fetchers block on the queue.
                    // A supplied runtime's blocking pool is bounded, so this one
                    // serial drainer gets its own manager-owned native thread.
                    let _ = std::thread::Builder::new()
                        .name("koral-split-fetcher-close-drainer".to_owned())
                        .spawn(move || {
                            while shared.to_shutdown.load(Ordering::SeqCst) > 0
                                && Instant::now() < deadline
                            {
                                let available = shared.queue.availability();
                                if let Some(mut batch) = shared.queue.poll() {
                                    // Like the executor's recycle continuation, this
                                    // is native blocking work, not an async callback.
                                    let _ = catch_unwind(AssertUnwindSafe(|| batch.recycle()));
                                } else if shared.to_shutdown.load(Ordering::SeqCst) > 0
                                    && handle
                                        .block_on(async { timeout_at(deadline, available.wait()).await })
                                        .is_err()
                                {
                                    break;
                                }
                            }
                            // Detached native completion; a panic before this send
                            // surfaces to the async owner as an errored oneshot.
                            let _ = completed.send(());
                        })
                        .expect("spawn the split fetcher close drainer");
                    self.drainer = Some(drainer);
                }
                if let Some(drainer) = self.drainer.as_mut() {
                    tokio::select! {
                        // Borrow the receiver across a cancellation-safe await;
                        // clear it only after completion is signalled, never before.
                        _ = drainer => { self.drainer = None; }
                        result = self.workers.join_next(), if !self.workers.is_empty() => {
                            if let Some(Err(error)) = result { self.shared.error(io::Error::other(error)); }
                        }
                    }
                } else if self.workers.is_empty() {
                    break;
                } else if let Some(Err(error)) = self.workers.join_next().await {
                    self.shared.error(io::Error::other(error));
                }
            }
        }).await;
        if !self.workers.is_empty() || self.drainer.is_some() {
            eprintln!(
                "Failed to close split fetchers in {timeout:?}; {} fetchers still running; drainer still owned: {}",
                self.num_fetchers_to_shutdown(),
                self.drainer.is_some()
            );
        }
    }
}

/// The single-native-worker policy, composed with the shared lifecycle manager.
pub struct SingleThreadFetcherManager<E, S: SourceSplit>(SplitFetcherManager<E, S>);

impl<E: 'static, S: SourceSplit> SingleThreadFetcherManager<E, S> {
    pub fn new(
        handle: Handle,
        factory: impl Fn() -> Arc<dyn SplitReader<E, S>> + Send + Sync + 'static,
        queue_capacity: NonZeroUsize,
        allow_unaligned_source_splits: bool,
    ) -> Self {
        Self(SplitFetcherManager::new(
            handle,
            factory,
            queue_capacity,
            allow_unaligned_source_splits,
        ))
    }

    pub fn with_split_finished_hook(
        mut self,
        hook: impl Fn(&[String]) + Send + Sync + 'static,
    ) -> Self {
        self.0.finished = Arc::new(hook);
        self
    }

    pub fn add_splits(&mut self, splits: Vec<S>) {
        if let Some(fetcher) = self.running_fetcher() {
            fetcher.add_splits(splits);
        } else {
            self.start_fetcher(splits);
        }
    }

    pub fn remove_splits(&self, splits: Vec<S>) {
        if let Some(fetcher) = self.running_fetcher() {
            fetcher.remove_splits(splits);
        }
    }
}

impl<E, S: SourceSplit> Deref for SingleThreadFetcherManager<E, S> {
    type Target = SplitFetcherManager<E, S>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<E, S: SourceSplit> DerefMut for SingleThreadFetcherManager<E, S> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}
