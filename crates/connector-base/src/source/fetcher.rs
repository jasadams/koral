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
// Modified for Koral from reader/fetcher/{SplitFetcher,SplitFetcherTask,
// FetchTask,AddSplitsTask,RemoveSplitsTask,PauseOrResumeSplitsTask}.java.

use super::{Records, RecordsWithSplitIds, SourceSplit, SplitReader, SplitsChange};
use crate::handover::{Handover, Producer, ProducerControl, PutError};
use parking_lot::{ReentrantMutex, ReentrantMutexGuard};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use tokio::runtime::Handle;
use tokio::sync::Notify;

/// Upstream SplitFetcherTask: native execution may be incomplete after wakeup.
/// The manager owns execution; this is not a generic engine execution service.
pub trait SplitFetcherTask: Send + Sync + 'static {
    fn run(&self) -> io::Result<bool>;
    fn wake_up(&self);
}

pub(super) type ErrorHandler = Arc<dyn Fn(io::Error) -> Arc<io::Error> + Send + Sync>;
pub(super) type FinishedHook = Arc<dyn Fn(&[String]) + Send + Sync>;
pub(super) type FetcherResult = Result<(), Arc<io::Error>>;

enum Task<S> {
    Add(Vec<Arc<S>>),
    Remove(Vec<Arc<S>>),
    PauseOrResume(Vec<Arc<S>>, Vec<Arc<S>>),
    Custom(Arc<dyn SplitFetcherTask>),
    Fetch,
}

#[derive(Clone)]
enum RunningTask {
    Fetch,
    Change,
    Custom(Arc<dyn SplitFetcherTask>),
}

struct State<S> {
    tasks: VecDeque<Task<S>>,
    assigned: HashMap<String, Arc<S>>,
    running: Option<RunningTask>,
    closed: bool,
    paused: bool,
}

#[derive(Default)]
struct RecordsProcessed {
    done: Mutex<bool>,
    changed: Condvar,
}

impl RecordsProcessed {
    fn release(&self) {
        *self.done.lock().unwrap() = true;
        self.changed.notify_all();
    }

    fn wait(&self) {
        drop(
            self.changed
                .wait_while(self.done.lock().unwrap(), |done| !*done)
                .unwrap(),
        );
    }
}

struct Inner<E, S: SourceSplit> {
    id: usize,
    queue: Handover<Records<E>>,
    reader: Arc<dyn SplitReader<E, S>>,
    state: ReentrantMutex<RefCell<State<S>>>,
    non_empty: Arc<Notify>,
    resumed: Arc<Notify>,
    wakeup: AtomicBool,
    has_last_records: AtomicBool,
    producer: ProducerControl,
    processed: Arc<RecordsProcessed>,
    finished: FinishedHook,
    allow_unaligned: bool,
}

/// Cloneable control for one native fetcher. All commands run serially in its
/// worker; wake_up alone interrupts the currently blocking part of that worker.
pub struct SplitFetcher<E, S: SourceSplit>(Arc<Inner<E, S>>);

impl<E, S: SourceSplit> Clone for SplitFetcher<E, S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<E: 'static, S: SourceSplit> SplitFetcher<E, S> {
    pub fn id(&self) -> usize {
        self.0.id
    }

    pub fn split_reader(&self) -> &Arc<dyn SplitReader<E, S>> {
        &self.0.reader
    }

    pub fn assigned_splits(&self) -> HashMap<String, Arc<S>> {
        self.0.state.lock().borrow().assigned.clone()
    }

    pub fn is_idle(&self) -> bool {
        let guard = self.0.state.lock();
        let state = guard.borrow();
        state.assigned.is_empty() && state.tasks.is_empty() && state.running.is_none()
    }

    pub fn add_splits(&self, splits: Vec<S>) {
        self.enqueue_change(Task::Add(splits.into_iter().map(Arc::new).collect()));
    }

    pub fn remove_splits(&self, splits: Vec<S>) {
        self.enqueue_change(Task::Remove(splits.into_iter().map(Arc::new).collect()));
    }

    pub fn pause_or_resume_splits(&self, pause: Vec<Arc<S>>, resume: Vec<Arc<S>>) {
        self.enqueue_change(Task::PauseOrResume(pause, resume));
    }

    fn enqueue_change(&self, task: Task<S>) {
        let state = self.0.state.lock();
        state.borrow_mut().tasks.push_back(task);
        self.0.non_empty.notify_one();
        self.wake_up_locked(&state, true);
    }

    pub fn enqueue_task(&self, task: Arc<dyn SplitFetcherTask>) {
        let state = self.0.state.lock();
        state.borrow_mut().tasks.push_back(Task::Custom(task));
        self.0.non_empty.notify_one();
    }

    /// Nonterminal wakeup. task_only does not wake an idle/paused task waiter.
    pub fn wake_up(&self, task_only: bool) {
        self.wake_up_locked(&self.0.state.lock(), task_only);
    }

    fn wake_up_locked(&self, state: &ReentrantMutexGuard<'_, RefCell<State<S>>>, task_only: bool) {
        // Java keeps the ReentrantLock through the callback. Keep that same
        // critical section, but no RefCell borrow across connector/user code.
        let running = state.borrow().running.clone();
        match running {
            Some(RunningTask::Fetch) => {
                // FetchTask.wakeUp: flag first, then select the blocking point.
                self.0.wakeup.store(true, Ordering::SeqCst);
                if self.0.has_last_records.load(Ordering::SeqCst) {
                    self.0.producer.wake_up();
                } else {
                    self.0.reader.wake_up();
                }
            }
            Some(RunningTask::Custom(task)) => task.wake_up(),
            Some(RunningTask::Change) => {}
            None if !task_only => {
                self.0.non_empty.notify_one();
                self.0.resumed.notify_one();
            }
            None => {}
        }
    }

    pub fn pause(&self) {
        self.0.state.lock().borrow_mut().paused = true;
    }

    pub fn resume(&self) {
        let state = self.0.state.lock();
        state.borrow_mut().paused = false;
        self.0.resumed.notify_one();
    }

    /// Like upstream shutdown(false), does not wait for record processing.
    pub fn shutdown(&self) {
        self.shutdown_waiting_for_records(false);
    }

    pub(super) fn shutdown_waiting_for_records(&self, wait: bool) {
        if !wait {
            self.0.processed.release();
        }
        let state = self.0.state.lock();
        let closing = {
            let mut state = state.borrow_mut();
            if state.closed {
                false
            } else {
                state.closed = true;
                state.paused = false;
                true
            }
        };
        if closing {
            self.wake_up_locked(&state, false);
        }
    }
}

// One retained native batch across full-queue wakeups, exactly FetchTask.lastRecords.
struct FetchTask<E> {
    producer: Producer<Records<E>>,
    last_records: Option<Records<E>>,
}

impl<E: 'static> FetchTask<E> {
    async fn run<S: SourceSplit>(&mut self, fetcher: &SplitFetcher<E, S>) -> io::Result<()> {
        let inner = &fetcher.0;
        let result = async {
            if !inner.wakeup.load(Ordering::SeqCst) && self.last_records.is_none() {
                self.last_records = Some(inner.reader.fetch()?);
                inner.has_last_records.store(true, Ordering::SeqCst);
            }
            if !inner.wakeup.load(Ordering::SeqCst)
                && let Some(records) = self.last_records.take()
            {
                // Copy immutable completion metadata before transferring the
                // owned batch. The callback still runs only AFTER enqueue.
                let finished: Vec<_> = records.finished_splits().iter().cloned().collect();
                match self.producer.put(records).await {
                    Ok(()) => {
                        if !finished.is_empty() {
                            {
                                let guard = inner.state.lock();
                                let mut state = guard.borrow_mut();
                                for id in &finished {
                                    state.assigned.remove(id);
                                }
                            }
                            (inner.finished)(&finished);
                        }
                        inner.has_last_records.store(false, Ordering::SeqCst);
                    }
                    Err(PutError::Interrupted(records)) => self.last_records = Some(records),
                    Err(PutError::Released(records)) => {
                        self.last_records = Some(records);
                        return Err(io::Error::other(
                            "fetcher producer was released while running",
                        ));
                    }
                }
            }
            Ok(())
        }
        .await;
        // FetchTask's finally: a wake is never shutdown and does not discard lastRecords.
        inner.wakeup.store(false, Ordering::SeqCst);
        result
    }
}

pub(super) struct Runner<E, S: SourceSplit> {
    fetcher: SplitFetcher<E, S>,
    fetch: FetchTask<E>,
    handle: Handle,
    error_handler: ErrorHandler,
    shutdown_hook: Box<dyn FnOnce(ProducerControl) + Send>,
}

impl<E: 'static, S: SourceSplit> Runner<E, S> {
    #[expect(
        clippy::too_many_arguments,
        reason = "upstream SplitFetcher construction plus the approved injected Tokio Handle"
    )]
    pub(super) fn new(
        id: usize,
        queue: Handover<Records<E>>,
        reader: Arc<dyn SplitReader<E, S>>,
        handle: Handle,
        error_handler: ErrorHandler,
        shutdown_hook: Box<dyn FnOnce(ProducerControl) + Send>,
        finished: FinishedHook,
        allow_unaligned: bool,
    ) -> Self {
        let producer = queue.producer();
        let fetcher = SplitFetcher(Arc::new(Inner {
            id,
            queue,
            reader,
            state: ReentrantMutex::new(RefCell::new(State {
                tasks: VecDeque::new(),
                assigned: HashMap::new(),
                running: None,
                closed: false,
                paused: false,
            })),
            non_empty: Arc::new(Notify::new()),
            resumed: Arc::new(Notify::new()),
            wakeup: AtomicBool::new(false),
            has_last_records: AtomicBool::new(false),
            producer: producer.control(),
            processed: Arc::new(RecordsProcessed::default()),
            finished,
            allow_unaligned,
        }));
        Self {
            fetcher,
            fetch: FetchTask {
                producer,
                last_records: None,
            },
            handle,
            error_handler,
            shutdown_hook,
        }
    }

    pub(super) fn fetcher(&self) -> SplitFetcher<E, S> {
        self.fetcher.clone()
    }

    fn run_once(&mut self) -> io::Result<bool> {
        let inner = &self.fetcher.0;
        let task = {
            // Owned condition registrations precede every state check. Release
            // the reentrant guard before blocking, then reacquire it to publish
            // the selected task, just as Condition.await releases/relocks Java.
            let non_empty = inner.non_empty.clone().notified_owned();
            let resumed = inner.resumed.clone().notified_owned();
            tokio::pin!(non_empty, resumed);
            non_empty.as_mut().enable();
            resumed.as_mut().enable();
            let mut state = inner.state.lock();
            let (closed, paused) = {
                let state = state.borrow();
                (state.closed, state.paused)
            };
            if closed {
                return Ok(false);
            }
            if paused {
                drop(state);
                self.handle.block_on(resumed);
                return Ok(true);
            }
            let queued = state.borrow_mut().tasks.pop_front();
            let task = if let Some(task) = queued {
                Some(task)
            } else if !state.borrow().assigned.is_empty() {
                Some(Task::Fetch)
            } else {
                drop(state);
                self.handle.block_on(non_empty);
                state = inner.state.lock();
                state.borrow_mut().tasks.pop_front()
            };
            let Some(task) = task else {
                return Ok(true);
            };
            state.borrow_mut().running = Some(match &task {
                Task::Fetch => RunningTask::Fetch,
                Task::Custom(task) => RunningTask::Custom(task.clone()),
                _ => RunningTask::Change,
            });
            task
        };
        let complete = match &task {
            Task::Fetch => {
                self.handle.block_on(self.fetch.run(&self.fetcher))?;
                true
            }
            Task::Add(splits) => {
                {
                    let state = inner.state.lock();
                    for split in splits {
                        let id = split.split_id().to_owned();
                        state.borrow_mut().assigned.insert(id, split.clone());
                    }
                }
                inner
                    .reader
                    .handle_splits_changes(SplitsChange::Addition(splits))?;
                true
            }
            Task::Remove(splits) => {
                {
                    let state = inner.state.lock();
                    for split in splits {
                        let id = split.split_id();
                        state.borrow_mut().assigned.remove(id);
                    }
                }
                inner
                    .reader
                    .handle_splits_changes(SplitsChange::Removal(splits))?;
                let ids: Vec<_> = splits.iter().map(|s| s.split_id().to_owned()).collect();
                (inner.finished)(&ids);
                true
            }
            Task::PauseOrResume(pause, resume) => {
                match inner.reader.pause_or_resume_splits(pause, resume) {
                    Err(error)
                        if error.kind() == io::ErrorKind::Unsupported && inner.allow_unaligned => {}
                    result => result?,
                }
                true
            }
            Task::Custom(task) => task.run()?,
        };
        let guard = inner.state.lock();
        let idle = {
            let mut state = guard.borrow_mut();
            // Deliberately reached only on success: a failed task stays published
            // as running, so it cannot be reaped as idle before close releases it.
            state.running = None;
            if !complete && !matches!(task, Task::Fetch) {
                state.tasks.push_front(task);
            }
            complete && state.assigned.is_empty() && state.tasks.is_empty()
        };
        if idle {
            // As in processTaskResultUnsafe: still inside the reentrant lock,
            // but the mutable borrow is gone before availability callbacks.
            inner.queue.notify_available();
        }
        Ok(true)
    }

    pub(super) fn run(mut self) -> FetcherResult {
        let result = native_call(|| {
            while self.run_once()? {}
            let inner = &self.fetcher.0;
            let waiting_for_records = !*inner.processed.done.lock().unwrap();
            if waiting_for_records {
                // Exactly the final empty RecordsBySplits whose recycle opens
                // recordsProcessedLatch, not drop-based "processed" accounting.
                let batch = Box::new(SynchronizationBatch::<E> {
                    processed: inner.processed.clone(),
                    finished: HashSet::new(),
                    marker: PhantomData,
                });
                let _ = self.handle.block_on(self.fetch.producer.put(batch));
            }
            Ok(())
        });
        let mut failure = result.err().map(|error| (self.error_handler)(error));
        self.fetcher.0.processed.wait();
        if let Err(error) = native_call(|| self.fetcher.0.reader.close()) {
            let error = (self.error_handler)(error);
            if failure.is_none() {
                failure = Some(error);
            }
        }
        // Upstream shutdownHook: remove active assignment, release producer,
        // decrement outstanding workers, then notify availability. Native close
        // and error handling happen before all four actions.
        (self.shutdown_hook)(self.fetch.producer.control());
        drop(self.fetch);
        failure.map_or(Ok(()), Err)
    }
}

fn native_call<T>(call: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
    catch_unwind(AssertUnwindSafe(call))
        .unwrap_or_else(|_| Err(io::Error::other("split fetcher native task panicked")))
}

struct SynchronizationBatch<E> {
    processed: Arc<RecordsProcessed>,
    finished: HashSet<String>,
    marker: PhantomData<fn() -> E>,
}

impl<E> RecordsWithSplitIds<E> for SynchronizationBatch<E> {
    fn next_split(&mut self) -> Option<&str> {
        None
    }
    fn next_record_from_split(&mut self) -> Option<E> {
        None
    }
    fn finished_splits(&self) -> &HashSet<String> {
        &self.finished
    }
    fn recycle(&mut self) {
        self.processed.release();
    }
}

#[cfg(test)]
#[path = "fetcher_tests.rs"]
mod tests;
