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
// Modified for Koral: deterministic native collaborators for the translated
// SplitFetcherTest, SplitFetcherManagerTest and pause/resume scenarios.

use koral_connector_base::handover::Handover;
use koral_connector_base::source::*;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::task::{Context, Wake, Waker};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::{Notify, mpsc as async_mpsc, oneshot};
use tokio::time::timeout;

pub const DEADLINE: Duration = Duration::from_secs(10);

pub async fn bounded<F: Future>(future: F) -> F::Output {
    timeout(DEADLINE, future)
        .await
        .expect("bounded native collaboration timed out")
}

#[derive(Default)]
pub struct Signal {
    set: AtomicBool,
    changed: Notify,
}

impl Signal {
    pub fn fire(&self) {
        self.set.store(true, Ordering::SeqCst);
        self.changed.notify_waiters();
    }
    pub fn is_set(&self) -> bool {
        self.set.load(Ordering::SeqCst)
    }
    pub async fn wait(&self) {
        let notified = self.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.is_set() {
            notified.await;
        }
    }
}

#[derive(Default)]
pub struct Gate {
    open: Mutex<bool>,
    changed: Condvar,
    pub entered: Signal,
}

impl Gate {
    pub fn block(&self) {
        self.entered.fire();
        drop(
            self.changed
                .wait_while(self.open.lock().unwrap(), |open| !*open)
                .unwrap(),
        );
    }
    pub fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

pub struct Split(pub String);
impl SourceSplit for Split {
    fn split_id(&self) -> &str {
        &self.0
    }
}
pub fn splits(ids: &[&str]) -> Vec<Split> {
    ids.iter().map(|id| Split((*id).to_owned())).collect()
}

pub struct Batch {
    splits: VecDeque<(String, VecDeque<i32>)>,
    current: Option<(String, VecDeque<i32>)>,
    finished: HashSet<String>,
    pub recycled: Arc<AtomicUsize>,
    pub metadata_gate: Option<Arc<Gate>>,
    pub panic_recycle: bool,
    metadata_seen: AtomicBool,
}

impl Batch {
    pub fn new(id: &str, records: &[i32], finished: &[&str]) -> Self {
        Self {
            splits: VecDeque::from([(id.to_owned(), records.iter().copied().collect())]),
            current: None,
            finished: finished.iter().map(|s| (*s).to_owned()).collect(),
            recycled: Arc::new(AtomicUsize::new(0)),
            metadata_gate: None,
            panic_recycle: false,
            metadata_seen: AtomicBool::new(false),
        }
    }
    pub fn empty() -> Self {
        let mut batch = Self::new("", &[], &[]);
        batch.splits.clear();
        batch
    }
}

impl RecordsWithSplitIds<i32> for Batch {
    fn next_split(&mut self) -> Option<&str> {
        self.current = self.splits.pop_front();
        self.current.as_ref().map(|(id, _)| id.as_str())
    }
    fn next_record_from_split(&mut self) -> Option<i32> {
        self.current.as_mut()?.1.pop_front()
    }
    fn finished_splits(&self) -> &HashSet<String> {
        if !self.metadata_seen.swap(true, Ordering::SeqCst)
            && let Some(gate) = &self.metadata_gate
        {
            gate.block();
        }
        &self.finished
    }
    fn recycle(&mut self) {
        self.recycled.fetch_add(1, Ordering::SeqCst);
        assert!(!self.panic_recycle, "native batch recycle failure");
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Fetch,
    Returned,
    Wake,
    Added(Vec<String>),
    Removed(Vec<String>),
    Paused(Vec<String>, Vec<String>),
    Close,
}

pub struct Reader {
    tx: mpsc::Sender<io::Result<Records<i32>>>,
    rx: Mutex<mpsc::Receiver<io::Result<Records<i32>>>>,
    events: async_mpsc::UnboundedSender<Event>,
    native: AtomicBool,
    pub close_gate: Arc<Gate>,
    pub closed: Signal,
    pub fail_remove: AtomicBool,
    pub fail_close: AtomicBool,
    pub pause_error: Mutex<Option<io::ErrorKind>>,
    pub wake_batch: Mutex<Option<Records<i32>>>,
    pub removal_batch: Mutex<Option<Records<i32>>>,
    descriptors: Mutex<HashMap<String, Arc<Split>>>,
    pub fetches: AtomicUsize,
}

struct Native<'a>(&'a AtomicBool);
impl Drop for Native<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

impl Reader {
    pub fn new() -> (Arc<Self>, async_mpsc::UnboundedReceiver<Event>) {
        let (tx, rx) = mpsc::channel();
        let (events, receiver) = async_mpsc::unbounded_channel();
        let close_gate = Arc::new(Gate::default());
        close_gate.open();
        (
            Arc::new(Self {
                tx,
                rx: Mutex::new(rx),
                events,
                native: AtomicBool::new(false),
                close_gate,
                closed: Signal::default(),
                fail_remove: AtomicBool::new(false),
                fail_close: AtomicBool::new(false),
                pause_error: Mutex::new(None),
                wake_batch: Mutex::new(None),
                removal_batch: Mutex::new(None),
                descriptors: Mutex::new(HashMap::new()),
                fetches: AtomicUsize::new(0),
            }),
            receiver,
        )
    }
    fn native(&self) -> Native<'_> {
        assert!(
            !self.native.swap(true, Ordering::SeqCst),
            "native calls overlapped"
        );
        Native(&self.native)
    }
    pub fn emit(&self, batch: Batch) {
        self.tx.send(Ok(Box::new(batch))).unwrap();
    }
    pub fn fail(&self) {
        self.tx
            .send(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "native fetch failure",
            )))
            .unwrap();
    }
    pub fn block_close(&self) {
        *self.close_gate.open.lock().unwrap() = false;
    }
}

impl SplitReader<i32, Split> for Reader {
    fn fetch(&self) -> io::Result<Records<i32>> {
        let _guard = self.native();
        self.fetches.fetch_add(1, Ordering::SeqCst);
        let _ = self.events.send(Event::Fetch);
        let result = self.rx.lock().unwrap().recv().unwrap();
        let _ = self.events.send(Event::Returned);
        result
    }
    fn handle_splits_changes(&self, changes: SplitsChange<'_, Split>) -> io::Result<()> {
        let _guard = self.native();
        let ids = changes.splits().iter().map(|s| s.0.clone()).collect();
        match changes {
            SplitsChange::Addition(splits) => {
                self.descriptors
                    .lock()
                    .unwrap()
                    .extend(splits.iter().map(|s| (s.0.clone(), s.clone())));
                let _ = self.events.send(Event::Added(ids));
            }
            SplitsChange::Removal(splits) => {
                for split in splits {
                    self.descriptors.lock().unwrap().remove(&split.0);
                }
                let _ = self.events.send(Event::Removed(ids));
                if self.fail_remove.load(Ordering::SeqCst) {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "native remove failure",
                    ));
                }
                if let Some(batch) = self.removal_batch.lock().unwrap().take() {
                    self.tx.send(Ok(batch)).unwrap();
                }
            }
        }
        Ok(())
    }
    fn wake_up(&self) {
        let _ = self.events.send(Event::Wake);
        let batch = self
            .wake_batch
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| Box::new(Batch::empty()));
        let _ = self.tx.send(Ok(batch));
    }
    fn pause_or_resume_splits(
        &self,
        pause: &[Arc<Split>],
        resume: &[Arc<Split>],
    ) -> io::Result<()> {
        let _guard = self.native();
        {
            let descriptors = self.descriptors.lock().unwrap();
            for split in pause.iter().chain(resume) {
                assert!(
                    Arc::ptr_eq(descriptors.get(split.split_id()).unwrap(), split),
                    "manager replaced the assigned descriptor"
                );
            }
        }
        let _ = self.events.send(Event::Paused(
            pause.iter().map(|s| s.0.clone()).collect(),
            resume.iter().map(|s| s.0.clone()).collect(),
        ));
        match *self.pause_error.lock().unwrap() {
            Some(kind) => Err(io::Error::new(kind, "native pause failure")),
            None => Ok(()),
        }
    }
    fn close(&self) -> io::Result<()> {
        let _guard = self.native();
        let _ = self.events.send(Event::Close);
        self.close_gate.block();
        self.closed.fire();
        if self.fail_close.load(Ordering::SeqCst) {
            Err(io::Error::other("native close failure"))
        } else {
            Ok(())
        }
    }
}

struct Fence(Option<oneshot::Sender<()>>);
impl SplitFetcherTask for Fence {
    fn run(&self) -> io::Result<bool> {
        Ok(true)
    }
    fn wake_up(&self) {}
}
impl Drop for Fence {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

/// Drop happens only after the successful task has cleared runningTask. Thus
/// the acknowledgement is a real post-processing barrier, not a timing guess.
pub fn fence(fetcher: &SplitFetcher<i32, Split>) -> oneshot::Receiver<()> {
    let (tx, rx) = oneshot::channel();
    fetcher.enqueue_task(Arc::new(Fence(Some(tx))));
    rx
}

pub struct Harness {
    pub manager: SingleThreadFetcherManager<i32, Split>,
    pub reader: Arc<Reader>,
    pub events: async_mpsc::UnboundedReceiver<Event>,
    fetchers: Vec<SplitFetcher<i32, Split>>,
    pub gates: Vec<Arc<Gate>>,
    pub extra_readers: Vec<Arc<Reader>>,
}

impl Harness {
    pub fn new(capacity: usize, allow: bool) -> Self {
        Self::with_hook(capacity, allow, |_, _| {})
    }
    pub fn with_hook(
        capacity: usize,
        allow: bool,
        hook: impl Fn(&[String], &Handover<Records<i32>>) + Send + Sync + 'static,
    ) -> Self {
        let (reader, events) = Reader::new();
        let factory = reader.clone();
        let manager = SingleThreadFetcherManager::new(
            Handle::current(),
            move || factory.clone(),
            capacity.try_into().unwrap(),
            allow,
        );
        let queue = manager.queue().clone();
        let manager = manager.with_split_finished_hook(move |ids| hook(ids, &queue));
        Self {
            manager,
            reader,
            events,
            fetchers: Vec::new(),
            gates: Vec::new(),
            extra_readers: Vec::new(),
        }
    }
    pub fn add(&mut self, ids: &[&str]) -> SplitFetcher<i32, Split> {
        self.manager.add_splits(splits(ids));
        let fetcher = self.manager.running_fetcher().unwrap();
        self.fetchers.push(fetcher.clone());
        fetcher
    }
    pub fn track(&mut self, fetcher: SplitFetcher<i32, Split>) {
        self.fetchers.push(fetcher);
    }
    pub async fn event(&mut self, expected: Event) {
        bounded(async {
            while self.events.recv().await.expect("native events ended") != expected {}
        })
        .await;
    }
    pub async fn close(&mut self) {
        self.manager.close(DEADLINE).await;
        assert_eq!(self.manager.num_fetchers_to_shutdown(), 0);
        assert_eq!(self.manager.num_unjoined_fetchers(), 0);
        assert!(self.reader.closed.is_set());
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        // Test failure must not strand a native fetch/close/metadata barrier and
        // make Tokio's runtime destructor hang instead of reporting the failure.
        for gate in &self.gates {
            gate.open();
        }
        self.reader.close_gate.open();
        for fetcher in &self.fetchers {
            fetcher.shutdown();
        }
        self.reader.wake_up();
        for reader in &self.extra_readers {
            reader.close_gate.open();
            reader.wake_up();
        }
    }
}

pub async fn take(queue: &Handover<Records<i32>>) -> Records<i32> {
    bounded(async {
        loop {
            if let Some(batch) = queue.poll() {
                return batch;
            }
            queue.availability().wait().await;
        }
    })
    .await
}

pub fn values(batch: &mut Records<i32>) -> Vec<(String, Vec<i32>)> {
    let mut result = Vec::new();
    while let Some(id) = batch.next_split().map(str::to_owned) {
        let mut values = Vec::new();
        while let Some(value) = batch.next_record_from_split() {
            values.push(value);
        }
        result.push((id, values));
    }
    result
}

#[derive(Default)]
pub struct Probe {
    pub wakes: AtomicUsize,
    pub notified: Notify,
}
impl Wake for Probe {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        self.notified.notify_one();
    }
}
pub fn park<F: Future>(future: Pin<&mut F>) -> Arc<Probe> {
    let probe = Arc::new(Probe::default());
    assert!(
        future
            .poll(&mut Context::from_waker(&Waker::from(probe.clone())))
            .is_pending()
    );
    assert_eq!(
        probe.wakes.load(Ordering::SeqCst),
        0,
        "idle future self-woke"
    );
    probe
}
