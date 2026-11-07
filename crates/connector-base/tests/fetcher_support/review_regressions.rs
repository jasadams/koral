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
// Koral regressions for independently reproduced departures from the pinned
// SplitFetcher ReentrantLock and serial executor-drain lifecycle.

use super::fetcher_support as support;
use koral_connector_base::source::*;
use std::collections::HashSet;
use std::io;
use std::process::{Command, Output};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak, mpsc};
use std::time::Duration;

// A deadlocked native worker cannot be cleaned up by pretending its JoinHandle
// finished. Every adversarial case runs in a child with an independent bounded
// watchdog; failure kills that isolated process, never the surrounding suite.
fn isolated(name: &str, body: impl FnOnce()) -> Option<Output> {
    if std::env::var("KORAL_FETCHER_REVIEW_CHILD").as_deref() == Ok(name) {
        let (done, received) = mpsc::channel();
        let watchdog = std::thread::spawn(move || {
            if matches!(
                received.recv_timeout(Duration::from_secs(5)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ) {
                eprintln!("bounded child watchdog: native callback/cleanup deadlocked");
                std::process::exit(124);
            }
        });
        body();
        done.send(()).unwrap();
        watchdog.join().unwrap();
        None
    } else {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("review_regressions::{name}"),
                "--nocapture",
            ])
            .env("KORAL_FETCHER_REVIEW_CHILD", name)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "isolated {name} failed ({:?}):\n{}\n{}",
            output.status.code(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        Some(output)
    }
}

struct ReentrantTask {
    fetcher: SplitFetcher<i32, support::Split>,
    entered: mpsc::Sender<()>,
    gate: Arc<support::Gate>,
}

impl SplitFetcherTask for ReentrantTask {
    fn run(&self) -> io::Result<bool> {
        self.entered.send(()).unwrap();
        self.gate.block();
        Ok(true)
    }
    fn wake_up(&self) {
        self.fetcher.pause();
        self.fetcher.resume();
        assert!(self.fetcher.assigned_splits().is_empty());
        self.gate.open();
    }
}

// M1: SplitFetcher.java:404-449 calls wakeUp while holding a ReentrantLock.
#[test]
fn review_m1_custom_wake_reenters_controls_and_assignment() {
    let _ = isolated(
        "review_m1_custom_wake_reenters_controls_and_assignment",
        || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let (reader, _) = support::Reader::new();
            let mut manager = SplitFetcherManager::new(
                runtime.handle().clone(),
                move || reader.clone(),
                1.try_into().unwrap(),
                false,
            );
            let fetcher = manager.start_fetcher(vec![]);
            let (entered, received) = mpsc::channel();
            fetcher.enqueue_task(Arc::new(ReentrantTask {
                fetcher: fetcher.clone(),
                entered,
                gate: Arc::new(support::Gate::default()),
            }));
            received.recv_timeout(Duration::from_secs(3)).unwrap();
            fetcher.wake_up(true);
            runtime.block_on(manager.close(Duration::from_secs(3)));
            assert_eq!(manager.num_unjoined_fetchers(), 0);
        },
    );
}

struct ReentrantReader {
    reader: Arc<support::Reader>,
    fetcher: Mutex<Option<SplitFetcher<i32, support::Split>>>,
    manager: Mutex<Option<Weak<SplitFetcherManager<i32, support::Split>>>>,
}

impl SplitReader<i32, support::Split> for ReentrantReader {
    fn fetch(&self) -> io::Result<Records<i32>> {
        self.reader.fetch()
    }
    fn handle_splits_changes(&self, changes: SplitsChange<'_, support::Split>) -> io::Result<()> {
        self.reader.handle_splits_changes(changes)
    }
    fn wake_up(&self) {
        let manager = self
            .manager
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade);
        if let Some(manager) = manager {
            assert_eq!(manager.num_alive_fetchers(), 1);
            assert!(manager.running_fetcher().is_some());
        }
        let fetcher = self.fetcher.lock().unwrap().clone();
        if let Some(fetcher) = fetcher {
            fetcher.pause();
            fetcher.resume();
            assert!(fetcher.assigned_splits().contains_key("s"));
        }
        self.reader.wake_up();
    }
    fn pause_or_resume_splits(
        &self,
        pause: &[Arc<support::Split>],
        resume: &[Arc<support::Split>],
    ) -> io::Result<()> {
        self.reader.pause_or_resume_splits(pause, resume)
    }
    fn close(&self) -> io::Result<()> {
        self.reader.close()
    }
}

// M1: ConcurrentHashMap iteration does not hold a global map lock while entering
// fetcher/user callbacks. Native-reader wake can reenter both manager inspection
// and the fetcher's pause/resume controls on that same thread.
#[test]
fn review_m1_reader_wake_reenters_manager_and_fetcher() {
    let _ = isolated("review_m1_reader_wake_reenters_manager_and_fetcher", || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (native, mut events) = support::Reader::new();
            let reader = Arc::new(ReentrantReader {
                reader: native,
                fetcher: Mutex::new(None),
                manager: Mutex::new(None),
            });
            let factory = reader.clone();
            let mut manager = SplitFetcherManager::new(
                tokio::runtime::Handle::current(),
                move || factory.clone(),
                2.try_into().unwrap(),
                false,
            );
            let fetcher = manager.start_fetcher(support::splits(&["s"]));
            let manager = Arc::new(manager);
            *reader.fetcher.lock().unwrap() = Some(fetcher.clone());
            *reader.manager.lock().unwrap() = Some(Arc::downgrade(&manager));
            support::bounded(async {
                while events.recv().await.unwrap() != support::Event::Fetch {}
            })
            .await;
            manager.pause_or_resume_splits(&["s".into()], &[]);
            support::bounded(async {
                while events.recv().await.unwrap()
                    != support::Event::Paused(vec!["s".into()], vec![])
                {}
            })
            .await;
            *reader.fetcher.lock().unwrap() = None;
            *reader.manager.lock().unwrap() = None;
            let mut manager = Arc::try_unwrap(manager)
                .ok()
                .expect("reader callback must not retain the manager");
            manager.close(Duration::from_secs(3)).await;
            assert_eq!(manager.num_unjoined_fetchers(), 0);
        });
    });
}

struct GatedBatch {
    batch: Records<i32>,
    gate: Arc<support::Gate>,
    entered: Option<mpsc::Sender<()>>,
}
impl RecordsWithSplitIds<i32> for GatedBatch {
    fn next_split(&mut self) -> Option<&str> {
        self.batch.next_split()
    }
    fn next_record_from_split(&mut self) -> Option<i32> {
        self.batch.next_record_from_split()
    }
    fn finished_splits(&self) -> &HashSet<String> {
        self.batch.finished_splits()
    }
    fn recycle(&mut self) {
        if let Some(entered) = self.entered.take() {
            entered.send(()).unwrap();
        }
        self.gate.block();
        self.batch.recycle();
    }
}

struct GatedReader {
    reader: Arc<support::Reader>,
    gate: Arc<support::Gate>,
}
impl SplitReader<i32, support::Split> for GatedReader {
    fn fetch(&self) -> io::Result<Records<i32>> {
        Ok(Box::new(GatedBatch {
            batch: self.reader.fetch()?,
            gate: self.gate.clone(),
            entered: None,
        }))
    }
    fn handle_splits_changes(&self, changes: SplitsChange<'_, support::Split>) -> io::Result<()> {
        self.reader.handle_splits_changes(changes)
    }
    fn wake_up(&self) {
        self.reader.wake_up();
    }
    fn close(&self) -> io::Result<()> {
        self.reader.close()
    }
}

// M2: RecordsWithSplitIds.java imposes no nonblocking recycle restriction.
// A native recycling gate must not occupy a current-thread runtime's timer.
#[test]
fn review_m2_blocked_native_recycle_does_not_block_close_timeout() {
    let _ = isolated(
        "review_m2_blocked_native_recycle_does_not_block_close_timeout",
        || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let returned_before_release = runtime.block_on(async {
                let mut h = support::Harness::new(2, false);
                let fetcher = h.add(&["s"]);
                h.event(support::Event::Fetch).await;
                let done = support::fence(&fetcher);
                h.reader.emit(support::Batch::new("s", &[], &["s"]));
                support::bounded(done).await.unwrap();
                let gate = Arc::new(support::Gate::default());
                h.gates.push(gate.clone());
                let (entered, receiving) = mpsc::channel();
                let (returned, after_close) = mpsc::channel();
                let mut filler = h.manager.queue().producer();
                assert!(
                    filler
                        .put(Box::new(GatedBatch {
                            batch: Box::new(support::Batch::empty()),
                            gate: gate.clone(),
                            entered: Some(entered),
                        }))
                        .await
                        .is_ok()
                );
                assert!(h.manager.maybe_shutdown_finished_fetchers());
                let watchdog = std::thread::spawn(move || {
                    receiving.recv_timeout(Duration::from_secs(3)).unwrap();
                    let returned = after_close.recv_timeout(Duration::from_millis(400)).is_ok();
                    gate.open();
                    returned
                });
                h.manager.close(Duration::from_millis(20)).await;
                let _ = returned.send(());
                let returned = watchdog.join().unwrap();
                h.close().await;
                returned
            });
            assert!(
                returned_before_release,
                "native recycle blocked the Tokio timer until watchdog gate release"
            );
        },
    );
}

// M3: cancelling the close wait must retain ONE serial drainer, not allow a
// second consumer to recycle the synchronization batch before its queue prefix.
#[test]
fn review_m3_retry_cannot_overtake_retained_native_batch_recycle() {
    let _ = isolated(
        "review_m3_retry_cannot_overtake_retained_native_batch_recycle",
        || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let mut h = support::Harness::new(1, false);
                let gate = Arc::new(support::Gate::default());
                h.gates.push(gate.clone());
                let reader = Arc::new(GatedReader {
                    reader: h.reader.clone(),
                    gate: gate.clone(),
                });
                h.manager = SingleThreadFetcherManager::new(
                    tokio::runtime::Handle::current(),
                    move || reader.clone(),
                    1.try_into().unwrap(),
                    false,
                );
                let fetcher = h.add(&["s"]);
                h.event(support::Event::Fetch).await;
                let done = support::fence(&fetcher);
                let batch = support::Batch::new("s", &[], &["s"]);
                let recycled = batch.recycled.clone();
                h.reader.emit(batch);
                support::bounded(done).await.unwrap();
                assert!(h.manager.maybe_shutdown_finished_fetchers());
                let mut closing = Box::pin(h.manager.close(Duration::from_secs(3)));
                tokio::select! {
                    _ = &mut closing => panic!("retired fetcher must await recycling"),
                    _ = gate.entered.wait() => {},
                }
                drop(closing);
                assert_eq!(recycled.load(Ordering::SeqCst), 0);
                h.manager.close(Duration::from_millis(100)).await;
                let early = h.reader.closed.is_set() && recycled.load(Ordering::SeqCst) == 0;
                gate.open();
                h.close().await;
                assert_eq!(recycled.load(Ordering::SeqCst), 1);
                assert!(
                    !early,
                    "retry recycled final synchronization batch before native queue prefix"
                );
            });
        },
    );
}

// Upstream SplitFetcherManager.java:175-190,312-339 uses a cached executor, so
// the submitted close drainer always runs even while retired fetchers block on
// the bounded queue. A supplied runtime's blocking pool is bounded and may have
// one worker; the drainer must not be queued behind the fetcher it must release.
#[test]
fn review_close_drainer_runs_while_retired_fetcher_occupies_supplied_blocking_pool() {
    let _ = isolated(
        "review_close_drainer_runs_while_retired_fetcher_occupies_supplied_blocking_pool",
        || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let stranded = runtime.block_on(async {
                let mut h = support::Harness::new(1, false);
                let fetcher = h.add(&["s"]);
                h.event(support::Event::Fetch).await;
                let done = support::fence(&fetcher);
                let batch = support::Batch::new("s", &[], &["s"]);
                let recycled = batch.recycled.clone();
                h.reader.emit(batch);
                support::bounded(done).await.unwrap();
                assert!(h.manager.maybe_shutdown_finished_fetchers());
                assert_eq!(h.manager.queue().len(), 1);
                // The retired fetcher blocks putting its synchronization batch
                // into the capacity-one queue, occupying the sole blocking worker.
                // Close must free the recorded batch and reach joined cleanup by
                // itself; the caller never drains the queue manually.
                h.manager.close(Duration::from_secs(2)).await;
                h.manager.num_fetchers_to_shutdown() != 0
                    || h.manager.num_unjoined_fetchers() != 0
                    || !h.reader.closed.is_set()
                    || !h.manager.queue().is_empty()
                    || recycled.load(Ordering::SeqCst) != 1
            });
            // A stranded drainer has no joinable Tokio task; never wait for the
            // still-blocked fetcher in the runtime destructor.
            runtime.shutdown_timeout(Duration::ZERO);
            assert!(
                !stranded,
                "retired fetcher held the sole supplied blocking worker while its required close drainer stayed unrun"
            );
        },
    );
}

// m1: upstream awaitTermination warns for ALL unfinished executor work, even
// when fetchers have exited and only native recycling remains owned.
#[test]
fn review_minor_warns_for_drainer_only_timeout() {
    let output = isolated("review_minor_warns_for_drainer_only_timeout", || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut h = support::Harness::new(1, false);
            h.reader.block_close();
            let gate = Arc::new(support::Gate::default());
            h.gates.push(gate.clone());
            let reader = Arc::new(GatedReader {
                reader: h.reader.clone(),
                gate: gate.clone(),
            });
            h.manager = SingleThreadFetcherManager::new(
                tokio::runtime::Handle::current(),
                move || reader.clone(),
                1.try_into().unwrap(),
                false,
            );
            let fetcher = h.add(&["s"]);
            h.event(support::Event::Fetch).await;
            h.reader.emit(support::Batch::new("s", &[1], &[]));
            h.event(support::Event::Returned).await;
            h.event(support::Event::Fetch).await;
            let mut closing = Box::pin(h.manager.close(Duration::from_secs(3)));
            tokio::select! {
                _ = &mut closing => panic!("native recycle and close gates remain closed"),
                _ = gate.entered.wait() => {},
            }
            drop(closing);
            h.reader.close_gate.open();
            h.manager.close(Duration::from_millis(100)).await;
            assert_eq!(h.manager.num_unjoined_fetchers(), 0);
            assert_eq!(h.manager.num_fetchers_to_shutdown(), 0);
            gate.open();
            h.close().await;
            drop(fetcher);
        });
    });
    if let Some(output) = output {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("Failed to close split fetchers")
                && stderr.contains("0 fetchers still running"),
            "drainer-only close timeout returned without warning:\n{stderr}"
        );
    }
}

// M3 continuation: the first drainer can outlive its own deadline inside native
// recycle. A retry already waiting on it must reap that completed handle exactly
// once, then start the still-needed serial successor using the retry's deadline.
#[test]
fn review_m3_expired_drainer_is_reaped_before_needed_successor() {
    let _ = isolated(
        "review_m3_expired_drainer_is_reaped_before_needed_successor",
        || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
            let mut h = support::Harness::new(1, false);
            let gate = Arc::new(support::Gate::default());
            h.gates.push(gate.clone());
            let reader = Arc::new(GatedReader { reader: h.reader.clone(), gate: gate.clone() });
            h.manager = SingleThreadFetcherManager::new(tokio::runtime::Handle::current(), move || reader.clone(), 1.try_into().unwrap(), false);
            let fetcher = h.add(&["s"]);
            h.event(support::Event::Fetch).await;
            let done = support::fence(&fetcher);
            let batch = support::Batch::new("s", &[], &["s"]);
            let recycled = batch.recycled.clone();
            h.reader.emit(batch);
            support::bounded(done).await.unwrap();
            assert!(h.manager.maybe_shutdown_finished_fetchers());
            let mut closing = Box::pin(h.manager.close(Duration::from_millis(100)));
            tokio::select! {
                _ = &mut closing => panic!("native recycle was not entered before close deadline"),
                _ = gate.entered.wait() => {},
            }
            support::bounded(closing).await;
            assert_eq!(recycled.load(Ordering::SeqCst), 0);
            assert!(!h.reader.closed.is_set());
            let mut retry = Box::pin(h.manager.close(Duration::from_secs(3)));
            support::park(retry.as_mut());
            gate.open();
            support::bounded(retry).await;
            assert!(h.reader.closed.is_set());
            assert_eq!(h.manager.num_fetchers_to_shutdown(), 0);
            assert_eq!(h.manager.num_unjoined_fetchers(), 0);
            assert_eq!(recycled.load(Ordering::SeqCst), 1);
            h.close().await;
            h.close().await; // completed handles must not be polled a second time
        });
        },
    );
}
