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
// Modified for Koral from Flink's SplitFetcherTest.java,
// SplitFetcherManagerTest.java and SplitFetcherPauseResumeSplitReaderTest.java,
// pinned at c48b1f1746dfd8d38858fd35468f5ab90797513d.

mod fetcher_support;
#[path = "fetcher_support/review_regressions.rs"]
mod review_regressions;
use fetcher_support::*;
use koral_connector_base::source::*;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// SplitFetcherTest.testFetcherNotIdleAfterSplitAdded, testIdleAfterFinishedSplitsEnqueued,
// testNotifiesWhenGoingIdle, testNotifiesOlderFutureWhenGoingIdle.
#[tokio::test]
async fn flink_idle_and_sticky_availability_follow_finished_batch_enqueue() {
    let mut h = Harness::new(1, false);
    let old = h.manager.queue().availability();
    let fetcher = h.add(&["opaque\0/分区"]);
    assert!(!fetcher.is_idle());
    h.event(Event::Fetch).await;
    let done = fence(&fetcher);
    h.reader.emit(Batch::new(
        "opaque\0/分区",
        &[i32::MIN, i32::MAX],
        &["opaque\0/分区"],
    ));
    bounded(done).await.unwrap();
    assert!(old.is_ready());
    assert!(fetcher.is_idle());
    assert!(fetcher.assigned_splits().is_empty());
    let mut batch = take(h.manager.queue()).await;
    assert_eq!(
        values(&mut batch),
        [("opaque\0/分区".to_owned(), vec![i32::MIN, i32::MAX])]
    );
    batch.recycle();
    assert!(old.is_ready());
    h.close().await;
}

// SplitFetcherTest.testWakeup / FetchTask.run+wakeUp collaboration: a wake in
// native fetch retains the returned batch, then runs the queued change first.
#[tokio::test]
async fn flink_wake_during_native_fetch_is_nonterminal_and_keeps_last_records() {
    let mut h = Harness::new(2, false);
    let fetcher = h.add(&["first"]);
    h.event(Event::Fetch).await;
    let batch = Batch::new("first", &[11, 12], &[]);
    let recycled = batch.recycled.clone();
    *h.reader.wake_batch.lock().unwrap() = Some(Box::new(batch));
    fetcher.add_splits(splits(&["second"]));
    h.event(Event::Wake).await;
    h.event(Event::Added(vec!["second".into()])).await;
    let mut batch = take(h.manager.queue()).await;
    assert_eq!(values(&mut batch), [("first".into(), vec![11, 12])]);
    assert_eq!(recycled.load(Ordering::SeqCst), 0);
    batch.recycle();
    assert_eq!(recycled.load(Ordering::SeqCst), 1);
    h.event(Event::Fetch).await;
    assert!(!h.reader.closed.is_set());
    assert_eq!(fetcher.assigned_splits().len(), 2);
    h.close().await;
}

// FetchTask.lastRecords and enqueue-before-finished callback, under a
// deterministic full-queue / wake-before-put barrier (sticky producer wake).
#[tokio::test]
async fn flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue() {
    let finished = Arc::new(Mutex::new(Vec::new()));
    let hook = finished.clone();
    let mut h = Harness::with_hook(1, false, move |ids, queue| {
        assert_eq!(queue.len(), 1, "finished callback preceded enqueue");
        hook.lock().unwrap().extend_from_slice(ids);
    });
    let queue = h.manager.queue().clone();
    let fetcher = h.add(&["s"]);
    h.event(Event::Fetch).await;
    h.reader.emit(Batch::new("s", &[1], &[]));
    h.event(Event::Returned).await;
    h.event(Event::Fetch).await; // first put completed; queue is now full
    let gate = Arc::new(Gate::default());
    h.gates.push(gate.clone());
    let mut batch = Batch::new("s", &[2, 3], &["s"]);
    let recycled = batch.recycled.clone();
    batch.metadata_gate = Some(gate.clone());
    h.reader.emit(batch);
    bounded(gate.entered.wait()).await;
    let command_done = fence(&fetcher); // wakes the full put, NOT the native reader
    fetcher.wake_up(true);
    gate.open();
    bounded(command_done).await.unwrap();
    assert!(finished.lock().unwrap().is_empty());
    assert!(fetcher.assigned_splits().contains_key("s"));
    assert_eq!(recycled.load(Ordering::SeqCst), 0);
    let mut first = take(&queue).await;
    assert_eq!(values(&mut first), [("s".into(), vec![1])]);
    first.recycle();
    // Wait for post-processing of the retained final batch without polling state.
    let done = fence(&fetcher);
    fetcher.wake_up(true);
    bounded(done).await.unwrap();
    assert_eq!(*finished.lock().unwrap(), ["s"]);
    assert!(fetcher.is_idle());
    let mut last = take(&queue).await;
    assert_eq!(values(&mut last), [("s".into(), vec![2, 3])]);
    last.recycle();
    assert_eq!(recycled.load(Ordering::SeqCst), 1);
    h.close().await;
}

// SplitFetcherTest.testShutdownWaitingForRecordsProcessing and
// SplitFetcherManagerTest.testIdleShutdownSplitFetcherWaitsUntilRecordProcessed.
#[tokio::test]
async fn flink_idle_shutdown_requires_final_batch_recycle_not_drop_or_empty_poll() {
    let mut h = Harness::new(1, false);
    let fetcher = h.add(&["empty"]);
    h.event(Event::Fetch).await;
    let done = fence(&fetcher);
    h.reader.emit(Batch::new("empty", &[], &["empty"]));
    bounded(done).await.unwrap();
    assert!(h.manager.maybe_shutdown_finished_fetchers());
    assert_eq!(h.manager.num_alive_fetchers(), 0);
    assert_eq!(h.manager.num_fetchers_to_shutdown(), 1);
    let mut data = take(h.manager.queue()).await;
    assert!(data.finished_splits().contains("empty"));
    data.recycle();
    let mut final_batch = take(h.manager.queue()).await;
    assert!(values(&mut final_batch).is_empty());
    assert!(final_batch.finished_splits().is_empty());
    assert!(!h.reader.closed.is_set());
    assert!(h.manager.queue().poll().is_none());
    assert!(!h.reader.closed.is_set());
    final_batch.recycle();
    bounded(h.reader.closed.wait()).await;
    h.close().await;
}

// RecordsWithSplitIds.recycle is explicit. Dropping the final synchronization
// batch cannot falsely permit native close; shutdown(false) remains a separate
// operation, as in SplitFetcherTest.testClose.
#[tokio::test]
async fn flink_dropping_final_batch_does_not_claim_records_processed() {
    let mut h = Harness::new(1, false);
    let fetcher = h.add(&["s"]);
    h.event(Event::Fetch).await;
    let done = fence(&fetcher);
    h.reader.emit(Batch::new("s", &[], &["s"]));
    bounded(done).await.unwrap();
    assert!(h.manager.maybe_shutdown_finished_fetchers());
    take(h.manager.queue()).await.recycle();
    drop(take(h.manager.queue()).await);
    h.manager.close(Duration::ZERO).await;
    assert!(!h.reader.closed.is_set());
    assert_eq!(h.manager.num_fetchers_to_shutdown(), 1);
    assert_eq!(h.manager.num_unjoined_fetchers(), 1);
    fetcher.shutdown();
    h.close().await;
}

// SplitReader's empty/removed split contract and RemoveSplitsTask's ordering:
// assignment removal precedes the native change and callback; the native batch
// still carries finished IDs for reader-side cleanup, including zero records.
#[tokio::test]
async fn flink_empty_and_removed_splits_keep_finished_ids_in_native_batches() {
    let finished = Arc::new(Mutex::new(Vec::new()));
    let hook = finished.clone();
    let mut h = Harness::with_hook(4, false, move |ids, _| {
        hook.lock().unwrap().push(ids.to_vec())
    });
    let fetcher = h.add(&["empty", "removed", "keep"]);
    h.event(Event::Fetch).await;
    let done = fence(&fetcher);
    h.reader.emit(Batch::new("empty", &[], &["empty"]));
    bounded(done).await.unwrap();
    assert!(!fetcher.assigned_splits().contains_key("empty"));
    let mut empty = take(h.manager.queue()).await;
    assert_eq!(
        empty.finished_splits(),
        &std::collections::HashSet::from(["empty".into()])
    );
    empty.recycle();
    h.event(Event::Fetch).await;
    *h.reader.removal_batch.lock().unwrap() =
        Some(Box::new(Batch::new("removed", &[], &["removed"])));
    h.manager.remove_splits(splits(&["removed"]));
    h.event(Event::Removed(vec!["removed".into()])).await;
    bounded(async {
        loop {
            let mut batch = take(h.manager.queue()).await;
            let removed = batch.finished_splits().contains("removed");
            batch.recycle();
            if removed {
                break;
            }
        }
    })
    .await;
    let done = fence(&fetcher);
    fetcher.wake_up(true);
    bounded(done).await.unwrap();
    assert_eq!(
        fetcher.assigned_splits().keys().collect::<Vec<_>>(),
        [&"keep".to_owned()]
    );
    assert_eq!(
        *finished.lock().unwrap(),
        [
            vec!["empty".to_owned()],
            vec!["removed".to_owned()],
            vec!["removed".to_owned()]
        ]
    );
    h.close().await;
}

struct IncompleteTask {
    runs: AtomicUsize,
    entered: tokio::sync::mpsc::UnboundedSender<usize>,
    gate: Arc<Gate>,
    fetcher: SplitFetcher<i32, Split>,
}

impl SplitFetcherTask for IncompleteTask {
    fn run(&self) -> io::Result<bool> {
        let run = self.runs.fetch_add(1, Ordering::SeqCst);
        assert!(
            self.fetcher.assigned_splits().is_empty(),
            "queued addition overtook an incomplete task"
        );
        self.entered.send(run).unwrap();
        if run == 0 {
            self.gate.block();
            Ok(false)
        } else {
            Ok(true)
        }
    }
    fn wake_up(&self) {
        self.gate.open();
    }
}

// SplitFetcher.processTaskResultUnsafe requeues an incomplete non-fetch task at
// the FRONT, while all native commands remain serialized in FIFO order.
#[tokio::test]
async fn flink_incomplete_native_task_requeues_before_later_split_command() {
    let mut h = Harness::new(1, false);
    let fetcher = h.add(&[]);
    h.event(Event::Added(vec![])).await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let gate = Arc::new(Gate::default());
    h.gates.push(gate.clone());
    fetcher.enqueue_task(Arc::new(IncompleteTask {
        runs: AtomicUsize::new(0),
        entered: tx,
        gate: gate.clone(),
        fetcher: fetcher.clone(),
    }));
    assert_eq!(bounded(rx.recv()).await, Some(0));
    bounded(gate.entered.wait()).await;
    fetcher.add_splits(splits(&["later"])); // wake the running custom task
    assert_eq!(bounded(rx.recv()).await, Some(1));
    h.event(Event::Added(vec!["later".into()])).await;
    assert!(fetcher.assigned_splits().contains_key("later"));
    h.close().await;
}

// Cancellation of the Rust wait, like a timeout, is not native termination.
#[tokio::test]
async fn cancelled_close_wait_keeps_fetcher_owned_until_a_later_join() {
    let mut h = Harness::new(1, false);
    h.reader.block_close();
    h.add(&["s"]);
    h.event(Event::Fetch).await;
    let mut closing = Box::pin(h.manager.close(DEADLINE));
    park(closing.as_mut());
    bounded(h.reader.close_gate.entered.wait()).await;
    drop(closing);
    assert_eq!(h.manager.num_unjoined_fetchers(), 1);
    assert_eq!(h.manager.num_fetchers_to_shutdown(), 1);
    h.reader.close_gate.open();
    h.close().await;
}

// SplitFetcherPauseResumeSplitReaderTest.testPauseResumeSplitReaders's
// individual-reader policy: lookup each opaque ID only in its own assignment.
#[tokio::test]
async fn flink_manager_routes_pause_resume_across_individual_split_readers() {
    let mut h = Harness::new(2, false);
    let (second_reader, mut events) = Reader::new();
    h.extra_readers.push(second_reader.clone());
    let readers = Mutex::new(std::collections::VecDeque::from([
        h.reader.clone(),
        second_reader.clone(),
    ]));
    h.manager = SingleThreadFetcherManager::new(
        tokio::runtime::Handle::current(),
        move || readers.lock().unwrap().pop_front().unwrap(),
        2.try_into().unwrap(),
        false,
    );
    let first = h.add(&["a"]);
    h.event(Event::Fetch).await;
    let second = h.manager.start_fetcher(splits(&["b"]));
    h.track(second.clone());
    assert_eq!(
        bounded(events.recv()).await,
        Some(Event::Added(vec!["b".into()]))
    );
    assert_eq!(bounded(events.recv()).await, Some(Event::Fetch));
    h.manager
        .pause_or_resume_splits(&["a".into()], &["b".into()]);
    h.event(Event::Paused(vec!["a".into()], vec![])).await;
    bounded(async {
        while events.recv().await.unwrap() != Event::Paused(vec![], vec!["b".into()]) {}
    })
    .await;
    let one = fence(&first);
    first.wake_up(true);
    let two = fence(&second);
    second.wake_up(true);
    bounded(one).await.unwrap();
    bounded(two).await.unwrap();
    h.close().await;
    assert!(second_reader.closed.is_set());
}

// SplitFetcherManagerTest.testCloseCleansUpPreviouslyClosedFetcher: retired
// fetcher is outside the active map and blocked putting its synchronization batch.
#[tokio::test]
async fn flink_close_drains_retired_fetchers_and_recycles_queued_batches() {
    let mut h = Harness::new(1, false);
    let fetcher = h.add(&["s"]);
    h.event(Event::Fetch).await;
    let done = fence(&fetcher);
    let batch = Batch::new("s", &[], &["s"]);
    let recycled = batch.recycled.clone();
    h.reader.emit(batch);
    bounded(done).await.unwrap();
    assert!(h.manager.maybe_shutdown_finished_fetchers());
    assert_eq!(h.manager.queue().len(), 1);
    h.close().await;
    assert_eq!(recycled.load(Ordering::SeqCst), 1);
}

// SplitFetcherManager.close catches ExecutionException from the poll/recycle
// continuation and keeps draining, so a failed recycle cannot strand a later
// synchronization batch and its retired native reader.
#[tokio::test]
async fn flink_close_continues_draining_after_native_batch_recycle_failure() {
    let mut h = Harness::new(1, false);
    let fetcher = h.add(&["s"]);
    h.event(Event::Fetch).await;
    let done = fence(&fetcher);
    let mut batch = Batch::new("s", &[], &["s"]);
    batch.panic_recycle = true;
    h.reader.emit(batch);
    bounded(done).await.unwrap();
    assert!(h.manager.maybe_shutdown_finished_fetchers());
    h.close().await;
    assert!(h.manager.check_errors().is_ok()); // upstream ignores drain-continuation errors
}

// SplitFetcherManagerTest.testExceptionPropagation{First,Successive}Fetch and
// testFailedFetcherIsNotReapedAndIsCleanedUpOnClose.
#[tokio::test]
async fn flink_native_errors_wake_reader_and_failed_empty_assignment_is_not_reaped() {
    for remove_failure in [false, true] {
        let mut h = Harness::new(1, false);
        let fetcher = h.add(&["s"]);
        h.event(Event::Fetch).await;
        let available = h.manager.queue().availability();
        let mut waiting = Box::pin(available.wait());
        let probe = park(waiting.as_mut());
        if remove_failure {
            h.reader.fail_remove.store(true, Ordering::SeqCst);
            fetcher.remove_splits(splits(&["s"]));
        } else {
            h.reader.fail();
        }
        bounded(probe.notified.notified()).await;
        bounded(waiting).await;
        let errors = h.manager.check_errors().unwrap_err();
        assert_eq!(
            errors.causes()[0].kind(),
            if remove_failure {
                io::ErrorKind::Unsupported
            } else {
                io::ErrorKind::InvalidData
            }
        );
        if remove_failure {
            assert!(fetcher.assigned_splits().is_empty());
        }
        assert!(!fetcher.is_idle());
        assert!(!h.manager.maybe_shutdown_finished_fetchers());
        assert!(!h.reader.closed.is_set()); // failure waits for shutdown(false)
        h.close().await;
    }
}

// SplitFetcherManagerTest.testCloseBlockingWaitingForFetcherShutdown plus
// Koral ownership: timeout returns without losing the actual native join handle.
#[tokio::test]
async fn flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined() {
    let mut h = Harness::new(1, false);
    h.reader.block_close();
    h.add(&["s"]);
    h.event(Event::Fetch).await;
    h.manager.close(Duration::ZERO).await;
    bounded(h.reader.close_gate.entered.wait()).await;
    assert_eq!(h.manager.num_fetchers_to_shutdown(), 1);
    assert_eq!(h.manager.num_unjoined_fetchers(), 1);
    assert!(!h.reader.closed.is_set());
    let gate = h.reader.close_gate.clone();
    let mut closing = Box::pin(h.manager.close(DEADLINE));
    let probe = park(closing.as_mut());
    gate.open();
    bounded(probe.notified.notified()).await;
    bounded(closing).await;
    assert!(h.reader.closed.is_set());
    assert_eq!(h.manager.num_fetchers_to_shutdown(), 0);
    assert_eq!(h.manager.num_unjoined_fetchers(), 0);
}

// SplitFetcherTest.testCloseAfterPause: shutdown clears pause and wakes both
// idle task and resumed waiters, without requiring another data record.
#[tokio::test]
async fn flink_shutdown_after_pause_closes_and_joins_without_new_input() {
    let mut h = Harness::new(1, false);
    let fetcher = h.add(&["s"]);
    h.event(Event::Fetch).await;
    fetcher.pause();
    h.close().await;
}

// SplitFetcherManagerTest.testCloseFetcherWithException: close error retained
// and notified before shutdown hook's producer release / actual task completion.
#[tokio::test]
async fn flink_fetch_and_close_errors_preserve_first_and_suppressed_failures() {
    let mut h = Harness::new(1, false);
    h.reader.fail_close.store(true, Ordering::SeqCst);
    h.add(&["s"]);
    h.event(Event::Fetch).await;
    h.reader.fail();
    bounded(h.manager.queue().availability().wait()).await;
    h.close().await;
    let errors = h.manager.check_errors().unwrap_err();
    assert_eq!(errors.causes().len(), 2);
    assert_eq!(errors.causes()[0].kind(), io::ErrorKind::InvalidData);
    assert_eq!(errors.causes()[1].to_string(), "native close failure");
}

// SplitFetcherPauseResumeSplitReaderTest.testPauseResumeUnsupported: only
// Unsupported is swallowed and only with explicit allow-unaligned configuration.
#[tokio::test]
async fn flink_pause_resume_uses_exact_assigned_descriptors_and_unsupported_policy() {
    for (allow, kind) in [
        (false, None),
        (true, Some(io::ErrorKind::Unsupported)),
        (false, Some(io::ErrorKind::Unsupported)),
        (true, Some(io::ErrorKind::InvalidData)),
    ] {
        let mut h = Harness::new(2, allow);
        *h.reader.pause_error.lock().unwrap() = kind;
        let fetcher = h.add(&["a", "b"]);
        h.event(Event::Fetch).await;
        h.manager
            .pause_or_resume_splits(&["a".into(), "unknown".into()], &["b".into()]);
        h.event(Event::Paused(vec!["a".into()], vec!["b".into()]))
            .await;
        let should_fail = kind.is_some() && !(allow && kind == Some(io::ErrorKind::Unsupported));
        if should_fail {
            bounded(h.manager.queue().availability().wait()).await;
            assert!(h.manager.check_errors().is_err());
        } else {
            let done = fence(&fetcher);
            fetcher.wake_up(true);
            bounded(done).await.unwrap();
            assert!(h.manager.check_errors().is_ok());
        }
        h.close().await;
    }
}

// Owner-approved upstream producer lifecycle: replacing an idle fetcher does
// not wait for its final synchronization batch to be recycled.
#[tokio::test]
async fn flink_replacement_fetcher_starts_while_retired_reader_still_owns_producer() {
    let mut h = Harness::new(1, false);
    let (new_reader, mut new_events) = Reader::new();
    h.extra_readers.push(new_reader.clone());
    let readers = Mutex::new(std::collections::VecDeque::from([
        h.reader.clone(),
        new_reader.clone(),
    ]));
    h.manager = SingleThreadFetcherManager::new(
        tokio::runtime::Handle::current(),
        move || readers.lock().unwrap().pop_front().unwrap(),
        1.try_into().unwrap(),
        false,
    );
    let old = h.add(&["old"]);
    h.event(Event::Fetch).await;
    let done = fence(&old);
    h.reader.emit(Batch::new("old", &[], &["old"]));
    bounded(done).await.unwrap();
    assert!(h.manager.maybe_shutdown_finished_fetchers());
    assert_eq!(h.manager.num_fetchers_to_shutdown(), 1);
    let new = h.add(&["new"]);
    assert_ne!(old.id(), new.id());
    assert_eq!(
        bounded(new_events.recv()).await.unwrap(),
        Event::Added(vec!["new".into()])
    );
    assert_eq!(bounded(new_events.recv()).await.unwrap(), Event::Fetch);
    assert_eq!(h.manager.num_alive_fetchers(), 1);
    assert_eq!(h.manager.num_fetchers_to_shutdown(), 2);
    assert_eq!(h.manager.queue().remaining_capacity(), 0);
    h.close().await;
}
