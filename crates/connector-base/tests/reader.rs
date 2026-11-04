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
// Modified for Koral from Flink's SourceReaderBaseTest.java,
// SourceReaderTestBase.java, SingleThreadMultiplexSourceReaderBaseTest.java,
// GatedRateLimiterTest.java, WatermarkOutputMultiplexerTest.java and
// SourceOutputWithWatermarksTest.java, pinned at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Excluded as JVM-only: SingleThreadMultiplexSourceReaderBaseTest's fetcher
// thread-name/MDC attribution, SourceReaderTestBase.ensureNoDangling's JVM
// thread scan, and SourceOperator/AddSplitEvent/TestingReaderContext plumbing.
// The split-output registration those tests perform is supplied directly by
// TestReaderOutput.pre_register_split.

mod reader_support;

use koral_connector_base::handover::{Handover, Producer};
use koral_connector_base::source::*;
use reader_support::*;
use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::runtime::Handle;

// SourceReaderTestBase.testRead and testMultipleSplitsWithDifferentFinishingMoments:
// one batch can carry records from several splits; iteration crosses the split
// boundary; the batch is recycled only when it is actually exhausted.
#[tokio::test]
async fn flink_reads_multiple_splits_and_transitions_once() {
    let mut harness = Harness::new(4);
    harness.add(&["a", "b"]);
    harness
        .event(Event::Added(vec!["a".into(), "b".into()]))
        .await;
    harness.event(Event::Fetch).await;

    let batch = Batch::empty()
        .with_records("a", &values(&[1, 2]))
        .with_records("b", &values(&[3, 4]));
    let recycled = batch.recycled.clone();
    harness.emit(batch);

    harness.poll_until_records(4).await;
    assert_eq!(
        harness.output_log.borrow().records,
        [
            ("a".to_owned(), 1),
            ("a".to_owned(), 2),
            ("b".to_owned(), 3),
            ("b".to_owned(), 4),
        ]
    );
    assert_eq!(recycled.load(Ordering::SeqCst), 0);

    assert_eq!(harness.poll_once().unwrap(), InputStatus::NothingAvailable);
    assert_eq!(recycled.load(Ordering::SeqCst), 1);
    assert!(harness.hooks.lock().unwrap().finished.is_empty());
    harness.close().await;
}

// SourceReaderBaseTest.testRecordsWithSplitsRecycledWhenEmpty and the
// finishedSplits branch of finishCurrentFetch: state removal, output release,
// onSplitFinished and exactly one recycle happen together.
#[tokio::test]
async fn flink_finished_split_is_released_and_recycled_exactly_once() {
    let mut harness = Harness::new(4);
    harness.add(&["a", "b"]);
    harness
        .event(Event::Added(vec!["a".into(), "b".into()]))
        .await;
    harness.event(Event::Fetch).await;

    let batch = Batch::empty()
        .with_records("a", &values(&[1]))
        .with_records("b", &values(&[2]))
        .finished(&["a"]);
    let recycled = batch.recycled.clone();
    harness.emit(batch);

    harness.poll_until_records(2).await;
    assert_eq!(harness.poll_once().unwrap(), InputStatus::NothingAvailable);

    assert_eq!(recycled.load(Ordering::SeqCst), 1);
    assert_eq!(harness.output_log.borrow().released, ["a"]);
    assert_eq!(
        harness.hooks.lock().unwrap().finished,
        [("a".to_owned(), 1)]
    );

    let mut snapshot = harness.reader.snapshot_state(1);
    snapshot.sort_by(|left, right| left.id.cmp(&right.id));
    assert_eq!(snapshot, [Split::new("b", 1)]);
    assert_eq!(recycled.load(Ordering::SeqCst), 1);

    assert_eq!(harness.poll_once().unwrap(), InputStatus::NothingAvailable);
    assert_eq!(recycled.load(Ordering::SeqCst), 1);
    harness.close().await;
}

// SourceReaderBaseTest.testRecordsWithSplitsNotRecycledWhenRecordsLeft, plus
// pollNext's next-fetch shortcut: when the current fetch ends without a record,
// the same call moves to the next queued fetch.
#[tokio::test]
async fn flink_next_fetch_recurses_after_current_fetch_ends() {
    let mut harness = Harness::new(4);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;

    let first = Batch::empty().with_records("a", &values(&[1]));
    let first_recycled = first.recycled.clone();
    harness.emit(first);
    harness.emit(Batch::empty().with_records("a", &values(&[2])));
    harness.wait_for_queued_batches(1).await;

    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    assert_eq!(harness.output_log.borrow().records, [("a".to_owned(), 1)]);
    assert_eq!(first_recycled.load(Ordering::SeqCst), 0);

    // The first poll consumed the only queued fetch in the empty-queue case;
    // wait for the producer's real enqueue before requiring the recursive move.
    harness.wait_for_queued_batches(1).await;
    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    assert_eq!(
        harness.output_log.borrow().records,
        [("a".to_owned(), 1), ("a".to_owned(), 2)]
    );
    assert_eq!(first_recycled.load(Ordering::SeqCst), 1);
    harness.close().await;
}

// SourceReaderBaseTest.testMultipleSplitsWithDifferentFinishingMoments and
// finishedOrAvailableLater: queued records are emitted before End, and End is
// reached only after NoMoreSplits and all fetchers shut down.
#[tokio::test]
async fn flink_no_more_splits_ends_after_queued_data() {
    let mut harness = Harness::new(4);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;

    let batch = Batch::empty()
        .with_records("a", &values(&[1, 2]))
        .finished(&["a"]);
    let recycled = batch.recycled.clone();
    harness.emit(batch);
    harness.reader.notify_no_more_splits();

    harness.poll_until_records(2).await;
    harness.poll_until_end().await;

    assert_eq!(
        harness.output_log.borrow().records,
        [("a".to_owned(), 1), ("a".to_owned(), 2)]
    );
    assert_eq!(recycled.load(Ordering::SeqCst), 1);
    assert_eq!(
        harness.hooks.lock().unwrap().finished,
        [("a".to_owned(), 2)]
    );
    assert_eq!(harness.output_log.borrow().released, ["a"]);
    assert_eq!(harness.reader.get_number_of_currently_assigned_splits(), 0);
    assert!(harness.queue.is_empty());
    harness.close().await;
}

// SourceReaderTestBase.testAddSplitToExistingFetcher: a later addSplits call
// initializes state and appends to the already running single fetcher.
#[tokio::test]
async fn flink_add_split_to_existing_fetcher() {
    let mut harness = Harness::new(4);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;
    harness.emit(Batch::empty().with_records("a", &values(&[1])));
    harness.poll_until_records(1).await;

    harness.add(&["b"]);
    harness.event(Event::Added(vec!["b".into()])).await;
    harness.emit(Batch::empty().with_records("b", &values(&[2])));
    harness.poll_until_records(2).await;

    assert_eq!(
        harness.output_log.borrow().records,
        [("a".to_owned(), 1), ("b".to_owned(), 2)]
    );
    assert_eq!(harness.reader.get_number_of_currently_assigned_splits(), 2);
    harness.close().await;
}

// SourceReaderBaseTest.testMultipleSplitsWithSeparatedFinishedRecord: separate
// finished-only fetches remove each split independently while records already
// delivered are retained.
#[tokio::test]
async fn flink_splits_finish_in_separate_fetches() {
    let mut harness = Harness::new(4);
    harness.add(&["a", "b"]);
    harness
        .event(Event::Added(vec!["a".into(), "b".into()]))
        .await;
    harness.event(Event::Fetch).await;
    harness.emit(
        Batch::empty()
            .with_records("a", &values(&[1]))
            .with_records("b", &values(&[2])),
    );
    harness.emit(Batch::finished_only(&["a"]));
    harness.emit(Batch::finished_only(&["b"]));

    harness.poll_until_records(2).await;
    harness.reader.notify_no_more_splits();
    harness.poll_until_end().await;

    let mut finished = harness.hooks.lock().unwrap().finished.clone();
    finished.sort();
    assert_eq!(finished, [("a".to_owned(), 1), ("b".to_owned(), 1)]);
    let mut released = harness.output_log.borrow().released.clone();
    released.sort();
    assert_eq!(released, ["a", "b"]);
    assert_eq!(harness.reader.get_number_of_currently_assigned_splits(), 0);
    harness.close().await;
}

// L2/upstream currentFetch retention: a malformed next split keeps the current
// fetch owned (and unrecycled) for the caller, as Java does.
#[tokio::test]
async fn flink_move_error_keeps_current_fetch_and_does_not_recycle() {
    let mut harness = Harness::new(4);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;
    let batch = Batch::empty()
        .with_records("a", &values(&[1]))
        .with_records("unknown", &values(&[2]));
    let recycled = batch.recycled.clone();
    harness.emit(batch);
    harness.event(Event::Returned).await;
    bounded(harness.reader.is_available().wait()).await;

    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    let error = harness.poll_once().unwrap_err();
    assert!(
        error.to_string().contains("split that was not registered"),
        "unexpected error: {error}"
    );
    assert_eq!(recycled.load(Ordering::SeqCst), 0);
    assert!(
        harness.reader.is_available().is_ready(),
        "the current fetch must remain owned after a move error"
    );

    let retry = harness.poll_once().unwrap_err();
    assert!(
        retry.to_string().contains("split that was not registered"),
        "unexpected retry error: {retry}"
    );
    assert_eq!(
        harness.output_log.borrow().records,
        [("a".to_owned(), 1)],
        "the malformed split must never be attributed to the previous split"
    );
    assert_eq!(recycled.load(Ordering::SeqCst), 0);
    harness.close().await;
}

// R1 finish error origin: Java's finishCurrentFetch clears currentFetch before
// inspecting finished splits. A missing finished split must not restore or
// recycle the taken fetch.
#[tokio::test]
async fn flink_finish_error_clears_current_fetch_without_recycle() {
    let mut harness = Harness::new(4);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;
    let batch = Batch::empty()
        .with_records("a", &values(&[1]))
        .finished(&["missing"]);
    let recycled = batch.recycled.clone();
    harness.emit(batch);
    harness.event(Event::Returned).await;
    bounded(harness.reader.is_available().wait()).await;

    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    let error = harness.poll_once().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("finished a split that was not registered"),
        "unexpected error: {error}"
    );
    assert_eq!(recycled.load(Ordering::SeqCst), 0);
    assert!(
        !harness.reader.is_available().is_ready(),
        "finishCurrentFetch already cleared currentFetch"
    );

    assert_eq!(harness.poll_once().unwrap(), InputStatus::NothingAvailable);
    assert_eq!(recycled.load(Ordering::SeqCst), 0);
    assert_eq!(
        harness.output_log.borrow().records,
        [("a".to_owned(), 1)],
        "the failed fetch must not be re-emitted"
    );
    harness.close().await;
}

// SourceReaderBaseTest.testExceptionInSplitReader: an exceptional fetcher is
// surfaced by checkErrors, not reaped as an idle reader or reported as End.
#[tokio::test]
async fn flink_fetcher_error_surfaces_instead_of_idle_or_end() {
    let mut harness = Harness::new(1);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;

    harness.fail(io::Error::new(
        io::ErrorKind::InvalidData,
        "native fetch failure",
    ));
    let error = harness.poll_until_error().await;
    assert!(
        error
            .to_string()
            .contains("fetchers have encountered an exception"),
        "unexpected error: {error}"
    );
    assert!(
        harness
            .reader
            .split_fetcher_manager()
            .check_errors()
            .is_err()
    );
    harness.close().await;
}

// SourceReaderTestBase.testAvailableOnEmptyQueue and testPollingFromEmptyQueue:
// availability is false with neither a current fetch nor queued data, true for
// queued data and while a current fetch still has records, and false again
// after the fetch is finished.
#[tokio::test]
async fn flink_availability_tracks_current_fetch_and_queue() {
    let mut harness = Harness::new(2);
    assert!(!harness.reader.is_available().is_ready());

    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;
    harness.emit(Batch::empty().with_records("a", &values(&[1, 2])));

    bounded(harness.reader.is_available().wait()).await;
    assert!(harness.reader.is_available().is_ready());

    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    assert!(harness.reader.is_available().is_ready());
    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    assert!(harness.reader.is_available().is_ready());
    assert_eq!(harness.poll_once().unwrap(), InputStatus::NothingAvailable);
    assert!(!harness.reader.is_available().is_ready());
    harness.close().await;
}

// SourceReaderBaseTest.testPollNextReturnMoreAvailableWhenAllSplitFetcherCloseWithLeftoverElementInQueue.
// The test-only manager mirrors upstream's BlockingShutdownSplitFetcherManager: it
// shuts all fetchers down and makes an element appear in the queue exactly while
// finishedOrAvailableLater inspects it.
struct InjectingManager {
    inner: SingleThreadFetcherManager<TestRecord, Split>,
    producer: Option<Producer<Records<TestRecord>>>,
    inject: Option<Batch>,
}

impl SourceReaderManager<TestRecord, Split> for InjectingManager {
    fn queue(&self) -> &Handover<Records<TestRecord>> {
        SplitFetcherManager::queue(&self.inner)
    }

    fn check_errors(&self) -> Result<(), FetcherErrors> {
        SplitFetcherManager::check_errors(&self.inner)
    }

    fn add_splits(&mut self, splits: Vec<Split>) {
        SingleThreadFetcherManager::add_splits(&mut self.inner, splits);
    }

    fn remove_splits(&mut self, splits: Vec<Split>) {
        SingleThreadFetcherManager::remove_splits(&self.inner, splits);
    }

    fn pause_or_resume_splits(&self, splits_to_pause: &[String], splits_to_resume: &[String]) {
        SplitFetcherManager::pause_or_resume_splits(&self.inner, splits_to_pause, splits_to_resume);
    }

    fn maybe_shutdown_finished_fetchers(&mut self) -> bool {
        let all_shutdown = SplitFetcherManager::maybe_shutdown_finished_fetchers(&mut self.inner);
        if all_shutdown && let Some(batch) = self.inject.take() {
            let mut producer = self.producer.take().expect("the injector owns a producer");
            {
                let mut put = Box::pin(producer.put(Box::new(batch) as Records<TestRecord>));
                let mut context = Context::from_waker(Waker::noop());
                match put.as_mut().poll(&mut context) {
                    Poll::Ready(Ok(())) => {}
                    Poll::Ready(Err(_)) => panic!("the test producer was released"),
                    Poll::Pending => panic!("the test queue had no capacity"),
                }
            }
            self.producer = Some(producer);
        }
        all_shutdown
    }

    fn close(&mut self, timeout: Duration) -> impl Future<Output = ()> + '_ {
        SplitFetcherManager::close(&mut self.inner, timeout)
    }
}

#[tokio::test]
async fn flink_all_fetchers_shutdown_with_leftover_queue_element_reports_more_available() {
    let (mock, mut events) = MockReader::new();
    let factory = mock.clone();
    let inner = SingleThreadFetcherManager::new(
        Handle::current(),
        move || factory.clone(),
        NonZeroUsize::new(2).unwrap(),
        false,
    );
    let producer = inner.queue().producer();
    let manager = InjectingManager {
        inner,
        producer: Some(producer),
        inject: Some(Batch::empty().with_records("leftover", &values(&[9]))),
    };
    let hooks = Arc::new(std::sync::Mutex::new(HookLog::default()));
    let mut output = TestReaderOutput::new();
    let context: Rc<dyn SourceReaderContext> = Rc::new(RecordingReaderContext::new());
    let mut reader: SourceReaderBase<
        TestRecord,
        TestRecord,
        Split,
        TestState,
        TestHooks,
        TestEmitter,
        InjectingManager,
    > = SourceReaderBase::new(
        manager,
        TestEmitter::new(),
        TestHooks {
            log: hooks,
            context: context.clone(),
        },
        context,
        DEADLINE,
    );

    reader.add_splits(splits(&["a"]));
    harness_event(&mut events, Event::Added(vec!["a".into()])).await;
    harness_event(&mut events, Event::Fetch).await;
    mock.emit(Batch::empty().finished(&["a"]));

    // A fence is dropped only after the fetcher has cleared its running task,
    // so this is the actual post-processing/idle barrier rather than a timeout.
    let fetcher = reader
        .split_fetcher_manager()
        .inner
        .running_fetcher()
        .expect("the split fetcher is active");
    let (sent, received) = tokio::sync::oneshot::channel();
    fetcher.enqueue_task(Arc::new(Fence(Some(sent))));
    bounded(received).await.unwrap();

    reader.notify_no_more_splits();
    assert_eq!(
        reader.poll_next(&mut output).unwrap(),
        InputStatus::MoreAvailable,
        "a leftover queue element is not EndOfInput"
    );
    reader.close().await;
}

struct Fence(Option<tokio::sync::oneshot::Sender<()>>);

impl SplitFetcherTask for Fence {
    fn run(&self) -> io::Result<bool> {
        Ok(true)
    }

    fn wake_up(&self) {}
}

impl Drop for Fence {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

async fn harness_event(events: &mut tokio::sync::mpsc::UnboundedReceiver<Event>, expected: Event) {
    bounded(async {
        loop {
            let actual = events.recv().await.expect("native events ended");
            if actual == expected {
                return;
            }
            assert!(
                matches!(actual, Event::Fetch | Event::Returned | Event::Wake),
                "unexpected native event {actual:?} while waiting for {expected:?}"
            );
        }
    })
    .await;
}

// SourceReaderTestBase.testSnapshot: snapshotState converts every currently
// registered split state through toSplitType.
#[tokio::test]
async fn flink_snapshot_converts_all_current_split_states() {
    let mut harness = Harness::new(4);
    harness.add(&["a", "b"]);
    harness
        .event(Event::Added(vec!["a".into(), "b".into()]))
        .await;
    harness.event(Event::Fetch).await;
    harness.emit(
        Batch::empty()
            .with_records("a", &values(&[10, 11]))
            .with_records("b", &values(&[20])),
    );

    harness.poll_until_records(3).await;
    let mut snapshot = harness.reader.snapshot_state(7);
    snapshot.sort_by(|left, right| left.id.cmp(&right.id));
    assert_eq!(snapshot, [Split::new("a", 2), Split::new("b", 1)]);
    assert_eq!(
        harness.hooks.lock().unwrap().to_split_type_calls,
        2,
        "one conversion per current split state"
    );
    harness.close().await;
}

// SourceReaderBase.addSplits: initialize each split state before handing the
// same immutable splits to the manager.
#[tokio::test]
async fn flink_add_splits_initializes_state_and_hands_to_manager() {
    let mut harness = Harness::new(2);
    harness.add_splits(vec![Split::new("a", 7)]);
    assert_eq!(
        harness.hooks.lock().unwrap().initialized,
        [("a".to_owned(), 7)]
    );
    harness.event(Event::Added(vec!["a".into()])).await;
    assert_eq!(harness.reader.snapshot_state(1), [Split::new("a", 7)]);
    assert_eq!(harness.reader.get_number_of_currently_assigned_splits(), 1);
    harness.close().await;
}

// SourceReaderBase.notifyNoMoreSplits and finishedOrAvailableLater: the
// explicit queue notification completes the current availability snapshot and
// an empty, fully shut-down reader reports END_OF_INPUT.
#[tokio::test]
async fn flink_notify_no_more_splits_wakes_availability_and_ends() {
    let mut harness = Harness::new(1);
    let availability = harness.reader.is_available();
    assert!(!availability.is_ready());

    harness.reader.notify_no_more_splits();
    bounded(availability.wait()).await;
    assert!(availability.is_ready());
    assert_eq!(
        harness.poll_waiting().await.unwrap(),
        InputStatus::EndOfInput
    );
    harness.close().await;
}

// SourceReaderBase.pauseOrResumeSplits and the manager's exact-ID lookup.
#[tokio::test]
async fn flink_pause_resume_routes_exact_assigned_splits() {
    let mut harness = Harness::new(2);
    harness.add(&["a", "b"]);
    harness
        .event(Event::Added(vec!["a".into(), "b".into()]))
        .await;
    harness.event(Event::Fetch).await;

    harness
        .reader
        .pause_or_resume_splits(&["a".into(), "unknown".into()], &["b".into()]);
    harness
        .event(Event::Paused(vec!["a".into()], vec!["b".into()]))
        .await;
    harness.close().await;
}

// SourceReaderBase.handleSourceEvents: the default routing reaches the hook,
// which recovers the concrete payload through SourceEvent::as_any.
#[tokio::test]
async fn flink_source_events_are_routed_to_the_hook() {
    let mut harness = Harness::new(1);
    harness
        .reader
        .handle_source_events(&CustomEvent { payload: 73 })
        .expect("the default hook accepts the event");
    assert_eq!(harness.hooks.lock().unwrap().source_event_payloads, [73]);
    harness.close().await;
}

// Java's concrete start/close are overridable; the hooks receive both and the
// default still delegates the actual manager close.
#[tokio::test]
async fn flink_start_and_close_hooks_are_invoked() {
    let mut harness = Harness::new(1);
    harness.reader.start();
    assert_eq!(harness.hooks.lock().unwrap().start_calls, 1);
    harness.close().await;
    assert_eq!(harness.hooks.lock().unwrap().close_calls, 1);
}

// SourceReaderBase stores the supplied SourceReaderContext and exposes it
// unchanged; a start hook reaches the same shared Rc and can request a split.
#[tokio::test]
async fn flink_reader_context_is_shared_with_the_start_hook() {
    let mut harness = Harness::new(1);

    assert!(
        std::ptr::eq(
            harness.reader.context() as *const dyn SourceReaderContext,
            Rc::as_ptr(&harness.context),
        ),
        "the reader exposes the exact context supplied at construction"
    );
    assert_eq!(harness.reader.context().local_host_name(), "test-host");
    assert_eq!(harness.reader.context().index_of_subtask(), 3);
    assert_eq!(harness.reader.context().current_parallelism(), 4);
    assert_eq!(harness.context_log.borrow().split_requests, 0);

    harness.reader.start();
    assert_eq!(harness.hooks.lock().unwrap().start_calls, 1);
    assert_eq!(harness.context_log.borrow().split_requests, 1);

    harness.close().await;
}

// M2: a record output failure reaches poll_next as an error, as Flink wraps a
// DataOutput.emitRecord failure.
#[tokio::test]
async fn flink_record_output_failure_surfaces_from_poll_next() {
    let mut harness = Harness::new(2);
    harness.output.fail_record_on(1);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;
    harness.emit(Batch::empty().with_records("a", &values(&[1])));

    let error = harness.poll_waiting().await.unwrap_err();
    assert!(
        error.to_string().contains("test record output failure"),
        "unexpected error: {error}"
    );
    assert!(harness.output_log.borrow().records.is_empty());
    harness.close().await;
}

// L4: repeated createOutputForSplit calls share the same split-local output
// state, so a stateful watermark generator is not reset.
#[test]
fn flink_reader_output_reuses_split_identity() {
    let mut output = TestReaderOutput::new();
    drop(output.create_output_for_split("a"));
    drop(output.create_output_for_split("a"));
    assert_eq!(output.log.borrow().created, ["a"]);
}

struct EndOfStreamAt(i64);

impl RecordEvaluator<TestRecord> for EndOfStreamAt {
    fn is_end_of_stream(&self, record: &TestRecord) -> bool {
        matches!(record, TestRecord::Value(value) if *value == self.0)
    }
}

// SourceReaderBaseTest.testMultipleSplitsAndFinishedByRecordEvaluator: the EOF
// record is not emitted, later records from that split are suppressed, and the
// split is removed from the manager.
#[tokio::test]
async fn flink_eof_evaluator_removes_split_and_suppresses_marker() {
    let mut harness = Harness::with_eof(4, Rc::new(EndOfStreamAt(7)));
    harness.mock.finish_on_remove.store(true, Ordering::SeqCst);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;
    harness.emit(Batch::empty().with_records("a", &values(&[5, 7, 9])));
    harness.reader.notify_no_more_splits();

    harness.poll_until_end().await;
    harness.event(Event::Removed(vec!["a".into()])).await;

    assert_eq!(harness.output_log.borrow().records, [("a".to_owned(), 5)]);
    assert_eq!(
        harness.output_log.borrow().main_records.len(),
        0,
        "the EOF marker and suppressed records never reach the output"
    );
    assert_eq!(
        harness.mock.removed_splits(),
        [Split::new("a", 1)],
        "the descriptor must reflect the live state at collect time, before the emitter's post-collect update"
    );
    harness.close().await;
}

// H2 error path: the descriptor is still captured at collect time and the
// manager removal is drained even when the emitter returns an error.
#[tokio::test]
async fn flink_eof_removal_survives_emitter_error_with_collect_time_state() {
    let mut harness = Harness::with_eof_and_failing_emitter(4, Rc::new(EndOfStreamAt(7)), 7);
    harness.mock.finish_on_remove.store(true, Ordering::SeqCst);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;
    harness.emit(Batch::empty().with_records("a", &values(&[5, 7])));
    harness.reader.notify_no_more_splits();

    harness.poll_until_records(1).await;
    let error = harness.poll_waiting().await.unwrap_err();
    assert!(
        error.to_string().contains("test emitter failure"),
        "unexpected error: {error}"
    );
    harness.event(Event::Removed(vec!["a".into()])).await;

    assert_eq!(harness.output_log.borrow().records, [("a".to_owned(), 5)]);
    assert_eq!(
        harness.mock.removed_splits(),
        [Split::new("a", 1)],
        "removal must use the state visible during collect, not after the failed emitter"
    );
    harness.close().await;
}

// R4: an EOF on one split must not suppress, remove, or reattribute another
// split's records/state.
#[tokio::test]
async fn flink_eof_on_one_split_leaves_the_other_split_intact() {
    let mut harness = Harness::with_eof(8, Rc::new(EndOfStreamAt(7)));
    harness.mock.finish_on_remove.store(true, Ordering::SeqCst);
    harness.add(&["a", "b"]);
    harness
        .event(Event::Added(vec!["a".into(), "b".into()]))
        .await;
    harness.event(Event::Fetch).await;
    harness.emit(
        Batch::empty()
            .with_records("a", &values(&[5, 7, 9]))
            .with_records("b", &values(&[1, 2])),
    );

    harness.poll_until_records(3).await;
    harness.event(Event::Removed(vec!["a".into()])).await;
    bounded(async {
        loop {
            let status = harness.poll_once().expect("reader poll failed");
            if !harness.hooks.lock().unwrap().finished.is_empty() {
                break;
            }
            assert_eq!(
                status,
                InputStatus::NothingAvailable,
                "unexpected reader status before split a's finish"
            );
            harness.reader.is_available().wait().await;
        }
    })
    .await;

    assert_eq!(
        harness.output_log.borrow().records,
        [
            ("a".to_owned(), 5),
            ("b".to_owned(), 1),
            ("b".to_owned(), 2),
        ]
    );
    assert_eq!(harness.mock.removed_splits(), [Split::new("a", 1)]);
    assert_eq!(
        harness.hooks.lock().unwrap().finished,
        [("a".to_owned(), 3)],
        "finished-split state reflects all records processed before removal"
    );
    assert_eq!(harness.output_log.borrow().released, ["a"]);
    assert_eq!(
        harness.reader.snapshot_state(1),
        [Split::new("b", 2)],
        "split b's state must survive split a's EOF removal"
    );
    assert_eq!(harness.reader.get_number_of_currently_assigned_splits(), 1);
    harness.close().await;
}

// SourceReaderBaseTest.testPerSplitWatermark, without SourceOperator/AddSplitEvent
// machinery: split A's fast watermark cannot pass split B until B advances.
#[tokio::test]
async fn flink_per_split_watermarks_do_not_pass_a_slow_split() {
    let mut harness = Harness::new(8);
    // SourceOperator registers an output for every assigned split up front.
    harness.output.pre_register_split("a");
    harness.output.pre_register_split("b");
    harness.add(&["a", "b"]);
    harness
        .event(Event::Added(vec!["a".into(), "b".into()]))
        .await;
    harness.event(Event::Fetch).await;
    harness.emit(
        Batch::empty()
            .with_records("a", &values(&[100, 200, 300]))
            .with_records("b", &values(&[150, 250, 350])),
    );

    harness.poll_until_records(6).await;

    assert_eq!(harness.output_log.borrow().watermarks, [150, 250, 300]);
    assert_eq!(
        harness.output_log.borrow().records,
        [
            ("a".to_owned(), 100),
            ("a".to_owned(), 200),
            ("a".to_owned(), 300),
            ("b".to_owned(), 150),
            ("b".to_owned(), 250),
            ("b".to_owned(), 350),
        ]
    );
    harness.close().await;
}

// WatermarkOutputMultiplexer idleness/reactivation through the actual reader
// split outputs: when every split is idle the maximum advances; a reactivated
// and refilled split can advance again without retracting the prior watermark.
#[tokio::test]
async fn flink_reader_split_outputs_advance_on_idleness_and_reactivate() {
    let mut harness = Harness::new(8);
    harness.output.pre_register_split("a");
    harness.output.pre_register_split("b");
    harness.add(&["a", "b"]);
    harness
        .event(Event::Added(vec!["a".into(), "b".into()]))
        .await;
    harness.event(Event::Fetch).await;
    harness.emit(
        Batch::empty()
            .with_records("a", &[TestRecord::Value(5), TestRecord::Idle])
            .with_records("b", &[TestRecord::Value(2), TestRecord::Idle]),
    );

    harness.poll_until_records(2).await;
    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    assert_eq!(harness.poll_once().unwrap(), InputStatus::NothingAvailable);
    assert_eq!(harness.output_log.borrow().watermarks, [2, 5]);
    assert_eq!(harness.output_log.borrow().idle, 1);
    let active_before = harness.output_log.borrow().active;

    harness.emit(
        Batch::empty()
            .with_records("a", &[TestRecord::Active, TestRecord::Value(6)])
            .with_records("b", &[TestRecord::Active, TestRecord::Value(7)]),
    );
    harness.poll_until_records(4).await;

    assert_eq!(harness.output_log.borrow().watermarks, [2, 5, 6]);
    assert!(harness.output_log.borrow().active > active_before);
    harness.close().await;
}

fn recording_multiplexer() -> (WatermarkOutputMultiplexer, Rc<RefCell<OutputLog>>) {
    let log = Rc::new(RefCell::new(OutputLog::default()));
    (
        WatermarkOutputMultiplexer::new(Box::new(RecordingWatermarkOutput { log: log.clone() })),
        log,
    )
}

// WatermarkOutputMultiplexerTest.whenAllImmediateOutputsBecomeIdleWatermarkAdvances
// and whenIdleImmediateOutputsBecomeActiveUnderlyingOutputIsMarkedActive.
#[tokio::test]
async fn flink_watermark_multiplexer_advances_on_idleness_and_reactivates() {
    let (multiplexer, log) = recording_multiplexer();
    multiplexer.register_new_output("a");
    multiplexer.register_new_output("b");
    let mut a = multiplexer.get_immediate_output("a");
    let mut b = multiplexer.get_immediate_output("b");

    a.emit_watermark(Watermark::new(5));
    b.emit_watermark(Watermark::new(2));
    assert_eq!(log.borrow().watermarks, [2]);
    assert_eq!(log.borrow().idle, 0);

    a.mark_idle();
    b.mark_idle();
    assert_eq!(log.borrow().watermarks, [2, 5]);
    assert_eq!(log.borrow().idle, 1);

    let active_before = log.borrow().active;
    a.mark_active();
    assert!(log.borrow().active > active_before);
    assert_eq!(log.borrow().watermarks, [2, 5]);
}

// WatermarkOutputMultiplexerTest.whenIdleDeferredOutputResumesUnderlyingOutputIsMarkedActive
// and whenIdleDeferredOutputsEmitAndIdleWatermarkAdvances: deferred outputs only
// combine onPeriodicEmit, and resuming active only marks activity.
#[tokio::test]
async fn flink_deferred_watermark_multiplexer_combines_on_periodic_emit() {
    let (multiplexer, log) = recording_multiplexer();
    multiplexer.register_new_output("a");
    multiplexer.register_new_output("b");
    let mut a = multiplexer.get_deferred_output("a");
    let mut b = multiplexer.get_deferred_output("b");

    a.emit_watermark(Watermark::new(5));
    a.mark_idle();
    b.emit_watermark(Watermark::new(2));
    b.mark_idle();
    assert!(log.borrow().watermarks.is_empty());
    assert_eq!(log.borrow().idle, 0);

    multiplexer.on_periodic_emit();
    assert_eq!(log.borrow().watermarks, [5]);
    assert_eq!(log.borrow().idle, 1);

    let active_before = log.borrow().active;
    a.emit_watermark(Watermark::new(3));
    a.mark_active();
    multiplexer.on_periodic_emit();
    assert_eq!(log.borrow().watermarks, [5]);
    assert!(log.borrow().active > active_before);
}

// WatermarkOutputMultiplexerTest.testRemoveUnblocksWatermarks.
#[tokio::test]
async fn flink_removing_a_low_split_unblocks_the_watermark() {
    let (multiplexer, log) = recording_multiplexer();
    multiplexer.register_new_output("lower");
    multiplexer.register_new_output("higher");
    let mut lower = multiplexer.get_immediate_output("lower");
    let mut higher = multiplexer.get_immediate_output("higher");

    lower.emit_watermark(Watermark::new(156_765));
    assert!(multiplexer.unregister_output("lower"));
    higher.emit_watermark(Watermark::new(156_775));

    assert_eq!(log.borrow().watermarks, [156_775]);
    assert!(!multiplexer.unregister_output("lower"));
}

// WatermarkOutputMultiplexerTest.whenThereAreNoOutputsNothingIsReported and
// whenRegisteredOutputReportsNothingNothingIsReported.
#[tokio::test]
async fn flink_watermark_multiplexer_reports_nothing_without_reporting_outputs() {
    let (multiplexer, log) = recording_multiplexer();
    multiplexer.on_periodic_emit();
    assert!(log.borrow().watermarks.is_empty());
    assert_eq!(log.borrow().idle, 0);
    assert_eq!(log.borrow().active, 0);

    multiplexer.register_new_output("silent");
    multiplexer.on_periodic_emit();
    assert!(log.borrow().watermarks.is_empty());
    assert_eq!(log.borrow().idle, 0);
    assert_eq!(log.borrow().active, 0);
}

// WatermarkOutputMultiplexerTest.testRemoveOfHighestDoesNotRetractWatermark.
#[tokio::test]
async fn flink_removing_highest_does_not_retract_the_watermark() {
    let (multiplexer, log) = recording_multiplexer();
    multiplexer.register_new_output("higher");
    let mut higher = multiplexer.get_immediate_output("higher");
    higher.emit_watermark(Watermark::new(2));
    assert_eq!(log.borrow().watermarks, [2]);
    assert!(multiplexer.unregister_output("higher"));

    multiplexer.register_new_output("lower");
    let mut lower = multiplexer.get_immediate_output("lower");
    lower.emit_watermark(Watermark::new(1));
    assert_eq!(log.borrow().watermarks, [2]);
}

// WatermarkOutputMultiplexerTest.testRemoveOfLowestDoesNotImmediatelyAdvanceWatermark.
#[tokio::test]
async fn flink_removing_lowest_does_not_immediately_advance() {
    let (multiplexer, log) = recording_multiplexer();
    multiplexer.register_new_output("lower");
    multiplexer.register_new_output("higher");
    let mut lower = multiplexer.get_immediate_output("lower");
    let mut higher = multiplexer.get_immediate_output("higher");
    lower.emit_watermark(Watermark::new(1));
    higher.emit_watermark(Watermark::new(2));
    assert_eq!(log.borrow().watermarks, [1]);

    assert!(multiplexer.unregister_output("lower"));
    assert_eq!(log.borrow().watermarks, [1], "unregister must not advance");
    multiplexer.on_periodic_emit();
    assert_eq!(log.borrow().watermarks, [1, 2]);
}

// WatermarkOutputMultiplexerTest.immediateUpdatesTakeDeferredUpdatesIntoAccount,
// immediateUpdateOnSameOutputAsDeferredUpdateDoesNotRegress and
// lowerImmediateUpdateOnSameOutputDoesNotEmitCombinedUpdate.
#[tokio::test]
async fn flink_immediate_updates_account_for_deferred_state() {
    let (multiplexer, log) = recording_multiplexer();
    multiplexer.register_new_output("combined");
    let mut immediate = multiplexer.get_immediate_output("combined");
    let mut deferred = multiplexer.get_deferred_output("combined");

    deferred.emit_watermark(Watermark::new(5));
    assert!(log.borrow().watermarks.is_empty());
    immediate.emit_watermark(Watermark::new(2));
    assert!(log.borrow().watermarks.is_empty());

    multiplexer.on_periodic_emit();
    assert_eq!(log.borrow().watermarks, [5]);
    immediate.emit_watermark(Watermark::new(3));
    assert_eq!(log.borrow().watermarks, [5]);
    multiplexer.on_periodic_emit();
    assert_eq!(log.borrow().watermarks, [5]);
}

#[test]
#[should_panic(expected = "already contains an output")]
fn flink_duplicate_watermark_output_registration_panics() {
    let (multiplexer, _log) = recording_multiplexer();
    multiplexer.register_new_output("duplicate");
    multiplexer.register_new_output("duplicate");
}

#[test]
#[should_panic(expected = "no output registered")]
fn flink_missing_watermark_output_panics() {
    let (multiplexer, _log) = recording_multiplexer();
    let _ = multiplexer.get_immediate_output("missing");
}

#[derive(Default)]
struct OutputSequence {
    events: Vec<&'static str>,
    records: Vec<(i64, i64)>,
    watermarks: Vec<i64>,
}

struct SequenceRecordOutput {
    sequence: Rc<RefCell<OutputSequence>>,
}

impl RecordOutput<i64> for SequenceRecordOutput {
    fn emit_record(&mut self, record: &i64, timestamp: i64) -> io::Result<()> {
        let mut sequence = self.sequence.borrow_mut();
        sequence.events.push("record");
        sequence.records.push((*record, timestamp));
        Ok(())
    }
}

struct SequenceWatermarkOutput {
    sequence: Rc<RefCell<OutputSequence>>,
}

impl WatermarkOutput for SequenceWatermarkOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        let mut sequence = self.sequence.borrow_mut();
        sequence.events.push("watermark");
        sequence.watermarks.push(watermark.timestamp());
    }

    fn mark_idle(&mut self) {}

    fn mark_active(&mut self) {}
}

struct EmitEventTimestamp;

impl WatermarkGenerator<i64> for EmitEventTimestamp {
    fn on_event(&mut self, _event: &i64, event_timestamp: i64, output: &mut dyn WatermarkOutput) {
        output.emit_watermark(Watermark::new(event_timestamp));
    }

    fn on_periodic_emit(&mut self, _output: &mut dyn WatermarkOutput) {}
}

struct NoWatermarks;

impl WatermarkGenerator<i64> for NoWatermarks {
    fn on_event(&mut self, _event: &i64, _event_timestamp: i64, _output: &mut dyn WatermarkOutput) {
    }

    fn on_periodic_emit(&mut self, _output: &mut dyn WatermarkOutput) {}
}

fn sequence_output(
    sequence: Rc<RefCell<OutputSequence>>,
    generator: Box<dyn WatermarkGenerator<i64>>,
) -> SourceOutputWithWatermarks<i64> {
    SourceOutputWithWatermarks::with_separate_outputs(
        Box::new(SequenceRecordOutput {
            sequence: sequence.clone(),
        }),
        Box::new(SequenceWatermarkOutput {
            sequence: sequence.clone(),
        }),
        Box::new(SequenceWatermarkOutput { sequence }),
        Box::new(RecordTimestampAssigner),
        generator,
    )
}

// SourceOutputWithWatermarksTest.testNoTimestampValue and eventsAreBeforeWatermarks.
#[tokio::test]
async fn flink_source_output_uses_no_timestamp_and_emits_event_before_watermark() {
    let no_timestamp_sequence = Rc::new(RefCell::new(OutputSequence::default()));
    let mut no_timestamp_output =
        sequence_output(no_timestamp_sequence.clone(), Box::new(NoWatermarks));
    no_timestamp_output.collect(17).unwrap();
    assert_eq!(no_timestamp_sequence.borrow().records, [(17, NO_TIMESTAMP)]);

    let ordered_sequence = Rc::new(RefCell::new(OutputSequence::default()));
    let mut ordered_output =
        sequence_output(ordered_sequence.clone(), Box::new(EmitEventTimestamp));
    ordered_output.collect_with_timestamp(42, 12345).unwrap();
    assert_eq!(ordered_sequence.borrow().events, ["record", "watermark"]);
    assert_eq!(ordered_sequence.borrow().records, [(42, 12345)]);
    assert_eq!(ordered_sequence.borrow().watermarks, [12345]);
}

struct FirstPoll<F> {
    inner: F,
    entered: Option<tokio::sync::oneshot::Sender<()>>,
}

impl<F: Future<Output = ()> + Unpin> Future for FirstPoll<F> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.as_mut().get_mut();
        if let Some(entered) = this.entered.take() {
            let _ = entered.send(());
        }
        Pin::new(&mut this.inner).poll(cx)
    }
}

// GatedRateLimiterTest.testCheckpointCompleteBeforeFirstAcquire and the
// CompletableFuture wake contract: a permit awaited by a real Tokio task must
// register that task's waker; notify_checkpoint_complete must wake it. Without
// the wake registration the join below never completes.
#[tokio::test]
async fn flink_gated_rate_limiter_wakes_a_real_awaiting_task_on_checkpoint() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let mut limiter = GatedRateLimiter::new(1);
            assert!(
                RateLimiter::<Split>::acquire(&mut limiter, 1)
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );

            let blocked = RateLimiter::<Split>::acquire(&mut limiter, 1);
            let (entered, first_poll) = tokio::sync::oneshot::channel();
            let task = tokio::task::spawn_local(FirstPoll {
                inner: blocked,
                entered: Some(entered),
            });
            bounded(first_poll)
                .await
                .expect("the task entered its first poll");

            RateLimiter::<Split>::notify_checkpoint_complete(&mut limiter, 1);
            bounded(task).await.expect("the woken task completed");
        })
        .await;
}

// GatedRateLimiterTest.testCapacityNotExceededWhenAcquiringMultipleEvents,
// testRequestLargerThanCapacityIsReleasedByNextCycle and
// testCheckpointCompleteBeforeFirstAcquire.
#[tokio::test]
async fn flink_gated_rate_limiter_matches_upstream_capacity_edges() {
    fn ready(mut future: Pin<Box<dyn Future<Output = ()>>>) -> bool {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    }

    let mut limiter = GatedRateLimiter::new(3);
    assert!(ready(RateLimiter::<Split>::acquire(&mut limiter, 2)));
    assert!(ready(RateLimiter::<Split>::acquire(&mut limiter, 1)));
    let mut exhausted = RateLimiter::<Split>::acquire(&mut limiter, 1);
    assert!(
        exhausted
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    RateLimiter::<Split>::notify_checkpoint_complete(&mut limiter, 1);
    assert!(
        exhausted
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );

    let mut limiter = GatedRateLimiter::new(2);
    let mut oversized = RateLimiter::<Split>::acquire(&mut limiter, 3);
    assert!(
        oversized
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    RateLimiter::<Split>::notify_checkpoint_complete(&mut limiter, 1);
    assert!(
        oversized
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    let mut after_oversized = RateLimiter::<Split>::acquire(&mut limiter, 1);
    assert!(
        after_oversized
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );

    let mut limiter = GatedRateLimiter::new(2);
    RateLimiter::<Split>::notify_checkpoint_complete(&mut limiter, 1);
    assert!(ready(RateLimiter::<Split>::acquire(&mut limiter, 2)));
}

#[test]
#[should_panic(expected = "positive")]
fn flink_gated_rate_limiter_rejects_zero_events() {
    let mut limiter = GatedRateLimiter::new(1);
    drop(RateLimiter::<Split>::acquire(&mut limiter, 0));
}

#[test]
#[should_panic(expected = "positive")]
fn flink_gated_rate_limiter_rejects_zero_capacity() {
    let _ = GatedRateLimiter::new(0);
}

// SourceReaderBaseTest.testLimitingRatePerCheckpointInSplitReader's gating
// semantics without the wall-clock polling loop: a pending permit completes
// only when the checkpoint-completion notification resets the cycle.
#[tokio::test]
async fn flink_gated_rate_limiter_completes_only_on_checkpoint() {
    fn poll_ready(mut future: Pin<Box<dyn Future<Output = ()>>>) -> bool {
        let mut context = Context::from_waker(Waker::noop());
        future.as_mut().poll(&mut context).is_ready()
    }

    let mut limiter = GatedRateLimiter::new(2);
    assert!(poll_ready(RateLimiter::<Split>::acquire(&mut limiter, 1)));
    assert!(poll_ready(RateLimiter::<Split>::acquire(&mut limiter, 1)));
    let mut blocked = RateLimiter::<Split>::acquire(&mut limiter, 1);
    let mut context = Context::from_waker(Waker::noop());
    assert!(blocked.as_mut().poll(&mut context).is_pending());

    RateLimiter::<Split>::notify_checkpoint_complete(&mut limiter, 1);
    let mut context = Context::from_waker(Waker::noop());
    assert!(blocked.as_mut().poll(&mut context).is_ready());
    assert!(poll_ready(RateLimiter::<Split>::acquire(&mut limiter, 1)));

    let mut no_op = NoOpRateLimiter;
    assert!(poll_ready(RateLimiter::<Split>::acquire(&mut no_op, 1)));
}

// SourceReaderBaseTest.testLimitingRateInSplitReader and
// testLimitingRatePerCheckpointInSplitReader, translated to a controllable
// readiness future instead of Guava/wall-clock timing: no record is emitted
// while the previously acquired permit is pending.
#[tokio::test]
async fn flink_rate_limiter_gates_records_until_permit() {
    let limiter = ControlledRateLimiter::new();
    let strategy = ControlledRateLimiterStrategy {
        limiter: limiter.clone(),
    };
    let mut harness = Harness::with_rate_limiter(4, Box::new(strategy), 1);
    harness.add(&["a"]);
    harness.event(Event::Added(vec!["a".into()])).await;
    harness.event(Event::Fetch).await;
    harness.emit(Batch::empty().with_records("a", &values(&[1, 2, 3])));

    harness.poll_until_records(1).await;
    assert_eq!(harness.output_log.borrow().records, [("a".to_owned(), 1)]);
    assert_eq!(limiter.acquire_calls(), [1]);

    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    assert_eq!(harness.output_log.borrow().records, [("a".to_owned(), 1)]);
    assert_eq!(limiter.acquire_calls(), [1]);

    limiter.grant();
    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    assert_eq!(
        harness.output_log.borrow().records,
        [("a".to_owned(), 1), ("a".to_owned(), 2)]
    );
    assert_eq!(limiter.acquire_calls(), [1, 1]);

    limiter.grant();
    assert_eq!(harness.poll_once().unwrap(), InputStatus::MoreAvailable);
    assert_eq!(
        harness.output_log.borrow().records,
        [
            ("a".to_owned(), 1),
            ("a".to_owned(), 2),
            ("a".to_owned(), 3),
        ]
    );
    assert_eq!(limiter.acquire_calls(), [1, 1, 1]);

    harness.reader.notify_checkpoint_complete(9);
    assert_eq!(limiter.checkpoint_complete_calls(), 1);
    assert_eq!(
        limiter.notify_added(),
        ["a"],
        "notifyAddingSplit is sent when moving to the split"
    );
    harness.close().await;
}
