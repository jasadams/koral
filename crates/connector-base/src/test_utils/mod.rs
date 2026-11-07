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
// Modified for Koral: shared test support, translated from Flink's
// MockSourceReader, MockSplitReader, TestingSplitReader,
// TestingRecordsWithSplitIds and TestingReaderOutput.

use crate::handover::Handover;
use crate::source::*;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::mpsc as async_mpsc;
use tokio::time::timeout;

pub const DEADLINE: Duration = Duration::from_secs(10);

pub async fn bounded<F: Future>(future: F) -> F::Output {
    timeout(DEADLINE, future)
        .await
        .expect("bounded reader collaboration timed out")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Split {
    pub id: String,
    pub position: usize,
}

impl Split {
    pub fn new(id: &str, position: usize) -> Self {
        Self {
            id: id.to_owned(),
            position,
        }
    }
}

impl SourceSplit for Split {
    fn split_id(&self) -> &str {
        &self.id
    }
}

pub fn splits(ids: &[&str]) -> Vec<Split> {
    ids.iter().map(|id| Split::new(id, 0)).collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TestState {
    pub position: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TestRecord {
    Value(i64),
    Idle,
    Active,
}

pub fn values(records: &[i64]) -> Vec<TestRecord> {
    records.iter().copied().map(TestRecord::Value).collect()
}

pub struct TestEmitter {
    /// Return an error after successfully collecting this value (test-only).
    pub fail_after_value: Option<i64>,
}

impl Default for TestEmitter {
    fn default() -> Self {
        Self::new()
    }
}

impl TestEmitter {
    pub fn new() -> Self {
        Self {
            fail_after_value: None,
        }
    }
}

impl RecordEmitter<TestRecord, TestRecord, TestState> for TestEmitter {
    fn emit_record(
        &mut self,
        element: TestRecord,
        output: &mut dyn SourceOutput<TestRecord>,
        split_state: SplitStateHandle<TestState>,
    ) -> io::Result<()> {
        match element {
            TestRecord::Value(value) => {
                output.collect(TestRecord::Value(value))?;
                split_state.borrow_mut().position += 1;
                if self.fail_after_value == Some(value) {
                    return Err(io::Error::other("test emitter failure"));
                }
            }
            TestRecord::Idle => output.mark_idle(),
            TestRecord::Active => output.mark_active(),
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct HookLog {
    pub initialized: Vec<(String, usize)>,
    pub finished: Vec<(String, usize)>,
    pub to_split_type_calls: usize,
    pub source_event_payloads: Vec<i64>,
    pub start_calls: usize,
    pub close_calls: usize,
}

pub struct TestHooks {
    pub log: Arc<Mutex<HookLog>>,
    /// The same `Rc` context supplied to the reader, so `start` can exercise
    /// upstream's split-request call through the shared ownership boundary.
    pub context: Rc<dyn SourceReaderContext>,
}

impl SourceReaderHooks<Split, TestState> for TestHooks {
    fn on_split_finished(
        &mut self,
        finished_split_ids: HashMap<String, SplitStateHandle<TestState>>,
    ) {
        let mut finished: Vec<_> = finished_split_ids
            .into_iter()
            .map(|(id, state)| (id, state.borrow().position))
            .collect();
        finished.sort();
        self.log.lock().unwrap().finished.extend(finished);
    }

    fn initialized_state(&mut self, split: &Split) -> TestState {
        self.log
            .lock()
            .unwrap()
            .initialized
            .push((split.id.clone(), split.position));
        TestState {
            position: split.position,
        }
    }

    fn to_split_type(&mut self, split_id: &str, split_state: &mut TestState) -> Split {
        self.log.lock().unwrap().to_split_type_calls += 1;
        Split::new(split_id, split_state.position)
    }

    fn handle_source_event(&mut self, source_event: &dyn SourceEvent) -> io::Result<()> {
        let payload = source_event
            .as_any()
            .downcast_ref::<CustomEvent>()
            .map(|event| event.payload)
            .ok_or_else(|| io::Error::other("unexpected source event type"))?;
        self.log.lock().unwrap().source_event_payloads.push(payload);
        Ok(())
    }

    fn start(&mut self) {
        self.log.lock().unwrap().start_calls += 1;
        self.context.send_split_request();
    }

    fn close(&mut self) {
        self.log.lock().unwrap().close_calls += 1;
    }
}

pub struct CustomEvent {
    pub payload: i64,
}

/// Observations of a [`RecordingReaderContext`].
#[derive(Default)]
pub struct ReaderContextLog {
    pub split_requests: usize,
    pub source_events: Vec<i64>,
}

/// Deterministic translator of Flink's `TestingReaderContext`.
pub struct RecordingReaderContext {
    pub log: Rc<RefCell<ReaderContextLog>>,
    pub host_name: String,
    pub subtask_index: usize,
    pub parallelism: usize,
}

impl RecordingReaderContext {
    pub fn new() -> Self {
        Self {
            log: Rc::new(RefCell::new(ReaderContextLog::default())),
            host_name: "test-host".to_owned(),
            subtask_index: 3,
            parallelism: 4,
        }
    }
}

impl Default for RecordingReaderContext {
    fn default() -> Self {
        Self::new()
    }
}

impl SourceReaderContext for RecordingReaderContext {
    fn local_host_name(&self) -> &str {
        &self.host_name
    }

    fn index_of_subtask(&self) -> usize {
        self.subtask_index
    }

    fn send_split_request(&self) {
        self.log.borrow_mut().split_requests += 1;
    }

    fn send_source_event_to_coordinator(&self, event: Box<dyn SourceEvent>) {
        let payload = event
            .as_ref()
            .as_any()
            .downcast_ref::<CustomEvent>()
            .map(|event| event.payload)
            .expect("test reader context only receives CustomEvent");
        self.log.borrow_mut().source_events.push(payload);
    }

    fn configuration(&self) -> koral_connector_api::config::Configuration {
        koral_connector_api::config::Configuration::new()
    }

    fn current_parallelism(&self) -> usize {
        self.parallelism
    }
}

#[derive(Default)]
pub struct OutputLog {
    pub records: Vec<(String, i64)>,
    pub main_records: Vec<TestRecord>,
    pub watermarks: Vec<i64>,
    pub idle: usize,
    pub active: usize,
    pub main_watermarks: Vec<i64>,
    pub main_idle: usize,
    pub main_active: usize,
    pub created: Vec<String>,
    pub released: Vec<String>,
}

pub struct RecordingWatermarkOutput {
    pub log: Rc<RefCell<OutputLog>>,
}

impl WatermarkOutput for RecordingWatermarkOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.log.borrow_mut().watermarks.push(watermark.timestamp());
    }

    fn mark_idle(&mut self) {
        self.log.borrow_mut().idle += 1;
    }

    fn mark_active(&mut self) {
        self.log.borrow_mut().active += 1;
    }
}

/// The record side of a reader test output.
///
/// Production uses `koral_runtime::source::output::DataOutput`; this crate
/// must not depend on the runtime, so the test double keeps its own seam. The
/// local seam is deliberately narrower: it takes the record and timestamp
/// directly instead of a `StreamRecord`, because the reader tests do not build
/// runtime carriers.
pub trait TestRecordOutput {
    fn emit_record(&mut self, record: &TestRecord, timestamp: i64) -> io::Result<()>;
}

pub struct SplitRecordOutput {
    split_id: String,
    log: Rc<RefCell<OutputLog>>,
    fail_on: Rc<Cell<Option<i64>>>,
}

impl TestRecordOutput for SplitRecordOutput {
    fn emit_record(&mut self, record: &TestRecord, _timestamp: i64) -> io::Result<()> {
        if let TestRecord::Value(value) = record {
            if self.fail_on.get() == Some(*value) {
                return Err(io::Error::other("test record output failure"));
            }
            self.log
                .borrow_mut()
                .records
                .push((self.split_id.clone(), *value));
        }
        Ok(())
    }
}

pub struct RecordTimestampAssigner;

impl<T> TimestampAssigner<T> for RecordTimestampAssigner {
    fn extract_timestamp(&mut self, _element: &T, record_timestamp: i64) -> i64 {
        record_timestamp
    }
}

pub struct OnEventWatermarkGenerator;

impl WatermarkGenerator<TestRecord> for OnEventWatermarkGenerator {
    fn on_event(
        &mut self,
        event: &TestRecord,
        _event_timestamp: i64,
        output: &mut dyn WatermarkOutput,
    ) {
        if let TestRecord::Value(value) = event {
            output.emit_watermark(Watermark::new(*value));
        }
    }

    fn on_periodic_emit(&mut self, _output: &mut dyn WatermarkOutput) {}
}

pub struct TestReaderOutput {
    pub log: Rc<RefCell<OutputLog>>,
    multiplexer: WatermarkOutputMultiplexer,
    registered: RefCell<HashSet<String>>,
    outputs: RefCell<HashMap<String, Rc<RefCell<WatermarkedSplitOutput>>>>,
    fail_record_on: Rc<Cell<Option<i64>>>,
}

/// Reader-side watermarked output for tests.
///
/// The production type is `koral_runtime::source::output::SourceOutputWithWatermarks`;
/// `koral-connector-base` must not depend on the runtime crate, so the reader
/// tests use this recording double of the same output contract. The production
/// type is covered by `crates/runtime/tests/source_output.rs`.
pub struct WatermarkedSplitOutput {
    records_output: Box<dyn TestRecordOutput>,
    timestamp_assigner: Box<dyn TimestampAssigner<TestRecord>>,
    watermark_generator: Box<dyn WatermarkGenerator<TestRecord>>,
    on_event_watermark_output: Box<dyn WatermarkOutput>,
    periodic_watermark_output: Box<dyn WatermarkOutput>,
}

impl WatermarkedSplitOutput {
    pub fn new(
        records_output: Box<dyn TestRecordOutput>,
        on_event_watermark_output: Box<dyn WatermarkOutput>,
        periodic_watermark_output: Box<dyn WatermarkOutput>,
        timestamp_assigner: Box<dyn TimestampAssigner<TestRecord>>,
        watermark_generator: Box<dyn WatermarkGenerator<TestRecord>>,
    ) -> Self {
        Self {
            records_output,
            timestamp_assigner,
            watermark_generator,
            on_event_watermark_output,
            periodic_watermark_output,
        }
    }

    pub fn emit_periodic_watermark(&mut self) {
        self.watermark_generator
            .on_periodic_emit(self.periodic_watermark_output.as_mut());
    }
}

impl SourceOutput<TestRecord> for WatermarkedSplitOutput {
    fn collect(&mut self, record: TestRecord) -> io::Result<()> {
        self.collect_with_timestamp(record, NO_TIMESTAMP)
    }

    fn collect_with_timestamp(&mut self, record: TestRecord, timestamp: i64) -> io::Result<()> {
        let assigned = self
            .timestamp_assigner
            .extract_timestamp(&record, timestamp);
        self.records_output.emit_record(&record, assigned)?;
        self.watermark_generator.on_event(
            &record,
            assigned,
            self.on_event_watermark_output.as_mut(),
        );
        Ok(())
    }
}

impl WatermarkOutput for WatermarkedSplitOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.on_event_watermark_output.emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.on_event_watermark_output.mark_idle();
    }

    fn mark_active(&mut self) {
        self.on_event_watermark_output.mark_active();
    }
}

impl Default for TestReaderOutput {
    fn default() -> Self {
        Self::new()
    }
}

impl TestReaderOutput {
    pub fn new() -> Self {
        let log = Rc::new(RefCell::new(OutputLog::default()));
        let multiplexer = WatermarkOutputMultiplexer::new(Box::new(RecordingWatermarkOutput {
            log: log.clone(),
        }));
        Self {
            log,
            multiplexer,
            registered: RefCell::new(HashSet::new()),
            outputs: RefCell::new(HashMap::new()),
            fail_record_on: Rc::new(Cell::new(None)),
        }
    }

    pub fn fail_record_on(&self, value: i64) {
        self.fail_record_on.set(Some(value));
    }

    /// Preserve Flink's SourceOperator behaviour of registering an output for
    /// every assigned split, even before that split's first record.
    pub fn pre_register_split(&self, split_id: &str) {
        if self.registered.borrow_mut().insert(split_id.to_owned()) {
            self.multiplexer.register_new_output(split_id);
        }
    }
}

impl SourceOutput<TestRecord> for TestReaderOutput {
    fn collect(&mut self, record: TestRecord) -> io::Result<()> {
        self.log.borrow_mut().main_records.push(record);
        Ok(())
    }

    fn collect_with_timestamp(&mut self, record: TestRecord, _timestamp: i64) -> io::Result<()> {
        self.collect(record)
    }
}

impl WatermarkOutput for TestReaderOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.log
            .borrow_mut()
            .main_watermarks
            .push(watermark.timestamp());
    }

    fn mark_idle(&mut self) {
        self.log.borrow_mut().main_idle += 1;
    }

    fn mark_active(&mut self) {
        self.log.borrow_mut().main_active += 1;
    }
}

/// An owned handle to the single split-local output instance, preserving the
/// Java identity requirement (and therefore a stateful generator's state).
struct SharedSplitOutput {
    inner: Rc<RefCell<WatermarkedSplitOutput>>,
}

impl SourceOutput<TestRecord> for SharedSplitOutput {
    fn collect(&mut self, record: TestRecord) -> io::Result<()> {
        self.inner.borrow_mut().collect(record)
    }

    fn collect_with_timestamp(&mut self, record: TestRecord, timestamp: i64) -> io::Result<()> {
        self.inner
            .borrow_mut()
            .collect_with_timestamp(record, timestamp)
    }
}

impl WatermarkOutput for SharedSplitOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.inner.borrow_mut().emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.inner.borrow_mut().mark_idle();
    }

    fn mark_active(&mut self) {
        self.inner.borrow_mut().mark_active();
    }
}

impl ReaderOutput<TestRecord> for TestReaderOutput {
    fn create_output_for_split(&mut self, split_id: &str) -> Box<dyn SourceOutput<TestRecord>> {
        self.pre_register_split(split_id);
        let existing = self.outputs.borrow().get(split_id).cloned();
        let shared = if let Some(existing) = existing {
            existing
        } else {
            let output = WatermarkedSplitOutput::new(
                Box::new(SplitRecordOutput {
                    split_id: split_id.to_owned(),
                    log: self.log.clone(),
                    fail_on: self.fail_record_on.clone(),
                }),
                self.multiplexer.get_immediate_output(split_id),
                self.multiplexer.get_deferred_output(split_id),
                Box::new(RecordTimestampAssigner),
                Box::new(OnEventWatermarkGenerator),
            );
            let shared = Rc::new(RefCell::new(output));
            self.outputs
                .borrow_mut()
                .insert(split_id.to_owned(), shared.clone());
            self.log.borrow_mut().created.push(split_id.to_owned());
            shared
        };
        Box::new(SharedSplitOutput { inner: shared })
    }

    fn release_output_for_split(&mut self, split_id: &str) {
        self.log.borrow_mut().released.push(split_id.to_owned());
        self.multiplexer.unregister_output(split_id);
        self.registered.borrow_mut().remove(split_id);
        self.outputs.borrow_mut().remove(split_id);
    }
}

pub struct Batch {
    splits: VecDeque<(String, VecDeque<TestRecord>)>,
    current: Option<(String, VecDeque<TestRecord>)>,
    finished: HashSet<String>,
    pub recycled: Arc<AtomicUsize>,
}

impl Batch {
    pub fn empty() -> Self {
        Self {
            splits: VecDeque::new(),
            current: None,
            finished: HashSet::new(),
            recycled: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn with_records(mut self, split_id: &str, records: &[TestRecord]) -> Self {
        self.splits
            .push_back((split_id.to_owned(), records.iter().cloned().collect()));
        self
    }

    pub fn finished(mut self, split_ids: &[&str]) -> Self {
        self.finished
            .extend(split_ids.iter().map(|id| (*id).to_owned()));
        self
    }

    pub fn finished_only(split_ids: &[&str]) -> Self {
        Self::empty().finished(split_ids)
    }
}

impl RecordsWithSplitIds<TestRecord> for Batch {
    fn next_split(&mut self) -> Option<&str> {
        self.current = self.splits.pop_front();
        self.current.as_ref().map(|(id, _)| id.as_str())
    }

    fn next_record_from_split(&mut self) -> Option<TestRecord> {
        self.current.as_mut()?.1.pop_front()
    }

    fn finished_splits(&self) -> &HashSet<String> {
        &self.finished
    }

    fn recycle(&mut self) {
        self.recycled.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Fetch,
    Returned,
    Wake,
    Added(Vec<String>),
    Removed(Vec<String>),
    Paused(Vec<String>, Vec<String>),
    Close,
}

struct ReaderState {
    batches: VecDeque<io::Result<Batch>>,
    closed: bool,
}

pub struct MockReader {
    state: Mutex<ReaderState>,
    changed: Condvar,
    events: async_mpsc::UnboundedSender<Event>,
    pub finish_on_remove: AtomicBool,
    pub closed: AtomicBool,
    removed: Mutex<Vec<Split>>,
}

impl MockReader {
    pub fn new() -> (Arc<Self>, async_mpsc::UnboundedReceiver<Event>) {
        let (events, receiver) = async_mpsc::unbounded_channel();
        (
            Arc::new(Self {
                state: Mutex::new(ReaderState {
                    batches: VecDeque::new(),
                    closed: false,
                }),
                changed: Condvar::new(),
                events,
                finish_on_remove: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                removed: Mutex::new(Vec::new()),
            }),
            receiver,
        )
    }

    pub fn emit(&self, batch: Batch) {
        let mut state = self.state.lock().unwrap();
        state.batches.push_back(Ok(batch));
        self.changed.notify_all();
    }

    pub fn fail(&self, error: io::Error) {
        let mut state = self.state.lock().unwrap();
        state.batches.push_back(Err(error));
        self.changed.notify_all();
    }

    pub fn stop(&self) {
        self.closed.store(true, Ordering::SeqCst);
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        self.changed.notify_all();
    }

    pub fn removed_splits(&self) -> Vec<Split> {
        self.removed.lock().unwrap().clone()
    }
}

impl SplitReader<TestRecord, Split> for MockReader {
    fn fetch(&self) -> io::Result<Records<TestRecord>> {
        let _ = self.events.send(Event::Fetch);
        let mut state = self.state.lock().unwrap();
        loop {
            if let Some(result) = state.batches.pop_front() {
                let _ = self.events.send(Event::Returned);
                return result.map(|batch| Box::new(batch) as Records<TestRecord>);
            }
            if state.closed {
                return Ok(Box::new(Batch::empty()));
            }
            state = self.changed.wait(state).unwrap();
        }
    }

    fn handle_splits_changes(&self, changes: SplitsChange<'_, Split>) -> io::Result<()> {
        let ids: Vec<String> = changes.splits().iter().map(|s| s.id.clone()).collect();
        match changes {
            SplitsChange::Addition(_) => {
                let _ = self.events.send(Event::Added(ids));
            }
            SplitsChange::Removal(splits) => {
                self.removed
                    .lock()
                    .unwrap()
                    .extend(splits.iter().map(|split| (**split).clone()));
                if self.finish_on_remove.load(Ordering::SeqCst) {
                    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                    self.emit(Batch::finished_only(&ids));
                }
                let _ = self.events.send(Event::Removed(ids.clone()));
            }
        }
        Ok(())
    }

    fn wake_up(&self) {
        let _ = self.events.send(Event::Wake);
        self.emit(Batch::empty());
    }

    fn pause_or_resume_splits(
        &self,
        pause: &[Arc<Split>],
        resume: &[Arc<Split>],
    ) -> io::Result<()> {
        let _ = self.events.send(Event::Paused(
            pause.iter().map(|s| s.id.clone()).collect(),
            resume.iter().map(|s| s.id.clone()).collect(),
        ));
        Ok(())
    }

    fn close(&self) -> io::Result<()> {
        let _ = self.events.send(Event::Close);
        self.stop();
        Ok(())
    }
}

pub type TestReader = SingleThreadMultiplexSourceReaderBase<
    TestRecord,
    TestRecord,
    Split,
    TestState,
    TestHooks,
    TestEmitter,
>;

pub struct Harness {
    pub reader: TestReader,
    pub output: TestReaderOutput,
    pub events: async_mpsc::UnboundedReceiver<Event>,
    pub hooks: Arc<Mutex<HookLog>>,
    pub output_log: Rc<RefCell<OutputLog>>,
    pub mock: Arc<MockReader>,
    pub queue: Handover<Records<TestRecord>>,
    pub context: Rc<dyn SourceReaderContext>,
    pub context_log: Rc<RefCell<ReaderContextLog>>,
    fetchers: Vec<SplitFetcher<TestRecord, Split>>,
    closed: bool,
}

impl Harness {
    pub fn new(queue_capacity: usize) -> Self {
        Self::build(queue_capacity, None, None, None)
    }

    pub fn with_eof(
        queue_capacity: usize,
        eof_record_evaluator: Rc<dyn RecordEvaluator<TestRecord>>,
    ) -> Self {
        Self::build(queue_capacity, Some(eof_record_evaluator), None, None)
    }

    pub fn with_eof_and_failing_emitter(
        queue_capacity: usize,
        eof_record_evaluator: Rc<dyn RecordEvaluator<TestRecord>>,
        fail_after_value: i64,
    ) -> Self {
        Self::build(
            queue_capacity,
            Some(eof_record_evaluator),
            None,
            Some(fail_after_value),
        )
    }

    pub fn with_rate_limiter(
        queue_capacity: usize,
        strategy: Box<dyn RateLimiterStrategy<Split>>,
        parallelism: usize,
    ) -> Self {
        Self::build(queue_capacity, None, Some((strategy, parallelism)), None)
    }

    fn build(
        queue_capacity: usize,
        eof_record_evaluator: Option<Rc<dyn RecordEvaluator<TestRecord>>>,
        rate_limiter: Option<(Box<dyn RateLimiterStrategy<Split>>, usize)>,
        fail_after_value: Option<i64>,
    ) -> Self {
        let (mock, events) = MockReader::new();
        let factory = mock.clone();
        let manager = SingleThreadFetcherManager::new(
            Handle::current(),
            move || factory.clone(),
            NonZeroUsize::new(queue_capacity).unwrap(),
            false,
        );
        let queue = manager.queue().clone();
        let hooks = Arc::new(Mutex::new(HookLog::default()));
        let output = TestReaderOutput::new();
        let output_log = output.log.clone();
        let mut emitter = TestEmitter::new();
        emitter.fail_after_value = fail_after_value;
        let recording_context = Rc::new(RecordingReaderContext::new());
        let context_log = recording_context.log.clone();
        let context: Rc<dyn SourceReaderContext> = recording_context;
        let reader = TestReader::from_manager_with_optional_features(
            manager,
            emitter,
            TestHooks {
                log: hooks.clone(),
                context: context.clone(),
            },
            context.clone(),
            DEADLINE,
            eof_record_evaluator,
            rate_limiter,
        );
        Self {
            reader,
            output,
            events,
            hooks,
            output_log,
            mock,
            queue,
            context,
            context_log,
            fetchers: Vec::new(),
            closed: false,
        }
    }

    pub fn add(&mut self, ids: &[&str]) {
        self.reader.add_splits(splits(ids));
        self.track_running_fetcher();
    }

    pub fn add_splits(&mut self, splits: Vec<Split>) {
        self.reader.add_splits(splits);
        self.track_running_fetcher();
    }

    fn track_running_fetcher(&mut self) {
        if let Some(fetcher) = self.reader.split_fetcher_manager().running_fetcher()
            && !self.fetchers.iter().any(|known| known.id() == fetcher.id())
        {
            self.fetchers.push(fetcher);
        }
    }

    pub fn emit(&self, batch: Batch) {
        self.mock.emit(batch);
    }

    pub fn fail(&self, error: io::Error) {
        self.mock.fail(error);
    }

    pub async fn event(&mut self, expected: Event) {
        bounded(async {
            loop {
                let actual = self.events.recv().await.expect("native events ended");
                if actual == expected {
                    return;
                }
                // Only the native fetch cycle may interleave with control
                // events; any control event mismatch is a test failure.
                assert!(
                    matches!(actual, Event::Fetch | Event::Returned | Event::Wake),
                    "unexpected native event {actual:?} while waiting for {expected:?}"
                );
            }
        })
        .await;
    }

    /// Wait until the handover contains at least `minimum` enqueued batches.
    ///
    /// Call this only when the queue was empty at the previous poll or before
    /// any poll: `Handover` availability is sticky while non-empty, so waiting
    /// against a non-empty queue would return immediately. After an empty poll
    /// it is reset and the wait is a real producer wakeup.
    pub async fn wait_for_queued_batches(&mut self, minimum: usize) {
        bounded(async {
            loop {
                if self.queue.len() >= minimum {
                    return;
                }
                self.queue.availability().wait().await;
            }
        })
        .await;
    }

    pub fn poll_once(&mut self) -> io::Result<InputStatus> {
        (*self.reader).poll_next(&mut self.output)
    }

    pub async fn poll_waiting(&mut self) -> io::Result<InputStatus> {
        bounded(async {
            loop {
                let status = (*self.reader).poll_next(&mut self.output)?;
                if status != InputStatus::NothingAvailable {
                    return Ok(status);
                }
                self.reader.availability().wait().await;
            }
        })
        .await
    }

    pub async fn poll_until_records(&mut self, expected: usize) {
        bounded(async {
            while self.output_log.borrow().records.len() < expected {
                self.poll_waiting()
                    .await
                    .expect("reader poll failed before expected records");
            }
        })
        .await;
    }

    pub async fn poll_until_end(&mut self) {
        bounded(async {
            loop {
                if self.poll_waiting().await.expect("reader poll failed") == InputStatus::EndOfInput
                {
                    return;
                }
            }
        })
        .await;
    }

    pub async fn poll_until_error(&mut self) -> io::Error {
        bounded(async {
            loop {
                match self.poll_waiting().await {
                    Err(error) => return error,
                    Ok(InputStatus::EndOfInput) => {
                        panic!("reader ended instead of surfacing error")
                    }
                    Ok(_) => {}
                }
            }
        })
        .await
    }

    pub async fn close(&mut self) {
        self.reader.close().await;
        assert_eq!(self.reader.split_fetcher_manager().num_alive_fetchers(), 0);
        self.closed = true;
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        // Failure cleanup only: stop the native reader, request fetcher
        // shutdown, and recycle everything already queued. Passing tests close
        // explicitly through the real async manager close.
        self.mock.stop();
        for fetcher in &self.fetchers {
            fetcher.shutdown();
        }
        while let Some(mut batch) = self.queue.poll() {
            batch.recycle();
        }
    }
}

pub struct LimiterState {
    pub acquire_calls: Vec<usize>,
    pub notify_added: Vec<String>,
    pub checkpoint_complete_calls: usize,
    gate: Option<Rc<Cell<bool>>>,
}

pub struct ControlledRateLimiter {
    state: Rc<RefCell<LimiterState>>,
}

impl Clone for ControlledRateLimiter {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
        }
    }
}

impl Default for ControlledRateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

impl ControlledRateLimiter {
    pub fn new() -> Self {
        Self {
            state: Rc::new(RefCell::new(LimiterState {
                acquire_calls: Vec::new(),
                notify_added: Vec::new(),
                checkpoint_complete_calls: 0,
                gate: None,
            })),
        }
    }

    pub fn grant(&self) {
        if let Some(gate) = &self.state.borrow().gate {
            gate.set(true);
        }
    }

    pub fn acquire_calls(&self) -> Vec<usize> {
        self.state.borrow().acquire_calls.clone()
    }

    pub fn notify_added(&self) -> Vec<String> {
        self.state.borrow().notify_added.clone()
    }

    pub fn checkpoint_complete_calls(&self) -> usize {
        self.state.borrow().checkpoint_complete_calls
    }
}

struct ControlledPermit {
    gate: Rc<Cell<bool>>,
}

impl Future for ControlledPermit {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        if self.gate.get() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl RateLimiter<Split> for ControlledRateLimiter {
    fn acquire(&mut self, number_of_events: usize) -> Pin<Box<dyn Future<Output = ()>>> {
        let gate = Rc::new(Cell::new(false));
        {
            let mut state = self.state.borrow_mut();
            state.acquire_calls.push(number_of_events);
            state.gate = Some(gate.clone());
        }
        Box::pin(ControlledPermit { gate })
    }

    fn notify_checkpoint_complete(&mut self, _checkpoint_id: u64) {
        self.state.borrow_mut().checkpoint_complete_calls += 1;
    }

    fn notify_adding_split(&mut self, split: Split) {
        self.state.borrow_mut().notify_added.push(split.id);
    }
}

pub struct ControlledRateLimiterStrategy {
    pub limiter: ControlledRateLimiter,
}

impl RateLimiterStrategy<Split> for ControlledRateLimiterStrategy {
    fn create_rate_limiter(&self, _parallelism: usize) -> Box<dyn RateLimiter<Split>> {
        Box::new(self.limiter.clone())
    }
}
