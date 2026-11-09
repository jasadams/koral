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
// Modified for Koral: shared recording collaborators for runtime and
// cross-crate conformance tests.

//! Reusable recording collaborators. Enabled by the `test-utils` feature and by
//! this crate's own tests; it is never part of a production dependency closure.

use crate::operators::{OperatorError, Output};
use crate::processing_time::{ProcessingTimeCallback, ProcessingTimeService, TimerHandle};
use crate::source::{DataOutput, SharedDataOutput};
use crate::streamrecord::{StreamElement, StreamRecord};
use crate::watermarkstatus::WatermarkStatus;
use koral_connector_api::eventtime::{Watermark, WatermarkOutput};
use koral_connector_api::processing_time::ProcessingTimeService as _;
use koral_connector_api::util::clock::Clock;
use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

/// Records every emitted record and the watermark/status side events.
pub struct RecordingDataOutput<T> {
    pub records: Rc<RefCell<Vec<(T, i64)>>>,
    pub watermarks: Rc<RefCell<Vec<i64>>>,
    pub statuses: Rc<RefCell<Vec<WatermarkStatus>>>,
}

impl<T> RecordingDataOutput<T> {
    pub fn new() -> Self {
        Self {
            records: Rc::new(RefCell::new(Vec::new())),
            watermarks: Rc::new(RefCell::new(Vec::new())),
            statuses: Rc::new(RefCell::new(Vec::new())),
        }
    }

    pub fn shared(self) -> SharedDataOutput<T>
    where
        T: Clone + 'static,
    {
        Rc::new(RefCell::new(self))
    }
}

impl<T> Default for RecordingDataOutput<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone> DataOutput<T> for RecordingDataOutput<T> {
    fn emit_record(&mut self, record: &StreamRecord<T>) -> io::Result<()> {
        self.records
            .borrow_mut()
            .push((record.value().clone(), record.timestamp()));
        Ok(())
    }

    fn emit_watermark(&mut self, watermark: Watermark) -> io::Result<()> {
        self.watermarks.borrow_mut().push(watermark.timestamp());
        Ok(())
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> io::Result<()> {
        self.statuses.borrow_mut().push(status);
        Ok(())
    }
}

/// A [`ReaderCloser`](crate::source::ReaderCloser) that polls the reader's close future until it
/// completes, as a task's blocking closer does. It spins with the thread's yield: a test reader's
/// close completes without outside help.
pub fn blocking_reader_closer() -> crate::source::ReaderCloser {
    Rc::new(|mut closing| {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        while closing.as_mut().poll(&mut context).is_pending() {
            std::thread::yield_now();
        }
    })
}

/// One collected stream element.
pub type DataOutputEvent<T> = StreamElement<T>;

/// Collects what an operator emits through [`Output`], as Flink's test harnesses' output queue
/// does.
pub struct CollectingOutput<T> {
    elements: Vec<StreamElement<T>>,
}

impl<T> CollectingOutput<T> {
    pub fn new() -> Self {
        Self {
            elements: Vec::new(),
        }
    }
}

impl<T: Clone> CollectingOutput<T> {
    /// Everything emitted so far, in order.
    pub fn elements(&self) -> Vec<StreamElement<T>> {
        self.elements.clone()
    }
}

impl<T> CollectingOutput<T> {
    /// Everything emitted since the last call, in order; the output is empty afterwards.
    pub fn take(&mut self) -> Vec<StreamElement<T>> {
        std::mem::take(&mut self.elements)
    }
}

impl<T> Default for CollectingOutput<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone> Output<T> for CollectingOutput<T> {
    fn collect(&mut self, record: &StreamRecord<T>) -> Result<(), OperatorError> {
        self.elements.push(StreamElement::Record(record.clone()));
        Ok(())
    }

    fn emit_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.elements.push(StreamElement::Watermark(mark));
        Ok(())
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.elements.push(StreamElement::WatermarkStatus(status));
        Ok(())
    }
}

/// Flink's `CollectingDataOutput`: records every emitted element.
pub struct CollectingDataOutput<T> {
    pub events: Rc<RefCell<Vec<DataOutputEvent<T>>>>,
}

impl<T> CollectingDataOutput<T> {
    pub fn new() -> Self {
        Self {
            events: Rc::new(RefCell::new(Vec::new())),
        }
    }

    pub fn shared(self) -> SharedDataOutput<T>
    where
        T: Clone + 'static,
    {
        Rc::new(RefCell::new(self))
    }
}

impl<T> Default for CollectingDataOutput<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone> DataOutput<T> for CollectingDataOutput<T> {
    fn emit_record(&mut self, record: &StreamRecord<T>) -> io::Result<()> {
        self.events
            .borrow_mut()
            .push(DataOutputEvent::Record(record.clone()));
        Ok(())
    }

    fn emit_watermark(&mut self, watermark: Watermark) -> io::Result<()> {
        self.events
            .borrow_mut()
            .push(DataOutputEvent::Watermark(watermark));
        Ok(())
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> io::Result<()> {
        self.events
            .borrow_mut()
            .push(DataOutputEvent::WatermarkStatus(status));
        Ok(())
    }
}

/// Records watermarks and idleness transitions.
#[derive(Default)]
pub struct RecordingWatermarkOutput {
    pub watermarks: Rc<RefCell<Vec<i64>>>,
    pub idle: Rc<Cell<usize>>,
    pub active: Rc<Cell<usize>>,
}

impl RecordingWatermarkOutput {
    pub fn new() -> Self {
        Self::default()
    }
}

impl WatermarkOutput for RecordingWatermarkOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.watermarks.borrow_mut().push(watermark.timestamp());
    }

    fn mark_idle(&mut self) {
        self.idle.set(self.idle.get() + 1);
    }

    fn mark_active(&mut self) {
        self.active.set(self.active.get() + 1);
    }
}

/// A test split modelled on Flink's `MockSourceSplit`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TestSplit {
    pub id: String,
}

impl TestSplit {
    pub fn new(id: impl Into<String>) -> Self {
        Self { id: id.into() }
    }
}

impl koral_connector_api::SourceSplit for TestSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}

/// Flink's `MockSourceSplitSerializer`: the id is the payload.
#[derive(Default)]
pub struct TestSplitSerializer;

impl koral_connector_api::SimpleVersionedSerializer<TestSplit> for TestSplitSerializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, value: &TestSplit) -> io::Result<Vec<u8>> {
        Ok(value.id.as_bytes().to_vec())
    }

    fn deserialize(&self, _version: i32, bytes: &[u8]) -> io::Result<TestSplit> {
        Ok(TestSplit::new(String::from_utf8(bytes.to_vec()).map_err(
            |_| io::Error::other("the test split id is UTF-8"),
        )?))
    }
}

/// Flink's `CoordinatorTestUtils.getSplitsAssignment`: subtask `i` gets `i + 1`
/// splits, numbered consecutively from `starting_split_id`.
pub fn splits_assignment(
    num_subtasks: usize,
    starting_split_id: usize,
) -> koral_connector_api::SplitsAssignment<TestSplit> {
    let mut assignment = std::collections::BTreeMap::new();
    let mut split_id = starting_split_id;
    for subtask in 0..num_subtasks {
        let mut splits = Vec::new();
        for _ in 0..=subtask {
            splits.push(TestSplit::new(split_id.to_string()));
            split_id += 1;
        }
        assignment.insert(subtask, splits);
    }
    koral_connector_api::SplitsAssignment::new(assignment)
}

/// A manually fired timer, so tests decide when the deadline expires.
#[derive(Default)]
pub struct TestTimer {
    tasks: std::sync::Mutex<Vec<Box<dyn FnOnce() + Send + 'static>>>,
    delays: std::sync::Mutex<Vec<std::time::Duration>>,
}

impl TestTimer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Fires every currently scheduled timer.
    pub fn fire_all(&self) {
        loop {
            if !self.fire_next() {
                return;
            }
        }
    }

    /// Fires the oldest scheduled timer, returning false when none is queued.
    pub fn fire_next(&self) -> bool {
        let task = {
            let mut tasks = self.tasks.lock().unwrap();
            if tasks.is_empty() {
                return false;
            }
            tasks.remove(0)
        };
        task();
        true
    }

    pub fn pending(&self) -> usize {
        self.tasks.lock().unwrap().len()
    }

    pub fn scheduled_delays(&self) -> Vec<std::time::Duration> {
        self.delays.lock().unwrap().clone()
    }
}

impl crate::coordination::Timer for TestTimer {
    fn schedule_once(&self, delay: std::time::Duration, task: Box<dyn FnOnce() + Send + 'static>) {
        self.delays.lock().unwrap().push(delay);
        self.tasks.lock().unwrap().push(task);
    }
}

/// A manually drained executor, so tests decide when submitted work runs.
#[derive(Default)]
pub struct TestExecutor {
    tasks: std::sync::Mutex<Vec<Box<dyn FnOnce() + Send + 'static>>>,
}

impl TestExecutor {
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs every currently queued task.
    pub fn run_all(&self) {
        loop {
            let task = {
                let mut tasks = self.tasks.lock().unwrap();
                if tasks.is_empty() {
                    return;
                }
                tasks.remove(0)
            };
            task();
        }
    }

    pub fn pending(&self) -> usize {
        self.tasks.lock().unwrap().len()
    }
}

impl crate::executor_notifier::Executor for TestExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push(task);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TestTimerState {
    Created,
    Cancelled,
    Done,
}

/// A timer handle for [`TestProcessingTimeService`].
pub struct TestTimerHandle {
    state: Rc<Cell<TestTimerState>>,
}

impl TimerHandle for TestTimerHandle {
    fn cancel(&self) -> bool {
        if self.state.get() == TestTimerState::Created {
            self.state.set(TestTimerState::Cancelled);
            true
        } else {
            false
        }
    }

    fn is_cancelled(&self) -> bool {
        self.state.get() == TestTimerState::Cancelled
    }
}

struct QueuedTimer {
    timestamp: i64,
    sequence: u64,
    callback: Rc<RefCell<Box<dyn ProcessingTimeCallback>>>,
    period: Option<i64>,
    state: Rc<Cell<TestTimerState>>,
}

/// Flink's `ManualMSClock`: the test service's absolute and relative readings
/// are the same manually advanced millisecond value.
#[derive(Clone, Default)]
struct TestClock {
    current_time: Arc<AtomicI64>,
}

impl TestClock {
    fn new(timestamp: i64) -> Self {
        Self {
            current_time: Arc::new(AtomicI64::new(timestamp)),
        }
    }

    fn get(&self) -> i64 {
        self.current_time.load(Ordering::SeqCst)
    }

    fn set(&self, timestamp: i64) {
        self.current_time.store(timestamp, Ordering::SeqCst);
    }
}

impl Clock for TestClock {
    fn absolute_time_millis(&self) -> i64 {
        self.get()
    }

    fn relative_time_millis(&self) -> i64 {
        self.get()
    }

    fn relative_time_nanos(&self) -> i64 {
        self.get().wrapping_mul(1_000_000)
    }
}

struct TestProcessingTimeServiceInner {
    clock: TestClock,
    quiesced: Cell<bool>,
    terminated: Cell<bool>,
    queue: RefCell<Vec<QueuedTimer>>,
    next_sequence: Cell<u64>,
}

/// Flink's `TestProcessingTimeService`: timers fire only when the test advances
/// the clock.
#[derive(Clone)]
pub struct TestProcessingTimeService {
    inner: Rc<TestProcessingTimeServiceInner>,
}

impl TestProcessingTimeService {
    /// Creates a service at `Long.MIN_VALUE`, as upstream's test service does.
    pub fn new() -> Self {
        Self::with_current_time(i64::MIN)
    }

    /// Creates a service at the given processing time.
    pub fn with_current_time(timestamp: i64) -> Self {
        Self {
            inner: Rc::new(TestProcessingTimeServiceInner {
                clock: TestClock::new(timestamp),
                quiesced: Cell::new(false),
                terminated: Cell::new(false),
                queue: RefCell::new(Vec::new()),
                next_sequence: Cell::new(0),
            }),
        }
    }

    /// Advances the clock and fires every timer whose deadline has passed.
    pub fn advance(&self, delta: i64) {
        self.set_current_time(self.get_current_processing_time().saturating_add(delta));
    }

    /// Sets the clock and fires every timer whose deadline has passed.
    pub fn set_current_time(&self, timestamp: i64) {
        self.inner.clock.set(timestamp);
        self.maybe_fire_timers();
    }

    /// The number of timers that have not fired or been cancelled.
    pub fn get_num_active_timers(&self) -> usize {
        self.inner
            .queue
            .borrow()
            .iter()
            .filter(|timer| timer.state.get() == TestTimerState::Created)
            .count()
    }

    /// Marks the service terminated; registering another timer panics.
    pub fn shutdown_service(&self) {
        self.inner.terminated.set(true);
    }

    fn next_sequence(&self) -> u64 {
        let sequence = self.inner.next_sequence.get();
        self.inner.next_sequence.set(sequence + 1);
        sequence
    }

    fn enqueue(
        &self,
        timestamp: i64,
        callback: Box<dyn ProcessingTimeCallback>,
        period: Option<i64>,
    ) -> Box<dyn TimerHandle> {
        let state = Rc::new(Cell::new(TestTimerState::Created));
        self.inner.queue.borrow_mut().push(QueuedTimer {
            timestamp,
            sequence: self.next_sequence(),
            callback: Rc::new(RefCell::new(callback)),
            period,
            state: state.clone(),
        });
        Box::new(TestTimerHandle { state })
    }

    /// Upstream's quiesced service returns a mock future: the registration is
    /// accepted, but the task is never scheduled.
    fn mock_handle() -> Box<dyn TimerHandle> {
        Box::new(TestTimerHandle {
            state: Rc::new(Cell::new(TestTimerState::Created)),
        })
    }

    fn maybe_fire_timers(&self) {
        if self.inner.quiesced.get() {
            return;
        }

        loop {
            let now = self.inner.clock.get();
            let timer = {
                let mut queue = self.inner.queue.borrow_mut();
                // Upstream polls due entries and discards cancelled ones; do the
                // same so a cancelled timer cannot accumulate forever.
                queue.retain(|timer| {
                    timer.state.get() == TestTimerState::Created || timer.timestamp > now
                });
                let next = queue
                    .iter()
                    .enumerate()
                    .filter(|(_, timer)| {
                        timer.state.get() == TestTimerState::Created && timer.timestamp <= now
                    })
                    .min_by_key(|(_, timer)| (timer.timestamp, timer.sequence))
                    .map(|(index, _)| index);
                match next {
                    Some(index) => queue.remove(index),
                    None => break,
                }
            };

            if timer.state.get() != TestTimerState::Created {
                continue;
            }

            timer
                .callback
                .borrow_mut()
                .on_processing_time(timer.timestamp);

            match timer.period {
                Some(period) if timer.state.get() == TestTimerState::Created => {
                    let next_timestamp = timer.timestamp.wrapping_add(period);
                    if next_timestamp > timer.timestamp {
                        self.inner.queue.borrow_mut().push(QueuedTimer {
                            timestamp: next_timestamp,
                            sequence: self.next_sequence(),
                            callback: timer.callback,
                            period: Some(period),
                            state: timer.state,
                        });
                    } else {
                        // Upstream's Java long addition wraps; a wrapped deadline
                        // that is not later than the current one would spin the
                        // test loop. Stop that timer instead of re-firing it
                        // forever.
                        timer.state.set(TestTimerState::Done);
                    }
                }
                _ => {
                    // A callback may have cancelled its own timer. Preserve that
                    // state instead of overwriting it with Done, as upstream's
                    // compareAndSet(CREATED, DONE) does.
                    if timer.state.get() == TestTimerState::Created {
                        timer.state.set(TestTimerState::Done);
                    }
                }
            }
        }
    }
}

impl Default for TestProcessingTimeService {
    fn default() -> Self {
        Self::new()
    }
}

impl koral_connector_api::processing_time::ProcessingTimeService for TestProcessingTimeService {
    fn get_current_processing_time(&self) -> i64 {
        self.inner.clock.get()
    }

    fn register_timer(
        &self,
        timestamp: i64,
        target: Box<dyn ProcessingTimeCallback>,
    ) -> Box<dyn TimerHandle> {
        if self.inner.terminated.get() {
            panic!("terminated");
        }
        if self.inner.quiesced.get() {
            return Self::mock_handle();
        }
        self.enqueue(timestamp, target, None)
    }
}

impl ProcessingTimeService for TestProcessingTimeService {
    fn get_clock(&self) -> Arc<dyn Clock> {
        Arc::new(self.inner.clock.clone())
    }

    fn schedule_at_fixed_rate(
        &self,
        callback: Box<dyn ProcessingTimeCallback>,
        initial_delay: i64,
        period: i64,
    ) -> Box<dyn TimerHandle> {
        if self.inner.terminated.get() {
            panic!("terminated");
        }
        if self.inner.quiesced.get() {
            return Self::mock_handle();
        }
        assert!(period > 0, "The period must be greater than 0.");
        self.enqueue(
            self.get_current_processing_time()
                .wrapping_add(initial_delay),
            callback,
            Some(period),
        )
    }

    fn schedule_with_fixed_delay(
        &self,
        callback: Box<dyn ProcessingTimeCallback>,
        initial_delay: i64,
        period: i64,
    ) -> Box<dyn TimerHandle> {
        // For the test service there is no difference between fixed rate and
        // fixed delay, as upstream's test implementation notes.
        self.schedule_at_fixed_rate(callback, initial_delay, period)
    }

    fn quiesce(&self) -> crate::concurrent::CompletableFuture<()> {
        if !self.inner.terminated.get() {
            self.inner.quiesced.set(true);
            self.inner.queue.borrow_mut().clear();
        }
        crate::concurrent::CompletableFuture::completed(())
    }
}

/// A `StateInputStream` that reads nothing, for `StreamStateHandle` test
/// doubles that never exercise their stream.
pub struct NoopStateInputStream;

impl io::Read for NoopStateInputStream {
    fn read(&mut self, _buf: &mut [u8]) -> io::Result<usize> {
        Ok(0)
    }
}

impl crate::state::StateInputStream for NoopStateInputStream {
    fn seek_to(&mut self, _desired: i64) -> io::Result<()> {
        Ok(())
    }

    fn pos(&self) -> i64 {
        0
    }
}

/// A [`ScheduledExecutorService`](crate::tasks::ScheduledExecutorService) on virtual time, for
/// tests: nothing runs until [`ManualScheduledExecutor::advance`], which runs the tasks that
/// fall due on the calling thread. The policies are the ones `SystemProcessingTimeService` sets
/// on Flink's `ScheduledThreadPoolExecutor`: a cancelled task is removed, and a shutdown drops
/// (and cancels) the tasks that are queued.
pub struct ManualScheduledExecutor {
    me: std::sync::Weak<ManualScheduledExecutor>,
    state: std::sync::Mutex<ManualState>,
    changed: std::sync::Condvar,
    termination: crate::concurrent::CompletableFuture<()>,
}

struct ManualState {
    now: std::time::Duration,
    queue: Vec<ManualTask>,
    next_sequence: u64,
    shutdown: bool,
    running: usize,
    terminated: bool,
}

enum ManualKind {
    Once(Option<Box<dyn FnOnce() + Send + 'static>>),
    Repeat {
        task: Option<Box<dyn FnMut() + Send + 'static>>,
        period: std::time::Duration,
        fixed_delay: bool,
    },
}

struct ManualTask {
    sequence: u64,
    due: std::time::Duration,
    kind: ManualKind,
    future: Arc<ManualFuture>,
}

/// The future of a [`ManualScheduledExecutor`] task.
pub struct ManualFuture {
    flags: std::sync::Mutex<(bool, bool)>, // cancelled, done
    changed: std::sync::Condvar,
    executor: std::sync::Weak<ManualScheduledExecutor>,
    sequence: u64,
}

impl ManualFuture {
    fn finish(&self, cancelled: bool) {
        let mut flags = self.flags.lock().expect("future flags");
        flags.0 |= cancelled;
        flags.1 = true;
        self.changed.notify_all();
    }
}

impl crate::tasks::ScheduledFuture for ManualFuture {
    fn cancel(&self) -> bool {
        {
            let flags = self.flags.lock().expect("future flags");
            if flags.1 {
                return false;
            }
        }
        // Removes the task, as `setRemoveOnCancelPolicy(true)` does.
        if let Some(executor) = self.executor.upgrade() {
            let mut state = executor.state.lock().expect("executor state");
            state.queue.retain(|task| task.sequence != self.sequence);
            executor.terminate_if_idle(&mut state);
        }
        self.finish(true);
        true
    }

    fn is_cancelled(&self) -> bool {
        self.flags.lock().expect("future flags").0
    }

    fn is_done(&self) -> bool {
        self.flags.lock().expect("future flags").1
    }

    fn wait_done(&self, timeout: std::time::Duration) -> bool {
        let flags = self.flags.lock().expect("future flags");
        let (flags, _) = self
            .changed
            .wait_timeout_while(flags, timeout, |flags| !flags.1)
            .expect("future flags");
        flags.1
    }
}

impl ManualScheduledExecutor {
    pub fn new() -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            state: std::sync::Mutex::new(ManualState {
                now: std::time::Duration::ZERO,
                queue: Vec::new(),
                next_sequence: 0,
                shutdown: false,
                running: 0,
                terminated: false,
            }),
            changed: std::sync::Condvar::new(),
            termination: crate::concurrent::CompletableFuture::new(),
        })
    }

    fn enqueue(
        &self,
        delay: std::time::Duration,
        make: impl FnOnce() -> ManualKind,
    ) -> Result<Arc<dyn crate::tasks::ScheduledFuture>, crate::tasks::RejectedExecution> {
        let mut state = self.state.lock().expect("executor state");
        if state.shutdown {
            return Err(crate::tasks::RejectedExecution);
        }
        let sequence = state.next_sequence;
        state.next_sequence += 1;
        let future = Arc::new(ManualFuture {
            flags: std::sync::Mutex::new((false, false)),
            changed: std::sync::Condvar::new(),
            executor: self.me.clone(),
            sequence,
        });
        let due = state.now + delay;
        state.queue.push(ManualTask {
            sequence,
            due,
            kind: make(),
            future: Arc::clone(&future),
        });
        Ok(future)
    }

    /// Moves virtual time forward by `by`, running on this thread, in due order, the tasks that
    /// fall due (and the ones they schedule that fall due as well).
    pub fn advance(&self, by: std::time::Duration) {
        let target = self.state.lock().expect("executor state").now + by;
        loop {
            let next = {
                let mut state = self.state.lock().expect("executor state");
                let index = state
                    .queue
                    .iter()
                    .enumerate()
                    .filter(|(_, task)| task.due <= target)
                    .min_by_key(|(_, task)| (task.due, task.sequence))
                    .map(|(index, _)| index);
                match index {
                    None => {
                        state.now = target;
                        return;
                    }
                    Some(index) => {
                        let task = state.queue.remove(index);
                        state.now = state.now.max(task.due);
                        state.running += 1;
                        task
                    }
                }
            };
            let ManualTask {
                sequence,
                due,
                kind,
                future,
            } = next;
            match kind {
                ManualKind::Once(task) => {
                    if let Some(task) = task {
                        task();
                    }
                    future.finish(false);
                }
                ManualKind::Repeat {
                    task,
                    period,
                    fixed_delay,
                } => {
                    let mut task = task.expect("a periodic task");
                    task();
                    let mut state = self.state.lock().expect("executor state");
                    if state.shutdown {
                        // A shutdown that ran while the task did cancels it, as Flink's
                        // `reExecutePeriodic` does.
                        future.finish(true);
                    } else if !future.is_done_flag() {
                        let next_due = if fixed_delay {
                            state.now + period
                        } else {
                            due + period
                        };
                        state.queue.push(ManualTask {
                            sequence,
                            due: next_due,
                            kind: ManualKind::Repeat {
                                task: Some(task),
                                period,
                                fixed_delay,
                            },
                            future,
                        });
                    }
                }
            }
            let mut state = self.state.lock().expect("executor state");
            state.running -= 1;
            self.terminate_if_idle(&mut state);
        }
    }

    fn terminate_if_idle(&self, state: &mut ManualState) {
        if state.shutdown && state.running == 0 && state.queue.is_empty() && !state.terminated {
            state.terminated = true;
            self.changed.notify_all();
            self.termination.complete(());
        }
    }

    fn do_shutdown(&self) {
        let mut state = self.state.lock().expect("executor state");
        if state.shutdown {
            return;
        }
        state.shutdown = true;
        // The delayed and the periodic tasks that are queued are dropped, and cancelled.
        for task in state.queue.drain(..) {
            task.future.finish(true);
        }
        self.terminate_if_idle(&mut state);
    }
}

impl ManualFuture {
    fn is_done_flag(&self) -> bool {
        self.flags.lock().expect("future flags").1
    }
}

impl crate::tasks::ScheduledExecutorService for ManualScheduledExecutor {
    fn schedule(
        &self,
        delay: std::time::Duration,
        task: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<Arc<dyn crate::tasks::ScheduledFuture>, crate::tasks::RejectedExecution> {
        self.enqueue(delay, || ManualKind::Once(Some(task)))
    }

    fn schedule_at_fixed_rate(
        &self,
        initial_delay: std::time::Duration,
        period: std::time::Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) -> Result<Arc<dyn crate::tasks::ScheduledFuture>, crate::tasks::RejectedExecution> {
        self.enqueue(initial_delay, || ManualKind::Repeat {
            task: Some(task),
            period,
            fixed_delay: false,
        })
    }

    fn schedule_with_fixed_delay(
        &self,
        initial_delay: std::time::Duration,
        delay: std::time::Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) -> Result<Arc<dyn crate::tasks::ScheduledFuture>, crate::tasks::RejectedExecution> {
        self.enqueue(initial_delay, || ManualKind::Repeat {
            task: Some(task),
            period: delay,
            fixed_delay: true,
        })
    }

    fn shutdown(&self) {
        self.do_shutdown();
    }

    fn shutdown_now(&self) {
        self.do_shutdown();
    }

    fn is_terminated(&self) -> bool {
        self.state.lock().expect("executor state").terminated
    }

    fn await_termination(&self, timeout: std::time::Duration) -> bool {
        let state = self.state.lock().expect("executor state");
        let (state, _) = self
            .changed
            .wait_timeout_while(state, timeout, |state| !state.terminated)
            .expect("executor state");
        state.terminated
    }

    fn termination(&self) -> crate::concurrent::CompletableFuture<()> {
        self.termination.clone()
    }

    fn queue_size(&self) -> usize {
        self.state.lock().expect("executor state").queue.len()
    }
}

/// A stand-in for the task that a chain's tests need: its mailbox, the task's registry of timer
/// callbacks, and the context that runs the mails.
pub struct TestTask {
    mailbox: Arc<crate::tasks::mailbox::TaskMailbox<dyn crate::tasks::TaskContext>>,
    callbacks: Rc<crate::tasks::TimerCallbacks>,
    context: TestTaskContext,
}

struct TestTaskContext {
    callbacks: Rc<crate::tasks::TimerCallbacks>,
}

impl crate::tasks::TaskContext for TestTaskContext {
    fn invoke_processing_time_callback(&mut self, timer_id: u64, timestamp: i64) {
        self.callbacks.fire(timer_id, timestamp);
    }

    fn trigger_checkpoint_in_mailbox(
        &mut self,
        _metadata: crate::checkpoint::CheckpointMetaData,
    ) -> Result<bool, OperatorError> {
        unreachable!("a test task takes no checkpoint")
    }

    fn notify_checkpoint_complete_in_mailbox(
        &mut self,
        _checkpoint_id: i64,
    ) -> Result<(), OperatorError> {
        unreachable!("a test task takes no checkpoint")
    }

    fn notify_checkpoint_aborted_in_mailbox(
        &mut self,
        _checkpoint_id: i64,
        _latest_completed_checkpoint_id: i64,
    ) -> Result<(), OperatorError> {
        unreachable!("a test task takes no checkpoint")
    }

    fn dispatch_operator_event_in_mailbox(
        &mut self,
        _operator: crate::jobgraph::OperatorId,
        _event: Box<dyn crate::coordination::OperatorEvent>,
    ) -> Result<(), OperatorError> {
        unreachable!("a test task has no coordinator")
    }

    fn process_input(
        &mut self,
        _controller: &crate::tasks::mailbox::MailboxController<dyn crate::tasks::TaskContext>,
    ) -> Result<(), OperatorError> {
        unreachable!("a test task has no input")
    }
}

impl Default for TestTask {
    fn default() -> Self {
        Self::new()
    }
}

impl TestTask {
    /// A task whose mailbox thread is the calling thread.
    pub fn new() -> Self {
        let callbacks = crate::tasks::TimerCallbacks::new();
        Self {
            mailbox: Arc::new(crate::tasks::mailbox::TaskMailbox::for_current_thread()),
            context: TestTaskContext {
                callbacks: Rc::clone(&callbacks),
            },
            callbacks,
        }
    }

    /// Flink `getMailboxExecutorFactory().createExecutor(priority)`.
    pub fn executor(&self, priority: i32) -> crate::tasks::TaskMailboxExecutor {
        crate::tasks::mailbox::MailboxExecutor::new(Arc::clone(&self.mailbox), priority)
    }

    /// The services of an operator at chain index `priority` that has no processing time
    /// service.
    pub fn services(&self, priority: i32) -> crate::chain::OperatorServices {
        crate::chain::OperatorServices {
            processing_time_service: None,
            mailbox_executor: self.executor(priority),
        }
    }

    /// The services of an operator at chain index `priority` with `service` as its processing
    /// time service.
    pub fn services_with(
        &self,
        priority: i32,
        service: Rc<dyn ProcessingTimeService>,
    ) -> crate::chain::OperatorServices {
        crate::chain::OperatorServices {
            processing_time_service: Some(service),
            mailbox_executor: self.executor(priority),
        }
    }

    /// The registry of the timer callbacks of the task.
    pub fn callbacks(&self) -> &Rc<crate::tasks::TimerCallbacks> {
        &self.callbacks
    }

    pub fn mailbox(
        &self,
    ) -> &Arc<crate::tasks::mailbox::TaskMailbox<dyn crate::tasks::TaskContext>> {
        &self.mailbox
    }

    /// The yielder a task gives a finishing chain: runs the mail at the head of the executor's
    /// mailbox with this task's context.
    pub fn yielder(
        &mut self,
    ) -> impl FnMut(&crate::tasks::TaskMailboxExecutor) -> Result<bool, OperatorError> + '_ {
        move |executor| executor.try_yield_ignoring_deferrable(&mut self.context)
    }
}

/// The two queues of a test that pumps the transport by hand: what the operator sent to its
/// coordinator (`outbox`) and what the coordinator sent to the operator (`inbox`).
#[derive(Clone, Default)]
pub struct EventQueues {
    pub outbox: EventQueue,
    pub inbox: EventQueue,
}

/// A queue of operator events.
pub type EventQueue =
    Arc<std::sync::Mutex<std::collections::VecDeque<Box<dyn crate::coordination::OperatorEvent>>>>;

impl crate::tasks::OperatorCoordinatorEventSender for EventQueues {
    fn send_operator_event_to_coordinator(
        &self,
        _operator: crate::jobgraph::OperatorId,
        event: Box<dyn crate::coordination::OperatorEvent>,
    ) {
        self.outbox.lock().unwrap().push_back(event);
    }
}

impl crate::source::wiring::SubtaskEventDelivery for EventQueues {
    fn deliver(
        &self,
        event: Box<dyn crate::coordination::OperatorEvent>,
    ) -> crate::concurrent::CompletableFuture<()> {
        self.inbox.lock().unwrap().push_back(event);
        crate::concurrent::CompletableFuture::completed(())
    }
}
