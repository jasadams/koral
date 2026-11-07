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
// Modified for Koral from flink-runtime source/coordinator/
// {SourceCoordinatorTest,SourceCoordinatorContextTest,SourceCoordinatorTestBase,
// TestingSplitEnumerator}.java and flink-core
// api/connector/source/mocks/{MockSplitEnumerator,MockSourceSplitSerializer,
// MockSplitEnumeratorCheckpointSerializer}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Skipped upstream cases and why:
// - testGetJobInfo, the MDC callAsync case and the class-loader cases are
//   JVM-only; `coordination::Context` has no job info or class loader.
// - testSetIsProcessingBacklog and the intermediate no-more-splits case are
//   deferred with backlog reporting and FLIP-147.
// - testBatchSnapshotCoordinatorAndRestore needs the batch-snapshot flag and
//   serialized assignment-tracker state, both deferred with batch checkpoints.
// - testListeningEventsFromOtherCoordinators and testInferSourceParallelismAsync
//   need the coordinator store and dynamic parallelism inference, both deferred.
// - testBlockOnClose is not ported as a blocking-wait test: this context does
//   not own its executors and has no blocking shutdown. The closing timeout
//   behaviour is covered in crates/runtime/tests/coordination.rs.

use super::coordinator::{SourceCoordinator, SourceCoordinatorContext};
use crate::concurrent::CompletableFuture;
use crate::coordination::{
    self, CoordinatorExecutor, OperatorCoordinator, OperatorEvent, SubtaskGateway,
};
use crate::executor_notifier::{Executor, ScheduledExecutor};
use crate::jobgraph::OperatorId;
use crate::source::event::{
    AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, RequestSplitEvent,
    SourceEventWrapper,
};
use crate::source::tracker::SplitAssignmentTracker;
use crate::test_utils::{TestSplit, TestSplitSerializer};
use koral_connector_api::{
    Boundedness, ReaderInfo, SimpleVersionedSerializer, Source, SourceError, SourceEvent,
    SourceReader, SourceReaderContext, SourceSplit, SplitEnumerator, SplitEnumeratorContext,
    SplitsAssignment,
};
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::ThreadId;
use std::time::Duration;

const OPERATOR_NAME: &str = "TestOperator";
const NUM_SUBTASKS: usize = 3;

// ---------------------------------------------------------------------------
// Operator coordinator context
// ---------------------------------------------------------------------------

pub(crate) struct TestOperatorContext {
    operator_id: OperatorId,
    parallelism: usize,
    failure: Mutex<Option<String>>,
    job_name: Option<String>,
}

impl TestOperatorContext {
    pub(crate) fn new(parallelism: usize) -> Self {
        Self {
            operator_id: OperatorId::new(0x1234_5678),
            parallelism,
            failure: Mutex::new(None),
            job_name: None,
        }
    }

    pub(crate) fn with_job_name(mut self, job_name: &str) -> Self {
        self.job_name = Some(job_name.to_owned());
        self
    }

    pub(crate) fn failure(&self) -> Option<String> {
        self.failure.lock().unwrap().clone()
    }
}

impl coordination::Context for TestOperatorContext {
    fn job_id(&self) -> coordination::JobId {
        coordination::JobId::new(1)
    }

    fn job_name(&self) -> Option<String> {
        self.job_name.clone()
    }

    fn operator_id(&self) -> OperatorId {
        self.operator_id
    }

    fn fail_job(&self, cause: String) {
        *self.failure.lock().unwrap() = Some(cause);
    }

    fn current_parallelism(&self) -> usize {
        self.parallelism
    }

    fn is_concurrent_execution_attempts_supported(&self) -> bool {
        false
    }
}

// ---------------------------------------------------------------------------
// Executors
// ---------------------------------------------------------------------------

/// A manual coordinator executor. Tasks run on the caller's thread when the
/// test calls [`Self::run_all`]; `is_current_thread` is true only while a
/// queued task runs, which is how the coordinator distinguishes its event loop
/// from an external caller.
#[derive(Default)]
pub(crate) struct ManualCoordinatorExecutor {
    tasks: Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>,
    running_thread: Mutex<Option<ThreadId>>,
    name: String,
}

impl ManualCoordinatorExecutor {
    pub(crate) fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ..Self::default()
        }
    }

    pub(crate) fn run_all(&self) {
        loop {
            let task = {
                let mut tasks = self.tasks.lock().unwrap();
                tasks.pop_front()
            };
            let Some(task) = task else {
                return;
            };
            *self.running_thread.lock().unwrap() = Some(std::thread::current().id());
            let outcome = catch_unwind(AssertUnwindSafe(task));
            *self.running_thread.lock().unwrap() = None;
            if let Err(payload) = outcome {
                std::panic::resume_unwind(payload);
            }
        }
    }
}

impl Executor for ManualCoordinatorExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push_back(task);
    }
}

impl CoordinatorExecutor for ManualCoordinatorExecutor {
    fn is_current_thread(&self) -> bool {
        *self.running_thread.lock().unwrap() == Some(std::thread::current().id())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// A real single-thread coordinator executor for the one upstream case that
/// calls a context method from a non-coordinator thread.
struct ThreadCoordinatorExecutor {
    sender: Option<mpsc::Sender<Box<dyn FnOnce() + Send + 'static>>>,
    running_thread: Arc<Mutex<Option<ThreadId>>>,
    name: String,
    join: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl ThreadCoordinatorExecutor {
    fn new(name: impl Into<String>) -> Arc<Self> {
        let name = name.into();
        let (sender, receiver) = mpsc::channel::<Box<dyn FnOnce() + Send + 'static>>();
        let running_thread = Arc::new(Mutex::new(None));
        let thread_state = Arc::clone(&running_thread);
        let thread_name = name.clone();
        let join = std::thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                while let Ok(task) = receiver.recv() {
                    *thread_state.lock().unwrap() = Some(std::thread::current().id());
                    let outcome = catch_unwind(AssertUnwindSafe(task));
                    *thread_state.lock().unwrap() = None;
                    if let Err(payload) = outcome {
                        std::panic::resume_unwind(payload);
                    }
                }
            })
            .expect("the test coordinator thread starts");
        Arc::new(Self {
            sender: Some(sender),
            running_thread,
            name,
            join: Mutex::new(Some(join)),
        })
    }
}

impl Drop for ThreadCoordinatorExecutor {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(join) = self.join.lock().unwrap().take() {
            let _ = join.join();
        }
    }
}

impl Executor for ThreadCoordinatorExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        if let Some(sender) = &self.sender {
            let _ = sender.send(task);
        }
    }
}

impl CoordinatorExecutor for ThreadCoordinatorExecutor {
    fn is_current_thread(&self) -> bool {
        *self.running_thread.lock().unwrap() == Some(std::thread::current().id())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// A manual worker executor. One-shot tasks run when the test calls
/// [`Self::run_all`]; fixed-rate registrations are retained but not run,
/// because no in-scope coordinator path registers one.
#[derive(Default)]
pub(crate) struct ManualWorkerExecutor {
    tasks: Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>,
    periodic: Mutex<Vec<Box<dyn FnMut() + Send + 'static>>>,
}

impl ManualWorkerExecutor {
    pub(crate) fn run_all(&self) {
        loop {
            let task = {
                let mut tasks = self.tasks.lock().unwrap();
                tasks.pop_front()
            };
            let Some(task) = task else {
                return;
            };
            task();
        }
    }
}

impl Executor for ManualWorkerExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push_back(task);
    }
}

impl ScheduledExecutor for ManualWorkerExecutor {
    fn schedule_at_fixed_rate(
        &self,
        _initial_delay: Duration,
        period: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) {
        assert!(period > Duration::ZERO, "period must be positive");
        self.periodic.lock().unwrap().push(task);
    }
}

// ---------------------------------------------------------------------------
// Event recording
// ---------------------------------------------------------------------------

#[derive(Default)]
struct RecordingGateways {
    events: Mutex<Vec<SentEvent>>,
}

struct SentEvent {
    subtask: usize,
    attempt: usize,
    event: Box<dyn OperatorEvent>,
}

impl RecordingGateways {
    fn gateway(self: &Arc<Self>, subtask: usize, attempt: usize) -> Arc<dyn SubtaskGateway> {
        Arc::new(RecordingGateway {
            subtask,
            attempt,
            events: Arc::clone(self),
        })
    }

    fn event_count(&self) -> usize {
        self.events.lock().unwrap().len()
    }

    fn event_count_for(&self, subtask: usize) -> usize {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.subtask == subtask)
            .count()
    }

    fn with_events_for<R>(
        &self,
        subtask: usize,
        inspect: impl FnOnce(&[(usize, &dyn Any)]) -> R,
    ) -> R {
        let events = self.events.lock().unwrap();
        let view: Vec<(usize, &dyn Any)> = events
            .iter()
            .filter(|event| event.subtask == subtask)
            .map(|event| (event.attempt, &*event.event as &dyn Any))
            .collect();
        inspect(&view)
    }
}

struct RecordingGateway {
    subtask: usize,
    attempt: usize,
    events: Arc<RecordingGateways>,
}

impl SubtaskGateway for RecordingGateway {
    fn send_event(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()> {
        self.events.events.lock().unwrap().push(SentEvent {
            subtask: self.subtask,
            attempt: self.attempt,
            event,
        });
        CompletableFuture::completed(())
    }

    fn execution(&self) -> coordination::ExecutionAttemptId {
        coordination::ExecutionAttemptId::new(self.subtask, self.attempt)
    }

    fn subtask(&self) -> usize {
        self.subtask
    }
}

// ---------------------------------------------------------------------------
// Test source and enumerators
// ---------------------------------------------------------------------------

#[derive(Default)]
pub(crate) struct EnumeratorState {
    pub(crate) splits: VecDeque<TestSplit>,
    handled_events: Vec<Box<dyn SourceEvent>>,
    successful_checkpoints: Vec<u64>,
    registered_readers: BTreeSet<usize>,
    pub(crate) started: bool,
    pub(crate) closed: bool,
    panic_on_start: bool,
    panic_on_source_event: bool,
    panic_on_close: bool,
    fail_on_checkpoint_aborted: bool,
    aborted_checkpoints: Vec<u64>,
    block_on_source_event: Option<mpsc::Receiver<()>>,
    source_event_started: Option<mpsc::Sender<()>>,
}

pub(crate) struct TestSource {
    state: Arc<Mutex<EnumeratorState>>,
    split_serializer: Arc<dyn SimpleVersionedSerializer<TestSplit> + Send + Sync>,
    checkpoint_serializer: Arc<dyn SimpleVersionedSerializer<Vec<TestSplit>> + Send + Sync>,
    create_error: Option<String>,
    create_panic: Option<String>,
}

impl TestSource {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(EnumeratorState::default())),
            split_serializer: Arc::new(TestSplitSerializer),
            checkpoint_serializer: Arc::new(TestCheckpointSerializer),
            create_error: None,
            create_panic: None,
        }
    }

    pub(crate) fn failing(error: impl Into<String>) -> Self {
        Self {
            create_error: Some(error.into()),
            ..Self::new()
        }
    }

    pub(crate) fn panicking_creation(message: impl Into<String>) -> Self {
        Self {
            create_panic: Some(message.into()),
            ..Self::new()
        }
    }

    pub(crate) fn state(&self) -> Arc<Mutex<EnumeratorState>> {
        Arc::clone(&self.state)
    }
}

impl Source for TestSource {
    type Record = usize;
    type Split = TestSplit;
    type EnumCheckpoint = Vec<TestSplit>;

    fn boundedness(&self) -> Boundedness {
        Boundedness::ContinuousUnbounded
    }

    fn create_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<Self::Split>>,
    ) -> Result<Box<dyn SplitEnumerator<Self::Split, Self::EnumCheckpoint>>, SourceError> {
        if let Some(message) = &self.create_panic {
            panic!("{message}");
        }
        if let Some(error) = &self.create_error {
            return Err(io::Error::other(error.clone()).into());
        }
        Ok(Box::new(TestingSplitEnumerator::new(
            context,
            Arc::clone(&self.state),
            Vec::new(),
        )))
    }

    fn restore_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<Self::Split>>,
        checkpoint: Self::EnumCheckpoint,
    ) -> Result<Box<dyn SplitEnumerator<Self::Split, Self::EnumCheckpoint>>, SourceError> {
        Ok(Box::new(TestingSplitEnumerator::new(
            context,
            Arc::clone(&self.state),
            checkpoint,
        )))
    }

    fn create_reader(
        &self,
        _context: std::rc::Rc<dyn SourceReaderContext>,
    ) -> Result<Box<dyn SourceReader<Self::Record, Self::Split>>, SourceError> {
        Err(io::Error::other("the coordinator test source has no reader").into())
    }

    fn split_serializer(&self) -> Arc<dyn SimpleVersionedSerializer<Self::Split> + Send + Sync> {
        Arc::clone(&self.split_serializer)
    }

    fn enumerator_checkpoint_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<Self::EnumCheckpoint> + Send + Sync> {
        Arc::clone(&self.checkpoint_serializer)
    }
}

struct TestingSplitEnumerator {
    context: Arc<dyn SplitEnumeratorContext<TestSplit>>,
    state: Arc<Mutex<EnumeratorState>>,
}

impl TestingSplitEnumerator {
    fn new(
        context: Arc<dyn SplitEnumeratorContext<TestSplit>>,
        state: Arc<Mutex<EnumeratorState>>,
        restored_splits: Vec<TestSplit>,
    ) -> Self {
        state.lock().unwrap().splits.extend(restored_splits);
        Self { context, state }
    }
}

impl SplitEnumerator<TestSplit, Vec<TestSplit>> for TestingSplitEnumerator {
    fn start(&mut self) {
        let mut state = self.state.lock().unwrap();
        if state.panic_on_start {
            drop(state);
            panic!("Artificial Exception");
        }
        state.started = true;
    }

    fn handle_split_request(&mut self, subtask_id: usize, _requester_hostname: Option<&str>) {
        let context = Arc::clone(&self.context);
        let state = Arc::clone(&self.state);
        let context_for_call = Arc::clone(&context);
        context.run_in_coordinator_thread(Box::new(move || {
            let split = state.lock().unwrap().splits.pop_front();
            match split {
                Some(split) => context_for_call.assign_split(split, subtask_id),
                None => context_for_call.signal_no_more_splits(subtask_id),
            }
        }));
    }

    fn add_splits_back(&mut self, splits: Vec<TestSplit>, _subtask_id: usize) {
        self.state.lock().unwrap().splits.extend(splits);
    }

    fn add_reader(&mut self, subtask_id: usize) {
        self.state
            .lock()
            .unwrap()
            .registered_readers
            .insert(subtask_id);
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Result<Vec<TestSplit>, SourceError> {
        Ok(self.state.lock().unwrap().splits.iter().cloned().collect())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<(), SourceError> {
        self.state
            .lock()
            .unwrap()
            .successful_checkpoints
            .push(checkpoint_id);
        Ok(())
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<(), SourceError> {
        let mut state = self.state.lock().unwrap();
        state.aborted_checkpoints.push(checkpoint_id);
        if state.fail_on_checkpoint_aborted {
            return Err(Box::new(io::Error::other("abort notification failed")));
        }
        Ok(())
    }

    fn handle_source_event(&mut self, _subtask_id: usize, source_event: Box<dyn SourceEvent>) {
        let (started, blocker) = {
            let mut state = self.state.lock().unwrap();
            if state.panic_on_source_event {
                drop(state);
                panic!("Test Error");
            }
            (
                state.source_event_started.take(),
                state.block_on_source_event.take(),
            )
        };
        if let Some(started) = started {
            started
                .send(())
                .expect("the test observes the handler start");
        }
        if let Some(blocker) = blocker {
            blocker.recv().expect("the test releases the handler");
        }
        self.state.lock().unwrap().handled_events.push(source_event);
    }

    fn close(&mut self) -> io::Result<()> {
        let should_panic = {
            let mut state = self.state.lock().unwrap();
            if state.panic_on_close {
                true
            } else {
                state.closed = true;
                false
            }
        };
        if should_panic {
            panic!("close panic");
        }
        Ok(())
    }
}

struct TestCheckpointSerializer;

impl SimpleVersionedSerializer<Vec<TestSplit>> for TestCheckpointSerializer {
    fn version(&self) -> i32 {
        0
    }

    fn serialize(&self, value: &Vec<TestSplit>) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        out.extend_from_slice(
            &i32::try_from(value.len())
                .map_err(|_| io::Error::other("split count exceeds i32"))?
                .to_be_bytes(),
        );
        for split in value {
            let id = split.split_id().as_bytes();
            out.extend_from_slice(
                &i32::try_from(id.len())
                    .map_err(|_| io::Error::other("split id exceeds i32"))?
                    .to_be_bytes(),
            );
            out.extend_from_slice(id);
        }
        Ok(out)
    }

    fn deserialize(&self, _version: i32, bytes: &[u8]) -> io::Result<Vec<TestSplit>> {
        let mut input = bytes;
        let count = read_i32(&mut input)?;
        let count = usize::try_from(count).map_err(|_| io::Error::other("negative count"))?;
        let mut splits = Vec::with_capacity(count);
        for _ in 0..count {
            let length = read_i32(&mut input)?;
            let length =
                usize::try_from(length).map_err(|_| io::Error::other("negative length"))?;
            if input.len() < length {
                return Err(io::Error::other(
                    "split id is shorter than its length field",
                ));
            }
            let (id, rest) = input.split_at(length);
            splits.push(TestSplit::new(
                String::from_utf8(id.to_vec())
                    .map_err(|_| io::Error::other("split id is not UTF-8"))?,
            ));
            input = rest;
        }
        Ok(splits)
    }
}

fn read_i32(input: &mut &[u8]) -> io::Result<i32> {
    if input.len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "not enough bytes for an i32",
        ));
    }
    let (head, rest) = input.split_at(4);
    *input = rest;
    Ok(i32::from_be_bytes([head[0], head[1], head[2], head[3]]))
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

struct Harness {
    coordinator: SourceCoordinator<TestSplit, Vec<TestSplit>, usize>,
    context: Arc<SourceCoordinatorContext<TestSplit>>,
    coordinator_executor: Arc<ManualCoordinatorExecutor>,
    worker_executor: Arc<ManualWorkerExecutor>,
    operator_context: Arc<TestOperatorContext>,
    gateways: Arc<RecordingGateways>,
    enumerator_state: Arc<Mutex<EnumeratorState>>,
    split_serializer: Arc<dyn SimpleVersionedSerializer<TestSplit> + Send + Sync>,
}

impl Harness {
    fn new() -> Self {
        Self::with_source(TestSource::new())
    }

    fn with_source(source: TestSource) -> Self {
        let operator_context = Arc::new(TestOperatorContext::new(NUM_SUBTASKS));
        let coordinator_executor = Arc::new(ManualCoordinatorExecutor::new("test-coordinator"));
        let worker_executor = Arc::new(ManualWorkerExecutor::default());
        let gateways = Arc::new(RecordingGateways::default());
        let enumerator_state = source.state();
        let split_serializer = source.split_serializer();

        let context = Arc::new(SourceCoordinatorContext::new(
            coordinator_executor.clone(),
            worker_executor.clone(),
            operator_context.clone(),
            Arc::clone(&split_serializer),
            SplitAssignmentTracker::new(),
            false,
        ));
        let coordinator = SourceCoordinator::new(OPERATOR_NAME, Arc::new(source), context.clone());

        Self {
            coordinator,
            context,
            coordinator_executor,
            worker_executor,
            operator_context,
            gateways,
            enumerator_state,
            split_serializer,
        }
    }

    fn new_coordinator(
        &self,
    ) -> (
        SourceCoordinator<TestSplit, Vec<TestSplit>, usize>,
        Arc<Mutex<EnumeratorState>>,
    ) {
        // A second coordinator shares the same operator context and executors,
        // as Flink's `getNewSourceCoordinator` shares the test fields.
        let source = TestSource::new();
        let state = source.state();
        let context = Arc::new(SourceCoordinatorContext::new(
            self.coordinator_executor.clone(),
            self.worker_executor.clone(),
            self.operator_context.clone(),
            Arc::clone(&self.split_serializer),
            SplitAssignmentTracker::new(),
            false,
        ));
        (
            SourceCoordinator::new(OPERATOR_NAME, Arc::new(source), context),
            state,
        )
    }

    fn drain(&self) {
        self.coordinator_executor.run_all();
        self.worker_executor.run_all();
        self.coordinator_executor.run_all();
    }

    /// Runs `action` on the manual coordinator executor and waits for it, so a
    /// test can call a context method that asserts the coordinator thread.
    fn on_coordinator(&self, action: impl FnOnce() + Send + 'static) {
        let (sent, received) = mpsc::channel();
        self.coordinator_executor.execute(Box::new(move || {
            action();
            sent.send(()).unwrap();
        }));
        self.coordinator_executor.run_all();
        received.recv().unwrap();
    }

    fn source_ready(&mut self) {
        self.coordinator.start().unwrap();
        self.drain();
        for subtask in 0..NUM_SUBTASKS {
            self.coordinator
                .execution_attempt_ready(subtask, 0, self.gateways.gateway(subtask, 0));
        }
        self.drain();
    }

    fn register_reader(&mut self, subtask: usize, attempt: usize) {
        self.register_reader_with_splits(subtask, attempt, Vec::new());
    }

    fn register_reader_with_splits(
        &mut self,
        subtask: usize,
        attempt: usize,
        splits: Vec<TestSplit>,
    ) {
        let event = ReaderRegistrationEvent::create(
            subtask,
            format!("location_{subtask}_{attempt}"),
            &splits,
            self.split_serializer.as_ref(),
        )
        .expect("the test splits serialize");
        self.coordinator
            .handle_event_from_operator(subtask, attempt, Box::new(event))
            .unwrap();
    }

    fn add_splits(&self, splits: impl IntoIterator<Item = usize>) {
        let mut state = self.enumerator_state.lock().unwrap();
        state
            .splits
            .extend(splits.into_iter().map(|id| TestSplit::new(id.to_string())));
    }

    fn request_split(&mut self, subtask: usize, attempt: usize) {
        self.coordinator
            .handle_event_from_operator(subtask, attempt, Box::new(RequestSplitEvent::new(None)))
            .unwrap();
    }

    fn assign_one_split(&self, subtask: usize) {
        let context = Arc::clone(&self.context);
        let state = Arc::clone(&self.enumerator_state);
        self.on_coordinator(move || {
            let split = state
                .lock()
                .unwrap()
                .splits
                .pop_front()
                .expect("the enumerator has an unassigned split");
            context.assign_split(split, subtask);
        });
    }

    fn event_count_for(&self, subtask: usize) -> usize {
        self.gateways.event_count_for(subtask)
    }

    fn is_no_more_splits_event(&self, subtask: usize, index: usize) -> bool {
        self.gateways.with_events_for(subtask, |events| {
            events[index]
                .1
                .downcast_ref::<NoMoreSplitsEvent>()
                .is_some()
        })
    }

    fn unassigned_split_ids(&self) -> BTreeSet<String> {
        self.enumerator_state
            .lock()
            .unwrap()
            .splits
            .iter()
            .map(|split| split.split_id().to_owned())
            .collect()
    }

    fn successful_checkpoints(&self) -> Vec<u64> {
        self.enumerator_state
            .lock()
            .unwrap()
            .successful_checkpoints
            .clone()
    }

    fn add_split_ids(&self, subtask: usize) -> Vec<Vec<String>> {
        self.gateways.with_events_for(subtask, |events| {
            events
                .iter()
                .filter_map(|(_, event)| event.downcast_ref::<AddSplitEvent>())
                .map(|event| {
                    event
                        .splits()
                        .iter()
                        .map(|serialized| {
                            self.split_serializer
                                .deserialize(event.serializer_version(), serialized)
                                .expect("the split is well-formed")
                                .split_id()
                                .to_owned()
                        })
                        .collect()
                })
                .collect()
        })
    }
}

// ---------------------------------------------------------------------------
// Context tests
// ---------------------------------------------------------------------------

#[test]
fn context_registers_readers_and_sends_them_to_the_enumerator() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness.register_reader(0, 0);
    harness.register_reader(1, 0);
    harness.drain();

    let readers = harness.context.registered_readers();
    assert_eq!(readers[&0], ReaderInfo::new(0, "location_0_0".to_owned()));
    assert_eq!(readers[&1], ReaderInfo::new(1, "location_1_0".to_owned()));
    assert_eq!(
        harness
            .enumerator_state
            .lock()
            .unwrap()
            .registered_readers
            .iter()
            .copied()
            .collect::<Vec<_>>(),
        vec![0, 1]
    );

    // Reset subtask 1 and re-register attempt 1 with a reported split.
    harness.coordinator.subtask_reset(1, Some(1));
    harness.register_reader_with_splits(1, 1, vec![TestSplit::new("1")]);
    harness.drain();
    assert_eq!(
        harness.context.registered_readers()[&1],
        ReaderInfo::create_reader_info(1, "location_1_1".to_owned(), vec![TestSplit::new("1")])
    );
}

#[test]
fn context_task_failure_unregisters_the_reader() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness.register_reader(0, 0);
    harness.register_reader(1, 0);
    harness.register_reader(2, 0);
    harness.drain();

    harness.coordinator.execution_attempt_failed(0, 0, None);
    harness.drain();

    let readers = harness.context.registered_readers();
    assert_eq!(readers.len(), 2);
    assert_eq!(readers[&1], ReaderInfo::new(1, "location_1_0".to_owned()));
    assert_eq!(readers[&2], ReaderInfo::new(2, "location_2_0".to_owned()));
}

#[test]
fn context_unregistering_an_unregistered_reader_is_a_no_op() {
    let harness = Harness::new();
    harness.context.unregister_source_reader(0, 0);
}

#[test]
fn context_assigns_splits_from_the_coordinator_thread() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness.register_reader(0, 0);
    harness.register_reader(1, 0);
    harness.register_reader(2, 0);
    harness.drain();

    let context = Arc::clone(&harness.context);
    let assignment = crate::test_utils::splits_assignment(2, 0);
    harness.on_coordinator(move || context.assign_splits(assignment));

    harness.context.with_assignment_tracker(|tracker| {
        assert_eq!(
            tracker.uncheckpointed_assignments()[&0]
                .iter()
                .map(|split| split.split_id())
                .collect::<Vec<_>>(),
            vec!["0"]
        );
        assert_eq!(
            tracker.uncheckpointed_assignments()[&1]
                .iter()
                .map(|split| split.split_id())
                .collect::<Vec<_>>(),
            vec!["1", "2"]
        );
    });
    assert_eq!(harness.gateways.event_count(), 2);
    assert_eq!(harness.add_split_ids(0), vec![vec!["0".to_owned()]]);
}

#[test]
fn context_assigns_splits_from_an_external_thread() {
    let operator_context = Arc::new(TestOperatorContext::new(NUM_SUBTASKS));
    let executor = ThreadCoordinatorExecutor::new("thread-coordinator");
    let worker = Arc::new(ManualWorkerExecutor::default());
    let context = Arc::new(SourceCoordinatorContext::new(
        executor.clone(),
        worker,
        operator_context,
        Arc::new(TestSplitSerializer),
        SplitAssignmentTracker::new(),
        false,
    ));

    // Register readers directly so no SplitEnumerator is required. The gateway
    // registration must run on the coordinator thread.
    let gateways = Arc::new(RecordingGateways::default());
    let context_for_registration = Arc::clone(&context);
    let gateways_for_registration = Arc::clone(&gateways);
    let (sent, received) = mpsc::channel();
    executor.execute(Box::new(move || {
        context_for_registration.register_source_reader(
            0,
            0,
            "location_0_0".to_owned(),
            Vec::new(),
        );
        context_for_registration.register_source_reader(
            1,
            0,
            "location_1_0".to_owned(),
            Vec::new(),
        );
        for subtask in 0..2 {
            context_for_registration.attempt_ready(gateways_for_registration.gateway(subtask, 0));
        }
        sent.send(()).unwrap();
    }));
    received.recv().unwrap();

    context.assign_splits(crate::test_utils::splits_assignment(2, 0));

    assert_eq!(
        context.registered_readers()[&0],
        ReaderInfo::new(0, "location_0_0".to_owned())
    );
    assert_eq!(gateways.event_count(), 2);
}

#[test]
#[should_panic(expected = "Cannot assign splits [\"0\"] to subtask 2")]
fn context_rejects_splits_for_an_unregistered_reader() {
    let harness = Harness::new();
    let context = Arc::clone(&harness.context);
    let assignment = SplitsAssignment::single(TestSplit::new("0"), 2);
    harness.on_coordinator(move || context.assign_splits(assignment));
}

#[test]
fn context_recovers_after_a_panic_while_holding_the_state_lock() {
    let harness = Harness::new();
    // Initialize the lazy state so the post-panic reads exercise it.
    assert!(!harness.context.has_no_more_splits(0));

    let outcome = catch_unwind(AssertUnwindSafe(|| {
        harness
            .context
            .with_assignment_tracker(|_| panic!("context state panic"));
    }));
    assert!(outcome.is_err(), "the inspection helper must propagate");

    // The old `.expect` would have panicked here with the poison error; the
    // recovered guard keeps failover and close usable after a connector panic.
    assert!(!harness.context.has_no_more_splits(0));
    assert!(harness.context.registered_readers().is_empty());
}

#[test]
fn context_uncaught_runnable_fails_the_job() {
    let harness = Harness::new();
    harness
        .context
        .run_in_coordinator_thread(Box::new(|| panic!("Artificial Exception")));
    assert!(harness.operator_context.failure().is_none());
    harness.drain();
    assert!(
        harness
            .operator_context
            .failure()
            .is_some_and(|failure| failure.contains("Artificial Exception"))
    );
}

#[test]
fn context_async_error_after_close_does_not_fail_the_job() {
    let harness = Harness::new();
    harness.context.call_async_boxed(
        Box::new(|| Err(io::Error::other("Artificial Exception"))),
        Box::new(|result| {
            assert!(result.is_err());
            panic!("the handler fails after close");
        }),
    );

    harness.worker_executor.run_all();
    harness.context.close();
    harness.coordinator_executor.run_all();

    assert!(harness.operator_context.failure().is_none());
}

#[test]
fn context_call_async_runs_the_callable_on_the_worker_and_the_handler_on_the_coordinator() {
    let harness = Harness::new();
    let value = Arc::new(Mutex::new(None));
    let value_for_handler = Arc::clone(&value);
    harness.context.call_async_boxed(
        Box::new(|| Ok(Box::new(42usize) as Box<dyn Any + Send>)),
        Box::new(move |result| {
            let result = result.expect("the callable succeeds");
            *value_for_handler.lock().unwrap() =
                Some(*result.downcast::<usize>().expect("the typed result"));
        }),
    );

    // The callable has not run yet.
    assert!(value.lock().unwrap().is_none());
    harness.worker_executor.run_all();
    // The handler has been queued on the coordinator executor.
    assert!(value.lock().unwrap().is_none());
    harness.coordinator_executor.run_all();
    assert_eq!(*value.lock().unwrap(), Some(42));
}

#[test]
fn context_signal_no_more_splits_sends_the_event() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness.register_reader(0, 0);
    harness.drain();

    let context = Arc::clone(&harness.context);
    harness.on_coordinator(move || context.signal_no_more_splits(0));
    assert!(harness.context.has_no_more_splits(0));
    assert!(!harness.context.has_no_more_splits(1));
    harness.gateways.with_events_for(0, |events| {
        assert_eq!(events.len(), 1);
        assert!(events[0].1.downcast_ref::<NoMoreSplitsEvent>().is_some());
    });
}

// ---------------------------------------------------------------------------
// Coordinator tests
// ---------------------------------------------------------------------------

#[test]
fn coordinator_rejects_calls_before_start() {
    let mut harness = Harness::new();
    type CoordinatorCall = Box<dyn FnMut(&mut SourceCoordinator<TestSplit, Vec<TestSplit>, usize>)>;
    let calls: Vec<CoordinatorCall> = vec![
        Box::new(|coordinator: &mut SourceCoordinator<_, _, _>| {
            coordinator.notify_checkpoint_complete(100);
        }),
        Box::new(|coordinator: &mut SourceCoordinator<_, _, _>| {
            coordinator
                .handle_event_from_operator(0, 0, Box::new(RequestSplitEvent::new(None)))
                .unwrap();
        }),
        Box::new(|coordinator: &mut SourceCoordinator<_, _, _>| {
            coordinator.execution_attempt_failed(0, 0, None);
        }),
        Box::new(|coordinator: &mut SourceCoordinator<_, _, _>| {
            coordinator
                .checkpoint_coordinator(100, CompletableFuture::new())
                .unwrap();
        }),
    ];
    for mut call in calls {
        let outcome = catch_unwind(AssertUnwindSafe(|| call(&mut harness.coordinator)));
        let payload = outcome.expect_err("the call must fail before start");
        let message = if let Some(message) = payload.downcast_ref::<&str>() {
            (*message).to_owned()
        } else if let Some(message) = payload.downcast_ref::<String>() {
            message.clone()
        } else {
            String::new()
        };
        assert!(
            message.contains("The coordinator has not started yet."),
            "{message}"
        );
    }
}

#[test]
#[should_panic(expected = "The coordinator can only be reset if it was not yet started")]
fn coordinator_rejects_reset_after_start() {
    let mut harness = Harness::new();
    harness.coordinator.start().unwrap();
    harness
        .coordinator
        .reset_to_checkpoint(Some(0), None)
        .unwrap();
}

#[test]
fn coordinator_starts_the_enumerator() {
    let mut harness = Harness::new();
    harness.coordinator.start().unwrap();
    harness.drain();
    assert!(harness.enumerator_state.lock().unwrap().started);
    assert!(harness.coordinator.has_enumerator());
}

#[test]
fn coordinator_close_closes_the_enumerator_and_context() {
    let mut harness = Harness::new();
    harness.coordinator.start().unwrap();
    harness.coordinator.close().unwrap();
    assert!(harness.enumerator_state.lock().unwrap().closed);
    assert!(harness.context.is_closed());
}

#[test]
fn coordinator_close_without_start_closes_only_the_context() {
    let mut harness = Harness::new();
    harness.coordinator.close().unwrap();
    assert!(harness.context.is_closed());
}

#[test]
fn coordinator_delivers_source_events_to_the_enumerator() {
    struct Payload;
    let mut harness = Harness::new();
    harness.source_ready();
    harness
        .coordinator
        .handle_event_from_operator(0, 0, Box::new(SourceEventWrapper::new(Box::new(Payload))))
        .unwrap();
    harness.drain();
    let state = harness.enumerator_state.lock().unwrap();
    assert_eq!(state.handled_events.len(), 1);
    let event: &dyn Any = &*state.handled_events[0];
    assert!(event.downcast_ref::<Payload>().is_some());
}

#[test]
fn coordinator_checkpoints_and_restores_the_enumerator() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness.add_splits(0..6);
    harness.register_reader(0, 0);
    harness.drain();
    harness.assign_one_split(0);
    harness.assign_one_split(0);

    let checkpoint = CompletableFuture::new();
    harness
        .coordinator
        .checkpoint_coordinator(100, checkpoint.clone())
        .unwrap();
    harness.drain();
    let bytes = checkpoint
        .get_timeout(Duration::from_secs(10))
        .expect("the checkpoint completes");

    let (mut restored, restored_state) = harness.new_coordinator();
    restored
        .reset_to_checkpoint(Some(100), Some(&bytes))
        .unwrap();
    let restored_splits: BTreeSet<String> = restored_state
        .lock()
        .unwrap()
        .splits
        .iter()
        .map(|split| split.split_id().to_owned())
        .collect();
    assert_eq!(
        restored_splits,
        BTreeSet::from([
            "2".to_owned(),
            "3".to_owned(),
            "4".to_owned(),
            "5".to_owned()
        ])
    );
    assert!(
        restored.context().registered_readers().is_empty(),
        "registered readers are not restored from a checkpoint"
    );
}

#[test]
fn coordinator_subtask_failure_reverts_uncompleted_assignments() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness.add_splits(0..6);
    harness.register_reader(0, 0);
    harness.drain();
    harness.assign_one_split(0);
    harness.assign_one_split(0);
    let first = CompletableFuture::new();
    harness
        .coordinator
        .checkpoint_coordinator(100, first)
        .unwrap();
    harness.drain();

    harness.add_splits([6]);
    harness.assign_one_split(0);
    let second = CompletableFuture::new();
    harness
        .coordinator
        .checkpoint_coordinator(101, second)
        .unwrap();
    harness.drain();

    assert_eq!(harness.unassigned_split_ids().len(), 4);
    harness.context.with_assignment_tracker(|tracker| {
        assert!(tracker.uncheckpointed_assignments().is_empty());
        assert_eq!(
            tracker.assignments_at_checkpoint(100).unwrap()[&0]
                .iter()
                .map(|split| split.split_id())
                .collect::<Vec<_>>(),
            vec!["0", "1"]
        );
        assert_eq!(
            tracker.assignments_at_checkpoint(101).unwrap()[&0]
                .iter()
                .map(|split| split.split_id())
                .collect::<Vec<_>>(),
            vec!["2"]
        );
    });

    harness.coordinator.execution_attempt_failed(0, 0, None);
    harness.coordinator.subtask_reset(0, Some(99));
    harness.drain();

    assert!(!harness.context.registered_readers().contains_key(&0));
    harness.context.with_assignment_tracker(|tracker| {
        for checkpoint in tracker.checkpoint_ids() {
            assert!(
                !tracker
                    .assignments_at_checkpoint(checkpoint)
                    .unwrap()
                    .contains_key(&0)
            );
        }
        assert!(!tracker.uncheckpointed_assignments().contains_key(&0));
    });
    assert_eq!(harness.unassigned_split_ids().len(), 7);
}

#[test]
fn coordinator_failed_subtask_keeps_completed_checkpoint() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness.add_splits(0..6);
    harness.register_reader(0, 0);
    harness.drain();
    harness.assign_one_split(0);
    harness.assign_one_split(0);

    let checkpoint = CompletableFuture::new();
    harness
        .coordinator
        .checkpoint_coordinator(100, checkpoint)
        .unwrap();
    harness.drain();
    harness.coordinator.notify_checkpoint_complete(100);
    harness.coordinator.execution_attempt_failed(0, 0, None);
    harness.drain();

    assert_eq!(harness.successful_checkpoints(), vec![100]);
    assert!(!harness.context.registered_readers().contains_key(&0));
    assert_eq!(harness.unassigned_split_ids().len(), 4);
    harness.context.with_assignment_tracker(|tracker| {
        assert!(!tracker.uncheckpointed_assignments().contains_key(&0));
        assert_eq!(tracker.checkpoint_ids().count(), 0);
    });
}

/// Flink's `notifyCheckpointAborted` throws; the coordinator runs it in the event loop
/// as "calling notifyCheckpointAborted()" and fails the job when it does.
#[test]
fn coordinator_fails_the_job_when_the_enumerator_rejects_an_abort_notification() {
    let mut harness = Harness::new();
    harness
        .enumerator_state
        .lock()
        .unwrap()
        .fail_on_checkpoint_aborted = true;
    harness.source_ready();
    harness.coordinator.notify_checkpoint_aborted(7);
    harness.drain();

    assert_eq!(
        harness.enumerator_state.lock().unwrap().aborted_checkpoints,
        vec![7]
    );
    let failure = harness.operator_context.failure().expect("the job failed");
    assert!(
        failure.contains("calling notifyCheckpointAborted()"),
        "{failure}"
    );
}

#[test]
fn coordinator_fails_the_job_when_the_enumerator_start_panics() {
    let mut harness = Harness::new();
    harness.enumerator_state.lock().unwrap().panic_on_start = true;
    harness.coordinator.start().unwrap();
    harness.drain();
    let failure = harness.operator_context.failure().expect("the job failed");
    assert!(failure.contains("Artificial Exception"), "{failure}");
}

#[test]
fn coordinator_fails_the_job_when_enumerator_creation_fails() {
    let mut harness = Harness::with_source(TestSource::failing("Artificial Exception"));
    harness.coordinator.start().unwrap();
    let failure = harness.operator_context.failure().expect("the job failed");
    assert!(failure.contains("Artificial Exception"), "{failure}");
}

#[test]
fn coordinator_fails_the_job_when_the_enumerator_panics() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness
        .enumerator_state
        .lock()
        .unwrap()
        .panic_on_source_event = true;
    harness
        .coordinator
        .handle_event_from_operator(1, 0, Box::new(SourceEventWrapper::new(Box::new(()))))
        .unwrap();
    harness.drain();
    let failure = harness.operator_context.failure().expect("the job failed");
    assert!(failure.contains("Test Error"), "{failure}");
}

#[test]
fn coordinator_stays_closable_after_an_enumerator_panic() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness
        .enumerator_state
        .lock()
        .unwrap()
        .panic_on_source_event = true;
    harness
        .coordinator
        .handle_event_from_operator(1, 0, Box::new(SourceEventWrapper::new(Box::new(()))))
        .unwrap();
    harness.drain();
    assert!(harness.operator_context.failure().is_some());

    // The panicking action must not poison the coordinator state: close still
    // closes the enumerator and the context.
    harness.coordinator.close().unwrap();
    assert!(harness.enumerator_state.lock().unwrap().closed);
    assert!(harness.context.is_closed());
}

#[test]
fn coordinator_subtask_restart_can_request_splits_again() {
    let mut harness = Harness::new();
    harness.coordinator.start().unwrap();
    harness.drain();
    harness.add_splits(0..2);

    harness
        .coordinator
        .execution_attempt_ready(0, 0, harness.gateways.gateway(0, 0));
    harness.register_reader(0, 0);
    harness.drain();

    harness.request_split(0, 0);
    harness.drain();
    assert_eq!(harness.event_count_for(0), 1);
    harness.request_split(0, 0);
    harness.drain();
    assert_eq!(harness.event_count_for(0), 2);

    let checkpoint = CompletableFuture::new();
    harness
        .coordinator
        .checkpoint_coordinator(100, checkpoint)
        .unwrap();
    harness.drain();

    harness.request_split(0, 0);
    harness.drain();
    assert_eq!(harness.event_count_for(0), 3);
    assert!(harness.is_no_more_splits_event(0, 2));
    assert!(harness.unassigned_split_ids().is_empty());

    harness.coordinator.execution_attempt_failed(0, 0, None);
    harness.coordinator.subtask_reset(0, Some(99));
    harness.drain();
    assert_eq!(harness.unassigned_split_ids().len(), 2);

    harness
        .coordinator
        .execution_attempt_ready(0, 1, harness.gateways.gateway(0, 1));
    harness.register_reader(0, 1);
    harness.drain();
    harness.request_split(0, 1);
    harness.drain();
    assert_eq!(harness.event_count_for(0), 4);
    harness.request_split(0, 1);
    harness.drain();
    assert_eq!(harness.event_count_for(0), 5);
    harness.request_split(0, 1);
    harness.drain();
    assert_eq!(harness.event_count_for(0), 6);
    assert!(harness.is_no_more_splits_event(0, 5));

    assert_eq!(
        harness.add_split_ids(0),
        vec![
            vec!["0".to_owned()],
            vec!["1".to_owned()],
            vec!["0".to_owned()],
            vec!["1".to_owned()],
        ]
    );
}

#[test]
fn coordinator_reads_serde_version_zero_checkpoints() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness.add_splits(0..6);

    let splits: Vec<TestSplit> = harness
        .unassigned_split_ids()
        .into_iter()
        .map(TestSplit::new)
        .collect();
    let serialized = TestCheckpointSerializer
        .serialize(&splits)
        .expect("the test checkpoint serializes");
    let mut bytes = Vec::new();
    bytes.extend_from_slice(
        &crate::source::tracker::SourceCoordinatorSerdeUtils::VERSION_0.to_be_bytes(),
    );
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&(serialized.len() as i32).to_be_bytes());
    bytes.extend_from_slice(&serialized);
    // Version 0 wrote the number of readers, then the assignment tracker's
    // split-serializer version and checkpoint count.
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());

    let (mut restored, restored_state) = harness.new_coordinator();
    restored
        .reset_to_checkpoint(Some(15213), Some(&bytes))
        .unwrap();
    let restored_splits: BTreeSet<String> = restored_state
        .lock()
        .unwrap()
        .splits
        .iter()
        .map(|split| split.split_id().to_owned())
        .collect();
    assert_eq!(
        restored_splits,
        BTreeSet::from([
            "0".to_owned(),
            "1".to_owned(),
            "2".to_owned(),
            "3".to_owned(),
            "4".to_owned(),
            "5".to_owned()
        ])
    );
    assert!(restored.context().registered_readers().is_empty());
}

#[test]
fn coordinator_rejects_unknown_operator_events() {
    let mut harness = Harness::new();
    harness.source_ready();
    struct Unknown;
    harness
        .coordinator
        .handle_event_from_operator(0, 0, Box::new(Unknown))
        .unwrap();
    harness.drain();
    let failure = harness.operator_context.failure().expect("the job failed");
    assert!(failure.contains("Unrecognized Operator Event"), "{failure}");
}

// ---------------------------------------------------------------------------
// Redistribution tests (Flink `MockSplitEnumerator`)
// ---------------------------------------------------------------------------

struct MockSource;

impl Source for MockSource {
    type Record = usize;
    type Split = TestSplit;
    type EnumCheckpoint = Vec<TestSplit>;

    fn boundedness(&self) -> Boundedness {
        Boundedness::ContinuousUnbounded
    }

    fn create_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<Self::Split>>,
    ) -> Result<Box<dyn SplitEnumerator<Self::Split, Self::EnumCheckpoint>>, SourceError> {
        Ok(Box::new(MockSplitEnumerator::new(context)))
    }

    fn restore_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<Self::Split>>,
        _checkpoint: Self::EnumCheckpoint,
    ) -> Result<Box<dyn SplitEnumerator<Self::Split, Self::EnumCheckpoint>>, SourceError> {
        Ok(Box::new(MockSplitEnumerator::new(context)))
    }

    fn create_reader(
        &self,
        _context: std::rc::Rc<dyn SourceReaderContext>,
    ) -> Result<Box<dyn SourceReader<Self::Record, Self::Split>>, SourceError> {
        Err(io::Error::other("the redistribution test source has no reader").into())
    }

    fn split_serializer(&self) -> Arc<dyn SimpleVersionedSerializer<Self::Split> + Send + Sync> {
        Arc::new(TestSplitSerializer)
    }

    fn enumerator_checkpoint_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<Self::EnumCheckpoint> + Send + Sync> {
        Arc::new(TestCheckpointSerializer)
    }
}

struct MockSplitEnumerator {
    context: Arc<dyn SplitEnumeratorContext<TestSplit>>,
    pending: BTreeMap<usize, Vec<TestSplit>>,
    global: BTreeSet<String>,
}

impl MockSplitEnumerator {
    fn new(context: Arc<dyn SplitEnumeratorContext<TestSplit>>) -> Self {
        Self {
            context,
            pending: BTreeMap::new(),
            global: BTreeSet::new(),
        }
    }

    fn assign_all_splits(&mut self) {
        let readers = self.context.registered_readers();
        let mut assignment = BTreeMap::new();
        for (subtask, splits) in &self.pending {
            if readers.contains_key(subtask) {
                assignment.insert(*subtask, splits.clone());
            }
        }
        self.pending
            .retain(|subtask, _| !assignment.contains_key(subtask));
        self.context
            .assign_splits(SplitsAssignment::new(assignment));
    }

    fn put_pending_assignments(&mut self, subtask: usize, splits: Vec<TestSplit>) {
        for split in &splits {
            self.global.insert(split.split_id().to_owned());
        }
        self.pending.entry(subtask).or_default().extend(splits);
    }

    fn recalculate_assignments(&mut self, splits: Vec<TestSplit>) {
        let parallelism = self.context.current_parallelism();
        for split in splits {
            let subtask = split
                .split_id()
                .parse::<usize>()
                .expect("the test split id is numeric")
                % parallelism;
            self.put_pending_assignments(subtask, vec![split]);
        }
    }
}

impl SplitEnumerator<TestSplit, Vec<TestSplit>> for MockSplitEnumerator {
    fn start(&mut self) {}

    fn handle_split_request(&mut self, _subtask_id: usize, _requester_hostname: Option<&str>) {}

    fn add_splits_back(&mut self, splits: Vec<TestSplit>, subtask_id: usize) {
        self.put_pending_assignments(subtask_id, splits);
    }

    fn add_reader(&mut self, subtask_id: usize) {
        let reported = self
            .context
            .registered_readers()
            .get(&subtask_id)
            .map(|reader| reader.reported_splits_on_registration().to_vec())
            .unwrap_or_default();
        let mut redistributed = Vec::new();
        for split in reported {
            if !self.global.contains(split.split_id()) {
                redistributed.push(split);
            }
        }
        self.recalculate_assignments(redistributed);
        self.assign_all_splits();
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Result<Vec<TestSplit>, SourceError> {
        Ok(self.pending.values().flatten().cloned().collect())
    }

    fn notify_checkpoint_complete(&mut self, _checkpoint_id: u64) -> Result<(), SourceError> {
        Ok(())
    }

    fn handle_source_event(&mut self, _subtask_id: usize, _source_event: Box<dyn SourceEvent>) {}

    fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct MockHarness {
    coordinator: SourceCoordinator<TestSplit, Vec<TestSplit>, usize>,
    coordinator_executor: Arc<ManualCoordinatorExecutor>,
    worker_executor: Arc<ManualWorkerExecutor>,
    operator_context: Arc<TestOperatorContext>,
    gateways: Arc<RecordingGateways>,
    split_serializer: Arc<dyn SimpleVersionedSerializer<TestSplit> + Send + Sync>,
}

impl MockHarness {
    fn new() -> Self {
        let operator_context = Arc::new(TestOperatorContext::new(NUM_SUBTASKS));
        let coordinator_executor = Arc::new(ManualCoordinatorExecutor::new("test-coordinator"));
        let worker_executor = Arc::new(ManualWorkerExecutor::default());
        let gateways = Arc::new(RecordingGateways::default());
        let split_serializer: Arc<dyn SimpleVersionedSerializer<TestSplit> + Send + Sync> =
            Arc::new(TestSplitSerializer);
        let context = Arc::new(SourceCoordinatorContext::new(
            coordinator_executor.clone(),
            worker_executor.clone(),
            operator_context.clone(),
            Arc::clone(&split_serializer),
            SplitAssignmentTracker::new(),
            false,
        ));
        let coordinator = SourceCoordinator::new(OPERATOR_NAME, Arc::new(MockSource), context);
        Self {
            coordinator,
            coordinator_executor,
            worker_executor,
            operator_context,
            gateways,
            split_serializer,
        }
    }

    fn drain(&self) {
        self.coordinator_executor.run_all();
        self.worker_executor.run_all();
        self.coordinator_executor.run_all();
    }

    fn source_ready(&mut self) {
        self.coordinator.start().unwrap();
        self.drain();
        for subtask in 0..NUM_SUBTASKS {
            self.coordinator
                .execution_attempt_ready(subtask, 0, self.gateways.gateway(subtask, 0));
        }
        self.drain();
    }

    fn register_reader_with_splits(
        &mut self,
        subtask: usize,
        attempt: usize,
        splits: Vec<TestSplit>,
    ) {
        let event = ReaderRegistrationEvent::create(
            subtask,
            format!("location_{subtask}_{attempt}"),
            &splits,
            self.split_serializer.as_ref(),
        )
        .expect("the test splits serialize");
        self.coordinator
            .handle_event_from_operator(subtask, attempt, Box::new(event))
            .unwrap();
    }

    fn check_add_split_events(&self, expected: [usize; NUM_SUBTASKS]) {
        for (subtask, expected_count) in expected.iter().enumerate() {
            let events = self.gateways.with_events_for(subtask, |events| {
                events
                    .iter()
                    .map(|(_, event)| {
                        event
                            .downcast_ref::<AddSplitEvent>()
                            .expect("every expected event is an AddSplitEvent")
                            .splits()
                            .len()
                    })
                    .collect::<Vec<_>>()
            });
            assert_eq!(events.len(), *expected_count, "subtask {subtask}");
            assert!(
                events.iter().all(|count| *count == 1),
                "every AddSplitEvent carries one split, got {events:?}"
            );
        }
    }
}

#[test]
fn coordinator_does_not_redistribute_duplicate_reported_splits() {
    let mut harness = MockHarness::new();
    harness.source_ready();
    let splits = vec![
        TestSplit::new("0"),
        TestSplit::new("1"),
        TestSplit::new("2"),
    ];
    harness.register_reader_with_splits(0, 0, splits.clone());
    harness.register_reader_with_splits(1, 0, Vec::new());
    harness.register_reader_with_splits(2, 0, Vec::new());
    harness.drain();
    harness.check_add_split_events([1, 1, 1]);

    // Duplicate registration is rejected and no splits are sent again.
    harness.register_reader_with_splits(0, 0, splits);
    harness.drain();
    let failure = harness
        .operator_context
        .failure()
        .expect("duplicate reader registration fails the job");
    assert!(failure.contains("already exists"), "{failure}");
    harness.check_add_split_events([1, 1, 1]);
}

#[test]
fn coordinator_redistributes_splits_before_any_checkpoint() {
    let mut harness = MockHarness::new();
    harness.source_ready();
    let splits = vec![
        TestSplit::new("0"),
        TestSplit::new("1"),
        TestSplit::new("2"),
    ];
    harness.register_reader_with_splits(0, 0, splits.clone());
    harness.register_reader_with_splits(1, 0, Vec::new());
    harness.register_reader_with_splits(2, 0, Vec::new());
    harness.drain();
    harness.check_add_split_events([1, 1, 1]);

    harness.coordinator.subtask_reset(0, Some(0));
    harness
        .coordinator
        .execution_attempt_ready(0, 1, harness.gateways.gateway(0, 1));
    harness.register_reader_with_splits(0, 1, splits);
    harness.drain();
    harness.check_add_split_events([2, 1, 1]);
}

#[test]
fn coordinator_redistributes_splits_after_a_checkpoint() {
    let mut harness = MockHarness::new();
    harness.source_ready();
    let splits = vec![
        TestSplit::new("0"),
        TestSplit::new("1"),
        TestSplit::new("2"),
    ];
    harness.register_reader_with_splits(0, 0, splits.clone());
    harness.register_reader_with_splits(1, 0, Vec::new());
    harness.register_reader_with_splits(2, 0, Vec::new());
    harness.drain();
    harness.check_add_split_events([1, 1, 1]);

    let checkpoint = CompletableFuture::new();
    harness
        .coordinator
        .checkpoint_coordinator(1, checkpoint)
        .unwrap();
    harness.drain();

    harness.coordinator.subtask_reset(0, Some(0));
    harness
        .coordinator
        .execution_attempt_ready(0, 1, harness.gateways.gateway(0, 1));
    harness.register_reader_with_splits(0, 1, vec![TestSplit::new("0")]);
    harness.drain();
    harness.check_add_split_events([2, 1, 1]);
}

struct ThreadHarness {
    coordinator: SourceCoordinator<TestSplit, Vec<TestSplit>, usize>,
    context: Arc<SourceCoordinatorContext<TestSplit>>,
    executor: Arc<ThreadCoordinatorExecutor>,
    state: Arc<Mutex<EnumeratorState>>,
}

impl ThreadHarness {
    fn new(source: TestSource) -> Self {
        let operator_context = Arc::new(TestOperatorContext::new(NUM_SUBTASKS));
        let executor = ThreadCoordinatorExecutor::new("thread-coordinator");
        let worker = Arc::new(ManualWorkerExecutor::default());
        let state = source.state();
        let split_serializer = source.split_serializer();
        let context = Arc::new(SourceCoordinatorContext::new(
            executor.clone(),
            worker,
            operator_context,
            split_serializer,
            SplitAssignmentTracker::new(),
            false,
        ));
        let coordinator = SourceCoordinator::new(OPERATOR_NAME, Arc::new(source), context.clone());
        Self {
            coordinator,
            context,
            executor,
            state,
        }
    }

    /// Queues a marker and waits for it, so all earlier executor work finished.
    fn sync(&self) {
        let (sent, received) = mpsc::channel();
        self.executor.execute(Box::new(move || {
            sent.send(()).unwrap();
        }));
        received
            .recv_timeout(Duration::from_secs(5))
            .expect("the coordinator executor makes progress");
    }
}

#[test]
fn context_rejects_splits_for_an_unregistered_reader_from_another_thread() {
    let operator_context = Arc::new(TestOperatorContext::new(NUM_SUBTASKS));
    let executor = ThreadCoordinatorExecutor::new("thread-coordinator");
    let worker = Arc::new(ManualWorkerExecutor::default());
    let gateways = Arc::new(RecordingGateways::default());
    let context = Arc::new(SourceCoordinatorContext::new(
        executor.clone(),
        worker,
        operator_context,
        Arc::new(TestSplitSerializer),
        SplitAssignmentTracker::new(),
        false,
    ));

    let context_for_registration = Arc::clone(&context);
    let gateways_for_registration = Arc::clone(&gateways);
    let (sent, received) = mpsc::channel();
    executor.execute(Box::new(move || {
        context_for_registration.register_source_reader(
            0,
            0,
            "location_0_0".to_owned(),
            Vec::new(),
        );
        context_for_registration.register_source_reader(
            1,
            0,
            "location_1_0".to_owned(),
            Vec::new(),
        );
        for subtask in 0..2 {
            context_for_registration.attempt_ready(gateways_for_registration.gateway(subtask, 0));
        }
        sent.send(()).unwrap();
    }));
    received
        .recv_timeout(Duration::from_secs(5))
        .expect("the coordinator executor registers the readers");

    let outcome = catch_unwind(AssertUnwindSafe(|| {
        context.assign_splits(SplitsAssignment::single(TestSplit::new("x"), 2));
    }));
    let payload = outcome.expect_err("the off-thread assignment must fail");
    let message = if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        String::new()
    };
    assert!(
        message.contains("Cannot assign splits [\"x\"] to subtask 2"),
        "{message}"
    );
    assert!(
        message.contains("the subtask is not registered"),
        "{message}"
    );
}

#[test]
fn context_sends_custom_events_to_a_reader() {
    struct CustomEvent;
    let mut harness = Harness::new();
    harness.source_ready();
    harness.register_reader(0, 0);
    harness.drain();

    let context = Arc::clone(&harness.context);
    harness.on_coordinator(move || {
        context.send_event_to_source_reader(0, Box::new(CustomEvent));
    });
    harness.gateways.with_events_for(0, |events| {
        assert_eq!(events.len(), 1);
        let wrapper = events[0]
            .1
            .downcast_ref::<SourceEventWrapper>()
            .expect("the context wraps the connector event");
        let payload: &dyn Any = wrapper.source_event();
        assert!(
            payload.downcast_ref::<CustomEvent>().is_some(),
            "the connector payload crosses the gateway"
        );
    });

    let context = Arc::clone(&harness.context);
    harness.on_coordinator(move || {
        context.send_event_to_source_reader_attempt(0, 0, Box::new(CustomEvent));
    });
    harness.gateways.with_events_for(0, |events| {
        assert_eq!(events.len(), 2);
        assert!(events[1].1.downcast_ref::<SourceEventWrapper>().is_some());
    });
}

#[test]
#[should_panic(expected = "must invoke send_event_to_source_reader_attempt")]
fn context_rejects_attemptless_events_when_attempts_are_supported() {
    let executor = Arc::new(ManualCoordinatorExecutor::new("test-coordinator"));
    let worker = Arc::new(ManualWorkerExecutor::default());
    let context = SourceCoordinatorContext::new(
        executor,
        worker,
        Arc::new(TestOperatorContext::new(NUM_SUBTASKS)),
        Arc::new(TestSplitSerializer),
        SplitAssignmentTracker::new(),
        true,
    );
    context.send_event_to_source_reader(0, Box::new(()));
}

#[test]
fn coordinator_close_racing_an_in_flight_action_still_closes_the_enumerator() {
    let mut harness = ThreadHarness::new(TestSource::new());
    let (started_sender, started_receiver) = mpsc::channel();
    let (release_sender, release_receiver) = mpsc::channel();
    {
        let mut state = harness.state.lock().unwrap();
        state.source_event_started = Some(started_sender);
        state.block_on_source_event = Some(release_receiver);
    }

    harness.coordinator.start().unwrap();
    harness.sync();
    harness
        .coordinator
        .handle_event_from_operator(0, 0, Box::new(SourceEventWrapper::new(Box::new(()))))
        .unwrap();
    started_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("the event action holds the enumerator");

    // `close` cannot take the enumerator while the action holds it.
    harness.coordinator.close().unwrap();
    assert!(harness.context.is_closed());

    release_sender.send(()).unwrap();
    harness.sync();
    // The action closes the enumerator on its way out because close ran first.
    assert!(harness.state.lock().unwrap().closed);
}

#[test]
fn coordinator_swallows_a_panicking_enumerator_close() {
    let mut harness = Harness::new();
    harness.source_ready();
    harness.enumerator_state.lock().unwrap().panic_on_close = true;
    harness.coordinator.close().unwrap();
    assert!(harness.context.is_closed());
}

#[test]
fn coordinator_fails_the_job_when_enumerator_creation_panics() {
    let mut harness = Harness::with_source(TestSource::panicking_creation("Artificial Exception"));
    harness.coordinator.start().unwrap();
    let failure = harness.operator_context.failure().expect("the job failed");
    assert!(failure.contains("Artificial Exception"), "{failure}");
}

#[test]
fn coordinator_rejects_corrupt_checkpoint_envelopes() {
    let harness = Harness::new();

    let mut too_new = Vec::new();
    too_new.extend_from_slice(
        &(crate::source::tracker::SourceCoordinatorSerdeUtils::CURRENT_VERSION + 1).to_be_bytes(),
    );
    too_new.extend_from_slice(&0i32.to_be_bytes());
    too_new.extend_from_slice(&0i32.to_be_bytes());

    let mut trailing = Vec::new();
    trailing.extend_from_slice(
        &crate::source::tracker::SourceCoordinatorSerdeUtils::CURRENT_VERSION.to_be_bytes(),
    );
    trailing.extend_from_slice(&0i32.to_be_bytes());
    trailing.extend_from_slice(&0i32.to_be_bytes());
    trailing.push(1);

    let mut truncated = Vec::new();
    truncated.extend_from_slice(
        &crate::source::tracker::SourceCoordinatorSerdeUtils::CURRENT_VERSION.to_be_bytes(),
    );
    truncated.extend_from_slice(&0i32.to_be_bytes());
    truncated.extend_from_slice(&8i32.to_be_bytes());
    truncated.push(0);

    for (bytes, expected) in [
        (too_new, "Unsupported source coordinator serde version"),
        (trailing, "Unexpected trailing bytes"),
        (truncated, "shorter than its length field"),
    ] {
        let (mut coordinator, _) = harness.new_coordinator();
        let error = coordinator
            .reset_to_checkpoint(Some(1), Some(&bytes))
            .expect_err("the corrupt checkpoint is rejected");
        assert!(
            error.to_string().contains(expected),
            "{}",
            error.to_string()
        );
    }
}
