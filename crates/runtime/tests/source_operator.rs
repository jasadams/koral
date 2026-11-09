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
// Modified for Koral from flink-runtime
// streaming/api/operators/SourceOperatorTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d. Only the no-pause variants are
// in scope; pause-until-checkpoint and metric cases are skipped with the
// deferred features named in the runtime README. testFinalSavepointRestoredSourceOperator
// is skipped because savepoints are deferred; the context-backed split restore
// is covered by context_state_restores_and_snapshots_the_source_splits and the
// source/writer/committer integration test.
//
// Pinned SourceOperatorTest mapping:
// - testInitializeState -> context_state_restores_and_snapshots_the_source_splits
//   (SourceReaderState registration/restore).
// - testSnapshotState -> snapshot_and_notify_checkpoints_reach_the_reader plus
//   the context snapshot in context_state_restores_and_snapshots_the_source_splits.
// - testFinalSavepointRestoredSourceOperator: skipped; savepoints are deferred.
// - testOpen -> open_restores_splits_and_registers_the_reader and
//   open_with_reassignment_reports_but_does_not_assign_restored_splits.
// - testHandleAddSplitsEvent -> add_splits_event_reaches_the_reader_and_the_snapshot.
// - testHandleAddSourceEvent -> source_event_and_no_more_splits_reach_the_reader.
// - testNotifyCheckpointComplete/testNotifyCheckpointAborted ->
//   snapshot_and_notify_checkpoints_reach_the_reader.
// - testStop -> stop_drain_forces_availability_and_ends_data and
//   stop_no_drain_completes_and_returns_stopped.
// - testPausingUntilCheckpoint: skipped; pause-until-checkpoint is deferred.
// - testHandleBacklogEvent: skipped; backlog reporting is deferred.
// - testMetricGroupIsCreatedForNewSplit/testMetricGroupIsCreatedForRestoredSplit/
//   testMetricGroupTracksSplitWatermark/testMetricGroupReturnsDefaultIfNoSplitWatermark/
//   testMultipleMetricGroupsReturnWatermarkOrDefaultWatermark: skipped; source metrics are deferred.

use koral_connector_api::eventtime::TimestampAssigner;
use koral_connector_api::source::{ReaderOutput, SourceReader};
use koral_connector_api::{InputStatus, SimpleVersionedSerializer, SourceError};
use koral_runtime::coordination::OperatorEvent;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    OperatorEventHandler, Output, StreamOperator, StreamOperatorParameters,
};
use koral_runtime::source::event::{
    AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, SourceEventWrapper,
};
use koral_runtime::source::operator::{
    AvailabilityFuture, DataInputStatus, OperatorEventGateway, SourceOperator, StopMode,
};
use koral_runtime::source::timestamps::{NoOpTimestampsAndWatermarks, TimestampsAndWatermarks};
use koral_runtime::state::{
    DefaultOperatorStateBackend, FunctionSnapshotContext, StateInitializationContext,
};
use koral_runtime::test_utils::{
    CollectingDataOutput, CollectingOutput, TestProcessingTimeService, TestSplit,
    TestSplitSerializer, blocking_reader_closer,
};
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Waker};

struct RecordTimestampAssigner;

impl TimestampAssigner<i64> for RecordTimestampAssigner {
    fn extract_timestamp(&mut self, _element: &i64, record_timestamp: i64) -> i64 {
        record_timestamp
    }
}

type ReaderAction = Box<dyn Fn(&mut dyn ReaderOutput<i64>)>;

#[derive(Clone)]
struct ReaderLogs {
    started: Rc<Cell<bool>>,
    assigned: Rc<RefCell<Vec<TestSplit>>>,
    completed: Rc<RefCell<Vec<u64>>>,
    aborted: Rc<RefCell<Vec<u64>>>,
    source_event_ids: Rc<RefCell<Vec<usize>>>,
    no_more_splits: Rc<Cell<bool>>,
    close_calls: Rc<Cell<bool>>,
    fail_abort: Rc<Cell<bool>>,
}

struct TestReader {
    actions: VecDeque<ReaderAction>,
    logs: ReaderLogs,
    poll_status: Option<InputStatus>,
}

impl SourceReader<i64, TestSplit> for TestReader {
    fn start(&mut self) {
        self.logs.started.set(true);
    }

    fn poll_next(
        &mut self,
        output: &mut dyn ReaderOutput<i64>,
    ) -> Result<InputStatus, SourceError> {
        if let Some(status) = self.poll_status {
            return Ok(status);
        }
        if let Some(action) = self.actions.pop_front() {
            action(output);
            Ok(InputStatus::MoreAvailable)
        } else {
            Ok(InputStatus::EndOfInput)
        }
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Vec<TestSplit> {
        self.logs.assigned.borrow().clone()
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        Box::pin(std::future::pending())
    }

    fn add_splits(&mut self, splits: Vec<TestSplit>) {
        self.logs.assigned.borrow_mut().extend(splits);
    }

    fn notify_no_more_splits(&mut self) {
        self.logs.no_more_splits.set(true);
    }

    fn handle_source_events(
        &mut self,
        source_event: Box<dyn koral_connector_api::SourceEvent>,
    ) -> std::io::Result<()> {
        let event: Box<dyn Any> = source_event;
        let event = event
            .downcast::<CustomEvent>()
            .expect("the test event is a CustomEvent");
        self.logs.source_event_ids.borrow_mut().push(event.0);
        Ok(())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> std::io::Result<()> {
        self.logs.completed.borrow_mut().push(checkpoint_id);
        Ok(())
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> std::io::Result<()> {
        self.logs.aborted.borrow_mut().push(checkpoint_id);
        if self.logs.fail_abort.get() {
            return Err(std::io::Error::other("abort notification failed"));
        }
        Ok(())
    }

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        let log = self.logs.close_calls.clone();
        Box::pin(async move {
            log.set(true);
        })
    }
}

struct CustomEvent(usize);

struct RecordingGateway {
    events: Rc<RefCell<Vec<Box<dyn Any>>>>,
}

impl OperatorEventGateway for RecordingGateway {
    fn send_event_to_coordinator(&self, event: Box<dyn OperatorEvent>) {
        let event: Box<dyn Any> = event;
        self.events.borrow_mut().push(event);
    }
}

struct Harness {
    operator: SourceOperator<i64, TestSplit>,
    events: Rc<RefCell<Vec<Box<dyn Any>>>>,
    logs: ReaderLogs,
    split_serializer: Rc<dyn SimpleVersionedSerializer<TestSplit>>,
    _time_service: TestProcessingTimeService,
}

impl Harness {
    /// Flink's `initializeState(StateInitializationContext)` of a restored operator: the context's
    /// `SourceReaderState` list holds `splits`.
    fn initialize(&mut self, splits: Vec<TestSplit>) {
        let backend = DefaultOperatorStateBackend::new();
        backend
            .get_list_state("SourceReaderState", Rc::clone(&self.split_serializer))
            .update(&splits)
            .expect("the splits are written to the list state");
        let context = StateInitializationContext::new(None, backend);
        self.operator
            .initialize_operator_state(&context)
            .expect("the state initializes");
    }

    /// The hook of `snapshotState`; the splits it reported are the operator's `reader_state`.
    fn snapshot(&mut self, checkpoint_id: i64) -> Vec<TestSplit> {
        self.operator
            .snapshot_operator_state(&FunctionSnapshotContext::new(checkpoint_id, 0))
            .expect("the snapshot succeeds");
        self.operator.reader_state().to_vec()
    }
}

fn reader() -> TestReader {
    TestReader {
        actions: VecDeque::new(),
        logs: ReaderLogs {
            started: Rc::new(Cell::new(false)),
            assigned: Rc::new(RefCell::new(Vec::new())),
            completed: Rc::new(RefCell::new(Vec::new())),
            aborted: Rc::new(RefCell::new(Vec::new())),
            source_event_ids: Rc::new(RefCell::new(Vec::new())),
            no_more_splits: Rc::new(Cell::new(false)),
            close_calls: Rc::new(Cell::new(false)),
            fail_abort: Rc::new(Cell::new(false)),
        },
        poll_status: None,
    }
}

fn harness(reader: TestReader, supports_reassignment: bool) -> Harness {
    harness_with_serializer(reader, supports_reassignment, Rc::new(TestSplitSerializer))
}

fn harness_with_serializer(
    reader: TestReader,
    supports_reassignment: bool,
    split_serializer: Rc<dyn SimpleVersionedSerializer<TestSplit>>,
) -> Harness {
    let time_service = TestProcessingTimeService::with_current_time(0);
    let gateway = Rc::new(RecordingGateway {
        events: Rc::new(RefCell::new(Vec::new())),
    });
    let events = gateway.events.clone();
    let logic: Box<dyn TimestampsAndWatermarks<i64>> = Box::new(NoOpTimestampsAndWatermarks::new(
        Rc::new(RefCell::new(RecordTimestampAssigner)),
    ));
    let logs = reader.logs.clone();
    let output: Rc<RefCell<dyn Output<i64>>> =
        Rc::new(RefCell::new(CollectingOutput::<i64>::new()));
    let operator = SourceOperator::new(
        StreamOperatorParameters::new(OperatorId::new(1), output)
            .with_processing_time_service(Rc::new(time_service.clone())),
        Box::new(reader),
        Rc::clone(&split_serializer),
        gateway,
        logic,
        0,
        "localhost".to_owned(),
        supports_reassignment,
        blocking_reader_closer(),
    );
    Harness {
        operator,
        events,
        logs,
        split_serializer,
        _time_service: time_service,
    }
}

fn registration_event(events: &[Box<dyn Any>]) -> &ReaderRegistrationEvent {
    events
        .iter()
        .find_map(|event| event.downcast_ref::<ReaderRegistrationEvent>())
        .expect("the operator sent a registration event")
}

fn availability_ready(future: &mut AvailabilityFuture) -> bool {
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    Pin::new(future).poll(&mut context).is_ready()
}

#[test]
fn open_restores_splits_and_registers_the_reader() {
    let split = TestSplit::new("1");
    let mut harness = harness(reader(), false);
    harness.initialize(vec![split.clone()]);
    harness.operator.open().expect("open succeeds");

    assert!(harness.logs.started.get());
    assert_eq!(*harness.logs.assigned.borrow(), [split]);
    let events = harness.events.borrow();
    let registration = registration_event(&events);
    assert_eq!(registration.subtask_id(), 0);
    assert_eq!(registration.location(), "localhost");
    assert!(registration.splits().is_empty());
}

#[test]
fn open_with_reassignment_reports_but_does_not_assign_restored_splits() {
    let split = TestSplit::new("1");
    let mut harness = harness(reader(), true);
    harness.initialize(vec![split.clone()]);
    harness.operator.open().expect("open succeeds");

    assert!(harness.logs.started.get());
    assert!(harness.logs.assigned.borrow().is_empty());
    let events = harness.events.borrow();
    let registration = registration_event(&events);
    assert_eq!(registration.splits().len(), 1);
    assert_eq!(
        registration.splits()[0],
        TestSplitSerializer
            .serialize(&split)
            .expect("the split serializes")
    );
}

#[test]
fn add_splits_event_reaches_the_reader_and_the_snapshot() {
    let mut harness = harness(reader(), false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    harness.operator.handle_operator_event(Box::new(
        AddSplitEvent::new(&[TestSplit::new("2")], &TestSplitSerializer)
            .expect("the splits serialize"),
    ));

    assert_eq!(*harness.logs.assigned.borrow(), [TestSplit::new("2")]);
    assert_eq!(harness.snapshot(100), [TestSplit::new("2")]);
}

#[test]
fn source_event_and_no_more_splits_reach_the_reader() {
    let mut harness = harness(reader(), false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    harness
        .operator
        .handle_operator_event(Box::new(SourceEventWrapper::new(Box::new(CustomEvent(7)))));
    harness
        .operator
        .handle_operator_event(Box::new(NoMoreSplitsEvent));

    assert_eq!(*harness.logs.source_event_ids.borrow(), [7]);
    assert!(harness.logs.no_more_splits.get());
}

#[test]
fn snapshot_and_notify_checkpoints_reach_the_reader() {
    let mut harness = harness(reader(), false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    harness.operator.handle_operator_event(Box::new(
        AddSplitEvent::new(&[TestSplit::new("1")], &TestSplitSerializer)
            .expect("the splits serialize"),
    ));

    assert_eq!(harness.snapshot(100), [TestSplit::new("1")]);
    harness.operator.notify_checkpoint_complete(100).unwrap();
    harness.operator.notify_checkpoint_aborted(101).unwrap();
    assert_eq!(*harness.logs.completed.borrow(), [100]);
    assert_eq!(*harness.logs.aborted.borrow(), [101]);
    assert_eq!(harness.operator.reader_state(), [TestSplit::new("1")]);
}

/// The reader's `notifyCheckpointAborted` throws in Flink, which fails the task; here the operator
/// returns the failure, as it does for a failing completion notification.
#[test]
fn a_reader_that_rejects_an_abort_notification_fails_the_operator() {
    let mut harness = harness(reader(), false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    harness.logs.fail_abort.set(true);
    let error = harness.operator.notify_checkpoint_aborted(5).unwrap_err();
    assert_eq!(error.to_string(), "abort notification failed");
    assert_eq!(*harness.logs.aborted.borrow(), [5]);
}

#[test]
fn stop_drain_forces_availability_and_ends_data() {
    let mut reader = reader();
    reader.poll_status = Some(InputStatus::NothingAvailable);
    let mut harness = harness(reader, false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    let output = CollectingDataOutput::<i64>::new().shared();

    assert_eq!(
        harness
            .operator
            .emit_next(output.clone())
            .expect("poll succeeds"),
        DataInputStatus::NothingAvailable
    );
    let mut before_stop = harness.operator.is_available();
    let after_stop_before = harness.operator.is_available();
    assert!(before_stop == after_stop_before);
    assert!(!availability_ready(&mut before_stop));

    let stopped = harness.operator.stop(StopMode::Drain);
    assert!(!stopped.is_done());
    // The clone returned before stop resolves when stop forces availability.
    assert!(availability_ready(&mut before_stop));
    assert!(availability_ready(&mut harness.operator.is_available()));
    assert_eq!(
        harness.operator.emit_next(output).expect("poll succeeds"),
        DataInputStatus::EndOfData
    );
    harness.operator.finish().unwrap();
    assert!(stopped.is_done());
}

#[test]
fn stop_no_drain_completes_and_returns_stopped() {
    let mut reader = reader();
    reader.poll_status = Some(InputStatus::NothingAvailable);
    let mut harness = harness(reader, false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    let output = CollectingDataOutput::<i64>::new().shared();

    let stopped = harness.operator.stop(StopMode::NoDrain);
    assert!(stopped.is_done());
    assert_eq!(
        harness
            .operator
            .emit_next(output.clone())
            .expect("poll succeeds"),
        DataInputStatus::Stopped
    );
    assert_eq!(
        harness.operator.emit_next(output).expect("poll succeeds"),
        DataInputStatus::EndOfInput
    );

    let after_finish = harness.operator.stop(StopMode::Drain);
    assert!(after_finish.is_done());
}

#[test]
fn finish_completes_the_future_and_a_later_stop_stays_completed() {
    let mut harness = harness(reader(), false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    harness.operator.finish().unwrap();

    let stopped = harness.operator.stop(StopMode::Drain);
    assert!(stopped.is_done());
}

#[test]
fn add_splits_after_stop_before_first_emit_queues_without_panic() {
    let mut harness = harness(reader(), false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    harness.operator.stop(StopMode::NoDrain);
    harness.operator.handle_operator_event(Box::new(
        AddSplitEvent::new(&[TestSplit::new("2")], &TestSplitSerializer)
            .expect("the splits serialize"),
    ));

    assert_eq!(*harness.logs.assigned.borrow(), [TestSplit::new("2")]);
}

#[test]
fn close_delegates_to_the_reader() {
    let mut harness = harness(reader(), false);
    let mut close = harness.operator.close_reader();
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    assert!(close.as_mut().poll(&mut context).is_ready());
    drop(close);
    assert!(harness.logs.close_calls.get());
}

#[test]
fn closing_the_operator_drives_the_readers_close_to_completion() {
    let mut harness = harness(reader(), false);
    harness.operator.close().expect("the operator closes");
    assert!(harness.logs.close_calls.get());
}

#[test]
fn a_finished_operator_does_not_transition_to_drained() {
    let mut reader = reader();
    reader.poll_status = Some(InputStatus::EndOfInput);
    let mut harness = harness(reader, false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    let output = CollectingDataOutput::<i64>::new().shared();

    assert_eq!(
        harness
            .operator
            .emit_next(output.clone())
            .expect("poll succeeds"),
        DataInputStatus::EndOfData
    );
    harness.operator.stop(StopMode::Drain);
    assert_eq!(
        harness.operator.emit_next(output).expect("poll succeeds"),
        DataInputStatus::EndOfInput
    );
}

#[test]
fn emit_next_force_completes_a_previously_returned_availability_clone() {
    let mut reader = reader();
    reader.poll_status = Some(InputStatus::NothingAvailable);
    let mut harness = harness(reader, false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    let output = CollectingDataOutput::<i64>::new().shared();

    operator_poll(&mut harness.operator, &output);
    let mut future = harness.operator.is_available();
    assert!(!availability_ready(&mut future));

    operator_poll(&mut harness.operator, &output);
    assert!(availability_ready(&mut future));
}

#[test]
fn no_drain_completes_the_pre_stop_availability_clone() {
    let mut reader = reader();
    reader.poll_status = Some(InputStatus::NothingAvailable);
    let mut harness = harness(reader, false);
    harness.initialize(Vec::new());
    harness.operator.open().expect("open succeeds");
    let output = CollectingDataOutput::<i64>::new().shared();

    operator_poll(&mut harness.operator, &output);
    let mut future = harness.operator.is_available();
    assert!(!availability_ready(&mut future));

    let observed_ready = Arc::new(AtomicBool::new(false));
    let mut callback_future = future.clone();
    let observed = observed_ready.clone();
    let completion = harness.operator.completion_future();
    completion.when_complete(Box::new(move |_| {
        observed.store(availability_ready(&mut callback_future), Ordering::SeqCst);
    }));
    assert!(!observed_ready.load(Ordering::SeqCst));

    harness.operator.stop(StopMode::NoDrain);

    // Upstream forces availability before completing `finished`; a callback
    // registered before stop must therefore observe the pre-stop clone ready.
    assert!(observed_ready.load(Ordering::SeqCst));
    assert!(availability_ready(&mut future));
}

fn operator_poll(
    operator: &mut SourceOperator<i64, TestSplit>,
    output: &koral_runtime::source::SharedDataOutput<i64>,
) {
    operator
        .emit_next(output.clone())
        .expect("the poll succeeds");
}

#[test]
fn context_state_restores_and_snapshots_the_source_splits() {
    use koral_runtime::coordination::JobId;
    use koral_runtime::state::{
        CheckpointStorage, DefaultOperatorStateBackend, JobManagerCheckpointStorage,
        StateInitializationContext,
    };

    let storage = JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap();
    let location = storage.initialize_location_for_checkpoint(7).unwrap();
    let stream_factory = &*location;

    let split = TestSplit::new("restored");
    let backend = DefaultOperatorStateBackend::new();
    backend
        .get_list_state("SourceReaderState", Rc::new(TestSplitSerializer))
        .add(&split)
        .unwrap();
    let state = backend.snapshot(stream_factory).unwrap().unwrap();
    let backend = DefaultOperatorStateBackend::restore(Some(&state)).unwrap();
    let context = StateInitializationContext::new(Some(7), backend);

    let mut harness = harness(reader(), false);
    harness
        .operator
        .initialize_operator_state(&context)
        .unwrap();
    harness.operator.open().unwrap();
    assert_eq!(*harness.logs.assigned.borrow(), [split]);
    harness.operator.handle_operator_event(Box::new(
        AddSplitEvent::new(&[TestSplit::new("split-2")], &TestSplitSerializer).unwrap(),
    ));

    let splits = harness.snapshot(8);
    assert_eq!(
        splits,
        [TestSplit::new("restored"), TestSplit::new("split-2")]
    );
    let snapshot = context
        .operator_state_store()
        .snapshot(stream_factory)
        .unwrap()
        .expect("the source state is registered");
    let restored = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    assert_eq!(
        restored
            .get_list_state("SourceReaderState", Rc::new(TestSplitSerializer))
            .get()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        [TestSplit::new("restored"), TestSplit::new("split-2")]
    );
}

#[test]
fn an_unrestored_empty_context_starts_with_no_splits() {
    let mut harness = harness(reader(), false);
    let context = StateInitializationContext::new(None, DefaultOperatorStateBackend::new());
    harness
        .operator
        .initialize_operator_state(&context)
        .unwrap();
    harness.operator.open().unwrap();
    assert!(harness.logs.assigned.borrow().is_empty());
    assert!(harness.operator.reader_state().is_empty());
}

struct FailingSplitSerializer;

impl SimpleVersionedSerializer<TestSplit> for FailingSplitSerializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, _value: &TestSplit) -> std::io::Result<Vec<u8>> {
        Err(std::io::Error::other("split serialization failed"))
    }

    fn deserialize(&self, _version: i32, _bytes: &[u8]) -> std::io::Result<TestSplit> {
        Err(std::io::Error::other("split deserialization failed"))
    }
}

#[test]
fn a_split_state_update_failure_is_returned() {
    let mut harness = harness_with_serializer(reader(), false, Rc::new(FailingSplitSerializer));
    let context = StateInitializationContext::new(None, DefaultOperatorStateBackend::new());
    harness
        .operator
        .initialize_operator_state(&context)
        .unwrap();
    // The reader holds a split that the failing serializer cannot write.
    harness.logs.assigned.borrow_mut().push(TestSplit::new("1"));
    harness.operator.open().unwrap();
    let error = harness
        .operator
        .snapshot_operator_state(&FunctionSnapshotContext::new(1, 0))
        .unwrap_err();
    assert!(error.to_string().contains("split serialization failed"));
}

#[test]
fn corrupt_restored_split_state_returns_the_deserialization_error() {
    struct FailingDeserialize;

    impl SimpleVersionedSerializer<TestSplit> for FailingDeserialize {
        fn version(&self) -> i32 {
            1
        }

        fn serialize(&self, value: &TestSplit) -> std::io::Result<Vec<u8>> {
            Ok(value.id.as_bytes().to_vec())
        }

        fn deserialize(&self, _version: i32, _bytes: &[u8]) -> std::io::Result<TestSplit> {
            Err(std::io::Error::other("split deserialization failed"))
        }
    }

    let backend = DefaultOperatorStateBackend::new();
    backend
        .get_list_state("SourceReaderState", Rc::new(FailingDeserialize))
        .add(&TestSplit::new("corrupt"))
        .unwrap();
    let context = StateInitializationContext::new(Some(1), backend);
    let mut harness = harness_with_serializer(reader(), false, Rc::new(FailingDeserialize));
    let error = harness
        .operator
        .initialize_operator_state(&context)
        .unwrap_err();
    assert!(error.to_string().contains("split deserialization failed"));
}
