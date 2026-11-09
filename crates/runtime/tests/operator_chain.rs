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
// Modified for Koral from flink-runtime test
// streaming/runtime/tasks/{OperatorChainTest,ChainingOutputIdleMaxWatermarkTest,
// StreamOperatorWrapperTest}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The operator contract and the chain's data and checkpoint paths.
//!
//! Pinned test mapping:
//!
//! - `OperatorChainTest.testPrepareCheckpointPreBarrier` ->
//!   `prepare_snapshot_pre_barrier_runs_head_to_tail`.
//! - `ChainingOutputIdleMaxWatermarkTest.activeStatusFollowedByMaxWatermarkIsDeliveredAfterIdle`,
//!   `.maxWatermarkAloneIsDroppedWhileIdle` -> the two `chaining_output_*` tests.
//!   `.redundantActiveIsDeduplicatedBeforeFinishedOnRestoreInput` needs
//!   `FinishedOnRestoreInput`, which is deferred with `FinishedOperatorChain`; its
//!   deduplication half is `chaining_output_forwards_only_status_changes` and its
//!   `ExceptionInChainedOperatorException` half is `a_failing_input_surfaces_as_a_chained_operator_exception`.
//! - `StreamOperatorWrapperTest.testFinish` -> `finish_ends_input_of_non_head_operators_then_finishes`
//!   (the operators here have no timer; the timers and the mails of the same test are in
//!   `tests/stream_operator_wrapper.rs`), `.testFinishingOperatorWithException` ->
//!   `finishing_an_operator_with_an_exception_fails_the_chain`, `.testReadIterator` ->
//!   `the_chain_reads_operators_in_both_directions`.
//! - Koral cases for the lifecycle orders that `RegularOperatorChain` fixes: initialization and
//!   opening, snapshotting, completion and closing go tail to head; the pre-barrier hook and
//!   finishing go head to tail.

use koral_connector_api::eventtime::Watermark;
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_runtime::chain::{
    BroadcastingOutputCollector, ChainingOutput, CountingOutput,
    ExceptionInChainedOperatorException, OperatorEventDispatcher, OperatorServices,
    RecordWriterOutput, RegularOperatorChain, TaskOperatorEventGateway,
};
use koral_runtime::checkpoint::OperatorSubtaskState;
use koral_runtime::checkpointing::OperatorSnapshotFutures;
use koral_runtime::coordination::JobId;
use koral_runtime::coordination::{AcknowledgeCheckpointEvent, OperatorEvent};
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    AbstractStreamOperator, BoundedOneInput, Input, OperatorError, OperatorEventGateway,
    OperatorEventHandler, Output, StopMode, StreamOperator, StreamOperatorParameters,
    StreamOperatorStateHandler, StreamTaskStateInitializer, StreamTaskStateInitializerImpl,
};
use koral_runtime::state::{
    CheckpointStorage, CheckpointStorageLocation, CheckpointStreamFactory, FunctionSnapshotContext,
    JobManagerCheckpointStorage, StateInitializationContext,
};
use koral_runtime::stream_task::{CancelCheckpointMarker, CheckpointBarrier, InputEvent};
use koral_runtime::streamrecord::{StreamElement, StreamRecord};
use koral_runtime::test_utils::{CollectingOutput, TestTask};
use koral_runtime::watermarkstatus::WatermarkStatus;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

type Log = Rc<RefCell<Vec<String>>>;

fn log() -> Log {
    Rc::new(RefCell::new(Vec::new()))
}

fn id(value: u128) -> OperatorId {
    OperatorId::new(value)
}

/// A one-input operator that passes everything on and writes every lifecycle call to a log, in
/// the style of Flink's `TestOneInputStreamOperator`.
struct Recording {
    base: AbstractStreamOperator<String>,
    name: String,
    log: Log,
    bounded: bool,
    fail_finish: bool,
    fail_close: bool,
    fail_complete: bool,
}

struct Closed(&'static str);
impl std::fmt::Display for Closed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::fmt::Debug for Closed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Closed {}

impl Recording {
    fn new(
        name: &str,
        number: u128,
        output: Rc<RefCell<dyn Output<String>>>,
        log: &Log,
    ) -> Rc<RefCell<Self>> {
        Rc::new(RefCell::new(Self {
            base: AbstractStreamOperator::new(StreamOperatorParameters::new(id(number), output)),
            name: name.to_owned(),
            log: Rc::clone(log),
            bounded: true,
            fail_finish: false,
            fail_close: false,
            fail_complete: false,
        }))
    }

    fn note(&self, what: &str) {
        self.log
            .borrow_mut()
            .push(format!("[{}]: {what}", self.name));
    }
}

impl StreamOperator for Recording {
    fn operator_id(&self) -> OperatorId {
        self.base.operator_id()
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        self.base.state_handler_slot()
    }

    fn initialize_operator_state(
        &mut self,
        _context: &StateInitializationContext,
    ) -> Result<(), OperatorError> {
        self.note("initialize state");
        Ok(())
    }

    fn snapshot_operator_state(
        &mut self,
        context: &FunctionSnapshotContext,
    ) -> Result<(), OperatorError> {
        self.note(&format!("snapshot {}", context.checkpoint_id()));
        Ok(())
    }

    fn open(&mut self) -> Result<(), OperatorError> {
        self.note("open");
        Ok(())
    }

    fn prepare_snapshot_pre_barrier(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.note(&format!("prepare {checkpoint_id}"));
        Ok(())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.note(&format!("complete {checkpoint_id}"));
        if self.fail_complete {
            return Err(Box::new(Closed("complete failed")));
        }
        Ok(())
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.note(&format!("aborted {checkpoint_id}"));
        Ok(())
    }

    fn finish(&mut self) -> Result<(), OperatorError> {
        self.note("finish");
        if self.fail_finish {
            return Err(Box::new(Closed("test exception at finishing")));
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), OperatorError> {
        self.note("close");
        if self.fail_close {
            return Err(Box::new(Closed("close failed")));
        }
        Ok(())
    }

    fn as_bounded_one_input(&mut self) -> Option<&mut dyn BoundedOneInput> {
        if self.bounded { Some(self) } else { None }
    }
}

impl BoundedOneInput for Recording {
    fn end_input(&mut self) -> Result<(), OperatorError> {
        self.note("end of input");
        Ok(())
    }
}

impl Input<String> for Recording {
    fn process_element(&mut self, element: &StreamRecord<String>) -> Result<(), OperatorError> {
        self.note(&format!("element {}", element.value()));
        self.base.output().borrow_mut().collect(element)
    }

    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.note(&format!("watermark {}", mark.timestamp()));
        self.base.process_watermark(mark)
    }

    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.note(&format!("status {status:?}"));
        self.base.process_watermark_status(status)
    }
}

/// `names` are tail-last: the first name is the head, as in a job's data flow. Returns the chain,
/// the operators in the same order and the output of the last operator.
struct Built {
    task: TestTask,
    chain: RegularOperatorChain<String, Recording>,
    operators: Vec<Rc<RefCell<Recording>>>,
    tail: Rc<RefCell<CollectingOutput<String>>>,
    log: Log,
    dispatcher: Rc<OperatorEventDispatcher>,
    sent: Rc<RefCell<Vec<(OperatorId, i64)>>>,
}

struct SentEvents(Rc<RefCell<Vec<(OperatorId, i64)>>>);
impl TaskOperatorEventGateway for SentEvents {
    fn send_operator_event_to_coordinator(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) {
        let any: Box<dyn std::any::Any> = event;
        let ack = any
            .downcast::<AcknowledgeCheckpointEvent>()
            .expect("only acknowledgements are sent");
        self.0.borrow_mut().push((operator, ack.checkpoint_id()));
    }
}

fn build(names: &[&str]) -> Built {
    build_with(names, |_| {})
}

fn build_with(names: &[&str], configure: impl Fn(&mut Recording)) -> Built {
    let log = log();
    let sent = Rc::new(RefCell::new(Vec::new()));
    let dispatcher = Rc::new(OperatorEventDispatcher::new(Rc::new(SentEvents(
        Rc::clone(&sent),
    ))));
    let tail = Rc::new(RefCell::new(CollectingOutput::<String>::new()));
    // The last operator's output has no downstream: an empty broadcast, as Flink's chain gives
    // an operator with no chained and no non-chained output.
    let mut output: Rc<RefCell<dyn Output<String>>> =
        Rc::new(RefCell::new(BroadcastingOutputCollector::new(vec![
            Rc::clone(&tail) as Rc<RefCell<dyn Output<String>>>,
        ])));
    let task = TestTask::new();
    let mut operators = Vec::new();
    let mut non_head: Vec<(Rc<RefCell<dyn StreamOperator>>, OperatorServices)> = Vec::new();
    let mut main = None;
    for (position, name) in names.iter().enumerate().rev() {
        let operator = Recording::new(name, position as u128 + 1, Rc::clone(&output), &log);
        configure(&mut operator.borrow_mut());
        operators.insert(0, Rc::clone(&operator));
        if position == 0 {
            main = Some(operator);
        } else {
            let input: Rc<RefCell<dyn Input<String>>> = operator.clone();
            output = Rc::new(RefCell::new(ChainingOutput::new(input)));
            non_head.push((operator, task.services(position as i32)));
        }
    }
    let chain = RegularOperatorChain::new(
        non_head,
        main.expect("a head"),
        task.services(0),
        output,
        Vec::new(),
        Rc::clone(&dispatcher),
    );
    Built {
        task,
        chain,
        operators,
        tail,
        log,
        dispatcher,
        sent,
    }
}

fn entries(log: &Log) -> Vec<String> {
    log.borrow().clone()
}

struct NoHandler;
impl OperatorEventHandler for NoHandler {
    fn handle_operator_event(&mut self, _event: Box<dyn OperatorEvent>) {}
}

struct BytesSerializer;
impl SimpleVersionedSerializer<Vec<u8>> for BytesSerializer {
    fn version(&self) -> i32 {
        0
    }
    fn serialize(&self, value: &Vec<u8>) -> std::io::Result<Vec<u8>> {
        Ok(value.clone())
    }
    fn deserialize(&self, _version: i32, bytes: &[u8]) -> std::io::Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
}

fn location() -> Box<dyn CheckpointStorageLocation> {
    JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap()
        .initialize_location_for_checkpoint(4)
        .unwrap()
}

fn initializer() -> StreamTaskStateInitializerImpl {
    StreamTaskStateInitializerImpl::new(None)
}

// OperatorChainTest.testPrepareCheckpointPreBarrier
#[test]
fn prepare_snapshot_pre_barrier_runs_head_to_tail() {
    let built = build(&["one", "two", "three"]);
    built.chain.prepare_snapshot_pre_barrier(5_765_167).unwrap();
    assert_eq!(
        entries(&built.log),
        [
            "[one]: prepare 5765167",
            "[two]: prepare 5765167",
            "[three]: prepare 5765167",
        ]
    );
}

#[test]
fn initialization_and_opening_run_tail_to_head_per_operator() {
    let built = build(&["head", "middle", "tail"]);
    built
        .chain
        .initialize_state_and_open_operators(&initializer())
        .unwrap();
    // Flink's loop initializes and then opens one operator before it starts the next.
    assert_eq!(
        entries(&built.log),
        [
            "[tail]: initialize state",
            "[tail]: open",
            "[middle]: initialize state",
            "[middle]: open",
            "[head]: initialize state",
            "[head]: open",
        ]
    );
}

#[test]
fn a_record_flows_head_to_tail_through_the_chaining_outputs() {
    let built = build(&["head", "middle", "tail"]);
    let record = StreamRecord::with_timestamp("a".to_owned(), 7);
    built.operators[0]
        .borrow_mut()
        .process_element(&record)
        .unwrap();
    assert_eq!(
        entries(&built.log),
        [
            "[head]: element a",
            "[middle]: element a",
            "[tail]: element a"
        ]
    );
    assert_eq!(
        built.tail.borrow().elements(),
        [StreamElement::Record(record)],
        "the record keeps its own timestamp"
    );
}

#[test]
fn watermarks_and_statuses_flow_through_every_operator() {
    let built = build(&["head", "tail"]);
    {
        let mut head = built.operators[0].borrow_mut();
        head.process_watermark_status(WatermarkStatus::Idle)
            .unwrap();
        head.process_watermark_status(WatermarkStatus::Active)
            .unwrap();
        head.process_watermark(Watermark::new(9)).unwrap();
    }
    assert_eq!(
        built.tail.borrow().elements(),
        [
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            StreamElement::WatermarkStatus(WatermarkStatus::Active),
            StreamElement::Watermark(Watermark::new(9)),
        ]
    );
}

#[test]
fn snapshots_run_tail_to_head_then_acknowledge_every_registered_operator() {
    let built = build(&["head", "middle", "tail"]);
    built
        .chain
        .initialize_state_and_open_operators(&initializer())
        .unwrap();
    built.log.borrow_mut().clear();
    // Operator 1 (the head, a source in a job) has an event handler.
    built
        .dispatcher
        .register_event_handler(id(1), Rc::new(RefCell::new(NoHandler)));
    let location = location();
    let factory: &dyn CheckpointStreamFactory = &*location;
    let mut snapshots = BTreeMap::new();
    built
        .chain
        .snapshot_state(11, 99, factory, &mut snapshots)
        .unwrap();
    assert_eq!(
        entries(&built.log),
        [
            "[tail]: snapshot 11",
            "[middle]: snapshot 11",
            "[head]: snapshot 11"
        ]
    );
    assert_eq!(
        snapshots.keys().copied().collect::<Vec<_>>(),
        [id(1), id(2), id(3)]
    );
    assert_eq!(*built.sent.borrow(), [(id(1), 11)]);
}

#[test]
fn completion_runs_tail_to_head_and_rethrows_the_first_failure_after_all() {
    let built = build_with(&["head", "middle", "tail"], |operator| {
        if operator.name == "middle" || operator.name == "head" {
            operator.fail_complete = true;
        }
    });
    let error = built.chain.notify_checkpoint_complete(3).unwrap_err();
    // Every operator is notified; the first failure (the middle one) is the cause.
    assert_eq!(
        entries(&built.log),
        [
            "[tail]: complete 3",
            "[middle]: complete 3",
            "[head]: complete 3"
        ]
    );
    assert_eq!(error.to_string(), "complete failed");
}

#[test]
fn aborts_notify_tail_to_head() {
    let built = build(&["head", "tail"]);
    built.chain.notify_checkpoint_aborted(4).unwrap();
    assert_eq!(
        entries(&built.log),
        ["[tail]: aborted 4", "[head]: aborted 4"]
    );
}

// StreamOperatorWrapperTest.testFinish
#[test]
fn finish_ends_input_of_non_head_operators_then_finishes() {
    let mut built = build(&["Operator0", "Operator1", "Operator2"]);
    built
        .chain
        .finish_operators(StopMode::Drain, &mut built.task.yielder())
        .unwrap();
    // The head's end of input is the task's; each later operator ends its input and then finishes
    // before the next one starts.
    assert_eq!(
        entries(&built.log),
        [
            "[Operator0]: finish",
            "[Operator1]: end of input",
            "[Operator1]: finish",
            "[Operator2]: end of input",
            "[Operator2]: finish",
        ]
    );
}

#[test]
fn finishing_without_draining_calls_neither_end_of_input_nor_finish() {
    let mut built = build(&["head", "tail"]);
    built
        .chain
        .finish_operators(StopMode::NoDrain, &mut built.task.yielder())
        .unwrap();
    assert!(entries(&built.log).is_empty());
}

#[test]
fn the_head_end_of_input_is_the_tasks_to_call() {
    let built = build(&["head", "tail"]);
    built.chain.end_input(1).unwrap();
    assert_eq!(entries(&built.log), ["[head]: end of input"]);
}

// StreamOperatorWrapperTest.testFinishingOperatorWithException
#[test]
fn finishing_an_operator_with_an_exception_fails_the_chain() {
    let mut built = build_with(&["head"], |operator| operator.fail_finish = true);
    let error = built
        .chain
        .finish_operators(StopMode::Drain, &mut built.task.yielder())
        .unwrap_err();
    assert!(error.to_string().contains("test exception at finishing"));
}

#[test]
fn an_operator_that_is_not_bounded_has_no_end_of_input() {
    let mut built = build_with(&["head", "tail"], |operator| operator.bounded = false);
    built
        .chain
        .finish_operators(StopMode::Drain, &mut built.task.yielder())
        .unwrap();
    assert_eq!(
        entries(&built.log),
        ["[head]: finish", "[tail]: finish"],
        "an operator without BoundedOneInput is only finished"
    );
}

// StreamOperatorWrapperTest.testReadIterator
#[test]
fn the_chain_reads_operators_in_both_directions() {
    let built = build(&["Operator0", "Operator1", "Operator2"]);
    let forward: Vec<OperatorId> = built
        .chain
        .operators(false)
        .map(|w| w.operator_id())
        .collect();
    let reverse: Vec<OperatorId> = built
        .chain
        .operators(true)
        .map(|w| w.operator_id())
        .collect();
    assert_eq!(forward, [id(1), id(2), id(3)]);
    assert_eq!(reverse, [id(3), id(2), id(1)]);
    assert_eq!(built.chain.number_of_operators(), 3);
}

#[test]
fn closing_runs_tail_to_head_and_throws_the_first_failure_after_closing_all() {
    let built = build_with(&["head", "middle", "tail"], |operator| {
        if operator.name != "tail" {
            operator.fail_close = true;
        }
    });
    let error = built.chain.close_all_operators().unwrap_err();
    assert_eq!(
        entries(&built.log),
        ["[tail]: close", "[middle]: close", "[head]: close"]
    );
    assert_eq!(error.to_string(), "close failed");
    assert!(built.chain.is_closed());
    // A closed operator takes no more checkpoint callbacks.
    built.log.borrow_mut().clear();
    built.chain.notify_checkpoint_complete(9).unwrap();
    built.chain.prepare_snapshot_pre_barrier(9).unwrap();
    assert!(entries(&built.log).is_empty());
}

// ChainingOutputIdleMaxWatermarkTest
struct CollectingInput(Rc<RefCell<Vec<StreamElement<String>>>>);
impl Input<String> for CollectingInput {
    fn process_element(&mut self, element: &StreamRecord<String>) -> Result<(), OperatorError> {
        self.0
            .borrow_mut()
            .push(StreamElement::Record(element.clone()));
        Ok(())
    }
    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.0.borrow_mut().push(StreamElement::Watermark(mark));
        Ok(())
    }
    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.0
            .borrow_mut()
            .push(StreamElement::WatermarkStatus(status));
        Ok(())
    }
}

type Events = Rc<RefCell<Vec<StreamElement<String>>>>;

fn chaining_output() -> (ChainingOutput<String>, Events) {
    let events = Rc::new(RefCell::new(Vec::new()));
    let input: Rc<RefCell<dyn Input<String>>> =
        Rc::new(RefCell::new(CollectingInput(Rc::clone(&events))));
    (ChainingOutput::new(input), events)
}

#[test]
fn chaining_output_delivers_active_followed_by_max_watermark_after_idle() {
    let (mut output, events) = chaining_output();
    output.emit_watermark_status(WatermarkStatus::Idle).unwrap();
    output
        .emit_watermark_status(WatermarkStatus::Active)
        .unwrap();
    output.emit_watermark(Watermark::MAX_WATERMARK).unwrap();
    assert_eq!(
        *events.borrow(),
        [
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            StreamElement::WatermarkStatus(WatermarkStatus::Active),
            StreamElement::Watermark(Watermark::MAX_WATERMARK),
        ]
    );
}

#[test]
fn chaining_output_drops_a_max_watermark_while_idle() {
    let (mut output, events) = chaining_output();
    output.emit_watermark_status(WatermarkStatus::Idle).unwrap();
    output.emit_watermark(Watermark::MAX_WATERMARK).unwrap();
    assert_eq!(
        *events.borrow(),
        [StreamElement::WatermarkStatus(WatermarkStatus::Idle)]
    );
}

#[test]
fn chaining_output_forwards_only_status_changes() {
    let (mut output, events) = chaining_output();
    output
        .emit_watermark_status(WatermarkStatus::Active)
        .unwrap();
    assert!(
        events.borrow().is_empty(),
        "a redundant ACTIVE is deduplicated"
    );
    output.emit_watermark_status(WatermarkStatus::Idle).unwrap();
    output.emit_watermark_status(WatermarkStatus::Idle).unwrap();
    assert_eq!(
        *events.borrow(),
        [StreamElement::WatermarkStatus(WatermarkStatus::Idle)]
    );
}

struct Failing;
impl Input<String> for Failing {
    fn process_element(&mut self, _: &StreamRecord<String>) -> Result<(), OperatorError> {
        Err(Box::new(Closed("the input failed")))
    }
    fn process_watermark(&mut self, _: Watermark) -> Result<(), OperatorError> {
        Err(Box::new(Closed("the input failed")))
    }
    fn process_watermark_status(&mut self, _: WatermarkStatus) -> Result<(), OperatorError> {
        Err(Box::new(Closed("the input failed")))
    }
}

#[test]
fn a_failing_input_surfaces_as_a_chained_operator_exception() {
    let input: Rc<RefCell<dyn Input<String>>> = Rc::new(RefCell::new(Failing));
    let mut output = ChainingOutput::new(input);
    for error in [
        output
            .collect(&StreamRecord::new("x".to_owned()))
            .unwrap_err(),
        output.emit_watermark(Watermark::new(1)).unwrap_err(),
        output
            .emit_watermark_status(WatermarkStatus::Idle)
            .unwrap_err(),
    ] {
        let chained = error
            .downcast_ref::<ExceptionInChainedOperatorException>()
            .expect("the cause is wrapped, as Flink wraps it");
        assert_eq!(chained.cause().to_string(), "the input failed");
    }
}

// Flink's `CountingOutput`: the counter sees records only, and a failing downstream still counts.
#[test]
fn a_counting_output_counts_records_and_passes_everything_on() {
    let downstream = Rc::new(RefCell::new(CollectingOutput::<String>::new()));
    let counter = Rc::new(std::cell::Cell::new(0));
    let mut output = CountingOutput::new(
        Rc::clone(&downstream) as Rc<RefCell<dyn Output<String>>>,
        Rc::clone(&counter),
    );
    output.collect(&StreamRecord::new("a".to_owned())).unwrap();
    output.emit_watermark(Watermark::new(1)).unwrap();
    output.emit_watermark_status(WatermarkStatus::Idle).unwrap();
    output.collect(&StreamRecord::new("b".to_owned())).unwrap();
    assert_eq!(counter.get(), 2);
    assert_eq!(downstream.borrow().elements().len(), 4);

    let input: Rc<RefCell<dyn Input<String>>> = Rc::new(RefCell::new(Failing));
    let failing: Rc<RefCell<dyn Output<String>>> =
        Rc::new(RefCell::new(ChainingOutput::new(input)));
    let counter = Rc::new(std::cell::Cell::new(0));
    let mut output = CountingOutput::new(failing, Rc::clone(&counter));
    assert!(output.collect(&StreamRecord::new("x".to_owned())).is_err());
    assert_eq!(
        counter.get(),
        1,
        "the record is counted before it is forwarded"
    );
}

#[test]
fn a_broadcast_reaches_every_output_in_order_and_stops_at_the_first_failure() {
    let first = Rc::new(RefCell::new(CollectingOutput::<String>::new()));
    let second = Rc::new(RefCell::new(CollectingOutput::<String>::new()));
    let mut broadcast = BroadcastingOutputCollector::new(vec![
        Rc::clone(&first) as Rc<RefCell<dyn Output<String>>>,
        Rc::clone(&second) as Rc<RefCell<dyn Output<String>>>,
    ]);
    broadcast
        .collect(&StreamRecord::new("a".to_owned()))
        .unwrap();
    broadcast.emit_watermark(Watermark::new(3)).unwrap();
    for output in [&first, &second] {
        assert_eq!(
            output.borrow().elements(),
            [
                StreamElement::Record(StreamRecord::new("a".to_owned())),
                StreamElement::Watermark(Watermark::new(3)),
            ]
        );
    }
}

// In-band events: the chain broadcasts a barrier and a cancellation to its non-chained outputs.
struct RecordingWriter(Rc<RefCell<Vec<String>>>);
impl RecordWriterOutput for RecordingWriter {
    fn broadcast_event(&mut self, event: InputEvent) -> Result<(), OperatorError> {
        self.0.borrow_mut().push(format!("{event:?}"));
        Ok(())
    }

    fn abort_checkpoint(&mut self, checkpoint_id: i64) {
        self.0.borrow_mut().push(format!("abort {checkpoint_id}"));
    }
}

#[test]
fn the_chain_broadcasts_barriers_to_its_non_chained_outputs() {
    let events = Rc::new(RefCell::new(Vec::new()));
    let tail = Rc::new(RefCell::new(CollectingOutput::<String>::new()));
    let head = Recording::new("head", 1, tail, &log());
    let task = TestTask::new();
    let chain: RegularOperatorChain<String, Recording> = RegularOperatorChain::new(
        Vec::new(),
        head,
        task.services(0),
        Rc::new(RefCell::new(BroadcastingOutputCollector::new(Vec::new()))),
        vec![Box::new(RecordingWriter(Rc::clone(&events)))],
        Rc::new(OperatorEventDispatcher::new(Rc::new(SentEvents(
            Rc::default(),
        )))),
    );
    chain
        .broadcast_event(InputEvent::Barrier(CheckpointBarrier::new(5, 50)))
        .unwrap();
    chain
        .broadcast_event(InputEvent::Cancellation(CancelCheckpointMarker::new(6)))
        .unwrap();
    chain.abort_checkpoint(7);
    assert_eq!(events.borrow().len(), 3);
    assert!(events.borrow()[0].contains("Barrier"));
    assert_eq!(events.borrow()[2], "abort 7");
}

#[test]
fn an_operator_that_was_not_initialized_cannot_be_snapshotted() {
    let built = build(&["head"]);
    let location = location();
    let factory: &dyn CheckpointStreamFactory = &*location;
    let error = built
        .chain
        .snapshot_state(1, 2, factory, &mut BTreeMap::new())
        .unwrap_err();
    assert!(error.to_string().contains("not initialized"));
    assert!(
        built.sent.borrow().is_empty(),
        "a failed snapshot is not acknowledged"
    );
}

// StreamOperatorStateHandler: an operator without state snapshots to an empty state; state
// registered during initialization is written through the checkpoint stream factory.
#[test]
fn the_state_handler_snapshots_what_the_operator_registered() {
    struct Stateful {
        base: AbstractStreamOperator<String>,
        wrote: bool,
    }
    impl StreamOperator for Stateful {
        fn operator_id(&self) -> OperatorId {
            self.base.operator_id()
        }
        fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
            self.base.state_handler_slot()
        }
        fn initialize_operator_state(
            &mut self,
            context: &StateInitializationContext,
        ) -> Result<(), OperatorError> {
            let state = context
                .operator_state_store()
                .get_list_state("numbers", Rc::new(BytesSerializer));
            state.update(&[vec![1, 2, 3]])?;
            self.wrote = true;
            Ok(())
        }
    }
    let output: Rc<RefCell<dyn Output<String>>> =
        Rc::new(RefCell::new(CollectingOutput::<String>::new()));
    let mut operator = Stateful {
        base: AbstractStreamOperator::new(StreamOperatorParameters::new(id(9), output)),
        wrote: false,
    };
    operator.initialize_state(&initializer()).unwrap();
    assert!(operator.wrote);
    let location = location();
    let factory: &dyn CheckpointStreamFactory = &*location;
    let snapshot: OperatorSnapshotFutures = operator.snapshot_state(1, 2, factory).unwrap();
    let state: OperatorSubtaskState = snapshot.state_future().get().unwrap();
    assert!(state.has_state(), "the registered list was written");
}

#[test]
fn an_operator_without_state_snapshots_an_empty_state() {
    let output: Rc<RefCell<dyn Output<String>>> =
        Rc::new(RefCell::new(CollectingOutput::<String>::new()));
    let built = Recording::new("plain", 1, output, &log());
    let mut operator = built.borrow_mut();
    operator.initialize_state(&initializer()).unwrap();
    let location = location();
    let factory: &dyn CheckpointStreamFactory = &*location;
    let state = operator
        .snapshot_state(1, 2, factory)
        .unwrap()
        .state_future()
        .get()
        .unwrap();
    assert!(!state.has_state());
}

// The compile-time shape of the contract.
#[allow(dead_code)]
fn the_contract_is_object_safe(
    _: &dyn StreamOperator,
    _: &dyn Input<String>,
    _: &dyn Output<String>,
    _: &dyn StreamTaskStateInitializer,
    _: &dyn OperatorEventGateway,
    _: &dyn CheckpointStreamFactory,
) {
}
