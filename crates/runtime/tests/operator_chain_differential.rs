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
// Differential checks of the Koral operator chain against Flink's.

//! The operator chain against the Flink classes.
//!
//! `fixtures/operator_chain_traces.txt` is the output of `fixtures/OperatorChainDiffGen.java`: the
//! same scenarios run through Flink's own `RegularOperatorChain`, `StreamOperatorWrapper`,
//! `ChainingOutput` and `BroadcastingOutputCollector` on JDK 25 (the data path is the unmodified
//! source of the pinned commit; the chain and the wrapper are `flink-runtime` 2.1.0, the last
//! release before the pin; the header of the generator says how it was made). Each line is
//! `scenario<TAB>index<TAB>event`. This file runs the same scenarios against the port, with test
//! operators that write the same events, and the traces must be equal line for line.
//!
//! Two lines differ in how the failure is reported, not in what happens, and the comparison
//! normalizes them:
//!
//! - Flink's `finishOperators` waits for the operator's `finish` in the mailbox, so a failure
//!   arrives wrapped in an `ExecutionException` (`finish-failure`). The mailbox belongs to the
//!   stream task, which is the next ticket; until it lands the port returns the operator's own
//!   failure, and only the failure's message is compared.
//! - Flink snapshots into a map that keeps the insertion order the generator asked for; the port's
//!   map is ordered by operator id, so the order of the snapshots is read from the order of the
//!   `snapshot` calls, which is what Flink's insertion order is as well.

use koral_connector_api::eventtime::Watermark;
use koral_runtime::chain::{
    BroadcastingOutputCollector, ChainingOutput, ExceptionInChainedOperatorException,
    OperatorEventDispatcher, OperatorServices, RegularOperatorChain, TaskOperatorEventGateway,
};
use koral_runtime::coordination::{JobId, OperatorEvent};
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    AbstractStreamOperator, BoundedOneInput, Input, OperatorError, Output, StopMode,
    StreamOperator, StreamOperatorParameters, StreamOperatorStateHandler,
    StreamTaskStateInitializerImpl,
};
use koral_runtime::state::{
    CheckpointStorage, CheckpointStreamFactory, FunctionSnapshotContext,
    JobManagerCheckpointStorage, StateInitializationContext,
};
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::test_utils::TestTask;
use koral_runtime::watermarkstatus::WatermarkStatus;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;

const TRACES: &str = include_str!("fixtures/operator_chain_traces.txt");

type Log = Rc<RefCell<Vec<String>>>;

fn note(log: &Log, text: impl Into<String>) {
    log.borrow_mut().push(text.into());
}

#[derive(Debug)]
struct Boom(&'static str);

impl fmt::Display for Boom {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Boom {}

/// Flink's `OperatorChainDiffGen.Op`: passes everything on and writes every call to the log.
struct Op {
    base: AbstractStreamOperator<String>,
    name: String,
    log: Log,
    bounded: bool,
    fail_complete: bool,
    fail_close: bool,
    fail_finish: bool,
    fail_element: bool,
}

impl Op {
    fn say(&self, what: impl fmt::Display) {
        note(&self.log, format!("[{}]: {what}", self.name));
    }
}

impl StreamOperator for Op {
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
        self.say("initialize state");
        Ok(())
    }

    fn snapshot_operator_state(
        &mut self,
        context: &FunctionSnapshotContext,
    ) -> Result<(), OperatorError> {
        self.say(format!("snapshot {}", context.checkpoint_id()));
        Ok(())
    }

    fn open(&mut self) -> Result<(), OperatorError> {
        self.say("open");
        Ok(())
    }

    fn finish(&mut self) -> Result<(), OperatorError> {
        self.say("finish");
        if self.fail_finish {
            return Err(Box::new(Boom("test exception at finishing")));
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), OperatorError> {
        self.say("close");
        if self.fail_close {
            return Err(Box::new(Boom("close failed")));
        }
        Ok(())
    }

    fn prepare_snapshot_pre_barrier(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.say(format!("prepare {checkpoint_id}"));
        Ok(())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.say(format!("complete {checkpoint_id}"));
        if self.fail_complete {
            return Err(Box::new(Boom("complete failed")));
        }
        Ok(())
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: i64) -> Result<(), OperatorError> {
        self.say(format!("aborted {checkpoint_id}"));
        Ok(())
    }

    fn as_bounded_one_input(&mut self) -> Option<&mut dyn BoundedOneInput> {
        if self.bounded { Some(self) } else { None }
    }
}

impl BoundedOneInput for Op {
    fn end_input(&mut self) -> Result<(), OperatorError> {
        self.say("end of input");
        Ok(())
    }
}

impl Input<String> for Op {
    fn process_element(&mut self, element: &StreamRecord<String>) -> Result<(), OperatorError> {
        self.say(format!("element {}", element.value()));
        if self.fail_element {
            return Err(Box::new(Boom("boom")));
        }
        self.base.output().borrow_mut().collect(element)
    }

    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.say(format!("watermark {}", mark.timestamp()));
        self.base.process_watermark(mark)
    }

    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.say(format!("status {}", status_text(status)));
        self.base.process_watermark_status(status)
    }
}

fn status_text(status: WatermarkStatus) -> &'static str {
    if status.is_idle() { "Idle" } else { "Active" }
}

/// Flink's `TailOutput`/`NamedOutput`: logs every element with a prefix.
struct LogOutput {
    log: Log,
    prefix: String,
}

impl LogOutput {
    fn shared(log: &Log, prefix: &str) -> Rc<RefCell<dyn Output<String>>> {
        Rc::new(RefCell::new(Self {
            log: Rc::clone(log),
            prefix: prefix.to_owned(),
        }))
    }

    fn say(&self, what: impl fmt::Display) {
        note(&self.log, format!("{}: {what}", self.prefix));
    }
}

impl Output<String> for LogOutput {
    fn collect(&mut self, record: &StreamRecord<String>) -> Result<(), OperatorError> {
        let timestamp = if record.has_timestamp() {
            record.timestamp().to_string()
        } else {
            "-".to_owned()
        };
        self.say(format!("record {} ts {timestamp}", record.value()));
        Ok(())
    }

    fn emit_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.say(format!("watermark {}", mark.timestamp()));
        Ok(())
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.say(format!("status {}", status_text(status)));
        Ok(())
    }
}

struct NoGateway;

impl TaskOperatorEventGateway for NoGateway {
    fn send_operator_event_to_coordinator(&self, _: OperatorId, _: Box<dyn OperatorEvent>) {}
}

struct Built {
    task: TestTask,
    chain: RegularOperatorChain<String, Op>,
    operators: Vec<Rc<RefCell<Op>>>,
}

fn op(name: &str, number: u128, output: Rc<RefCell<dyn Output<String>>>, log: &Log) -> Op {
    Op {
        base: AbstractStreamOperator::new(StreamOperatorParameters::new(
            OperatorId::new(number),
            output,
        )),
        name: name.to_owned(),
        log: Rc::clone(log),
        bounded: true,
        fail_complete: false,
        fail_close: false,
        fail_finish: false,
        fail_element: false,
    }
}

/// `names` head first. The last operator emits into a broadcast of one output that logs it.
fn build(log: &Log, names: &[&str], configure: impl Fn(&mut Op)) -> Built {
    let mut output: Rc<RefCell<dyn Output<String>>> =
        Rc::new(RefCell::new(BroadcastingOutputCollector::new(vec![
            LogOutput::shared(log, "tail output"),
        ])));
    let task = TestTask::new();
    let mut operators = Vec::new();
    let mut chained: Vec<(Rc<RefCell<dyn StreamOperator>>, OperatorServices)> = Vec::new();
    let mut head = None;
    for (position, name) in names.iter().enumerate().rev() {
        let mut operator = op(name, position as u128 + 1, Rc::clone(&output), log);
        configure(&mut operator);
        let operator = Rc::new(RefCell::new(operator));
        operators.insert(0, Rc::clone(&operator));
        if position == 0 {
            head = Some(operator);
        } else {
            let input: Rc<RefCell<dyn Input<String>>> = operator.clone();
            output = Rc::new(RefCell::new(ChainingOutput::new(input)));
            chained.push((operator, task.services(position as i32)));
        }
    }
    let chain = RegularOperatorChain::new(
        chained,
        head.expect("a head"),
        task.services(0),
        output,
        Vec::new(),
        Rc::new(OperatorEventDispatcher::new(Rc::new(NoGateway))),
    );
    Built {
        task,
        chain,
        operators,
    }
}

/// Flink's `describe`: `Chained(message)` for a wrapper, then its cause; the leaf's message.
fn describe(error: &OperatorError) -> String {
    let mut parts = Vec::new();
    let mut current: &(dyn std::error::Error + 'static) = error.as_ref();
    loop {
        if let Some(chained) = current.downcast_ref::<ExceptionInChainedOperatorException>() {
            parts.push(format!("Chained({chained})"));
            current = chained.cause();
        } else {
            parts.push(current.to_string());
            return parts.join(" <- ");
        }
    }
}

fn scenario(body: impl FnOnce(&Log) -> Result<(), OperatorError>) -> Vec<String> {
    let log: Log = Rc::default();
    if let Err(error) = body(&log) {
        note(&log, format!("thrown: {}", describe(&error)));
    }
    log.take()
}

fn location() -> Box<dyn koral_runtime::state::CheckpointStorageLocation> {
    JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap()
        .initialize_location_for_checkpoint(1)
        .unwrap()
}

const THREE: [&str; 3] = ["head", "middle", "tail"];

fn lifecycle() -> Vec<String> {
    scenario(|log| {
        let mut built = build(log, &THREE, |_| {});
        built
            .chain
            .initialize_state_and_open_operators(&StreamTaskStateInitializerImpl::new(None))?;
        note(
            log,
            "-- an element, a watermark status and a watermark from the head",
        );
        {
            let mut head = built.operators[0].borrow_mut();
            head.process_element(&StreamRecord::with_timestamp("a".to_owned(), 7))?;
            head.process_watermark_status(WatermarkStatus::Idle)?;
            head.process_watermark_status(WatermarkStatus::Active)?;
            head.process_watermark(Watermark::new(9))?;
        }
        note(log, "-- a checkpoint");
        built.chain.prepare_snapshot_pre_barrier(5)?;
        let location = location();
        let factory: &dyn CheckpointStreamFactory = &*location;
        let mut snapshots = BTreeMap::new();
        built.chain.snapshot_state(5, 50, factory, &mut snapshots)?;
        let order: Vec<String> = log
            .borrow()
            .iter()
            .filter(|line| line.ends_with("snapshot 5"))
            .map(|line| line[1..line.find(']').unwrap()].to_owned())
            .collect();
        assert_eq!(snapshots.len(), 3);
        note(log, format!("snapshot map order: {}", order.join(" ")));
        built.chain.notify_checkpoint_complete(5)?;
        built.chain.notify_checkpoint_aborted(6)?;
        note(log, "-- the end of the input");
        built.chain.end_input(1)?;
        built
            .chain
            .finish_operators(StopMode::Drain, &mut built.task.yielder())?;
        note(log, "-- closing");
        built.chain.close_all_operators()?;
        note(log, "-- a closed chain skips its operators");
        built.chain.prepare_snapshot_pre_barrier(8)?;
        built.chain.notify_checkpoint_complete(8)?;
        built
            .chain
            .snapshot_state(8, 80, factory, &mut BTreeMap::new())?;
        Ok(())
    })
}

fn finish_no_drain() -> Vec<String> {
    scenario(|log| {
        let mut built = build(log, &THREE, |_| {});
        built
            .chain
            .finish_operators(StopMode::NoDrain, &mut built.task.yielder())
    })
}

fn finish_without_bounded_input() -> Vec<String> {
    scenario(|log| {
        // The middle operator is not a `BoundedOneInput`.
        let mut built = build(log, &THREE, |operator| {
            operator.bounded = operator.name != "middle";
        });
        built
            .chain
            .finish_operators(StopMode::Drain, &mut built.task.yielder())
    })
}

fn finish_failure() -> Vec<String> {
    scenario(|log| {
        let mut built = build(log, &["only"], |operator| operator.fail_finish = true);
        built
            .chain
            .finish_operators(StopMode::Drain, &mut built.task.yielder())
    })
}

fn complete_failures() -> Vec<String> {
    scenario(|log| {
        let built = build(log, &THREE, |operator| {
            operator.fail_complete = operator.name != "tail";
        });
        built.chain.notify_checkpoint_complete(3)
    })
}

fn close_failures() -> Vec<String> {
    scenario(|log| {
        let built = build(log, &THREE, |operator| {
            operator.fail_close = operator.name != "tail";
        });
        built.chain.close_all_operators()
    })
}

fn element_failure(names: &[&str]) -> Vec<String> {
    scenario(|log| {
        let built = build(log, names, |operator| {
            operator.fail_element = operator.name == "tail";
        });
        built.operators[0]
            .borrow_mut()
            .process_element(&StreamRecord::new("x".to_owned()))
    })
}

/// What an input receives, as `CollectingInput` of the generator writes it.
struct CollectingInput(Log);

impl Input<String> for CollectingInput {
    fn process_element(&mut self, element: &StreamRecord<String>) -> Result<(), OperatorError> {
        let timestamp = if element.has_timestamp() {
            element.timestamp().to_string()
        } else {
            "-".to_owned()
        };
        note(
            &self.0,
            format!("input: record {} ts {timestamp}", element.value()),
        );
        Ok(())
    }

    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        let text = if mark == Watermark::MAX_WATERMARK {
            "MAX".to_owned()
        } else {
            mark.timestamp().to_string()
        };
        note(&self.0, format!("input: watermark {text}"));
        Ok(())
    }

    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        note(&self.0, format!("input: status {}", status_text(status)));
        Ok(())
    }
}

fn chaining_output_statuses() -> Vec<String> {
    scenario(|log| {
        let input: Rc<RefCell<dyn Input<String>>> =
            Rc::new(RefCell::new(CollectingInput(Rc::clone(log))));
        let mut output = ChainingOutput::new(input);
        output.emit_watermark_status(WatermarkStatus::Active)?;
        output.emit_watermark_status(WatermarkStatus::Idle)?;
        output.emit_watermark_status(WatermarkStatus::Idle)?;
        output.emit_watermark(Watermark::new(1))?;
        output.emit_watermark(Watermark::MAX_WATERMARK)?;
        output.emit_watermark_status(WatermarkStatus::Active)?;
        output.emit_watermark(Watermark::MAX_WATERMARK)?;
        output.emit_watermark_status(WatermarkStatus::Active)?;
        output.collect(&StreamRecord::with_timestamp("r".to_owned(), 3))
    })
}

fn broadcast_order() -> Vec<String> {
    scenario(|log| {
        let mut broadcast = BroadcastingOutputCollector::new(vec![
            LogOutput::shared(log, "first"),
            LogOutput::shared(log, "second"),
        ]);
        broadcast.collect(&StreamRecord::new("a".to_owned()))?;
        broadcast.emit_watermark(Watermark::new(3))?;
        broadcast.emit_watermark_status(WatermarkStatus::Idle)?;
        BroadcastingOutputCollector::<String>::new(Vec::new())
            .collect(&StreamRecord::new("nobody".to_owned()))?;
        note(log, "an empty broadcast drops");
        Ok(())
    })
}

fn recorded() -> BTreeMap<String, Vec<String>> {
    let mut scenarios: BTreeMap<String, Vec<(usize, String)>> = BTreeMap::new();
    for line in TRACES.lines() {
        let mut fields = line.splitn(3, '\t');
        let name = fields.next().expect("a scenario name").to_owned();
        let index: usize = fields.next().expect("an index").parse().unwrap();
        let event = fields.next().expect("an event").to_owned();
        scenarios.entry(name).or_default().push((index, event));
    }
    scenarios
        .into_iter()
        .map(|(name, mut events)| {
            events.sort();
            assert!(
                events.iter().enumerate().all(|(i, (index, _))| i == *index),
                "the indexes of {name} are consecutive"
            );
            (name, events.into_iter().map(|(_, event)| event).collect())
        })
        .collect()
}

/// Flink wraps the failure of `finish` in the `ExecutionException` of the mailbox future; the
/// message of the failure is what is compared (see the module documentation).
fn without_the_mailbox_wrapper(events: Vec<String>) -> Vec<String> {
    events
        .into_iter()
        .map(|event| match event.strip_prefix("thrown: ") {
            Some(failure) => match failure.rsplit_once(" <- ") {
                Some((_, cause)) => format!("thrown: {cause}"),
                None => event,
            },
            None => event,
        })
        .collect()
}

#[test]
fn every_recorded_scenario_is_replayed_and_the_traces_are_equal() {
    let mut ported: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    ported.insert("lifecycle", lifecycle());
    ported.insert("finish-no-drain", finish_no_drain());
    ported.insert(
        "finish-without-bounded-input",
        finish_without_bounded_input(),
    );
    ported.insert("finish-failure", finish_failure());
    ported.insert("complete-failures", complete_failures());
    ported.insert("close-failures", close_failures());
    ported.insert(
        "element-failure-one-hop",
        element_failure(&["head", "tail"]),
    );
    ported.insert("element-failure-two-hops", element_failure(&THREE));
    ported.insert("chaining-output-statuses", chaining_output_statuses());
    ported.insert("broadcast-order", broadcast_order());

    let mut recorded = recorded();
    for (name, replayed) in ported {
        let Some(expected) = recorded.remove(name) else {
            // A scenario with no output (finish-no-drain) has no line.
            assert!(
                replayed.is_empty(),
                "{name} has no recorded trace: {replayed:?}"
            );
            continue;
        };
        let expected = if name == "finish-failure" {
            without_the_mailbox_wrapper(expected)
        } else {
            expected
        };
        assert_eq!(replayed, expected, "scenario {name}");
    }
    assert!(
        recorded.is_empty(),
        "recorded scenarios with no port: {:?}",
        recorded.keys().collect::<Vec<_>>()
    );
}
