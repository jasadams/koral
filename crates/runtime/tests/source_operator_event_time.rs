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
// streaming/api/operators/source/SourceOperatorEventTimeTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d. The progressive/no-op split is
// this port's step boundary; every scenario below runs against the same
// `SourceOperator` driver. Progressive scenarios are mirrored by no-op main and
// per-split checks where the output shape differs; the remaining no-op cases
// would only repeat the same empty-watermark assertion.

use koral_connector_api::InputStatus;
use koral_connector_api::eventtime::{
    TimestampAssigner, Watermark, WatermarkGenerator, WatermarkOutput,
};
use koral_connector_api::processing_time::ProcessingTimeService;
use koral_connector_api::source::{ReaderOutput, SourceReader};
use koral_runtime::coordination::OperatorEvent;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    OperatorEventHandler, Output, StreamOperator, StreamOperatorParameters,
};
use koral_runtime::source::event::AddSplitEvent;
use koral_runtime::source::operator::{DataInputStatus, OperatorEventGateway, SourceOperator};
use koral_runtime::source::timestamps::{
    ProgressiveTimestampsAndWatermarks, TimestampsAndWatermarks, WatermarkGeneratorFactory,
};
use koral_runtime::state::{DefaultOperatorStateBackend, StateInitializationContext};
use koral_runtime::test_utils::{
    CollectingDataOutput, CollectingOutput, DataOutputEvent, TestProcessingTimeService, TestSplit,
    TestSplitSerializer, blocking_reader_closer,
};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

type ReaderAction = Box<dyn Fn(&mut dyn ReaderOutput<i64>)>;
type ReaderActions = Vec<ReaderAction>;

struct RecordTimestampAssigner;

impl TimestampAssigner<i64> for RecordTimestampAssigner {
    fn extract_timestamp(&mut self, _element: &i64, record_timestamp: i64) -> i64 {
        record_timestamp
    }
}

struct OnEventWatermarks;

impl WatermarkGenerator<i64> for OnEventWatermarks {
    fn on_event(&mut self, _event: &i64, event_timestamp: i64, output: &mut dyn WatermarkOutput) {
        output.emit_watermark(Watermark::new(event_timestamp));
    }

    fn on_periodic_emit(&mut self, _output: &mut dyn WatermarkOutput) {}
}

struct OnPeriodicWatermarks {
    last_timestamp: Option<i64>,
}

impl WatermarkGenerator<i64> for OnPeriodicWatermarks {
    fn on_event(&mut self, _event: &i64, event_timestamp: i64, _output: &mut dyn WatermarkOutput) {
        self.last_timestamp = Some(event_timestamp);
    }

    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkOutput) {
        if let Some(timestamp) = self.last_timestamp {
            output.emit_watermark(Watermark::new(timestamp));
        }
    }
}

struct ScriptedReader {
    actions: VecDeque<ReaderAction>,
}

impl SourceReader<i64, TestSplit> for ScriptedReader {
    fn start(&mut self) {}

    fn poll_next(
        &mut self,
        output: &mut dyn ReaderOutput<i64>,
    ) -> Result<InputStatus, koral_connector_api::SourceError> {
        if let Some(action) = self.actions.pop_front() {
            action(output);
            Ok(InputStatus::MoreAvailable)
        } else {
            Ok(InputStatus::EndOfInput)
        }
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Vec<TestSplit> {
        Vec::new()
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        Box::pin(std::future::pending())
    }

    fn add_splits(&mut self, _splits: Vec<TestSplit>) {}

    fn notify_no_more_splits(&mut self) {}

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(async {})
    }
}

struct RecordingGateway {
    events: Rc<RefCell<Vec<Box<dyn std::any::Any>>>>,
}

impl OperatorEventGateway for RecordingGateway {
    fn send_event_to_coordinator(&self, event: Box<dyn OperatorEvent>) {
        let event: Box<dyn std::any::Any> = event;
        self.events.borrow_mut().push(event);
    }
}

fn create_operator(
    actions: ReaderActions,
    emit_progressive_watermarks: bool,
    generator_factory: Rc<dyn WatermarkGeneratorFactory<i64>>,
) -> (SourceOperator<i64, TestSplit>, TestProcessingTimeService) {
    create_operator_with_restored(
        actions,
        emit_progressive_watermarks,
        generator_factory,
        Vec::new(),
    )
}

fn create_operator_with_restored(
    actions: ReaderActions,
    emit_progressive_watermarks: bool,
    generator_factory: Rc<dyn WatermarkGeneratorFactory<i64>>,
    restored_splits: Vec<TestSplit>,
) -> (SourceOperator<i64, TestSplit>, TestProcessingTimeService) {
    let time_service = TestProcessingTimeService::with_current_time(0);
    let event_time_logic: Box<dyn TimestampsAndWatermarks<i64>> = if emit_progressive_watermarks {
        Box::new(ProgressiveTimestampsAndWatermarks::new(
            Rc::new(RefCell::new(RecordTimestampAssigner)),
            generator_factory,
            Rc::new(time_service.clone()),
            100,
        ))
    } else {
        Box::new(
            koral_runtime::source::timestamps::NoOpTimestampsAndWatermarks::new(Rc::new(
                RefCell::new(RecordTimestampAssigner),
            )),
        )
    };
    let gateway = Rc::new(RecordingGateway {
        events: Rc::new(RefCell::new(Vec::new())),
    });
    let output: Rc<RefCell<dyn Output<i64>>> =
        Rc::new(RefCell::new(CollectingOutput::<i64>::new()));
    let mut operator = SourceOperator::new(
        StreamOperatorParameters::new(OperatorId::new(1), output)
            .with_processing_time_service(Rc::new(time_service.clone())),
        Box::new(ScriptedReader {
            actions: actions.into(),
        }),
        Rc::new(TestSplitSerializer),
        gateway,
        event_time_logic,
        0,
        "localhost".to_owned(),
        false,
        blocking_reader_closer(),
    );
    let backend = DefaultOperatorStateBackend::new();
    backend
        .get_list_state("SourceReaderState", Rc::new(TestSplitSerializer))
        .update(&restored_splits)
        .expect("the splits are written to the list state");
    operator
        .initialize_operator_state(&StateInitializationContext::new(None, backend))
        .expect("the state initializes");
    operator.open().expect("the operator opens");
    (operator, time_service)
}

fn event_generator() -> Rc<dyn WatermarkGeneratorFactory<i64>> {
    Rc::new(|| -> Box<dyn WatermarkGenerator<i64>> { Box::new(OnEventWatermarks) })
}

fn periodic_generator() -> Rc<dyn WatermarkGeneratorFactory<i64>> {
    Rc::new(|| -> Box<dyn WatermarkGenerator<i64>> {
        Box::new(OnPeriodicWatermarks {
            last_timestamp: None,
        })
    })
}

fn run_to_end(
    operator: &mut SourceOperator<i64, TestSplit>,
    time_service: &TestProcessingTimeService,
) -> Vec<DataOutputEvent<i64>> {
    let output = CollectingDataOutput::<i64>::new();
    let events = output.events.clone();
    let shared = output.shared();
    while operator.emit_next(shared.clone()).expect("poll succeeds") != DataInputStatus::EndOfInput
    {
        time_service.set_current_time(time_service.get_current_processing_time() + 100);
    }
    events.borrow().clone()
}

fn watermarks(events: &[DataOutputEvent<i64>]) -> Vec<Watermark> {
    events
        .iter()
        .filter_map(|event| match event {
            DataOutputEvent::Watermark(watermark) => Some(*watermark),
            _ => None,
        })
        .collect()
}

#[test]
fn main_output_event_watermarks() {
    let actions: ReaderActions = vec![
        Box::new(|output| output.collect_with_timestamp(0, 100).unwrap()),
        Box::new(|output| output.collect_with_timestamp(0, 120).unwrap()),
        Box::new(|output| output.collect_with_timestamp(0, 110).unwrap()),
    ];
    let (mut operator, time_service) = create_operator(actions, true, event_generator());
    let events = run_to_end(&mut operator, &time_service);

    assert_eq!(
        watermarks(&events),
        [Watermark::new(100), Watermark::new(120)]
    );
}

#[test]
fn main_output_periodic_watermarks() {
    let actions: ReaderActions = vec![
        Box::new(|output| output.collect_with_timestamp(0, 100).unwrap()),
        Box::new(|output| output.collect_with_timestamp(0, 120).unwrap()),
        Box::new(|output| output.collect_with_timestamp(0, 110).unwrap()),
    ];
    let (mut operator, time_service) = create_operator(actions, true, periodic_generator());
    let events = run_to_end(&mut operator, &time_service);

    assert_eq!(
        watermarks(&events),
        [Watermark::new(100), Watermark::new(120)]
    );
}

#[test]
fn no_op_event_time_emits_no_watermarks() {
    let actions: ReaderActions = vec![
        Box::new(|output| output.collect_with_timestamp(0, 100).unwrap()),
        Box::new(|output| output.collect_with_timestamp(0, 120).unwrap()),
    ];
    let (mut operator, time_service) = create_operator(actions, false, periodic_generator());
    let events = run_to_end(&mut operator, &time_service);

    assert!(watermarks(&events).is_empty());
}

#[test]
fn per_split_output_event_watermarks() {
    let actions: ReaderActions = vec![
        Box::new(|output| {
            output.create_output_for_split("one");
            output.create_output_for_split("two");
        }),
        Box::new(|output| {
            output
                .create_output_for_split("one")
                .collect_with_timestamp(0, 100)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("two")
                .collect_with_timestamp(0, 200)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("one")
                .collect_with_timestamp(0, 150)
                .unwrap();
        }),
        Box::new(|output| output.release_output_for_split("one")),
        Box::new(|output| {
            output
                .create_output_for_split("two")
                .collect_with_timestamp(0, 200)
                .unwrap();
        }),
    ];
    let (mut operator, time_service) = create_operator(actions, true, event_generator());
    let events = run_to_end(&mut operator, &time_service);

    assert_eq!(
        watermarks(&events),
        [
            Watermark::new(100),
            Watermark::new(150),
            Watermark::new(200)
        ]
    );
}

#[test]
fn per_split_output_periodic_watermarks() {
    let actions: ReaderActions = vec![
        Box::new(|output| {
            output.create_output_for_split("A");
            output.create_output_for_split("B");
        }),
        Box::new(|output| {
            output
                .create_output_for_split("A")
                .collect_with_timestamp(0, 100)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("B")
                .collect_with_timestamp(0, 200)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("A")
                .collect_with_timestamp(0, 150)
                .unwrap();
        }),
        Box::new(|output| output.release_output_for_split("A")),
        Box::new(|output| {
            output
                .create_output_for_split("B")
                .collect_with_timestamp(0, 200)
                .unwrap();
        }),
    ];
    let (mut operator, time_service) = create_operator(actions, true, periodic_generator());
    let events = run_to_end(&mut operator, &time_service);

    assert_eq!(
        watermarks(&events),
        [
            Watermark::new(100),
            Watermark::new(150),
            Watermark::new(200)
        ]
    );
}

#[test]
fn creating_split_output_on_split_addition() {
    let actions: ReaderActions = vec![
        Box::new(|output| {
            output
                .create_output_for_split("1")
                .collect_with_timestamp(0, 100)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("1")
                .collect_with_timestamp(0, 200)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("1")
                .collect_with_timestamp(0, 300)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("2")
                .collect_with_timestamp(0, 150)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("2")
                .collect_with_timestamp(0, 400)
                .unwrap();
        }),
    ];
    let (mut operator, time_service) = create_operator(actions, true, event_generator());
    let splits = [TestSplit::new("1"), TestSplit::new("2")];
    operator.handle_operator_event(Box::new(
        AddSplitEvent::new(&splits, &TestSplitSerializer).expect("the splits serialize"),
    ));
    let events = run_to_end(&mut operator, &time_service);

    assert_eq!(
        watermarks(&events),
        [Watermark::new(150), Watermark::new(300)]
    );
}

#[test]
fn main_and_per_split_watermark_idleness() {
    let actions: ReaderActions = vec![
        Box::new(|output| output.collect_with_timestamp(0, 100).unwrap()),
        Box::new(|output| output.mark_idle()),
        Box::new(|output| {
            output
                .create_output_for_split("1")
                .collect_with_timestamp(0, 150)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("2")
                .collect_with_timestamp(0, 200)
                .unwrap();
        }),
        Box::new(|output| output.create_output_for_split("1").mark_idle()),
        Box::new(|output| output.create_output_for_split("2").mark_idle()),
        Box::new(|output| output.collect_with_timestamp(0, 250).unwrap()),
        Box::new(|output| output.create_output_for_split("1").mark_idle()),
        Box::new(|output| output.create_output_for_split("2").mark_idle()),
        Box::new(|output| output.mark_idle()),
        Box::new(|output| {
            output
                .create_output_for_split("1")
                .collect_with_timestamp(0, 300)
                .unwrap();
        }),
    ];
    let (mut operator, time_service) = create_operator(actions, true, event_generator());
    let events = run_to_end(&mut operator, &time_service);

    assert_eq!(
        events,
        [
            DataOutputEvent::Record(koral_runtime::streamrecord::StreamRecord::with_timestamp(
                0, 100
            )),
            DataOutputEvent::Watermark(Watermark::new(100)),
            DataOutputEvent::WatermarkStatus(koral_runtime::watermarkstatus::WatermarkStatus::IDLE),
            DataOutputEvent::Record(koral_runtime::streamrecord::StreamRecord::with_timestamp(
                0, 150
            )),
            DataOutputEvent::WatermarkStatus(
                koral_runtime::watermarkstatus::WatermarkStatus::ACTIVE
            ),
            DataOutputEvent::Watermark(Watermark::new(150)),
            DataOutputEvent::Record(koral_runtime::streamrecord::StreamRecord::with_timestamp(
                0, 200
            )),
            DataOutputEvent::Watermark(Watermark::new(200)),
            DataOutputEvent::WatermarkStatus(koral_runtime::watermarkstatus::WatermarkStatus::IDLE),
            DataOutputEvent::Record(koral_runtime::streamrecord::StreamRecord::with_timestamp(
                0, 250
            )),
            DataOutputEvent::WatermarkStatus(
                koral_runtime::watermarkstatus::WatermarkStatus::ACTIVE
            ),
            DataOutputEvent::Watermark(Watermark::new(250)),
            DataOutputEvent::WatermarkStatus(koral_runtime::watermarkstatus::WatermarkStatus::IDLE),
            DataOutputEvent::Record(koral_runtime::streamrecord::StreamRecord::with_timestamp(
                0, 300
            )),
            DataOutputEvent::WatermarkStatus(
                koral_runtime::watermarkstatus::WatermarkStatus::ACTIVE
            ),
            DataOutputEvent::Watermark(Watermark::new(300)),
        ]
    );
}

#[test]
fn resuming_split_without_advancing_watermark_emits_active() {
    let actions: ReaderActions = vec![
        Box::new(|output| {
            output
                .create_output_for_split("1")
                .collect_with_timestamp(0, 200)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("2")
                .collect_with_timestamp(0, 100)
                .unwrap();
        }),
        Box::new(|output| output.create_output_for_split("1").mark_idle()),
        Box::new(|output| output.create_output_for_split("2").mark_idle()),
        Box::new(|output| {
            output
                .create_output_for_split("1")
                .collect_with_timestamp(0, 150)
                .unwrap();
        }),
    ];
    let (mut operator, time_service) = create_operator(actions, true, event_generator());
    let events = run_to_end(&mut operator, &time_service);

    assert_eq!(
        events,
        [
            DataOutputEvent::Record(koral_runtime::streamrecord::StreamRecord::with_timestamp(
                0, 200
            )),
            DataOutputEvent::Watermark(Watermark::new(200)),
            DataOutputEvent::Record(koral_runtime::streamrecord::StreamRecord::with_timestamp(
                0, 100
            )),
            DataOutputEvent::WatermarkStatus(koral_runtime::watermarkstatus::WatermarkStatus::IDLE),
            DataOutputEvent::Record(koral_runtime::streamrecord::StreamRecord::with_timestamp(
                0, 150
            )),
            DataOutputEvent::WatermarkStatus(
                koral_runtime::watermarkstatus::WatermarkStatus::ACTIVE
            ),
        ]
    );
}

#[test]
fn per_partition_watermarks_after_recovery() {
    let actions: ReaderActions = vec![
        Box::new(|output| {
            output
                .create_output_for_split("0")
                .collect_with_timestamp(0, 1042)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("0")
                .collect_with_timestamp(0, 1044)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("1")
                .collect_with_timestamp(0, 42)
                .unwrap();
        }),
    ];
    let (mut operator, _time_service) = create_operator_with_restored(
        actions,
        true,
        event_generator(),
        vec![TestSplit::new("0"), TestSplit::new("1")],
    );
    let output = CollectingDataOutput::<i64>::new();
    let events = output.events.clone();
    let shared = output.shared();

    assert_eq!(
        operator.emit_next(shared.clone()).expect("poll succeeds"),
        DataInputStatus::MoreAvailable
    );
    assert!(watermarks(&events.borrow()).is_empty());

    assert_eq!(
        operator.emit_next(shared.clone()).expect("poll succeeds"),
        DataInputStatus::MoreAvailable
    );
    assert_eq!(
        operator.emit_next(shared).expect("poll succeeds"),
        DataInputStatus::MoreAvailable
    );
    assert_eq!(watermarks(&events.borrow()), [Watermark::new(42)]);
}

#[test]
fn no_op_per_split_output_emits_no_watermarks() {
    let actions: ReaderActions = vec![
        Box::new(|output| {
            output.create_output_for_split("one");
            output.create_output_for_split("two");
        }),
        Box::new(|output| {
            output
                .create_output_for_split("one")
                .collect_with_timestamp(0, 100)
                .unwrap();
        }),
        Box::new(|output| {
            output
                .create_output_for_split("two")
                .collect_with_timestamp(0, 200)
                .unwrap();
        }),
        Box::new(|output| output.create_output_for_split("one").mark_idle()),
        Box::new(|output| output.create_output_for_split("two").mark_idle()),
    ];
    let (mut operator, time_service) = create_operator(actions, false, periodic_generator());
    let events = run_to_end(&mut operator, &time_service);

    assert_eq!(events.len(), 2);
    assert!(watermarks(&events).is_empty());
    assert!(
        events
            .iter()
            .all(|event| matches!(event, DataOutputEvent::Record(_)))
    );
}
