//! The watermark assigner operator against what Flink's `WatermarkAssignerOperator` does: the
//! watermark of each row, the eager and the periodic emission, upstream watermarks, idleness, the
//! end of input and a NULL rowtime.

mod support;

use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, TimestampMillisecondArray, TimestampSecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use koral_connector_api::eventtime::Watermark;
use koral_plan::{Expr, Function, WatermarkAssignerNode};
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    Input, OperatorError, Output, StreamOperator, StreamOperatorParameters,
};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::test_utils::TestProcessingTimeService;
use koral_runtime::watermarkstatus::WatermarkStatus;
use koral_table_runtime::{WatermarkAssignerOperator, calculate_processing_time_timer_interval};
use koral_types::{
    AcceptedChange, BoundSchema, Change, LogicalChangeId, LogicalOrder, LogicalRowId, RowImage,
    RowRef, RowTransition, TriggerContext,
};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use support::Recorder;

fn schema() -> Arc<BoundSchema> {
    support::schema(&[
        ("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        ("id", DataType::Int64, false),
    ])
}

/// An insert of one row per timestamp (`None` is a NULL rowtime).
fn change(timestamps: &[Option<i64>]) -> Change {
    let schema = schema();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampMillisecondArray::from(timestamps.to_vec())),
        Arc::new(Int64Array::from(vec![1; timestamps.len()])),
    ];
    let values = RecordBatch::try_new(schema.arrow().clone(), columns).unwrap();
    let transitions = (0..timestamps.len())
        .map(|row| RowTransition {
            row_id: LogicalRowId(row as u128),
            before: None,
            after: Some(RowImage {
                value: RowRef { row },
                original_clock: None,
                order: LogicalOrder(row as u128),
            }),
        })
        .collect();
    Change::new(
        schema,
        values,
        AcceptedChange {
            id: LogicalChangeId(1),
            trigger: TriggerContext::None,
            order: LogicalOrder(1),
            transitions,
        },
    )
    .unwrap()
}

/// `WATERMARK FOR ts AS ts - INTERVAL '5' SECOND`.
fn node(idle_timeout: u64) -> WatermarkAssignerNode {
    let schema = schema();
    let expression = Expr::call(
        Function::Subtract,
        vec![
            Expr::column(&schema, 0).unwrap(),
            Expr::interval_millis(5_000),
        ],
    )
    .unwrap();
    WatermarkAssignerNode::new(schema, 0, expression, idle_timeout).unwrap()
}

struct Harness {
    operator: WatermarkAssignerOperator,
    output: Rc<RefCell<Recorder>>,
    time: Rc<TestProcessingTimeService>,
}

fn harness(interval: u64, idle_timeout: u64) -> Harness {
    let output = Rc::new(RefCell::new(Recorder::default()));
    let time = Rc::new(TestProcessingTimeService::with_current_time(1_000));
    let parameters = StreamOperatorParameters::new(OperatorId::new(1), output.clone())
        .with_processing_time_service(time.clone() as Rc<dyn ProcessingTimeService>);
    let mut operator =
        WatermarkAssignerOperator::new(parameters, &node(idle_timeout), interval).unwrap();
    operator.open().unwrap();
    Harness {
        operator,
        output,
        time,
    }
}

impl Harness {
    fn send(
        &mut self,
        timestamps: &[Option<i64>],
    ) -> Result<(), koral_runtime::operators::OperatorError> {
        self.operator
            .process_element(&StreamRecord::with_timestamp(change(timestamps), 42))
    }
}

#[test]
fn a_watermark_is_the_expression_of_the_row_and_the_element_is_forwarded() {
    let mut h = harness(200, 0);
    h.send(&[Some(10_000)]).unwrap();
    let out = h.output.borrow();
    // 10_000 - 5_000, emitted at once (5_000 - 0 > 200), and the record keeps its timestamp.
    assert_eq!(out.watermarks, [5_000]);
    assert_eq!(out.records.len(), 1);
    assert_eq!(out.records[0].timestamp(), 42);
}

#[test]
fn the_watermark_starts_at_zero_and_does_not_go_back() {
    let mut h = harness(200, 0);
    // 3_000 - 5_000 is negative: the watermark stays at 0 and nothing is emitted.
    h.send(&[Some(3_000)]).unwrap();
    assert!(h.output.borrow().watermarks.is_empty());
    h.send(&[Some(20_000)]).unwrap();
    // A later, lower row does not lower it.
    h.send(&[Some(12_000)]).unwrap();
    assert_eq!(h.output.borrow().watermarks, [15_000]);
}

#[test]
fn the_highest_row_of_a_change_decides() {
    let mut h = harness(200, 0);
    h.send(&[Some(10_000), Some(30_000), Some(20_000)]).unwrap();
    assert_eq!(h.output.borrow().watermarks, [25_000]);
}

#[test]
fn a_small_advance_waits_for_the_periodic_timer() {
    let mut h = harness(200, 0);
    // 5_150 - 5_000 = 150 is not more than the interval: not emitted with the element.
    h.send(&[Some(5_150)]).unwrap();
    assert!(h.output.borrow().watermarks.is_empty());
    h.time.advance(200);
    assert_eq!(h.output.borrow().watermarks, [150]);
    // The timer registers itself again, and emits nothing when nothing advanced.
    h.time.advance(200);
    assert_eq!(h.output.borrow().watermarks, [150]);
    h.send(&[Some(5_300)]).unwrap();
    h.time.advance(200);
    assert_eq!(h.output.borrow().watermarks, [150, 300]);
}

#[test]
fn a_null_rowtime_fails_the_task_with_flinks_message() {
    let mut h = harness(200, 0);
    let error = h.send(&[Some(10_000), None]).unwrap_err();
    assert_eq!(
        error.to_string(),
        "RowTime field should not be null, please convert it to a non-null long value."
    );
}

#[test]
fn upstream_watermarks_are_ignored_except_the_end_of_input() {
    let mut h = harness(200, 0);
    h.operator
        .process_watermark(Watermark::new(99_000))
        .unwrap();
    assert!(h.output.borrow().watermarks.is_empty());
    h.operator
        .process_watermark(Watermark::MAX_WATERMARK)
        .unwrap();
    assert_eq!(h.output.borrow().watermarks, [i64::MAX]);
    // finish emits MAX only when it has not been emitted.
    h.operator.finish().unwrap();
    assert_eq!(h.output.borrow().watermarks, [i64::MAX]);
}

#[test]
fn finish_emits_the_final_watermark() {
    let mut h = harness(200, 0);
    h.send(&[Some(10_000)]).unwrap();
    h.operator.finish().unwrap();
    assert_eq!(h.output.borrow().watermarks, [5_000, i64::MAX]);
}

#[test]
fn the_watermark_status_of_the_input_is_forwarded() {
    let mut h = harness(200, 0);
    h.operator
        .process_watermark_status(WatermarkStatus::IDLE)
        .unwrap();
    assert_eq!(h.output.borrow().statuses, [WatermarkStatus::IDLE]);
}

#[test]
fn a_source_that_sends_nothing_for_the_idle_timeout_is_marked_idle_and_active_again() {
    let mut h = harness(200, 1_000);
    h.send(&[Some(10_000)]).unwrap();
    // Elements arrived since the first check: the idle clock restarts at the first timer.
    h.time.advance(200);
    assert!(h.output.borrow().statuses.is_empty());
    h.time.advance(1_000);
    assert_eq!(h.output.borrow().statuses, [WatermarkStatus::IDLE]);
    // The next element marks the channel active again.
    h.send(&[Some(20_000)]).unwrap();
    assert_eq!(
        h.output.borrow().statuses,
        [WatermarkStatus::IDLE, WatermarkStatus::ACTIVE]
    );
}

#[test]
fn the_timer_interval_follows_flink() {
    assert_eq!(calculate_processing_time_timer_interval(200, 0), 200);
    assert_eq!(calculate_processing_time_timer_interval(0, 1_000), 1_000);
    // One interval more than five times the other: the smaller.
    assert_eq!(calculate_processing_time_timer_interval(200, 1_001), 200);
    assert_eq!(calculate_processing_time_timer_interval(1_001, 200), 200);
    // Otherwise a fifth of the smaller, at least 1.
    assert_eq!(calculate_processing_time_timer_interval(200, 1_000), 40);
    assert_eq!(calculate_processing_time_timer_interval(3, 4), 1);
}

/// An update of one row: the before image has `before`, the after image `after` (the rows 0 and 1).
fn update(before: Option<i64>, after: Option<i64>) -> Change {
    let schema = schema();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampMillisecondArray::from(vec![before, after])),
        Arc::new(Int64Array::from(vec![1, 1])),
    ];
    let values = RecordBatch::try_new(schema.arrow().clone(), columns).unwrap();
    let image = |row: usize| RowImage {
        value: RowRef { row },
        original_clock: None,
        order: LogicalOrder(row as u128),
    };
    Change::new(
        schema,
        values,
        AcceptedChange {
            id: LogicalChangeId(1),
            trigger: TriggerContext::None,
            order: LogicalOrder(1),
            transitions: vec![RowTransition {
                row_id: LogicalRowId(1),
                before: Some(image(0)),
                after: Some(image(1)),
            }],
        },
    )
    .unwrap()
}

#[test]
fn both_images_of_an_update_feed_the_generator_and_a_null_rowtime_in_either_fails() {
    // Flink's `-U` and `+U` rows both pass the generator: the higher of the two decides.
    let mut h = harness(200, 0);
    h.operator
        .process_element(&StreamRecord::new(update(Some(30_000), Some(10_000))))
        .unwrap();
    assert_eq!(h.output.borrow().watermarks, [25_000]);
    let mut h = harness(200, 0);
    let error = h
        .operator
        .process_element(&StreamRecord::new(update(None, Some(10_000))))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("RowTime field should not be null")
    );
}

#[test]
fn a_timestamp_of_whole_seconds_is_a_watermark_in_milliseconds() {
    let schema = support::schema(&[("ts", DataType::Timestamp(TimeUnit::Second, None), true)]);
    let expression = Expr::column(&schema, 0).unwrap();
    let node = WatermarkAssignerNode::new(schema.clone(), 0, expression, 0).unwrap();
    let values = RecordBatch::try_new(
        schema.arrow().clone(),
        vec![Arc::new(TimestampSecondArray::from(vec![100])) as ArrayRef],
    )
    .unwrap();
    let accepted = AcceptedChange {
        id: LogicalChangeId(1),
        trigger: TriggerContext::None,
        order: LogicalOrder(1),
        transitions: vec![RowTransition {
            row_id: LogicalRowId(1),
            before: None,
            after: Some(RowImage {
                value: RowRef { row: 0 },
                original_clock: None,
                order: LogicalOrder(1),
            }),
        }],
    };
    let output = Rc::new(RefCell::new(Recorder::default()));
    let time = Rc::new(TestProcessingTimeService::with_current_time(0));
    let parameters = StreamOperatorParameters::new(OperatorId::new(1), output.clone())
        .with_processing_time_service(time as Rc<dyn ProcessingTimeService>);
    let mut operator = WatermarkAssignerOperator::new(parameters, &node, 200).unwrap();
    operator.open().unwrap();
    operator
        .process_element(&StreamRecord::new(
            Change::new(schema, values, accepted).unwrap(),
        ))
        .unwrap();
    assert_eq!(output.borrow().watermarks, [100_000]);
}

#[test]
fn the_timer_registers_itself_again_at_every_firing() {
    let mut h = harness(200, 0);
    for round in 1..=5 {
        h.send(&[Some(5_000 + round * 100)]).unwrap();
        h.time.advance(200);
    }
    // Each round advanced the watermark by 100 (not above the interval): the timer emitted it.
    assert_eq!(h.output.borrow().watermarks, [100, 200, 300, 400, 500]);
    assert_eq!(h.time.get_num_active_timers(), 1);
}

#[test]
fn an_idle_source_that_then_advances_the_watermark_is_active_and_emits_it() {
    let mut h = harness(200, 1_000);
    h.send(&[Some(10_000)]).unwrap();
    h.time.advance(200);
    h.time.advance(1_000);
    assert_eq!(h.output.borrow().statuses, [WatermarkStatus::IDLE]);
    h.send(&[Some(30_000)]).unwrap();
    assert_eq!(
        h.output.borrow().statuses,
        [WatermarkStatus::IDLE, WatermarkStatus::ACTIVE]
    );
    assert_eq!(h.output.borrow().watermarks, [5_000, 25_000]);
}

/// An output whose watermark emission fails.
struct FailingOutput;

impl Output<Change> for FailingOutput {
    fn collect(&mut self, _: &StreamRecord<Change>) -> Result<(), OperatorError> {
        Ok(())
    }

    fn emit_watermark(&mut self, _: Watermark) -> Result<(), OperatorError> {
        Err("the downstream refused the watermark".into())
    }

    fn emit_watermark_status(&mut self, _: WatermarkStatus) -> Result<(), OperatorError> {
        Ok(())
    }
}

#[test]
#[should_panic(expected = "the watermark assigner's timer failed")]
fn a_failure_in_the_timer_fails_the_task_at_once() {
    let time = Rc::new(TestProcessingTimeService::with_current_time(1_000));
    let parameters =
        StreamOperatorParameters::new(OperatorId::new(1), Rc::new(RefCell::new(FailingOutput)))
            .with_processing_time_service(time.clone() as Rc<dyn ProcessingTimeService>);
    let mut operator = WatermarkAssignerOperator::new(parameters, &node(0), 10_000).unwrap();
    operator.open().unwrap();
    // 5_150 - 5_000 is not above the 10 s interval: the element does not emit; the timer does.
    operator
        .process_element(&StreamRecord::new(change(&[Some(5_150)])))
        .unwrap();
    time.advance(10_000);
}
