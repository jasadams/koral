//! The Calc operator on changes: what its filter and projection do to the rows, the transitions,
//! the identity and the record, and what it refuses.

mod support;

use arrow_array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow_schema::DataType;
use koral_connector_api::eventtime::Watermark;
use koral_plan::{CalcNode, Expr, Function, ProjectedColumn};
use koral_runtime::operators::Input;
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::watermarkstatus::WatermarkStatus;
use koral_table_runtime::{Calc, CalcOperator};
use koral_types::{Change, EventClock, TimelineId, TriggerContext};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use support::{Recorder, Row as R, people, sample};

fn column(index: usize) -> Expr {
    Expr::column(&people(), index).unwrap()
}

fn call(function: Function, args: Vec<Expr>) -> Expr {
    Expr::call(function, args).unwrap()
}

fn node(projection: Vec<(&str, Expr)>, condition: Option<Expr>) -> CalcNode {
    CalcNode::new(
        people(),
        projection
            .into_iter()
            .map(|(name, expr)| ProjectedColumn::new(name, expr))
            .collect(),
        condition,
    )
    .unwrap()
}

fn all_columns(condition: Option<Expr>) -> CalcNode {
    node(
        vec![
            ("id", column(0)),
            ("name", column(1)),
            ("amount", column(2)),
        ],
        condition,
    )
}

fn calc(node: &CalcNode) -> Calc {
    Calc::new(node, node.output().clone()).unwrap()
}

fn ids(change: &Change) -> Vec<i64> {
    let ids = change
        .values()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    (0..ids.len()).map(|i| ids.value(i)).collect()
}

fn id_greater_than(n: i64) -> Expr {
    call(Function::GreaterThan, vec![column(0), Expr::int64(n)])
}

#[test]
fn a_change_whose_row_passes_the_filter_comes_out_with_its_identity() {
    let input = sample(&[R::new(5, Some("a"), Some(1.5))], &[(None, Some(0))]);
    let out = calc(&all_columns(Some(id_greater_than(1))))
        .apply(&input)
        .unwrap()
        .unwrap();
    assert_eq!(ids(&out), [5]);
    assert_eq!(out.change(), input.change());
}

#[test]
fn a_change_whose_row_fails_the_filter_produces_nothing() {
    let input = sample(&[R::new(1, Some("a"), None)], &[(None, Some(0))]);
    assert!(
        calc(&all_columns(Some(id_greater_than(1))))
            .apply(&input)
            .unwrap()
            .is_none()
    );
}

#[test]
fn an_unknown_condition_does_not_pass() {
    // name = 'a' is NULL for a NULL name: only TRUE passes.
    let condition = call(Function::Equal, vec![column(1), Expr::utf8("a")]);
    let calc = calc(&all_columns(Some(condition)));
    let passes = sample(&[R::new(1, Some("a"), None)], &[(None, Some(0))]);
    let unknown = sample(&[R::new(2, None, None)], &[(None, Some(0))]);
    let fails = sample(&[R::new(3, Some("b"), None)], &[(None, Some(0))]);
    assert!(calc.apply(&passes).unwrap().is_some());
    assert!(calc.apply(&unknown).unwrap().is_none());
    assert!(calc.apply(&fails).unwrap().is_none());
    // IS NULL is never unknown.
    let is_null = Some(call(Function::IsNull, vec![column(1)]));
    assert!(
        self::calc(&all_columns(is_null))
            .apply(&unknown)
            .unwrap()
            .is_some()
    );
}

#[test]
fn a_projection_selects_reorders_and_computes_columns() {
    let node = node(
        vec![
            ("name", column(1)),
            ("big", id_greater_than(1)),
            ("id", column(0)),
            ("flag", Expr::boolean(true)),
        ],
        None,
    );
    let input = sample(
        &[R::new(1, Some("x"), None), R::new(2, None, Some(2.0))],
        &[(None, Some(0)), (None, Some(1))],
    );
    let out = calc(&node).apply(&input).unwrap().unwrap();
    let values = out.values();
    let names = values
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!((names.value(0), names.is_null(1)), ("x", true));
    let big = values
        .column(1)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert_eq!((big.value(0), big.value(1)), (false, true));
    assert_eq!(
        values
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[1, 2]
    );
    assert_eq!(out.change().transitions, input.change().transitions);
}

/// Flink filters the `-U` and the `+U` of an update separately (`retainHeader`); a change holds
/// both images, so one passing alone is a delete or an insert.
#[test]
fn an_update_whose_images_are_filtered_separately_becomes_an_update_a_delete_an_insert_or_nothing()
{
    let calc = calc(&all_columns(Some(id_greater_than(10))));
    let update = |before: i64, after: i64| {
        sample(
            &[
                R::new(before, Some("b"), None),
                R::new(after, Some("a"), None),
            ],
            &[(Some(0), Some(1))],
        )
    };
    // Both pass: an update, both images kept, in the output rows 0 and 1.
    let both = calc.apply(&update(11, 12)).unwrap().unwrap();
    let t = &both.change().transitions[0];
    assert_eq!(
        (t.before.map(|i| i.value.row), t.after.map(|i| i.value.row)),
        (Some(0), Some(1))
    );
    assert_eq!(ids(&both), [11, 12]);
    // Only the before image passes: a delete.
    let delete = calc.apply(&update(11, 1)).unwrap().unwrap();
    let t = &delete.change().transitions[0];
    assert_eq!((t.before.map(|i| i.value.row), t.after), (Some(0), None));
    assert_eq!(ids(&delete), [11]);
    // Only the after image passes: an insert.
    let insert = calc.apply(&update(1, 12)).unwrap().unwrap();
    let t = &insert.change().transitions[0];
    assert_eq!((t.before, t.after.map(|i| i.value.row)), (None, Some(0)));
    assert_eq!(ids(&insert), [12]);
    // Neither: nothing.
    assert!(calc.apply(&update(1, 2)).unwrap().is_none());
}

#[test]
fn a_change_of_several_transitions_keeps_those_with_an_image_that_passes() {
    let calc = calc(&all_columns(Some(id_greater_than(10))));
    // t0 insert 1 (fails), t1 insert 20 (passes), t2 update 30 -> 2 (delete), t3 delete 40
    // (passes), t4 delete 3 (fails).
    let input = sample(
        &[
            R::new(1, None, None),
            R::new(20, None, None),
            R::new(30, None, None),
            R::new(2, None, None),
            R::new(40, None, None),
            R::new(3, None, None),
        ],
        &[
            (None, Some(0)),
            (None, Some(1)),
            (Some(2), Some(3)),
            (Some(4), None),
            (Some(5), None),
        ],
    );
    let out = calc.apply(&input).unwrap().unwrap();
    assert_eq!(ids(&out), [20, 30, 40]);
    let kept: Vec<_> = out
        .change()
        .transitions
        .iter()
        .map(|t| {
            (
                t.row_id,
                t.before.map(|i| i.value.row),
                t.after.map(|i| i.value.row),
            )
        })
        .collect();
    let rows = &input.change().transitions;
    assert_eq!(
        kept,
        [
            (rows[1].row_id, None, Some(0)),
            (rows[2].row_id, Some(1), None),
            (rows[3].row_id, Some(2), None),
        ]
    );
}

#[test]
fn clocks_orders_and_the_trigger_of_every_image_are_kept() {
    let mut input = sample(
        &[R::new(11, None, None), R::new(12, None, None)],
        &[(Some(0), Some(1))],
    );
    // Give the images and the change distinct clocks and orders.
    input = support::with_clocks(input);
    let out = calc(&all_columns(Some(id_greater_than(10))))
        .apply(&input)
        .unwrap()
        .unwrap();
    assert_eq!(out.change().id, input.change().id);
    assert_eq!(out.change().order, input.change().order);
    assert_eq!(out.change().trigger, input.change().trigger);
    assert!(matches!(
        out.change().trigger,
        TriggerContext::Single {
            clock: EventClock {
                timeline: TimelineId(7),
                ..
            },
            ..
        }
    ));
    let (before, after) = (
        out.change().transitions[0].before.unwrap(),
        out.change().transitions[0].after.unwrap(),
    );
    let (b, a) = (
        input.change().transitions[0].before.unwrap(),
        input.change().transitions[0].after.unwrap(),
    );
    assert_eq!(
        (before.original_clock, before.order),
        (b.original_clock, b.order)
    );
    assert_eq!(
        (after.original_clock, after.order),
        (a.original_clock, a.order)
    );
    assert_ne!(before.original_clock, after.original_clock);
}

#[test]
fn the_output_can_be_presented_under_another_schema_of_the_same_types() {
    // The sink's schema: other names and ids, the same types.
    let sink = support::schema(&[("k", DataType::Int64, false), ("v", DataType::Utf8, true)]);
    let node = node(vec![("id", column(0)), ("name", column(1))], None);
    let calc = Calc::new(&node, sink.clone()).unwrap();
    let out = calc
        .apply(&sample(&[R::new(1, Some("a"), None)], &[(None, Some(0))]))
        .unwrap()
        .unwrap();
    assert_eq!(out.schema().arrow().field(0).name(), "k");
    assert_eq!(out.schema().fields(), sink.fields());
    // Other types, or a nullable column into a NOT NULL one, are refused.
    let other = support::schema(&[("k", DataType::Utf8, false), ("v", DataType::Utf8, true)]);
    assert!(Calc::new(&node, other).is_err());
    let not_null = support::schema(&[("k", DataType::Int64, false), ("v", DataType::Utf8, false)]);
    assert!(Calc::new(&node, not_null).is_err());
    let narrower = support::schema(&[("k", DataType::Int64, false)]);
    assert!(Calc::new(&node, narrower).is_err());
}

#[test]
fn arithmetic_string_and_conditional_columns_are_computed_per_row() {
    use koral_plan::TrimMode;
    let name = || column(1);
    let node = node(
        vec![
            ("next", call(Function::Add, vec![column(0), Expr::int64(1)])),
            ("shout", call(Function::Upper, vec![name()])),
            (
                "label",
                call(
                    Function::Concat,
                    vec![
                        call(
                            Function::Trim(TrimMode::Both),
                            vec![Expr::utf8(" "), name()],
                        ),
                        Expr::utf8("!"),
                    ],
                ),
            ),
            (
                "size",
                call(
                    Function::Case,
                    vec![
                        call(Function::Equal, vec![column(0), Expr::int64(1)]),
                        Expr::utf8("one"),
                        Expr::utf8("many"),
                    ],
                ),
            ),
            (
                "money",
                call(Function::Coalesce, vec![column(2), Expr::float64(0.0)]),
            ),
        ],
        None,
    );
    let input = sample(
        &[
            R::new(1, Some(" ab "), Some(2.5)),
            R::new(i64::MAX, None, None),
        ],
        &[(None, Some(0)), (None, Some(1))],
    );
    let out = calc(&node).apply(&input).unwrap().unwrap();
    let values = out.values();
    let next = values
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    // 9223372036854775807 + 1 wraps, as a Java long does.
    assert_eq!((next.value(0), next.value(1)), (2, i64::MIN));
    let shout = values
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!((shout.value(0), shout.is_null(1)), (" AB ", true));
    let label = values
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!((label.value(0), label.is_null(1)), ("ab!", true));
    let size = values
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!((size.value(0), size.value(1)), ("one", "many"));
    let money = values
        .column(4)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!((money.value(0), money.value(1)), (2.5, 0.0));
}

#[test]
fn a_division_by_zero_fails_the_row_as_flink_does_and_a_rejected_row_is_not_evaluated() {
    let divide = call(Function::Divide, vec![Expr::int64(1), column(0)]);
    let node = node(vec![("q", divide)], Some(id_greater_than(0)));
    let calc = calc(&node);
    let zero = sample(&[R::new(0, None, None)], &[(None, Some(0))]);
    // The filter rejects the row first, so the division is never evaluated.
    assert!(calc.apply(&zero).unwrap().is_none());
    // Without a filter the same row fails (`ArithmeticException: / by zero`).
    let unfiltered = self::node(
        vec![("q", call(Function::Divide, vec![Expr::int64(1), column(0)]))],
        None,
    );
    assert_eq!(
        self::calc(&unfiltered).apply(&zero).unwrap_err(),
        koral_table_runtime::EvalError::DivisionByZero
    );
}

#[test]
fn the_operator_emits_a_record_without_a_timestamp_and_passes_watermarks_on() {
    let node = all_columns(Some(id_greater_than(1)));
    let recorder = Rc::new(RefCell::new(Recorder::default()));
    let mut operator = CalcOperator::new(
        koral_runtime::operators::StreamOperatorParameters::new(
            koral_runtime::jobgraph::OperatorId::new(1),
            recorder.clone(),
        ),
        Arc::new(calc(&node)),
    );
    let passes = sample(&[R::new(5, None, None)], &[(None, Some(0))]);
    let fails = sample(&[R::new(1, None, None)], &[(None, Some(0))]);
    // The input record has a timestamp; the output has none (`outElement.replace`).
    operator
        .process_element(&StreamRecord::with_timestamp(passes, 1_234))
        .unwrap();
    operator
        .process_element(&StreamRecord::with_timestamp(fails, 2_000))
        .unwrap();
    operator.process_watermark(Watermark::new(3_000)).unwrap();
    operator
        .process_watermark_status(WatermarkStatus::IDLE)
        .unwrap();
    let recorded = recorder.borrow();
    assert_eq!(recorded.records.len(), 1);
    assert!(!recorded.records[0].has_timestamp());
    assert_eq!(recorded.watermarks, [3_000]);
    assert_eq!(recorded.statuses, [WatermarkStatus::IDLE]);
}

#[test]
fn a_float_column_compares_as_java_does() {
    // amount > 1 with a DOUBLE column and an INT literal: Java compares as doubles.
    let condition = call(Function::GreaterThan, vec![column(2), Expr::int32(1)]);
    let calc = calc(&all_columns(Some(condition)));
    let nan = sample(&[R::new(1, None, Some(f64::NAN))], &[(None, Some(0))]);
    let two = sample(&[R::new(2, None, Some(2.0))], &[(None, Some(0))]);
    assert!(calc.apply(&nan).unwrap().is_none(), "NaN > 1 is false");
    let out = calc.apply(&two).unwrap().unwrap();
    let amounts = out
        .values()
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(amounts.value(0), 2.0);
}
