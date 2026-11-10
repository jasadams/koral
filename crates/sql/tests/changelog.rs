//! Changelog-mode inference: the modes are the created source's and sink's answers, not
//! declarations of the connector.

mod support;

use koral_connector_api::RowKind;
use koral_plan::{CalcNode, Expr, Function, OperatorGraph, ProjectedColumn, WatermarkAssignerNode};
use koral_sql::{JobPlan, Session, SqlError, filtered, sink_accepts};
use koral_table_factory::{ChangelogMode, ChangelogModeBuilder};
use support::{Parts, registry};

const JOB: &str = "CREATE TEMPORARY TABLE src (id BIGINT NOT NULL, name STRING) \
                   WITH ('connector' = 'c', 'path' = '/in'); \
                   CREATE TEMPORARY TABLE snk (k BIGINT NOT NULL, v STRING) \
                   WITH ('connector' = 'c', 'path' = '/out'); \
                   INSERT INTO snk SELECT id, name FROM src;";

fn mode(kinds: &[RowKind], key_only: bool) -> ChangelogMode {
    let mut builder = ChangelogModeBuilder::default().key_only_deletes(key_only);
    for kind in kinds {
        builder = builder.add_contained_kind(*kind);
    }
    builder.build()
}

#[test]
fn a_sink_accepts_what_it_contains() {
    use RowKind::*;
    assert!(sink_accepts(
        &ChangelogMode::all(),
        &ChangelogMode::insert_only()
    ));
    assert!(sink_accepts(&ChangelogMode::all(), &ChangelogMode::all()));
    assert!(sink_accepts(
        &ChangelogMode::insert_only(),
        &ChangelogMode::insert_only()
    ));
    assert!(!sink_accepts(
        &ChangelogMode::insert_only(),
        &ChangelogMode::all()
    ));
    assert!(!sink_accepts(
        &ChangelogMode::insert_only(),
        &mode(&[Insert, Delete], false)
    ));
    // One missing kind is enough to refuse.
    assert!(!sink_accepts(
        &mode(&[Insert, UpdateAfter], false),
        &ChangelogMode::all()
    ));
    assert!(!sink_accepts(
        &mode(&[Insert, UpdateAfter, Delete], false),
        &ChangelogMode::all()
    ));
    assert!(sink_accepts(
        &mode(&[Insert, UpdateAfter, Delete], false),
        &ChangelogMode::upsert_with_key_only_deletes(false)
    ));
    // Key-only deletes: a sink needing whole rows refuses a key-only source.
    assert!(!sink_accepts(
        &ChangelogMode::upsert_with_key_only_deletes(false),
        &ChangelogMode::upsert()
    ));
    assert!(sink_accepts(
        &ChangelogMode::upsert(),
        &ChangelogMode::upsert()
    ));
    assert!(sink_accepts(
        &ChangelogMode::upsert(),
        &ChangelogMode::upsert_with_key_only_deletes(false)
    ));
    assert!(sink_accepts(
        &ChangelogMode::upsert_with_key_only_deletes(false),
        &ChangelogMode::upsert_with_key_only_deletes(false)
    ));
}

#[test]
fn the_source_mode_flows_through_the_projection_to_the_sink() {
    let plan = Session::new(registry(ChangelogMode::all(), ChangelogMode::all()))
        .plan_job(JOB)
        .unwrap();
    for node in plan.graph().nodes() {
        assert_eq!(plan.changelog_mode(node.id()), Some(&ChangelogMode::all()));
    }
}

#[test]
fn an_insert_only_source_may_feed_a_retracting_sink() {
    let plan = Session::new(registry(ChangelogMode::insert_only(), ChangelogMode::all()))
        .plan_job(JOB)
        .unwrap();
    let sink = plan.graph().nodes().last().unwrap();
    assert_eq!(
        plan.changelog_mode(sink.id()),
        Some(&ChangelogMode::insert_only())
    );
}

#[test]
fn a_sink_that_cannot_take_the_changes_fails_the_plan_naming_both_modes() {
    let error = Session::new(registry(ChangelogMode::all(), ChangelogMode::insert_only()))
        .plan_job(JOB)
        .unwrap_err();
    let SqlError::UnsupportedChangeMode { source, sink } = &error else {
        panic!("{error:?}")
    };
    assert_eq!(source, &ChangelogMode::all().to_string());
    assert_eq!(sink, &ChangelogMode::insert_only().to_string());
}

/// A sink that accepts everything `source` produces.
fn sink_for(source: &ChangelogMode) -> ChangelogMode {
    if source.key_only_deletes() {
        ChangelogMode::upsert()
    } else {
        ChangelogMode::all()
    }
}

/// source -> calc [-> where id > 0] -> sink, planned from `source`.
fn calc_plan(source: ChangelogMode, filter: bool) -> Result<JobPlan, SqlError> {
    let base = Session::new(registry(source.clone(), sink_for(&source)))
        .plan_job(JOB)
        .unwrap();
    let schema = base.source().schema().clone();
    let column = |index| Expr::column(&schema, index).unwrap();
    let condition =
        filter.then(|| Expr::call(Function::GreaterThan, vec![column(0), Expr::int64(0)]).unwrap());
    let calc = CalcNode::new(
        schema.clone(),
        vec![
            ProjectedColumn::new("id", column(0)),
            ProjectedColumn::new("name", column(1)),
        ],
        condition,
    )
    .unwrap();
    let mut graph = OperatorGraph::builder();
    let source = graph.add_source(base.source().clone());
    let calc = graph.add_calc(source, calc).unwrap();
    graph.add_sink(calc, base.sink().clone()).unwrap();
    JobPlan::from_graph(graph.build().unwrap())
}

fn kinds(plan: &JobPlan, node: usize) -> ChangelogMode {
    plan.changelog_mode(plan.graph().nodes()[node].id())
        .unwrap()
        .clone()
}

#[test]
fn a_calc_without_a_filter_passes_the_mode_through() {
    let plan = calc_plan(ChangelogMode::all(), false).unwrap();
    assert_eq!(kinds(&plan, 1), ChangelogMode::all());
    let plan = calc_plan(ChangelogMode::insert_only(), false).unwrap();
    assert_eq!(kinds(&plan, 1), ChangelogMode::insert_only());
}

#[test]
fn a_filter_over_inserts_and_deletes_keeps_the_mode() {
    use RowKind::*;
    for source in [ChangelogMode::insert_only(), mode(&[Insert, Delete], false)] {
        let plan = calc_plan(source.clone(), true).unwrap();
        assert_eq!(kinds(&plan, 1), source);
    }
}

/// Flink's `retainHeader` filters `-U` and `+U` separately, so a filter can pass either alone: in
/// a change with before and after images that is a delete or an insert.
#[test]
fn a_filter_over_updates_can_turn_them_into_deletes_and_inserts() {
    use RowKind::*;
    let plan = calc_plan(mode(&[Insert, UpdateBefore, UpdateAfter], false), true).unwrap();
    assert_eq!(kinds(&plan, 1), ChangelogMode::all());
    assert_eq!(
        filtered(&mode(&[UpdateBefore, UpdateAfter], false)).unwrap(),
        ChangelogMode::all()
    );
    // The sink is offered what the filter produces: a sink that took only the source's kinds
    // would be refused.
    let base = Session::new(registry(
        mode(&[Insert, UpdateBefore, UpdateAfter], false),
        mode(&[Insert, UpdateBefore, UpdateAfter], false),
    ))
    .plan_job(JOB)
    .unwrap();
    let schema = base.source().schema().clone();
    let column = |index| Expr::column(&schema, index).unwrap();
    let calc = CalcNode::new(
        schema.clone(),
        vec![
            ProjectedColumn::new("id", column(0)),
            ProjectedColumn::new("name", column(1)),
        ],
        Some(Expr::call(Function::GreaterThan, vec![column(0), Expr::int64(0)]).unwrap()),
    )
    .unwrap();
    let mut graph = OperatorGraph::builder();
    let source = graph.add_source(base.source().clone());
    let calc = graph.add_calc(source, calc).unwrap();
    graph.add_sink(calc, base.sink().clone()).unwrap();
    assert!(matches!(
        JobPlan::from_graph(graph.build().unwrap()),
        Err(SqlError::UnsupportedChangeMode { .. })
    ));
}

#[test]
fn a_filter_is_refused_where_flink_needs_another_operator() {
    use RowKind::*;
    // Updates with an after image only: the planner would add ChangelogNormalize (FLINK-9528).
    let error = calc_plan(mode(&[Insert, UpdateAfter, Delete], false), true).unwrap_err();
    assert!(
        matches!(&error, SqlError::Unsupported(m) if m.contains("before image")),
        "{error}"
    );
    // Deletes with only the key: Flink accepts only a condition on the upsert key.
    let error = calc_plan(ChangelogMode::upsert(), true).unwrap_err();
    assert!(
        matches!(&error, SqlError::Unsupported(m) if m.contains("only the key")),
        "{error}"
    );
    // Without a filter the same sources are fine.
    calc_plan(mode(&[Insert, UpdateAfter, Delete], false), false).unwrap();
}

#[test]
fn a_watermark_assigner_passes_the_mode_through() {
    let events = "CREATE TEMPORARY TABLE src (id BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL) \
                  WITH ('connector' = 'c', 'path' = '/in'); \
                  CREATE TEMPORARY TABLE snk (k BIGINT NOT NULL, t TIMESTAMP(3) NOT NULL) \
                  WITH ('connector' = 'c', 'path' = '/out'); \
                  INSERT INTO snk SELECT id, ts FROM src;";
    for source in [
        ChangelogMode::insert_only(),
        ChangelogMode::all(),
        ChangelogMode::upsert(),
    ] {
        let base = Session::new(registry(source.clone(), sink_for(&source)))
            .plan_job(events)
            .unwrap();
        let schema = base.source().schema().clone();
        let assigner = WatermarkAssignerNode::new(
            schema.clone(),
            1,
            Expr::call(
                Function::Subtract,
                vec![
                    Expr::column(&schema, 1).unwrap(),
                    Expr::interval_millis(5_000),
                ],
            )
            .unwrap(),
            0,
        )
        .unwrap();
        let mut graph = OperatorGraph::builder();
        let s = graph.add_source(base.source().clone());
        let a = graph.add_watermark_assigner(s, assigner).unwrap();
        graph.add_sink(a, base.sink().clone()).unwrap();
        let plan = JobPlan::from_graph(graph.build().unwrap()).unwrap();
        assert_eq!(kinds(&plan, 1), source);
    }
}
