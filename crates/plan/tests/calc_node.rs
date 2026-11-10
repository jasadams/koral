//! The Calc and watermark-assigner nodes of the operator graph (Flink's `StreamExecCalc` and
//! `StreamExecWatermarkAssigner`): what they bind and what they refuse.

mod support;

use arrow_schema::{DataType, TimeUnit};
use koral_plan::{
    BindingRegistry, CalcNode, ConnectorDefinition, Expr, Function, OperatorBinding, OperatorGraph,
    PlanError, ProjectedColumn, SourceNode, WatermarkAssignerNode,
};
use koral_table_factory::ChangelogMode;
use support::{Connector, V1, fields, freeze, people, table};

fn registry() -> BindingRegistry {
    freeze(
        vec![Connector::new(
            "c",
            ChangelogMode::insert_only(),
            ChangelogMode::insert_only(),
        )],
        vec![ConnectorDefinition::source("c", V1).with_sink()],
    )
    .unwrap()
}

fn source(registry: &BindingRegistry) -> SourceNode {
    registry
        .resolve_source(&table("c", people()).unwrap())
        .unwrap()
}

fn column(index: usize) -> Expr {
    Expr::column(&people(), index).unwrap()
}

fn filter() -> Expr {
    Expr::call(Function::GreaterThan, vec![column(0), Expr::int64(10)]).unwrap()
}

#[test]
fn a_calc_selects_columns_keeping_their_field_ids() {
    let input = people();
    let calc = CalcNode::new(
        input.clone(),
        vec![
            ProjectedColumn::new("name", column(1)),
            ProjectedColumn::new("id", column(0)),
        ],
        None,
    )
    .unwrap();
    let output = calc.output();
    let names: Vec<_> = output
        .arrow()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(names, ["name", "id"]);
    assert_eq!(output.fields(), &[input.fields()[1], input.fields()[0]]);
    assert_eq!(calc.pass_through(), Some(vec![1, 0]));
    assert!(calc.condition().is_none());
}

#[test]
fn a_computed_column_gets_a_new_id_and_the_expressions_type() {
    let input = people();
    let comparison = Expr::call(Function::GreaterThan, vec![column(0), Expr::int64(1)]).unwrap();
    let calc = CalcNode::new(
        input.clone(),
        vec![
            ProjectedColumn::new("id", column(0)),
            ProjectedColumn::new("big", comparison),
            // The same column a second time is a new column with a new id.
            ProjectedColumn::new("again", column(0)),
        ],
        None,
    )
    .unwrap();
    let output = calc.output();
    assert_eq!(output.arrow().field(1).data_type(), &DataType::Boolean);
    assert!(!output.arrow().field(1).is_nullable());
    let ids = output.fields();
    assert_eq!(ids[0], input.fields()[0]);
    assert!(!input.fields().contains(&ids[1]) && !input.fields().contains(&ids[2]));
    assert_ne!(ids[1], ids[2]);
    assert_eq!(calc.pass_through(), None);
}

#[test]
fn a_condition_must_be_boolean_and_a_projection_must_not_be_empty() {
    let input = people();
    let project = vec![ProjectedColumn::new("id", column(0))];
    assert!(CalcNode::new(input.clone(), project.clone(), Some(filter())).is_ok());
    assert!(matches!(
        CalcNode::new(input.clone(), project.clone(), Some(column(0))),
        Err(PlanError::InvalidExpression(m)) if m.contains("condition")
    ));
    assert!(matches!(
        CalcNode::new(input, vec![], None),
        Err(PlanError::IncompleteColumns(_))
    ));
}

#[test]
fn a_calc_refuses_expressions_built_for_another_schema() {
    let other = fields(&[("a", DataType::Utf8, true)]);
    let stale = Expr::column(&people(), 0).unwrap();
    assert!(matches!(
        CalcNode::new(other, vec![ProjectedColumn::new("a", stale)], None),
        Err(PlanError::InvalidExpression(_))
    ));
}

#[test]
fn the_graph_checks_that_a_calc_reads_the_schema_it_was_built_for() {
    let registry = registry();
    let source = source(&registry);
    let mut builder = OperatorGraph::builder();
    let s = builder.add_source(source.clone());
    let wrong = CalcNode::new(
        fields(&[("a", DataType::Utf8, true)]),
        vec![ProjectedColumn::new(
            "a",
            Expr::column(&fields(&[("a", DataType::Utf8, true)]), 0).unwrap(),
        )],
        None,
    )
    .unwrap();
    assert!(matches!(
        builder.add_calc(s, wrong).unwrap_err(),
        PlanError::SchemaMismatch(_)
    ));
    let calc = CalcNode::new(
        source.schema().clone(),
        vec![ProjectedColumn::new("id", column(0))],
        Some(filter()),
    )
    .unwrap();
    let node = builder.add_calc(s, calc).unwrap();
    let sink = registry
        .resolve_sink(&table("c", fields(&[("id", DataType::Int64, false)])).unwrap())
        .unwrap();
    builder.add_sink(node, sink).unwrap();
    let graph = builder.build().unwrap();
    let calc_node = &graph.nodes()[1];
    assert!(matches!(calc_node.binding(), OperatorBinding::Calc(c) if c.condition().is_some()));
    assert_eq!(calc_node.binding().kind(), "calc");
    assert_eq!(graph.output_schema(node).unwrap().arrow().fields().len(), 1);
}

fn events() -> std::sync::Arc<koral_types::BoundSchema> {
    fields(&[
        ("id", DataType::Int64, false),
        (
            "event_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        (
            "late",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        (
            "fine",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        ("coarse", DataType::Timestamp(TimeUnit::Second, None), false),
    ])
}

#[test]
fn a_watermark_assigner_reads_a_timestamp_column_and_keeps_the_schema() {
    let input = events();
    let rowtime = Expr::column(&input, 1).unwrap();
    let node = WatermarkAssignerNode::new(input.clone(), 1, rowtime, 0).unwrap();
    assert_eq!(node.rowtime_index(), 1);
    assert_eq!(node.idle_timeout_millis(), 0);
    assert!(
        std::sync::Arc::ptr_eq(node.output(), &input) || node.output().fields() == input.fields()
    );
}

#[test]
fn the_rowtime_and_the_expression_have_flinks_time_attribute_types() {
    let input = events();
    let at = |index| Expr::column(&input, index).unwrap();
    // The rowtime column must be a TIMESTAMP of precision 0 to 3.
    assert!(matches!(
        WatermarkAssignerNode::new(input.clone(), 3, at(3), 0),
        Err(PlanError::InvalidExpression(m)) if m.contains("precision")
    ));
    assert!(matches!(
        WatermarkAssignerNode::new(input.clone(), 0, at(0), 0),
        Err(PlanError::InvalidExpression(m)) if m.contains("TIMESTAMP")
    ));
    // The expression has the type of the rowtime column.
    assert!(matches!(
        WatermarkAssignerNode::new(input.clone(), 1, at(0), 0),
        Err(PlanError::InvalidExpression(_))
    ));
    assert!(WatermarkAssignerNode::new(input.clone(), 1, at(2), 0).is_ok());
    // Flink compares the type roots of the time field and the expression: their precisions may
    // differ (`DefaultSchemaResolver.validateWatermarkExpression`).
    assert!(WatermarkAssignerNode::new(input.clone(), 1, at(4), 0).is_ok());
    assert!(WatermarkAssignerNode::new(input.clone(), 4, at(1), 0).is_ok());
    // An expression that is not a TIMESTAMP(p) with p up to 3 is refused with Flink's text.
    assert!(matches!(
        WatermarkAssignerNode::new(input.clone(), 1, at(3), 0),
        Err(PlanError::InvalidExpression(m)) if m.contains("watermark expression type is TIMESTAMP(6)")
    ));
    assert!(matches!(
        WatermarkAssignerNode::new(input.clone(), 9, at(1), 0),
        Err(PlanError::ColumnOutOfRange(9))
    ));
}

#[test]
fn the_graph_places_a_watermark_assigner_between_operators() {
    let registry = registry();
    let schema = events();
    let events = registry
        .resolve_source(&table("c", schema.clone()).unwrap())
        .unwrap();
    let mut builder = OperatorGraph::builder();
    let s = builder.add_source(events);
    let rowtime = Expr::column(&schema, 1).unwrap();
    let assigner = builder
        .add_watermark_assigner(
            s,
            WatermarkAssignerNode::new(schema.clone(), 1, rowtime, 5_000).unwrap(),
        )
        .unwrap();
    let sink = registry
        .resolve_sink(&table("c", schema.clone()).unwrap())
        .unwrap();
    builder.add_sink(assigner, sink).unwrap();
    let graph = builder.build().unwrap();
    assert!(matches!(
        graph.nodes()[1].binding(),
        OperatorBinding::WatermarkAssigner(n) if n.idle_timeout_millis() == 5_000
    ));
    assert_eq!(graph.nodes()[1].binding().kind(), "watermark assigner");
    assert_eq!(
        graph.output_schema(assigner).unwrap().fields(),
        schema.fields()
    );
}
