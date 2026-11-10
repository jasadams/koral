mod support;

use arrow_schema::DataType;
use koral_plan::{
    BindingRegistry, CalcNode, ConnectorDefinition, Expr, OperatorBinding, OperatorGraph,
    PlanError, ProjectedColumn, SinkNode, SourceNode,
};
use koral_table_factory::ChangelogMode;
use support::{Connector, V1, fields, freeze, people, table};

fn registry(source: ChangelogMode, sink: ChangelogMode) -> BindingRegistry {
    freeze(
        vec![Connector::new("c", source, sink)],
        vec![ConnectorDefinition::source("c", V1).with_sink()],
    )
    .unwrap()
}

fn nodes(
    registry: &BindingRegistry,
    sink_schema: std::sync::Arc<koral_types::BoundSchema>,
) -> (SourceNode, SinkNode) {
    (
        registry
            .resolve_source(&table("c", people()).unwrap())
            .unwrap(),
        registry
            .resolve_sink(&table("c", sink_schema).unwrap())
            .unwrap(),
    )
}

fn id_name_sink() -> std::sync::Arc<koral_types::BoundSchema> {
    fields(&[("k", DataType::Int64, false), ("v", DataType::Utf8, true)])
}

/// A Calc that selects the named columns of `input`.
fn select(input: &std::sync::Arc<koral_types::BoundSchema>, names: &[&str]) -> CalcNode {
    let columns = names
        .iter()
        .map(|name| {
            let index = input
                .arrow()
                .fields()
                .iter()
                .position(|field| field.name() == name)
                .unwrap();
            ProjectedColumn::new(*name, Expr::column(input, index).unwrap())
        })
        .collect();
    CalcNode::new(input.clone(), columns, None).unwrap()
}

/// Source, calc, sink: the graph of the SQL front end.
fn linear(source: SourceNode, calc: CalcNode, sink: SinkNode) -> Result<OperatorGraph, PlanError> {
    let mut builder = OperatorGraph::builder();
    let source = builder.add_source(source);
    let calc = builder.add_calc(source, calc)?;
    builder.add_sink(calc, sink)?;
    builder.build()
}

#[test]
fn a_graph_joins_source_calc_and_sink_in_data_flow_order() {
    let registry = registry(ChangelogMode::insert_only(), ChangelogMode::insert_only());
    let (source, sink) = nodes(&registry, id_name_sink());
    let calc = select(source.schema(), &["id", "name"]);
    let graph = linear(source, calc, sink).unwrap();
    let [a, b, c] = graph.nodes() else {
        panic!("three nodes")
    };
    assert!(matches!(a.binding(), OperatorBinding::Source(n) if n.binding().component == "c"));
    assert!(
        matches!(b.binding(), OperatorBinding::Calc(n) if n.output().arrow().fields().len() == 2)
    );
    assert!(matches!(c.binding(), OperatorBinding::Sink(n) if n.binding().component == "c"));
    assert_eq!(
        (a.input(), b.input(), c.input()),
        (None, Some(a.id()), Some(b.id()))
    );
    assert_eq!(graph.consumers(a.id()).count(), 1);
    assert_eq!(
        graph.output_schema(b.id()).unwrap().arrow().fields().len(),
        2
    );
}

/// More than the three nodes of a SQL job: calcs chain, and one node may feed several.
#[test]
fn a_graph_has_as_many_operators_as_are_bound() {
    let registry = registry(ChangelogMode::insert_only(), ChangelogMode::insert_only());
    let source = registry
        .resolve_source(&table("c", people()).unwrap())
        .unwrap();
    let sink = |schema| registry.resolve_sink(&table("c", schema).unwrap()).unwrap();
    let mut builder = OperatorGraph::builder();
    let s = builder.add_source(source.clone());
    let first_calc = select(source.schema(), &["id", "name"]);
    let second_calc = select(first_calc.output(), &["name"]);
    let first = builder.add_calc(s, first_calc).unwrap();
    let second = builder.add_calc(first, second_calc).unwrap();
    builder
        .add_sink(second, sink(fields(&[("v", DataType::Utf8, true)])))
        .unwrap();
    // The second branch reads the first calc too.
    builder.add_sink(first, sink(id_name_sink())).unwrap();
    let graph = builder.build().unwrap();
    assert_eq!(graph.nodes().len(), 5);
    assert_eq!(graph.consumers(first).count(), 2);
}

#[test]
fn a_graph_needs_a_source_a_sink_and_every_operator_read() {
    let registry = registry(ChangelogMode::insert_only(), ChangelogMode::insert_only());
    let (source, sink) = nodes(&registry, id_name_sink());
    assert!(matches!(
        OperatorGraph::builder().build().unwrap_err(),
        PlanError::InvalidGraph(m) if m.contains("source and a sink")
    ));
    // A calc nobody reads.
    let mut builder = OperatorGraph::builder();
    let s = builder.add_source(source.clone());
    let all = select(source.schema(), &["id", "name"]);
    builder.add_calc(s, all.clone()).unwrap();
    let kept = builder.add_calc(s, all).unwrap();
    builder.add_sink(kept, sink.clone()).unwrap();
    assert!(matches!(
        builder.build().unwrap_err(),
        PlanError::InvalidGraph(m) if m.contains("is not read by any operator")
    ));
    // A sink cannot be read.
    let mut builder = OperatorGraph::builder();
    let s = builder.add_source(source.clone());
    let calc = select(source.schema(), &["id", "name"]);
    let p = builder.add_calc(s, calc.clone()).unwrap();
    let written = builder.add_sink(p, sink).unwrap();
    assert!(matches!(
        builder.add_calc(written, calc).unwrap_err(),
        PlanError::InvalidGraph(m) if m.contains("is a sink")
    ));
}

#[test]
fn a_uid_is_not_empty_and_belongs_to_one_operator() {
    let registry = registry(ChangelogMode::insert_only(), ChangelogMode::insert_only());
    let (source, _) = nodes(&registry, id_name_sink());
    let mut builder = OperatorGraph::builder();
    let first = builder.add_source(source.clone());
    let second = builder.add_source(source);
    assert!(matches!(
        builder.set_uid(first, "").unwrap_err(),
        PlanError::InvalidGraph(_)
    ));
    builder.set_uid(first, "orders").unwrap();
    assert!(matches!(
        builder.set_uid(second, "orders").unwrap_err(),
        PlanError::InvalidGraph(m) if m.contains("used by two operators")
    ));
}

#[test]
fn the_calc_must_read_the_source_schema() {
    let registry = registry(ChangelogMode::insert_only(), ChangelogMode::insert_only());
    let (source, sink) = nodes(&registry, id_name_sink());
    // Same columns, different ids: not the source's schema.
    let renumbered = std::sync::Arc::new(
        koral_types::BoundSchema::new(
            people().arrow().clone(),
            vec![
                koral_types::FieldId(7),
                koral_types::FieldId(8),
                koral_types::FieldId(9),
            ],
        )
        .unwrap(),
    );
    let other = select(&renumbered, &["id", "name"]);
    let err = linear(source.clone(), other, sink.clone()).unwrap_err();
    assert!(matches!(err, PlanError::SchemaMismatch(m) if m.contains("schema of the operator")));

    // Different types.
    let different = fields(&[
        ("id", DataType::Int32, false),
        ("name", DataType::Utf8, true),
        ("amount", DataType::Float64, true),
    ]);
    let other = select(&different, &["id", "name"]);
    assert!(matches!(
        linear(source, other, sink).unwrap_err(),
        PlanError::SchemaMismatch(m) if m.contains("schema of the operator")
    ));
}

#[test]
fn sink_columns_must_take_the_calcs_columns_by_position() {
    let registry = registry(ChangelogMode::insert_only(), ChangelogMode::insert_only());
    let project = |names: &[&str], sink_schema| {
        let (source, sink) = nodes(&registry, sink_schema);
        let calc = select(source.schema(), names);
        linear(source, calc, sink)
    };
    // Count.
    let err = project(&["id"], id_name_sink()).unwrap_err();
    assert!(matches!(err, PlanError::SchemaMismatch(m) if m.contains("1 columns, the sink 2")));
    // Type, in the second position.
    let err = project(
        &["id", "name"],
        fields(&[("k", DataType::Int64, false), ("v", DataType::Binary, true)]),
    )
    .unwrap_err();
    assert!(matches!(err, PlanError::SchemaMismatch(m) if m.contains("column 1")));
    // Nullable into NOT NULL is refused; the other direction and equal nullability pass.
    let err = project(
        &["id", "name"],
        fields(&[("k", DataType::Int64, false), ("v", DataType::Utf8, false)]),
    )
    .unwrap_err();
    assert!(matches!(err, PlanError::SchemaMismatch(m) if m.contains("may be NULL")));
    assert!(
        project(
            &["id", "name"],
            fields(&[("k", DataType::Int64, true), ("v", DataType::Utf8, true)])
        )
        .is_ok()
    );
    // Names need not match.
    assert!(
        project(
            &["name", "id"],
            fields(&[("a", DataType::Utf8, true), ("b", DataType::Int64, true)])
        )
        .is_ok()
    );
}
