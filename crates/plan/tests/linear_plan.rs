mod support;

use arrow_schema::DataType;
use koral_connector_api::RowKind;
use koral_plan::{BindingRegistry, ConnectorDefinition, SinkNode, SourceNode};
use koral_plan::{ColumnProjection, LinearPlan, PlanError, PlanNode, sink_accepts};
use koral_table_factory::{ChangelogMode, ChangelogModeBuilder};
use support::{Connector, V1, fields, freeze, people, table};

fn registry(source: ChangelogMode, sink: ChangelogMode) -> BindingRegistry {
    freeze(
        vec![Connector::new("c", source.clone(), sink.clone())],
        vec![ConnectorDefinition::source("c", V1, source).with_sink(sink)],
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

#[test]
fn a_linear_plan_joins_source_projection_and_sink_in_order() {
    let registry = registry(ChangelogMode::insert_only(), ChangelogMode::insert_only());
    let (source, sink) = nodes(&registry, id_name_sink());
    let projection = ColumnProjection::by_names(source.schema().clone(), &["id", "name"]).unwrap();
    let plan = LinearPlan::new(source, projection, sink).unwrap();
    let [a, b, c] = plan.nodes();
    assert!(matches!(a, PlanNode::Source(n) if std::ptr::eq(n, plan.source())));
    assert!(matches!(b, PlanNode::Projection(n) if std::ptr::eq(n, plan.projection())));
    assert!(matches!(c, PlanNode::Sink(n) if std::ptr::eq(n, plan.sink())));
    assert_eq!(plan.source().binding().component, "c");
    assert_eq!(plan.sink().binding().component, "c");
    assert_eq!(plan.projection().output().arrow().fields().len(), 2);
}

#[test]
fn the_projection_must_read_the_source_schema() {
    let registry = registry(ChangelogMode::insert_only(), ChangelogMode::insert_only());
    let (source, sink) = nodes(&registry, id_name_sink());
    // Same columns, different ids: not the source's schema.
    let renumbered = fields(&[
        ("id", DataType::Int64, false),
        ("name", DataType::Utf8, true),
        ("amount", DataType::Float64, true),
    ]);
    let other = ColumnProjection::by_names(
        std::sync::Arc::new(
            koral_types::BoundSchema::new(
                renumbered.arrow().clone(),
                vec![
                    koral_types::FieldId(7),
                    koral_types::FieldId(8),
                    koral_types::FieldId(9),
                ],
            )
            .unwrap(),
        ),
        &["id", "name"],
    )
    .unwrap();
    let err = LinearPlan::new(source.clone(), other, sink.clone()).unwrap_err();
    assert!(matches!(err, PlanError::SchemaMismatch(m) if m.contains("source schema")));

    // Different types.
    let different = fields(&[
        ("id", DataType::Int32, false),
        ("name", DataType::Utf8, true),
        ("amount", DataType::Float64, true),
    ]);
    let other = ColumnProjection::by_names(different, &["id", "name"]).unwrap();
    assert!(matches!(
        LinearPlan::new(source, other, sink).unwrap_err(),
        PlanError::SchemaMismatch(m) if m.contains("source schema")
    ));
}

#[test]
fn sink_columns_must_take_the_projected_columns_by_position() {
    let registry = registry(ChangelogMode::insert_only(), ChangelogMode::insert_only());
    let project = |names: &[&str], sink_schema| {
        let (source, sink) = nodes(&registry, sink_schema);
        let projection = ColumnProjection::by_names(source.schema().clone(), names).unwrap();
        LinearPlan::new(source, projection, sink)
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

fn mode(kinds: &[RowKind], key_only: bool) -> ChangelogMode {
    let mut b = ChangelogModeBuilder::default().key_only_deletes(key_only);
    for kind in kinds {
        b = b.add_contained_kind(*kind);
    }
    b.build()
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
fn a_sink_that_cannot_take_the_changes_fails_the_plan() {
    let registry = freeze(
        vec![
            Connector::new("src", ChangelogMode::all(), ChangelogMode::all()),
            Connector::new(
                "snk",
                ChangelogMode::insert_only(),
                ChangelogMode::insert_only(),
            ),
        ],
        vec![
            ConnectorDefinition::source("src", V1, ChangelogMode::all()),
            ConnectorDefinition::sink("snk", V1, ChangelogMode::insert_only()),
        ],
    )
    .unwrap();
    let source = registry
        .resolve_source(&table("src", people()).unwrap())
        .unwrap();
    let sink = registry
        .resolve_sink(&table("snk", people()).unwrap())
        .unwrap();
    let projection = ColumnProjection::by_indices(source.schema().clone(), &[0, 1, 2]).unwrap();
    let err = LinearPlan::new(source, projection, sink).unwrap_err();
    let PlanError::UnsupportedChangeMode { source, sink } = &err else {
        panic!("{err}")
    };
    assert_eq!(source, &ChangelogMode::all().to_string());
    assert_eq!(sink, &ChangelogMode::insert_only().to_string());
}

#[test]
fn an_insert_only_source_may_feed_a_retracting_sink() {
    let registry = freeze(
        vec![
            Connector::new("src", ChangelogMode::insert_only(), ChangelogMode::all()),
            Connector::new("snk", ChangelogMode::all(), ChangelogMode::all()),
        ],
        vec![
            ConnectorDefinition::source("src", V1, ChangelogMode::insert_only()),
            ConnectorDefinition::sink("snk", V1, ChangelogMode::all()),
        ],
    )
    .unwrap();
    let source = registry
        .resolve_source(&table("src", people()).unwrap())
        .unwrap();
    let sink = registry
        .resolve_sink(&table("snk", people()).unwrap())
        .unwrap();
    let projection = ColumnProjection::by_indices(source.schema().clone(), &[0, 1, 2]).unwrap();
    assert!(LinearPlan::new(source, projection, sink).is_ok());
}
