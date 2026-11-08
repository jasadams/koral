mod support;

use arrow_schema::DataType;
use koral_plan::{ColumnProjection, PlanError, SchemaMapping};
use koral_types::FieldId;
use support::{fields, people, table};

#[test]
fn projection_keeps_order_types_and_field_ids() {
    let input = people();
    let projection = ColumnProjection::by_names(input.clone(), &["amount", "id"]).unwrap();
    let out = projection.output();
    let names: Vec<_> = out
        .arrow()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(names, ["amount", "id"]);
    assert_eq!(out.fields(), [FieldId(3), FieldId(1)]);
    assert_eq!(out.arrow().field(0).data_type(), &DataType::Float64);
    assert!(out.arrow().field(0).is_nullable());
    assert!(!out.arrow().field(1).is_nullable());
    assert_eq!(projection.indices(), [2, 0]);
    assert!(std::sync::Arc::ptr_eq(projection.input(), &input));
}

#[test]
fn projection_by_index_matches_by_name() {
    let by_index = ColumnProjection::by_indices(people(), &[1]).unwrap();
    assert_eq!(by_index.output().fields(), [FieldId(2)]);
    assert_eq!(by_index.output().arrow().field(0).name(), "name");
}

#[test]
fn projection_refuses_what_is_not_a_selection() {
    let unknown = ColumnProjection::by_names(people(), &["nope"]).unwrap_err();
    assert!(matches!(unknown, PlanError::UnknownColumn(n) if n == "nope"));
    let twice = ColumnProjection::by_names(people(), &["id", "id"]).unwrap_err();
    assert!(matches!(twice, PlanError::DuplicateColumn(n) if n == "id"));
    let empty = ColumnProjection::by_names(people(), &[]).unwrap_err();
    assert!(matches!(empty, PlanError::IncompleteColumns(_)));
    let range = ColumnProjection::by_indices(people(), &[3]).unwrap_err();
    assert!(matches!(range, PlanError::ColumnOutOfRange(3)));
    let twin = fields(&[("a", DataType::Int32, true), ("a", DataType::Int32, true)]);
    let ambiguous = ColumnProjection::by_names(twin.clone(), &["a"]).unwrap_err();
    assert!(matches!(ambiguous, PlanError::AmbiguousColumn(n) if n == "a"));
    // by position the same two columns are fine.
    assert!(ColumnProjection::by_indices(twin, &[0, 1]).is_ok());
}

#[test]
fn mapping_by_name_covers_every_column_in_order() {
    let schema = people();
    let mapping = SchemaMapping::by_name(&schema).unwrap();
    let got: Vec<_> = mapping
        .columns()
        .iter()
        .map(|c| (c.field, c.external.as_str()))
        .collect();
    assert_eq!(
        got,
        [
            (FieldId(1), "id"),
            (FieldId(2), "name"),
            (FieldId(3), "amount")
        ]
    );
}

#[test]
fn explicit_mapping_is_stored_in_schema_order() {
    let schema = people();
    let mapping =
        SchemaMapping::new(&schema, &[("amount", "AMT"), ("id", "ID"), ("name", "NM")]).unwrap();
    let got: Vec<_> = mapping
        .columns()
        .iter()
        .map(|c| c.external.as_str())
        .collect();
    assert_eq!(got, ["ID", "NM", "AMT"]);
}

#[test]
fn mapping_refuses_gaps_repeats_and_unknowns() {
    let schema = people();
    let gap = SchemaMapping::new(&schema, &[("id", "a"), ("name", "b")]).unwrap_err();
    assert!(matches!(gap, PlanError::IncompleteColumns(m) if m.contains("amount")));
    let repeat = SchemaMapping::new(
        &schema,
        &[("id", "a"), ("id", "b"), ("name", "c"), ("amount", "d")],
    )
    .unwrap_err();
    assert!(matches!(repeat, PlanError::DuplicateColumn(n) if n == "id"));
    let same =
        SchemaMapping::new(&schema, &[("id", "a"), ("name", "a"), ("amount", "d")]).unwrap_err();
    assert!(matches!(same, PlanError::DuplicateExternalField(n) if n == "a"));
    let unknown = SchemaMapping::new(&schema, &[("zzz", "a")]).unwrap_err();
    assert!(matches!(unknown, PlanError::UnknownColumn(_)));
    let blank =
        SchemaMapping::new(&schema, &[("id", ""), ("name", "b"), ("amount", "c")]).unwrap_err();
    assert!(matches!(blank, PlanError::IncompleteColumns(_)));
}

#[test]
fn declaration_defaults_to_name_mapping_and_accepts_only_its_own_mapping() {
    let schema = people();
    let declaration = table("c", schema.clone()).unwrap();
    assert_eq!(
        declaration.mapping(),
        &SchemaMapping::by_name(&schema).unwrap()
    );

    let custom =
        SchemaMapping::new(&schema, &[("id", "A"), ("name", "B"), ("amount", "C")]).unwrap();
    let with = declaration.clone().with_mapping(custom.clone()).unwrap();
    assert_eq!(with.mapping(), &custom);

    let other = fields(&[("id", DataType::Int64, false)]);
    let foreign = SchemaMapping::by_name(&other).unwrap();
    let err = declaration.with_mapping(foreign).unwrap_err();
    assert!(matches!(err, PlanError::SchemaMismatch(_)));
}
