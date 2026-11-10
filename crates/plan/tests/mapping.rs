mod support;

use arrow_schema::DataType;
use koral_plan::{PlanError, SchemaMapping};
use koral_types::FieldId;
use support::{fields, people, table};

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
