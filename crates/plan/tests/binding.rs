mod support;

use koral_connector_api::config::Configuration;
use koral_plan::{
    BindingIdentity, BindingRegistryBuilder, ConfigurationFingerprint, ConnectorDefinition,
    ConnectorRole, ConnectorVersions, PlanError, SchemaFingerprint, SchemaMapping, VersionKind,
};
use koral_table_factory::{ChangelogMode, FactoryRegistry};
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;
use support::{Connector, V1, factories, fields, freeze, options, people, table};

fn both(id: &'static str) -> Connector {
    Connector::new(id, ChangelogMode::insert_only(), ChangelogMode::all())
}

fn def(id: &str) -> ConnectorDefinition {
    ConnectorDefinition::source(id, V1, ChangelogMode::insert_only())
        .with_sink(ChangelogMode::all())
}

#[test]
fn a_second_definition_of_one_connector_fails_at_construction() {
    let mut builder = BindingRegistryBuilder::new();
    builder.define(def("c")).unwrap();
    let err = builder.define(def("c")).map(|_| ()).unwrap_err();
    assert!(matches!(err, PlanError::DuplicateDefinition { identifier } if identifier == "c"));
}

#[test]
fn a_definition_needs_an_identifier() {
    let mut builder = BindingRegistryBuilder::new();
    let err = builder.define(def("")).map(|_| ()).unwrap_err();
    assert!(matches!(err, PlanError::EmptyIdentifier));
}

#[test]
fn freezing_refuses_a_definition_without_its_factory() {
    let err = freeze(vec![], vec![def("c")]).map(|_| ()).unwrap_err();
    assert!(matches!(
        err,
        PlanError::Factory {
            role: ConnectorRole::Source,
            ..
        }
    ));
    assert!(err.source().is_some());

    let err = freeze(vec![both("other")], vec![def("c")])
        .map(|_| ())
        .unwrap_err();
    assert!(matches!(err, PlanError::Factory { identifier, .. } if identifier == "c"));
}

#[test]
fn freezing_checks_each_declared_role_against_its_own_factories() {
    // Only a source factory is registered, but the definition also declares a sink.
    let mut only_source = FactoryRegistry::new();
    only_source.register_source_factory(Arc::new(both("c")));
    let mut builder = BindingRegistryBuilder::new();
    builder.define(def("c")).unwrap();
    let err = builder
        .freeze(Arc::new(only_source), Arc::new(Configuration::new()))
        .map(|_| ())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Factory {
            role: ConnectorRole::Sink,
            ..
        }
    ));

    // A source-only definition does not need a sink factory.
    let mut only_source = FactoryRegistry::new();
    only_source.register_source_factory(Arc::new(both("c")));
    let mut builder = BindingRegistryBuilder::new();
    builder
        .define(ConnectorDefinition::source(
            "c",
            V1,
            ChangelogMode::insert_only(),
        ))
        .unwrap();
    assert!(
        builder
            .freeze(Arc::new(only_source), Arc::new(Configuration::new()))
            .is_ok()
    );

    // A sink-only definition does not need a source factory, but needs a sink factory.
    let mut only_source = FactoryRegistry::new();
    only_source.register_source_factory(Arc::new(both("c")));
    let mut builder = BindingRegistryBuilder::new();
    builder
        .define(ConnectorDefinition::sink("c", V1, ChangelogMode::all()))
        .unwrap();
    let err = builder
        .freeze(Arc::new(only_source), Arc::new(Configuration::new()))
        .map(|_| ())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Factory {
            role: ConnectorRole::Sink,
            ..
        }
    ));
}

#[test]
fn freezing_refuses_two_factories_with_one_identifier() {
    let err = freeze(vec![both("c"), both("c")], vec![def("c")])
        .map(|_| ())
        .unwrap_err();
    let PlanError::Factory { cause, .. } = &err else {
        panic!("{err}")
    };
    assert!(cause.message().contains("Multiple factories"));
}

#[test]
fn definitions_are_found_after_freezing() {
    let registry = freeze(vec![both("c")], vec![def("c")]).unwrap();
    let found = registry.definition("c").unwrap();
    assert_eq!(found.identifier(), "c");
    assert_eq!(found.versions(), V1);
    assert_eq!(found.source_mode(), Some(&ChangelogMode::insert_only()));
    assert_eq!(found.sink_mode(), Some(&ChangelogMode::all()));
    assert!(registry.definition("d").is_none());
}

#[test]
fn a_source_resolves_with_identity_schema_mode_and_mapping() {
    let registry = freeze(vec![both("c")], vec![def("c")]).unwrap();
    let schema = people();
    let declaration = table("c", schema.clone()).unwrap();
    let node = registry.resolve_source(&declaration).unwrap();
    assert_eq!(node.binding().component, "c");
    assert_eq!(node.binding().role, ConnectorRole::Source);
    assert_eq!(node.binding().versions, V1);
    assert_eq!(
        node.binding().configuration,
        ConfigurationFingerprint::of(&options("c"), &[])
    );
    assert!(Arc::ptr_eq(node.schema(), &schema));
    assert_eq!(node.changelog_mode(), &ChangelogMode::insert_only());
    assert_eq!(node.mapping(), declaration.mapping());
    assert_eq!(node.source().as_summary_string(), "TestSource(/data/in)");
    assert!(format!("{node:?}").contains("TestSource(/data/in)"));
}

#[test]
fn a_sink_resolves_with_identity_schema_mode_and_mapping() {
    let registry = freeze(vec![both("c")], vec![def("c")]).unwrap();
    let schema = people();
    let mapping =
        SchemaMapping::new(&schema, &[("id", "A"), ("name", "B"), ("amount", "C")]).unwrap();
    let declaration = table("c", schema.clone())
        .unwrap()
        .with_mapping(mapping.clone())
        .unwrap();
    let node = registry.resolve_sink(&declaration).unwrap();
    assert_eq!(node.binding().role, ConnectorRole::Sink);
    assert_eq!(node.binding().versions, V1);
    assert_eq!(node.accepted_mode(), &ChangelogMode::all());
    assert_eq!(node.mapping(), &mapping);
    assert!(Arc::ptr_eq(node.schema(), &schema));
    assert_eq!(node.sink().as_summary_string(), "TestSink(/data/in)");
    assert!(format!("{node:?}").contains("TestSink(/data/in)"));
}

#[test]
fn unknown_and_missing_connectors_are_refused_before_any_factory_runs() {
    let registry = freeze(vec![both("c"), both("undefined")], vec![def("c")]).unwrap();
    // 'undefined' has a factory but no definition: not bound.
    let err = registry
        .resolve_source(&table("undefined", people()).unwrap())
        .unwrap_err();
    assert!(matches!(err, PlanError::UnknownBinding { identifier } if identifier == "undefined"));
    let err = registry
        .resolve_sink(&table("nope", people()).unwrap())
        .unwrap_err();
    assert!(matches!(err, PlanError::UnknownBinding { .. }));

    let mut bare = options("c");
    bare.remove("connector");
    let declaration = koral_plan::TableDeclaration::new(
        koral_table_factory::ObjectIdentifier::of("default", "default", "t"),
        people(),
        bare,
    )
    .unwrap();
    assert!(matches!(
        registry.resolve_source(&declaration).unwrap_err(),
        PlanError::MissingConnectorOption
    ));
}

#[test]
fn a_connector_cannot_serve_a_role_it_is_not_defined_for() {
    let registry = freeze(
        vec![both("c")],
        vec![ConnectorDefinition::source(
            "c",
            V1,
            ChangelogMode::insert_only(),
        )],
    )
    .unwrap();
    let err = registry
        .resolve_sink(&table("c", people()).unwrap())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::RoleNotDefined {
            role: ConnectorRole::Sink,
            ..
        }
    ));

    let registry = freeze(
        vec![both("c")],
        vec![ConnectorDefinition::sink("c", V1, ChangelogMode::all())],
    )
    .unwrap();
    let err = registry
        .resolve_source(&table("c", people()).unwrap())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::RoleNotDefined {
            role: ConnectorRole::Source,
            ..
        }
    ));
}

#[test]
fn factory_refusals_carry_their_cause_and_hide_secrets() {
    let registry = freeze(vec![both("c")], vec![def("c")]).unwrap();
    let mut bad = options("c");
    bad.remove("path");
    bad.insert("password".into(), "hunter2".into());
    bad.insert("bogus".into(), "x".into());
    let declaration = koral_plan::TableDeclaration::new(
        koral_table_factory::ObjectIdentifier::of("default", "default", "t"),
        people(),
        bad,
    )
    .unwrap();
    for err in [
        registry.resolve_source(&declaration).unwrap_err(),
        registry.resolve_sink(&declaration).unwrap_err(),
    ] {
        assert!(matches!(err, PlanError::Factory { .. }));
        let cause = err.source().unwrap().to_string();
        assert!(cause.contains("Unable to create"), "{cause}");
        assert!(!format!("{err} {err:?} {cause}").contains("hunter2"));
    }
}

#[test]
fn a_source_that_is_not_a_scan_source_is_refused() {
    let mut connector = both("c");
    connector.scan = false;
    let registry = freeze(vec![connector], vec![def("c")]).unwrap();
    let err = registry
        .resolve_source(&table("c", people()).unwrap())
        .unwrap_err();
    assert!(matches!(err, PlanError::NotScanSource { identifier } if identifier == "c"));
}

#[test]
fn a_created_connector_must_have_the_capability_its_definition_declares() {
    // The source produces all(), the definition declares insert-only.
    let liar = Connector::new("c", ChangelogMode::all(), ChangelogMode::all());
    let registry = freeze(vec![liar], vec![def("c")]).unwrap();
    let err = registry
        .resolve_source(&table("c", people()).unwrap())
        .unwrap_err();
    let PlanError::CapabilityMismatch {
        role,
        declared,
        actual,
        ..
    } = &err
    else {
        panic!("{err}")
    };
    assert_eq!(*role, ConnectorRole::Source);
    assert_eq!(declared, &ChangelogMode::insert_only().to_string());
    assert_eq!(actual, &ChangelogMode::all().to_string());

    // The sink answers insert-only, the definition declares all().
    let liar = Connector::new(
        "c",
        ChangelogMode::insert_only(),
        ChangelogMode::insert_only(),
    );
    let registry = freeze(vec![liar], vec![def("c")]).unwrap();
    let err = registry
        .resolve_sink(&table("c", people()).unwrap())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::CapabilityMismatch {
            role: ConnectorRole::Sink,
            ..
        }
    ));
}

fn identity(registry: &koral_plan::BindingRegistry, role: ConnectorRole) -> BindingIdentity {
    let declaration = table("c", people()).unwrap();
    match role {
        ConnectorRole::Source => registry
            .resolve_source(&declaration)
            .unwrap()
            .binding()
            .clone(),
        ConnectorRole::Sink => registry
            .resolve_sink(&declaration)
            .unwrap()
            .binding()
            .clone(),
    }
}

#[test]
fn a_restored_plan_must_find_the_identity_it_was_made_with() {
    let registry = freeze(vec![both("c")], vec![def("c")]).unwrap();
    let source_id = identity(&registry, ConnectorRole::Source);
    let sink_id = identity(&registry, ConnectorRole::Sink);
    let declaration = table("c", people()).unwrap();
    assert!(
        registry
            .resolve_source(&declaration.clone().expecting(source_id.clone()))
            .is_ok()
    );
    assert!(
        registry
            .resolve_sink(&declaration.clone().expecting(sink_id.clone()))
            .is_ok()
    );

    for (kind, mutate) in [
        (
            VersionKind::Component,
            (|i: &mut BindingIdentity| i.versions.component += 1) as fn(&mut BindingIdentity),
        ),
        (VersionKind::Capability, |i| i.versions.capability += 1),
        (VersionKind::Layout, |i| i.versions.layout += 1),
        (VersionKind::Configuration, |i| i.configuration.0 ^= 1),
        (VersionKind::Schema, |i| i.schema.0 ^= 1),
    ] {
        let mut stale = source_id.clone();
        mutate(&mut stale);
        let err = registry
            .resolve_source(&declaration.clone().expecting(stale))
            .unwrap_err();
        let PlanError::VersionMismatch {
            kind: got,
            identifier,
            ..
        } = &err
        else {
            panic!("{err}")
        };
        assert_eq!(*got, kind);
        assert_eq!(identifier, "c");
    }
}

#[test]
fn a_version_mismatch_reports_expected_and_actual() {
    let registry = freeze(vec![both("c")], vec![def("c")]).unwrap();
    let mut stale = identity(&registry, ConnectorRole::Source);
    stale.versions.capability = 9;
    let err = registry
        .resolve_source(&table("c", people()).unwrap().expecting(stale))
        .unwrap_err();
    let PlanError::VersionMismatch {
        expected, actual, ..
    } = err
    else {
        panic!()
    };
    assert_eq!((expected, actual), (9, 2));
}

#[test]
fn an_expected_identity_of_another_connector_or_role_is_refused() {
    let registry = freeze(vec![both("c"), both("d")], vec![def("c"), def("d")]).unwrap();
    let source_id = identity(&registry, ConnectorRole::Source);
    let declaration = table("c", people()).unwrap();

    let mut other = source_id.clone();
    other.component = "d".into();
    assert!(matches!(
        registry
            .resolve_source(&declaration.clone().expecting(other))
            .unwrap_err(),
        PlanError::IdentityMismatch { .. }
    ));
    // The identity of the source side does not satisfy the sink side.
    assert!(matches!(
        registry
            .resolve_sink(&declaration.expecting(source_id))
            .unwrap_err(),
        PlanError::IdentityMismatch { .. }
    ));
}

fn opts(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn the_fingerprint_is_stable_and_follows_non_sensitive_options() {
    // Pinned (FNV-1a 64 computed independently in Python): the digest is persisted in plans, so it must not drift.
    let pinned = ConfigurationFingerprint::of(&opts(&[("connector", "c"), ("path", "/x")]), &[]);
    assert_eq!(pinned, ConfigurationFingerprint(0x9e49_f7ac_8372_1569));
    assert_ne!(
        pinned,
        ConfigurationFingerprint::of(&opts(&[("connector", "c"), ("path", "/y")]), &[])
    );
    assert_ne!(
        pinned,
        ConfigurationFingerprint::of(&opts(&[("connector", "c")]), &[])
    );
    assert_ne!(
        pinned,
        ConfigurationFingerprint::of(&opts(&[("connector", "d"), ("path", "/x")]), &[])
    );
}

#[test]
fn the_fingerprint_separates_keys_from_values() {
    let a = ConfigurationFingerprint::of(&opts(&[("ab", "c")]), &[]);
    let b = ConfigurationFingerprint::of(&opts(&[("a", "bc")]), &[]);
    assert_ne!(a, b);
}

#[test]
fn the_fingerprint_ignores_sensitive_options() {
    let base = opts(&[("connector", "c"), ("path", "/x")]);
    let mut with_secret = base.clone();
    with_secret.insert("password".into(), "one".into());
    let mut rotated = base.clone();
    rotated.insert("password".into(), "two".into());
    assert_eq!(
        ConfigurationFingerprint::of(&base, &[]),
        ConfigurationFingerprint::of(&with_secret, &[])
    );
    assert_eq!(
        ConfigurationFingerprint::of(&with_secret, &[]),
        ConfigurationFingerprint::of(&rotated, &[])
    );
}

#[test]
fn definitions_are_independent_of_registration_order() {
    let a = freeze(vec![both("c"), both("d")], vec![def("c"), def("d")]).unwrap();
    let b = freeze(vec![both("d"), both("c")], vec![def("d"), def("c")]).unwrap();
    for registry in [a, b] {
        assert!(registry.definition("c").is_some() && registry.definition("d").is_some());
    }
    let _ = factories(vec![]);
    let _ = ConnectorVersions {
        component: 0,
        capability: 0,
        layout: 0,
    };
}

#[test]
fn the_fingerprint_honours_the_configurations_additional_sensitive_keys() {
    let a = opts(&[("connector", "c"), ("special", "one")]);
    let b = opts(&[("connector", "c"), ("special", "two")]);
    assert_ne!(
        ConfigurationFingerprint::of(&a, &[]),
        ConfigurationFingerprint::of(&b, &[])
    );
    let extra = ["special".to_owned()];
    assert_eq!(
        ConfigurationFingerprint::of(&a, &extra),
        ConfigurationFingerprint::of(&b, &extra)
    );
}

#[test]
fn the_registry_reads_the_additional_sensitive_keys_of_its_configuration() {
    let identity_with = |config: Configuration, value: &str| {
        let mut builder = BindingRegistryBuilder::new();
        builder.define(def("c")).unwrap();
        let registry = builder
            .freeze(factories(vec![both("c")]), Arc::new(config))
            .unwrap();
        let mut o = options("c");
        o.insert("special".into(), value.into());
        let declaration = koral_plan::TableDeclaration::new(
            koral_table_factory::ObjectIdentifier::of("default", "default", "t"),
            people(),
            o,
        )
        .unwrap();
        registry
            .resolve_source(&declaration)
            .unwrap()
            .binding()
            .configuration
    };
    let mut listed = Configuration::new();
    listed.set_string("security.redaction.additional-keys", "special");
    assert_eq!(
        identity_with(listed.clone(), "one"),
        identity_with(listed, "two")
    );
    assert_ne!(
        identity_with(Configuration::new(), "one"),
        identity_with(Configuration::new(), "two")
    );
}

#[test]
fn a_malformed_additional_sensitive_keys_value_fails_at_freeze() {
    let mut config = Configuration::new();
    config.set_string("security.redaction.additional-keys", "'unclosed");
    let mut builder = BindingRegistryBuilder::new();
    builder.define(def("c")).unwrap();
    let err = builder
        .freeze(factories(vec![both("c")]), Arc::new(config))
        .map(|_| ())
        .unwrap_err();
    assert!(matches!(err, PlanError::Configuration(m) if m.contains("additional-keys")));
}

fn schema_id(schema: &koral_types::BoundSchema, mapping: &SchemaMapping) -> SchemaFingerprint {
    SchemaFingerprint::of(schema, mapping)
}

#[test]
fn the_schema_fingerprint_follows_columns_types_order_and_mapping() {
    use arrow_schema::DataType;
    let base = people();
    let by_name = SchemaMapping::by_name(&base).unwrap();
    let reference = schema_id(&base, &by_name);
    assert_eq!(
        reference,
        schema_id(&people(), &SchemaMapping::by_name(&people()).unwrap())
    );

    // Pinned (FNV-1a 64 computed independently in Python) for one column: id 1, 'a',
    // NOT NULL, Int64, external 'a'.
    let one = fields(&[("a", DataType::Int64, false)]);
    assert_eq!(
        schema_id(&one, &SchemaMapping::by_name(&one).unwrap()),
        SchemaFingerprint(0xbd31_4268_ab46_71fb)
    );

    let remapped = SchemaMapping::new(
        &base,
        &[("id", "ID"), ("name", "name"), ("amount", "amount")],
    )
    .unwrap();
    assert_ne!(reference, schema_id(&base, &remapped));

    let retyped = fields(&[
        ("id", DataType::Int32, false),
        ("name", DataType::Utf8, true),
        ("amount", DataType::Float64, true),
    ]);
    assert_ne!(
        reference,
        schema_id(&retyped, &SchemaMapping::by_name(&retyped).unwrap())
    );
    let nullable = fields(&[
        ("id", DataType::Int64, true),
        ("name", DataType::Utf8, true),
        ("amount", DataType::Float64, true),
    ]);
    assert_ne!(
        reference,
        schema_id(&nullable, &SchemaMapping::by_name(&nullable).unwrap())
    );
    let renamed = fields(&[
        ("key", DataType::Int64, false),
        ("name", DataType::Utf8, true),
        ("amount", DataType::Float64, true),
    ]);
    assert_ne!(
        reference,
        schema_id(&renamed, &SchemaMapping::by_name(&renamed).unwrap())
    );
    // Same mapping targets, only the column name differs.
    let renamed_same_external = SchemaMapping::new(
        &renamed,
        &[("key", "id"), ("name", "name"), ("amount", "amount")],
    )
    .unwrap();
    assert_ne!(reference, schema_id(&renamed, &renamed_same_external));
    // Same names, types and mapping, other field ids.
    let other_ids = koral_types::BoundSchema::new(
        base.arrow().clone(),
        vec![
            koral_types::FieldId(7),
            koral_types::FieldId(8),
            koral_types::FieldId(9),
        ],
    )
    .unwrap();
    assert_ne!(
        reference,
        schema_id(&other_ids, &SchemaMapping::by_name(&other_ids).unwrap())
    );
    let reordered = fields(&[
        ("name", DataType::Utf8, true),
        ("id", DataType::Int64, false),
        ("amount", DataType::Float64, true),
    ]);
    assert_ne!(
        reference,
        schema_id(&reordered, &SchemaMapping::by_name(&reordered).unwrap())
    );
    let shorter = fields(&[
        ("id", DataType::Int64, false),
        ("name", DataType::Utf8, true),
    ]);
    assert_ne!(
        reference,
        schema_id(&shorter, &SchemaMapping::by_name(&shorter).unwrap())
    );
}

#[test]
fn a_restored_plan_finds_a_changed_mapping_or_schema() {
    let registry = freeze(vec![both("c")], vec![def("c")]).unwrap();
    let recorded = identity(&registry, ConnectorRole::Source);
    let remapped = SchemaMapping::new(
        &people(),
        &[("id", "ID"), ("name", "name"), ("amount", "amount")],
    )
    .unwrap();
    let declaration = table("c", people())
        .unwrap()
        .with_mapping(remapped)
        .unwrap();
    let err = registry
        .resolve_source(&declaration.expecting(recorded))
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::VersionMismatch {
            kind: VersionKind::Schema,
            ..
        }
    ));
}

#[test]
fn a_declaration_does_not_print_secrets() {
    let mut o = options("c");
    o.insert("password".into(), "hunter2".into());
    let declaration = koral_plan::TableDeclaration::new(
        koral_table_factory::ObjectIdentifier::of("default", "default", "t"),
        people(),
        o,
    )
    .unwrap();
    let shown = format!("{declaration:?}");
    assert!(!shown.contains("hunter2"), "{shown}");
    assert!(shown.contains("/data/in"));
}
