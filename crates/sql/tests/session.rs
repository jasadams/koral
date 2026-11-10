//! Binding a script to the koral-plan graph through the session catalog.

mod support;

use arrow_schema::DataType;
use koral_connector_api::RowKind;
use koral_plan::{ConnectorDefinition, OperatorBinding, PlanError};
use koral_sql::{Session, SqlError};
use koral_table_factory::ChangelogMode;
use std::sync::Arc;
use support::{Connector, Parts, V1, freeze, insert_only, registry};

const SRC: &str = "CREATE TEMPORARY TABLE src (id BIGINT NOT NULL, name STRING, amount DOUBLE) \
                   WITH ('connector' = 'c', 'path' = '/in');";
const SINK: &str = "CREATE TEMPORARY TABLE snk (k BIGINT NOT NULL, v STRING) \
                    WITH ('connector' = 'c', 'path' = '/out');";

fn session() -> Session {
    Session::new(insert_only())
}

fn plan(script: &str) -> Result<koral_sql::JobPlan, SqlError> {
    session().plan_job(script)
}

fn plan_error(script: &str) -> PlanError {
    match plan(script) {
        Err(SqlError::Plan(error)) => error,
        other => panic!("expected a plan error: {other:?}"),
    }
}

// ---- the happy path ----------------------------------------------------------

#[test]
fn a_script_becomes_a_source_calc_sink_plan() {
    let plan = plan(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
    ))
    .unwrap();
    let [a, b, c] = plan.graph().nodes() else {
        panic!("three nodes")
    };
    assert!(matches!(a.binding(), OperatorBinding::Source(_)));
    assert!(matches!(b.binding(), OperatorBinding::Calc(_)));
    assert!(matches!(c.binding(), OperatorBinding::Sink(_)));
    assert_eq!(plan.calc().pass_through(), Some(vec![0, 1]));
    assert_eq!(plan.source().schema().arrow().fields().len(), 3);
    assert_eq!(plan.sink().schema().arrow().fields().len(), 2);
    assert_eq!(plan.source().binding().component, "c");
    assert_eq!(plan.sink().binding().component, "c");
}

#[test]
fn the_options_reach_the_connector_factory_of_each_role() {
    let plan = plan(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
    ))
    .unwrap();
    assert_eq!(
        plan.source().source().as_summary_string(),
        "TestSource(/in)"
    );
    assert_eq!(plan.sink().sink().as_summary_string(), "TestSink(/out)");
}

#[test]
fn the_select_list_orders_and_subsets_the_source_columns() {
    let plan = plan(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
    ))
    .unwrap();
    assert_eq!(plan.calc().pass_through(), Some(vec![0, 1]));
    let sink = "CREATE TEMPORARY TABLE two (a STRING, b BIGINT NOT NULL) WITH ('connector'='c','path'='/o');";
    let plan = session()
        .plan_job(&format!(
            "{SRC}{sink} INSERT INTO two SELECT name, id FROM src;"
        ))
        .unwrap();
    assert_eq!(plan.calc().pass_through(), Some(vec![1, 0]));
    // A selected column keeps the source's id and name: the same column on both sides.
    let ids: Vec<_> = plan.calc().output().fields().to_vec();
    assert_eq!(
        ids,
        [
            plan.source().schema().fields()[1],
            plan.source().schema().fields()[0]
        ]
    );
    let names: Vec<_> = plan
        .calc()
        .output()
        .arrow()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["name", "id"]);
}

#[test]
fn aliases_do_not_change_what_is_read_and_sink_names_do_not_have_to_match() {
    let plan = plan(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT s.id AS whatever, s.name AS `other name` FROM src AS s;"
    ))
    .unwrap();
    assert_eq!(plan.calc().pass_through(), Some(vec![0, 1]));
}

#[test]
fn qualifiers_follow_the_alias_when_there_is_one_and_the_table_name_otherwise() {
    let ok = |from: &str, column: &str| {
        plan(&format!(
            "{SRC}{SINK} INSERT INTO snk SELECT {column}, name FROM {from};"
        ))
    };
    ok("src", "src.id").unwrap();
    ok("src AS s", "s.id").unwrap();
    ok("src s", "s.id").unwrap();
    for (from, column) in [
        ("src AS s", "src.id"),
        ("src", "x.id"),
        ("src AS s", "t.id"),
    ] {
        let error = ok(from, column).unwrap_err();
        assert!(
            matches!(error, SqlError::UnknownQualifier { ref qualifier } if column.starts_with(qualifier.as_str())),
            "{from}/{column}: {error:?}"
        );
    }
}

#[test]
fn names_are_exact_including_case() {
    let sink = "CREATE TEMPORARY TABLE snk (k BIGINT NOT NULL) WITH ('connector'='c','path'='/o');";
    let error = session()
        .plan_job(&format!("{SRC}{sink} INSERT INTO snk SELECT ID FROM src;"))
        .unwrap_err();
    assert!(matches!(error, SqlError::UnknownColumn { ref column } if column == "ID"));
    let error = session()
        .plan_job(&format!("{SRC}{sink} INSERT INTO snk SELECT id FROM SRC;"))
        .unwrap_err();
    assert!(matches!(error, SqlError::UnknownTable { ref table } if table == "SRC"));
}

#[test]
fn a_table_can_be_both_source_and_sink() {
    let table = "CREATE TEMPORARY TABLE t (a BIGINT NOT NULL) WITH ('connector'='c','path'='/p');";
    plan(&format!("{table} INSERT INTO t SELECT a FROM t;")).unwrap();
}

#[test]
fn the_table_identifier_is_the_default_catalog_and_database() {
    let mut session = session();
    session
        .plan_job(&format!(
            "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
        ))
        .unwrap();
    let table = session.catalog().get("src").unwrap();
    assert_eq!(
        table.identifier.as_summary_string(),
        "default_catalog.default_database.src"
    );
    assert_eq!(table.options["path"], "/in");
    assert_eq!(table.schema.arrow().field(0).name(), "id");
    assert_eq!(table.schema.arrow().field(0).data_type(), &DataType::Int64);
    assert!(!table.schema.arrow().field(0).is_nullable());
    // Field ids are the 1-based position in the table, independent of the script.
    assert_eq!(
        table
            .schema
            .fields()
            .iter()
            .map(|f| f.0)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
}

// ---- schema and type checks ----------------------------------------------------

#[test]
fn a_column_type_the_sink_does_not_have_is_a_schema_mismatch() {
    let sink = "CREATE TEMPORARY TABLE snk (k STRING NOT NULL, v STRING) WITH ('connector'='c','path'='/o');";
    let error = plan_error(&format!(
        "{SRC}{sink} INSERT INTO snk SELECT id, name FROM src;"
    ));
    assert!(
        matches!(error, PlanError::SchemaMismatch(ref d) if d.contains("Int64") && d.contains("Utf8")),
        "{error}"
    );
}

#[test]
fn a_nullable_column_cannot_feed_a_not_null_column() {
    let sink = "CREATE TEMPORARY TABLE snk (k BIGINT NOT NULL, v STRING NOT NULL) WITH ('connector'='c','path'='/o');";
    let error = plan_error(&format!(
        "{SRC}{sink} INSERT INTO snk SELECT id, name FROM src;"
    ));
    assert!(
        matches!(error, PlanError::SchemaMismatch(ref d) if d.contains("NULL")),
        "{error}"
    );
    // The other direction is fine.
    let sink =
        "CREATE TEMPORARY TABLE snk (k BIGINT, v STRING) WITH ('connector'='c','path'='/o');";
    plan(&format!(
        "{SRC}{sink} INSERT INTO snk SELECT id, name FROM src;"
    ))
    .unwrap();
}

#[test]
fn a_different_column_count_is_a_schema_mismatch() {
    let error = plan_error(&format!("{SRC}{SINK} INSERT INTO snk SELECT id FROM src;"));
    assert!(matches!(error, PlanError::SchemaMismatch(_)), "{error}");
    let error = plan_error(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT id, name, amount FROM src;"
    ));
    assert!(matches!(error, PlanError::SchemaMismatch(_)), "{error}");
}

#[test]
fn a_column_selected_twice_is_two_columns() {
    let sink = "CREATE TEMPORARY TABLE snk (a BIGINT NOT NULL, b BIGINT NOT NULL) WITH ('connector'='c','path'='/o');";
    let plan = plan(&format!(
        "{SRC}{sink} INSERT INTO snk SELECT id, id FROM src;"
    ))
    .unwrap();
    // The first selection keeps the source's id; the second is a new column with a new id.
    let ids = plan.calc().output().fields();
    assert_eq!(ids[0], plan.source().schema().fields()[0]);
    assert_ne!(ids[0], ids[1]);
    assert!(!plan.source().schema().fields().contains(&ids[1]));
}

#[test]
fn unknown_tables_and_columns_are_named() {
    let error = plan(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT id, nope FROM src;"
    ))
    .unwrap_err();
    assert!(matches!(error, SqlError::UnknownColumn { ref column } if column == "nope"));
    let error = plan(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM missing;"
    ))
    .unwrap_err();
    assert!(matches!(error, SqlError::UnknownTable { ref table } if table == "missing"));
    let error = plan(&format!("{SRC} INSERT INTO missing SELECT id FROM src;")).unwrap_err();
    assert!(matches!(error, SqlError::UnknownTable { ref table } if table == "missing"));
}

#[test]
fn tables_exist_from_their_create_statement_onwards() {
    let error = plan(&format!(
        "INSERT INTO snk SELECT id, name FROM src; {SRC}{SINK}"
    ))
    .unwrap_err();
    assert!(matches!(error, SqlError::UnknownTable { .. }), "{error:?}");
}

// ---- connector binding ---------------------------------------------------------

#[test]
fn a_table_without_the_connector_option_is_refused_when_planned() {
    let src = "CREATE TEMPORARY TABLE src (id BIGINT NOT NULL) WITH ('path' = '/in');";
    let sink =
        "CREATE TEMPORARY TABLE snk (id BIGINT NOT NULL) WITH ('connector'='c','path'='/o');";
    let error = plan_error(&format!("{src}{sink} INSERT INTO snk SELECT id FROM src;"));
    assert!(
        matches!(error, PlanError::MissingConnectorOption),
        "{error}"
    );
}

#[test]
fn an_unknown_connector_is_refused() {
    let src =
        "CREATE TEMPORARY TABLE src (id BIGINT NOT NULL) WITH ('connector'='nope','path'='/in');";
    let sink =
        "CREATE TEMPORARY TABLE snk (id BIGINT NOT NULL) WITH ('connector'='c','path'='/o');";
    let error = plan_error(&format!("{src}{sink} INSERT INTO snk SELECT id FROM src;"));
    assert!(
        matches!(error, PlanError::UnknownBinding { ref identifier } if identifier == "nope"),
        "{error}"
    );
}

#[test]
fn the_factory_validates_the_options() {
    let src = "CREATE TEMPORARY TABLE src (id BIGINT NOT NULL) WITH ('connector'='c');";
    let sink =
        "CREATE TEMPORARY TABLE snk (id BIGINT NOT NULL) WITH ('connector'='c','path'='/o');";
    let error = plan_error(&format!("{src}{sink} INSERT INTO snk SELECT id FROM src;"));
    assert!(matches!(error, PlanError::Factory { .. }), "{error}");
    let src = "CREATE TEMPORARY TABLE src (id BIGINT NOT NULL) WITH ('connector'='c','path'='/in','bogus'='1');";
    let error = plan_error(&format!("{src}{sink} INSERT INTO snk SELECT id FROM src;"));
    assert!(matches!(error, PlanError::Factory { .. }), "{error}");
}

#[test]
fn a_connector_that_is_only_a_sink_cannot_be_read() {
    let registry = Arc::new(
        freeze(
            vec![Connector::new(
                "c",
                ChangelogMode::insert_only(),
                ChangelogMode::insert_only(),
            )],
            vec![ConnectorDefinition::sink("c", V1)],
        )
        .unwrap(),
    );
    let error = Session::new(registry)
        .plan_job(&format!(
            "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
        ))
        .unwrap_err();
    assert!(
        matches!(error, SqlError::Plan(PlanError::RoleNotDefined { .. })),
        "{error:?}"
    );
}

#[test]
fn a_sink_that_does_not_accept_the_source_changes_is_refused() {
    let all = ChangelogMode::all();
    let registry = registry(all, ChangelogMode::insert_only());
    let error = Session::new(registry)
        .plan_job(&format!(
            "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
        ))
        .unwrap_err();
    assert!(
        matches!(error, SqlError::UnsupportedChangeMode { .. }),
        "{error:?}"
    );
}

#[test]
fn errors_never_carry_option_values() {
    let src = "CREATE TEMPORARY TABLE src (id BIGINT NOT NULL) WITH ('connector'='c','path'='/in','password'='hunter2','bogus'='x');";
    let sink =
        "CREATE TEMPORARY TABLE snk (id BIGINT NOT NULL) WITH ('connector'='c','path'='/o');";
    let error = plan(&format!("{src}{sink} INSERT INTO snk SELECT id FROM src;")).unwrap_err();
    let mut text = format!("{error} | {error:?}");
    let mut cause = std::error::Error::source(&error);
    while let Some(c) = cause {
        text.push_str(&format!(" | {c} | {c:?}"));
        cause = c.source();
    }
    assert!(!text.contains("hunter2"), "{text}");
}

// ---- one job per script ---------------------------------------------------------

#[test]
fn a_script_without_an_insert_has_no_job() {
    let error = plan(&format!("{SRC}{SINK}")).unwrap_err();
    assert!(matches!(error, SqlError::NoInsert), "{error:?}");
    assert!(matches!(plan("").unwrap_err(), SqlError::NoInsert));
}

#[test]
fn a_script_with_two_inserts_is_refused() {
    let error = plan(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src; INSERT INTO snk SELECT id, name FROM src;"
    ))
    .unwrap_err();
    assert!(matches!(error, SqlError::MultipleInserts), "{error:?}");
}

#[test]
fn the_second_insert_is_refused_even_if_it_is_invalid_itself() {
    let error = plan(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src; INSERT INTO nowhere SELECT x FROM nothing;"
    ))
    .unwrap_err();
    assert!(matches!(error, SqlError::MultipleInserts), "{error:?}");
}

// ---- the session catalog ----------------------------------------------------------

#[test]
fn a_duplicate_table_name_is_refused() {
    let error = plan(&format!("{SRC}{SRC}")).unwrap_err();
    assert!(matches!(error, SqlError::DuplicateTable { ref table } if table == "src"));
    // Names are case sensitive.
    let upper = SRC.replace("src", "SRC");
    plan(&format!(
        "{SRC}{upper}{SINK} INSERT INTO snk SELECT id, name FROM src;"
    ))
    .unwrap();
}

#[test]
fn tables_persist_across_scripts_of_one_session_and_not_across_sessions() {
    let mut first = session();
    first
        .plan_job(&format!(
            "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
        ))
        .unwrap();
    assert_eq!(first.catalog().names(), ["snk", "src"]);
    // A later script of the same session sees the tables, and cannot recreate them.
    first
        .plan_job("INSERT INTO snk SELECT id, name FROM src;")
        .unwrap();
    let error = first.plan_job(SRC).unwrap_err();
    assert!(matches!(error, SqlError::DuplicateTable { .. }));
    let other = session();
    assert!(other.catalog().names().is_empty());
    let error = Session::new(insert_only())
        .plan_job("INSERT INTO snk SELECT id, name FROM src;")
        .unwrap_err();
    assert!(matches!(error, SqlError::UnknownTable { .. }));
}

#[test]
fn a_script_that_fails_leaves_the_catalog_as_it_was() {
    let mut session = session();
    session
        .plan_job(&format!(
            "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
        ))
        .unwrap();
    let before = session
        .catalog()
        .names()
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let extra = "CREATE TEMPORARY TABLE extra (x INT) WITH ('connector'='c','path'='/x');";
    assert!(
        session
            .plan_job(&format!("{extra} INSERT INTO nowhere SELECT x FROM extra;"))
            .is_err()
    );
    assert!(
        session
            .plan_job(&format!("{extra} CREATE TEMPORARY TABLE bad ("))
            .is_err()
    );
    assert!(session.plan_job(extra).is_err()); // no INSERT: not a job
    let after = session
        .catalog()
        .names()
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    assert_eq!(before, after);
    // So `extra` is still free to be created by a script that succeeds.
    session
        .plan_job(&format!("{extra} CREATE TEMPORARY TABLE sink2 (x INT) WITH ('connector'='c','path'='/y'); INSERT INTO sink2 SELECT x FROM extra;"))
        .unwrap();
}

fn snapshot(session: &Session) -> Vec<String> {
    session
        .catalog()
        .names()
        .into_iter()
        .map(|name| {
            let table = session.catalog().get(name).unwrap();
            format!(
                "{name}|{:?}|{:?}|{:?}",
                table.identifier, table.schema, table.options
            )
        })
        .collect()
}

#[test]
fn every_failing_exit_path_leaves_the_whole_catalog_unchanged() {
    let mut session = session();
    session
        .plan_job(&format!(
            "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
        ))
        .unwrap();
    let before = snapshot(&session);
    let extra = "CREATE TEMPORARY TABLE extra (x INT) WITH ('connector'='c','path'='/x');";
    let ok_insert = "INSERT INTO snk SELECT id, name FROM src;";
    for script in [
        // creates that succeed, then a failure at binding
        format!("{extra} INSERT INTO snk SELECT id, nope FROM src;"),
        format!("{extra} INSERT INTO snk SELECT id FROM extra;"),
        // creates that succeed, then a second insert
        format!("{extra} {ok_insert} {ok_insert}"),
        // a duplicate in the middle of the script, after a good create
        format!("{extra} {SRC} {ok_insert}"),
        format!("{extra} {extra} {ok_insert}"),
        // a plan failure from the connector registry
        "CREATE TEMPORARY TABLE bad (x INT) WITH ('connector'='nope'); INSERT INTO bad SELECT x FROM bad;".to_owned(),
        // no job at all
        extra.to_owned(),
    ] {
        assert!(session.plan_job(&script).is_err(), "{script}");
        assert_eq!(snapshot(&session), before, "{script}");
    }
}

#[test]
fn a_table_is_bound_when_it_is_used_not_when_it_is_created() {
    // A table that no INSERT reads or writes is never resolved against the registry.
    let mut session = session();
    session
        .plan_job(&format!(
            "{SRC}{SINK} CREATE TEMPORARY TABLE unused (x INT) WITH ('connector'='nope'); INSERT INTO snk SELECT id, name FROM src;"
        ))
        .unwrap();
    assert_eq!(session.catalog().names(), ["snk", "src", "unused"]);
    // Using it is where the registry is asked.
    let error = session
        .plan_job("INSERT INTO unused SELECT id FROM src;")
        .unwrap_err();
    assert!(
        matches!(error, SqlError::Plan(PlanError::UnknownBinding { .. })),
        "{error:?}"
    );
}

#[test]
fn the_binding_identity_depends_only_on_the_table_itself() {
    let identities = |script: &str| {
        let plan = session().plan_job(script).unwrap();
        (
            plan.source().binding().clone(),
            plan.sink().binding().clone(),
        )
    };
    let base = identities(&format!(
        "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
    ));
    // Other tables, another order and other names change nothing.
    let other = "CREATE TEMPORARY TABLE zzz (q INT) WITH ('connector'='c','path'='/z');";
    let src = SRC.replace("src", "renamed");
    let reordered = identities(&format!(
        "{other}{SINK}{src}INSERT INTO snk SELECT id, name FROM renamed;"
    ));
    assert_eq!(base, reordered);
    // A changed option, column type, nullability or column name does. Each variant is a
    // source declaration, the sink it is written to, and the select list.
    let nullable_sink =
        "CREATE TEMPORARY TABLE snk (k BIGINT, v STRING) WITH ('connector'='c','path'='/out');";
    let variants: [(String, &str, &str); 4] = [
        (SRC.replace("/in", "/other"), SINK, "id, name"),
        (
            SRC.replace("name STRING", "title STRING"),
            SINK,
            "id, title",
        ),
        (
            SRC.replace("id BIGINT NOT NULL", "id BIGINT"),
            nullable_sink,
            "id, name",
        ),
        (
            SRC.replace("amount DOUBLE", "amount FLOAT"),
            SINK,
            "id, name",
        ),
    ];
    for (src, sink, list) in variants {
        let (source, _) = identities(&format!(
            "{src}{sink} INSERT INTO snk SELECT {list} FROM src;"
        ));
        assert_ne!(source, base.0, "{src}");
    }
}

#[test]
fn syntax_errors_and_unsupported_statements_surface_through_the_session() {
    assert!(matches!(plan("INSERT INTO"), Err(SqlError::Syntax { .. })));
    assert!(matches!(
        plan(&format!(
            "{SRC}{SINK} INSERT INTO snk SELECT CAST(id AS BIGINT), name FROM src;"
        )),
        Err(SqlError::Unsupported(_))
    ));
}

// Row kinds are carried through unchanged by the plan: used to be sure the fake is wired.
#[test]
fn the_change_modes_come_from_the_connector_definition() {
    let upsert = ChangelogMode::upsert_with_key_only_deletes(false);
    let registry = registry(upsert.clone(), ChangelogMode::all());
    let plan = Session::new(registry)
        .plan_job(&format!(
            "{SRC}{SINK} INSERT INTO snk SELECT id, name FROM src;"
        ))
        .unwrap();
    assert!(
        plan.source()
            .changelog_mode()
            .contains(RowKind::UpdateAfter)
    );
    assert!(
        !plan
            .source()
            .changelog_mode()
            .contains(RowKind::UpdateBefore)
    );
}

#[test]
fn multiple_inserts_are_reported_before_any_insert_is_bound() {
    // The first INSERT is invalid on its own; the script is still refused for having two.
    let error = plan(&format!(
        "{SRC}{SINK} INSERT INTO nowhere SELECT x FROM nothing; INSERT INTO snk SELECT id, name FROM src;"
    ))
    .unwrap_err();
    assert!(matches!(error, SqlError::MultipleInserts), "{error:?}");
}
