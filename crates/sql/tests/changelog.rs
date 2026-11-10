//! Changelog-mode inference: the modes are the created source's and sink's answers, not
//! declarations of the connector.

mod support;

use koral_connector_api::RowKind;
use koral_sql::{Session, SqlError, sink_accepts};
use koral_table_factory::{ChangelogMode, ChangelogModeBuilder};
use support::registry;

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
