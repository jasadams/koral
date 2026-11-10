//! `WATERMARK FOR` in `CREATE TEMPORARY TABLE`: bound against the table's columns and planned as
//! a watermark assigner between the source and the Calc.

mod support;

use koral_plan::OperatorBinding;
use koral_sql::{Session, SqlError};
use std::time::Duration;
use support::insert_only;

fn source(columns: &str) -> String {
    format!("CREATE TEMPORARY TABLE src ({columns}) WITH ('connector' = 'c', 'path' = '/in');")
}

const SINK: &str = "CREATE TEMPORARY TABLE snk (k BIGINT NOT NULL) \
                    WITH ('connector' = 'c', 'path' = '/out');";

fn plan(columns: &str) -> Result<koral_sql::JobPlan, SqlError> {
    Session::new(insert_only()).plan_job(&format!(
        "{}{SINK} INSERT INTO snk SELECT id FROM src;",
        source(columns)
    ))
}

fn message(columns: &str) -> String {
    plan(columns).map(|_| ()).expect_err("refused").to_string()
}

const OK: &str =
    "id BIGINT NOT NULL, ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '5' SECOND";

#[test]
fn a_watermark_is_planned_between_the_source_and_the_calc() {
    let plan = plan(OK).unwrap();
    let kinds: Vec<&str> = plan
        .graph()
        .nodes()
        .iter()
        .map(|node| match node.binding() {
            OperatorBinding::Source(_) => "source",
            OperatorBinding::WatermarkAssigner(_) => "watermark",
            OperatorBinding::Calc(_) => "calc",
            OperatorBinding::Sink(_) => "sink",
        })
        .collect();
    assert_eq!(kinds, ["source", "watermark", "calc", "sink"]);
    let OperatorBinding::WatermarkAssigner(assigner) = plan.graph().nodes()[1].binding() else {
        panic!()
    };
    assert_eq!(assigner.rowtime_index(), 1);
    assert_eq!(assigner.idle_timeout_millis(), 0);
}

#[test]
fn a_table_without_a_watermark_has_no_assigner() {
    let plan = plan("id BIGINT NOT NULL, ts TIMESTAMP(3)").unwrap();
    assert_eq!(plan.graph().nodes().len(), 3);
}

#[test]
fn the_watermark_may_be_the_rowtime_itself_and_may_come_first() {
    plan("id BIGINT NOT NULL, ts TIMESTAMP(0), WATERMARK FOR ts AS ts").unwrap();
    plan("WATERMARK FOR ts AS ts, id BIGINT NOT NULL, ts TIMESTAMP(3)").unwrap();
}

#[test]
fn the_source_idle_timeout_is_the_nodes() {
    let plan = Session::new(insert_only())
        .with_source_idle_timeout(Duration::from_secs(30))
        .plan_job(&format!(
            "{}{SINK} INSERT INTO snk SELECT id FROM src;",
            source(OK)
        ))
        .unwrap();
    let OperatorBinding::WatermarkAssigner(assigner) = plan.graph().nodes()[1].binding() else {
        panic!()
    };
    assert_eq!(assigner.idle_timeout_millis(), 30_000);
}

#[test]
fn the_rowtime_must_be_a_timestamp_of_precision_at_most_3_with_flinks_message() {
    // `DefaultSchemaResolver.validateTimeColumn`; a bare TIMESTAMP is TIMESTAMP(6).
    for (column, shown) in [
        ("ts TIMESTAMP", "TIMESTAMP(6)"),
        ("ts TIMESTAMP(6)", "TIMESTAMP(6)"),
        ("ts BIGINT NOT NULL", "BIGINT NOT NULL"),
        ("ts STRING", "STRING"),
    ] {
        let text = message(&format!(
            "id BIGINT NOT NULL, {column}, WATERMARK FOR ts AS ts"
        ));
        assert_eq!(
            text,
            format!(
                "Invalid data type of time field for watermark definition. The field must be of \
                 type TIMESTAMP(p) or TIMESTAMP_LTZ(p), the supported precision 'p' is from 0 to \
                 3, but the time field type is {shown}"
            ),
            "{column}"
        );
    }
}

#[test]
fn the_expression_must_be_a_timestamp_too_with_flinks_message() {
    let text = message("id BIGINT NOT NULL, ts TIMESTAMP(3), WATERMARK FOR ts AS id");
    assert_eq!(
        text,
        "Invalid data type of expression for watermark definition. The field must be of type \
         TIMESTAMP(p) or TIMESTAMP_LTZ(p), the supported precision 'p' is from 0 to 3, but the \
         watermark expression type is BIGINT NOT NULL"
    );
}

#[test]
fn an_unknown_rowtime_column_is_flinks_message_with_its_position() {
    let text = message("id BIGINT NOT NULL, WATERMARK FOR nope AS nope");
    assert!(
        text.starts_with(
            "The rowtime attribute field 'nope' is not defined in the table schema, at line 1, column "
        ),
        "{text}"
    );
}

#[test]
fn an_unknown_column_in_the_expression_is_named() {
    let text = message("id BIGINT NOT NULL, ts TIMESTAMP(3), WATERMARK FOR ts AS other");
    assert!(text.contains("other"), "{text}");
}

#[test]
fn more_than_one_watermark_is_refused_as_flink_refuses_it() {
    let error = koral_sql::parse_script(
        "CREATE TEMPORARY TABLE t (ts TIMESTAMP(3), WATERMARK FOR ts AS ts, WATERMARK FOR ts AS ts)",
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Multiple WATERMARK statements is not supported yet."),
        "{error}"
    );
}

#[test]
fn the_expression_follows_the_expression_set_and_its_refusals() {
    let text = message(
        "id BIGINT NOT NULL, ts TIMESTAMP(3), WATERMARK FOR ts AS CAST(ts AS TIMESTAMP(3))",
    );
    assert!(text.to_lowercase().contains("cast"), "{text}");
}
