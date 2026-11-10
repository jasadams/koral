//! Binding WHERE and scalar expressions: what the select list and the filter become in the plan,
//! how literals are typed, and what is refused by name.

mod support;

use arrow_schema::{DataType, TimeUnit};
use koral_plan::{Expr, ExprKind, Function, Literal, PlanError};
use koral_sql::{JobPlan, Session, SqlError};
use support::{Parts, insert_only};

const SRC: &str = "CREATE TEMPORARY TABLE src (id BIGINT NOT NULL, name STRING, amount DOUBLE, \
                   price DECIMAL(10, 2), ts TIMESTAMP(3), ok BOOLEAN, n INT NOT NULL) \
                   WITH ('connector' = 'c', 'path' = '/in');";

fn sink(types: &str) -> String {
    format!("CREATE TEMPORARY TABLE snk ({types}) WITH ('connector' = 'c', 'path' = '/out');")
}

fn plan(select: &str, sink_types: &str) -> Result<JobPlan, SqlError> {
    Session::new(insert_only()).plan_job(&format!(
        "{SRC}{} INSERT INTO snk {select};",
        sink(sink_types)
    ))
}

/// The first projected expression of `SELECT <expr> FROM src`, into a sink of one column of
/// `sink_type`.
fn expr(select: &str, sink_type: &str) -> Expr {
    let plan = plan(
        &format!("SELECT {select} FROM src"),
        &format!("a {sink_type}"),
    )
    .unwrap();
    plan.calc().projection()[0].expr().clone()
}

fn error(select: &str, sink_type: &str) -> String {
    match plan(
        &format!("SELECT {select} FROM src"),
        &format!("a {sink_type}"),
    ) {
        Err(error) => error.to_string(),
        Ok(_) => panic!("{select} should be refused"),
    }
}

fn is_literal(expr: &Expr, literal: Literal, data_type: DataType) -> bool {
    matches!(expr.kind(), ExprKind::Literal(l) if *l == literal) && expr.data_type() == &data_type
}

// ---- WHERE and the select list -----------------------------------------------------------

#[test]
fn where_becomes_the_calcs_condition() {
    let plan = plan(
        "SELECT id, name FROM src WHERE id > 10 AND name IS NOT NULL",
        "k BIGINT NOT NULL, v STRING",
    )
    .unwrap();
    let condition = plan.calc().condition().expect("a condition");
    assert!(matches!(condition.kind(), ExprKind::Call(Function::And, args) if args.len() == 2));
    assert_eq!(condition.data_type(), &DataType::Boolean);
    assert_eq!(plan.calc().pass_through(), Some(vec![0, 1]));
}

#[test]
fn a_select_without_where_has_no_condition() {
    let plan = plan("SELECT id FROM src", "k BIGINT NOT NULL").unwrap();
    assert!(plan.calc().condition().is_none());
}

#[test]
fn where_must_be_boolean() {
    let message = plan("SELECT id FROM src WHERE id", "k BIGINT NOT NULL").unwrap_err();
    assert!(
        matches!(&message, SqlError::Plan(PlanError::InvalidExpression(m)) if m.contains("condition") && m.contains("BIGINT")),
        "{message}"
    );
}

#[test]
fn computed_columns_are_named_by_alias_column_or_position() {
    let plan = plan(
        "SELECT id, id > 1 AS big, name, upper(name), id > 2 FROM src",
        "a BIGINT NOT NULL, b BOOLEAN NOT NULL, c STRING, d STRING, e BOOLEAN NOT NULL",
    )
    .unwrap();
    let names: Vec<_> = plan
        .calc()
        .output()
        .arrow()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    // Flink names an unnamed expression EXPR$<position>.
    assert_eq!(names, ["id", "big", "name", "EXPR$3", "EXPR$4"]);
}

#[test]
fn a_column_reads_its_type_and_nullability_from_the_table() {
    let e = expr("name", "STRING");
    assert_eq!((e.data_type(), e.is_nullable()), (&DataType::Utf8, true));
    let e = expr("n", "INT NOT NULL");
    assert_eq!((e.data_type(), e.is_nullable()), (&DataType::Int32, false));
}

// ---- literals ----------------------------------------------------------------------------

#[test]
fn integer_literals_are_int_then_bigint() {
    assert!(is_literal(
        &expr("1", "INT NOT NULL"),
        Literal::Int32(1),
        DataType::Int32
    ));
    assert!(is_literal(
        &expr("2147483647", "INT NOT NULL"),
        Literal::Int32(i32::MAX),
        DataType::Int32
    ));
    assert!(is_literal(
        &expr("2147483648", "BIGINT NOT NULL"),
        Literal::Int64(2_147_483_648),
        DataType::Int64
    ));
    assert!(is_literal(
        &expr("9223372036854775807", "BIGINT NOT NULL"),
        Literal::Int64(i64::MAX),
        DataType::Int64
    ));
    // `1.` is an INT.
    assert!(is_literal(
        &expr("1.", "INT NOT NULL"),
        Literal::Int32(1),
        DataType::Int32
    ));
    assert!(error("9223372036854775808", "BIGINT NOT NULL").contains("out of range"));
}

#[test]
fn a_minus_sign_folds_into_the_literal() {
    // Flink: `-2147483648` is an INT, not a BIGINT negated.
    assert!(is_literal(
        &expr("-2147483648", "INT NOT NULL"),
        Literal::Int32(i32::MIN),
        DataType::Int32
    ));
    assert!(is_literal(
        &expr("-2147483649", "BIGINT NOT NULL"),
        Literal::Int64(-2_147_483_649),
        DataType::Int64
    ));
    assert!(is_literal(
        &expr("-1.5", "DECIMAL(2, 1) NOT NULL"),
        Literal::Decimal(-15),
        DataType::Decimal128(2, 1)
    ));
    // A minus in front of anything else is the function.
    let negated = expr("-id", "BIGINT NOT NULL");
    assert!(matches!(
        negated.kind(),
        ExprKind::Call(Function::Negate, _)
    ));
}

#[test]
fn fractions_are_decimals_with_their_digits_and_exponents_are_doubles() {
    // p is the number of digits, s the digits after the point (Flink's `SqlLiteral`).
    assert!(is_literal(
        &expr("1.5", "DECIMAL(2, 1) NOT NULL"),
        Literal::Decimal(15),
        DataType::Decimal128(2, 1)
    ));
    assert!(is_literal(
        &expr("0.05", "DECIMAL(3, 2) NOT NULL"),
        Literal::Decimal(5),
        DataType::Decimal128(3, 2)
    ));
    assert!(is_literal(
        &expr("100.00", "DECIMAL(5, 2) NOT NULL"),
        Literal::Decimal(10_000),
        DataType::Decimal128(5, 2)
    ));
    assert!(is_literal(
        &expr(".5", "DECIMAL(1, 1) NOT NULL"),
        Literal::Decimal(5),
        DataType::Decimal128(1, 1)
    ));
    assert!(is_literal(
        &expr("1e1", "DOUBLE NOT NULL"),
        Literal::Float64(10.0),
        DataType::Float64
    ));
    assert!(is_literal(
        &expr("1.5E-1", "DOUBLE NOT NULL"),
        Literal::Float64(0.15),
        DataType::Float64
    ));
    // Flink keeps the unscaled value of a literal in a `long`: 18 digits and a fraction are fine,
    // an unscaled value above Long.MAX_VALUE is out of range, and so is a scale over 38.
    assert!(is_literal(
        &expr("123456789012345678.1", "DECIMAL(19, 1) NOT NULL"),
        Literal::Decimal(1_234_567_890_123_456_781),
        DataType::Decimal128(19, 1)
    ));
    assert!(error("1234567890123456789.1", "DECIMAL(20, 1) NOT NULL").contains("out of range"));
    assert!(error("9223372036854775808.5", "DECIMAL(20, 1) NOT NULL").contains("out of range"));
    // 38 fraction digits is DECIMAL(38, 38); 39 is out of range.
    assert!(is_literal(
        &expr(
            &format!("0.{}1", "0".repeat(37)),
            "DECIMAL(38, 38) NOT NULL"
        ),
        Literal::Decimal(1),
        DataType::Decimal128(38, 38)
    ));
    assert!(
        error(
            &format!("0.{}1", "0".repeat(38)),
            "DECIMAL(38, 38) NOT NULL"
        )
        .contains("out of range")
    );
}

#[test]
fn an_error_never_echoes_a_literal() {
    for (select, secret) in [
        ("9223372036854775808", "922337"),
        ("1234567890123456789.1", "123456789"),
        ("ts - INTERVAL '100' DAY", "100"),
        ("ts - INTERVAL 'abc' DAY", "abc"),
    ] {
        let message = error(select, "TIMESTAMP(3)");
        assert!(!message.contains(secret), "{select}: {message}");
    }
}

#[test]
fn strings_and_booleans() {
    assert!(is_literal(
        &expr("'it''s'", "STRING NOT NULL"),
        Literal::Utf8("it's".into()),
        DataType::Utf8
    ));
    assert!(is_literal(
        &expr("TRUE", "BOOLEAN NOT NULL"),
        Literal::Boolean(true),
        DataType::Boolean
    ));
}

#[test]
fn a_day_time_interval_is_milliseconds() {
    let ts = |text: &str| expr(&format!("ts - {text}"), "TIMESTAMP(3)");
    for (text, millis) in [
        ("INTERVAL '5' SECOND", 5_000),
        ("INTERVAL '5.123' SECOND", 5_123),
        ("INTERVAL '1' DAY", 86_400_000),
        ("INTERVAL '2' HOUR", 7_200_000),
        ("INTERVAL '90' MINUTE", 5_400_000),
        ("INTERVAL '-5' SECOND", -5_000),
    ] {
        let e = ts(text);
        let ExprKind::Call(Function::Subtract, args) = e.kind() else {
            panic!("{text}")
        };
        assert!(
            is_literal(
                &args[1],
                Literal::IntervalMillis(millis),
                DataType::Duration(TimeUnit::Millisecond)
            ),
            "{text}"
        );
        assert_eq!(
            e.data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
    }
    // Flink's leading precision is 2: `INTERVAL '99' DAY` is fine, `'100'` is not.
    ts("INTERVAL '99' DAY");
    ts("INTERVAL '099' DAY");
    for refused in [
        "INTERVAL '100' DAY",
        "INTERVAL '100' SECOND",
        "INTERVAL '.5' SECOND",
        "INTERVAL '1' MONTH",
        "INTERVAL '1-2' YEAR TO MONTH",
        "INTERVAL '1 02:03:04.5' DAY TO SECOND",
        "INTERVAL '5.1234' SECOND",
        "INTERVAL '1.5' DAY",
    ] {
        assert!(
            error(&format!("ts - {refused}"), "TIMESTAMP(3)").contains("INTERVAL"),
            "{refused}"
        );
    }
}

// ---- NULL --------------------------------------------------------------------------------

#[test]
fn a_null_takes_the_type_of_its_neighbour_where_flink_gives_it_one() {
    let e = expr("id = NULL", "BOOLEAN");
    let ExprKind::Call(Function::Equal, args) = e.kind() else {
        panic!()
    };
    assert!(args[1].is_null_literal() && args[1].data_type() == &DataType::Int64);
    assert!(expr("NULL < id", "BOOLEAN").is_nullable());
    // NULL = NULL is a BOOLEAN NULL, and a NULL can be tested.
    assert!(expr("NULL = NULL", "BOOLEAN").is_nullable());
    assert!(!expr("NULL IS NULL", "BOOLEAN NOT NULL").is_nullable());
    let e = expr("COALESCE(NULL, name)", "STRING");
    assert!(
        matches!(e.kind(), ExprKind::Call(Function::Coalesce, a) if a[0].data_type() == &DataType::Utf8)
    );
    expr("CASE WHEN ok THEN name ELSE NULL END", "STRING");
    expr("CASE WHEN NULL THEN 1 END", "INT");
    expr("NULLIF(name, NULL)", "STRING");
}

#[test]
fn a_null_where_flink_refuses_it_is_refused_as_flink_refuses_it() {
    for select in [
        "NULL",
        "NOT NULL",
        "NULL AND ok",
        "ok OR NULL",
        "NULL IS NOT TRUE",
        "id + NULL",
        "NULL * 2",
        "name || NULL",
        "LOWER(NULL)",
        "NULL LIKE 'a'",
        "COALESCE(NULL, NULL)",
        "NULLIF(NULL, 1)",
        "CASE WHEN ok THEN NULL END",
    ] {
        assert!(error(select, "STRING").contains("NULL"), "{select}");
    }
}

// ---- operators and functions ----------------------------------------------------------------

#[test]
fn operators_bind_to_the_plans_functions() {
    for (select, sink_type, function) in [
        ("id = 1", "BOOLEAN", Function::Equal),
        ("id <> 1", "BOOLEAN", Function::NotEqual),
        ("id < 1", "BOOLEAN", Function::LessThan),
        ("id <= 1", "BOOLEAN", Function::LessThanOrEqual),
        ("id > 1", "BOOLEAN", Function::GreaterThan),
        ("id >= 1", "BOOLEAN", Function::GreaterThanOrEqual),
        ("ok AND ok", "BOOLEAN", Function::And),
        ("ok OR ok", "BOOLEAN", Function::Or),
        ("NOT ok", "BOOLEAN", Function::Not),
        ("id + 1", "BIGINT", Function::Add),
        ("id - 1", "BIGINT", Function::Subtract),
        ("id * 2", "BIGINT", Function::Multiply),
        ("id / 2", "BIGINT", Function::Divide),
        ("id % 2", "INT", Function::Modulo),
        ("name || name", "STRING", Function::Concat),
        ("name IS NULL", "BOOLEAN NOT NULL", Function::IsNull),
        ("name IS NOT NULL", "BOOLEAN NOT NULL", Function::IsNotNull),
        ("ok IS TRUE", "BOOLEAN NOT NULL", Function::IsTrue),
        ("ok IS NOT TRUE", "BOOLEAN NOT NULL", Function::IsNotTrue),
        ("ok IS FALSE", "BOOLEAN NOT NULL", Function::IsFalse),
        ("ok IS NOT FALSE", "BOOLEAN NOT NULL", Function::IsNotFalse),
        ("lower(name)", "STRING", Function::Lower),
        ("UPPER(name)", "STRING", Function::Upper),
        ("name LIKE 'a%'", "BOOLEAN", Function::Like),
        ("COALESCE(name, 'x')", "STRING", Function::Coalesce),
        ("NULLIF(name, 'x')", "STRING", Function::NullIf),
    ] {
        let e = expr(select, sink_type);
        let ExprKind::Call(actual, _) = e.kind() else {
            panic!("{select}")
        };
        assert_eq!(*actual, function, "{select}");
    }
}

#[test]
fn parentheses_and_not_like_and_trim_and_case() {
    assert!(matches!(
        expr("(id > 1)", "BOOLEAN NOT NULL").kind(),
        ExprKind::Call(Function::GreaterThan, _)
    ));
    // NOT LIKE is NOT (LIKE).
    let e = expr("name NOT LIKE 'a%'", "BOOLEAN");
    let ExprKind::Call(Function::Not, args) = e.kind() else {
        panic!()
    };
    assert!(matches!(args[0].kind(), ExprKind::Call(Function::Like, _)));
    // LIKE with an escape has three arguments.
    let e = expr("name LIKE 'a!%' ESCAPE '!'", "BOOLEAN");
    assert!(matches!(e.kind(), ExprKind::Call(Function::Like, a) if a.len() == 3));
    // TRIM: BOTH and a space by default.
    let e = expr("TRIM(name)", "STRING");
    let ExprKind::Call(Function::Trim(mode), args) = e.kind() else {
        panic!()
    };
    assert_eq!(*mode, koral_plan::TrimMode::Both);
    assert!(is_literal(
        &args[0],
        Literal::Utf8(" ".into()),
        DataType::Utf8
    ));
    let e = expr("TRIM(LEADING 'x' FROM name)", "STRING");
    assert!(matches!(
        e.kind(),
        ExprKind::Call(Function::Trim(koral_plan::TrimMode::Leading), _)
    ));
    // A simple CASE compares its subject with each WHEN value.
    let e = expr(
        "CASE id WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END",
        "STRING NOT NULL",
    );
    let ExprKind::Call(Function::Case, args) = e.kind() else {
        panic!()
    };
    assert_eq!(args.len(), 5);
    assert!(matches!(args[0].kind(), ExprKind::Call(Function::Equal, _)));
    let e = expr("CASE WHEN ok THEN 1 END", "INT");
    assert!(e.is_nullable());
}

// ---- refusals ----------------------------------------------------------------------------

#[test]
fn what_flink_refuses_is_refused_with_the_plans_message() {
    for (select, mention) in [
        ("id = name", "cannot compare"),
        ("id AND ok", "AND"),
        ("NOT id", "NOT"),
        ("name + 1", "'+'"),
        ("id || 'x'", "||"),
        ("amount % 2", "%"),
        ("upper(id)", "UPPER"),
        ("id LIKE 'a'", "LIKE"),
        ("-name", "unary '-'"),
        ("COALESCE(name, id)", "COALESCE"),
    ] {
        let message = error(select, "BOOLEAN");
        assert!(message.contains(mention), "{select}: {message}");
        assert!(
            message.contains("invalid expression"),
            "{select}: {message}"
        );
    }
}

#[test]
fn constructs_outside_the_first_expression_set_are_refused_by_name() {
    for (select, mention) in [
        ("CAST(id AS INT)", "CAST"),
        ("id BETWEEN 1 AND 2", "BETWEEN"),
        ("id IN (1, 2)", "IN"),
        ("count(*)", "COUNT"),
        ("abs(id)", "ABS"),
        ("+id", "unary plus"),
        ("id IS DISTINCT FROM 1", "DISTINCT"),
        ("ok IS UNKNOWN", "UNKNOWN"),
        ("name ILIKE 'a'", "ILIKE"),
        ("(SELECT 1)", "subquery"),
        ("id & 1", "operator"),
        ("TRIM(name, 'x')", "TRIM"),
        ("src.name.x", "qualified"),
        ("'a' 'b'", ""),
    ] {
        let message = error(select, "BOOLEAN");
        assert!(
            message.to_lowercase().contains(&mention.to_lowercase()),
            "{select}: {message}"
        );
    }
}

#[test]
fn an_unknown_column_or_qualifier_in_an_expression_is_named() {
    let message = error("nope + 1", "BIGINT");
    assert!(message.contains("nope"), "{message}");
    let message = error("other.id + 1", "BIGINT");
    assert!(message.contains("other"), "{message}");
}

#[test]
fn the_where_clause_sees_the_source_alias() {
    let plan = Session::new(insert_only())
        .plan_job(&format!(
            "{SRC}{} INSERT INTO snk SELECT s.id FROM src AS s WHERE s.id > 1;",
            sink("a BIGINT NOT NULL")
        ))
        .unwrap();
    assert!(plan.calc().condition().is_some());
    let error = Session::new(insert_only())
        .plan_job(&format!(
            "{SRC}{} INSERT INTO snk SELECT s.id FROM src AS s WHERE src.id > 1;",
            sink("a BIGINT NOT NULL")
        ))
        .unwrap_err();
    assert!(
        matches!(error, SqlError::UnknownQualifier { .. }),
        "{error}"
    );
}

#[test]
fn the_sink_must_take_what_the_select_list_produces() {
    // A computed BOOLEAN into a BIGINT sink column: a schema mismatch naming the column.
    let error = plan("SELECT id > 1 FROM src", "a BIGINT NOT NULL").unwrap_err();
    assert!(
        matches!(&error, SqlError::Plan(PlanError::SchemaMismatch(m)) if m.contains("Boolean")),
        "{error}"
    );
    // A nullable result into a NOT NULL column.
    let error = plan("SELECT name FROM src", "a STRING NOT NULL").unwrap_err();
    assert!(
        matches!(&error, SqlError::Plan(PlanError::SchemaMismatch(m)) if m.contains("NULL")),
        "{error}"
    );
}
