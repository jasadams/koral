//! The evaluator against Flink 2.1.0's own generated Calc: every line of
//! `fixtures/expr_eval_<group>.txt` (made by `fixtures/ExprEvalDiffGen.java`, see its header) is an
//! expression, the values of its two operands and what Flink computed. The evaluator must give the
//! same value, or raise an error where Flink does (the class of the error is Flink's, the cause
//! here is the same condition).

mod support;

use arrow_schema::DataType;
use koral_plan::{Expr, Function};
use koral_table_runtime::{EvalError, Evaluator, Row};
use support::flink;

/// The plan's expression for the fixture's text over the columns `a` (0) and `b` (1).
fn build(text: &str, ta: &str, tb: &str) -> Expr {
    let schema = flink::schema(ta, tb);
    let a = || Expr::column(&schema, 0).unwrap();
    let b = || Expr::column(&schema, 1).unwrap();
    let call = |function, args| Expr::call(function, args).unwrap();
    match text {
        "a = b" => call(Function::Equal, vec![a(), b()]),
        "a <> b" => call(Function::NotEqual, vec![a(), b()]),
        "a < b" => call(Function::LessThan, vec![a(), b()]),
        "a <= b" => call(Function::LessThanOrEqual, vec![a(), b()]),
        "a > b" => call(Function::GreaterThan, vec![a(), b()]),
        "a >= b" => call(Function::GreaterThanOrEqual, vec![a(), b()]),
        "a AND b" => call(Function::And, vec![a(), b()]),
        "a OR b" => call(Function::Or, vec![a(), b()]),
        "NOT a" => call(Function::Not, vec![a()]),
        "a IS NULL" => call(Function::IsNull, vec![a()]),
        "a IS NOT NULL" => call(Function::IsNotNull, vec![a()]),
        "a IS TRUE" => call(Function::IsTrue, vec![a()]),
        "a IS NOT TRUE" => call(Function::IsNotTrue, vec![a()]),
        "a IS FALSE" => call(Function::IsFalse, vec![a()]),
        "a IS NOT FALSE" => call(Function::IsNotFalse, vec![a()]),
        "(a > 1) AND (b < 5)" => call(
            Function::And,
            vec![
                call(Function::GreaterThan, vec![a(), Expr::int32(1)]),
                call(Function::LessThan, vec![b(), Expr::int32(5)]),
            ],
        ),
        "(a > 1) OR (b < 5)" => call(
            Function::Or,
            vec![
                call(Function::GreaterThan, vec![a(), Expr::int32(1)]),
                call(Function::LessThan, vec![b(), Expr::int32(5)]),
            ],
        ),
        "NOT (a > 1)" => call(
            Function::Not,
            vec![call(Function::GreaterThan, vec![a(), Expr::int32(1)])],
        ),
        "(a > 1) IS NOT TRUE" => call(
            Function::IsNotTrue,
            vec![call(Function::GreaterThan, vec![a(), Expr::int32(1)])],
        ),
        "(a > 1) IS NOT FALSE" => call(
            Function::IsNotFalse,
            vec![call(Function::GreaterThan, vec![a(), Expr::int32(1)])],
        ),
        "(a = b) IS NULL" => call(
            Function::IsNull,
            vec![call(Function::Equal, vec![a(), b()])],
        ),
        other => panic!("an expression the fixture should not contain: {other}"),
    }
}

/// Runs every line of a fixture, and returns how many agreed.
fn check(fixture: &str) -> usize {
    let mut agreed = 0;
    let mut cache: std::collections::HashMap<(String, String, String), (Evaluator, DataType)> =
        std::collections::HashMap::new();
    let mut failures = Vec::new();
    for line in fixture.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        let [text, ta, tb, va, vb, result_type, expected] = parts[..] else {
            panic!("a malformed line: {line}")
        };
        let key = (text.to_owned(), ta.to_owned(), tb.to_owned());
        let (evaluator, ty) = cache.entry(key).or_insert_with(|| {
            let expr = build(text, ta, tb);
            let ty = expr.data_type().clone();
            (Evaluator::new(&expr).unwrap(), ty)
        });
        let (_, batch) = flink::row(ta, tb, va, vb);
        let outcome = evaluator.eval(&Row {
            batch: &batch,
            index: 0,
        });
        let actual = match &outcome {
            Ok(value) => flink::canonical(value, ty),
            Err(EvalError::DivisionByZero) => "ERROR ArithmeticException".into(),
            Err(other) => format!("ERROR {other}"),
        };
        if actual == expected {
            agreed += 1;
        } else if failures.len() < 40 {
            failures.push(format!(
                "{text} [{ta} {va}, {tb} {vb}] ({result_type}): Flink {expected}, here {actual}"
            ));
        } else {
            failures.push(String::new());
        }
    }
    let bad = failures.iter().filter(|f| !f.is_empty()).count();
    assert!(
        bad == 0 && failures.is_empty(),
        "{} disagreements:\n{}",
        failures.len(),
        failures
            .iter()
            .filter(|f| !f.is_empty())
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
    agreed
}

#[test]
fn comparisons_agree_with_flink() {
    let agreed = check(include_str!("fixtures/expr_eval_compare.txt"));
    assert!(agreed > 10_000, "{agreed}");
}

#[test]
fn three_valued_logic_agrees_with_flink() {
    let agreed = check(include_str!("fixtures/expr_eval_logic.txt"));
    assert!(agreed > 300, "{agreed}");
}
