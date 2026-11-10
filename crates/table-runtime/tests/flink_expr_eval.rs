//! The evaluator against Flink 2.1.0's own generated Calc: every line of
//! `fixtures/expr_eval_<group>.txt` (made by `fixtures/ExprEvalDiffGen.java`, see its header) is an
//! expression, the values of its two operands and what Flink computed. The evaluator must give the
//! same value, or raise an error where Flink does (the class of the error is Flink's, the cause
//! here is the same condition).

mod support;

use arrow_schema::DataType;
use koral_plan::{Expr, Function, PlanError, TrimMode};
use koral_table_runtime::{EvalError, Evaluator, Row};
use support::flink;

/// The plan's expression for the fixture's text over the columns `a` (0) and `b` (1).
fn build(text: &str, ta: &str, tb: &str) -> Result<Expr, PlanError> {
    let schema = flink::schema(ta, tb);
    let a = || Expr::column(&schema, 0).unwrap();
    let b = || Expr::column(&schema, 1).unwrap();
    let call = |function, args| Expr::call(function, args).unwrap();
    let try_call = |function, args| Expr::call(function, args);
    let text_literal = |text: &str| Expr::utf8(text);
    Ok(match text {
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
        // Arithmetic.
        "a + b" => call(Function::Add, vec![a(), b()]),
        "a - b" => call(Function::Subtract, vec![a(), b()]),
        "a * b" => call(Function::Multiply, vec![a(), b()]),
        "a / b" => call(Function::Divide, vec![a(), b()]),
        "a % b" => call(Function::Modulo, vec![a(), b()]),
        "-a" => call(Function::Negate, vec![a()]),
        "a - INTERVAL '5' SECOND" => {
            try_call(Function::Subtract, vec![a(), Expr::interval_millis(5_000)])?
        }
        "a + INTERVAL '1' DAY" => {
            try_call(Function::Add, vec![a(), Expr::interval_millis(86_400_000)])?
        }
        "INTERVAL '1.5' SECOND + a" => {
            try_call(Function::Add, vec![Expr::interval_millis(1_500), a()])?
        }
        // Strings.
        "LOWER(a)" => call(Function::Lower, vec![a()]),
        "UPPER(a)" => call(Function::Upper, vec![a()]),
        "TRIM(a)" => call(Function::Trim(TrimMode::Both), vec![text_literal(" "), a()]),
        "TRIM(LEADING FROM a)" => call(
            Function::Trim(TrimMode::Leading),
            vec![text_literal(" "), a()],
        ),
        "TRIM(TRAILING FROM a)" => call(
            Function::Trim(TrimMode::Trailing),
            vec![text_literal(" "), a()],
        ),
        "TRIM(BOTH 'x' FROM a)" => {
            call(Function::Trim(TrimMode::Both), vec![text_literal("x"), a()])
        }
        "TRIM(LEADING 'xa' FROM a)" => call(
            Function::Trim(TrimMode::Leading),
            vec![text_literal("xa"), a()],
        ),
        "TRIM(TRAILING 'x ' FROM a)" => call(
            Function::Trim(TrimMode::Trailing),
            vec![text_literal("x "), a()],
        ),
        "TRIM(BOTH b FROM a)" => call(Function::Trim(TrimMode::Both), vec![b(), a()]),
        "a || b" => try_call(Function::Concat, vec![a(), b()])?,
        "a LIKE b" => call(Function::Like, vec![a(), b()]),
        "a LIKE b ESCAPE '!'" => call(Function::Like, vec![a(), b(), text_literal("!")]),
        other if other.starts_with("a LIKE '") => {
            // `a LIKE '<pattern>'` or `a LIKE '<pattern>' ESCAPE '<escape>'`: SQL literals, in
            // which a backslash is an ordinary character.
            let rest = &other["a LIKE '".len()..];
            match rest.split_once("' ESCAPE '") {
                Some((pattern, escape)) => call(
                    Function::Like,
                    vec![
                        a(),
                        text_literal(pattern),
                        text_literal(&escape[..escape.len() - 1]),
                    ],
                ),
                None => call(
                    Function::Like,
                    vec![a(), text_literal(&rest[..rest.len() - 1])],
                ),
            }
        }
        // Conditionals.
        "COALESCE(a, b)" => call(Function::Coalesce, vec![a(), b()]),
        "COALESCE(a, b, 7)" => call(Function::Coalesce, vec![a(), b(), Expr::int32(7)]),
        "NULLIF(a, b)" => try_call(Function::NullIf, vec![a(), b()])?,
        "CASE WHEN TRUE THEN a ELSE b END" => {
            call(Function::Case, vec![Expr::boolean(true), a(), b()])
        }
        "CASE WHEN a > 1 THEN 10 WHEN b > 1 THEN 20 ELSE 30 END" => call(
            Function::Case,
            vec![
                call(Function::GreaterThan, vec![a(), Expr::int32(1)]),
                Expr::int32(10),
                call(Function::GreaterThan, vec![b(), Expr::int32(1)]),
                Expr::int32(20),
                Expr::int32(30),
            ],
        ),
        "CASE WHEN a > 1 THEN 10 WHEN b > 1 THEN 20 END" => call(
            Function::Case,
            vec![
                call(Function::GreaterThan, vec![a(), Expr::int32(1)]),
                Expr::int32(10),
                call(Function::GreaterThan, vec![b(), Expr::int32(1)]),
                Expr::int32(20),
            ],
        ),
        "CASE a WHEN 1 THEN 'one' WHEN b THEN 'b' ELSE 'other' END" => call(
            Function::Case,
            vec![
                call(Function::Equal, vec![a(), Expr::int32(1)]),
                text_literal("one"),
                call(Function::Equal, vec![a(), b()]),
                text_literal("b"),
                text_literal("other"),
            ],
        ),
        "CASE WHEN a IS NULL THEN b ELSE a END" => call(
            Function::Case,
            vec![call(Function::IsNull, vec![a()]), b(), a()],
        ),
        other
            if other.starts_with("a = ")
                || other.starts_with("a < ")
                || other.starts_with("a >= ") =>
        {
            // `a <op> <literal>` over a number, the literal typed as Flink types it.
            let (op, literal) = other[2..].split_once(' ').unwrap();
            let function = match op {
                "=" => Function::Equal,
                "<" => Function::LessThan,
                ">=" => Function::GreaterThanOrEqual,
                _ => panic!("{other}"),
            };
            let literal = match literal {
                "1" => Expr::int32(1),
                "100" => Expr::int32(100),
                "-1" => Expr::int32(-1),
                "1.5" => Expr::decimal(15, 2, 1).unwrap(),
                "0.05" => Expr::decimal(5, 3, 2).unwrap(),
                "1e0" => Expr::float64(1.0),
                "9007199254740993" => Expr::int64(9_007_199_254_740_993),
                _ => panic!("{other}"),
            };
            call(function, vec![a(), literal])
        }
        other => panic!("an expression the fixture should not contain: {other}"),
    })
}

/// What the plan refuses although Flink validates (or computes) it: an interval with a fraction of
/// a second added to a `TIMESTAMP(0)` (the result would carry milliseconds its type cannot hold),
/// and `BYTES || BYTES` (a `CodeGenException` in Flink: the fixture holds the error).
fn refused_by_design(text: &str, ta: &str, tb: &str) -> bool {
    (text == "INTERVAL '1.5' SECOND + a" && ta == "TIMESTAMP(0)")
        // Flink's validator accepts `BYTES || BYTES` and its code generator rejects it.
        || (text == "a || b" && ta == "BYTES")
        // Timestamps of two precisions are compared by a cast, which the first set has not.
        || (text == "NULLIF(a, b)"
            && ta.starts_with("TIMESTAMP")
            && tb.starts_with("TIMESTAMP")
            && ta != tb)
}

/// Runs every line of a fixture, and returns how many agreed and how many were refused by the plan
/// in a documented class.
fn check(fixture: &str) -> (usize, usize) {
    let mut agreed = 0;
    let mut refused = 0;
    // `Err(())`: the evaluator cannot be built, as Flink's generated code cannot be compiled.
    type Compiled = Option<Result<(Evaluator, DataType), ()>>;
    let mut cache: std::collections::HashMap<(String, String, String), Compiled> =
        std::collections::HashMap::new();
    let mut failures = Vec::new();
    for line in fixture.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        let [text, ta, tb, va, vb, result_type, expected] = parts[..] else {
            panic!("a malformed line: {line}")
        };
        let key = (text.to_owned(), ta.to_owned(), tb.to_owned());
        let compiled = cache
            .entry(key)
            .or_insert_with(|| match build(text, ta, tb) {
                Ok(expr) => {
                    let ty = expr.data_type().clone();
                    Some(Evaluator::new(&expr).map(|e| (e, ty)).map_err(|_| ()))
                }
                Err(error) => {
                    assert!(
                        refused_by_design(text, ta, tb),
                        "{text} [{ta}, {tb}]: the plan refuses: {error}"
                    );
                    None
                }
            });
        let Some(compiled) = compiled else {
            refused += 1;
            continue;
        };
        let Ok((evaluator, ty)) = compiled else {
            // Flink's generated code fails for this expression whatever the row.
            assert!(
                expected.starts_with("ERROR"),
                "{text} [{ta}, {tb}]: cannot be built here, Flink computes {expected}"
            );
            agreed += 1;
            continue;
        };
        let (_, batch) = flink::row(ta, tb, va, vb);
        let outcome = evaluator.eval(&Row {
            batch: &batch,
            index: 0,
        });
        let actual = match &outcome {
            Ok(value) => flink::canonical(value, ty),
            Err(EvalError::DivisionByZero | EvalError::Arithmetic(_)) => {
                "ERROR ArithmeticException".into()
            }
            Err(EvalError::Runtime(_)) => "ERROR RuntimeException".into(),
            Err(other) => format!("ERROR {other}"),
        };
        if actual == expected {
            agreed += 1;
        } else if failures.len() < 60 {
            failures.push(format!(
                "{text} [{ta} {va}, {tb} {vb}] ({result_type}): Flink {expected}, here {actual}"
            ));
        } else {
            failures.push(String::new());
        }
    }
    assert!(
        failures.is_empty(),
        "{} disagreements:\n{}",
        failures.len(),
        failures
            .iter()
            .filter(|f| !f.is_empty())
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert_eq!(agreed + refused, fixture.lines().count());
    (agreed, refused)
}

#[test]
fn comparisons_agree_with_flink() {
    let (agreed, refused) = check(include_str!("fixtures/expr_eval_compare.txt"));
    assert_eq!((agreed, refused), (53_172, 0));
}

#[test]
fn three_valued_logic_agrees_with_flink() {
    let (agreed, refused) = check(include_str!("fixtures/expr_eval_logic.txt"));
    assert_eq!((agreed, refused), (389, 0));
}

#[test]
fn arithmetic_agrees_with_flink() {
    let (agreed, refused) = check(include_str!("fixtures/expr_eval_arith.txt"));
    assert_eq!((agreed, refused), (37_139, 5));
}

#[test]
fn conditional_functions_agree_with_flink() {
    let (agreed, refused) = check(include_str!("fixtures/expr_eval_cond.txt"));
    assert_eq!((agreed, refused), (2_638, 25));
}

#[test]
fn string_functions_agree_with_flink() {
    let (agreed, refused) = check(include_str!("fixtures/expr_eval_string.txt"));
    assert_eq!((agreed, refused), (5_162, 49));
}
