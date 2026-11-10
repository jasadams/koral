//! `koral-plan`'s expression typing against Flink 2.1.0's planner: every expression of
//! `fixtures/expr_types.txt` (made by `fixtures/ExprTypeDiffGen.java`, see its header) is typed
//! here, and the answers must agree.
//!
//! - Where Flink gives a type, `Expr::call` gives the same type and nullability, or refuses the
//!   expression with a reason that is on the list of deliberate refusals below.
//! - Where Flink refuses, so does `Expr::call`: the plan never accepts what Flink rejects.

mod support;

use arrow_schema::{DataType, TimeUnit};
use koral_plan::{Expr, Function, TrimMode};
use std::collections::BTreeMap;
use support::fields;

/// A type as the fixture prints it: its Arrow type and nullability.
fn parse_type(text: &str) -> (DataType, bool) {
    let nullable = !text.ends_with(" NOT NULL");
    let name = text.trim_end_matches(" NOT NULL");
    let data_type = match name {
        "TINYINT" => DataType::Int8,
        "SMALLINT" => DataType::Int16,
        "INT" => DataType::Int32,
        "BIGINT" => DataType::Int64,
        "FLOAT" => DataType::Float32,
        "DOUBLE" => DataType::Float64,
        "STRING" => DataType::Utf8,
        "BOOLEAN" => DataType::Boolean,
        "DATE" => DataType::Date32,
        "TIMESTAMP(0)" => DataType::Timestamp(TimeUnit::Second, None),
        "TIMESTAMP(3)" => DataType::Timestamp(TimeUnit::Millisecond, None),
        "TIMESTAMP(6)" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "BYTES" => DataType::Binary,
        "INTERVAL" | "INTERVAL SECOND(3)" => DataType::Duration(TimeUnit::Millisecond),
        decimal if decimal.starts_with("DECIMAL(") => {
            let inner = &decimal[8..decimal.len() - 1];
            let (p, s) = inner.split_once(", ").unwrap();
            DataType::Decimal128(p.parse().unwrap(), s.parse().unwrap())
        }
        other => DataType::Null.tap(|_| panic!("a type the fixture should not contain: {other}")),
    };
    (data_type, nullable)
}

trait Tap: Sized {
    fn tap(self, f: impl FnOnce(&Self)) -> Self {
        f(&self);
        self
    }
}
impl Tap for DataType {}

/// An operand as the fixture prints it: `T`, or `T NULL` for a column that may be NULL.
fn column(text: &str) -> Expr {
    let nullable = text.ends_with(" NULL");
    let (data_type, _) = parse_type(text.trim_end_matches(" NULL"));
    let schema = fields(&[("c", data_type, nullable)]);
    Expr::column(&schema, 0).unwrap()
}

/// The plan's expression for the fixture's text over operands `a` and `b`.
fn build(text: &str, a: Expr, b: Expr) -> Result<Expr, koral_plan::PlanError> {
    let binary = |function| Expr::call(function, vec![a.clone(), b.clone()]);
    let unary = |function| Expr::call(function, vec![a.clone()]);
    match text {
        "a = b" => binary(Function::Equal),
        "a <> b" => binary(Function::NotEqual),
        "a < b" => binary(Function::LessThan),
        "a <= b" => binary(Function::LessThanOrEqual),
        "a > b" => binary(Function::GreaterThan),
        "a >= b" => binary(Function::GreaterThanOrEqual),
        "a + b" => binary(Function::Add),
        "a - b" => binary(Function::Subtract),
        "a * b" => binary(Function::Multiply),
        "a / b" => binary(Function::Divide),
        "a % b" => binary(Function::Modulo),
        "a AND b" => binary(Function::And),
        "a OR b" => binary(Function::Or),
        "a || b" => binary(Function::Concat),
        "a LIKE b" => binary(Function::Like),
        "COALESCE(a, b)" => binary(Function::Coalesce),
        "NULLIF(a, b)" => binary(Function::NullIf),
        "CASE WHEN TRUE THEN a ELSE b END" => {
            Expr::call(Function::Case, vec![Expr::boolean(true), a, b])
        }
        "CASE WHEN TRUE THEN a WHEN FALSE THEN b END" => Expr::call(
            Function::Case,
            vec![Expr::boolean(true), a, Expr::boolean(false), b],
        ),
        "COALESCE(a, b, a)" => Expr::call(Function::Coalesce, vec![a.clone(), b, a]),
        "COALESCE(b, a, b)" => Expr::call(Function::Coalesce, vec![b.clone(), a, b]),
        "COALESCE(a, a, b)" => Expr::call(Function::Coalesce, vec![a.clone(), a, b]),
        "CASE WHEN TRUE THEN a WHEN FALSE THEN b ELSE a END" => Expr::call(
            Function::Case,
            vec![Expr::boolean(true), a.clone(), Expr::boolean(false), b, a],
        ),
        "CASE WHEN TRUE THEN b WHEN FALSE THEN a ELSE a END" => Expr::call(
            Function::Case,
            vec![Expr::boolean(true), b, Expr::boolean(false), a.clone(), a],
        ),
        "NOT a" => unary(Function::Not),
        "-a" => unary(Function::Negate),
        "a IS NULL" => unary(Function::IsNull),
        "a IS NOT NULL" => unary(Function::IsNotNull),
        "a IS TRUE" => unary(Function::IsTrue),
        "a IS NOT TRUE" => unary(Function::IsNotTrue),
        "a IS FALSE" => unary(Function::IsFalse),
        "a IS NOT FALSE" => unary(Function::IsNotFalse),
        "LOWER(a)" => unary(Function::Lower),
        "UPPER(a)" => unary(Function::Upper),
        "TRIM(a)" => Expr::call(Function::Trim(TrimMode::Both), vec![Expr::utf8(" "), a]),
        "TRIM(LEADING 'x' FROM a)" => {
            Expr::call(Function::Trim(TrimMode::Leading), vec![Expr::utf8("x"), a])
        }
        other => panic!("an expression the fixture should not contain: {other}"),
    }
}

/// The classes of expression that Flink accepts and the first expression set refuses, each
/// keyed on the exact shape. A refusal outside these classes fails the test, and the number of
/// cases in each class is asserted, so a class that grows or shrinks is noticed.
fn refusal_class(text: &str, a: &DataType, b: &DataType) -> Option<&'static str> {
    use DataType::*;
    let interval = |t: &DataType| matches!(t, Duration(_));
    let timestamp = |t: &DataType| matches!(t, Timestamp(..));
    let number = |t: &DataType| {
        matches!(
            t,
            Int8 | Int16 | Int32 | Int64 | Float32 | Float64 | Decimal128(..)
        )
    };
    let comparison = matches!(
        text,
        "a = b" | "a <> b" | "a < b" | "a <= b" | "a > b" | "a >= b"
    ) || text.starts_with("NULLIF");
    let arithmetic = ["a + b", "a - b", "a * b", "a / b", "a % b"].contains(&text);
    if text == "a || b" && matches!(a, Binary) && matches!(b, Binary) {
        return Some(
            "BYTES || BYTES: Flink's validator accepts it and its code generator rejects it",
        );
    }
    let merge = text.starts_with("COALESCE") || text.starts_with("CASE");
    if text == "-a" && interval(a) {
        return Some("unary minus of an interval");
    }
    // A timestamp plus or minus an interval is supported: refusing it is a failure.
    let timestamp_and_interval = (matches!(text, "a + b" | "a - b") && timestamp(a) && interval(b))
        || (text == "a + b" && interval(a) && timestamp(b));
    if (comparison || arithmetic) && (interval(a) || interval(b)) && !timestamp_and_interval {
        return Some("an interval compared, or in arithmetic other than with a timestamp");
    }
    if comparison && (matches!(a, Utf8) != matches!(b, Utf8)) {
        return Some("a STRING compared with another type: Flink casts it implicitly");
    }
    if comparison && timestamp(a) && timestamp(b) && a != b {
        return Some("timestamps of two precisions compared: Flink casts to the higher");
    }
    let seconds = |t: &DataType| matches!(t, Timestamp(TimeUnit::Second, None));
    if ["a + b", "a - b"].contains(&text)
        && ((seconds(a) && interval(b)) || (interval(a) && seconds(b)))
    {
        return Some("an interval that is not a whole-seconds literal added to a TIMESTAMP(0)");
    }
    if merge
        && ((interval(a) && (number(b) || matches!(b, Date32) || timestamp(b)))
            || (interval(b) && (number(a) || matches!(a, Date32) || timestamp(a))))
    {
        return Some("a merge of an interval with a number, date or timestamp");
    }
    if merge && ((matches!(a, Date32) && timestamp(b)) || (timestamp(a) && matches!(b, Date32))) {
        return Some("a merge of a DATE with a TIMESTAMP");
    }
    let exact = |t: &DataType| matches!(t, Int8 | Int16 | Int32 | Int64 | Decimal128(..));
    let temporal = |t: &DataType| matches!(t, Date32) || timestamp(t);
    if merge && ((temporal(a) && exact(b)) || (exact(a) && temporal(b))) {
        return Some("a merge of an integer or decimal with a DATE or TIMESTAMP");
    }
    None
}

#[test]
fn the_plans_typing_agrees_with_flinks_planner() {
    let fixture = include_str!("fixtures/expr_types.txt");
    let (mut agreed, mut both_refused, mut refused_by_design) = (0, 0, 0);
    let mut problems: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut classes: BTreeMap<&'static str, usize> = BTreeMap::new();
    for line in fixture.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        let [text, ta, tb, flink] = parts[..] else {
            panic!("a malformed line: {line}")
        };
        let a = column(ta);
        let b = if tb == "-" { column("INT") } else { column(tb) };
        let ours = build(text, a.clone(), b.clone());
        let describe = || format!("{text} [{ta}, {tb}]");
        match (flink, ours) {
            (refused, Err(_)) if refused.starts_with("ERROR") => both_refused += 1,
            (refused, Ok(expr)) if refused.starts_with("ERROR") => problems
                .entry("accepted although Flink refuses".into())
                .or_default()
                .push(format!("{} gives {:?}", describe(), expr.data_type())),
            (expected, Ok(expr)) => {
                let (data_type, nullable) = parse_type(expected);
                if &data_type == expr.data_type() && nullable == expr.is_nullable() {
                    agreed += 1;
                } else {
                    problems
                        .entry("a different type".into())
                        .or_default()
                        .push(format!(
                            "{}: Flink {expected}, here {:?} nullable {}",
                            describe(),
                            expr.data_type(),
                            expr.is_nullable()
                        ));
                }
            }
            (_, Err(error)) => match refusal_class(text, a.data_type(), b.data_type()) {
                Some(class) => {
                    *classes.entry(class).or_default() += 1;
                    refused_by_design += 1
                }
                None => problems
                    .entry("refused although Flink accepts".into())
                    .or_default()
                    .push(format!("{}: {error}", describe())),
            },
        }
    }
    if !problems.is_empty() {
        let mut report = String::new();
        for (kind, cases) in &problems {
            report.push_str(&format!(
                "\n{kind}: {} cases, by expression and operand types\n",
                cases.len()
            ));
            let mut seen = std::collections::BTreeSet::new();
            for case in cases {
                let key = case.split(']').next().unwrap().replace(" NULL", "");
                if seen.insert(key) && seen.len() <= 60 {
                    report.push_str(&format!("  {case}\n"));
                }
            }
        }
        panic!(
            "agreed {agreed}, both refused {both_refused}, refused by design {refused_by_design}{report}"
        );
    }
    assert_eq!(agreed, 7_769);
    assert_eq!(both_refused, 16_790);
    assert_eq!(
        classes.into_iter().collect::<Vec<_>>(),
        [
            (
                "BYTES || BYTES: Flink's validator accepts it and its code generator rejects it",
                3
            ),
            (
                "a STRING compared with another type: Flink casts it implicitly",
                672
            ),
            ("a merge of a DATE with a TIMESTAMP", 72),
            (
                "a merge of an integer or decimal with a DATE or TIMESTAMP",
                624
            ),
            (
                "a merge of an interval with a number, date or timestamp",
                204
            ),
            (
                "an interval compared, or in arithmetic other than with a timestamp",
                177
            ),
            (
                "an interval that is not a whole-seconds literal added to a TIMESTAMP(0)",
                9
            ),
            (
                "timestamps of two precisions compared: Flink casts to the higher",
                126
            ),
            ("unary minus of an interval", 2),
        ]
    );
    assert_eq!(refused_by_design, 1_889);
}
