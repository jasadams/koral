//! The result types of arithmetic, string and conditional expressions. Every expected type is
//! what Flink 2.1.0's planner answers for the same expression (`SELECT <expr>` run against the
//! real planner; the cases are recorded in `crates/plan/tests/fixtures/expr_types.txt`).

mod support;

use arrow_schema::{DataType, TimeUnit};
use koral_plan::{Expr, Function, PlanError, TrimMode};
use support::fields;

/// A typed, NOT NULL column of every kind the expressions take.
fn column(data_type: DataType) -> Expr {
    let schema = fields(&[("c", data_type, false)]);
    Expr::column(&schema, 0).unwrap()
}
fn nullable(data_type: DataType) -> Expr {
    let schema = fields(&[("c", data_type, true)]);
    Expr::column(&schema, 0).unwrap()
}

fn ty(function: Function, left: DataType, right: DataType) -> Result<DataType, PlanError> {
    Expr::call(function, vec![column(left), column(right)]).map(|e| e.data_type().clone())
}

fn decimal(p: u8, s: i8) -> DataType {
    DataType::Decimal128(p, s)
}

use DataType::{Float32, Float64, Int8, Int16, Int32, Int64};

#[test]
fn integers_take_the_wider_width_and_division_stays_integral() {
    for function in [
        Function::Add,
        Function::Subtract,
        Function::Multiply,
        Function::Divide,
    ] {
        assert_eq!(ty(function, Int8, Int8).unwrap(), Int8);
        assert_eq!(ty(function, Int16, Int8).unwrap(), Int16);
        assert_eq!(ty(function, Int32, Int64).unwrap(), Int64);
        assert_eq!(ty(function, Int64, Int32).unwrap(), Int64);
    }
    // The remainder has the divisor's type.
    assert_eq!(ty(Function::Modulo, Int16, Int8).unwrap(), Int8);
    assert_eq!(ty(Function::Modulo, Int64, Int32).unwrap(), Int32);
    assert_eq!(ty(Function::Modulo, Int8, Int16).unwrap(), Int16);
}

#[test]
fn floating_point_follows_flinks_least_restrictive_answers() {
    assert_eq!(ty(Function::Add, Int32, Float32).unwrap(), Float32);
    assert_eq!(ty(Function::Add, Int64, Float32).unwrap(), Float32);
    assert_eq!(ty(Function::Add, Float32, Int64).unwrap(), Float32);
    assert_eq!(ty(Function::Add, Int32, Float64).unwrap(), Float64);
    assert_eq!(ty(Function::Divide, Int32, Float64).unwrap(), Float64);
    // Flink 2.1.0 answers by the left operand when both are floating point.
    assert_eq!(ty(Function::Add, Float32, Float64).unwrap(), Float32);
    assert_eq!(ty(Function::Add, Float64, Float32).unwrap(), Float64);
    // A decimal with a floating-point number is DOUBLE.
    assert_eq!(ty(Function::Add, decimal(5, 2), Float32).unwrap(), Float64);
    assert_eq!(
        ty(Function::Multiply, Float32, decimal(5, 2)).unwrap(),
        Float64
    );
    assert_eq!(ty(Function::Add, decimal(5, 2), Float64).unwrap(), Float64);
}

#[test]
fn decimal_results_follow_logical_type_merging() {
    assert_eq!(
        ty(Function::Add, decimal(10, 2), decimal(5, 3)).unwrap(),
        decimal(12, 3)
    );
    assert_eq!(
        ty(Function::Subtract, decimal(10, 2), decimal(5, 3)).unwrap(),
        decimal(12, 3)
    );
    assert_eq!(
        ty(Function::Multiply, decimal(10, 2), decimal(5, 3)).unwrap(),
        decimal(16, 5)
    );
    assert_eq!(
        ty(Function::Divide, decimal(10, 2), decimal(5, 3)).unwrap(),
        decimal(19, 8)
    );
    // An integer is DECIMAL(3|5|10|19, 0) next to a decimal.
    assert_eq!(
        ty(Function::Add, Int32, decimal(5, 2)).unwrap(),
        decimal(13, 2)
    );
    assert_eq!(
        ty(Function::Add, Int64, decimal(5, 2)).unwrap(),
        decimal(22, 2)
    );
    // Over 38 digits the scale gives way, down to 6.
    assert_eq!(
        ty(Function::Multiply, decimal(38, 10), decimal(38, 10)).unwrap(),
        decimal(38, 6)
    );
    assert_eq!(
        ty(Function::Add, decimal(38, 2), decimal(38, 2)).unwrap(),
        decimal(38, 2)
    );
    assert_eq!(
        ty(Function::Divide, decimal(30, 20), decimal(30, 20)).unwrap(),
        decimal(38, 8)
    );
    // Modulo: the smaller integer part and the larger scale; two scale-0 operands give the right type.
    assert_eq!(
        ty(Function::Modulo, decimal(5, 1), decimal(4, 0)).unwrap(),
        decimal(5, 1)
    );
    assert_eq!(
        ty(Function::Modulo, decimal(9, 0), decimal(4, 0)).unwrap(),
        decimal(4, 0)
    );
    assert_eq!(ty(Function::Modulo, Int32, Int64).unwrap(), Int64);
}

#[test]
fn modulo_takes_exact_numbers_and_arithmetic_takes_numbers() {
    assert!(matches!(
        ty(Function::Modulo, Float64, Float64),
        Err(PlanError::InvalidExpression(m)) if m.contains("%")
    ));
    assert!(ty(Function::Modulo, Int32, Float32).is_err());
    assert!(ty(Function::Add, Int32, DataType::Utf8).is_err());
    assert!(ty(Function::Multiply, DataType::Boolean, Int32).is_err());
    let negate =
        |t: DataType| Expr::call(Function::Negate, vec![column(t)]).map(|e| e.data_type().clone());
    assert_eq!(negate(Int8).unwrap(), Int8);
    assert_eq!(negate(decimal(5, 2)).unwrap(), decimal(5, 2));
    assert_eq!(negate(Float64).unwrap(), Float64);
    assert!(negate(DataType::Utf8).is_err());
}

#[test]
fn arithmetic_is_null_when_an_operand_may_be() {
    let sum = Expr::call(Function::Add, vec![nullable(Int8), column(Int8)]).unwrap();
    assert_eq!((sum.data_type(), sum.is_nullable()), (&Int8, true));
    let sum = Expr::call(Function::Add, vec![column(Int8), column(Int8)]).unwrap();
    assert!(!sum.is_nullable());
    let negated = Expr::call(Function::Negate, vec![nullable(Int32)]).unwrap();
    assert!(negated.is_nullable());
}

#[test]
fn a_timestamp_plus_or_minus_an_interval_keeps_its_precision() {
    let seconds = DataType::Timestamp(TimeUnit::Second, None);
    let millis = DataType::Timestamp(TimeUnit::Millisecond, None);
    let interval = Expr::interval_millis(5_000);
    for timestamp in [seconds, millis] {
        for function in [Function::Add, Function::Subtract] {
            let expr =
                Expr::call(function, vec![column(timestamp.clone()), interval.clone()]).unwrap();
            assert_eq!(expr.data_type(), &timestamp);
        }
        let plus = Expr::call(
            Function::Add,
            vec![interval.clone(), column(timestamp.clone())],
        )
        .unwrap();
        assert_eq!(plus.data_type(), &timestamp);
        // An interval minus a timestamp, and a timestamp minus a timestamp, are not defined.
        assert!(
            Expr::call(
                Function::Subtract,
                vec![interval.clone(), column(timestamp.clone())]
            )
            .is_err()
        );
        assert!(
            Expr::call(
                Function::Subtract,
                vec![column(timestamp.clone()), column(timestamp.clone())]
            )
            .is_err()
        );
    }
}

#[test]
fn a_timestamp_of_whole_seconds_refuses_a_fractional_second_interval() {
    let seconds = DataType::Timestamp(TimeUnit::Second, None);
    let millis = DataType::Timestamp(TimeUnit::Millisecond, None);
    let half = || Expr::interval_millis(1_500);
    for function in [Function::Add, Function::Subtract] {
        let refused = Expr::call(function, vec![column(seconds.clone()), half()]);
        assert!(
            matches!(&refused, Err(PlanError::InvalidExpression(m)) if m.contains("whole number of seconds")),
            "{refused:?}"
        );
        assert!(Expr::call(function, vec![column(millis.clone()), half()]).is_ok());
        assert!(
            Expr::call(
                function,
                vec![column(seconds.clone()), Expr::interval_millis(2_000)]
            )
            .is_ok()
        );
    }
    assert!(Expr::call(Function::Add, vec![half(), column(seconds.clone())]).is_err());
    // A non-literal interval could carry milliseconds as well.
    let either = Expr::call(
        Function::Case,
        vec![Expr::boolean(true), half(), Expr::interval_millis(2_000)],
    )
    .unwrap();
    assert!(Expr::call(Function::Add, vec![column(seconds), either]).is_err());
}

#[test]
fn string_functions_take_strings_and_are_null_when_an_operand_may_be() {
    let text = || column(DataType::Utf8);
    let maybe = || nullable(DataType::Utf8);
    for function in [Function::Lower, Function::Upper] {
        let known = Expr::call(function, vec![text()]).unwrap();
        assert_eq!(
            (known.data_type(), known.is_nullable()),
            (&DataType::Utf8, false)
        );
        assert!(Expr::call(function, vec![maybe()]).unwrap().is_nullable());
        assert!(Expr::call(function, vec![column(Int32)]).is_err());
    }
    for mode in [TrimMode::Both, TrimMode::Leading, TrimMode::Trailing] {
        let trimmed = Expr::call(Function::Trim(mode), vec![Expr::utf8(" "), maybe()]).unwrap();
        assert_eq!(
            (trimmed.data_type(), trimmed.is_nullable()),
            (&DataType::Utf8, true)
        );
        assert!(Expr::call(Function::Trim(mode), vec![Expr::utf8(" "), column(Int32)]).is_err());
    }
    let joined = Expr::call(Function::Concat, vec![text(), maybe()]).unwrap();
    assert_eq!(
        (joined.data_type(), joined.is_nullable()),
        (&DataType::Utf8, true)
    );
    // Flink: `'a' || 1` is a validation error.
    assert!(matches!(
        Expr::call(Function::Concat, vec![text(), column(Int32)]),
        Err(PlanError::InvalidExpression(m)) if m.contains("||")
    ));
    let like = Expr::call(Function::Like, vec![maybe(), Expr::utf8("a%")]).unwrap();
    assert_eq!(
        (like.data_type(), like.is_nullable()),
        (&DataType::Boolean, true)
    );
    Expr::call(
        Function::Like,
        vec![text(), Expr::utf8("a!%"), Expr::utf8("!")],
    )
    .unwrap();
    assert!(Expr::call(Function::Like, vec![text(), column(Int32)]).is_err());
    assert!(Expr::call(Function::Like, vec![text()]).is_err());
}

#[test]
fn coalesce_nullif_and_case_follow_flinks_types() {
    // COALESCE is NULL only when every argument may be.
    let coalesce = |args: Vec<Expr>| Expr::call(Function::Coalesce, args);
    let c = coalesce(vec![nullable(Int32), Expr::int32(0)]).unwrap();
    assert_eq!((c.data_type(), c.is_nullable()), (&Int32, false));
    let c = coalesce(vec![nullable(Int32), nullable(Int64)]).unwrap();
    assert_eq!((c.data_type(), c.is_nullable()), (&Int64, true));
    let c = coalesce(vec![nullable(Int32), column(Int64)]).unwrap();
    assert_eq!((c.data_type(), c.is_nullable()), (&Int64, false));
    assert!(coalesce(vec![nullable(Int32), column(DataType::Utf8)]).is_err());
    assert!(coalesce(vec![column(Int32)]).is_err());
    // NULLIF has its first argument's type and may be NULL.
    let n = Expr::call(Function::NullIf, vec![column(Int32), column(Int64)]).unwrap();
    assert_eq!((n.data_type(), n.is_nullable()), (&Int32, true));
    assert!(
        Expr::call(
            Function::NullIf,
            vec![column(Int32), column(DataType::Utf8)]
        )
        .is_err()
    );
    // CASE: the branch type, NULL without an ELSE or when a branch may be.
    let t = Expr::boolean(true);
    let case = Expr::call(
        Function::Case,
        vec![t.clone(), column(Int32), t.clone(), column(Int64)],
    )
    .unwrap();
    assert_eq!((case.data_type(), case.is_nullable()), (&Int64, true));
    let case = Expr::call(
        Function::Case,
        vec![t.clone(), column(Int32), column(Int64)],
    )
    .unwrap();
    assert_eq!((case.data_type(), case.is_nullable()), (&Int64, false));
    let case = Expr::call(
        Function::Case,
        vec![t.clone(), column(Int32), nullable(Int32)],
    )
    .unwrap();
    assert!(case.is_nullable());
    assert!(Expr::call(Function::Case, vec![column(Int32), column(Int32)]).is_err());
    assert!(
        Expr::call(
            Function::Case,
            vec![t.clone(), column(Int32), column(DataType::Utf8)]
        )
        .is_err()
    );
    assert!(Expr::call(Function::Case, vec![t]).is_err());
}

#[test]
fn comparisons_cover_numbers_strings_booleans_dates_and_timestamps() {
    let compare =
        |a: DataType, b: DataType| Expr::call(Function::LessThan, vec![column(a), column(b)]);
    compare(decimal(5, 2), Int32).unwrap();
    compare(decimal(5, 2), Float64).unwrap();
    compare(DataType::Utf8, DataType::Utf8).unwrap();
    compare(DataType::Boolean, DataType::Boolean).unwrap();
    compare(DataType::Date32, DataType::Date32).unwrap();
    let ms = DataType::Timestamp(TimeUnit::Millisecond, None);
    let us = DataType::Timestamp(TimeUnit::Microsecond, None);
    compare(ms.clone(), ms.clone()).unwrap();
    // Flink compares timestamps of two precisions by casting; the first set does not.
    assert!(compare(ms, us).is_err());
    assert!(compare(DataType::Utf8, Int32).is_err());
    assert!(compare(DataType::Date32, Int32).is_err());
}
