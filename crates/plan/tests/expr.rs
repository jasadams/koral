//! The typed scalar expression of a Calc node: what an expression is typed as, and what the
//! plan refuses when it is built (never when it runs).

mod support;

use arrow_schema::DataType;
use koral_plan::{Expr, Function, PlanError};
use support::{fields, people};

fn id() -> Expr {
    Expr::column(&people(), 0).unwrap()
}
fn name() -> Expr {
    Expr::column(&people(), 1).unwrap()
}
fn amount() -> Expr {
    Expr::column(&people(), 2).unwrap()
}

fn refusal(result: Result<Expr, PlanError>) -> String {
    match result.unwrap_err() {
        PlanError::InvalidExpression(message) => message,
        other => panic!("expected an expression refusal, got {other}"),
    }
}

#[test]
fn a_column_is_typed_by_the_schema_it_reads() {
    let (id, name) = (id(), name());
    assert_eq!(
        (id.data_type(), id.is_nullable()),
        (&DataType::Int64, false)
    );
    assert_eq!(
        (name.data_type(), name.is_nullable()),
        (&DataType::Utf8, true)
    );
    assert_eq!(id.as_column(), Some(0));
    assert!(matches!(
        Expr::column(&people(), 3),
        Err(PlanError::ColumnOutOfRange(3))
    ));
}

#[test]
fn literals_have_exact_types() {
    assert_eq!(Expr::int32(7).data_type(), &DataType::Int32);
    assert_eq!(Expr::int64(7).data_type(), &DataType::Int64);
    assert_eq!(Expr::float64(0.5).data_type(), &DataType::Float64);
    assert_eq!(Expr::utf8("x").data_type(), &DataType::Utf8);
    assert_eq!(Expr::boolean(true).data_type(), &DataType::Boolean);
    assert!(!Expr::utf8("x").is_nullable());
    let null = Expr::null(DataType::Int64).unwrap();
    assert_eq!(
        (null.data_type(), null.is_nullable()),
        (&DataType::Int64, true)
    );
    assert!(null.is_null_literal());
    let price = Expr::decimal(12_345, 10, 2).unwrap();
    assert_eq!(price.data_type(), &DataType::Decimal128(10, 2));
    // 10 digits do not fit precision 2.
    assert!(Expr::decimal(1_000, 2, 0).is_err());
    // A NULL has a type a column can have.
    assert!(Expr::null(DataType::Decimal128(99, 50)).is_err());
}

#[test]
fn a_comparison_is_boolean_and_null_when_an_operand_may_be() {
    let not_null = Expr::call(Function::GreaterThan, vec![id(), Expr::int64(1)]).unwrap();
    assert_eq!(
        (not_null.data_type(), not_null.is_nullable()),
        (&DataType::Boolean, false)
    );
    let nullable = Expr::call(Function::Equal, vec![name(), Expr::utf8("a")]).unwrap();
    assert_eq!(
        (nullable.data_type(), nullable.is_nullable()),
        (&DataType::Boolean, true)
    );
}

#[test]
fn integers_of_different_widths_and_floats_compare() {
    // INT and BIGINT, and BIGINT and DOUBLE, compare as Flink promotes them.
    Expr::call(Function::Equal, vec![id(), Expr::int32(1)]).unwrap();
    Expr::call(Function::LessThan, vec![amount(), id()]).unwrap();
}

#[test]
fn a_comparison_of_unrelated_types_is_refused_naming_both() {
    let message = refusal(Expr::call(Function::Equal, vec![id(), name()]));
    assert!(
        message.contains("BIGINT") || message.contains("Int64"),
        "{message}"
    );
    assert!(
        message.contains("Utf8") || message.contains("STRING"),
        "{message}"
    );
    let message = refusal(Expr::call(
        Function::Equal,
        vec![name(), Expr::boolean(true)],
    ));
    assert!(message.contains("compare"), "{message}");
}

#[test]
fn a_function_takes_the_number_of_arguments_it_is_defined_for() {
    assert!(Expr::call(Function::Equal, vec![id()]).is_err());
    assert!(Expr::call(Function::Not, vec![]).is_err());
    assert!(Expr::call(Function::And, vec![Expr::boolean(true)]).is_err());
    assert!(Expr::call(Function::IsNull, vec![id(), id()]).is_err());
}

#[test]
fn three_valued_logic_is_typed_boolean_and_null_when_an_operand_may_be() {
    let unknown = Expr::call(Function::Equal, vec![name(), Expr::utf8("a")]).unwrap();
    let known = Expr::call(Function::GreaterThan, vec![id(), Expr::int64(1)]).unwrap();
    for function in [Function::And, Function::Or] {
        let both_known = Expr::call(function, vec![known.clone(), known.clone()]).unwrap();
        assert!(!both_known.is_nullable());
        let mixed = Expr::call(function, vec![known.clone(), unknown.clone()]).unwrap();
        assert!(mixed.is_nullable());
        assert_eq!(mixed.data_type(), &DataType::Boolean);
    }
    let negated = Expr::call(Function::Not, vec![unknown]).unwrap();
    assert!(negated.is_nullable());
    assert!(Expr::call(Function::Not, vec![known]).is_ok());
    let message = refusal(Expr::call(Function::And, vec![Expr::boolean(true), id()]));
    assert!(message.contains("AND"), "{message}");
}

#[test]
fn is_predicates_are_never_null() {
    for function in [Function::IsNull, Function::IsNotNull] {
        let expr = Expr::call(function, vec![name()]).unwrap();
        assert_eq!(
            (expr.data_type(), expr.is_nullable()),
            (&DataType::Boolean, false)
        );
    }
    let unknown = Expr::call(Function::Equal, vec![name(), Expr::utf8("a")]).unwrap();
    for function in [
        Function::IsTrue,
        Function::IsNotTrue,
        Function::IsFalse,
        Function::IsNotFalse,
    ] {
        let expr = Expr::call(function, vec![unknown.clone()]).unwrap();
        assert_eq!(
            (expr.data_type(), expr.is_nullable()),
            (&DataType::Boolean, false)
        );
        // They take a boolean.
        assert!(Expr::call(function, vec![id()]).is_err());
    }
}

#[test]
fn a_column_reference_is_checked_against_a_schema() {
    let people = people();
    let expr = Expr::call(Function::GreaterThan, vec![id(), Expr::int64(1)]).unwrap();
    expr.check_against(&people).unwrap();
    // The same expression against a schema whose column 0 is another type.
    let other = fields(&[("a", DataType::Utf8, false)]);
    let message = match expr.check_against(&other).unwrap_err() {
        PlanError::InvalidExpression(message) => message,
        other => panic!("{other}"),
    };
    assert!(message.contains("column 0"), "{message}");
    // A column the schema does not have.
    let short = fields(&[]);
    assert!(
        Expr::column(&people, 1)
            .unwrap()
            .check_against(&short)
            .is_err()
    );
}
