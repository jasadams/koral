//! The typed scalar expression of a Calc node.
//!
//! This is the plan's form of the `RexNode` trees that Flink's `CalcCodeGenerator` and
//! `WatermarkGeneratorCodeGenerator` turn into Java. Every node knows its result type and
//! whether it can be NULL, and a node is typed when it is built: a call that Flink's planner
//! would refuse (`SqlValidatorException`: "Cannot apply ... to arguments of type ...") is
//! refused here with [`PlanError::InvalidExpression`], never when a record is evaluated.
//! `koral-table-runtime` evaluates the tree natively over the rows of a change.
//!
//! The result types are Flink's:
//!
//! - integers of different widths widen to the wider; an integer and a `DECIMAL` take the
//!   integer as `DECIMAL(p, 0)` and the decimal result types of `LogicalTypeMerging`
//!   (`findAdditionDecimalType` and its siblings, with `adjustPrecisionScale` at 38 digits);
//!   a `DECIMAL` and a floating-point number give `DOUBLE`; an integer and a `FLOAT` give
//!   `FLOAT`, an integer and a `DOUBLE` give `DOUBLE`, and two floating-point types give the
//!   left one's (Calcite's `leastRestrictive`, as Flink 2.1.0 answers it);
//! - `/` of two integers is an integer of the wider width, and `%` takes exact numerics only and
//!   gives the divisor's type;
//! - a comparison and an `AND`/`OR`/`NOT` are `BOOLEAN`, NULL when an operand may be;
//!   `IS [NOT] NULL` and `IS [NOT] TRUE/FALSE` are `BOOLEAN NOT NULL`;
//! - `||` takes strings only; `LIKE`, `LOWER`, `UPPER` and `TRIM` take strings;
//! - a `TIMESTAMP` plus or minus a day-time interval is that `TIMESTAMP`.
//!
//! How the Java maps: Flink's string literals are `CHAR(n)` and its string functions return
//! `CHAR` or `VARCHAR(n)`; Koral has no length-bounded strings, so every one of them is `STRING`
//! (the table column types of `koral-sql`). Calcite's implicit casts are not ported: an
//! operand pair that needs one is refused, and no `CAST` is in the first expression set.

use crate::error::PlanError;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use koral_table_factory::logical_type::LogicalType;
use koral_types::{BoundSchema, FieldId};
use std::sync::Arc;

/// A constant of an expression. Its type is the one of the [`Expr`] that holds it.
#[derive(Clone, Debug, PartialEq)]
pub enum Literal {
    Null,
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    /// The unscaled value of a `DECIMAL(p, s)`.
    Decimal(i128),
    Utf8(String),
    /// A day-time interval, in milliseconds.
    IntervalMillis(i64),
}

/// A scalar function of the first expression set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Function {
    Equal,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    And,
    Or,
    Not,
    IsNull,
    IsNotNull,
    IsTrue,
    IsNotTrue,
    IsFalse,
    IsNotFalse,
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    Negate,
    Coalesce,
    NullIf,
    /// `CASE WHEN c1 THEN v1 [WHEN c2 THEN v2 ...] [ELSE e] END`: the arguments are the
    /// conditions and values in turn, then the `ELSE` value if there is one. A simple `CASE x WHEN
    /// v` is built with `x = v` conditions, as Calcite rewrites it.
    Case,
    Lower,
    Upper,
    /// `TRIM(BOTH|LEADING|TRAILING chars FROM input)`: the arguments are `chars`, then `input`.
    Trim(TrimMode),
    Concat,
    /// `value LIKE pattern [ESCAPE escape]`.
    Like,
}

/// Which ends `TRIM` removes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrimMode {
    Both,
    Leading,
    Trailing,
}

impl Function {
    /// The name in messages.
    pub fn name(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "<>",
            Self::LessThan => "<",
            Self::LessThanOrEqual => "<=",
            Self::GreaterThan => ">",
            Self::GreaterThanOrEqual => ">=",
            Self::And => "AND",
            Self::Or => "OR",
            Self::Not => "NOT",
            Self::IsNull => "IS NULL",
            Self::IsNotNull => "IS NOT NULL",
            Self::IsTrue => "IS TRUE",
            Self::IsNotTrue => "IS NOT TRUE",
            Self::IsFalse => "IS FALSE",
            Self::IsNotFalse => "IS NOT FALSE",
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
            Self::Modulo => "%",
            Self::Negate => "-",
            Self::Coalesce => "COALESCE",
            Self::NullIf => "NULLIF",
            Self::Case => "CASE",
            Self::Lower => "LOWER",
            Self::Upper => "UPPER",
            Self::Trim(_) => "TRIM",
            Self::Concat => "||",
            Self::Like => "LIKE",
        }
    }
}

/// What an expression node is.
#[derive(Clone, Debug, PartialEq)]
pub enum ExprKind {
    /// The input column at this position.
    Column(usize),
    Literal(Literal),
    Call(Function, Vec<Expr>),
}

/// A typed expression.
#[derive(Clone, Debug, PartialEq)]
pub struct Expr {
    kind: ExprKind,
    data_type: DataType,
    nullable: bool,
}

fn invalid<T>(message: String) -> Result<T, PlanError> {
    Err(PlanError::InvalidExpression(message))
}

/// The SQL name of a column type, as Flink's `LogicalType.asSummaryString` names it.
pub(crate) fn sql_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Duration(_) => "INTERVAL DAY TO SECOND".into(),
        other => LogicalType::from_arrow(other, false)
            .map_or_else(|_| format!("{other}"), |logical| logical.summary_string()),
    }
}

/// A type as Flink prints a `LogicalType`: with `NOT NULL` when it is not nullable.
pub(crate) fn sql_type(data_type: &DataType, nullable: bool) -> String {
    match data_type {
        DataType::Duration(_) => "INTERVAL DAY TO SECOND".into(),
        other => LogicalType::from_arrow(other, nullable)
            .map_or_else(|_| format!("{other}"), |logical| logical.summary_string()),
    }
}

/// The fractional-second digits of a timestamp unit.
pub(crate) fn precision_of(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

/// The numeric classes of Flink's type system.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Numeric {
    /// TINYINT 1, SMALLINT 2, INT 3, BIGINT 4.
    Integer(u8),
    Decimal(u8, i8),
    Float,
    Double,
}

fn numeric(data_type: &DataType) -> Option<Numeric> {
    Some(match data_type {
        DataType::Int8 => Numeric::Integer(1),
        DataType::Int16 => Numeric::Integer(2),
        DataType::Int32 => Numeric::Integer(3),
        DataType::Int64 => Numeric::Integer(4),
        DataType::Decimal128(precision, scale) => Numeric::Decimal(*precision, *scale),
        DataType::Float32 => Numeric::Float,
        DataType::Float64 => Numeric::Double,
        _ => return None,
    })
}

fn integer_type(rank: u8) -> DataType {
    match rank {
        1 => DataType::Int8,
        2 => DataType::Int16,
        3 => DataType::Int32,
        _ => DataType::Int64,
    }
}

/// The `DECIMAL` an exact numeric takes in decimal arithmetic: `DECIMAL(3|5|10|19, 0)` for the
/// integers (`DecimalType`'s precision of `TINYINT`, `SMALLINT`, `INT`, `BIGINT`).
fn as_decimal(numeric: Numeric) -> Option<(i32, i32)> {
    match numeric {
        Numeric::Integer(1) => Some((3, 0)),
        Numeric::Integer(2) => Some((5, 0)),
        Numeric::Integer(3) => Some((10, 0)),
        Numeric::Integer(_) => Some((19, 0)),
        Numeric::Decimal(precision, scale) => Some((i32::from(precision), i32::from(scale))),
        _ => None,
    }
}

const MAX_PRECISION: i32 = 38;
const MINIMUM_ADJUSTED_SCALE: i32 = 6;

/// `LogicalTypeMerging.adjustPrecisionScale`.
fn adjust_precision_scale(precision: i32, scale: i32) -> DataType {
    if precision <= MAX_PRECISION {
        DataType::Decimal128(precision as u8, scale as i8)
    } else {
        let digits = precision - scale;
        let minimum_scale = scale.min(MINIMUM_ADJUSTED_SCALE);
        let adjusted = (MAX_PRECISION - digits).max(minimum_scale);
        DataType::Decimal128(MAX_PRECISION as u8, adjusted as i8)
    }
}

impl Expr {
    // ---- construction -------------------------------------------------------------

    /// The input column at `index` of `schema`.
    pub fn column(schema: &BoundSchema, index: usize) -> Result<Self, PlanError> {
        let field = schema
            .arrow()
            .fields()
            .get(index)
            .ok_or(PlanError::ColumnOutOfRange(index))?;
        Ok(Self {
            kind: ExprKind::Column(index),
            data_type: field.data_type().clone(),
            nullable: field.is_nullable(),
        })
    }

    fn constant(literal: Literal, data_type: DataType) -> Self {
        Self {
            kind: ExprKind::Literal(literal),
            data_type,
            nullable: false,
        }
    }

    /// `NULL` of a type (Flink types a NULL by the context it is cast or compared in). The type
    /// must be one a column can have.
    pub fn null(data_type: DataType) -> Result<Self, PlanError> {
        let schema = Schema::new(vec![Field::new("null", data_type.clone(), true)]);
        BoundSchema::new(Arc::new(schema), vec![FieldId(1)])?;
        Ok(Self {
            kind: ExprKind::Literal(Literal::Null),
            data_type,
            nullable: true,
        })
    }

    pub fn boolean(value: bool) -> Self {
        Self::constant(Literal::Boolean(value), DataType::Boolean)
    }
    pub fn int8(value: i8) -> Self {
        Self::constant(Literal::Int8(value), DataType::Int8)
    }
    pub fn int16(value: i16) -> Self {
        Self::constant(Literal::Int16(value), DataType::Int16)
    }
    pub fn int32(value: i32) -> Self {
        Self::constant(Literal::Int32(value), DataType::Int32)
    }
    pub fn int64(value: i64) -> Self {
        Self::constant(Literal::Int64(value), DataType::Int64)
    }
    pub fn float32(value: f32) -> Self {
        Self::constant(Literal::Float32(value), DataType::Float32)
    }
    pub fn float64(value: f64) -> Self {
        Self::constant(Literal::Float64(value), DataType::Float64)
    }
    pub fn utf8(value: impl Into<String>) -> Self {
        Self::constant(Literal::Utf8(value.into()), DataType::Utf8)
    }

    /// A day-time interval in milliseconds (`INTERVAL '5' SECOND` is 5000).
    pub fn interval_millis(value: i64) -> Self {
        Self::constant(
            Literal::IntervalMillis(value),
            DataType::Duration(TimeUnit::Millisecond),
        )
    }

    /// A `DECIMAL(precision, scale)` of the given unscaled value; it must fit the precision.
    pub fn decimal(unscaled: i128, precision: u8, scale: i8) -> Result<Self, PlanError> {
        if precision == 0
            || i32::from(precision) > MAX_PRECISION
            || scale < 0
            || scale > precision as i8
        {
            return invalid(format!("DECIMAL({precision}, {scale}) is not a valid type"));
        }
        let limit = 10i128.pow(u32::from(precision));
        if unscaled <= -limit || unscaled >= limit {
            return invalid(format!(
                "the value {unscaled} does not fit DECIMAL({precision}, {scale})"
            ));
        }
        Ok(Self::constant(
            Literal::Decimal(unscaled),
            DataType::Decimal128(precision, scale),
        ))
    }

    /// A call, typed as Flink types it. A call Flink's planner refuses is refused.
    pub fn call(function: Function, args: Vec<Expr>) -> Result<Self, PlanError> {
        let (data_type, nullable) = derive(function, &args)?;
        Ok(Self {
            kind: ExprKind::Call(function, args),
            data_type,
            nullable,
        })
    }

    // ---- reading --------------------------------------------------------------------

    pub fn kind(&self) -> &ExprKind {
        &self.kind
    }

    pub fn data_type(&self) -> &DataType {
        &self.data_type
    }

    /// Whether the value can be NULL.
    pub fn is_nullable(&self) -> bool {
        self.nullable
    }

    /// The input column this is, if it is a plain column reference.
    pub fn as_column(&self) -> Option<usize> {
        match self.kind {
            ExprKind::Column(index) => Some(index),
            _ => None,
        }
    }

    pub fn is_null_literal(&self) -> bool {
        matches!(self.kind, ExprKind::Literal(Literal::Null))
    }

    /// Checks that every column this reads exists in `schema` with the type and nullability it
    /// was built with, so an expression cannot be bound to a schema it was not typed against.
    pub fn check_against(&self, schema: &BoundSchema) -> Result<(), PlanError> {
        match &self.kind {
            ExprKind::Column(index) => {
                let field = schema.arrow().fields().get(*index);
                match field {
                    Some(field)
                        if field.data_type() == &self.data_type
                            && field.is_nullable() == self.nullable =>
                    {
                        Ok(())
                    }
                    Some(field) => invalid(format!(
                        "column {index} is {} here but the expression was built for {}",
                        sql_name(field.data_type()),
                        sql_name(&self.data_type)
                    )),
                    None => invalid(format!("column {index} is not in the input schema")),
                }
            }
            ExprKind::Literal(_) => Ok(()),
            ExprKind::Call(_, args) => args.iter().try_for_each(|arg| arg.check_against(schema)),
        }
    }
}

// ---- typing ---------------------------------------------------------------------------

fn expect_arity(function: Function, args: &[Expr], arity: usize) -> Result<(), PlanError> {
    if args.len() == arity {
        Ok(())
    } else {
        invalid(format!(
            "{} takes {arity} argument{}, not {}",
            function.name(),
            if arity == 1 { "" } else { "s" },
            args.len()
        ))
    }
}

fn names(args: &[Expr]) -> String {
    args.iter()
        .map(|arg| sql_name(arg.data_type()))
        .collect::<Vec<_>>()
        .join(" and ")
}

fn any_nullable(args: &[Expr]) -> bool {
    args.iter().any(Expr::is_nullable)
}

fn derive(function: Function, args: &[Expr]) -> Result<(DataType, bool), PlanError> {
    use Function::*;
    match function {
        Equal | NotEqual | LessThan | LessThanOrEqual | GreaterThan | GreaterThanOrEqual => {
            expect_arity(function, args, 2)?;
            if !comparable(args[0].data_type(), args[1].data_type()) {
                return invalid(format!(
                    "cannot compare {} with '{}': an implicit cast is not in the first expression set",
                    names(args),
                    function.name()
                ));
            }
            Ok((DataType::Boolean, any_nullable(args)))
        }
        And | Or => {
            if args.len() < 2 {
                return invalid(format!("{} takes at least 2 arguments", function.name()));
            }
            for arg in args {
                if arg.data_type() != &DataType::Boolean {
                    return invalid(format!(
                        "cannot apply {} to an argument of type {}: it takes BOOLEAN",
                        function.name(),
                        sql_name(arg.data_type())
                    ));
                }
            }
            Ok((DataType::Boolean, any_nullable(args)))
        }
        Not => {
            expect_arity(function, args, 1)?;
            if args[0].data_type() != &DataType::Boolean {
                return invalid(format!(
                    "cannot apply NOT to an argument of type {}: it takes BOOLEAN",
                    sql_name(args[0].data_type())
                ));
            }
            Ok((DataType::Boolean, args[0].is_nullable()))
        }
        IsNull | IsNotNull => {
            expect_arity(function, args, 1)?;
            Ok((DataType::Boolean, false))
        }
        IsTrue | IsNotTrue | IsFalse | IsNotFalse => {
            expect_arity(function, args, 1)?;
            if args[0].data_type() != &DataType::Boolean {
                return invalid(format!(
                    "cannot apply {} to an argument of type {}: it takes BOOLEAN",
                    function.name(),
                    sql_name(args[0].data_type())
                ));
            }
            Ok((DataType::Boolean, false))
        }
        Add | Subtract | Multiply | Divide | Modulo => {
            expect_arity(function, args, 2)?;
            let data_type = arithmetic_type(function, args)?;
            Ok((data_type, any_nullable(args)))
        }
        Negate => {
            expect_arity(function, args, 1)?;
            match numeric(args[0].data_type()) {
                Some(_) => Ok((args[0].data_type().clone(), args[0].is_nullable())),
                None => invalid(format!(
                    "cannot apply unary '-' to an argument of type {}: it takes a number",
                    sql_name(args[0].data_type())
                )),
            }
        }
        Coalesce => {
            if args.len() < 2 {
                return invalid("COALESCE takes at least 2 arguments".into());
            }
            let data_type = common_type(Merge::Coalesce, "COALESCE", args.iter())?;
            Ok((data_type, args.iter().all(Expr::is_nullable)))
        }
        NullIf => {
            expect_arity(function, args, 2)?;
            if !comparable(args[0].data_type(), args[1].data_type()) {
                return invalid(format!(
                    "cannot compare {} in NULLIF: an implicit cast is not in the first expression set",
                    names(args)
                ));
            }
            Ok((args[0].data_type().clone(), true))
        }
        Case => {
            if args.len() < 2 {
                return invalid("CASE takes at least one WHEN ... THEN".into());
            }
            let has_else = args.len() % 2 == 1;
            let pairs = args.len() / 2;
            let mut values = Vec::with_capacity(pairs + 1);
            for pair in 0..pairs {
                let condition = &args[2 * pair];
                if condition.data_type() != &DataType::Boolean {
                    return invalid(format!(
                        "a CASE WHEN condition must be BOOLEAN, not {}",
                        sql_name(condition.data_type())
                    ));
                }
                values.push(&args[2 * pair + 1]);
            }
            if has_else {
                values.push(&args[args.len() - 1]);
            }
            let data_type = common_type(Merge::Case, "CASE", values.iter().copied())?;
            let nullable = !has_else || values.iter().any(|value| value.is_nullable());
            Ok((data_type, nullable))
        }
        Lower | Upper => {
            expect_arity(function, args, 1)?;
            require_string(function, &args[0])?;
            Ok((DataType::Utf8, args[0].is_nullable()))
        }
        Trim(_) => {
            expect_arity(function, args, 2)?;
            require_string(function, &args[0])?;
            require_string(function, &args[1])?;
            Ok((DataType::Utf8, any_nullable(args)))
        }
        Concat => {
            expect_arity(function, args, 2)?;
            // `||` takes two strings. Flink's validator also accepts two byte strings, and its code
            // generator then fails with a `CodeGenException`, so a job that concatenates BYTES
            // never runs there: it is refused here.
            require_string(function, &args[0])?;
            require_string(function, &args[1])?;
            Ok((DataType::Utf8, any_nullable(args)))
        }
        Like => {
            if args.len() != 2 && args.len() != 3 {
                return invalid("LIKE takes a value, a pattern and an optional escape".into());
            }
            for arg in args {
                require_string(function, arg)?;
            }
            Ok((DataType::Boolean, any_nullable(args)))
        }
    }
}

fn require_string(function: Function, arg: &Expr) -> Result<(), PlanError> {
    match arg.data_type() {
        DataType::Utf8 => Ok(()),
        other => invalid(format!(
            "cannot apply {} to an argument of type {}: it takes STRING",
            function.name(),
            sql_name(other)
        )),
    }
}

/// Which operand pairs a comparison accepts: any two numbers, two strings, two byte strings, two
/// booleans, two dates, two timestamps of one precision.
fn comparable(left: &DataType, right: &DataType) -> bool {
    if numeric(left).is_some() && numeric(right).is_some() {
        return true;
    }
    matches!(
        (left, right),
        (DataType::Utf8, DataType::Utf8)
            | (DataType::Boolean, DataType::Boolean)
            | (DataType::Date32, DataType::Date32)
            | (DataType::Binary, DataType::Binary)
    ) || matches!((left, right), (DataType::Timestamp(a, None), DataType::Timestamp(b, None)) if a == b)
}

/// Which function merges the types: Flink 2.1.0's `COALESCE` and `CASE` answer differently for a
/// floating-point number next to another type (Calcite's `leastRestrictive` over the arguments,
/// left to right, with each function's own operand order).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Merge {
    Coalesce,
    Case,
}

/// The type of `COALESCE` and of the branches of `CASE`: equal types; integers of different
/// widths; a decimal with an integer or another decimal (the larger integer part and the larger
/// scale, at most 38 digits); a floating-point number with another number; timestamps of two
/// precisions (the higher). Other merges (a `DATE` with a `TIMESTAMP`, an interval with a number,
/// a number with a string) are refused: Flink's answers for them are `leastRestrictive` quirks
/// (`COALESCE(INT, INTERVAL)` is `INT`), and the first expression set has no casts.
fn common_type<'a>(
    merge: Merge,
    what: &str,
    values: impl Iterator<Item = &'a Expr>,
) -> Result<DataType, PlanError> {
    let mut values = values;
    let mut result = values
        .next()
        .expect("at least one value")
        .data_type()
        .clone();
    for value in values {
        let other = value.data_type();
        match merge_two(merge, &result, other) {
            Some(merged) => result = merged,
            None => {
                return invalid(format!(
                    "{what} cannot take {} and {} together: that type merge is not in the first \
                     expression set",
                    sql_name(&result),
                    sql_name(other)
                ));
            }
        }
    }
    Ok(result)
}

fn merge_two(merge: Merge, left: &DataType, right: &DataType) -> Option<DataType> {
    if left == right {
        return Some(left.clone());
    }
    if let (DataType::Timestamp(a, None), DataType::Timestamp(b, None)) = (left, right) {
        return Some(DataType::Timestamp(
            if precision_of(*a) >= precision_of(*b) {
                *a
            } else {
                *b
            },
            None,
        ));
    }
    use Numeric::*;
    let (a, b) = (numeric(left)?, numeric(right)?);
    Some(match (a, b) {
        (Integer(x), Integer(y)) => integer_type(x.max(y)),
        (Float | Double, Float | Double) => match (merge, a, b) {
            (Merge::Coalesce, _, _) => DataType::Float64,
            (Merge::Case, Float, Double) => DataType::Float32,
            (Merge::Case, _, _) => a_type(a),
        },
        (Integer(_), Float) | (Float, Integer(_)) => DataType::Float32,
        (Integer(_), Double) | (Double, Integer(_)) => DataType::Float64,
        (Decimal(..), Double) | (Double, Decimal(..)) => DataType::Float64,
        // A decimal next to a FLOAT: `CASE` gives DOUBLE either way, and `COALESCE` gives FLOAT
        // when the FLOAT is the later argument and DOUBLE when it is the earlier.
        (Decimal(..), Float) => match merge {
            Merge::Coalesce => DataType::Float32,
            Merge::Case => DataType::Float64,
        },
        (Float, Decimal(..)) => DataType::Float64,
        (x, y) => {
            let (p1, s1) = as_decimal(x).expect("exact");
            let (p2, s2) = as_decimal(y).expect("exact");
            // The larger integer part and the larger scale; over 38 digits the scale gives way,
            // down to zero, so that no integer digit is lost.
            let digits = (p1 - s1).max(p2 - s2);
            let scale = s1.max(s2).min((MAX_PRECISION - digits).max(0));
            DataType::Decimal128((digits + scale).min(MAX_PRECISION) as u8, scale as i8)
        }
    })
}

fn a_type(numeric: Numeric) -> DataType {
    match numeric {
        Numeric::Float => DataType::Float32,
        _ => DataType::Float64,
    }
}

/// Flink adds the interval's milliseconds to the timestamp, so a `TIMESTAMP(0)` plus `INTERVAL '1.5'
/// SECOND` carries half a second although its type has none. A `TIMESTAMP(0)` cannot hold it, so
/// anything but a whole-seconds interval literal is refused (not in the first expression set).
fn check_whole_seconds(timestamp: &DataType, interval: &Expr) -> Result<(), PlanError> {
    if !matches!(timestamp, DataType::Timestamp(TimeUnit::Second, None)) {
        return Ok(());
    }
    // Only an interval literal is known to be whole seconds: another interval expression (a
    // column, a CASE or COALESCE of literals) could carry milliseconds.
    match interval.kind() {
        ExprKind::Literal(Literal::IntervalMillis(ms)) if ms % 1_000 == 0 => Ok(()),
        _ => invalid(
            "an interval that is not a whole number of seconds literal added to a TIMESTAMP(0): the \
             result could carry milliseconds that its type cannot hold, which is not in the first \
             expression set"
                .into(),
        ),
    }
}

fn arithmetic_type(function: Function, args: &[Expr]) -> Result<DataType, PlanError> {
    let (left, right) = (args[0].data_type(), args[1].data_type());
    // A timestamp plus or minus a day-time interval keeps the timestamp's precision.
    if matches!(function, Function::Add | Function::Subtract) {
        match (left, right) {
            (DataType::Timestamp(_, None), DataType::Duration(TimeUnit::Millisecond)) => {
                check_whole_seconds(left, &args[1])?;
                return Ok(left.clone());
            }
            (DataType::Duration(TimeUnit::Millisecond), DataType::Timestamp(_, None))
                if function == Function::Add =>
            {
                check_whole_seconds(right, &args[0])?;
                return Ok(right.clone());
            }
            _ => {}
        }
    }
    let refuse = || {
        invalid(format!(
            "cannot apply '{}' to arguments of type {}",
            function.name(),
            names(args)
        ))
    };
    let (Some(a), Some(b)) = (numeric(left), numeric(right)) else {
        return refuse();
    };
    let exact = |n: Numeric| matches!(n, Numeric::Integer(_) | Numeric::Decimal(..));
    if function == Function::Modulo && !(exact(a) && exact(b)) {
        return refuse();
    }
    use Numeric::*;
    Ok(match (a, b) {
        // Calcite's `NULLABLE_MOD`: the remainder is smaller than the divisor, so it has the
        // divisor's type (`INT % TINYINT` is TINYINT).
        (Integer(_), Integer(y)) if function == Function::Modulo => integer_type(y),
        (Integer(x), Integer(y)) => integer_type(x.max(y)),
        // Two floating-point types give the left one's: Flink 2.1.0 answers `FLOAT + DOUBLE`
        // with FLOAT and `DOUBLE + FLOAT` with DOUBLE.
        (Float | Double, Float | Double) => {
            if a == Float {
                DataType::Float32
            } else {
                DataType::Float64
            }
        }
        // An integer with a floating-point number is that floating-point type.
        (Integer(_), Float) | (Float, Integer(_)) => DataType::Float32,
        (Integer(_), Double) | (Double, Integer(_)) => DataType::Float64,
        // A decimal with a floating-point number is DOUBLE.
        (Decimal(..), Float | Double) | (Float | Double, Decimal(..)) => DataType::Float64,
        (x, y) => {
            let (p1, s1) = as_decimal(x).expect("exact");
            let (p2, s2) = as_decimal(y).expect("exact");
            match function {
                Function::Add | Function::Subtract => {
                    let scale = s1.max(s2);
                    adjust_precision_scale((p1 - s1).max(p2 - s2) + scale + 1, scale)
                }
                Function::Multiply => adjust_precision_scale(p1 + p2 + 1, s1 + s2),
                Function::Divide => {
                    let scale = MINIMUM_ADJUSTED_SCALE.max(s1 + p2 + 1);
                    adjust_precision_scale(p1 - s1 + s2 + scale, scale)
                }
                _ => {
                    // Flink's `deriveDecimalModType`: two scale-0 operands give the right type.
                    if s1 == 0 && s2 == 0 {
                        right.clone()
                    } else {
                        let scale = s1.max(s2);
                        adjust_precision_scale((p1 - s1).min(p2 - s2) + scale, scale)
                    }
                }
            }
        }
    })
}
