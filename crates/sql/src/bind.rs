//! Binding of a SQL scalar expression to the plan's typed [`Expr`]: name resolution against the
//! table that is read, literal typing, and the mapping of each operator and function of the first
//! expression set. Everything else is refused here, by the name of the construct, so that nothing
//! the plan cannot type or the runtime cannot evaluate is ever planned.
//!
//! Flink's counterpart is Calcite's `SqlValidator` and `SqlToRelConverter` (name resolution and
//! type derivation) followed by `RexBuilder` (the `RexNode` that `CalcCodeGenerator` generates
//! from); here the plan's [`Expr::call`] derives the types and refuses what Flink's validator
//! refuses.
//!
//! Literals are typed as Flink types them (`SqlLiteral`): an integer that fits `INT` is `INT`, one
//! that fits `BIGINT` is `BIGINT` (a negative literal is folded, so `-2147483648` is an `INT`),
//! a larger one is out of range; a number with a fraction is `DECIMAL(p, s)` with `p` its digits
//! and `s` the digits after the point; a number with an exponent is `DOUBLE`; a string is a
//! `STRING` (Flink's `CHAR(n)`). A bare `NULL` has no type of its own, and Flink's validator takes
//! one only where a neighbour gives it: next to the other operand of a comparison, in `IS [NOT]
//! NULL`, among the other arguments of `COALESCE`, as the second argument of `NULLIF`, in the
//! branches and conditions of `CASE`. Anywhere else (`NOT NULL`, `NULL AND x`, `NULL + 1`,
//! `'a' || NULL`, `LOWER(NULL)`, `COALESCE(NULL, NULL)`, a select item) it is refused as Flink's
//! `SqlValidatorException: Illegal use of 'NULL'`.

use crate::error::SqlError;
use crate::script::name;
use arrow_schema::DataType;
use koral_plan::{Expr, Function, TrimMode};
use koral_types::BoundSchema;
use sqlparser::ast::{
    self, BinaryOperator, CaseWhen, DateTimeField, FunctionArg, FunctionArgExpr, FunctionArguments,
    TrimWhereField, UnaryOperator, Value, ValueWithSpan,
};

/// The table an expression reads: its schema and the name its columns are qualified by.
pub(crate) struct Scope<'a> {
    pub schema: &'a BoundSchema,
    pub qualifier: &'a str,
}

fn unsupported<T>(what: impl Into<String>) -> Result<T, SqlError> {
    Err(SqlError::Unsupported(what.into()))
}

/// A bound operand: typed, or a `NULL` that has not been given a type yet.
enum Bound {
    Typed(Expr),
    Null,
}

impl Bound {
    fn typed(self, context: &str) -> Result<Expr, SqlError> {
        match self {
            Bound::Typed(expr) => Ok(expr),
            Bound::Null => unsupported(format!(
                "a NULL in {context}: Flink refuses it as \"Illegal use of 'NULL'\""
            )),
        }
    }

    /// The operand as an expression of `data_type`, if it is a `NULL`.
    fn resolve(self, data_type: &DataType) -> Result<Expr, SqlError> {
        match self {
            Bound::Typed(expr) => Ok(expr),
            Bound::Null => Ok(Expr::null(data_type.clone())?),
        }
    }
}

/// Binds a whole select item or `WHERE`: a typed expression, never an untyped `NULL`.
pub(crate) fn bind(ast: &ast::Expr, scope: &Scope<'_>) -> Result<Expr, SqlError> {
    bind_operand(ast, scope)?.typed("an expression")
}

fn bind_operand(ast: &ast::Expr, scope: &Scope<'_>) -> Result<Bound, SqlError> {
    use ast::Expr as E;
    Ok(Bound::Typed(match ast {
        E::Identifier(ident) => column(scope, None, &name(ident)?)?,
        E::CompoundIdentifier(parts) => match parts.as_slice() {
            [qualifier, column_name] => {
                column(scope, Some(&name(qualifier)?), &name(column_name)?)?
            }
            _ => return unsupported("a qualified column name with more than two parts"),
        },
        E::Value(value) => return literal(value, false),
        E::Nested(inner) => return bind_operand(inner, scope),
        E::UnaryOp { op, expr } => match op {
            UnaryOperator::Not => {
                let operand = bind_operand(expr, scope)?.typed("NOT")?;
                Expr::call(Function::Not, vec![operand])?
            }
            UnaryOperator::Minus => match expr.as_ref() {
                // Calcite folds a minus sign into the literal that follows it.
                E::Value(value) => return literal(value, true),
                other => {
                    let operand = bind_operand(other, scope)?.typed("unary minus")?;
                    Expr::call(Function::Negate, vec![operand])?
                }
            },
            UnaryOperator::Plus => return unsupported("unary plus"),
            other => return unsupported(format!("the operator {other}")),
        },
        E::BinaryOp { left, op, right } => binary(scope, left, op, right)?,
        // `NULL IS [NOT] NULL` is accepted: the NULL needs no type to be tested.
        E::IsNull(inner) => null_test(scope, Function::IsNull, inner)?,
        E::IsNotNull(inner) => null_test(scope, Function::IsNotNull, inner)?,
        E::IsTrue(inner) => predicate(scope, Function::IsTrue, inner)?,
        E::IsNotTrue(inner) => predicate(scope, Function::IsNotTrue, inner)?,
        E::IsFalse(inner) => predicate(scope, Function::IsFalse, inner)?,
        E::IsNotFalse(inner) => predicate(scope, Function::IsNotFalse, inner)?,
        E::IsUnknown(_) | E::IsNotUnknown(_) => return unsupported("IS [NOT] UNKNOWN"),
        E::IsDistinctFrom(..) | E::IsNotDistinctFrom(..) => {
            return unsupported("IS [NOT] DISTINCT FROM");
        }
        E::Case {
            operand,
            conditions,
            else_result,
            ..
        } => case(
            scope,
            operand.as_deref(),
            conditions,
            else_result.as_deref(),
        )?,
        E::Function(function) => call(scope, function)?,
        E::Trim {
            trim_where,
            trim_what,
            expr,
            trim_characters,
        } => {
            if trim_characters.is_some() {
                return unsupported("TRIM with a list of characters");
            }
            let mode = match trim_where {
                None | Some(TrimWhereField::Both) => TrimMode::Both,
                Some(TrimWhereField::Leading) => TrimMode::Leading,
                Some(TrimWhereField::Trailing) => TrimMode::Trailing,
            };
            let chars = match trim_what {
                Some(what) => bind_operand(what, scope)?.typed("TRIM")?,
                None => Expr::utf8(" "),
            };
            let input = bind_operand(expr, scope)?.typed("TRIM")?;
            Expr::call(Function::Trim(mode), vec![chars, input])?
        }
        E::Like {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => {
            if *any {
                return unsupported("LIKE ANY");
            }
            let mut args = vec![
                bind_operand(expr, scope)?.typed("LIKE")?,
                bind_operand(pattern, scope)?.typed("LIKE")?,
            ];
            if let Some(escape) = escape_char {
                match &escape.value {
                    Value::SingleQuotedString(text) => args.push(Expr::utf8(text.clone())),
                    _ => return unsupported("an ESCAPE that is not a string literal"),
                }
            }
            let like = Expr::call(Function::Like, args)?;
            if *negated {
                Expr::call(Function::Not, vec![like])?
            } else {
                like
            }
        }
        E::Interval(interval) => interval_literal(interval)?,
        other => return unsupported(format!("the expression {}", kind(other))),
    }))
}

/// The name of an expression kind, for a message; never its text, which can hold a value.
fn kind(expr: &ast::Expr) -> &'static str {
    use ast::Expr as E;
    match expr {
        E::Between { .. } => "BETWEEN",
        E::InList { .. } | E::InSubquery { .. } | E::InUnnest { .. } => "IN",
        E::Cast { .. } => "CAST",
        E::Subquery(_) | E::Exists { .. } => "a subquery",
        E::Wildcard(_) | E::QualifiedWildcard(..) => "a wildcard",
        E::ILike { .. } => "ILIKE",
        E::SimilarTo { .. } => "SIMILAR TO",
        E::RLike { .. } => "RLIKE",
        E::Extract { .. } => "EXTRACT",
        E::Substring { .. } => "SUBSTRING",
        E::Position { .. } => "POSITION",
        E::Array(_) => "an array",
        E::Tuple(_) => "a row value",
        E::TypedString { .. } => "a typed literal",
        E::Collate { .. } => "COLLATE",
        E::AtTimeZone { .. } => "AT TIME ZONE",
        _ => "this construct",
    }
}

fn column(scope: &Scope<'_>, qualifier: Option<&str>, column_name: &str) -> Result<Expr, SqlError> {
    if let Some(used) = qualifier
        && used != scope.qualifier
    {
        return Err(SqlError::UnknownQualifier {
            qualifier: used.to_owned(),
        });
    }
    let index = scope
        .schema
        .arrow()
        .fields()
        .iter()
        .position(|field| field.name() == column_name)
        .ok_or_else(|| SqlError::UnknownColumn {
            column: column_name.to_owned(),
        })?;
    Ok(Expr::column(scope.schema, index)?)
}

/// `x IS [NOT] NULL`: an untyped `NULL` is tested as a `BOOLEAN` one.
fn null_test(scope: &Scope<'_>, function: Function, inner: &ast::Expr) -> Result<Expr, SqlError> {
    let operand = bind_operand(inner, scope)?.resolve(&DataType::Boolean)?;
    Ok(Expr::call(function, vec![operand])?)
}

fn predicate(scope: &Scope<'_>, function: Function, inner: &ast::Expr) -> Result<Expr, SqlError> {
    let operand = bind_operand(inner, scope)?.typed(function.name())?;
    Ok(Expr::call(function, vec![operand])?)
}

fn binary(
    scope: &Scope<'_>,
    left: &ast::Expr,
    op: &BinaryOperator,
    right: &ast::Expr,
) -> Result<Expr, SqlError> {
    let function = match op {
        BinaryOperator::Eq => Function::Equal,
        BinaryOperator::NotEq => Function::NotEqual,
        BinaryOperator::Lt => Function::LessThan,
        BinaryOperator::LtEq => Function::LessThanOrEqual,
        BinaryOperator::Gt => Function::GreaterThan,
        BinaryOperator::GtEq => Function::GreaterThanOrEqual,
        BinaryOperator::And => Function::And,
        BinaryOperator::Or => Function::Or,
        BinaryOperator::Plus => Function::Add,
        BinaryOperator::Minus => Function::Subtract,
        BinaryOperator::Multiply => Function::Multiply,
        BinaryOperator::Divide => Function::Divide,
        BinaryOperator::Modulo => Function::Modulo,
        BinaryOperator::StringConcat => Function::Concat,
        other => return unsupported(format!("the operator {other}")),
    };
    let (left, right) = (bind_operand(left, scope)?, bind_operand(right, scope)?);
    let comparison = matches!(
        function,
        Function::Equal
            | Function::NotEqual
            | Function::LessThan
            | Function::LessThanOrEqual
            | Function::GreaterThan
            | Function::GreaterThanOrEqual
    );
    let (left, right) = match (left, right) {
        (Bound::Typed(l), Bound::Typed(r)) => (l, r),
        // Flink takes the type of a comparison's other operand for the NULL, and refuses a NULL
        // in an arithmetic, string or boolean operator.
        (Bound::Typed(l), Bound::Null) if comparison => {
            let null = Expr::null(l.data_type().clone())?;
            (l, null)
        }
        (Bound::Null, Bound::Typed(r)) if comparison => {
            let null = Expr::null(r.data_type().clone())?;
            (null, r)
        }
        // `NULL = NULL` is a BOOLEAN NULL.
        (Bound::Null, Bound::Null) if comparison => (
            Expr::null(DataType::Boolean)?,
            Expr::null(DataType::Boolean)?,
        ),
        _ => {
            return unsupported(format!(
                "a NULL as an operand of {}: Flink refuses it as \"Illegal use of 'NULL'\"",
                function.name()
            ));
        }
    };
    Ok(Expr::call(function, vec![left, right])?)
}

fn case(
    scope: &Scope<'_>,
    operand: Option<&ast::Expr>,
    conditions: &[CaseWhen],
    else_result: Option<&ast::Expr>,
) -> Result<Expr, SqlError> {
    let subject = operand
        .map(|operand| bind_operand(operand, scope)?.typed("CASE"))
        .transpose()?;
    let mut whens = Vec::with_capacity(conditions.len());
    let mut results = Vec::with_capacity(conditions.len() + 1);
    for when in conditions {
        let condition = match &subject {
            // A simple CASE compares its subject with each WHEN value, as Calcite rewrites it.
            Some(subject) => {
                let value = bind_operand(&when.condition, scope)?.resolve(subject.data_type())?;
                Expr::call(Function::Equal, vec![subject.clone(), value])?
            }
            None => bind_operand(&when.condition, scope)?.resolve(&DataType::Boolean)?,
        };
        whens.push(condition);
        results.push(bind_operand(&when.result, scope)?);
    }
    if let Some(else_result) = else_result {
        results.push(bind_operand(else_result, scope)?);
    }
    let results = type_nulls(results, "CASE")?;
    let mut args = Vec::with_capacity(whens.len() * 2 + 1);
    let mut results = results.into_iter();
    for condition in whens {
        args.push(condition);
        args.push(results.next().expect("a result per condition"));
    }
    args.extend(results);
    Ok(Expr::call(Function::Case, args)?)
}

/// Gives the `NULL`s among `operands` the type of the first typed operand.
fn type_nulls(operands: Vec<Bound>, context: &str) -> Result<Vec<Expr>, SqlError> {
    let anchor = operands.iter().find_map(|operand| match operand {
        Bound::Typed(expr) => Some(expr.data_type().clone()),
        Bound::Null => None,
    });
    let Some(anchor) = anchor else {
        return unsupported(format!(
            "{context} with only NULLs: Flink refuses it as \"Illegal use of 'NULL'\""
        ));
    };
    operands
        .into_iter()
        .map(|operand| operand.resolve(&anchor))
        .collect()
}

fn call(scope: &Scope<'_>, function: &ast::Function) -> Result<Expr, SqlError> {
    let [ast::ObjectNamePart::Identifier(ident)] = function.name.0.as_slice() else {
        return unsupported("a qualified function name");
    };
    let upper = ident.value.to_ascii_uppercase();
    let FunctionArguments::List(list) = &function.args else {
        return unsupported(format!("the function {upper} without an argument list"));
    };
    if function.filter.is_some()
        || function.over.is_some()
        || function.null_treatment.is_some()
        || !function.within_group.is_empty()
        || list.duplicate_treatment.is_some()
        || !list.clauses.is_empty()
        || !matches!(function.parameters, FunctionArguments::None)
    {
        return unsupported(format!("a clause on the function {upper}"));
    }
    let mut args = Vec::with_capacity(list.args.len());
    for arg in &list.args {
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
            return unsupported(format!("an argument of {upper} that is not an expression"));
        };
        args.push(bind_operand(expr, scope)?);
    }
    match upper.as_str() {
        "COALESCE" => Ok(Expr::call(
            Function::Coalesce,
            type_nulls(args, "COALESCE")?,
        )?),
        "NULLIF" => {
            let [a, b] = <[Bound; 2]>::try_from(args)
                .map_err(|_| SqlError::Unsupported("NULLIF takes two arguments".into()))?;
            let (a, b) = match (a, b) {
                (Bound::Typed(a), b) => {
                    let b = b.resolve(a.data_type())?;
                    (a, b)
                }
                (Bound::Null, _) => return unsupported("NULLIF of a NULL"),
            };
            Ok(Expr::call(Function::NullIf, vec![a, b])?)
        }
        "LOWER" | "UPPER" => {
            let function = if upper == "LOWER" {
                Function::Lower
            } else {
                Function::Upper
            };
            let [arg] = <[Bound; 1]>::try_from(args)
                .map_err(|_| SqlError::Unsupported(format!("{upper} takes one argument")))?;
            Ok(Expr::call(function, vec![arg.typed(&upper)?])?)
        }
        other => unsupported(format!(
            "the function {other}: only COALESCE, NULLIF, LOWER, UPPER and TRIM are planned"
        )),
    }
}

// ---- literals ----------------------------------------------------------------------------

fn literal(value: &ValueWithSpan, negative: bool) -> Result<Bound, SqlError> {
    Ok(Bound::Typed(match &value.value {
        Value::Number(text, _) => number(text, negative)?,
        Value::Boolean(v) if !negative => Expr::boolean(*v),
        Value::SingleQuotedString(text) if !negative => Expr::utf8(text.clone()),
        Value::Null if !negative => return Ok(Bound::Null),
        Value::Boolean(_) | Value::SingleQuotedString(_) | Value::Null => {
            return unsupported("unary minus of a non-numeric literal");
        }
        _ => return unsupported("a literal other than a number, a string, a boolean or NULL"),
    }))
}

/// Types a numeric literal as Flink's `SqlLiteral` does.
fn number(text: &str, negative: bool) -> Result<Expr, SqlError> {
    let out_of_range = || unsupported("a numeric literal is out of range");
    let sign = |value: i128| if negative { -value } else { value };
    if text.contains(['e', 'E']) {
        let value: f64 = text
            .parse()
            .map_err(|_| SqlError::Unsupported("a numeric literal is not a number".into()))?;
        return Ok(Expr::float64(if negative { -value } else { value }));
    }
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    if fraction.is_empty() {
        // An integer (`1.` is an INT too); above BIGINT Flink refuses it.
        let Ok(value) = whole.parse::<i128>() else {
            return out_of_range();
        };
        let value = sign(value);
        return match i32::try_from(value) {
            Ok(v) => Ok(Expr::int32(v)),
            Err(_) => match i64::try_from(value) {
                Ok(v) => Ok(Expr::int64(v)),
                Err(_) => out_of_range(),
            },
        };
    }
    // A decimal: its precision is the digits of the text (a leading `0` counts, `.5` has one
    // digit), at most 38, and its scale the digits after the point, at most 38. Flink's
    // `SqlLiteral` keeps the unscaled value in a `long`, so a literal whose unscaled value does not
    // fit one is out of range (`1234567890123456789.1` is, `123456789012345678.1` is not).
    let digits = format!("{whole}{fraction}");
    if fraction.len() > 38 {
        return out_of_range();
    }
    let Ok(unscaled) = digits.parse::<i128>() else {
        return out_of_range();
    };
    if unscaled > i128::from(i64::MAX) {
        return out_of_range();
    }
    let precision = digits.len().min(38);
    Ok(Expr::decimal(
        sign(unscaled),
        precision as u8,
        fraction.len() as i8,
    )?)
}

/// `INTERVAL '<n>' DAY|HOUR|MINUTE|SECOND`: a day-time interval in milliseconds. The ranges
/// (`DAY TO SECOND`) and the year-month intervals are not planned.
fn interval_literal(interval: &ast::Interval) -> Result<Expr, SqlError> {
    if interval.last_field.is_some() || interval.leading_precision.is_some() {
        return unsupported("an INTERVAL range or precision: only single-field day-time intervals");
    }
    let ast::Expr::Value(ValueWithSpan {
        value: Value::SingleQuotedString(text),
        ..
    }) = interval.value.as_ref()
    else {
        return unsupported("an INTERVAL whose value is not a string literal");
    };
    let millis_per = match interval.leading_field {
        Some(DateTimeField::Day) => 86_400_000i128,
        Some(DateTimeField::Hour) => 3_600_000,
        Some(DateTimeField::Minute) => 60_000,
        Some(DateTimeField::Second) => 1_000,
        _ => return unsupported("an INTERVAL other than DAY, HOUR, MINUTE or SECOND"),
    };
    let text = text.trim();
    let (negative, text) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let fractional_unit = matches!(interval.leading_field, Some(DateTimeField::Second));
    if (!fraction.is_empty() && !fractional_unit) || fraction.len() > 3 {
        return unsupported("an INTERVAL with fractional digits other than up to 3 of SECOND");
    }
    let invalid = || SqlError::Unsupported("an INTERVAL value that is not a number".into());
    if whole.is_empty() || !whole.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    // Flink's default leading precision is 2 digits: `INTERVAL '100' DAY` exceeds `DAY(2)`.
    if whole.trim_start_matches('0').len() > 2 {
        return unsupported("an INTERVAL value over 2 digits: the leading precision is 2");
    }
    let whole: i128 = whole.parse().map_err(|_| invalid())?;
    let fraction_millis: i128 = if fraction.is_empty() {
        0
    } else {
        format!("{fraction:0<3}").parse().map_err(|_| invalid())?
    };
    let millis = whole
        .checked_mul(millis_per)
        .and_then(|m| m.checked_add(fraction_millis))
        .and_then(|m| i64::try_from(if negative { -m } else { m }).ok())
        .ok_or_else(|| SqlError::Unsupported("an INTERVAL out of range".into()))?;
    Ok(Expr::interval_millis(millis))
}
