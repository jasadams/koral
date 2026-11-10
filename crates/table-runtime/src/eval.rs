//! The native evaluator of a scalar expression: what Flink's `ExprCodeGenerator` and
//! `ScalarOperatorGens` generate as Java, compiled once from the plan's typed [`Expr`] into a
//! tree whose every decision that depends on the types (how two operands compare, which integer
//! width an operation wraps in) is already made, and run per row.
//!
//! How the Java maps:
//!
//! - The generated code is a method over a `RowData`; this is an interpreter of a tree over a
//!   [`Row`] (a row of the batch of a change). A NULL is the [`Value::Null`] where Flink has a
//!   `nullTerm`.
//! - `AND` and `OR` run left to right and stop when the result is decided, as `generateAnd` and
//!   `generateOr` do, so an error in an operand that is not reached is not raised.
//! - A comparison promotes its operands as Java does: integers of any width compare as `long`s;
//!   an integer with a `FLOAT` compares as `float`s and with a `DOUBLE` as `double`s (so a `BIGINT`
//!   above 2^53 compares as the nearest double); a `FLOAT` with a `DOUBLE` compares as `double`s;
//!   a decimal with another decimal or an integer compares exactly; a decimal with a floating-point
//!   number is `DecimalDataUtils.compare(DecimalData, double)`, which is `Double.compare` of the
//!   decimal's `doubleValue` (so NaN equals NaN there, and is greater than every number).
//! - Strings compare as their UTF-8 bytes (`BinaryStringData.compareTo`), which is code point order.

use crate::arith::{self, Op, Shape};
use crate::convert::{self, Cast};
use crate::decimal;
use crate::strings::{self, Ends, Quick};
use crate::value::Value;
use arrow_array::{
    BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use koral_plan::{Expr, ExprKind, Function, Literal, TrimMode};
use std::borrow::Cow;
use std::cmp::Ordering;
use std::error::Error;
use std::fmt;

/// A row of a batch: what an expression reads its columns from.
#[derive(Clone, Copy)]
pub struct Row<'a> {
    pub batch: &'a RecordBatch,
    pub index: usize,
}

/// Why an expression cannot be evaluated by this crate. The plan accepts every expression of the
/// first expression set; this names the ones whose evaluation is not built yet, so that a job
/// that uses one is refused when it is translated, never run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompileError(pub String);

impl fmt::Display for CompileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot evaluate: {}", self.0)
    }
}

impl Error for CompileError {}

/// Why evaluating an expression on a row failed: Flink throws these from generated code and the
/// task fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvalError {
    /// An integer `/` or `%` by zero (`ArithmeticException: / by zero`), or a decimal one
    /// (`ArithmeticException: Division by zero`).
    DivisionByZero,
    /// An arithmetic failure other than a division by zero (`ArithmeticException`).
    Arithmetic(String),
    /// A failure of a function on its input (`RuntimeException`: an invalid `LIKE` escape).
    Runtime(String),
    /// A value the plan's types say cannot happen (a column of another type than the schema's).
    Internal(String),
}

impl fmt::Display for EvalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DivisionByZero => f.write_str("division by zero"),
            Self::Arithmetic(what) | Self::Runtime(what) => f.write_str(what),
            Self::Internal(what) => write!(f, "internal error: {what}"),
        }
    }
}

impl Error for EvalError {}

/// A compiled expression.
#[derive(Debug)]
pub struct Evaluator {
    root: Node,
}

impl Evaluator {
    /// Compiles `expr`; refuses an expression that this crate cannot evaluate yet.
    pub fn new(expr: &Expr) -> Result<Self, CompileError> {
        Ok(Self {
            root: compile(expr)?,
        })
    }

    /// Evaluates on one row. A value read from a column borrows the column, and a string literal
    /// borrows the expression, so no string is copied per row.
    pub fn eval<'a>(&'a self, row: &Row<'a>) -> Result<Value<'a>, EvalError> {
        self.root.eval(row)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal,
    Utf8,
    Binary,
    Date32,
    Timestamp(TimeUnit),
}

fn kind_of(data_type: &DataType) -> Result<Kind, CompileError> {
    Ok(match data_type {
        DataType::Boolean => Kind::Boolean,
        DataType::Int8 => Kind::Int8,
        DataType::Int16 => Kind::Int16,
        DataType::Int32 => Kind::Int32,
        DataType::Int64 => Kind::Int64,
        DataType::Float32 => Kind::Float32,
        DataType::Float64 => Kind::Float64,
        DataType::Decimal128(..) => Kind::Decimal,
        DataType::Utf8 => Kind::Utf8,
        DataType::Binary => Kind::Binary,
        DataType::Date32 => Kind::Date32,
        DataType::Timestamp(unit, None) => Kind::Timestamp(*unit),
        other => return Err(CompileError(format!("a column of type {other}"))),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Is {
    Null,
    NotNull,
    True,
    NotTrue,
    False,
    NotFalse,
}

/// How two operands compare (see the module documentation).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Class {
    Integer,
    Float32,
    Float64,
    /// A FLOAT left of a DOUBLE: `=` and `<>` compare as floats (the right operand is cast to the
    /// left's type), the ordering operators as doubles (Flink 2.1.0, established by the differential).
    FloatThenDouble,
    /// Two decimals, or a decimal and an integer. `=` and `<>` cast both to the scale `common`
    /// first (Flink compares them as the common type of Calcite's `leastRestrictive`, so
    /// `DECIMAL(38, 0) 0` equals `DECIMAL(5, 2) 0.01`); the ordering operators compare the exact
    /// values (`DecimalData.compareTo`).
    Decimal {
        left: i8,
        right: i8,
        common: i8,
    },
    /// A decimal and a floating-point number: both as `double`s. `=` and `<>` are Java's `==` and
    /// `!=`; the ordering operators are `DecimalDataUtils.compare(DecimalData, double)`, which is
    /// `Double.compare` (so -0.0 is below 0.0 there and NaN is above every number).
    DecimalAndFloat {
        decimal_is_left: bool,
        precision: u8,
        scale: i8,
    },
    Utf8,
    Binary,
    Boolean,
    Date32,
    Timestamp,
}

#[derive(Debug)]
enum Node {
    Column {
        index: usize,
        kind: Kind,
    },
    Literal(Value<'static>),
    Not(Box<Node>),
    And(Vec<Node>),
    Or(Vec<Node>),
    Is(Is, Box<Node>),
    Compare {
        op: CmpOp,
        class: Class,
        left: Box<Node>,
        right: Box<Node>,
    },
    Arithmetic {
        op: Op,
        kind: arith::Kind,
        left: Box<Node>,
        right: Box<Node>,
    },
    Negate(Box<Node>),
    /// A timestamp plus or minus an interval, in the timestamp's unit (`ratio` units per ms is
    /// `1_000` for microseconds, 1 for milliseconds; seconds divide).
    Temporal {
        subtract: bool,
        unit: TimeUnit,
        timestamp: Box<Node>,
        interval: Box<Node>,
    },
    Coalesce(Vec<(Node, Cast)>),
    NullIf {
        class: Class,
        left: Box<Node>,
        right: Box<Node>,
    },
    Case {
        branches: Vec<(Node, Node, Cast)>,
        otherwise: Option<(Box<Node>, Cast)>,
    },
    Lower(Box<Node>),
    Upper(Box<Node>),
    Trim {
        ends: Ends,
        chars: Box<Node>,
        input: Box<Node>,
    },
    Concat(Box<Node>, Box<Node>),
    Like {
        text: Box<Node>,
        pattern: Pattern,
    },
}

/// How a `LIKE` matches (see `strings`).
#[derive(Debug)]
enum Pattern {
    /// A literal pattern with no `_` and no `ESCAPE`: Flink's quick paths.
    Quick(Quick),
    /// A literal pattern translated once (`Pattern.compile(SqlLikeUtils.sqlToRegexLike(..))`).
    Pieces(Vec<strings::Piece>),
    /// `SqlLikeUtils.like`: the pattern and the escape are evaluated per row.
    Regex {
        pattern: Box<Node>,
        escape: Option<Box<Node>>,
    },
}

fn compile(expr: &Expr) -> Result<Node, CompileError> {
    match expr.kind() {
        ExprKind::Column(index) => Ok(Node::Column {
            index: *index,
            kind: kind_of(expr.data_type())?,
        }),
        ExprKind::Literal(literal) => Ok(Node::Literal(literal_value(literal))),
        ExprKind::Call(function, args) => compile_call(*function, args, expr.data_type()),
    }
}

fn literal_value(literal: &Literal) -> Value<'static> {
    match literal {
        Literal::Null => Value::Null,
        Literal::Boolean(v) => Value::Boolean(*v),
        Literal::Int8(v) => Value::Int8(*v),
        Literal::Int16(v) => Value::Int16(*v),
        Literal::Int32(v) => Value::Int32(*v),
        Literal::Int64(v) => Value::Int64(*v),
        Literal::Float32(v) => Value::Float32(*v),
        Literal::Float64(v) => Value::Float64(*v),
        Literal::Decimal(v) => Value::Decimal(*v),
        Literal::Utf8(v) => Value::Utf8(Cow::Owned(v.clone())),
        Literal::IntervalMillis(v) => Value::IntervalMillis(*v),
    }
}

fn compile_call(
    function: Function,
    args: &[Expr],
    result: &DataType,
) -> Result<Node, CompileError> {
    let one =
        |args: &[Expr]| -> Result<Box<Node>, CompileError> { Ok(Box::new(compile(&args[0])?)) };
    let compare = |op| -> Result<Node, CompileError> {
        Ok(Node::Compare {
            op,
            class: class_of(args[0].data_type(), args[1].data_type())?,
            left: Box::new(compile(&args[0])?),
            right: Box::new(compile(&args[1])?),
        })
    };
    let all =
        |args: &[Expr]| -> Result<Vec<Node>, CompileError> { args.iter().map(compile).collect() };
    match function {
        Function::Equal => compare(CmpOp::Eq),
        Function::NotEqual => compare(CmpOp::Ne),
        Function::LessThan => compare(CmpOp::Lt),
        Function::LessThanOrEqual => compare(CmpOp::Le),
        Function::GreaterThan => compare(CmpOp::Gt),
        Function::GreaterThanOrEqual => compare(CmpOp::Ge),
        Function::And => Ok(Node::And(all(args)?)),
        Function::Or => Ok(Node::Or(all(args)?)),
        Function::Not => Ok(Node::Not(one(args)?)),
        Function::IsNull => Ok(Node::Is(Is::Null, one(args)?)),
        Function::IsNotNull => Ok(Node::Is(Is::NotNull, one(args)?)),
        Function::IsTrue => Ok(Node::Is(Is::True, one(args)?)),
        Function::IsNotTrue => Ok(Node::Is(Is::NotTrue, one(args)?)),
        Function::IsFalse => Ok(Node::Is(Is::False, one(args)?)),
        Function::IsNotFalse => Ok(Node::Is(Is::NotFalse, one(args)?)),
        Function::Add
        | Function::Subtract
        | Function::Multiply
        | Function::Divide
        | Function::Modulo => arithmetic(function, args, result),
        Function::Negate => Ok(Node::Negate(one(args)?)),
        Function::Coalesce => {
            let merged = args
                .iter()
                .map(|arg| Ok((compile(arg)?, cast_to(arg.data_type(), result)?)))
                .collect::<Result<Vec<_>, CompileError>>()?;
            Ok(Node::Coalesce(merged))
        }
        Function::NullIf => Ok(Node::NullIf {
            class: class_of(args[0].data_type(), args[1].data_type())?,
            left: Box::new(compile(&args[0])?),
            right: Box::new(compile(&args[1])?),
        }),
        Function::Case => {
            let has_else = args.len() % 2 == 1;
            let pairs = args.len() / 2;
            let mut branches = Vec::with_capacity(pairs);
            for pair in 0..pairs {
                let (condition, value) = (&args[2 * pair], &args[2 * pair + 1]);
                branches.push((
                    compile(condition)?,
                    compile(value)?,
                    cast_to(value.data_type(), result)?,
                ));
            }
            let otherwise = if has_else {
                let value = &args[args.len() - 1];
                Some((
                    Box::new(compile(value)?),
                    cast_to(value.data_type(), result)?,
                ))
            } else {
                None
            };
            Ok(Node::Case {
                branches,
                otherwise,
            })
        }
        Function::Lower => Ok(Node::Lower(one(args)?)),
        Function::Upper => Ok(Node::Upper(one(args)?)),
        Function::Trim(mode) => Ok(Node::Trim {
            ends: Ends {
                leading: matches!(mode, TrimMode::Both | TrimMode::Leading),
                trailing: matches!(mode, TrimMode::Both | TrimMode::Trailing),
            },
            chars: Box::new(compile(&args[0])?),
            input: Box::new(compile(&args[1])?),
        }),
        Function::Concat => Ok(Node::Concat(
            Box::new(compile(&args[0])?),
            Box::new(compile(&args[1])?),
        )),
        Function::Like => {
            // `LikeCallGen` decides at code generation for a literal pattern (and a literal or no
            // ESCAPE) and falls back to `SqlLikeUtils` at run time otherwise.
            let literal = |index: usize| match args.get(index).map(Expr::kind) {
                Some(ExprKind::Literal(Literal::Utf8(text))) => Some(text.as_str()),
                _ => None,
            };
            let pattern = match (literal(1), args.get(2)) {
                (Some(pattern), None) => Some((pattern, None)),
                (Some(pattern), Some(_)) => literal(2).map(|escape| (pattern, Some(escape))),
                _ => None,
            };
            let pattern = match pattern {
                Some((pattern, escape)) => {
                    match strings::static_like(pattern, escape).map_err(CompileError)? {
                        strings::StaticLike::Quick(quick) => Pattern::Quick(quick),
                        strings::StaticLike::Pieces(pieces) => Pattern::Pieces(pieces),
                    }
                }
                None => Pattern::Regex {
                    pattern: Box::new(compile(&args[1])?),
                    escape: args.get(2).map(compile).transpose()?.map(Box::new),
                },
            };
            Ok(Node::Like {
                text: Box::new(compile(&args[0])?),
                pattern,
            })
        }
    }
}

fn cast_to(from: &DataType, to: &DataType) -> Result<Cast, CompileError> {
    convert::between(from, to)
        .ok_or_else(|| CompileError(format!("a type merge of {from} into {to}")))
}

/// An operand's shape in a decimal operation: an integer is `DECIMAL(3|5|10|19, 0)`.
fn shape_of(data_type: &DataType) -> Option<Shape> {
    exact_type(data_type).map(|(precision, scale)| Shape { precision, scale })
}

fn arithmetic(function: Function, args: &[Expr], result: &DataType) -> Result<Node, CompileError> {
    let (left, right) = (Box::new(compile(&args[0])?), Box::new(compile(&args[1])?));
    // A timestamp plus or minus an interval.
    if let DataType::Timestamp(unit, None) = result {
        let interval_first = matches!(args[0].data_type(), DataType::Duration(_));
        let (timestamp, interval) = if interval_first {
            (right, left)
        } else {
            (left, right)
        };
        return Ok(Node::Temporal {
            subtract: function == Function::Subtract,
            unit: *unit,
            timestamp,
            interval,
        });
    }
    let op = Op::of(function).ok_or_else(|| CompileError("an arithmetic function".into()))?;
    let (l, r) = (args[0].data_type(), args[1].data_type());
    let shape = |t: &DataType| shape_of(t).filter(|_| matches!(t, DataType::Decimal128(..)));
    let kind = match result {
        DataType::Int8 => arith::Kind::Integer(8),
        DataType::Int16 => arith::Kind::Integer(16),
        DataType::Int32 => arith::Kind::Integer(32),
        DataType::Int64 => arith::Kind::Integer(64),
        DataType::Float32 => arith::Kind::Float32,
        DataType::Float64 => arith::Kind::Float64 {
            left: shape(l),
            right: shape(r),
        },
        DataType::Decimal128(precision, scale) => arith::Kind::Decimal {
            left: shape_of(l).ok_or_else(|| CompileError("a decimal operand".into()))?,
            right: shape_of(r).ok_or_else(|| CompileError("a decimal operand".into()))?,
            precision: *precision,
            scale: *scale,
        },
        other => return Err(CompileError(format!("arithmetic with a result of {other}"))),
    };
    Ok(Node::Arithmetic {
        op,
        kind,
        left,
        right,
    })
}

/// The precision and scale an exact number takes in a decimal comparison: an integer is
/// `DECIMAL(3|5|10|19, 0)`.
fn exact_type(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Int8 => Some((3, 0)),
        DataType::Int16 => Some((5, 0)),
        DataType::Int32 => Some((10, 0)),
        DataType::Int64 => Some((19, 0)),
        DataType::Decimal128(p, s) => Some((*p, *s)),
        _ => None,
    }
}

fn class_of(left: &DataType, right: &DataType) -> Result<Class, CompileError> {
    use DataType::*;
    let integer = |t: &DataType| matches!(t, Int8 | Int16 | Int32 | Int64);
    Ok(match (left, right) {
        (l, r) if integer(l) && integer(r) => Class::Integer,
        // Two floating-point types compare in the left one's type (Flink 2.1.0 compares a FLOAT
        // with a DOUBLE as FLOATs and a DOUBLE with a FLOAT as DOUBLEs), as `FLOAT + DOUBLE` is
        // typed.
        (Float32, Float64) => Class::FloatThenDouble,
        (Float64, r) | (r, Float64) if integer(r) || matches!(r, Float32 | Float64) => {
            Class::Float64
        }
        (Float32, r) | (r, Float32) if integer(r) || matches!(r, Float32) => Class::Float32,
        (l, r) if let (Some((p1, s1)), Some((p2, s2))) = (exact_type(l), exact_type(r)) => {
            Class::Decimal {
                left: s1,
                right: s2,
                common: decimal::common_scale(p1, s1, p2, s2),
            }
        }
        (Decimal128(p, s), Float32 | Float64) => Class::DecimalAndFloat {
            decimal_is_left: true,
            precision: *p,
            scale: *s,
        },
        (Float32 | Float64, Decimal128(p, s)) => Class::DecimalAndFloat {
            decimal_is_left: false,
            precision: *p,
            scale: *s,
        },
        (Utf8, Utf8) => Class::Utf8,
        (Binary, Binary) => Class::Binary,
        (Boolean, Boolean) => Class::Boolean,
        (Date32, Date32) => Class::Date32,
        (Timestamp(a, None), Timestamp(b, None)) if a == b => Class::Timestamp,
        (l, r) => {
            return Err(CompileError(format!("a comparison of {l} with {r}")));
        }
    })
}

impl Node {
    fn eval<'a>(&'a self, row: &Row<'a>) -> Result<Value<'a>, EvalError> {
        match self {
            Node::Column { index, kind } => read(*kind, row, *index),
            Node::Literal(value) => Ok(match value {
                Value::Utf8(text) => Value::Utf8(Cow::Borrowed(text.as_ref())),
                other => other.clone(),
            }),
            Node::Not(arg) => Ok(match arg.eval(row)? {
                Value::Boolean(v) => Value::Boolean(!v),
                _ => Value::Null,
            }),
            Node::And(args) => {
                // false if any operand is false, NULL if none is false and one is NULL.
                let mut unknown = false;
                for arg in args {
                    match arg.eval(row)? {
                        Value::Boolean(false) => return Ok(Value::Boolean(false)),
                        Value::Boolean(true) => {}
                        _ => unknown = true,
                    }
                }
                Ok(if unknown {
                    Value::Null
                } else {
                    Value::Boolean(true)
                })
            }
            Node::Or(args) => {
                let mut unknown = false;
                for arg in args {
                    match arg.eval(row)? {
                        Value::Boolean(true) => return Ok(Value::Boolean(true)),
                        Value::Boolean(false) => {}
                        _ => unknown = true,
                    }
                }
                Ok(if unknown {
                    Value::Null
                } else {
                    Value::Boolean(false)
                })
            }
            Node::Is(is, arg) => {
                let value = arg.eval(row)?;
                Ok(Value::Boolean(match is {
                    Is::Null => value.is_null(),
                    Is::NotNull => !value.is_null(),
                    Is::True => value == Value::Boolean(true),
                    Is::NotTrue => value != Value::Boolean(true),
                    Is::False => value == Value::Boolean(false),
                    Is::NotFalse => value != Value::Boolean(false),
                }))
            }
            Node::Compare {
                op,
                class,
                left,
                right,
            } => {
                // Both operands are evaluated before either is tested for NULL, as the generated code
                // runs both operands' code first (an error in the right one is raised although the
                // left is NULL).
                let (l, r) = (left.eval(row)?, right.eval(row)?);
                if l.is_null() || r.is_null() {
                    return Ok(Value::Null);
                }
                compare(*op, *class, &l, &r)
                    .map(|result| result.map_or(Value::Null, Value::Boolean))
            }
            Node::Arithmetic {
                op,
                kind,
                left,
                right,
            } => {
                let (l, r) = (left.eval(row)?, right.eval(row)?);
                if l.is_null() || r.is_null() {
                    return Ok(Value::Null);
                }
                arith::binary(*op, *kind, &l, &r)
            }
            Node::Negate(arg) => {
                let value = arg.eval(row)?;
                Ok(if value.is_null() {
                    Value::Null
                } else {
                    arith::negate(&value)?
                })
            }
            Node::Temporal {
                subtract,
                unit,
                timestamp,
                interval,
            } => {
                let (t, i) = (timestamp.eval(row)?, interval.eval(row)?);
                let (Value::Timestamp(t), Value::IntervalMillis(millis)) = (&t, &i) else {
                    return Ok(Value::Null);
                };
                // The interval in the timestamp's unit; the plan refuses a sub-second interval on
                // a TIMESTAMP(0), so the division is exact.
                let delta = match unit {
                    TimeUnit::Second => Some(millis / 1_000),
                    // `fromEpochMillis(getMillisecond() +/- r, nano)`: Java `long` arithmetic, which wraps.
                    TimeUnit::Millisecond => Some(*millis),
                    // The Arrow unit is finer than Flink's millisecond-and-nano representation, so
                    // an overflow of the scaled interval cannot be wrapped as Flink wraps it.
                    TimeUnit::Microsecond => millis.checked_mul(1_000),
                    TimeUnit::Nanosecond => millis.checked_mul(1_000_000),
                };
                let moved = delta.and_then(|delta| {
                    Some(match (*subtract, unit) {
                        (true, TimeUnit::Millisecond) => t.wrapping_sub(delta),
                        (false, TimeUnit::Millisecond) => t.wrapping_add(delta),
                        (true, _) => t.checked_sub(delta)?,
                        (false, _) => t.checked_add(delta)?,
                    })
                });
                moved
                    .map(Value::Timestamp)
                    .ok_or_else(|| EvalError::Arithmetic("timestamp out of range".into()))
            }
            Node::Coalesce(arguments) => {
                for (node, cast) in arguments {
                    let value = cast.apply(node.eval(row)?)?;
                    if !value.is_null() {
                        return Ok(value);
                    }
                }
                Ok(Value::Null)
            }
            Node::NullIf { class, left, right } => {
                let l = left.eval(row)?;
                if l.is_null() {
                    return Ok(Value::Null);
                }
                let r = right.eval(row)?;
                if r.is_null() {
                    return Ok(l);
                }
                // `CASE WHEN left = right THEN NULL ELSE left END`.
                Ok(match compare(CmpOp::Eq, *class, &l, &r)? {
                    Some(true) => Value::Null,
                    _ => l,
                })
            }
            Node::Case {
                branches,
                otherwise,
            } => {
                for (condition, value, cast) in branches {
                    if condition.eval(row)? == Value::Boolean(true) {
                        return cast.apply(value.eval(row)?);
                    }
                }
                match otherwise {
                    Some((value, cast)) => cast.apply(value.eval(row)?),
                    None => Ok(Value::Null),
                }
            }
            Node::Lower(arg) => Ok(match arg.eval(row)? {
                Value::Utf8(text) => Value::Utf8(Cow::Owned(strings::lower(&text))),
                _ => Value::Null,
            }),
            Node::Upper(arg) => Ok(match arg.eval(row)? {
                Value::Utf8(text) => Value::Utf8(Cow::Owned(strings::upper(&text))),
                _ => Value::Null,
            }),
            Node::Trim { ends, chars, input } => {
                let (chars, input) = (chars.eval(row)?, input.eval(row)?);
                let (Value::Utf8(chars), Value::Utf8(input)) = (&chars, input) else {
                    return Ok(Value::Null);
                };
                Ok(Value::Utf8(match input {
                    Cow::Borrowed(text) => Cow::Borrowed(strings::trim(*ends, chars, text)),
                    Cow::Owned(text) => Cow::Owned(strings::trim(*ends, chars, &text).to_owned()),
                }))
            }
            Node::Concat(left, right) => {
                let (l, r) = (left.eval(row)?, right.eval(row)?);
                Ok(match (l, r) {
                    (Value::Utf8(a), Value::Utf8(b)) => Value::Utf8(Cow::Owned(format!("{a}{b}"))),
                    _ => Value::Null,
                })
            }
            Node::Like { text, pattern } => match pattern {
                Pattern::Quick(quick) => Ok(match text.eval(row)? {
                    Value::Utf8(text) => Value::Boolean(quick.check(&text)),
                    _ => Value::Null,
                }),
                Pattern::Pieces(pieces) => Ok(match text.eval(row)? {
                    Value::Utf8(text) => Value::Boolean(strings::matches_pieces(pieces, &text)),
                    _ => Value::Null,
                }),
                Pattern::Regex { pattern, escape } => {
                    let text = text.eval(row)?;
                    let pattern = pattern.eval(row)?;
                    let escape = escape.as_ref().map(|escape| escape.eval(row)).transpose()?;
                    let escape = match &escape {
                        Some(Value::Utf8(escape)) => Some(escape.as_ref()),
                        Some(_) => return Ok(Value::Null),
                        None => None,
                    };
                    let (Value::Utf8(text), Value::Utf8(pattern)) = (&text, &pattern) else {
                        return Ok(Value::Null);
                    };
                    strings::like_regex(text, pattern, escape).map(Value::Boolean)
                }
            },
        }
    }
}

fn read<'a>(kind: Kind, row: &Row<'a>, index: usize) -> Result<Value<'a>, EvalError> {
    let array = row.batch.column(index).as_ref();
    if array.is_null(row.index) {
        return Ok(Value::Null);
    }
    let i = row.index;
    macro_rules! get {
        ($array:ty, $variant:expr) => {{
            let a = array.as_any().downcast_ref::<$array>().ok_or_else(|| {
                EvalError::Internal(format!("column {index} is not a {}", stringify!($array)))
            })?;
            $variant(a.value(i))
        }};
    }
    Ok(match kind {
        Kind::Boolean => get!(BooleanArray, Value::Boolean),
        Kind::Int8 => get!(Int8Array, Value::Int8),
        Kind::Int16 => get!(Int16Array, Value::Int16),
        Kind::Int32 => get!(Int32Array, Value::Int32),
        Kind::Int64 => get!(Int64Array, Value::Int64),
        Kind::Float32 => get!(Float32Array, Value::Float32),
        Kind::Float64 => get!(Float64Array, Value::Float64),
        Kind::Decimal => get!(Decimal128Array, Value::Decimal),
        Kind::Utf8 => get!(StringArray, |s| Value::Utf8(Cow::Borrowed(s))),
        Kind::Binary => get!(BinaryArray, |b| Value::Binary(Cow::Borrowed(b))),
        Kind::Date32 => get!(Date32Array, Value::Date32),
        Kind::Timestamp(TimeUnit::Second) => get!(TimestampSecondArray, Value::Timestamp),
        Kind::Timestamp(TimeUnit::Millisecond) => {
            get!(TimestampMillisecondArray, Value::Timestamp)
        }
        Kind::Timestamp(TimeUnit::Microsecond) => {
            get!(TimestampMicrosecondArray, Value::Timestamp)
        }
        Kind::Timestamp(TimeUnit::Nanosecond) => {
            get!(TimestampNanosecondArray, Value::Timestamp)
        }
    })
}

fn apply(op: CmpOp, ordering: Ordering) -> bool {
    match op {
        CmpOp::Eq => ordering == Ordering::Equal,
        CmpOp::Ne => ordering != Ordering::Equal,
        CmpOp::Lt => ordering == Ordering::Less,
        CmpOp::Le => ordering != Ordering::Greater,
        CmpOp::Gt => ordering == Ordering::Greater,
        CmpOp::Ge => ordering != Ordering::Less,
    }
}

/// Java's `<`, `==` and the rest on two floating-point numbers: IEEE, so every comparison with a
/// NaN is false except `!=`.
fn apply_ieee<T: PartialOrd>(op: CmpOp, a: T, b: T) -> bool {
    match op {
        CmpOp::Eq => a == b,
        CmpOp::Ne => a != b,
        CmpOp::Lt => a < b,
        CmpOp::Le => a <= b,
        CmpOp::Gt => a > b,
        CmpOp::Ge => a >= b,
    }
}

fn compare(op: CmpOp, class: Class, l: &Value, r: &Value) -> Result<Option<bool>, EvalError> {
    let mismatch =
        || EvalError::Internal("operands do not have the types the plan gave them".into());
    let float32 = |v: &Value| v.as_f32().ok_or_else(mismatch);
    let float64 = |v: &Value| v.as_f64().ok_or_else(mismatch);
    let decimal_value = |v: &Value| v.as_i128().ok_or_else(mismatch);
    Ok(Some(match class {
        Class::Integer => {
            let (a, b) = (
                l.as_i64().ok_or_else(mismatch)?,
                r.as_i64().ok_or_else(mismatch)?,
            );
            apply(op, a.cmp(&b))
        }
        Class::Float32 => apply_ieee(op, float32(l)?, float32(r)?),
        Class::Float64 => apply_ieee(op, float64(l)?, float64(r)?),
        Class::FloatThenDouble => match op {
            CmpOp::Eq | CmpOp::Ne => apply_ieee(op, float32(l)?, float32(r)?),
            _ => apply_ieee(op, float64(l)?, float64(r)?),
        },
        Class::Decimal {
            left,
            right,
            common,
        } => {
            let (a, b) = (decimal_value(l)?, decimal_value(r)?);
            match op {
                CmpOp::Eq | CmpOp::Ne => {
                    let (Some(a), Some(b)) = (
                        decimal::rescale(a, left, common),
                        decimal::rescale(b, right, common),
                    ) else {
                        // Cannot happen for values of the declared precisions (the common scale
                        // keeps the digits within 38); a cast that did not fit would be NULL.
                        return Ok(None);
                    };
                    apply(op, a.cmp(&b))
                }
                _ => apply(op, decimal::compare(a, left, b, right)),
            }
        }
        Class::DecimalAndFloat {
            decimal_is_left,
            precision,
            scale,
        } => {
            let (d, f) = if decimal_is_left { (l, r) } else { (r, l) };
            let as_double = decimal::to_f64(decimal_value(d)?, precision, scale);
            let other = float64(f)?;
            let (x, y) = if decimal_is_left {
                (as_double, other)
            } else {
                (other, as_double)
            };
            match op {
                CmpOp::Eq | CmpOp::Ne => apply_ieee(op, x, y),
                _ => apply(op, decimal::java_double_compare(x, y)),
            }
        }
        Class::Utf8 => match (l, r) {
            (Value::Utf8(a), Value::Utf8(b)) => apply(op, a.as_bytes().cmp(b.as_bytes())),
            _ => return Err(mismatch()),
        },
        Class::Binary => match (l, r) {
            (Value::Binary(a), Value::Binary(b)) => apply(op, a.as_ref().cmp(b.as_ref())),
            _ => return Err(mismatch()),
        },
        Class::Boolean => match (l, r) {
            (Value::Boolean(a), Value::Boolean(b)) => apply(op, a.cmp(b)),
            _ => return Err(mismatch()),
        },
        Class::Date32 => match (l, r) {
            (Value::Date32(a), Value::Date32(b)) => apply(op, a.cmp(b)),
            _ => return Err(mismatch()),
        },
        Class::Timestamp => match (l, r) {
            (Value::Timestamp(a), Value::Timestamp(b)) => apply(op, a.cmp(b)),
            _ => return Err(mismatch()),
        },
    }))
}
