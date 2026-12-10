//! Conditions on the trigger clock (`EVENT_TIMESTAMP()`, `EVENT_DATE()`), as SQL.md's
//! calendar maintenance needs them: for each comparison between a value and the clock,
//! the exact set of trigger times at which it holds.
//!
//! The trigger time `t` is in milliseconds. A clock expression is reduced to
//! `f(t) = Q(t + a) + b`, where `Q` is the identity (a timestamp, in milliseconds), the
//! start of `t`'s UTC day in milliseconds (a date cast to a timestamp), or `t`'s UTC day
//! number (a date). Every such `f` is non-decreasing in `t`, so a comparison with a
//! value holds on a half-line of trigger times (or, for `=`, a segment), whose ends are
//! computed exactly.

use anyhow::{Result, bail};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Between, BinaryExpr, Cast, Expr, Operator};

pub const DAY: i64 = 86_400_000;

/// How the clock is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reading {
    /// Milliseconds.
    Millis,
    /// The start of the UTC day, in milliseconds.
    DayStart,
    /// The UTC day number (days since 1970-01-01), as a DATE holds it.
    DayNumber,
}

/// `f(t) = reading(t + a) + b`, in milliseconds or (for `DayNumber`) days.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockFn {
    pub reading: Reading,
    pub a: i64,
    pub b: i64,
}

impl ClockFn {
    /// Whether values compared with it are days (DATE) rather than milliseconds.
    pub fn in_days(&self) -> bool {
        self.reading == Reading::DayNumber
    }

    /// The least `t` with `f(t) >= x`.
    pub fn first_at_least(&self, x: i64) -> i64 {
        let y = x.saturating_sub(self.b);
        let t = match self.reading {
            Reading::Millis => y,
            Reading::DayStart => ceil_div(y, DAY).saturating_mul(DAY),
            Reading::DayNumber => y.saturating_mul(DAY),
        };
        t.saturating_sub(self.a)
    }

    /// The least `t` with `f(t) > x` (values are integers).
    pub fn first_above(&self, x: i64) -> i64 {
        self.first_at_least(x.saturating_add(1))
    }
}

fn ceil_div(x: i64, d: i64) -> i64 {
    -((-x).div_euclid(d))
}

/// `value op f(t)`, with the clock on the right.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Lt,
    LtEq,
    Gt,
    GtEq,
    Eq,
}

impl Op {
    fn from(op: &Operator) -> Option<Op> {
        Some(match op {
            Operator::Lt => Op::Lt,
            Operator::LtEq => Op::LtEq,
            Operator::Gt => Op::Gt,
            Operator::GtEq => Op::GtEq,
            Operator::Eq => Op::Eq,
            _ => return None,
        })
    }

    /// The same comparison with its sides swapped.
    fn flipped(self) -> Op {
        match self {
            Op::Lt => Op::Gt,
            Op::LtEq => Op::GtEq,
            Op::Gt => Op::Lt,
            Op::GtEq => Op::LtEq,
            Op::Eq => Op::Eq,
        }
    }
}

/// One comparison between a clock-free expression and the clock.
#[derive(Debug, Clone)]
pub struct Term {
    /// The clock-free side.
    pub value: Expr,
    pub op: Op,
    pub clock: ClockFn,
}

impl Term {
    /// The trigger times `[lo, hi)` at which `value op f(t)` holds, for a value `v` in
    /// the clock's unit. `i64::MIN`/`i64::MAX` stand for no bound.
    pub fn holds(&self, v: i64) -> (i64, i64) {
        let f = &self.clock;
        match self.op {
            // v < f(t)  <=>  f(t) > v
            Op::Lt => (f.first_above(v), i64::MAX),
            Op::LtEq => (f.first_at_least(v), i64::MAX),
            // v > f(t)  <=>  not f(t) >= v
            Op::Gt => (i64::MIN, f.first_at_least(v)),
            Op::GtEq => (i64::MIN, f.first_above(v)),
            Op::Eq => (f.first_at_least(v), f.first_above(v)),
        }
    }

    /// The trigger times at which the comparison may change its truth for value `v`.
    pub fn changes(&self, v: i64) -> [i64; 2] {
        [self.clock.first_at_least(v), self.clock.first_above(v)]
    }
}

/// Whether `expr` reads the trigger clock.
pub fn uses_clock(expr: &Expr) -> bool {
    crate::event_time::uses(expr)
}

/// Read a clock expression: `EVENT_TIMESTAMP()` or `EVENT_DATE()`, with constant
/// intervals added or subtracted and casts between DATE and TIMESTAMP.
fn clock_fn(expr: &Expr) -> Result<Option<ClockFn>> {
    Ok(Some(match expr {
        Expr::ScalarFunction(f) if f.func.name() == "event_timestamp" => ClockFn {
            reading: Reading::Millis,
            a: 0,
            b: 0,
        },
        Expr::ScalarFunction(f) if f.func.name() == "event_date" => ClockFn {
            reading: Reading::DayNumber,
            a: 0,
            b: 0,
        },
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if matches!(op, Operator::Plus | Operator::Minus) => {
            let (clock, interval, sign) =
                match (clock_fn(left)?, interval_ms(right), clock_fn(right)?, interval_ms(left)) {
                    (Some(c), Some(i), _, _) => (c, i, if *op == Operator::Minus { -1 } else { 1 }),
                    (_, _, Some(c), Some(i)) if *op == Operator::Plus => (c, i, 1),
                    _ => return Ok(None),
                };
            let mut clock = clock;
            if clock.in_days() {
                if interval % DAY != 0 {
                    bail!("a date can only move by whole days in a condition on EVENT_DATE()");
                }
                clock.b += sign * interval / DAY;
            } else {
                clock.b += sign * interval;
            }
            clock
        }
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(datafusion::logical_expr::TryCast { expr, field }) => {
            let data_type = field.data_type();
            let Some(inner) = clock_fn(expr)? else {
                return Ok(None);
            };
            match (data_type, inner.reading) {
                (DataType::Date32, Reading::DayNumber) => inner,
                (DataType::Date32, Reading::Millis) => ClockFn {
                    reading: Reading::DayNumber,
                    a: inner.a + inner.b,
                    b: 0,
                },
                (DataType::Date32, Reading::DayStart) => ClockFn {
                    reading: Reading::DayNumber,
                    a: inner.a,
                    b: inner.b.div_euclid(DAY),
                },
                (DataType::Timestamp(TimeUnit::Millisecond, _), Reading::DayNumber) => ClockFn {
                    reading: Reading::DayStart,
                    a: inner.a,
                    b: inner.b * DAY,
                },
                (DataType::Timestamp(TimeUnit::Millisecond, _), _) => inner,
                (other, _) => bail!(
                    "a condition on the event's time compares it as {other}; compare it as a DATE or a TIMESTAMP(3)"
                ),
            }
        }
        _ => return Ok(None),
    }))
}

/// A constant interval, in milliseconds. Months have no fixed length.
fn interval_ms(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(i)), _) if i.months == 0 => {
            Some(i.days as i64 * DAY + i.nanoseconds / 1_000_000)
        }
        Expr::Literal(ScalarValue::IntervalDayTime(Some(i)), _) => Some(i.days as i64 * DAY + i.milliseconds as i64),
        _ => None,
    }
}

/// A comparison `left op right` with the clock on exactly one side.
fn term(left: &Expr, op: &Operator, right: &Expr) -> Result<Option<Term>> {
    let Some(op) = Op::from(op) else {
        return Ok(None);
    };
    let (value, clock_side, op) = match (uses_clock(left), uses_clock(right)) {
        (false, true) => (left, right, op),
        (true, false) => (right, left, op.flipped()),
        (false, false) => return Ok(None),
        (true, true) => bail!("a condition compares the event's time with itself"),
    };
    match clock_fn(clock_side)? {
        Some(clock) => Ok(Some(Term {
            value: value.clone(),
            op,
            clock,
        })),
        None => bail!(
            "Koral keeps conditions on the event's time current only in the form `value <op> EVENT_DATE()` or `EVENT_TIMESTAMP()`, plus or minus a constant interval; {clock_side} is not one"
        ),
    }
}

/// Split an aggregate's FILTER into its clock-free conjuncts and its comparisons with the
/// clock. The clock may appear only in such comparisons, joined by AND.
pub fn split_filter(filter: &Expr) -> Result<(Option<Expr>, Vec<Term>)> {
    let mut plain = Vec::new();
    let mut terms = Vec::new();
    for conjunct in datafusion::logical_expr::utils::split_conjunction(filter) {
        if !uses_clock(conjunct) {
            plain.push(conjunct.clone());
            continue;
        }
        match conjunct {
            Expr::BinaryExpr(BinaryExpr { op: Operator::Or, .. }) => bail!(
                "in an aggregate's FILTER, conditions on the event's time must be comparisons joined by AND (no OR or NOT around them)"
            ),
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match term(left, op, right)? {
                Some(t) => terms.push(t),
                None => {
                    bail!("in an aggregate's FILTER, the event's time may only be compared (=, <, <=, >, >=, BETWEEN)")
                }
            },
            Expr::Between(Between {
                expr,
                negated: false,
                low,
                high,
            }) if !uses_clock(expr) => {
                for (bound, op) in [(low, Operator::GtEq), (high, Operator::LtEq)] {
                    match term(expr, &op, bound)? {
                        Some(t) => terms.push(t),
                        None => bail!(
                            "BETWEEN bounds on the event's time must be EVENT_DATE() or EVENT_TIMESTAMP() plus or minus a constant"
                        ),
                    }
                }
            }
            _ => bail!(
                "in an aggregate's FILTER, conditions on the event's time must be comparisons joined by AND (no OR or NOT around them)"
            ),
        }
    }
    let plain = plain.into_iter().reduce(datafusion::logical_expr::and);
    Ok((plain, terms))
}

/// Every comparison with the clock anywhere in `expr`, for expressions over a GROUP BY's
/// results (the select list and HAVING): each may change the result when it flips.
pub fn comparisons(expr: &Expr) -> Result<Vec<Term>> {
    let mut out = Vec::new();
    let mut error = None;
    expr.apply(|e| {
        let found = match e {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) if uses_clock(e) => term(left, op, right),
            Expr::Between(Between {
                expr: v,
                negated: _,
                low,
                high,
            }) if uses_clock(e) => (|| {
                let mut both = Vec::new();
                for (bound, op) in [(low, Operator::GtEq), (high, Operator::LtEq)] {
                    if let Some(t) = term(v, &op, bound)? {
                        both.push(t);
                    }
                }
                out.extend(both);
                Ok(None)
            })(),
            _ => Ok(None),
        };
        match found {
            Ok(Some(t)) => {
                out.push(t);
                Ok(TreeNodeRecursion::Jump)
            }
            Ok(None) => Ok(TreeNodeRecursion::Continue),
            Err(e) => {
                error = Some(e);
                Ok(TreeNodeRecursion::Stop)
            }
        }
    })?;
    if let Some(e) = error {
        return Err(e);
    }
    // Anything else would read the event's time once and go stale: refuse it.
    let rest = expr
        .clone()
        .transform_down(|e| {
            let covered = match &e {
                Expr::BinaryExpr(BinaryExpr { left, op, right }) if uses_clock(&e) => {
                    matches!(term(left, op, right), Ok(Some(_)))
                }
                Expr::Between(Between { expr: v, low, high, .. }) if uses_clock(&e) => {
                    // Each bound that reads the event's time must be a comparison Koral
                    // keeps current; a clock-free bound needs nothing.
                    (!uses_clock(low) || matches!(term(v, &Operator::GtEq, low), Ok(Some(_))))
                        && (!uses_clock(high) || matches!(term(v, &Operator::LtEq, high), Ok(Some(_))))
                }
                _ => false,
            };
            Ok(if covered {
                Transformed::new(
                    Expr::Literal(ScalarValue::Boolean(Some(true)), None),
                    true,
                    TreeNodeRecursion::Jump,
                )
            } else {
                Transformed::no(e)
            })
        })?
        .data;
    if uses_clock(&rest) {
        bail!(
            "after a GROUP BY, EVENT_DATE() and EVENT_TIMESTAMP() are kept current only in comparisons `value <op> EVENT_DATE()` or `EVENT_TIMESTAMP()` plus or minus a constant (=, <, <=, >, >=, BETWEEN); {expr} uses them otherwise"
        );
    }
    Ok(out)
}

/// The intersection of half-lines and segments `[lo, hi)`.
pub fn intersect(a: (i64, i64), b: (i64, i64)) -> (i64, i64) {
    (a.0.max(b.0), a.1.min(b.1))
}

#[cfg(test)]
mod tests {
    use super::*;

    const D: i64 = DAY;

    fn date(a: i64, b: i64) -> ClockFn {
        ClockFn {
            reading: Reading::DayNumber,
            a,
            b,
        }
    }

    #[test]
    fn a_seven_day_range_holds_for_seven_trigger_days() {
        // d BETWEEN EVENT_DATE() - 6 AND EVENT_DATE(), for a contribution on day 100.
        let low = Term {
            value: Expr::Literal(ScalarValue::Null, None),
            op: Op::GtEq,
            clock: date(0, -6),
        };
        let high = Term {
            op: Op::LtEq,
            clock: date(0, 0),
            ..low.clone()
        };
        let range = intersect(low.holds(100), high.holds(100));
        assert_eq!(range, (100 * D, 107 * D), "from day 100 up to, not including, day 107");
    }

    #[test]
    fn timestamps_and_their_days() {
        // ts > EVENT_TIMESTAMP() - 30 minutes holds until ts + 30 minutes.
        let thirty = Term {
            value: Expr::Literal(ScalarValue::Null, None),
            op: Op::Gt,
            clock: ClockFn {
                reading: Reading::Millis,
                a: 0,
                b: -1_800_000,
            },
        };
        assert_eq!(thirty.holds(5_000), (i64::MIN, 1_805_000));
        // CAST(EVENT_TIMESTAMP() AS DATE) = d: the trigger is on day d.
        let same_day = Term {
            op: Op::Eq,
            clock: date(0, 0),
            ..thirty.clone()
        };
        assert_eq!(same_day.holds(3), (3 * D, 4 * D));
        // ts >= CAST(EVENT_DATE() AS TIMESTAMP): from the start of the trigger's day,
        // i.e. while the trigger's day starts at or before ts.
        let since_midnight = Term {
            op: Op::GtEq,
            clock: ClockFn {
                reading: Reading::DayStart,
                a: 0,
                b: 0,
            },
            ..thirty
        };
        assert_eq!(since_midnight.holds(3 * D + 5), (i64::MIN, 4 * D));
        assert_eq!(since_midnight.holds(3 * D), (i64::MIN, 4 * D));
    }

    #[test]
    fn negative_times_round_down() {
        assert_eq!(ceil_div(-1, D), 0);
        assert_eq!(ceil_div(-D, D), -1);
        assert_eq!(date(0, 0).first_at_least(-1), -D);
    }
}
