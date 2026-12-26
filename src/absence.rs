//! Whether an expression over a join of changing results can be NULL because a LEFT joined
//! side has no row for a key yet.
//!
//! The join writes a key's combined row from whatever each side has sent so far (see
//! [`crate::join`]), so a LEFT joined side can be missing at any time: its columns are
//! then NULL. A side is missing alone or with others, so every combination of the sides
//! an expression reads is judged: `COALESCE(b.x, c.x)` is safe while either is there and
//! NULL when neither is.
//!
//! The expression is walked once for each combination. Where DataFusion's simplifier can
//! work a part out from the missing columns being NULL, its answer is used. Where it
//! cannot, the part is judged by its kind, and whatever cannot be told is taken to be
//! able to be NULL. A column that is there is taken to hold a value, since a NULL of its
//! own is the job's runtime NOT NULL check's to find, except where the absence is what
//! leads to it: where an expression that does not simply pass NULL on (`AND`, `OR`,
//! `IN`, `BETWEEN`, `CASE` and so `COALESCE`, `greatest`, `least`) reads a missing side,
//! what the side held may have hidden that NULL, so there a present column that can hold
//! NULL does, and a function that can give NULL for values is taken to give it.

use anyhow::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{BinaryExpr, Case, Expr, Operator};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use std::sync::Arc;

/// The sides of a join of changing results, as an expression over its combined rows
/// reads them.
pub(crate) struct Sides {
    /// The combined rows' columns.
    pub schema: DFSchemaRef,
    /// For each column of `schema`, the side it comes from (the first is 0).
    pub side_of: Vec<usize>,
    /// For each column of `schema`, whether it can be NULL where its side has a row.
    pub nullable: Vec<bool>,
    /// For each side, whether it can be missing from a combined row: it is LEFT joined.
    pub optional: Vec<bool>,
}

impl Sides {
    fn index(&self, expr: &Expr) -> Option<usize> {
        match expr {
            Expr::Column(column) => self.schema.index_of_column(column).ok(),
            _ => None,
        }
    }

    /// The fewest sides whose absence can make `expr` NULL, or `None` if no absence can.
    pub(crate) fn null_without(&self, expr: &Expr) -> Result<Option<Vec<usize>>> {
        let mut read = Vec::new();
        for column in expr.column_refs() {
            let side = self.side_of[self.schema.index_of_column(column)?];
            if self.optional[side] {
                read.push(side);
            }
        }
        read.sort_unstable();
        read.dedup();
        // Every non-empty combination of them, the smallest first.
        let mut combinations: Vec<Vec<usize>> = vec![Vec::new()];
        for &side in &read {
            for mut with in combinations.clone() {
                with.push(side);
                combinations.push(with);
            }
        }
        combinations.sort_by_key(Vec::len);
        // Each column as nullable as it is where its side has a row, so that the
        // simplifier works out no more than that allows.
        let schema: DFSchemaRef = Arc::new(DFSchema::new_with_metadata(
            self.schema
                .iter()
                .zip(&self.nullable)
                .map(|((qualifier, field), &nullable)| {
                    (
                        qualifier.cloned(),
                        Arc::new(field.as_ref().clone().with_nullable(nullable)),
                    )
                })
                .collect(),
            self.schema.metadata().clone(),
        )?);
        let simplifier = ExprSimplifier::new(SimplifyContext::builder().with_schema(schema).build());
        for missing in combinations.into_iter().skip(1) {
            let absence = Absence {
                sides: self,
                missing: &missing,
                simplifier: &simplifier,
            };
            if absence.can_be_null(expr, false)? {
                return Ok(Some(missing));
            }
        }
        Ok(None)
    }
}

/// Some sides missing from a combined row.
struct Absence<'a> {
    sides: &'a Sides,
    missing: &'a [usize],
    simplifier: &'a ExprSimplifier,
}

impl Absence<'_> {
    fn is_missing(&self, column: usize) -> bool {
        self.missing.contains(&self.sides.side_of[column])
    }

    /// Whether `expr` reads a column of a missing side.
    fn reads_missing(&self, expr: &Expr) -> Result<bool> {
        Ok(expr.exists(|e| Ok(self.sides.index(e).is_some_and(|i| self.is_missing(i))))?)
    }

    /// The value `expr` has whatever the present columns hold, if the simplifier can tell.
    /// One it fails to work out (a cast of a default that no row may reach) is not told.
    fn value(&self, expr: &Expr) -> Result<Option<ScalarValue>> {
        let absent = expr
            .clone()
            .transform(|e| match self.sides.index(&e) {
                Some(i) if self.is_missing(i) => Ok(Transformed::yes(Expr::Literal(
                    ScalarValue::try_from(self.sides.schema.field(i).data_type())?,
                    None,
                ))),
                _ => Ok(Transformed::no(e)),
            })?
            .data;
        Ok(match self.simplifier.simplify(absent) {
            Ok(Expr::Literal(value, _)) => Some(value),
            _ => None,
        })
    }

    /// Whether `expr` can be NULL while the missing sides are. With `fallback`, what the
    /// sides held may have hidden a NULL here: a present column that can hold NULL does so.
    fn can_be_null(&self, expr: &Expr, fallback: bool) -> Result<bool> {
        if let Some(value) = self.value(expr)? {
            return Ok(value.is_null());
        }
        let any = |exprs: &[&Expr], fallback: bool| -> Result<bool> {
            for e in exprs {
                if self.can_be_null(e, fallback)? {
                    return Ok(true);
                }
            }
            Ok(false)
        };
        match expr {
            Expr::Literal(value, _) => Ok(value.is_null()),
            Expr::Column(_) => Ok(self
                .sides
                .index(expr)
                .is_none_or(|i| self.is_missing(i) || (fallback && self.sides.nullable[i]))),
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotTrue(_)
            | Expr::IsNotFalse(_)
            | Expr::IsNotUnknown(_) => Ok(false),
            Expr::Alias(alias) => self.can_be_null(&alias.expr, fallback),
            Expr::Not(e) | Expr::Negative(e) => self.can_be_null(e, fallback),
            Expr::Cast(cast) => self.can_be_null(&cast.expr, fallback),
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                // `true OR NULL` is true and `false AND NULL` is false.
                let fallback = fallback || (matches!(op, Operator::And | Operator::Or) && self.reads_missing(expr)?);
                Ok(!matches!(op, Operator::IsDistinctFrom | Operator::IsNotDistinctFrom)
                    && any(&[left, right], fallback)?)
            }
            Expr::Like(like) | Expr::SimilarTo(like) => any(&[&like.expr, &like.pattern], fallback),
            // Both are `AND`s or `OR`s of comparisons.
            Expr::Between(between) => {
                let fallback = fallback || self.reads_missing(expr)?;
                any(&[&between.expr, &between.low, &between.high], fallback)
            }
            Expr::InList(list) => {
                let fallback = fallback || self.reads_missing(expr)?;
                let exprs: Vec<&Expr> = std::iter::once(list.expr.as_ref()).chain(&list.list).collect();
                any(&exprs, fallback)
            }
            Expr::Case(case) => self.case_can_be_null(case, fallback),
            Expr::ScalarFunction(function) => {
                let args: Vec<&Expr> = function.args.iter().collect();
                match function.func.name() {
                    "concat" => Ok(false),
                    "concat_ws" => any(&args[..1], fallback),
                    "greatest" | "least" => {
                        let fallback = fallback || self.reads_missing(expr)?;
                        for arg in args {
                            if !self.can_be_null(arg, fallback)? {
                                return Ok(false);
                            }
                        }
                        Ok(true)
                    }
                    // `nullif(x, NULL)` is `x`.
                    "nullif" if self.value(args[1])?.is_some_and(|v| v.is_null()) => {
                        self.can_be_null(args[0], fallback)
                    }
                    // Any other function may give NULL for some values, so one that reads
                    // a missing side and cannot be worked out, or stands where the absence
                    // led, may be NULL.
                    _ => Ok(fallback || self.reads_missing(expr)? || any(&args, fallback)?),
                }
            }
            // As a function: a failed `TRY_CAST` is NULL.
            Expr::TryCast(cast) => {
                Ok(fallback || self.reads_missing(expr)? || self.can_be_null(&cast.expr, fallback)?)
            }
            _ => Ok(true),
        }
    }

    fn case_can_be_null(&self, case: &Case, fallback: bool) -> Result<bool> {
        // Which branch is taken depends on the absence.
        let mut chosen_by_absence = false;
        for e in case.expr.iter().chain(case.when_then_expr.iter().map(|(when, _)| when)) {
            chosen_by_absence |= self.reads_missing(e)?;
        }
        let fallback = fallback || chosen_by_absence;
        // `CASE x WHEN ...` with a NULL `x` matches no branch.
        let unmatched = match &case.expr {
            Some(base) => self.value(base)?.is_some_and(|v| v.is_null()),
            None => false,
        };
        if !unmatched {
            for (when, then) in &case.when_then_expr {
                let condition = self.value(when)?;
                if case.expr.is_none() {
                    match condition {
                        // Never taken.
                        Some(ScalarValue::Boolean(Some(false) | None)) => continue,
                        // Always taken when reached: nothing after it is.
                        Some(ScalarValue::Boolean(Some(true))) => return self.can_be_null(then, fallback),
                        _ => {}
                    }
                } else if condition.is_some_and(|v| v.is_null()) {
                    continue;
                }
                // `WHEN x IS NOT NULL THEN x`, as `COALESCE` is written, never gives NULL.
                let guarded = matches!(when.as_ref(), Expr::IsNotNull(x) if x == then);
                if !guarded && self.can_be_null(then, fallback)? {
                    return Ok(true);
                }
            }
        }
        // Without an ELSE, a row no branch takes is NULL.
        match &case.else_expr {
            Some(e) => self.can_be_null(e, fallback),
            None => Ok(true),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// The columns and the side of each: `a`, `x`, `k` are the first side's, `b` and `s`
    /// the second's and `c` the third's. Only `x` can be NULL where its side has a row.
    const COLUMNS: [(&str, usize); 6] = [("a", 0), ("x", 0), ("k", 0), ("b", 1), ("s", 1), ("c", 2)];

    fn numbers(column: &str) -> &'static [Option<i64>] {
        match column {
            "a" => &[Some(-1), Some(0), Some(1), Some(5)],
            "x" => &[Some(1), None],
            "b" => &[Some(-1), Some(0), Some(1), Some(5)],
            _ => &[Some(-1), Some(0), Some(7)],
        }
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(
            COLUMNS
                .iter()
                .map(|&(name, _)| match name {
                    "k" | "s" => Field::new(name, DataType::Utf8, true),
                    _ => Field::new(name, DataType::Int64, true),
                })
                .collect::<Vec<_>>(),
        ))
    }

    /// Every combination of the columns' values, and the same rows with the `missing`
    /// sides' columns NULL.
    fn rows(missing: &[usize]) -> (RecordBatch, RecordBatch) {
        let choices: Vec<usize> = COLUMNS
            .iter()
            .map(|&(name, _)| match name {
                "k" | "s" => 3,
                _ => numbers(name).len(),
            })
            .collect();
        let total: usize = choices.iter().product();
        let batch = |missing: &[usize]| {
            let mut stride = 1;
            let columns: Vec<ArrayRef> = COLUMNS
                .iter()
                .zip(&choices)
                .map(|(&(name, side), &n)| {
                    let at: Vec<usize> = (0..total).map(|row| row / stride % n).collect();
                    stride *= n;
                    let gone = missing.contains(&side);
                    let column: ArrayRef = match name {
                        "k" | "s" => Arc::new(StringArray::from_iter(
                            at.iter().map(|&i| (!gone).then(|| ["", "ab", "abc"][i])),
                        )),
                        _ => Arc::new(Int64Array::from_iter(
                            at.iter().map(|&i| if gone { None } else { numbers(name)[i] }),
                        )),
                    };
                    column
                })
                .collect();
            RecordBatch::try_new(schema(), columns).unwrap()
        };
        (batch(&[]), batch(missing))
    }

    /// Which rows DataFusion, running `sql` over `rows`, gives NULL for.
    async fn nulls(sql: &str, rows: RecordBatch) -> Vec<bool> {
        let context = SessionContext::new();
        context.register_batch("t", rows).unwrap();
        let out = context
            .sql(&format!("SELECT {sql} AS v FROM t"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        out.iter()
            .flat_map(|batch| {
                let nulls = batch.column(0).logical_nulls();
                (0..batch.num_rows()).map(move |r| nulls.as_ref().is_some_and(|n| n.is_null(r)))
            })
            .collect()
    }

    /// Whether the `missing` sides' absence makes `sql` NULL in some row.
    async fn absence_gives_null(sql: &str, missing: &[usize]) -> bool {
        let (present, absent) = rows(missing);
        let (present, absent) = (nulls(sql, present).await, nulls(sql, absent).await);
        assert_eq!(present.len(), absent.len());
        present.iter().zip(&absent).any(|(&with, &without)| without && !with)
    }

    fn verdict(sql: &str) -> Option<Vec<usize>> {
        let schema = Arc::new(DFSchema::try_from(schema().as_ref().clone()).unwrap());
        let expr = SessionContext::new().parse_sql_expr(sql, &schema).unwrap();
        let simplifier = ExprSimplifier::new(SimplifyContext::builder().with_schema(schema.clone()).build());
        // As the optimizer leaves it: a `COALESCE` is a `CASE`, for one. A part it cannot
        // evaluate it leaves to fail at run time, so it is left as written here too.
        let expr = simplifier.coerce(expr, &schema).unwrap();
        let expr = simplifier.simplify(expr.clone()).unwrap_or(expr);
        let sides = Sides {
            schema,
            side_of: COLUMNS.iter().map(|c| c.1).collect(),
            nullable: COLUMNS.iter().map(|c| c.0 == "x").collect(),
            optional: vec![false, true, true],
        };
        sides.null_without(&expr).unwrap()
    }

    /// The decision against DataFusion's evaluation: for an accepted expression no
    /// side's absence gives a NULL, for a refused one the absence of the sides it names
    /// does. The exceptions are listed by name.
    #[tokio::test]
    async fn the_decision_matches_evaluation() {
        const ACCEPTED: &[&str] = &[
            "a",
            "x",
            "x + coalesce(b, 0)",
            "coalesce(b, 0)",
            "coalesce(b, a)",
            "coalesce(b, c, 0)",
            "coalesce(x, b, 0)",
            "b IS NULL",
            "b IS NOT NULL",
            "(b > 0) IS TRUE",
            "(b > 0) IS NOT FALSE",
            "b IS DISTINCT FROM 1",
            "b IS NOT DISTINCT FROM 1",
            "CASE WHEN b > 0 THEN b ELSE 0 END",
            "CASE WHEN b IS NULL THEN 0 ELSE b END",
            "CASE b WHEN 1 THEN b ELSE 2 END",
            "CASE WHEN true THEN 0 ELSE b END",
            "coalesce(CAST(b AS VARCHAR), 'none')",
            "CAST(coalesce(b, 0) AS INT) + a",
            "TRY_CAST(coalesce(b, 0) AS INT)",
            "coalesce(b, 0) BETWEEN 0 AND 5",
            "b > 0 AND false",
            "b > 0 OR true",
            "concat(s)",
            "concat(s, k)",
            "concat_ws('-', s, k)",
            "greatest(b, a)",
            "least(c, 3)",
            "nullif(a, b)",
            "upper(coalesce(s, 'x'))",
            "abs(coalesce(b, 1))",
            "CASE WHEN a > 0 THEN x ELSE coalesce(b, 0) END",
        ];
        const REFUSED: &[&str] = &[
            "b",
            "s",
            "b + 1",
            "b + x",
            "-b",
            "NOT (b > 0)",
            "b > a",
            "CAST(b AS VARCHAR)",
            "s LIKE 'a%'",
            "b BETWEEN 0 AND 5",
            "a BETWEEN b AND 5",
            "b IN (1, 2)",
            "a IN (b, 2)",
            "b > 0 AND a > 0",
            "b > 0 OR a > 0",
            "coalesce(b, c)",
            "coalesce(b, x)",
            "coalesce(x, b)",
            "CASE WHEN a > 0 THEN b ELSE 0 END",
            "CASE WHEN a > 0 THEN 1 ELSE b END",
            "CASE WHEN x IS NULL THEN b ELSE 0 END",
            "CASE WHEN b > 0 THEN 1 END",
            "CASE WHEN a > 0 THEN b END",
            "CASE WHEN b IS NULL THEN c ELSE 0 END",
            "CASE b WHEN 1 THEN 2 END",
            "greatest(b, c)",
            "least(b)",
            "nullif(b, 1)",
            "concat_ws(s, k, k)",
            "upper(s)",
            "abs(b)",
            "character_length(s) + 1",
            "greatest(x, b)",
            "b > 0 AND x IS NULL",
            "x IS NULL AND b > 0",
            "b > 0 OR x IS NOT NULL",
            // A present NULL that only the side kept out of the result.
            "x > 0 OR c IS NOT NULL",
            "x > 0 AND c IS NULL",
            "x > 0 AND coalesce(c, 0) = 0",
            "x > 0 OR coalesce(c, 1) = 0",
            "a IN (x, coalesce(c, 0))",
            // NULL made where the absence leads.
            "coalesce(c, nullif(a, 5))",
            "coalesce(TRY_CAST(CAST(c AS VARCHAR) AS BIGINT), TRY_CAST(k AS BIGINT))",
            "CASE WHEN c IS NULL THEN TRY_CAST(k AS BIGINT) ELSE 1 END",
            "coalesce(c, array_element(make_array(a), 99))",
            "greatest(c, nullif(a, 5))",
            "b IS NOT NULL OR x > 0",
            "b IS NULL AND x > 0",
            "coalesce(b, 0) > 0 OR x > 0",
            "coalesce(b > 0, false) OR x > 0",
            "a IN (coalesce(b, 0), x)",
            "1 BETWEEN coalesce(b, 0) AND x",
            "coalesce(b, x + 1)",
            "coalesce(c, nullif(a, 1))",
            "CASE WHEN c IS NOT NULL THEN c ELSE nullif(a, 1) END",
            "coalesce(b, TRY_CAST(k AS BIGINT))",
            "a BETWEEN coalesce(b, -10) AND x",
            "greatest(b, nullif(a, 5))",
            // NULL from values that are not, once a default stands in for the side.
            "nullif(coalesce(c + 100, a), a)",
            "nullif(a, coalesce(c + 100, a))",
            "nullif(coalesce(c + 100, 0), a - 5)",
            "TRY_CAST(coalesce(CAST(c AS VARCHAR), k) AS BIGINT)",
            "array_element(make_array(a), coalesce(c, 99))",
            "CASE WHEN s IS NULL THEN b ELSE 0 END",
        ];
        // Refused though their sides' absence gives no NULL here.
        const REFUSED_BUT_NEVER_NULL: &[&str] = &[
            // A function outside the list that takes a side's column, or a default for
            // it, and returns a value.
            "make_array(b, a)",
            "character_length(concat(s, k))",
            // The data never takes the branch, which planning cannot know.
            "CASE WHEN a > 100 THEN b ELSE 0 END",
        ];

        for sql in ACCEPTED {
            assert_eq!(verdict(sql), None, "{sql} is refused");
            for missing in [&[1][..], &[2], &[1, 2]] {
                assert!(
                    !absence_gives_null(sql, missing).await,
                    "{sql} is accepted, and NULL without {missing:?}"
                );
            }
        }
        for sql in REFUSED {
            let missing = verdict(sql).unwrap_or_else(|| panic!("{sql} is accepted"));
            assert!(
                absence_gives_null(sql, &missing).await,
                "{sql} is refused for {missing:?}, whose absence gives no NULL"
            );
        }
        for sql in REFUSED_BUT_NEVER_NULL {
            let missing = verdict(sql).unwrap_or_else(|| panic!("{sql} is accepted: not an exception"));
            assert!(!absence_gives_null(sql, &missing).await, "{sql}: not an exception");
        }
    }

    /// A default no present row reaches may not even cast: the check does not fail on it.
    #[test]
    fn a_part_that_cannot_be_evaluated_does_not_fail_the_check() {
        assert_eq!(
            verdict("CASE WHEN b IS NOT NULL THEN CAST(coalesce(s, 'none') AS BIGINT) ELSE 0 END"),
            None
        );
    }

    /// The work grows with the expression, not with the ways its columns can be NULL.
    #[test]
    fn a_wide_expression_is_judged_at_once() {
        let names: Vec<String> = (0..48).map(|i| format!("c{i}")).collect();
        let schema = Arc::new(
            DFSchema::try_from(Schema::new(
                names
                    .iter()
                    .map(|name| Field::new(name, DataType::Int64, true))
                    .chain([Field::new("b", DataType::Int64, true)])
                    .collect::<Vec<_>>(),
            ))
            .unwrap(),
        );
        let sides = Sides {
            schema: schema.clone(),
            side_of: names.iter().map(|_| 0).chain([1]).collect(),
            nullable: vec![true; names.len() + 1],
            optional: vec![false, true],
        };
        let context = SessionContext::new();
        let simplifier = ExprSimplifier::new(SimplifyContext::builder().with_schema(schema.clone()).build());
        let judge = |sql: String| {
            let expr = context.parse_sql_expr(&sql, &schema).unwrap();
            let expr = simplifier.simplify(simplifier.coerce(expr, &schema).unwrap()).unwrap();
            sides.null_without(&expr).unwrap()
        };
        assert_eq!(judge(format!("coalesce(b, {}, 0)", names.join(", "))), None);
        assert_eq!(judge(format!("coalesce(b, {})", names.join(", "))), Some(vec![1]));
        assert_eq!(judge(format!("{} + b", names.join(" + "))), Some(vec![1]));
    }

    #[test]
    fn the_fewest_sides_are_named() {
        assert_eq!(verdict("coalesce(b, c)"), Some(vec![1, 2]));
        assert_eq!(verdict("b + c"), Some(vec![1]));
        assert_eq!(verdict("coalesce(b, 0) + c"), Some(vec![2]));
    }
}
