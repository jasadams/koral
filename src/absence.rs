//! Whether an expression over a join of changing results can be NULL because a LEFT joined
//! side has no row for a key yet.
//!
//! The join writes a key's combined row from whatever each side has sent so far (see
//! [`crate::join`]), so a LEFT joined side can be missing at any time: its columns are
//! then NULL. A side is missing alone or with others, so every combination of the sides
//! an expression reads is judged: `COALESCE(b.x, c.x)` is safe while either is there and
//! NULL when neither is.
//!
//! Only a NULL the absence causes counts: there must be values of the columns that are
//! there (NULL only where the column can hold one) for which the expression can be NULL
//! without the sides and is not certainly NULL with them. A NULL it has either way is the
//! job's runtime NOT NULL check's to find. So, for each combination of missing sides and
//! each choice of which present columns are NULL, the columns that are NULL become NULL
//! literals, DataFusion's simplifier evaluates what it can, taking the other columns to
//! be not NULL, and [`can_be_null`] judges what is left.

use anyhow::Result;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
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
        let mut columns = Vec::new();
        expr.apply(|e| {
            if let Some(i) = self.index(e)
                && !columns.contains(&i)
            {
                columns.push(i);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        columns.sort_unstable();
        let mut read: Vec<usize> = columns
            .iter()
            .map(|&i| self.side_of[i])
            .filter(|&s| self.optional[s])
            .collect();
        read.dedup();
        // Which present columns are NULL only matters where the expression chooses between
        // values: elsewhere a NULL argument makes the result NULL with or without the sides.
        // Trying each choice doubles the work for each such column, so only these are tried.
        let mut chooses = Vec::new();
        expr.apply(|e| {
            let choice = match e {
                Expr::Case(_) => true,
                Expr::ScalarFunction(f) => {
                    matches!(f.func.name(), "coalesce" | "nvl" | "nvl2" | "greatest" | "least")
                }
                _ => false,
            };
            if choice {
                e.apply(|under| {
                    chooses.extend(self.index(under));
                    Ok(TreeNodeRecursion::Continue)
                })?;
                return Ok(TreeNodeRecursion::Jump);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        // Every non-empty combination of them, the smallest first.
        let mut combinations = subsets(&read);
        combinations.sort_by_key(Vec::len);
        // The simplifier takes what is not replaced by a NULL literal to be not NULL.
        let not_null: DFSchemaRef = Arc::new(DFSchema::new_with_metadata(
            self.schema
                .iter()
                .map(|(qualifier, field)| {
                    (
                        qualifier.cloned(),
                        Arc::new(field.as_ref().clone().with_nullable(false)),
                    )
                })
                .collect(),
            self.schema.metadata().clone(),
        )?);
        let simplifier = ExprSimplifier::new(SimplifyContext::builder().with_schema(not_null).build());
        let simplified = |nulls: &[usize]| -> Result<Expr> {
            let replaced = expr
                .clone()
                .transform(|e| match self.index(&e) {
                    Some(i) if nulls.contains(&i) => Ok(Transformed::yes(Expr::Literal(
                        ScalarValue::try_from(self.schema.field(i).data_type())?,
                        None,
                    ))),
                    _ => Ok(Transformed::no(e)),
                })?
                .data;
            Ok(simplifier.simplify(replaced)?)
        };
        for missing in combinations.into_iter().skip(1) {
            let (absent, present): (Vec<usize>, Vec<usize>) =
                columns.iter().partition(|&&i| missing.contains(&self.side_of[i]));
            let may_be_null: Vec<usize> = present
                .into_iter()
                .filter(|&i| self.nullable[i] && chooses.contains(&i))
                .collect();
            for nulls in subsets(&may_be_null) {
                let mut without = absent.clone();
                without.extend(&nulls);
                if can_be_null(&simplified(&without)?) && !is_null_literal(&simplified(&nulls)?) {
                    return Ok(Some(missing));
                }
            }
        }
        Ok(None)
    }
}

/// Every subset of `items`, the empty one first.
fn subsets(items: &[usize]) -> Vec<Vec<usize>> {
    let mut subsets = vec![Vec::new()];
    for &item in items {
        for mut with in subsets.clone() {
            with.push(item);
            subsets.push(with);
        }
    }
    subsets
}

/// Whether a simplified expression, in which every NULL column is a NULL literal, can be
/// NULL. A column still in it counts as not NULL.
///
/// DataFusion's `ExprSchemable::nullable` answers the same for the operators but not for
/// functions: it takes each function's declared nullability, which for many is "nullable"
/// whatever their arguments (`abs(COALESCE(rs.b, 0))` would be refused), and a function
/// anywhere in the tree cannot be judged from outside it.
fn can_be_null(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(value, _) => value.is_null(),
        Expr::Column(_) => false,
        Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_) => false,
        Expr::Alias(alias) => can_be_null(&alias.expr),
        Expr::Not(e) | Expr::Negative(e) => can_be_null(e),
        Expr::Cast(cast) => can_be_null(&cast.expr),
        Expr::TryCast(cast) => can_be_null(&cast.expr),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            !matches!(op, Operator::IsDistinctFrom | Operator::IsNotDistinctFrom)
                && (can_be_null(left) || can_be_null(right))
        }
        Expr::Like(like) | Expr::SimilarTo(like) => can_be_null(&like.expr) || can_be_null(&like.pattern),
        Expr::Between(between) => can_be_null(&between.expr) || can_be_null(&between.low) || can_be_null(&between.high),
        Expr::InList(list) => can_be_null(&list.expr) || list.list.iter().any(can_be_null),
        Expr::Case(case) => {
            // `CASE x WHEN ...` with a NULL `x` matches no branch.
            let unmatched = case.expr.as_deref().is_some_and(is_null_literal);
            if !unmatched {
                for (when, then) in &case.when_then_expr {
                    match when.as_ref() {
                        // Never taken.
                        Expr::Literal(ScalarValue::Boolean(Some(false) | None), _) if case.expr.is_none() => {}
                        value if case.expr.is_some() && is_null_literal(value) => {}
                        // Always taken when reached: nothing after it is.
                        Expr::Literal(ScalarValue::Boolean(Some(true)), _) if case.expr.is_none() => {
                            return can_be_null(then);
                        }
                        _ if can_be_null(then) => return true,
                        _ => {}
                    }
                }
            }
            // Without an ELSE, a row no branch takes is NULL.
            case.else_expr.as_deref().is_none_or(can_be_null)
        }
        Expr::ScalarFunction(function) => {
            let args = &function.args;
            match function.func.name() {
                "concat" => false,
                "concat_ws" => args.first().is_some_and(can_be_null),
                "greatest" | "least" => args.iter().all(can_be_null),
                "nullif" => args.first().is_some_and(can_be_null),
                // Any other function may be NULL for a NULL argument.
                _ => args.iter().any(can_be_null),
            }
        }
        // Anything else is taken to be able to.
        _ => true,
    }
}

fn is_null_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(value, _) if value.is_null())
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
        let expr = simplifier.coerce(expr, &schema).unwrap();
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
            "character_length(concat(s, k))",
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
        ];
        // Refused though their sides' absence gives no NULL here.
        const REFUSED_BUT_NEVER_NULL: &[&str] = &[
            // A function outside the list that takes a NULL and returns a value.
            "make_array(b, a)",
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

    /// Columns outside a choice cost nothing to judge, however many there are.
    #[test]
    fn a_wide_expression_is_judged_without_trying_each_column_s_null() {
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
        let judge = |sql: String| {
            let simplifier = ExprSimplifier::new(SimplifyContext::builder().with_schema(schema.clone()).build());
            let expr = context.parse_sql_expr(&sql, &schema).unwrap();
            sides.null_without(&simplifier.coerce(expr, &schema).unwrap()).unwrap()
        };
        assert_eq!(judge(format!("concat({}, b)", names.join(", "))), None);
        assert_eq!(judge(format!("{} + b", names.join(" + "))), Some(vec![1]));
    }

    #[test]
    fn the_fewest_sides_are_named() {
        assert_eq!(verdict("coalesce(b, c)"), Some(vec![1, 2]));
        assert_eq!(verdict("b + c"), Some(vec![1]));
        assert_eq!(verdict("coalesce(b, 0) + c"), Some(vec![2]));
    }
}
