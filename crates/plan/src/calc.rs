//! The Calc and watermark-assigner nodes: Flink's `StreamExecCalc` (a projection and an
//! optional filter, evaluated per row) and `StreamExecWatermarkAssigner` (a watermark
//! expression over a rowtime column).

use crate::error::PlanError;
use crate::expr::{Expr, sql_name, sql_type};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use koral_types::{BoundSchema, FieldId};
use std::sync::Arc;

/// One output column of a Calc: its name and the expression that computes it.
#[derive(Clone, Debug)]
pub struct ProjectedColumn {
    name: String,
    expr: Expr,
}

impl ProjectedColumn {
    pub fn new(name: impl Into<String>, expr: Expr) -> Self {
        Self {
            name: name.into(),
            expr,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn expr(&self) -> &Expr {
        &self.expr
    }
}

/// `StreamExecCalc`: the columns to produce, from expressions over the input row, and the
/// condition a row must meet to produce them (`projection` and `condition` of
/// `CommonExecCalc`).
///
/// A column that is a plain reference to an input column keeps that column's [`FieldId`] the
/// first time it is selected, so it is the same column on both sides of the node; a computed
/// column, or a column selected again, takes a new id above the input's. A `FieldId` identifies a
/// column within one schema (the sink binds by position, and nothing is keyed by it across nodes
/// yet): a computed column's id is not the id of any column further upstream, and two calcs in a
/// row can give one id to different columns.
#[derive(Clone, Debug)]
pub struct CalcNode {
    input: Arc<BoundSchema>,
    projection: Vec<ProjectedColumn>,
    condition: Option<Expr>,
    output: Arc<BoundSchema>,
}

impl CalcNode {
    pub fn new(
        input: Arc<BoundSchema>,
        projection: Vec<ProjectedColumn>,
        condition: Option<Expr>,
    ) -> Result<Self, PlanError> {
        if projection.is_empty() {
            return Err(PlanError::IncompleteColumns(
                "a calc projects at least one column".into(),
            ));
        }
        for column in &projection {
            column.expr.check_against(&input)?;
        }
        if let Some(condition) = &condition {
            if condition.data_type() != &DataType::Boolean {
                return Err(PlanError::InvalidExpression(format!(
                    "the condition of a calc must be BOOLEAN, not {}",
                    sql_name(condition.data_type())
                )));
            }
            condition.check_against(&input)?;
        }
        let mut next = input.fields().iter().map(|id| id.0).max().unwrap_or(0) + 1;
        let mut used = std::collections::BTreeSet::new();
        let mut fields = Vec::with_capacity(projection.len());
        let mut ids = Vec::with_capacity(projection.len());
        for column in &projection {
            let id = match column.expr.as_column() {
                Some(index) if used.insert(index) => input.fields()[index],
                _ => {
                    let id = FieldId(next);
                    next += 1;
                    id
                }
            };
            fields.push(Field::new(
                column.name.clone(),
                column.expr.data_type().clone(),
                column.expr.is_nullable(),
            ));
            ids.push(id);
        }
        let schema = Schema::new_with_metadata(fields, input.arrow().metadata().clone());
        let output = Arc::new(BoundSchema::new(Arc::new(schema), ids)?);
        Ok(Self {
            input,
            projection,
            condition,
            output,
        })
    }

    /// The schema of the rows the calc reads.
    pub fn input(&self) -> &Arc<BoundSchema> {
        &self.input
    }

    /// The schema of the rows it produces.
    pub fn output(&self) -> &Arc<BoundSchema> {
        &self.output
    }

    pub fn projection(&self) -> &[ProjectedColumn] {
        &self.projection
    }

    pub fn condition(&self) -> Option<&Expr> {
        self.condition.as_ref()
    }

    /// The input column of every output column, when every output column is a plain input
    /// column (Flink's `onlyFilter` and projection-only cases, without computed columns).
    pub fn pass_through(&self) -> Option<Vec<usize>> {
        self.projection
            .iter()
            .map(|column| column.expr.as_column())
            .collect()
    }
}

/// `StreamExecWatermarkAssigner`: after each row the watermark is raised to the value of the
/// watermark expression of that row (`WatermarkAssignerOperator`), when the expression is
/// greater than the last watermark. The rows and their schema pass through unchanged.
///
/// The checks are those of `DefaultSchemaResolver` for a `WATERMARK FOR` clause: the rowtime
/// column and the expression are `TIMESTAMP(p)` with `p` from 0 to 3, and the expression has the
/// type root of the column (the precisions may differ). `TIMESTAMP_LTZ(p)`, which Flink also
/// accepts, is not in Koral's type vocabulary (`koral-sql` refuses time zones), so a table cannot
/// declare it; this is deferred with time-zone types, not a different rule.
#[derive(Clone, Debug)]
pub struct WatermarkAssignerNode {
    input: Arc<BoundSchema>,
    rowtime_index: usize,
    expression: Expr,
    idle_timeout_millis: u64,
}

impl WatermarkAssignerNode {
    /// `rowtime_index` is the time attribute's column. `idle_timeout_millis` is
    /// `table.exec.source.idle-timeout` in milliseconds; its default of zero turns idleness off
    /// (`WatermarkAssignerOperator.isIdlenessEnabled` is `idleTimeout > 0`).
    pub fn new(
        input: Arc<BoundSchema>,
        rowtime_index: usize,
        expression: Expr,
        idle_timeout_millis: u64,
    ) -> Result<Self, PlanError> {
        let field = input
            .arrow()
            .fields()
            .get(rowtime_index)
            .ok_or(PlanError::ColumnOutOfRange(rowtime_index))?;
        if !is_time_attribute_type(field.data_type()) {
            return Err(PlanError::InvalidWatermark(format!(
                "Invalid data type of time field for watermark definition. The field must be of \
                 type TIMESTAMP(p) or TIMESTAMP_LTZ(p), the supported precision 'p' is from 0 to \
                 3, but the time field type is {}",
                sql_type(field.data_type(), field.is_nullable())
            )));
        }
        if !is_time_attribute_type(expression.data_type()) {
            return Err(PlanError::InvalidWatermark(format!(
                "Invalid data type of expression for watermark definition. The field must be of \
                 type TIMESTAMP(p) or TIMESTAMP_LTZ(p), the supported precision 'p' is from 0 to \
                 3, but the watermark expression type is {}",
                sql_type(expression.data_type(), expression.is_nullable())
            )));
        }
        expression.check_against(&input)?;
        Ok(Self {
            input,
            rowtime_index,
            expression,
            idle_timeout_millis,
        })
    }

    /// The schema of the rows, which is also the schema of the output.
    pub fn input(&self) -> &Arc<BoundSchema> {
        &self.input
    }

    /// The schema the node produces: its input's.
    pub fn output(&self) -> &Arc<BoundSchema> {
        &self.input
    }

    pub fn rowtime_index(&self) -> usize {
        self.rowtime_index
    }

    pub fn expression(&self) -> &Expr {
        &self.expression
    }

    /// The idle timeout in milliseconds; zero means no idleness handling.
    pub fn idle_timeout_millis(&self) -> u64 {
        self.idle_timeout_millis
    }
}

/// `canBeTimeAttributeType(type) && getPrecision(type) <= 3` for the types Koral has.
fn is_time_attribute_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, None)
    )
}
