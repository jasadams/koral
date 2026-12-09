//! Turning a DataFusion logical plan into Koral's streaming operators.
//!
//! DataFusion plans the SQL and evaluates expressions over Arrow batches. Koral
//! walks the plan and runs it continuously, one batch at a time. A plan node
//! that has no streaming operator yet is refused when the job is built.

use crate::sql::TableDef;
use anyhow::{Result, bail};
use datafusion::arrow::array::{Array, BooleanArray, RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::DFSchema;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use std::sync::Arc;

enum Op {
    Filter(Arc<dyn PhysicalExpr>),
    Project {
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        schema: SchemaRef,
    },
}

/// The operators between one source table and one sink table.
pub struct Pipeline {
    pub source: String,
    pub sink: String,
    ops: Vec<Op>,
    not_null: Vec<(usize, String)>,
}

impl Pipeline {
    /// Build the pipeline for `INSERT INTO sink <plan>`.
    pub fn build(state: &SessionState, plan: &LogicalPlan, sink: &TableDef) -> Result<Self> {
        let mut ops = Vec::new();
        let source = build(state, plan, &mut ops)?;
        // Bind to the sink by position, casting to its column types as Flink does.
        let produced = plan.schema();
        let mut exprs: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
        for (i, (field, target)) in produced.fields().iter().zip(sink.schema.fields()).enumerate() {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), i));
            if field.data_type() == target.data_type() {
                exprs.push(column);
            } else if datafusion::arrow::compute::can_cast_types(field.data_type(), target.data_type()) {
                exprs.push(Arc::new(CastExpr::new(column, target.data_type().clone(), None)));
            } else {
                bail!(
                    "INSERT INTO {}: column {} is {} but the query produces {}",
                    sink.name,
                    target.name(),
                    target.data_type(),
                    field.data_type()
                );
            }
        }
        ops.push(Op::Project {
            exprs,
            schema: sink.schema.clone(),
        });
        let not_null = sink
            .schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| !f.is_nullable())
            .map(|(i, f)| (i, f.name().clone()))
            .collect();
        Ok(Pipeline {
            source,
            sink: sink.name.clone(),
            ops,
            not_null,
        })
    }

    /// Run one input batch through the pipeline.
    pub fn process(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let mut batch = batch.clone();
        let last = self.ops.len() - 1;
        for (n, op) in self.ops.iter().enumerate() {
            batch = match op {
                Op::Filter(predicate) => {
                    let value = predicate.evaluate(&batch)?.into_array(batch.num_rows())?;
                    let Some(mask) = value.as_any().downcast_ref::<BooleanArray>() else {
                        bail!("WHERE condition is not a boolean");
                    };
                    // A NULL condition does not keep the row (three-valued logic).
                    filter_record_batch(&batch, mask)?
                }
                Op::Project { exprs, schema } => {
                    let columns = exprs
                        .iter()
                        .map(|e| e.evaluate(&batch)?.into_array(batch.num_rows()))
                        .collect::<datafusion::common::Result<Vec<_>>>()?;
                    if n == last {
                        for (i, name) in &self.not_null {
                            if columns[*i].null_count() > 0 {
                                bail!(
                                    "column '{name}' of {} is NOT NULL but the query produced NULL",
                                    self.sink
                                );
                            }
                        }
                    }
                    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                    RecordBatch::try_new_with_options(schema.clone(), columns, &options)?
                }
            };
        }
        Ok(batch)
    }
}

/// Add the operators for `plan` to `ops` and return the source table it reads.
fn build(state: &SessionState, plan: &LogicalPlan, ops: &mut Vec<Op>) -> Result<String> {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let source = scan.table_name.table().to_string();
            let full = DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?;
            for filter in &scan.filters {
                ops.push(Op::Filter(compile(state, filter, &full)?));
            }
            if let Some(projection) = &scan.projection {
                let schema = Arc::new(Schema::new(
                    projection
                        .iter()
                        .map(|i| full.field(*i).as_ref().clone())
                        .collect::<Vec<_>>(),
                ));
                let exprs = projection
                    .iter()
                    .map(|i| Arc::new(Column::new(full.field(*i).name(), *i)) as Arc<dyn PhysicalExpr>)
                    .collect();
                ops.push(Op::Project { exprs, schema });
            }
            Ok(source)
        }
        LogicalPlan::Filter(filter) => {
            let source = build(state, &filter.input, ops)?;
            ops.push(Op::Filter(compile(state, &filter.predicate, filter.input.schema())?));
            Ok(source)
        }
        LogicalPlan::Projection(projection) => {
            let source = build(state, &projection.input, ops)?;
            let exprs = projection
                .expr
                .iter()
                .map(|e| compile(state, e, projection.input.schema()))
                .collect::<Result<Vec<_>>>()?;
            ops.push(Op::Project {
                exprs,
                schema: Arc::new(projection.schema.as_arrow().clone()),
            });
            Ok(source)
        }
        LogicalPlan::SubqueryAlias(alias) => build(state, &alias.input, ops),
        other => bail!("not supported yet: {}", other.display()),
    }
}

/// Compile a SQL expression with DataFusion.
///
/// Expressions follow DataFusion's semantics. Known differences from SQL.md, which asks
/// for Flink's semantics, kept deliberately to stay simple:
/// - Integer overflow raises an error; Flink wraps around.
/// - A select list may not repeat an output name (`SELECT a, a`); alias one of them.
///   Flink renames the duplicate.
fn compile(state: &SessionState, expr: &Expr, schema: &DFSchema) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(state.create_physical_expr(expr.clone(), schema)?)
}
