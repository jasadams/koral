//! Turning a DataFusion logical plan into Koral's streaming operators.
//!
//! DataFusion plans the SQL and evaluates expressions over Arrow batches. Koral
//! walks the plan and runs it continuously. A plan node that has no streaming
//! operator yet is refused when the job is built.
//!
//! Stateless operators run on whole batches. From the first operator that reads
//! or writes a state table onwards, rows run one at a time, so each event sees the
//! state written by the events before it (the serial state owner of SQL.md).

use crate::merge::MergeDef;
use crate::sql::{Job, TableDef};
use crate::state::{self, StateStore};
use anyhow::{Result, anyhow, bail};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, new_null_array};
use datafusion::arrow::compute::{concat_batches, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, JoinType, LogicalPlan};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use std::collections::BTreeSet;
use std::sync::Arc;

/// A stream joined with a state table on the table's whole primary key.
struct Lookup {
    table: TableDef,
    /// Values of the primary-key columns, evaluated on the stream row.
    key: Vec<Arc<dyn PhysicalExpr>>,
    /// The state-table columns the join emits, in order.
    columns: Vec<usize>,
    /// Conditions DataFusion pushed onto the state-table side, over those columns.
    /// A stored row that fails them counts as no match.
    filters: Vec<Arc<dyn PhysicalExpr>>,
    filter_schema: SchemaRef,
    inner: bool,
    schema: SchemaRef,
}

enum Op {
    Filter(Arc<dyn PhysicalExpr>),
    Project {
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        schema: SchemaRef,
    },
    Lookup(Lookup),
    Merge(Arc<MergeDef>),
}

impl Op {
    fn stateful(&self) -> bool {
        matches!(self, Op::Lookup(_) | Op::Merge(_))
    }
}

/// The operators between one source table and one sink table.
pub struct Pipeline {
    pub source: String,
    pub sink: String,
    ops: Vec<Op>,
    not_null: Vec<(usize, String)>,
}

/// What a pipeline reads from the job's tables while being built.
struct Builder<'a> {
    state: &'a SessionState,
    job: &'a Job,
    /// State tables and MERGE views the pipeline uses.
    used: BTreeSet<String>,
}

impl Pipeline {
    /// Build the pipeline for `INSERT INTO sink <plan>`. Returns it with the names of
    /// the state tables and MERGE views it uses.
    pub fn build(
        state: &SessionState,
        job: &Job,
        plan: &LogicalPlan,
        sink: &TableDef,
    ) -> Result<(Self, BTreeSet<String>)> {
        let mut builder = Builder {
            state,
            job,
            used: BTreeSet::new(),
        };
        let mut ops = Vec::new();
        let source = builder.build(plan, &mut ops)?;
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
        let pipeline = Pipeline {
            source,
            sink: sink.name.clone(),
            ops,
            not_null,
        };
        Ok((pipeline, builder.used))
    }

    /// Run one input batch through the pipeline.
    pub fn process(&self, batch: &RecordBatch, store: &mut StateStore) -> Result<RecordBatch> {
        let split = self.ops.iter().position(Op::stateful).unwrap_or(self.ops.len());
        let mut batch = batch.clone();
        let last = self.ops.len() - 1;
        for (i, op) in self.ops[..split].iter().enumerate() {
            batch = self.run(op, batch, store, i == last)?;
        }
        if split == self.ops.len() {
            return Ok(batch);
        }
        // One row at a time through the stateful part, in input order. Known shortcoming:
        // this costs throughput (Arcstream's identity job runs about 10,000 events/s);
        // batching rows whose keys do not collide would be the next step if it matters.
        let schema = self.output_schema();
        let mut out = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let mut one = batch.slice(row, 1);
            for (i, op) in self.ops.iter().enumerate().skip(split) {
                one = self.run(op, one, store, i == last)?;
                if one.num_rows() == 0 {
                    break;
                }
            }
            if one.num_rows() > 0 {
                out.push(one);
            }
        }
        Ok(concat_batches(&schema, &out)?)
    }

    fn output_schema(&self) -> SchemaRef {
        match self.ops.last() {
            Some(Op::Project { schema, .. }) => schema.clone(),
            _ => unreachable!("a pipeline ends with the sink projection"),
        }
    }

    /// Run one operator. `last` marks the sink projection, where NOT NULL is checked.
    fn run(&self, op: &Op, batch: RecordBatch, store: &mut StateStore, last: bool) -> Result<RecordBatch> {
        Ok(match op {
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
                if last {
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
            Op::Lookup(lookup) => lookup.run(&batch, store)?,
            Op::Merge(merge) => merge.apply(&batch, store)?,
        })
    }
}

impl Lookup {
    /// Join one row with the stored row of its key.
    fn run(&self, batch: &RecordBatch, store: &StateStore) -> Result<RecordBatch> {
        let types: Vec<DataType> = self
            .table
            .schema
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        // The key as the primary key's types, so an INT stream column matches a BIGINT key.
        let pk = self.table.primary_key.as_ref().unwrap();
        let key = self
            .key
            .iter()
            .zip(pk)
            .map(|(e, i)| ScalarValue::try_from_array(&e.evaluate(batch)?.into_array(1)?, 0)?.cast_to(&types[*i]))
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        // A NULL key matches nothing, as in an SQL join.
        let stored = if key.iter().any(ScalarValue::is_null) {
            None
        } else {
            store
                .get(&self.table.name, &state::encode(&key)?)?
                .map(|bytes| state::decode(&bytes, &types))
                .transpose()?
        };
        let stored = match stored {
            Some(row) if !self.filters.is_empty() => {
                let columns = self
                    .columns
                    .iter()
                    .map(|&i| row[i].to_array_of_size(1))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                let options = RecordBatchOptions::new().with_row_count(Some(1));
                let projected = RecordBatch::try_new_with_options(self.filter_schema.clone(), columns, &options)?;
                let mut keep = true;
                for filter in &self.filters {
                    let value = ScalarValue::try_from_array(&filter.evaluate(&projected)?.into_array(1)?, 0)?;
                    keep &= value == ScalarValue::Boolean(Some(true));
                }
                keep.then_some(row)
            }
            other => other,
        };
        if stored.is_none() && self.inner {
            return Ok(RecordBatch::new_empty(self.schema.clone()));
        }
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        for &i in &self.columns {
            columns.push(match &stored {
                Some(row) => row[i].to_array_of_size(1)?,
                None => new_null_array(&types[i], 1),
            });
        }
        let options = RecordBatchOptions::new().with_row_count(Some(1));
        Ok(RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &options,
        )?)
    }
}

impl Builder<'_> {
    /// Add the operators for `plan` to `ops` and return the source table it reads.
    fn build(&mut self, plan: &LogicalPlan, ops: &mut Vec<Op>) -> Result<String> {
        match plan {
            LogicalPlan::TableScan(scan) => {
                let name = scan.table_name.table().to_string();
                let full = DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?;
                let source = if let Some(merge) = self.job.merges.get(&name) {
                    // A MERGE view: its source relation, then the MERGE itself.
                    self.used.insert(name.clone());
                    self.used.insert(merge.target.name.clone());
                    let source = self.build(&merge.source_plan, ops)?;
                    ops.push(Op::Merge(merge.clone()));
                    source
                } else if self.job.tables.get(&name).is_some_and(|t| t.primary_key.is_some()) {
                    bail!("state table {name} can only be read by a key lookup join or written by MERGE");
                } else {
                    name
                };
                for filter in &scan.filters {
                    ops.push(Op::Filter(self.compile(filter, &full)?));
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
                let source = self.build(&filter.input, ops)?;
                ops.push(Op::Filter(self.compile(&filter.predicate, filter.input.schema())?));
                Ok(source)
            }
            LogicalPlan::Projection(projection) => {
                let source = self.build(&projection.input, ops)?;
                let exprs = projection
                    .expr
                    .iter()
                    .map(|e| self.compile(e, projection.input.schema()))
                    .collect::<Result<Vec<_>>>()?;
                ops.push(Op::Project {
                    exprs,
                    schema: Arc::new(projection.schema.as_arrow().clone()),
                });
                Ok(source)
            }
            LogicalPlan::SubqueryAlias(alias) => self.build(&alias.input, ops),
            LogicalPlan::Join(join) => self.lookup(join, ops),
            other => bail!("not supported yet: {}", other.display()),
        }
    }

    /// A stream LEFT or INNER JOIN a state table on its whole primary key.
    fn lookup(&mut self, join: &datafusion::logical_expr::Join, ops: &mut Vec<Op>) -> Result<String> {
        let refuse = || anyhow!("a join must be a stream LEFT or INNER JOIN a state table on its whole primary key");
        if join.filter.is_some() || !matches!(join.join_type, JoinType::Left | JoinType::Inner) {
            return Err(refuse());
        }
        // The right side is the state table, possibly aliased, possibly projected, possibly
        // with conditions DataFusion pushed onto it (for example `WHERE stream.k = 'a'`
        // implies `table.k = 'a'`).
        let mut right = join.right.as_ref();
        let mut pushed = Vec::new();
        let scan = loop {
            match right {
                LogicalPlan::SubqueryAlias(alias) => right = &alias.input,
                LogicalPlan::Filter(filter) => {
                    pushed.push((filter.predicate.clone(), filter.input.schema().clone()));
                    right = &filter.input;
                }
                LogicalPlan::TableScan(scan) => break scan,
                _ => return Err(refuse()),
            }
        };
        let name = scan.table_name.table().to_string();
        let table = self
            .job
            .tables
            .get(&name)
            .filter(|t| t.primary_key.is_some())
            .ok_or_else(refuse)?
            .clone();
        if !scan.filters.is_empty() {
            return Err(refuse());
        }
        let columns: Vec<usize> = match &scan.projection {
            Some(p) => p.clone(),
            None => (0..table.schema.fields().len()).collect(),
        };
        let filter_schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|&i| table.schema.field(i).clone())
                .collect::<Vec<_>>(),
        ));
        let filters = pushed
            .iter()
            .map(|(predicate, schema)| self.compile(predicate, schema))
            .collect::<Result<Vec<_>>>()?;
        let source = self.build(&join.left, ops)?;
        let pk = table.primary_key.clone().unwrap();
        let mut key: Vec<Option<Arc<dyn PhysicalExpr>>> = vec![None; pk.len()];
        for (left, right) in &join.on {
            let Expr::Column(column) = right else {
                return Err(refuse());
            };
            let index = table.schema.index_of(&column.name).map_err(|_| refuse())?;
            let slot = pk.iter().position(|p| *p == index).ok_or_else(refuse)?;
            if key[slot].is_some() {
                return Err(refuse());
            }
            key[slot] = Some(self.compile(left, join.left.schema())?);
        }
        let key = key.into_iter().collect::<Option<Vec<_>>>().ok_or_else(refuse)?;
        self.used.insert(name);
        ops.push(Op::Lookup(Lookup {
            table,
            key,
            columns,
            filters,
            filter_schema,
            inner: join.join_type == JoinType::Inner,
            schema: Arc::new(join.schema.as_arrow().clone()),
        }));
        Ok(source)
    }

    /// Compile a SQL expression with DataFusion.
    ///
    /// Expressions follow DataFusion's semantics. Known differences from SQL.md, which asks
    /// for Flink's semantics, kept deliberately to stay simple:
    /// - Integer overflow raises an error; Flink wraps around.
    /// - A select list may not repeat an output name (`SELECT a, a`); alias one of them.
    ///   Flink renames the duplicate.
    /// - In state-table keys `-0.0` and `0.0` differ and `NaN` equals `NaN`, as DataFusion compares them.
    fn compile(&self, expr: &Expr, schema: &DFSchema) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(self.state.create_physical_expr(expr.clone(), schema)?)
    }
}
