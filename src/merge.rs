//! `CREATE VIEW v AS MERGE INTO state_table ... RETURNING source, old, new, action`.
//!
//! A MERGE view applies one primary-key-addressed update to a state table for
//! every input row, in input order, and returns one output row per input row:
//! `source` is the input row, `old` the stored row before (or NULL), `new` the
//! stored row after (or NULL), and `action` one of `insert`, `update`, `delete`
//! or `none`. With no action, `old` and `new` are both the unchanged stored row,
//! or both NULL when there is none.

use crate::sql::TableDef;
use crate::state::{self, StateStore};
use anyhow::{Context, Result, anyhow, bail};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, RecordBatch, RecordBatchOptions, StringArray, StructArray, UInt32Array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DFSchema, ScalarValue, TableReference};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, BinaryOperator, Expr as SqlExpr, Merge, MergeAction, MergeClauseKind, MergeInsertKind,
    MergeUpdateKind, OutputClause, SelectItem, TableFactor,
};
use std::sync::Arc;

/// What a WHEN clause does.
enum Action {
    /// New values for every target column.
    Insert(Vec<Option<Arc<dyn PhysicalExpr>>>),
    /// New values for some target columns; the rest keep their stored value.
    Update(Vec<(usize, Arc<dyn PhysicalExpr>)>),
    Delete,
    Nothing,
}

struct Clause {
    matched: bool,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    action: Action,
    logical: LogicalClause,
}

/// A WHEN clause as planned, over [`MergeDef::combined`], for what is judged before the
/// job runs.
pub(crate) struct LogicalClause {
    pub matched: bool,
    /// An `UPDATE`, not an `INSERT`, `DELETE` or `DO NOTHING`.
    pub update: bool,
    pub condition: Option<Expr>,
    /// The target columns it gives a value, with the value.
    pub writes: Vec<(usize, Expr)>,
}

/// The columns a MERGE view returns.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Returned {
    Source,
    Old,
    New,
    Action,
}

pub struct MergeDef {
    pub name: String,
    pub target: TableDef,
    /// The relation the MERGE reads, planned by DataFusion.
    pub source_plan: LogicalPlan,
    source_schema: SchemaRef,
    /// The combined (source, target) row the clauses are evaluated over.
    eval_schema: SchemaRef,
    /// For each primary-key column of the target, the source expression it equals.
    key: Vec<Arc<dyn PhysicalExpr>>,
    clauses: Vec<Clause>,
    /// The (source, target) columns as the clauses name them: the source's (and its event
    /// time, when it has one), then the target's.
    pub(crate) combined: DFSchema,
    /// The target's name in the MERGE: its alias, or the table's name.
    pub(crate) target_alias: String,
    returning: Vec<Returned>,
    /// The view's output schema.
    pub schema: SchemaRef,
    /// It calls `EVENT_TIMESTAMP()` or `EVENT_DATE()`.
    pub uses_event_time: bool,
    /// Its rows come from a source that declares event time, so they carry it.
    pub timed: bool,
    /// The MERGE as written, and the plan of the relation it reads. A pipeline stores
    /// them with its state, so a MERGE changed since is refused at restore.
    pub definition: String,
}

fn nullable(fields: &Fields) -> Fields {
    fields.iter().map(|f| f.as_ref().clone().with_nullable(true)).collect()
}

impl MergeDef {
    /// Compile `merge`, the body of view `name`.
    pub fn compile(
        name: &str,
        merge: &Merge,
        tables: &std::collections::BTreeMap<String, TableDef>,
        merges: &std::collections::BTreeMap<String, Arc<MergeDef>>,
        source_plan: LogicalPlan,
        source_alias: &str,
        state: &SessionState,
    ) -> Result<Self> {
        let context = |what: &str| format!("MERGE view {name}: {what}");
        let TableFactor::Table {
            name: target_name,
            alias,
            ..
        } = &merge.table
        else {
            bail!("{}", context("the target must be a state table"));
        };
        let target_key = crate::sql::table_name(target_name)?;
        let target = tables
            .get(&target_key)
            .filter(|t| t.primary_key.is_some())
            .ok_or_else(|| anyhow!("{}", context(&format!("{target_key} is not a state table"))))?
            .clone();
        let target_alias = alias
            .as_ref()
            .map_or(target_key.clone(), |a| crate::sql::ident(&a.name));

        let source_schema = Arc::new(source_plan.schema().as_arrow().clone());
        let target_schema = target.schema.clone();
        // Target columns are NULL when no row matches.
        let target_fields = nullable(target_schema.fields());
        // Bare references keep a quoted alias exactly as written, as DataFusion resolves it.
        let source_df =
            DFSchema::try_from_qualified_schema(TableReference::bare(source_alias.to_string()), &source_schema)?;
        // With event time, the source row carries its event time (`EVENT_TIMESTAMP()`).
        let timed = source_has_event_time(&source_plan, tables, merges);
        let source_df = if timed {
            crate::event_time::schema_with(&source_df)?
        } else {
            source_df
        };
        let combined = source_df.join(&DFSchema::try_from_qualified_schema(
            TableReference::bare(target_alias.clone()),
            &Schema::new(target_fields.clone()),
        )?)?;
        let eval_schema = Arc::new(combined.as_arrow().clone());
        let uses_event_time = std::cell::Cell::new(false);
        let compile = |expr: &SqlExpr, schema: &DFSchema| -> Result<(Expr, Arc<dyn PhysicalExpr>)> {
            let logical = state.create_logical_expr(&expr.to_string(), schema)?;
            crate::json::check(&logical)?;
            if crate::event_time::uses(&logical) {
                if !timed {
                    bail!(
                        "{}",
                        context("EVENT_TIMESTAMP() and EVENT_DATE() need the source to declare WATERMARK FOR")
                    );
                }
                uses_event_time.set(true);
            }
            let physical = state.create_physical_expr(crate::event_time::bind(logical.clone())?, schema)?;
            Ok((logical, physical))
        };

        // ON must equate every primary-key column with a source expression, and nothing else.
        let pk = target.primary_key.clone().unwrap();
        let mut key: Vec<Option<Arc<dyn PhysicalExpr>>> = vec![None; pk.len()];
        for condition in conjuncts(&merge.on) {
            let SqlExpr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = condition
            else {
                bail!("{}", context("ON must be equalities joined by AND"));
            };
            let (column, value) = match (target_column(left, &target_alias), target_column(right, &target_alias)) {
                (Some(c), None) => (c, right),
                (None, Some(c)) => (c, left),
                _ => bail!(
                    "{}",
                    context("each ON equality must compare one target column with a source value")
                ),
            };
            let index = target_schema
                .index_of(&column)
                .map_err(|_| anyhow!("{}", context(&format!("{column} is not a column of {target_key}"))))?;
            let slot = pk.iter().position(|p| *p == index).ok_or_else(|| {
                anyhow!(
                    "{}",
                    context(&format!("ON may only use primary-key columns, not {column}"))
                )
            })?;
            if key[slot].is_some() {
                bail!("{}", context(&format!("{column} appears twice in ON")));
            }
            let (_, value) = compile(value, &source_df).context(context("ON value must use only the source"))?;
            key[slot] = Some(value);
        }
        let key: Vec<_> = key
            .into_iter()
            .collect::<Option<_>>()
            .ok_or_else(|| anyhow!("{}", context("ON must cover every primary-key column")))?;

        let mut clauses = Vec::new();
        for clause in &merge.clauses {
            let matched = match clause.clause_kind {
                MergeClauseKind::Matched => true,
                MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget => false,
                MergeClauseKind::NotMatchedBySource => {
                    bail!("{}", context("WHEN NOT MATCHED BY SOURCE is not supported"))
                }
            };
            let (condition, predicate) = clause
                .predicate
                .as_ref()
                .map(|p| compile(p, &combined))
                .transpose()?
                .unzip();
            let mut writes = Vec::new();
            let action = match &clause.action {
                MergeAction::Insert(insert) if !matched => {
                    if insert.insert_predicate.is_some() {
                        bail!("{}", context("INSERT ... WHERE is not supported"));
                    }
                    let MergeInsertKind::Values(values) = &insert.kind else {
                        bail!("{}", context("INSERT needs VALUES"));
                    };
                    let [row] = values.rows.as_slice() else {
                        bail!("{}", context("INSERT VALUES must be one row"));
                    };
                    let columns: Vec<String> = if insert.columns.is_empty() {
                        target_schema.fields().iter().map(|f| f.name().clone()).collect()
                    } else {
                        insert
                            .columns
                            .iter()
                            .map(|c| column_name(c, &target_alias))
                            .collect::<Option<_>>()
                            .ok_or_else(|| anyhow!("{}", context("INSERT columns must be target columns")))?
                    };
                    if columns.len() != row.content.len() {
                        bail!("{}", context("INSERT has a different number of columns and values"));
                    }
                    let mut exprs = vec![None; target_schema.fields().len()];
                    for (column, value) in columns.iter().zip(&row.content) {
                        let index = target_schema.index_of(column).map_err(|_| {
                            anyhow!("{}", context(&format!("{column} is not a column of {target_key}")))
                        })?;
                        let (logical, value) = compile(value, &combined)?;
                        writes.push((index, logical));
                        exprs[index] = Some(value);
                    }
                    Action::Insert(exprs)
                }
                MergeAction::Update(update) if matched => {
                    if update.update_predicate.is_some() || update.delete_predicate.is_some() {
                        bail!("{}", context("UPDATE ... WHERE / DELETE WHERE is not supported"));
                    }
                    let MergeUpdateKind::Set(assignments) = &update.kind else {
                        bail!("{}", context("UPDATE needs SET"));
                    };
                    let mut sets = Vec::new();
                    for assignment in assignments {
                        let AssignmentTarget::ColumnName(column) = &assignment.target else {
                            bail!("{}", context("UPDATE SET must assign single columns"));
                        };
                        let column = column_name(column, &target_alias).ok_or_else(|| {
                            anyhow!("{}", context(&format!("UPDATE SET {column}: not a target column")))
                        })?;
                        let index = target_schema.index_of(&column).map_err(|_| {
                            anyhow!("{}", context(&format!("{column} is not a column of {target_key}")))
                        })?;
                        if pk.contains(&index) {
                            bail!(
                                "{}",
                                context(&format!("UPDATE may not change primary-key column {column}"))
                            );
                        }
                        let (logical, value) = compile(&assignment.value, &combined)?;
                        writes.push((index, logical));
                        sets.push((index, value));
                    }
                    Action::Update(sets)
                }
                MergeAction::Delete { .. } if matched => Action::Delete,
                MergeAction::DoNothing { .. } => Action::Nothing,
                other => bail!("{}", context(&format!("'{other}' is not allowed in this WHEN clause"))),
            };
            let logical = LogicalClause {
                matched,
                update: matches!(action, Action::Update(_)),
                condition,
                writes,
            };
            clauses.push(Clause {
                matched,
                predicate,
                action,
                logical,
            });
        }

        let Some(OutputClause::Returning { select_items, .. }) = &merge.output else {
            bail!("{}", context("a MERGE view needs RETURNING"));
        };
        let mut returning = Vec::new();
        let mut fields = Vec::new();
        for item in select_items {
            let (expr, alias) = match item {
                SelectItem::UnnamedExpr(e) => (e, None),
                SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
                other => bail!("{}", context(&format!("RETURNING {other} is not supported"))),
            };
            let SqlExpr::Identifier(ident) = expr else {
                bail!("{}", context("RETURNING may list only source, old, new and action"));
            };
            let (kind, field) = match ident.value.to_lowercase().as_str() {
                "source" => (Returned::Source, DataType::Struct(source_schema.fields().clone())),
                "old" => (Returned::Old, DataType::Struct(target_fields.clone())),
                "new" => (Returned::New, DataType::Struct(target_fields.clone())),
                "action" => (Returned::Action, DataType::Utf8),
                other => bail!("{}", context(&format!("RETURNING {other} is not supported"))),
            };
            let nullable = matches!(kind, Returned::Old | Returned::New);
            let name = alias.unwrap_or_else(|| ident.value.to_lowercase());
            fields.push(Field::new(name, field, nullable));
            returning.push(kind);
        }

        let definition = format!("{merge}\n{}", source_plan.display_indent_schema());
        Ok(MergeDef {
            name: name.to_string(),
            target,
            source_plan,
            source_schema,
            eval_schema,
            key,
            clauses,
            combined,
            target_alias,
            returning,
            schema: Arc::new(Schema::new(fields)),
            uses_event_time: uses_event_time.get(),
            timed,
            definition,
        })
    }

    /// The WHEN clauses as planned, in order.
    pub(crate) fn logical_clauses(&self) -> impl Iterator<Item = &LogicalClause> {
        self.clauses.iter().map(|c| &c.logical)
    }

    /// For each primary-key column of the target, the column of the source relation that
    /// its `ON` equality names, when the value is a plain column (not an expression).
    pub fn key_columns(&self) -> Vec<Option<usize>> {
        use datafusion::physical_expr::expressions::Column;
        self.key
            .iter()
            .map(|e| e.downcast_ref::<Column>().map(Column::index))
            .collect()
    }

    /// The target's column types, which its keys and rows are encoded in.
    fn target_types(&self) -> Vec<DataType> {
        self.target
            .schema
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect()
    }

    /// The `ON` key of each row of `source` (with its event time appended, when its
    /// source declares one), as the primary key's types, which `exprs` compute. `exprs`
    /// are this MERGE's own, or the same over a batch's columns where they came from.
    fn row_keys(&self, exprs: &[Arc<dyn PhysicalExpr>], source: &RecordBatch) -> Result<Vec<RowKey>> {
        let n = source.num_rows();
        let types = self.target_types();
        // The key as the primary key's types, so an INT source matches a BIGINT key.
        let pk = self.target.primary_key.as_ref().unwrap();
        let columns = exprs
            .iter()
            .map(|e| Ok(e.evaluate(source)?.into_array(n)?))
            .collect::<Result<Vec<ArrayRef>>>()?;
        (0..n)
            .map(|row| {
                // A value that changes when converted (1.5 into a BIGINT key) equals no
                // stored key, just as `1.5 = 1` is false; it must not be truncated onto
                // another row.
                let mut exact = true;
                let mut values = Vec::with_capacity(pk.len());
                for (column, i) in columns.iter().zip(pk) {
                    let value = ScalarValue::try_from_array(column, row)?;
                    let converted = value.cast_to(&types[*i])?;
                    exact &= converted.cast_to(&value.data_type()).ok().as_ref() == Some(&value);
                    values.push(converted);
                }
                Ok(RowKey { values, exact })
            })
            .collect()
    }

    /// The stored key each row of `source` reads and writes, or `None` for a row that
    /// matches no stored row (a NULL key, or one that changes when converted).
    pub fn touched_keys(&self, exprs: &[Arc<dyn PhysicalExpr>], source: &RecordBatch) -> Result<Vec<Option<Vec<u8>>>> {
        self.row_keys(exprs, source)?
            .iter()
            .map(|key| key.matches().then(|| state::encode(&key.values)).transpose())
            .collect()
    }

    /// Apply the MERGE to each row of `source` (a batch of the source relation) and
    /// return one output row for each.
    ///
    /// The rows must have distinct keys (see [`Self::touched_keys`]): then each row's
    /// result is the one it would have had applied alone, and one at a time, in any
    /// order. A row whose key matches no stored row (a NULL key) is the one exception, as
    /// it reads and writes nothing. `times` are the rows' event times, when their source
    /// declares one.
    pub fn apply(
        &self,
        source: &RecordBatch,
        times: Option<&Int64Array>,
        store: &mut StateStore,
    ) -> Result<RecordBatch> {
        let with_time;
        let source = match times {
            Some(times) if self.timed => {
                with_time = crate::event_time::batch_with(source, times)?;
                &with_time
            }
            _ => source,
        };
        let n = source.num_rows();
        let table = &self.target.name;
        let target_types = self.target_types();
        let keys = self.row_keys(&self.key, source)?;
        // A NULL key matches no row, as `=` with NULL is never true.
        let matching: Vec<usize> = (0..n).filter(|&row| keys[row].matches()).collect();
        let encoded = matching
            .iter()
            .map(|&row| state::encode(&keys[row].values))
            .collect::<Result<Vec<_>>>()?;
        let mut stored: Vec<Option<Vec<ScalarValue>>> = vec![None; n];
        for (row, bytes) in matching.into_iter().zip(store.get_many(table, &encoded)?) {
            stored[row] = bytes.map(|bytes| state::decode(&bytes, &target_types)).transpose()?;
        }

        // Evaluate over (source columns, target columns or NULLs).
        let mut columns: Vec<ArrayRef> = source.columns().to_vec();
        for (i, data_type) in target_types.iter().enumerate() {
            let null = ScalarValue::try_from(data_type)?;
            columns.push(ScalarValue::iter_to_array(
                stored
                    .iter()
                    .map(|row| row.as_ref().map_or(null.clone(), |row| row[i].clone())),
            )?);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(n));
        let eval = RecordBatch::try_new_with_options(self.eval_schema.clone(), columns, &options)?;
        // The rows of `eval` that a clause is evaluated on: only those a row-by-row run
        // would evaluate it on, since an expression may fail on a row that never reaches it.
        let rows_of = |rows: &[usize]| -> Result<RecordBatch> {
            let indices = UInt32Array::from(rows.iter().map(|&r| r as u32).collect::<Vec<_>>());
            Ok(take_record_batch(&eval, &indices)?)
        };

        // The first clause of each row that applies to it.
        let mut chosen: Vec<Option<usize>> = vec![None; n];
        for (c, clause) in self.clauses.iter().enumerate() {
            let candidates: Vec<usize> = (0..n)
                .filter(|&row| chosen[row].is_none() && clause.matched == stored[row].is_some())
                .collect();
            if candidates.is_empty() {
                continue;
            }
            let passing = match &clause.predicate {
                None => candidates,
                Some(predicate) => {
                    let value = predicate
                        .evaluate(&rows_of(&candidates)?)?
                        .into_array(candidates.len())?;
                    // Only TRUE applies the clause: FALSE and NULL do not.
                    let value = value.as_boolean_opt();
                    candidates
                        .into_iter()
                        .enumerate()
                        .filter(|(k, _)| value.is_some_and(|v| v.is_valid(*k) && v.value(*k)))
                        .map(|(_, row)| row)
                        .collect()
                }
            };
            for row in passing {
                chosen[row] = Some(c);
            }
        }

        let mut actions = vec!["none"; n];
        let mut new = stored.clone();
        for (c, clause) in self.clauses.iter().enumerate() {
            let rows: Vec<usize> = (0..n).filter(|&row| chosen[row] == Some(c)).collect();
            if rows.is_empty() {
                continue;
            }
            // The value of each expression for each of `rows`, as the type of its column.
            let values = |exprs: Vec<(&Arc<dyn PhysicalExpr>, &DataType)>| -> Result<Vec<Vec<ScalarValue>>> {
                let batch = rows_of(&rows)?;
                exprs
                    .into_iter()
                    .map(|(e, data_type)| {
                        let array = e.evaluate(&batch)?.into_array(rows.len())?;
                        (0..rows.len())
                            .map(|k| Ok(ScalarValue::try_from_array(&array, k)?.cast_to(data_type)?))
                            .collect()
                    })
                    .collect()
            };
            match &clause.action {
                Action::Insert(exprs) => {
                    let given: Vec<(usize, &Arc<dyn PhysicalExpr>)> = exprs
                        .iter()
                        .enumerate()
                        .filter_map(|(i, e)| e.as_ref().map(|e| (i, e)))
                        .collect();
                    let computed = values(given.iter().map(|&(i, e)| (e, &target_types[i])).collect())?;
                    for (k, &row) in rows.iter().enumerate() {
                        let mut inserted = Vec::with_capacity(exprs.len());
                        for (i, data_type) in target_types.iter().enumerate() {
                            inserted.push(match given.iter().position(|&(g, _)| g == i) {
                                Some(slot) => computed[slot][k].clone(),
                                None => ScalarValue::try_from(data_type)?,
                            });
                        }
                        actions[row] = "insert";
                        new[row] = Some(inserted);
                    }
                }
                Action::Update(sets) => {
                    let computed = values(sets.iter().map(|(i, e)| (e, &target_types[*i])).collect())?;
                    for (k, &row) in rows.iter().enumerate() {
                        let mut updated = stored[row].clone().unwrap();
                        for (slot, (index, _)) in sets.iter().enumerate() {
                            updated[*index] = computed[slot][k].clone();
                        }
                        actions[row] = "update";
                        new[row] = Some(updated);
                    }
                }
                Action::Delete => {
                    for &row in &rows {
                        actions[row] = "delete";
                        new[row] = None;
                    }
                }
                Action::Nothing => {}
            }
        }

        for row in 0..n {
            if actions[row] == "none" {
                continue;
            }
            let key = &keys[row];
            match &new[row] {
                Some(values) => {
                    for (field, v) in self.target.schema.fields().iter().zip(values) {
                        if !field.is_nullable() && v.is_null() {
                            bail!(
                                "MERGE view {}: column {} of {table} is NOT NULL",
                                self.name,
                                field.name()
                            );
                        }
                    }
                    let pk: Vec<ScalarValue> = self
                        .target
                        .primary_key
                        .as_ref()
                        .unwrap()
                        .iter()
                        .map(|i| values[*i].clone())
                        .collect();
                    if actions[row] == "insert" && (pk != key.values || !key.exact) {
                        bail!(
                            "MERGE view {}: an inserted row's primary key must equal the ON key",
                            self.name
                        );
                    }
                    store.put(table, state::encode(&key.values)?, Some(state::encode(values)?));
                }
                None => store.put(table, state::encode(&key.values)?, None),
            }
        }

        let target_fields = nullable(self.target.schema.fields());
        let row_struct = |rows: &[Option<Vec<ScalarValue>>]| -> Result<ArrayRef> {
            let children = target_types
                .iter()
                .enumerate()
                .map(|(i, data_type)| {
                    let null = ScalarValue::try_from(data_type)?;
                    Ok(ScalarValue::iter_to_array(
                        rows.iter()
                            .map(|row| row.as_ref().map_or(null.clone(), |row| row[i].clone())),
                    )?)
                })
                .collect::<Result<Vec<ArrayRef>>>()?;
            let nulls = NullBuffer::from(rows.iter().map(Option::is_some).collect::<Vec<_>>());
            Ok(Arc::new(StructArray::try_new(
                target_fields.clone(),
                children,
                Some(nulls),
            )?))
        };
        // What was stored before: nothing, for a row that was inserted.
        let old: Vec<Option<Vec<ScalarValue>>> = (0..n)
            .map(|row| {
                if actions[row] == "insert" {
                    None
                } else {
                    stored[row].clone()
                }
            })
            .collect();
        let mut out: Vec<ArrayRef> = Vec::new();
        for kind in &self.returning {
            out.push(match kind {
                Returned::Source => Arc::new(StructArray::try_new(
                    self.source_schema.fields().clone(),
                    // Without the appended event time.
                    source.columns()[..self.source_schema.fields().len()].to_vec(),
                    None,
                )?),
                Returned::Old => row_struct(&old)?,
                Returned::New => row_struct(&new)?,
                Returned::Action => Arc::new(StringArray::from(actions.clone())),
            });
        }
        Ok(RecordBatch::try_new_with_options(self.schema.clone(), out, &options)?)
    }

    /// The expressions of the `ON` key, over the source relation's columns (and its event
    /// time, which follows them), in primary-key order.
    pub fn key_exprs(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.key
    }

    /// The names of the source relation's columns.
    pub fn source_names(&self) -> Vec<String> {
        self.source_schema.fields().iter().map(|f| f.name().clone()).collect()
    }

    /// For each column the view returns, whether it is `source`.
    pub fn returns_source(&self) -> Vec<bool> {
        self.returning.iter().map(|r| *r == Returned::Source).collect()
    }

    /// The number of columns of the relation the MERGE reads.
    pub fn source_width(&self) -> usize {
        self.source_schema.fields().len()
    }
}

/// A row's `ON` key, as the target's primary-key types.
struct RowKey {
    values: Vec<ScalarValue>,
    /// No value changed when converted to those types.
    exact: bool,
}

impl RowKey {
    /// Whether the key can match a stored row: it holds no NULL and changed no value.
    fn matches(&self) -> bool {
        self.exact && !self.values.iter().any(ScalarValue::is_null)
    }
}

fn conjuncts(expr: &SqlExpr) -> Vec<&SqlExpr> {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let mut out = conjuncts(left);
            out.extend(conjuncts(right));
            out
        }
        SqlExpr::Nested(inner) => conjuncts(inner),
        other => vec![other],
    }
}

/// `alias.column` naming a target column.
/// A column name that is bare or qualified by the target alias.
fn column_name(name: &datafusion::sql::sqlparser::ast::ObjectName, alias: &str) -> Option<String> {
    let parts: Vec<String> = name
        .0
        .iter()
        .map(|p| p.as_ident().map(crate::sql::ident))
        .collect::<Option<_>>()?;
    match parts.as_slice() {
        [column] => Some(column.clone()),
        [qualifier, column] if qualifier == alias => Some(column.clone()),
        _ => None,
    }
}

fn target_column(expr: &SqlExpr, alias: &str) -> Option<String> {
    match expr {
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 && crate::sql::ident(&parts[0]) == alias => {
            Some(crate::sql::ident(&parts[1]))
        }
        _ => None,
    }
}

/// Whether the relation a MERGE reads comes from a source that declares event time,
/// directly or through another MERGE view.
fn source_has_event_time(
    plan: &LogicalPlan,
    tables: &std::collections::BTreeMap<String, TableDef>,
    merges: &std::collections::BTreeMap<String, Arc<MergeDef>>,
) -> bool {
    let mut timed = false;
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            let name = scan.table_name.table();
            timed |=
                tables.get(name).is_some_and(|t| t.event_time.is_some()) || merges.get(name).is_some_and(|m| m.timed);
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })
    .expect("visiting a plan does not fail");
    timed
}
