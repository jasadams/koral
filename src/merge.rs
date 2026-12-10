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
    ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray, StructArray, new_null_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DFSchema, ScalarValue, TableReference};
use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, BinaryOperator, Expr, Merge, MergeAction, MergeClauseKind, MergeInsertKind, MergeUpdateKind,
    OutputClause, SelectItem, TableFactor,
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
        let compile = |expr: &Expr, schema: &DFSchema| -> Result<Arc<dyn PhysicalExpr>> {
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
            Ok(state.create_physical_expr(crate::event_time::bind(logical)?, schema)?)
        };

        // ON must equate every primary-key column with a source expression, and nothing else.
        let pk = target.primary_key.clone().unwrap();
        let mut key: Vec<Option<Arc<dyn PhysicalExpr>>> = vec![None; pk.len()];
        for condition in conjuncts(&merge.on) {
            let Expr::BinaryOp {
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
            key[slot] = Some(compile(value, &source_df).context(context("ON value must use only the source"))?);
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
            let predicate = clause.predicate.as_ref().map(|p| compile(p, &combined)).transpose()?;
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
                        exprs[index] = Some(compile(value, &combined)?);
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
                        sets.push((index, compile(&assignment.value, &combined)?));
                    }
                    Action::Update(sets)
                }
                MergeAction::Delete { .. } if matched => Action::Delete,
                MergeAction::DoNothing { .. } => Action::Nothing,
                other => bail!("{}", context(&format!("'{other}' is not allowed in this WHEN clause"))),
            };
            clauses.push(Clause {
                matched,
                predicate,
                action,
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
            let Expr::Identifier(ident) = expr else {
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
            returning,
            schema: Arc::new(Schema::new(fields)),
            uses_event_time: uses_event_time.get(),
            timed,
            definition,
        })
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

    /// Apply the MERGE to one input row (a one-row batch of the source relation)
    /// and return the view's one output row.
    /// `times` is the row's event time, when its source declares one.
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
        let table = &self.target.name;
        let target_types: Vec<DataType> = self
            .target
            .schema
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        // The key as the primary key's types, so an INT source matches a BIGINT key.
        let pk = self.target.primary_key.as_ref().unwrap();
        // A value that changes when converted (1.5 into a BIGINT key) equals no stored key,
        // just as `1.5 = 1` is false; it must not be truncated onto another row.
        let mut exact = true;
        let mut key = Vec::with_capacity(pk.len());
        for (e, i) in self.key.iter().zip(pk) {
            let value = ScalarValue::try_from_array(&e.evaluate(source)?.into_array(1)?, 0)?;
            let converted = value.cast_to(&target_types[*i])?;
            exact &= converted.cast_to(&value.data_type()).ok().as_ref() == Some(&value);
            key.push(converted);
        }
        // A NULL key matches no row, as `=` with NULL is never true.
        let stored = if !exact || key.iter().any(ScalarValue::is_null) {
            None
        } else {
            store
                .get(table, &state::encode(&key)?)?
                .map(|bytes| state::decode(&bytes, &target_types))
                .transpose()?
        };

        // Evaluate over (source columns, target columns or NULLs).
        let mut columns: Vec<ArrayRef> = source.columns().to_vec();
        for (i, data_type) in target_types.iter().enumerate() {
            columns.push(match &stored {
                Some(row) => row[i].to_array_of_size(1)?,
                None => new_null_array(data_type, 1),
            });
        }
        let options = RecordBatchOptions::new().with_row_count(Some(1));
        let eval = RecordBatch::try_new_with_options(self.eval_schema.clone(), columns, &options)?;
        let value = |e: &Arc<dyn PhysicalExpr>| -> Result<ScalarValue> {
            Ok(ScalarValue::try_from_array(&e.evaluate(&eval)?.into_array(1)?, 0)?)
        };

        let mut action = "none";
        let mut new = stored.clone();
        for clause in &self.clauses {
            if clause.matched != stored.is_some() {
                continue;
            }
            if let Some(p) = &clause.predicate
                && value(p)? != ScalarValue::Boolean(Some(true))
            {
                continue;
            }
            match &clause.action {
                Action::Insert(exprs) => {
                    let mut row = Vec::with_capacity(exprs.len());
                    for (expr, data_type) in exprs.iter().zip(&target_types) {
                        row.push(match expr {
                            Some(e) => value(e)?.cast_to(data_type)?,
                            None => ScalarValue::try_from(data_type)?,
                        });
                    }
                    action = "insert";
                    new = Some(row);
                }
                Action::Update(sets) => {
                    let mut row = stored.clone().unwrap();
                    for (index, e) in sets {
                        row[*index] = value(e)?.cast_to(&target_types[*index])?;
                    }
                    action = "update";
                    new = Some(row);
                }
                Action::Delete => {
                    action = "delete";
                    new = None;
                }
                Action::Nothing => {}
            }
            break;
        }

        if action != "none" {
            match &new {
                Some(row) => {
                    for (field, v) in self.target.schema.fields().iter().zip(row) {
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
                        .map(|i| row[*i].clone())
                        .collect();
                    if action == "insert" && (pk != key || !exact) {
                        bail!(
                            "MERGE view {}: an inserted row's primary key must equal the ON key",
                            self.name
                        );
                    }
                    store.put(table, state::encode(&key)?, Some(state::encode(row)?));
                }
                None => store.put(table, state::encode(&key)?, None),
            }
        }

        let old = if action == "insert" { None } else { stored.clone() };
        let target_fields = nullable(self.target.schema.fields());
        let row_struct = |row: &Option<Vec<ScalarValue>>| -> Result<ArrayRef> {
            let children = match row {
                Some(values) => values
                    .iter()
                    .map(|v| v.to_array_of_size(1))
                    .collect::<datafusion::common::Result<Vec<_>>>()?,
                None => target_fields.iter().map(|f| new_null_array(f.data_type(), 1)).collect(),
            };
            let nulls = NullBuffer::from(vec![row.is_some()]);
            Ok(Arc::new(StructArray::try_new(
                target_fields.clone(),
                children,
                Some(nulls),
            )?))
        };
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
                Returned::Action => Arc::new(StringArray::from(vec![action])),
            });
        }
        Ok(RecordBatch::try_new_with_options(self.schema.clone(), out, &options)?)
    }
}

fn conjuncts(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let mut out = conjuncts(left);
            out.extend(conjuncts(right));
            out
        }
        Expr::Nested(inner) => conjuncts(inner),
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

fn target_column(expr: &Expr, alias: &str) -> Option<String> {
    match expr {
        Expr::CompoundIdentifier(parts) if parts.len() == 2 && crate::sql::ident(&parts[0]) == alias => {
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
