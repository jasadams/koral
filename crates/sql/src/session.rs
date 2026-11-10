use crate::bind::{Scope, bind};
use crate::catalog::{Catalog, CatalogTable};
use crate::error::SqlError;
use crate::job_plan::JobPlan;
use crate::script::{InsertSelect, Statement, parse_script};
use koral_plan::{
    BindingRegistry, CalcNode, OperatorGraph, ProjectedColumn, SchemaMapping, TableDeclaration,
    WatermarkAssignerNode,
};
use std::sync::Arc;

/// One SQL session: a frozen connector registry and the catalog of temporary tables.
///
/// A script is one job. [`Session::plan_job`] runs its statements in order against a copy
/// of the catalog, and keeps that copy only when the whole script planned.
pub struct Session {
    registry: Arc<BindingRegistry>,
    catalog: Catalog,
    source_idle_timeout_millis: u64,
}

impl Session {
    pub fn new(registry: Arc<BindingRegistry>) -> Self {
        Self {
            registry,
            catalog: Catalog::default(),
            source_idle_timeout_millis: 0,
        }
    }

    /// Flink's `table.exec.source.idle-timeout`: a source that sends nothing for this long is
    /// marked idle by the watermark assigner. The default, zero, turns idleness off.
    pub fn with_source_idle_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.source_idle_timeout_millis = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        self
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Plans a script of `CREATE TEMPORARY TABLE` statements and exactly one
    /// `INSERT INTO ... SELECT` into the operator graph of that job. A table exists from
    /// its statement onwards. A script that fails changes nothing in the session.
    pub fn plan_job(&mut self, script: &str) -> Result<JobPlan, SqlError> {
        let statements = parse_script(script)?;
        // A script is one job: say so before any statement is bound.
        let inserts = statements
            .iter()
            .filter(|statement| matches!(statement, Statement::InsertSelect(_)))
            .count();
        if inserts > 1 {
            return Err(SqlError::MultipleInserts);
        }
        let mut catalog = self.catalog.clone();
        let mut plan = None;
        for statement in statements {
            match statement {
                Statement::CreateTemporaryTable(table) => catalog.create(*table)?,
                Statement::InsertSelect(insert) => {
                    plan = Some(self.bind(&catalog, &insert)?);
                }
            }
        }
        let plan = plan.ok_or(SqlError::NoInsert)?;
        self.catalog = catalog;
        Ok(plan)
    }

    fn bind(&self, catalog: &Catalog, insert: &InsertSelect) -> Result<JobPlan, SqlError> {
        let source_table = table(catalog, &insert.source)?;
        let sink = table(catalog, &insert.target)?;
        // Without an alias the table's own name qualifies its columns.
        let qualifier = insert.source_alias.as_deref().unwrap_or(&insert.source);
        let scope = Scope {
            schema: &source_table.schema,
            qualifier,
        };
        let mut projection = Vec::with_capacity(insert.items.len());
        for (position, item) in insert.items.iter().enumerate() {
            let expr = bind(&item.expr, &scope)?;
            // Flink names an unnamed expression `EXPR$<position>`; a column keeps its name.
            let name = match (&item.alias, expr.as_column()) {
                (Some(alias), _) => alias.clone(),
                (None, Some(index)) => source_table.schema.arrow().field(index).name().clone(),
                (None, None) => format!("EXPR${position}"),
            };
            projection.push(ProjectedColumn::new(name, expr));
        }
        let condition = insert
            .selection
            .as_ref()
            .map(|selection| bind(selection, &scope))
            .transpose()?;
        let source = self.registry.resolve_source(&declaration(source_table)?)?;
        let sink = self.registry.resolve_sink(&declaration(sink)?)?;
        let watermark = source_table.watermark.as_ref().map(|spec| {
            WatermarkAssignerNode::new(
                source.schema().clone(),
                spec.rowtime_index,
                spec.expression.clone(),
                self.source_idle_timeout_millis,
            )
        });
        let calc = CalcNode::new(source.schema().clone(), projection, condition)?;
        let mut graph = OperatorGraph::builder();
        let source = graph.add_source(source);
        // Flink's route for a source without watermark push-down: the assigner follows the scan.
        let source = match watermark {
            Some(assigner) => graph.add_watermark_assigner(source, assigner?)?,
            None => source,
        };
        let calc = graph.add_calc(source, calc)?;
        graph.add_sink(calc, sink)?;
        let graph = graph.build()?;
        JobPlan::from_graph(graph)
    }
}

fn table<'a>(catalog: &'a Catalog, name: &str) -> Result<&'a CatalogTable, SqlError> {
    catalog.get(name).ok_or_else(|| SqlError::UnknownTable {
        table: name.to_owned(),
    })
}

/// Columns map to the external fields of their own names.
fn declaration(table: &CatalogTable) -> Result<TableDeclaration, SqlError> {
    let mapping = SchemaMapping::by_name(&table.schema)?;
    Ok(TableDeclaration::new(
        table.identifier.clone(),
        table.schema.clone(),
        table.options.clone(),
    )?
    .with_mapping(mapping)?)
}
