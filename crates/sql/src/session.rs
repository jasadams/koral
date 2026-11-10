use crate::bind::{Scope, bind};
use crate::catalog::{Catalog, CatalogTable};
use crate::error::SqlError;
use crate::job_plan::JobPlan;
use crate::script::{InsertSelect, Statement, parse_script};
use koral_plan::{
    BindingRegistry, CalcNode, OperatorGraph, ProjectedColumn, SchemaMapping, TableDeclaration,
};
use std::sync::Arc;

/// One SQL session: a frozen connector registry and the catalog of temporary tables.
///
/// A script is one job. [`Session::plan_job`] runs its statements in order against a copy
/// of the catalog, and keeps that copy only when the whole script planned.
pub struct Session {
    registry: Arc<BindingRegistry>,
    catalog: Catalog,
}

impl Session {
    pub fn new(registry: Arc<BindingRegistry>) -> Self {
        Self {
            registry,
            catalog: Catalog::default(),
        }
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
                Statement::CreateTemporaryTable(table) => catalog.create(table)?,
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
        let source = table(catalog, &insert.source)?;
        let sink = table(catalog, &insert.target)?;
        // Without an alias the table's own name qualifies its columns.
        let qualifier = insert.source_alias.as_deref().unwrap_or(&insert.source);
        let scope = Scope {
            schema: &source.schema,
            qualifier,
        };
        let mut projection = Vec::with_capacity(insert.items.len());
        for (position, item) in insert.items.iter().enumerate() {
            let expr = bind(&item.expr, &scope)?;
            // Flink names an unnamed expression `EXPR$<position>`; a column keeps its name.
            let name = match (&item.alias, expr.as_column()) {
                (Some(alias), _) => alias.clone(),
                (None, Some(index)) => source.schema.arrow().field(index).name().clone(),
                (None, None) => format!("EXPR${position}"),
            };
            projection.push(ProjectedColumn::new(name, expr));
        }
        let condition = insert
            .selection
            .as_ref()
            .map(|selection| bind(selection, &scope))
            .transpose()?;
        let source = self.registry.resolve_source(&declaration(source)?)?;
        let sink = self.registry.resolve_sink(&declaration(sink)?)?;
        let calc = CalcNode::new(source.schema().clone(), projection, condition)?;
        let mut graph = OperatorGraph::builder();
        let source = graph.add_source(source);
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
