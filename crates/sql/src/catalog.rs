use crate::bind::{Scope, bind};
use crate::error::SqlError;
use crate::script::CreateTemporaryTable;
use arrow_schema::{Field, Schema};
use koral_plan::{Expr, PlanError, WatermarkAssignerNode};
use koral_table_factory::{DataType, ObjectIdentifier};
use koral_types::{BoundSchema, FieldId};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The catalog and database of every session table: Flink's defaults.
pub const DEFAULT_CATALOG: &str = "default_catalog";
pub const DEFAULT_DATABASE: &str = "default_database";

/// A table of the session catalog.
#[derive(Clone, Debug)]
pub struct CatalogTable {
    pub identifier: ObjectIdentifier,
    /// The columns, each with a [`FieldId`] that is its 1-based position, so a table's
    /// schema does not depend on the rest of the script.
    pub schema: DataType,
    pub options: BTreeMap<String, String>,
    /// The `WATERMARK FOR` declaration, bound against the table's own columns.
    pub watermark: Option<WatermarkSpec>,
}

/// `WATERMARK FOR <rowtime> AS <expression>` of a table, bound: Flink's `WatermarkSpec` after
/// the schema resolver (`DefaultSchemaResolver`) has checked it.
#[derive(Clone, Debug)]
pub struct WatermarkSpec {
    /// The rowtime column.
    pub rowtime_index: usize,
    pub expression: Expr,
}

/// The temporary tables of one session. Names are exact: case counts.
#[derive(Clone, Debug, Default)]
pub struct Catalog {
    tables: BTreeMap<String, CatalogTable>,
}

impl Catalog {
    pub fn get(&self, name: &str) -> Option<&CatalogTable> {
        self.tables.get(name)
    }

    /// The table names, in order.
    pub fn names(&self) -> Vec<&str> {
        self.tables.keys().map(String::as_str).collect()
    }

    pub(crate) fn create(&mut self, table: CreateTemporaryTable) -> Result<(), SqlError> {
        if self.tables.contains_key(&table.name) {
            return Err(SqlError::DuplicateTable { table: table.name });
        }
        let fields: Vec<Field> = table
            .columns
            .iter()
            .map(|column| Field::new(&column.name, column.data_type.clone(), column.nullable))
            .collect();
        let ids = (1..=fields.len() as u128).map(FieldId).collect();
        let schema = BoundSchema::new(Arc::new(Schema::new(fields)), ids)
            .map_err(|invalid| SqlError::Plan(PlanError::from(invalid)))?;
        let watermark = match &table.watermark {
            Some(clause) => {
                let rowtime_index = schema
                    .arrow()
                    .fields()
                    .iter()
                    .position(|field| field.name() == &clause.column)
                    .ok_or_else(|| {
                        SqlError::Watermark(format!(
                            "The rowtime attribute field '{}' is not defined in the table schema, at line {}, column {}",
                            clause.column, clause.position.0, clause.position.1
                        ))
                    })?;
                let scope = Scope {
                    schema: &schema,
                    qualifier: &table.name,
                };
                let expression = bind(&clause.expr, &scope)?;
                // The resolver's checks (the types of the rowtime column and of the expression).
                WatermarkAssignerNode::new(
                    Arc::new(schema.clone()),
                    rowtime_index,
                    expression.clone(),
                    0,
                )?;
                Some(WatermarkSpec {
                    rowtime_index,
                    expression,
                })
            }
            None => None,
        };
        self.tables.insert(
            table.name.clone(),
            CatalogTable {
                identifier: ObjectIdentifier::of(DEFAULT_CATALOG, DEFAULT_DATABASE, table.name),
                schema: Arc::new(schema),
                options: table.options,
                watermark,
            },
        );
        Ok(())
    }
}
