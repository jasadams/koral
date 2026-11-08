//! Column projection and the schema mapping of a connector.

use crate::error::PlanError;
use arrow_schema::Schema;
use koral_types::{BoundSchema, FieldId};
use std::collections::BTreeSet;
use std::sync::Arc;

/// An ordered selection of columns of one schema. The output keeps the [`FieldId`] of
/// every selected column, so a column is the same column on both sides of the edge.
/// A column can be selected once; selecting it twice would need two ids.
#[derive(Clone, Debug)]
pub struct ColumnProjection {
    input: Arc<BoundSchema>,
    indices: Vec<usize>,
    output: Arc<BoundSchema>,
}

impl ColumnProjection {
    /// Selects columns by name, in the given order. A name that matches no column, or
    /// more than one, is refused.
    pub fn by_names(input: Arc<BoundSchema>, names: &[&str]) -> Result<Self, PlanError> {
        let mut indices = Vec::with_capacity(names.len());
        for name in names {
            indices.push(find_column(&input, name)?);
        }
        Self::by_indices(input, &indices)
    }

    /// Selects columns by position, in the given order.
    pub fn by_indices(input: Arc<BoundSchema>, indices: &[usize]) -> Result<Self, PlanError> {
        if indices.is_empty() {
            return Err(PlanError::IncompleteColumns(
                "a projection selects at least one column".into(),
            ));
        }
        let fields = input.arrow().fields();
        let mut seen = BTreeSet::new();
        let mut selected = Vec::with_capacity(indices.len());
        let mut ids = Vec::with_capacity(indices.len());
        for &index in indices {
            let field = fields
                .get(index)
                .ok_or(PlanError::ColumnOutOfRange(index))?;
            if !seen.insert(index) {
                return Err(PlanError::DuplicateColumn(field.name().clone()));
            }
            selected.push(field.clone());
            ids.push(input.fields()[index]);
        }
        let schema = Schema::new_with_metadata(selected, input.arrow().metadata().clone());
        let output = Arc::new(BoundSchema::new(Arc::new(schema), ids)?);
        Ok(Self {
            input,
            indices: indices.to_vec(),
            output,
        })
    }

    pub fn input(&self) -> &Arc<BoundSchema> {
        &self.input
    }

    pub fn output(&self) -> &Arc<BoundSchema> {
        &self.output
    }

    /// The position in the input of every output column.
    pub fn indices(&self) -> &[usize] {
        &self.indices
    }
}

fn find_column(schema: &BoundSchema, name: &str) -> Result<usize, PlanError> {
    let mut found = schema
        .arrow()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name() == name)
        .map(|(index, _)| index);
    let first = found
        .next()
        .ok_or_else(|| PlanError::UnknownColumn(name.to_owned()))?;
    if found.next().is_some() {
        return Err(PlanError::AmbiguousColumn(name.to_owned()));
    }
    Ok(first)
}

/// One column and the name of the external field (a CSV column, a Kafka JSON key) it
/// is read from or written to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MappedColumn {
    pub field: FieldId,
    pub external: String,
}

/// Maps every column of a table schema to one external field. The mapping is part of
/// the table declaration and rides on the resolved node, so the runtime can hand it to
/// the connector; the engine never interprets the external names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaMapping {
    columns: Vec<MappedColumn>,
}

impl SchemaMapping {
    /// Every column maps to the external field of its own name.
    pub fn by_name(schema: &BoundSchema) -> Result<Self, PlanError> {
        let columns = schema
            .arrow()
            .fields()
            .iter()
            .zip(schema.fields())
            .map(|(field, id)| MappedColumn {
                field: *id,
                external: field.name().clone(),
            })
            .collect();
        Self::checked(schema, columns)
    }

    /// Maps the named columns to the given external fields. Each column of the schema
    /// is mapped exactly once and each external field is used once; the result is in
    /// schema order whatever the argument order.
    pub fn new(schema: &BoundSchema, pairs: &[(&str, &str)]) -> Result<Self, PlanError> {
        let mut columns = Vec::with_capacity(pairs.len());
        for (column, external) in pairs {
            let index = find_column(schema, column)?;
            columns.push((
                index,
                MappedColumn {
                    field: schema.fields()[index],
                    external: (*external).to_owned(),
                },
            ));
        }
        columns.sort_by_key(|(index, _)| *index);
        let columns = columns.into_iter().map(|(_, column)| column).collect();
        Self::checked(schema, columns)
    }

    fn checked(schema: &BoundSchema, columns: Vec<MappedColumn>) -> Result<Self, PlanError> {
        let mut fields = BTreeSet::new();
        let mut externals = BTreeSet::new();
        for column in &columns {
            if !fields.insert(column.field) {
                let name = name_of(schema, column.field);
                return Err(PlanError::DuplicateColumn(name));
            }
            if column.external.is_empty() {
                return Err(PlanError::IncompleteColumns(
                    "an external field name is empty".into(),
                ));
            }
            if !externals.insert(column.external.clone()) {
                return Err(PlanError::DuplicateExternalField(column.external.clone()));
            }
        }
        if let Some(missing) = schema.fields().iter().find(|id| !fields.contains(id)) {
            return Err(PlanError::IncompleteColumns(format!(
                "column '{}' has no external field",
                name_of(schema, *missing)
            )));
        }
        Ok(Self { columns })
    }

    /// The mapped columns, in schema order.
    pub fn columns(&self) -> &[MappedColumn] {
        &self.columns
    }

    /// Whether this mapping is exactly the mapping a table of `schema` can have: every
    /// column once, in the schema's order and under its own id.
    pub(crate) fn fits(&self, schema: &BoundSchema) -> bool {
        self.columns.len() == schema.fields().len()
            && self
                .columns
                .iter()
                .zip(schema.fields())
                .all(|(column, id)| column.field == *id)
    }
}

fn name_of(schema: &BoundSchema, id: FieldId) -> String {
    schema
        .fields()
        .iter()
        .position(|candidate| *candidate == id)
        .map_or_else(
            || format!("{id:?}"),
            |index| schema.arrow().fields()[index].name().clone(),
        )
}
