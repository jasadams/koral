//! The linear job graph.

use crate::binding::{SinkNode, SourceNode};
use crate::error::PlanError;
use crate::schema::ColumnProjection;
use koral_table_factory::ChangelogMode;
use koral_types::BoundSchema;

/// Whether a sink that answers with `accepted` to a request for `produced` can take
/// everything the source produces. Every produced kind must be accepted. A source that
/// sends only the key of a delete is refused by a sink that needs the whole row.
pub fn sink_accepts(accepted: &ChangelogMode, produced: &ChangelogMode) -> bool {
    produced
        .contained_kinds()
        .iter()
        .all(|kind| accepted.contains(*kind))
        && (accepted.key_only_deletes() || !produced.key_only_deletes())
}

/// The nodes of a [`LinearPlan`], in data-flow order.
#[derive(Debug)]
pub enum PlanNode<'a> {
    Source(&'a SourceNode),
    Projection(&'a ColumnProjection),
    Sink(&'a SinkNode),
}

/// `source -> column projection -> sink`. Built once; the schemas and change modes on
/// every edge have been checked, so the runtime does not recheck them.
#[derive(Clone, Debug)]
pub struct LinearPlan {
    source: SourceNode,
    projection: ColumnProjection,
    sink: SinkNode,
}

impl LinearPlan {
    /// Joins the three nodes. The projection must read the source's schema, the sink's
    /// columns must take the projected columns by position (same type, and a nullable
    /// column only into a nullable column), and the sink must accept the source's
    /// change mode.
    pub fn new(
        source: SourceNode,
        projection: ColumnProjection,
        sink: SinkNode,
    ) -> Result<Self, PlanError> {
        if !same_schema(source.schema(), projection.input()) {
            return Err(PlanError::SchemaMismatch(
                "the projection does not read the source schema".into(),
            ));
        }
        check_columns(projection.output(), sink.schema())?;
        let requested = source.changelog_mode();
        let answered = sink.sink().changelog_mode(requested);
        if !sink_accepts(&answered, requested) {
            return Err(PlanError::UnsupportedChangeMode {
                source: requested.to_string(),
                sink: answered.to_string(),
            });
        }
        Ok(Self {
            source,
            projection,
            sink,
        })
    }

    pub fn source(&self) -> &SourceNode {
        &self.source
    }

    pub fn projection(&self) -> &ColumnProjection {
        &self.projection
    }

    pub fn sink(&self) -> &SinkNode {
        &self.sink
    }

    /// The nodes in data-flow order.
    pub fn nodes(&self) -> [PlanNode<'_>; 3] {
        [
            PlanNode::Source(&self.source),
            PlanNode::Projection(&self.projection),
            PlanNode::Sink(&self.sink),
        ]
    }
}

fn same_schema(left: &BoundSchema, right: &BoundSchema) -> bool {
    left.arrow() == right.arrow() && left.fields() == right.fields()
}

fn check_columns(produced: &BoundSchema, written: &BoundSchema) -> Result<(), PlanError> {
    let (produced_fields, written_fields) = (produced.arrow().fields(), written.arrow().fields());
    if produced_fields.len() != written_fields.len() {
        return Err(PlanError::SchemaMismatch(format!(
            "the projection has {} columns, the sink {}",
            produced_fields.len(),
            written_fields.len()
        )));
    }
    for (index, (from, to)) in produced_fields.iter().zip(written_fields).enumerate() {
        if from.data_type() != to.data_type() {
            return Err(PlanError::SchemaMismatch(format!(
                "column {index} is {} but the sink column '{}' is {}",
                from.data_type(),
                to.name(),
                to.data_type()
            )));
        }
        if from.is_nullable() && !to.is_nullable() {
            return Err(PlanError::SchemaMismatch(format!(
                "column {index} may be NULL but the sink column '{}' may not",
                to.name()
            )));
        }
    }
    Ok(())
}
