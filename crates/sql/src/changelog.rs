//! Changelog-mode inference: Flink's `FlinkChangelogModeInferenceProgram`.
//!
//! A source produces the mode it answers (`ScanTableSource.getChangelogMode`); an operator that
//! passes changes through (a projection) produces what it reads; a sink is asked what it accepts
//! for the mode it is offered (`DynamicTableSink.getChangelogMode(requestedMode)`), and the job
//! is refused when the answer does not contain every kind of change that arrives. No connector
//! declares a mode: the answers of the created source and sink are the only inputs.
//!
//! How the Java maps: the program walks `StreamPhysicalRel` trees, derives the kinds of change
//! each node needs from its inputs (`ModifyKindSet`) and from the sink's requirement
//! (`UpdateKindTrait`), and rewrites the plan to insert changelog normalisation. The operator
//! graph has only pass-through operators, a source and a sink, so the inference is the
//! propagation of the source's mode to the sink and the sink's acceptance check; operators that
//! change the kinds of change (aggregation, join) arrive with their operators.

use crate::error::SqlError;
use koral_plan::{NodeId, OperatorBinding, OperatorGraph};
use koral_table_factory::ChangelogMode;
use std::collections::BTreeMap;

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

/// The mode of the changes each node emits (a sink: the mode it was offered), checked against
/// what every sink accepts.
pub fn infer_changelog_modes(
    graph: &OperatorGraph,
) -> Result<BTreeMap<NodeId, ChangelogMode>, SqlError> {
    let mut modes: BTreeMap<NodeId, ChangelogMode> = BTreeMap::new();
    for node in graph.nodes() {
        let input = node.input().and_then(|input| modes.get(&input)).cloned();
        let mode = match node.binding() {
            OperatorBinding::Source(source) => source.changelog_mode().clone(),
            OperatorBinding::Projection(_) => input.expect("a projection reads an earlier node"),
            OperatorBinding::Sink(sink) => {
                let produced = input.expect("a sink reads an earlier node");
                let accepted = sink.sink().changelog_mode(&produced);
                if !sink_accepts(&accepted, &produced) {
                    return Err(SqlError::UnsupportedChangeMode {
                        source: produced.to_string(),
                        sink: accepted.to_string(),
                    });
                }
                produced
            }
        };
        modes.insert(node.id(), mode);
    }
    Ok(modes)
}
