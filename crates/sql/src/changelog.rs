//! Changelog-mode inference: Flink's `FlinkChangelogModeInferenceProgram`.
//!
//! A source produces the mode it answers (`ScanTableSource.getChangelogMode`); an operator that
//! passes changes through (a projection, a watermark assigner) produces what it reads; a Calc with
//! a filter produces what it reads plus what the filter turns an update into (see [`filtered`]);
//! a sink is asked what it accepts
//! for the mode it is offered (`DynamicTableSink.getChangelogMode(requestedMode)`), and the job
//! is refused when the answer does not contain every kind of change that arrives. No connector
//! declares a mode: the answers of the created source and sink are the only inputs.
//!
//! How the Java maps: the program walks `StreamPhysicalRel` trees, derives the kinds of change
//! each node needs from its inputs (`ModifyKindSet`) and from the sink's requirement
//! (`UpdateKindTrait`), and rewrites the plan to insert changelog normalisation. The operator
//! graph has only pass-through and filtering operators, a source and a sink, so the inference is the
//! propagation of the source's mode to the sink and the sink's acceptance check; operators that
//! change the kinds of change (aggregation, join) arrive with their operators.

use crate::error::SqlError;
use koral_connector_api::RowKind;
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
            OperatorBinding::WatermarkAssigner(_) => {
                input.expect("a watermark assigner reads an earlier node")
            }
            OperatorBinding::Calc(calc) => {
                let input = input.expect("a calc reads an earlier node");
                match calc.condition() {
                    Some(_) => filtered(&input)?,
                    None => input,
                }
            }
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

/// The mode a Calc with a condition produces from the mode it reads.
///
/// Flink: `StreamExecCalc` keeps each row's `RowKind` (`retainHeader`) and filters every row on
/// its own, so a `-U` can pass without its `+U` and the other way round; the planner treats the
/// Calc as transparent for the kinds (`ModifyKindSet`). A [`Change`](koral_types::Change)
/// holds the before and after image of an update together, so one of them passing alone is a
/// before image only (a delete) or an after image only (an insert): the kinds the filter can
/// produce from an update are `DELETE` and `INSERT`. That is the typed-value specialisation of
/// the layer map (a change with images in place of a `RowData` with a `RowKind`).
///
/// Two inputs are refused, because Flink's planner asks another operator for them:
///
/// - Updates that carry an after image only (an upsert source): Flink's Calc cannot satisfy
///   `ONLY_UPDATE_AFTER` when its condition is on a column that is not the upsert key
///   (`isNonUpsertKeyCondition`, FLINK-9528), because a row whose new version fails the filter
///   must retract the version it passed before, and the planner then asks the child for the `-U`
///   that `ChangelogNormalize` adds. `ChangelogNormalize` is not ported and Koral has no upsert
///   keys, so every such filter is refused (a condition on the upsert key, which Flink allows,
///   is deferred with them) instead of leaving a stale row downstream.
/// - Deletes that carry only the key: the filter would see NULL for every other column. Flink
///   accepts such a filter only on the upsert key (`isNonUpsertKeyCondition`), and Koral has no
///   upsert keys yet.
pub fn filtered(mode: &ChangelogMode) -> Result<ChangelogMode, SqlError> {
    if mode.key_only_deletes() {
        return Err(SqlError::Unsupported(
            "a WHERE over a changelog whose deletes carry only the key: Flink allows it only on \
             the upsert key (isNonUpsertKeyCondition), and upsert keys are not planned yet"
                .into(),
        ));
    }
    let before = mode.contains(RowKind::UpdateBefore);
    let after = mode.contains(RowKind::UpdateAfter);
    if after && !before {
        return Err(SqlError::Unsupported(
            "a WHERE over updates that carry no before image: unless the condition is on the \
             upsert key (not planned yet), a row whose new version fails the filter could not \
             retract the version it passed (ChangelogNormalize, FLINK-9528, is not ported)"
                .into(),
        ));
    }
    if !before {
        return Ok(mode.clone());
    }
    let mut builder = ChangelogMode::new_builder();
    for kind in mode.contained_kinds() {
        builder = builder.add_contained_kind(*kind);
    }
    Ok(builder
        .add_contained_kind(RowKind::Insert)
        .add_contained_kind(RowKind::Delete)
        .build())
}
