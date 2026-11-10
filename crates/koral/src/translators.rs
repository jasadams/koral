//! The translators of the operators the composition root owns: the plan's Calc and watermark
//! assigner nodes into transformations over the operator factories of `koral-table-runtime`.
//!
//! Flink's planner owns the translation of its exec nodes (`CommonExecCalc.translateToPlanInternal`
//! builds the `CodeGenOperatorFactory` and the one-input transformation); here `koral-sql`
//! translates the connector nodes and the composition root, which links the operator crate, injects
//! the others.

use koral_plan::{OperatorBinding, OperatorNode};
use koral_runtime::graph::Transformation;
use koral_sql::{OperatorTranslator, TranslateError, TranslationContext};
use koral_table_runtime::{
    CalcOperatorFactory, DEFAULT_AUTO_WATERMARK_INTERVAL_MILLIS, WatermarkAssignerOperatorFactory,
};
use std::sync::Arc;

/// The translator of the plan's Calc node: one Calc operator over the node's input.
///
/// The operator emits its changes under the schema of the sink that reads it, when the only reader
/// is a sink, as the job has always done (a change carries its schema and the sink binds by
/// position); otherwise under the Calc's own output schema.
pub struct CalcTranslator;

impl OperatorTranslator for CalcTranslator {
    fn translate(
        &self,
        node: &OperatorNode,
        input: Option<Arc<Transformation>>,
        context: &TranslationContext<'_>,
    ) -> Result<Arc<Transformation>, TranslateError> {
        let OperatorBinding::Calc(calc) = node.binding() else {
            return Err(TranslateError::Invalid("not a calc"));
        };
        let input = input.ok_or(TranslateError::Invalid("a calc without an input"))?;
        let mut readers = context.graph().consumers(node.id());
        let output = match (readers.next(), readers.next()) {
            (Some(reader), None) => match reader.binding() {
                OperatorBinding::Sink(sink) => Arc::clone(sink.schema()),
                _ => Arc::clone(calc.output()),
            },
            _ => Arc::clone(calc.output()),
        };
        let factory = CalcOperatorFactory::new(calc, output)
            .map_err(|error| TranslateError::Unsupported(error.to_string()))?;
        let transformation = Transformation::one_input(input, "Calc", Box::new(factory))?;
        Ok(Arc::new(match node.uid() {
            Some(uid) => transformation.with_uid(uid),
            None => transformation,
        }))
    }
}

/// The translator of the plan's watermark assigner node: Flink's
/// `StreamExecWatermarkAssigner.translateToPlanInternal`, a one-input transformation over a
/// `WatermarkAssignerOperatorFactory`. The watermark interval is `pipeline.auto-watermark-interval`
/// at its default; the idle timeout is the node's (`table.exec.source.idle-timeout`).
pub struct WatermarkAssignerTranslator;

impl OperatorTranslator for WatermarkAssignerTranslator {
    fn translate(
        &self,
        node: &OperatorNode,
        input: Option<Arc<Transformation>>,
        _context: &TranslationContext<'_>,
    ) -> Result<Arc<Transformation>, TranslateError> {
        let OperatorBinding::WatermarkAssigner(assigner) = node.binding() else {
            return Err(TranslateError::Invalid("not a watermark assigner"));
        };
        let input = input.ok_or(TranslateError::Invalid(
            "a watermark assigner without an input",
        ))?;
        let factory =
            WatermarkAssignerOperatorFactory::new(assigner, DEFAULT_AUTO_WATERMARK_INTERVAL_MILLIS)
                .map_err(|error| TranslateError::Unsupported(error.to_string()))?;
        let transformation =
            Transformation::one_input(input, "WatermarkAssigner", Box::new(factory))?;
        Ok(Arc::new(match node.uid() {
            Some(uid) => transformation.with_uid(uid),
            None => transformation,
        }))
    }
}
