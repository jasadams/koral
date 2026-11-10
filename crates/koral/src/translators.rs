//! The translators of the operators the composition root owns: the plan's Calc node (and, with
//! the watermark slice, the watermark assigner) into a transformation over the operator factories
//! of `koral-table-runtime`.
//!
//! Flink's planner owns the translation of its exec nodes (`CommonExecCalc.translateToPlanInternal`
//! builds the `CodeGenOperatorFactory` and the one-input transformation); here `koral-sql`
//! translates the connector nodes and the composition root, which links the operator crate, injects
//! the others.

use koral_plan::{OperatorBinding, OperatorNode};
use koral_runtime::graph::Transformation;
use koral_sql::{OperatorTranslator, TranslateError, TranslationContext};
use koral_table_runtime::CalcOperatorFactory;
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
