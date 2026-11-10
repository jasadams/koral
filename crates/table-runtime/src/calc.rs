//! The Calc operator: Flink's `StreamExecCalc`, a projection and an optional filter evaluated per
//! row (`CommonExecCalc`, whose operator `CalcCodeGenerator` generates as a one-input operator on
//! `AbstractStreamOperator`).
//!
//! How the Java maps:
//!
//! - The generated operator's `processElement` evaluates the condition, then the projection, and
//!   emits `outElement.replace(result)` on a `StreamRecord(null)`: the output record carries no
//!   timestamp (a rowtime is a column, not the record's timestamp). So does this operator's
//!   output; the accepted clock stays in the [`Change`]. Watermarks and their status pass through
//!   (`AbstractStreamOperator.processWatermark`).
//! - Flink filters every row on its own (`retainHeader`: an update's `-U` and `+U` are two rows).
//!   A [`Change`] holds the before and after image of a transition together, so each *image* is
//!   filtered on its own: both pass, the transition stays an update; only the before image passes,
//!   it becomes a delete; only the after image passes, an insert; neither, it is dropped. A change
//!   whose every transition is dropped produces no record. This is the typed-value specialisation
//!   of the layer map (a change with images in place of a `RowData` with a `RowKind`).
//! - Flink emits the projected row; a change keeps its identity, trigger, order and each image's
//!   original clock and order, and only its values are replaced (by the projected rows of the
//!   images that passed).
//! - The code generator emits the filter before the projection and does not evaluate the
//!   projection of a row the filter rejects, so an error in a projection (a division by zero) does
//!   not fail the task for such a row. This operator evaluates in the same order.
//! - Not ported: `CalcCodeGenerator`'s reuse of input unboxing and local variables (a Java
//!   optimisation), `CodeGenOperatorFactory`, and the operator's metrics.

use crate::builder::ColumnBuilder;
use crate::eval::{CompileError, EvalError, Evaluator, Row};
use crate::value::Value;
use arrow_array::RecordBatch;
use koral_connector_api::eventtime::Watermark;
use koral_plan::CalcNode;
use koral_runtime::graph::{ChainingStrategy, ElementType, StreamOperatorFactory};
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    AbstractStreamOperator, Input, OperatorError, StreamOperator, StreamOperatorParameters,
    StreamOperatorStateHandler,
};
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::tasks::{
    CreatedOperator, ErasedInput, ErasedOutput, OperatorFactoryContext, chaining_output,
};
use koral_runtime::watermarkstatus::WatermarkStatus;
use koral_types::{AcceptedChange, BoundSchema, Change, RowImage, RowRef, RowTransition};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

/// A compiled Calc: the function from a change to the change that its filter and projection give.
pub struct Calc {
    condition: Option<Evaluator>,
    projection: Vec<Evaluator>,
    pass_through: Option<Vec<usize>>,
    output: Arc<BoundSchema>,
}

impl Calc {
    /// Compiles `node`. `output` is the schema of the changes it produces: the node's own output
    /// schema, or a schema with the same column types and compatible nullability (the schema of
    /// the sink that reads it, which a [`Change`] carries as its own).
    pub fn new(node: &CalcNode, output: Arc<BoundSchema>) -> Result<Self, CompileError> {
        let produced = node.output().arrow().fields();
        let written = output.arrow().fields();
        if produced.len() != written.len() {
            return Err(CompileError(format!(
                "the calc produces {} columns, its output schema has {}",
                produced.len(),
                written.len()
            )));
        }
        for (index, (from, to)) in produced.iter().zip(written).enumerate() {
            if from.data_type() != to.data_type() || (from.is_nullable() && !to.is_nullable()) {
                return Err(CompileError(format!(
                    "output column {index} is {} but the calc produces {}",
                    to.data_type(),
                    from.data_type()
                )));
            }
        }
        Ok(Self {
            condition: node.condition().map(Evaluator::new).transpose()?,
            projection: node
                .projection()
                .iter()
                .map(|column| Evaluator::new(column.expr()))
                .collect::<Result<_, _>>()?,
            pass_through: node.pass_through(),
            output,
        })
    }

    /// Whether the condition holds on a row: TRUE only, as `if (condition)` in the generated code.
    fn holds(&self, batch: &RecordBatch, row: usize) -> Result<bool, EvalError> {
        match &self.condition {
            None => Ok(true),
            Some(condition) => Ok(matches!(
                condition.eval(&Row { batch, index: row })?,
                Value::Boolean(true)
            )),
        }
    }

    /// The change that `change` becomes: `None` when every image it holds is filtered out.
    pub fn apply(&self, change: &Change) -> Result<Option<Change>, EvalError> {
        let batch = change.values();
        let accepted = change.change();
        let mut decisions = Vec::with_capacity(accepted.transitions.len());
        let mut dropped_image = false;
        let mut kept_any = false;
        for transition in &accepted.transitions {
            let before = match &transition.before {
                Some(image) => self.holds(batch, image.value.row)?,
                None => false,
            };
            let after = match &transition.after {
                Some(image) => self.holds(batch, image.value.row)?,
                None => false,
            };
            dropped_image |=
                (transition.before.is_some() && !before) || (transition.after.is_some() && !after);
            kept_any |= before || after;
            decisions.push((before, after));
        }
        if !kept_any {
            return Ok(None);
        }
        // Nothing dropped and only columns selected: the arrays are the input's.
        if let (Some(indices), false) = (&self.pass_through, dropped_image) {
            let arrays = indices.iter().map(|&i| batch.column(i).clone()).collect();
            return self.assemble(arrays, accepted.clone()).map(Some);
        }
        let rows: usize = decisions
            .iter()
            .map(|(b, a)| usize::from(*b) + usize::from(*a))
            .sum();
        let mut builders = self
            .output
            .arrow()
            .fields()
            .iter()
            .map(|field| ColumnBuilder::new(field.data_type(), rows))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| EvalError::Internal(error.to_string()))?;
        let mut transitions = Vec::with_capacity(decisions.len());
        let mut next = 0usize;
        let mut emit =
            |image: &RowImage, builders: &mut Vec<ColumnBuilder>| -> Result<RowImage, EvalError> {
                let row = Row {
                    batch,
                    index: image.value.row,
                };
                for (builder, expression) in builders.iter_mut().zip(&self.projection) {
                    builder.push(&expression.eval(&row)?)?;
                }
                let out = RowImage {
                    value: RowRef { row: next },
                    original_clock: image.original_clock,
                    order: image.order,
                };
                next += 1;
                Ok(out)
            };
        for (transition, (keep_before, keep_after)) in accepted.transitions.iter().zip(decisions) {
            if !keep_before && !keep_after {
                continue;
            }
            let before = match (&transition.before, keep_before) {
                (Some(image), true) => Some(emit(image, &mut builders)?),
                _ => None,
            };
            let after = match (&transition.after, keep_after) {
                (Some(image), true) => Some(emit(image, &mut builders)?),
                _ => None,
            };
            transitions.push(RowTransition {
                row_id: transition.row_id,
                before,
                after,
            });
        }
        let arrays = builders.iter_mut().map(ColumnBuilder::finish).collect();
        self.assemble(
            arrays,
            AcceptedChange {
                id: accepted.id,
                trigger: accepted.trigger.clone(),
                order: accepted.order,
                transitions,
            },
        )
        .map(Some)
    }

    fn assemble(
        &self,
        arrays: Vec<arrow_array::ArrayRef>,
        accepted: AcceptedChange,
    ) -> Result<Change, EvalError> {
        let values =
            RecordBatch::try_new(Arc::clone(self.output.arrow()), arrays).map_err(|error| {
                EvalError::Internal(format!("the projected rows are invalid: {error}"))
            })?;
        Change::new(Arc::clone(&self.output), values, accepted).map_err(|error| {
            EvalError::Internal(format!("the projected change is invalid: {error}"))
        })
    }
}

/// The Calc as an operator of the chain: one change in, at most one change out, with no record
/// timestamp, and watermarks passed on.
pub struct CalcOperator {
    base: AbstractStreamOperator<Change>,
    calc: Arc<Calc>,
}

impl CalcOperator {
    pub fn new(parameters: StreamOperatorParameters<Change>, calc: Arc<Calc>) -> Self {
        Self {
            base: AbstractStreamOperator::new(parameters),
            calc,
        }
    }
}

impl StreamOperator for CalcOperator {
    fn operator_id(&self) -> OperatorId {
        self.base.operator_id()
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        self.base.state_handler_slot()
    }
}

impl Input<Change> for CalcOperator {
    fn process_element(&mut self, element: &StreamRecord<Change>) -> Result<(), OperatorError> {
        if let Some(changed) = self.calc.apply(element.value())? {
            self.base
                .output()
                .borrow_mut()
                .collect(&StreamRecord::new(changed))?;
        }
        Ok(())
    }

    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.base.process_watermark(mark)
    }

    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.base.process_watermark_status(status)
    }
}

/// The factory of the Calc operator (Flink's `CodeGenOperatorFactory`, whose generated class is
/// native here).
pub struct CalcOperatorFactory {
    calc: Arc<Calc>,
    chaining_strategy: ChainingStrategy,
}

impl CalcOperatorFactory {
    pub fn new(node: &CalcNode, output: Arc<BoundSchema>) -> Result<Self, CompileError> {
        Ok(Self {
            calc: Arc::new(Calc::new(node, output)?),
            chaining_strategy: ChainingStrategy::DEFAULT,
        })
    }
}

impl StreamOperatorFactory for CalcOperatorFactory {
    fn chaining_strategy(&self) -> ChainingStrategy {
        self.chaining_strategy
    }

    fn set_chaining_strategy(&mut self, strategy: ChainingStrategy) {
        self.chaining_strategy = strategy;
    }

    fn input_type(&self) -> Option<ElementType> {
        Some(ElementType::of::<Change>())
    }

    fn output_type(&self) -> ElementType {
        ElementType::of::<Change>()
    }

    fn create_output(
        &self,
        inputs: &[ErasedInput],
        counter: Option<Rc<Cell<u64>>>,
    ) -> Result<ErasedOutput, OperatorError> {
        chaining_output::<Change>(inputs, counter)
    }

    fn create_stream_operator(
        &self,
        context: &OperatorFactoryContext<'_>,
        output: ErasedOutput,
    ) -> Result<CreatedOperator, OperatorError> {
        let operator = Rc::new(RefCell::new(CalcOperator::new(
            context.parameters::<Change>(&output)?,
            Arc::clone(&self.calc),
        )));
        Ok(CreatedOperator::one_input::<Change, _>(operator))
    }
}
