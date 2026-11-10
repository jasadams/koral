//! The plan's projection edge: select the projected columns of each change and present them
//! under the sink's schema.
//!
//! The plan has already checked that the projected columns match the sink's by position, type
//! and nullability, so this only moves arrays. Row identities, change order, clocks and
//! before/after references are those of the source change.

use arrow_array::RecordBatch;
use koral_connector_api::eventtime::Watermark;
use koral_plan::{OperatorBinding, OperatorNode};
use koral_runtime::graph::{ChainingStrategy, ElementType, StreamOperatorFactory, Transformation};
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
use koral_sql::{OperatorTranslator, TranslateError, TranslationContext};
use koral_types::{BoundSchema, Change};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

/// Projects changes of the source schema onto the sink schema.
#[derive(Clone)]
pub struct EdgeAdapter {
    indices: Vec<usize>,
    sink: Arc<BoundSchema>,
}

impl EdgeAdapter {
    /// Selects the columns at `indices` and presents them under `output`.
    pub fn new(indices: Vec<usize>, output: Arc<BoundSchema>) -> Self {
        Self {
            indices,
            sink: output,
        }
    }

    /// Re-expresses `change` in the sink's columns.
    pub fn adapt(&self, change: &Change) -> Result<Change, String> {
        let columns = self
            .indices
            .iter()
            .map(|&index| {
                change
                    .values()
                    .columns()
                    .get(index)
                    .cloned()
                    .ok_or_else(|| "a projected column is missing from the change".to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let values = RecordBatch::try_new(Arc::clone(self.sink.arrow()), columns)
            .map_err(|_| "the projected columns do not fit the sink schema".to_owned())?;
        Change::new(Arc::clone(&self.sink), values, change.change().clone())
            .map_err(|error| format!("the projected change is invalid: {error}"))
    }
}

/// The projection as an operator of the chain, as Flink's `StreamMap` is for a map: one change
/// in, the projected change out, with the record's own timestamp, and watermarks passed on.
///
/// The Calc operator replaces this when it lands; until then the plan's projection is the only
/// work between the source and the sink.
pub struct ProjectionOperator {
    base: AbstractStreamOperator<Change>,
    adapter: EdgeAdapter,
}

impl ProjectionOperator {
    pub fn new(parameters: StreamOperatorParameters<Change>, adapter: EdgeAdapter) -> Self {
        Self {
            base: AbstractStreamOperator::new(parameters),
            adapter,
        }
    }
}

impl StreamOperator for ProjectionOperator {
    fn operator_id(&self) -> OperatorId {
        self.base.operator_id()
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        self.base.state_handler_slot()
    }
}

impl Input<Change> for ProjectionOperator {
    fn process_element(&mut self, element: &StreamRecord<Change>) -> Result<(), OperatorError> {
        let projected = self
            .adapter
            .adapt(element.value())
            .map_err(|cause| -> OperatorError { cause.into() })?;
        self.base
            .output()
            .borrow_mut()
            .collect(&element.copy(projected))
    }

    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.base.process_watermark(mark)
    }

    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.base.process_watermark_status(status)
    }
}

/// The factory of the projection operator.
pub struct ProjectionOperatorFactory {
    adapter: EdgeAdapter,
    chaining_strategy: ChainingStrategy,
}

impl ProjectionOperatorFactory {
    pub fn new(adapter: EdgeAdapter) -> Self {
        Self {
            adapter,
            chaining_strategy: ChainingStrategy::DEFAULT,
        }
    }
}

impl StreamOperatorFactory for ProjectionOperatorFactory {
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
        let operator = Rc::new(RefCell::new(ProjectionOperator::new(
            context.parameters::<Change>(&output)?,
            self.adapter.clone(),
        )));
        Ok(CreatedOperator::one_input::<Change, _>(operator))
    }
}

/// The translator of the plan's projection node: one projection operator over the node's input.
///
/// The operator presents its columns under the schema of the sink that reads it, when the only
/// reader is a sink, as the job has always done; otherwise under the projection's own output
/// schema. The Calc operator replaces this when it lands.
pub struct ProjectionTranslator;

impl OperatorTranslator for ProjectionTranslator {
    fn translate(
        &self,
        node: &OperatorNode,
        input: Option<Arc<Transformation>>,
        context: &TranslationContext<'_>,
    ) -> Result<Arc<Transformation>, TranslateError> {
        let OperatorBinding::Projection(projection) = node.binding() else {
            return Err(TranslateError::Invalid("not a projection"));
        };
        let input = input.ok_or(TranslateError::Invalid("a projection without an input"))?;
        let mut readers = context.graph().consumers(node.id());
        let output = match (readers.next(), readers.next()) {
            (Some(reader), None) => match reader.binding() {
                OperatorBinding::Sink(sink) => Arc::clone(sink.schema()),
                _ => Arc::clone(projection.output()),
            },
            _ => Arc::clone(projection.output()),
        };
        let factory =
            ProjectionOperatorFactory::new(EdgeAdapter::new(projection.indices().to_vec(), output));
        let transformation = Transformation::one_input(input, "Projection", Box::new(factory))?;
        Ok(Arc::new(match node.uid() {
            Some(uid) => transformation.with_uid(uid),
            None => transformation,
        }))
    }
}
