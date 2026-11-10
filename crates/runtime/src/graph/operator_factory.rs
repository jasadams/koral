// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-runtime streaming/api/operators/
// {StreamOperatorFactory,ChainingStrategy}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamOperatorFactory`: what the executable graph holds in place of an operator.
//!
//! The factory is what travels with the job and creates its operator where the task runs (Flink
//! serializes it to the task manager; the operators are not `Send`, so only the factory crosses
//! threads here). The graph reads its chaining strategy and the element types of its edges.
//!
//! How the Java maps:
//!
//! - `StreamOperatorFactory<OUT>` carries `OUT`, and the one-input factory `IN`; a pipeline's
//!   generics refuse an edge between operators of different element types at compile time. A
//!   Rust factory is a trait object, so [`StreamOperatorFactory::input_type`] and
//!   [`StreamOperatorFactory::output_type`] carry them as an [`ElementType`] and the graph checks
//!   every edge when it is built. This is Rust-forced: `dyn` hides the type parameters.
//! - `isStreamSource` answers Java's `instanceof SourceOperatorFactory` as well: the legacy
//!   `StreamSource` factory is not ported, so the two are the same set.
//! - Not ported: `isLegacySource`, `isOutputTypeConfigurable`/`setOutputType` and
//!   `isInputTypeConfigurable`/`setInputType` (`TypeInformation` does not exist in Koral),
//!   `getStreamOperatorClass` (a class name, for logs) and `getOperatorAttributes`.

use crate::operators::OperatorError;
use crate::source::operator_factory::CoordinatedOperatorFactory;
use crate::tasks::{CreatedOperator, ErasedInput, ErasedOutput, OperatorFactoryContext};
use std::any::TypeId;
use std::cell::Cell;
use std::fmt;
use std::rc::Rc;

/// Flink's `ChainingStrategy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ChainingStrategy {
    /// Operators are eagerly chained whenever possible.
    Always,
    /// The operator is chained neither to the preceding nor to the succeeding operators.
    Never,
    /// The operator is not chained to its predecessor, but its successors may chain to it.
    Head,
    /// Like `Head`, and the operator additionally chains source inputs (multi-input operators).
    HeadWithSources,
}

impl ChainingStrategy {
    /// Flink's `DEFAULT_CHAINING_STRATEGY`.
    pub const DEFAULT: Self = Self::Always;
}

impl Default for ChainingStrategy {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// The type of the elements on an edge of the graph: the stand-in for the `TypeInformation` that
/// Flink's transformations and stream nodes carry. Two element types are equal when they are the
/// same Rust type.
#[derive(Clone, Copy)]
pub struct ElementType {
    id: TypeId,
    name: &'static str,
}

impl ElementType {
    pub fn of<T: 'static>() -> Self {
        Self {
            id: TypeId::of::<T>(),
            name: std::any::type_name::<T>(),
        }
    }

    /// The type's name, for messages.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// The type's identity, for wiring that has to recover the type.
    pub fn type_id(&self) -> TypeId {
        self.id
    }
}

impl PartialEq for ElementType {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for ElementType {}

impl fmt::Debug for ElementType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name)
    }
}

/// Flink's `StreamOperatorFactory`: the description of an operator the graph holds, and the
/// creator of the operator when a task builds its chain.
pub trait StreamOperatorFactory: Send + Sync {
    /// Flink `getChainingStrategy`.
    fn chaining_strategy(&self) -> ChainingStrategy;

    /// Flink `setChainingStrategy`. It is called while the factory is being built, before the
    /// factory is shared with the graph.
    fn set_chaining_strategy(&mut self, strategy: ChainingStrategy);

    /// Flink `isStreamSource`: the factory of an operator that reads an external source and has
    /// no input. The graph chains a source as the head of a chain.
    fn is_stream_source(&self) -> bool {
        false
    }

    /// The type of the elements the operator takes: `None` for a source, which has no input.
    fn input_type(&self) -> Option<ElementType>;

    /// The type of the elements the operator emits.
    fn output_type(&self) -> ElementType;

    /// Flink `OperatorChain.createOutputCollector`, for the elements this factory's operator
    /// emits: the output that feeds the chained `inputs`, counting records when given a counter.
    /// The factory knows the element type, which the chain builder does not
    /// ([`crate::tasks::chaining_output`] does the work).
    fn create_output(
        &self,
        inputs: &[ErasedInput],
        counter: Option<Rc<Cell<u64>>>,
    ) -> Result<ErasedOutput, OperatorError>;

    /// Flink `createStreamOperator(StreamOperatorParameters)`: creates the operator where the
    /// task runs, from `output` (where it emits) and the context.
    fn create_stream_operator(
        &self,
        context: &OperatorFactoryContext<'_>,
        output: ErasedOutput,
    ) -> Result<CreatedOperator, OperatorError>;

    /// Java's `instanceof CoordinatedOperatorFactory`: the factory of an operator that has a
    /// coordinator on the job master, if this is one.
    fn as_coordinated(&self) -> Option<&dyn CoordinatedOperatorFactory> {
        None
    }
}
