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
// Modified for Koral from flink-core api/dag/Transformation.java and flink-runtime
// streaming/api/transformations/{PhysicalTransformation,SourceTransformation,
// OneInputTransformation}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `Transformation`: one logical operation of a pipeline, and the edges between them.
//!
//! The planner builds transformations and hands them to the
//! [`StreamGraphGenerator`](crate::graph::StreamGraphGenerator). A transformation is shared by
//! the transformations that read it (a pipeline is a DAG), so one is held in an `Arc`.
//!
//! How the Java maps:
//!
//! - `Transformation` is an abstract class with one subclass per kind of operation; here it is
//!   one struct and a [`TransformationKind`]. The kinds the engine runs are a source, a one-input
//!   operator and (with the sink translator) a sink.
//! - `setChainingStrategy` (`startNewChain`, `disableChaining`) mutates the operator factory in
//!   Flink; here it is a builder step on the transformation that owns its factory exclusively
//!   until the graph generator shares it, so the mutation cannot fail. A factory is passed as a
//!   `Box` for that reason: one factory belongs to one transformation, as each Flink translator
//!   gets its own.
//! - The unique id comes from the same process-wide counter as Flink's.
//! - Not ported: slot sharing and co-location groups, resources, managed memory, buffer
//!   timeouts, `description`, additional metric variables, attributes, the lineage and
//!   `getTransitivePredecessors`: none is used at parallelism one in one process.

use crate::graph::error::GraphError;
use crate::graph::operator_factory::{ChainingStrategy, ElementType, StreamOperatorFactory};
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

/// Flink's `ExecutionConfig.PARALLELISM_DEFAULT`: the parallelism the generator's configuration
/// decides.
pub const PARALLELISM_DEFAULT: i32 = -1;

/// Flink's `Transformation.UPPER_BOUND_MAX_PARALLELISM`.
pub const UPPER_BOUND_MAX_PARALLELISM: i32 = 1 << 15;

/// Flink's `Transformation.ID_COUNTER`.
static ID_COUNTER: AtomicI32 = AtomicI32::new(0);

/// What a transformation does.
pub enum TransformationKind {
    /// Flink `SourceTransformation`: an operator with no input.
    Source {
        factory: Arc<dyn StreamOperatorFactory>,
    },
    /// Flink `OneInputTransformation`: an operator that reads one input.
    OneInput {
        input: Arc<Transformation>,
        factory: Arc<dyn StreamOperatorFactory>,
    },
}

/// Flink's `Transformation`.
pub struct Transformation {
    id: i32,
    name: String,
    uid: Option<String>,
    user_provided_node_hash: Option<String>,
    parallelism: i32,
    max_parallelism: i32,
    output_type: ElementType,
    kind: TransformationKind,
}

impl Transformation {
    /// Flink `Transformation.getNewNodeId`.
    pub fn get_new_node_id() -> i32 {
        ID_COUNTER.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn new(name: String, kind: TransformationKind, output_type: ElementType) -> Self {
        Self {
            id: Self::get_new_node_id(),
            name,
            uid: None,
            user_provided_node_hash: None,
            parallelism: PARALLELISM_DEFAULT,
            max_parallelism: -1,
            output_type,
            kind,
        }
    }

    /// Flink `new SourceTransformation(name, ...)`, over the operator factory of the source.
    pub fn source(name: impl Into<String>, factory: Box<dyn StreamOperatorFactory>) -> Self {
        let output_type = factory.output_type();
        Self::new(
            name.into(),
            TransformationKind::Source {
                factory: Arc::from(factory),
            },
            output_type,
        )
    }

    /// Flink `new OneInputTransformation(input, name, operatorFactory, ...)`. The input's element
    /// type must be the one the operator takes.
    pub fn one_input(
        input: Arc<Transformation>,
        name: impl Into<String>,
        factory: Box<dyn StreamOperatorFactory>,
    ) -> Result<Self, GraphError> {
        let name = name.into();
        let expected = factory.input_type().ok_or_else(|| {
            GraphError::IllegalState(format!(
                "The operator {name} has no input and cannot be read"
            ))
        })?;
        if input.output_type != expected {
            return Err(GraphError::ElementTypeMismatch {
                upstream: input.name.clone(),
                produced: input.output_type.name(),
                downstream: name,
                expected: expected.name(),
            });
        }
        let output_type = factory.output_type();
        Ok(Self::new(
            name,
            TransformationKind::OneInput {
                input,
                factory: Arc::from(factory),
            },
            output_type,
        ))
    }

    /// Flink `PhysicalTransformation.setChainingStrategy`: it is the operator factory's.
    pub fn with_chaining_strategy(mut self, strategy: ChainingStrategy) -> Self {
        let factory = match &mut self.kind {
            TransformationKind::Source { factory }
            | TransformationKind::OneInput { factory, .. } => factory,
        };
        Arc::get_mut(factory)
            .expect("the transformation owns its factory until it is shared, and a builder step consumes it")
            .set_chaining_strategy(strategy);
        self
    }

    /// Flink `startNewChain`: the operator starts a new chain.
    pub fn start_new_chain(self) -> Self {
        self.with_chaining_strategy(ChainingStrategy::Head)
    }

    /// Flink `disableChaining`: the operator is chained neither to its predecessors nor to its
    /// successors.
    pub fn disable_chaining(self) -> Self {
        self.with_chaining_strategy(ChainingStrategy::Never)
    }

    /// Flink `setUid`: the id that identifies the operator across plan edits; its hash is the
    /// operator's id.
    pub fn with_uid(mut self, uid: impl Into<String>) -> Self {
        self.uid = Some(uid.into());
        self
    }

    /// Flink `setUidHash`: the id of the operator the state of an earlier version of the job is
    /// stored under, as 32 hexadecimal digits.
    pub fn with_uid_hash(mut self, hash: impl Into<String>) -> Result<Self, GraphError> {
        let hash = hash.into();
        if hash.len() != 32 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(GraphError::InvalidUidHash { hash });
        }
        self.user_provided_node_hash = Some(hash);
        Ok(self)
    }

    /// Flink `setParallelism`, with `OperatorValidationUtils.validateParallelism`: the default
    /// (`-1`) or a positive number.
    pub fn with_parallelism(mut self, parallelism: i32) -> Result<Self, GraphError> {
        if parallelism != PARALLELISM_DEFAULT && parallelism < 1 {
            return Err(GraphError::InvalidParallelism { parallelism });
        }
        self.parallelism = parallelism;
        Ok(self)
    }

    /// Flink `setMaxParallelism`, with its `checkArgument`: `0 < max_parallelism <= 2^15`.
    pub fn with_max_parallelism(mut self, max_parallelism: i32) -> Result<Self, GraphError> {
        if max_parallelism <= 0 || max_parallelism > UPPER_BOUND_MAX_PARALLELISM {
            return Err(GraphError::InvalidMaxParallelism { max_parallelism });
        }
        self.max_parallelism = max_parallelism;
        Ok(self)
    }

    /// Flink `getId`.
    pub fn id(&self) -> i32 {
        self.id
    }

    /// Flink `getName`.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Flink `getUid`.
    pub fn uid(&self) -> Option<&str> {
        self.uid.as_deref()
    }

    /// Flink `getUserProvidedNodeHash`.
    pub fn user_provided_node_hash(&self) -> Option<&str> {
        self.user_provided_node_hash.as_deref()
    }

    /// Flink `getParallelism`.
    pub fn parallelism(&self) -> i32 {
        self.parallelism
    }

    /// Flink `getMaxParallelism`: `-1` when it was not set.
    pub fn max_parallelism(&self) -> i32 {
        self.max_parallelism
    }

    /// Flink `getOutputType`.
    pub fn output_type(&self) -> ElementType {
        self.output_type
    }

    /// What the transformation does.
    pub fn kind(&self) -> &TransformationKind {
        &self.kind
    }

    /// Flink `getInputs`.
    pub fn inputs(&self) -> Vec<&Arc<Transformation>> {
        match &self.kind {
            TransformationKind::Source { .. } => Vec::new(),
            TransformationKind::OneInput { input, .. } => vec![input],
        }
    }
}
