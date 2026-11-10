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
// Modified for Koral from flink-runtime streaming/api/operators/SourceOperatorFactory.java and
// streaming/api/operators/coordination/OperatorCoordinator.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `SourceOperatorFactory` and `CoordinatedOperatorFactory`: the factory a source
//! transformation holds, which creates the [`SourceOperator`] where the task runs and the source
//! coordinator where the job master runs.
//!
//! How the Java maps:
//!
//! - The factory holds the source through `Source<Change, ErasedSplit, ErasedEnumCheckpoint>`
//!   (`koral_connector_api::erased_source`): Java erases the split and checkpoint types of a
//!   `Source<?, ?, ?>`, and Rust cannot (Rust-forced).
//! - Flink's `getCoordinatorProvider` returns a `SourceCoordinatorProvider`, which the job master
//!   runs through `OperatorCoordinatorHolder` with executors it creates from factories. This job
//!   runs one coordinator on executors the job supplies, so the factory creates the
//!   [`SourceCoordinator`] against those executors; `RecreateOnResetOperatorCoordinator` is not
//!   used here (deferred with the coordinator's executor factories).
//! - Event time is not used: a record keeps the timestamp it came with
//!   (`WatermarkStrategy.noWatermarks()` and a record-timestamp assigner).
//! - Not ported: `isStreamSource`'s legacy counterpart, `getSourceReaderFactory` hooks for
//!   `SourceReaderFactory` overrides, and the watermark alignment parameters.

use crate::coordination::{CoordinatorExecutor, JobId, OperatorCoordinator};
use crate::executor_notifier::ScheduledExecutor;
use crate::graph::{ChainingStrategy, ElementType, StreamOperatorFactory};
use crate::jobgraph::OperatorId;
use crate::operators::{OperatorError, OperatorEventHandler};
use crate::source::blocking::blocking_reader_closer;
use crate::source::coordinator::{SourceCoordinator, SourceCoordinatorContext};
use crate::source::operator::SourceOperator;
use crate::source::timestamps::NoOpTimestampsAndWatermarks;
use crate::source::tracker::SplitAssignmentTracker;
use crate::source::wiring::{FailJob, JobContext, ReaderContext};
use crate::tasks::{
    CreatedOperator, ErasedInput, ErasedOutput, OperatorFactoryContext, chaining_output,
};
use koral_connector_api::config::Configuration;
use koral_connector_api::eventtime::TimestampAssigner;
use koral_connector_api::source::{Source, SourceReaderContext};
use koral_connector_api::{ErasedEnumCheckpoint, ErasedSplit, SimpleVersionedSerializer};
use koral_types::Change;
use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

/// A source of changes with its split and enumerator checkpoint types erased.
pub type ChangeSource =
    dyn Source<Record = Change, Split = ErasedSplit, EnumCheckpoint = ErasedEnumCheckpoint>;

/// How long the task waits for a reader to close.
pub const READER_CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// What the job master gives a coordinator it creates: Flink's `OperatorCoordinator.Context`
/// and the executors the coordinator runs on.
pub struct CoordinatorCreation {
    pub job_id: JobId,
    pub operator_id: OperatorId,
    pub coordinator_executor: Arc<dyn CoordinatorExecutor>,
    pub worker_executor: Arc<dyn ScheduledExecutor>,
    /// Fails the job: a coordinator failure fails it, as in Flink.
    pub fail_job: FailJob,
}

/// Flink's `CoordinatedOperatorFactory`: an operator with a coordinator on the job master.
pub trait CoordinatedOperatorFactory {
    /// Flink `getCoordinatorProvider(operatorName, operatorID)`, and the provider's `create`.
    fn create_coordinator(
        &self,
        operator_name: &str,
        creation: CoordinatorCreation,
    ) -> Box<dyn OperatorCoordinator>;
}

/// The split serializer of the source, as the operator takes it.
struct SerializerAdapter<S>(Arc<dyn SimpleVersionedSerializer<S> + Send + Sync>);

impl<S> SimpleVersionedSerializer<S> for SerializerAdapter<S> {
    fn version(&self) -> i32 {
        self.0.version()
    }

    fn serialize(&self, value: &S) -> io::Result<Vec<u8>> {
        self.0.serialize(value)
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<S> {
        self.0.deserialize(version, bytes)
    }
}

/// A record keeps the timestamp it came with.
struct RecordTimestamps;

impl TimestampAssigner<Change> for RecordTimestamps {
    fn extract_timestamp(&mut self, _element: &Change, record_timestamp: i64) -> i64 {
        record_timestamp
    }
}

/// Flink's `SourceOperatorFactory`.
pub struct SourceOperatorFactory {
    source: Arc<ChangeSource>,
    chaining_strategy: ChainingStrategy,
}

impl SourceOperatorFactory {
    pub fn new(source: Arc<ChangeSource>) -> Self {
        Self {
            source,
            chaining_strategy: ChainingStrategy::DEFAULT,
        }
    }

    /// Flink `getSource`.
    pub fn source(&self) -> &Arc<ChangeSource> {
        &self.source
    }
}

impl StreamOperatorFactory for SourceOperatorFactory {
    fn chaining_strategy(&self) -> ChainingStrategy {
        self.chaining_strategy
    }

    fn set_chaining_strategy(&mut self, strategy: ChainingStrategy) {
        self.chaining_strategy = strategy;
    }

    fn is_stream_source(&self) -> bool {
        true
    }

    fn input_type(&self) -> Option<ElementType> {
        None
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
        // The parameters first: a failure after the reader exists would leak it.
        let parameters = context.parameters::<Change>(&output)?;
        let reader = self.source.create_reader(Rc::new(ReaderContext::new(
            context.operator_id(),
            Arc::clone(&context.environment().operator_coordinator_event_sender),
            Configuration::new(),
        )) as Rc<dyn SourceReaderContext>)?;
        let operator = Rc::new(RefCell::new(SourceOperator::new(
            parameters,
            reader,
            Rc::new(SerializerAdapter(self.source.split_serializer())),
            context.operator_event_gateway(),
            Box::new(NoOpTimestampsAndWatermarks::new(Rc::new(RefCell::new(
                RecordTimestamps,
            )))),
            0,
            "localhost".to_owned(),
            false,
            blocking_reader_closer(READER_CLOSE_TIMEOUT),
        )));
        context
            .register_event_handler(Rc::clone(&operator) as Rc<RefCell<dyn OperatorEventHandler>>);
        Ok(CreatedOperator::source(operator))
    }

    fn as_coordinated(&self) -> Option<&dyn CoordinatedOperatorFactory> {
        Some(self)
    }
}

impl CoordinatedOperatorFactory for SourceOperatorFactory {
    fn create_coordinator(
        &self,
        operator_name: &str,
        creation: CoordinatorCreation,
    ) -> Box<dyn OperatorCoordinator> {
        let context = Arc::new(SourceCoordinatorContext::new(
            Arc::clone(&creation.coordinator_executor),
            creation.worker_executor,
            Arc::new(JobContext::new(
                creation.job_id,
                creation.operator_id,
                creation.fail_job,
            )),
            self.source.split_serializer(),
            SplitAssignmentTracker::new(),
            false,
        ));
        Box::new(SourceCoordinator::new(
            operator_name,
            Arc::clone(&self.source),
            context,
        ))
    }
}
