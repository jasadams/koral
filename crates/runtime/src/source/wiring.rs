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
// Modified for Koral from flink-runtime
// runtime/operators/coordination/{OperatorCoordinatorHolder,OperatorEventGateway} and
// runtime/executiongraph (`SubtaskAccess` over an execution) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The wiring between a source operator and its coordinator that every composition of the two
//! needs: the job context the coordinator reports failures to, the gateway through which the
//! operator's events go, the subtask access through which the coordinator's events come, and
//! the reader's view of its task.
//!
//! What differs between compositions is the transport: the job puts an event on the
//! coordinator thread's executor and on the task's mailbox; a deterministic test puts it on a
//! queue it pumps. The transport is the two traits [`OperatorCoordinatorEventSender`] (to the
//! coordinator) and [`SubtaskEventDelivery`] (to the operator).

use crate::concurrent::CompletableFuture;
use crate::coordination::{
    Context, ExecutionAttemptId, JobId, OperatorEvent, SubtaskAccess, SubtaskAccessFactory,
};
use crate::jobgraph::OperatorId;
use crate::operators::OperatorEventGateway;
use crate::source::event::{RequestSplitEvent, SourceEventWrapper};
use crate::tasks::OperatorCoordinatorEventSender;
use koral_connector_api::SourceEvent;
use koral_connector_api::config::Configuration;
use koral_connector_api::source::SourceReaderContext;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// What a job does with the failure a coordinator reports.
pub type FailJob = Arc<dyn Fn(String) + Send + Sync + 'static>;

/// Flink's `OperatorCoordinator.Context` of a job at parallelism one.
pub struct JobContext {
    job_id: JobId,
    operator_id: OperatorId,
    fail_job: FailJob,
}

impl JobContext {
    pub fn new(job_id: JobId, operator_id: OperatorId, fail_job: FailJob) -> Self {
        Self {
            job_id,
            operator_id,
            fail_job,
        }
    }
}

impl Context for JobContext {
    fn job_id(&self) -> JobId {
        self.job_id
    }

    fn operator_id(&self) -> OperatorId {
        self.operator_id
    }

    fn fail_job(&self, cause: String) {
        (self.fail_job)(cause);
    }

    fn current_parallelism(&self) -> usize {
        1
    }

    fn is_concurrent_execution_attempts_supported(&self) -> bool {
        false
    }
}

/// How the coordinator's events reach the operator.
pub trait SubtaskEventDelivery: Send + Sync {
    /// The future completes when the event was delivered (or failed to be).
    fn deliver(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()>;
}

/// Flink's `OperatorEventGateway` over a sender: the operator's events go to its coordinator.
pub struct SenderGateway {
    operator: OperatorId,
    sender: Arc<dyn OperatorCoordinatorEventSender>,
}

impl SenderGateway {
    pub fn new(operator: OperatorId, sender: Arc<dyn OperatorCoordinatorEventSender>) -> Self {
        Self { operator, sender }
    }
}

impl OperatorEventGateway for SenderGateway {
    fn send_event_to_coordinator(&self, event: Box<dyn OperatorEvent>) {
        self.sender
            .send_operator_event_to_coordinator(self.operator, event);
    }
}

/// The coordinator's view of the one subtask: Flink's `SubtaskAccess`.
pub struct OperatorAccess {
    attempt: ExecutionAttemptId,
    delivery: Arc<dyn SubtaskEventDelivery>,
}

impl OperatorAccess {
    pub fn new(attempt: ExecutionAttemptId, delivery: Arc<dyn SubtaskEventDelivery>) -> Self {
        Self { attempt, delivery }
    }
}

impl SubtaskAccess for OperatorAccess {
    fn attempt(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn subtask(&self) -> usize {
        0
    }

    fn is_running(&self) -> bool {
        true
    }

    fn send_event(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()> {
        self.delivery.deliver(event)
    }
}

/// The subtask has an execution to talk to only once it is ready, as in Flink where the
/// executions exist after the coordinator was created.
pub struct OperatorAccessFactory {
    access: Arc<OperatorAccess>,
    ready: Arc<AtomicBool>,
}

impl OperatorAccessFactory {
    pub fn new(access: Arc<OperatorAccess>, ready: Arc<AtomicBool>) -> Self {
        Self { access, ready }
    }
}

impl SubtaskAccessFactory for OperatorAccessFactory {
    fn accesses_for_subtask(&self, subtask: usize) -> Vec<Arc<dyn SubtaskAccess>> {
        if subtask == 0 && self.ready.load(Ordering::SeqCst) {
            vec![Arc::clone(&self.access) as Arc<dyn SubtaskAccess>]
        } else {
            Vec::new()
        }
    }
}

/// The reader's view of its task: a split request becomes a `RequestSplitEvent`.
pub struct ReaderContext {
    operator: OperatorId,
    sender: Arc<dyn OperatorCoordinatorEventSender>,
    configuration: Configuration,
}

impl ReaderContext {
    pub fn new(
        operator: OperatorId,
        sender: Arc<dyn OperatorCoordinatorEventSender>,
        configuration: Configuration,
    ) -> Self {
        Self {
            operator,
            sender,
            configuration,
        }
    }
}

impl SourceReaderContext for ReaderContext {
    fn local_host_name(&self) -> &str {
        "localhost"
    }

    fn index_of_subtask(&self) -> usize {
        0
    }

    fn send_split_request(&self) {
        self.sender.send_operator_event_to_coordinator(
            self.operator,
            Box::new(RequestSplitEvent::new(Some("localhost".to_owned()))),
        );
    }

    fn send_source_event_to_coordinator(&self, event: Box<dyn SourceEvent>) {
        self.sender.send_operator_event_to_coordinator(
            self.operator,
            Box::new(SourceEventWrapper::new(event)),
        );
    }

    fn configuration(&self) -> Configuration {
        self.configuration.clone()
    }
}
