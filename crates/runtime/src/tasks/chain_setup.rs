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
// streaming/runtime/tasks/RegularOperatorChain.java (`createOperatorWrapper`, the constructor)
// and streaming/api/operators/StreamOperatorFactoryUtil.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The task's building of its operator chain: the operators' parameters, processing time
//! services and mailbox executors, and the event dispatcher.
//!
//! Flink's `RegularOperatorChain` builds the chain inside the task, from the job's `StreamConfig`
//! and the operators' factories (`StreamOperatorFactory`): it creates each operator from its
//! factory with `StreamOperatorParameters`, gives it a processing time service whose timers put
//! mails in the task's mailbox at the operator's priority (its chain index), registers the
//! operators that handle events of their coordinator with the event dispatcher, and wraps each
//! operator for the chain.
//!
//! The executable job graph that holds the factories is the next ticket's. Until then the
//! composition root passes the task a closure that creates the operators with the factories'
//! work: [`ChainSetup::chained_operator`] and [`ChainSetup::head_operator`] do for each what
//! `StreamOperatorFactoryUtil.createOperator` and `createOperatorWrapper` do, and the closure
//! links the operators' outputs (the typed work that Java's output collector builders do).
//!
//! The chain is created tail first, because an operator's output is the next operator's input:
//! the closure creates the last operator, then the one before it, up to the head, which is the
//! operator the task drives. The chain index of an operator, which is the priority of its mailbox
//! executor, is its position from the head; the closure says how many operators there are, so each
//! knows its position when it is created.

use crate::availability::AvailabilityProvider;
use crate::chain::{
    OperatorEventDispatcher, OperatorServices, RecordWriterOutput, RegularOperatorChain,
    TaskOperatorEventGateway,
};
use crate::coordination::OperatorEvent;
use crate::jobgraph::OperatorId;
use crate::operators::{
    OperatorError, OperatorEventGateway, OperatorEventHandler, Output, StreamOperator,
    StreamOperatorParameters,
};
use crate::tasks::mailbox::MailboxExecutor;
use crate::tasks::processing_time_service_impl::{ProcessingTimeServiceImpl, TimerCallbacks};
use crate::tasks::task_context::TaskMailboxExecutor;
use crate::tasks::timer_service::TimerService;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

/// The head operator and its output, which the closure that builds the chain returns.
pub struct ChainParts<OUT, OP> {
    pub main_operator: Rc<RefCell<OP>>,
    pub main_operator_output: Rc<RefCell<dyn Output<OUT>>>,
    /// Flink `getChainAvailabilityProvider`: whether the chain can take more input, for an
    /// operator that bounds what it buffers. `None` for a chain that always can.
    pub availability: Option<Box<dyn AvailabilityProvider>>,
}

impl<OUT, OP> ChainParts<OUT, OP> {
    /// The head and its output, for a chain that is always available.
    pub fn new(
        main_operator: Rc<RefCell<OP>>,
        main_operator_output: Rc<RefCell<dyn Output<OUT>>>,
    ) -> Self {
        Self {
            main_operator,
            main_operator_output,
            availability: None,
        }
    }
}

/// The creation of the operators of one chain: Flink's `StreamOperatorFactoryUtil` and the
/// wrapper creation of `RegularOperatorChain`, for the operators the closure creates.
pub struct ChainSetup {
    timer_service: Arc<dyn TimerService>,
    callbacks: Rc<TimerCallbacks>,
    main_mailbox: TaskMailboxExecutor,
    dispatcher: Rc<OperatorEventDispatcher>,
    length: usize,
    /// The operators created so far, the last of the chain first.
    chained: Vec<(Rc<RefCell<dyn StreamOperator>>, OperatorServices)>,
    head_services: Option<OperatorServices>,
}

impl ChainSetup {
    pub(crate) fn new(
        length: usize,
        timer_service: Arc<dyn TimerService>,
        callbacks: Rc<TimerCallbacks>,
        main_mailbox: TaskMailboxExecutor,
        dispatcher: Rc<OperatorEventDispatcher>,
    ) -> Self {
        assert!(length > 0, "a chain has at least its head operator");
        Self {
            timer_service,
            callbacks,
            main_mailbox,
            dispatcher,
            length,
            chained: Vec::with_capacity(length - 1),
            head_services: None,
        }
    }

    /// Flink `OperatorEventDispatcher.getOperatorEventGateway`: how an operator sends events to
    /// its coordinator.
    pub fn operator_event_gateway(&self, operator: OperatorId) -> Rc<dyn OperatorEventGateway> {
        self.dispatcher.get_operator_event_gateway(operator)
    }

    /// Flink `registerEventHandler`: the operator receives the events of its coordinator.
    pub fn register_event_handler(
        &self,
        operator: OperatorId,
        handler: Rc<RefCell<dyn OperatorEventHandler>>,
    ) {
        self.dispatcher.register_event_handler(operator, handler);
    }

    /// The services of the next operator: its processing time service (whose timers put mails at
    /// its priority) and its mailbox executor, at its chain index.
    fn services(&self, position: usize) -> (OperatorServices, Rc<ProcessingTimeServiceImpl>) {
        let priority = i32::try_from(position).unwrap_or(i32::MAX);
        let executor: TaskMailboxExecutor =
            MailboxExecutor::new(Arc::clone(self.main_mailbox.mailbox()), priority);
        let service = Rc::new(ProcessingTimeServiceImpl::new(
            Arc::clone(&self.timer_service),
            Rc::clone(&self.callbacks),
            executor.clone(),
        ));
        (
            OperatorServices {
                processing_time_service: Some(Rc::clone(&service) as _),
                mailbox_executor: executor,
            },
            service,
        )
    }

    /// Flink `StreamOperatorFactoryUtil.createOperator` for an operator after the head: creates
    /// the operator from `output` (where it emits) and its processing time service. The
    /// operators are created from the last to the one after the head.
    pub fn chained_operator<OUT, OP>(
        &mut self,
        operator_id: OperatorId,
        output: Rc<RefCell<dyn Output<OUT>>>,
        create: impl FnOnce(StreamOperatorParameters<OUT>) -> OP,
    ) -> Rc<RefCell<OP>>
    where
        OP: StreamOperator + 'static,
    {
        assert!(
            self.chained.len() + 1 < self.length,
            "the chain has {} operators, and the head is created last",
            self.length
        );
        // The last operator is at the end: positions count from the head.
        let position = self.length - 1 - self.chained.len();
        let (services, service) = self.services(position);
        let operator = Rc::new(RefCell::new(create(
            StreamOperatorParameters::new(operator_id, output)
                .with_processing_time_service(service),
        )));
        self.chained.push((
            Rc::clone(&operator) as Rc<RefCell<dyn StreamOperator>>,
            services,
        ));
        operator
    }

    /// Flink `StreamOperatorFactoryUtil.createOperator` for the head, the last one created.
    pub fn head_operator<OUT, OP>(
        &mut self,
        operator_id: OperatorId,
        output: Rc<RefCell<dyn Output<OUT>>>,
        create: impl FnOnce(StreamOperatorParameters<OUT>) -> OP,
    ) -> Rc<RefCell<OP>>
    where
        OP: StreamOperator + 'static,
    {
        assert!(
            self.chained.len() + 1 == self.length,
            "the head is created after the {} operators that follow it",
            self.length - 1
        );
        assert!(self.head_services.is_none(), "the head is created once");
        let (services, service) = self.services(0);
        let operator = Rc::new(RefCell::new(create(
            StreamOperatorParameters::new(operator_id, output)
                .with_processing_time_service(service),
        )));
        self.head_services = Some(services);
        operator
    }

    /// The chain of the operators created: Flink's `RegularOperatorChain` constructor.
    pub(crate) fn build<OUT, OP>(
        mut self,
        parts: ChainParts<OUT, OP>,
        stream_outputs: Vec<Box<dyn RecordWriterOutput>>,
    ) -> Result<RegularOperatorChain<OUT, OP>, OperatorError>
    where
        OP: StreamOperator + 'static,
    {
        let head_services = self
            .head_services
            .take()
            .ok_or("the chain's head operator was not created")?;
        if self.chained.len() + 1 != self.length {
            return Err(format!(
                "the chain was declared with {} operators, and {} were created",
                self.length,
                self.chained.len() + 1
            )
            .into());
        }
        Ok(RegularOperatorChain::new(
            self.chained,
            parts.main_operator,
            head_services,
            parts.main_operator_output,
            stream_outputs,
            self.dispatcher,
        ))
    }
}

/// How the operators' events to their coordinators leave the task: the environment's sender.
pub(crate) struct EventSenderGateway {
    pub(crate) sender: Arc<dyn crate::tasks::environment::OperatorCoordinatorEventSender>,
}

impl TaskOperatorEventGateway for EventSenderGateway {
    fn send_operator_event_to_coordinator(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) {
        self.sender
            .send_operator_event_to_coordinator(operator, event);
    }
}
