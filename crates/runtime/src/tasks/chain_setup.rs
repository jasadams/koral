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
// and streaming/api/operators/{StreamOperatorFactoryUtil,StreamOperatorFactory,StreamOperatorParameters}.java and
// streaming/runtime/tasks/OperatorChain.java (`createOutputCollector`, `createChainedOperator`) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The task's building of its operator chain from the head's [`StreamConfig`]: each operator is
//! created by its factory, the outputs are linked, and every operator gets its processing time
//! service, mailbox executor and event handler registration.
//!
//! Flink's `OperatorChain` does this in `createOutputCollector` and `createChainedOperator`: for
//! an operator it first creates the operators chained after it (the targets of its chained
//! out-edges) and an output that feeds them (`ChainingOutput`, or a `BroadcastingOutputCollector`
//! for several, wrapped in a `CountingOutput`), then creates the operator with
//! `StreamOperatorFactoryUtil.createOperator`, which gives it its `StreamOperatorParameters` and
//! processing time service. The chain is therefore created from its last operator to the head. The
//! chain index of an operator is the priority of its mailbox executor, counted from the head at 0.
//!
//! How the Java maps:
//!
//! - The element type of an edge is a Java generic that erases at runtime. Here an output and an
//!   input are carried as [`ErasedOutput`] and [`ErasedInput`], which hold the typed
//!   `Rc<RefCell<dyn Output<T>>>`/`Rc<RefCell<dyn Input<T>>>` and are recovered by the factory
//!   that knows `T` (Rust-forced: `dyn` hides the type parameters). The graph already refused an
//!   edge whose types differ.
//! - The task is generic over its head operator (`StreamTask<OUT, OP>`), so the head's operator
//!   is recovered from the created operator by its type; any other operator is reached by its
//!   stream node id ([`BuiltChain::operator`]).
//! - The operators' metric group is not ported; the number of records an operator emitted is
//!   counted in a [`Cell`](std::cell::Cell) per operator, which is what `CountingOutput` counts.
//! - Not ported: chained sources, side outputs, record writer (network) outputs and watermark
//!   gauges.

use crate::chain::{
    BroadcastingOutputCollector, ChainingOutput, CountingOutput, OperatorEventDispatcher,
    OperatorServices, RegularOperatorChain, TaskOperatorEventGateway,
};
use crate::coordination::OperatorEvent;
use crate::graph::StreamConfig;
use crate::jobgraph::OperatorId;
use crate::operators::{
    Input, OperatorError, OperatorEventGateway, OperatorEventHandler, Output, StreamOperator,
    StreamOperatorParameters,
};
use crate::tasks::environment::Environment;
use crate::tasks::mailbox::MailboxExecutor;
use crate::tasks::processing_time_service_impl::{ProcessingTimeServiceImpl, TimerCallbacks};
use crate::tasks::task_context::TaskMailboxExecutor;
use crate::tasks::timer_service::TimerService;
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

/// What an operator emits into, with its element type erased. See the [module
/// documentation](self).
#[derive(Clone)]
pub struct ErasedOutput(Rc<dyn Any>);

impl ErasedOutput {
    pub fn new<T: 'static>(output: Rc<RefCell<dyn Output<T>>>) -> Self {
        Self(Rc::new(output))
    }

    /// The typed output; fails when the elements are not `T`.
    pub fn downcast<T: 'static>(&self) -> Result<Rc<RefCell<dyn Output<T>>>, OperatorError> {
        self.0
            .downcast_ref::<Rc<RefCell<dyn Output<T>>>>()
            .cloned()
            .ok_or_else(|| {
                format!("the output does not emit {}", std::any::type_name::<T>()).into()
            })
    }
}

/// What an operator reads from upstream, with its element type erased.
#[derive(Clone)]
pub struct ErasedInput(Rc<dyn Any>);

impl ErasedInput {
    pub fn new<T: 'static>(input: Rc<RefCell<dyn Input<T>>>) -> Self {
        Self(Rc::new(input))
    }

    /// The typed input; fails when the elements are not `T`.
    pub fn downcast<T: 'static>(&self) -> Result<Rc<RefCell<dyn Input<T>>>, OperatorError> {
        self.0
            .downcast_ref::<Rc<RefCell<dyn Input<T>>>>()
            .cloned()
            .ok_or_else(|| format!("the input does not take {}", std::any::type_name::<T>()).into())
    }
}

/// Flink's `OperatorChain.createOutputCollector` for elements of type `T`: the output that feeds
/// the chained `inputs` (none: an empty broadcast, as Flink's chain has at its end; one: a
/// `ChainingOutput`; several: a `BroadcastingOutputCollector` of them), counting the records when
/// given a counter (`CountingOutput`). A factory implements
/// [`StreamOperatorFactory::create_output`](crate::graph::StreamOperatorFactory::create_output) with it.
pub fn chaining_output<T: 'static>(
    inputs: &[ErasedInput],
    counter: Option<Rc<Cell<u64>>>,
) -> Result<ErasedOutput, OperatorError> {
    let mut outputs: Vec<Rc<RefCell<dyn Output<T>>>> = Vec::with_capacity(inputs.len());
    for input in inputs {
        outputs.push(Rc::new(RefCell::new(ChainingOutput::new(
            input.downcast::<T>()?,
        ))));
    }
    let output: Rc<RefCell<dyn Output<T>>> = if outputs.len() == 1 {
        outputs.remove(0)
    } else {
        Rc::new(RefCell::new(BroadcastingOutputCollector::new(outputs)))
    };
    let output = match counter {
        Some(counter) => Rc::new(RefCell::new(CountingOutput::new(output, counter))),
        None => output,
    };
    Ok(ErasedOutput::new(output))
}

/// The operator a factory created: the operator as the chain holds it, what feeds it, and the
/// typed handle by which the task or the job reaches it.
#[derive(Clone)]
pub struct CreatedOperator {
    operator: Rc<RefCell<dyn StreamOperator>>,
    input: Option<ErasedInput>,
    typed: Rc<dyn Any>,
}

impl CreatedOperator {
    /// An operator that reads elements of type `IN` (Flink's `OneInputStreamOperator`).
    pub fn one_input<IN, OP>(operator: Rc<RefCell<OP>>) -> Self
    where
        IN: 'static,
        OP: StreamOperator + Input<IN> + 'static,
    {
        let input: Rc<RefCell<dyn Input<IN>>> = Rc::clone(&operator) as _;
        Self {
            operator: Rc::clone(&operator) as _,
            input: Some(ErasedInput::new(input)),
            typed: Rc::new(operator),
        }
    }

    /// An operator without an input: a source.
    pub fn source<OP: StreamOperator + 'static>(operator: Rc<RefCell<OP>>) -> Self {
        Self {
            operator: Rc::clone(&operator) as _,
            input: None,
            typed: Rc::new(operator),
        }
    }

    /// The operator as a `StreamOperator`.
    pub fn operator(&self) -> &Rc<RefCell<dyn StreamOperator>> {
        &self.operator
    }

    /// The operator as its own type, `None` for another type.
    pub fn typed<OP: 'static>(&self) -> Option<Rc<RefCell<OP>>> {
        self.typed.downcast_ref::<Rc<RefCell<OP>>>().cloned()
    }
}

/// What a factory is given to create its operator: Flink's `StreamOperatorFactoryUtil.createOperator`
/// arguments (the operator id, the processing time service and the event dispatcher) and the
/// task's environment.
pub struct OperatorFactoryContext<'a> {
    operator_id: OperatorId,
    processing_time_service: Rc<ProcessingTimeServiceImpl>,
    dispatcher: &'a OperatorEventDispatcher,
    environment: &'a Environment,
}

impl OperatorFactoryContext<'_> {
    /// Flink `getOperatorID`.
    pub fn operator_id(&self) -> OperatorId {
        self.operator_id
    }

    /// Flink `StreamOperatorParameters.getContainingTask().getEnvironment()`.
    pub fn environment(&self) -> &Environment {
        self.environment
    }

    /// Flink `StreamOperatorParameters`: the operator id, the output and the processing time
    /// service of the operator.
    pub fn parameters<OUT: 'static>(
        &self,
        output: &ErasedOutput,
    ) -> Result<StreamOperatorParameters<OUT>, OperatorError> {
        Ok(
            StreamOperatorParameters::new(self.operator_id, output.downcast::<OUT>()?)
                .with_processing_time_service(Rc::clone(&self.processing_time_service) as _),
        )
    }

    /// Flink `OperatorEventDispatcher.getOperatorEventGateway`: how the operator sends events to
    /// its coordinator.
    pub fn operator_event_gateway(&self) -> Rc<dyn OperatorEventGateway> {
        self.dispatcher.get_operator_event_gateway(self.operator_id)
    }

    /// Flink `registerEventHandler`: the operator receives the events of its coordinator.
    pub fn register_event_handler(&self, handler: Rc<RefCell<dyn OperatorEventHandler>>) {
        self.dispatcher
            .register_event_handler(self.operator_id, handler);
    }
}

/// A chain built from a head's config.
pub struct BuiltChain {
    chained: Vec<(Rc<RefCell<dyn StreamOperator>>, OperatorServices)>,
    head: CreatedOperator,
    head_services: OperatorServices,
    head_output: ErasedOutput,
    dispatcher: Rc<OperatorEventDispatcher>,
    handles: ChainHandles,
}

/// What the task and the job read from a chain once it is built.
pub struct ChainHandles {
    created: BTreeMap<i32, CreatedOperator>,
    records_out: BTreeMap<i32, Rc<Cell<u64>>>,
}

impl ChainHandles {
    /// The operator of stream node `vertex_id` as its own type.
    pub fn operator<OP: 'static>(&self, vertex_id: i32) -> Option<Rc<RefCell<OP>>> {
        self.created.get(&vertex_id)?.typed::<OP>()
    }

    /// The number of records the operator of stream node `vertex_id` emitted.
    pub fn records_out(&self, vertex_id: i32) -> Option<u64> {
        self.records_out
            .get(&vertex_id)
            .map(|counter| counter.get())
    }
}

impl BuiltChain {
    /// Flink's `RegularOperatorChain` constructor over the operators created, whose head is a
    /// `OP` emitting `OUT`.
    pub(crate) fn into_chain<OUT: 'static, OP: StreamOperator + 'static>(
        self,
    ) -> Result<(RegularOperatorChain<OUT, OP>, ChainHandles), OperatorError> {
        let main_operator = self
            .head
            .typed::<OP>()
            .ok_or_else(|| format!("the head operator is not a {}", std::any::type_name::<OP>()))?;
        let chain = RegularOperatorChain::new(
            self.chained,
            main_operator,
            self.head_services,
            self.head_output.downcast::<OUT>()?,
            Vec::new(),
            self.dispatcher,
        );
        Ok((chain, self.handles))
    }
}

/// Creates the operators of a chain.
pub(crate) struct ChainBuilder<'a> {
    timer_service: Arc<dyn TimerService>,
    callbacks: Rc<TimerCallbacks>,
    main_mailbox: TaskMailboxExecutor,
    dispatcher: Rc<OperatorEventDispatcher>,
    environment: &'a Environment,
    configs: BTreeMap<i32, &'a StreamConfig>,
    chained: Vec<(Rc<RefCell<dyn StreamOperator>>, OperatorServices)>,
    created: BTreeMap<i32, CreatedOperator>,
    records_out: BTreeMap<i32, Rc<Cell<u64>>>,
}

impl<'a> ChainBuilder<'a> {
    pub(crate) fn new(
        timer_service: Arc<dyn TimerService>,
        callbacks: Rc<TimerCallbacks>,
        main_mailbox: TaskMailboxExecutor,
        dispatcher: Rc<OperatorEventDispatcher>,
        environment: &'a Environment,
    ) -> Self {
        Self {
            timer_service,
            callbacks,
            main_mailbox,
            dispatcher,
            environment,
            configs: BTreeMap::new(),
            chained: Vec::new(),
            created: BTreeMap::new(),
            records_out: BTreeMap::new(),
        }
    }

    /// The services of the operator at `position` in the chain: its processing time service
    /// (whose timers put mails at its priority) and its mailbox executor.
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

    /// Flink `OperatorChain.createOutputCollector` and `createChainedOperator`, from the head.
    pub(crate) fn build(mut self, head: &'a StreamConfig) -> Result<BuiltChain, OperatorError> {
        self.configs.insert(head.vertex_id(), head);
        for (id, config) in head.transitive_chained_task_configs() {
            self.configs.insert(*id, config);
        }
        let (head_services, head_output) = self.create(head)?;
        let head_created = self
            .created
            .get(&head.vertex_id())
            .cloned()
            .ok_or("the head operator was not created")?;
        Ok(BuiltChain {
            chained: self.chained,
            head: head_created,
            head_services,
            head_output,
            dispatcher: self.dispatcher,
            handles: ChainHandles {
                created: self.created,
                records_out: self.records_out,
            },
        })
    }

    /// Creates the operators chained after `config`, then `config`'s own, and returns its
    /// services and output.
    fn create(
        &mut self,
        config: &'a StreamConfig,
    ) -> Result<(OperatorServices, ErasedOutput), OperatorError> {
        let mut inputs = Vec::with_capacity(config.chained_outputs().len());
        for edge in config.chained_outputs() {
            let target = *self.configs.get(&edge.target_id()).ok_or_else(|| {
                format!(
                    "the chained operator {} is not in the chain",
                    edge.target_id()
                )
            })?;
            let (services, _) = self.create(target)?;
            let created = &self.created[&target.vertex_id()];
            inputs.push(created.input.clone().ok_or_else(|| {
                format!("the chained operator {} takes no input", target.vertex_id())
            })?);
            self.chained.push((Rc::clone(&created.operator), services));
        }

        let counter = Rc::new(Cell::new(0));
        let factory = config.stream_operator_factory();
        let output = factory.create_output(&inputs, Some(Rc::clone(&counter)))?;
        let position = config.chain_index().saturating_sub(1);
        let (services, service) = self.services(position);
        let context = OperatorFactoryContext {
            operator_id: config.operator_id(),
            processing_time_service: service,
            dispatcher: &self.dispatcher,
            environment: self.environment,
        };
        let created = factory.create_stream_operator(&context, output.clone())?;
        self.records_out.insert(config.vertex_id(), counter);
        self.created.insert(config.vertex_id(), created);
        Ok((services, output))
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
