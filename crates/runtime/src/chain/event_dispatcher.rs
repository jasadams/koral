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
// streaming/runtime/tasks/OperatorEventDispatcherImpl.java,
// runtime/operators/coordination/OperatorEventDispatcher.java and
// runtime/taskmanager/TaskOperatorEventGateway (the `TaskOperatorEventGateway` interface) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `OperatorEventDispatcherImpl`: routes the events between the operators of a task and
//! their coordinators.
//!
//! Java serializes an event (`SerializedValue<OperatorEvent>`) because the coordinator is in
//! another process; here the coordinator is in the same one, so an event moves as a value, which
//! is Java-only machinery not ported.

use crate::coordination::OperatorEvent;
use crate::jobgraph::OperatorId;
use crate::operators::{OperatorEventGateway, OperatorEventHandler};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

/// Flink's `TaskOperatorEventGateway`: how the task sends an event from an operator to its
/// coordinator.
pub trait TaskOperatorEventGateway {
    fn send_operator_event_to_coordinator(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    );
}

/// Flink's `OperatorEventDispatcherImpl`.
pub struct OperatorEventDispatcher {
    to_coordinator: Rc<dyn TaskOperatorEventGateway>,
    handlers: RefCell<BTreeMap<OperatorId, Rc<RefCell<dyn OperatorEventHandler>>>>,
}

impl OperatorEventDispatcher {
    pub fn new(to_coordinator: Rc<dyn TaskOperatorEventGateway>) -> Self {
        Self {
            to_coordinator,
            handlers: RefCell::new(BTreeMap::new()),
        }
    }

    /// Flink `registerEventHandler`. Flink refuses a second handler for one operator.
    pub fn register_event_handler(
        &self,
        operator: OperatorId,
        handler: Rc<RefCell<dyn OperatorEventHandler>>,
    ) {
        let previous = self.handlers.borrow_mut().insert(operator, handler);
        assert!(
            previous.is_none(),
            "an event handler is already registered for operator {operator}"
        );
    }

    /// Flink `dispatchEventToHandlers`. Flink fails for an operator with no handler.
    pub fn dispatch_event_to_handlers(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), String> {
        let handler = self.handlers.borrow().get(&operator).cloned();
        match handler {
            Some(handler) => {
                handler.borrow_mut().handle_operator_event(event);
                Ok(())
            }
            None => Err(format!(
                "Operator {operator} has no registered event handler"
            )),
        }
    }

    /// Flink `getOperatorEventGateway`: the gateway of one operator.
    pub fn get_operator_event_gateway(&self, operator: OperatorId) -> Rc<dyn OperatorEventGateway> {
        Rc::new(OperatorGateway {
            operator,
            to_coordinator: Rc::clone(&self.to_coordinator),
        })
    }

    /// Flink `getRegisteredOperators`.
    pub fn registered_operators(&self) -> Vec<OperatorId> {
        self.handlers.borrow().keys().copied().collect()
    }
}

struct OperatorGateway {
    operator: OperatorId,
    to_coordinator: Rc<dyn TaskOperatorEventGateway>,
}

impl OperatorEventGateway for OperatorGateway {
    fn send_event_to_coordinator(&self, event: Box<dyn OperatorEvent>) {
        self.to_coordinator
            .send_operator_event_to_coordinator(self.operator, event);
    }
}
