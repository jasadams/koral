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
// streaming/runtime/tasks/StreamOperatorWrapper.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamOperatorWrapper`: one operator of a chain with its position, its processing
//! time service, its mailbox executor and whether it is closed.
//!
//! The wrapper does not link to its neighbours: Java links them in a doubly linked list so that
//! `ReadIterator` can walk either way, and a Rust owner would need shared mutable links for no
//! gain, so the chain keeps the wrappers in one ordered vector (head first) and walks it in either
//! direction. Keyed state's `notifyCheckpointSubsumed` is deferred with keyed state.
//!
//! Finishing an operator is the wrapper's job, as in Flink: it quiesces the operator's processing
//! time service (no timer that has not fired will, and the ones firing finish), runs the mails
//! that are in the mailbox ahead of the finish, finishes the operator, and runs the mails up to a
//! marker it sends afterwards, so that what the operator itself put in the mailbox is done
//! before the next operator finishes. Java composes these steps as futures that the mailbox runs;
//! the Rust steps run on the task thread in the same order, with markers in place of the futures
//! (the operator is not `Send`, so a mail cannot finish it), through the `yielder` the task
//! gives: [`MailboxYielder`].

use crate::concurrent::FutureError;
use crate::jobgraph::OperatorId;
use crate::operators::{OperatorError, StopMode, StreamOperator};
use crate::processing_time::ProcessingTimeService;
use crate::tasks::{TaskContext, TaskMailboxExecutor};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Runs the mail at the head of the operator's mailbox executor, ignoring deferrable ones, on the
/// task thread, with the task's context: Flink's `mailboxExecutor.tryYieldIgnoringDeferrable()`.
/// Returns whether it ran one. The task owns the context, so the task provides this.
pub type MailboxYielder<'a> = dyn FnMut(&TaskMailboxExecutor) -> Result<bool, OperatorError> + 'a;

/// Flink's `StreamOperatorWrapper`.
pub struct StreamOperatorWrapper {
    wrapped: Rc<RefCell<dyn StreamOperator>>,
    processing_time_service: Option<Rc<dyn ProcessingTimeService>>,
    mailbox_executor: TaskMailboxExecutor,
    is_head: bool,
    closed: Cell<bool>,
}

impl StreamOperatorWrapper {
    /// Flink's package-private constructor: the operator, its processing time service (if it has
    /// one) and its mailbox executor, whose priority is the operator's chain index.
    pub fn new(
        wrapped: Rc<RefCell<dyn StreamOperator>>,
        processing_time_service: Option<Rc<dyn ProcessingTimeService>>,
        mailbox_executor: TaskMailboxExecutor,
        is_head: bool,
    ) -> Self {
        Self {
            wrapped,
            processing_time_service,
            mailbox_executor,
            is_head,
            closed: Cell::new(false),
        }
    }

    /// Flink `isClosed`.
    pub fn is_closed(&self) -> bool {
        self.closed.get()
    }

    /// Flink `getStreamOperator`.
    pub fn stream_operator(&self) -> &Rc<RefCell<dyn StreamOperator>> {
        &self.wrapped
    }

    /// Flink `getStreamOperator().getOperatorID()`.
    pub fn operator_id(&self) -> OperatorId {
        self.wrapped.borrow().operator_id()
    }

    /// Flink `endOperatorInput`: the operator ends its input if it is a `BoundedOneInput`.
    /// `input_id` names the input for a multiple-input operator and is unused until one exists.
    pub fn end_operator_input(&self, _input_id: usize) -> Result<(), OperatorError> {
        let mut operator = self.wrapped.borrow_mut();
        match operator.as_bounded_one_input() {
            Some(bounded) => bounded.end_input(),
            None => Ok(()),
        }
    }

    /// Flink `notifyCheckpointComplete`: a closed operator is not notified.
    pub fn notify_checkpoint_complete(&self, checkpoint_id: i64) -> Result<(), OperatorError> {
        if self.closed.get() {
            return Ok(());
        }
        self.wrapped
            .borrow_mut()
            .notify_checkpoint_complete(checkpoint_id)
    }

    /// Flink `finish(actionExecutor, stopMode)` for this operator alone: an operator that is not
    /// the head ends its input first when it drains (the head's input is ended by the task), then
    /// its processing time service quiesces and it finishes. Without draining it does not
    /// finish, but still quiesces and waits for its mails.
    pub fn finish(
        &self,
        stop_mode: StopMode,
        yielder: &mut MailboxYielder<'_>,
    ) -> Result<(), OperatorError> {
        if !self.is_head && stop_mode == StopMode::Drain {
            self.end_operator_input(1)?;
        }
        self.quiesce_time_service_and_finish_operator(stop_mode, yielder)
    }

    /// Flink `quiesceTimeServiceAndFinishOperator`.
    ///
    /// Step 1: quiesce the processing time service, so that no timer fires before the operator
    /// finishes, and wait for the timers that are firing. Step 2: finish the operator behind the
    /// mails that are already in the mailbox. Step 3: wait for a mail sent after the finish, so
    /// the mails the operator itself put are done before the next operator finishes. The mailbox
    /// runs while the steps wait.
    fn quiesce_time_service_and_finish_operator(
        &self,
        stop_mode: StopMode,
        yielder: &mut MailboxYielder<'_>,
    ) -> Result<(), OperatorError> {
        // Step 1.
        if let Some(service) = &self.processing_time_service {
            let quiesced = service.quiesce();
            while !quiesced.is_done() {
                while yielder(&self.mailbox_executor)? {}
                // Waits a little, to avoid busy empty loops while a timer finishes.
                match quiesced.get_timeout(Duration::from_millis(1)) {
                    Ok(()) | Err(FutureError::Timeout) => {}
                    Err(error) => return Err(Box::new(error)),
                }
            }
        }

        // Step 2: Flink defers the finish to the mailbox, behind the mails already in it.
        if stop_mode == StopMode::Drain {
            self.run_mails_up_to_a_marker(yielder, "StreamOperatorWrapper#finishOperator")?;
            self.wrapped.borrow_mut().finish()?;
        }

        // Step 3: the mails from the operator that are still in the mailbox complete before the
        // mailbox loop that follows exits. Java's loop goes on draining after the finished mail
        // ran, so the mails behind it run as well.
        self.run_mails_up_to_a_marker(yielder, "StreamOperatorWrapper#sendFinishedMail")?;
        while yielder(&self.mailbox_executor)? {}
        Ok(())
    }

    /// Sends a mail, then runs the mailbox one mail at a time until that mail ran: the mails
    /// ahead of it complete, and the mails behind it wait. Java's mailbox runs the mail at its
    /// position in the queue, so what is behind it runs after whatever the mail did.
    fn run_mails_up_to_a_marker(
        &self,
        yielder: &mut MailboxYielder<'_>,
        description: &str,
    ) -> Result<(), OperatorError> {
        let ran = Arc::new(AtomicBool::new(false));
        let marker = Arc::clone(&ran);
        self.mailbox_executor.execute_default(
            Box::new(move |_: &mut dyn TaskContext| {
                marker.store(true, Ordering::SeqCst);
                Ok(())
            }),
            description,
        )?;
        while !ran.load(Ordering::SeqCst) {
            if !yielder(&self.mailbox_executor)? {
                // Nothing is in the mailbox for this executor yet (a mail that another thread is
                // about to put): wait a little instead of spinning.
                std::thread::yield_now();
            }
        }
        Ok(())
    }

    /// Flink `close`: the wrapper is closed even when the operator's close fails.
    pub fn close(&self) -> Result<(), OperatorError> {
        self.closed.set(true);
        self.wrapped.borrow_mut().close()
    }
}
