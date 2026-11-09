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
// streaming/runtime/tasks/mailbox/MailboxProcessor.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `MailboxProcessor`: the mailbox-based execution model.
//!
//! [`MailboxProcessor::run_mailbox_loop`] runs the default action in a loop. Before each
//! iteration it runs the mails that are waiting, so the default action (record processing) and
//! the mails (checkpoint trigger, timer firing, ...) never run at the same time. The default
//! action tells the loop through the [`MailboxController`] that it is out of work for now
//! ([`MailboxController::suspend_default_action`], e.g. no input is available) or that the task
//! is done ([`MailboxController::all_actions_completed`]); while it is suspended the loop blocks
//! on the mailbox, and a [`DefaultActionSuspension::resume`] from any thread wakes it.
//!
//! How the Java maps:
//!
//! - The default action is an argument of the loop, not a field: Java's method reference to the
//!   task has no Rust equivalent (the task owns the processor and is the default action's
//!   state). A mail and the default action both receive the task's context `C`.
//! - The control flags are atomics, because the control mails that change them are `Send`
//!   closures; they are read and written on the mailbox thread alone, as in Java.
//! - Not ported: the metrics (`MailboxMetricsController`, the suspension `PeriodTimer`) and the
//!   `StreamTaskActionExecutor` (it makes a legacy `SourceFunction` task's actions
//!   synchronized, and Koral has no `SourceFunction`).

use crate::operators::OperatorError;
use crate::tasks::mailbox::mail::{Mail, MailCommand, MailOptions};
use crate::tasks::mailbox::mailbox_default_action::MailboxDefaultAction;
use crate::tasks::mailbox::mailbox_executor::MailboxExecutor;
use crate::tasks::mailbox::task_mailbox::{
    MAX_PRIORITY, MIN_PRIORITY, MailboxClosedError, MailboxState, TaskMailbox,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// The flags of the loop. Written by the mailbox thread (directly, or by a control mail it
/// runs); an atomic only because a control mail is a `Send` closure.
struct LoopState {
    /// Flink `mailboxLoopRunning`: once `false`, the loop cannot be restarted.
    mailbox_loop_running: AtomicBool,
    /// Flink `suspended`: the loop returns when it is set.
    suspended: AtomicBool,
    /// Flink `suspendedDefaultAction != null`: the token of the active suspension, 0 for none.
    suspended_default_action: AtomicU64,
    next_suspension: AtomicU64,
}

/// Flink's `MailboxProcessor`.
pub struct MailboxProcessor<C: ?Sized> {
    mailbox: Arc<TaskMailbox<C>>,
    state: Arc<LoopState>,
}

impl<C: ?Sized> Clone for MailboxProcessor<C> {
    /// A handle to the same processor: the loop and its flags are shared.
    fn clone(&self) -> Self {
        Self {
            mailbox: Arc::clone(&self.mailbox),
            state: Arc::clone(&self.state),
        }
    }
}

impl<C: ?Sized + 'static> MailboxProcessor<C> {
    /// A processor over `mailbox`.
    pub fn new(mailbox: Arc<TaskMailbox<C>>) -> Self {
        Self {
            mailbox,
            state: Arc::new(LoopState {
                mailbox_loop_running: AtomicBool::new(true),
                suspended: AtomicBool::new(false),
                suspended_default_action: AtomicU64::new(0),
                next_suspension: AtomicU64::new(1),
            }),
        }
    }

    /// A processor over a new mailbox that the calling thread runs.
    pub fn for_current_thread() -> Self {
        Self::new(Arc::new(TaskMailbox::for_current_thread()))
    }

    /// The mailbox.
    pub fn mailbox(&self) -> &Arc<TaskMailbox<C>> {
        &self.mailbox
    }

    /// Flink `getMainMailboxExecutor`.
    pub fn get_main_mailbox_executor(&self) -> MailboxExecutor<C> {
        MailboxExecutor::new(Arc::clone(&self.mailbox), MIN_PRIORITY)
    }

    /// Flink `getMailboxExecutor(priority)`.
    pub fn get_mailbox_executor(&self, priority: i32) -> MailboxExecutor<C> {
        MailboxExecutor::new(Arc::clone(&self.mailbox), priority)
    }

    /// Flink `prepareClose`: no more mails are accepted.
    pub fn prepare_close(&self) {
        self.mailbox.quiesce();
    }

    /// Flink `close`: no mail is accepted or taken, and the mails that were left are
    /// cancelled.
    pub fn close(&self) {
        for dropped in self.mailbox.close() {
            dropped.try_cancel();
        }
    }

    /// Flink `drain`: runs every mail left in the mailbox.
    pub fn drain(&self, context: &mut C) -> Result<(), OperatorError> {
        for mail in self.mailbox.drain() {
            self.run_mail(context, mail)?;
        }
        Ok(())
    }

    /// Flink `runMailboxLoop`: runs until [`Self::suspend`] or
    /// [`MailboxController::all_actions_completed`]. A suspended loop is resumed by calling
    /// this again.
    pub fn run_mailbox_loop(
        &self,
        context: &mut C,
        default_action: &mut dyn MailboxDefaultAction<C>,
    ) -> Result<(), OperatorError> {
        self.state.suspended.store(
            !self.state.mailbox_loop_running.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );
        assert!(
            self.mailbox.is_mailbox_thread(),
            "Method must be executed by declared mailbox thread!"
        );
        // A Java `assert`, active under `-ea`: a debug assertion here.
        debug_assert!(
            self.mailbox.state() == MailboxState::Open,
            "Mailbox must be opened!"
        );
        let controller = self.controller();
        while self.is_next_loop_possible() {
            // The blocking `process_mail` does not return until the default action is available.
            self.process_mail(context, false)?;
            if self.is_next_loop_possible() {
                default_action.run_default_action(context, &controller)?;
            }
        }
        Ok(())
    }

    /// Flink `suspend`: the running loop returns after its current iteration. Any thread.
    pub fn suspend(&self) {
        let state = Arc::clone(&self.state);
        self.send_poison_mail(Box::new(move |_| {
            state.suspended.store(true, Ordering::SeqCst);
            Ok(())
        }));
    }

    /// Flink `runMailboxStep`: one step of the mailbox. Returns whether something ran.
    pub fn run_mailbox_step(
        &self,
        context: &mut C,
        default_action: &mut dyn MailboxDefaultAction<C>,
    ) -> Result<bool, OperatorError> {
        self.state.suspended.store(
            !self.state.mailbox_loop_running.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );
        if self.process_mail(context, true)? {
            return Ok(true);
        }
        if self.is_default_action_available() && self.is_next_loop_possible() {
            default_action.run_default_action(context, &self.controller())?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Flink `runSingleMailboxLoop`: one step of the mailbox, and the default action as well
    /// when it is available.
    pub fn run_single_mailbox_loop(
        &self,
        context: &mut C,
        default_action: &mut dyn MailboxDefaultAction<C>,
    ) -> Result<bool, OperatorError> {
        self.state.suspended.store(
            !self.state.mailbox_loop_running.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );
        let mut processed = self.process_mail(context, true)?;
        if self.is_default_action_available() && self.is_next_loop_possible() {
            default_action.run_default_action(context, &self.controller())?;
            processed = true;
        }
        Ok(processed)
    }

    /// Flink `isMailboxThread`.
    pub fn is_mailbox_thread(&self) -> bool {
        self.mailbox.is_mailbox_thread()
    }

    /// Flink `reportThrowable`: the mailbox loop returns `error`. Any thread.
    pub fn report_throwable(&self, error: OperatorError) -> Result<(), MailboxClosedError> {
        self.send_control_mail(Box::new(move |_| Err(error)), "Report throwable".to_owned())
    }

    /// Flink `allActionsCompleted`: ends the task. Any thread.
    pub fn all_actions_completed(&self) {
        all_actions_completed(&self.mailbox, &self.state);
    }

    /// Flink `isDefaultActionAvailable`.
    pub fn is_default_action_available(&self) -> bool {
        self.state.suspended_default_action.load(Ordering::SeqCst) == 0
    }

    /// Flink `isMailboxLoopRunning`.
    pub fn is_mailbox_loop_running(&self) -> bool {
        self.state.mailbox_loop_running.load(Ordering::SeqCst)
    }

    /// Flink `hasMail`.
    pub fn has_mail(&self) -> bool {
        self.mailbox.has_mail()
    }

    fn controller(&self) -> MailboxController<C> {
        MailboxController {
            mailbox: Arc::clone(&self.mailbox),
            state: Arc::clone(&self.state),
        }
    }

    fn send_poison_mail(&self, mail: MailCommand<C>) {
        send_poison_mail(&self.mailbox, mail);
    }

    fn send_control_mail(
        &self,
        mail: MailCommand<C>,
        description: String,
    ) -> Result<(), MailboxClosedError> {
        send_control_mail(&self.mailbox, mail, description)
    }

    /// Flink `processMail`: runs the mails that are waiting, and while the default action is
    /// suspended, blocks for more. Returns whether a mail ran.
    fn process_mail(&self, context: &mut C, single_step: bool) -> Result<bool, OperatorError> {
        // Only a volatile read in the expected hot path: the locks come after it.
        let is_batch_available = self.mailbox.create_batch();

        // Takes mails without blocking and runs them.
        let mut processed =
            is_batch_available && self.process_mails_non_blocking(context, single_step)?;
        if single_step {
            return Ok(processed);
        }

        // While the default action is unavailable, block on the mailbox until it is again.
        processed |= self.process_mails_when_default_action_unavailable(context)?;
        Ok(processed)
    }

    fn process_mails_when_default_action_unavailable(
        &self,
        context: &mut C,
    ) -> Result<bool, OperatorError> {
        let mut processed_something = false;
        while !self.is_default_action_available() && self.is_next_loop_possible() {
            let mail = match self.mailbox.try_take(MIN_PRIORITY)? {
                Some(mail) => mail,
                None => self.mailbox.take(MIN_PRIORITY)?,
            };
            self.run_mail(context, mail)?;
            processed_something = true;
        }
        Ok(processed_something)
    }

    fn process_mails_non_blocking(
        &self,
        context: &mut C,
        single_step: bool,
    ) -> Result<bool, OperatorError> {
        let mut processed_mails = 0u64;
        while self.is_next_loop_possible() {
            let Some(mail) = self.mailbox.try_take_from_batch()? else {
                break;
            };
            processed_mails += 1;
            self.run_mail(context, mail)?;
            if single_step {
                break;
            }
        }
        Ok(processed_mails > 0)
    }

    fn run_mail(&self, context: &mut C, mail: Mail<C>) -> Result<(), OperatorError> {
        mail.run(context)
    }

    fn is_next_loop_possible(&self) -> bool {
        // `suspended` can be false only while `mailbox_loop_running` is true.
        !self.state.suspended.load(Ordering::SeqCst)
    }
}

/// Flink `sendControlMail`: an urgent mail, for the processor's own needs.
fn send_control_mail<C: ?Sized>(
    mailbox: &TaskMailbox<C>,
    command: MailCommand<C>,
    description: String,
) -> Result<(), MailboxClosedError> {
    mailbox.put(Mail::with_options(
        MailOptions::urgent(),
        command,
        // Not used by an urgent mail.
        MAX_PRIORITY,
        description,
    ))
}

/// Flink `sendPoisonMail`: an urgent control mail, put only while the mailbox is open, so that
/// no `close` falls between the check and the put.
fn send_poison_mail<C: ?Sized>(mailbox: &TaskMailbox<C>, command: MailCommand<C>) {
    mailbox.put_if_open(Mail::with_options(
        MailOptions::urgent(),
        command,
        MAX_PRIORITY,
        "poison mail",
    ));
}

fn all_actions_completed<C: ?Sized + 'static>(mailbox: &TaskMailbox<C>, state: &Arc<LoopState>) {
    let state = Arc::clone(state);
    send_poison_mail(
        mailbox,
        Box::new(move |_| {
            state.mailbox_loop_running.store(false, Ordering::SeqCst);
            state.suspended.store(true, Ordering::SeqCst);
            Ok(())
        }),
    );
}

/// Flink's `MailboxProcessor.MailboxController`: what the default action tells its loop.
pub struct MailboxController<C: ?Sized> {
    mailbox: Arc<TaskMailbox<C>>,
    state: Arc<LoopState>,
}

impl<C: ?Sized + 'static> MailboxController<C> {
    /// Flink `allActionsCompleted`: ends the task. Any thread.
    pub fn all_actions_completed(&self) {
        all_actions_completed(&self.mailbox, &self.state);
    }

    /// Flink `suspendDefaultAction`: the loop stops running the default action, because there
    /// is no input for it now, until the returned suspension is resumed. Mailbox thread only,
    /// and only while the default action is not suspended.
    pub fn suspend_default_action(&self) -> DefaultActionSuspension<C> {
        assert!(
            self.mailbox.is_mailbox_thread(),
            "Suspending must only be called from the mailbox thread!"
        );
        let token = self.state.next_suspension.fetch_add(1, Ordering::SeqCst);
        assert!(
            self.state
                .suspended_default_action
                .compare_exchange(0, token, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok(),
            "Default action has already been suspended"
        );
        DefaultActionSuspension {
            mailbox: Arc::clone(&self.mailbox),
            state: Arc::clone(&self.state),
            token,
        }
    }
}

impl<C: ?Sized> Clone for MailboxController<C> {
    fn clone(&self) -> Self {
        Self {
            mailbox: Arc::clone(&self.mailbox),
            state: Arc::clone(&self.state),
        }
    }
}

/// Flink's `DefaultActionSuspension`: the suspended default action, and the way to resume it.
pub struct DefaultActionSuspension<C: ?Sized> {
    mailbox: Arc<TaskMailbox<C>>,
    state: Arc<LoopState>,
    token: u64,
}

impl<C: ?Sized> Clone for DefaultActionSuspension<C> {
    fn clone(&self) -> Self {
        Self {
            mailbox: Arc::clone(&self.mailbox),
            state: Arc::clone(&self.state),
            token: self.token,
        }
    }
}

impl<C: ?Sized + 'static> DefaultActionSuspension<C> {
    /// Flink `resume`: the default action runs again. Idempotent; any thread.
    pub fn resume(&self) {
        if self.mailbox.is_mailbox_thread() {
            resume_internal(&self.state, self.token);
        } else {
            let state = Arc::clone(&self.state);
            let token = self.token;
            // A closed mailbox has no loop to resume.
            let _ = send_control_mail(
                &self.mailbox,
                Box::new(move |_| {
                    resume_internal(&state, token);
                    Ok(())
                }),
                "resume default action".to_owned(),
            );
        }
    }
}

fn resume_internal(state: &LoopState, token: u64) {
    // Only the suspension that is still active is resumed.
    let _ = state.suspended_default_action.compare_exchange(
        token,
        0,
        Ordering::SeqCst,
        Ordering::SeqCst,
    );
}
