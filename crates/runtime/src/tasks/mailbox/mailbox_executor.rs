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
// Modified for Koral from flink-core api/common/operators/MailboxExecutor.java and
// flink-runtime streaming/runtime/tasks/mailbox/MailboxExecutorImpl.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `MailboxExecutor` and `MailboxExecutorImpl`: an executor whose tasks run on the
//! task thread, in the order they were submitted, and which the task thread can yield to.
//!
//! How the Java maps:
//!
//! - `MailboxExecutor` and `MailboxExecutorImpl` are one struct (the interface has one
//!   implementation). `execute` has one overload; Java's overloads that default the options or
//!   the description are [`MailboxExecutor::execute_default`], and the formatted description is
//!   the caller's `String`.
//! - A mail receives the task's context (see [`crate::tasks::mailbox::MailCommand`]). The
//!   yielding methods therefore take it too: the thread that yields owns it.
//! - `submit` returns the runtime's [`CompletableFuture`] (Flink's `FutureTaskWithException`).
//!   A mail dropped from a closing mailbox completes it exceptionally, as Java cancels it.
//! - `RejectedExecutionException` is [`RejectedExecutionError`].
//! - `isIdle` is not ported: only Flink's tests call it.

use crate::concurrent::CompletableFuture;
use crate::operators::OperatorError;
use crate::tasks::mailbox::mail::{Mail, MailCommand, MailOptions};
use crate::tasks::mailbox::task_mailbox::{MailboxClosedError, TaskMailbox};
use std::fmt;
use std::sync::Arc;

/// Flink `RejectedExecutionException`: the mailbox does not accept mails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RejectedExecutionError(MailboxClosedError);

impl fmt::Display for RejectedExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl std::error::Error for RejectedExecutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// Flink's `MailboxExecutorImpl`.
pub struct MailboxExecutor<C: ?Sized> {
    mailbox: Arc<TaskMailbox<C>>,
    priority: i32,
}

impl<C: ?Sized> Clone for MailboxExecutor<C> {
    fn clone(&self) -> Self {
        Self {
            mailbox: Arc::clone(&self.mailbox),
            priority: self.priority,
        }
    }
}

impl<C: ?Sized> MailboxExecutor<C> {
    pub fn new(mailbox: Arc<TaskMailbox<C>>, priority: i32) -> Self {
        Self { mailbox, priority }
    }

    /// Flink `getPriority`.
    pub fn priority(&self) -> i32 {
        self.priority
    }

    /// The mailbox this executor puts its mails in.
    pub fn mailbox(&self) -> &Arc<TaskMailbox<C>> {
        &self.mailbox
    }

    /// Flink `execute(mailOptions, command, descriptionFormat, descriptionArgs)`: runs `command`
    /// on the task thread some time later. Any thread.
    pub fn execute(
        &self,
        options: MailOptions,
        command: MailCommand<C>,
        description: impl Into<String>,
    ) -> Result<(), RejectedExecutionError> {
        self.mailbox
            .put(Mail::with_options(
                options,
                command,
                self.priority,
                description,
            ))
            .map_err(RejectedExecutionError)
    }

    /// As [`Self::execute`], with what happens to the mail when the mailbox drops it unrun
    /// (Java: `Mail.tryCancel` of a command that is a `Future`): a caller that waits on the mail
    /// must not wait for ever.
    pub fn execute_with_cancel(
        &self,
        options: MailOptions,
        command: MailCommand<C>,
        description: impl Into<String>,
        cancel: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<(), RejectedExecutionError> {
        self.mailbox
            .put(
                Mail::with_options(options, command, self.priority, description)
                    .with_cancel(cancel),
            )
            .map_err(RejectedExecutionError)
    }

    /// Flink `execute(command, description)`: default options.
    pub fn execute_default(
        &self,
        command: MailCommand<C>,
        description: impl Into<String>,
    ) -> Result<(), RejectedExecutionError> {
        self.execute(MailOptions::options(), command, description)
    }

    /// Flink `submit`: the future completes with the command's result, or exceptionally with its
    /// failure. A failure does not fail the task, so a caller that must see it handles the
    /// future; [`Self::execute`] is for the rest.
    pub fn submit<T, F>(
        &self,
        command: F,
        description: impl Into<String>,
    ) -> Result<CompletableFuture<T>, RejectedExecutionError>
    where
        T: Clone + Send + 'static,
        F: FnOnce(&mut C) -> Result<T, OperatorError> + Send + 'static,
    {
        let future = CompletableFuture::new();
        let result = future.clone();
        let cancelled = future.clone();
        let mail = Mail::with_options(
            MailOptions::options(),
            Box::new(move |context: &mut C| {
                match command(context) {
                    Ok(value) => result.complete(value),
                    Err(error) => result.complete_exceptionally(error.to_string()),
                }
                Ok(())
            }),
            self.priority,
            description,
        )
        .with_cancel(Box::new(move || {
            cancelled.complete_exceptionally("the mail was cancelled before it ran");
        }));
        self.mailbox.put(mail).map_err(RejectedExecutionError)?;
        Ok(future)
    }

    /// Flink `yield`: runs the mail at the head of the mailbox, waiting for one. Task thread
    /// only.
    pub fn yield_now(&self, context: &mut C) -> Result<(), OperatorError> {
        let mail = self.mailbox.take(self.priority)?;
        mail.run(context)
    }

    /// Flink `tryYield`: runs the mail at the head of the mailbox if there is one. Returns
    /// whether it ran one. Task thread only.
    pub fn try_yield(&self, context: &mut C) -> Result<bool, OperatorError> {
        run_if_present(self.mailbox.try_take(self.priority)?, context)
    }

    /// Flink `tryYieldIgnoringDeferrable`: as [`Self::try_yield`], and also runs a deferrable
    /// mail.
    pub fn try_yield_ignoring_deferrable(&self, context: &mut C) -> Result<bool, OperatorError> {
        run_if_present(
            self.mailbox.try_take_ignoring_deferrable(self.priority)?,
            context,
        )
    }

    /// Flink `shouldInterrupt`: a mail is waiting, so a long computation should return.
    pub fn should_interrupt(&self) -> bool {
        self.mailbox.has_mail()
    }
}

fn run_if_present<C: ?Sized>(
    mail: Option<Mail<C>>,
    context: &mut C,
) -> Result<bool, OperatorError> {
    match mail {
        Some(mail) => {
            mail.run(context)?;
            Ok(true)
        }
        None => Ok(false),
    }
}
