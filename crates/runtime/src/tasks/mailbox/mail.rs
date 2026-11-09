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
// streaming/runtime/tasks/mailbox/Mail.java and flink-core
// api/common/operators/MailboxExecutor.java (`MailOptions`) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `Mail`: one action for the task thread, with its options and priority.

use crate::operators::OperatorError;
use std::fmt;

/// Flink's `ThrowingRunnable`, handed the task's thread-bound context.
///
/// Java's mail captures the `StreamTask` (or any object) it works on. A Rust mail crosses
/// threads, so it must be `Send`, and the task's operators are not: the closure receives the
/// context the mailbox thread runs mails against instead of capturing it.
pub type MailCommand<C> = Box<dyn FnOnce(&mut C) -> Result<(), OperatorError> + Send + 'static>;

/// Flink's `MailboxExecutor.MailOptions`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MailOptions {
    deferrable: bool,
    urgent: bool,
}

impl MailOptions {
    /// Flink `MailOptions.options()`.
    pub const fn options() -> Self {
        Self {
            deferrable: false,
            urgent: false,
        }
    }

    /// Flink `MailOptions.deferrable()`: not executed while the task yields.
    pub const fn deferrable() -> Self {
        Self {
            deferrable: true,
            urgent: false,
        }
    }

    /// Flink `MailOptions.urgent()`: executed before the other mails.
    pub const fn urgent() -> Self {
        Self {
            deferrable: false,
            urgent: true,
        }
    }

    pub const fn is_deferrable(self) -> bool {
        self.deferrable
    }

    pub const fn is_urgent(self) -> bool {
        self.urgent
    }
}

/// Flink's `Mail`.
pub struct Mail<C: ?Sized> {
    options: MailOptions,
    command: MailCommand<C>,
    priority: i32,
    description: String,
    cancel: Option<Box<dyn FnOnce() + Send + 'static>>,
}

impl<C: ?Sized> Mail<C> {
    /// Flink `Mail(runnable, priority, description)`.
    pub fn new(command: MailCommand<C>, priority: i32, description: impl Into<String>) -> Self {
        Self::with_options(MailOptions::options(), command, priority, description)
    }

    /// Flink `Mail(mailOptions, runnable, priority, description)`.
    pub fn with_options(
        options: MailOptions,
        command: MailCommand<C>,
        priority: i32,
        description: impl Into<String>,
    ) -> Self {
        Self {
            options,
            command,
            priority,
            description: description.into(),
            cancel: None,
        }
    }

    /// What `tryCancel` does when the command is a `Future`: Java cancels the future of a
    /// submitted command; a Rust command has no such identity, so the submitter hands the mail
    /// the cancellation of the future it returned.
    pub fn with_cancel(mut self, cancel: Box<dyn FnOnce() + Send + 'static>) -> Self {
        self.cancel = Some(cancel);
        self
    }

    /// Flink `getMailOptions`.
    pub fn options(&self) -> MailOptions {
        self.options
    }

    /// Flink `getPriority`: a deferrable mail has the lowest priority.
    pub fn priority(&self) -> i32 {
        if self.options.is_deferrable() {
            crate::tasks::mailbox::MIN_PRIORITY
        } else {
            self.priority
        }
    }

    /// Flink `getPriorityIgnoringDeferrable`.
    pub fn priority_ignoring_deferrable(&self) -> i32 {
        self.priority
    }

    /// Flink `tryCancel`.
    pub fn try_cancel(self) {
        if let Some(cancel) = self.cancel {
            cancel();
        }
    }

    /// Flink `run`.
    pub fn run(self, context: &mut C) -> Result<(), OperatorError> {
        (self.command)(context)
    }
}

impl<C: ?Sized> fmt::Debug for Mail<C> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.description)
    }
}
