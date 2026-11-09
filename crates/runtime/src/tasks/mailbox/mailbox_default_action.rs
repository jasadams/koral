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
// streaming/runtime/tasks/mailbox/MailboxDefaultAction.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `MailboxDefaultAction`: what the mailbox loop runs when no mail is waiting.
//!
//! `Controller` and `Suspension` are interfaces in Java that the processor implements as inner
//! classes; here they are the processor's [`MailboxController`] and
//! [`DefaultActionSuspension`]. The suspension timer (`PeriodTimer`) belongs to the metrics and
//! is not ported.

use crate::operators::OperatorError;
use crate::tasks::mailbox::mailbox_processor::MailboxController;

/// Flink's `MailboxDefaultAction`, run against the task's context.
pub trait MailboxDefaultAction<C: ?Sized> {
    /// Flink `runDefaultAction`: one step of the default work, which should not block.
    fn run_default_action(
        &mut self,
        context: &mut C,
        controller: &MailboxController<C>,
    ) -> Result<(), OperatorError>;
}

impl<C: ?Sized, F> MailboxDefaultAction<C> for F
where
    F: FnMut(&mut C, &MailboxController<C>) -> Result<(), OperatorError>,
{
    fn run_default_action(
        &mut self,
        context: &mut C,
        controller: &MailboxController<C>,
    ) -> Result<(), OperatorError> {
        self(context, controller)
    }
}
