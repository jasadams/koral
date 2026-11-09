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
// streaming/runtime/tasks/mailbox/{TaskMailbox,TaskMailboxImpl}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `TaskMailbox` and `TaskMailboxImpl`: the task thread's queue of mails.
//!
//! Any thread puts mails; only the mailbox thread takes them. A mail is taken first from the
//! batch the mailbox thread built, then from the queue; an urgent mail goes to the front and
//! is moved into the batch ahead of the others.
//!
//! How the Java maps:
//!
//! - `TaskMailbox` and `TaskMailboxImpl` are one struct: the interface has one implementation
//!   (tests of Flink's own use the implementation too).
//! - A closed mailbox returns [`MailboxClosedError`] where Java throws the unchecked
//!   `MailboxClosedException` (Rust has no unchecked exceptions).
//! - A [`TaskMailbox::take`] that waits on an empty mailbox ends when a mail arrives. Flink
//!   also ends it by interrupting the task thread (`Task.cancel`), which Rust cannot do: a task
//!   that must stop is sent an urgent mail. `close` and `quiesce` are the mailbox thread's, so
//!   neither can run while it is blocked in `take`.
//! - The batch and the queue share one lock; Java locks only the queue and relies on the batch
//!   being touched by the mailbox thread alone. Rust could not give the mailbox thread the batch
//!   without `unsafe` code (the mailbox is shared with `Arc`), so the lock is the choice that
//!   keeps the crate `forbid(unsafe_code)`. The flags the hot path reads, and the state, stay
//!   lock-free.

use crate::tasks::mailbox::mail::Mail;
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};
use std::time::Duration;

/// Flink `TaskMailbox.MIN_PRIORITY`.
pub const MIN_PRIORITY: i32 = -1;

/// Flink `TaskMailbox.MAX_PRIORITY`.
pub const MAX_PRIORITY: i32 = i32::MAX;

/// Flink `TaskMailbox.State`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MailboxState {
    Open,
    Quiesced,
    Closed,
}

impl MailboxState {
    const fn to_flag(self) -> u8 {
        match self {
            Self::Open => 0,
            Self::Quiesced => 1,
            Self::Closed => 2,
        }
    }

    const fn from_flag(flag: u8) -> Self {
        match flag {
            0 => Self::Open,
            1 => Self::Quiesced,
            _ => Self::Closed,
        }
    }

    /// Flink `State.isAcceptingMails`.
    pub const fn is_accepting_mails(self) -> bool {
        matches!(self, Self::Open)
    }
}

impl fmt::Display for MailboxState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Open => "OPEN",
            Self::Quiesced => "QUIESCED",
            Self::Closed => "CLOSED",
        })
    }
}

/// Flink `TaskMailbox.MailboxClosedException`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MailboxClosedError(String);

impl fmt::Display for MailboxClosedError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for MailboxClosedError {}

struct Inner<C: ?Sized> {
    queue: VecDeque<Mail<C>>,
    batch: VecDeque<Mail<C>>,
    state: MailboxState,
}

/// Flink's `TaskMailboxImpl`.
pub struct TaskMailbox<C: ?Sized> {
    thread: ThreadId,
    inner: Mutex<Inner<C>>,
    not_empty: Condvar,
    has_new_mail: AtomicBool,
    has_new_urgent_mail: AtomicBool,
    batch_non_empty: AtomicBool,
    /// The state, written under the lock and read without it by the take path, as Java reads
    /// its plain `state` field.
    state_flag: AtomicU8,
}

impl<C: ?Sized> TaskMailbox<C> {
    /// A mailbox whose mails the thread `task_mailbox_thread` runs.
    pub fn new(task_mailbox_thread: ThreadId) -> Self {
        Self {
            thread: task_mailbox_thread,
            inner: Mutex::new(Inner {
                queue: VecDeque::new(),
                batch: VecDeque::new(),
                state: MailboxState::Open,
            }),
            not_empty: Condvar::new(),
            has_new_mail: AtomicBool::new(false),
            has_new_urgent_mail: AtomicBool::new(false),
            batch_non_empty: AtomicBool::new(false),
            state_flag: AtomicU8::new(MailboxState::Open.to_flag()),
        }
    }

    /// Flink's `@VisibleForTesting` constructor: the calling thread is the mailbox thread.
    pub fn for_current_thread() -> Self {
        Self::new(thread::current().id())
    }

    fn lock(&self) -> MutexGuard<'_, Inner<C>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Flink `isMailboxThread`.
    pub fn is_mailbox_thread(&self) -> bool {
        thread::current().id() == self.thread
    }

    fn check_is_mailbox_thread(&self) {
        assert!(
            self.is_mailbox_thread(),
            "Illegal thread detected. This method must be called from inside the mailbox thread!"
        );
    }

    /// Flink `hasMail`: a mail is in the batch or the queue. Mailbox thread only.
    pub fn has_mail(&self) -> bool {
        self.check_is_mailbox_thread();
        self.batch_non_empty.load(Ordering::SeqCst) || self.has_new_mail.load(Ordering::SeqCst)
    }

    /// Flink `size`.
    pub fn size(&self) -> usize {
        let inner = self.lock();
        inner.batch.len() + inner.queue.len()
    }

    fn sync_flags(&self, inner: &Inner<C>) {
        self.batch_non_empty
            .store(!inner.batch.is_empty(), Ordering::SeqCst);
        match inner.queue.front() {
            Some(head) => {
                self.has_new_mail.store(true, Ordering::SeqCst);
                self.has_new_urgent_mail
                    .store(head.options().is_urgent(), Ordering::SeqCst);
            }
            None => {
                self.has_new_mail.store(false, Ordering::SeqCst);
                self.has_new_urgent_mail.store(false, Ordering::SeqCst);
            }
        }
    }

    /// Flink `tryTake`: a mail whose priority is at least `priority`, without blocking.
    pub fn try_take(&self, priority: i32) -> Result<Option<Mail<C>>, MailboxClosedError> {
        self.try_take_with(priority, false)
    }

    /// Flink `tryTakeIgnoringDeferrable`.
    pub fn try_take_ignoring_deferrable(
        &self,
        priority: i32,
    ) -> Result<Option<Mail<C>>, MailboxClosedError> {
        self.try_take_with(priority, true)
    }

    fn try_take_with(
        &self,
        priority: i32,
        ignore_deferrable: bool,
    ) -> Result<Option<Mail<C>>, MailboxClosedError> {
        self.check_is_mailbox_thread();
        self.check_take_state_conditions()?;
        self.move_urgent_mails_to_batch_if_needed(true);
        let mut inner = self.lock();
        if let Some(head) = take_or_none(&mut inner.batch, priority, ignore_deferrable) {
            self.sync_flags(&inner);
            return Ok(Some(head));
        }
        let value = take_or_none(&mut inner.queue, priority, ignore_deferrable);
        self.sync_flags(&inner);
        Ok(value)
    }

    /// Flink `take`: blocks until a mail whose priority is at least `priority` is available.
    pub fn take(&self, priority: i32) -> Result<Mail<C>, MailboxClosedError> {
        self.check_is_mailbox_thread();
        self.check_take_state_conditions()?;
        self.move_urgent_mails_to_batch_if_needed(true);
        let mut inner = self.lock();
        if let Some(head) = take_or_none(&mut inner.batch, priority, false) {
            self.sync_flags(&inner);
            return Ok(head);
        }
        loop {
            if let Some(head) = take_or_none(&mut inner.queue, priority, false) {
                self.sync_flags(&inner);
                return Ok(head);
            }
            inner = self
                .not_empty
                .wait_timeout(inner, Duration::from_secs(1))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Flink `createBatch`: moves the mails the queue holds into the batch. Returns whether the
    /// batch holds a mail.
    pub fn create_batch(&self) -> bool {
        self.move_urgent_mails_to_batch_if_needed(false);
        self.batch_non_empty.load(Ordering::SeqCst)
    }

    fn move_urgent_mails_to_batch_if_needed(&self, only_move_urgent_mails: bool) {
        self.check_is_mailbox_thread();
        // Both are empty: the common case of a task that is busy with its input.
        if !self.batch_non_empty.load(Ordering::SeqCst) && !self.has_new_mail.load(Ordering::SeqCst)
        {
            return;
        }
        let mut inner = self.lock();
        match inner.batch.front() {
            Some(peek) => {
                // Urgent mails run in FIFO order: nothing moves while the batch holds one.
                if peek.options().is_urgent() {
                    return;
                }
                // The batch is not empty and nothing urgent is waiting: no need to move.
                if !self.has_new_urgent_mail.load(Ordering::SeqCst) {
                    return;
                }
            }
            None => {
                if only_move_urgent_mails && !self.has_new_urgent_mail.load(Ordering::SeqCst) {
                    return;
                }
            }
        }
        while let Some(mail) = inner.queue.pop_front() {
            if mail.options().is_urgent() {
                inner.batch.push_front(mail);
            } else if only_move_urgent_mails {
                // A non-urgent mail goes back to the queue and the loop stops.
                inner.queue.push_front(mail);
                break;
            } else {
                inner.batch.push_back(mail);
            }
        }
        self.has_new_urgent_mail.store(false, Ordering::SeqCst);
        self.sync_flags(&inner);
    }

    /// Flink `tryTakeFromBatch`.
    pub fn try_take_from_batch(&self) -> Result<Option<Mail<C>>, MailboxClosedError> {
        self.check_is_mailbox_thread();
        self.check_take_state_conditions()?;
        self.move_urgent_mails_to_batch_if_needed(true);
        let mut inner = self.lock();
        let head = inner.batch.pop_front();
        self.sync_flags(&inner);
        Ok(head)
    }

    /// Flink `put`: an urgent mail goes first. Any thread.
    pub fn put(&self, mail: Mail<C>) -> Result<(), MailboxClosedError> {
        let on_mailbox_thread = self.is_mailbox_thread();
        let mut inner = self.lock();
        Self::check_put_state_conditions(inner.state)?;
        self.put_locked(&mut inner, mail, on_mailbox_thread);
        Ok(())
    }

    /// Puts `mail` only while the mailbox is open, with the state check and the put atomic.
    /// Returns whether it was put.
    ///
    /// This is the one use Flink makes of `runExclusively`: `MailboxProcessor.sendPoisonMail`
    /// holds the mailbox lock (a reentrant one) so that no `close` falls between its state
    /// check and its `put`. Rust's lock is not reentrant, so the check and the put are one
    /// method instead of a callback.
    pub fn put_if_open(&self, mail: Mail<C>) -> bool {
        let on_mailbox_thread = self.is_mailbox_thread();
        let mut inner = self.lock();
        if inner.state != MailboxState::Open {
            return false;
        }
        self.put_locked(&mut inner, mail, on_mailbox_thread);
        true
    }

    /// Flink `putLast` and `putFirst`.
    fn put_locked(&self, inner: &mut Inner<C>, mail: Mail<C>, on_mailbox_thread: bool) {
        if mail.options().is_urgent() {
            let batch_head_is_plain = inner
                .batch
                .front()
                .is_some_and(|peek| !peek.options().is_urgent());
            if on_mailbox_thread
                && batch_head_is_plain
                && !self.has_new_urgent_mail.load(Ordering::SeqCst)
            {
                // Urgent mails stay in FIFO order: with none queued, this one goes to the batch.
                inner.batch.push_front(mail);
                self.batch_non_empty.store(true, Ordering::SeqCst);
            } else {
                inner.queue.push_front(mail);
                self.has_new_mail.store(true, Ordering::SeqCst);
                self.has_new_urgent_mail.store(true, Ordering::SeqCst);
            }
        } else {
            inner.queue.push_back(mail);
            self.has_new_mail.store(true, Ordering::SeqCst);
        }
        self.not_empty.notify_one();
    }

    /// Flink `drain`: every mail, in order.
    pub fn drain(&self) -> Vec<Mail<C>> {
        let mut inner = self.lock();
        self.drain_locked(&mut inner)
    }

    fn drain_locked(&self, inner: &mut Inner<C>) -> Vec<Mail<C>> {
        let mut drained: Vec<Mail<C>> = inner.batch.drain(..).collect();
        drained.extend(inner.queue.drain(..));
        self.batch_non_empty.store(false, Ordering::SeqCst);
        self.has_new_urgent_mail.store(false, Ordering::SeqCst);
        self.has_new_mail.store(false, Ordering::SeqCst);
        drained
    }

    fn check_put_state_conditions(state: MailboxState) -> Result<(), MailboxClosedError> {
        if state == MailboxState::Open {
            Ok(())
        } else {
            Err(MailboxClosedError(format!(
                "Mailbox is in state {state}, but is required to be in state {} for put operations.",
                MailboxState::Open
            )))
        }
    }

    fn check_take_state_conditions(&self) -> Result<(), MailboxClosedError> {
        let state = self.state();
        if state == MailboxState::Closed {
            Err(self.closed_for_take(state))
        } else {
            Ok(())
        }
    }

    fn closed_for_take(&self, state: MailboxState) -> MailboxClosedError {
        MailboxClosedError(format!(
            "Mailbox is in state {state}, but is required to be in state {} or {} for take operations.",
            MailboxState::Open,
            MailboxState::Quiesced
        ))
    }

    /// Flink `quiesce`: no more puts; the mails already in are still taken.
    pub fn quiesce(&self) {
        self.check_is_mailbox_thread();
        let mut inner = self.lock();
        if inner.state == MailboxState::Open {
            inner.state = MailboxState::Quiesced;
            self.state_flag
                .store(MailboxState::Quiesced.to_flag(), Ordering::SeqCst);
        }
    }

    /// Flink `close`: no more puts or takes. Returns the mails that were dropped.
    pub fn close(&self) -> Vec<Mail<C>> {
        self.check_is_mailbox_thread();
        let mut inner = self.lock();
        if inner.state == MailboxState::Closed {
            return Vec::new();
        }
        let dropped = self.drain_locked(&mut inner);
        inner.state = MailboxState::Closed;
        self.state_flag
            .store(MailboxState::Closed.to_flag(), Ordering::SeqCst);
        // To unblock a take.
        self.not_empty.notify_all();
        dropped
    }

    /// Flink `getState`.
    pub fn state(&self) -> MailboxState {
        MailboxState::from_flag(self.state_flag.load(Ordering::SeqCst))
    }
}

fn take_or_none<C: ?Sized>(
    queue: &mut VecDeque<Mail<C>>,
    priority: i32,
    ignore_deferrable: bool,
) -> Option<Mail<C>> {
    let index = queue.iter().position(|mail| {
        let mail_priority = if ignore_deferrable {
            mail.priority_ignoring_deferrable()
        } else {
            mail.priority()
        };
        mail_priority >= priority
    })?;
    queue.remove(index)
}
