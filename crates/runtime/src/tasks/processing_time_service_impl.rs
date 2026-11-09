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
// streaming/runtime/tasks/ProcessingTimeServiceImpl.java and StreamTask.java
// (`deferCallbackToMailbox`, `invokeProcessingTimeCallback`) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `ProcessingTimeServiceImpl`: the processing-time service of an operator, bound to the
//! task's mailbox.
//!
//! A timer fires on the timer thread, which only puts a mail in the task's mailbox: the
//! operator's callback runs on the task thread, in the mailbox loop, never at the same time as
//! the operator's other work. `quiesce` stops the timers that have not fired and completes once
//! the timers that were firing have put their mails; the mails already in the mailbox still run,
//! which is why finishing an operator waits for a mail it sends itself
//! ([`crate::chain::StreamOperatorWrapper::finish`]).
//!
//! How the Java maps:
//!
//! - The operator's callback is not `Send` (it is a plain object of the task thread), and the
//!   timer thread needs a `Send` closure. The callback stays in the task's [`TimerCallbacks`],
//!   which only the task thread touches; the closure the timer thread runs carries the id of the
//!   timer, and the mail it puts calls
//!   [`TaskContext::invoke_processing_time_callback`](crate::tasks::TaskContext). Flink's
//!   `processingTimeCallbackWrapper` (the task's `deferCallbackToMailbox`) is this.
//! - A cancelled timer's mail that is already in the mailbox still runs, as Java's does: the
//!   callback is dropped only when no mail of it is in flight. A mail that the timer thread puts
//!   after `cancel` found none in flight is skipped, where Java runs it (the cancel and the
//!   firing race; either outcome satisfies `cancel(false)`).
//! - Java's callback may throw, and the task reports it with `handleAsyncException`. A Rust
//!   callback has no error channel, so a failure is a panic, which the task catches and reports
//!   the same way.

use crate::concurrent::CompletableFuture;
use crate::operators::OperatorError;
use crate::processing_time::{ProcessingTimeCallback, ProcessingTimeService, TimerHandle};
use crate::tasks::mailbox::MailOptions;
use crate::tasks::scheduled_executor::{NeverCompleteFuture, ScheduledFuture};
use crate::tasks::task_context::{TaskContext, TaskMailboxExecutor};
use crate::tasks::timer_service::{TimerCallback, TimerService, get_processing_time_delay};
use koral_connector_api::util::clock::Clock;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

/// What the timer thread and the task thread share about one timer.
struct TimerShared {
    /// Mails of this timer that are in the mailbox and have not run.
    in_flight: AtomicUsize,
    cancelled: AtomicBool,
}

struct Entry {
    callback: Rc<RefCell<Box<dyn ProcessingTimeCallback>>>,
    shared: Arc<TimerShared>,
    periodic: bool,
}

/// The callbacks of the timers of one task. Only the task thread touches it.
#[derive(Default)]
pub struct TimerCallbacks {
    entries: RefCell<HashMap<u64, Entry>>,
    next_id: Cell<u64>,
}

impl TimerCallbacks {
    pub fn new() -> Rc<Self> {
        Rc::new(Self::default())
    }

    fn register(
        &self,
        callback: Box<dyn ProcessingTimeCallback>,
        periodic: bool,
    ) -> (u64, Arc<TimerShared>) {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let shared = Arc::new(TimerShared {
            in_flight: AtomicUsize::new(0),
            cancelled: AtomicBool::new(false),
        });
        self.entries.borrow_mut().insert(
            id,
            Entry {
                callback: Rc::new(RefCell::new(callback)),
                shared: Arc::clone(&shared),
                periodic,
            },
        );
        (id, shared)
    }

    /// Flink `invokeProcessingTimeCallback`: runs the callback of timer `id` for `timestamp`.
    /// A panic of the callback unwinds to the caller, which fails the task.
    pub fn fire(&self, id: u64, timestamp: i64) {
        let entry = {
            let entries = self.entries.borrow();
            entries.get(&id).map(|entry| {
                (
                    Rc::clone(&entry.callback),
                    Arc::clone(&entry.shared),
                    entry.periodic,
                )
            })
        };
        let Some((callback, shared, periodic)) = entry else {
            return;
        };
        let in_flight = shared.in_flight.fetch_sub(1, Ordering::SeqCst) - 1;
        // A one-shot timer fires once; a cancelled timer has no more mails coming.
        if !periodic || (shared.cancelled.load(Ordering::SeqCst) && in_flight == 0) {
            self.entries.borrow_mut().remove(&id);
        }
        callback.borrow_mut().on_processing_time(timestamp);
    }

    fn cancel(&self, id: u64) {
        let mut entries = self.entries.borrow_mut();
        if let Some(entry) = entries.get(&id) {
            entry.shared.cancelled.store(true, Ordering::SeqCst);
            // A mail that is in flight still runs the callback, as in Flink, and removes it.
            if entry.shared.in_flight.load(Ordering::SeqCst) == 0 {
                entries.remove(&id);
            }
        }
    }

    /// Drops every callback: the task calls it when it ends. A callback is otherwise dropped
    /// when its one-shot timer fires or its cancelled timer has no mail in flight, so a timer
    /// that is cancelled by a quiesce or a shutdown (the executor drops it without a word), a
    /// periodic timer nobody cancelled and a timer whose mail the mailbox refused after it
    /// closed stay until then. Java frees them with the scheduled futures; here the callback may
    /// own the operator that owns this registry, so the task breaks that cycle.
    pub fn clear(&self) {
        self.entries.borrow_mut().clear();
    }

    /// The timers whose callbacks the task still holds (for tests and diagnostics).
    pub fn len(&self) -> usize {
        self.entries.borrow().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// What the timer thread reads to quiesce: Flink's `quiesced`, `numRunningTimers` and
/// `quiesceCompletedFuture`.
struct QuiesceState {
    quiesced: AtomicBool,
    num_running_timers: AtomicUsize,
    quiesce_completed: CompletableFuture<()>,
}

impl QuiesceState {
    fn is_quiesced(&self) -> bool {
        self.quiesced.load(Ordering::SeqCst)
    }
}

/// Flink's `ProcessingTimeServiceImpl`.
pub struct ProcessingTimeServiceImpl {
    timer_service: Arc<dyn TimerService>,
    callbacks: Rc<TimerCallbacks>,
    mailbox_executor: TaskMailboxExecutor,
    state: Arc<QuiesceState>,
}

impl ProcessingTimeServiceImpl {
    /// A service of one operator over the task's `timer_service`, whose timers put their mails
    /// in the task's mailbox through `mailbox_executor` (the operator's, by chain index in Flink).
    pub fn new(
        timer_service: Arc<dyn TimerService>,
        callbacks: Rc<TimerCallbacks>,
        mailbox_executor: TaskMailboxExecutor,
    ) -> Self {
        Self {
            timer_service,
            callbacks,
            mailbox_executor,
            state: Arc::new(QuiesceState {
                quiesced: AtomicBool::new(false),
                num_running_timers: AtomicUsize::new(0),
                quiesce_completed: CompletableFuture::new(),
            }),
        }
    }

    fn never(&self, delay: i64) -> Box<dyn TimerHandle> {
        Box::new(NeverCompleteHandle(NeverCompleteFuture::new(millis(delay))))
    }

    /// Flink `addQuiesceProcessingToCallback(deferCallbackToMailbox(...))`: what the timer
    /// thread runs.
    fn timer_callback(&self, timer_id: u64, shared: Arc<TimerShared>) -> TimerCallback {
        let state = Arc::clone(&self.state);
        let executor = self.mailbox_executor.clone();
        Box::new(move |timestamp| {
            if state.is_quiesced() {
                return Ok(());
            }
            state.num_running_timers.fetch_add(1, Ordering::SeqCst);
            // Double check, for the race with `quiesce`: before the count above went up, the
            // quiesce-completed future may have completed with no running timer.
            let mut result: Result<(), OperatorError> = Ok(());
            if !state.is_quiesced() {
                shared.in_flight.fetch_add(1, Ordering::SeqCst);
                result = executor
                    .execute(
                        MailOptions::options(),
                        Box::new(move |context: &mut dyn TaskContext| {
                            context.invoke_processing_time_callback(timer_id, timestamp);
                            Ok(())
                        }),
                        format!("Timer callback {timer_id} @ {timestamp}"),
                    )
                    .map_err(|error| {
                        shared.in_flight.fetch_sub(1, Ordering::SeqCst);
                        OperatorError::from(error)
                    });
            }
            if state.num_running_timers.fetch_sub(1, Ordering::SeqCst) == 1 && state.is_quiesced() {
                state.quiesce_completed.complete(());
            }
            result
        })
    }

    fn handle(&self, timer_id: u64, future: Arc<dyn ScheduledFuture>) -> Box<dyn TimerHandle> {
        Box::new(TimerHandleImpl {
            callbacks: Rc::clone(&self.callbacks),
            timer_id,
            future,
        })
    }
}

impl koral_connector_api::processing_time::ProcessingTimeService for ProcessingTimeServiceImpl {
    fn get_current_processing_time(&self) -> i64 {
        self.timer_service.get_current_processing_time()
    }

    /// Flink `registerTimer`: a quiesced service registers nothing and returns a handle that
    /// never completes.
    fn register_timer(
        &self,
        timestamp: i64,
        target: Box<dyn ProcessingTimeCallback>,
    ) -> Box<dyn TimerHandle> {
        if self.state.is_quiesced() {
            return self.never(get_processing_time_delay(
                timestamp,
                self.get_current_processing_time(),
            ));
        }
        let (timer_id, shared) = self.callbacks.register(target, false);
        let future = self
            .timer_service
            .register_timer(timestamp, self.timer_callback(timer_id, shared));
        self.handle(timer_id, future)
    }
}

impl ProcessingTimeService for ProcessingTimeServiceImpl {
    fn get_clock(&self) -> Arc<dyn Clock> {
        self.timer_service.get_clock()
    }

    fn schedule_at_fixed_rate(
        &self,
        callback: Box<dyn ProcessingTimeCallback>,
        initial_delay: i64,
        period: i64,
    ) -> Box<dyn TimerHandle> {
        if self.state.is_quiesced() {
            return self.never(initial_delay);
        }
        let (timer_id, shared) = self.callbacks.register(callback, true);
        let future = self.timer_service.schedule_at_fixed_rate(
            self.timer_callback(timer_id, shared),
            initial_delay,
            period,
        );
        self.handle(timer_id, future)
    }

    fn schedule_with_fixed_delay(
        &self,
        callback: Box<dyn ProcessingTimeCallback>,
        initial_delay: i64,
        period: i64,
    ) -> Box<dyn TimerHandle> {
        if self.state.is_quiesced() {
            return self.never(initial_delay);
        }
        let (timer_id, shared) = self.callbacks.register(callback, true);
        let future = self.timer_service.schedule_with_fixed_delay(
            self.timer_callback(timer_id, shared),
            initial_delay,
            period,
        );
        self.handle(timer_id, future)
    }

    fn quiesce(&self) -> CompletableFuture<()> {
        if !self.state.quiesced.swap(true, Ordering::SeqCst)
            && self.state.num_running_timers.load(Ordering::SeqCst) == 0
        {
            self.state.quiesce_completed.complete(());
        }
        self.state.quiesce_completed.clone()
    }
}

fn millis(value: i64) -> Duration {
    Duration::from_millis(u64::try_from(value).unwrap_or(0))
}

/// The handle of a timer: cancelling it cancels the scheduled future and drops the callback
/// unless a mail of it is in flight.
struct TimerHandleImpl {
    callbacks: Rc<TimerCallbacks>,
    timer_id: u64,
    future: Arc<dyn ScheduledFuture>,
}

impl TimerHandle for TimerHandleImpl {
    fn cancel(&self) -> bool {
        let cancelled = self.future.cancel();
        self.callbacks.cancel(self.timer_id);
        cancelled
    }

    fn is_cancelled(&self) -> bool {
        self.future.is_cancelled()
    }
}

/// The handle a quiesced service returns: Flink's `NeverCompleteFuture`.
struct NeverCompleteHandle(NeverCompleteFuture);

impl TimerHandle for NeverCompleteHandle {
    fn cancel(&self) -> bool {
        self.0.cancel()
    }

    fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }
}
