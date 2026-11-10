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
// streaming/runtime/tasks/StreamTask.java and runtime/jobgraph/tasks/TaskInvokable.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `StreamTask`: the task that runs one operator chain, driven by its mailbox.
//!
//! The task thread runs [`StreamTask::restore`] and [`StreamTask::invoke`]: it builds the chain,
//! initializes and opens its operators from the last to the first (restoring their state),
//! and then runs the mailbox loop, whose default action reads the input and pushes it through the
//! chain. A checkpoint trigger, a completion notification, an operator event, a timer and a
//! cancellation are mails that other threads put in the mailbox through the task's
//! [`StreamTaskHandle`], so they run on the task thread between two steps of the default action.
//! The default action suspends itself when the input (or the chain) is not available and the
//! availability future resumes it, which is the backpressure.
//!
//! How the Java maps:
//!
//! - The subclasses of `StreamTask` differ in `init` (what the input is), `cancelTask` and
//!   `advanceToEndOfEventTime`; here those are a [`StreamTaskKind`] the task owns (the source task
//!   is [`crate::tasks::SourceOperatorStreamTask`]). `OneInputStreamTask`, `TwoInput...`,
//!   `MultipleInput...` and the iteration tasks are the network tasks, deferred with the network.
//! - The task is the context its mails run against ([`TaskContext`]); its cross-thread entry
//!   points are on [`StreamTaskHandle`], because the task itself (operators, chain) is not `Send`.
//! - Failures are the `Result`'s cause; Flink's `Environment.failExternally` is
//!   `Environment::task_failure`, and an exception of a timer callback is reported to it through
//!   `handleAsyncException`. Java's `CancelTaskException` is [`CancelTaskException`].
//! - The task creates no thread: its timer thread and the asynchronous snapshot executor are the
//!   composition root's and come in the [`Environment`].
//! - Not ported: the state backend and the checkpoint storage choice (the environment gives the
//!   storage), channel state, unaligned checkpoints and the alignment timer, the buffer
//!   debloater, `RecordWriter`s and the network, metrics, the mailbox's action executor, stop with
//!   savepoint and the synchronous savepoint, the recovery of channel state, `FinishedOperatorChain`
//!   (a task deployed finished) and the file-merging snapshot manager. FLIP-147's final-checkpoint
//!   wait is ported.

use crate::availability::{AvailabilityFuture, AvailabilityProvider};
use crate::chain::{OperatorEventDispatcher, RegularOperatorChain};
use crate::checkpoint::value::{CheckpointException, CheckpointFailureReason, CheckpointMetaData};
use crate::checkpointing::SubtaskCheckpointCoordinator;
use crate::concurrent::{CompletableFuture, all_of};
use crate::coordination::OperatorEvent;
use crate::graph::StreamConfig;
use crate::jobgraph::OperatorId;
use crate::operators::{OperatorError, StopMode, StreamOperator, StreamTaskStateInitializerImpl};
use crate::source::operator::DataInputStatus;
use crate::stream_task::{CancelCheckpointMarker, InputEvent};
use crate::tasks::chain_setup::{ChainBuilder, ChainHandles, EventSenderGateway};
use crate::tasks::environment::Environment;
use crate::tasks::mailbox::{
    DefaultActionSuspension, MailOptions, MailboxController, MailboxProcessor,
    RejectedExecutionError,
};
use crate::tasks::processing_time_service_impl::TimerCallbacks;
use crate::tasks::task_context::{TaskContext, TaskMailboxExecutor};
use crate::tasks::timer_service::{ExceptionHandler, SystemProcessingTimeService, TimerService};
use std::any::Any;
use std::cell::RefCell;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

/// Flink `TaskManagerOptions.TASK_CANCELLATION_TIMEOUT_TIMERS`: how long the task waits for its
/// timers' thread when it shuts down.
pub const TASK_CANCELLATION_TIMEOUT_TIMERS: Duration = Duration::from_millis(7_500);

/// Flink's `CancelTaskException`: the task was cancelled, which is not a failure.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CancelTaskException;

impl fmt::Display for CancelTaskException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the task was cancelled")
    }
}

impl std::error::Error for CancelTaskException {}

/// Flink's `AsynchronousException`: a failure that happened off the task's own call stack, with
/// what the task was doing.
#[derive(Debug)]
pub struct AsynchronousException {
    message: String,
    source: OperatorError,
}

impl AsynchronousException {
    pub fn new(message: impl Into<String>, source: OperatorError) -> Self {
        Self {
            message: message.into(),
            source,
        }
    }
}

impl fmt::Display for AsynchronousException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Caught asynchronous exception: {}", self.message)
    }
}

impl std::error::Error for AsynchronousException {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// Flink's `TimerException`: a processing-time callback failed.
#[derive(Debug)]
pub struct TimerException(pub OperatorError);

impl fmt::Display for TimerException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "TimerException{{{}}}", self.0)
    }
}

impl std::error::Error for TimerException {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// The failure `StreamTask.triggerCheckpointAsyncInMailbox` throws:
/// `Could not perform checkpoint N for operator NAME.`, with the cause.
#[derive(Debug)]
pub struct CheckpointTriggerError {
    checkpoint_id: i64,
    task_name: String,
    source: OperatorError,
}

impl fmt::Display for CheckpointTriggerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "Could not perform checkpoint {} for operator {}.",
            self.checkpoint_id, self.task_name
        )
    }
}

impl std::error::Error for CheckpointTriggerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// Flink's `StreamInputProcessor`: what the default action reads.
pub trait StreamInputProcessor: AvailabilityProvider {
    /// Flink `processInput`: one step of the input, pushing what it read through the chain.
    fn process_input(&mut self) -> Result<DataInputStatus, OperatorError>;

    /// Flink `close`.
    fn close(&mut self) -> Result<(), OperatorError> {
        Ok(())
    }
}

/// What a subclass of Flink's `StreamTask` supplies.
pub trait StreamTaskKind<OUT, OP> {
    /// Flink `init`: the task's input, over the chain that was just built.
    fn init(
        &mut self,
        chain: &Rc<RegularOperatorChain<OUT, OP>>,
    ) -> Result<Box<dyn StreamInputProcessor>, OperatorError>;

    /// Flink `cancelTask`.
    fn cancel_task(&mut self) -> Result<(), OperatorError> {
        Ok(())
    }

    /// Flink `advanceToEndOfEventTime`: what the task emits when its input drains, before its
    /// operators finish (a source task emits the maximum watermark).
    fn advance_to_end_of_event_time(&mut self) -> Result<(), OperatorError> {
        Ok(())
    }
}

/// The state of the task that other threads read.
#[derive(Default)]
struct Flags {
    is_running: AtomicBool,
    is_restoring: AtomicBool,
    canceled: AtomicBool,
    failing: AtomicBool,
}

/// Flink `StreamTask.handleAsyncException`: fails the task if it is restoring or running.
fn handle_async_exception(
    flags: &Flags,
    environment: &Environment,
    message: &str,
    error: OperatorError,
) {
    if flags.is_restoring.load(Ordering::SeqCst) || flags.is_running.load(Ordering::SeqCst) {
        (environment.task_failure)(Box::new(AsynchronousException::new(message, error)));
    }
}

/// What other threads do to a task: Flink's `StreamTask` methods that the task manager calls from
/// its own threads (`triggerCheckpointAsync`, `notifyCheckpoint...Async`, `dispatchOperatorEvent`,
/// `cancel`, `handleAsyncException`). Each puts a mail in the task's mailbox.
#[derive(Clone)]
pub struct StreamTaskHandle {
    mailbox: TaskMailboxExecutor,
    processor: MailboxProcessor<dyn TaskContext>,
    flags: Arc<Flags>,
    environment: Environment,
}

impl StreamTaskHandle {
    /// Flink `isRunning`.
    pub fn is_running(&self) -> bool {
        self.flags.is_running.load(Ordering::SeqCst)
    }

    /// Flink `isCanceled`.
    pub fn is_canceled(&self) -> bool {
        self.flags.canceled.load(Ordering::SeqCst)
    }

    /// Flink `isFailing`.
    pub fn is_failing(&self) -> bool {
        self.flags.failing.load(Ordering::SeqCst)
    }

    /// Flink `triggerCheckpointAsync`: the future completes with whether the checkpoint was
    /// triggered. A rejection means the mailbox is closed and the task is shutting down.
    pub fn trigger_checkpoint_async(
        &self,
        metadata: CheckpointMetaData,
    ) -> Result<CompletableFuture<bool>, RejectedExecutionError> {
        let result = CompletableFuture::new();
        let completion = result.clone();
        let cancelled = result.clone();
        self.mailbox.execute_with_cancel(
            MailOptions::options(),
            Box::new(move |context: &mut dyn TaskContext| {
                match context.trigger_checkpoint_in_mailbox(metadata) {
                    Ok(triggered) => {
                        completion.complete(triggered);
                        Ok(())
                    }
                    Err(error) => {
                        completion.complete_exceptionally(error.to_string());
                        // The mail fails, which fails the task, as in Flink.
                        Err(error)
                    }
                }
            }),
            format!("checkpoint {}", metadata.checkpoint_id()),
            Box::new(move || {
                cancelled.complete_exceptionally("the task ended before it took the checkpoint");
            }),
        )?;
        Ok(result)
    }

    /// Flink `notifyCheckpointCompleteAsync`.
    pub fn notify_checkpoint_complete_async(
        &self,
        checkpoint_id: i64,
    ) -> Result<CompletableFuture<()>, RejectedExecutionError> {
        self.notify_checkpoint_operation(
            move |context| context.notify_checkpoint_complete_in_mailbox(checkpoint_id),
            format!("checkpoint {checkpoint_id} complete"),
        )
    }

    /// Flink `notifyCheckpointAbortAsync`.
    pub fn notify_checkpoint_abort_async(
        &self,
        checkpoint_id: i64,
        latest_completed_checkpoint_id: i64,
    ) -> Result<CompletableFuture<()>, RejectedExecutionError> {
        self.notify_checkpoint_operation(
            move |context| {
                context.notify_checkpoint_aborted_in_mailbox(
                    checkpoint_id,
                    latest_completed_checkpoint_id,
                )
            },
            format!("checkpoint {checkpoint_id} aborted"),
        )
    }

    /// Flink `notifyCheckpointOperation`: a mail at the highest priority, which completes the
    /// future with the notification's outcome and fails the task with its failure.
    fn notify_checkpoint_operation(
        &self,
        operation: impl FnOnce(&mut dyn TaskContext) -> Result<(), OperatorError> + Send + 'static,
        description: String,
    ) -> Result<CompletableFuture<()>, RejectedExecutionError> {
        let result = CompletableFuture::new();
        let completion = result.clone();
        let cancelled = result.clone();
        self.processor
            .get_mailbox_executor(i32::MAX)
            .execute_with_cancel(
                MailOptions::options(),
                Box::new(
                    move |context: &mut dyn TaskContext| match operation(context) {
                        Ok(()) => {
                            completion.complete(());
                            Ok(())
                        }
                        Err(error) => {
                            completion.complete_exceptionally(error.to_string());
                            Err(error)
                        }
                    },
                ),
                description,
                Box::new(move || {
                    cancelled
                        .complete_exceptionally("the task ended before it ran the notification");
                }),
            )?;
        Ok(result)
    }

    /// Flink `dispatchOperatorEvent`: an event of an operator's coordinator, to the operator. A
    /// rejection (the mailbox is closed) is ignored by Flink: the task is shutting down.
    pub fn dispatch_operator_event(
        &self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), RejectedExecutionError> {
        self.mailbox.execute(
            MailOptions::options(),
            Box::new(move |context: &mut dyn TaskContext| {
                context.dispatch_operator_event_in_mailbox(operator, event)
            }),
            "dispatch operator event",
        )
    }

    /// Flink `cancel`: the task ends its mailbox loop. The task fails with
    /// [`CancelTaskException`] if it had not finished.
    pub fn cancel(&self) {
        self.flags.is_running.store(false, Ordering::SeqCst);
        self.flags.canceled.store(true, Ordering::SeqCst);
        self.processor.all_actions_completed();
    }

    /// Flink `handleAsyncException`: any thread.
    pub fn handle_async_exception(&self, message: &str, error: OperatorError) {
        handle_async_exception(&self.flags, &self.environment, message, error);
    }
}

/// Flink's `StreamTask<OUT, OP>`.
pub struct StreamTask<OUT: 'static, OP: StreamOperator + 'static> {
    environment: Environment,
    flags: Arc<Flags>,
    processor: MailboxProcessor<dyn TaskContext>,
    main_mailbox_executor: TaskMailboxExecutor,
    timer_service: Arc<SystemProcessingTimeService>,
    callbacks: Rc<TimerCallbacks>,
    subtask_checkpoint_coordinator: SubtaskCheckpointCoordinator,
    kind: Box<dyn StreamTaskKind<OUT, OP>>,
    head_config: Option<StreamConfig>,
    chain_handles: Option<ChainHandles>,
    chain_availability: Option<Box<dyn AvailabilityProvider>>,
    operator_chain: Option<Rc<RegularOperatorChain<OUT, OP>>>,
    input_processor: Option<Box<dyn StreamInputProcessor>>,
    finished_operators: bool,
    closed_operators: bool,
    end_of_data_received: bool,
    latest_report_checkpoint_id: i64,
    final_checkpoint_min_id: Option<i64>,
    final_checkpoint_completed: CompletableFuture<()>,
}

impl<OUT: 'static, OP: StreamOperator + 'static> StreamTask<OUT, OP> {
    /// Flink's constructor: the task is created on the thread that runs it, which is the
    /// mailbox thread. `head` is the config of the chain's head operator, which holds the
    /// configs of the operators chained after it; the task creates the operators from their
    /// factories when it restores. `availability` is whether the chain can take more input, for
    /// a chain that bounds what it buffers (Flink `getChainAvailabilityProvider`). Returns the
    /// task and the handle that other threads use.
    pub fn new(
        environment: Environment,
        head: StreamConfig,
        availability: Option<Box<dyn AvailabilityProvider>>,
        kind: Box<dyn StreamTaskKind<OUT, OP>>,
    ) -> (Self, StreamTaskHandle) {
        let processor = MailboxProcessor::<dyn TaskContext>::for_current_thread();
        let main_mailbox_executor = processor.get_main_mailbox_executor();
        let flags = Arc::new(Flags::default());

        // Flink `createTimerService`: the task's timers, on the environment's timer thread; a
        // failure of a callback fails the task.
        let timer_flags = Arc::clone(&flags);
        let timer_environment = environment.clone();
        let exception_handler: ExceptionHandler = Arc::new(move |error| {
            handle_async_exception(
                &timer_flags,
                &timer_environment,
                "Caught exception while processing timer.",
                Box::new(TimerException(error)),
            );
        });
        let timer_service = Arc::new(SystemProcessingTimeService::new(
            Arc::clone(&environment.timer_executor),
            exception_handler,
        ));

        let subtask_checkpoint_coordinator = SubtaskCheckpointCoordinator::new(
            environment.task_name_with_subtasks.clone(),
            Arc::clone(&environment.checkpoint_storage),
            Arc::clone(&environment.task_state_manager),
            Arc::clone(&environment.async_operations_executor),
            environment.max_concurrent_checkpoints,
        );

        let handle = StreamTaskHandle {
            mailbox: main_mailbox_executor.clone(),
            processor: processor.clone(),
            flags: Arc::clone(&flags),
            environment: environment.clone(),
        };
        let task = Self {
            environment,
            flags,
            processor,
            main_mailbox_executor,
            timer_service,
            callbacks: TimerCallbacks::new(),
            subtask_checkpoint_coordinator,
            kind,
            head_config: Some(head),
            chain_handles: None,
            chain_availability: availability,
            operator_chain: None,
            input_processor: None,
            finished_operators: false,
            closed_operators: false,
            end_of_data_received: false,
            latest_report_checkpoint_id: -1,
            final_checkpoint_min_id: None,
            final_checkpoint_completed: CompletableFuture::new(),
        };
        (task, handle)
    }

    /// Flink `getName`.
    pub fn name(&self) -> &str {
        &self.environment.task_name_with_subtasks
    }

    /// The operator chain, once the task restored.
    pub fn operator_chain(&self) -> Option<&Rc<RegularOperatorChain<OUT, OP>>> {
        self.operator_chain.as_ref()
    }

    fn chain(&self) -> Result<Rc<RegularOperatorChain<OUT, OP>>, OperatorError> {
        self.operator_chain
            .clone()
            .ok_or_else(|| "the task has not restored its operator chain".into())
    }

    fn is_running(&self) -> bool {
        self.flags.is_running.load(Ordering::SeqCst)
    }

    /// Flink `areCheckpointsWithFinishedTasksEnabled`.
    fn checkpoints_with_finished_tasks_enabled(&self) -> bool {
        self.environment.enable_checkpoints_after_tasks_finish
    }

    /// The supplier the asynchronous snapshot reads: whether the task is still running.
    fn running_supplier(&self) -> Arc<crate::checkpointing::TaskRunning> {
        let flags = Arc::clone(&self.flags);
        Arc::new(move || flags.is_running.load(Ordering::SeqCst))
    }

    fn ensure_not_canceled(&self) -> Result<(), OperatorError> {
        if self.flags.canceled.load(Ordering::SeqCst) {
            Err(Box::new(CancelTaskException))
        } else {
            Ok(())
        }
    }

    /// The operator of stream node `vertex_id` as its own type, once the chain is built.
    pub fn chained_operator<T: 'static>(&self, vertex_id: i32) -> Option<Rc<RefCell<T>>> {
        self.chain_handles.as_ref()?.operator::<T>(vertex_id)
    }

    /// The number of records the operator of stream node `vertex_id` emitted
    /// (Flink's `numRecordsOut`).
    pub fn records_out(&self, vertex_id: i32) -> Option<u64> {
        self.chain_handles.as_ref()?.records_out(vertex_id)
    }

    /// Flink `restore`.
    pub fn restore(&mut self) -> Result<(), OperatorError> {
        self.restore_internal()
    }

    /// Flink `restoreInternal`: builds the chain, initializes and opens its operators from the
    /// last to the first with the state the coordinator assigned, and runs the mailbox until
    /// the mails that were waiting have run.
    fn restore_internal(&mut self) -> Result<(), OperatorError> {
        if self.is_running() {
            return Ok(());
        }
        self.flags.is_restoring.store(true, Ordering::SeqCst);
        self.closed_operators = false;

        // The chain is built by the task, from the operators' factories.
        let head = self
            .head_config
            .take()
            .ok_or("the task has already built its operator chain")?;
        let built = ChainBuilder::new(
            Arc::clone(&self.timer_service) as Arc<dyn TimerService>,
            Rc::clone(&self.callbacks),
            self.main_mailbox_executor.clone(),
            Rc::new(OperatorEventDispatcher::new(Rc::new(EventSenderGateway {
                sender: Arc::clone(&self.environment.operator_coordinator_event_sender),
            }))),
            &self.environment,
        )
        .build(&head)?;
        let (chain, handles) = built.into_chain::<OUT, OP>()?;
        let chain = Rc::new(chain);
        self.chain_handles = Some(handles);
        self.operator_chain = Some(Rc::clone(&chain));

        if let Some(restore_id) = self.environment.task_state_manager.restore_checkpoint_id() {
            self.latest_report_checkpoint_id = restore_id;
        }

        self.input_processor = Some(self.kind.init(&chain)?);
        self.ensure_not_canceled()?;

        // Flink `restoreStateAndGates`: the operators initialize (restoring their state) and
        // open, from the last to the first.
        let initializer = StreamTaskStateInitializerImpl::new(
            self.environment
                .task_state_manager
                .job_manager_task_restore(),
        );
        chain.initialize_state_and_open_operators(&initializer)?;

        // The recovery future of a task without input gates is complete at once, and its
        // completion suspends the loop. The suspend is an urgent mail, so the loop returns
        // first; the mails that were waiting (a timer fired while the operators opened) run in
        // `invoke`'s loop, as in Flink.
        self.processor.suspend();
        self.run_mailbox_loop()?;

        self.ensure_not_canceled()?;
        self.flags.is_running.store(true, Ordering::SeqCst);
        self.flags.is_restoring.store(false, Ordering::SeqCst);
        Ok(())
    }

    /// Flink `runMailboxLoop`: the mailbox loop with the task's default action, against the task
    /// as the context its mails run against.
    fn run_mailbox_loop(&mut self) -> Result<(), OperatorError> {
        let processor = self.processor.clone();
        let mut default_action =
            |context: &mut dyn TaskContext, controller: &MailboxController<dyn TaskContext>| {
                context.process_input(controller)
            };
        processor.run_mailbox_loop(self, &mut default_action)
    }

    /// Flink `invoke`.
    pub fn invoke(&mut self) -> Result<(), OperatorError> {
        if !self.is_running() {
            self.restore_internal()?;
        }
        self.ensure_not_canceled()?;
        self.run_mailbox_loop()?;
        self.ensure_not_canceled()?;
        self.after_invoke()
    }

    /// Flink `afterInvoke`: after the input ended, the task waits for its final checkpoint when
    /// FLIP-147's checkpoints after tasks finish are enabled, then quiesces its timers, runs the
    /// mails left and closes its operators.
    fn after_invoke(&mut self) -> Result<(), OperatorError> {
        let mut termination_conditions = Vec::new();
        if self.end_of_data_received && self.checkpoints_with_finished_tasks_enabled() {
            termination_conditions.push(self.final_checkpoint_completed.clone());
        }
        let processor = self.processor.clone();
        let completing = processor.clone();
        all_of(termination_conditions).when_complete(Box::new(move |_| {
            completing.all_actions_completed();
        }));

        self.run_mailbox_loop()?;

        self.timer_service.quiesce().get()?;
        processor.prepare_close();
        {
            // The mailbox is quiesced: no new mail comes, and the ones that did run now.
            let context: &mut dyn TaskContext = self;
            processor.drain(context)?;
        }
        self.flags.is_running.store(false, Ordering::SeqCst);
        if self.checkpoints_with_finished_tasks_enabled() {
            self.subtask_checkpoint_coordinator
                .wait_for_pending_checkpoints();
        }
        self.close_all_operators()
    }

    /// Flink `closeAllOperators`.
    fn close_all_operators(&mut self) -> Result<(), OperatorError> {
        match &self.operator_chain {
            Some(chain) if !self.closed_operators => {
                self.closed_operators = true;
                chain.close_all_operators()
            }
            _ => Ok(()),
        }
    }

    /// Flink `cleanUp(throwable)`: releases what the task holds, whether it finished or failed.
    /// The first failure of the release is the result; a failure of the task is not replaced.
    pub fn clean_up(&mut self, throwable: Option<&OperatorError>) -> Result<(), OperatorError> {
        self.flags.failing.store(
            !self.flags.canceled.load(Ordering::SeqCst) && throwable.is_some(),
            Ordering::SeqCst,
        );
        let mut first_failure: Option<OperatorError> = None;
        if throwable.is_some()
            && let Err(error) = self.kind.cancel_task()
        {
            first_failure.get_or_insert(error);
        }
        self.flags.is_running.store(false, Ordering::SeqCst);

        // Flink's resource registry closes in the reverse order of registration: the timers'
        // thread, the subtask checkpoint coordinator, the input, the operators, the mailbox.
        // Flink logs a warning when the timers' thread does not end in time; the task goes on.
        let _ = self.timer_service.shutdown_service_uninterruptible(
            u64::try_from(TASK_CANCELLATION_TIMEOUT_TIMERS.as_millis()).unwrap_or(u64::MAX),
        );
        self.subtask_checkpoint_coordinator.close();
        if let Some(mut input) = self.input_processor.take()
            && let Err(error) = input.close()
        {
            first_failure.get_or_insert(error);
        }
        if let Err(error) = self.close_all_operators() {
            first_failure.get_or_insert(error);
        }
        self.callbacks.clear();
        self.processor.close();
        match first_failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Flink `handleAsyncException`.
    pub fn handle_async_exception(&self, message: &str, error: OperatorError) {
        handle_async_exception(&self.flags, &self.environment, message, error);
    }

    /// Flink `taskIsAvailable`: the chain can take more.
    fn task_is_available(&mut self) -> bool {
        match &mut self.chain_availability {
            Some(availability) => availability.is_available(),
            None => true,
        }
    }

    /// Flink `endData`.
    fn end_data(&mut self, mode: StopMode) -> Result<(), OperatorError> {
        if mode == StopMode::Drain {
            self.kind.advance_to_end_of_event_time()?;
        }
        let chain = self.chain()?;
        {
            // The mails that run while an operator finishes run against this task; the chain is
            // a separate handle, so nothing of the task is borrowed by it.
            let context: &mut dyn TaskContext = self;
            chain.finish_operators(mode, &mut |executor| {
                executor.try_yield_ignoring_deferrable(&mut *context)
            })?;
        }
        self.finished_operators = true;
        self.end_of_data_received = true;
        Ok(())
    }

    /// Flink `performCheckpoint`: the snapshot of the chain when the task runs, a cancellation
    /// marker for the next tasks when it does not. Returns whether the snapshot was taken.
    fn perform_checkpoint(&mut self, metadata: CheckpointMetaData) -> Result<bool, OperatorError> {
        let chain = self.chain()?;
        if self.is_running() {
            if self.checkpoints_with_finished_tasks_enabled()
                && self.end_of_data_received
                && self.final_checkpoint_min_id.is_none()
            {
                self.final_checkpoint_min_id = Some(metadata.checkpoint_id());
            }
            let is_running = self.running_supplier();
            self.subtask_checkpoint_coordinator.checkpoint_state(
                metadata,
                &chain,
                self.finished_operators,
                is_running,
            )?;
            Ok(true)
        } else {
            chain.broadcast_event(InputEvent::Cancellation(CancelCheckpointMarker::new(
                metadata.checkpoint_id(),
            )))?;
            Ok(false)
        }
    }

    /// Flink `declineCheckpoint`: the task was not ready for the checkpoint.
    fn decline_checkpoint(&self, checkpoint_id: i64) {
        self.environment.task_state_manager.decline_checkpoint(
            checkpoint_id,
            CheckpointException::new_with_message(
                format!("Task Name{}", self.name()),
                CheckpointFailureReason::CheckpointDeclinedTaskNotReady,
            ),
        );
    }

    /// The default action of the mailbox loop: Flink `processInput`.
    fn process_input_step(
        &mut self,
        controller: &MailboxController<dyn TaskContext>,
    ) -> Result<(), OperatorError> {
        let input = self
            .input_processor
            .as_mut()
            .ok_or("the task has no input")?;
        match input.process_input()? {
            DataInputStatus::MoreAvailable => {
                if self.task_is_available() {
                    return Ok(());
                }
            }
            DataInputStatus::NothingAvailable => {}
            DataInputStatus::Stopped => {
                // Flink: `endData(NO_DRAIN)` only; the end of data is notified for `END_OF_DATA`.
                self.end_data(StopMode::NoDrain)?;
                return Ok(());
            }
            DataInputStatus::EndOfData => {
                self.end_data(StopMode::Drain)?;
                self.notify_end_of_data();
                return Ok(());
            }
            DataInputStatus::EndOfInput => {
                controller.suspend_default_action();
                self.processor.suspend();
                return Ok(());
            }
        }

        // The default action waits for the side that is not available, then resumes: Flink
        // suspends it and registers the resume with the availability future.
        let resume_future = if !self.task_is_available() {
            self.chain_availability
                .as_mut()
                .map(|availability| availability.get_available_future())
        } else {
            let input = self
                .input_processor
                .as_mut()
                .ok_or("the task has no input")?;
            if !input.is_available() {
                Some(input.get_available_future())
            } else {
                None
            }
        };
        if let Some(future) = resume_future {
            resume_when_available(future, controller.suspend_default_action());
        }
        Ok(())
    }

    /// Flink `notifyEndOfData`: the job's scheduler is told that the task's data ended.
    fn notify_end_of_data(&self) {
        self.environment
            .task_manager_actions
            .notify_end_of_data(self.environment.execution_id);
    }
}

/// Flink `thenRun(new ResumeWrapper(suspension))`: when the future completes, the default action
/// resumes. The future is polled with a waker that resumes it, so whoever completes the
/// availability (any thread) resumes the default action through a mail.
fn resume_when_available(
    mut future: AvailabilityFuture,
    suspension: DefaultActionSuspension<dyn TaskContext>,
) {
    struct Resume(DefaultActionSuspension<dyn TaskContext>);
    impl Wake for Resume {
        fn wake(self: Arc<Self>) {
            self.0.resume();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.resume();
        }
    }
    let waker = Waker::from(Arc::new(Resume(suspension.clone())));
    let mut context = Context::from_waker(&waker);
    if Pin::new(&mut future).poll(&mut context) == Poll::Ready(()) {
        // Already available: resume at once.
        suspension.resume();
    }
}

fn panic_message(payload: &Box<dyn Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "the callback panicked".to_owned()
    }
}

impl<OUT: 'static, OP: StreamOperator + 'static> TaskContext for StreamTask<OUT, OP> {
    fn invoke_processing_time_callback(&mut self, timer_id: u64, timestamp: i64) {
        let callbacks = Rc::clone(&self.callbacks);
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| callbacks.fire(timer_id, timestamp)))
        {
            self.handle_async_exception(
                "Caught exception while processing timer.",
                Box::new(TimerException(panic_message(&payload).into())),
            );
        }
    }

    /// Flink `triggerCheckpointAsyncInMailbox`.
    fn trigger_checkpoint_in_mailbox(
        &mut self,
        metadata: CheckpointMetaData,
    ) -> Result<bool, OperatorError> {
        match self.perform_checkpoint(metadata) {
            Ok(true) => Ok(true),
            Ok(false) => {
                self.decline_checkpoint(metadata.checkpoint_id());
                Ok(false)
            }
            Err(error) => {
                if self.is_running() {
                    Err(Box::new(CheckpointTriggerError {
                        checkpoint_id: metadata.checkpoint_id(),
                        task_name: self.name().to_owned(),
                        source: error,
                    }))
                } else {
                    // The task is not running: the checkpoint is not performed, which is not a
                    // failure of the task.
                    Ok(false)
                }
            }
        }
    }

    /// Flink `notifyCheckpointComplete`.
    fn notify_checkpoint_complete_in_mailbox(
        &mut self,
        checkpoint_id: i64,
    ) -> Result<(), OperatorError> {
        if checkpoint_id <= self.latest_report_checkpoint_id {
            return Ok(());
        }
        self.latest_report_checkpoint_id = checkpoint_id;
        let chain = self.chain()?;
        let is_running = self.running_supplier();
        self.subtask_checkpoint_coordinator
            .notify_checkpoint_complete(checkpoint_id, &chain, &*is_running)?;
        if self.is_running()
            && self
                .final_checkpoint_min_id
                .is_some_and(|minimum| checkpoint_id >= minimum)
        {
            self.final_checkpoint_completed.complete(());
        }
        Ok(())
    }

    /// Flink `notifyCheckpointAbortAsync`'s mail.
    fn notify_checkpoint_aborted_in_mailbox(
        &mut self,
        checkpoint_id: i64,
        latest_completed_checkpoint_id: i64,
    ) -> Result<(), OperatorError> {
        if latest_completed_checkpoint_id > 0 {
            self.notify_checkpoint_complete_in_mailbox(latest_completed_checkpoint_id)?;
        }
        let chain = self.chain()?;
        let is_running = self.running_supplier();
        self.subtask_checkpoint_coordinator
            .notify_checkpoint_aborted(checkpoint_id, &chain, &*is_running)
    }

    /// Flink `dispatchOperatorEvent`'s mail: a failure (an operator with no handler) fails the
    /// task.
    fn dispatch_operator_event_in_mailbox(
        &mut self,
        operator: OperatorId,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), OperatorError> {
        self.chain()?
            .dispatch_operator_event(operator, event)
            .map_err(Into::into)
    }

    fn process_input(
        &mut self,
        controller: &MailboxController<dyn TaskContext>,
    ) -> Result<(), OperatorError> {
        self.process_input_step(controller)
    }
}
