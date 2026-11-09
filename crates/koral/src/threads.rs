//! The threads of a job: Flink's coordinator main thread, source worker pool, checkpoint thread,
//! timer thread and asynchronous-operations pool, each one real thread that this crate owns, joins
//! and reports the failures of.
//!
//! `koral-runtime` creates no thread; it takes executors through its traits. One
//! [`ExecutorThread`] implements all of them (`Executor`, `CoordinatorExecutor`,
//! `ScheduledExecutor`, `Timer` and `ScheduledExecutorService`), so the composition root starts
//! the same thread five times under five names.
//!
//! A task that panics is a failure of its thread: the failure goes to the handler the thread was
//! started with (which fails the job, as a coordinator failure fails a Flink job) and the thread
//! goes on.

use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{CoordinatorExecutor, Timer};
use koral_runtime::executor_notifier::{Executor, ScheduledExecutor};
use koral_runtime::tasks::{RejectedExecution, ScheduledExecutorService, ScheduledFuture};
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::{Duration, Instant};

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "a panic with no message".to_owned()
    }
}

/// What a thread does with the failure of a task.
pub type FailureHandler = Arc<dyn Fn(String) + Send + Sync + 'static>;

enum Work {
    Once(Option<Box<dyn FnOnce() + Send + 'static>>),
    Repeat {
        task: Option<Box<dyn FnMut() + Send + 'static>>,
        period: Duration,
        fixed_delay: bool,
    },
}

struct Timed {
    sequence: u64,
    due: Instant,
    work: Work,
    future: Arc<TimedFuture>,
}

struct State {
    queue: VecDeque<Box<dyn FnOnce() + Send + 'static>>,
    timed: Vec<Timed>,
    next_sequence: u64,
    shutdown: bool,
    running: bool,
    terminated: bool,
    thread: Option<ThreadId>,
}

struct Inner {
    name: &'static str,
    state: Mutex<State>,
    changed: Condvar,
    termination: CompletableFuture<()>,
    failure: FailureHandler,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The future of a task scheduled on an [`ExecutorThread`].
pub struct TimedFuture {
    flags: Mutex<(bool, bool)>, // cancelled, done
    changed: Condvar,
    executor: Weak<Inner>,
    sequence: u64,
}

impl TimedFuture {
    fn finish(&self, cancelled: bool) {
        let mut flags = lock(&self.flags);
        flags.0 |= cancelled;
        flags.1 = true;
        self.changed.notify_all();
    }

    fn is_finished(&self) -> bool {
        lock(&self.flags).1
    }
}

impl ScheduledFuture for TimedFuture {
    fn cancel(&self) -> bool {
        if self.is_finished() {
            return false;
        }
        // A cancelled task leaves the queue.
        if let Some(inner) = self.executor.upgrade() {
            lock(&inner.state)
                .timed
                .retain(|task| task.sequence != self.sequence);
        }
        self.finish(true);
        true
    }

    fn is_cancelled(&self) -> bool {
        lock(&self.flags).0
    }

    fn is_done(&self) -> bool {
        self.is_finished()
    }

    fn wait_done(&self, timeout: Duration) -> bool {
        let flags = lock(&self.flags);
        let (flags, _) = self
            .changed
            .wait_timeout_while(flags, timeout, |flags| !flags.1)
            .unwrap_or_else(PoisonError::into_inner);
        flags.1
    }
}

/// One real thread with a queue of tasks and a queue of timed tasks.
pub struct ExecutorThread {
    inner: Arc<Inner>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl ExecutorThread {
    /// Starts the thread `name`. `failure` receives the message of a task that panicked.
    pub fn spawn(name: &'static str, failure: FailureHandler) -> Arc<Self> {
        let inner = Arc::new(Inner {
            name,
            state: Mutex::new(State {
                queue: VecDeque::new(),
                timed: Vec::new(),
                next_sequence: 0,
                shutdown: false,
                running: false,
                terminated: false,
                thread: None,
            }),
            changed: Condvar::new(),
            termination: CompletableFuture::new(),
            failure,
        });
        let for_thread = Arc::clone(&inner);
        let handle = thread::Builder::new()
            .name(format!("koral-{name}"))
            .spawn(move || run(&for_thread))
            .expect("an executor thread starts");
        lock(&inner.state).thread = Some(handle.thread().id());
        Arc::new(Self {
            inner,
            handle: Mutex::new(Some(handle)),
        })
    }

    /// Runs `action` on the thread and waits for its result, or returns `None` when the thread
    /// is shut down (or the action panicked). Must not be called from the thread.
    pub fn call<R: Send + 'static>(
        &self,
        action: impl FnOnce() -> R + Send + 'static,
    ) -> Option<R> {
        let (sender, receiver) = std::sync::mpsc::channel();
        self.execute_boxed(Box::new(move || {
            let _ = sender.send(action());
        }));
        receiver.recv().ok()
    }

    /// Stops the thread: no timed task is kept, the queued tasks still run, and the thread ends.
    /// Waits for it.
    pub fn shutdown_and_join(&self) {
        ScheduledExecutorService::shutdown(self);
        if let Some(handle) = lock(&self.handle).take() {
            let _ = handle.join();
        }
    }

    fn execute_boxed(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        let mut state = lock(&self.inner.state);
        if state.shutdown {
            return;
        }
        state.queue.push_back(task);
        self.inner.changed.notify_all();
    }

    fn enqueue(
        &self,
        delay: Duration,
        work: Work,
    ) -> Result<Arc<dyn ScheduledFuture>, RejectedExecution> {
        let mut state = lock(&self.inner.state);
        if state.shutdown {
            return Err(RejectedExecution);
        }
        let sequence = state.next_sequence;
        state.next_sequence += 1;
        let future = Arc::new(TimedFuture {
            flags: Mutex::new((false, false)),
            changed: Condvar::new(),
            executor: Arc::downgrade(&self.inner),
            sequence,
        });
        state.timed.push(Timed {
            sequence,
            due: Instant::now() + delay,
            work,
            future: Arc::clone(&future),
        });
        self.inner.changed.notify_all();
        Ok(future)
    }
}

enum Next {
    Plain(Box<dyn FnOnce() + Send + 'static>),
    Timed(Timed),
    Exit,
}

fn run(inner: &Arc<Inner>) {
    loop {
        let next = {
            let mut state = lock(&inner.state);
            loop {
                if let Some(task) = state.queue.pop_front() {
                    state.running = true;
                    break Next::Plain(task);
                }
                let now = Instant::now();
                let due = state
                    .timed
                    .iter()
                    .enumerate()
                    .filter(|(_, task)| task.due <= now)
                    .min_by_key(|(_, task)| (task.due, task.sequence))
                    .map(|(index, _)| index);
                if let Some(index) = due {
                    let task = state.timed.remove(index);
                    state.running = true;
                    break Next::Timed(task);
                }
                if state.shutdown {
                    state.terminated = true;
                    break Next::Exit;
                }
                let wait = state
                    .timed
                    .iter()
                    .map(|task| task.due.saturating_duration_since(now))
                    .min();
                state = match wait {
                    Some(wait) => {
                        inner
                            .changed
                            .wait_timeout(state, wait)
                            .unwrap_or_else(PoisonError::into_inner)
                            .0
                    }
                    None => inner
                        .changed
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner),
                };
            }
        };
        match next {
            Next::Exit => {
                inner.changed.notify_all();
                inner.termination.complete(());
                return;
            }
            Next::Plain(task) => {
                guarded(inner, task);
            }
            Next::Timed(timed) => run_timed(inner, timed),
        }
        let mut state = lock(&inner.state);
        state.running = false;
        inner.changed.notify_all();
    }
}

/// Runs `task`; a panic is the failure of the thread.
fn guarded(inner: &Inner, task: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(task)) {
        (inner.failure)(format!(
            "the {} thread: {}",
            inner.name,
            panic_message(payload)
        ));
    }
}

fn run_timed(inner: &Arc<Inner>, timed: Timed) {
    let Timed {
        sequence,
        due,
        work,
        future,
    } = timed;
    match work {
        Work::Once(task) => {
            if let Some(task) = task {
                guarded(inner, task);
            }
            future.finish(false);
        }
        Work::Repeat {
            task,
            period,
            fixed_delay,
        } => {
            let mut task = task.expect("a periodic task");
            guarded(inner, &mut task);
            let mut state = lock(&inner.state);
            if state.shutdown || future.is_finished() {
                drop(state);
                // A shutdown that ran while the task did cancels it.
                future.finish(true);
                return;
            }
            let next = if fixed_delay {
                Instant::now() + period
            } else {
                due + period
            };
            state.timed.push(Timed {
                sequence,
                due: next,
                work: Work::Repeat {
                    task: Some(task),
                    period,
                    fixed_delay,
                },
                future,
            });
        }
    }
}

impl Executor for ExecutorThread {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.execute_boxed(task);
    }
}

impl CoordinatorExecutor for ExecutorThread {
    fn is_current_thread(&self) -> bool {
        lock(&self.inner.state).thread == Some(thread::current().id())
    }

    fn name(&self) -> &str {
        self.inner.name
    }
}

impl ScheduledExecutor for ExecutorThread {
    fn schedule_at_fixed_rate(
        &self,
        initial_delay: Duration,
        period: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) {
        // A rejection means the thread is shut down: there is nothing to schedule for.
        let _ = self.enqueue(
            initial_delay,
            Work::Repeat {
                task: Some(task),
                period,
                fixed_delay: false,
            },
        );
    }
}

impl Timer for ExecutorThread {
    fn schedule_once(&self, delay: Duration, task: Box<dyn FnOnce() + Send + 'static>) {
        let _ = self.enqueue(delay, Work::Once(Some(task)));
    }
}

impl ScheduledExecutorService for ExecutorThread {
    fn schedule(
        &self,
        delay: Duration,
        task: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<Arc<dyn ScheduledFuture>, RejectedExecution> {
        self.enqueue(delay, Work::Once(Some(task)))
    }

    fn schedule_at_fixed_rate(
        &self,
        initial_delay: Duration,
        period: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) -> Result<Arc<dyn ScheduledFuture>, RejectedExecution> {
        self.enqueue(
            initial_delay,
            Work::Repeat {
                task: Some(task),
                period,
                fixed_delay: false,
            },
        )
    }

    fn schedule_with_fixed_delay(
        &self,
        initial_delay: Duration,
        delay: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) -> Result<Arc<dyn ScheduledFuture>, RejectedExecution> {
        self.enqueue(
            initial_delay,
            Work::Repeat {
                task: Some(task),
                period: delay,
                fixed_delay: true,
            },
        )
    }

    fn shutdown(&self) {
        let mut state = lock(&self.inner.state);
        if state.shutdown {
            return;
        }
        state.shutdown = true;
        let dropped: Vec<Timed> = state.timed.drain(..).collect();
        self.inner.changed.notify_all();
        drop(state);
        // The delayed and the periodic tasks that are queued are dropped, and cancelled, outside
        // the lock: a task's drop may call the executor.
        for task in dropped {
            task.future.finish(true);
        }
    }

    fn shutdown_now(&self) {
        // A thread cannot be interrupted: the running task finishes, and the queue is dropped.
        lock(&self.inner.state).queue.clear();
        ScheduledExecutorService::shutdown(self);
    }

    fn is_terminated(&self) -> bool {
        lock(&self.inner.state).terminated
    }

    fn await_termination(&self, timeout: Duration) -> bool {
        let state = lock(&self.inner.state);
        let (state, _) = self
            .inner
            .changed
            .wait_timeout_while(state, timeout, |state| !state.terminated)
            .unwrap_or_else(PoisonError::into_inner);
        state.terminated
    }

    fn termination(&self) -> CompletableFuture<()> {
        self.inner.termination.clone()
    }

    fn queue_size(&self) -> usize {
        lock(&self.inner.state).timed.len()
    }
}
