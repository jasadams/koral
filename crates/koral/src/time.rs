//! The loop-driven executors, timer and processing-time service of one job.
//!
//! The runtime creates no thread: executors, timers and the processing-time service are
//! injected and driven by the caller's task loop (see the runtime README). A job runs on one
//! thread, so these hold their work in queues that [`crate::runner`] drains between
//! operator steps. Nothing here sleeps.

use koral_connector_api::processing_time::{
    ProcessingTimeCallback, ProcessingTimeService as CoreProcessingTimeService, TimerHandle,
};
use koral_connector_api::util::clock::{Clock, SystemClock};
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{CoordinatorExecutor, Timer};
use koral_runtime::executor_notifier::{Executor, ScheduledExecutor};
use koral_runtime::processing_time::ProcessingTimeService;
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type Task = Box<dyn FnOnce() + Send + 'static>;

struct Periodic {
    next: Instant,
    period: Duration,
    task: Box<dyn FnMut() + Send + 'static>,
}

/// A single-threaded executor whose queued work runs when the job loop calls
/// [`LoopExecutor::run_all`]. It is the coordinator, worker and checkpoint executor of a job.
pub struct LoopExecutor {
    name: &'static str,
    current: AtomicBool,
    tasks: Mutex<VecDeque<Task>>,
    periodic: Mutex<Vec<Periodic>>,
}

impl LoopExecutor {
    pub fn new(name: &'static str) -> Arc<Self> {
        Arc::new(Self {
            name,
            current: AtomicBool::new(false),
            tasks: Mutex::new(VecDeque::new()),
            periodic: Mutex::new(Vec::new()),
        })
    }

    /// Runs queued tasks, and the ones they queue, as this executor's thread.
    pub fn run_all(&self) {
        loop {
            let task = self.tasks.lock().expect("executor queue").pop_front();
            let Some(task) = task else {
                return;
            };
            self.current.store(true, Ordering::SeqCst);
            task();
            self.current.store(false, Ordering::SeqCst);
        }
    }

    /// Runs `action` now as this executor's thread.
    pub fn run_inline<R>(&self, action: impl FnOnce() -> R) -> R {
        self.current.store(true, Ordering::SeqCst);
        let result = action();
        self.current.store(false, Ordering::SeqCst);
        result
    }

    /// Runs every periodic task whose period elapsed.
    pub fn run_due_periodic(&self) {
        let now = Instant::now();
        // The tasks run outside the lock, because a task may schedule another one.
        let mut entries = std::mem::take(&mut *self.periodic.lock().expect("periodic tasks"));
        for entry in &mut entries {
            if entry.next <= now {
                entry.next = now + entry.period;
                self.current.store(true, Ordering::SeqCst);
                (entry.task)();
                self.current.store(false, Ordering::SeqCst);
            }
        }
        let mut guard = self.periodic.lock().expect("periodic tasks");
        entries.append(&mut guard);
        *guard = entries;
    }
}

impl Executor for LoopExecutor {
    fn execute(&self, task: Task) {
        self.tasks.lock().expect("executor queue").push_back(task);
    }
}

impl CoordinatorExecutor for LoopExecutor {
    fn is_current_thread(&self) -> bool {
        self.current.load(Ordering::SeqCst)
    }

    fn name(&self) -> &str {
        self.name
    }
}

impl ScheduledExecutor for LoopExecutor {
    fn schedule_at_fixed_rate(
        &self,
        initial_delay: Duration,
        period: Duration,
        task: Box<dyn FnMut() + Send + 'static>,
    ) {
        self.periodic
            .lock()
            .expect("periodic tasks")
            .push(Periodic {
                next: Instant::now() + initial_delay,
                period,
                task,
            });
    }
}

/// The one-shot timer of the coordinators (close timeouts); due work runs from the loop.
#[derive(Default)]
pub struct LoopTimer {
    scheduled: Mutex<Vec<(Instant, Task)>>,
}

impl LoopTimer {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Runs the tasks whose delay elapsed.
    pub fn run_due(&self) {
        let now = Instant::now();
        let due = {
            let mut scheduled = self.scheduled.lock().expect("timer queue");
            let (due, later): (Vec<_>, Vec<_>) = std::mem::take(&mut *scheduled)
                .into_iter()
                .partition(|(at, _)| *at <= now);
            *scheduled = later;
            due
        };
        for (_, task) in due {
            task();
        }
    }
}

impl Timer for LoopTimer {
    fn schedule_once(&self, delay: Duration, task: Task) {
        self.scheduled
            .lock()
            .expect("timer queue")
            .push((Instant::now() + delay, task));
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Created,
    Cancelled,
    Done,
}

struct Handle(Rc<Cell<State>>);

impl TimerHandle for Handle {
    fn cancel(&self) -> bool {
        if self.0.get() == State::Created {
            self.0.set(State::Cancelled);
            true
        } else {
            false
        }
    }

    fn is_cancelled(&self) -> bool {
        self.0.get() == State::Cancelled
    }
}

struct Queued {
    at: i64,
    sequence: u64,
    callback: Rc<RefCell<Box<dyn ProcessingTimeCallback>>>,
    period: Option<i64>,
    state: Rc<Cell<State>>,
}

struct ServiceInner {
    clock: SystemClock,
    quiesced: Cell<bool>,
    queue: RefCell<Vec<Queued>>,
    sequence: Cell<u64>,
}

/// The processing-time service of a job: the system clock, with timers that fire when the
/// loop calls [`LoopProcessingTime::fire_due`].
#[derive(Clone)]
pub struct LoopProcessingTime {
    inner: Rc<ServiceInner>,
}

impl Default for LoopProcessingTime {
    fn default() -> Self {
        Self::new()
    }
}

impl LoopProcessingTime {
    pub fn new() -> Self {
        Self {
            inner: Rc::new(ServiceInner {
                clock: SystemClock::new(),
                quiesced: Cell::new(false),
                queue: RefCell::new(Vec::new()),
                sequence: Cell::new(0),
            }),
        }
    }

    fn enqueue(
        &self,
        at: i64,
        callback: Box<dyn ProcessingTimeCallback>,
        period: Option<i64>,
    ) -> Box<dyn TimerHandle> {
        let state = Rc::new(Cell::new(State::Created));
        let sequence = self.inner.sequence.get();
        self.inner.sequence.set(sequence + 1);
        self.inner.queue.borrow_mut().push(Queued {
            at,
            sequence,
            callback: Rc::new(RefCell::new(callback)),
            period,
            state: Rc::clone(&state),
        });
        Box::new(Handle(state))
    }

    /// Fires the timers whose time has come, in deadline order.
    pub fn fire_due(&self) {
        if self.inner.quiesced.get() {
            return;
        }
        loop {
            let now = self.inner.clock.absolute_time_millis();
            let timer = {
                let mut queue = self.inner.queue.borrow_mut();
                queue.retain(|timer| timer.state.get() == State::Created);
                let next = queue
                    .iter()
                    .enumerate()
                    .filter(|(_, timer)| timer.at <= now)
                    .min_by_key(|(_, timer)| (timer.at, timer.sequence))
                    .map(|(index, _)| index);
                match next {
                    Some(index) => queue.remove(index),
                    None => return,
                }
            };
            timer.callback.borrow_mut().on_processing_time(timer.at);
            match timer.period {
                Some(period) if timer.state.get() == State::Created => {
                    let sequence = self.inner.sequence.get();
                    self.inner.sequence.set(sequence + 1);
                    self.inner.queue.borrow_mut().push(Queued {
                        at: timer.at.saturating_add(period).max(now + 1),
                        sequence,
                        callback: timer.callback,
                        period: Some(period),
                        state: timer.state,
                    });
                }
                _ => {
                    if timer.state.get() == State::Created {
                        timer.state.set(State::Done);
                    }
                }
            }
        }
    }
}

impl CoreProcessingTimeService for LoopProcessingTime {
    fn get_current_processing_time(&self) -> i64 {
        self.inner.clock.absolute_time_millis()
    }

    fn register_timer(
        &self,
        timestamp: i64,
        target: Box<dyn ProcessingTimeCallback>,
    ) -> Box<dyn TimerHandle> {
        if self.inner.quiesced.get() {
            return Box::new(Handle(Rc::new(Cell::new(State::Created))));
        }
        self.enqueue(timestamp, target, None)
    }
}

impl ProcessingTimeService for LoopProcessingTime {
    fn get_clock(&self) -> Arc<dyn Clock> {
        Arc::new(self.inner.clock)
    }

    fn schedule_at_fixed_rate(
        &self,
        callback: Box<dyn ProcessingTimeCallback>,
        initial_delay: i64,
        period: i64,
    ) -> Box<dyn TimerHandle> {
        assert!(period > 0, "The period must be greater than 0.");
        if self.inner.quiesced.get() {
            return Box::new(Handle(Rc::new(Cell::new(State::Created))));
        }
        let at = self
            .get_current_processing_time()
            .saturating_add(initial_delay);
        self.enqueue(at, callback, Some(period))
    }

    fn schedule_with_fixed_delay(
        &self,
        callback: Box<dyn ProcessingTimeCallback>,
        initial_delay: i64,
        period: i64,
    ) -> Box<dyn TimerHandle> {
        self.schedule_at_fixed_rate(callback, initial_delay, period)
    }

    fn quiesce(&self) -> CompletableFuture<()> {
        self.inner.quiesced.set(true);
        self.inner.queue.borrow_mut().clear();
        CompletableFuture::completed(())
    }
}
