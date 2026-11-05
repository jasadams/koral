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
// Modified for Koral from flink-runtime operators/coordination/
// {RecreateOnResetOperatorCoordinatorTest,TestingOperatorCoordinator}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Reductions in this class: the consecutive-reset case runs 100 interleaved
// reset iterations instead of upstream's 1000 to keep the focused suite cheap;
// the per-generation assertions are retained. The timeout test additionally
// asserts that the replacement generation is created after the close timeout;
// upstream only asserts the timeout failure, so that extra assertion is this
// port's coverage of the wrapper's replacement behaviour. No case is skipped:
// this class has no JVM thread cases.

use super::*;
use crate::test_utils::{TestExecutor, TestTimer};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

const OPERATOR_ID: OperatorId = OperatorId::new(0x1234_5678);

struct TestContext {
    parallelism: usize,
    failure: Mutex<Option<String>>,
}

impl TestContext {
    fn new(parallelism: usize) -> Self {
        Self {
            parallelism,
            failure: Mutex::new(None),
        }
    }

    fn failure(&self) -> Option<String> {
        self.failure.lock().unwrap().clone()
    }
}

impl Context for TestContext {
    fn job_id(&self) -> JobId {
        JobId::new(1)
    }

    fn operator_id(&self) -> OperatorId {
        OPERATOR_ID
    }

    fn fail_job(&self, cause: String) {
        *self.failure.lock().unwrap() = Some(cause);
    }

    fn current_parallelism(&self) -> usize {
        self.parallelism
    }

    fn is_concurrent_execution_attempts_supported(&self) -> bool {
        false
    }
}

#[derive(Default)]
struct CoordinatorState {
    started: bool,
    closed: bool,
    restored: Option<Vec<u8>>,
    completed: Vec<u64>,
    aborted: Vec<u64>,
    events: Vec<Box<dyn OperatorEvent>>,
    failed_tasks: Vec<usize>,
    triggered: Vec<u64>,
    panic_on_event: bool,
    panic_on_reset: bool,
}

struct TestCoordinator {
    state: Mutex<CoordinatorState>,
    block_on_close: Mutex<Option<mpsc::Receiver<()>>>,
    event_entered: Mutex<Option<mpsc::Sender<()>>>,
    block_on_event: Mutex<Option<mpsc::Receiver<()>>>,
}

impl TestCoordinator {
    fn new(
        block_on_close: Option<mpsc::Receiver<()>>,
        event_entered: Option<mpsc::Sender<()>>,
        block_on_event: Option<mpsc::Receiver<()>>,
    ) -> Self {
        Self {
            state: Mutex::new(CoordinatorState::default()),
            block_on_close: Mutex::new(block_on_close),
            event_entered: Mutex::new(event_entered),
            block_on_event: Mutex::new(block_on_event),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CoordinatorState> {
        self.state.lock().unwrap()
    }
}

struct TestCoordinatorHandle(Arc<TestCoordinator>);

impl OperatorCoordinator for TestCoordinatorHandle {
    fn start(&mut self) -> Result<(), SourceError> {
        let mut state = self.0.lock();
        if state.started {
            return Err("already started".into());
        }
        state.started = true;
        Ok(())
    }

    fn close(&mut self) -> Result<(), SourceError> {
        self.0.lock().closed = true;
        if let Some(receiver) = self.0.block_on_close.lock().unwrap().take() {
            receiver.recv().expect("the test releases the close");
        }
        Ok(())
    }

    fn handle_event_from_operator(
        &mut self,
        _subtask: usize,
        _attempt_number: usize,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), SourceError> {
        if let Some(entered) = self.0.event_entered.lock().unwrap().take() {
            let _ = entered.send(());
        }
        if let Some(blocker) = self.0.block_on_event.lock().unwrap().take() {
            let _ = blocker.recv();
        }
        let mut state = self.0.lock();
        if state.panic_on_event {
            drop(state);
            panic!("event panic");
        }
        state.events.push(event);
        Ok(())
    }

    fn checkpoint_coordinator(
        &mut self,
        checkpoint_id: u64,
        result: CompletableFuture<Vec<u8>>,
    ) -> Result<(), SourceError> {
        self.0.lock().triggered.push(checkpoint_id);
        result.complete(Vec::new());
        Ok(())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) {
        self.0.lock().completed.push(checkpoint_id);
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) {
        self.0.lock().aborted.push(checkpoint_id);
    }

    fn reset_to_checkpoint(
        &mut self,
        _checkpoint_id: Option<u64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), SourceError> {
        let mut state = self.0.lock();
        if state.panic_on_reset {
            drop(state);
            panic!("reset panic");
        }
        state.restored = checkpoint_data.map(<[u8]>::to_vec);
        Ok(())
    }

    fn subtask_reset(&mut self, _subtask: usize, _checkpoint_id: Option<u64>) {}

    fn execution_attempt_failed(
        &mut self,
        subtask: usize,
        _attempt_number: usize,
        _reason: Option<String>,
    ) {
        self.0.lock().failed_tasks.push(subtask);
    }

    fn execution_attempt_ready(
        &mut self,
        _subtask: usize,
        _attempt_number: usize,
        _gateway: Arc<dyn SubtaskGateway>,
    ) {
    }
}

struct TestProvider {
    created: Mutex<Vec<Arc<TestCoordinator>>>,
    block_on_close: Mutex<Option<mpsc::Receiver<()>>>,
    fail: bool,
    create_panic: bool,
    panic_on_reset: AtomicBool,
    panic_on_event: AtomicBool,
    event_entered: Mutex<Option<mpsc::Sender<()>>>,
    block_on_event: Mutex<Option<mpsc::Receiver<()>>>,
}

impl TestProvider {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            created: Mutex::new(Vec::new()),
            block_on_close: Mutex::new(None),
            fail: false,
            create_panic: false,
            panic_on_reset: AtomicBool::new(false),
            panic_on_event: AtomicBool::new(false),
            event_entered: Mutex::new(None),
            block_on_event: Mutex::new(None),
        })
    }

    fn panicking_creation() -> Arc<Self> {
        Arc::new(Self {
            created: Mutex::new(Vec::new()),
            block_on_close: Mutex::new(None),
            fail: false,
            create_panic: true,
            panic_on_reset: AtomicBool::new(false),
            panic_on_event: AtomicBool::new(false),
            event_entered: Mutex::new(None),
            block_on_event: Mutex::new(None),
        })
    }

    fn failing() -> Arc<Self> {
        Arc::new(Self {
            created: Mutex::new(Vec::new()),
            block_on_close: Mutex::new(None),
            fail: true,
            create_panic: false,
            panic_on_reset: AtomicBool::new(false),
            panic_on_event: AtomicBool::new(false),
            event_entered: Mutex::new(None),
            block_on_event: Mutex::new(None),
        })
    }

    fn block_on_close(self: &Arc<Self>) -> mpsc::Sender<()> {
        let (sender, receiver) = mpsc::channel();
        *self.block_on_close.lock().unwrap() = Some(receiver);
        sender
    }

    fn created(&self) -> Vec<Arc<TestCoordinator>> {
        self.created.lock().unwrap().clone()
    }
}

impl InnerCoordinatorProvider for TestProvider {
    fn create_inner(
        &self,
        _context: Arc<dyn Context>,
    ) -> Result<Box<dyn OperatorCoordinator>, SourceError> {
        if self.create_panic {
            panic!("Artificial Exception");
        }
        if self.fail {
            return Err("Artificial Exception".into());
        }
        let coordinator = Arc::new(TestCoordinator::new(
            self.block_on_close.lock().unwrap().take(),
            self.event_entered.lock().unwrap().take(),
            self.block_on_event.lock().unwrap().take(),
        ));
        {
            let mut state = coordinator.lock();
            state.panic_on_reset = self.panic_on_reset.load(Ordering::SeqCst);
            state.panic_on_event = self.panic_on_event.load(Ordering::SeqCst);
        }
        self.created.lock().unwrap().push(Arc::clone(&coordinator));
        Ok(Box::new(TestCoordinatorHandle(coordinator)))
    }
}

struct Built {
    coordinator: RecreateOnResetOperatorCoordinator,
    context: Arc<TestContext>,
    closing: Arc<TestExecutor>,
    timer: Arc<TestTimer>,
}

fn build(provider: Arc<TestProvider>, context: Arc<TestContext>, timeout: Duration) -> Built {
    let closing = Arc::new(TestExecutor::new());
    let timer = Arc::new(TestTimer::new());
    let coordinator = RecreateOnResetOperatorCoordinator::new(
        context.clone(),
        provider,
        closing.clone(),
        timer.clone(),
        timeout,
    );
    Built {
        coordinator,
        context,
        closing,
        timer,
    }
}

fn start(built: &mut Built) {
    built.coordinator.start().unwrap();
    built.closing.run_all();
}

#[test]
fn quiesceable_context_forwards_properties() {
    let context = Arc::new(TestContext::new(3));
    let quiesceable = QuiesceableContext::new(context.clone());
    assert_eq!(Context::operator_id(&quiesceable), OPERATOR_ID);
    assert_eq!(quiesceable.current_parallelism(), 3);
}

#[test]
fn quiesceable_context_fails_the_job_when_not_quiesced() {
    let context = Arc::new(TestContext::new(1));
    let quiesceable = QuiesceableContext::new(context.clone());
    quiesceable.fail_job("Artificial Exception".to_owned());
    assert_eq!(context.failure().as_deref(), Some("Artificial Exception"));
}

#[test]
fn quiesced_context_drops_the_failure() {
    let context = Arc::new(TestContext::new(1));
    let quiesceable = QuiesceableContext::new(context.clone());
    quiesceable.quiesce();
    assert!(quiesceable.is_quiesced());
    quiesceable.fail_job("Artificial Exception".to_owned());
    assert!(context.failure().is_none());
}

#[test]
fn reset_recreates_the_coordinator_and_restores_state() {
    let provider = TestProvider::new();
    let mut built = build(
        provider.clone(),
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    start(&mut built);
    let old_quiesceable = built.coordinator.quiesceable_context().expect("created");
    assert_eq!(provider.created().len(), 1);

    built
        .coordinator
        .reset_to_checkpoint(Some(1), Some(&[1, 2]))
        .unwrap();
    built.closing.run_all();
    built.coordinator.wait_for_all_async_calls_finish();

    assert!(old_quiesceable.is_quiesced());
    let created = provider.created();
    assert_eq!(created.len(), 2);
    assert_eq!(
        created[1].lock().restored.as_deref(),
        Some([1, 2].as_slice())
    );
    assert_eq!(created[0].lock().restored, None);
}

#[test]
fn reset_timeout_fails_the_job() {
    let provider = TestProvider::new();
    let mut built = build(
        provider.clone(),
        Arc::new(TestContext::new(1)),
        Duration::from_millis(1),
    );
    start(&mut built);

    built
        .coordinator
        .reset_to_checkpoint(Some(2), Some(&[]))
        .unwrap();
    built.timer.fire_all();

    let failure = built.context.failure().expect("the timeout failed the job");
    assert!(failure.contains("before timeout"), "{failure}");
    // The replacement still proceeds after the timeout, as upstream does.
    built.closing.run_all();
    built.coordinator.wait_for_all_async_calls_finish();
    let created = provider.created();
    assert_eq!(created.len(), 2);
    assert_eq!(created[1].lock().restored.as_deref(), Some([].as_slice()));
}

#[test]
fn calls_during_a_reset_are_replayed_on_the_new_coordinator() {
    let provider = TestProvider::new();
    let release = provider.block_on_close();
    let mut built = build(
        provider.clone(),
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    start(&mut built);

    built
        .coordinator
        .reset_to_checkpoint(Some(2), Some(&[]))
        .unwrap();
    struct TestEvent(u32);
    built
        .coordinator
        .handle_event_from_operator(1, 0, Box::new(TestEvent(7)))
        .unwrap();
    built.coordinator.execution_attempt_failed(1, 0, None);
    built.coordinator.notify_checkpoint_complete(1234);

    // The old coordinator blocks in close, so the new one does not exist yet.
    assert_eq!(provider.created().len(), 1);
    release.send(()).unwrap();

    // A checkpoint issued after unblocking must land on the replacement, as
    // upstream's testMethodCallsOnLongResetToCheckpoint asserts.
    let checkpoint = CompletableFuture::new();
    built
        .coordinator
        .checkpoint_coordinator(5678, checkpoint.clone())
        .unwrap();
    built.closing.run_all();
    built.coordinator.wait_for_all_async_calls_finish();

    let created = provider.created();
    assert_eq!(created.len(), 2);
    let state = created[1].lock();
    assert_eq!(state.failed_tasks, vec![1]);
    assert_eq!(state.completed, vec![1234]);
    assert_eq!(state.triggered, vec![5678]);
    assert!(checkpoint.is_done());
    assert_eq!(state.events.len(), 1);
    let event: &dyn Any = &*state.events[0];
    assert_eq!(
        event.downcast_ref::<TestEvent>().map(|event| event.0),
        Some(7)
    );
}

#[test]
fn consecutive_resets_keep_every_generation_consistent() {
    let provider = TestProvider::new();
    let mut built = build(
        provider.clone(),
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    start(&mut built);

    struct TestEvent(u64);
    for index in 0..100u64 {
        built
            .coordinator
            .handle_event_from_operator(1, 0, Box::new(TestEvent(index)))
            .unwrap();
        built
            .coordinator
            .execution_attempt_failed(index as usize, 0, None);
        let checkpoint = CompletableFuture::new();
        built
            .coordinator
            .checkpoint_coordinator(index, checkpoint)
            .unwrap();
        built.coordinator.notify_checkpoint_complete(index);
        let restored = vec![0u8; index as usize + 1];
        built
            .coordinator
            .reset_to_checkpoint(Some(index), Some(&restored))
            .unwrap();
    }

    // Every close and every replay is queued; drain once to exercise the
    // interleaving instead of serialising each generation.
    built.closing.run_all();
    built.coordinator.wait_for_all_async_calls_finish();

    let created = provider.created();
    // Interleaved resets may create and close intermediate generations; every
    // created coordinator must still be internally consistent, as upstream's
    // per-generation assertions allow.
    assert!(created.len() > 1);
    for coordinator in &created {
        let state = coordinator.lock();
        let index = state.restored.as_ref().map(Vec::len).unwrap_or(0);
        assert!(state.started, "generation {index} was not started");
        if let Some(event) = state.events.first() {
            let event: &dyn Any = &**event;
            assert_eq!(
                event.downcast_ref::<TestEvent>().map(|event| event.0),
                Some(index as u64),
                "generation {index} event"
            );
        }
        assert!(
            state.failed_tasks.is_empty() || state.failed_tasks == vec![index],
            "generation {index} failed tasks: {:?}",
            state.failed_tasks
        );
        assert!(
            state.triggered.is_empty() || state.triggered == vec![index as u64],
            "generation {index} checkpoints: {:?}",
            state.triggered
        );
        assert!(
            state.completed.is_empty() || state.completed == vec![index as u64],
            "generation {index} completions: {:?}",
            state.completed
        );
    }
    assert!(
        created
            .iter()
            .any(|coordinator| coordinator.lock().restored.as_ref().map(Vec::len) == Some(100)),
        "the final generation was not restored"
    );

    built.coordinator.close().unwrap();
    built.closing.run_all();
    assert!(created.last().unwrap().lock().closed);
}

#[test]
fn notify_checkpoint_aborted_is_forwarded() {
    let provider = TestProvider::new();
    let mut built = build(
        provider.clone(),
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    start(&mut built);
    built.coordinator.notify_checkpoint_aborted(10);
    built.closing.run_all();
    assert_eq!(provider.created()[0].lock().aborted, vec![10]);
}

#[test]
fn a_failing_inner_provider_fails_the_job() {
    let built = build(
        TestProvider::failing(),
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    let failure = built.context.failure().expect("creation failed the job");
    assert!(failure.contains("Artificial Exception"), "{failure}");
}

#[test]
fn close_closes_the_active_coordinator() {
    let provider = TestProvider::new();
    let mut built = build(
        provider.clone(),
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    start(&mut built);
    built.coordinator.close().unwrap();
    built.closing.run_all();
    assert!(provider.created()[0].lock().closed);
}

struct BlockingFailContext {
    entered: Mutex<Option<mpsc::Sender<()>>>,
    release: Mutex<Option<mpsc::Receiver<()>>>,
    failures: AtomicUsize,
}

impl BlockingFailContext {
    fn new(entered: mpsc::Sender<()>, release: mpsc::Receiver<()>) -> Self {
        Self {
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(Some(release)),
            failures: AtomicUsize::new(0),
        }
    }

    fn failures(&self) -> usize {
        self.failures.load(Ordering::SeqCst)
    }
}

impl Context for BlockingFailContext {
    fn job_id(&self) -> JobId {
        JobId::new(1)
    }

    fn operator_id(&self) -> OperatorId {
        OPERATOR_ID
    }

    fn fail_job(&self, _cause: String) {
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
        }
        if let Some(release) = self.release.lock().unwrap().take() {
            let _ = release.recv();
        }
        self.failures.fetch_add(1, Ordering::SeqCst);
    }

    fn current_parallelism(&self) -> usize {
        1
    }

    fn is_concurrent_execution_attempts_supported(&self) -> bool {
        false
    }
}

#[test]
fn a_failure_that_wins_the_race_is_delivered_and_later_failures_are_suppressed() {
    let (entered_sender, entered_receiver) = mpsc::channel();
    let (release_sender, release_receiver) = mpsc::channel();
    let context = Arc::new(BlockingFailContext::new(entered_sender, release_receiver));
    let quiesceable = Arc::new(QuiesceableContext::new(context.clone()));

    let failing = Arc::clone(&quiesceable);
    let failure = std::thread::spawn(move || failing.fail_job("Artificial Exception".to_owned()));
    entered_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("the failure entered the context");

    // The decision is already made; quiesce does not wait for the injected
    // callback and cannot suppress this in-flight failure.
    quiesceable.quiesce();
    assert!(quiesceable.is_quiesced());
    release_sender.send(()).unwrap();
    failure.join().unwrap();
    assert_eq!(context.failures(), 1);

    quiesceable.fail_job("suppressed".to_owned());
    assert_eq!(context.failures(), 1);
}

#[test]
fn a_quiesce_that_wins_suppresses_a_later_failure() {
    let context = Arc::new(TestContext::new(1));
    let quiesceable = QuiesceableContext::new(context.clone());
    quiesceable.quiesce();
    quiesceable.fail_job("suppressed".to_owned());
    assert!(context.failure().is_none());
}

#[test]
fn a_blocking_replay_does_not_block_close() {
    let provider = TestProvider::new();
    let mut built = build(
        provider.clone(),
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    start(&mut built);
    // Configure the fields after the initial generation consumed them: the
    // replacement generation created by the reset should block.
    let (entered_sender, entered_receiver) = mpsc::channel();
    let (release_sender, release_receiver) = mpsc::channel();
    *provider.event_entered.lock().unwrap() = Some(entered_sender);
    *provider.block_on_event.lock().unwrap() = Some(release_receiver);

    // Queue an event on the replacement generation; it replays once the old
    // close completes and then blocks inside the coordinator.
    built
        .coordinator
        .reset_to_checkpoint(Some(1), Some(&[]))
        .unwrap();
    built
        .coordinator
        .handle_event_from_operator(0, 0, Box::new(ReplayEvent))
        .unwrap();

    let closing = Arc::clone(&built.closing);
    let drain = std::thread::spawn(move || closing.run_all());
    entered_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("the replayed call started");

    // close must set closed/quiesce and return while the replay is still
    // blocked; it only schedules the close work.
    let coordinator = Arc::new(Mutex::new(built.coordinator));
    let closing_coordinator = Arc::clone(&coordinator);
    let (closed_sender, closed_receiver) = mpsc::channel();
    let closer = std::thread::spawn(move || {
        closing_coordinator
            .lock()
            .unwrap()
            .close()
            .expect("close succeeds");
        closed_sender.send(()).unwrap();
    });
    closed_receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("close waited for the replayed call");

    release_sender.send(()).unwrap();
    drain.join().unwrap();
    closer.join().unwrap();
    assert_eq!(provider.created().len(), 2);
}

#[test]
fn a_replayed_checkpoint_callback_can_reenter_the_wrapper() {
    let provider = TestProvider::new();
    let mut built = build(
        provider.clone(),
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    start(&mut built);
    let coordinator = Arc::new(Mutex::new(built.coordinator));

    let checkpoint = CompletableFuture::new();
    let callback_coordinator = Arc::clone(&coordinator);
    checkpoint.when_complete(Box::new(move |_| {
        callback_coordinator
            .lock()
            .unwrap()
            .notify_checkpoint_complete(99);
    }));

    coordinator
        .lock()
        .unwrap()
        .reset_to_checkpoint(Some(1), Some(&[]))
        .unwrap();
    coordinator
        .lock()
        .unwrap()
        .checkpoint_coordinator(5678, checkpoint)
        .unwrap();

    // The replay completes the checkpoint future synchronously; its callback
    // re-enters the wrapper and must queue instead of deadlocking on the
    // deferrable state.
    built.closing.run_all();
    coordinator
        .lock()
        .unwrap()
        .wait_for_all_async_calls_finish();

    let created = provider.created();
    assert_eq!(created.len(), 2);
    assert_eq!(created[1].lock().triggered, vec![5678]);
    assert_eq!(created[1].lock().completed, vec![99]);
}

#[test]
fn a_panicking_inner_provider_fails_the_job() {
    let built = build(
        TestProvider::panicking_creation(),
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    let failure = built.context.failure().expect("creation failed the job");
    assert!(failure.contains("Artificial Exception"), "{failure}");
}

#[test]
fn a_panicking_reset_fails_the_job() {
    let provider = TestProvider::new();
    provider.panic_on_reset.store(true, Ordering::SeqCst);
    let mut built = build(
        provider,
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    start(&mut built);
    built
        .coordinator
        .reset_to_checkpoint(Some(1), Some(&[]))
        .unwrap();
    built.closing.run_all();
    let failure = built
        .context
        .failure()
        .expect("the reset panic failed the job");
    assert!(failure.contains("reset panic"), "{failure}");
}

struct ReplayEvent;

#[test]
fn a_panicking_replayed_call_fails_the_job() {
    let provider = TestProvider::new();
    provider.panic_on_event.store(true, Ordering::SeqCst);
    let mut built = build(
        provider,
        Arc::new(TestContext::new(1)),
        Duration::from_secs(5),
    );
    start(&mut built);
    built
        .coordinator
        .reset_to_checkpoint(Some(1), Some(&[]))
        .unwrap();
    built
        .coordinator
        .handle_event_from_operator(0, 0, Box::new(ReplayEvent))
        .unwrap();
    built.closing.run_all();
    let failure = built
        .context
        .failure()
        .expect("the replayed panic failed the job");
    assert!(failure.contains("event panic"), "{failure}");
}
