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
// OperatorCoordinatorHolderTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use koral_connector_api::SourceError;
use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::coordination::{
    AcknowledgeCheckpointEvent, CoordinatorExecutor, ExecutionAttemptId, OperatorCoordinator,
    OperatorCoordinatorCheckpointContext, OperatorCoordinatorHolder, OperatorEvent, SubtaskAccess,
    SubtaskAccessFactory, SubtaskGateway,
};
use koral_runtime::jobgraph::OperatorId;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct ManualCoordinatorExecutor {
    current: AtomicBool,
    tasks: Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>,
}

impl ManualCoordinatorExecutor {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            current: AtomicBool::new(false),
            tasks: Mutex::new(VecDeque::new()),
        })
    }

    fn run_all(self: &Arc<Self>) {
        loop {
            let task = {
                let mut tasks = self.tasks.lock().unwrap();
                if tasks.is_empty() {
                    return;
                }
                tasks.pop_front().unwrap()
            };
            self.current.store(true, Ordering::SeqCst);
            task();
            self.current.store(false, Ordering::SeqCst);
        }
    }

    fn run<R>(self: &Arc<Self>, action: impl FnOnce() -> R) -> R {
        self.current.store(true, Ordering::SeqCst);
        let result = action();
        self.current.store(false, Ordering::SeqCst);
        result
    }
}

impl koral_runtime::executor_notifier::Executor for ManualCoordinatorExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send + 'static>) {
        self.tasks.lock().unwrap().push_back(task);
    }
}

impl CoordinatorExecutor for ManualCoordinatorExecutor {
    fn is_current_thread(&self) -> bool {
        self.current.load(Ordering::SeqCst)
    }

    fn name(&self) -> &str {
        "test-coordinator"
    }
}

struct TestEvent(&'static str);

type RecordedResets = Mutex<Vec<(Option<u64>, Option<Vec<u8>>)>>;

#[derive(Default)]
struct RecordingCoordinator {
    gateways: Mutex<Vec<(usize, Arc<dyn SubtaskGateway>)>>,
    events: Mutex<Vec<(usize, usize, String)>>,
    checkpoint: Mutex<Option<(u64, CompletableFuture<Vec<u8>>)>>,
    completed: Mutex<Vec<u64>>,
    aborted: Mutex<Vec<u64>>,
    resets: RecordedResets,
    subtask_resets: Mutex<Vec<(usize, Option<u64>)>>,
    failed_attempts: Mutex<Vec<(usize, usize, Option<String>)>>,
    access: Mutex<Option<Arc<TestSubtaskAccess>>>,
    sent_at_notify: Mutex<Vec<String>>,
    fail_checkpoint: AtomicBool,
}

impl OperatorCoordinator for RecordingCoordinator {
    fn start(&mut self) -> Result<(), SourceError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), SourceError> {
        Ok(())
    }

    fn handle_event_from_operator(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), SourceError> {
        let event = (*event)
            .as_any()
            .downcast_ref::<TestEvent>()
            .expect("the test event")
            .0;
        self.events
            .lock()
            .unwrap()
            .push((subtask, attempt_number, event.to_owned()));
        Ok(())
    }

    fn checkpoint_coordinator(
        &mut self,
        checkpoint_id: u64,
        result: CompletableFuture<Vec<u8>>,
    ) -> Result<(), SourceError> {
        if self.fail_checkpoint.load(Ordering::SeqCst) {
            return Err(Box::new(std::io::Error::other("coordinator failed")));
        }
        *self.checkpoint.lock().unwrap() = Some((checkpoint_id, result));
        Ok(())
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) {
        self.completed.lock().unwrap().push(checkpoint_id);
        if let Some(access) = self.access.lock().unwrap().as_ref() {
            self.sent_at_notify.lock().unwrap().extend(access.sent());
        }
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) {
        self.aborted.lock().unwrap().push(checkpoint_id);
    }

    fn reset_to_checkpoint(
        &mut self,
        checkpoint_id: Option<u64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), SourceError> {
        self.resets
            .lock()
            .unwrap()
            .push((checkpoint_id, checkpoint_data.map(<[u8]>::to_vec)));
        Ok(())
    }

    fn subtask_reset(&mut self, subtask: usize, checkpoint_id: Option<u64>) {
        self.subtask_resets
            .lock()
            .unwrap()
            .push((subtask, checkpoint_id));
    }

    fn execution_attempt_failed(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        reason: Option<String>,
    ) {
        self.failed_attempts
            .lock()
            .unwrap()
            .push((subtask, attempt_number, reason));
    }

    fn execution_attempt_ready(
        &mut self,
        subtask: usize,
        _attempt_number: usize,
        gateway: Arc<dyn SubtaskGateway>,
    ) {
        self.gateways.lock().unwrap().push((subtask, gateway));
    }
}

struct TestSubtaskAccess {
    attempt: ExecutionAttemptId,
    subtask: usize,
    running: AtomicBool,
    sent: Mutex<Vec<String>>,
    pending_sends: Mutex<Vec<CompletableFuture<()>>>,
    panic_send: AtomicBool,
}

impl TestSubtaskAccess {
    fn new(subtask: usize) -> Arc<Self> {
        Arc::new(Self {
            attempt: ExecutionAttemptId::new(subtask, 0),
            subtask,
            running: AtomicBool::new(true),
            sent: Mutex::new(Vec::new()),
            pending_sends: Mutex::new(Vec::new()),
            panic_send: AtomicBool::new(false),
        })
    }

    fn complete_send(&self) {
        let future = self
            .pending_sends
            .lock()
            .unwrap()
            .pop()
            .expect("a pending send");
        future.complete(());
    }

    fn sent(&self) -> Vec<String> {
        self.sent.lock().unwrap().clone()
    }
}

impl SubtaskAccess for TestSubtaskAccess {
    fn attempt(&self) -> ExecutionAttemptId {
        self.attempt
    }

    fn subtask(&self) -> usize {
        self.subtask
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    fn send_event(&self, event: Box<dyn OperatorEvent>) -> CompletableFuture<()> {
        if self.panic_send.load(Ordering::SeqCst) {
            panic!("send panic");
        }
        let name = (*event)
            .as_any()
            .downcast_ref::<TestEvent>()
            .expect("the test event")
            .0;
        self.sent.lock().unwrap().push(name.to_owned());
        let future = CompletableFuture::new();
        self.pending_sends.lock().unwrap().push(future.clone());
        future
    }
}

struct TestAccessFactory {
    accesses: Vec<Arc<TestSubtaskAccess>>,
}

impl SubtaskAccessFactory for TestAccessFactory {
    fn accesses_for_subtask(&self, subtask: usize) -> Vec<Arc<dyn SubtaskAccess>> {
        self.accesses
            .iter()
            .filter(|access| access.subtask == subtask)
            .map(|access| Arc::clone(access) as Arc<dyn SubtaskAccess>)
            .collect()
    }
}

struct Fixture {
    holder: Arc<OperatorCoordinatorHolder>,
    executor: Arc<ManualCoordinatorExecutor>,
    coordinator: Arc<Mutex<RecordingCoordinator>>,
    access: Arc<TestSubtaskAccess>,
}

fn fixture(subtask_count: usize) -> Fixture {
    let executor = ManualCoordinatorExecutor::new();
    let coordinator = Arc::new(Mutex::new(RecordingCoordinator::default()));
    let accesses: Vec<_> = (0..subtask_count).map(TestSubtaskAccess::new).collect();
    let factory = Arc::new(TestAccessFactory {
        accesses: Vec::clone(&accesses),
    });
    let holder = OperatorCoordinatorHolder::create(
        OperatorId::new(1),
        Box::new(ArcCoordinator(Arc::clone(&coordinator))),
        Arc::clone(&executor) as Arc<dyn CoordinatorExecutor>,
        factory,
        subtask_count,
        128,
    );
    Fixture {
        holder,
        executor,
        coordinator,
        access: accesses[0].clone(),
    }
}

/// `OperatorCoordinator` is bound to `&mut self`; the test shares the recorder
/// through an `Arc` and locks it for each call.
struct ArcCoordinator(Arc<Mutex<RecordingCoordinator>>);

impl OperatorCoordinator for ArcCoordinator {
    fn start(&mut self) -> Result<(), SourceError> {
        self.0.lock().unwrap().start()
    }

    fn close(&mut self) -> Result<(), SourceError> {
        self.0.lock().unwrap().close()
    }

    fn handle_event_from_operator(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        event: Box<dyn OperatorEvent>,
    ) -> Result<(), SourceError> {
        self.0
            .lock()
            .unwrap()
            .handle_event_from_operator(subtask, attempt_number, event)
    }

    fn checkpoint_coordinator(
        &mut self,
        checkpoint_id: u64,
        result: CompletableFuture<Vec<u8>>,
    ) -> Result<(), SourceError> {
        self.0
            .lock()
            .unwrap()
            .checkpoint_coordinator(checkpoint_id, result)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) {
        self.0
            .lock()
            .unwrap()
            .notify_checkpoint_complete(checkpoint_id)
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) {
        self.0
            .lock()
            .unwrap()
            .notify_checkpoint_aborted(checkpoint_id)
    }

    fn reset_to_checkpoint(
        &mut self,
        checkpoint_id: Option<u64>,
        checkpoint_data: Option<&[u8]>,
    ) -> Result<(), SourceError> {
        self.0
            .lock()
            .unwrap()
            .reset_to_checkpoint(checkpoint_id, checkpoint_data)
    }

    fn subtask_reset(&mut self, subtask: usize, checkpoint_id: Option<u64>) {
        self.0.lock().unwrap().subtask_reset(subtask, checkpoint_id)
    }

    fn execution_attempt_failed(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        reason: Option<String>,
    ) {
        self.0
            .lock()
            .unwrap()
            .execution_attempt_failed(subtask, attempt_number, reason)
    }

    fn execution_attempt_ready(
        &mut self,
        subtask: usize,
        attempt_number: usize,
        gateway: Arc<dyn SubtaskGateway>,
    ) {
        self.0
            .lock()
            .unwrap()
            .execution_attempt_ready(subtask, attempt_number, gateway)
    }
}

fn gateway(fixture: &Fixture) -> Arc<dyn SubtaskGateway> {
    fixture
        .coordinator
        .lock()
        .unwrap()
        .gateways
        .lock()
        .unwrap()
        .first()
        .expect("the gateway was delivered")
        .1
        .clone()
}

fn start_checkpoint(fixture: &Fixture, checkpoint_id: i64) -> CompletableFuture<Vec<u8>> {
    let result = CompletableFuture::new();
    fixture
        .holder
        .checkpoint_coordinator(checkpoint_id, result.clone());
    fixture.executor.run_all();
    result
}

fn complete_coordinator_checkpoint(fixture: &Fixture, state: Vec<u8>) {
    let future = fixture
        .coordinator
        .lock()
        .unwrap()
        .checkpoint
        .lock()
        .unwrap()
        .as_ref()
        .expect("the coordinator checkpoint was started")
        .1
        .clone();
    future.complete(state);
    fixture.executor.run_all();
}

#[test]
fn a_checkpoint_waits_for_pending_events_before_completing() {
    let fixture = fixture(1);
    let result = start_checkpoint(&fixture, 7);
    let gateway = gateway(&fixture);
    let event = fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("early"))));
    complete_coordinator_checkpoint(&fixture, vec![9]);
    assert!(!result.is_done(), "the pending event blocks the checkpoint");
    fixture.access.complete_send();
    assert_eq!(result.get_timeout(Duration::from_secs(2)), Ok(vec![9]));
    assert!(event.is_done());
    assert_eq!(fixture.holder.tracked_event_count(), 0);
}

#[test]
fn events_after_a_closed_gateway_are_held_until_the_checkpoint_completes() {
    let fixture = fixture(1);
    let result = start_checkpoint(&fixture, 7);
    complete_coordinator_checkpoint(&fixture, vec![1]);
    assert!(result.is_done());
    let gateway = gateway(&fixture);
    fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("held"))));
    assert!(fixture.access.sent().is_empty());
    fixture.holder.notify_checkpoint_complete(7);
    fixture.executor.run_all();
    assert_eq!(fixture.access.sent(), vec!["held"]);
    assert_eq!(
        *fixture
            .coordinator
            .lock()
            .unwrap()
            .completed
            .lock()
            .unwrap(),
        vec![7]
    );
}

#[test]
fn a_regressing_checkpoint_id_fails_the_checkpoint() {
    let fixture = fixture(1);
    let result = start_checkpoint(&fixture, 7);
    complete_coordinator_checkpoint(&fixture, vec![1]);
    assert!(result.is_done());
    let second = CompletableFuture::new();
    fixture.holder.checkpoint_coordinator(6, second.clone());
    fixture.executor.run_all();
    let error = second
        .get_timeout(Duration::from_secs(2))
        .expect_err("the regressing id fails the result");
    assert!(error.to_string().contains("Regressing checkpoint IDs"));
}

#[test]
fn opening_an_unseen_checkpoint_panics() {
    let fixture = fixture(1);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        fixture.holder.notify_checkpoint_complete(9);
        fixture.executor.run_all();
    }));
    assert!(outcome.is_err());
}

#[test]
fn an_acknowledge_event_opens_the_gateway_without_reaching_the_coordinator() {
    let fixture = fixture(1);
    let _result = start_checkpoint(&fixture, 7);
    complete_coordinator_checkpoint(&fixture, vec![1]);
    let gateway = gateway(&fixture);
    fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("held"))));
    fixture.executor.run(|| {
        fixture.holder.handle_event_from_operator(
            0,
            0,
            Box::new(AcknowledgeCheckpointEvent::new(7)),
        )
    });
    assert_eq!(fixture.access.sent(), vec!["held"]);
    assert!(
        fixture
            .coordinator
            .lock()
            .unwrap()
            .events
            .lock()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn abort_current_triggering_opens_the_last_closed_checkpoint() {
    let fixture = fixture(1);
    let _result = start_checkpoint(&fixture, 7);
    complete_coordinator_checkpoint(&fixture, vec![1]);
    let gateway = gateway(&fixture);
    fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("held"))));
    fixture.holder.abort_current_triggering();
    fixture.executor.run_all();
    assert_eq!(fixture.access.sent(), vec!["held"]);
}

#[test]
fn a_failing_pending_event_fails_the_checkpoint() {
    let fixture = fixture(1);
    let result = start_checkpoint(&fixture, 7);
    let gateway = gateway(&fixture);
    fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("early"))));
    complete_coordinator_checkpoint(&fixture, vec![9]);
    fixture
        .access
        .pending_sends
        .lock()
        .unwrap()
        .pop()
        .expect("a pending send")
        .complete_exceptionally("send failed");
    let error = result
        .get_timeout(Duration::from_secs(2))
        .expect_err("the lost event fails the checkpoint");
    assert!(
        error
            .to_string()
            .contains("Failing OperatorCoordinator checkpoint")
    );
}

#[test]
fn a_checkpoint_whose_gateways_were_reopened_fails() {
    let fixture = fixture(1);
    let result = start_checkpoint(&fixture, 7);
    fixture.holder.notify_checkpoint_aborted(7);
    fixture.executor.run_all();
    complete_coordinator_checkpoint(&fixture, vec![1]);
    let error = result
        .get_timeout(Duration::from_secs(2))
        .expect_err("no gateway is closed");
    assert!(error.to_string().contains("Cannot close gateway"));
}

#[test]
fn reset_opens_all_gateways_and_resets_the_coordinator() {
    let fixture = fixture(1);
    let _result = start_checkpoint(&fixture, 7);
    complete_coordinator_checkpoint(&fixture, vec![1]);
    let gateway = gateway(&fixture);
    fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("held"))));
    fixture.executor.run(|| {
        fixture
            .holder
            .reset_to_checkpoint(Some(5), Some(&[1, 2, 3]))
            .expect("the reset is accepted")
    });
    assert_eq!(fixture.access.sent(), vec!["held"]);
    assert_eq!(
        *fixture.coordinator.lock().unwrap().resets.lock().unwrap(),
        vec![(Some(5), Some(vec![1, 2, 3]))]
    );
    assert_eq!(
        fixture
            .coordinator
            .lock()
            .unwrap()
            .gateways
            .lock()
            .unwrap()
            .len(),
        2,
        "reset recreates the gateway and notifies the coordinator"
    );
}

#[test]
fn subtask_reset_sets_up_the_gateway_and_notifies_the_coordinator() {
    let fixture = fixture(1);
    fixture
        .executor
        .run(|| fixture.holder.subtask_reset(0, Some(4)));
    assert_eq!(
        *fixture
            .coordinator
            .lock()
            .unwrap()
            .subtask_resets
            .lock()
            .unwrap(),
        vec![(0, Some(4))]
    );
    assert_eq!(
        fixture
            .coordinator
            .lock()
            .unwrap()
            .gateways
            .lock()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn held_events_are_released_in_fifo_order_across_checkpoints() {
    let fixture = fixture(1);
    let _first = start_checkpoint(&fixture, 7);
    complete_coordinator_checkpoint(&fixture, vec![1]);
    let gateway = gateway(&fixture);
    fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("a"))));

    let _second = start_checkpoint(&fixture, 8);
    complete_coordinator_checkpoint(&fixture, vec![2]);
    fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("b"))));
    assert!(fixture.access.sent().is_empty());

    // Opening the newer checkpoint moves its events to the older blocked list.
    fixture.holder.notify_checkpoint_complete(8);
    fixture.executor.run_all();
    assert!(fixture.access.sent().is_empty());

    fixture.holder.notify_checkpoint_complete(7);
    fixture.executor.run_all();
    assert_eq!(fixture.access.sent(), vec!["a", "b"]);
}

#[test]
fn reopening_the_first_checkpoint_unmarks_it() {
    let fixture = fixture(1);
    let _result = start_checkpoint(&fixture, 7);
    complete_coordinator_checkpoint(&fixture, vec![1]);
    let gateway = gateway(&fixture);
    fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("a"))));
    fixture.holder.notify_checkpoint_complete(7);
    fixture.executor.run_all();
    assert!(
        fixture
            .holder
            .marked_checkpoint_ids_for_testing(0)
            .is_empty(),
        "opening the first blocked checkpoint unmarks it"
    );
    // A stale id must no longer be marked: abort-current has nothing to open.
    fixture.holder.abort_current_triggering();
    fixture.executor.run_all();
    assert_eq!(fixture.access.sent(), vec!["a"]);
}

#[test]
fn a_partial_gateway_close_panics() {
    let fixture = fixture(2);
    let _result = start_checkpoint(&fixture, 7);
    fixture.executor.run(|| {
        fixture.holder.handle_event_from_operator(
            0,
            0,
            Box::new(AcknowledgeCheckpointEvent::new(7)),
        )
    });
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        complete_coordinator_checkpoint(&fixture, vec![1]);
    }));
    assert!(outcome.is_err());
}

#[test]
fn the_gateway_is_opened_before_the_coordinator_is_notified() {
    let fixture = fixture(1);
    let _result = start_checkpoint(&fixture, 7);
    complete_coordinator_checkpoint(&fixture, vec![1]);
    let gateway = gateway(&fixture);
    fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("held"))));
    *fixture.coordinator.lock().unwrap().access.lock().unwrap() = Some(Arc::clone(&fixture.access));
    fixture.holder.notify_checkpoint_complete(7);
    fixture.executor.run_all();
    assert_eq!(
        *fixture
            .coordinator
            .lock()
            .unwrap()
            .sent_at_notify
            .lock()
            .unwrap(),
        vec!["held"]
    );
}

#[test]
fn a_coordinator_checkpoint_error_fails_the_result() {
    let fixture = fixture(1);
    fixture
        .coordinator
        .lock()
        .unwrap()
        .fail_checkpoint
        .store(true, Ordering::SeqCst);
    let result = start_checkpoint(&fixture, 7);
    let error = result
        .get_timeout(Duration::from_secs(2))
        .expect_err("the coordinator error fails the checkpoint");
    assert!(error.to_string().contains("coordinator failed"));
}

#[test]
fn a_failed_attempt_fails_tracked_events_and_forwards_the_failure() {
    let fixture = fixture(1);
    let _result = start_checkpoint(&fixture, 7);
    let gateway = gateway(&fixture);
    let event = fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("pending"))));
    assert_eq!(fixture.holder.tracked_event_count(), 1);
    fixture.executor.run(|| {
        fixture
            .holder
            .execution_attempt_failed(0, 0, Some("attempt failed".to_owned()))
    });
    assert_eq!(fixture.holder.tracked_event_count(), 0);
    assert!(event.get_timeout(Duration::from_secs(2)).is_err());
    assert_eq!(
        *fixture
            .coordinator
            .lock()
            .unwrap()
            .failed_attempts
            .lock()
            .unwrap(),
        vec![(0, 0, Some("attempt failed".to_owned()))]
    );
}

#[test]
fn a_later_running_attempt_is_announced_to_the_coordinator() {
    let executor = ManualCoordinatorExecutor::new();
    let coordinator = Arc::new(Mutex::new(RecordingCoordinator::default()));
    let access = TestSubtaskAccess::new(0);
    access.running.store(false, Ordering::SeqCst);
    let holder = OperatorCoordinatorHolder::create(
        OperatorId::new(1),
        Box::new(ArcCoordinator(Arc::clone(&coordinator))),
        Arc::clone(&executor) as Arc<dyn CoordinatorExecutor>,
        Arc::new(TestAccessFactory {
            accesses: vec![Arc::clone(&access)],
        }),
        1,
        128,
    );
    assert!(
        coordinator
            .lock()
            .unwrap()
            .gateways
            .lock()
            .unwrap()
            .is_empty()
    );
    access.running.store(true, Ordering::SeqCst);
    executor.run(|| holder.subtask_ready(0));
    assert_eq!(
        coordinator.lock().unwrap().gateways.lock().unwrap().len(),
        1
    );
}

#[test]
fn completed_event_sends_leave_the_tracker() {
    let fixture = fixture(1);
    let gateway = gateway(&fixture);
    let event = fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("done"))));
    assert_eq!(fixture.holder.tracked_event_count(), 1);
    fixture.access.complete_send();
    assert!(event.is_done());
    assert_eq!(fixture.holder.tracked_event_count(), 0);
}

#[test]
fn a_send_after_a_failed_attempt_is_not_poisoned() {
    let fixture = fixture(1);
    let gateway = gateway(&fixture);
    let first = fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("first"))));
    fixture.executor.run(|| {
        fixture
            .holder
            .execution_attempt_failed(0, 0, Some("attempt failed".to_owned()))
    });
    assert!(first.get_timeout(Duration::from_secs(2)).is_err());

    let second = fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("second"))));
    assert!(!second.is_done(), "a later send is tracked, not poisoned");
    assert_eq!(fixture.holder.tracked_event_count(), 1);
    fixture.access.complete_send();
    assert!(second.get_timeout(Duration::from_secs(2)).is_ok());
}

#[test]
fn an_event_send_panic_fails_the_event_instead_of_leaking_it() {
    let fixture = fixture(1);
    let gateway = gateway(&fixture);
    fixture.access.panic_send.store(true, Ordering::SeqCst);
    let event = fixture
        .executor
        .run(|| gateway.send_event(Box::new(TestEvent("panic"))));
    assert!(
        event
            .get_timeout(Duration::from_secs(2))
            .expect_err("the send panic fails the event")
            .to_string()
            .contains("send panic")
    );
    assert_eq!(fixture.holder.tracked_event_count(), 0);
}

#[test]
fn held_events_move_through_three_checkpoints_in_order() {
    let fixture = fixture(1);
    let gateway = gateway(&fixture);
    for (checkpoint_id, name) in [(7, "a"), (8, "b"), (9, "c")] {
        let _result = start_checkpoint(&fixture, checkpoint_id);
        complete_coordinator_checkpoint(&fixture, vec![checkpoint_id as u8]);
        fixture
            .executor
            .run(|| gateway.send_event(Box::new(TestEvent(name))));
    }
    assert!(fixture.access.sent().is_empty());

    fixture.holder.notify_checkpoint_complete(9);
    fixture.executor.run_all();
    assert!(fixture.access.sent().is_empty());
    fixture.holder.notify_checkpoint_complete(7);
    fixture.executor.run_all();
    assert_eq!(fixture.access.sent(), vec!["a"]);
    fixture.holder.notify_checkpoint_complete(8);
    fixture.executor.run_all();
    assert_eq!(fixture.access.sent(), vec!["a", "b", "c"]);
}
