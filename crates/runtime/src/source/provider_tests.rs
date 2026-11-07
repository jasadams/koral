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
// Modified for Koral from flink-runtime source/coordinator/
// SourceCoordinatorProviderTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Skipped upstream cases and why: testCoordinatorThreadNameContainsJobIdentity
// and testCoordinatorExecutorThreadFactoryNewMultipleThread assert JVM thread
// construction. Rust injects executors and their names; the factories are
// exercised here by recording the name they receive.

use super::*;
use crate::concurrent::CompletableFuture;
use crate::coordination::{CoordinatorExecutor, OperatorCoordinator, Provider as _};
use crate::executor_notifier::ScheduledExecutor;
use crate::source::coordinator_tests::{
    ManualCoordinatorExecutor, ManualWorkerExecutor, TestOperatorContext, TestSource,
};
use crate::source::event::ReaderRegistrationEvent;
use crate::test_utils::{TestExecutor, TestSplit, TestTimer};
use koral_connector_api::SplitEnumeratorContext as _;
use std::any::Any;
use std::sync::Mutex;
use std::time::Duration;

const OPERATOR_NAME: &str = "SourceCoordinatorProviderTest";
const NUM_SUBTASKS: usize = 3;

#[derive(Default)]
struct TestCoordinatorFactory {
    names: Mutex<Vec<String>>,
    executors: Mutex<Vec<Arc<ManualCoordinatorExecutor>>>,
}

impl CoordinatorExecutorFactory for TestCoordinatorFactory {
    fn create_coordinator_executor(&self, thread_name: &str) -> Arc<dyn CoordinatorExecutor> {
        self.names.lock().unwrap().push(thread_name.to_owned());
        let executor = Arc::new(ManualCoordinatorExecutor::new(thread_name));
        self.executors.lock().unwrap().push(Arc::clone(&executor));
        executor
    }
}

#[derive(Default)]
struct TestWorkerFactory {
    names: Mutex<Vec<String>>,
    executors: Mutex<Vec<Arc<ManualWorkerExecutor>>>,
}

impl ScheduledExecutorFactory for TestWorkerFactory {
    fn create_scheduled_executor(&self, thread_name: &str) -> Arc<dyn ScheduledExecutor> {
        self.names.lock().unwrap().push(thread_name.to_owned());
        let executor = Arc::new(ManualWorkerExecutor::default());
        self.executors.lock().unwrap().push(Arc::clone(&executor));
        executor
    }
}

struct Harness {
    provider: SourceCoordinatorProvider<usize, TestSplit, Vec<TestSplit>>,
    coordinator_factory: Arc<TestCoordinatorFactory>,
    worker_factory: Arc<TestWorkerFactory>,
    closing: Arc<TestExecutor>,
    operator_context: Arc<TestOperatorContext>,
    source_state: Arc<Mutex<crate::source::coordinator_tests::EnumeratorState>>,
}

fn harness() -> Harness {
    let source = TestSource::new();
    let source_state = source.state();
    let coordinator_factory = Arc::new(TestCoordinatorFactory::default());
    let worker_factory = Arc::new(TestWorkerFactory::default());
    let closing = Arc::new(TestExecutor::new());
    let timer = Arc::new(TestTimer::new());
    let operator_context = Arc::new(TestOperatorContext::new(NUM_SUBTASKS));
    let provider = SourceCoordinatorProvider::new(
        OPERATOR_NAME,
        OperatorId::new(0x1234_5678),
        Arc::new(source),
        CoordinatorServices {
            coordinator_executor_factory: coordinator_factory.clone(),
            worker_executor_factory: worker_factory.clone(),
            closing_executor: closing.clone(),
            timer: timer.clone(),
            closing_timeout: Duration::from_secs(5),
        },
    );
    Harness {
        provider,
        coordinator_factory,
        worker_factory,
        closing,
        operator_context,
        source_state,
    }
}

impl Harness {
    fn drain_coordinator(&self) {
        for executor in self.coordinator_factory.executors.lock().unwrap().iter() {
            executor.run_all();
        }
    }

    fn drain_worker(&self) {
        for executor in self.worker_factory.executors.lock().unwrap().iter() {
            executor.run_all();
        }
    }
}

#[test]
fn provider_creates_a_source_coordinator_wrapped_for_reset() {
    let harness = harness();
    let mut coordinator = harness
        .provider
        .create(harness.operator_context.clone())
        .unwrap();
    coordinator.start().unwrap();
    harness.drain_coordinator();

    assert_eq!(harness.provider.operator_id(), OperatorId::new(0x1234_5678));
    assert_eq!(harness.provider.created_contexts().len(), 1);
    assert!(harness.source_state.lock().unwrap().started);
    let names = harness.coordinator_factory.names.lock().unwrap();
    assert_eq!(
        names.as_slice(),
        [format!(
            "SourceCoordinator-{OPERATOR_NAME} (job: 00000000000000010000000000000000)"
        )]
    );
    assert_eq!(
        harness.worker_factory.names.lock().unwrap().as_slice(),
        [format!(
            "SourceCoordinator-{OPERATOR_NAME} (job: 00000000000000010000000000000000)-worker"
        )]
    );
}

/// Flink appends the job name and id (`MdcUtils.jobThreadNameSuffix`): the name is
/// stripped, omitted when blank, and truncated to 32 characters (20 from the head,
/// `...`, the last 9) while the id is never truncated.
#[test]
fn the_thread_name_carries_the_job_name_and_id_like_flink() {
    let id = crate::coordination::JobId::new(1);
    let hex = "00000000000000010000000000000000";
    assert_eq!(job_thread_name_suffix(id, None), format!(" (job: {hex})"));
    assert_eq!(
        job_thread_name_suffix(id, Some("  \t ")),
        format!(" (job: {hex})")
    );
    assert_eq!(
        job_thread_name_suffix(id, Some("  my-job \n")),
        format!(" (job: my-job / {hex})")
    );
    let exactly_32 = "a".repeat(32);
    assert_eq!(
        job_thread_name_suffix(id, Some(&exactly_32)),
        format!(" (job: {exactly_32} / {hex})")
    );
    let long = "0123456789abcdefghij-middle-part-of-it-tail12345";
    assert_eq!(
        job_thread_name_suffix(id, Some(long)),
        format!(" (job: 0123456789abcdefghij...tail12345 / {hex})")
    );
    assert_eq!(
        "0123456789abcdefghij...tail12345".encode_utf16().count(),
        32
    );
    // The length is counted in UTF-16 units, not bytes: 20 two-byte characters are 20
    // units and stay whole.
    let accents = "é".repeat(20);
    assert_eq!(
        job_thread_name_suffix(id, Some(&accents)),
        format!(" (job: {accents} / {hex})")
    );
    // 17 astral characters are 34 units: cut to 20 units (10 characters), the marker and
    // the last 9 units, whose first unit is half a pair (U+FFFD in a Rust string).
    let astral = "😀".repeat(17);
    assert_eq!(
        job_thread_name_suffix(id, Some(&astral)),
        format!(
            " (job: {}...\u{fffd}{} / {hex})",
            "😀".repeat(10),
            "😀".repeat(4)
        )
    );
    // Non-breaking spaces are not Java whitespace, so they are kept.
    assert_eq!(
        job_thread_name_suffix(id, Some("\u{a0}x\u{a0}")),
        format!(" (job: \u{a0}x\u{a0} / {hex})")
    );
}

#[test]
fn the_provider_names_its_threads_after_the_job_name_too() {
    let mut harness = harness();
    harness.operator_context =
        Arc::new(TestOperatorContext::new(NUM_SUBTASKS).with_job_name("orders"));
    harness
        .provider
        .create(harness.operator_context.clone())
        .unwrap();
    assert_eq!(
        harness.coordinator_factory.names.lock().unwrap().as_slice(),
        [format!(
            "SourceCoordinator-{OPERATOR_NAME} (job: orders / 00000000000000010000000000000000)"
        )]
    );
}

#[test]
fn provider_checkpoints_and_resets_without_restoring_readers() {
    let harness = harness();
    let mut coordinator = harness
        .provider
        .create_wrapper(harness.operator_context.clone());
    coordinator.start().unwrap();
    harness.drain_coordinator();

    coordinator
        .handle_event_from_operator(
            0,
            0,
            Box::new(ReaderRegistrationEvent::new(
                0,
                "location".to_owned(),
                Vec::new(),
            )),
        )
        .unwrap();
    harness.drain_coordinator();
    let checkpoint = CompletableFuture::new();
    coordinator
        .checkpoint_coordinator(0, checkpoint.clone())
        .unwrap();
    harness.drain_coordinator();
    let bytes = checkpoint
        .get_timeout(Duration::from_secs(5))
        .expect("the checkpoint completes");

    coordinator
        .handle_event_from_operator(
            1,
            0,
            Box::new(ReaderRegistrationEvent::new(
                1,
                "location".to_owned(),
                Vec::new(),
            )),
        )
        .unwrap();
    harness.drain_coordinator();
    assert_eq!(harness.provider.created_context_count(), 1);
    {
        let created = harness.provider.created_contexts();
        assert_eq!(created[0].registered_readers().len(), 2);
    }

    coordinator
        .reset_to_checkpoint(Some(0), Some(&bytes))
        .unwrap();
    harness.closing.run_all();
    coordinator.wait_for_all_async_calls_finish();

    assert_eq!(harness.provider.created_context_count(), 2);
    let created = harness.provider.created_contexts();
    assert_eq!(created.len(), 1, "the replaced generation was released");
    assert!(created[0].registered_readers().is_empty());
}

#[test]
fn provider_async_handler_exception_fails_the_job() {
    let harness = harness();
    let mut coordinator = harness
        .provider
        .create_wrapper(harness.operator_context.clone());
    coordinator.start().unwrap();
    harness.drain_coordinator();

    let context = harness.provider.created_contexts()[0].clone();
    context.call_async_boxed(
        Box::new(|| Ok(Box::new(()) as Box<dyn Any + Send>)),
        Box::new(|_| panic!("Artificial Exception")),
    );
    harness.drain_worker();
    harness.drain_coordinator();

    let failure = harness
        .operator_context
        .failure()
        .expect("the handler failure fails the job");
    assert!(failure.contains("Artificial Exception"), "{failure}");
}

#[test]
fn provider_close_closes_the_source_coordinator() {
    let harness = harness();
    let mut coordinator = harness
        .provider
        .create_wrapper(harness.operator_context.clone());
    coordinator.start().unwrap();
    harness.drain_coordinator();
    let context = harness.provider.created_contexts()[0].clone();
    coordinator.close().unwrap();
    harness.closing.run_all();

    assert!(harness.source_state.lock().unwrap().closed);
    assert!(context.is_closed());
}

#[derive(Default)]
struct WeakCoordinatorFactory {
    executors: Mutex<Vec<std::sync::Weak<ManualCoordinatorExecutor>>>,
}

#[derive(Default)]
struct WeakWorkerFactory {
    executors: Mutex<Vec<std::sync::Weak<ManualWorkerExecutor>>>,
}

impl ScheduledExecutorFactory for WeakWorkerFactory {
    fn create_scheduled_executor(&self, _thread_name: &str) -> Arc<dyn ScheduledExecutor> {
        let executor = Arc::new(ManualWorkerExecutor::default());
        self.executors
            .lock()
            .unwrap()
            .push(Arc::downgrade(&executor));
        executor
    }
}

impl CoordinatorExecutorFactory for WeakCoordinatorFactory {
    fn create_coordinator_executor(&self, thread_name: &str) -> Arc<dyn CoordinatorExecutor> {
        let executor = Arc::new(ManualCoordinatorExecutor::new(thread_name));
        self.executors
            .lock()
            .unwrap()
            .push(Arc::downgrade(&executor));
        executor
    }
}

#[test]
fn replacing_a_generation_releases_the_old_executor_handles() {
    let source = TestSource::new();
    let coordinator_factory = Arc::new(WeakCoordinatorFactory::default());
    let worker_factory = Arc::new(WeakWorkerFactory::default());
    let closing = Arc::new(TestExecutor::new());
    let timer = Arc::new(TestTimer::new());
    let operator_context = Arc::new(TestOperatorContext::new(NUM_SUBTASKS));
    let provider = SourceCoordinatorProvider::new(
        OPERATOR_NAME,
        OperatorId::new(0x1234_5678),
        Arc::new(source),
        CoordinatorServices {
            coordinator_executor_factory: coordinator_factory.clone(),
            worker_executor_factory: worker_factory.clone(),
            closing_executor: closing.clone(),
            timer,
            closing_timeout: Duration::from_secs(5),
        },
    );
    let mut coordinator = provider.create_wrapper(operator_context.clone());
    coordinator.start().unwrap();
    {
        // The factory stores only weak handles, so upgrade to drain the queued
        // start action, then release it; otherwise the executor's own task queue
        // keeps a reference cycle alive.
        let executors = coordinator_factory.executors.lock().unwrap();
        let executor = executors[0].upgrade().expect("the first executor is alive");
        drop(executors);
        executor.run_all();
        assert!(
            coordinator_factory.executors.lock().unwrap()[0]
                .upgrade()
                .is_some()
        );
    }

    coordinator.reset_to_checkpoint(Some(1), None).unwrap();
    closing.run_all();
    assert_eq!(
        provider.created_context_count(),
        2,
        "the replacement was not created"
    );
    coordinator.wait_for_all_async_calls_finish();

    // The factory keeps only weak handles: replacing the generation drops the
    // provider's strong handles once the old close completes.
    let executors = coordinator_factory.executors.lock().unwrap();
    assert_eq!(executors.len(), 2);
    assert!(
        executors[0].upgrade().is_none(),
        "the replaced generation's coordinator executor is still retained (count {})",
        executors[0].strong_count()
    );
    assert!(executors[1].upgrade().is_some());
    let workers = worker_factory.executors.lock().unwrap();
    assert_eq!(workers.len(), 2);
    assert!(
        workers[0].upgrade().is_none(),
        "the replaced generation's worker executor is still retained (count {})",
        workers[0].strong_count()
    );
    assert!(workers[1].upgrade().is_some());
}
