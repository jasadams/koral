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
// Modified for Koral from flink-core api/connector/source/{ReaderInfo,
// SplitsAssignment,SourceReaderContext,SplitEnumeratorContext}.java and the
// behaviour of TestingReaderContext/MockSplitEnumeratorContext at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use koral_connector_base::source::*;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct TestSplit(&'static str);

impl TestSplit {
    fn new(id: &'static str) -> Self {
        Self(id)
    }
}

impl SourceSplit for TestSplit {
    fn split_id(&self) -> &str {
        self.0
    }
}

#[derive(Debug, PartialEq, Eq)]
struct TestEvent {
    payload: i64,
}

/// Test split that intentionally does not implement `Clone`.
#[derive(Debug, PartialEq, Eq)]
struct NonCloneSplit(usize);

impl SourceSplit for NonCloneSplit {
    fn split_id(&self) -> &str {
        "non-clone"
    }
}

struct TestDatastreamWatermark(&'static str);

impl DatastreamWatermark for TestDatastreamWatermark {
    fn identifier(&self) -> &str {
        self.0
    }
}

/// Deterministic translator of Flink's `TestingReaderContext`.
#[derive(Default)]
struct RecordingReaderContext {
    split_requests: Cell<usize>,
    events: RefCell<Vec<Box<dyn SourceEvent>>>,
}

impl SourceReaderContext for RecordingReaderContext {
    fn local_host_name(&self) -> &str {
        "reader-host"
    }

    fn index_of_subtask(&self) -> usize {
        4
    }

    fn send_split_request(&self) {
        self.split_requests.set(self.split_requests.get() + 1);
    }

    fn send_source_event_to_coordinator(&self, event: Box<dyn SourceEvent>) {
        self.events.borrow_mut().push(event);
    }

    fn configuration(&self) -> koral_connector_api::config::Configuration {
        koral_connector_api::config::Configuration::new()
    }
}

/// Test translator of the recording half of `MockSplitEnumeratorContext`.
struct RecordingEnumeratorContext {
    parallelism: usize,
    readers: BTreeMap<usize, ReaderInfo<TestSplit>>,
    events: Mutex<Vec<(usize, Box<dyn SourceEvent>)>>,
    assignments: Mutex<Vec<SplitsAssignment<TestSplit>>>,
    no_more_splits: Mutex<Vec<usize>>,
    coordinator_thread: Mutex<Vec<Box<dyn FnOnce() + Send + 'static>>>,
    one_time: Mutex<VecDeque<(BoxedCallable, BoxedHandler)>>,
    periodic: Mutex<Vec<(BoxedPeriodicCallable, BoxedHandler, Duration, Duration)>>,
    backlog: Mutex<Option<bool>>,
}

impl RecordingEnumeratorContext {
    fn new(parallelism: usize, readers: BTreeMap<usize, ReaderInfo<TestSplit>>) -> Self {
        Self {
            parallelism,
            readers,
            events: Mutex::new(Vec::new()),
            assignments: Mutex::new(Vec::new()),
            no_more_splits: Mutex::new(Vec::new()),
            coordinator_thread: Mutex::new(Vec::new()),
            one_time: Mutex::new(VecDeque::new()),
            periodic: Mutex::new(Vec::new()),
            backlog: Mutex::new(None),
        }
    }

    fn run_next_call_async(&self) -> bool {
        let Some((callable, handler)) = self.one_time.lock().unwrap().pop_front() else {
            return false;
        };
        let result = callable();
        handler(result);
        true
    }

    fn run_periodic(&self, index: usize) {
        let mut periodic = self.periodic.lock().unwrap();
        let (callable, handler, _, _) = &mut periodic[index];
        let result = callable();
        handler(result);
    }

    fn periodic_registration(&self, index: usize) -> (Duration, Duration) {
        let periodic = self.periodic.lock().unwrap();
        let (_, _, initial_delay, period) = &periodic[index];
        (*initial_delay, *period)
    }

    fn run_coordinator_thread(&self) {
        let tasks: Vec<_> = self.coordinator_thread.lock().unwrap().drain(..).collect();
        for task in tasks {
            task();
        }
    }
}

impl SplitEnumeratorContext<TestSplit> for RecordingEnumeratorContext {
    fn send_event_to_source_reader(&self, subtask_id: usize, event: Box<dyn SourceEvent>) {
        self.events.lock().unwrap().push((subtask_id, event));
    }

    fn current_parallelism(&self) -> usize {
        self.parallelism
    }

    fn registered_readers(&self) -> BTreeMap<usize, ReaderInfo<TestSplit>> {
        self.readers.clone()
    }

    fn assign_splits(&self, assignment: SplitsAssignment<TestSplit>) {
        self.assignments.lock().unwrap().push(assignment);
    }

    fn signal_no_more_splits(&self, subtask: usize) {
        self.no_more_splits.lock().unwrap().push(subtask);
    }

    fn run_in_coordinator_thread(&self, runnable: Box<dyn FnOnce() + Send + 'static>) {
        self.coordinator_thread.lock().unwrap().push(runnable);
    }

    fn set_is_processing_backlog(&self, is_processing_backlog: bool) {
        *self.backlog.lock().unwrap() = Some(is_processing_backlog);
    }

    fn call_async_boxed(&self, callable: BoxedCallable, handler: BoxedHandler) {
        self.one_time.lock().unwrap().push_back((callable, handler));
    }

    fn call_async_periodic_boxed(
        &self,
        callable: BoxedPeriodicCallable,
        handler: BoxedHandler,
        initial_delay: Duration,
        period: Duration,
    ) {
        self.periodic
            .lock()
            .unwrap()
            .push((callable, handler, initial_delay, period));
    }
}

/// Enumerator context that keeps every Java default method unsupported.
struct DefaultsEnumeratorContext;

impl SplitEnumeratorContext<TestSplit> for DefaultsEnumeratorContext {
    fn send_event_to_source_reader(&self, _subtask_id: usize, _event: Box<dyn SourceEvent>) {
        unreachable!("routing is not exercised by the default-method tests")
    }

    fn current_parallelism(&self) -> usize {
        1
    }

    fn registered_readers(&self) -> BTreeMap<usize, ReaderInfo<TestSplit>> {
        BTreeMap::new()
    }

    fn assign_splits(&self, _assignment: SplitsAssignment<TestSplit>) {
        unreachable!("assignment is not exercised by the default-method tests")
    }

    fn signal_no_more_splits(&self, _subtask: usize) {
        unreachable!("signalling is not exercised by the default-method tests")
    }

    fn run_in_coordinator_thread(&self, _runnable: Box<dyn FnOnce() + Send + 'static>) {
        unreachable!("thread routing is not exercised by the default-method tests")
    }

    fn call_async_boxed(&self, _callable: BoxedCallable, _handler: BoxedHandler) {
        unreachable!("async registration is not exercised by the default-method tests")
    }

    fn call_async_periodic_boxed(
        &self,
        _callable: BoxedPeriodicCallable,
        _handler: BoxedHandler,
        _initial_delay: Duration,
        _period: Duration,
    ) {
        unreachable!("periodic registration is not exercised by the default-method tests")
    }
}

#[test]
fn reader_info_preserves_fields_equality_and_empty_splits() {
    let empty = ReaderInfo::<TestSplit>::new(3, "host-a".to_owned());
    assert_eq!(empty.subtask_id(), 3);
    assert_eq!(empty.location(), "host-a");
    assert!(empty.reported_splits_on_registration().is_empty());
    assert_eq!(empty, ReaderInfo::new(3, "host-a".to_owned()));
    assert_ne!(empty, ReaderInfo::new(4, "host-a".to_owned()));
    assert_ne!(empty, ReaderInfo::new(3, "host-b".to_owned()));

    let reported = ReaderInfo::create_reader_info(
        3,
        "host-a".to_owned(),
        vec![TestSplit::new("s1"), TestSplit::new("s2")],
    );
    assert_eq!(
        reported.reported_splits_on_registration(),
        &[TestSplit::new("s1"), TestSplit::new("s2")]
    );
    assert_ne!(reported, empty);
    assert_eq!(reported.clone(), reported);
}

// Java's ReaderInfo shares its List reference, so cloning ReaderInfo does not
// clone split values.
#[test]
fn reader_info_clone_does_not_require_split_clone() {
    let info = ReaderInfo::create_reader_info(
        1,
        "host".to_owned(),
        vec![NonCloneSplit(7), NonCloneSplit(8)],
    );
    let cloned = info.clone();
    assert_eq!(
        cloned.reported_splits_on_registration(),
        &[NonCloneSplit(7), NonCloneSplit(8)][..]
    );
    assert_eq!(cloned, info);
}

#[test]
fn reader_info_hash_matches_value_equality() {
    let first = ReaderInfo::create_reader_info(1, "host".to_owned(), vec![TestSplit::new("a")]);
    let same = ReaderInfo::create_reader_info(1, "host".to_owned(), vec![TestSplit::new("a")]);
    let mut set = HashSet::new();
    set.insert(first);
    set.insert(same);
    assert_eq!(set.len(), 1);
}

#[test]
fn splits_assignment_constructors_and_display() {
    let mut expected = BTreeMap::new();
    expected.insert(0, vec![TestSplit::new("a")]);
    expected.insert(2, vec![TestSplit::new("b"), TestSplit::new("c")]);
    let assignment = SplitsAssignment::new(expected.clone());
    assert_eq!(assignment.assignment(), &expected);
    assert_eq!(
        assignment.to_string(),
        format!("{:?}", assignment.assignment()),
        "Display follows Java's assignment.toString() by printing the map"
    );

    let single = SplitsAssignment::single(TestSplit::new("only"), 5);
    assert_eq!(
        single.assignment(),
        &BTreeMap::from([(5, vec![TestSplit::new("only")])])
    );
    assert_eq!(single.to_string(), "{5: [TestSplit(\"only\")]}");
}

#[test]
fn reader_context_routes_split_requests_and_source_events() {
    let context = RecordingReaderContext::default();
    context.send_split_request();
    context.send_split_request();
    context.send_source_event_to_coordinator(Box::new(TestEvent { payload: 42 }));

    assert_eq!(context.local_host_name(), "reader-host");
    assert_eq!(context.index_of_subtask(), 4);
    assert_eq!(context.split_requests.get(), 2);
    let events = context.events.borrow();
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0]
            .as_ref()
            .as_any()
            .downcast_ref::<TestEvent>()
            .expect("the event keeps its concrete type")
            .payload,
        42
    );
}

#[test]
#[should_panic(expected = "unsupported operation")]
fn reader_context_current_parallelism_default_is_unsupported() {
    let context = RecordingReaderContext::default();
    let _ = context.current_parallelism();
}

#[test]
#[should_panic(expected = "unsupported operation")]
fn reader_context_emit_watermark_default_is_unsupported() {
    let context = RecordingReaderContext::default();
    let watermark = TestDatastreamWatermark("event-time");
    assert_eq!(watermark.identifier(), "event-time");
    context.emit_watermark(&watermark);
}

#[test]
fn enumerator_context_routes_events_no_more_splits_and_registrations() {
    let reader =
        ReaderInfo::create_reader_info(1, "host-a".to_owned(), vec![TestSplit::new("reported")]);
    let readers = BTreeMap::from([
        (1, reader.clone()),
        (2, ReaderInfo::new(2, "host-b".to_owned())),
    ]);
    let context = RecordingEnumeratorContext::new(2, readers.clone());

    assert_eq!(context.current_parallelism(), 2);
    assert_eq!(context.registered_readers(), readers);

    context.send_event_to_source_reader(1, Box::new(TestEvent { payload: 5 }));
    let events = context.events.lock().unwrap();
    let (subtask, event) = &events[0];
    assert_eq!(*subtask, 1);
    assert_eq!(
        event
            .as_ref()
            .as_any()
            .downcast_ref::<TestEvent>()
            .expect("the event keeps its concrete type")
            .payload,
        5
    );

    context.signal_no_more_splits(2);
    assert_eq!(*context.no_more_splits.lock().unwrap(), [2]);
}

#[test]
fn enumerator_assign_split_delegates_to_assign_splits() {
    let context = RecordingEnumeratorContext::new(1, BTreeMap::new());
    context.assign_split(TestSplit::new("s"), 3);
    assert_eq!(
        context.assignments.lock().unwrap().as_slice(),
        &[SplitsAssignment::single(TestSplit::new("s"), 3)]
    );
}

#[test]
fn enumerator_coordinator_thread_and_backlog_routing() {
    let context = RecordingEnumeratorContext::new(1, BTreeMap::new());
    let runs = Arc::new(AtomicUsize::new(0));
    let run_runs = Arc::clone(&runs);
    context.run_in_coordinator_thread(Box::new(move || {
        run_runs.fetch_add(1, Ordering::SeqCst);
    }));
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    context.run_coordinator_thread();
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    context.set_is_processing_backlog(true);
    assert_eq!(*context.backlog.lock().unwrap(), Some(true));
}

#[test]
#[should_panic(expected = "unsupported operation")]
fn enumerator_attempt_event_default_is_unsupported() {
    DefaultsEnumeratorContext.send_event_to_source_reader_attempt(
        0,
        0,
        Box::new(TestEvent { payload: 1 }),
    );
}

#[test]
#[should_panic(expected = "unsupported operation")]
fn enumerator_registered_reader_attempts_default_is_unsupported() {
    let _ = DefaultsEnumeratorContext.registered_readers_of_attempts();
}

#[test]
#[should_panic(expected = "unsupported operation")]
fn enumerator_processing_backlog_default_is_unsupported() {
    DefaultsEnumeratorContext.set_is_processing_backlog(false);
}

#[test]
fn typed_call_async_delivers_success_and_error() {
    let context = RecordingEnumeratorContext::new(1, BTreeMap::new());
    let successes = Arc::new(Mutex::new(Vec::new()));
    let success_sink = Arc::clone(&successes);
    context.call_async(
        || Ok::<_, io::Error>(7),
        move |result| match result {
            Ok(value) => success_sink.lock().unwrap().push(value),
            Err(error) => panic!("unexpected callAsync error: {error}"),
        },
    );
    assert_eq!(context.one_time.lock().unwrap().len(), 1);
    assert!(context.run_next_call_async());
    assert!(!context.run_next_call_async());
    assert_eq!(*successes.lock().unwrap(), [7]);

    let errors = Arc::new(Mutex::new(Vec::new()));
    let error_sink = Arc::clone(&errors);
    context.call_async(
        || Err::<i32, _>(io::Error::other("expected callable failure")),
        move |result| match result {
            Ok(value) => panic!("unexpected callAsync success: {value}"),
            Err(error) => error_sink.lock().unwrap().push(error.to_string()),
        },
    );
    assert!(context.run_next_call_async());
    assert_eq!(*errors.lock().unwrap(), ["expected callable failure"]);
}

#[test]
fn typed_call_async_periodic_delivers_each_result_in_order() {
    let context = RecordingEnumeratorContext::new(1, BTreeMap::new());
    let values = Arc::new(Mutex::new(Vec::new()));
    let tick = Arc::new(AtomicUsize::new(0));
    let callable_tick = Arc::clone(&tick);
    let result_sink = Arc::clone(&values);
    context.call_async_periodic(
        move || Ok::<_, io::Error>(callable_tick.fetch_add(1, Ordering::SeqCst) as i32),
        move |result| result_sink.lock().unwrap().push(result.unwrap()),
        Duration::from_millis(5),
        Duration::from_millis(10),
    );

    assert_eq!(
        context.periodic_registration(0),
        (Duration::from_millis(5), Duration::from_millis(10))
    );
    assert!(values.lock().unwrap().is_empty());
    context.run_periodic(0);
    context.run_periodic(0);
    assert_eq!(*values.lock().unwrap(), [0, 1]);
    assert_eq!(tick.load(Ordering::SeqCst), 2);
}

#[test]
fn source_events_are_send_across_the_boundary() {
    fn assert_send<T: Send>() {}
    assert_send::<Box<dyn SourceEvent>>();

    let event: Box<dyn SourceEvent> = Box::new(TestEvent { payload: 1 });
    fn requires_send<T: Send>(value: T) -> T {
        value
    }
    let _ = requires_send(event);
}
