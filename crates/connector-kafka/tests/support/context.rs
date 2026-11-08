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
// Modified for Koral from flink-connector-test-utils MockSplitEnumeratorContext.java and
// TestingReaderContext.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Recording enumerator and reader contexts whose scheduled calls the test runs by hand.
#![allow(dead_code)]

use koral_connector_api::config::Configuration;
use koral_connector_api::source::{
    BoxedCallable, BoxedHandler, BoxedPeriodicCallable, ReaderInfo, SourceEvent,
    SourceReaderContext, SourceSplit, SplitEnumeratorContext, SplitsAssignment,
};
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The periodic call a source registered, with its schedule.
pub struct PeriodicCall {
    callable: BoxedPeriodicCallable,
    handler: BoxedHandler,
    pub initial_delay: Duration,
    pub period: Duration,
}

/// `MockSplitEnumeratorContext`.
pub struct MockSplitEnumeratorContext<S: SourceSplit + Clone> {
    parallelism: usize,
    readers: Mutex<BTreeMap<usize, ReaderInfo<S>>>,
    assignments: Mutex<Vec<BTreeMap<usize, Vec<S>>>>,
    no_more_splits: Mutex<Vec<usize>>,
    one_time: Mutex<VecDeque<(BoxedCallable, BoxedHandler)>>,
    periodic: Mutex<Vec<PeriodicCall>>,
}

impl<S: SourceSplit + Clone> MockSplitEnumeratorContext<S> {
    pub fn new(parallelism: usize) -> Self {
        Self {
            parallelism,
            readers: Mutex::new(BTreeMap::new()),
            assignments: Mutex::new(Vec::new()),
            no_more_splits: Mutex::new(Vec::new()),
            one_time: Mutex::new(VecDeque::new()),
            periodic: Mutex::new(Vec::new()),
        }
    }

    pub fn register_reader(&self, subtask: usize, location: &str) {
        lock(&self.readers).insert(subtask, ReaderInfo::new(subtask, location.to_owned()));
    }

    pub fn unregister_reader(&self, subtask: usize) {
        lock(&self.readers).remove(&subtask);
    }

    /// `getSplitsAssignmentSequence`: one entry per `assignSplits` call.
    pub fn get_splits_assignment_sequence(&self) -> Vec<BTreeMap<usize, Vec<S>>> {
        lock(&self.assignments).clone()
    }

    /// The subtasks `signalNoMoreSplits` was called for, in call order.
    pub fn get_no_more_splits_signals(&self) -> Vec<usize> {
        lock(&self.no_more_splits).clone()
    }

    pub fn number_of_one_time_callables(&self) -> usize {
        lock(&self.one_time).len()
    }

    pub fn number_of_periodic_callables(&self) -> usize {
        lock(&self.periodic).len()
    }

    pub fn periodic_schedule(&self, index: usize) -> (Duration, Duration) {
        let periodic = lock(&self.periodic);
        (periodic[index].initial_delay, periodic[index].period)
    }

    /// `runNextOneTimeCallable`: runs the callable and then its handler.
    pub fn run_next_one_time_callable(&self) {
        let (callable, handler) = lock(&self.one_time)
            .pop_front()
            .expect("a one-time callable is scheduled");
        handler(callable());
    }

    /// `runPeriodicCallable(index)`.
    pub fn run_periodic_callable(&self, index: usize) {
        let mut call = {
            let mut periodic = lock(&self.periodic);
            std::mem::replace(
                &mut periodic[index],
                PeriodicCall {
                    callable: Box::new(|| Err(std::io::Error::other("the call is running"))),
                    handler: Box::new(|_| {}),
                    initial_delay: Duration::ZERO,
                    period: Duration::ZERO,
                },
            )
        };
        let result = (call.callable)();
        (call.handler)(result);
        lock(&self.periodic)[index] = call;
    }
}

impl<S: SourceSplit + Clone> SplitEnumeratorContext<S> for MockSplitEnumeratorContext<S> {
    fn send_event_to_source_reader(&self, _subtask_id: usize, _event: Box<dyn SourceEvent>) {}

    fn current_parallelism(&self) -> usize {
        self.parallelism
    }

    fn registered_readers(&self) -> BTreeMap<usize, ReaderInfo<S>> {
        lock(&self.readers).clone()
    }

    fn assign_splits(&self, assignment: SplitsAssignment<S>) {
        lock(&self.assignments).push(assignment.into_assignment());
    }

    fn signal_no_more_splits(&self, subtask: usize) {
        lock(&self.no_more_splits).push(subtask);
    }

    fn run_in_coordinator_thread(&self, runnable: Box<dyn FnOnce() + Send + 'static>) {
        runnable();
    }

    fn call_async_boxed(&self, callable: BoxedCallable, handler: BoxedHandler) {
        lock(&self.one_time).push_back((callable, handler));
    }

    fn call_async_periodic_boxed(
        &self,
        callable: BoxedPeriodicCallable,
        handler: BoxedHandler,
        initial_delay: Duration,
        period: Duration,
    ) {
        lock(&self.periodic).push(PeriodicCall {
            callable,
            handler,
            initial_delay,
            period,
        });
    }
}

/// `TestingReaderContext`: counts the split requests.
pub struct TestingReaderContext {
    index_of_subtask: usize,
    split_requests: AtomicUsize,
    configuration: Configuration,
}

impl TestingReaderContext {
    pub fn new(index_of_subtask: usize, configuration: Configuration) -> Self {
        Self {
            index_of_subtask,
            split_requests: AtomicUsize::new(0),
            configuration,
        }
    }

    pub fn get_num_split_requests(&self) -> usize {
        self.split_requests.load(Ordering::SeqCst)
    }
}

impl SourceReaderContext for TestingReaderContext {
    fn local_host_name(&self) -> &str {
        "localhost"
    }

    fn index_of_subtask(&self) -> usize {
        self.index_of_subtask
    }

    fn send_split_request(&self) {
        self.split_requests.fetch_add(1, Ordering::SeqCst);
    }

    fn send_source_event_to_coordinator(&self, _event: Box<dyn SourceEvent>) {}

    fn configuration(&self) -> Configuration {
        self.configuration.clone()
    }
}
