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
// Modified for Koral from flink-core api/connector/source/{SourceReaderContext,
// SplitEnumeratorContext,ReaderInfo,SplitsAssignment}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The core source-coordination API: reader and split-enumerator contexts plus
//! their assignment and registration value types.
//!
//! Upstream mapping:
//!
//! | Flink | Rust |
//! |---|---|
//! | `SourceReaderContext` | [`SourceReaderContext`] |
//! | `SplitEnumeratorContext<SplitT>` | [`SplitEnumeratorContext<S>`] |
//! | `ReaderInfo` | [`ReaderInfo<S>`] |
//! | `SplitsAssignment<SplitT>` | [`SplitsAssignment<S>`] |
//!
//! JVM-only members are deliberately absent: `metricGroup`,
//! `getConfiguration`, `getUserCodeClassLoader` and `getJobInfo` belong to the
//! JVM runtime, configuration and class-loading boundaries already excluded from
//! this port. Their absence is an accepted integration exclusion, not a silent
//! no-op. Koral metric and configuration handles remain integration concerns.
//!
//! Java's generic `<T> callAsync(...)` methods cannot be object-safe in Rust:
//! generic methods are not dynamically dispatchable. The enumerator context keeps
//! the object-safe erased registrations ([`SplitEnumeratorContext::call_async_boxed`]
//! and [`SplitEnumeratorContext::call_async_periodic_boxed`]); the blanket
//! [`SplitEnumeratorContextExt`] restores the typed callable/handler API for every
//! implementation. This is the minimal mapping that preserves Java's signatures
//! without a second registration protocol.

use super::SourceEvent;
use super::SourceSplit;
use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Flink's datastream-v2 `org.apache.flink.api.common.watermark.Watermark`.
///
/// This is distinct from the event-time [`Watermark`](super::output::Watermark)
/// emitted through `ReaderOutput` and `WatermarkOutput`. Java's interface extends
/// `Serializable`; that cross-process requirement is not modeled here because
/// `emitWatermark` is unsupported by default in this port and no datastream-v2
/// runtime exists yet.
pub trait DatastreamWatermark {
    /// Returns the unique identifier for this watermark.
    fn identifier(&self) -> &str;
}

/// Flink's `ReaderInfo`: the registration information of one source reader.
///
/// `reported_splits_on_registration` is shared through [`Arc`] to mirror Java's
/// shared `ReaderInfo` references and to avoid requiring `S: Clone`. The splits
/// are reported only when the source implements
/// `SupportsSplitReassignmentOnRecovery`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ReaderInfo<S: SourceSplit> {
    subtask_id: usize,
    location: String,
    reported_splits_on_registration: Arc<[S]>,
}

impl<S: SourceSplit> ReaderInfo<S> {
    /// Creates registration information without reported splits, as Java's
    /// two-argument constructor does.
    pub fn new(subtask_id: usize, location: String) -> Self {
        let splits: Vec<S> = Vec::new();
        Self {
            subtask_id,
            location,
            reported_splits_on_registration: Arc::from(splits),
        }
    }

    /// Creates registration information with the splits a reader reported when
    /// it registered, corresponding to `ReaderInfo.createReaderInfo`.
    pub fn create_reader_info(subtask_id: usize, location: String, splits: Vec<S>) -> Self {
        Self {
            subtask_id,
            location,
            reported_splits_on_registration: Arc::from(splits),
        }
    }

    /// The subtask that runs the source reader.
    pub fn subtask_id(&self) -> usize {
        self.subtask_id
    }

    /// The location of the subtask that runs this reader.
    pub fn location(&self) -> &str {
        &self.location
    }

    /// The splits the reader reported on registration; empty when absent.
    pub fn reported_splits_on_registration(&self) -> &[S] {
        &self.reported_splits_on_registration
    }
}

impl<S: SourceSplit> Clone for ReaderInfo<S> {
    fn clone(&self) -> Self {
        Self {
            subtask_id: self.subtask_id,
            location: self.location.clone(),
            reported_splits_on_registration: Arc::clone(&self.reported_splits_on_registration),
        }
    }
}

/// Flink's `SplitsAssignment`: an incremental assignment of splits to subtasks.
///
/// Java stores a `HashMap<Integer, List<SplitT>>`. Rust uses [`BTreeMap`] for a
/// deterministic representation and exact test comparisons. Upstream leaves the
/// assignment-map iteration order semantically undefined; callers must not attach
/// meaning to either order. The assignment is always incremental: entries are
/// added to an existing assignment rather than replacing it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitsAssignment<S: SourceSplit> {
    assignment: BTreeMap<usize, Vec<S>>,
}

impl<S: SourceSplit> SplitsAssignment<S> {
    /// Creates an assignment from subtask IDs to their new splits.
    pub fn new(assignment: BTreeMap<usize, Vec<S>>) -> Self {
        Self { assignment }
    }

    /// Creates an assignment containing one split for one subtask.
    ///
    /// Argument order follows Java's `SplitsAssignment(SplitT split, int subtask)`
    /// constructor.
    pub fn single(split: S, subtask: usize) -> Self {
        Self {
            assignment: BTreeMap::from([(subtask, vec![split])]),
        }
    }

    /// The subtask-to-splits assignment.
    pub fn assignment(&self) -> &BTreeMap<usize, Vec<S>> {
        &self.assignment
    }
}

impl<S: SourceSplit + fmt::Debug> fmt::Display for SplitsAssignment<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}", self.assignment)
    }
}

/// The context a runtime exposes to a [`super::SourceReaderBase`].
///
/// Java's default methods throw `UnsupportedOperationException`; the Rust
/// defaults panic with the same unsupported-operation reason. A runtime that
/// supports the operation must override it.
///
/// Deliberately absent JVM/engine members: `metricGroup`, `getConfiguration`,
/// `getUserCodeClassLoader` and `getJobInfo`. These are accepted integration
/// exclusions rather than silently fabricated values.
pub trait SourceReaderContext {
    /// The hostname of the machine running this reader, used for locality-aware
    /// split requests.
    fn local_host_name(&self) -> &str;

    /// The index of this subtask.
    fn index_of_subtask(&self) -> usize;

    /// Requests another split from the source's split enumerator.
    fn send_split_request(&self);

    /// Sends a source event to the source coordinator.
    fn send_source_event_to_coordinator(&self, event: Box<dyn SourceEvent>);

    /// The current parallelism of the source.
    ///
    /// Java's default throws `UnsupportedOperationException`.
    fn current_parallelism(&self) -> usize {
        unsupported_operation("SourceReaderContext::current_parallelism")
    }

    /// Sends a datastream-v2 watermark to the source output.
    ///
    /// This takes [`DatastreamWatermark`], not the event-time
    /// [`Watermark`](super::output::Watermark) used by `ReaderOutput`. Java's
    /// default throws `UnsupportedOperationException`.
    fn emit_watermark(&self, watermark: &dyn DatastreamWatermark) {
        let _ = watermark;
        unsupported_operation("SourceReaderContext::emit_watermark")
    }
}

/// The context a runtime exposes to a split enumerator.
///
/// The trait is object-safe so a coordinator can retain `Box<dyn
/// SplitEnumeratorContext<S>>`. Java's generic `callAsync` methods are represented
/// by the erased `*_boxed` registrations; use [`SplitEnumeratorContextExt`] for the
/// typed callable/handler form.
///
/// Java's `metricGroup` and `getJobInfo` are deliberately absent for the same
/// accepted JVM/engine integration reasons as [`SourceReaderContext`]; they are
/// not silently fabricated here.
pub trait SplitEnumeratorContext<S: SourceSplit> {
    /// Sends a source event to the reader for `subtask_id`.
    fn send_event_to_source_reader(&self, subtask_id: usize, event: Box<dyn SourceEvent>);

    /// Sends a source event to a specific execution attempt of a reader.
    ///
    /// Java's default throws `UnsupportedOperationException`; an implementation
    /// supporting concurrent attempts (for example speculative execution) must
    /// override it.
    fn send_event_to_source_reader_attempt(
        &self,
        subtask_id: usize,
        attempt_number: usize,
        event: Box<dyn SourceEvent>,
    ) {
        let _ = (subtask_id, attempt_number, event);
        unsupported_operation("SplitEnumeratorContext::send_event_to_source_reader_attempt")
    }

    /// The current source parallelism.
    ///
    /// Auto-scaling may change the value, so callers must not cache it.
    fn current_parallelism(&self) -> usize;

    /// The currently registered readers, from subtask ID to reader information.
    ///
    /// If a subtask has multiple concurrent attempts, the map contains its earliest
    /// attempt for compatibility, matching upstream. Prefer
    /// [`Self::registered_readers_of_attempts`] when attempts are supported.
    fn registered_readers(&self) -> BTreeMap<usize, ReaderInfo<S>>;

    /// The currently registered readers of all attempts, from subtask ID to
    /// attempt number to reader information.
    ///
    /// Java's default throws `UnsupportedOperationException`.
    fn registered_readers_of_attempts(&self) -> BTreeMap<usize, BTreeMap<usize, ReaderInfo<S>>> {
        unsupported_operation("SplitEnumeratorContext::registered_readers_of_attempts")
    }

    /// Adds new split assignments.
    fn assign_splits(&self, assignment: SplitsAssignment<S>);

    /// Assigns one split to one subtask.
    ///
    /// Assigning several splits through [`Self::assign_splits`] is more efficient.
    fn assign_split(&self, split: S, subtask: usize) {
        self.assign_splits(SplitsAssignment::single(split, subtask));
    }

    /// Signals a subtask that it will receive no further splits.
    fn signal_no_more_splits(&self, subtask: usize);

    /// Runs `runnable` in the source-coordinator thread.
    ///
    /// Use this to serialize externally triggered enumerator work with the
    /// coordinator thread. The runnable must not block.
    fn run_in_coordinator_thread(&self, runnable: Box<dyn FnOnce() + Send + 'static>);

    /// Reports whether the source is processing backlog.
    ///
    /// Java's default throws `UnsupportedOperationException`.
    fn set_is_processing_backlog(&self, is_processing_backlog: bool) {
        let _ = is_processing_backlog;
        unsupported_operation("SplitEnumeratorContext::set_is_processing_backlog")
    }

    /// Object-safe registration of Java's `<T> callAsync(Callable<T>, BiConsumer<T, Throwable>)`.
    ///
    /// The callable runs outside the coordinator thread; the handler runs in the
    /// coordinator thread and receives one result for this invocation. The handler
    /// may be invoked on any thread by an implementation that queues it, so the
    /// registration itself requires only `Send`; implementations enforce the
    /// coordinator-thread handoff.
    fn call_async_boxed(&self, callable: BoxedCallable, handler: BoxedHandler);

    /// Object-safe registration of Java's periodic
    /// `callAsync(Callable<T>, BiConsumer<T, Throwable>, long, long)`.
    ///
    /// The callable is invoked repeatedly after `initial_delay` every `period`;
    /// each invocation submits one handler invocation. `period` must be positive,
    /// following `ExecutorNotifier`/`ScheduledExecutorService`.
    fn call_async_periodic_boxed(
        &self,
        callable: BoxedPeriodicCallable,
        handler: BoxedHandler,
        initial_delay: Duration,
        period: Duration,
    );
}

/// Erased one-time callable used by [`SplitEnumeratorContext::call_async_boxed`].
pub type BoxedCallable = Box<dyn FnOnce() -> io::Result<Box<dyn Any + Send>> + Send>;

/// Erased one-time or periodic handler used by the boxed registrations.
pub type BoxedHandler = Box<dyn Fn(io::Result<Box<dyn Any + Send>>) + Send + Sync + 'static>;

/// Erased periodic callable used by
/// [`SplitEnumeratorContext::call_async_periodic_boxed`].
pub type BoxedPeriodicCallable =
    Box<dyn FnMut() -> io::Result<Box<dyn Any + Send>> + Send + 'static>;

/// Typed `callAsync` methods for every [`SplitEnumeratorContext`].
///
/// This blanket extension is the Rust mapping of Java's generic methods. Values
/// are erased to `Box<dyn Any + Send>` at the object-safe registration boundary and
/// downcast in the handler. A mismatch is a contract violation by the registration
/// implementation and panics rather than dropping a result; correct implementations
/// can only observe the exact type registered by this extension.
pub trait SplitEnumeratorContextExt<S: SourceSplit>: SplitEnumeratorContext<S> {
    /// Invokes `callable` once and hands its typed result to `handler`.
    ///
    /// The callable may run concurrently with other callables; it must not modify
    /// shared enumerator state. The handler runs in the coordinator thread. A
    /// handler panic fails the job upstream, as Java documents.
    fn call_async<T, F, H>(&self, callable: F, handler: H)
    where
        T: Send + 'static,
        F: FnOnce() -> io::Result<T> + Send + 'static,
        H: FnOnce(io::Result<T>) + Send + 'static,
    {
        let handler = Mutex::new(Some(handler));
        self.call_async_boxed(
            Box::new(move || callable().map(|value| Box::new(value) as Box<dyn Any + Send>)),
            Box::new(move |result| {
                let handler = handler
                    .lock()
                    .expect("the one-time callAsync handler lock is never poisoned here")
                    .take()
                    .expect("the one-time callAsync handler is invoked exactly once");
                handler(result.map(|value| {
                    *value.downcast::<T>().unwrap_or_else(|_| {
                        panic!("callAsync result type does not match the registered type")
                    })
                }));
            }),
        );
    }

    /// Invokes `callable` periodically and hands each typed result to `handler`.
    ///
    /// The callable may run concurrently with other callables; it must not modify
    /// shared enumerator state. `period` must be positive.
    fn call_async_periodic<T, F, H>(
        &self,
        callable: F,
        handler: H,
        initial_delay: Duration,
        period: Duration,
    ) where
        T: Send + 'static,
        F: FnMut() -> io::Result<T> + Send + 'static,
        H: Fn(io::Result<T>) + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        let mut callable = callable;
        self.call_async_periodic_boxed(
            Box::new(move || callable().map(|value| Box::new(value) as Box<dyn Any + Send>)),
            Box::new(move |result| {
                handler(result.map(|value| {
                    *value.downcast::<T>().unwrap_or_else(|_| {
                        panic!("periodic callAsync result type does not match the registered type")
                    })
                }));
            }),
            initial_delay,
            period,
        );
    }
}

impl<S: SourceSplit, C: SplitEnumeratorContext<S> + ?Sized> SplitEnumeratorContextExt<S> for C {}

fn unsupported_operation(operation: &str) -> ! {
    panic!(
        "{operation} is an unsupported operation; Flink's default method throws \
         UnsupportedOperationException"
    )
}
