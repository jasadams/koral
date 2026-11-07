// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-connector-base reader/{SourceReaderBase,
// SingleThreadMultiplexSourceReaderBase,RecordEmitter,RecordEvaluator}.java at
// the module pin.

//! The reader layer that consumes the fetch queue and emits records by split.
//!
//! This is a direct Rust port of Flink's `SourceReaderBase`. Java subclassing
//! maps to [`SourceReaderHooks`] (the three abstract split-state methods) and
//! [`RecordEmitter`]; the abstract `SplitFetcherManager` assignment policy maps
//! to [`SourceReaderManager`]. No Koral engine/runtime contract is introduced.

use super::rate_limit::{RateLimiter, RateLimiterStrategy};
use super::{
    FetcherErrors, InputStatus, ReaderOutput, Records, RecordsWithSplitIds,
    SingleThreadFetcherManager, SourceError, SourceEvent, SourceOutput, SourceReader,
    SourceReaderContext, SourceSplit, SplitFetcherManager, SplitReader, Watermark, WatermarkOutput,
};
use crate::handover::{Availability, Handover};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Waker};
use std::time::Duration;
use tokio::runtime::Handle;

/// The shared mutable split state, corresponding to Java's mutable state object.
///
/// A single-threaded `Rc<RefCell<_>>` keeps the emitter and the split output
/// able to observe the same state, as in the Java implementation. Implementors
/// must not retain a `RefCell` borrow across an output call: the EOF evaluator
/// reads this state from inside `SourceOutput::collect`.
pub type SplitStateHandle<SplitStateT> = Rc<RefCell<SplitStateT>>;

/// Determines whether an emitted record triggers a control-flow operation.
pub trait RecordEvaluator<T> {
    /// The given record is not emitted when this returns true.
    fn is_end_of_stream(&self, record: &T) -> bool;
}

/// Emits a fetched intermediate record to the downstream output and updates
/// the mutable per-split state.
pub trait RecordEmitter<E, T, SplitStateT> {
    fn emit_record(
        &mut self,
        element: E,
        output: &mut dyn SourceOutput<T>,
        split_state: SplitStateHandle<SplitStateT>,
    ) -> io::Result<()>;
}

/// The abstract split-state hooks of `SourceReaderBase`.
///
/// Java overrides these methods in a reader subclass. Rust uses a collaborator
/// because there is no implementation inheritance.
pub trait SourceReaderHooks<SplitT, SplitStateT> {
    /// Handles finished splits to clean state if needed.
    fn on_split_finished(
        &mut self,
        finished_split_ids: HashMap<String, SplitStateHandle<SplitStateT>>,
    );

    /// Initializes the state of a newly added split.
    fn initialized_state(&mut self, split: &SplitT) -> SplitStateT;

    /// Converts a mutable split state back into an immutable split.
    fn to_split_type(&mut self, split_id: &str, split_state: &mut SplitStateT) -> SplitT;

    /// Handles a custom source event. The default accepts and ignores it, just
    /// like `SourceReader.handleSourceEvents`'s empty default.
    fn handle_source_event(&mut self, _source_event: &dyn SourceEvent) -> io::Result<()> {
        Ok(())
    }

    /// Java's concrete `SourceReaderBase.start`, overridable by a reader.
    fn start(&mut self) {}

    /// Java's concrete `SourceReaderBase.close`, overridable by a reader.
    ///
    /// The reader still delegates the actual manager close afterwards; this hook
    /// is the connector-specific part (for example committing on close).
    fn close(&mut self) {}
}

/// The manager operations used by the reader.
///
/// Flink's abstract `SplitFetcherManager` leaves `addSplits`/`removeSplits` to
/// its assignment policy; the concrete Rust manager keeps that same separation.
pub trait SourceReaderManager<E, S: SourceSplit> {
    fn queue(&self) -> &Handover<Records<E>>;

    fn check_errors(&self) -> Result<(), FetcherErrors>;

    fn add_splits(&mut self, splits: Vec<S>);

    fn remove_splits(&mut self, splits: Vec<S>);

    fn pause_or_resume_splits(&self, splits_to_pause: &[String], splits_to_resume: &[String]);

    fn maybe_shutdown_finished_fetchers(&mut self) -> bool;

    fn close(&mut self, timeout: Duration) -> impl Future<Output = ()> + '_;
}

impl<E: 'static, S: SourceSplit> SourceReaderManager<E, S> for SingleThreadFetcherManager<E, S> {
    fn queue(&self) -> &Handover<Records<E>> {
        SplitFetcherManager::queue(self)
    }

    fn check_errors(&self) -> Result<(), FetcherErrors> {
        SplitFetcherManager::check_errors(self)
    }

    fn add_splits(&mut self, splits: Vec<S>) {
        SingleThreadFetcherManager::add_splits(self, splits);
    }

    fn remove_splits(&mut self, splits: Vec<S>) {
        SingleThreadFetcherManager::remove_splits(self, splits);
    }

    fn pause_or_resume_splits(&self, splits_to_pause: &[String], splits_to_resume: &[String]) {
        SplitFetcherManager::pause_or_resume_splits(self, splits_to_pause, splits_to_resume);
    }

    fn maybe_shutdown_finished_fetchers(&mut self) -> bool {
        SplitFetcherManager::maybe_shutdown_finished_fetchers(self)
    }

    fn close(&mut self, timeout: Duration) -> impl Future<Output = ()> + '_ {
        SplitFetcherManager::close(self, timeout)
    }
}

/// Snapshot returned by [`SourceReaderBase::availability`].
///
/// Java returns a `CompletableFuture` that is already complete while a fetch is
/// being consumed. A ready snapshot has no queue registration; an empty reader
/// registers on the queue and wakes through its real availability notification.
#[derive(Clone, Default)]
pub struct ReaderAvailability {
    current_fetch: bool,
    queue: Option<Availability>,
}

impl ReaderAvailability {
    pub fn is_ready(&self) -> bool {
        self.current_fetch || self.queue.as_ref().is_some_and(Availability::is_ready)
    }

    pub async fn wait(&self) {
        if let Some(queue) = &self.queue {
            queue.wait().await;
        }
    }
}

struct SplitContext<T, S, SplitStateT> {
    state: SplitStateHandle<SplitStateT>,
    source_output: Option<Box<dyn SourceOutput<T>>>,
    eof_removal: Rc<RefCell<Option<S>>>,
    rate_window_records: Rc<Cell<usize>>,
}

impl<T, S, SplitStateT> SplitContext<T, S, SplitStateT> {
    fn new(state: SplitStateT) -> Self {
        Self {
            state: Rc::new(RefCell::new(state)),
            source_output: None,
            eof_removal: Rc::new(RefCell::new(None)),
            rate_window_records: Rc::new(Cell::new(0)),
        }
    }
}

/// A direct port of Flink's `SourceReaderBase`.
///
/// `E` is the intermediate record type, `T` the emitted type, `S` the immutable
/// split type and `SplitStateT` the mutable per-split state. `H` supplies the
/// abstract hooks, `EM` the record emitter and `M` the fetch manager policy.
pub struct SourceReaderBase<E, T, S, SplitStateT, H, EM, M>
where
    S: SourceSplit,
{
    split_fetcher_manager: M,
    record_emitter: EM,
    split_states: HashMap<String, SplitContext<T, S, SplitStateT>>,
    hooks: Rc<RefCell<H>>,
    context: Rc<dyn SourceReaderContext>,
    close_timeout: Duration,
    no_more_splits_assignment: bool,
    current_fetch: Option<Records<E>>,
    current_split_id: Option<String>,
    current_fetch_invalid: bool,
    eof_record_evaluator: Option<Rc<dyn RecordEvaluator<T>>>,
    rate_limiter: Option<Box<dyn RateLimiter<S>>>,
    rate_limit_permission: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl<E: 'static, T: 'static, S: SourceSplit, SplitStateT: 'static, H: 'static, EM, M>
    SourceReaderBase<E, T, S, SplitStateT, H, EM, M>
where
    H: SourceReaderHooks<S, SplitStateT>,
    EM: RecordEmitter<E, T, SplitStateT>,
    M: SourceReaderManager<E, S>,
{
    /// Construct with optional features absent, like the smallest Flink
    /// constructor. Queue capacity is owned by the manager.
    pub fn new(
        manager: M,
        record_emitter: EM,
        hooks: H,
        context: Rc<dyn SourceReaderContext>,
        close_timeout: Duration,
    ) -> Self {
        Self::new_with_optional_features(
            manager,
            record_emitter,
            hooks,
            context,
            close_timeout,
            None,
            None,
        )
    }

    /// Construct with the optional EOF evaluator and rate-limiter strategy fixed
    /// for the reader's lifetime, as in Flink's constructor overloads.
    ///
    /// `parallelism` is used only by the rate-limiter strategy. Both optional
    /// features are constructor-final; there is no late configuration that
    /// could leave already-created split outputs unwrapped.
    pub fn new_with_optional_features(
        manager: M,
        record_emitter: EM,
        hooks: H,
        context: Rc<dyn SourceReaderContext>,
        close_timeout: Duration,
        eof_record_evaluator: Option<Rc<dyn RecordEvaluator<T>>>,
        rate_limiter_strategy: Option<(Box<dyn RateLimiterStrategy<S>>, usize)>,
    ) -> Self {
        let rate_limiter = rate_limiter_strategy
            .map(|(strategy, parallelism)| strategy.create_rate_limiter(parallelism));
        Self {
            split_fetcher_manager: manager,
            record_emitter,
            split_states: HashMap::new(),
            hooks: Rc::new(RefCell::new(hooks)),
            context,
            close_timeout,
            no_more_splits_assignment: false,
            current_fetch: None,
            current_split_id: None,
            current_fetch_invalid: false,
            eof_record_evaluator,
            rate_limiter,
            rate_limit_permission: None,
        }
    }

    /// Flink's `start`: the base implementation is empty, but a connector hook
    /// may request splits or perform start-up work.
    pub fn start(&mut self) {
        self.hooks.borrow_mut().start();
    }

    /// The reader context supplied at construction.
    pub fn context(&self) -> &dyn SourceReaderContext {
        self.context.as_ref()
    }

    pub fn poll_next(&mut self, output: &mut dyn ReaderOutput<T>) -> io::Result<InputStatus> {
        if self.current_fetch_invalid {
            return Err(io::Error::other(
                "current fetch contains a split that was not registered",
            ));
        }
        if self.current_fetch.is_none() && !self.get_next_fetch(output)? {
            return self.finished_or_available_later();
        }

        if self.rate_limiter.is_some() {
            self.poll_next_with_rate_limiting(output)
        } else {
            self.poll_next_without_rate_limiting(output)
        }
    }

    fn poll_next_without_rate_limiting(
        &mut self,
        output: &mut dyn ReaderOutput<T>,
    ) -> io::Result<InputStatus> {
        // Hold the fetch outside `self` so `move_to_next_split` can borrow the
        // split-state map and manager; this is the same current-fetch field.
        let mut fetch = self
            .current_fetch
            .take()
            .expect("poll_next always obtains a fetch before iterating records");

        loop {
            if let Some(record) = fetch.next_record_from_split() {
                // Restore before emitting so an emitter failure retains the
                // current fetch, exactly as the Java field does.
                self.current_fetch = Some(fetch);
                self.emit_record(record)?;
                return Ok(InputStatus::MoreAvailable);
            }
            match self.move_to_next_split(fetch.as_mut(), output) {
                Ok(true) => {}
                Ok(false) => {
                    // This fetch ended without emitting a record. Shortcut
                    // directly to the next fetch, as upstream.
                    return self.poll_next(output);
                }
                Err(error) => {
                    if error.restores_current_fetch() {
                        // Java keeps currentFetch for the unknown-split
                        // checkState failure, but its currentSplitContext is
                        // null. Clear the old split identity/output and make
                        // every retry fail before emitting anything.
                        self.current_fetch = Some(fetch);
                        if let Some(previous_split_id) = self.current_split_id.take()
                            && let Some(context) = self.split_states.get_mut(&previous_split_id)
                        {
                            context.source_output = None;
                        }
                        self.current_fetch_invalid = true;
                    }
                    return Err(error.into_io_error());
                }
            }
        }
    }

    fn poll_next_with_rate_limiting(
        &mut self,
        output: &mut dyn ReaderOutput<T>,
    ) -> io::Result<InputStatus> {
        let mut fetch = self
            .current_fetch
            .take()
            .expect("poll_next always obtains a fetch before iterating records");

        loop {
            if let Some(permission) = self.rate_limit_permission.as_mut() {
                let mut context = Context::from_waker(Waker::noop());
                if permission.as_mut().poll(&mut context).is_pending() {
                    self.current_fetch = Some(fetch);
                    return Ok(InputStatus::MoreAvailable);
                }
                self.rate_limit_permission = None;
            }

            if let Some(record) = fetch.next_record_from_split() {
                self.current_fetch = Some(fetch);
                self.emit_record(record)?;

                let records_of_current_window = self.current_rate_window_records();
                if records_of_current_window > 0
                    && let Some(rate_limiter) = self.rate_limiter.as_mut()
                {
                    self.rate_limit_permission =
                        Some(rate_limiter.acquire(records_of_current_window));
                }
                return Ok(InputStatus::MoreAvailable);
            }
            match self.move_to_next_split(fetch.as_mut(), output) {
                Ok(true) => {}
                Ok(false) => return self.poll_next(output),
                Err(error) => {
                    if error.restores_current_fetch() {
                        self.current_fetch = Some(fetch);
                        if let Some(previous_split_id) = self.current_split_id.take()
                            && let Some(context) = self.split_states.get_mut(&previous_split_id)
                        {
                            context.source_output = None;
                        }
                        self.current_fetch_invalid = true;
                    }
                    return Err(error.into_io_error());
                }
            }
        }
    }

    fn emit_record(&mut self, record: E) -> io::Result<()> {
        let split_id = self
            .current_split_id
            .clone()
            .expect("a record is always emitted for the current split");
        let context = self
            .split_states
            .get_mut(&split_id)
            .ok_or_else(|| io::Error::other("have records for a split that was not registered"))?;
        let state = context.state.clone();
        let pending_removal = context.eof_removal.clone();
        let source_output = context
            .source_output
            .as_mut()
            .expect("the current split output was created by move_to_next_split");

        let emitter_result = self
            .record_emitter
            .emit_record(record, source_output.as_mut(), state);

        // The Java EOF wrapper builds the descriptor from the live state inside
        // collect. Rust captures that descriptor there and drains it here, after
        // the emitter returns (including its error path) because the wrapper
        // cannot reach the manager without another shared-ownership layer.
        // An emitter *panic* is intentionally different: it unwinds through
        // this reader, poisons the attempt, and no pending removal is issued by
        // the dead reader. Java already removed the split during collect before
        // a later panic.
        let pending = pending_removal.borrow_mut().take();
        if let Some(split) = pending {
            self.split_fetcher_manager.remove_splits(vec![split]);
        }
        emitter_result
    }

    fn current_rate_window_records(&self) -> usize {
        let split_id = self
            .current_split_id
            .as_deref()
            .expect("rate limiting follows an emitted record");
        self.split_states
            .get(split_id)
            .expect("the current split state remains registered")
            .rate_window_records
            .replace(0)
    }

    fn get_next_fetch(&mut self, output: &mut dyn ReaderOutput<T>) -> io::Result<bool> {
        self.split_fetcher_manager
            .check_errors()
            .map_err(fetcher_errors)?;

        let Some(mut records_with_split_ids) = self.split_fetcher_manager.queue().poll() else {
            return Ok(false);
        };
        if !self
            .move_to_next_split(records_with_split_ids.as_mut(), output)
            .map_err(MoveToNextSplitError::into_io_error)?
        {
            return Ok(false);
        }

        self.current_fetch = Some(records_with_split_ids);
        Ok(true)
    }

    fn finish_current_fetch(
        &mut self,
        fetch: &mut dyn RecordsWithSplitIds<E>,
        output: &mut dyn ReaderOutput<T>,
    ) -> io::Result<()> {
        self.current_split_id = None;

        let finished_splits: Vec<String> = fetch.finished_splits().iter().cloned().collect();
        if !finished_splits.is_empty() {
            let mut state_of_finished_splits = HashMap::new();
            for finished_split_id in finished_splits {
                let context = self
                    .split_states
                    .remove(&finished_split_id)
                    .ok_or_else(|| io::Error::other("finished a split that was not registered"))?;
                state_of_finished_splits.insert(finished_split_id.clone(), context.state);
                output.release_output_for_split(&finished_split_id);
            }
            self.hooks
                .borrow_mut()
                .on_split_finished(state_of_finished_splits);
        }

        fetch.recycle();
        Ok(())
    }

    fn move_to_next_split(
        &mut self,
        records_with_split_ids: &mut dyn RecordsWithSplitIds<E>,
        output: &mut dyn ReaderOutput<T>,
    ) -> Result<bool, MoveToNextSplitError> {
        let Some(next_split_id) = records_with_split_ids.next_split().map(str::to_owned) else {
            self.finish_current_fetch(records_with_split_ids, output)
                .map_err(MoveToNextSplitError::FinishCurrentFetch)?;
            return Ok(false);
        };

        let Some(context) = self.split_states.get_mut(&next_split_id) else {
            return Err(MoveToNextSplitError::UnknownSplit(io::Error::other(
                "have records for a split that was not registered",
            )));
        };

        // Upstream notifies the limiter before getOrCreateSplitOutput.
        if let Some(rate_limiter) = self.rate_limiter.as_mut() {
            let split = {
                let mut state = context.state.borrow_mut();
                self.hooks
                    .borrow_mut()
                    .to_split_type(&next_split_id, &mut state)
            };
            rate_limiter.notify_adding_split(split);
        }

        if context.source_output.is_none() {
            let mut source_output = output.create_output_for_split(&next_split_id);
            if let Some(eof_record_evaluator) = &self.eof_record_evaluator {
                source_output = Box::new(EofSourceOutput::new(
                    source_output,
                    eof_record_evaluator.clone(),
                    self.hooks.clone(),
                    next_split_id.clone(),
                    context.state.clone(),
                    context.eof_removal.clone(),
                ));
            }
            if self.rate_limiter.is_some() {
                source_output = Box::new(RateLimitingSourceOutput::new(
                    source_output,
                    context.rate_window_records.clone(),
                ));
            }
            context.source_output = Some(source_output);
        }

        self.current_split_id = Some(next_split_id);
        Ok(true)
    }

    fn finished_or_available_later(&mut self) -> io::Result<InputStatus> {
        let all_fetchers_have_shutdown = self
            .split_fetcher_manager
            .maybe_shutdown_finished_fetchers();
        if !(self.no_more_splits_assignment && all_fetchers_have_shutdown) {
            return Ok(InputStatus::NothingAvailable);
        }
        if self.split_fetcher_manager.queue().is_empty() {
            // We may reach here because of an exceptional split fetcher.
            self.split_fetcher_manager
                .check_errors()
                .map_err(fetcher_errors)?;
            Ok(InputStatus::EndOfInput)
        } else {
            // A fetcher may have finished another split concurrently.
            Ok(InputStatus::MoreAvailable)
        }
    }

    /// Snapshot of the reader's current availability.
    pub fn availability(&self) -> ReaderAvailability {
        let current_fetch = self.current_fetch.is_some();
        ReaderAvailability {
            current_fetch,
            queue: (!current_fetch).then(|| self.split_fetcher_manager.queue().availability()),
        }
    }

    pub fn snapshot_state(&mut self, _checkpoint_id: u64) -> Vec<S> {
        let mut splits = Vec::with_capacity(self.split_states.len());
        for (id, context) in &self.split_states {
            let mut state = context.state.borrow_mut();
            splits.push(self.hooks.borrow_mut().to_split_type(id, &mut state));
        }
        splits
    }

    pub fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) {
        if let Some(rate_limiter) = self.rate_limiter.as_mut() {
            // Upstream sends one notification for every current split state.
            for _ in self.split_states.values() {
                rate_limiter.notify_checkpoint_complete(checkpoint_id);
            }
        }
    }

    pub fn add_splits(&mut self, splits: Vec<S>) {
        for split in &splits {
            let split_id = split.split_id().to_owned();
            let state = self.hooks.borrow_mut().initialized_state(split);
            self.split_states.insert(split_id, SplitContext::new(state));
        }
        self.split_fetcher_manager.add_splits(splits);
    }

    pub fn notify_no_more_splits(&mut self) {
        self.no_more_splits_assignment = true;
        self.split_fetcher_manager.queue().notify_available();
    }

    pub fn handle_source_events(&mut self, source_event: Box<dyn SourceEvent>) -> io::Result<()> {
        self.hooks
            .borrow_mut()
            .handle_source_event(source_event.as_ref())
    }

    pub fn pause_or_resume_splits(&self, splits_to_pause: &[String], splits_to_resume: &[String]) {
        self.split_fetcher_manager
            .pause_or_resume_splits(splits_to_pause, splits_to_resume);
    }

    pub async fn close(&mut self) {
        self.close_inner().await;
    }

    async fn close_inner(&mut self) {
        self.hooks.borrow_mut().close();
        self.split_fetcher_manager.close(self.close_timeout).await;
    }

    /// How long `close` waits for the fetchers: `source.reader.close.timeout`, with a
    /// negative value as zero.
    pub fn close_timeout(&self) -> Duration {
        self.close_timeout
    }

    /// The splits added and not yet finished by a fetch batch.
    pub fn get_number_of_currently_assigned_splits(&self) -> usize {
        self.split_states.len()
    }

    pub fn split_fetcher_manager(&self) -> &M {
        &self.split_fetcher_manager
    }

    pub fn split_fetcher_manager_mut(&mut self) -> &mut M {
        &mut self.split_fetcher_manager
    }
}

fn fetcher_errors(errors: FetcherErrors) -> io::Error {
    io::Error::other(errors)
}

/// The two Java error origins of `moveToNextSplit` have different current-fetch
/// ownership: an unknown split keeps `currentFetch` after the null
/// `currentSplitContext` checkState, while a `finishCurrentFetch` failure has
/// already cleared `currentFetch`.
enum MoveToNextSplitError {
    UnknownSplit(io::Error),
    FinishCurrentFetch(io::Error),
}

impl MoveToNextSplitError {
    fn restores_current_fetch(&self) -> bool {
        matches!(self, Self::UnknownSplit(_))
    }

    fn into_io_error(self) -> io::Error {
        match self {
            Self::UnknownSplit(error) | Self::FinishCurrentFetch(error) => error,
        }
    }
}

/// Flink's EOF `SourceOutputWrapper`: evaluates emitted records, captures the
/// split descriptor from the live mutable state, suppresses the EOF marker and
/// all later records for that split, and requests split removal.
///
/// The pending removal is drained after `RecordEmitter::emit_record` returns,
/// including its `Err` path. If the emitter panics instead, the reader attempt
/// is poisoned and the pending removal is intentionally not issued; Java removes
/// the split inside `collect`, before such a later panic.
struct EofSourceOutput<T, S, SplitStateT, H> {
    source_output: Box<dyn SourceOutput<T>>,
    eof_record_evaluator: Rc<dyn RecordEvaluator<T>>,
    hooks: Rc<RefCell<H>>,
    split_id: String,
    split_state: SplitStateHandle<SplitStateT>,
    pending_removal: Rc<RefCell<Option<S>>>,
    is_stream_end: bool,
}

impl<T, S, SplitStateT, H> EofSourceOutput<T, S, SplitStateT, H>
where
    H: SourceReaderHooks<S, SplitStateT>,
{
    fn new(
        source_output: Box<dyn SourceOutput<T>>,
        eof_record_evaluator: Rc<dyn RecordEvaluator<T>>,
        hooks: Rc<RefCell<H>>,
        split_id: String,
        split_state: SplitStateHandle<SplitStateT>,
        pending_removal: Rc<RefCell<Option<S>>>,
    ) -> Self {
        Self {
            source_output,
            eof_record_evaluator,
            hooks,
            split_id,
            split_state,
            pending_removal,
            is_stream_end: false,
        }
    }

    fn is_end_of_stream_reached(&mut self, record: &T) -> bool {
        if self.is_stream_end {
            return true;
        }
        if self.eof_record_evaluator.is_end_of_stream(record) {
            // Java builds the descriptor from the live state inside collect.
            let split = {
                let mut state = self.split_state.borrow_mut();
                self.hooks
                    .borrow_mut()
                    .to_split_type(&self.split_id, &mut state)
            };
            *self.pending_removal.borrow_mut() = Some(split);
            self.is_stream_end = true;
        }
        self.is_stream_end
    }
}

impl<T, S, SplitStateT, H> SourceOutput<T> for EofSourceOutput<T, S, SplitStateT, H>
where
    H: SourceReaderHooks<S, SplitStateT>,
{
    fn collect(&mut self, record: T) -> io::Result<()> {
        if self.is_end_of_stream_reached(&record) {
            Ok(())
        } else {
            self.source_output.collect(record)
        }
    }

    fn collect_with_timestamp(&mut self, record: T, timestamp: i64) -> io::Result<()> {
        if self.is_end_of_stream_reached(&record) {
            Ok(())
        } else {
            self.source_output.collect_with_timestamp(record, timestamp)
        }
    }
}

impl<T, S, SplitStateT, H> WatermarkOutput for EofSourceOutput<T, S, SplitStateT, H> {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.source_output.emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.source_output.mark_idle();
    }

    fn mark_active(&mut self) {
        self.source_output.mark_active();
    }
}

/// Flink's `RateLimitingSourceOutputWrapper`.
struct RateLimitingSourceOutput<T> {
    source_output: Box<dyn SourceOutput<T>>,
    records_of_current_window: Rc<Cell<usize>>,
}

impl<T> RateLimitingSourceOutput<T> {
    fn new(
        source_output: Box<dyn SourceOutput<T>>,
        records_of_current_window: Rc<Cell<usize>>,
    ) -> Self {
        Self {
            source_output,
            records_of_current_window,
        }
    }
}

impl<T> SourceOutput<T> for RateLimitingSourceOutput<T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.source_output.collect(record)?;
        self.records_of_current_window
            .set(self.records_of_current_window.get() + 1);
        Ok(())
    }

    fn collect_with_timestamp(&mut self, record: T, timestamp: i64) -> io::Result<()> {
        self.source_output
            .collect_with_timestamp(record, timestamp)?;
        self.records_of_current_window
            .set(self.records_of_current_window.get() + 1);
        Ok(())
    }
}

impl<T> WatermarkOutput for RateLimitingSourceOutput<T> {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.source_output.emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.source_output.mark_idle();
    }

    fn mark_active(&mut self) {
        self.source_output.mark_active();
    }
}

/// The single-native-worker reader base. Java's class only supplies
/// `SingleThreadFetcherManager`-based constructors.
pub struct SingleThreadMultiplexSourceReaderBase<E, T, S, SplitStateT, H, EM>
where
    S: SourceSplit,
{
    inner: SourceReaderBase<E, T, S, SplitStateT, H, EM, SingleThreadFetcherManager<E, S>>,
}

impl<E: 'static, T: 'static, S: SourceSplit, SplitStateT: 'static, H: 'static, EM>
    SingleThreadMultiplexSourceReaderBase<E, T, S, SplitStateT, H, EM>
where
    H: SourceReaderHooks<S, SplitStateT>,
    EM: RecordEmitter<E, T, SplitStateT>,
{
    /// Construct the upstream single-thread manager from a split-reader factory.
    #[expect(
        clippy::too_many_arguments,
        reason = "upstream constructor parameters plus the approved injected Tokio Handle"
    )]
    pub fn new(
        handle: Handle,
        split_reader_factory: impl Fn() -> std::sync::Arc<dyn SplitReader<E, S>> + Send + Sync + 'static,
        queue_capacity: NonZeroUsize,
        allow_unaligned_source_splits: bool,
        record_emitter: EM,
        hooks: H,
        context: Rc<dyn SourceReaderContext>,
        close_timeout: Duration,
    ) -> Self {
        Self::from_manager(
            SingleThreadFetcherManager::new(
                handle,
                split_reader_factory,
                queue_capacity,
                allow_unaligned_source_splits,
            ),
            record_emitter,
            hooks,
            context,
            close_timeout,
        )
    }

    /// Construct from the reader options in `config`, as Java's constructor taking a
    /// `Configuration`: the element queue capacity, the close timeout and whether
    /// unaligned source splits are allowed.
    ///
    /// Fails when an option cannot be parsed or when the queue capacity is not positive
    /// (Java's `IllegalArgumentException` from the queue).
    pub fn from_configuration(
        handle: Handle,
        split_reader_factory: impl Fn() -> std::sync::Arc<dyn SplitReader<E, S>> + Send + Sync + 'static,
        record_emitter: EM,
        hooks: H,
        config: &koral_connector_api::config::Configuration,
        context: Rc<dyn SourceReaderContext>,
    ) -> Result<Self, koral_connector_api::config::ConfigError> {
        let options = super::SourceReaderOptions::new(config)?;
        let capacity = usize::try_from(options.element_queue_capacity)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| koral_connector_api::config::ConfigError::new("capacity must be > 0"))?;
        let allow_unaligned = config
            .get(&super::ALLOW_UNALIGNED_SOURCE_SPLITS)?
            .unwrap_or_default();
        // A negative timeout behaves as zero in Flink: `close` skips its drain loop and
        // `awaitTermination` returns at once. `Duration` cannot be negative.
        let close_timeout =
            Duration::from_millis(u64::try_from(options.source_reader_close_timeout).unwrap_or(0));
        Ok(Self::new(
            handle,
            split_reader_factory,
            capacity,
            allow_unaligned,
            record_emitter,
            hooks,
            context,
            close_timeout,
        ))
    }

    /// Construct with the optional EOF evaluator and rate-limiter strategy
    /// fixed for the reader's lifetime.
    #[expect(
        clippy::too_many_arguments,
        reason = "upstream constructor parameters plus the approved injected Tokio Handle"
    )]
    pub fn new_with_optional_features(
        handle: Handle,
        split_reader_factory: impl Fn() -> std::sync::Arc<dyn SplitReader<E, S>> + Send + Sync + 'static,
        queue_capacity: NonZeroUsize,
        allow_unaligned_source_splits: bool,
        record_emitter: EM,
        hooks: H,
        context: Rc<dyn SourceReaderContext>,
        close_timeout: Duration,
        eof_record_evaluator: Option<Rc<dyn RecordEvaluator<T>>>,
        rate_limiter_strategy: Option<(Box<dyn RateLimiterStrategy<S>>, usize)>,
    ) -> Self {
        Self::from_manager_with_optional_features(
            SingleThreadFetcherManager::new(
                handle,
                split_reader_factory,
                queue_capacity,
                allow_unaligned_source_splits,
            ),
            record_emitter,
            hooks,
            context,
            close_timeout,
            eof_record_evaluator,
            rate_limiter_strategy,
        )
    }

    /// Construct from a specific `SingleThreadFetcherManager`.
    pub fn from_manager(
        manager: SingleThreadFetcherManager<E, S>,
        record_emitter: EM,
        hooks: H,
        context: Rc<dyn SourceReaderContext>,
        close_timeout: Duration,
    ) -> Self {
        Self::from_manager_with_optional_features(
            manager,
            record_emitter,
            hooks,
            context,
            close_timeout,
            None,
            None,
        )
    }

    /// Construct from a specific manager with constructor-final optional
    /// features.
    pub fn from_manager_with_optional_features(
        manager: SingleThreadFetcherManager<E, S>,
        record_emitter: EM,
        hooks: H,
        context: Rc<dyn SourceReaderContext>,
        close_timeout: Duration,
        eof_record_evaluator: Option<Rc<dyn RecordEvaluator<T>>>,
        rate_limiter_strategy: Option<(Box<dyn RateLimiterStrategy<S>>, usize)>,
    ) -> Self {
        Self {
            inner: SourceReaderBase::new_with_optional_features(
                manager,
                record_emitter,
                hooks,
                context,
                close_timeout,
                eof_record_evaluator,
                rate_limiter_strategy,
            ),
        }
    }
}

impl<E, T, S, SplitStateT, H, EM> Deref
    for SingleThreadMultiplexSourceReaderBase<E, T, S, SplitStateT, H, EM>
where
    S: SourceSplit,
{
    type Target = SourceReaderBase<E, T, S, SplitStateT, H, EM, SingleThreadFetcherManager<E, S>>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<E, T, S, SplitStateT, H, EM> DerefMut
    for SingleThreadMultiplexSourceReaderBase<E, T, S, SplitStateT, H, EM>
where
    S: SourceSplit,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<E, T, S, SplitStateT, H, EM, M> SourceReader<T, S>
    for SourceReaderBase<E, T, S, SplitStateT, H, EM, M>
where
    E: 'static,
    T: 'static,
    S: SourceSplit,
    SplitStateT: 'static,
    H: SourceReaderHooks<S, SplitStateT> + 'static,
    EM: RecordEmitter<E, T, SplitStateT>,
    M: SourceReaderManager<E, S>,
{
    fn start(&mut self) {
        SourceReaderBase::start(self);
    }

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<T>) -> Result<InputStatus, SourceError> {
        SourceReaderBase::poll_next(self, output).map_err(Into::into)
    }

    fn snapshot_state(&mut self, checkpoint_id: u64) -> Vec<S> {
        SourceReaderBase::snapshot_state(self, checkpoint_id)
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        let availability = SourceReaderBase::availability(self);
        Box::pin(async move { availability.wait().await })
    }

    fn add_splits(&mut self, splits: Vec<S>) {
        SourceReaderBase::add_splits(self, splits);
    }

    fn notify_no_more_splits(&mut self) {
        SourceReaderBase::notify_no_more_splits(self);
    }

    fn handle_source_events(&mut self, source_event: Box<dyn SourceEvent>) -> io::Result<()> {
        SourceReaderBase::handle_source_events(self, source_event)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> io::Result<()> {
        SourceReaderBase::notify_checkpoint_complete(self, checkpoint_id);
        Ok(())
    }

    fn pause_or_resume_splits(&self, splits_to_pause: &[String], splits_to_resume: &[String]) {
        SourceReaderBase::pause_or_resume_splits(self, splits_to_pause, splits_to_resume);
    }

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(self.close_inner())
    }
}

impl<E, T, S, SplitStateT, H, EM> SourceReader<T, S>
    for SingleThreadMultiplexSourceReaderBase<E, T, S, SplitStateT, H, EM>
where
    E: 'static,
    T: 'static,
    S: SourceSplit,
    SplitStateT: 'static,
    H: SourceReaderHooks<S, SplitStateT> + 'static,
    EM: RecordEmitter<E, T, SplitStateT>,
{
    fn start(&mut self) {
        SourceReader::start(&mut self.inner);
    }

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<T>) -> Result<InputStatus, SourceError> {
        SourceReader::poll_next(&mut self.inner, output)
    }

    fn snapshot_state(&mut self, checkpoint_id: u64) -> Vec<S> {
        SourceReader::snapshot_state(&mut self.inner, checkpoint_id)
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        SourceReader::is_available(&self.inner)
    }

    fn add_splits(&mut self, splits: Vec<S>) {
        SourceReader::add_splits(&mut self.inner, splits);
    }

    fn notify_no_more_splits(&mut self) {
        SourceReader::notify_no_more_splits(&mut self.inner);
    }

    fn handle_source_events(&mut self, source_event: Box<dyn SourceEvent>) -> io::Result<()> {
        SourceReader::handle_source_events(&mut self.inner, source_event)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> io::Result<()> {
        SourceReader::notify_checkpoint_complete(&mut self.inner, checkpoint_id)
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> io::Result<()> {
        SourceReader::notify_checkpoint_aborted(&mut self.inner, checkpoint_id)
    }

    fn pause_or_resume_splits(&self, splits_to_pause: &[String], splits_to_resume: &[String]) {
        SourceReader::pause_or_resume_splits(&self.inner, splits_to_pause, splits_to_resume);
    }

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        SourceReader::close(&mut self.inner)
    }
}
