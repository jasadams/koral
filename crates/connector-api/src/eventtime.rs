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
// Modified for Koral from flink-core api/common/eventtime/{Watermark,
// WatermarkOutput,WatermarkGenerator,TimestampAssigner,
// WatermarkOutputMultiplexer,CombinedWatermarkStatus,
// AscendingTimestampsWatermarks,BoundedOutOfOrdernessWatermarks}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `flink-core` `api.common.eventtime` types used by the source and sink
//! operator ports at the module pin.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

/// A progress indicator for an event-time stream.
///
/// One type serves both the sink trait's `write_watermark` argument and the
/// per-source watermark generator output, as Flink's single `eventtime.Watermark`
/// does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Watermark {
    timestamp: i64,
}

impl Watermark {
    /// The watermark that signifies end-of-event-time.
    pub const MAX_WATERMARK: Self = Self {
        timestamp: i64::MAX,
    };

    pub const fn new(timestamp: i64) -> Self {
        Self { timestamp }
    }

    pub const fn timestamp(self) -> i64 {
        self.timestamp
    }
}

/// An output for watermarks and idleness, as in Flink's `WatermarkOutput`.
pub trait WatermarkOutput {
    /// Emitting a watermark also implicitly marks the output active.
    fn emit_watermark(&mut self, watermark: Watermark);

    fn mark_idle(&mut self);

    fn mark_active(&mut self);
}

/// The value passed when no timestamp is attached to a record.
pub const NO_TIMESTAMP: i64 = i64::MIN;

/// Assigns event-time timestamps, as in Flink's `TimestampAssigner`.
pub trait TimestampAssigner<T> {
    fn extract_timestamp(&mut self, element: &T, record_timestamp: i64) -> i64;
}

/// Generates watermarks from events and periodic callbacks.
pub trait WatermarkGenerator<T> {
    fn on_event(&mut self, event: &T, event_timestamp: i64, output: &mut dyn WatermarkOutput);

    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkOutput);
}

/// A watermark generator that assumes monotonically ascending timestamps.
#[derive(Debug)]
pub struct AscendingTimestampsWatermarks<T> {
    inner: BoundedOutOfOrdernessWatermarks<T>,
}

impl<T> AscendingTimestampsWatermarks<T> {
    pub fn new() -> Self {
        Self {
            inner: BoundedOutOfOrdernessWatermarks::new(Duration::ZERO),
        }
    }
}

impl<T> Default for AscendingTimestampsWatermarks<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> WatermarkGenerator<T> for AscendingTimestampsWatermarks<T> {
    fn on_event(&mut self, event: &T, event_timestamp: i64, output: &mut dyn WatermarkOutput) {
        self.inner.on_event(event, event_timestamp, output);
    }

    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkOutput) {
        self.inner.on_periodic_emit(output);
    }
}

/// A watermark generator for records that are out of order by a bounded amount.
///
/// `PhantomData<T>` preserves Flink's `WatermarkGenerator<T>` shape. Flink's
/// implementation never reads the event type; the marker is a Rust type-system
/// requirement, not a behavioural difference.
#[derive(Debug)]
pub struct BoundedOutOfOrdernessWatermarks<T> {
    max_timestamp: i64,
    out_of_orderness_millis: i64,
    marker: std::marker::PhantomData<T>,
}

impl<T> BoundedOutOfOrdernessWatermarks<T> {
    /// Creates a generator with the given out-of-orderness bound.
    pub fn new(max_out_of_orderness: Duration) -> Self {
        let out_of_orderness_millis = i64::try_from(max_out_of_orderness.as_millis())
            .expect("the out-of-orderness bound fits a Java long in milliseconds");
        Self {
            // Start so that our lowest watermark would be Long.MIN_VALUE.
            max_timestamp: i64::MIN + out_of_orderness_millis + 1,
            out_of_orderness_millis,
            marker: std::marker::PhantomData,
        }
    }
}

impl<T> WatermarkGenerator<T> for BoundedOutOfOrdernessWatermarks<T> {
    fn on_event(&mut self, _event: &T, event_timestamp: i64, _output: &mut dyn WatermarkOutput) {
        self.max_timestamp = self.max_timestamp.max(event_timestamp);
    }

    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkOutput) {
        output.emit_watermark(Watermark::new(
            self.max_timestamp - self.out_of_orderness_millis - 1,
        ));
    }
}

/// A callback for propagating changes to split-based watermarks.
pub trait WatermarkUpdateListener {
    /// Called when the watermark increases.
    fn on_watermark_update(&mut self, watermark: i64);

    /// Called when the idle state changes.
    fn on_idle_update(&mut self, idle: bool);
}

/// A listener that ignores all updates.
#[derive(Default)]
pub struct NoOpWatermarkUpdateListener;

impl WatermarkUpdateListener for NoOpWatermarkUpdateListener {
    fn on_watermark_update(&mut self, _watermark: i64) {}

    fn on_idle_update(&mut self, _idle: bool) {}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IdlenessState {
    /// A newly registered output holds the combined watermark back, but is not
    /// evidence that it is producing.
    Unknown,
    Active,
    Idle,
}

struct PartialWatermark {
    watermark: i64,
    idleness_state: IdlenessState,
    on_watermark_update: Rc<RefCell<dyn WatermarkUpdateListener>>,
}

impl PartialWatermark {
    fn new(on_watermark_update: Rc<RefCell<dyn WatermarkUpdateListener>>) -> Self {
        Self {
            watermark: i64::MIN,
            idleness_state: IdlenessState::Unknown,
            on_watermark_update,
        }
    }

    fn is_idle(&self) -> bool {
        self.idleness_state == IdlenessState::Idle
    }

    fn is_active(&self) -> bool {
        self.idleness_state == IdlenessState::Active
    }

    /// Setting a watermark clears idleness. Returns true only when the
    /// watermark actually advanced.
    fn set_watermark(&mut self, watermark: i64) -> bool {
        self.set_idle(false);
        let updated = watermark > self.watermark;
        if updated {
            self.on_watermark_update
                .borrow_mut()
                .on_watermark_update(watermark);
            self.watermark = self.watermark.max(watermark);
        }
        updated
    }

    fn set_idle(&mut self, idle: bool) {
        self.idleness_state = if idle {
            IdlenessState::Idle
        } else {
            IdlenessState::Active
        };
        self.on_watermark_update.borrow_mut().on_idle_update(idle);
    }
}

/// The combined watermark over all registered per-output states.
struct CombinedWatermarkStatus {
    partial_watermarks: Vec<Rc<RefCell<PartialWatermark>>>,
    combined_watermark: i64,
    idle: bool,
}

impl CombinedWatermarkStatus {
    fn new() -> Self {
        Self {
            partial_watermarks: Vec::new(),
            combined_watermark: i64::MIN,
            idle: false,
        }
    }

    fn add(&mut self, element: Rc<RefCell<PartialWatermark>>) {
        self.partial_watermarks.push(element);
    }

    fn remove(&mut self, element: &Rc<RefCell<PartialWatermark>>) -> bool {
        let position = self
            .partial_watermarks
            .iter()
            .position(|candidate| Rc::ptr_eq(candidate, element));
        position.is_some_and(|position| {
            self.partial_watermarks.remove(position);
            true
        })
    }

    fn has_active_output(&self) -> bool {
        self.partial_watermarks
            .iter()
            .any(|partial| partial.borrow().is_active())
    }

    /// Returns true if the combined watermark advanced.
    fn update_combined_watermark(&mut self) -> bool {
        if self.partial_watermarks.is_empty() {
            return false;
        }

        let mut maximum_over_all_outputs = i64::MIN;
        let mut minimum_over_all_active_outputs = i64::MAX;
        let mut all_idle = true;

        for partial in &self.partial_watermarks {
            let partial = partial.borrow();
            maximum_over_all_outputs = maximum_over_all_outputs.max(partial.watermark);
            if !partial.is_idle() {
                minimum_over_all_active_outputs =
                    minimum_over_all_active_outputs.min(partial.watermark);
                all_idle = false;
            }
        }

        self.idle = all_idle;
        let combined_watermark = if all_idle {
            // All splits are idle: flush the maximum so idleness ordering cannot
            // make the result race-dependent.
            maximum_over_all_outputs
        } else {
            // Active splits determine progress; idle splits do not hold it back.
            minimum_over_all_active_outputs
        };

        if combined_watermark > self.combined_watermark {
            self.combined_watermark = combined_watermark;
            true
        } else {
            false
        }
    }
}

struct MultiplexerState {
    underlying_output: Box<dyn WatermarkOutput>,
    watermark_per_output_id: HashMap<String, Rc<RefCell<PartialWatermark>>>,
    combined_watermark_status: CombinedWatermarkStatus,
}

impl MultiplexerState {
    fn update_combined_watermark(&mut self) {
        if self.combined_watermark_status.update_combined_watermark() {
            self.underlying_output.emit_watermark(Watermark::new(
                self.combined_watermark_status.combined_watermark,
            ));
        }

        if self.combined_watermark_status.idle {
            self.underlying_output.mark_idle();
        } else if self.combined_watermark_status.has_active_output() {
            self.underlying_output.mark_active();
        }
    }
}

/// Combines watermark and idleness updates of multiple splits into one output.
#[derive(Clone)]
pub struct WatermarkOutputMultiplexer {
    inner: Rc<RefCell<MultiplexerState>>,
}

impl WatermarkOutputMultiplexer {
    pub fn new(underlying_output: Box<dyn WatermarkOutput>) -> Self {
        Self {
            inner: Rc::new(RefCell::new(MultiplexerState {
                underlying_output,
                watermark_per_output_id: HashMap::new(),
                combined_watermark_status: CombinedWatermarkStatus::new(),
            })),
        }
    }

    /// Register an output that reports to the given listener.
    ///
    /// Panics if the ID is already registered, as upstream's `checkState`.
    pub fn register_new_output_with_listener(
        &self,
        id: &str,
        on_watermark_update: Rc<RefCell<dyn WatermarkUpdateListener>>,
    ) {
        let output_state = Rc::new(RefCell::new(PartialWatermark::new(on_watermark_update)));
        let mut inner = self.inner.borrow_mut();
        assert!(
            !inner.watermark_per_output_id.contains_key(id),
            "already contains an output for ID {id}"
        );
        inner
            .watermark_per_output_id
            .insert(id.to_owned(), output_state.clone());
        inner.combined_watermark_status.add(output_state);
    }

    /// Register an output with a no-op listener.
    pub fn register_new_output(&self, id: &str) {
        self.register_new_output_with_listener(
            id,
            Rc::new(RefCell::new(NoOpWatermarkUpdateListener)),
        );
    }

    pub fn unregister_output(&self, id: &str) -> bool {
        let mut inner = self.inner.borrow_mut();
        let Some(output) = inner.watermark_per_output_id.remove(id) else {
            return false;
        };
        inner.combined_watermark_status.remove(&output);
        true
    }

    /// An output whose updates can immediately advance the combined watermark.
    pub fn get_immediate_output(&self, output_id: &str) -> Box<dyn WatermarkOutput> {
        let state = self.output_state(output_id);
        Box::new(ImmediateOutput {
            state,
            multiplexer: self.inner.clone(),
        })
    }

    /// An output whose updates are combined only by [`Self::on_periodic_emit`].
    pub fn get_deferred_output(&self, output_id: &str) -> Box<dyn WatermarkOutput> {
        let state = self.output_state(output_id);
        Box::new(DeferredOutput { state })
    }

    /// Combine all outstanding deferred watermark updates.
    pub fn on_periodic_emit(&self) {
        self.inner.borrow_mut().update_combined_watermark();
    }

    fn output_state(&self, output_id: &str) -> Rc<RefCell<PartialWatermark>> {
        self.inner
            .borrow()
            .watermark_per_output_id
            .get(output_id)
            .cloned()
            .unwrap_or_else(|| panic!("no output registered under id {output_id}"))
    }
}

struct ImmediateOutput {
    state: Rc<RefCell<PartialWatermark>>,
    multiplexer: Rc<RefCell<MultiplexerState>>,
}

impl WatermarkOutput for ImmediateOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        let timestamp = watermark.timestamp();
        let was_updated = self.state.borrow_mut().set_watermark(timestamp);
        let should_update = {
            let inner = self.multiplexer.borrow();
            was_updated && timestamp > inner.combined_watermark_status.combined_watermark
        };
        if should_update {
            self.multiplexer.borrow_mut().update_combined_watermark();
        }
    }

    fn mark_idle(&mut self) {
        self.state.borrow_mut().set_idle(true);
        self.multiplexer.borrow_mut().update_combined_watermark();
    }

    fn mark_active(&mut self) {
        self.state.borrow_mut().set_idle(false);
        self.multiplexer.borrow_mut().update_combined_watermark();
    }
}

struct DeferredOutput {
    state: Rc<RefCell<PartialWatermark>>,
}

impl WatermarkOutput for DeferredOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.state.borrow_mut().set_watermark(watermark.timestamp());
    }

    fn mark_idle(&mut self) {
        self.state.borrow_mut().set_idle(true);
    }

    fn mark_active(&mut self) {
        self.state.borrow_mut().set_idle(false);
    }
}
