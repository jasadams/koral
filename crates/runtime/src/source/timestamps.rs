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
// Modified for Koral from flink-runtime
// streaming/api/operators/source/{TimestampsAndWatermarks,
// ProgressiveTimestampsAndWatermarks,NoOpTimestampsAndWatermarks}.java and
// flink-core api/common/eventtime/WatermarkGeneratorSupplier.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `TimestampsAndWatermarks` and its progressive/no-op
//! implementations.
//!
//! The progressive implementation keeps one timestamp assigner and one
//! watermark-generator factory, creates a generator per split output, and
//! combines split watermarks through `WatermarkOutputMultiplexer`. Metrics,
//! back-pressure input-activity clocks and watermark alignment are deferred;
//! their hooks are absent rather than stubbed.

use crate::processing_time::{ProcessingTimeCallback, ProcessingTimeService, TimerHandle};
use crate::source::output::{
    SharedDataOutput, SharedTimestampAssigner, SharedWatermarkOutput, SourceOutputWithWatermarks,
    WatermarkToDataOutput,
};
use koral_connector_api::eventtime::{
    Watermark, WatermarkGenerator, WatermarkOutput, WatermarkOutputMultiplexer,
    WatermarkUpdateListener as MultiplexerWatermarkUpdateListener,
};
use koral_connector_api::source::{ReaderOutput, SourceOutput};
use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::rc::{Rc, Weak};

/// Listener for watermark and idleness updates from the event-time logic.
///
/// Flink nests this interface in `TimestampsAndWatermarks`; the methods and
/// their order are unchanged.
pub trait WatermarkUpdateListener {
    /// Called when the effective idleness changes.
    fn update_idle(&mut self, is_idle: bool);

    /// Called when the effective watermark advances.
    fn update_current_effective_watermark(&mut self, watermark: i64);

    /// Called when a split's watermark advances.
    fn update_current_split_watermark(&mut self, split_id: &str, watermark: i64);

    /// Called when a split's idleness changes.
    fn update_current_split_idle(&mut self, split_id: &str, idle: bool);

    /// Called when a split is finished and its output is released.
    fn split_finished(&mut self, split_id: &str);
}

/// A listener that ignores every update.
pub struct NoOpWatermarkUpdateListener;

impl WatermarkUpdateListener for NoOpWatermarkUpdateListener {
    fn update_idle(&mut self, _is_idle: bool) {}

    fn update_current_effective_watermark(&mut self, _watermark: i64) {}

    fn update_current_split_watermark(&mut self, _split_id: &str, _watermark: i64) {}

    fn update_current_split_idle(&mut self, _split_id: &str, _idle: bool) {}

    fn split_finished(&mut self, _split_id: &str) {}
}

/// The event-time logic held by a source operator.
///
/// The listener is shared with the operator; `Rc<RefCell<...>>` is the
/// Rust-forced replacement for Java's shared object reference.
///
/// Step-8 note: the source operator currently constructs a no-op listener; when
/// idleness/alignment tracking is added, keep the listener state in a separate
/// `Rc<RefCell<...>>` owned by the operator rather than making the operator
/// itself the listener. A self-reference would need a cycle, and a re-entrant
/// callback while `emit_next` holds the same `RefCell` would panic.
pub trait TimestampsAndWatermarks<T> {
    /// Creates the main reader output over the given data output.
    fn create_main_output(
        &mut self,
        output: SharedDataOutput<T>,
        watermark_callback: Rc<RefCell<dyn WatermarkUpdateListener>>,
    ) -> Box<dyn ReaderOutput<T>>;

    /// Starts periodic watermark emission, if configured.
    fn start_periodic_watermark_emits(&mut self);

    /// Stops periodic watermark emission.
    fn stop_periodic_watermark_emits(&mut self);

    /// Emits a watermark immediately.
    fn emit_immediate_watermark(&mut self, wall_clock_timestamp: i64);
}

/// Creates a fresh watermark generator for one output.
///
/// Flink's `WatermarkStrategy` is both a timestamp assigner factory and a
/// watermark-generator factory. Koral keeps the assigner and generator
/// contracts separate; this factory supplies the per-split generator instances
/// the progressive implementation needs. The progressive implementation lands
/// with `SourceOperator`; the contract is kept here so that implementation
/// consumes the approved shape rather than inventing a second factory.
pub trait WatermarkGeneratorFactory<T> {
    fn create_watermark_generator(&self) -> Box<dyn WatermarkGenerator<T>>;
}

impl<T, F> WatermarkGeneratorFactory<T> for F
where
    F: Fn() -> Box<dyn WatermarkGenerator<T>>,
{
    fn create_watermark_generator(&self) -> Box<dyn WatermarkGenerator<T>> {
        self()
    }
}

/// Flink's `ProgressiveTimestampsAndWatermarks`.
pub struct ProgressiveTimestampsAndWatermarks<T> {
    inner: Rc<RefCell<ProgressiveState<T>>>,
}

struct ProgressiveState<T> {
    timestamp_assigner: SharedTimestampAssigner<T>,
    generator_factory: Rc<dyn WatermarkGeneratorFactory<T>>,
    time_service: Rc<dyn ProcessingTimeService>,
    periodic_watermark_interval: i64,
    main_output: Option<Rc<RefCell<StreamingReaderOutput<T>>>>,
    per_split_outputs: Option<SplitLocalOutputs<T>>,
    periodic_emit_handle: Option<Box<dyn TimerHandle>>,
}

impl<T: 'static> ProgressiveTimestampsAndWatermarks<T> {
    pub fn new(
        timestamp_assigner: SharedTimestampAssigner<T>,
        generator_factory: Rc<dyn WatermarkGeneratorFactory<T>>,
        time_service: Rc<dyn ProcessingTimeService>,
        periodic_watermark_interval: i64,
    ) -> Self {
        Self {
            inner: Rc::new(RefCell::new(ProgressiveState {
                timestamp_assigner,
                generator_factory,
                time_service,
                periodic_watermark_interval,
                main_output: None,
                per_split_outputs: None,
                periodic_emit_handle: None,
            })),
        }
    }

    fn emit_periodic_watermarks(&mut self) {
        let mut state = self.inner.borrow_mut();
        if let Some(per_split) = state.per_split_outputs.as_mut() {
            per_split.emit_periodic_watermark();
        }
        if let Some(main) = state.main_output.as_ref() {
            main.borrow_mut().source_output.emit_periodic_watermark();
        }
    }
}

impl<T: 'static> TimestampsAndWatermarks<T> for ProgressiveTimestampsAndWatermarks<T> {
    fn create_main_output(
        &mut self,
        output: SharedDataOutput<T>,
        watermark_callback: Rc<RefCell<dyn WatermarkUpdateListener>>,
    ) -> Box<dyn ReaderOutput<T>> {
        let mut state = self.inner.borrow_mut();
        assert!(
            state.main_output.is_none() && state.per_split_outputs.is_none(),
            "already created a main output"
        );

        let watermark_output = Rc::new(RefCell::new(WatermarkToDataOutput::with_listener(
            output.clone(),
            watermark_callback.clone(),
        )));
        let idleness = Rc::new(RefCell::new(IdlenessState::new(watermark_output)));

        let per_split_outputs = SplitLocalOutputs::new(
            output.clone(),
            Rc::new(RefCell::new(IdlenessAwareWatermarkOutput {
                state: idleness.clone(),
                kind: IdlenessKind::Split,
            })),
            watermark_callback,
            state.timestamp_assigner.clone(),
            Rc::clone(&state.generator_factory),
        );

        let main_source_output = SourceOutputWithWatermarks::with_separate_outputs(
            output,
            Rc::new(RefCell::new(IdlenessAwareWatermarkOutput {
                state: idleness.clone(),
                kind: IdlenessKind::Main,
            })),
            Rc::new(RefCell::new(IdlenessAwareWatermarkOutput {
                state: idleness,
                kind: IdlenessKind::Main,
            })),
            state.timestamp_assigner.clone(),
            state.generator_factory.create_watermark_generator(),
        );

        let main_output = Rc::new(RefCell::new(StreamingReaderOutput {
            source_output: main_source_output,
            split_outputs: per_split_outputs.clone(),
        }));
        state.main_output = Some(main_output.clone());
        state.per_split_outputs = Some(per_split_outputs);

        Box::new(MainOutputHandle { inner: main_output })
    }

    fn start_periodic_watermark_emits(&mut self) {
        let interval = {
            let state = self.inner.borrow();
            assert!(
                state.periodic_emit_handle.is_none(),
                "periodic emitter already started"
            );
            state.periodic_watermark_interval
        };
        if interval == 0 {
            return;
        }

        let timer = Box::new(EmitPeriodicWatermark {
            logic: Rc::downgrade(&self.inner),
        });
        let time_service = self.inner.borrow().time_service.clone();
        let timer_handle = time_service.schedule_with_fixed_delay(timer, interval, interval);
        self.inner.borrow_mut().periodic_emit_handle = Some(timer_handle);
    }

    fn stop_periodic_watermark_emits(&mut self) {
        let handle = self.inner.borrow_mut().periodic_emit_handle.take();
        if let Some(handle) = handle {
            handle.cancel();
        }
    }

    fn emit_immediate_watermark(&mut self, _wall_clock_timestamp: i64) {
        self.emit_periodic_watermarks();
    }
}

struct EmitPeriodicWatermark<T> {
    logic: Weak<RefCell<ProgressiveState<T>>>,
}

impl<T: 'static> ProcessingTimeCallback for EmitPeriodicWatermark<T> {
    fn on_processing_time(&mut self, _timestamp: i64) {
        if let Some(logic) = self.logic.upgrade() {
            ProgressiveTimestampsAndWatermarks { inner: logic }.emit_periodic_watermarks();
        }
    }
}

impl<T> Drop for ProgressiveState<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.periodic_emit_handle.take() {
            handle.cancel();
        }
    }
}

/// A handle over the main output, shared between the operator and the event-time
/// logic so periodic emission can reach the same state.
struct MainOutputHandle<T> {
    inner: Rc<RefCell<StreamingReaderOutput<T>>>,
}

impl<T: 'static> ReaderOutput<T> for MainOutputHandle<T> {
    fn create_output_for_split(&mut self, split_id: &str) -> Box<dyn SourceOutput<T>> {
        self.inner
            .borrow_mut()
            .split_outputs
            .create_output_for_split(split_id)
    }

    fn release_output_for_split(&mut self, split_id: &str) {
        self.inner
            .borrow_mut()
            .split_outputs
            .release_output_for_split(split_id);
    }
}

impl<T> SourceOutput<T> for MainOutputHandle<T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.inner.borrow_mut().source_output.collect(record)
    }

    fn collect_with_timestamp(&mut self, record: T, timestamp: i64) -> io::Result<()> {
        self.inner
            .borrow_mut()
            .source_output
            .collect_with_timestamp(record, timestamp)
    }
}

impl<T> WatermarkOutput for MainOutputHandle<T> {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.inner
            .borrow_mut()
            .source_output
            .emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.inner.borrow_mut().source_output.mark_idle();
    }

    fn mark_active(&mut self) {
        self.inner.borrow_mut().source_output.mark_active();
    }
}

struct StreamingReaderOutput<T> {
    source_output: SourceOutputWithWatermarks<T>,
    split_outputs: SplitLocalOutputs<T>,
}

struct SplitLocalOutputs<T> {
    inner: Rc<RefCell<SplitLocalOutputsState<T>>>,
}

impl<T> Clone for SplitLocalOutputs<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

struct SplitLocalOutputsState<T> {
    record_output: SharedDataOutput<T>,
    watermark_multiplexer: WatermarkOutputMultiplexer,
    local_outputs: HashMap<String, Rc<RefCell<SourceOutputWithWatermarks<T>>>>,
    timestamp_assigner: SharedTimestampAssigner<T>,
    watermark_update_listener: Rc<RefCell<dyn WatermarkUpdateListener>>,
    generator_factory: Rc<dyn WatermarkGeneratorFactory<T>>,
}

impl<T: 'static> SplitLocalOutputs<T> {
    fn new(
        record_output: SharedDataOutput<T>,
        watermark_output: Rc<RefCell<dyn WatermarkOutput>>,
        watermark_update_listener: Rc<RefCell<dyn WatermarkUpdateListener>>,
        timestamp_assigner: SharedTimestampAssigner<T>,
        generator_factory: Rc<dyn WatermarkGeneratorFactory<T>>,
    ) -> Self {
        let watermark_multiplexer = WatermarkOutputMultiplexer::new(Box::new(
            SharedWatermarkOutputAdapter(watermark_output),
        ));
        Self {
            inner: Rc::new(RefCell::new(SplitLocalOutputsState {
                record_output,
                watermark_multiplexer,
                local_outputs: HashMap::new(),
                timestamp_assigner,
                watermark_update_listener,
                generator_factory,
            })),
        }
    }

    fn create_output_for_split(&mut self, split_id: &str) -> Box<dyn SourceOutput<T>> {
        let existing = self.inner.borrow().local_outputs.get(split_id).cloned();
        if let Some(existing) = existing {
            return Box::new(SplitOutputHandle { inner: existing });
        }

        let mut inner = self.inner.borrow_mut();
        inner
            .watermark_multiplexer
            .register_new_output_with_listener(
                split_id,
                Rc::new(RefCell::new(SplitWatermarkListener {
                    listener: inner.watermark_update_listener.clone(),
                    split_id: split_id.to_owned(),
                })),
            );
        let on_event: SharedWatermarkOutput = Rc::new(RefCell::new(BoxedWatermarkOutput(
            inner.watermark_multiplexer.get_immediate_output(split_id),
        )));
        let periodic: SharedWatermarkOutput = Rc::new(RefCell::new(BoxedWatermarkOutput(
            inner.watermark_multiplexer.get_deferred_output(split_id),
        )));
        let output = Rc::new(RefCell::new(
            SourceOutputWithWatermarks::with_separate_outputs(
                inner.record_output.clone(),
                on_event,
                periodic,
                inner.timestamp_assigner.clone(),
                inner.generator_factory.create_watermark_generator(),
            ),
        ));
        inner
            .local_outputs
            .insert(split_id.to_owned(), output.clone());
        Box::new(SplitOutputHandle { inner: output })
    }

    fn release_output_for_split(&mut self, split_id: &str) {
        let mut inner = self.inner.borrow_mut();
        inner
            .watermark_update_listener
            .borrow_mut()
            .split_finished(split_id);
        inner.local_outputs.remove(split_id);
        inner.watermark_multiplexer.unregister_output(split_id);
    }

    fn emit_periodic_watermark(&mut self) {
        let inner = self.inner.borrow_mut();
        for output in inner.local_outputs.values() {
            output.borrow_mut().emit_periodic_watermark();
        }
        inner.watermark_multiplexer.on_periodic_emit();
    }
}

struct SplitWatermarkListener {
    listener: Rc<RefCell<dyn WatermarkUpdateListener>>,
    split_id: String,
}

impl MultiplexerWatermarkUpdateListener for SplitWatermarkListener {
    fn on_watermark_update(&mut self, watermark: i64) {
        self.listener
            .borrow_mut()
            .update_current_split_watermark(&self.split_id, watermark);
    }

    fn on_idle_update(&mut self, idle: bool) {
        self.listener
            .borrow_mut()
            .update_current_split_idle(&self.split_id, idle);
    }
}

struct SplitOutputHandle<T> {
    inner: Rc<RefCell<SourceOutputWithWatermarks<T>>>,
}

impl<T> SourceOutput<T> for SplitOutputHandle<T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.inner.borrow_mut().collect(record)
    }

    fn collect_with_timestamp(&mut self, record: T, timestamp: i64) -> io::Result<()> {
        self.inner
            .borrow_mut()
            .collect_with_timestamp(record, timestamp)
    }
}

impl<T> WatermarkOutput for SplitOutputHandle<T> {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.inner.borrow_mut().emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.inner.borrow_mut().mark_idle();
    }

    fn mark_active(&mut self) {
        self.inner.borrow_mut().mark_active();
    }
}

/// Wraps a shared watermark output as the multiplexer's owned underlying output.
///
/// `WatermarkOutputMultiplexer` owns its underlying output, but the idleness
/// manager and the main output must retain the same instance; this adapter
/// preserves that sharing.
struct SharedWatermarkOutputAdapter(Rc<RefCell<dyn WatermarkOutput>>);

impl WatermarkOutput for SharedWatermarkOutputAdapter {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.0.borrow_mut().emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.0.borrow_mut().mark_idle();
    }

    fn mark_active(&mut self) {
        self.0.borrow_mut().mark_active();
    }
}

struct BoxedWatermarkOutput(Box<dyn WatermarkOutput>);

impl WatermarkOutput for BoxedWatermarkOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.0.emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.0.mark_idle();
    }

    fn mark_active(&mut self) {
        self.0.mark_active();
    }
}

#[derive(Clone, Copy)]
enum IdlenessKind {
    Main,
    Split,
}

struct IdlenessState {
    underlying: SharedWatermarkOutput,
    main_idle: bool,
    split_idle: bool,
}

impl IdlenessState {
    fn new(underlying: SharedWatermarkOutput) -> Self {
        Self {
            underlying,
            main_idle: true,
            split_idle: true,
        }
    }

    fn mark_idle(&mut self, kind: IdlenessKind) {
        match kind {
            IdlenessKind::Main => self.main_idle = true,
            IdlenessKind::Split => self.split_idle = true,
        }
        if self.main_idle && self.split_idle {
            self.underlying.borrow_mut().mark_idle();
        }
    }

    fn mark_active(&mut self, kind: IdlenessKind) {
        match kind {
            IdlenessKind::Main => self.main_idle = false,
            IdlenessKind::Split => self.split_idle = false,
        }
        self.underlying.borrow_mut().mark_active();
    }
}

struct IdlenessAwareWatermarkOutput {
    state: Rc<RefCell<IdlenessState>>,
    kind: IdlenessKind,
}

impl WatermarkOutput for IdlenessAwareWatermarkOutput {
    fn emit_watermark(&mut self, watermark: Watermark) {
        let mut state = self.state.borrow_mut();
        match self.kind {
            IdlenessKind::Main => state.main_idle = false,
            IdlenessKind::Split => state.split_idle = false,
        }
        state.underlying.borrow_mut().emit_watermark(watermark);
    }

    fn mark_idle(&mut self) {
        self.state.borrow_mut().mark_idle(self.kind);
    }

    fn mark_active(&mut self) {
        self.state.borrow_mut().mark_active(self.kind);
    }
}

/// Flink's `NoOpTimestampsAndWatermarks`: timestamp extraction without
/// watermarking, used for batch-style execution.
pub struct NoOpTimestampsAndWatermarks<T> {
    state: Rc<RefCell<TimestampsOnlyState<T>>>,
}

struct TimestampsOnlyState<T> {
    output: Option<SharedDataOutput<T>>,
    timestamp_assigner: SharedTimestampAssigner<T>,
}

impl<T: 'static> NoOpTimestampsAndWatermarks<T> {
    pub fn new(timestamp_assigner: SharedTimestampAssigner<T>) -> Self {
        Self {
            state: Rc::new(RefCell::new(TimestampsOnlyState {
                output: None,
                timestamp_assigner,
            })),
        }
    }
}

impl<T: 'static> TimestampsAndWatermarks<T> for NoOpTimestampsAndWatermarks<T> {
    fn create_main_output(
        &mut self,
        output: SharedDataOutput<T>,
        _watermark_callback: Rc<RefCell<dyn WatermarkUpdateListener>>,
    ) -> Box<dyn ReaderOutput<T>> {
        self.state.borrow_mut().output = Some(output);
        Box::new(TimestampsOnlyHandle {
            state: self.state.clone(),
        })
    }

    fn start_periodic_watermark_emits(&mut self) {}

    fn stop_periodic_watermark_emits(&mut self) {}

    fn emit_immediate_watermark(&mut self, _wall_clock_timestamp: i64) {}
}

struct TimestampsOnlyHandle<T> {
    state: Rc<RefCell<TimestampsOnlyState<T>>>,
}

impl<T: 'static> ReaderOutput<T> for TimestampsOnlyHandle<T> {
    fn create_output_for_split(&mut self, _split_id: &str) -> Box<dyn SourceOutput<T>> {
        Box::new(TimestampsOnlyHandle {
            state: self.state.clone(),
        })
    }

    fn release_output_for_split(&mut self, _split_id: &str) {}
}

impl<T> SourceOutput<T> for TimestampsOnlyHandle<T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.collect_with_timestamp(record, koral_connector_api::eventtime::NO_TIMESTAMP)
    }

    fn collect_with_timestamp(&mut self, record: T, timestamp: i64) -> io::Result<()> {
        let state = self.state.borrow();
        let assigned = state
            .timestamp_assigner
            .borrow_mut()
            .extract_timestamp(&record, timestamp);
        let output = state
            .output
            .as_ref()
            .expect("the main output is created before records are collected");
        output
            .borrow_mut()
            .emit_record(&crate::streamrecord::StreamRecord::with_timestamp(
                record, assigned,
            ))
    }
}

impl<T> WatermarkOutput for TimestampsOnlyHandle<T> {
    fn emit_watermark(&mut self, _watermark: Watermark) {}

    fn mark_idle(&mut self) {}

    fn mark_active(&mut self) {}
}
