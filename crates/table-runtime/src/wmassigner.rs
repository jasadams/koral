//! The watermark assigner operator: Flink's `WatermarkAssignerOperator`
//! (`flink-table-runtime`, `StreamExecWatermarkAssigner`), which assigns watermarks from the
//! `WATERMARK FOR` expression of a table whose source has no watermark push-down.
//!
//! How the Java maps:
//!
//! - `GeneratedWatermarkGenerator` is the native [`Evaluator`] of the plan's expression; it yields
//!   the watermark in milliseconds (`TimestampData.getMillisecond`), or nothing for a NULL.
//! - An element is a [`Change`]: each row image of each transition (a before image included, as
//!   Flink's `-U` and `-D` rows pass the generator too) is checked for a NULL rowtime
//!   (`RowTime field should not be null`) and feeds the generator; the change is forwarded as it
//!   came, and the record keeps its timestamp (the operator calls `output.collect(element)`).
//! - `currentWatermark` and `lastWatermark` start at 0 ("watermark and timestamp should start from
//!   0"), the periodic timer is the runtime's processing-time service, and upstream watermarks are
//!   ignored apart from the end-of-input `MAX_WATERMARK` (`processWatermark`).
//! - Idleness (`table.exec.source.idle-timeout`) marks the output IDLE when no element arrived
//!   for the timeout and ACTIVE again with the next element; the watermark status of the input is
//!   forwarded and remembered.
//! - `finish` emits `MAX_WATERMARK`.
//!
//! Not ported: `PausableRelativeClock`, which pauses the idleness clock while the task is
//! backpressured (the runtime has no backpressure listener yet; idleness is measured on the
//! processing-time clock, as Flink's does when the task is not backpressured), and the metrics.

use crate::eval::{CompileError, EvalError, Evaluator, Row};
use crate::value::Value;
use arrow_schema::{DataType, TimeUnit};
use koral_connector_api::eventtime::Watermark;
use koral_connector_api::processing_time::ProcessingTimeCallback;
use koral_plan::WatermarkAssignerNode;
use koral_runtime::graph::{ChainingStrategy, ElementType, StreamOperatorFactory};
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    AbstractStreamOperator, Input, OperatorError, Output, StreamOperator, StreamOperatorParameters,
    StreamOperatorStateHandler,
};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::tasks::{
    CreatedOperator, ErasedInput, ErasedOutput, OperatorFactoryContext, chaining_output,
};
use koral_runtime::watermarkstatus::WatermarkStatus;
use koral_types::Change;
use std::cell::{Cell, RefCell};
use std::rc::Rc;

/// `pipeline.auto-watermark-interval`'s default, in milliseconds (`PipelineOptions`).
pub const DEFAULT_AUTO_WATERMARK_INTERVAL_MILLIS: u64 = 200;

/// Flink's `WatermarkAssignerOperator.calculateProcessingTimeTimerInterval`.
pub fn calculate_processing_time_timer_interval(watermark_interval: i64, idle_timeout: i64) -> i64 {
    assert!(watermark_interval > 0 || idle_timeout > 0);
    if watermark_interval <= 0 {
        return idle_timeout;
    }
    if idle_timeout <= 0 {
        return watermark_interval;
    }
    let smaller = watermark_interval.min(idle_timeout);
    let larger = watermark_interval.max(idle_timeout);
    // If one of the intervals is 5x smaller, just pick the smaller one. Otherwise pick an interval
    // 5x smaller than the smaller one (Flink: "good enough").
    let timer_interval = if smaller.saturating_mul(5) < larger {
        smaller
    } else {
        smaller / 5
    };
    timer_interval.max(1)
}

/// The part of the operator the timer callback shares.
struct State {
    output: Rc<RefCell<dyn Output<Change>>>,
    service: Rc<dyn ProcessingTimeService>,
    idle_timeout: i64,
    watermark_interval: i64,
    timer_interval: i64,
    current_watermark: i64,
    last_watermark: i64,
    last_watermark_periodic_emit_time: i64,
    time_since_last_idle_check: i64,
    current_status: WatermarkStatus,
    processed_elements: i64,
    last_idle_check_processed_elements: i64,
}

impl State {
    fn idleness_enabled(&self) -> bool {
        self.idle_timeout > 0
    }

    fn advance_watermark(&mut self) -> Result<(), OperatorError> {
        if self.current_watermark > self.last_watermark {
            self.last_watermark = self.current_watermark;
            self.output
                .borrow_mut()
                .emit_watermark(Watermark::new(self.current_watermark))?;
        }
        Ok(())
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.current_status = status;
        self.output.borrow_mut().emit_watermark_status(status)
    }
}

/// Flink's `onProcessingTime`, registered again for the next interval.
struct Timer {
    state: Rc<RefCell<State>>,
}

impl Timer {
    fn fire(&self) -> Result<(), OperatorError> {
        let mut state = self.state.borrow_mut();
        let now = state.service.get_current_processing_time();
        // The input activity clock of Flink is paused during backpressure; here it is the
        // processing-time clock.
        let input_activity_now = now;
        if state.watermark_interval > 0
            && state.last_watermark_periodic_emit_time + state.watermark_interval <= now
        {
            state.last_watermark_periodic_emit_time = now;
            state.advance_watermark()?;
        }
        if state.processed_elements != state.last_idle_check_processed_elements {
            state.time_since_last_idle_check = input_activity_now;
            state.last_idle_check_processed_elements = state.processed_elements;
        }
        if state.idleness_enabled()
            && state.current_status == WatermarkStatus::ACTIVE
            && state.time_since_last_idle_check + state.idle_timeout <= input_activity_now
        {
            state.emit_watermark_status(WatermarkStatus::IDLE)?;
        }
        // Register the next timer.
        let next = Timer {
            state: Rc::clone(&self.state),
        };
        let at = now + state.timer_interval;
        let service = Rc::clone(&state.service);
        drop(state);
        service.register_timer(at, Box::new(next));
        Ok(())
    }
}

impl ProcessingTimeCallback for Timer {
    /// A failure in a timer fails the task: Flink's `onProcessingTime` throws, and the runtime's
    /// timer service (like every `ProcessingTimeCallback` of this port) turns a panic of the
    /// callback into the task's failure.
    fn on_processing_time(&mut self, _timestamp: i64) {
        if let Err(error) = self.fire() {
            panic!("the watermark assigner's timer failed: {error}");
        }
    }
}

/// The watermark of a row in milliseconds, or `None` for a NULL (Flink's generator returns a
/// null `Long`).
fn millis(value: &Value) -> Result<Option<i64>, EvalError> {
    Ok(match value {
        Value::Null => None,
        // The precision of a watermark expression is 0 to 3: seconds or milliseconds.
        Value::Timestamp(v) => Some(*v),
        _ => {
            return Err(EvalError::Internal(
                "a watermark expression is not a timestamp".into(),
            ));
        }
    })
}

pub struct WatermarkAssignerOperator {
    base: AbstractStreamOperator<Change>,
    rowtime_index: usize,
    seconds: bool,
    generator: Evaluator,
    state: Rc<RefCell<State>>,
}

impl WatermarkAssignerOperator {
    pub fn new(
        parameters: StreamOperatorParameters<Change>,
        node: &WatermarkAssignerNode,
        watermark_interval_millis: u64,
    ) -> Result<Self, CompileError> {
        let base = AbstractStreamOperator::new(parameters);
        let service = base.processing_time_service().cloned().ok_or_else(|| {
            CompileError("a watermark assigner needs a processing-time service".into())
        })?;
        let seconds = match node.expression().data_type() {
            DataType::Timestamp(TimeUnit::Second, None) => true,
            DataType::Timestamp(TimeUnit::Millisecond, None) => false,
            other => {
                return Err(CompileError(format!(
                    "a watermark expression of type {other}"
                )));
            }
        };
        let watermark_interval = i64::try_from(watermark_interval_millis)
            .map_err(|_| CompileError("the watermark interval is out of range".into()))?;
        let idle_timeout = i64::try_from(node.idle_timeout_millis())
            .map_err(|_| CompileError("the idle timeout is out of range".into()))?;
        let state = State {
            output: Rc::clone(base.output()),
            service,
            idle_timeout,
            watermark_interval,
            timer_interval: 0,
            // "watermark and timestamp should start from 0"
            current_watermark: 0,
            last_watermark: 0,
            last_watermark_periodic_emit_time: 0,
            time_since_last_idle_check: 0,
            current_status: WatermarkStatus::ACTIVE,
            processed_elements: 0,
            last_idle_check_processed_elements: -1,
        };
        Ok(Self {
            base,
            rowtime_index: node.rowtime_index(),
            seconds,
            generator: Evaluator::new(node.expression())?,
            state: Rc::new(RefCell::new(state)),
        })
    }
}

impl StreamOperator for WatermarkAssignerOperator {
    fn operator_id(&self) -> OperatorId {
        self.base.operator_id()
    }

    fn state_handler_slot(&mut self) -> &mut Option<StreamOperatorStateHandler> {
        self.base.state_handler_slot()
    }

    fn open(&mut self) -> Result<(), OperatorError> {
        let mut state = self.state.borrow_mut();
        // `open`: "watermark and timestamp should start from 0", and the clocks start now.
        state.current_watermark = 0;
        let now = state.service.get_current_processing_time();
        state.last_watermark_periodic_emit_time = now;
        state.time_since_last_idle_check = now;
        if state.watermark_interval > 0 || state.idle_timeout > 0 {
            state.timer_interval = calculate_processing_time_timer_interval(
                state.watermark_interval,
                state.idle_timeout,
            );
            let at = now + state.timer_interval;
            let service = Rc::clone(&state.service);
            drop(state);
            service.register_timer(
                at,
                Box::new(Timer {
                    state: Rc::clone(&self.state),
                }),
            );
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<(), OperatorError> {
        // All records have been processed: emit a final watermark.
        self.process_watermark(Watermark::MAX_WATERMARK)
    }
}

impl Input<Change> for WatermarkAssignerOperator {
    fn process_element(&mut self, element: &StreamRecord<Change>) -> Result<(), OperatorError> {
        let change = element.value();
        {
            let mut state = self.state.borrow_mut();
            state.processed_elements = state.processed_elements.wrapping_add(1);
            if state.idleness_enabled() && state.current_status == WatermarkStatus::IDLE {
                // Mark the channel active.
                state.emit_watermark_status(WatermarkStatus::ACTIVE)?;
            }
        }
        let batch = change.values();
        let mut highest: Option<i64> = None;
        for transition in &change.change().transitions {
            for image in [&transition.before, &transition.after]
                .into_iter()
                .flatten()
            {
                let row = Row {
                    batch,
                    index: image.value.row,
                };
                if batch.column(self.rowtime_index).is_null(image.value.row) {
                    return Err("RowTime field should not be null, please convert it to a non-null long value."
                        .into());
                }
                if let Some(value) = millis(&self.generator.eval(&row)?)? {
                    let value = if self.seconds {
                        value.saturating_mul(1_000)
                    } else {
                        value
                    };
                    highest = Some(highest.map_or(value, |h| h.max(value)));
                }
            }
        }
        {
            let mut state = self.state.borrow_mut();
            if let Some(watermark) = highest {
                state.current_watermark = state.current_watermark.max(watermark);
            }
        }
        // Forward the element, then eagerly emit the watermark to avoid a periodic timer that is
        // not called under load (current_wm - last_wm > interval).
        self.base.output().borrow_mut().collect(element)?;
        let mut state = self.state.borrow_mut();
        if state.current_watermark - state.last_watermark > state.watermark_interval {
            state.advance_watermark()?;
        }
        Ok(())
    }

    /// Upstream watermarks are ignored (the generator alone makes them), except the end-of-input
    /// `MAX_WATERMARK`, which is forwarded so that downstream progress is not blocked.
    fn process_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        let mut state = self.state.borrow_mut();
        if mark.timestamp() == i64::MAX && state.current_watermark != i64::MAX {
            if state.idleness_enabled() && state.current_status == WatermarkStatus::IDLE {
                // Mark the channel active.
                state.emit_watermark_status(WatermarkStatus::ACTIVE)?;
            }
            state.current_watermark = i64::MAX;
            state.output.borrow_mut().emit_watermark(mark)?;
        }
        Ok(())
    }

    fn process_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.state.borrow_mut().emit_watermark_status(status)
    }
}

/// The factory of the watermark assigner operator.
pub struct WatermarkAssignerOperatorFactory {
    node: WatermarkAssignerNode,
    watermark_interval_millis: u64,
    chaining_strategy: ChainingStrategy,
}

impl WatermarkAssignerOperatorFactory {
    /// Checks that the expression can be evaluated, so that a job that cannot run is refused when
    /// it is translated.
    pub fn new(
        node: &WatermarkAssignerNode,
        watermark_interval_millis: u64,
    ) -> Result<Self, CompileError> {
        Evaluator::new(node.expression())?;
        Ok(Self {
            node: node.clone(),
            watermark_interval_millis,
            chaining_strategy: ChainingStrategy::DEFAULT,
        })
    }
}

impl StreamOperatorFactory for WatermarkAssignerOperatorFactory {
    fn chaining_strategy(&self) -> ChainingStrategy {
        self.chaining_strategy
    }

    fn set_chaining_strategy(&mut self, strategy: ChainingStrategy) {
        self.chaining_strategy = strategy;
    }

    fn input_type(&self) -> Option<ElementType> {
        Some(ElementType::of::<Change>())
    }

    fn output_type(&self) -> ElementType {
        ElementType::of::<Change>()
    }

    fn create_output(
        &self,
        inputs: &[ErasedInput],
        counter: Option<Rc<Cell<u64>>>,
    ) -> Result<ErasedOutput, OperatorError> {
        chaining_output::<Change>(inputs, counter)
    }

    fn create_stream_operator(
        &self,
        context: &OperatorFactoryContext<'_>,
        output: ErasedOutput,
    ) -> Result<CreatedOperator, OperatorError> {
        let operator = Rc::new(RefCell::new(WatermarkAssignerOperator::new(
            context.parameters::<Change>(&output)?,
            &self.node,
            self.watermark_interval_millis,
        )?));
        Ok(CreatedOperator::one_input::<Change, _>(operator))
    }
}
