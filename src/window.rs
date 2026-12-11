//! Event-time windows and the aggregates computed over them.
//!
//! `GROUP BY keys, SESSION(INTERVAL '30 minutes')` (or `TUMBLE(...)`) groups rows into
//! windows by their event time. A window's aggregates use DataFusion's own
//! accumulators, so `FIRST_VALUE(x ORDER BY y) FILTER (WHERE ...)`, `ARRAY_AGG` and the
//! rest behave exactly as in DataFusion. A window is emitted once the watermark passes
//! its end. A row behind the watermark still joins a window that is open; a row whose
//! window has already been emitted is late and is dropped, as in Flink SQL. The window column is a struct `{start, end}` (`window.start`,
//! `window.end`), and an emitted row's event time is `end - 1 ms`, as in Flink.
//!
//! A later `GROUP BY` that includes a window column (for example to aggregate a
//! window's rows again after `UNNEST`) groups per window and is emitted when that
//! window is complete.

use anyhow::{Context, Result, anyhow, bail};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions, StructArray, UInt32Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::execution::SessionState;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    Accumulator, ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, SortExpr as Sort,
    Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::aggregate::LoweredAggregateBuilder;
use datafusion::prelude::SessionContext;
use indexmap::IndexMap;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

/// The type of a window column: `STRUCT<start TIMESTAMP(3), end TIMESTAMP(3)>`.
pub fn window_type() -> DataType {
    let ts = DataType::Timestamp(TimeUnit::Millisecond, None);
    DataType::Struct(Fields::from(vec![
        Field::new("start", ts.clone(), false),
        Field::new("end", ts, false),
    ]))
}

/// `SESSION(gap)` and `TUMBLE(size)` as placeholders DataFusion can plan; Koral turns a
/// GROUP BY on them into a window operator. Called anywhere else, they fail.
#[derive(Debug, PartialEq, Eq, Hash)]
struct WindowFunction {
    name: &'static str,
    signature: Signature,
}

impl ScalarUDFImpl for WindowFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(window_type())
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        datafusion::common::exec_err!("{}(...) can only be used in GROUP BY", self.name.to_uppercase())
    }
}

pub fn register(context: &SessionContext) {
    for name in ["session", "tumble"] {
        context.register_udf(ScalarUDF::from(WindowFunction {
            name,
            signature: Signature::any(1, Volatility::Volatile),
        }));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowKind {
    /// Windows of rows no more than `gap` ms apart.
    Session { gap: i64 },
    /// Fixed windows of `size` ms.
    Tumble { size: i64 },
}

/// If `expr` is `SESSION(interval)` or `TUMBLE(interval)`, the window it describes.
pub fn window_kind(expr: &Expr) -> Result<Option<WindowKind>> {
    let Expr::ScalarFunction(f) = expr else {
        return Ok(None);
    };
    let name = f.func.name();
    if name != "session" && name != "tumble" {
        return Ok(None);
    }
    let [Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(interval)), _)] = f.args.as_slice() else {
        bail!("{}(...) takes one constant INTERVAL", name.to_uppercase());
    };
    if interval.months != 0 {
        bail!(
            "{}: intervals in months have no fixed length; use days",
            name.to_uppercase()
        );
    }
    let ms = interval.days as i64 * 86_400_000 + interval.nanoseconds / 1_000_000;
    if ms <= 0 {
        bail!("{}: the interval must be positive", name.to_uppercase());
    }
    Ok(Some(if name == "session" {
        WindowKind::Session { gap: ms }
    } else {
        WindowKind::Tumble { size: ms }
    }))
}

/// Columns appended to an aggregate's input: each row's event time and its arrival
/// sequence, the ordering keys grouped `FIRST_VALUE`/`LAST_VALUE` add (SQL.md "Grouped
/// first and last values").
const EVENT_TIME: &str = crate::event_time::COLUMN;
const ARRIVAL: &str = "__koral_arrival";

/// The aggregates of one GROUP BY, as DataFusion accumulators.
pub struct Aggregates {
    funcs: Vec<Arc<AggregateFunctionExpr>>,
    /// Accumulator inputs: the arguments, then the ORDER BY expressions.
    inputs: Vec<Vec<Arc<dyn PhysicalExpr>>>,
    filters: Vec<Option<Arc<dyn PhysicalExpr>>>,
    /// The input schema with the event-time column (when the source has event time)
    /// and the arrival column appended.
    schema: SchemaRef,
    timed: bool,
    /// Per aggregate: whether adding rows in one call gives the result of adding them
    /// one at a time (see [`BATCH_INVARIANT`]).
    batchable: Vec<bool>,
    /// Whether merging an empty accumulator into each aggregate's changes nothing, so a
    /// window with no rows can be folded without merging (see `WindowAggregate::fold`).
    empty_merge_inert: bool,
    /// The arrival sequence of the next row, kept with the window state.
    next_arrival: i64,
}

/// One aggregate's evaluated inputs for a batch.
pub(crate) struct Inputs {
    pub(crate) values: Vec<ArrayRef>,
    pub(crate) filter: Option<BooleanArray>,
}

impl Aggregates {
    /// Compile a GROUP BY's aggregates. Grouped `FIRST_VALUE` and `LAST_VALUE` order by
    /// event time first; their own `ORDER BY` only breaks ties, and when every key ties,
    /// `FIRST_VALUE` keeps the first arrival and `LAST_VALUE` the latest one.
    ///
    /// Without event time (`timed` false), arrival is the only implicit order, and a grouped
    /// `FIRST_VALUE`/`LAST_VALUE` needs its own `ORDER BY` (SQL.md).
    pub fn compile(state: &SessionState, exprs: &[Expr], input: &DFSchema, timed: bool) -> Result<Self> {
        let mut extra = Vec::new();
        if timed {
            extra.push(Field::new(EVENT_TIME, DataType::Int64, false));
        }
        extra.push(Field::new(ARRIVAL, DataType::Int64, false));
        let input = input.join(&DFSchema::try_from(Schema::new(extra))?)?;
        let physical = input.as_arrow();
        let mut out = Aggregates {
            funcs: Vec::new(),
            inputs: Vec::new(),
            filters: Vec::new(),
            schema: Arc::new(physical.clone()),
            timed,
            batchable: Vec::new(),
            empty_merge_inert: true,
            next_arrival: 0,
        };
        for expr in exprs {
            let expr = crate::event_time::bind(order_by_event_time(expr, timed)?)?;
            let lowered = LoweredAggregateBuilder::new(
                &expr,
                &input,
                physical,
                state.execution_props(),
                &PhysicalPlanningContext::default(),
            )
            .build()?;
            let mut inputs = lowered.aggregate.expressions();
            inputs.extend(lowered.order_bys.iter().map(|o| o.expr.clone()));
            let name = lowered.aggregate.fun().name();
            let floats = inputs.iter().try_fold(false, |floats, e| -> Result<bool> {
                Ok(floats
                    || matches!(
                        e.data_type(&out.schema)?,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    ))
            })?;
            let batchable = BATCH_INVARIANT.contains(&name) || (matches!(name, "sum" | "avg") && !floats);
            // A float sum or average merges an empty state exactly; others (variances,
            // covariances, approximate percentiles, DISTINCT sets of floats) may rebuild
            // their state in a way that changes the last digits (a DISTINCT set is
            // rebuilt in another order).
            out.empty_merge_inert &= batchable || (matches!(name, "sum" | "avg") && !lowered.aggregate.is_distinct());
            out.batchable.push(batchable);
            out.funcs.push(lowered.aggregate);
            out.inputs.push(inputs);
            out.filters.push(lowered.filter);
        }
        Ok(out)
    }

    pub(crate) fn accumulators(&self) -> Result<Vec<Box<dyn Accumulator>>> {
        Ok(self
            .funcs
            .iter()
            .map(|f| f.create_accumulator())
            .collect::<datafusion::common::Result<_>>()?)
    }

    /// Evaluate the aggregates' inputs for rows with these event times, numbering the
    /// rows' arrival.
    pub(crate) fn evaluate_inputs(&mut self, batch: &RecordBatch, times: Option<&Int64Array>) -> Result<Vec<Inputs>> {
        let rows = batch.num_rows();
        let arrivals = Int64Array::from_iter_values(self.next_arrival..self.next_arrival + rows as i64);
        self.next_arrival += rows as i64;
        let mut columns = batch.columns().to_vec();
        if self.timed {
            let times = times.ok_or_else(|| anyhow!("aggregates ordered by event time need the rows' event times"))?;
            columns.push(Arc::new(times.clone()));
        }
        columns.push(Arc::new(arrivals));
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = &RecordBatch::try_new_with_options(self.schema.clone(), columns, &options)?;
        self.inputs
            .iter()
            .zip(&self.filters)
            .map(|(inputs, filter)| {
                let values = inputs
                    .iter()
                    .map(|e| e.evaluate(batch)?.into_array(rows))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                let filter = match filter {
                    Some(f) => Some(
                        f.evaluate(batch)?
                            .into_array(rows)?
                            .as_any()
                            .downcast_ref::<BooleanArray>()
                            .ok_or_else(|| anyhow!("FILTER condition is not a boolean"))?
                            .clone(),
                    ),
                    None => None,
                };
                Ok(Inputs { values, filter })
            })
            .collect()
    }

    /// Add rows `offset..offset + len` of one aggregate's inputs to its accumulator.
    /// A FILTER admits only rows where it is TRUE.
    pub(crate) fn update_one(acc: &mut Box<dyn Accumulator>, input: &Inputs, offset: usize, len: usize) -> Result<()> {
        let values: Vec<ArrayRef> = input.values.iter().map(|v| v.slice(offset, len)).collect();
        match &input.filter {
            None => acc.update_batch(&values)?,
            Some(f) => {
                // NULL counts as false.
                let mask = f.slice(offset, len);
                let mask = match mask.nulls() {
                    Some(_) => datafusion::arrow::compute::prep_null_mask_filter(&mask),
                    None => mask,
                };
                if mask.true_count() == 0 {
                    return Ok(());
                }
                let values = values
                    .iter()
                    .map(|v| datafusion::arrow::compute::filter(v, &mask))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                acc.update_batch(&values)?;
            }
        }
        Ok(())
    }

    /// Reorder one aggregate's inputs by `indices`.
    pub(crate) fn take_input(input: &Inputs, indices: &UInt32Array) -> Result<Inputs> {
        Ok(Inputs {
            values: input
                .values
                .iter()
                .map(|v| datafusion::arrow::compute::take(v, indices, None))
                .collect::<std::result::Result<_, _>>()?,
            filter: input
                .filter
                .as_ref()
                .map(|f| datafusion::arrow::compute::take(f, indices, None).map(|a| a.as_boolean().clone()))
                .transpose()?,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.funcs.len()
    }

    /// Aggregate `a`'s Koral-native form, if it has one ([`crate::native`]).
    pub(crate) fn native(&self, a: usize) -> Result<Option<crate::native::Native>> {
        let func = &self.funcs[a];
        let [input] = self.inputs[a].as_slice() else {
            return Ok(None);
        };
        Ok(crate::native::Native::of(
            func.fun().name(),
            func.is_distinct(),
            &input.data_type(&self.schema)?,
            func.field().data_type(),
        ))
    }

    /// Aggregate `a`'s result type.
    #[cfg(test)]
    pub(crate) fn output_type(&self, a: usize) -> DataType {
        self.funcs[a].field().data_type().clone()
    }

    /// A new accumulator for aggregate `a`.
    pub(crate) fn create(&self, a: usize) -> Result<Box<dyn Accumulator>> {
        Ok(self.funcs[a].create_accumulator()?)
    }

    /// The types of aggregate `a`'s state values.
    pub(crate) fn state_types_of(&self, a: usize) -> Result<Vec<DataType>> {
        Ok(self.funcs[a]
            .state_fields()?
            .iter()
            .map(|f| f.data_type().clone())
            .collect())
    }

    /// Aggregate `a`'s state, leaving the accumulator usable (see [`Self::state`]).
    pub(crate) fn state_one(&self, a: usize, acc: &mut Box<dyn Accumulator>) -> Result<Vec<ScalarValue>> {
        let state = acc.state()?;
        let arrays = state
            .iter()
            .map(|v| v.to_array())
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        let mut rebuilt = self.create(a)?;
        rebuilt.merge_batch(&arrays)?;
        *acc = rebuilt;
        Ok(state)
    }

    /// Merge `from` into `into`, both accumulators of aggregate `a`.
    pub(crate) fn merge_one(
        &self,
        a: usize,
        into: &mut Box<dyn Accumulator>,
        from: &mut Box<dyn Accumulator>,
    ) -> Result<()> {
        let arrays = self
            .state_one(a, from)?
            .iter()
            .map(|v| v.to_array())
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        into.merge_batch(&arrays)?;
        Ok(())
    }

    /// Aggregate `a`'s accumulator restored from its state.
    pub(crate) fn restore_one(&self, a: usize, state: &[ScalarValue]) -> Result<Box<dyn Accumulator>> {
        let arrays = state
            .iter()
            .map(|v| v.to_array())
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        let mut acc = self.create(a)?;
        acc.merge_batch(&arrays)?;
        Ok(acc)
    }

    pub(crate) fn next_arrival(&self) -> i64 {
        self.next_arrival
    }

    pub(crate) fn resume_arrivals(&mut self, next: i64) {
        self.next_arrival = next;
    }

    fn merge(into: &mut [Box<dyn Accumulator>], from: &mut [Box<dyn Accumulator>]) -> Result<()> {
        for (a, b) in into.iter_mut().zip(from.iter_mut()) {
            let state = b
                .state()?
                .iter()
                .map(|v| v.to_array())
                .collect::<datafusion::common::Result<Vec<_>>>()?;
            a.merge_batch(&state)?;
        }
        Ok(())
    }

    pub(crate) fn values(accumulators: &mut [Box<dyn Accumulator>]) -> Result<Vec<ScalarValue>> {
        Ok(accumulators
            .iter_mut()
            .map(|a| a.evaluate())
            .collect::<datafusion::common::Result<_>>()?)
    }

    /// The accumulators' states, to checkpoint them. DataFusion lets `state()` give up
    /// an accumulator's contents (`COUNT(DISTINCT)` of strings, `STRING_AGG`), so each
    /// accumulator is rebuilt from the state it returned and stays usable.
    pub(crate) fn state(&self, accumulators: &mut [Box<dyn Accumulator>]) -> Result<Vec<ScalarValue>> {
        let mut out = Vec::new();
        for (acc, func) in accumulators.iter_mut().zip(&self.funcs) {
            let state = acc.state()?;
            let arrays = state
                .iter()
                .map(|v| v.to_array())
                .collect::<datafusion::common::Result<Vec<_>>>()?;
            let mut rebuilt = func.create_accumulator()?;
            rebuilt.merge_batch(&arrays)?;
            *acc = rebuilt;
            out.extend(state);
        }
        Ok(out)
    }

    /// Accumulators restored from states written by [`Self::state`].
    pub(crate) fn restore(&self, state: &[ScalarValue]) -> Result<Vec<Box<dyn Accumulator>>> {
        let mut accumulators = self.accumulators()?;
        let mut at = 0;
        for (acc, func) in accumulators.iter_mut().zip(&self.funcs) {
            let n = func.state_fields()?.len();
            let arrays = state[at..at + n]
                .iter()
                .map(|v| v.to_array())
                .collect::<datafusion::common::Result<Vec<_>>>()?;
            acc.merge_batch(&arrays)?;
            at += n;
        }
        Ok(accumulators)
    }
}

/// Put event time (when there is one) first and arrival last in a grouped
/// `FIRST_VALUE`/`LAST_VALUE`'s order.
fn order_by_event_time(expr: &Expr, timed: bool) -> Result<Expr> {
    Ok(match expr {
        Expr::Alias(alias) => order_by_event_time(&alias.expr, timed)?.alias(alias.name.clone()),
        Expr::AggregateFunction(f) if matches!(f.func.name(), "first_value" | "last_value") => {
            if !timed && f.params.order_by.is_empty() {
                bail!(
                    "{}(...) needs ORDER BY on a source without WATERMARK FOR, which would otherwise order it by event time",
                    f.func.name().to_uppercase()
                );
            }
            let mut f = f.clone();
            let column = |name| Expr::Column(datafusion::common::Column::from_name(name));
            let mut order = Vec::new();
            if timed {
                order.push(Sort::new(column(EVENT_TIME), true, false));
            }
            order.append(&mut f.params.order_by);
            order.push(Sort::new(column(ARRIVAL), true, false));
            f.params.order_by = order;
            Expr::AggregateFunction(f)
        }
        other => other.clone(),
    })
}

struct Open {
    start: i64,
    /// Exclusive end.
    end: i64,
    accumulators: Vec<Box<dyn Accumulator>>,
}

/// `GROUP BY keys, SESSION(...)` or `TUMBLE(...)`.
pub struct WindowAggregate {
    kind: WindowKind,
    keys: Vec<Arc<dyn PhysicalExpr>>,
    /// Where the window column goes among the GROUP BY outputs.
    window_at: usize,
    aggregates: Aggregates,
    schema: SchemaRef,
    open: IndexMap<Vec<ScalarValue>, Vec<Open>>,
    /// No open window ends before this, so a lower watermark closes nothing.
    earliest_end: i64,
    /// Row format of the keys, made when the first batch arrives.
    converter: Option<RowConverter>,
}

/// An open window while a run of rows is added. Its rows not yet given to the
/// accumulators wait in `pending`, in input order, and `accumulators` is `None` until
/// something needs them, so a run costs one update per window, not one per row. The
/// window's rows, in the order a row-at-a-time add would hold them, are `accumulators`'s
/// then `pending`.
struct Building {
    start: i64,
    end: i64,
    accumulators: Option<Accumulators>,
    pending: Vec<u32>,
    /// Where `pending` went in the run's reordered inputs, once they are made.
    span: Option<Range<usize>>,
}

impl Building {
    fn has_rows(&self) -> bool {
        self.accumulators.is_some() || !self.pending.is_empty()
    }
}

type Accumulators = Vec<Box<dyn Accumulator>>;

/// A batch's evaluated keys and aggregate inputs.
pub struct Prepared {
    keys: Vec<ArrayRef>,
    /// The keys in row format, to group rows by key.
    key_rows: Rows,
    inputs: Vec<Inputs>,
    times: Int64Array,
    /// Where each row's window ends (exclusive).
    ends: Vec<i64>,
}

impl Prepared {
    /// Where row `row`'s window ends (exclusive).
    pub fn end(&self, row: usize) -> i64 {
        self.ends[row]
    }
}

fn prepare(
    keys: &[Arc<dyn PhysicalExpr>],
    converter: &mut Option<RowConverter>,
    aggregates: &mut Aggregates,
    batch: &RecordBatch,
    times: &Int64Array,
) -> Result<Prepared> {
    // Keys are compiled with the event times appended (see the pipeline's compile).
    let keys = evaluate_keys(keys, &crate::event_time::batch_with(batch, times)?)?;
    if converter.is_none() {
        let fields = keys.iter().map(|k| SortField::new(k.data_type().clone())).collect();
        *converter = Some(RowConverter::new(fields)?);
    }
    let key_rows = converter.as_ref().expect("set above").convert_columns(&keys)?;
    Ok(Prepared {
        keys,
        key_rows,
        inputs: aggregates.evaluate_inputs(batch, Some(times))?,
        times: times.clone(),
        ends: Vec::new(),
    })
}

/// A run of rows grouped by key.
pub(crate) struct Grouped {
    /// Each group's first row, in order of first appearance.
    pub(crate) firsts: Vec<usize>,
    /// The run's rows grouped by group, in input order within each (a counting sort).
    pub(crate) order: Vec<u32>,
    /// Group `g`'s rows are `order[offsets[g]..offsets[g + 1]]`.
    pub(crate) offsets: Vec<usize>,
    /// Each row of the run's group, in run order.
    pub(crate) group_of: Vec<u32>,
}

/// Group a run's rows by key (a counting sort).
pub(crate) fn group_rows(rows: &Rows, run: Range<usize>) -> Grouped {
    let mut numbers: HashMap<datafusion::arrow::row::Row<'_>, u32, foldhash::fast::RandomState> = HashMap::default();
    let mut group_of = Vec::with_capacity(run.len());
    let mut firsts = Vec::new();
    for r in run.clone() {
        let next = numbers.len() as u32;
        let g = *numbers.entry(rows.row(r)).or_insert_with(|| {
            firsts.push(r);
            next
        });
        group_of.push(g);
    }
    let groups = firsts.len();
    let mut offsets = vec![0usize; groups + 1];
    for &g in &group_of {
        offsets[g as usize + 1] += 1;
    }
    for g in 0..groups {
        offsets[g + 1] += offsets[g];
    }
    let mut fill = offsets.clone();
    let mut order = vec![0u32; run.len()];
    for (r, &g) in run.zip(&group_of) {
        order[fill[g as usize]] = r as u32;
        fill[g as usize] += 1;
    }
    Grouped {
        firsts,
        order,
        offsets,
        group_of,
    }
}

/// Aggregates whose result does not depend on how rows are split into update calls,
/// whatever their input type. Any other aggregate is fed one row at a time: a sum of
/// floats depends on the order of its additions, an approximate percentile on how its
/// digest was fed, and so on, and a window's result must not depend on how rows were
/// batched.
const BATCH_INVARIANT: &[&str] = &[
    "count",
    "min",
    "max",
    "first_value",
    "last_value",
    "array_agg",
    "string_agg",
    "bool_and",
    "bool_or",
    "bit_and",
    "bit_or",
    "bit_xor",
    "median",
    "nth_value",
];

/// Add rows `offset..offset + len` of aggregate `a`'s inputs, with the result of adding
/// them one at a time: one call where the aggregate is batchable, otherwise one call per
/// row.
fn update_in_order(
    aggregates: &Aggregates,
    a: usize,
    acc: &mut Box<dyn Accumulator>,
    input: &Inputs,
    offset: usize,
    len: usize,
) -> Result<()> {
    if aggregates.batchable[a] {
        return Aggregates::update_one(acc, input, offset, len);
    }
    for row in offset..offset + len {
        Aggregates::update_one(acc, input, row, 1)?;
    }
    Ok(())
}

/// Add `rows` of the evaluated inputs to `accumulators`, in order.
fn update_rows(
    aggregates: &Aggregates,
    accumulators: &mut [Box<dyn Accumulator>],
    inputs: &[Inputs],
    rows: &[u32],
) -> Result<()> {
    let indices = UInt32Array::from(rows.to_vec());
    for (a, (acc, input)) in accumulators.iter_mut().zip(inputs).enumerate() {
        update_in_order(
            aggregates,
            a,
            acc,
            &Aggregates::take_input(input, &indices)?,
            0,
            rows.len(),
        )?;
    }
    Ok(())
}

/// A GROUP BY that includes a window column.
pub struct WindowGroupBy {
    keys: Vec<Arc<dyn PhysicalExpr>>,
    /// Which key is the window column.
    window_key: usize,
    aggregates: Aggregates,
    schema: SchemaRef,
    /// Per group key: the window's end and the aggregates.
    groups: IndexMap<Vec<ScalarValue>, (i64, Accumulators)>,
    /// No group's window ends before this, so a lower watermark closes nothing.
    earliest_end: i64,
    /// Row format of the keys, made when the first batch arrives.
    converter: Option<RowConverter>,
}

fn key_of(arrays: &[ArrayRef], row: usize) -> Result<Vec<ScalarValue>> {
    Ok(arrays
        .iter()
        .map(|a| ScalarValue::try_from_array(a, row))
        .collect::<datafusion::common::Result<_>>()?)
}

fn evaluate_keys(keys: &[Arc<dyn PhysicalExpr>], batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
    Ok(keys
        .iter()
        .map(|k| k.evaluate(batch)?.into_array(batch.num_rows()))
        .collect::<datafusion::common::Result<_>>()?)
}

fn window_value(start: i64, end: i64) -> ScalarValue {
    let fields = match window_type() {
        DataType::Struct(f) => f,
        _ => unreachable!(),
    };
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(datafusion::arrow::array::TimestampMillisecondArray::from(vec![start])),
        Arc::new(datafusion::arrow::array::TimestampMillisecondArray::from(vec![end])),
    ];
    ScalarValue::Struct(Arc::new(StructArray::new(fields, arrays, None)))
}

fn window_end(value: &ScalarValue) -> Result<i64> {
    let ScalarValue::Struct(s) = value else {
        bail!("window column is not a window");
    };
    match ScalarValue::try_from_array(s.column(1), 0)? {
        ScalarValue::TimestampMillisecond(Some(end), _) => Ok(end),
        _ => bail!("window has no end"),
    }
}

/// Build output rows: one per (group values, aggregate values), with times.
fn output(schema: &SchemaRef, rows: Vec<Vec<ScalarValue>>, times: Vec<i64>) -> Result<(RecordBatch, Int64Array)> {
    let columns = (0..schema.fields().len())
        .map(|c| {
            let values = rows.iter().map(|r| r[c].clone());
            let array = ScalarValue::iter_to_array(values)?;
            // DataFusion's output type may differ in nullability or list field naming.
            Ok(datafusion::arrow::compute::cast(&array, schema.field(c).data_type())?)
        })
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let nullable = Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>(),
    ));
    Ok((
        RecordBatch::try_new_with_options(nullable, columns, &options)?,
        Int64Array::from(times),
    ))
}

impl WindowAggregate {
    /// The arrival sequence of the next row, stored with the window state.
    pub fn next_arrival(&self) -> i64 {
        self.aggregates.next_arrival
    }

    pub fn resume_arrivals(&mut self, next: i64) {
        self.aggregates.next_arrival = next;
    }

    pub fn new(
        kind: WindowKind,
        keys: Vec<Arc<dyn PhysicalExpr>>,
        window_at: usize,
        aggregates: Aggregates,
        schema: SchemaRef,
    ) -> Self {
        WindowAggregate {
            kind,
            keys,
            window_at,
            aggregates,
            schema,
            open: IndexMap::new(),
            earliest_end: i64::MAX,
            converter: None,
        }
    }

    /// Evaluate a batch's keys and aggregate inputs, before its rows are added.
    pub fn prepare(&mut self, batch: &RecordBatch, times: &Int64Array) -> Result<Prepared> {
        let mut prepared = prepare(&self.keys, &mut self.converter, &mut self.aggregates, batch, times)?;
        prepared.ends = (0..times.len()).map(|r| self.window_of(times.value(r)).1).collect();
        Ok(prepared)
    }

    /// The window (start, exclusive end) a row at event time `time` would form.
    fn window_of(&self, time: i64) -> (i64, i64) {
        match self.kind {
            WindowKind::Session { gap } => (time, time.saturating_add(gap)),
            WindowKind::Tumble { size } => {
                let start = time - time.rem_euclid(size);
                (start, start + size)
            }
        }
    }

    /// Add the prepared rows `run`, each judged against the watermark in `judged` at its
    /// own index, with the same result as adding them one at a time in order. Returns
    /// how many were late and dropped.
    ///
    /// A key's windows depend only on the key's own rows, so each key's rows are placed
    /// in input order, merging sessions as they would be one at a time, and each window
    /// then takes its rows in one update.
    pub fn add_run(&mut self, prepared: &Prepared, run: Range<usize>, judged: &[i64]) -> Result<usize> {
        let grouped = group_rows(&prepared.key_rows, run);
        let mut late = 0;
        let mut earliest_end = self.earliest_end;
        // Per key: its windows, and (for a key new to `open`) where its first kept row is.
        let mut keys = Vec::with_capacity(grouped.firsts.len());
        let mut windows_of = Vec::with_capacity(grouped.firsts.len());
        for (g, &first) in grouped.firsts.iter().enumerate() {
            let key = key_of(&prepared.keys, first)?;
            let existing = self.open.get_index_of(&key);
            let mut windows: Vec<Building> = match existing {
                Some(at) => std::mem::take(self.open.get_index_mut(at).expect("just found").1)
                    .into_iter()
                    .map(|w| Building {
                        start: w.start,
                        end: w.end,
                        accumulators: Some(w.accumulators),
                        pending: Vec::new(),
                        span: None,
                    })
                    .collect(),
                None => Vec::new(),
            };
            let mut first_kept = None;
            for &row in &grouped.order[grouped.offsets[g]..grouped.offsets[g + 1]] {
                let row = row as usize;
                let (start, end) = self.window_of(prepared.times.value(row));
                // As in Flink, a row is late only when the window it would belong to has
                // already closed: its own window has ended and it joins no open window
                // (open windows have not ended, as closed ones are emitted when the
                // watermark moves).
                let joins_open = windows.iter().any(|w| w.start < end && start < w.end);
                if end - 1 <= judged[row] && !joins_open {
                    late += 1;
                    continue;
                }
                first_kept.get_or_insert(row);
                // As one row at a time, the earliest end counts each row's merged window.
                earliest_end = earliest_end.min(self.place(&mut windows, prepared, start, end, row as u32)?);
            }
            keys.push((key, existing, first_kept));
            windows_of.push(windows);
        }
        // Give each window its rows: one pass over all of them per aggregate.
        let mut order = Vec::new();
        for windows in &mut windows_of {
            for w in windows.iter_mut().filter(|w| !w.pending.is_empty()) {
                w.span = Some(order.len()..order.len() + w.pending.len());
                order.append(&mut w.pending);
            }
        }
        let indices = UInt32Array::from(order);
        let inputs = prepared
            .inputs
            .iter()
            .map(|input| Aggregates::take_input(input, &indices))
            .collect::<Result<Vec<_>>>()?;
        let mut fresh = Vec::new();
        for ((key, existing, first_kept), windows) in keys.into_iter().zip(windows_of) {
            let mut open = Vec::with_capacity(windows.len());
            for w in windows {
                let mut accumulators = match w.accumulators {
                    Some(a) => a,
                    None => self.aggregates.accumulators()?,
                };
                if let Some(span) = w.span {
                    for (a, (acc, input)) in accumulators.iter_mut().zip(&inputs).enumerate() {
                        update_in_order(&self.aggregates, a, acc, input, span.start, span.len())?;
                    }
                }
                open.push(Open {
                    start: w.start,
                    end: w.end,
                    accumulators,
                });
            }
            match existing {
                Some(at) => *self.open.get_index_mut(at).expect("kept").1 = open,
                None if first_kept.is_some() => fresh.push((first_kept, key, open)),
                None => {}
            }
        }
        self.earliest_end = earliest_end;
        // A key enters `open` where its first kept row would have put it.
        fresh.sort_by_key(|(first_kept, ..)| *first_kept);
        for (_, key, open) in fresh {
            self.open.insert(key, open);
        }
        Ok(late)
    }

    /// Place row `row`, whose window is `start..end`, among a key's windows as one
    /// row-at-a-time add does: the windows it overlaps merge with it (and with each
    /// other as the merged window grows), and it joins the merged window last.
    fn place(&self, windows: &mut Vec<Building>, prepared: &Prepared, start: i64, end: i64, row: u32) -> Result<i64> {
        let mut window = Building {
            start,
            end,
            accumulators: None,
            pending: Vec::new(),
            span: None,
        };
        let mut i = 0;
        while i < windows.len() {
            let w = &windows[i];
            if w.start < window.end && window.start < w.end {
                let other = windows.remove(i);
                // Fold the later window into the earlier one, so rows stay in order for
                // FIRST_VALUE/LAST_VALUE without ORDER BY.
                let (first, second) = if other.start <= window.start {
                    (other, window)
                } else {
                    (window, other)
                };
                window = self.fold(first, second, prepared)?;
            } else {
                i += 1;
            }
        }
        window.pending.push(row);
        let merged_end = window.end;
        windows.push(window);
        windows.sort_by_key(|w| w.start);
        Ok(merged_end)
    }

    /// A window's accumulators, with its waiting rows added.
    fn settle(&self, window: Building, prepared: &Prepared) -> Result<Accumulators> {
        let mut accumulators = match window.accumulators {
            Some(a) => a,
            None => self.aggregates.accumulators()?,
        };
        update_rows(&self.aggregates, &mut accumulators, &prepared.inputs, &window.pending)?;
        Ok(accumulators)
    }

    /// Fold `second` into `first`: the rows of `first`, then those of `second`.
    fn fold(&self, mut first: Building, mut second: Building, prepared: &Prepared) -> Result<Building> {
        let start = first.start.min(second.start);
        let end = first.end.max(second.end);
        // A window with no rows is the new row's, which is empty until the row is added.
        // Folding it merges an empty accumulator, which for some aggregates changes the
        // state a little; where it changes nothing, the merge is skipped.
        if self.aggregates.empty_merge_inert {
            if !second.has_rows() {
                first.start = start;
                first.end = end;
                return Ok(first);
            }
            if !first.has_rows() {
                second.start = start;
                second.end = end;
                return Ok(second);
            }
        }
        // Each side's accumulators take its waiting rows, then they merge, as when each
        // side was added to one row at a time.
        let mut into = self.settle(first, prepared)?;
        let mut from = self.settle(second, prepared)?;
        Aggregates::merge(&mut into, &mut from)?;
        Ok(Building {
            start,
            end,
            accumulators: Some(into),
            pending: Vec::new(),
            span: None,
        })
    }

    /// The lowest watermark that may close a window.
    pub fn next_close(&self) -> i64 {
        self.earliest_end.saturating_sub(1)
    }

    /// Emit the windows whose end the watermark has reached.
    pub fn flush(&mut self, watermark: i64) -> Result<Option<(RecordBatch, Int64Array)>> {
        if self.earliest_end - 1 > watermark {
            return Ok(None);
        }
        let mut closed: Vec<(i64, Vec<ScalarValue>)> = Vec::new();
        for (key, windows) in self.open.iter_mut() {
            let mut keep = Vec::new();
            for mut w in windows.drain(..) {
                if w.end - 1 <= watermark {
                    let mut row = key.clone();
                    row.insert(self.window_at, window_value(w.start, w.end));
                    row.extend(Aggregates::values(&mut w.accumulators)?);
                    closed.push((w.end, row));
                } else {
                    keep.push(w);
                }
            }
            *windows = keep;
        }
        self.open.retain(|_, w| !w.is_empty());
        self.earliest_end = self.open.values().flatten().map(|w| w.end).min().unwrap_or(i64::MAX);
        if closed.is_empty() {
            return Ok(None);
        }
        // Emit in window-end order; ties keep the order keys first appeared.
        closed.sort_by_key(|(end, _)| *end);
        let times = closed.iter().map(|(end, _)| end - 1).collect();
        Ok(Some(output(
            &self.schema,
            closed.into_iter().map(|(_, r)| r).collect(),
            times,
        )?))
    }

    /// The open windows, to checkpoint them.
    pub fn snapshot(&mut self) -> Result<Vec<Vec<ScalarValue>>> {
        let mut rows = Vec::new();
        for (key, windows) in self.open.iter_mut() {
            for w in windows.iter_mut() {
                let mut row = key.clone();
                row.push(ScalarValue::Int64(Some(w.start)));
                row.push(ScalarValue::Int64(Some(w.end)));
                row.extend(self.aggregates.state(&mut w.accumulators)?);
                rows.push(row);
            }
        }
        Ok(rows)
    }

    pub fn restore(&mut self, rows: Vec<Vec<ScalarValue>>) -> Result<()> {
        let n = self.keys.len();
        for row in rows {
            let key = row[..n].to_vec();
            let (ScalarValue::Int64(Some(start)), ScalarValue::Int64(Some(end))) = (&row[n], &row[n + 1]) else {
                bail!("bad window state");
            };
            let accumulators = self.aggregates.restore(&row[n + 2..])?;
            self.earliest_end = self.earliest_end.min(*end);
            self.open.entry(key).or_default().push(Open {
                start: *start,
                end: *end,
                accumulators,
            });
        }
        Ok(())
    }
}

impl WindowGroupBy {
    /// The arrival sequence of the next row, stored with the window state.
    pub fn next_arrival(&self) -> i64 {
        self.aggregates.next_arrival
    }

    pub fn resume_arrivals(&mut self, next: i64) {
        self.aggregates.next_arrival = next;
    }

    pub fn new(keys: Vec<Arc<dyn PhysicalExpr>>, window_key: usize, aggregates: Aggregates, schema: SchemaRef) -> Self {
        WindowGroupBy {
            keys,
            window_key,
            aggregates,
            schema,
            groups: IndexMap::new(),
            earliest_end: i64::MAX,
            converter: None,
        }
    }

    /// Evaluate a batch's keys and aggregate inputs, before its rows are added.
    pub fn prepare(&mut self, batch: &RecordBatch, times: &Int64Array) -> Result<Prepared> {
        let mut prepared = prepare(&self.keys, &mut self.converter, &mut self.aggregates, batch, times)?;
        let ends = (0..batch.num_rows())
            .map(|r| {
                let value = ScalarValue::try_from_array(&prepared.keys[self.window_key], r)?;
                if value.is_null() {
                    bail!("a GROUP BY window column is NULL");
                }
                window_end(&value)
            })
            .collect::<Result<Vec<_>>>()?;
        prepared.ends = ends;
        Ok(prepared)
    }

    /// Add the prepared rows `run`: each group's rows in one update, in input order.
    pub fn add_run(&mut self, prepared: &Prepared, run: Range<usize>) -> Result<()> {
        let grouped = group_rows(&prepared.key_rows, run);
        let mut ids = Vec::with_capacity(grouped.firsts.len());
        for &first in &grouped.firsts {
            let key = key_of(&prepared.keys, first)?;
            let end = prepared.end(first);
            let id = match self.groups.get_index_of(&key) {
                Some(id) => id,
                None => {
                    self.earliest_end = self.earliest_end.min(end);
                    self.groups.insert_full(key, (end, self.aggregates.accumulators()?)).0
                }
            };
            ids.push(id);
        }
        let indices = UInt32Array::from(grouped.order);
        for (a, input) in prepared.inputs.iter().enumerate() {
            let input = Aggregates::take_input(input, &indices)?;
            for (g, &id) in ids.iter().enumerate() {
                let (_, accumulators) = self.groups.get_index_mut(id).expect("added above").1;
                let (offset, len) = (grouped.offsets[g], grouped.offsets[g + 1] - grouped.offsets[g]);
                update_in_order(&self.aggregates, a, &mut accumulators[a], &input, offset, len)?;
            }
        }
        Ok(())
    }

    /// The lowest watermark that may close a window.
    pub fn next_close(&self) -> i64 {
        self.earliest_end.saturating_sub(1)
    }

    pub fn flush(&mut self, watermark: i64) -> Result<Option<(RecordBatch, Int64Array)>> {
        if self.earliest_end - 1 > watermark {
            return Ok(None);
        }
        let mut rows = Vec::new();
        let mut times = Vec::new();
        let mut keep = IndexMap::new();
        for (key, (end, mut accumulators)) in std::mem::take(&mut self.groups) {
            if end - 1 <= watermark {
                let mut row = key;
                row.extend(Aggregates::values(&mut accumulators)?);
                rows.push(row);
                times.push(end - 1);
            } else {
                keep.insert(key, (end, accumulators));
            }
        }
        self.groups = keep;
        self.earliest_end = self.groups.values().map(|(end, _)| *end).min().unwrap_or(i64::MAX);
        if rows.is_empty() {
            return Ok(None);
        }
        Ok(Some(output(&self.schema, rows, times)?))
    }

    pub fn snapshot(&mut self) -> Result<Vec<Vec<ScalarValue>>> {
        let mut rows = Vec::new();
        for (key, (end, accumulators)) in self.groups.iter_mut() {
            let mut row = key.clone();
            row.push(ScalarValue::Int64(Some(*end)));
            row.extend(self.aggregates.state(accumulators)?);
            rows.push(row);
        }
        Ok(rows)
    }

    pub fn restore(&mut self, rows: Vec<Vec<ScalarValue>>) -> Result<()> {
        let n = self.keys.len();
        for row in rows {
            let ScalarValue::Int64(Some(end)) = &row[n] else {
                bail!("bad window state");
            };
            let accumulators = self.aggregates.restore(&row[n + 1..])?;
            self.earliest_end = self.earliest_end.min(*end);
            self.groups.insert(row[..n].to_vec(), (*end, accumulators));
        }
        Ok(())
    }
}

/// Encode rows of values (all rows the same shape) with Arrow IPC.
pub fn encode_rows(rows: &[Vec<ScalarValue>]) -> Result<Vec<u8>> {
    let Some(first) = rows.first() else {
        return Ok(Vec::new());
    };
    let columns = (0..first.len())
        .map(|c| Ok(ScalarValue::iter_to_array(rows.iter().map(|r| r[c].clone()))?))
        .collect::<Result<Vec<ArrayRef>>>()?;
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .enumerate()
            .map(|(i, a)| Field::new(format!("c{i}"), a.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    let mut out = Vec::new();
    let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut out, &schema)?;
    writer.write(&batch)?;
    writer.finish()?;
    drop(writer);
    Ok(out)
}

pub fn decode_rows(bytes: &[u8]) -> Result<Vec<Vec<ScalarValue>>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(bytes, None).context("read window state")?;
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch?;
        for r in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|c| ScalarValue::try_from_array(c, r))
                    .collect::<datafusion::common::Result<_>>()?,
            );
        }
    }
    Ok(rows)
}
