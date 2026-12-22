//! Event-time windows and the aggregates computed over them.
//!
//! `GROUP BY keys, SESSION(INTERVAL '30 minutes')` (or `TUMBLE(...)`) groups rows into
//! windows by their event time. A window's aggregates use DataFusion's own
//! accumulators, so `FIRST_VALUE(x ORDER BY y) FILTER (WHERE ...)`, `ARRAY_AGG` and the
//! rest behave exactly as in DataFusion, except a `DISTINCT` float `SUM`, `AVG` or
//! variance and `ARRAY_AGG`/`STRING_AGG(DISTINCT ...)` without an `ORDER BY`, which
//! combine their values in a fixed order
//! ([`crate::distinct`]) so a restart or a merge cannot change them. A window is emitted
//! once the watermark passes
//! its end. A row behind the watermark still joins a window that is open; a row whose
//! window has already been emitted is late and is dropped, as in Flink SQL. The window column is a struct `{start, end}` (`window.start`,
//! `window.end`), and an emitted row's event time is `end - 1 ms`, as in Flink.
//!
//! A window's open state is a row of its operator's table, one per key, held in memory
//! only while in use ([`crate::cache`], with `GROUP BY`'s capacity) and written back at each
//! checkpoint. When each window closes is a timer ([`crate::timers`]); windows close in
//! (end time, key group, key) order, and a restart loads no window.
//!
//! A later `GROUP BY` that includes a window column (for example to aggregate a
//! window's rows again after `UNNEST`) groups per window and is emitted when that
//! window is complete.

use crate::cache::KeyedCache;
use crate::group::CACHE_GROUPS;
use crate::keygroup::{MAX_KEY_GROUPS, key_group_of_encoded};
use crate::state::{self, StateStore};
use crate::timers::{DueReader, Timer, Timers};
use anyhow::{Result, anyhow, bail, ensure};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListArray, RecordBatch, RecordBatchOptions, StructArray,
    UInt32Array, new_null_array,
};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::compute::kernels::sort::{SortColumn, SortOptions, lexsort_to_indices};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::execution::SessionState;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    Accumulator, ColumnarValue, DistinctHandling, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    SortExpr as Sort, Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::aggregate::LoweredAggregateBuilder;
use datafusion::prelude::SessionContext;
use std::collections::{BTreeSet, HashMap};
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;

/// The version of the stored window format, kept with the checkpoint: state in another
/// format is refused, not misread. 1: open windows by key, under their key group and key
/// hash with the full key in the value, in a ranged table (earlier versions kept every
/// open window in one value, with no marker). 2: no per-key serial, because windows that
/// close together are ordered by key group and key (see [`crate::timers`]).
pub const STATE_FORMAT: &str = "2";

/// How many timers one read of the timers takes when a whole step is taken.
const STEP_READ: usize = 10_000;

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

/// What ordering [`order_rows`] gave an aggregate, for the stored definition: `arrived`
/// refuses state written before it; `nth_ordered` describes state KOR-71 already wrote.
#[derive(Default, Clone, Copy)]
struct Ordering {
    /// It now takes its rows in arrival order without being asked to (a collection or
    /// `NTH_VALUE` without an `ORDER BY`), so its state holds arrival numbers.
    arrived: bool,
    /// It is a `NTH_VALUE` with an `ORDER BY` of its own, whose state has held the arrival
    /// number last since KOR-71: state written then is still read.
    nth_ordered: bool,
}

/// The ordering a `NTH_VALUE` accumulator needs its rows in: the positions of its
/// `ORDER BY` values among its inputs, how they sort, and the rows it can still need.
struct SortedInput {
    /// Where the first `ORDER BY` value is among the aggregate's inputs.
    first: usize,
    options: Vec<SortOptions>,
    /// `NTH_VALUE`'s `n`: it only ever returns the first `n` rows in order, or the last
    /// `abs(n)` for a negative `n`, so no more need be kept after a merge.
    keep: KeepRows,
}

struct KeepRows {
    rows: usize,
    /// A negative `n` counts from the end.
    from_end: bool,
}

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
    /// Per aggregate: whether its result is in the order its rows were added (a
    /// collection or `NTH_VALUE`), so a rolling range's kept combination must not be
    /// appended to as rows arrive (see [`Self::combination_batchable`]).
    order_sensitive: Vec<bool>,
    /// Per aggregate: the order its rows must be added in when its accumulator takes
    /// them sorted (a `NTH_VALUE`, always ordered by its own `ORDER BY` then arrival).
    sorted: Vec<Option<SortedInput>>,
    /// Whether any aggregate takes its rows in arrival order without being asked to
    /// ([`order_rows`]): its state holds their arrival numbers, so state stored before
    /// that is refused (see `pipeline`'s stored definition).
    arrival_ordered: bool,
    /// Whether any `NTH_VALUE` has an `ORDER BY` of its own, whose ordering state has held
    /// the arrival number since KOR-71 (state stored before that is refused too).
    nth_ordered: bool,
    /// Per aggregate: Koral's fixed-order accumulator for a `DISTINCT` aggregate whose
    /// result depends on the order its values are combined in ([`crate::distinct`]).
    ordered: Vec<Option<crate::distinct::Spec>>,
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
            order_sensitive: Vec::new(),
            sorted: Vec::new(),
            arrival_ordered: false,
            nth_ordered: false,
            ordered: Vec::new(),
            empty_merge_inert: true,
            next_arrival: 0,
        };
        for expr in exprs {
            let (expr, ordering) = order_rows(expr, timed)?;
            out.arrival_ordered |= ordering.arrived;
            out.nth_ordered |= ordering.nth_ordered;
            let expr = crate::event_time::bind(expr)?;
            let lowered = LoweredAggregateBuilder::new(
                &expr,
                &input,
                physical,
                state.execution_props(),
                &PhysicalPlanningContext::default(),
            )
            .build()?;
            let name = lowered.aggregate.fun().name();
            // An accumulator that does not implement DISTINCT either returns the
            // non-distinct answer (APPROX_PERCENTILE_CONT) or fails when its first row
            // arrives (STDDEV, COVAR_*, CORR, REGR_*, APPROX_MEDIAN, NTH_VALUE). DataFusion
            // says which; refuse every one before the job runs rather than pretend
            // (AGENTS.md).
            if lowered.aggregate.is_distinct()
                && lowered.aggregate.fun().distinct_handling() == DistinctHandling::Unsupported
            {
                bail!(
                    "{}(DISTINCT ...) is not supported: it cannot compute a distinct result",
                    name.to_uppercase()
                );
            }
            // DataFusion leaves the first and last values at DistinctHandling::Sensitive
            // although their accumulators never read DISTINCT. Deduplicating the rows first
            // would remove one of two rows with the same value, and which one survives is
            // unspecified, so either the first or the last row in Koral's order (event time
            // first when the source declares it, then its own ORDER BY and arrival) can be
            // the one dropped. Refuse both rather than return a row deduplication would not
            // have picked. ANY_VALUE needs no refusal: any of the values is a valid answer,
            // deduplicated or not.
            if matches!(name, "first_value" | "last_value") && lowered.aggregate.is_distinct() {
                bail!(
                    "{}(DISTINCT ...) is not supported: it cannot compute a distinct result",
                    name.to_uppercase()
                );
            }
            let arguments = lowered.aggregate.expressions();
            let order_bys = &lowered.order_bys;
            let sorted = if name == "nth_value" {
                // DataFusion's NTH_VALUE accumulator only takes a literal n; refuse
                // anything else before the job runs rather than fail when the first rows
                // arrive.
                let keep = keep_rows(&arguments)?;
                // Its accumulator keeps the first (or last) n rows it is given, so its
                // rows must arrive in its ordering's order (its own, then arrival): Koral
                // sorts each update, and merges states as DataFusion merges one sorted
                // partition per partition.
                Some(SortedInput {
                    first: arguments.len(),
                    options: order_bys.iter().map(|order| order.options).collect(),
                    keep,
                })
            } else {
                None
            };
            // DataFusion's distinct collection only orders its values when its ORDER BY is
            // the value itself; anything else fails when the first batch arrives, so
            // refuse it before the job runs.
            if lowered.aggregate.is_distinct()
                && matches!(name, "array_agg" | "string_agg")
                && !order_bys.is_empty()
                && !(order_bys.len() == 1 && order_bys[0].expr.eq(&arguments[0]))
            {
                bail!(
                    "{}: with DISTINCT, ORDER BY must be the argument itself",
                    name.to_uppercase()
                );
            }
            // A STRING_AGG delimiter is a literal, as DataFusion requires; a computed one
            // otherwise fails when the first batch arrives.
            let delimiter = if name == "string_agg" {
                match arguments
                    .get(1)
                    .and_then(|argument| argument.downcast_ref::<datafusion::physical_expr::expressions::Literal>())
                {
                    // DataFusion takes a NULL literal as the empty delimiter.
                    Some(literal) => match literal.value() {
                        ScalarValue::Null => Some(String::new()),
                        value => match value.try_as_str() {
                            Some(delimiter) => Some(delimiter.unwrap_or_default().to_string()),
                            None => bail!("STRING_AGG's delimiter must be a string literal"),
                        },
                    },
                    None => bail!("STRING_AGG's delimiter must be a string literal"),
                }
            } else {
                None
            };
            // A DISTINCT aggregate whose values' order matters is combined in a fixed
            // order so a restart cannot change it.
            let ordered = match arguments.first() {
                Some(argument) => crate::distinct::Spec::of(
                    name,
                    lowered.aggregate.is_distinct(),
                    &argument.data_type(&out.schema)?,
                    !order_bys.is_empty(),
                    lowered.aggregate.ignore_nulls(),
                    delimiter.as_deref(),
                )?,
                None => None,
            };
            let mut inputs = arguments;
            inputs.extend(order_bys.iter().map(|order| order.expr.clone()));
            let floats = inputs.iter().try_fold(false, |floats, e| -> Result<bool> {
                Ok(floats
                    || matches!(
                        e.data_type(&out.schema)?,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    ))
            })?;
            let batchable = BATCH_INVARIANT.contains(&name) || (matches!(name, "sum" | "avg") && !floats);
            // A collection's (or NTH_VALUE's) elements are in the order its rows were
            // added, so a rolling range's combination cannot be appended to as rows
            // arrive: it is rebuilt from its panes, in clock order (an ordered variant's
            // ties would otherwise follow the order of the batches). FIRST_VALUE and
            // LAST_VALUE are not here: their ordering ends with the unique arrival
            // number (order_by_event_time), so merging buckets in any order agrees.
            let order_sensitive = matches!(name, "array_agg" | "string_agg" | "nth_value");
            // A float sum or average merges an empty state exactly; others (variances,
            // covariances, approximate percentiles) may rebuild their state in a way that
            // changes the last digits. A DISTINCT aggregate Koral keeps in a fixed order
            // merges an empty state without changing anything.
            out.empty_merge_inert &=
                batchable || ordered.is_some() || (matches!(name, "sum" | "avg") && !lowered.aggregate.is_distinct());
            out.batchable.push(batchable);
            out.order_sensitive.push(order_sensitive);
            out.sorted.push(sorted);
            out.ordered.push(ordered);
            out.funcs.push(lowered.aggregate);
            out.inputs.push(inputs);
            out.filters.push(lowered.filter);
        }
        Ok(out)
    }

    pub(crate) fn accumulators(&self) -> Result<Vec<Box<dyn Accumulator>>> {
        (0..self.len()).map(|a| self.create(a)).collect()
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

    /// Whether aggregate `a` gives the same result however its rows are split into update
    /// calls (see [`BATCH_INVARIANT`]).
    pub(crate) fn batchable(&self, a: usize) -> bool {
        self.batchable[a]
    }

    /// Whether a rolling range may add rows to the combination it keeps for aggregate `a`
    /// as they arrive: only when the result does not depend on the order rows were added
    /// in, which a collection or `NTH_VALUE` does (see [`Self::order_sensitive`]).
    pub(crate) fn combination_batchable(&self, a: usize) -> bool {
        self.batchable[a] && !self.order_sensitive[a]
    }

    /// Whether a collection or `NTH_VALUE` here takes its rows in arrival order without
    /// an `ORDER BY`: its stored state holds their arrival numbers, so state written
    /// before that ordering is refused.
    pub(crate) fn arrival_ordered(&self) -> bool {
        self.arrival_ordered
    }

    /// Whether a `NTH_VALUE` here has an `ORDER BY` of its own, whose state has held the
    /// arrival number last since KOR-71.
    pub(crate) fn nth_ordered(&self) -> bool {
        self.nth_ordered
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

    /// A new accumulator for aggregate `a`: Koral's fixed-order one for a `DISTINCT`
    /// aggregate whose combination order matters, DataFusion's otherwise.
    pub(crate) fn create(&self, a: usize) -> Result<Box<dyn Accumulator>> {
        Ok(match &self.ordered[a] {
            Some(ordered) => Box::new(ordered.accumulator()),
            None => self.funcs[a].create_accumulator()?,
        })
    }

    /// The types of every aggregate's state values, in order.
    pub(crate) fn all_state_types(&self) -> Result<Vec<DataType>> {
        let mut types = Vec::new();
        for a in 0..self.len() {
            types.extend(self.state_types_of(a)?);
        }
        Ok(types)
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
        self.trim(a, into)
    }

    /// Cut aggregate `a` back to the rows its result can still need after a merge: a
    /// sorted `NTH_VALUE` keeps the first `n` rows in order, or the last for a negative
    /// `n`, so its state does not grow with each update or walk. Its state is already in
    /// the ordering's order: DataFusion merges partial states with `merge_ordered_arrays`,
    /// and every run Koral adds is sorted first (`update_sorted`).
    fn trim(&self, a: usize, acc: &mut Box<dyn Accumulator>) -> Result<()> {
        let Some(SortedInput { keep, .. }) = &self.sorted[a] else {
            return Ok(());
        };
        let state = acc.state()?;
        let trimmed = state
            .into_iter()
            .map(|value| trim_state_list(value, keep))
            .collect::<Result<Vec<_>>>()?;
        *acc = self.restore_one(a, &trimmed)?;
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

    fn merge(&self, into: &mut [Box<dyn Accumulator>], from: &mut [Box<dyn Accumulator>]) -> Result<()> {
        for (a, (into, from)) in into.iter_mut().zip(from.iter_mut()).enumerate() {
            let state = from
                .state()?
                .iter()
                .map(|v| v.to_array())
                .collect::<datafusion::common::Result<Vec<_>>>()?;
            into.merge_batch(&state)?;
            self.trim(a, into)?;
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
        for (a, acc) in accumulators.iter_mut().enumerate() {
            let state = acc.state()?;
            let arrays = state
                .iter()
                .map(|v| v.to_array())
                .collect::<datafusion::common::Result<Vec<_>>>()?;
            let mut rebuilt = self.create(a)?;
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

/// The order a grouped selector or collection takes its rows in. Grouped
/// `FIRST_VALUE`/`LAST_VALUE` order by event time first and arrival last (SQL.md "Grouped
/// first and last values"); `NTH_VALUE` with an `ORDER BY` gets the arrival number last,
/// so the ties its ordering leaves keep arrival order; and `NTH_VALUE`, `ARRAY_AGG` and
/// `STRING_AGG` without an `ORDER BY` take their rows in arrival order, the order the rows
/// arrived in (their `DISTINCT` forms keep the values' own order instead).
///
/// Returns the expression and what ordering it gave it ([`Ordering`]), which the stored
/// definition records: an aggregate that gained the arrival numbers refuses state written
/// before them, while KOR-71's ordered `NTH_VALUE` keeps the marker it already had (see
/// `pipeline`).
fn order_rows(expr: &Expr, timed: bool) -> Result<(Expr, Ordering)> {
    let column = || Expr::Column(datafusion::common::Column::from_name(ARRIVAL));
    Ok(match expr {
        Expr::Alias(alias) => {
            let (expr, ordering) = order_rows(&alias.expr, timed)?;
            (expr.alias(alias.name.clone()), ordering)
        }
        Expr::AggregateFunction(f) if matches!(f.func.name(), "first_value" | "last_value") => {
            if !timed && f.params.order_by.is_empty() {
                bail!(
                    "{}(...) needs ORDER BY on a source without WATERMARK FOR, which would otherwise order it by event time",
                    f.func.name().to_uppercase()
                );
            }
            let mut f = f.clone();
            let mut order = Vec::new();
            if timed {
                order.push(Sort::new(
                    Expr::Column(datafusion::common::Column::from_name(EVENT_TIME)),
                    true,
                    false,
                ));
            }
            order.append(&mut f.params.order_by);
            order.push(Sort::new(column(), true, false));
            f.params.order_by = order;
            (Expr::AggregateFunction(f), Ordering::default())
        }
        Expr::AggregateFunction(f) if f.func.name() == "nth_value" => {
            // Its accumulator keeps the first (or last) n rows it is given, so its rows
            // must arrive in its ordering's order: Koral sorts each update and merges
            // sorted states.
            let mut f = f.clone();
            let ordering = if f.params.order_by.is_empty() {
                Ordering {
                    arrived: true,
                    nth_ordered: false,
                }
            } else {
                Ordering {
                    arrived: false,
                    nth_ordered: true,
                }
            };
            f.params.order_by.push(Sort::new(column(), true, false));
            (Expr::AggregateFunction(f), ordering)
        }
        Expr::AggregateFunction(f)
            if matches!(f.func.name(), "array_agg" | "string_agg")
                && !f.params.distinct
                && f.params.order_by.is_empty() =>
        {
            // A collection without an ORDER BY lists its rows in arrival order. (A
            // DISTINCT one keeps its values in a fixed order or DataFusion's, so its rows
            // are not added in arrival order.)
            let mut f = f.clone();
            f.params.order_by.push(Sort::new(column(), true, false));
            (
                Expr::AggregateFunction(f),
                Ordering {
                    arrived: true,
                    nth_ordered: false,
                },
            )
        }
        other => (other.clone(), Ordering::default()),
    })
}

/// `NTH_VALUE`'s `n`, as the rows its accumulator can still need. It must be a non-zero
/// integer constant, which DataFusion's accumulator also requires; refusing it here makes
/// the job fail before it runs, not when its first rows arrive.
fn keep_rows(arguments: &[Arc<dyn PhysicalExpr>]) -> Result<KeepRows> {
    let literal = arguments
        .get(1)
        .and_then(|argument| argument.downcast_ref::<datafusion::physical_expr::expressions::Literal>());
    let Some(ScalarValue::Int64(Some(n))) = literal.map(|literal| literal.value()) else {
        bail!("NTH_VALUE's n must be a constant integer");
    };
    if *n == 0 {
        bail!("NTH_VALUE's n must not be 0");
    }
    Ok(KeepRows {
        rows: usize::try_from(n.unsigned_abs()).unwrap_or(usize::MAX),
        from_end: *n < 0,
    })
}

/// One field of a sorted `NTH_VALUE`'s state, cut to the `keep` rows it can still need:
/// its state is a list of the values, and a list of their ordering values.
fn trim_state_list(value: ScalarValue, keep: &KeepRows) -> Result<ScalarValue> {
    let ScalarValue::List(list) = value else {
        bail!("NTH_VALUE's state is not a list");
    };
    let (start, len) = {
        let offsets = list.value_offsets();
        (offsets[0] as usize, offsets[1] as usize - offsets[0] as usize)
    };
    let rows = len.min(keep.rows);
    let first = if keep.from_end { start + len - rows } else { start };
    let values = list.values().slice(first, rows);
    let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, rows as i32]));
    let DataType::List(field) = list.data_type() else {
        bail!("NTH_VALUE's state is not a list");
    };
    let list = ListArray::new(field.clone(), offsets, values, None);
    Ok(ScalarValue::List(Arc::new(list)))
}

struct Open {
    start: i64,
    /// Exclusive end.
    end: i64,
    accumulators: Vec<Box<dyn Accumulator>>,
}

/// A key's open windows, in start order (they are disjoint).
struct KeyWindows {
    /// The key's values.
    key: Vec<ScalarValue>,
    windows: Vec<Open>,
}

/// The latest window end a watermark closes: a window closes once the watermark passes
/// `end - 1 ms`, its rows' last instant ([`WindowAggregate::next_close`]).
fn closing(watermark: i64) -> i64 {
    watermark.saturating_add(1)
}

/// `GROUP BY keys, SESSION(...)` or `TUMBLE(...)`.
pub struct WindowAggregate {
    kind: WindowKind,
    keys: Vec<Arc<dyn PhysicalExpr>>,
    /// Where the window column goes among the GROUP BY outputs.
    window_at: usize,
    aggregates: Aggregates,
    schema: SchemaRef,
    /// The keys whose windows are in memory, by encoded key, and those changed since the
    /// last checkpoint: opened, changed or closed. A checkpoint writes exactly these.
    cache: KeyedCache<Vec<u8>, KeyWindows>,
    /// When each open window closes, in fjall (made when first needed, for the table the
    /// windows are stored in).
    timers: Option<Timers>,
    /// The bytes of the deletes written for closed windows since the last checkpoint.
    deleted_bytes: u64,
    /// Row format of the keys, made when the first batch arrives.
    converter: Option<RowConverter>,
    /// The types of its keys, in key order, to encode a closed window's key from its values.
    key_types: Vec<DataType>,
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

/// A window (or window group) the watermark closed: its row's key columns and the
/// accumulators to evaluate, waiting until the input batch's closes are known so they can
/// be evaluated and emitted together.
pub struct Closed {
    end: i64,
    /// The window's start, for a window aggregate (a window group's row carries it).
    start: Option<i64>,
    row: Vec<ScalarValue>,
    accumulators: Accumulators,
}

impl Closed {
    /// Its key values, with the window's value among them at the operator's window column.
    pub fn row(&self) -> &[ScalarValue] {
        &self.row
    }
}

/// A closed window's emitted row: its key values, its window, and its aggregates' values.
fn emitted_row(window: &mut Closed) -> Result<Vec<ScalarValue>> {
    let mut row = window.row.clone();
    row.extend(Aggregates::values(&mut window.accumulators)?);
    Ok(row)
}

/// The rows `closed` emit, evaluated without taking them, so a step can read their keys
/// before it runs them.
pub(crate) fn emitted_rows(schema: &SchemaRef, closed: &mut [Closed]) -> Result<(RecordBatch, Int64Array)> {
    let rows = closed.iter_mut().map(emitted_row).collect::<Result<Vec<_>>>()?;
    let times = closed.iter().map(|window| window.end - 1).collect::<Vec<_>>();
    output(schema, rows, times)
}

/// Evaluate closed windows' accumulators and emit their rows, in the order given.
fn emit_closed(schema: &SchemaRef, mut closed: Vec<Closed>) -> Result<Option<(RecordBatch, Int64Array)>> {
    if closed.is_empty() {
        return Ok(None);
    }
    Ok(Some(emitted_rows(schema, &mut closed)?))
}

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
/// them one at a time: sorted and merged where its accumulator takes them in order (a
/// `NTH_VALUE`), one call where the aggregate is batchable, otherwise one call per row.
pub(crate) fn update_in_order(
    aggregates: &Aggregates,
    a: usize,
    acc: &mut Box<dyn Accumulator>,
    input: &Inputs,
    offset: usize,
    len: usize,
) -> Result<()> {
    if aggregates.sorted[a].is_some() {
        return update_sorted(aggregates, a, acc, input, offset, len);
    }
    if aggregates.batchable[a] {
        return Aggregates::update_one(acc, input, offset, len);
    }
    for row in offset..offset + len {
        Aggregates::update_one(acc, input, row, 1)?;
    }
    Ok(())
}

/// Add rows `offset..offset + len` of aggregate `a`, whose accumulator takes its rows
/// already sorted: sort this run by its ordering values (the arrival number last breaks
/// ties), then merge its partial state as DataFusion merges one partition per sort, so a
/// window's rows can arrive in any number of batches.
fn update_sorted(
    aggregates: &Aggregates,
    a: usize,
    acc: &mut Box<dyn Accumulator>,
    input: &Inputs,
    offset: usize,
    len: usize,
) -> Result<()> {
    let Some(sorted) = &aggregates.sorted[a] else {
        unreachable!("update_sorted is only called for a sorted aggregate")
    };
    if len == 0 {
        return Ok(());
    }
    let run = Inputs {
        values: input.values.iter().map(|value| value.slice(offset, len)).collect(),
        filter: input.filter.as_ref().map(|filter| filter.slice(offset, len)),
    };
    let columns: Vec<SortColumn> = sorted
        .options
        .iter()
        .enumerate()
        .map(|(i, options)| SortColumn {
            values: run.values[sorted.first + i].clone(),
            options: Some(*options),
        })
        .collect();
    let indices = lexsort_to_indices(&columns, None)?;
    let sorted_run = Aggregates::take_input(&run, &indices)?;
    let mut partial = aggregates.create(a)?;
    Aggregates::update_one(&mut partial, &sorted_run, 0, len)?;
    aggregates.merge_one(a, acc, &mut partial)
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

/// A GROUP BY over a window column's group: its key, its window's end and its aggregates.
struct GroupState {
    /// The group's key values, with the window among them.
    key: Vec<ScalarValue>,
    end: i64,
    accumulators: Accumulators,
}

/// A GROUP BY that includes a window column.
pub struct WindowGroupBy {
    keys: Vec<Arc<dyn PhysicalExpr>>,
    /// Which key is the window column.
    window_key: usize,
    aggregates: Aggregates,
    schema: SchemaRef,
    /// The groups in memory, by encoded key, and those changed since the last
    /// checkpoint: opened, changed or closed.
    cache: KeyedCache<Vec<u8>, GroupState>,
    /// When each open group closes, in fjall (made when first needed).
    timers: Option<Timers>,
    /// The bytes of the deletes written for closed windows since the last checkpoint.
    deleted_bytes: u64,
    /// Row format of the keys, made when the first batch arrives.
    converter: Option<RowConverter>,
    /// The types of its keys, in key order, to encode a closed window's key from its values.
    key_types: Vec<DataType>,
}

/// Each closed window's key in Arrow's row format, in the key types of the operator that
/// closed it, so a step can order its keys before it evaluates them.
pub fn key_rows(key_types: &[DataType], closed: &[Closed]) -> Result<Vec<crate::group::Key>> {
    let rows: Vec<Vec<ScalarValue>> = closed.iter().map(|window| window.row.clone()).collect();
    encode_key_rows(key_types, &rows)
}

/// Rows of key values (each with `types.len()` columns, in the key's order) as columns of
/// the key types they are read as.
pub(crate) fn key_columns(types: &[DataType], rows: &[Vec<ScalarValue>]) -> Result<Vec<ArrayRef>> {
    let Some(first) = rows.first() else {
        return Ok(Vec::new());
    };
    if first.len() != types.len() {
        bail!("a key has {} columns, not {}", first.len(), types.len());
    }
    (0..types.len())
        .map(|c| {
            let array = ScalarValue::iter_to_array(rows.iter().map(|row| row[c].clone()))?;
            Ok(cast(&array, &types[c])?)
        })
        .collect()
}

/// Rows of key values (each with `types.len()` columns, in the key's order) in Arrow's row
/// format, in the key types they are read as.
pub(crate) fn encode_key_rows(types: &[DataType], rows: &[Vec<ScalarValue>]) -> Result<Vec<crate::group::Key>> {
    let columns = key_columns(types, rows)?;
    let converter = RowConverter::new(types.iter().cloned().map(SortField::new).collect())?;
    let encoded = converter.convert_columns(&columns)?;
    Ok((0..encoded.num_rows())
        .map(|r| crate::group::Key::from(encoded.row(r).data()))
        .collect())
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

/// The input column a physical expression is, if it is one unchanged.
pub(crate) fn column_index(expr: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    expr.downcast_ref::<datafusion::physical_expr::expressions::Column>()
        .map(|column| column.index())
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
        key_types: Vec<DataType>,
    ) -> Self {
        WindowAggregate {
            kind,
            keys,
            window_at,
            aggregates,
            schema,
            cache: KeyedCache::new(CACHE_GROUPS),
            timers: None,
            deleted_bytes: 0,
            converter: None,
            key_types,
        }
    }

    /// The types of its keys, in key order.
    pub fn key_types(&self) -> &[DataType] {
        &self.key_types
    }

    /// Its output schema: the keys (with the window among them) and the aggregates.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Its key expressions over its input rows, in key order.
    pub fn keys(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.keys
    }

    /// A batch of the key values its rows would emit, in its output key order (the window
    /// at `window_at` is a null of its type; a key read from it is refused elsewhere).
    pub fn key_batch(&self, batch: &RecordBatch, times: Option<&Int64Array>) -> Result<RecordBatch> {
        let eval = match times {
            Some(times) => crate::event_time::batch_with(batch, times)?,
            None => batch.clone(),
        };
        let n = batch.num_rows();
        let mut columns = Vec::with_capacity(self.key_types.len());
        let mut keys = self.keys.iter();
        for j in 0..self.key_types.len() {
            if j == self.window_at {
                columns.push(new_null_array(&self.key_types[j], n));
            } else {
                let key = keys.next().expect("one key per non-window position");
                let value = key.evaluate(&eval)?.into_array(n)?;
                columns.push(cast(&value, &self.key_types[j])?);
            }
        }
        let fields = self.schema.fields()[..self.key_types.len()].to_vec();
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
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
    pub fn add_run(
        &mut self,
        prepared: &Prepared,
        run: Range<usize>,
        judged: &[i64],
        store: &mut StateStore,
        table: &str,
    ) -> Result<usize> {
        self.cache.begin_batch();
        let grouped = group_rows(&prepared.key_rows, run);
        let mut late = 0;
        // Each key's values and encoding, and its windows in memory (loading the keys that
        // are not, in one read).
        let mut keys = Vec::with_capacity(grouped.firsts.len());
        for &first in &grouped.firsts {
            let key = key_of(&prepared.keys, first)?;
            let encoded = state::encode(&key)?;
            keys.push((key, encoded));
        }
        let ids = self.load(keys.iter().map(|(key, encoded)| (key, encoded)), store, table)?;
        // Per key: its windows, and where its first kept row is.
        let mut windows_of = Vec::with_capacity(grouped.firsts.len());
        let mut state_of = Vec::with_capacity(grouped.firsts.len());
        for (g, existing) in ids.into_iter().enumerate() {
            // The ends its windows close at now, to keep the timers whose end does not
            // change (a tumbling window keeps its end, so nothing moves).
            let mut old_ends: Vec<i64> = Vec::new();
            let mut windows: Vec<Building> = match existing {
                Some(id) => {
                    let old = std::mem::take(&mut self.cache.get_mut(id).windows);
                    old_ends = old.iter().map(|w| w.end).collect();
                    old.into_iter()
                        .map(|w| Building {
                            start: w.start,
                            end: w.end,
                            accumulators: Some(w.accumulators),
                            pending: Vec::new(),
                            span: None,
                        })
                        .collect()
                }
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
                self.place(&mut windows, prepared, start, end, row as u32)?;
            }
            state_of.push((existing, first_kept, old_ends));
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
        for (g, ((existing, first_kept, old_ends), windows)) in state_of.into_iter().zip(windows_of).enumerate() {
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
            let (key, encoded) = &keys[g];
            let ends: Vec<i64> = open.iter().map(|w| w.end).collect();
            let id = match existing {
                Some(id) => {
                    self.cache.get_mut(id).windows = open;
                    id
                }
                // A key whose rows were all late opens nothing.
                None if first_kept.is_none() => continue,
                None => self.cache.insert(
                    encoded.clone(),
                    KeyWindows {
                        key: key.clone(),
                        windows: open,
                    },
                ),
            };
            if first_kept.is_some() {
                self.cache.touch(id);
                self.reschedule(store, table, encoded, &old_ends, &ends);
            }
        }
        self.timers(table).refresh(store)?;
        Ok(late)
    }

    /// The timers of the table `table` holds the windows in.
    fn timers(&mut self, table: &str) -> &mut Timers {
        self.timers
            .get_or_insert_with(|| Timers::new(table, 0..=MAX_KEY_GROUPS - 1))
    }

    /// Move a key's timers from the window ends `old` to `new` (both in order): only an
    /// end that went away or came is touched.
    fn reschedule(&mut self, store: &mut StateStore, table: &str, encoded: &[u8], old: &[i64], new: &[i64]) {
        let group = key_group_of_encoded(encoded);
        let timers = self.timers(table);
        for end in old.iter().filter(|end| !new.contains(end)) {
            timers.remove(store, group, encoded, *end);
        }
        for end in new.iter().filter(|end| !old.contains(end)) {
            timers.put(store, group, encoded, *end);
        }
    }

    /// The numbers of `keys` (values and encoding) in the cache, loading the ones that are
    /// not in memory but in the store, in one read. `None` where a key has no windows.
    fn load<'a>(
        &mut self,
        keys: impl Iterator<Item = (&'a Vec<ScalarValue>, &'a Vec<u8>)>,
        store: &StateStore,
        table: &str,
    ) -> Result<Vec<Option<u32>>> {
        let keys: Vec<_> = keys.collect();
        let mut ids: Vec<Option<u32>> = keys.iter().map(|(_, encoded)| self.cache.id_of(*encoded)).collect();
        let missing: Vec<usize> = (0..keys.len()).filter(|&i| ids[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(ids);
        }
        let stored: Vec<Vec<u8>> = missing.iter().map(|&i| stored_key(keys[i].1)).collect();
        let rows = store.get_ranged_many(table, &stored)?;
        let state_types = self.aggregates.all_state_types()?;
        // The stored key is the key columns only: `key_types` has the window's too.
        let mut key_types = self.key_types.clone();
        key_types.remove(self.window_at);
        for ((i, stored), row) in missing.into_iter().zip(stored).zip(rows) {
            let Some(row) = row else {
                continue;
            };
            // A key twice in one read is loaded once.
            if let Some(id) = self.cache.id_of(keys[i].1) {
                ids[i] = Some(id);
                continue;
            }
            let entry = self.decode_row(&stored, &row, &key_types, &state_types)?;
            ids[i] = Some(self.cache.insert(keys[i].1.clone(), entry));
        }
        Ok(ids)
    }

    /// A key's windows from its stored row under `stored`.
    fn decode_row(
        &self,
        stored: &[u8],
        row: &[u8],
        key_types: &[DataType],
        state_types: &[DataType],
    ) -> Result<KeyWindows> {
        let mut bytes = row;
        let key = key_from_value(&mut bytes, key_types)?;
        check_stored_key(stored, &row[..row.len() - bytes.len()])?;
        let count = read_u32(&mut bytes)?;
        let mut windows = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let start = read_u64(&mut bytes)? as i64;
            let end = read_u64(&mut bytes)? as i64;
            let state = read_states(&mut bytes, state_types)?;
            windows.push(Open {
                start,
                end,
                accumulators: self.aggregates.restore(&state)?,
            });
        }
        ensure!(bytes.is_empty(), "window state of a key is longer than it says");
        Ok(KeyWindows { key, windows })
    }

    /// The closes `timers` name, as copies, leaving the windows open and nothing loaded
    /// into the cache: a step reads their result keys before it takes them.
    pub(crate) fn peek_timers(&mut self, timers: &[Timer], store: &StateStore, table: &str) -> Result<Vec<Closed>> {
        let mut key_types = self.key_types.clone();
        key_types.remove(self.window_at);
        let state_types = self.aggregates.all_state_types()?;
        let stored: Vec<Vec<u8>> = timers.iter().map(|timer| stored_key(&timer.key)).collect();
        let rows = store.get_ranged_many(table, &stored)?;
        let mut out = Vec::with_capacity(timers.len());
        for ((timer, stored), row) in timers.iter().zip(stored).zip(rows) {
            // The cache holds what the store does not yet.
            let loaded;
            let (key, windows) = match self.cache.id_of(&timer.key) {
                Some(id) => {
                    let entry = self.cache.get_mut(id);
                    (&entry.key, &mut entry.windows)
                }
                None => {
                    let row = row.ok_or_else(|| anyhow!("a window's timer has no window state"))?;
                    loaded = self.decode_row(&stored, &row, &key_types, &state_types)?;
                    let mut loaded = loaded;
                    let at = loaded
                        .windows
                        .binary_search_by_key(&timer.due, |w| w.end)
                        .map_err(|_| anyhow!("a window's timer names a window the key does not have"))?;
                    let w = loaded.windows.swap_remove(at);
                    let mut row = loaded.key;
                    row.insert(self.window_at, window_value(w.start, w.end));
                    out.push(Closed {
                        end: timer.due,
                        start: Some(w.start),
                        row,
                        accumulators: w.accumulators,
                    });
                    continue;
                }
            };
            let at = windows
                .binary_search_by_key(&timer.due, |w| w.end)
                .map_err(|_| anyhow!("a window's timer names a window the key does not have"))?;
            let w = &mut windows[at];
            let state = self.aggregates.state(&mut w.accumulators)?;
            let mut row = key.clone();
            row.insert(self.window_at, window_value(w.start, w.end));
            out.push(Closed {
                end: timer.due,
                start: Some(w.start),
                row,
                accumulators: self.aggregates.restore(&state)?,
            });
        }
        Ok(out)
    }

    /// Place row `row`, whose window is `start..end`, among a key's windows as one
    /// row-at-a-time add does: the windows it overlaps merge with it (and with each
    /// other as the merged window grows), and it joins the merged window last.
    fn place(&self, windows: &mut Vec<Building>, prepared: &Prepared, start: i64, end: i64, row: u32) -> Result<()> {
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
        windows.push(window);
        windows.sort_by_key(|w| w.start);
        Ok(())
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
        self.aggregates.merge(&mut into, &mut from)?;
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
        self.timers
            .as_ref()
            .and_then(Timers::next)
            .map_or(i64::MAX, |end| end.saturating_sub(1))
    }

    /// Where the window column is among the emitted rows.
    pub fn window_output(&self) -> usize {
        self.window_at
    }

    /// The column of its input rows that each of its keys is, when every key is one of
    /// them unchanged (`None` when a key is computed).
    pub fn key_columns(&self) -> Option<Vec<usize>> {
        self.keys.iter().map(column_index).collect()
    }

    /// Whether the windows are sessions (otherwise tumbling).
    pub fn is_session(&self) -> bool {
        matches!(self.kind, WindowKind::Session { .. })
    }

    /// Where the window's value sits among the key values it emits.
    pub fn window_at(&self) -> usize {
        self.window_at
    }

    /// The rows these closes emit, without evaluating them for the step: a step reads
    /// their keys before it runs them.
    pub fn emitted(&self, closed: &mut [Closed]) -> Result<(RecordBatch, Int64Array)> {
        emitted_rows(&self.schema, closed)
    }

    /// The next at most `max` timers of windows whose end the watermark has reached, in
    /// (end, key group, key) order. They stay until their windows are taken.
    pub fn next_closes(&mut self, watermark: i64, max: usize, store: &StateStore, table: &str) -> Result<Vec<Timer>> {
        let timers = self.timers(table);
        timers.refresh(store)?;
        timers.reader(closing(watermark)).next(timers, store, max)
    }

    /// A reader over every window closed by `watermark`, for a step that sorts them before
    /// it takes any: the timers do not change while it is read.
    pub(crate) fn due_reader(&mut self, watermark: i64, store: &StateStore, table: &str) -> Result<DueReader> {
        let timers = self.timers(table);
        timers.refresh(store)?;
        Ok(timers.reader(closing(watermark)))
    }

    /// The next `max` timers of a [`Self::due_reader`].
    pub(crate) fn read_due(
        &mut self,
        reader: &mut DueReader,
        max: usize,
        store: &StateStore,
        table: &str,
    ) -> Result<Vec<Timer>> {
        let timers = self.timers(table);
        reader.next(timers, store, max)
    }

    /// Take the windows `timers` name (from [`Self::next_closes`]) out of the open windows,
    /// without evaluating them: their timers are removed, and the key's other windows stay.
    pub fn take_timers(&mut self, timers: &[Timer], store: &mut StateStore, table: &str) -> Result<Vec<Closed>> {
        self.cache.begin_batch();
        let mut key_types = self.key_types.clone();
        key_types.remove(self.window_at);
        let keys = timers
            .iter()
            .map(|timer| Ok((state::decode(&timer.key, &key_types)?, timer.key.clone())))
            .collect::<Result<Vec<_>>>()?;
        let ids = self.load(keys.iter().map(|(key, encoded)| (key, encoded)), store, table)?;
        let mut out = Vec::with_capacity(timers.len());
        for (timer, id) in timers.iter().zip(ids) {
            let id = id.ok_or_else(|| anyhow!("a window's timer has no window state"))?;
            let entry = self.cache.get_mut(id);
            // A key's windows are disjoint and kept in start order, so their ends are in
            // order too.
            let at = entry
                .windows
                .binary_search_by_key(&timer.due, |w| w.end)
                .map_err(|_| anyhow!("a window's timer names a window the key does not have"))?;
            let w = entry.windows.remove(at);
            let mut row = entry.key.clone();
            row.insert(self.window_at, window_value(w.start, w.end));
            let emptied = entry.windows.is_empty();
            if emptied {
                self.cache.remove(id);
                let stored = stored_key(&timer.key);
                self.deleted_bytes += stored.len() as u64;
                store.put_ranged(table, stored, None);
            } else {
                self.cache.touch(id);
            }
            self.timers(table).remove(store, timer.group, &timer.key, timer.due);
            out.push(Closed {
                end: timer.due,
                start: Some(w.start),
                row,
                accumulators: w.accumulators,
            });
        }
        self.timers(table).refresh(store)?;
        Ok(out)
    }

    /// Take every window whose end the watermark has reached, without evaluating them.
    pub fn take_closed(&mut self, watermark: i64, store: &mut StateStore, table: &str) -> Result<Vec<Closed>> {
        if self.next_close() > watermark {
            return Ok(Vec::new());
        }
        let mut reader = {
            let timers = self.timers(table);
            timers.refresh(store)?;
            timers.reader(closing(watermark))
        };
        let mut read = Vec::new();
        loop {
            let next = reader.next(self.timers(table), store, STEP_READ)?;
            if next.is_empty() {
                break;
            }
            read.extend(next);
        }
        let mut out = Vec::with_capacity(read.len());
        for chunk in read.chunks(STEP_READ) {
            out.extend(self.take_timers(chunk, store, table)?);
        }
        Ok(out)
    }

    /// Put closed windows back into the open windows and the timers exactly as
    /// [`Self::take_closed`] found them, so a checkpoint stores them and a later step runs
    /// them again. The inverse of `take_closed`; called between the chunks of a parked step.
    pub fn give_back(&mut self, closed: Vec<Closed>, store: &mut StateStore, table: &str) -> Result<()> {
        self.cache.begin_batch();
        for window in closed {
            let start = window.start.expect("a window aggregate's close has a start");
            let mut key = window.row;
            key.remove(self.window_at);
            let encoded = state::encode(&key)?;
            let ids = self.load(std::iter::once((&key, &encoded)), store, table)?;
            let id = match ids[0] {
                Some(id) => id,
                None => self.cache.insert(
                    encoded.clone(),
                    KeyWindows {
                        key,
                        windows: Vec::new(),
                    },
                ),
            };
            let entry = self.cache.get_mut(id);
            let at = entry.windows.partition_point(|w| w.start < start);
            entry.windows.insert(
                at,
                Open {
                    start,
                    end: window.end,
                    accumulators: window.accumulators,
                },
            );
            self.cache.touch(id);
            self.timers(table)
                .put(store, key_group_of_encoded(&encoded), &encoded, window.end);
        }
        self.timers(table).refresh(store)
    }

    /// Evaluate and emit the windows [`Self::take_closed`] returned.
    pub fn emit(&self, closed: Vec<Closed>) -> Result<Option<(RecordBatch, Int64Array)>> {
        emit_closed(&self.schema, closed)
    }

    /// Write the keys whose windows changed since the last checkpoint into the ranged
    /// table `table`: a key with open windows under its state (a key with none was deleted
    /// when its last window was taken), then trim the keys kept in memory to the cache's
    /// size. A key is stored under its key group and 16-byte key hash; its value starts
    /// with its full encoded key, then its window count (`u32`), each window's start and
    /// end (`i64`) and its aggregates' states, each as [`state::encode_one`] writes it;
    /// numbers are big-endian.
    pub fn checkpoint(&mut self, store: &mut StateStore, table: &str) -> Result<u64> {
        let mut written = std::mem::take(&mut self.deleted_bytes);
        for id in self.cache.take_dirty() {
            let entry = self.cache.get_mut(id);
            let encoded = state::encode(&entry.key)?;
            let stored = stored_key(&encoded);
            let mut out = Vec::new();
            out.extend_from_slice(&encoded);
            out.extend_from_slice(&(entry.windows.len() as u32).to_be_bytes());
            for w in entry.windows.iter_mut() {
                out.extend_from_slice(&w.start.to_be_bytes());
                out.extend_from_slice(&w.end.to_be_bytes());
                push_states(&mut out, &self.aggregates.state(&mut w.accumulators)?)?;
            }
            written += (stored.len() + out.len()) as u64;
            store.put_ranged(table, stored, Some(out));
        }
        // Every key is saved at this point.
        self.cache.trim();
        Ok(written)
    }

    /// Find where the windows are: seed the timers of the key groups `groups` with one
    /// seek per key group. No window is loaded.
    pub fn restore(&mut self, store: &StateStore, table: &str, groups: RangeInclusive<usize>) -> Result<()> {
        let mut timers = Timers::new(table, groups);
        timers.seed(store)?;
        self.timers = Some(timers);
        Ok(())
    }

    /// More keys are in memory than the cache holds: a checkpoint is due.
    pub fn over_capacity(&self) -> bool {
        self.cache.over_capacity()
    }

    /// Keys with open windows in memory.
    pub fn in_memory(&self) -> usize {
        self.cache.len()
    }

    pub fn set_capacity(&mut self, keys: usize) {
        self.cache.set_capacity(keys);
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

    pub fn new(
        keys: Vec<Arc<dyn PhysicalExpr>>,
        window_key: usize,
        aggregates: Aggregates,
        schema: SchemaRef,
        key_types: Vec<DataType>,
    ) -> Self {
        WindowGroupBy {
            keys,
            window_key,
            aggregates,
            schema,
            cache: KeyedCache::new(CACHE_GROUPS),
            timers: None,
            deleted_bytes: 0,
            converter: None,
            key_types,
        }
    }

    /// The types of its keys, in key order.
    pub fn key_types(&self) -> &[DataType] {
        &self.key_types
    }

    /// Its output schema: the keys and the aggregates.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Its key expressions over its input rows, in key order.
    pub fn keys(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.keys
    }

    /// A batch of the key values its rows would emit, in its output key order.
    pub fn key_batch(&self, batch: &RecordBatch, times: Option<&Int64Array>) -> Result<RecordBatch> {
        let eval = match times {
            Some(times) => crate::event_time::batch_with(batch, times)?,
            None => batch.clone(),
        };
        let n = batch.num_rows();
        let columns = self
            .keys
            .iter()
            .zip(&self.key_types)
            .map(|(key, ty)| {
                let value = key.evaluate(&eval)?.into_array(n)?;
                Ok(cast(&value, ty)?)
            })
            .collect::<Result<Vec<_>>>()?;
        let fields = self.schema.fields()[..self.keys.len()].to_vec();
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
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
    pub fn add_run(
        &mut self,
        prepared: &Prepared,
        run: Range<usize>,
        store: &mut StateStore,
        table: &str,
    ) -> Result<()> {
        self.cache.begin_batch();
        let grouped = group_rows(&prepared.key_rows, run);
        let mut keys = Vec::with_capacity(grouped.firsts.len());
        for &first in &grouped.firsts {
            let key = key_of(&prepared.keys, first)?;
            let encoded = state::encode(&key)?;
            keys.push((key, encoded, prepared.end(first)));
        }
        let loaded = self.load(keys.iter().map(|(key, encoded, _)| (key, encoded)), store, table)?;
        let mut ids = Vec::with_capacity(keys.len());
        for ((key, encoded, end), id) in keys.into_iter().zip(loaded) {
            let id = match id {
                Some(id) => id,
                None => {
                    let accumulators = self.aggregates.accumulators()?;
                    self.timers(table)
                        .put(store, key_group_of_encoded(&encoded), &encoded, end);
                    self.cache.insert(encoded, GroupState { key, end, accumulators })
                }
            };
            self.cache.touch(id);
            ids.push(id);
        }
        let indices = UInt32Array::from(grouped.order);
        for (a, input) in prepared.inputs.iter().enumerate() {
            let input = Aggregates::take_input(input, &indices)?;
            for (g, &id) in ids.iter().enumerate() {
                let accumulators = &mut self.cache.get_mut(id).accumulators;
                let (offset, len) = (grouped.offsets[g], grouped.offsets[g + 1] - grouped.offsets[g]);
                update_in_order(&self.aggregates, a, &mut accumulators[a], &input, offset, len)?;
            }
        }
        self.timers(table).refresh(store)
    }

    /// The timers of the table `table` holds the groups in.
    fn timers(&mut self, table: &str) -> &mut Timers {
        self.timers
            .get_or_insert_with(|| Timers::new(table, 0..=MAX_KEY_GROUPS - 1))
    }

    /// The numbers of `keys` (values and encoding) in the cache, loading the ones that are
    /// not in memory but in the store, in one read. `None` where a key has no group.
    fn load<'a>(
        &mut self,
        keys: impl Iterator<Item = (&'a Vec<ScalarValue>, &'a Vec<u8>)>,
        store: &StateStore,
        table: &str,
    ) -> Result<Vec<Option<u32>>> {
        let keys: Vec<_> = keys.collect();
        let mut ids: Vec<Option<u32>> = keys.iter().map(|(_, encoded)| self.cache.id_of(*encoded)).collect();
        let missing: Vec<usize> = (0..keys.len()).filter(|&i| ids[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(ids);
        }
        let stored: Vec<Vec<u8>> = missing.iter().map(|&i| stored_key(keys[i].1)).collect();
        let rows = store.get_ranged_many(table, &stored)?;
        let state_types = self.aggregates.all_state_types()?;
        for ((i, stored), row) in missing.into_iter().zip(stored).zip(rows) {
            let Some(row) = row else {
                continue;
            };
            if let Some(id) = self.cache.id_of(keys[i].1) {
                ids[i] = Some(id);
                continue;
            }
            let group = self.decode_row(&stored, &row, &state_types)?;
            ids[i] = Some(self.cache.insert(keys[i].1.clone(), group));
        }
        Ok(ids)
    }

    /// The lowest watermark that may close a window.
    pub fn next_close(&self) -> i64 {
        self.timers
            .as_ref()
            .and_then(Timers::next)
            .map_or(i64::MAX, |end| end.saturating_sub(1))
    }

    /// Where the window column is among the emitted rows.
    pub fn window_output(&self) -> usize {
        self.window_key
    }

    /// A group from its stored row under `stored`.
    fn decode_row(&self, stored: &[u8], row: &[u8], state_types: &[DataType]) -> Result<GroupState> {
        let mut bytes = row;
        let key = key_from_value(&mut bytes, &self.key_types)?;
        check_stored_key(stored, &row[..row.len() - bytes.len()])?;
        let end = read_u64(&mut bytes)? as i64;
        let state = read_states(&mut bytes, state_types)?;
        ensure!(bytes.is_empty(), "window state of a key is longer than it says");
        Ok(GroupState {
            key,
            end,
            accumulators: self.aggregates.restore(&state)?,
        })
    }

    /// The closes `timers` name, as copies, leaving the groups open and nothing loaded
    /// into the cache: a step reads their result keys before it takes them.
    pub(crate) fn peek_timers(&mut self, timers: &[Timer], store: &StateStore, table: &str) -> Result<Vec<Closed>> {
        let state_types = self.aggregates.all_state_types()?;
        let stored: Vec<Vec<u8>> = timers.iter().map(|timer| stored_key(&timer.key)).collect();
        let rows = store.get_ranged_many(table, &stored)?;
        let mut out = Vec::with_capacity(timers.len());
        for ((timer, stored), row) in timers.iter().zip(stored).zip(rows) {
            // The cache holds what the store does not yet.
            let group = match self.cache.id_of(&timer.key) {
                Some(id) => {
                    let entry = self.cache.get_mut(id);
                    let state = self.aggregates.state(&mut entry.accumulators)?;
                    GroupState {
                        key: entry.key.clone(),
                        end: entry.end,
                        accumulators: self.aggregates.restore(&state)?,
                    }
                }
                None => {
                    let row = row.ok_or_else(|| anyhow!("a group's timer has no group state"))?;
                    self.decode_row(&stored, &row, &state_types)?
                }
            };
            out.push(Closed {
                end: group.end,
                start: None,
                row: group.key,
                accumulators: group.accumulators,
            });
        }
        Ok(out)
    }

    /// The positions among its keys that are input columns in `columns` unchanged.
    pub fn key_positions(&self, columns: &BTreeSet<usize>) -> BTreeSet<usize> {
        self.keys
            .iter()
            .enumerate()
            .filter(|(_, key)| column_index(key).is_some_and(|at| columns.contains(&at)))
            .map(|(at, _)| at)
            .collect()
    }

    /// The column of its input rows that each of its keys is, when every key is one of
    /// them unchanged (`None` when a key is computed).
    pub fn key_columns(&self) -> Option<Vec<usize>> {
        self.keys.iter().map(column_index).collect()
    }

    /// The rows these closes emit, without evaluating them for the step: a step reads
    /// their keys before it runs them.
    pub fn emitted(&self, closed: &mut [Closed]) -> Result<(RecordBatch, Int64Array)> {
        emitted_rows(&self.schema, closed)
    }

    /// The next at most `max` timers of groups whose window the watermark has reached, in
    /// (end, key group, key) order. They stay until their groups are taken.
    pub fn next_closes(&mut self, watermark: i64, max: usize, store: &StateStore, table: &str) -> Result<Vec<Timer>> {
        let timers = self.timers(table);
        timers.refresh(store)?;
        timers.reader(closing(watermark)).next(timers, store, max)
    }

    /// A reader over every window closed by `watermark`, for a step that sorts them before
    /// it takes any: the timers do not change while it is read.
    pub(crate) fn due_reader(&mut self, watermark: i64, store: &StateStore, table: &str) -> Result<DueReader> {
        let timers = self.timers(table);
        timers.refresh(store)?;
        Ok(timers.reader(closing(watermark)))
    }

    /// The next `max` timers of a [`Self::due_reader`].
    pub(crate) fn read_due(
        &mut self,
        reader: &mut DueReader,
        max: usize,
        store: &StateStore,
        table: &str,
    ) -> Result<Vec<Timer>> {
        let timers = self.timers(table);
        reader.next(timers, store, max)
    }

    /// Take the groups `timers` name (from [`Self::next_closes`]) out of the open groups,
    /// without evaluating them: their timers and stored rows are removed.
    pub fn take_timers(&mut self, timers: &[Timer], store: &mut StateStore, table: &str) -> Result<Vec<Closed>> {
        self.cache.begin_batch();
        let keys = timers
            .iter()
            .map(|timer| Ok((state::decode(&timer.key, &self.key_types)?, timer.key.clone())))
            .collect::<Result<Vec<_>>>()?;
        let ids = self.load(keys.iter().map(|(key, encoded)| (key, encoded)), store, table)?;
        let mut out = Vec::with_capacity(timers.len());
        for (timer, id) in timers.iter().zip(ids) {
            let id = id.ok_or_else(|| anyhow!("a group's timer has no group state"))?;
            let group = self.cache.remove(id);
            ensure!(group.end == timer.due, "a group's timer is not at its window's end");
            let stored = stored_key(&timer.key);
            self.deleted_bytes += stored.len() as u64;
            store.put_ranged(table, stored, None);
            self.timers(table).remove(store, timer.group, &timer.key, timer.due);
            out.push(Closed {
                end: group.end,
                start: None,
                row: group.key,
                accumulators: group.accumulators,
            });
        }
        self.timers(table).refresh(store)?;
        Ok(out)
    }

    /// Take every group whose window the watermark has reached, without evaluating them.
    pub fn take_closed(&mut self, watermark: i64, store: &mut StateStore, table: &str) -> Result<Vec<Closed>> {
        if self.next_close() > watermark {
            return Ok(Vec::new());
        }
        let mut reader = {
            let timers = self.timers(table);
            timers.refresh(store)?;
            timers.reader(closing(watermark))
        };
        let mut read = Vec::new();
        loop {
            let next = reader.next(self.timers(table), store, STEP_READ)?;
            if next.is_empty() {
                break;
            }
            read.extend(next);
        }
        let mut out = Vec::with_capacity(read.len());
        for chunk in read.chunks(STEP_READ) {
            out.extend(self.take_timers(chunk, store, table)?);
        }
        Ok(out)
    }

    /// Put closed window groups back into the open groups and the timers exactly as
    /// [`Self::take_closed`] found them. The inverse of `take_closed`.
    pub fn give_back(&mut self, closed: Vec<Closed>, store: &mut StateStore, table: &str) -> Result<()> {
        self.cache.begin_batch();
        for window in closed {
            let encoded = state::encode(&window.row)?;
            let ids = self.load(std::iter::once((&window.row, &encoded)), store, table)?;
            ensure!(ids[0].is_none(), "a window group given back was already open");
            let id = self.cache.insert(
                encoded.clone(),
                GroupState {
                    key: window.row,
                    end: window.end,
                    accumulators: window.accumulators,
                },
            );
            self.cache.touch(id);
            self.timers(table)
                .put(store, key_group_of_encoded(&encoded), &encoded, window.end);
        }
        self.timers(table).refresh(store)
    }

    /// Evaluate and emit the groups [`Self::take_closed`] returned.
    pub fn emit(&self, closed: Vec<Closed>) -> Result<Option<(RecordBatch, Int64Array)>> {
        emit_closed(&self.schema, closed)
    }

    /// Write the groups that changed since the last checkpoint into the ranged table
    /// `table` (a closed group was deleted when it was taken), then trim the groups kept in
    /// memory to the cache's size. A key is stored under its key group and 16-byte key
    /// hash; its value starts with its full encoded key, then its end (`i64`) and its
    /// aggregates' states, each as [`state::encode_one`] writes it; numbers are big-endian.
    pub fn checkpoint(&mut self, store: &mut StateStore, table: &str) -> Result<u64> {
        let mut written = std::mem::take(&mut self.deleted_bytes);
        for id in self.cache.take_dirty() {
            let group = self.cache.get_mut(id);
            let encoded = state::encode(&group.key)?;
            let stored = stored_key(&encoded);
            let mut out = Vec::new();
            out.extend_from_slice(&encoded);
            out.extend_from_slice(&group.end.to_be_bytes());
            push_states(&mut out, &self.aggregates.state(&mut group.accumulators)?)?;
            written += (stored.len() + out.len()) as u64;
            store.put_ranged(table, stored, Some(out));
        }
        // Every group is saved at this point.
        self.cache.trim();
        Ok(written)
    }

    /// Find where the groups are: seed the timers of the key groups `groups` with one
    /// seek per key group. No group is loaded.
    pub fn restore(&mut self, store: &StateStore, table: &str, groups: RangeInclusive<usize>) -> Result<()> {
        let mut timers = Timers::new(table, groups);
        timers.seed(store)?;
        self.timers = Some(timers);
        Ok(())
    }

    /// More groups are in memory than the cache holds: a checkpoint is due.
    pub fn over_capacity(&self) -> bool {
        self.cache.over_capacity()
    }

    /// Groups in memory.
    pub fn in_memory(&self) -> usize {
        self.cache.len()
    }

    pub fn set_capacity(&mut self, groups: usize) {
        self.cache.set_capacity(groups);
    }
}

/// The key a window operator stores a key's windows under: its key group (two bytes,
/// big-endian) and then the 16-byte hash of its encoded key (the same hash state-table
/// rows, and so GROUP BY groups, are stored under). One instance's keys stay contiguous.
fn stored_key(encoded: &[u8]) -> Vec<u8> {
    let group = u16::try_from(key_group_of_encoded(encoded)).expect("key groups fit two bytes");
    let mut stored = Vec::with_capacity(2 + 16);
    stored.extend_from_slice(&group.to_be_bytes());
    stored.extend_from_slice(&state::key_hash(encoded));
    stored
}

/// Read a key's values from the front of a window state value.
fn key_from_value(bytes: &mut &[u8], key_types: &[DataType]) -> Result<Vec<ScalarValue>> {
    key_types.iter().map(|t| state::decode_one(bytes, t)).collect()
}

/// Check that a ranged row's stored key is its value key's key group and key hash.
fn check_stored_key(stored: &[u8], encoded: &[u8]) -> Result<()> {
    ensure!(
        stored.len() == 2 + 16,
        "a stored window key is not a key group and a 16-byte key hash"
    );
    let group = u16::from_be_bytes([stored[0], stored[1]]) as usize;
    ensure!(
        group < MAX_KEY_GROUPS && key_group_of_encoded(encoded) == group,
        "a stored window key is not under its key group"
    );
    ensure!(
        stored[2..] == state::key_hash(encoded),
        "a stored window key is not its key's hash"
    );
    Ok(())
}

fn push_states(out: &mut Vec<u8>, values: &[ScalarValue]) -> Result<()> {
    for value in values {
        state::encode_one(out, value)?;
    }
    Ok(())
}

fn read_states(bytes: &mut &[u8], types: &[DataType]) -> Result<Vec<ScalarValue>> {
    types.iter().map(|t| state::decode_one(bytes, t)).collect()
}

fn read_u64(bytes: &mut &[u8]) -> Result<u64> {
    let (head, rest) = bytes
        .split_first_chunk::<8>()
        .ok_or_else(|| anyhow!("window state is truncated"))?;
    *bytes = rest;
    Ok(u64::from_be_bytes(*head))
}

fn read_u32(bytes: &mut &[u8]) -> Result<u32> {
    let (head, rest) = bytes
        .split_first_chunk::<4>()
        .ok_or_else(|| anyhow!("window state is truncated"))?;
    *bytes = rest;
    Ok(u32::from_be_bytes(*head))
}
