//! Turning a DataFusion logical plan into Koral's streaming operators.
//!
//! DataFusion plans the SQL and evaluates expressions over Arrow batches. Koral
//! walks the plan and runs it continuously. A plan node that has no streaming
//! operator yet is refused when the job is built.
//!
//! Stateless operators run on whole batches, and so does a lookup of a state table that
//! no MERGE of the pipeline writes. Through a MERGE, and a lookup of a table a MERGE of
//! the pipeline writes, rows run in order, so each event sees the state written by the
//! events before it (the serial state owner of SQL.md): in waves of rows that touch no
//! state key in common where every key comes from the row ([`Waves`]), else one at a
//! time. Window operators buffer rows and emit closed windows when the watermark advances
//! (see [`crate::window`]).
//! Rows carry their event times alongside them.
//!
//! An INSERT is also planned into *stages* ([`physical`]): ranges of its operator list
//! that one instance can run as a chain, joined by forward edges and by hash exchanges by
//! each keyed operator's own key (for a GROUP BY over another's changes with another key,
//! an exchange that may send a change as two halves, one for the group it leaves and one
//! for the group it joins). [`Pipeline`] is the executor of one INSERT: it owns a [`Stage`]
//! per planned stage, each running its range, and delivers what a stage sends the next
//! ([`Msg`]: rows, the watermark field set, the advance of the watermark, a GROUP BY's
//! changes), depth first and in order. A stage never reads another's state: it cuts its own
//! input by its own operators' close times from the messages it gets, and a stage that
//! has time-driven stages after it sends every rise of the watermark. At one instance per
//! stage the order of operator calls is that of one list. The operators are not renumbered,
//! so state keeps its names. A step walks the stages in turn, taking each operator's due
//! work from its timers a chunk of at most [`STEP_CHUNK_KEYS`] due timers at a time
//! (sorted by result key through the store where the result has another key than the one
//! due); a join of results has each side cut the same way, and its step stays one unit
//! across the sides' stages.

use crate::absence::{Refusal, Sides};
use crate::connector::SLICE_ROWS;
use crate::event_time;
use crate::group::{self, CACHE_GROUPS, Due, Evaluated, GroupAggregate, Key, KeyChange, RangeTerm, Rolling, Watch};
use crate::join::Join;
use crate::keygroup;
use crate::merge::MergeDef;
use crate::sql::{Job, TableDef};
use crate::state::{self, StateStore};
use crate::step_sort::StepSort;
use crate::timers::{DueReader, Timed, Timer};
use crate::window::{self, Closes, WindowAggregate, WindowGroupBy};
use anyhow::{Result, anyhow, bail, ensure};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListArray, RecordBatch, RecordBatchOptions, UInt32Array,
    new_null_array,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::{concat_batches, filter, filter_record_batch, take};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{DFSchema, DFSchemaRef, NullHandling, ScalarValue, TableReference};
use datafusion::execution::SessionState;
use datafusion::logical_expr::ExprSchemable;
use datafusion::logical_expr::{Expr, JoinType, LogicalPlan};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

mod executor;
#[cfg(test)]
mod over_tests;
pub mod physical;
#[cfg(test)]
mod stages_tests;

pub use executor::{JoinSource, Pipeline};

/// The stored-definition line saying some aggregate's state holds its rows' arrival
/// numbers: a collection or `NTH_VALUE` without an `ORDER BY` takes them in arrival order.
/// State stored before that has no such field, and DataFusion would compare only the fields
/// both have, so it is refused.
const ARRIVAL_ORDERED: &str = "\naggregates ordered by arrival last";

/// The line KOR-71 wrote when a sorted `NTH_VALUE` first put the arrival number last among
/// its ordering values. A definition carrying it is the same query stored by an earlier
/// version (whose collections and unordered `NTH_VALUE` were not ordered by arrival).
const NTH_VALUE_ORDERED: &str = "\nNTH_VALUE ordered: arrival last";

/// The line in the definition of a GROUP BY over changes whose keys or aggregates call
/// `random()` or `uuid()`: the GROUP BY below keeps their values in its last-sent rows
/// ([`GroupAggregate::set_drawn`]). State stored without it counted rows out of groups
/// they were never counted into.
const DRAWN: &str = "\nrandom values kept with the rows below";

/// A stream joined with a state table on the table's whole primary key.
pub(crate) struct Lookup {
    table: TableDef,
    /// Values of the primary-key columns, evaluated on the stream row.
    key: Vec<Arc<dyn PhysicalExpr>>,
    /// The state-table columns the join emits, in order.
    columns: Vec<usize>,
    /// Conditions DataFusion pushed onto the state-table side, over those columns.
    /// A stored row that fails them counts as no match.
    filters: Vec<Arc<dyn PhysicalExpr>>,
    filter_schema: SchemaRef,
    inner: bool,
    schema: SchemaRef,
    /// Whether a MERGE in the same pipeline writes this table. Only then must a row see
    /// the writes of the rows before it, so only then does the lookup run row by row;
    /// otherwise the table is fixed while the pipeline runs and a batch is looked up at once.
    /// The builder cannot know it until every operator is built: `mark_written` sets it,
    /// for each pipeline, before the pipeline runs.
    written_by_pipeline: bool,
}

/// `UNNEST` of one list column.
pub(crate) struct Unnest {
    column: usize,
    /// For each output column, the input column it comes from.
    dependencies: Vec<usize>,
    null_handling: NullHandling,
    schema: SchemaRef,
}

pub(crate) enum Op {
    Filter(Arc<dyn PhysicalExpr>),
    Project {
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        schema: SchemaRef,
    },
    Lookup(Lookup),
    Merge(Arc<MergeDef>),
    Unnest(Unnest),
    Window(WindowAggregate),
    GroupBy(WindowGroupBy),
    /// A continuously updated GROUP BY.
    Group(Box<GroupAggregate>),
    /// HAVING after a continuously updated GROUP BY: a key that fails it leaves the
    /// result (a delete), rather than its row being dropped.
    Having(Arc<dyn PhysicalExpr>),
}

/// Rows for the sink. In the output of a continuously updated GROUP BY, `deleted` marks
/// the keys that left the result: the sink deletes them.
#[derive(Debug)]
pub struct Changes {
    pub batch: RecordBatch,
    pub deleted: Option<BooleanArray>,
}

/// What a stage sends the stage after it, in the order main would have run the operators
/// after it. The executor ([`Pipeline`]) delivers the messages, in order, to the next stage
/// before the sending stage goes on: no stage reads another's state.
pub enum Msg {
    /// Rows for the operators after the sender's (a window's closed rows carry `judged`).
    Rows(Rows),
    /// The watermark field is now this (never lower than the receiver's): sent at every
    /// point main raises its single field.
    Mark(i64),
    /// The watermark field is set back to this: the end of a scoped set, the only point
    /// main lowers its field.
    Rewind(i64),
    /// The watermark was advanced to `watermark` (from `before`): the receiver advances its
    /// own operators, taking what is due there.
    Advance { watermark: i64, before: i64 },
    /// A step to `watermark`. `before` is `None` until a stage that reads the watermark has
    /// gated on its own (at or below it, nothing is done and nothing is sent on) and found
    /// the watermark it began from; then it goes on with that.
    Step { watermark: i64, before: Option<i64> },
    /// A GROUP BY's changes, for the GROUP BY over them that begins the next stage.
    Updates(group::Updates),
    /// What is left of a batch that stopped part way (see [`Stopped`]): each part's rows run
    /// from its operator, in order. It is never sent between stages.
    Resume(Vec<Part>),
    /// Messages for a join stage from one upstream item, each tagged with its side, applied
    /// together: all sides of a source batch reach the join before its rows are combined.
    Sides(Vec<(usize, Msg)>),
}

impl Msg {
    /// A copy of a message that tells of the watermark, which goes to every instance of the
    /// stage after it. Rows and changes are split between instances, never copied.
    pub(crate) fn copy_of_a_watermark_message(&self) -> Result<Msg> {
        match self {
            Msg::Mark(w) => Ok(Msg::Mark(*w)),
            Msg::Rewind(w) => Ok(Msg::Rewind(*w)),
            Msg::Advance { watermark, before } => Ok(Msg::Advance {
                watermark: *watermark,
                before: *before,
            }),
            Msg::Step { watermark, before } => Ok(Msg::Step {
                watermark: *watermark,
                before: *before,
            }),
            Msg::Rows(_) | Msg::Updates(_) | Msg::Sides(_) | Msg::Resume(_) => {
                bail!("only watermark messages are copied between instances")
            }
        }
    }
}

/// What a stage answers a message with: what reaches the sink, and, for a step, the
/// watermark the step began from (the stage that gated on its own reports it).
#[derive(Default)]
pub(crate) struct Applied {
    pub changes: Vec<Changes>,
    pub began: Option<i64>,
}

impl Op {
    /// Runs one row at a time, in order: a MERGE, and a lookup of a table a MERGE of the
    /// same pipeline writes. A lookup of any other table gives the same rows on a whole
    /// batch.
    fn row_wise(&self) -> bool {
        match self {
            Op::Lookup(lookup) => lookup.written_by_pipeline,
            Op::Merge(_) => true,
            _ => false,
        }
    }

    /// The state table a row-wise operator reads or writes.
    fn state_table(&self) -> Option<&str> {
        match self {
            Op::Lookup(lookup) => Some(&lookup.table.name),
            Op::Merge(merge) => Some(&merge.target.name),
            _ => None,
        }
    }

    /// Holds rows until the watermark releases them.
    fn buffers(&self) -> bool {
        matches!(self, Op::Window(_) | Op::GroupBy(_))
    }
}

/// A batch or a step's chunk that stopped part way, at one of two places: a batch at a
/// close that a step to [`Stopped::watermark`] is to make in chunks, or either of them
/// between two pieces of the rows an `UNNEST` makes. [`Stopped::first`] runs before that
/// step, [`Stopped::parts`] after it (or, with no step, next), each in order.
pub(crate) struct Stopped {
    pub watermark: Option<i64>,
    /// What an `UNNEST` in a batch's own close had left.
    pub first: Vec<Part>,
    pub parts: Vec<Part>,
}

/// Rows still to run from operator `at`. For an `UNNEST` they are its input, and a list
/// partly handed on holds only the elements not yet handed on.
#[derive(Debug)]
pub struct Part {
    pub at: usize,
    pub rows: Rows,
}

/// `rows`' batch with the values of `drawn` over it appended.
fn with_drawn(rows: &Rows, drawn: &[Arc<dyn PhysicalExpr>]) -> Result<RecordBatch> {
    let n = rows.batch.num_rows();
    let mut fields = rows.batch.schema().fields().to_vec();
    let mut columns = rows.batch.columns().to_vec();
    for (k, expr) in drawn.iter().enumerate() {
        let column = expr.evaluate(&rows.batch)?.into_array(n)?;
        let field = Field::new(format!("drawn {k}"), column.data_type().clone(), true);
        fields.push(Arc::new(field));
        columns.push(column);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(n));
    Ok(RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        columns,
        &options,
    )?)
}

/// The expressions of a GROUP BY over changes that call `random()` or `uuid()`, and its
/// input with a column for each, which its keys and aggregates then read.
struct Drawn {
    schema: DFSchema,
    exprs: Vec<Expr>,
}

impl Drawn {
    fn new(input: &DFSchema) -> Drawn {
        Drawn {
            schema: input.clone(),
            exprs: Vec::new(),
        }
    }

    /// `expr`, or the column that holds its value where it calls a volatile function.
    fn key(&mut self, expr: &Expr) -> Result<Expr> {
        if !expr.is_volatile() {
            return Ok(expr.clone());
        }
        let name = format!("drawn {}: {expr}", self.exprs.len());
        let field = Field::new(&name, expr.get_type(&self.schema)?, true);
        self.schema = self.schema.join(&DFSchema::try_from(Schema::new(vec![field]))?)?;
        self.exprs.push(expr.clone());
        Ok(Expr::Column(datafusion::common::Column::from_name(name)))
    }

    /// The aggregate `expr` reading the columns for what it computes from each row.
    fn aggregate(&mut self, expr: &Expr) -> Result<Expr> {
        Ok(match expr {
            Expr::Alias(alias) => {
                let mut alias = alias.clone();
                *alias.expr = self.aggregate(&alias.expr)?;
                Expr::Alias(alias)
            }
            Expr::AggregateFunction(function) => {
                let mut function = function.clone();
                for arg in &mut function.params.args {
                    *arg = self.key(arg)?;
                }
                if let Some(filter) = &mut function.params.filter {
                    **filter = self.key(filter)?;
                }
                for sort in &mut function.params.order_by {
                    sort.expr = self.key(&sort.expr)?;
                }
                Expr::AggregateFunction(function)
            }
            other => other.clone(),
        })
    }
}

/// `rows` as one batch, in order, or none where there are none. Either all of them carry a
/// column of the rows' times and watermarks or none does.
fn concat_rows(rows: Vec<Rows>) -> Result<Option<Rows>> {
    let rows: Vec<Rows> = rows.into_iter().filter(|r| r.batch.num_rows() > 0).collect();
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let column = |of: fn(&Rows) -> &Option<Int64Array>| {
        of(first).is_some().then(|| {
            Int64Array::from_iter_values(
                rows.iter()
                    .flat_map(|r| of(r).iter().flat_map(|a| a.values().iter().copied())),
            )
        })
    };
    Ok(Some(Rows {
        batch: concat_batches(&first.batch.schema(), rows.iter().map(|r| &r.batch))?,
        times: column(|r| &r.times),
        watermarks: column(|r| &r.watermarks),
        judged: column(|r| &r.judged),
        keys: match &first.keys {
            Some(keys) => Some(concat_batches(
                &keys.schema(),
                rows.iter().filter_map(|r| r.keys.as_ref()),
            )?),
            None => None,
        },
    }))
}

/// Rows with each row's event time in milliseconds, when the source declares one.
#[derive(Clone, Debug)]
pub struct Rows {
    pub batch: RecordBatch,
    pub times: Option<Int64Array>,
    /// The watermark before each row, from the source.
    pub watermarks: Option<Int64Array>,
    /// The watermark each row is judged against, when it is a window's output: the
    /// watermark from before the advance that closed the window. A window's rows reach the
    /// operators after it before that advance's watermark, so a window after it judges
    /// them at the earlier one (as in Flink). `None` for source rows, which `watermarks`
    /// judges.
    pub judged: Option<Int64Array>,
    /// The values of the computed keys the rows were sent to their instance by
    /// ([`group::Router`]), one column each, named by the key's position in the GROUP
    /// BY's keys. The GROUP BY that receives them uses these and does not work the key
    /// out again. `None` for rows no exchange hashed, and where every key is a column.
    pub keys: Option<RecordBatch>,
}

impl Rows {
    fn map(&self, batch: RecordBatch, f: impl Fn(&Int64Array) -> Result<Int64Array>) -> Result<Rows> {
        Ok(Rows {
            batch,
            times: self.times.as_ref().map(&f).transpose()?,
            watermarks: self.watermarks.as_ref().map(&f).transpose()?,
            judged: self.judged.as_ref().map(&f).transpose()?,
            keys: None,
        })
    }

    /// The rows each of `parallelism` instances owns, given the key group of each row
    /// (`None` for an instance that owns none), each row keeping its order and what it
    /// carries.
    pub(crate) fn split(&self, groups: &[usize], parallelism: usize) -> Result<Vec<Option<Rows>>> {
        let mut at: Vec<Vec<u32>> = vec![Vec::new(); parallelism];
        for (row, group) in groups.iter().enumerate() {
            at[crate::keygroup::owner(*group, parallelism)].push(row as u32);
        }
        at.into_iter()
            .map(|rows| {
                if rows.is_empty() {
                    return Ok(None);
                }
                let at = UInt32Array::from(rows);
                let batch = datafusion::arrow::compute::take_record_batch(&self.batch, &at)?;
                let mut part = self.map(batch, |a| Ok(take(a, &at, None)?.as_primitive::<Int64Type>().clone()))?;
                part.keys = self
                    .keys
                    .as_ref()
                    .map(|keys| datafusion::arrow::compute::take_record_batch(keys, &at))
                    .transpose()?;
                Ok(Some(part))
            })
            .collect()
    }

    pub(crate) fn slice(&self, offset: usize, len: usize) -> Rows {
        Rows {
            batch: self.batch.slice(offset, len),
            times: self.times.as_ref().map(|t| t.slice(offset, len)),
            watermarks: self.watermarks.as_ref().map(|t| t.slice(offset, len)),
            judged: self.judged.as_ref().map(|j| j.slice(offset, len)),
            keys: self.keys.as_ref().map(|k| k.slice(offset, len)),
        }
    }
}

/// The version of a GROUP BY's stored groups: one over changes keeps them another way.
fn group_format(group: &GroupAggregate) -> &'static str {
    if group.reads_changes() {
        group::OVER_CHANGES_STATE_FORMAT
    } else {
        group::STATE_FORMAT
    }
}

/// Tell each lookup whether a MERGE of the same pipeline writes its table.
fn mark_written(ops: &mut [Op]) {
    let written: BTreeSet<String> = ops
        .iter()
        .filter_map(|op| match op {
            Op::Merge(merge) => Some(merge.target.name.clone()),
            _ => None,
        })
        .collect();
    for op in ops {
        if let Op::Lookup(lookup) = op {
            lookup.written_by_pipeline = written.contains(&lookup.table.name);
        }
    }
}

/// Whether the windows `ops[i]` closes in one input batch are held until the batch's rows
/// are added and then run downstream as one batch, instead of reaching the operators after
/// the window at each close.
///
/// Windows that different advances close have different ends: a window with a given end
/// closes the first time the watermark reaches it, so one end cannot close twice. Every
/// grouped operator after `ops[i]` must therefore key its result on the window column
/// itself, unchanged through the operators between: a `Column` that each step carries
/// forward. A window group's closing key must be that column too. Then rows from different
/// closes touch different groups, no buffering operator they reach can keep a future end,
/// and running them as one batch gives the rows, in the order, that running each close on
/// its own gives. A second window, a MERGE, a lookup a MERGE of the pipeline writes, or a
/// continuously updated GROUP BY (whose keys cannot hold the window struct) keeps the
/// closes one at a time.
fn closes_merge(ops: &[Op], i: usize) -> bool {
    let mut columns: BTreeSet<usize> = match &ops[i] {
        Op::Window(window) => [window.window_output()].into(),
        Op::GroupBy(group) => [group.window_output()].into(),
        _ => return false,
    };
    for op in &ops[i + 1..] {
        match op {
            Op::Filter(_) | Op::Having(_) => {}
            Op::Project { exprs, .. } => {
                columns = exprs
                    .iter()
                    .enumerate()
                    .filter(|(_, expr)| window::column_index(expr).is_some_and(|at| columns.contains(&at)))
                    .map(|(at, _)| at)
                    .collect();
            }
            // The columns of the row on the left keep their positions; a lookup a MERGE
            // writes runs row by row and must not have its rows merged.
            Op::Lookup(lookup) => {
                if lookup.written_by_pipeline {
                    return false;
                }
            }
            // For each output column, the input column it comes from.
            Op::Unnest(unnest) => {
                columns = unnest
                    .dependencies
                    .iter()
                    .enumerate()
                    .filter(|(_, input)| columns.contains(input))
                    .map(|(at, _)| at)
                    .collect();
            }
            Op::GroupBy(group) => {
                // The key the group closes by must itself be the window column carried
                // through, so its end is the one the close took.
                let matched = group.key_positions(&columns);
                if !matched.contains(&group.window_output()) {
                    return false;
                }
                columns = matched;
            }
            Op::Group(_) | Op::Window(_) | Op::Merge(_) => return false,
        }
    }
    true
}

/// Where the row-wise segment that starts at row-wise operator `i` ends (exclusive).
///
/// The segment runs its rows in order (one by one, or in waves: see [`Waves`]), so the
/// rows after it wait for all of its rows. That reorders the segment's operators across
/// rows, which changes nothing only when the state tables the row-wise operators before
/// a split touch are none of those after it (a table touched by a row-wise operator is written by a MERGE). The segment is
/// therefore cut where operators that run on a batch (a filter, a projection, a lookup
/// of a table nothing writes) sit between row-wise ones and that holds. Otherwise
/// those operators run row by row too, as they sit between rows' reads and writes.
fn segment_end(ops: &[Op], i: usize) -> usize {
    // A GROUP BY takes the rows as one batch, and a window buffers them.
    let limit = (i..ops.len())
        .find(|&j| ops[j].buffers() || matches!(ops[j], Op::Group(_)))
        .unwrap_or(ops.len());
    let row_wise: Vec<usize> = (i..limit).filter(|&j| ops[j].row_wise()).collect();
    let tables = |at: &[usize]| -> BTreeSet<&str> { at.iter().filter_map(|&j| ops[j].state_table()).collect() };
    for (k, &at) in row_wise.iter().enumerate() {
        let Some(&next) = row_wise.get(k + 1) else {
            return at + 1;
        };
        if next > at + 1 && tables(&row_wise[..=k]).is_disjoint(&tables(&row_wise[k + 1..])) {
            return at + 1;
        }
    }
    unreachable!("operator {i} is row-wise")
}

/// Where a row-wise segment's state keys come from, when they all come from the rows
/// that enter it, so which keys a row touches is known before any of them runs.
///
/// A segment is eligible when every one of its row-wise operators (a MERGE, and a lookup
/// of a table a MERGE of the pipeline writes) has a key that is a function of columns
/// that pass unchanged from the segment's input, through the filters, projections,
/// lookups and MERGEs between (a MERGE returns its `source` row, whose columns are such
/// columns), and calls no volatile function. A key that is a value another operator of
/// the segment produced (a looked-up or stored value) makes it ineligible, and so does an
/// operator of any other kind in it (`UNNEST`).
struct Waves {
    /// The row-wise operators, in order, with their key expressions as expressions over
    /// the segment's input columns.
    keys: Vec<WaveKeys>,
}

struct WaveKeys {
    op: usize,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
}

/// The (table, encoded key) each row of a segment's input touches, for each of its
/// row-wise operators, `None` where it touches nothing (a NULL key).
struct Touched<'a> {
    tables: Vec<&'a str>,
    keys: Vec<Vec<Option<Vec<u8>>>>,
}

/// What a column of a batch is, in terms of the columns of the segment's input.
#[derive(Clone)]
enum Lineage {
    /// This column of the segment's input, unchanged.
    Input(usize),
    /// A struct (a MERGE's `source`) whose fields are such columns.
    Struct(Vec<(String, Lineage)>),
    Other,
}

/// What `expr` is, over columns whose lineage is `columns` (and the event time, which
/// follows them and passes through every operator, `time`).
fn resolve(expr: &Arc<dyn PhysicalExpr>, columns: &[Lineage], time: &Lineage) -> Lineage {
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_expr::expressions::Literal;
    if let Some(column) = expr.downcast_ref::<Column>() {
        return match column.index().cmp(&columns.len()) {
            std::cmp::Ordering::Less => columns[column.index()].clone(),
            std::cmp::Ordering::Equal => time.clone(),
            std::cmp::Ordering::Greater => Lineage::Other,
        };
    }
    // `r.source.k`: a field of a struct.
    if let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>()
        && function.name() == "get_field"
        && let [base, path @ ..] = function.args()
    {
        let mut at = resolve(base, columns, time);
        for name in path {
            let name = name
                .downcast_ref::<Literal>()
                .and_then(|l| l.value().try_as_str().flatten());
            at = match (at, name) {
                (Lineage::Struct(fields), Some(name)) => match fields.into_iter().find(|(f, _)| f == name) {
                    Some((_, field)) => field,
                    None => return Lineage::Other,
                },
                _ => return Lineage::Other,
            };
        }
        return at;
    }
    Lineage::Other
}

/// The input columns an expression reads.
fn expr_columns(expr: &Arc<dyn PhysicalExpr>) -> Vec<usize> {
    let mut columns = Vec::new();
    if let Some(column) = expr.downcast_ref::<Column>() {
        columns.push(column.index());
    }
    for child in expr.children() {
        columns.extend(expr_columns(child));
    }
    columns
}

/// `expr` over the segment's input columns, if it is a function of them alone: each
/// column it names is one of them, unchanged, and it calls no volatile function.
fn over_input(expr: &Arc<dyn PhysicalExpr>, columns: &[Lineage], time: &Lineage) -> Option<Arc<dyn PhysicalExpr>> {
    if expr.is_volatile_node() {
        return None;
    }
    match resolve(expr, columns, time) {
        Lineage::Input(i) => return Some(Arc::new(Column::new("key", i))),
        Lineage::Struct(_) => return None,
        Lineage::Other => {}
    }
    if expr.downcast_ref::<Column>().is_some() {
        return None;
    }
    let children = expr
        .children()
        .into_iter()
        .map(|child| over_input(child, columns, time))
        .collect::<Option<Vec<_>>>()?;
    Arc::clone(expr).with_new_children(children).ok()
}

impl Waves {
    /// The plan for the row-wise segment `start..end`, if its keys all come from its input.
    fn plan(ops: &[Op], start: usize, end: usize) -> Option<Waves> {
        let width = match &ops[start] {
            Op::Lookup(lookup) => lookup.schema.fields().len() - lookup.columns.len(),
            Op::Merge(merge) => merge.source_width(),
            _ => unreachable!("a segment starts at a row-wise operator"),
        };
        let mut columns: Vec<Lineage> = (0..width).map(Lineage::Input).collect();
        let time = Lineage::Input(width);
        let mut keys = Vec::new();
        for (j, op) in ops.iter().enumerate().take(end).skip(start) {
            match op {
                Op::Filter(_) => {}
                Op::Project { exprs, .. } => {
                    columns = exprs.iter().map(|e| resolve(e, &columns, &time)).collect();
                }
                Op::Lookup(lookup) => {
                    // A lookup of a table nothing writes reads state that does not change.
                    if lookup.written_by_pipeline {
                        let exprs = lookup.key.iter().map(|e| over_input(e, &columns, &time));
                        keys.push(WaveKeys {
                            op: j,
                            exprs: exprs.collect::<Option<_>>()?,
                        });
                    }
                    columns.resize(columns.len() + lookup.columns.len(), Lineage::Other);
                }
                Op::Merge(merge) => {
                    let exprs = merge.key_exprs().iter().map(|e| over_input(e, &columns, &time));
                    keys.push(WaveKeys {
                        op: j,
                        exprs: exprs.collect::<Option<_>>()?,
                    });
                    let source =
                        Lineage::Struct(merge.source_names().into_iter().zip(columns.iter().cloned()).collect());
                    columns = merge
                        .returns_source()
                        .into_iter()
                        .map(|is_source| if is_source { source.clone() } else { Lineage::Other })
                        .collect();
                }
                _ => return None,
            }
        }
        Some(Waves { keys })
    }

    /// What each row of `rows`, the input of the segment, touches.
    fn touched<'a>(&self, ops: &'a [Op], rows: &Rows) -> Result<Touched<'a>> {
        let eval = match &rows.times {
            Some(times) => event_time::batch_with(&rows.batch, times)?,
            None => rows.batch.clone(),
        };
        let mut touched = Touched {
            tables: Vec::new(),
            keys: Vec::new(),
        };
        for key in &self.keys {
            let (table, keys) = match &ops[key.op] {
                Op::Lookup(lookup) => (lookup.table.name.as_str(), lookup.keys(&key.exprs, &eval)?),
                Op::Merge(merge) => (merge.target.name.as_str(), merge.touched_keys(&key.exprs, &eval)?),
                _ => unreachable!("a key belongs to a row-wise operator"),
            };
            touched.tables.push(table);
            touched.keys.push(keys);
        }
        Ok(touched)
    }
}

impl Touched<'_> {
    /// Cut `0..n` into consecutive waves: a row that touches a (table, key) a row of the
    /// wave so far touches starts the next one.
    fn split(&self, n: usize) -> Vec<std::ops::Range<usize>> {
        let mut waves = Vec::new();
        let mut seen: std::collections::HashSet<(&str, &[u8])> = std::collections::HashSet::new();
        let mut start = 0;
        for row in 0..n {
            let mine: Vec<(&str, &[u8])> = self
                .tables
                .iter()
                .zip(&self.keys)
                .filter_map(|(table, keys)| keys[row].as_deref().map(|key| (*table, key)))
                .collect();
            if mine.iter().any(|key| seen.contains(key)) {
                waves.push(start..row);
                start = row;
                seen.clear();
            }
            seen.extend(mine);
        }
        waves.push(start..n);
        waves
    }
}

/// The plan of each row-wise segment of `ops` that runs in waves, by its first operator.
fn plan_waves(ops: &[Op]) -> BTreeMap<usize, Waves> {
    segments(ops, 0)
        .filter_map(|(i, end)| Some((i, Waves::plan(ops, i, end)?)))
        .collect()
}

/// The row-wise segments, as `(first, end)`, that a batch run from operator `from` goes
/// through.
fn segments(ops: &[Op], from: usize) -> impl Iterator<Item = (usize, usize)> {
    let mut i = from;
    std::iter::from_fn(move || {
        let first = (i..ops.len()).find(|&j| ops[j].row_wise())?;
        i = segment_end(ops, first);
        Some((first, i))
    })
}

fn int64(array: ArrayRef) -> Int64Array {
    array.as_primitive::<Int64Type>().clone()
}

/// How many timers one read of a step's sort takes.
const SORT_READ: usize = 10_000;

/// The operators between one source table and one sink table.
pub struct Stage {
    pub source: String,
    pub sink: String,
    /// The position of its INSERT in the script and of its branch in that INSERT's
    /// `UNION ALL`s ("2.0"), which names its stored window state.
    pub insert: String,
    ops: Vec<Op>,
    /// For each row-wise segment (by the index of its first operator) whose rows can be
    /// run in waves, where its keys come from: see [`Waves`].
    waves: BTreeMap<usize, Waves>,
    not_null: Vec<(usize, String)>,
    /// Describes each window operator's query, stored with its state.
    definitions: Vec<(usize, String)>,
    /// For each buffering operator: whether the closes it makes in one input batch are
    /// held until the batch's rows are added and run downstream as one batch (see
    /// [`closes_merge`]).
    merge_closes: Vec<bool>,
    /// The watermark the pipeline has seen; rows behind it are late for windows.
    /// The watermark the stage holds, if it reads one. A stage before the first window has
    /// none: it cannot know which of its rows survive to the window, so what it receives and
    /// sends about the watermark it passes on untouched.
    watermark: Option<i64>,
    /// Rows windows dropped because their window had already closed.
    late_rows: u64,
    /// The bytes of window state written by checkpoints since they were last taken (see
    /// [`Stage::take_window_bytes`]).
    window_bytes: u64,
    /// Which instance of its stage this is, and how many there are: the key groups it owns
    /// are those of [`crate::keygroup::range`], and its stored operator state is its own.
    instance: (usize, usize),
    /// Time spent filling its timer buffers when this stage was restored, in nanoseconds.
    restore_scan_nanos: u64,
    /// The capacity of each operator's cache.
    group_cache: usize,
    /// Whether what is being run may stop part way, at a large close or between two pieces
    /// of an `UNNEST`: set for a batch being received and for a step's chunk.
    may_stop: bool,
    /// Where that stopped: a batch's until its instance takes it, a step's until its next
    /// chunk runs it (or its instance stores it).
    stopped: Option<Stopped>,
    /// The rows the `UNNEST`s have made since the last batch was received.
    unnested: usize,
    /// How often a lookup ran, on however many rows.
    #[cfg(test)]
    lookup_runs: std::cell::Cell<usize>,
    /// A join of continuously updated results: its sides run side by side from the
    /// source, and `ops` are the operators after the join (see [`crate::join`]).
    join: Option<Box<Join>>,
    /// This is a side of a join. Its last GROUP BY's changes are kept in `changed`, for
    /// the join to read, instead of going to a sink.
    side: bool,
    changed: BTreeMap<Key, KeyChange>,
    /// A MERGE of a continuously updated result into a state table, which ends the
    /// operators above (`ops`): see [`Merged`].
    merged: Option<Merged>,
    /// The keys of the sink's rows (rows of a continuously updated result, and the
    /// result keys a MERGE of one applies) written since [`Self::take_written`], in
    /// the result's row format.
    written: Vec<Vec<u8>>,
    /// The whole query, which the keys logged for the sink belong to.
    query: String,
    /// The keys already logged since the last checkpoint ([`Self::log_written`]), so a key
    /// written in many steps is logged once. It costs memory proportional to the keys
    /// written in one checkpoint interval, which the interval and the early checkpoints
    /// of a pipeline over its cache already bound.
    logged: std::collections::HashSet<Vec<u8>>,
    /// The rows are a continuously updated result's: the current row per key. A keyed
    /// result's step orders its due work by the result's key where it can read it (see
    /// [`Self::reads_timers_directly`]), so a chunk holds all of a key's due work unless
    /// there is more of it than a chunk. A stream sink's rows have no key, and are cut by
    /// the producing operator's own key.
    keyed: bool,
    /// How many due timers one chunk of a step takes, and how many keys one chunk of a
    /// re-emit holds: [`STEP_CHUNK_KEYS`], or what a test set.
    chunk_keys: usize,
    /// The most rows one batch of a step has held so far, for [`Self::largest_step_batch`].
    largest: usize,
    /// A step is running: [`Self::saw`] counts its batches.
    in_step: bool,
    /// Whether an operator of this stage reads the watermark (a window, a GROUP BY of
    /// windows, a GROUP BY): only such a stage holds one.
    reads: bool,
    /// Where this stage's operators end: the operators from here on belong to the stages
    /// after it (see [`physical`]), and what reaches them is sent as messages ([`Msg`]).
    stage_end: usize,
    /// Where this stage's operators begin.
    stage_start: usize,
    /// What this stage sends the stages after it, in the order main would have run the
    /// operators after it: the executor ([`Pipeline`]) delivers it.
    outbox: Vec<Msg>,
    /// The stages after this one have time-driven work (a window, a GROUP BY of windows, or
    /// a GROUP BY that can be due): the stage then forwards every rise of the watermark it
    /// is given, in order with the rows it sends, which they cut their own input by.
    time_driven: bool,
    /// How often an operator was asked for the work it has due.
    #[cfg(test)]
    take_calls: u64,
}

/// A MERGE that reads a continuously updated result (a GROUP BY, a GROUP BY over changes
/// or a join of them). The result is settled first, as it would be for a sink: each key
/// it changed is written once, in order, or deleted. The MERGE then applies each written
/// row, one at a time, and a key leaving the result is not a row, so the target keeps
/// the last row merged. What the MERGE returns is a stream, so what follows it (`tail`,
/// projections and filters only) runs as it would after a MERGE of a stream.
struct Merged {
    merge: Arc<MergeDef>,
    /// The columns of the result's rows that hold its GROUP BY keys, in key order.
    order: Vec<usize>,
    tail: Vec<Op>,
}

/// How many due timers one chunk of a step takes (a due timer is one window to close or one
/// key to evaluate again): the rows of one chunk are computed, run through the operators
/// after them, joined, merged and handed to the sink before the next chunk's are (see
/// [`Step`]). An input batch is up to `connector::FETCH_MAX_BYTES` (8 MiB) of record
/// values, i.e. tens of thousands of rows, so this is of the order of one input batch. At a
/// few hundred bytes per result row, a chunk and the one or two copies each stage makes of
/// it stay in a few MB, while a step over 100,000 keys is ten chunks: few enough that the
/// per-chunk costs (one log append and sync, one sink write, and a possible checkpoint when
/// one is due) stay amortised.
pub const STEP_CHUNK_KEYS: usize = 10_000;

/// A step's rows for the sink, one bounded chunk of due work at a time (see
/// [`STEP_CHUNK_KEYS`]): the rows a watermark makes due at its operators, or the rows a
/// crashed run's logged keys need at start-up. Each chunk is appended to the written-key
/// log and synced before [`Self::chunk`] returns it, and the caller hands it to the sink
/// before asking for the next one, so no batch of a step holds more than one chunk's work.
/// A result key with more due work than a chunk, or one not known until its rows are made,
/// can be written by several chunks: each writes the key's total so far, the last its
/// final one.
///
/// A step may be **parked** between chunks: [`Self::park`] gives the work it has taken but
/// not run back to its operators, and the job may then checkpoint. The operators' state
/// (due keys in a GROUP BY's schedule, closed windows in a window's open set) then holds
/// the unfinished work, and [`Stage::advance`] to the same watermark plans the rest of
/// the step from it. A crash replays the input after the checkpoint; a checkpoint taken
/// inside a step is a consistent cut because every pipeline of its source has processed
/// the batch before any step runs.
///
/// Between `advance` and its end or `park`, the step holds the only copy of the work it
/// took: a caller that drops it (an error, say) must not checkpoint afterwards, or the
/// checkpoint would record the step as taken without its work. The job stops on such an
/// error instead.
pub struct Step<'a> {
    pipeline: &'a mut Pipeline,
    store: &'a mut StateStore,
    kind: Kind,
}

pub(crate) enum Kind {
    /// A pipeline's own step: one operator at a time, in operator order, each cut into
    /// chunks. A window's rows reach the operators after it, and close what they close,
    /// before the next operator's work is taken, as when the whole step ran at once.
    Ops {
        /// The watermark the step advances to.
        watermark: i64,
        /// The watermark from before the step, which the rows a window emits are judged at.
        before: i64,
        /// Which stage the step is in: 0 is the pipeline's first, then the stages after it.
        depth: usize,
        /// The next operator to ask for work.
        next: usize,
        /// The operator whose chunks are being run, if any, and where they come from.
        current: Option<(usize, Source)>,
    },
    /// A join's step. The last operator with timers of each side is sorted by the join's
    /// key through the store, so a chunk holds a key's due work from all sides and the join
    /// writes the key once, where there is no more of it than a chunk. An earlier operator
    /// of a side feeds only the one after it, which holds its rows until the watermark
    /// closes them, so those are drained first, a chunk at a time, as is a last operator
    /// whose rows' key is not known until they are made.
    Join {
        /// The watermark the step advances to.
        watermark: i64,
        /// Each side that began the step, and the watermark from before the step, which the
        /// rows a window emits are judged at.
        sides: Vec<(usize, i64)>,
        /// The earlier operators still to drain, as `(side, operator)`, the next one last.
        drain: Vec<(usize, usize)>,
        /// Each side's last operator with timers.
        last: Vec<(usize, usize)>,
    },
    /// A re-emit's logged keys, in key order, in chunks of the same size.
    Reemit { keys: Vec<Vec<u8>>, at: usize },
}

/// Where the next chunk of an operator's work comes from in a pipeline's own step. Either
/// way only one chunk's keys are in memory, and the rest stay in the timers.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Source {
    /// The operator's timers, read a chunk at a time: its due keys are the result's keys,
    /// or its rows go to a stream sink.
    Timers,
    /// The operator's timers sorted by the key of the result their rows end in
    /// ([`crate::step_sort`]), because the chunks are cut by that key.
    Sorted,
}

/// What a chunk of a pipeline's own step runs.
enum ChunkRun {
    /// What operator `.0` took from its timers.
    Work(usize, Work),
    /// What an UNNEST had left when the chunk before stopped.
    Parts(Vec<Part>),
}

/// What one operator made due at a watermark: the rows it will emit, for one chunk.
pub(crate) enum Work {
    /// A continuously updated GROUP BY's due keys, with their times and whether the store
    /// still holds them.
    Due(Vec<Due>),
    /// Windows the watermark closes, evaluated when the chunk runs.
    Closes(Vec<window::Closed>),
}

/// What one operator took for a step: its items in its own order, and the key of each (its
/// GROUP BY key, or a closed window's row).
pub(crate) enum Taken {
    Due(Vec<Due>),
    Closes(Vec<window::Closed>),
}

impl Taken {
    /// The key of each item in its own operator's key format, in item order, where that is
    /// the result's key. A keyed result's key that differs is read from the rows instead
    /// ([`Stage::producer_keys`]), so it is not encoded twice.
    fn keys(&self, key_types: &[DataType]) -> Result<Vec<Key>> {
        match self {
            Taken::Due(due) => Ok(due.iter().map(|due| due.key.clone()).collect()),
            Taken::Closes(closed) => window::key_rows(key_types, closed),
        }
    }

    /// The key of each item in the format of the GROUP BY `group` keys in: a window's
    /// closes are the values at `columns` of their row; a GROUP BY's due keys are decoded
    /// from `producer` and re-read at `columns`. `columns` index the row the producing
    /// operator hands back; all of them are in that row's key values.
    fn keys_at(
        &self,
        columns: &[usize],
        group: &GroupAggregate,
        producer: Option<&GroupAggregate>,
    ) -> Result<Vec<Key>> {
        match self {
            Taken::Due(due) => {
                let Some(producer) = producer else {
                    bail!("a due key comes from a continuously updated GROUP BY");
                };
                let keys: Vec<Key> = due.iter().map(|due| due.key.clone()).collect();
                let decoded = producer.decode_keys(&keys)?;
                let rows = (0..keys.len())
                    .map(|r| {
                        columns
                            .iter()
                            .map(|&c| {
                                decoded.get(c).map(|column| ScalarValue::try_from_array(column, r)).transpose()?.ok_or_else(|| {
                                    anyhow!(
                                        "a GROUP BY's key has {} columns, and the result's key is read from column {c}",
                                        decoded.len()
                                    )
                                })
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                group.encode_keys(&rows)
            }
            Taken::Closes(closed) => {
                let rows: Vec<Vec<ScalarValue>> = closed
                    .iter()
                    .map(|window| {
                        columns
                            .iter()
                            .map(|&c| {
                                window.row().get(c).cloned().ok_or_else(|| {
                                    anyhow!(
                                        "a window's key has {} columns, and the result's key is read from column {c}",
                                        window.row().len()
                                    )
                                })
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                group.encode_keys(&rows)
            }
        }
    }

    /// Its items as one work, all of them: the whole step at once, for the closes an input
    /// batch makes and the advance they lead to, which are not cut into chunks.
    fn whole(self) -> Work {
        match self {
            Taken::Due(due) => Work::Due(due),
            Taken::Closes(closed) => Work::Closes(closed),
        }
    }
}

/// Pad a key-only batch to the full output schema of the operator that produced it: the
/// key columns keep their values, and the rest (a window's aggregates, a GROUP BY's
/// aggregates) are typed nulls. A projection or lookup after the operator then evaluates
/// against the schema it was planned on; a key that needs one of those values is refused
/// before this (`KeySource::Unknown`), and so is a key behind a filter, so a null there
/// is never read as a value.
fn pad_key_batch(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let n = batch.num_rows();
    let mut fields: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone().with_nullable(true))
        .collect();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    for field in schema.fields().iter().skip(columns.len()) {
        fields.push(field.as_ref().clone().with_nullable(true));
        columns.push(new_null_array(field.data_type(), n));
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// How the rows an operator hands on give the key of the keyed result they end in.
enum KeySource {
    /// The operator's own keys: it is the result's terminal GROUP BY, or no GROUP BY
    /// follows and the rows are a stream sink's.
    Own,
    /// The terminal GROUP BY `at`, whose key is these columns of the operator's row.
    Columns(usize, Vec<usize>),
    /// The terminal GROUP BY `at`, whose key is computed and must be evaluated on the
    /// operator's emitted rows.
    Evaluate(usize),
    /// The key cannot be read from the rows that make it due (it comes from another GROUP
    /// BY's aggregates, say): a step takes the operator's due work in the order of its
    /// timers, and a result's rows may come out of several chunks.
    Unknown,
}

impl<'a> Step<'a> {
    /// A step with nothing due.
    fn nothing(pipeline: &'a mut Pipeline, store: &'a mut StateStore, watermark: i64) -> Self {
        Step {
            pipeline,
            store,
            kind: Kind::Ops {
                watermark,
                before: watermark,
                depth: 0,
                next: usize::MAX,
                current: None,
            },
        }
    }

    /// The next chunk of the step's rows for the sink, or `None` when the step is done. The
    /// chunk's keys are in the written-key log, synced, before this returns.
    pub fn chunk(&mut self) -> Result<Option<Vec<Changes>>> {
        let Step { pipeline, store, kind } = self;
        match kind {
            Kind::Reemit { keys, at } => {
                if *at >= keys.len() {
                    return Ok(None);
                }
                let end = (*at + pipeline.chunk_keys()).min(keys.len());
                let chunk: Vec<Vec<u8>> = keys[*at..end].to_vec();
                *at = end;
                pipeline.set_stepping(true);
                let out = pipeline.reemit_chunk(&chunk, store);
                if let Ok(out) = &out {
                    pipeline.saw_changes(out);
                }
                let out = out.and_then(|out| pipeline.merge(out, store));
                pipeline.set_stepping(false);
                Ok(Some(out?))
            }
            Kind::Ops {
                watermark,
                before,
                depth,
                next,
                current,
            } => loop {
                // What the last chunk left of an UNNEST runs before anything more is taken.
                let (stage, run) = if let Some((stage, parts)) = pipeline.take_stopped_parts() {
                    (stage, ChunkRun::Parts(parts))
                } else if let Some((at, source)) = *current {
                    let work = match source {
                        Source::Timers => pipeline.stage_mut(*depth).next_chunk(at, *watermark, store)?,
                        Source::Sorted => pipeline.sorted_chunk(*depth, at, store)?,
                    };
                    let Some(work) = work else {
                        *current = None;
                        continue;
                    };
                    (*depth, ChunkRun::Work(at, work))
                } else {
                    // The next operator with timers: those before it have run, so a window's
                    // rows have reached it and its own closes are in its timers too. A keyed
                    // result's due work is taken by its keys where they are known, else in the
                    // order of the timers; a stream sink's rows have no key, and are cut in the
                    // order of the timers.
                    let mut mine = None;
                    loop {
                        // A step with nothing due asks no operator for work, in any stage.
                        if *next == usize::MAX {
                            break;
                        }
                        let stage = pipeline.stage_mut(*depth);
                        if *next < stage.stage_start {
                            *next = stage.stage_start;
                        }
                        if *next >= stage.stage_end {
                            // This stage's work is done: the next stage's begins.
                            if *depth + 1 < pipeline.stage_count() {
                                *depth += 1;
                                *next = 0;
                                continue;
                            }
                            break;
                        }
                        let i = *next;
                        *next += 1;
                        if !stage.has_timers(i) {
                            continue;
                        }
                        if stage.reads_timers_directly(i) {
                            mine = Some((i, Source::Timers));
                            break;
                        }
                        if pipeline.sort(*depth, i, *watermark, store)? {
                            mine = Some((i, Source::Sorted));
                            break;
                        }
                    }
                    match mine {
                        Some(mine) => {
                            *current = Some(mine);
                            continue;
                        }
                        None => {
                            pipeline.end_step();
                            return Ok(None);
                        }
                    }
                };
                pipeline.set_stepping(true);
                // The chunk's rows run through the rest of this stage, which may stop between
                // two pieces of an UNNEST's rows, and what leaves it runs through the stages
                // after it (in order, each exit fully) before the chunk is done.
                let here = pipeline.stage_mut(stage);
                here.may_stop = true;
                let ran = match run {
                    ChunkRun::Work(at, work) => here.run_work(at, *before, *watermark, work, store),
                    ChunkRun::Parts(parts) => here.apply(Msg::Resume(parts), store).map(|applied| applied.changes),
                };
                here.may_stop = false;
                let out = ran
                    .and_then(|mut out| {
                        out.extend(pipeline.deliver(None, stage, store)?);
                        Ok(out)
                    })
                    .and_then(|out| pipeline.merge(out, store));
                if let Ok(out) = &out {
                    pipeline.saw_changes(out);
                }
                pipeline.set_stepping(false);
                let out = out?;
                pipeline.assert_watermarks();
                if out.is_empty() {
                    // Keys of rows nothing was sent for are not kept. The chunk still
                    // returns, so the job can checkpoint between chunks.
                    pipeline.take_written();
                    return Ok(Some(out));
                }
                // The rows about to be sent are recorded durably before they leave.
                let written = pipeline.take_written();
                pipeline.log_written(store, written)?;
                return Ok(Some(out));
            },
            Kind::Join {
                watermark,
                sides,
                drain,
                last,
            } => loop {
                let before_of = |side: usize| {
                    sides
                        .iter()
                        .find(|(s, _)| *s == side)
                        .map(|(_, before)| *before)
                        .ok_or_else(|| anyhow!("a join's step has work of a side that did not begin it"))
                };
                // The chunk's work, by operator, each a side's in operator order.
                let work = if let Some(&(side, i)) = drain.last() {
                    match pipeline
                        .stage_mut(0)
                        .lane_owner(Some(side), i)
                        .next_chunk(i, *watermark, store)?
                    {
                        Some(work) => vec![(side, i, work)],
                        None => {
                            drain.pop();
                            continue;
                        }
                    }
                } else {
                    let Some(work) = pipeline.join_chunk(last, *watermark, store)? else {
                        pipeline.end_step();
                        return Ok(None);
                    };
                    work
                };
                pipeline.set_stepping(true);
                let mut out = Vec::new();
                let ran = (|| {
                    for (side, i, work) in work {
                        let before = before_of(side)?;
                        out.extend(
                            pipeline
                                .stage_mut(0)
                                .lane_owner(Some(side), i)
                                .run_work(i, before, *watermark, work, store)?,
                        );
                        // What the stage sent goes on through the rest of the lane.
                        let depth = pipeline.lane_depth_of(side, i);
                        out.extend(pipeline.deliver(Some(side), depth, store)?);
                    }
                    // The sides of the join changed these keys: their combined rows are this
                    // chunk's.
                    out.extend(pipeline.join_step(store)?);
                    pipeline.merge(out, store)
                })();
                if let Ok(out) = &ran {
                    pipeline.saw_changes(out);
                }
                pipeline.set_stepping(false);
                let out = ran?;
                pipeline.assert_watermarks();
                if out.is_empty() {
                    pipeline.take_written();
                    return Ok(Some(out));
                }
                let written = pipeline.take_written();
                pipeline.log_written(store, written)?;
                return Ok(Some(out));
            },
        }
    }
}

impl<'a> Step<'a> {
    /// What the pipeline's last stage sent on while the step ran, for the stage after it.
    pub fn take_exported(&mut self) -> Vec<Msg> {
        self.pipeline.take_exported()
    }

    /// Whether the step can stop between chunks and be planned again later from its
    /// operators' state: a pipeline's own step and a join's can; a re-emit cannot.
    pub fn can_park(&self) -> bool {
        matches!(self.kind, Kind::Ops { .. } | Kind::Join { .. })
    }

    /// Leave the step between chunks, so `advance` to the same watermark resumes it. It
    /// holds nothing to give back: what it has not run is still in the operators' timers,
    /// the pipeline keeps where its sort had got to, and it keeps what an UNNEST had left
    /// (which a checkpoint must store: see [`Pipeline::take_stopped`]). Called only
    /// between chunks.
    pub fn park(self) -> Result<()> {
        match self.kind {
            Kind::Ops { .. } | Kind::Join { .. } => Ok(()),
            Kind::Reemit { .. } => bail!("a re-emit cannot be parked"),
        }
    }

    /// Whether a checkpoint is due (see [`Pipeline::checkpoint_due`]).
    pub fn checkpoint_due(&self) -> bool {
        self.pipeline.checkpoint_due(self.store.pending_writes())
    }

    /// Whether the step must stop for a checkpoint (see [`Pipeline::input_full`]).
    pub fn full(&self) -> bool {
        self.pipeline.input_full(self.store.pending_writes())
    }

    /// The groups the step's pipelines hold in memory, for the job's report.
    pub fn groups_in_memory(&self) -> usize {
        self.pipeline.groups_in_memory()
    }

    /// The writes the step's state has pending for the next checkpoint, for the report.
    pub fn pending_writes(&self) -> usize {
        self.store.pending_writes()
    }
}

/// Split a plan at each `UNION ALL` into one plan per branch, each run by a pipeline of
/// its own. A branch is renamed to the union's output columns, so the operators above
/// the union apply to it unchanged.
pub fn branches(plan: &LogicalPlan) -> Result<Vec<LogicalPlan>> {
    if let LogicalPlan::Union(union) = plan {
        let mut out = Vec::new();
        for input in &union.inputs {
            for branch in branches(input)? {
                let columns = branch.schema().columns().into_iter().map(Expr::Column).collect();
                out.push(LogicalPlan::Projection(
                    datafusion::logical_expr::Projection::try_new_with_schema(
                        columns,
                        Arc::new(branch),
                        union.schema.clone(),
                    )?,
                ));
            }
        }
        return Ok(out);
    }
    let inputs = plan.inputs();
    let mut combinations: Vec<Vec<LogicalPlan>> = vec![Vec::new()];
    for input in inputs {
        let split = branches(input)?;
        combinations = combinations
            .into_iter()
            .flat_map(|prefix| {
                split.iter().map(move |b| {
                    let mut c = prefix.clone();
                    c.push(b.clone());
                    c
                })
            })
            .collect();
    }
    if combinations.len() == 1 && combinations[0].iter().zip(plan.inputs()).all(|(a, b)| a == b) {
        return Ok(vec![plan.clone()]);
    }
    // Splitting is right only for operators that handle each row on its own.
    if let LogicalPlan::Aggregate(_) = plan {
        bail!("a GROUP BY over a UNION ALL is not supported yet; group each branch, then UNION ALL the results");
    }
    combinations
        .into_iter()
        .map(|inputs| Ok(plan.with_new_exprs(plan.expressions(), inputs)?))
        .collect()
}

/// An updating query's sink must be keyed by the GROUP BY's keys, so each key's latest
/// row replaces the one before (Flink's upsert sinks require the same).
fn check_upsert_key(plan: &LogicalPlan, sink: &TableDef, keys: usize) -> Result<()> {
    let Some(sink_key) = &sink.upsert_key else {
        bail!(
            "INSERT INTO {}: a continuously updated GROUP BY writes the current row per key, so {} needs PRIMARY KEY (...) NOT ENFORCED over the GROUP BY's keys",
            sink.name,
            sink.name
        );
    };
    for &c in sink_key {
        let produced = plan.schema().field(c).data_type();
        let declared = sink.schema.field(c).data_type();
        // A cast that can change a value could merge keys (1.2 and 1.7 into 1).
        if !keeps_values_distinct(produced, declared) {
            bail!(
                "INSERT INTO {}: key column {} is {declared}, but the GROUP BY key is {produced}, and converting it could merge keys; declare a type that holds every value",
                sink.name,
                sink.schema.field(c).name()
            );
        }
    }
    let lineage = key_lineage(plan);
    let mut covered: Vec<usize> = sink_key
        .iter()
        .filter_map(|&c| lineage.get(c).copied().flatten())
        .collect();
    covered.sort_unstable();
    covered.dedup();
    if sink_key.len() != keys || covered.len() != keys {
        bail!(
            "INSERT INTO {}: its PRIMARY KEY must be exactly the GROUP BY's keys, each selected as it is",
            sink.name
        );
    }
    Ok(())
}

/// Whether every value of `from` converts to a distinct value of `to`: the same type,
/// one string type to another, or a wider integer.
fn keeps_values_distinct(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    let rank = |t: &DataType| match t {
        Int8 => Some((true, 1)),
        Int16 => Some((true, 2)),
        Int32 => Some((true, 4)),
        Int64 => Some((true, 8)),
        UInt8 => Some((false, 1)),
        UInt16 => Some((false, 2)),
        UInt32 => Some((false, 4)),
        UInt64 => Some((false, 8)),
        _ => None,
    };
    let string = |t: &DataType| matches!(t, Utf8 | LargeUtf8 | Utf8View);
    if from == to || (string(from) && string(to)) {
        return true;
    }
    match (rank(from), rank(to)) {
        // Signed to signed or unsigned to unsigned no narrower; unsigned to a wider signed.
        (Some((fs, fw)), Some((ts, tw))) => (fs == ts && tw >= fw) || (!fs && ts && tw > fw),
        _ => false,
    }
}

/// For each output column of `plan`, the GROUP BY key it passes through unchanged, if any.
fn key_lineage(plan: &LogicalPlan) -> Vec<Option<usize>> {
    match plan {
        LogicalPlan::Aggregate(a) => (0..a.schema.fields().len())
            .map(|i| (i < a.group_expr.len()).then_some(i))
            .collect(),
        LogicalPlan::SubqueryAlias(alias) => key_lineage(&alias.input),
        LogicalPlan::Filter(f) => key_lineage(&f.input),
        // Of a join of changing results (the only join under an updating query), the
        // first side's keys are the join's keys, and a row without a match on the left
        // is not in the result. The other sides' columns may be NULL, so they are no key.
        LogicalPlan::Join(j) => {
            let mut lineage = key_lineage(&j.left);
            lineage.resize(j.schema.fields().len(), None);
            lineage
        }
        LogicalPlan::Projection(p) => {
            let below = key_lineage(&p.input);
            p.expr
                .iter()
                .map(|e| match e.clone().unalias() {
                    Expr::Column(c) => p.input.schema().index_of_column(&c).ok().and_then(|i| below[i]),
                    _ => None,
                })
                .collect()
        }
        other => vec![None; other.schema().fields().len()],
    }
}

/// Each side's plan of a chain of joins of changing results, the first side's first.
fn side_plans<'a>(first: &'a LogicalPlan, nodes: &[&'a datafusion::logical_expr::Join]) -> Vec<&'a LogicalPlan> {
    std::iter::once(first)
        .chain(nodes.iter().map(|n| n.right.as_ref()))
        .collect()
}

/// `expr` over `input`'s columns, each replaced by its definition in `defs`.
fn substitute(expr: &Expr, input: &DFSchema, defs: &[Expr]) -> datafusion::common::Result<Expr> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    Ok(expr
        .clone()
        .transform(|e| match &e {
            Expr::Column(c) => Ok(Transformed::yes(defs[input.index_of_column(c)?].clone())),
            _ => Ok(Transformed::no(e)),
        })?
        .data)
}

/// The sides of a join of changing results, and where their columns come from.
struct JoinSides<'a> {
    sides: Sides,
    join: &'a datafusion::logical_expr::Join,
    plans: Vec<&'a LogicalPlan>,
    /// For each side, where its columns end among all the sides' columns.
    ends: Vec<usize>,
    /// Each column of the join among all the sides' columns.
    map: Vec<usize>,
}

impl JoinSides<'_> {
    /// "r has", or "r and t have".
    fn have(&self, missing: &[usize]) -> String {
        let names: Vec<String> = missing.iter().map(|&s| side_name(self.plans[s])).collect();
        format!(
            "{} {}",
            names.join(" and "),
            if names.len() == 1 { "has" } else { "have" }
        )
    }

    /// The first column of the join that `expr` reads from a missing side.
    fn read_from(&self, expr: &Expr, missing: &[usize]) -> Result<Option<datafusion::common::Column>> {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        let mut read = None;
        expr.apply(|e| {
            if let Expr::Column(c) = e
                && missing.contains(&self.sides.side_of[self.join.schema.index_of_column(c)?])
            {
                read = Some(c.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(read)
    }
}

/// What a default for a column read from a missing side also has to go around.
fn around(function: Option<String>) -> String {
    function.map_or(String::new(), |function| {
        format!(
            " (and around the whole of {function}, not only around a column: COALESCE({function}(...), <value>), since Koral cannot tell whether {function} gives NULL)"
        )
    })
}

/// The name a side of a join of changing results goes by in its query: the view it reads,
/// with its alias if it has one.
fn side_name(plan: &LogicalPlan) -> String {
    let mut names = Vec::new();
    let mut plan = plan;
    while let LogicalPlan::SubqueryAlias(alias) = plan {
        names.push(alias.alias.table().to_string());
        plan = &alias.input;
    }
    match names.as_slice() {
        [] => "a side".to_string(),
        [name] => name.clone(),
        [alias, .., view] => format!("{view} (as {alias})"),
    }
}

/// A chain of joins of changing results `((a JOIN b) JOIN c) ...`, as flattened.
struct Chain<'a> {
    /// The joins, innermost first: the nth joins the nth side after the first.
    nodes: Vec<&'a datafusion::logical_expr::Join>,
    /// The first side's plan.
    first: &'a LogicalPlan,
    /// For each join, each column of its left input among all the sides' columns, in order.
    left_maps: Vec<Vec<usize>>,
    /// The same for the columns of the chain's output.
    map: Vec<usize>,
    /// How many columns all the sides have.
    width: usize,
}

/// What a pipeline reads from the job's tables while being built.
struct Builder<'a> {
    state: &'a SessionState,
    job: &'a Job,
    /// State tables and MERGE views the pipeline uses.
    used: BTreeSet<String>,
    /// (operator index, description) of each window operator.
    definitions: Vec<(usize, String)>,
    /// The source declares event time (`WATERMARK FOR`).
    event_time: bool,
    /// A window operator is upstream of what is being built: its rows are aggregates.
    windowed: bool,
    /// A continuously updated GROUP BY is upstream, with this many keys: its output is
    /// an upsert stream, which only projections and HAVING may follow for now.
    updated: Option<usize>,
    /// After a continuously updated GROUP BY: its operator's index, and each column of
    /// what is being built as an expression over the GROUP BY's output.
    post_group: Option<(usize, Arc<DFSchema>, Vec<Expr>)>,
    /// A join of changing results is upstream: what is built after it runs on its
    /// combined rows.
    join: Option<Box<Join>>,
    /// This builds one side of a join of changing results.
    in_side: bool,
    /// The sink the pipeline is built for, named in what the sides report.
    sink: String,
    /// A MERGE of a continuously updated result is upstream, at this operator index: what
    /// is built after it runs on the MERGE's rows, a stream.
    merged: Option<usize>,
    /// With `merged`: the columns of the result that hold its GROUP BY keys, in the order
    /// of the keys, which orders the rows the MERGE applies.
    merge_order: Vec<usize>,
}

impl Stage {
    /// Build the whole pipeline for `INSERT INTO sink <plan>` as one stage. Returns it with
    /// the names of the state tables and MERGE views it uses.
    pub(crate) fn build_whole(
        state: &SessionState,
        job: &Job,
        plan: &LogicalPlan,
        sink: &TableDef,
    ) -> Result<(Self, BTreeSet<String>)> {
        let mut builder = Builder {
            state,
            job,
            used: BTreeSet::new(),
            definitions: Vec::new(),
            event_time: false,
            windowed: false,
            updated: None,
            post_group: None,
            join: None,
            in_side: false,
            sink: sink.name.clone(),
            merged: None,
            merge_order: Vec::new(),
        };
        let mut ops = Vec::new();
        let source = builder.build(plan, &mut ops)?;
        // Bind to the sink by position, casting to its column types as Flink does.
        let produced = plan.schema();
        let mut exprs: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
        for (i, (field, target)) in produced.fields().iter().zip(sink.schema.fields()).enumerate() {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), i));
            if field.data_type() == target.data_type() {
                exprs.push(column);
            } else if datafusion::arrow::compute::can_cast_types(field.data_type(), target.data_type()) {
                exprs.push(Arc::new(CastExpr::new(column, target.data_type().clone(), None)));
            } else {
                bail!(
                    "INSERT INTO {}: column {} is {} but the query produces {}",
                    sink.name,
                    target.name(),
                    target.data_type(),
                    field.data_type()
                );
            }
        }
        // After a continuously updated GROUP BY, rows HAVING leaves out are deletes,
        // which carry only the key: NOT NULL is checked on the rest (in finish_group),
        // so the columns themselves may hold NULL.
        let schema = match builder.updated {
            Some(_) => Arc::new(Schema::new(
                sink.schema
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone().with_nullable(true))
                    .collect::<Vec<_>>(),
            )),
            None => sink.schema.clone(),
        };
        ops.push(Op::Project { exprs, schema });
        // The operators after a MERGE of a continuously updated result run on the MERGE's
        // rows, not on the result's.
        let merged = builder.merged.map(|at| {
            let tail = ops.split_off(at + 1);
            let Some(Op::Merge(merge)) = ops.pop() else {
                unreachable!("the MERGE is where the builder left it")
            };
            Merged {
                merge,
                tail,
                order: std::mem::take(&mut builder.merge_order),
            }
        });
        let not_null = sink
            .schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| !f.is_nullable())
            .map(|(i, f)| (i, f.name().clone()))
            .collect();
        if let Some(keys) = builder.updated {
            check_upsert_key(plan, sink, keys)?;
        }
        if builder.joined() {
            builder.check_missing_sides(plan, sink)?;
        }
        let definitions = builder.definitions;
        mark_written(&mut ops);
        let merge_closes = (0..ops.len()).map(|i| closes_merge(&ops, i)).collect();
        let windowed = ops.iter().any(Op::buffers);
        if windowed && job.tables[&source].event_time.is_none() {
            bail!(
                "INSERT INTO {}: a window needs event time; declare WATERMARK FOR on {source}",
                sink.name
            );
        }
        let waves = plan_waves(&ops);
        // The rows are a continuously updated result's current row per key, not an
        // append-only window's: the sink's key alone does not make them one.
        let keyed = builder.updated.is_some() || merged.is_some() || builder.join.is_some();
        let stage_end = ops.len();
        let mut pipeline = Stage {
            source,
            sink: sink.name.clone(),
            insert: "0.0".to_string(),
            ops,
            waves,
            not_null,
            definitions,
            merge_closes,
            watermark: Some(i64::MIN),
            late_rows: 0,
            window_bytes: 0,
            instance: (0, 1),
            restore_scan_nanos: 0,
            group_cache: crate::group::CACHE_GROUPS,
            may_stop: false,
            stopped: None,
            unnested: 0,
            #[cfg(test)]
            lookup_runs: Default::default(),
            join: builder.join.take(),
            side: false,
            changed: BTreeMap::new(),
            merged,
            written: Vec::new(),
            query: String::new(),
            logged: std::collections::HashSet::new(),
            keyed,
            chunk_keys: STEP_CHUNK_KEYS,
            largest: 0,
            in_step: false,
            reads: true,
            stage_end,
            stage_start: 0,
            outbox: Vec::new(),
            time_driven: false,
            #[cfg(test)]
            take_calls: 0,
        };
        pipeline.set_insert("0.0".to_string());
        let whole = 0..pipeline.ops.len();
        pipeline.set_range(whole);
        // A GROUP BY's stored state is read through everything after it (its last-sent
        // rows are in the format of the operators that follow), and a join's through the
        // join's shape, so its definition covers the whole query, and the MERGE that
        // reads its result.
        // The sink is part of it: swapping two INSERTs of one query would otherwise give
        // each the other's state and logged keys.
        let mut query = format!("sink: {}\n{}", sink.name, plan.display_indent_schema());
        if let Some(merged) = &pipeline.merged {
            query.push_str(&format!("\nmerge:\n{}", merged.merge.definition));
        }
        pipeline.seal(&query, None);
        pipeline.query = query.clone();
        if let Some(join) = &mut pipeline.join {
            for (s, side) in join.sides.iter_mut().enumerate() {
                side.seal(&query, Some(s));
            }
        }
        Ok((pipeline, builder.used))
    }

    /// Add the whole query (and, for a side of a join, which side) to the definition of
    /// each continuously updated GROUP BY, so a change anywhere in the query is refused
    /// when its stored state is restored.
    fn seal(&mut self, query: &str, side: Option<usize>) {
        for (i, definition) in &mut self.definitions {
            if matches!(self.ops[*i], Op::Group(_)) {
                definition.push_str(&format!("\nquery:\n{query}"));
                if let Some(s) = side {
                    definition.push_str(&format!("\nside {s}"));
                }
            }
        }
    }

    /// Name the INSERT (and branch of its `UNION ALL`s) the pipeline belongs to, which
    /// names its stored state. Each side of a join has state of its own.
    pub fn set_insert(&mut self, insert: String) {
        if let Some(join) = &mut self.join {
            for (s, side) in join.sides.iter_mut().enumerate() {
                side.set_insert(format!("{insert}.s{s}"));
                for stage in &mut join.lanes[s] {
                    stage.set_insert(format!("{insert}.s{s}"));
                }
            }
        }
        self.insert = insert;
    }

    /// Run input rows through the pipeline. Returns rows for the sink.
    pub fn process(&mut self, rows: Rows, store: &mut StateStore) -> Result<Vec<Changes>> {
        let changes = if let Some(join) = &mut self.join {
            for side in &mut join.sides {
                side.run_from(0, rows.clone(), store)?;
            }
            self.join_step(store)?
        } else {
            self.run_from(0, rows, store)?
        };
        self.merge(changes, store)
    }

    /// The last continuously updated GROUP BY after operator `producer`: the keyed result
    /// its rows end in.
    fn terminal_after(&self, producer: usize) -> Option<usize> {
        (producer + 1..self.ops.len()).rfind(|&i| matches!(self.ops[i], Op::Group(_)))
    }

    /// The types of the key values operator `producer` hands back: a window's or GROUP
    /// BY's key row, before any aggregate values are appended.
    fn op_key_types(&self, producer: usize) -> &[DataType] {
        match &self.ops[producer] {
            Op::Window(window) => window.key_types(),
            Op::GroupBy(group) => group.key_types(),
            Op::Group(group) => group.key_types(),
            _ => &[],
        }
    }

    /// The columns of the rows operator `producer` hands on that hold the terminal GROUP
    /// BY's key, traced back through the operators between them: projections and filters
    /// pass a key column on, and a GROUP BY or window hands its own keys on. `None` when a
    /// key is computed (a projection's expression, an operator's aggregate), which the
    /// rows themselves must be searched for ([`Self::evaluate_keys`]).
    fn trace_key_columns(&self, producer: usize, at: usize) -> Option<Vec<usize>> {
        let Op::Group(group) = &self.ops[at] else {
            return None;
        };
        let mut columns = group.key_columns()?;
        for i in (producer + 1..at).rev() {
            columns = match &self.ops[i] {
                Op::Filter(_) => columns,
                Op::Having(_) => return None,
                Op::Project { exprs, .. } => columns
                    .into_iter()
                    .map(|c| window::column_index(&exprs[c]))
                    .collect::<Option<Vec<_>>>()?,
                Op::Group(group) => {
                    let keys = group.key_columns()?;
                    columns
                        .into_iter()
                        .map(|c| keys.get(c).copied())
                        .collect::<Option<Vec<_>>>()?
                }
                Op::GroupBy(group) => {
                    let keys = group.key_columns()?;
                    let width = group.key_types().len();
                    columns
                        .into_iter()
                        .map(|c| (c < width).then(|| keys.get(c)).flatten().copied())
                        .collect::<Option<Vec<_>>>()?
                }
                Op::Window(window) => {
                    let keys = window.key_columns()?;
                    let at_window = window.window_at();
                    columns
                        .into_iter()
                        .map(|c| match c.cmp(&at_window) {
                            std::cmp::Ordering::Less => keys.get(c).copied(),
                            std::cmp::Ordering::Equal => None,
                            std::cmp::Ordering::Greater => keys.get(c - 1).copied(),
                        })
                        .collect::<Option<Vec<_>>>()?
                }
                // The rows on the left keep their columns where they were; the looked-up
                // columns follow them.
                Op::Lookup(lookup) => {
                    let left = lookup.schema.fields().len() - lookup.columns.len();
                    columns
                        .into_iter()
                        .map(|c| (c < left).then_some(c))
                        .collect::<Option<Vec<_>>>()?
                }
                // UNNEST keeps every other column and expands the list column into it; a
                // key read from an element is not a column of the rows before it.
                Op::Unnest(unnest) => columns
                    .into_iter()
                    .map(|c| {
                        (c != unnest.column)
                            .then(|| unnest.dependencies.get(c))
                            .flatten()
                            .copied()
                    })
                    .collect::<Option<Vec<_>>>()?,
                _ => return None,
            };
        }
        Some(columns)
    }

    /// The terminal GROUP BY `at`'s key columns, or the columns its key expressions
    /// read, in its input row.
    fn terminal_key_refs(&self, at: usize) -> Vec<usize> {
        let Op::Group(group) = &self.ops[at] else {
            return Vec::new();
        };
        if let Some(columns) = group.key_columns() {
            return columns;
        }
        let mut out = Vec::new();
        for key in group.keys() {
            out.extend(expr_columns(key));
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    /// The columns of the producer's rows that the terminal GROUP BY's key needs, traced
    /// back through every operator between them, or `None` when one of them cannot be
    /// read from those rows (an intervening aggregate, a window value, an `UNNEST`).
    fn needed_columns(&self, producer: usize, at: usize, start: &[usize]) -> Option<Vec<usize>> {
        let mut cols = start.to_vec();
        for i in (producer + 1..at).rev() {
            let mut next = Vec::new();
            match &self.ops[i] {
                Op::Project { exprs, .. } => {
                    for &c in &cols {
                        next.extend(expr_columns(exprs.get(c)?));
                    }
                }
                Op::Lookup(lookup) => {
                    if lookup.inner || lookup.written_by_pipeline {
                        return None;
                    }
                    let left = lookup.schema.fields().len() - lookup.columns.len();
                    for &c in &cols {
                        if c < left {
                            next.push(c);
                        }
                    }
                    for key in &lookup.key {
                        next.extend(expr_columns(key));
                    }
                }
                Op::Window(window) => {
                    let n = window.key_types().len();
                    for &c in &cols {
                        if c == window.window_at() || c >= n {
                            return None;
                        }
                        let key = if c < window.window_at() { c } else { c - 1 };
                        next.extend(expr_columns(&window.keys()[key]));
                    }
                }
                Op::GroupBy(group) => {
                    let n = group.key_types().len();
                    for &c in &cols {
                        if c >= n {
                            return None;
                        }
                        next.extend(expr_columns(&group.keys()[c]));
                    }
                }
                Op::Group(group) => {
                    let n = group.key_types().len();
                    for &c in &cols {
                        if c >= n {
                            return None;
                        }
                        next.extend(expr_columns(&group.keys()[c]));
                    }
                }
                _ => return None,
            }
            cols = next;
            cols.sort_unstable();
            cols.dedup();
        }
        let available = match &self.ops[producer] {
            Op::Group(group) => group.key_types().len(),
            Op::Window(window) => window.schema().fields().len(),
            Op::GroupBy(group) => group.schema().fields().len(),
            _ => 0,
        };
        cols.iter().all(|&c| c < available).then_some(cols)
    }

    /// How the rows a producer hands on give the key of the keyed result they end in. A
    /// key evaluated through later operators runs on batches padded to each operator's
    /// planned schema (see [`pad_key_batch`]), so every path that lets it read a padded
    /// column must be `Unknown`.
    fn key_source(&self, producer: usize) -> KeySource {
        let Some(at) = self.terminal_after(producer) else {
            return KeySource::Own;
        };
        // A key made by random() or uuid() cannot be known before the rows are made.
        if let Op::Group(group) = &self.ops[at]
            && (!group.drawn().is_empty() || group.keys().iter().any(is_volatile))
        {
            return KeySource::Unknown;
        }
        let width = self.op_key_types(producer).len();
        if let Some(columns) = self.trace_key_columns(producer, at)
            && columns.iter().all(|&c| c < width)
        {
            return KeySource::Columns(at, columns);
        }
        // A key evaluated from the rows cannot be evaluated through a filter: the filter
        // selects rows by columns a key-only batch does not carry (a window's aggregate,
        // for example). A key read from the operator's own key columns above is
        // unaffected: the filter runs on the real rows when the chunk does.
        if (producer + 1..at).any(|i| matches!(self.ops[i], Op::Filter(_))) {
            return KeySource::Unknown;
        }
        // A GROUP BY's due values are only its key row: a lookup over its aggregates
        // cannot be run from them.
        if matches!(self.ops[producer], Op::Group(_))
            && (producer + 1..at).any(|i| matches!(self.ops[i], Op::Lookup(_)))
        {
            return KeySource::Unknown;
        }
        let refs = self.terminal_key_refs(at);
        if self.needed_columns(producer, at, &refs).is_some() {
            return KeySource::Evaluate(at);
        }
        KeySource::Unknown
    }

    /// The key of each row a producer hands on, in the format of the keyed result it ends
    /// in (a join side's own key; [`Join::join_keys`] maps it to the join's).
    fn producer_keys(&mut self, producer: usize, taken: &mut Taken, store: &mut StateStore) -> Result<Vec<Key>> {
        match self.key_source(producer) {
            KeySource::Own => taken.keys(self.op_key_types(producer)),
            KeySource::Columns(at, columns) => {
                let Op::Group(group) = &self.ops[at] else {
                    unreachable!("a terminal key is a GROUP BY's")
                };
                let producer_group = match &self.ops[producer] {
                    Op::Group(group) => Some(group.as_ref()),
                    _ => None,
                };
                taken.keys_at(&columns, group, producer_group)
            }
            KeySource::Evaluate(at) => self.evaluate_keys(producer, at, taken, store),
            KeySource::Unknown => bail!(
                "INSERT INTO {}: a step asked for a result key the due rows do not give",
                self.sink
            ),
        }
    }

    /// Run one operator between a producer and its terminal GROUP BY in the key's
    /// evaluation. The rows are padded to each operator's planned schema (see
    /// [`pad_key_batch`]); a filter never reaches here, because `key_source` finds no key
    /// through one.
    fn key_step(&mut self, i: usize, rows: &mut Rows, store: &mut StateStore) -> Result<()> {
        match &self.ops[i] {
            // The padded columns may be null where the planned projection's schema says a
            // column is not: only the key is meant here, so the projection's fields are
            // made nullable for the key walk (the terminal key reads the real columns).
            Op::Project { exprs, schema } => {
                let eval = match &rows.times {
                    Some(times) => event_time::batch_with(&rows.batch, times)?,
                    None => rows.batch.clone(),
                };
                let columns = exprs
                    .iter()
                    .map(|e| e.evaluate(&eval)?.into_array(rows.batch.num_rows()))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                let nullable = Arc::new(Schema::new(
                    schema
                        .fields()
                        .iter()
                        .map(|field| field.as_ref().clone().with_nullable(true))
                        .collect::<Vec<_>>(),
                ));
                let options = RecordBatchOptions::new().with_row_count(Some(rows.batch.num_rows()));
                *rows = Rows {
                    batch: RecordBatch::try_new_with_options(nullable, columns, &options)?,
                    times: rows.times.clone(),
                    watermarks: None,
                    judged: None,
                    keys: None,
                };
            }
            Op::Lookup(lookup) => {
                let eval = match &rows.times {
                    Some(times) => event_time::batch_with(&rows.batch, times)?,
                    None => rows.batch.clone(),
                };
                let (batch, kept) = lookup.run(&rows.batch, &eval, store, true)?;
                // An inner lookup is `Unknown` (`needed_columns` refuses it), so this
                // walk cannot see one; the mask and row-count guards keep a future key
                // path from misaligning the items if it ever does.
                if kept.is_some() || batch.num_rows() != rows.batch.num_rows() {
                    bail!("a lookup between a window and its key dropped rows a step cannot key");
                }
                *rows = Rows {
                    batch,
                    times: rows.times.clone(),
                    watermarks: None,
                    judged: None,
                    keys: None,
                };
            }
            Op::Filter(_) => {
                bail!("a step cannot read a key through a filter")
            }
            Op::Window(window) => {
                let batch = window.key_batch(&rows.batch, rows.times.as_ref())?;
                let schema = window.schema().clone();
                *rows = Rows {
                    batch: pad_key_batch(batch, &schema)?,
                    times: rows.times.clone(),
                    watermarks: None,
                    judged: None,
                    keys: None,
                };
            }
            Op::GroupBy(group) => {
                let batch = group.key_batch(&rows.batch, rows.times.as_ref())?;
                let schema = group.schema().clone();
                *rows = Rows {
                    batch: pad_key_batch(batch, &schema)?,
                    times: rows.times.clone(),
                    watermarks: None,
                    judged: None,
                    keys: None,
                };
            }
            Op::Group(group) => {
                let batch = group.key_batch(&rows.batch)?;
                let schema = group.schema().clone();
                *rows = Rows {
                    batch: pad_key_batch(batch, &schema)?,
                    times: rows.times.clone(),
                    watermarks: None,
                    judged: None,
                    keys: None,
                };
            }
            Op::Having(_) | Op::Unnest(_) | Op::Merge(_) => {
                bail!("a step cannot read a key through this operator")
            }
        }
        Ok(())
    }

    /// The terminal GROUP BY's key evaluated on the rows `producer` hands back, for a key
    /// that is not a column of them unchanged. A closed window's rows are evaluated a block
    /// at a time, so a step never holds more than a block's.
    fn evaluate_keys(
        &mut self,
        producer: usize,
        at: usize,
        taken: &mut Taken,
        store: &mut StateStore,
    ) -> Result<Vec<Key>> {
        const BLOCK: usize = 4_096;
        match taken {
            Taken::Closes(closed) => {
                let mut keys = Vec::with_capacity(closed.len());
                let mut kept = Vec::with_capacity(closed.len());
                let mut rest = std::mem::take(closed).into_iter();
                loop {
                    let mut block: Vec<window::Closed> = rest.by_ref().take(BLOCK).collect();
                    if block.is_empty() {
                        break;
                    }
                    let (batch, times) = match &self.ops[producer] {
                        Op::Window(window) => window.emitted(&mut block)?,
                        Op::GroupBy(group) => group.emitted(&mut block)?,
                        _ => unreachable!("only a window hands closed rows back"),
                    };
                    let mut rows = Rows {
                        batch,
                        times: Some(times),
                        watermarks: None,
                        judged: None,
                        keys: None,
                    };
                    for i in producer + 1..at {
                        self.key_step(i, &mut rows, store)?;
                    }
                    let Op::Group(group) = &self.ops[at] else {
                        unreachable!("a terminal key is a GROUP BY's")
                    };
                    keys.extend(group.encode_batch_keys(&rows.batch)?);
                    kept.extend(block);
                }
                drop(rest);
                *closed = kept;
                Ok(keys)
            }
            Taken::Due(due) => {
                let Op::Group(producer_group) = &self.ops[producer] else {
                    unreachable!("a due key comes from a continuously updated GROUP BY");
                };
                let keys: Vec<Key> = due.iter().map(|due| due.key.clone()).collect();
                let decoded = producer_group.decode_keys(&keys)?;
                let schema = producer_group.schema().clone();
                let key_fields = schema.fields()[..decoded.len()]
                    .iter()
                    .map(|field| field.as_ref().clone().with_nullable(true))
                    .collect::<Vec<_>>();
                let key_batch = RecordBatch::try_new(Arc::new(Schema::new(key_fields)), decoded)?;
                let mut rows = Rows {
                    batch: pad_key_batch(key_batch, &schema)?,
                    times: None,
                    watermarks: None,
                    judged: None,
                    keys: None,
                };
                for i in producer + 1..at {
                    self.key_step(i, &mut rows, store)?;
                }
                let Op::Group(group) = &self.ops[at] else {
                    unreachable!("a terminal key is a GROUP BY's")
                };
                let keys = group.encode_batch_keys(&rows.batch)?;
                Ok(keys)
            }
        }
    }

    /// Where this stage's operators end.
    pub(crate) fn stage_end(&self) -> usize {
        self.stage_end
    }

    fn is_cut(&self) -> bool {
        self.stage_end < self.ops.len()
    }

    /// Take what this stage has sent the stages after it since the last call, in order.
    pub(crate) fn take_outbox(&mut self) -> Vec<Msg> {
        std::mem::take(&mut self.outbox)
    }

    /// Run `rows` through the operators from `k` on: those of this stage, and what reaches
    /// the operators of the stages after it is sent on, as a message.
    fn continue_at(&mut self, k: usize, rows: Rows, store: &mut StateStore) -> Result<Vec<Changes>> {
        if k < self.stage_end || !self.is_cut() {
            return self.run_from(k, rows, store);
        }
        self.send_rows(rows);
        Ok(Vec::new())
    }

    /// Send rows to the stage after this one.
    fn send_rows(&mut self, rows: Rows) {
        if rows.batch.num_rows() > 0 {
            self.outbox.push(Msg::Rows(rows));
        }
    }

    /// Take in what the stage before sent: rows to run through this stage's operators, the
    /// watermark field it set, the advance of the watermark it made (this stage advances its
    /// own operators then, taking what is due and nothing else), or a GROUP BY's changes
    /// for the GROUP BY over them that begins this stage. What reaches the sink comes back.
    pub(crate) fn apply(&mut self, message: Msg, store: &mut StateStore) -> Result<Applied> {
        let mut applied = Applied::default();
        match message {
            Msg::Rows(rows) => applied.changes = self.run_from(self.stage_start, rows, store)?,
            Msg::Mark(watermark) => {
                if self.reads {
                    self.set_watermark(watermark);
                } else if self.is_cut() {
                    self.outbox.push(Msg::Mark(watermark));
                }
            }
            Msg::Rewind(watermark) => {
                if self.reads {
                    self.rewind_watermark(watermark);
                } else if self.is_cut() {
                    self.outbox.push(Msg::Rewind(watermark));
                }
            }
            Msg::Advance { watermark, before } => {
                if self.reads {
                    for i in self.stage_start..self.stage_end {
                        self.advance_op(i, watermark, before, store, &mut applied.changes)?;
                    }
                }
                if self.is_cut() {
                    self.outbox.push(Msg::Advance { watermark, before });
                }
            }
            Msg::Step { watermark, before } => {
                let began = match before {
                    Some(before) => Some(before),
                    None if !self.reads => None,
                    None => {
                        let held = self.wm();
                        (watermark > held).then_some(held)
                    }
                };
                match (before, began) {
                    // A stage that holds no watermark passes the step on untouched.
                    (None, None) if !self.reads => {
                        if self.is_cut() {
                            self.outbox.push(Msg::Step {
                                watermark,
                                before: None,
                            });
                        }
                    }
                    // The stage's own gate: at or below its watermark there is nothing to do.
                    (None, None) => {}
                    (_, Some(before)) => {
                        if self.reads {
                            debug_assert!(watermark >= self.wm(), "a step lowers a stage's watermark");
                            self.watermark = Some(watermark);
                        }
                        if self.is_cut() {
                            self.outbox.push(Msg::Step {
                                watermark,
                                before: Some(before),
                            });
                        }
                        applied.began = Some(before);
                    }
                    (Some(_), None) => unreachable!("a step that began has its before"),
                }
            }
            Msg::Updates(updates) => applied.changes = self.enter_updates(updates, store)?.into_iter().collect(),
            Msg::Sides(_) => bail!("a join's grouped side messages are read by its instance"),
            Msg::Resume(parts) => {
                let mut parts = parts.into_iter();
                for part in parts.by_ref() {
                    applied.changes.extend(self.run_from(part.at, part.rows, store)?);
                    if self.stopped.is_some() {
                        break;
                    }
                }
                // Those not reached run after what the stopped one left.
                for part in parts {
                    self.stop_with(part);
                }
            }
        }
        Ok(applied)
    }

    /// A GROUP BY's changes arrive at the GROUP BY over them, which begins this stage.
    pub(crate) fn enter_updates(&mut self, updates: group::Updates, store: &mut StateStore) -> Result<Option<Changes>> {
        let j = self.stage_start;
        let table = self.group_table(j);
        let Op::Group(over) = &mut self.ops[j] else {
            unreachable!("a stage entered by changes begins with a GROUP BY over them")
        };
        let evaluated = over.process_changes(&updates, store, &table)?;
        self.finish_group(j, evaluated, store)
    }

    /// Run the operators `range` of the list in this stage.
    fn set_range(&mut self, range: Range<usize>) {
        self.stage_start = range.start;
        self.stage_end = range.end;
        self.reads = self.ops[range]
            .iter()
            .any(|op| matches!(op, Op::Window(_) | Op::GroupBy(_) | Op::Group(_)));
        self.watermark = self.reads.then(|| self.watermark.unwrap_or(i64::MIN));
    }

    /// Whether the stages after this one have time-driven work the stage must send every rise
    /// of the watermark for: a window, a GROUP BY of windows, or a GROUP BY that a watermark
    /// can make due. Not when this stage's windows hold only operators after them that
    /// [`closes_merge`] accepts: such a GROUP BY of windows closes at its producer's window
    /// end or later, so the producer's own advance is the only point it needs, and the
    /// producer may defer and merge its closes as main does. Where that cannot be shown the
    /// answer is yes: correct, if slower.
    fn time_driven_after(&self) -> bool {
        let later = self.ops[self.stage_end..].iter().any(|op| match op {
            Op::Window(_) | Op::GroupBy(_) => true,
            Op::Group(group) => group.can_be_due(),
            _ => false,
        });
        if !later {
            return false;
        }
        let buffering: Vec<usize> = (self.stage_start..self.stage_end)
            .filter(|&i| self.ops[i].buffers())
            .collect();
        // Only a stage that buffers sends rises: the rows of any other carry their stamps.
        !buffering.is_empty() && !buffering.iter().all(|&i| self.merge_closes[i])
    }

    /// The watermark the stage holds: only a stage that reads one is asked.
    pub(crate) fn wm(&self) -> i64 {
        self.watermark.expect("a stage that reads the watermark holds one")
    }

    /// Raise the watermark field, as main assigns its single one; the stages after this one
    /// are told, in order with the rows sent them. A field is never lowered this way.
    fn set_watermark(&mut self, watermark: i64) {
        debug_assert!(
            watermark >= self.wm(),
            "a watermark was lowered: {watermark} below {}",
            self.wm()
        );
        self.watermark = Some(watermark);
        if self.is_cut() {
            self.outbox.push(Msg::Mark(watermark));
        }
    }

    /// Set the field back, at the end of a scoped set: the only place main lowers it.
    fn rewind_watermark(&mut self, watermark: i64) {
        self.watermark = Some(watermark);
        if self.is_cut() {
            self.outbox.push(Msg::Rewind(watermark));
        }
    }

    /// Note that an operator is asked for the work a watermark made due; counted only in
    /// tests.
    fn count_asked(&mut self) {
        #[cfg(test)]
        {
            self.take_calls += 1;
        }
    }

    /// Operator `i` as one whose work comes due by timers.
    fn timed(&mut self, i: usize) -> Result<&mut dyn Timed> {
        match &mut self.ops[i] {
            Op::Window(window) => Ok(&mut window.closing),
            Op::GroupBy(group) => Ok(&mut group.closing),
            Op::Group(group) => Ok(group.as_mut()),
            _ => bail!("only an operator with timers is asked for them"),
        }
    }

    /// Whether operator `i` makes work due at a watermark: a window, or a GROUP BY whose
    /// result a watermark can change.
    fn has_timers(&self, i: usize) -> bool {
        match &self.ops[i] {
            Op::Window(_) | Op::GroupBy(_) => true,
            Op::Group(group) => group.can_be_due(),
            _ => false,
        }
    }

    /// Whether a step takes operator `i`'s work straight from its timers, a chunk at a
    /// time: its rows go to a stream sink, each due key is the result's own key, or the
    /// result key is not known until the rows are made. Otherwise the step sorts the due
    /// keys by result key first, so a chunk holds all of a key's due work where it can.
    fn reads_timers_directly(&self, i: usize) -> bool {
        if !self.keyed {
            return true;
        }
        match self.key_source(i) {
            KeySource::Own => true,
            KeySource::Columns(at, columns) => {
                let width = self.op_key_types(i).len();
                matches!(self.ops[i], Op::Group(_))
                    && self.op_key_types(at).len() == width
                    && columns.into_iter().eq(0..width)
            }
            KeySource::Evaluate(_) => false,
            KeySource::Unknown => true,
        }
    }

    /// Whether the result key of operator `i`'s due work can be read before its rows are
    /// made.
    fn reads_key(&self, i: usize) -> bool {
        !matches!(self.key_source(i), KeySource::Unknown)
    }

    /// The name of the table operator `i` keeps its state under.
    fn op_table(&self, i: usize) -> String {
        match &self.ops[i] {
            Op::Group(_) => self.group_table(i),
            _ => format!("window/{}/{i}", self.insert),
        }
    }

    /// The next chunk of operator `i`'s due work from its timers, at most `chunk_keys`
    /// keys of it, or `None` when none is left. A window's closes are taken; a GROUP BY's
    /// keys stay scheduled until the chunk evaluates them.
    fn next_chunk(&mut self, i: usize, watermark: i64, store: &mut StateStore) -> Result<Option<Work>> {
        self.count_asked();
        let (table, max) = (self.op_table(i), self.chunk_keys);
        let timers = self.timed(i)?.next_timers(watermark, max, store, &table)?;
        self.work_of(i, timers, store)
    }

    /// The work of operator `i`'s due `timers`, not evaluated.
    fn work_of(&mut self, i: usize, timers: Vec<Timer>, store: &mut StateStore) -> Result<Option<Work>> {
        if timers.is_empty() {
            return Ok(None);
        }
        let table = self.op_table(i);
        Ok(Some(match &mut self.ops[i] {
            Op::Window(window) => Work::Closes(window.take_timers(&timers, store, &table)?),
            Op::GroupBy(group) => Work::Closes(group.take_timers(&timers, store, &table)?),
            Op::Group(group) => Work::Due(group.dues(timers)?),
            _ => unreachable!("only an operator with timers has any"),
        }))
    }

    /// A reader over operator `i`'s timers due at `watermark`, for a step that sorts them
    /// before it takes any.
    fn due_reader(&mut self, i: usize, watermark: i64, store: &StateStore) -> Result<DueReader> {
        self.count_asked();
        let table = self.op_table(i);
        self.timed(i)?.due_reader(watermark, store, &table)
    }

    /// The next timers of a [`Self::due_reader`], with the key of the result each one's
    /// rows end in, taking none. Empty when the rest have been read.
    fn result_keys(
        &mut self,
        i: usize,
        reader: &mut DueReader,
        store: &mut StateStore,
    ) -> Result<(Vec<Timer>, Vec<Key>)> {
        let table = self.op_table(i);
        let timers = self.timed(i)?.read_due(reader, SORT_READ, store, &table)?;
        if timers.is_empty() {
            return Ok((timers, Vec::new()));
        }
        let mut taken = match &mut self.ops[i] {
            Op::Window(window) => Taken::Closes(window.peek_timers(&timers, store, &table)?),
            Op::GroupBy(group) => Taken::Closes(group.peek_timers(&timers, store, &table)?),
            Op::Group(group) => Taken::Due(group.dues(timers.clone())?),
            _ => unreachable!("only an operator with timers has a reader"),
        };
        let keys = self.producer_keys(i, &mut taken, store)?;
        ensure!(
            keys.len() == timers.len(),
            "a step's due keys and their result keys differ in number"
        );
        Ok((timers, keys))
    }

    /// The work operator `i` makes due at `watermark`, taken but not evaluated.
    fn take_op(&mut self, i: usize, watermark: i64, store: &mut StateStore) -> Result<Option<Taken>> {
        self.count_asked();
        let table = self.op_table(i);
        let taken = match &mut self.ops[i] {
            Op::Window(window) => {
                let closed = window.take_closed(watermark, store, &table)?;
                if closed.is_empty() {
                    return Ok(None);
                }
                Taken::Closes(closed)
            }
            Op::GroupBy(group) => {
                let closed = group.take_closed(watermark, store, &table)?;
                if closed.is_empty() {
                    return Ok(None);
                }
                Taken::Closes(closed)
            }
            Op::Group(group) => {
                let timers = group.next_timers(watermark, usize::MAX, store, &table)?;
                let due = group.dues(timers)?;
                if due.is_empty() {
                    return Ok(None);
                }
                Taken::Due(due)
            }
            _ => return Ok(None),
        };
        Ok(Some(taken))
    }

    /// Run one operator's chunk: evaluate the keys it took for the step, and run the rows
    /// through the operators after it. What reaches the sink comes back; a side of a join
    /// records its last GROUP BY's changes for the join instead.
    fn run_work(
        &mut self,
        op: usize,
        before: i64,
        watermark: i64,
        work: Work,
        store: &mut StateStore,
    ) -> Result<Vec<Changes>> {
        let changes = match work {
            Work::Closes(closed) => {
                let Some((batch, times)) = self.emit_closed(op, closed)? else {
                    return Ok(Vec::new());
                };
                self.saw(batch.num_rows());
                // A window's results reach the operators after it before the watermark that
                // closed it, so a window after it that this step also closes is still open
                // for them: they are judged at the watermark from before this step.
                let judged = Int64Array::from(vec![before; times.len()]);
                let rows = Rows {
                    batch,
                    times: Some(times),
                    watermarks: None,
                    judged: Some(judged),
                    keys: None,
                };
                self.continue_at(op + 1, rows, store)?
            }
            Work::Due(due) => {
                let table = self.group_table(op);
                let evaluated = match &mut self.ops[op] {
                    Op::Group(group) => group.maintain(&due, watermark, store, &table)?,
                    _ => unreachable!("a due key comes from a continuously updated GROUP BY"),
                };
                let Some(evaluated) = evaluated else {
                    return Ok(Vec::new());
                };
                self.saw(evaluated.batch.num_rows());
                self.finish_group(op, evaluated, store)?.into_iter().collect()
            }
        };
        self.saw_changes(&changes);
        Ok(changes)
    }

    /// The stage that runs operator `i` of a step's lane.
    fn lane_owner(&mut self, side: Option<usize>, i: usize) -> &mut Stage {
        match side {
            Some(s) => self
                .join
                .as_mut()
                .expect("a join's lane is a side")
                .lane_owner_mut(s, i),
            None => self,
        }
    }

    /// Note the rows of one batch a step handed on. An input batch's rows are not a step's
    /// (they are bounded by the fetch), so only a running step counts.
    fn saw(&mut self, rows: usize) {
        if self.in_step {
            self.largest = self.largest.max(rows);
        }
    }

    /// The groups the pipeline and its join's sides hold in memory.
    pub fn groups_in_memory(&self) -> usize {
        let sides: usize = self
            .join
            .as_ref()
            .map(|join| join.all_stages().map(Stage::groups_in_memory).sum())
            .unwrap_or(0);
        let own: usize = self
            .ops
            .iter()
            .map(|op| match op {
                Op::Group(group) => group.in_memory(),
                Op::Window(window) => window.in_memory(),
                Op::GroupBy(group) => group.in_memory(),
                _ => 0,
            })
            .sum();
        own + sides
    }

    /// Say whether a step, or a re-emit, is running: its batches are counted, and an input
    /// batch's are not.
    fn set_stepping(&mut self, on: bool) {
        self.in_step = on;
        if let Some(join) = &mut self.join {
            for side in join.all_stages_mut() {
                side.set_stepping(on);
            }
        }
    }

    fn saw_changes(&mut self, changes: &[Changes]) {
        for change in changes {
            self.saw(change.batch.num_rows());
        }
    }

    /// The most rows one batch of a step has held: a producer's rows as it made them, the
    /// operators after it, the join's images and rows, and the chunk handed on (which is
    /// also the MERGE's rows). A step keeps it within `chunk_keys` due timers' rows (see
    /// [`Self::set_chunk_keys`]), however many are due.
    pub fn largest_step_batch(&self) -> usize {
        let sides = self.join.as_ref().map_or(0, |join| {
            join.all_stages().map(Stage::largest_step_batch).max().unwrap_or(0)
        });
        self.largest.max(sides)
    }

    /// Set how many due timers one chunk of a step takes: [`STEP_CHUNK_KEYS`] in
    /// production; a test sets it above a job's due work to run the same job as one batch.
    pub fn set_chunk_keys(&mut self, keys: usize) {
        if let Some(join) = &mut self.join {
            for side in join.all_stages_mut() {
                side.set_chunk_keys(keys);
            }
        }
        self.chunk_keys = keys.max(1);
    }

    /// The keys written to the sink (or applied by the MERGE) since the last call.
    pub fn take_written(&mut self) -> Vec<Vec<u8>> {
        let mut keys = std::mem::take(&mut self.written);
        keys.sort();
        keys.dedup();
        keys
    }

    /// The query the keys of [`Self::take_written`] belong to.
    pub fn query(&self) -> &str {
        &self.query
    }

    /// Log, durably, those of `keys` (from [`Self::take_written`]) not yet logged since the
    /// last checkpoint, before their rows are sent. Returns how many were new; when none
    /// were, nothing is committed.
    pub fn log_written(&mut self, store: &mut StateStore, keys: Vec<Vec<u8>>) -> Result<usize> {
        let new: Vec<Vec<u8>> = keys.into_iter().filter(|k| !self.logged.contains(k)).collect();
        if new.is_empty() {
            return Ok(0);
        }
        store.log_written(&self.insert, &self.query, &new)?;
        let count = new.len();
        self.logged.extend(new);
        Ok(count)
    }

    /// A checkpoint cleared the log: no key is logged any more.
    pub fn forget_logged(&mut self) {
        self.logged.clear();
    }

    /// The rows of one chunk of a re-emit: see [`Pipeline::reemit`].
    pub(crate) fn reemit_chunk(&mut self, keys: &[Vec<u8>], store: &mut StateStore) -> Result<Vec<Changes>> {
        // The terminal GROUP BY, which holds the keys' rows, is in the last stage.
        if let Some(join) = &mut self.join {
            let images = join.current(keys, store)?;
            let new = self.after_join(images.new, store)?;
            let deleted = BooleanArray::from_iter(images.new_present.iter().map(|p| p.map(|p| !p)));
            Ok(vec![Changes {
                batch: new.batch,
                deleted: Some(deleted),
            }])
        } else {
            self.reemit_group(keys, store)
        }
    }

    fn reemit_group(&mut self, keys: &[Vec<u8>], store: &mut StateStore) -> Result<Vec<Changes>> {
        let i = self.terminal();
        let table = self.group_table(i);
        let keys: Vec<Key> = keys.iter().map(|k| Key::from(k.as_slice())).collect();
        let Op::Group(group) = &self.ops[i] else { unreachable!() };
        let key_columns = group.decode_keys(&keys)?;
        // The rows of a key that is not in the result: its key, NULLs, and then what
        // follows the GROUP BY (HAVING is what left it out).
        let mut rows = Rows {
            batch: group.absent_rows(key_columns.clone())?,
            times: Some(Int64Array::from(vec![0; keys.len()])),
            watermarks: None,
            judged: None,
            keys: None,
        };
        for op in &self.ops[i + 1..] {
            match op {
                Op::Having(_) => {}
                // The NULLs may be where the query's schema has none: only the key is
                // meant, so the rows are not checked against it.
                Op::Project { exprs, schema } => {
                    let eval = event_time::batch_with(&rows.batch, rows.times.as_ref().expect("set above"))?;
                    let columns = exprs
                        .iter()
                        .map(|e| e.evaluate(&eval)?.into_array(rows.batch.num_rows()))
                        .collect::<datafusion::common::Result<Vec<_>>>()?;
                    let nullable = Arc::new(Schema::new(
                        schema
                            .fields()
                            .iter()
                            .map(|f| f.as_ref().clone().with_nullable(true))
                            .collect::<Vec<_>>(),
                    ));
                    let options = RecordBatchOptions::new().with_row_count(Some(rows.batch.num_rows()));
                    rows.batch = RecordBatch::try_new_with_options(nullable, columns, &options)?;
                }
                _ => bail!("an operator after a continuously updated GROUP BY is not a projection or HAVING"),
            }
        }
        let Op::Group(group) = &mut self.ops[i] else {
            unreachable!()
        };
        group.expect_output(&rows.batch.schema())?;
        let emitted = group.emitted(&key_columns, store, &table)?;
        let present = BooleanArray::from_iter(emitted.iter().map(|row| Some(row.is_some())));
        let held = group.decode_output(&emitted)?;
        let columns = held
            .iter()
            .zip(rows.batch.columns())
            .map(|(held, absent)| Ok(datafusion::arrow::compute::kernels::zip::zip(&present, held, absent)?))
            .collect::<Result<Vec<_>>>()?;
        let nullable = Arc::new(Schema::new(
            rows.batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        let options = RecordBatchOptions::new().with_row_count(Some(keys.len()));
        Ok(vec![Changes {
            batch: RecordBatch::try_new_with_options(nullable, columns, &options)?,
            deleted: Some(BooleanArray::from_iter(emitted.iter().map(|row| Some(row.is_none())))),
        }])
    }

    /// Where the pipeline ends in a MERGE of a continuously updated result, apply the
    /// MERGE to each row the result wrote (not the keys it deleted), in the order it
    /// wrote them, and run what follows the MERGE on the rows it returns. The rows come
    /// from the settled result, so they are the same whatever the batching, the cache or
    /// recovery. They are not events, so they have no event time.
    fn merge(&self, changes: Vec<Changes>, store: &mut StateStore) -> Result<Vec<Changes>> {
        let Some(merged) = &self.merged else {
            return Ok(changes);
        };
        let mut out = Vec::new();
        for change in changes {
            // In key order, whatever order the events came in (a join's rows already are).
            let columns: Vec<ArrayRef> = merged.order.iter().map(|&c| change.batch.column(c).clone()).collect();
            let converter = RowConverter::new(columns.iter().map(|c| SortField::new(c.data_type().clone())).collect())?;
            let keys = converter.convert_columns(&columns)?;
            let mut written: Vec<usize> = (0..change.batch.num_rows())
                .filter(|&row| !change.deleted.as_ref().is_some_and(|d| d.value(row)))
                .collect();
            written.sort_by(|&a, &b| keys.row(a).cmp(&keys.row(b)));
            if written.is_empty() {
                continue;
            }
            // The chunk's rows have distinct keys, which the MERGE requires, so it applies
            // them as one batch and returns their rows in the same order.
            let at = UInt32Array::from_iter_values(written.iter().map(|&row| row as u32));
            let batch = datafusion::arrow::compute::take_record_batch(&change.batch, &at)?;
            let no_time = Int64Array::from(vec![0; batch.num_rows()]);
            let applied = merged.merge.apply(&batch, Some(&no_time), store)?;
            let mut rows = Rows {
                batch: applied,
                times: None,
                watermarks: None,
                judged: None,
                keys: None,
            };
            for (j, op) in merged.tail.iter().enumerate() {
                rows = self.run_op(op, rows, store, j + 1 == merged.tail.len())?;
                if rows.batch.num_rows() == 0 {
                    break;
                }
            }
            if rows.batch.num_rows() > 0 {
                out.push(Changes {
                    batch: rows.batch,
                    deleted: None,
                });
            }
        }
        Ok(out)
    }

    /// The combined rows of the keys the sides of a join just changed, through the
    /// operators after the join, as changes to the sink: a combined row the sink already
    /// holds unchanged is not written again, and a key leaving the result is a delete.
    /// What the sink holds is the combined row as it was before the step, which the join
    /// builds from the sides' old rows.
    fn join_step(&mut self, store: &mut StateStore) -> Result<Vec<Changes>> {
        let join = self.join.as_mut().expect("a join");
        let Some(images) = join.images(store)? else {
            return Ok(Vec::new());
        };
        self.saw(images.new.num_rows());
        let old = self.after_join(images.old, store)?;
        let new = self.after_join(images.new, store)?;
        // A MERGE's rows are checked against the sink after it.
        if self.merged.is_none() {
            self.check_not_null(&new.batch, Some(&images.new_present))?;
        }
        let fields = new
            .batch
            .schema()
            .fields()
            .iter()
            .map(|f| SortField::new(f.data_type().clone()))
            .collect();
        let converter = RowConverter::new(fields)?;
        let (before, after) = (
            converter.convert_columns(old.batch.columns())?,
            converter.convert_columns(new.batch.columns())?,
        );
        let mut indexes = Vec::new();
        let mut deletes = Vec::new();
        for r in 0..new.batch.num_rows() {
            match (images.old_present.value(r), images.new_present.value(r)) {
                (true, true) if before.row(r) == after.row(r) => {}
                (_, true) => {
                    indexes.push(r as u32);
                    deletes.push(false);
                    self.written.push(images.keys[r].clone());
                }
                (true, false) => {
                    indexes.push(r as u32);
                    deletes.push(true);
                    self.written.push(images.keys[r].clone());
                }
                (false, false) => {}
            }
        }
        if indexes.is_empty() {
            return Ok(Vec::new());
        }
        let out = vec![Changes {
            batch: datafusion::arrow::compute::take_record_batch(&new.batch, &UInt32Array::from(indexes))?,
            deleted: Some(BooleanArray::from(deletes)),
        }];
        self.saw_changes(&out);
        Ok(out)
    }

    /// Combined rows of a join through the operators after it.
    fn after_join(&mut self, batch: RecordBatch, store: &mut StateStore) -> Result<Rows> {
        // The rows are not events: nothing after the join reads the event time.
        let mut rows = Rows {
            times: Some(Int64Array::from(vec![0; batch.num_rows()])),
            batch,
            watermarks: None,
            judged: None,
            keys: None,
        };
        for j in 0..self.ops.len() {
            // NOT NULL is checked afterwards, on the rows in the result: a delete
            // carries only the key.
            rows = self.run(j, rows, store, false)?;
        }
        Ok(rows)
    }

    /// Make this pipeline a side of a join, whose last GROUP BY keeps each written key's
    /// old and new row for the join, and which sends rows of `schema`.
    fn read_by_join(&mut self, schema: &Schema) -> Result<()> {
        let i = self.terminal();
        let Op::Group(group) = &mut self.ops[i] else {
            unreachable!()
        };
        group.feed_changes();
        group.expect_output(schema)
    }

    /// The group aggregate that ends a side of a join, whose rows the join reads.
    fn terminal(&self) -> usize {
        self.ops
            .iter()
            .rposition(|op| matches!(op, Op::Group(_)))
            .expect("a side ends in a GROUP BY")
    }

    pub(crate) fn group(&self) -> &GroupAggregate {
        let Op::Group(group) = &self.ops[self.terminal()] else {
            unreachable!()
        };
        group
    }

    /// The row this side of a join last sent for each key (`None` if the key is not in
    /// its result).
    pub(crate) fn emitted(&mut self, keys: &[ArrayRef], store: &StateStore) -> Result<Vec<Option<Vec<u8>>>> {
        let i = self.terminal();
        let table = self.group_table(i);
        let Op::Group(group) = &mut self.ops[i] else {
            unreachable!()
        };
        group.emitted(keys, store, &table)
    }

    /// What this side of a join changed since the last call.
    pub(crate) fn take_changed(&mut self) -> BTreeMap<Key, KeyChange> {
        std::mem::take(&mut self.changed)
    }

    /// Advance the watermark for the operators from `start` on. Rows from the source
    /// reach no buffering operator before the first, so that is where the watermark
    /// matters.
    fn advance_from(&mut self, start: usize, watermark: i64, store: &mut StateStore) -> Result<Vec<Changes>> {
        if watermark <= self.wm() {
            return Ok(Vec::new());
        }
        // The rows a window emits reach the operators after it before this advance's
        // watermark (as in Flink), and are judged at the watermark from before it.
        let before = self.wm();
        self.set_watermark(watermark);
        let mut out = Vec::new();
        for i in start..self.stage_end {
            self.advance_op(i, watermark, before, store, &mut out)?;
            if self.stopped.is_some() {
                self.finish_by_step(watermark, before);
                return Ok(out);
            }
        }
        if self.is_cut() {
            self.outbox.push(Msg::Advance { watermark, before });
        }
        Ok(out)
    }

    /// An UNNEST stopped within the advance from `before` to `watermark` that a batch made:
    /// what it had left runs first, and a step to `watermark` does the rest of the advance
    /// (the later operators' work, and telling the stages after this one).
    fn finish_by_step(&mut self, watermark: i64, before: i64) {
        self.rewind_watermark(before);
        let stopped = self.stopped.as_mut().expect("an UNNEST stopped");
        stopped.first = std::mem::take(&mut stopped.parts);
        stopped.watermark = Some(watermark);
    }

    /// Advance one operator at `watermark`: emit what it makes due, run those rows through
    /// the operators after it, and re-evaluate a continuously updated GROUP BY's keys whose
    /// result changes by this watermark. The rows it emits are judged at `before`, the
    /// watermark from before this advance. This is the whole of one operator's work as one
    /// chunk; [`Step`] runs a step's work chunk by chunk instead.
    fn advance_op(
        &mut self,
        i: usize,
        watermark: i64,
        before: i64,
        store: &mut StateStore,
        out: &mut Vec<Changes>,
    ) -> Result<()> {
        let Some(taken) = self.take_op(i, watermark, store)? else {
            return Ok(());
        };
        out.extend(self.run_work(i, before, watermark, taken.whole(), store)?);
        Ok(())
    }

    /// Run the windows one input batch closed, recorded from operator `i` by
    /// [`Self::buffer`], through the operators after it, then advance the ones after it at
    /// the last close's watermark. Only closes [`closes_merge`] allows to run together are
    /// recorded, so this is the one-batch form of the advances each close would make. Each
    /// close's rows are judged at the watermark from before that close, as they would be
    /// if the closes ran one at a time.
    fn replay_closes(
        &mut self,
        i: usize,
        closes: Vec<(i64, i64, Vec<window::Closed>)>,
        store: &mut StateStore,
    ) -> Result<Vec<Changes>> {
        let Some(&(_, last, _)) = closes.last() else {
            return Ok(Vec::new());
        };
        // The merged closes are one advance from the watermark before the first close to
        // the last one's, so the operators after the window are advanced from there.
        let replay_before = closes.first().map_or(self.wm(), |close| close.0);
        let mut closed = Vec::new();
        let mut judged = Vec::new();
        for (before, _, windows) in closes {
            judged.extend(std::iter::repeat_n(before, windows.len()));
            closed.extend(windows);
        }
        let Some((batch, times)) = self.emit_closed(i, closed)? else {
            return Ok(Vec::new());
        };
        self.saw(batch.num_rows());
        let saved = self.wm();
        self.rewind_watermark(last);
        let rows = Rows {
            batch,
            times: Some(times),
            watermarks: None,
            judged: Some(Int64Array::from(judged)),
            keys: None,
        };
        let mut out = self.continue_at(i + 1, rows, store)?;
        for j in i + 1..self.stage_end {
            if self.stopped.is_some() {
                break;
            }
            self.advance_op(j, last, replay_before, store, &mut out)?;
        }
        if self.stopped.is_some() {
            // The batch's watermark may be past the last close, and nothing closes between.
            self.finish_by_step(saved, replay_before);
            return Ok(out);
        }
        if self.is_cut() {
            self.outbox.push(Msg::Advance {
                watermark: last,
                before: replay_before,
            });
        }
        self.rewind_watermark(saved);
        Ok(out)
    }

    /// Evaluate and emit the windows operator `i` closed.
    fn emit_closed(&self, i: usize, closed: Vec<window::Closed>) -> Result<Option<(RecordBatch, Int64Array)>> {
        match &self.ops[i] {
            Op::Window(window) => window.emit(closed),
            Op::GroupBy(group) => group.emit(closed),
            _ => unreachable!("only a buffering operator closes windows"),
        }
    }

    /// Run a continuously updated GROUP BY's rows (operator `i`'s) through the operators
    /// after it (projections and HAVING), then keep only what changes its result.
    /// Where a GROUP BY over its changes follows, the changes go to it, and its rows are
    /// finished in turn; otherwise they are the sink's.
    fn finish_group(&mut self, i: usize, evaluated: Evaluated, store: &mut StateStore) -> Result<Option<Changes>> {
        let next = (i + 1..self.ops.len()).find(|&j| matches!(self.ops[j], Op::Group(_)));
        // A GROUP BY over changes may begin the next stage: it is then fed there.
        let end = next.map_or(self.stage_end, |j| j.min(self.stage_end));
        let mut rows = Rows {
            batch: evaluated.batch,
            times: Some(evaluated.times),
            watermarks: None,
            judged: None,
            keys: None,
        };
        let mut present: Option<BooleanArray> = evaluated.present;
        for j in i + 1..end {
            if let Op::Having(predicate) = &self.ops[j] {
                let eval = event_time::batch_with(&rows.batch, rows.times.as_ref().expect("set above"))?;
                let value = predicate.evaluate(&eval)?.into_array(rows.batch.num_rows())?;
                let Some(mask) = value.as_any().downcast_ref::<BooleanArray>() else {
                    bail!("HAVING condition is not a boolean");
                };
                // A NULL condition does not keep the key (three-valued logic).
                let mask = match mask.nulls() {
                    Some(_) => datafusion::arrow::compute::prep_null_mask_filter(mask),
                    None => mask.clone(),
                };
                present = Some(match present {
                    Some(p) => datafusion::arrow::compute::and(&p, &mask)?,
                    None => mask,
                });
                continue;
            }
            // NOT NULL is checked below, on the keys still in the result: a delete
            // carries only the key.
            rows = self.run(j, rows, store, false)?;
        }
        // NOT NULL is the sink's: rows between two GROUP BYs may hold NULL.
        if next.is_none() && self.merged.is_none() {
            self.check_not_null(&rows.batch, present.as_ref())?;
        }
        // What a GROUP BY over these changes draws for each row, kept with it.
        if let Some(j) = next
            && let Op::Group(over) = &self.ops[j]
            && !over.drawn().is_empty()
        {
            rows.batch = with_drawn(&rows, over.drawn())?;
        }
        let Op::Group(group) = &mut self.ops[i] else {
            unreachable!()
        };
        let settled = group.settle(&rows.batch, present.as_ref())?;
        if settled.indexes.is_empty() {
            return Ok(None);
        }
        if let Some(j) = next {
            // A key that fails a condition between the two GROUP BYs is a delete: the
            // condition judges each image on its own (SQL.md).
            let updates = group.updates(settled, &rows.batch, rows.times.as_ref().expect("set above"))?;
            if j >= self.stage_end {
                self.outbox.push(Msg::Updates(updates));
                return Ok(None);
            }
            let table = self.group_table(j);
            let Op::Group(over) = &mut self.ops[j] else {
                unreachable!()
            };
            let evaluated = over.process_changes(&updates, store, &table)?;
            return self.finish_group(j, evaluated, store);
        }
        if self.side {
            // The join reads them, with the rows they replaced.
            settled.record(&mut self.changed);
            return Ok(None);
        }
        self.written.extend(settled.written().iter().map(|k| k.to_vec()));
        Ok(Some(Changes {
            batch: datafusion::arrow::compute::take_record_batch(&rows.batch, &settled.indexes)?,
            deleted: Some(settled.deletes),
        }))
    }

    /// The sink's NOT NULL columns hold no NULL in the rows still in the result (`present`).
    fn check_not_null(&self, batch: &RecordBatch, present: Option<&BooleanArray>) -> Result<()> {
        for (c, name) in &self.not_null {
            let column = batch.column(*c);
            let violated =
                (0..column.len()).any(|r| column.is_null(r) && present.is_none_or(|p| p.is_valid(r) && p.value(r)));
            if violated {
                bail!(
                    "column '{name}' of {} is NOT NULL but the query produced NULL",
                    self.sink
                );
            }
        }
        Ok(())
    }

    fn run_from(&mut self, start: usize, mut rows: Rows, store: &mut StateStore) -> Result<Vec<Changes>> {
        let last = self.ops.len() - 1;
        let mut i = start;
        while i < self.stage_end {
            if rows.batch.num_rows() == 0 {
                return Ok(Vec::new());
            }
            if self.ops[i].buffers() {
                return self.buffer(i, rows, store);
            }
            if matches!(self.ops[i], Op::Group(_)) {
                let table = self.group_table(i);
                let watermark = self.wm();
                let eval = match &rows.times {
                    Some(times) => event_time::batch_with(&rows.batch, times)?,
                    None => rows.batch.clone(),
                };
                let Op::Group(group) = &mut self.ops[i] else {
                    unreachable!()
                };
                let evaluated = group.process(
                    &rows.batch,
                    &eval,
                    rows.times.as_ref(),
                    rows.watermarks.as_ref(),
                    watermark,
                    rows.keys.as_ref(),
                    store,
                    &table,
                )?;
                return Ok(self.finish_group(i, evaluated, store)?.into_iter().collect());
            }
            // Rows resumed at an UNNEST that a row-wise segment holds go on inside it, as
            // they would have had the batch not stopped there.
            let resumed = match self.ops[i] {
                Op::Unnest(_) => self.segment_holding(i),
                _ => None,
            };
            if resumed.is_some() || self.ops[i].row_wise() {
                // The rows go through the stateful run in input order, in waves of rows
                // that touch no state key in common (a wave is one row where that cannot
                // be known), so each row sees the writes of the rows before it. The
                // operators after the segment take the rows as a batch again.
                let end = resumed.unwrap_or_else(|| segment_end(&self.ops, i));
                if self.ops[i..end].iter().any(|op| matches!(op, Op::Unnest(_))) {
                    let out = match resumed {
                        // What an UNNEST had left runs a piece at a time, as before.
                        Some(_) => self.run_segment_row(i, end, rows, store, &mut 0)?,
                        None => self.run_unnesting_segment(i, end, &rows, store)?,
                    };
                    let concatenated = concat_rows(out)?;
                    if let Some(stopped) = self.stopped.take() {
                        // What the segment made goes on now; the rest of it runs after
                        // whatever the operators after it leave to run.
                        let changes = match concatenated {
                            Some(rows) => self.run_from(end, rows, store)?,
                            None => Vec::new(),
                        };
                        for part in stopped.parts {
                            self.stop_with(part);
                        }
                        return Ok(changes);
                    }
                    let Some(concatenated) = concatenated else {
                        return Ok(Vec::new());
                    };
                    rows = concatenated;
                    i = end;
                    continue;
                }
                let waves = self.waves_of(i, &rows);
                let mut out = Vec::with_capacity(waves.len());
                for wave in waves {
                    out.extend(self.run_wave(i, end, rows.slice(wave.start, wave.len()), store, last)?);
                }
                let Some(concatenated) = concat_rows(out)? else {
                    return Ok(Vec::new());
                };
                rows = concatenated;
                i = end;
                continue;
            }
            if matches!(self.ops[i], Op::Unnest(_)) {
                return self.run_unnest(i, rows, store, |this, piece, store| this.run_from(i + 1, piece, store));
            }
            rows = self.run(i, rows, store, i == last)?;
            i += 1;
        }
        if self.stage_end < self.ops.len() {
            // The rows go on in the next stage.
            self.send_rows(rows);
            return Ok(Vec::new());
        }
        Ok(vec![Changes {
            batch: rows.batch,
            deleted: None,
        }])
    }

    /// The end of the row-wise segment that holds operator `at` past its first operator,
    /// if one does.
    fn segment_holding(&self, at: usize) -> Option<usize> {
        segments(&self.ops, self.stage_start)
            .take_while(|&(first, _)| first < at)
            .find_map(|(_, end)| (at < end).then_some(end))
    }

    /// Hand the rows `UNNEST` operator `at` makes of `rows` to `onward`, a piece of at most
    /// [`SLICE_ROWS`] at a time, each before the next is made. Where the batch may stop, it
    /// stops between two pieces, leaving the rest after whatever `onward` left to run.
    fn run_unnest<T>(
        &mut self,
        at: usize,
        rows: Rows,
        store: &mut StateStore,
        mut onward: impl FnMut(&mut Self, Rows, &mut StateStore) -> Result<Vec<T>>,
    ) -> Result<Vec<T>> {
        let mut out = Vec::new();
        let mut input = rows;
        loop {
            let Op::Unnest(unnest) = &self.ops[at] else {
                unreachable!()
            };
            let (piece, rest) = unnest.run(&input, SLICE_ROWS)?;
            self.unnested += piece.batch.num_rows();
            out.extend(onward(self, piece, store)?);
            let Some(rest) = rest else { break };
            if self.may_stop {
                self.stop_with(Part { at, rows: rest });
                break;
            }
            input = rest;
        }
        Ok(out)
    }

    fn stop_with(&mut self, part: Part) {
        self.stopped
            .get_or_insert_with(|| Stopped {
                watermark: None,
                first: Vec::new(),
                parts: Vec::new(),
            })
            .parts
            .push(part);
    }

    /// Run a row-wise segment that holds an `UNNEST` an input row at a time (so each row
    /// sees the writes of the rows before it), returning what comes out of it. Where the
    /// batch may stop, it does so once `UNNEST` has made [`SLICE_ROWS`] rows, leaving the
    /// input rows not yet run. (What comes out can be far fewer: a condition of the segment
    /// may drop rows whose writes are already made.)
    fn run_unnesting_segment(
        &mut self,
        i: usize,
        end: usize,
        rows: &Rows,
        store: &mut StateStore,
    ) -> Result<Vec<Rows>> {
        let n = rows.batch.num_rows();
        let mut out: Vec<Rows> = Vec::new();
        let mut made = 0;
        for row in 0..n {
            out.extend(self.run_segment_row(i, end, rows.slice(row, 1), store, &mut made)?);
            let more = row + 1 < n;
            if self.stopped.is_some() || (self.may_stop && made >= SLICE_ROWS && more) {
                if more {
                    self.stop_with(Part {
                        at: i,
                        rows: rows.slice(row + 1, n - row - 1),
                    });
                }
                break;
            }
        }
        Ok(out)
    }

    /// The operators `j..end` of such a segment on one input row, or on a piece of what an
    /// `UNNEST` made of it, adding to `made` the rows each `UNNEST` makes.
    fn run_segment_row(
        &mut self,
        j: usize,
        end: usize,
        mut rows: Rows,
        store: &mut StateStore,
        made: &mut usize,
    ) -> Result<Vec<Rows>> {
        let last = self.ops.len() - 1;
        for k in j..end {
            if rows.batch.num_rows() == 0 {
                break;
            }
            if matches!(self.ops[k], Op::Unnest(_)) {
                return self.run_unnest(k, rows, store, |this, piece, store| {
                    *made += piece.batch.num_rows();
                    this.run_segment_row(k + 1, end, piece, store, made)
                });
            }
            rows = self.run(k, rows, store, k == last)?;
        }
        Ok(if rows.batch.num_rows() == 0 {
            Vec::new()
        } else {
            vec![rows]
        })
    }

    /// Run the operators `i..end` of a row-wise segment on `rows`, which a wave holds.
    fn run_segment(&self, i: usize, end: usize, mut rows: Rows, store: &mut StateStore, last: usize) -> Result<Rows> {
        for j in i..end {
            rows = self.run(j, rows, store, j == last)?;
            if rows.batch.num_rows() == 0 {
                break;
            }
        }
        Ok(rows)
    }

    /// Run a wave through the segment `i..end`: as one batch, whose rows give the same
    /// result as one at a time, except that DataFusion evaluates an expression on every
    /// row of a batch where a row-by-row run evaluates it only on the rows that reach it
    /// (the right side of an `AND` whose left side rejects the row, a `CASE` branch, an
    /// operator after a filter), and so can fail where no row by row run does. When a
    /// wave of several rows fails, the writes it made are taken back and its rows run one
    /// at a time, which gives what a row-by-row run gives: the rows before the failing
    /// one, and then its error, or no error.
    fn run_wave(&self, i: usize, end: usize, wave: Rows, store: &mut StateStore, last: usize) -> Result<Vec<Rows>> {
        let n = wave.batch.num_rows();
        if n == 1 {
            return Ok(vec![self.run_segment(i, end, wave, store, last)?]);
        }
        store.start_journal();
        match self.run_segment(i, end, wave.clone(), store, last) {
            Ok(rows) => {
                store.keep_journal();
                Ok(vec![rows])
            }
            Err(error) => {
                // Taken back, and run one row at a time: the same result as a row-by-row
                // run, which is slower than the batch the wave would have been.
                tracing::debug!(rows = n, %error, "a wave failed as a batch; running its rows one at a time");
                store.undo_journal();
                (0..n)
                    .map(|row| self.run_segment(i, end, wave.slice(row, 1), store, last))
                    .collect()
            }
        }
    }

    /// The consecutive ranges of `rows`, which enter the row-wise segment starting at
    /// operator `i`, that run through it as one batch each, in order.
    ///
    /// For a segment whose state keys all come from its input rows ([`Waves`]), a new wave
    /// starts at each row that touches a (table, key) a row of the wave before it touches,
    /// so the rows of a wave touch different keys and running them as a batch gives what
    /// running them one by one would. Otherwise each row is a wave.
    fn waves_of(&self, i: usize, rows: &Rows) -> Vec<std::ops::Range<usize>> {
        let n = rows.batch.num_rows();
        let one_by_one = || (0..n).map(|row| row..row + 1).collect();
        let Some(plan) = self.waves.get(&i) else {
            return one_by_one();
        };
        // A key that cannot be computed for every row at once (an error on a row an
        // earlier operator would have dropped, say) is reported by the row-by-row run, on
        // the row it belongs to, exactly as it always was.
        match plan.touched(&self.ops, rows) {
            Ok(touched) => touched.split(n),
            Err(_) => one_by_one(),
        }
    }

    /// Give rows to buffering operator `i`. A source row is judged against the watermark
    /// before it, so where that rises far enough to close a window, the windows are
    /// emitted before the row is added; the rows a window emitted carry the watermark from
    /// before the advance that closed the window ([`Rows::judged`]). Between those rows
    /// the batch is added in runs, with the result of adding its rows one at a time.
    fn buffer(&mut self, i: usize, rows: Rows, store: &mut StateStore) -> Result<Vec<Changes>> {
        let times = rows
            .times
            .as_ref()
            .ok_or_else(|| anyhow!("a window needs event time"))?;
        let prepared = match &mut self.ops[i] {
            Op::Window(w) => w.prepare(&rows.batch, times)?,
            Op::GroupBy(g) => g.prepare(&rows.batch, times)?,
            _ => unreachable!(),
        };
        let rows_in = rows.batch.num_rows();
        // The watermark each row is judged against: for source rows, the highest seen up
        // to and including the row; for the rows a window emitted, the watermark from
        // before the advance that closed the window.
        let mut judged = match &rows.judged {
            Some(judged) => judged.values().to_vec(),
            None => vec![self.wm(); rows_in],
        };
        let mut out = Vec::new();
        // The windows operator `i` closed in this batch, waiting until its rows have all
        // been added: their rows are final, and evaluating and running them together
        // gives the same rows and order where [`closes_merge`] holds. Each is recorded
        // with the watermark from before its close, which judges its rows downstream.
        let mut closes: Vec<(i64, i64, Vec<window::Closed>)> = Vec::new();
        let mut late = 0;
        let mut lo = 0;
        // The row after a possible close point has been advanced for, so it starts the
        // next run whatever its watermark.
        let mut advanced = false;
        // The windows closed so far in this batch: their deletes wait for a checkpoint,
        // and the closes held for the end of the batch wait in memory.
        let mut taken = 0;
        while lo < rows_in {
            let mut hi = rows_in;
            if let Some(watermarks) = &rows.watermarks {
                // The run ends where a row's watermark may close a window. Rows add
                // windows, so the first end among the run's rows so far counts too: a
                // bound that may be lower than the real one, never higher. A row
                // already behind the watermark opens no window, only joins one.
                let mut bound = self.next_close(i);
                let mut seen = self.wm();
                hi = lo;
                while hi < rows_in {
                    let watermark = watermarks.value(hi);
                    if watermark >= bound && !(advanced && hi == lo) {
                        break;
                    }
                    seen = seen.max(watermark);
                    judged[hi] = seen;
                    let closes = prepared.end(hi).saturating_sub(1);
                    if closes > seen || matches!(self.ops[i], Op::GroupBy(_)) {
                        bound = bound.min(closes);
                    }
                    hi += 1;
                }
                if self.time_driven && self.is_cut() {
                    // The stages after this one have time-driven work: each rise of the
                    // watermark in this run is sent on, in order, for them to cut their own
                    // input by (see [`Msg`]).
                    let mut sent = self.wm();
                    for row in lo..hi {
                        let watermark = watermarks.value(row);
                        if watermark > sent {
                            self.send_rise(watermark, sent);
                            sent = watermark;
                        }
                    }
                    self.watermark = Some(seen);
                } else {
                    self.set_watermark(seen);
                }
            }
            late += self.add_run(i, &prepared, lo..hi, &judged, store)?;
            advanced = hi < rows_in;
            if advanced {
                // This row may cross a close point: advance first, exactly as a row at
                // a time. It is added with the next run.
                let watermark = rows.watermarks.as_ref().expect("a run ends at a watermark").value(hi);
                // The bound may be a removed timer's: read what this watermark reaches before
                // deciding that anything closes.
                if watermark >= self.next_close(i) {
                    self.refresh_closes(i, watermark, store)?;
                }
                // Once the batch's UNNESTs have made a piece's worth of rows, what the
                // closes after them make waits for a step, however few windows close.
                let room = if self.unnested >= SLICE_ROWS
                    && self.ops[i + 1..self.stage_end]
                        .iter()
                        .any(|op| matches!(op, Op::Unnest(_)))
                {
                    0
                } else {
                    self.chunk_keys - taken
                };
                // How many this watermark closes: none are counted where the batch cannot
                // stop, or where nothing can close.
                let due = if self.may_stop && watermark >= self.next_close(i) {
                    self.closes_due(i, watermark, room, store)?
                } else {
                    0
                };
                if due > room {
                    // More than a chunk in this batch: everything earlier happens, and the
                    // rows from this one wait for a step to close them.
                    out.extend(self.replay_closes(i, std::mem::take(&mut closes), store)?);
                    // (Unless those stopped in their UNNEST: this close is then met
                    // again when the batch resumes.)
                    if self.stopped.is_none() {
                        self.stopped = Some(Stopped {
                            watermark: Some(watermark),
                            first: Vec::new(),
                            parts: Vec::new(),
                        });
                    }
                    self.stop_with(Part {
                        at: i,
                        rows: rows.slice(hi, rows_in - hi),
                    });
                    break;
                }
                taken += due;
                if watermark >= self.next_close(i) {
                    if watermark > self.wm() && self.merge_closes[i] && watermark >= self.own_close(i) {
                        // A window of operator `i` closes, and running this batch's closes
                        // together gives the same rows in the same order (see
                        // [`closes_merge`]): take it now, and emit and run it after the
                        // batch's rows, with the batch's other closes.
                        let table = self.op_table(i);
                        let closed = match &mut self.ops[i] {
                            Op::Window(w) => w.take_closed(watermark, store, &table)?,
                            Op::GroupBy(g) => g.take_closed(watermark, store, &table)?,
                            _ => unreachable!(),
                        };
                        if !closed.is_empty() {
                            let before = self.wm();
                            self.set_watermark(watermark);
                            closes.push((before, watermark, closed));
                        }
                    } else {
                        // A close whose rows must reach the operators after it now, or no
                        // advance: run it as it runs when the watermark passes a row,
                        // after the closes recorded so far.
                        out.extend(self.replay_closes(i, std::mem::take(&mut closes), store)?);
                        if self.stopped.is_none() {
                            out.extend(self.advance_from(i, watermark, store)?);
                        }
                        if self.stopped.is_some() {
                            // A close's UNNEST stopped: the rows from this one wait.
                            self.stop_with(Part {
                                at: i,
                                rows: rows.slice(hi, rows_in - hi),
                            });
                            break;
                        }
                    }
                } else if self.time_driven && self.is_cut() {
                    let sent = self.wm();
                    if watermark > sent {
                        self.send_rise(watermark, sent);
                        self.watermark = Some(watermark);
                    }
                } else {
                    self.set_watermark(self.wm().max(watermark));
                }
            }
            lo = hi;
        }
        out.extend(self.replay_closes(i, closes, store)?);
        if late > 0 {
            self.late_rows += late as u64;
            tracing::warn!(
                rows = late,
                sink = self.sink,
                "dropped rows whose window had already closed"
            );
        }
        Ok(out)
    }

    /// How many windows `watermark` closes in the operators from `start` on, counting one
    /// past `room` at most.
    fn closes_due(&self, start: usize, watermark: i64, room: usize, store: &StateStore) -> Result<usize> {
        let limit = room.saturating_add(1);
        let mut due = 0;
        for op in &self.ops[start..self.stage_end] {
            due += match op {
                Op::Window(w) => w.closing.due_count(watermark, limit - due, store)?,
                Op::GroupBy(g) => g.closing.due_count(watermark, limit - due, store)?,
                _ => 0,
            };
            if due == limit {
                break;
            }
        }
        Ok(due)
    }

    /// Send the stages after this one a rise of the watermark to `watermark` (from `before`):
    /// the watermark and its advance. A stage that sends rises holds no closes to merge:
    /// [`Pipeline`] turns merging off there when it is built.
    fn send_rise(&mut self, watermark: i64, before: i64) {
        self.outbox.push(Msg::Mark(watermark));
        self.outbox.push(Msg::Advance { watermark, before });
    }

    /// The lowest watermark that closes a window in operator `i` itself, without the
    /// operators after it.
    fn own_close(&self, i: usize) -> i64 {
        match &self.ops[i] {
            Op::Window(w) => w.closing.next_close(),
            Op::GroupBy(g) => g.closing.next_close(),
            _ => i64::MAX,
        }
    }

    /// Add rows `run` of a batch to buffering operator `i`, each judged against the
    /// watermark in `judged`. Returns how many were late.
    fn add_run(
        &mut self,
        i: usize,
        prepared: &window::Prepared,
        run: Range<usize>,
        judged: &[i64],
        store: &mut StateStore,
    ) -> Result<usize> {
        let table = self.op_table(i);
        match &mut self.ops[i] {
            Op::Window(w) => w.add_run(prepared, run, judged, store, &table),
            Op::GroupBy(g) => g.add_run(prepared, run, store, &table).map(|()| 0),
            _ => unreachable!(),
        }
    }

    /// How many rows windows dropped as late.
    pub fn late_rows(&self) -> u64 {
        self.late_rows
    }

    /// Make exact which windows `watermark` closes in the operators from `start` on.
    fn refresh_closes(&mut self, start: usize, watermark: i64, store: &StateStore) -> Result<()> {
        for i in start..self.stage_end {
            let table = self.op_table(i);
            match &mut self.ops[i] {
                Op::Window(w) => w.closing.refresh_due(watermark, store, &table)?,
                Op::GroupBy(g) => g.closing.refresh_due(watermark, store, &table)?,
                _ => {}
            }
        }
        Ok(())
    }

    /// The lowest watermark that may close a window in the operators from `start` on.
    fn next_close(&self, start: usize) -> i64 {
        self.ops[start.min(self.stage_end)..self.stage_end]
            .iter()
            .filter_map(|op| match op {
                Op::Window(w) => Some(w.closing.next_close()),
                Op::GroupBy(g) => Some(g.closing.next_close()),
                _ => None,
            })
            .min()
            .unwrap_or(i64::MAX)
    }

    /// An operator holds half its cache or more in changes: a checkpoint is due.
    pub fn over_capacity(&self) -> bool {
        self.ops.iter().any(|op| match op {
            Op::Group(g) => g.over_capacity(),
            Op::Window(w) => w.over_capacity(),
            Op::GroupBy(g) => g.over_capacity(),
            _ => false,
        }) || self
            .join
            .as_ref()
            .is_some_and(|join| join.all_stages().any(Stage::over_capacity))
    }

    /// An operator's changes fill its cache: no more input until a checkpoint.
    pub fn full(&self) -> bool {
        self.ops.iter().any(|op| match op {
            Op::Group(g) => g.full(),
            Op::Window(w) => w.full(),
            Op::GroupBy(g) => g.full(),
            _ => false,
        }) || self
            .join
            .as_ref()
            .is_some_and(|join| join.all_stages().any(Stage::full))
    }

    /// The capacity of each operator's cache.
    pub fn group_cache(&self) -> usize {
        self.group_cache
    }

    /// The `meta` keys of the operator definitions this pipeline stores.
    pub fn definition_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self
            .definitions
            .iter()
            .map(|(i, _)| format!("window/{}/{i}/definition", self.insert))
            .collect();
        if let Some(join) = &self.join {
            keys.extend(join.sides.iter().flat_map(Stage::definition_keys));
        }
        keys
    }

    /// Say which instance of its stage this is (`index` of `parallelism`).
    pub fn set_instance(&mut self, index: usize, parallelism: usize) {
        if let Some(join) = &mut self.join {
            for side in join.all_stages_mut() {
                side.set_instance(index, parallelism);
            }
        }
        self.instance = (index, parallelism);
        let groups = keygroup::range(index, parallelism);
        for op in &mut self.ops {
            match op {
                Op::Window(w) => w.closing.set_key_groups(groups.clone()),
                Op::GroupBy(g) => g.closing.set_key_groups(groups.clone()),
                Op::Group(g) => g.set_key_groups(groups.clone()),
                _ => {}
            }
        }
    }

    /// How rows entering this stage are routed to the instance that owns their key's
    /// group: the key of the keyed operator that begins the stage.
    pub(crate) fn router_at_start(&self) -> Result<crate::group::Router> {
        match &self.ops[self.stage_start] {
            Op::Group(group) => Ok(group.router()),
            _ => bail!(
                "INSERT INTO {}: stage at operator {} does not begin with a keyed GROUP BY",
                self.sink,
                self.stage_start
            ),
        }
    }

    /// The key groups of logged result keys, when the keys can be routed by this stage's
    /// own key: the stage ends in a GROUP BY whose key is exactly the logged key.
    pub(crate) fn logged_key_groups(&self, keys: &[Vec<u8>]) -> Result<Option<Vec<usize>>> {
        let Some(i) = (self.stage_start..self.stage_end).rfind(|&j| matches!(self.ops[j], Op::Group(_))) else {
            return Ok(None);
        };
        if self.ops[i + 1..self.stage_end]
            .iter()
            .any(|op| !matches!(op, Op::Having(_) | Op::Project { .. }))
        {
            return Ok(None);
        }
        let Op::Group(group) = &self.ops[i] else { unreachable!() };
        let keys: Vec<crate::group::Key> = keys.iter().map(|k| crate::group::Key::from(k.as_slice())).collect();
        let columns = group.decode_keys(&keys)?;
        Ok(Some(group.router().groups_of_keys(&columns)?))
    }

    /// Say how this join side's JOIN KEY columns map to its routing key order (see
    /// [`crate::keygroup::key_group`]): for each GROUP BY in the side's stage, record its
    /// key index of each join key in the join's key order, so an interior GROUP BY whose
    /// key contains the join key plus other columns stores its timers under the key group
    /// of the stage's coarsened routing key.
    pub(crate) fn set_key_group_order(&mut self, join_key_order: Vec<usize>) {
        let terminal = self.terminal();
        let Op::Group(group) = &self.ops[terminal] else {
            unreachable!("a join side ends in a GROUP BY")
        };
        let terminal_names: Vec<String> = group.keys().iter().map(physical::expr_name).collect();
        let join_names: Vec<String> = join_key_order.iter().map(|&i| terminal_names[i].clone()).collect();
        for i in self.stage_start..self.stage_end {
            let Op::Group(group) = &mut self.ops[i] else {
                continue;
            };
            let names: Vec<String> = group.keys().iter().map(physical::expr_name).collect();
            let order: Vec<usize> = join_names
                .iter()
                .map(|name| {
                    names
                        .iter()
                        .position(|own| own == name)
                        .expect("a join side GROUP BY's key contains the join key")
                })
                .collect();
            group.set_routing(order);
        }
    }

    /// Nanoseconds this stage spent filling its timer buffers when restored.
    pub(crate) fn restore_scan_nanos(&self) -> u64 {
        self.restore_scan_nanos
    }

    /// Set the capacity of the cache of each GROUP BY and window: the keys kept in memory,
    /// and changed between two checkpoints.
    pub fn set_group_cache(&mut self, groups: usize) {
        self.group_cache = groups;
        if let Some(join) = &mut self.join {
            for side in join.all_stages_mut() {
                side.set_group_cache(groups);
            }
        }
        for op in &mut self.ops {
            match op {
                Op::Group(g) => g.set_capacity(groups),
                Op::Window(w) => w.set_capacity(groups),
                Op::GroupBy(g) => g.set_capacity(groups),
                _ => {}
            }
        }
    }

    /// The bytes of window state (not GROUP BY or join state) written since this was last
    /// called.
    pub fn take_window_bytes(&mut self) -> u64 {
        let sides: u64 = self
            .join
            .iter_mut()
            .flat_map(|join| join.all_stages_mut())
            .map(Stage::take_window_bytes)
            .sum();
        sides + std::mem::take(&mut self.window_bytes)
    }

    /// Write this stage's changed state into `store` (a maintained GROUP BY's groups in its
    /// table, a window's changed keys in its ranged table) and return the meta values to
    /// checkpoint with it.
    pub fn snapshot(&mut self, store: &mut StateStore) -> Result<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::new();
        if let Some(join) = &mut self.join {
            for side in join.all_stages_mut() {
                out.extend(side.snapshot(store)?);
            }
        }
        for (i, definition) in self.definitions.clone() {
            // A stage keeps the state of its own operators only.
            if !(self.stage_start..self.stage_end).contains(&i) {
                continue;
            }
            let key = format!("window/{}/{i}", self.insert);
            let table = self.group_table(i);
            let (format, next_arrival) = match &mut self.ops[i] {
                Op::Window(w) => {
                    self.window_bytes += w.checkpoint(store, &key)?;
                    (window::STATE_FORMAT, w.next_arrival())
                }
                Op::GroupBy(g) => {
                    self.window_bytes += g.checkpoint(store, &key)?;
                    (window::STATE_FORMAT, g.next_arrival())
                }
                Op::Group(g) => {
                    g.checkpoint(store, &table)?;
                    (group_format(g), g.next_arrival())
                }
                _ => unreachable!(),
            };
            // The format and definition are the operator's single stored values; the
            // arrival counter is kept as the highest across the stage's instances by the
            // checkpoint commit.
            if self.instance.0 == 0 {
                out.push((format!("{key}/format"), format.as_bytes().to_vec()));
                out.push((format!("{key}/definition"), definition.into_bytes()));
            }
            out.push((format!("{key}/arrivals"), next_arrival.to_le_bytes().to_vec()));
        }
        Ok(out)
    }

    /// The state-store table holding operator `i`'s groups.
    fn group_table(&self, i: usize) -> String {
        format!("group/{}/{i}", self.insert)
    }

    /// Restore window state written by [`Self::snapshot`]. A changed query is refused,
    /// as its stored state would be misread.
    pub fn restore(&mut self, store: &StateStore) -> Result<()> {
        if let Some(join) = &mut self.join {
            let mut sides_nanos = 0;
            for side in join.all_stages_mut() {
                side.restore(store)?;
                sides_nanos += side.restore_scan_nanos;
            }
            self.restore_scan_nanos += sides_nanos;
        }
        for (i, definition) in self.definitions.clone() {
            if !(self.stage_start..self.stage_end).contains(&i) {
                continue;
            }
            let key = format!("window/{}/{i}", self.insert);
            let Some(stored) = store.meta(&format!("{key}/definition"))? else {
                continue;
            };
            if stored != definition.as_bytes() {
                // The same query, stored before the drawn values were kept.
                if definition.contains(DRAWN) && String::from_utf8_lossy(&stored) == definition.replacen(DRAWN, "", 1) {
                    bail!(
                        "INSERT INTO {}: its GROUP BY over changes uses random() or uuid(), and its state was stored by an earlier version of Koral, which drew a new value for a row being replaced, so its totals may be wrong; it needs a new state directory",
                        self.sink
                    );
                }
                // The same query, stored before the arrival ordering, has the same
                // definition without its marker line (KOR-71's NTH_VALUE marker, which is
                // still written for a sorted NTH_VALUE whose state it already described,
                // strips too).
                let query = |text: &str| text.replacen(ARRIVAL_ORDERED, "", 1).replacen(NTH_VALUE_ORDERED, "", 1);
                if query(&String::from_utf8_lossy(&stored)) == query(&definition) {
                    bail!(
                        "INSERT INTO {}: its state was stored by an earlier version of Koral, which did not keep ARRAY_AGG, STRING_AGG and NTH_VALUE's rows in arrival order; it needs a new state directory",
                        self.sink
                    );
                }
                bail!(
                    "INSERT INTO {}: its query changed since its state was stored; it needs a new state directory",
                    self.sink
                );
            }
            let (format, what) = match &self.ops[i] {
                Op::Group(g) => (group_format(g), "GROUP BY"),
                _ => (window::STATE_FORMAT, "window"),
            };
            if store.meta(&format!("{key}/format"))?.as_deref() != Some(format.as_bytes()) {
                bail!(
                    "INSERT INTO {}: its {what} state was stored by an earlier version of Koral, in a format this version does not read; it needs a new state directory",
                    self.sink
                );
            }
            // The arrival counter kept across the instances: arrival numbers order only
            // one key's rows, and a key is on one instance, so no instance may restart
            // below a number its groups hold.
            let arrivals = store
                .meta(&format!("{key}/arrivals"))?
                .ok_or_else(|| anyhow!("window state of INSERT INTO {} is incomplete", self.sink))?;
            let next_arrival = i64::from_le_bytes(
                arrivals
                    .try_into()
                    .map_err(|_| anyhow!("window state of INSERT INTO {} is damaged", self.sink))?,
            );
            // A maintained GROUP BY loads its groups from the store as it meets them, and
            // its scheduled changes now.
            let table = self.group_table(i);
            match &mut self.ops[i] {
                Op::Window(w) => {
                    w.closing.restore(store, &key)?;
                    w.resume_arrivals(next_arrival);
                }
                Op::GroupBy(g) => {
                    g.closing.restore(store, &key)?;
                    g.resume_arrivals(next_arrival);
                }
                Op::Group(g) => {
                    g.resume_arrivals(next_arrival);
                    let started = std::time::Instant::now();
                    g.restore(store, &table)?;
                    self.restore_scan_nanos += started.elapsed().as_nanos() as u64;
                }
                _ => unreachable!(),
            }
        }
        Ok(())
    }

    /// Run one operator (not a window). `last` marks the sink projection, where NOT NULL
    /// is checked.
    fn run(&self, i: usize, rows: Rows, store: &mut StateStore, last: bool) -> Result<Rows> {
        self.run_op(&self.ops[i], rows, store, last)
    }

    /// Run `op`, one of this pipeline's operators or one after its MERGE.
    fn run_op(&self, op: &Op, rows: Rows, store: &mut StateStore, last: bool) -> Result<Rows> {
        let batch = &rows.batch;
        // Expressions see the rows with their event times appended, when they have them.
        let eval = match &rows.times {
            Some(times) => event_time::batch_with(batch, times)?,
            None => batch.clone(),
        };
        Ok(match op {
            Op::Filter(predicate) => {
                let value = predicate.evaluate(&eval)?.into_array(batch.num_rows())?;
                let Some(mask) = value.as_any().downcast_ref::<BooleanArray>() else {
                    bail!("WHERE condition is not a boolean");
                };
                // A NULL condition does not keep the row (three-valued logic).
                rows.map(filter_record_batch(batch, mask)?, |t| Ok(int64(filter(t, mask)?)))?
            }
            // Keep the expression evaluation in step with `key_step`'s Project arm, which
            // builds the same columns with a nullable output schema for the key walk.
            Op::Project { exprs, schema } => {
                let columns = exprs
                    .iter()
                    .map(|e| e.evaluate(&eval)?.into_array(batch.num_rows()))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                if last {
                    for (i, name) in &self.not_null {
                        if columns[*i].null_count() > 0 {
                            bail!(
                                "column '{name}' of {} is NOT NULL but the query produced NULL",
                                self.sink
                            );
                        }
                    }
                }
                let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                let projected = RecordBatch::try_new_with_options(schema.clone(), columns, &options)?;
                rows.map(projected, |t| Ok(t.clone()))?
            }
            Op::Lookup(lookup) => {
                #[cfg(test)]
                self.lookup_runs.set(self.lookup_runs.get() + 1);
                // An INNER JOIN leaves out the rows without a match.
                let (looked_up, kept) = lookup.run(batch, &eval, store, false)?;
                match kept {
                    Some(kept) => rows.map(looked_up, |t| Ok(int64(filter(t, &kept)?)))?,
                    None => rows.map(looked_up, |t| Ok(t.clone()))?,
                }
            }
            Op::Merge(merge) => rows.map(merge.apply(batch, rows.times.as_ref(), store)?, |t| Ok(t.clone()))?,
            Op::Unnest(_) => unreachable!("run in pieces, by run_unnest"),
            Op::Group(_) | Op::Having(_) => unreachable!("run through finish_group"),
            Op::Window(_) | Op::GroupBy(_) => unreachable!("windows buffer rows"),
        })
    }
}

impl Unnest {
    /// The first `limit` rows (at least one) made of `input`, and the input not yet used:
    /// its rows from the first with something left, that row's list holding only the
    /// elements left.
    fn run(&self, input: &Rows, limit: usize) -> Result<(Rows, Option<Rows>)> {
        let batch = &input.batch;
        let list = batch.column(self.column);
        let list = list
            .as_list_opt::<i32>()
            .ok_or_else(|| anyhow!("UNNEST needs a list column"))?;
        // For each output row: the input row, and the element index (None for a NULL row).
        let mut rows: Vec<u32> = Vec::new();
        let mut elements: Vec<Option<u32>> = Vec::new();
        // The input row and element the next piece begins at.
        let mut cut = None;
        'input: for r in 0..batch.num_rows() {
            let (start, end) = (list.value_offsets()[r] as u32, list.value_offsets()[r + 1] as u32);
            let null = list.is_null(r);
            let empty = !null && start == end;
            if null || empty {
                let keep = match self.null_handling {
                    NullHandling::Drop => false,
                    NullHandling::Preserve => null,
                    NullHandling::PreserveAndExpandEmpty => true,
                };
                if keep {
                    if rows.len() == limit {
                        cut = Some((r, start));
                        break;
                    }
                    rows.push(r as u32);
                    elements.push(None);
                }
                continue;
            }
            for e in start..end {
                if rows.len() == limit {
                    cut = Some((r, e));
                    break 'input;
                }
                rows.push(r as u32);
                elements.push(Some(e));
            }
        }
        let rest = cut.map(|(r, e)| self.rest(input, r, e)).transpose()?;
        let rows = UInt32Array::from(rows);
        let elements = UInt32Array::from(elements);
        let columns = self
            .dependencies
            .iter()
            .map(|&d| {
                if d == self.column {
                    take(list.values(), &elements, None)
                } else {
                    take(batch.column(d), &rows, None)
                }
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
        let nullable = Arc::new(Schema::new(
            self.schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new_with_options(nullable, columns, &options)?;
        Ok((input.map(batch, |t| Ok(int64(take(t, &rows, None)?)))?, rest))
    }

    /// `input` from row `r` on, whose list begins at element `e` of the values.
    fn rest(&self, input: &Rows, r: usize, e: u32) -> Result<Rows> {
        let mut rest = input.slice(r, input.batch.num_rows() - r);
        let list = rest.batch.column(self.column);
        let list = list.as_list::<i32>();
        let mut offsets = list.value_offsets().to_vec();
        if offsets[0] == e as i32 {
            return Ok(rest);
        }
        offsets[0] = e as i32;
        let DataType::List(field) = list.data_type() else {
            unreachable!("read as a list above")
        };
        let trimmed = ListArray::try_new(
            field.clone(),
            OffsetBuffer::new(offsets.into()),
            list.values().clone(),
            list.nulls().cloned(),
        )?;
        let mut columns = rest.batch.columns().to_vec();
        columns[self.column] = Arc::new(trimmed);
        let options = RecordBatchOptions::new().with_row_count(Some(rest.batch.num_rows()));
        rest.batch = RecordBatch::try_new_with_options(rest.batch.schema(), columns, &options)?;
        Ok(rest)
    }
}

impl Lookup {
    /// The encoded key of each row, which `exprs` compute from `eval` (the rows as the
    /// key expressions see them, with their event times when they have them): `None` for a
    /// NULL key, which matches nothing, as in an SQL join.
    fn keys(&self, exprs: &[Arc<dyn PhysicalExpr>], eval: &RecordBatch) -> Result<Vec<Option<Vec<u8>>>> {
        let n = eval.num_rows();
        // The keys as the primary key's types, so an INT stream column matches a BIGINT key.
        let pk = self.table.primary_key.as_ref().unwrap();
        let key_columns = exprs
            .iter()
            .zip(pk)
            .map(|(e, i)| {
                let column = e.evaluate(eval)?.into_array(n)?;
                // A key that cannot be converted fails the job, as it did one row at a time.
                Ok(datafusion::arrow::compute::cast_with_options(
                    &column,
                    self.table.schema.field(*i).data_type(),
                    &datafusion::common::format::DEFAULT_CAST_OPTIONS,
                )?)
            })
            .collect::<Result<Vec<_>>>()?;
        (0..n)
            .map(|row| {
                let key = key_columns
                    .iter()
                    .map(|c| ScalarValue::try_from_array(c, row))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                (!key.iter().any(ScalarValue::is_null))
                    .then(|| state::encode(&key))
                    .transpose()
            })
            .collect()
    }

    /// Join each row with the stored row of its key. `eval` is the rows as the key
    /// expressions see them (with their event times, when they have them). Returns the
    /// joined rows and, for an INNER JOIN, which input rows they are (`None`: all).
    fn run(
        &self,
        batch: &RecordBatch,
        eval: &RecordBatch,
        store: &StateStore,
        nullable: bool,
    ) -> Result<(RecordBatch, Option<BooleanArray>)> {
        let n = batch.num_rows();
        let types: Vec<DataType> = self
            .table
            .schema
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let keys = self.keys(&self.key, eval)?;
        let (lookups, keys): (Vec<usize>, Vec<Vec<u8>>) = keys
            .into_iter()
            .enumerate()
            .filter_map(|(row, key)| key.map(|key| (row, key)))
            .unzip();
        let mut stored: Vec<Option<Vec<ScalarValue>>> = vec![None; n];
        for (row, bytes) in lookups.into_iter().zip(store.get_many(&self.table.name, &keys)?) {
            stored[row] = bytes.map(|bytes| state::decode(&bytes, &types)).transpose()?;
        }
        // The columns the join emits, one value per row (NULL where nothing matched).
        let emitted = |stored: &[Option<Vec<ScalarValue>>]| -> Result<Vec<ArrayRef>> {
            self.columns
                .iter()
                .map(|&i| {
                    let null = ScalarValue::try_from(&types[i])?;
                    Ok(ScalarValue::iter_to_array(
                        stored
                            .iter()
                            .map(|row| row.as_ref().map_or(null.clone(), |row| row[i].clone())),
                    )?)
                })
                .collect()
        };
        let mut columns = emitted(&stored)?;
        if !self.filters.is_empty() {
            // A stored row that fails a condition counts as no match.
            // Rows with no stored row hold NULLs, which the columns' NOT NULL does not allow.
            let nullable = Arc::new(Schema::new(
                self.filter_schema
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone().with_nullable(true))
                    .collect::<Vec<_>>(),
            ));
            let options = RecordBatchOptions::new().with_row_count(Some(n));
            let projected = RecordBatch::try_new_with_options(nullable, columns, &options)?;
            let mut keep = vec![true; n];
            for filter in &self.filters {
                let value = filter.evaluate(&projected)?.into_array(n)?;
                let value = value
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| anyhow!("a condition on a state table is not a boolean"))?;
                for (row, keep) in keep.iter_mut().enumerate() {
                    *keep &= value.is_valid(row) && value.value(row);
                }
            }
            for (row, keep) in keep.into_iter().enumerate() {
                if !keep {
                    stored[row] = None;
                }
            }
            columns = emitted(&stored)?;
        }
        let kept = self
            .inner
            .then(|| BooleanArray::from(stored.iter().map(Option::is_some).collect::<Vec<_>>()));
        let mut joined: Vec<ArrayRef> = batch.columns().to_vec();
        joined.extend(columns);
        // An INNER JOIN's columns are NOT NULL, so the rows without a match go before
        // the batch is made.
        let rows = match &kept {
            Some(kept) => {
                joined = joined
                    .iter()
                    .map(|c| filter(c, kept))
                    .collect::<std::result::Result<_, _>>()?;
                kept.true_count()
            }
            None => n,
        };
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        // The key walk may hand a padded batch whose left columns hold typed nulls where
        // the plan says a column (an aggregate) is not null; its lookup's output fields
        // are made nullable for that walk. The rows themselves are unchanged.
        let schema = if nullable {
            Arc::new(Schema::new(
                self.schema
                    .fields()
                    .iter()
                    .map(|field| field.as_ref().clone().with_nullable(true))
                    .collect::<Vec<_>>(),
            ))
        } else {
            self.schema.clone()
        };
        Ok((RecordBatch::try_new_with_options(schema, joined, &options)?, kept))
    }
}

impl Builder<'_> {
    /// Add the operators for `plan` to `ops` and return the source table it reads.
    fn build(&mut self, plan: &LogicalPlan, ops: &mut Vec<Op>) -> Result<String> {
        match plan {
            LogicalPlan::TableScan(scan) => {
                let name = scan.table_name.table().to_string();
                let full = DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?;
                let source = if let Some(merge) = self.job.merges.get(&name) {
                    // A MERGE view: its source relation, then the MERGE itself.
                    self.used.insert(name.clone());
                    let source = self.build(&merge.source_plan, ops)?;
                    if let Some(keys) = self.updated {
                        self.merge_changes(merge, keys, ops.len())?;
                    } else {
                        self.only_projections_follow("a MERGE")?;
                        if merge.uses_event_time {
                            self.check_event_time()?;
                        }
                    }
                    self.used.insert(merge.target.name.clone());
                    ops.push(Op::Merge(merge.clone()));
                    source
                } else if self.job.tables.get(&name).is_some_and(|t| t.primary_key.is_some()) {
                    bail!("state table {name} can only be read by a key lookup join or written by MERGE");
                } else {
                    self.event_time = self.job.tables[&name].event_time.is_some();
                    name
                };
                for filter in &scan.filters {
                    ops.push(Op::Filter(self.compile(filter, &full)?));
                }
                if let Some(projection) = &scan.projection {
                    let schema = Arc::new(Schema::new(
                        projection
                            .iter()
                            .map(|i| full.field(*i).as_ref().clone())
                            .collect::<Vec<_>>(),
                    ));
                    let exprs = projection
                        .iter()
                        .map(|i| Arc::new(Column::new(full.field(*i).name(), *i)) as Arc<dyn PhysicalExpr>)
                        .collect();
                    ops.push(Op::Project { exprs, schema });
                }
                Ok(source)
            }
            LogicalPlan::Filter(filter) => {
                let source = self.build(&filter.input, ops)?;
                if self.joined() {
                    bail!(
                        "a condition (WHERE or HAVING) on the result of a join of changing results is not supported yet; put it in the side it is about"
                    );
                }
                let predicate = self.compile(&filter.predicate, filter.input.schema())?;
                if self.updated.is_some() {
                    // HAVING on a continuously updated GROUP BY: keys enter and leave.
                    self.watch(&filter.predicate, filter.input.schema(), ops)?;
                    ops.push(Op::Having(predicate));
                } else {
                    ops.push(Op::Filter(predicate));
                }
                Ok(source)
            }
            LogicalPlan::Projection(projection) => {
                let source = self.build(&projection.input, ops)?;
                let exprs = projection
                    .expr
                    .iter()
                    .map(|e| self.compile(e, projection.input.schema()))
                    .collect::<Result<Vec<_>>>()?;
                if self.post_group.is_some() {
                    let mut defs = Vec::with_capacity(projection.expr.len());
                    for e in &projection.expr {
                        self.watch(e, projection.input.schema(), ops)?;
                        defs.push(self.inline(e, projection.input.schema())?);
                    }
                    if let Some((_, _, current)) = &mut self.post_group {
                        *current = defs;
                    }
                }
                // After a join, a row that is not in the result has NULLs where its sides
                // have no row.
                let schema = match self.joined() {
                    true => Arc::new(Schema::new(
                        projection
                            .schema
                            .fields()
                            .iter()
                            .map(|f| f.as_ref().clone().with_nullable(true))
                            .collect::<Vec<_>>(),
                    )),
                    false => Arc::new(projection.schema.as_arrow().clone()),
                };
                ops.push(Op::Project { exprs, schema });
                Ok(source)
            }
            LogicalPlan::SubqueryAlias(alias) => self.build(&alias.input, ops),
            LogicalPlan::Join(join) if self.joins_results(join) => self.keyed_join(join),
            LogicalPlan::Join(join) => self.lookup(join, ops),
            LogicalPlan::Aggregate(aggregate) => self.aggregate(aggregate, ops),
            LogicalPlan::Unnest(unnest) => {
                let source = self.build(&unnest.input, ops)?;
                self.only_projections_follow("UNNEST")?;
                let [(column, list)] = unnest.list_type_columns.as_slice() else {
                    bail!("UNNEST of exactly one list column is supported");
                };
                if !unnest.struct_type_columns.is_empty()
                    || list.depth != 1
                    || unnest.options.recursions.iter().any(|r| r.depth != 1)
                {
                    bail!("UNNEST of exactly one list column, one level deep, is supported");
                }
                ops.push(Op::Unnest(Unnest {
                    column: *column,
                    dependencies: unnest.dependency_indices.clone(),
                    null_handling: unnest.options.null_handling,
                    schema: Arc::new(unnest.schema.as_arrow().clone()),
                }));
                Ok(source)
            }
            other => bail!("not supported yet: {}", other.display()),
        }
    }

    /// `GROUP BY` with a window (`SESSION`/`TUMBLE`) or a window column.
    fn aggregate(&mut self, aggregate: &datafusion::logical_expr::Aggregate, ops: &mut Vec<Op>) -> Result<String> {
        let source = self.build(&aggregate.input, ops)?;
        if self.merged.is_some() {
            bail!("a GROUP BY after a MERGE of a continuously updated result is not supported yet");
        }
        if self.join.is_some() {
            bail!("a GROUP BY over a join of changing results is not supported yet");
        }
        if self.updated.is_some() {
            self.group_over_changes(aggregate, ops)?;
            return Ok(source);
        }
        let timed = self.event_time;
        let input = aggregate.input.schema();
        let mut kind = None;
        let mut window_at = 0;
        let mut window_key = None;
        let mut keys = Vec::new();
        for (i, group) in aggregate.group_expr.iter().enumerate() {
            if let Expr::GroupingSet(_) = group {
                bail!("GROUPING SETS, ROLLUP and CUBE are not supported");
            }
            if let Some(k) = window::window_kind(group)? {
                if kind.replace(k).is_some() {
                    bail!("a GROUP BY may have only one window");
                }
                window_at = i;
                continue;
            }
            if group.get_type(input.as_ref())? == window::window_type() {
                window_key = Some(keys.len());
            }
            keys.push(self.compile(group, input)?);
        }
        // The key of a row a window emits is the group expressions' values in order: a
        // window's closed row has the window's value among them (`window_at`), and a GROUP
        // BY's keys are the expressions themselves.
        let key_types: Vec<DataType> = aggregate
            .group_expr
            .iter()
            .map(|group| group.get_type(input.as_ref()))
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        // A continuously updated GROUP BY keeps FILTER conditions on the event's time
        // current: they become ranges of trigger times (crate::clock), and the rest of
        // the FILTER stays with the aggregate.
        let maintained = kind.is_none() && window_key.is_none();
        let mut aggr_exprs = aggregate.aggr_expr.clone();
        let mut ranges: Vec<Option<Rolling>> = Vec::with_capacity(aggr_exprs.len());
        for expr in &mut aggr_exprs {
            let inner = match expr {
                Expr::Alias(alias) => alias.expr.as_mut(),
                other => other,
            };
            let clocked = match inner {
                Expr::AggregateFunction(f) if maintained => {
                    f.params.filter.as_ref().is_some_and(|w| event_time::uses(w))
                }
                _ => false,
            };
            if !clocked {
                ranges.push(None);
                continue;
            }
            self.check_event_time()?;
            let Expr::AggregateFunction(f) = inner else {
                unreachable!()
            };
            let (plain, terms) = crate::clock::split_filter(f.params.filter.as_ref().expect("checked"))?;
            f.params.filter = plain.map(Box::new);
            // What its state counts: the aggregate without its clock comparisons.
            let state = Expr::AggregateFunction(f.clone()).to_string();
            let terms = terms
                .into_iter()
                .map(|term| {
                    crate::json::check(&term.value)?;
                    Ok(RangeTerm {
                        value: self.compile(&term.value, input)?,
                        term,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            ranges.push(Some(Rolling { terms, state }));
        }
        for expr in &aggr_exprs {
            if event_time::uses(expr) {
                self.check_event_time()?;
            }
            crate::json::check(expr)?;
        }
        let aggregates = window::Aggregates::compile(self.state, &aggr_exprs, input, self.event_time)?;
        if kind.is_some() || window_key.is_some() {
            for t in &key_types {
                if !state::encodable(t) {
                    bail!("a window key of type {t} cannot be stored yet");
                }
            }
            for a in 0..aggregates.len() {
                if let Some(t) = aggregates.state_types_of(a)?.iter().find(|t| !state::encodable(t)) {
                    bail!("an aggregate whose state is {t} cannot be stored yet");
                }
            }
        }
        let arrival_ordered = aggregates.arrival_ordered();
        let nth_ordered = aggregates.nth_ordered();
        let schema = Arc::new(aggregate.schema.as_arrow().clone());
        let op = match (kind, window_key) {
            (Some(kind), _) => Op::Window(WindowAggregate::new(
                kind, keys, window_at, aggregates, schema, key_types,
            )),
            (None, Some(window_key)) => {
                Op::GroupBy(WindowGroupBy::new(keys, window_key, aggregates, schema, key_types))
            }
            (None, None) => {
                // A continuously updated GROUP BY: its output is the current row per key.
                if keys.is_empty() {
                    bail!("a continuously updated GROUP BY needs at least one key, which keys its output");
                }
                let group = GroupAggregate::new(keys, key_types, aggregates, ranges, schema, CACHE_GROUPS)?;
                self.updated = Some(aggregate.group_expr.len());
                // Its rows carry the time each key was evaluated as of, which
                // EVENT_TIMESTAMP() and EVENT_DATE() read after it.
                self.post_group = Some((
                    ops.len(),
                    aggregate.schema.clone(),
                    aggregate.schema.columns().into_iter().map(Expr::Column).collect(),
                ));
                Op::Group(Box::new(group))
            }
        };
        let mut description = format!("{}", LogicalPlan::Aggregate(aggregate.clone()).display_indent_schema());
        // Event time changes how grouped FIRST_VALUE/LAST_VALUE store their state.
        if matches!(op, Op::Group(_)) {
            description.push_str(&format!("\nevent time: {timed}"));
        }
        // These aggregates' state holds their rows' arrival numbers; state stored before
        // they had them has fewer fields, and DataFusion would compare only the fields the
        // two have in common. Refuse it as a changed query rather than misread it.
        if nth_ordered {
            description.push_str(NTH_VALUE_ORDERED);
        }
        if arrival_ordered {
            description.push_str(ARRIVAL_ORDERED);
        }
        let window = !matches!(op, Op::Group(_));
        self.definitions.push((ops.len(), description));
        ops.push(op);
        self.windowed |= window;
        Ok(source)
    }

    /// A `GROUP BY` over a continuously updated GROUP BY's result, which changes as its
    /// keys do ([`GroupAggregate::over_changes`]). Its rows are not events, so it cannot
    /// read the event time, and an aggregate that orders by arrival or event time has
    /// nothing to order by.
    fn group_over_changes(&mut self, aggregate: &datafusion::logical_expr::Aggregate, ops: &mut Vec<Op>) -> Result<()> {
        let input = aggregate.input.schema();
        for expr in aggregate.group_expr.iter().chain(&aggregate.aggr_expr) {
            if event_time::uses(expr) {
                bail!(
                    "EVENT_TIMESTAMP() and EVENT_DATE() cannot be used in a GROUP BY over another GROUP BY's changing result: its rows are updates of earlier rows, not events"
                );
            }
            let inner = match expr {
                Expr::Alias(alias) => alias.expr.as_ref(),
                other => other,
            };
            if let Expr::AggregateFunction(f) = inner
                && matches!(f.func.name(), "first_value" | "last_value")
                && f.params.order_by.is_empty()
            {
                bail!(
                    "{}(...) needs ORDER BY in a GROUP BY over another GROUP BY's changing result: its rows have no event time or arrival order to order it by",
                    f.func.name().to_uppercase()
                );
            }
        }
        let mut keys = Vec::new();
        let mut key_types = Vec::new();
        // The rows have no event time, so nothing is compiled against one.
        let event_time = std::mem::replace(&mut self.event_time, false);
        // A row that changes is counted out of the group and totals it was counted into,
        // so what calls random() or uuid() is worked out once, by the GROUP BY below, and
        // read here as a column of its rows.
        let mut drawn = Drawn::new(input);
        let group_exprs = aggregate
            .group_expr
            .iter()
            .map(|expr| drawn.key(expr))
            .collect::<Result<Vec<_>>>()?;
        let aggr_exprs = aggregate
            .aggr_expr
            .iter()
            .map(|expr| drawn.aggregate(expr))
            .collect::<Result<Vec<_>>>()?;
        let drawn_exprs = drawn
            .exprs
            .iter()
            .map(|expr| self.compile(expr, input))
            .collect::<Result<Vec<_>>>()?;
        let input = &Arc::new(drawn.schema);
        for group in &group_exprs {
            if let Expr::GroupingSet(_) = group {
                bail!("GROUPING SETS, ROLLUP and CUBE are not supported");
            }
            let key_type = group.get_type(input.as_ref())?;
            if window::window_kind(group)?.is_some() || key_type == window::window_type() {
                bail!("a window after a continuously updated GROUP BY is not supported yet");
            }
            keys.push(self.compile(group, input)?);
            key_types.push(key_type);
        }
        if keys.is_empty() {
            bail!("a continuously updated GROUP BY needs at least one key, which keys its output");
        }
        for expr in &aggr_exprs {
            crate::json::check(expr)?;
        }
        let aggregates = window::Aggregates::compile(self.state, &aggr_exprs, input, false)?;
        self.event_time = event_time;
        let schema = Arc::new(aggregate.schema.as_arrow().clone());
        let mut group = GroupAggregate::over_changes(keys, key_types, aggregates, schema, CACHE_GROUPS)?;
        let keeps_drawn = !drawn_exprs.is_empty();
        group.set_drawn(drawn_exprs);
        // The GROUP BY below hands its changes over.
        let (below, _, _) = self.post_group.as_ref().expect("after a GROUP BY");
        let Op::Group(upstream) = &mut ops[*below] else {
            unreachable!()
        };
        upstream.feed_changes();
        let mut description = format!(
            "{}\nover changes",
            LogicalPlan::Aggregate(aggregate.clone()).display_indent_schema()
        );
        if keeps_drawn {
            description.push_str(DRAWN);
        }
        self.definitions.push((ops.len(), description));
        self.updated = Some(aggregate.group_expr.len());
        self.post_group = Some((
            ops.len(),
            aggregate.schema.clone(),
            aggregate.schema.columns().into_iter().map(Expr::Column).collect(),
        ));
        ops.push(Op::Group(Box::new(group)));
        Ok(())
    }

    /// Whether `join` joins continuously updated results, rather than looking a state
    /// table up: its right side is not a state table, and a GROUP BY is under it or its
    /// left side. (Any other join is refused by [`Self::lookup`] as before.)
    fn joins_results(&self, join: &datafusion::logical_expr::Join) -> bool {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::logical_expr::SubqueryAlias;
        // As [`Self::lookup`] finds the table: through aliases and conditions pushed onto it.
        let mut right = join.right.as_ref();
        while let LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. })
        | LogicalPlan::Filter(datafusion::logical_expr::Filter { input, .. }) = right
        {
            right = input;
        }
        if let LogicalPlan::TableScan(scan) = right
            && self
                .job
                .tables
                .get(scan.table_name.table())
                .is_some_and(|t| t.primary_key.is_some())
        {
            return false;
        }
        let mut grouped = false;
        for input in [&join.left, &join.right] {
            let _ = input.apply(|plan| {
                grouped |= matches!(plan, LogicalPlan::Aggregate(_));
                Ok(TreeNodeRecursion::Continue)
            });
        }
        grouped
    }

    /// The chain of joins of changing results that ends in `join`.
    fn chain_of<'a>(&self, join: &'a datafusion::logical_expr::Join) -> Chain<'a> {
        let (mut nodes, first, mut left_maps, left, width) = match self.chain_plan(&join.left) {
            Some(c) => (c.nodes, c.first, c.left_maps, c.map, c.width),
            None => {
                let width = join.left.schema().fields().len();
                (Vec::new(), join.left.as_ref(), Vec::new(), (0..width).collect(), width)
            }
        };
        let mut map = left.clone();
        let right = join.right.schema().fields().len();
        map.extend(width..width + right);
        nodes.push(join);
        left_maps.push(left);
        Chain {
            nodes,
            first,
            left_maps,
            map,
            width: width + right,
        }
    }

    /// `plan` as a chain of joins of changing results, if it is one, as the left of
    /// another join sees it: possibly aliased, and possibly with some of the columns
    /// left out (as DataFusion's projection pruning does).
    fn chain_plan<'a>(&self, plan: &'a LogicalPlan) -> Option<Chain<'a>> {
        match plan {
            LogicalPlan::SubqueryAlias(alias) => self.chain_plan(&alias.input),
            LogicalPlan::Join(join) if self.joins_results(join) => Some(self.chain_of(join)),
            LogicalPlan::Projection(projection) => {
                let mut chain = self.chain_plan(&projection.input)?;
                let map = projection
                    .expr
                    .iter()
                    .map(|e| match e.clone().unalias() {
                        Expr::Column(c) => projection.input.schema().index_of_column(&c).ok().map(|i| chain.map[i]),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?;
                chain.map = map;
                Some(chain)
            }
            _ => None,
        }
    }

    /// The sides of the join of changing results `join`, for [`crate::absence`].
    fn join_sides<'a>(&self, join: &'a datafusion::logical_expr::Join) -> JoinSides<'a> {
        let chain = self.chain_of(join);
        let plans = side_plans(chain.first, &chain.nodes);
        let ends: Vec<usize> = plans
            .iter()
            .scan(0, |end, plan| {
                *end += plan.schema().fields().len();
                Some(*end)
            })
            .collect();
        let sides = Sides {
            schema: join.schema.clone(),
            side_of: chain
                .map
                .iter()
                .map(|&column| ends.partition_point(|&end| end <= column))
                .collect(),
            nullable: {
                let own: Vec<bool> = plans
                    .iter()
                    .flat_map(|plan| plan.schema().fields().iter().map(|f| f.is_nullable()))
                    .collect();
                chain.map.iter().map(|&column| own[column]).collect()
            },
            optional: std::iter::once(false)
                .chain(chain.nodes.iter().map(|n| n.join_type == JoinType::Left))
                .collect(),
        };
        JoinSides {
            sides,
            join,
            plans,
            ends,
            map: chain.map,
        }
    }

    /// What to say about `column` of the join, read from a missing side, when it is the
    /// join key: the first side's column of the same key.
    fn key_hint(&self, of: &JoinSides<'_>, column: &datafusion::common::Column) -> Result<String> {
        let at = of.join.schema.index_of_column(column)?;
        let side = of.sides.side_of[at];
        let own = of.map[at] - of.ends[side - 1];
        // The side may list the key's columns in another order than the first side.
        let order = self.join.as_ref().expect("built above").side_key_order(side);
        let key = key_lineage(of.plans[side])[own]
            .and_then(|own| order.iter().position(|&of_side| of_side == own))
            .and_then(|key| key_lineage(of.plans[0]).iter().position(|&from| from == Some(key)))
            .map(|i| of.plans[0].schema().columns()[i].flat_name());
        Ok(key.map_or(String::new(), |key| {
            format!(" {} is the join key: select {key} instead.", column.flat_name())
        }))
    }

    /// Refuse a sink column declared NOT NULL that would be NULL while a LEFT joined side
    /// of the join of changing results has no row for a key ([`crate::absence`]).
    fn check_missing_sides(&self, plan: &LogicalPlan, sink: &TableDef) -> Result<()> {
        let (columns, join) = self.over_join(plan)?;
        let of = self.join_sides(join);
        for (column, target) in columns.iter().zip(sink.schema.fields()) {
            if target.is_nullable() {
                continue;
            }
            let Some(Refusal { missing, function }) = of.sides.null_without(column)? else {
                continue;
            };
            let read = of
                .read_from(column, &missing)?
                .expect("the expression reads a missing side");
            bail!(
                "INSERT INTO {}: column {} is NOT NULL, but it would be NULL while {} no row for a key, which can happen to a LEFT JOINed side of changing results at any time (it may arrive after the others).{} Use INNER JOIN (a key is then left out until every side has it), give a default, for example COALESCE({}, <value>){}, or drop NOT NULL from {}",
                sink.name,
                target.name(),
                of.have(&missing),
                self.key_hint(&of, &read)?,
                read.flat_name(),
                around(function),
                target.name(),
            );
        }
        Ok(())
    }

    /// [`Self::check_missing_sides`] for a MERGE of a join: refuse a WHEN clause that
    /// would write NULL to a NOT NULL column of the target while a side has no row.
    ///
    /// What a clause writes is judged as a `CASE` over the conditions of the clauses that
    /// are tried before it and its own, so a condition that rules the NULL out counts. Every
    /// outcome that writes no value of this clause's stands as the target's own column,
    /// which is NOT NULL: it is never NULL here.
    fn check_merge_missing_sides(&self, merge: &MergeDef) -> Result<()> {
        use datafusion::logical_expr::simplify::SimplifyContext;
        use datafusion::logical_expr::{Case, lit};
        use datafusion::optimizer::simplify_expressions::ExprSimplifier;

        let target = &merge.target;
        if target.schema.fields().iter().all(|f| f.is_nullable()) {
            return Ok(());
        }
        let (columns, join) = self.over_join(&merge.source_plan)?;
        let mut of = self.join_sides(join);
        // The target's columns are added as columns of the first side, which is never
        // missing, under a qualifier of their own, apart from the sides' names.
        let qualifier = TableReference::bare("koral$target");
        let joined = of.sides.schema.clone();
        let of_target = target
            .schema
            .fields()
            .iter()
            .map(|f| (Some(qualifier.clone()), f.clone()));
        let fields: Vec<_> = joined
            .iter()
            .map(|(q, f)| (q.cloned(), f.clone()))
            .chain(of_target)
            .collect();
        let schema: DFSchemaRef = Arc::new(DFSchema::new_with_metadata(fields, joined.metadata().clone())?);
        of.sides.schema = schema.clone();
        of.sides.side_of.extend(target.schema.fields().iter().map(|_| 0));
        of.sides
            .nullable
            .extend(target.schema.fields().iter().map(|f| f.is_nullable()));

        // To simplify over: every target column may be NULL, as where no row matches.
        let loose: Vec<_> = schema
            .iter()
            .enumerate()
            .map(|(i, (q, f))| {
                let nullable = i >= joined.fields().len() || f.is_nullable();
                (q.cloned(), Arc::new(f.as_ref().clone().with_nullable(nullable)))
            })
            .collect();
        let loose: DFSchemaRef = Arc::new(DFSchema::new_with_metadata(loose, joined.metadata().clone())?);
        let simplifier = ExprSimplifier::new(SimplifyContext::builder().with_schema(loose).build());
        // What a clause's columns stand for over the combined rows: the source's are the
        // view's, then the target's as stored where a row matches and NULL where none does.
        let target_start = merge.combined.fields().len() - target.schema.fields().len();
        let mut matched_defs = columns.clone();
        // A source's event time has a column too, which no such MERGE can read.
        matched_defs.resize(target_start, lit(ScalarValue::Null));
        let mut unmatched_defs = matched_defs.clone();
        for (i, field) in target.schema.fields().iter().enumerate() {
            matched_defs.push(Expr::Column(schema.columns()[joined.fields().len() + i].clone()));
            unmatched_defs.push(lit(ScalarValue::try_from(field.data_type())?));
        }
        // A clause's expression over the combined rows, converted to `to` and simplified
        // as a query's are.
        let over_sides = |expr: &Expr, matched: bool, to: Option<&DataType>| -> Result<Expr> {
            let defs = if matched { &matched_defs } else { &unmatched_defs };
            let mut expr = simplifier.coerce(substitute(expr, &merge.combined, defs)?, &schema)?;
            if let Some(to) = to {
                expr = expr.cast_to(to, schema.as_ref())?;
            }
            // One the simplifier fails on is judged as it is written.
            Ok(simplifier.simplify(expr.clone()).unwrap_or(expr))
        };

        let clauses: Vec<_> = merge.logical_clauses().collect();
        for (i, field) in target.schema.fields().iter().enumerate() {
            if field.is_nullable() {
                continue;
            }
            let kept = Expr::Column(schema.columns()[joined.fields().len() + i].clone());
            for (at, clause) in clauses.iter().enumerate() {
                // A column assigned twice is written by its last assignment.
                let Some((_, written)) = clause.writes.iter().rfind(|(column, _)| *column == i) else {
                    continue;
                };
                let value = over_sides(written, clause.matched, Some(field.data_type()))?;
                let mut when_then = Vec::new();
                for (before, of_kind) in clauses[..=at].iter().enumerate() {
                    if of_kind.matched != clause.matched {
                        continue;
                    }
                    let condition = match &of_kind.condition {
                        Some(condition) => over_sides(condition, clause.matched, None)?,
                        None => lit(true),
                    };
                    let then = if before == at { value.clone() } else { kept.clone() };
                    when_then.push((Box::new(condition), Box::new(then)));
                }
                let case = Expr::Case(Case::new(None, when_then, Some(Box::new(kept.clone()))));
                let Some(Refusal { missing, .. }) = of.sides.null_without(&case)? else {
                    continue;
                };
                // The ways out depend on the value: one that reads a column of a missing
                // side can be given a default there or guarded against it. One that does
                // not is NULL only through what leads to it, and takes a constant default.
                let mut read = None;
                for column in written.column_refs() {
                    let source = merge.combined.index_of_column(column)?;
                    // Neither a target column nor the source's event time, which no side holds.
                    if let Some(of_source) = columns.get(source)
                        && let Some(joined) = of.read_from(of_source, &missing)?
                        // The first in the source's order, whatever order a set gives.
                        && read.as_ref().is_none_or(|&(first, _, _)| source < first)
                    {
                        read = Some((source, column.flat_name(), joined));
                    }
                }
                let (key_hint, default, guard) = match read {
                    Some((_, read, joined_column)) => {
                        // A function is to be given a default only where the value holds
                        // it: one in a condition writes nothing.
                        let function = of.sides.null_without(&value)?.and_then(|r| r.function);
                        let stored = if clause.update {
                            format!(
                                ", or keep the stored value with COALESCE(<the new value>, {}.{})",
                                merge.target_alias,
                                field.name()
                            )
                        } else {
                            String::new()
                        };
                        (
                            self.key_hint(&of, &joined_column)?,
                            format!(
                                "give a default, for example COALESCE({read}, <value>){}{stored}",
                                around(function)
                            ),
                            format!(", add AND {read} IS NOT NULL to that clause's condition"),
                        )
                    }
                    None => (
                        String::new(),
                        "give the value a constant default, for example COALESCE(<the new value>, <constant>)"
                            .to_string(),
                        String::new(),
                    ),
                };
                let kind = if clause.update {
                    "WHEN MATCHED ... THEN UPDATE"
                } else {
                    "WHEN NOT MATCHED ... THEN INSERT"
                };
                bail!(
                    "MERGE view {}: column {} of {} is NOT NULL, but WHEN clause {} ({kind}) would write NULL to it while {} no row for a key, which can happen to a LEFT JOINed side of changing results at any time (it may arrive after the others).{key_hint} Use INNER JOIN (a key is then left out until every side has it), {default}{guard}, or drop NOT NULL from {} of {}. A job that has already run needs a new --state-dir after any of these",
                    merge.name,
                    field.name(),
                    target.name,
                    at + 1,
                    of.have(&missing),
                    field.name(),
                    target.name,
                );
            }
        }
        Ok(())
    }

    /// `plan`'s output columns, each as an expression over the combined rows of the join
    /// of changing results under it, and that join.
    fn over_join<'a>(&self, plan: &'a LogicalPlan) -> Result<(Vec<Expr>, &'a datafusion::logical_expr::Join)> {
        match plan {
            LogicalPlan::Join(join) if self.joins_results(join) => {
                Ok((join.schema.columns().into_iter().map(Expr::Column).collect(), join))
            }
            LogicalPlan::SubqueryAlias(alias) => self.over_join(&alias.input),
            LogicalPlan::Projection(projection) => {
                let (below, join) = self.over_join(&projection.input)?;
                let columns = projection
                    .expr
                    .iter()
                    .map(|e| substitute(&e.clone().unalias(), projection.input.schema(), &below))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                Ok((columns, join))
            }
            other => bail!(
                "not supported yet after a join of changing results: {}",
                other.display()
            ),
        }
    }

    /// A join of continuously updated results on their shared key: `a LEFT JOIN b ON
    /// b.k = a.k [LEFT JOIN c ON c.k = a.k ...]`, each side a continuously updated GROUP BY
    /// on the same source and the condition equating each side's whole GROUP BY key. Each
    /// side becomes a pipeline of its own; what follows the join runs on the combined rows
    /// ([`crate::join`]).
    fn keyed_join(&mut self, join: &datafusion::logical_expr::Join) -> Result<String> {
        use datafusion::common::NullEquality;
        if self.in_side {
            bail!("a join of changing results inside a side of another join is not supported yet");
        }
        // `a JOIN b JOIN c` is `(a JOIN b) JOIN c`: the joins down the left, innermost first.
        let Chain {
            nodes,
            first,
            left_maps,
            map: output,
            ..
        } = self.chain_of(join);
        let plans = side_plans(first, &nodes);
        for node in &nodes {
            if !matches!(node.join_type, JoinType::Left | JoinType::Inner) {
                bail!(
                    "a join of changing results must be a LEFT or INNER JOIN, not {}",
                    node.join_type
                );
            }
            if node.filter.is_some() {
                bail!(
                    "a join of changing results joins on the equality of each side's whole GROUP BY key; other conditions in ON are not supported"
                );
            }
            if node.null_equality != NullEquality::NullEqualsNothing {
                bail!("a join of changing results joins on `=`, not IS NOT DISTINCT FROM");
            }
        }
        let mut sides = Vec::new();
        let mut source: Option<String> = None;
        for (s, plan) in plans.iter().enumerate() {
            let (name, side) = self.side(s, plan)?;
            match &source {
                Some(first) if *first != name => bail!(
                    "a join of changing results needs every side to read the same source table: the first side reads {first}, side {} reads {name}",
                    s + 1
                ),
                _ => source = Some(name),
            }
            sides.push(side);
        }
        let source = source.expect("a join has sides");
        let lineage: Vec<Vec<Option<usize>>> = plans.iter().map(|p| key_lineage(p)).collect();
        let keys = sides[0].group().key_types().len();
        let first_width = plans[0].schema().fields().len();
        let mut positions = vec![(0..keys).collect::<Vec<_>>()];
        let mut left_columns: Vec<Option<usize>> = vec![None; keys];
        for (n, node) in nodes.iter().enumerate() {
            let s = n + 1;
            let types = sides[s].group().key_types();
            if types.len() != keys {
                bail!(
                    "side {} of a join of changing results has {} GROUP BY keys but the first has {keys}: a join equates every side's whole GROUP BY key",
                    s + 1,
                    types.len()
                );
            }
            let mut position: Vec<Option<usize>> = vec![None; keys];
            for (left, right) in &node.on {
                let (Expr::Column(left), Expr::Column(right)) = (left, right) else {
                    bail!(
                        "a join of changing results must compare GROUP BY key columns directly, and of identical types (no expressions or casts)"
                    );
                };
                // The left column, among the sides' columns in order.
                let (l, r) = (
                    left_maps[n][node.left.schema().index_of_column(left)?],
                    node.right.schema().index_of_column(right)?,
                );
                if l >= first_width {
                    bail!(
                        "a join of changing results must compare each side's key with the first side's ({left} is from another side)"
                    );
                }
                let (Some(from), Some(to)) = (lineage[0][l], lineage[s][r]) else {
                    bail!(
                        "a join of changing results must equate GROUP BY key columns of its sides: {left} = {right} does not"
                    );
                };
                if position[from].replace(to).is_some() {
                    bail!("a join of changing results must equate each GROUP BY key once: {left} is compared twice");
                }
                left_columns[from].get_or_insert(l);
                if types[to] != sides[0].group().key_types()[from] {
                    bail!(
                        "the keys {left} ({}) and {right} ({}) have different types; a join of changing results needs identical key types",
                        sides[0].group().key_types()[from],
                        types[to]
                    );
                }
            }
            let mut position = position.into_iter().collect::<Option<Vec<_>>>().ok_or_else(|| {
                anyhow!(
                    "a join of changing results must equate every GROUP BY key of side {}, and it does not",
                    s + 1
                )
            })?;
            let mut seen = position.clone();
            seen.sort_unstable();
            seen.dedup();
            if seen.len() != keys {
                bail!(
                    "a join of changing results must equate each GROUP BY key of side {} once",
                    s + 1
                );
            }
            positions.push(std::mem::take(&mut position));
        }
        let left_columns = left_columns
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .expect("every key was equated");
        let nullable = Arc::new(Schema::new(
            join.schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        let inner = std::iter::once(false)
            .chain(nodes.iter().map(|n| n.join_type == JoinType::Inner))
            .collect();
        self.join = Some(Box::new(Join::new(
            sides,
            inner,
            positions,
            left_columns,
            output,
            nullable,
        )?));
        self.updated = Some(keys);
        self.event_time = self.job.tables[&source].event_time.is_some();
        Ok(source)
    }

    /// One side of a join of changing results, as a pipeline of its own that ends in a
    /// continuously updated GROUP BY (and the projections and HAVING after it). Returns the
    /// source table it reads.
    fn side(&mut self, number: usize, plan: &LogicalPlan) -> Result<(String, Stage)> {
        let mut builder = Builder {
            state: self.state,
            job: self.job,
            used: BTreeSet::new(),
            definitions: Vec::new(),
            event_time: false,
            windowed: false,
            updated: None,
            post_group: None,
            join: None,
            in_side: true,
            sink: self.sink.clone(),
            merged: None,
            merge_order: Vec::new(),
        };
        let mut ops = Vec::new();
        let source = builder.build(plan, &mut ops)?;
        if builder.updated.is_none() {
            bail!(
                "side {} of a join of changing results is not a continuously updated GROUP BY; a join joins GROUP BYs on their keys (a stream is joined with a state table instead)",
                number + 1
            );
        }
        if ops.iter().any(Op::buffers) && self.job.tables[&source].event_time.is_none() {
            bail!(
                "INSERT INTO {}: a window needs event time; declare WATERMARK FOR on {source}",
                self.sink
            );
        }
        self.used.extend(builder.used);
        mark_written(&mut ops);
        let merge_closes = (0..ops.len()).map(|i| closes_merge(&ops, i)).collect();
        let waves = plan_waves(&ops);
        let stage_end = ops.len();
        let mut side = Stage {
            source: source.clone(),
            sink: self.sink.clone(),
            insert: "0.0".to_string(),
            ops,
            waves,
            not_null: Vec::new(),
            definitions: builder.definitions,
            merge_closes,
            watermark: Some(i64::MIN),
            late_rows: 0,
            window_bytes: 0,
            instance: (0, 1),
            restore_scan_nanos: 0,
            group_cache: crate::group::CACHE_GROUPS,
            may_stop: false,
            stopped: None,
            unnested: 0,
            #[cfg(test)]
            lookup_runs: Default::default(),
            join: None,
            side: true,
            changed: BTreeMap::new(),
            merged: None,
            written: Vec::new(),
            query: String::new(),
            logged: std::collections::HashSet::new(),
            keyed: true,
            chunk_keys: STEP_CHUNK_KEYS,
            largest: 0,
            in_step: false,
            reads: true,
            stage_end,
            stage_start: 0,
            outbox: Vec::new(),
            time_driven: false,
            #[cfg(test)]
            take_calls: 0,
        };
        let whole = 0..side.ops.len();
        side.set_range(whole);
        side.read_by_join(plan.schema().as_arrow())?;
        Ok((source, side))
    }

    /// A stream LEFT or INNER JOIN a state table on its whole primary key.
    fn lookup(&mut self, join: &datafusion::logical_expr::Join, ops: &mut Vec<Op>) -> Result<String> {
        let refuse = || anyhow!("a join must be a stream LEFT or INNER JOIN a state table on its whole primary key");
        if join.filter.is_some() || !matches!(join.join_type, JoinType::Left | JoinType::Inner) {
            return Err(refuse());
        }
        // The right side is the state table, possibly aliased, possibly projected, possibly
        // with conditions DataFusion pushed onto it (for example `WHERE stream.k = 'a'`
        // implies `table.k = 'a'`).
        let mut right = join.right.as_ref();
        let mut pushed = Vec::new();
        let scan = loop {
            match right {
                LogicalPlan::SubqueryAlias(alias) => right = &alias.input,
                LogicalPlan::Filter(filter) => {
                    pushed.push((filter.predicate.clone(), filter.input.schema().clone()));
                    right = &filter.input;
                }
                LogicalPlan::TableScan(scan) => break scan,
                _ => return Err(refuse()),
            }
        };
        let name = scan.table_name.table().to_string();
        let table = self
            .job
            .tables
            .get(&name)
            .filter(|t| t.primary_key.is_some())
            .ok_or_else(refuse)?
            .clone();
        if !scan.filters.is_empty() {
            return Err(refuse());
        }
        let columns: Vec<usize> = match &scan.projection {
            Some(p) => p.clone(),
            None => (0..table.schema.fields().len()).collect(),
        };
        let filter_schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|&i| table.schema.field(i).clone())
                .collect::<Vec<_>>(),
        ));
        // Over the stored row alone, which has no event time.
        let filters = pushed
            .iter()
            .map(|(predicate, schema)| {
                if event_time::uses(predicate) {
                    bail!(
                        "EVENT_TIMESTAMP() and EVENT_DATE() cannot be used in a condition on a state table's columns"
                    );
                }
                crate::json::check(predicate)?;
                Ok(self.state.create_physical_expr(predicate.clone(), schema)?)
            })
            .collect::<Result<Vec<_>>>()?;
        let source = self.build(&join.left, ops)?;
        self.only_projections_follow("a JOIN")?;
        let pk = table.primary_key.clone().unwrap();
        let mut key: Vec<Option<Arc<dyn PhysicalExpr>>> = vec![None; pk.len()];
        for (left, right) in &join.on {
            let Expr::Column(column) = right else {
                return Err(refuse());
            };
            let index = table.schema.index_of(&column.name).map_err(|_| refuse())?;
            let slot = pk.iter().position(|p| *p == index).ok_or_else(refuse)?;
            if key[slot].is_some() {
                return Err(refuse());
            }
            key[slot] = Some(self.compile(left, join.left.schema())?);
        }
        let key = key.into_iter().collect::<Option<Vec<_>>>().ok_or_else(refuse)?;
        self.used.insert(name);
        ops.push(Op::Lookup(Lookup {
            table,
            key,
            columns,
            filters,
            filter_schema,
            inner: join.join_type == JoinType::Inner,
            schema: Arc::new(join.schema.as_arrow().clone()),
            // Known once the pipeline's operators are all built: see `mark_written`.
            written_by_pipeline: false,
        }));
        Ok(source)
    }

    /// Compile a SQL expression with DataFusion.
    ///
    /// Expressions follow DataFusion's semantics. Known differences from SQL.md, which asks
    /// for Flink's semantics, kept deliberately to stay simple:
    /// - Integer overflow raises an error; Flink wraps around.
    /// - A select list may not repeat an output name (`SELECT a, a`); alias one of them.
    ///   Flink renames the duplicate.
    /// - In state-table keys `-0.0` and `0.0` differ and `NaN` equals `NaN`, as DataFusion compares them.
    ///
    /// When the source declares event time, the expression is compiled against its input
    /// with [`event_time::COLUMN`] appended, as operators evaluate it.
    fn compile(&self, expr: &Expr, schema: &DFSchema) -> Result<Arc<dyn PhysicalExpr>> {
        if self.joined() && event_time::uses(expr) {
            bail!(
                "EVENT_TIMESTAMP() and EVENT_DATE() are not supported after a join of changing results yet: a combined row has no one triggering event; use them inside a side"
            );
        }
        if event_time::uses(expr) {
            self.check_event_time()?;
        }
        crate::json::check(expr)?;
        if !self.event_time {
            return Ok(self.state.create_physical_expr(expr.clone(), schema)?);
        }
        Ok(self
            .state
            .create_physical_expr(event_time::bind(expr.clone())?, &event_time::schema_with(schema)?)?)
    }

    /// `expr`, over `input` (what is built after a continuously updated GROUP BY), as an
    /// expression over the GROUP BY's output.
    fn inline(&self, expr: &Expr, input: &DFSchema) -> Result<Expr> {
        let (_, _, defs) = self.post_group.as_ref().expect("after a GROUP BY");
        Ok(substitute(expr, input, defs)?)
    }

    /// Record, for the continuously updated GROUP BY below, each comparison with the
    /// event's time in `expr` (over `input`): when it flips, the key's row changes.
    fn watch(&self, expr: &Expr, input: &DFSchema, ops: &mut [Op]) -> Result<()> {
        if !event_time::uses(expr) {
            return Ok(());
        }
        let inlined = self.inline(expr, input)?;
        let (g, schema, _) = self.post_group.as_ref().expect("after a GROUP BY");
        for term in crate::clock::comparisons(&inlined)? {
            let value = self.state.create_physical_expr(term.value.clone(), schema)?;
            let Op::Group(group) = &mut ops[*g] else { unreachable!() };
            if group.reads_changes() {
                bail!(
                    "a comparison with EVENT_TIMESTAMP() or EVENT_DATE() after a GROUP BY over another GROUP BY's changes is not supported yet"
                );
            }
            group.watch(Watch { value, term });
        }
        Ok(())
    }

    /// After a continuously updated GROUP BY, rows are updates of keyed results, so only
    /// projections and HAVING (which keep the key) may follow for now.
    fn only_projections_follow(&self, what: &str) -> Result<()> {
        if self.merged.is_some() {
            bail!(
                "{what} after a MERGE of a continuously updated result is not supported yet: only projections and conditions may follow it"
            );
        }
        if self.updated.is_some() {
            bail!("{what} after a continuously updated GROUP BY is not supported yet");
        }
        Ok(())
    }

    /// Whether a join of changing results is upstream and its combined rows are what is
    /// being built on (after a MERGE of them, the rows are the MERGE's).
    fn joined(&self) -> bool {
        self.join.is_some() && self.merged.is_none()
    }

    /// A MERGE (operator `at`) of the continuously updated result built so far, which has
    /// `keys` keys. The result is settled and then each row it writes is merged, so every
    /// key must reach its own target row: `ON` must equate the target's primary key with
    /// the result's whole key, as plain columns that keep every key distinct. The MERGE's
    /// rows are then a stream.
    fn merge_changes(&mut self, merge: &MergeDef, keys: usize, at: usize) -> Result<()> {
        let name = &merge.name;
        if self.in_side {
            bail!(
                "MERGE view {name}: a MERGE of a continuously updated result inside a side of a join is not supported"
            );
        }
        if merge.uses_event_time {
            bail!(
                "MERGE view {name}: EVENT_TIMESTAMP() and EVENT_DATE() cannot be used in a MERGE of a continuously updated result: its rows are changes of earlier rows, not events"
            );
        }
        if self.used.contains(&merge.target.name) {
            bail!(
                "MERGE view {name}: {} is read or written before the result that MERGEs into it; a MERGE target cannot feed its own source",
                merge.target.name
            );
        }
        let lineage = key_lineage(&merge.source_plan);
        let pk = merge.target.primary_key.as_ref().expect("a state table");
        let mut covered = Vec::new();
        for (slot, column) in merge.key_columns().into_iter().enumerate() {
            let Some((column, from)) = column.and_then(|c| lineage[c].map(|from| (c, from))) else {
                bail!(
                    "MERGE view {name}: a MERGE of a continuously updated result must equate {}'s primary key with the result's GROUP BY key columns, each selected as it is: otherwise several keys could change one row",
                    merge.target.name
                );
            };
            let produced = merge.source_plan.schema().field(column).data_type();
            let declared = merge.target.schema.field(pk[slot]).data_type();
            if !keeps_values_distinct(produced, declared) {
                bail!(
                    "MERGE view {name}: key column {} of {} is {declared}, but the result's key is {produced}, and converting it could merge keys; declare a type that holds every value",
                    merge.target.schema.field(pk[slot]).name(),
                    merge.target.name
                );
            }
            covered.push(from);
        }
        covered.sort_unstable();
        covered.dedup();
        if covered.len() != keys {
            bail!(
                "MERGE view {name}: a MERGE of a continuously updated result must equate {}'s primary key with all {keys} of the result's GROUP BY keys: otherwise several keys could change one row",
                merge.target.name
            );
        }
        if self.join.is_some() {
            self.check_merge_missing_sides(merge)?;
        }
        self.merged = Some(at);
        // The columns holding the keys, in the order of the keys.
        let mut order: Vec<(usize, usize)> = merge
            .key_columns()
            .into_iter()
            .map(|c| {
                let c = c.expect("checked above");
                (lineage[c].expect("checked above"), c)
            })
            .collect();
        order.sort_unstable();
        order.dedup_by_key(|(from, _)| *from);
        self.merge_order = order.into_iter().map(|(_, c)| c).collect();
        self.updated = None;
        self.post_group = None;
        // The MERGE's rows are not events.
        self.event_time = false;
        Ok(())
    }

    /// `EVENT_TIMESTAMP()` and `EVENT_DATE()` need a triggering event with an event time.
    fn check_event_time(&self) -> Result<()> {
        if self.merged.is_some() {
            bail!(
                "EVENT_TIMESTAMP() and EVENT_DATE() are not available after a MERGE of a continuously updated result: its rows are changes of earlier rows, not events"
            );
        }
        if !self.event_time {
            bail!("EVENT_TIMESTAMP() and EVENT_DATE() need the source to declare WATERMARK FOR");
        }
        if self.windowed {
            bail!(
                "EVENT_TIMESTAMP() and EVENT_DATE() are not available on a window's output, whose rows are not events; select the window's start or end instead"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pieces of an `UNNEST`'s rows, however small, join up to the rows made whole: a piece
    /// that ends where a list ends goes on with the next row, one that ends inside a list
    /// goes on inside it, and a list also selected whole stays whole.
    #[test]
    fn an_unnest_hands_on_the_same_rows_a_piece_at_a_time() {
        use datafusion::arrow::array::{Int64Builder, ListBuilder};
        let lists: [Option<&[i64]>; 7] = [
            Some(&[1, 2]),
            None,
            Some(&[]),
            Some(&[3, 4, 5, 6, 7]),
            Some(&[8]),
            Some(&[]),
            None,
        ];
        let build = || {
            let mut list = ListBuilder::new(Int64Builder::new());
            for row in lists {
                match row {
                    Some(values) => {
                        list.values().append_slice(values);
                        list.append(true);
                    }
                    None => list.append(false),
                }
            }
            Arc::new(list.finish()) as ArrayRef
        };
        let list = build();
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..lists.len() as i64));
        let input = Rows {
            batch: RecordBatch::try_from_iter([("id", ids), ("unnested", list.clone()), ("whole", list.clone())])
                .unwrap(),
            times: Some(Int64Array::from_iter_values(100..100 + lists.len() as i64)),
            watermarks: Some(Int64Array::from_iter_values(200..200 + lists.len() as i64)),
            judged: None,
            keys: None,
        };
        for null_handling in [
            NullHandling::Drop,
            NullHandling::Preserve,
            NullHandling::PreserveAndExpandEmpty,
        ] {
            let unnest = Unnest {
                column: 1,
                dependencies: vec![0, 1, 2],
                null_handling,
                schema: Arc::new(Schema::new(vec![
                    datafusion::arrow::datatypes::Field::new("id", DataType::Int64, true),
                    datafusion::arrow::datatypes::Field::new("x", DataType::Int64, true),
                    datafusion::arrow::datatypes::Field::new("whole", list.data_type().clone(), true),
                ])),
            };
            let (whole, rest) = unnest.run(&input, usize::MAX).unwrap();
            assert!(rest.is_none());
            for limit in 1..=whole.batch.num_rows() + 1 {
                let mut pieces = Vec::new();
                let mut next = Some(input.clone());
                while let Some(rows) = next {
                    let (piece, rest) = unnest.run(&rows, limit).unwrap();
                    assert!(
                        piece.batch.num_rows() == limit || rest.is_none(),
                        "{null_handling:?} {limit}: a short piece with more to come"
                    );
                    assert!(piece.batch.num_rows() <= limit);
                    pieces.push(piece);
                    next = rest;
                }
                let joined = concat_rows(pieces).unwrap().expect("rows");
                assert_eq!(joined.batch, whole.batch, "{null_handling:?} {limit}");
                assert_eq!(joined.times, whole.times, "{null_handling:?} {limit}");
                assert_eq!(joined.watermarks, whole.watermarks, "{null_handling:?} {limit}");
            }
        }
    }

    const TABLES: &str = "
        CREATE TABLE ops (k STRING NOT NULL, v STRING, op STRING NOT NULL)
          WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE TABLE out (k STRING, a STRING, b STRING, c STRING)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE STATE TABLE kv (k STRING, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        CREATE STATE TABLE kv2 (k STRING, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        CREATE STATE TABLE u (k STRING, w STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        CREATE VIEW first AS MERGE INTO kv AS target USING ops AS source ON target.k = source.k
          WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, 'x')
          RETURNING source AS source, old AS old, new AS new, action AS action;
        CREATE VIEW second AS MERGE INTO kv2 AS target USING ops AS source ON target.k = source.k
          WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, 'x')
          RETURNING source AS source, old AS old, new AS new, action AS action;
    ";

    /// The pipeline of a script's one INSERT.
    async fn build(query: &str) -> Pipeline {
        build_in(TABLES, query).await
    }

    async fn build_in(tables: &str, query: &str) -> Pipeline {
        let job = crate::plan(&format!("{tables}{query}")).await.unwrap();
        let insert = &job.inserts[0];
        Pipeline::build(&job.context.state(), &job, &insert.plan, &job.tables[&insert.sink])
            .unwrap()
            .0
    }

    /// Which lookups run row by row, in order, and the segments the row-wise operators
    /// are cut into, as `(first operator, end)`.
    fn shape(pipeline: &Pipeline) -> (Vec<bool>, Vec<(usize, usize)>) {
        let lookups = pipeline
            .stage_ref()
            .ops
            .iter()
            .filter_map(|op| match op {
                Op::Lookup(l) => Some(l.written_by_pipeline),
                _ => None,
            })
            .collect();
        let (mut segments, mut i) = (Vec::new(), 0);
        while i < pipeline.stage_ref().ops.len() {
            if pipeline.stage_ref().ops[i].row_wise() {
                let end = segment_end(&pipeline.stage_ref().ops, i);
                segments.push((i, end));
                i = end;
            } else {
                i += 1;
            }
        }
        (lookups, segments)
    }

    /// Rows of (key, value, event time in ms) for an `events` table with event time.
    fn event_rows(rows: &[(&str, i64, i64)]) -> Rows {
        use datafusion::arrow::array::{StringArray, TimestampMillisecondArray};
        use datafusion::arrow::datatypes::{Field, TimeUnit};
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            Field::new("v", DataType::Int64, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
        ]));
        let keys = StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
        let keys = datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                keys,
                Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                Arc::new(TimestampMillisecondArray::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        Rows {
            batch,
            times: Some(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            watermarks: None,
            judged: None,
            keys: None,
        }
    }

    /// The trigger time a key's row is evaluated as of.
    fn time_of(evaluated: &group::Evaluated, key: &str) -> i64 {
        let keys = datafusion::arrow::compute::cast(evaluated.batch.column(0), &DataType::Utf8).unwrap();
        let keys = keys
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .unwrap();
        let row = (0..keys.len()).find(|&r| keys.value(r) == key).expect("the key's row");
        evaluated.times.value(row)
    }

    /// A step parked between windows and restored closes the rest the same: a session key
    /// whose later session is still open keeps it, and the restored pipeline emits the rows
    /// an unparked one did.
    #[tokio::test]
    async fn a_parked_and_restored_window_step_closes_the_rest_the_same() {
        const MIN: i64 = 60_000;
        /// 2026-12-10 00:00 UTC.
        const D0: i64 = 1_796_860_800_000;
        let tables = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');";
        let insert = "CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
             FROM events GROUP BY k, w;
             INSERT INTO out SELECT k, w.start, w.end, n FROM sessions;";
        // Each key has two sessions: the first closes at the step, the second stays open.
        let events = event_rows(&[
            ("a", 1, D0 + 5 * MIN),
            ("a", 2, D0 + 50 * MIN),
            ("b", 1, D0 + 5 * MIN),
            ("b", 2, D0 + 50 * MIN),
        ]);
        let w = D0 + 61 * MIN;
        let collect = |batches: &mut Vec<RecordBatch>, changes: Vec<Changes>| {
            batches.extend(changes.into_iter().map(|change| change.batch));
        };

        // The same step with no park, one key a chunk.
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut plain = build_in(tables, insert).await;
        plain.set_chunk_keys(1);
        plain.process(events.clone(), &mut store).unwrap();
        let mut want = Vec::new();
        let mut step = plain.advance(w, &mut store).unwrap();
        while let Some(chunk) = step.chunk().unwrap() {
            collect(&mut want, chunk);
        }
        assert!(!want.is_empty(), "the step closes a window");

        // Run one chunk, park, checkpoint, restore, and finish.
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut parked = build_in(tables, insert).await;
        parked.set_chunk_keys(1);
        parked.process(events, &mut store).unwrap();
        let mut got = Vec::new();
        let mut step = parked.advance(w, &mut store).unwrap();
        collect(&mut got, step.chunk().unwrap().expect("a chunk"));
        step.park().unwrap();
        let meta = parked.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        drop(parked);
        let mut again = build_in(tables, insert).await;
        again.set_chunk_keys(1);
        again.restore(&store).unwrap();
        let mut step = again.advance(w, &mut store).unwrap();
        while let Some(chunk) = step.chunk().unwrap() {
            collect(&mut got, chunk);
        }
        let schema = want[0].schema();
        assert_eq!(
            concat_batches(&schema, &want).unwrap(),
            concat_batches(&schema, &got).unwrap(),
            "the rows of the parked, restored step"
        );
    }

    /// A restarted pipeline reads its first batch at the restored watermark, not at the
    /// beginning of time: the start-up drain advances it before any input. It is what
    /// makes a late row after a restart evaluate as of the watermark, as uninterrupted.
    #[tokio::test]
    async fn the_startup_drain_sets_the_watermark_a_restarted_pipeline_reads_at() {
        const HOUR: i64 = 3_600_000;
        /// 2026-12-10 00:00 UTC.
        const D0: i64 = 1_796_860_800_000;
        let tables = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (k STRING, today BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');";
        let insert = "INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE())
             FROM events GROUP BY k;";
        let w = D0 + 24 * HOUR;
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut first = build_in(tables, insert).await;
        first
            .process(event_rows(&[("a", 1, D0 + 10 * HOUR)]), &mut store)
            .unwrap();
        let mut step = first.advance(w, &mut store).unwrap();
        while step.chunk().unwrap().is_some() {}
        let meta = first.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();

        let mut again = build_in(tables, insert).await;
        again.restore(&store).unwrap();
        assert_eq!(again.wm(), i64::MIN, "a restore starts at the beginning of time");
        let mut step = again.advance(w, &mut store).unwrap();
        while step.chunk().unwrap().is_some() {}
        assert_eq!(again.wm(), w, "the drain sets the restored watermark");
        let mut step = again.advance(w, &mut store).unwrap();
        assert!(
            step.chunk().unwrap().is_none(),
            "the drain left no work at the watermark"
        );
    }

    /// A checkpoint taken between the chunks of a step must not prune a parked key's last
    /// pane: the key's trigger time (the day boundary that made it due) is part of its
    /// state, and a later evaluation from a pruned slot gives its last event's time.
    #[tokio::test]
    async fn a_mid_step_checkpoint_keeps_a_parked_key_s_trigger_time() {
        const HOUR: i64 = 3_600_000;
        /// 2026-12-10 00:00 UTC.
        const D0: i64 = 1_796_860_800_000;
        let tables = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (k STRING, today BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');";
        let insert = "INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE())
             FROM events GROUP BY k;";
        let events = || event_rows(&[("a", 1, D0 + 10 * HOUR), ("b", 1, D0 + 10 * HOUR)]);
        // The next day, just past its start: both keys are due at the day boundary.
        let w = D0 + 25 * HOUR;
        let table_of = |pipeline: &Pipeline| {
            let i = pipeline
                .stage_ref()
                .ops
                .iter()
                .position(|op| matches!(op, Op::Group(_)))
                .unwrap();
            (i, pipeline.group_table(i))
        };

        // The same state taken and maintained at one go: the times to match.
        let whole_dir = tempfile::tempdir().unwrap();
        let mut whole_store = StateStore::open(whole_dir.path()).unwrap();
        let mut whole = build_in(tables, insert).await;
        whole.process(events(), &mut whole_store).unwrap();
        let (i, table) = table_of(&whole);
        let Op::Group(group) = whole.op_mut(i) else {
            unreachable!()
        };
        let timers = group.next_timers(w, usize::MAX, &whole_store, &table).unwrap();
        let due = group.dues(timers).unwrap();
        assert_eq!(due.len(), 2, "both keys are due");
        let evaluated = group.maintain(&due, w, &mut whole_store, &table).unwrap().unwrap();
        let want = time_of(&evaluated, "b");
        assert_eq!(want, D0 + 24 * HOUR, "the day boundary made it due");

        // Run one key's chunk, checkpoint with the other still in its timer, and run it.
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut parked = build_in(tables, insert).await;
        parked.process(events(), &mut store).unwrap();
        let (i, table) = table_of(&parked);
        let Op::Group(group) = parked.op_mut(i) else {
            unreachable!()
        };
        let timers = group.next_timers(w, 1, &store, &table).unwrap();
        let first = group.dues(timers).unwrap();
        assert_eq!(first.len(), 1);
        group.maintain(&first, w, &mut store, &table).unwrap();
        let meta = parked.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        let Op::Group(group) = parked.op_mut(i) else {
            unreachable!()
        };
        let timers = group.next_timers(w, usize::MAX, &store, &table).unwrap();
        let due = group.dues(timers).unwrap();
        assert_eq!(due.len(), 1, "one key is still due after the checkpoint");
        let keys = vec![due[0].key.clone()];
        let decoded = group.decode_keys(&keys).unwrap();
        let decoded = datafusion::arrow::compute::cast(&decoded[0], &DataType::Utf8).unwrap();
        let decoded = decoded
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .unwrap();
        let second = decoded.value(0).to_string();
        let evaluated = group.maintain(&due, w, &mut store, &table).unwrap().unwrap();
        assert_eq!(time_of(&evaluated, &second), want, "its trigger time after the park");

        // The stored group holds the same `as_of` as one that was never parked.
        let meta = parked.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        let stored = store.scan(&table).unwrap();
        let meta = whole.snapshot(&mut whole_store).unwrap();
        whole_store.checkpoint(&Default::default(), &meta).unwrap();
        assert_eq!(
            stored,
            whole_store.scan(&whole.group_table(i)).unwrap(),
            "the stored group, `as_of` included"
        );
    }

    #[tokio::test]
    async fn a_lookup_of_a_table_no_merge_writes_is_not_row_wise() {
        let enrichment = build("INSERT INTO out SELECT o.k, o.op, u.w, o.v FROM ops o LEFT JOIN u ON u.k = o.k;").await;
        assert_eq!(shape(&enrichment), (vec![false], vec![]));
        // The conditions DataFusion pushes onto the state side stay with the batch lookup.
        let pushed =
            build("INSERT INTO out SELECT o.k, o.op, u.w, o.v FROM ops o LEFT JOIN u ON u.k = o.k WHERE o.k = 'a';")
                .await;
        let Some(Op::Lookup(lookup)) = pushed.stage_ref().ops.iter().find(|op| matches!(op, Op::Lookup(_))) else {
            panic!("no lookup");
        };
        assert!(!lookup.filters.is_empty() && !lookup.written_by_pipeline);
    }

    #[tokio::test]
    async fn a_lookup_of_a_merge_target_is_row_wise() {
        let looked = build(
            "CREATE VIEW looked AS SELECT o.k, o.v, o.op, kv.v AS stored FROM ops o LEFT JOIN kv ON kv.k = o.k;
             CREATE VIEW applied AS MERGE INTO kv AS target USING looked AS source ON target.k = source.k
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.action, r.source.stored, r.new.v FROM applied r;",
        )
        .await;
        let (lookups, segments) = shape(&looked);
        assert_eq!(lookups, [true]);
        // The lookup, the projection between it and the MERGE, and the MERGE: one segment.
        assert_eq!(segments.len(), 1);
    }

    #[tokio::test]
    async fn a_batch_lookup_between_merges_splits_the_segment_only_where_no_table_is_shared() {
        // MERGE kv, lookup u, MERGE kv2: nothing is shared, so the lookup runs on the batch.
        let apart = build(
            "CREATE VIEW enriched AS SELECT r.source.k AS k, r.source.v AS v, r.source.op AS op, u.w AS w
             FROM first r LEFT JOIN u ON u.k = r.source.k;
             CREATE VIEW both AS MERGE INTO kv2 AS target USING enriched AS source ON target.k = source.k
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.action, r.source.w, r.new.v FROM both r;",
        )
        .await;
        let (lookups, segments) = shape(&apart);
        assert_eq!(lookups, [false]);
        assert_eq!(segments.len(), 2, "{segments:?}");
        assert!(segments[0].1 <= segments[1].0);
        // A lookup of kv, a lookup of u, then MERGE kv: kv is shared across the gap, so it is one segment.
        let shared = build(
            "CREATE VIEW looked AS SELECT o.k, o.v, o.op, kv.v AS stored, u.w AS w
             FROM ops o LEFT JOIN kv ON kv.k = o.k LEFT JOIN u ON u.k = o.k;
             CREATE VIEW applied AS MERGE INTO kv AS target USING looked AS source ON target.k = source.k
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.action, r.source.stored, r.source.w FROM applied r;",
        )
        .await;
        let (lookups, segments) = shape(&shared);
        assert_eq!(lookups, [true, false]);
        assert_eq!(segments.len(), 1, "{segments:?}");
    }

    /// A small deterministic generator, so a failing run can be repeated.
    pub(super) struct Random(pub(super) u64);

    impl Random {
        pub(super) fn below(&mut self, n: u64) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (z ^ (z >> 31)) % n
        }
    }

    /// An identity-shaped job: two lookups (of the tables the MERGEs write), two MERGEs
    /// over two tables whose keys are different columns of the event (so both tables
    /// collide within one row and across rows), conditions, UPDATE, DELETE, DO NOTHING,
    /// inserts, and everything RETURNING gives back in the output.
    const IDENTITY_SHAPED: &str = "
        CREATE VIEW looked AS SELECT o.k, o.v, o.op, kv.v AS prior, kv2.v AS prior2
          FROM ops o LEFT JOIN kv ON kv.k = o.k LEFT JOIN kv2 ON kv2.k = o.v;
        CREATE VIEW first_applied AS MERGE INTO kv AS target USING looked AS source ON target.k = source.k
          WHEN MATCHED AND source.op = 'del' THEN DELETE
          WHEN MATCHED AND source.op = 'upd' THEN UPDATE SET v = COALESCE(source.v, 'u')
          WHEN MATCHED AND source.op = 'nop' THEN DO NOTHING
          WHEN NOT MATCHED AND source.op <> 'skip' THEN INSERT (k, v) VALUES (source.k, COALESCE(source.v, 'n'))
          RETURNING source AS source, old AS old, new AS new, action AS action;
        CREATE VIEW decided AS SELECT r.source.k AS k, r.source.v AS v, r.source.op AS op,
            r.source.prior AS prior, r.source.prior2 AS prior2, r.new.v AS first_new, r.action AS first_action
          FROM first_applied r;
        CREATE VIEW second_applied AS MERGE INTO kv2 AS target USING decided AS source ON target.k = source.v
          WHEN MATCHED AND source.op = 'del' THEN DELETE
          WHEN MATCHED AND target.v <> source.k THEN UPDATE SET v = source.k
          WHEN NOT MATCHED AND source.v IS NOT NULL AND source.op <> 'skip' THEN INSERT (k, v) VALUES (source.v, source.k)
          RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT r.source.k, r.source.first_action || '/' || r.action,
            COALESCE(r.source.prior, '-') || COALESCE(r.source.prior2, '-') || COALESCE(r.source.first_new, '-'),
            COALESCE(r.old.v, '-') || COALESCE(r.new.v, '-')
          FROM second_applied r;
    ";

    fn events_of(rows: &[(&str, Option<&str>, &str)]) -> Rows {
        use datafusion::arrow::array::StringViewArray;
        use datafusion::arrow::datatypes::Field;
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            Field::new("v", DataType::Utf8View, true),
            Field::new("op", DataType::Utf8View, false),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(rows.iter().map(|r| r.1).collect::<StringViewArray>()),
            Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.2))),
        ];
        Rows {
            batch: RecordBatch::try_new(schema, columns).unwrap(),
            times: None,
            watermarks: None,
            judged: None,
            keys: None,
        }
    }

    fn random_events(rng: &mut Random, rows: usize, keys: u64) -> Rows {
        const OPS: [&str; 6] = ["ins", "upd", "del", "nop", "skip", "ins"];
        let key = |rng: &mut Random| format!("k{}", rng.below(keys));
        let k: Vec<String> = (0..rows).map(|_| key(rng)).collect();
        let v: Vec<Option<String>> = (0..rows).map(|_| (rng.below(5) > 0).then(|| key(rng))).collect();
        let op: Vec<&str> = (0..rows).map(|_| OPS[rng.below(6) as usize]).collect();
        let rows: Vec<(&str, Option<&str>, &str)> =
            (0..rows).map(|i| (k[i].as_str(), v[i].as_deref(), op[i])).collect();
        events_of(&rows)
    }

    fn rows_of(changes: &[Changes]) -> Vec<RecordBatch> {
        changes.iter().map(|c| c.batch.clone()).collect()
    }

    /// Both tables' rows for every key the events can name.
    fn tables(store: &StateStore, keys: u64) -> Vec<Option<Vec<u8>>> {
        let mut out = Vec::new();
        for table in ["kv", "kv2"] {
            for k in 0..keys {
                let key = state::encode(&[ScalarValue::Utf8(Some(format!("k{k}")))]).unwrap();
                out.push(store.get(table, &key).unwrap());
            }
        }
        out
    }

    /// Runs `query` over the same random batches with its waves and one row at a time,
    /// and requires the same output rows and the same state after every batch.
    /// `events` makes a batch of the given size over that many keys, `state` the rows of
    /// the state tables (as read for every key).
    async fn assert_waves_equal_one_row_at_a_time(
        tables_sql: &str,
        query: &str,
        events: fn(&mut Random, usize, u64) -> Rows,
        state: fn(&StateStore, u64) -> Vec<Option<Vec<u8>>>,
        min_multi_row_waves: usize,
    ) -> usize {
        let mut failed_runs = 0;
        let mut waved = build_in(tables_sql, query).await;
        assert_eq!(waved.stage0().waves.len(), 1, "the chain runs in waves");
        let first = *waved.stage0().waves.keys().next().unwrap();
        let (mut multi_row_waves, mut waves_seen) = (0, 0);
        for seed in 0..40u64 {
            let (mut by_waves, mut by_rows) = (build_in(tables_sql, query).await, build_in(tables_sql, query).await);
            // The same pipeline with its waves taken away runs one row at a time.
            by_rows.clear_waves();
            let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (mut store_a, mut store_b) = (
                StateStore::open(dir_a.path()).unwrap(),
                StateStore::open(dir_b.path()).unwrap(),
            );
            let mut rng = Random(seed);
            // Few keys, so rows collide in a table within a batch and across batches.
            let keys = 2 + seed % 6;
            for step in 0..30 {
                let size = 1 + rng.below(if step % 5 == 0 { 200 } else { 12 }) as usize;
                let input = events(&mut rng, size, keys);
                for wave in by_waves.stage0().waves_of(first, &input) {
                    waves_seen += 1;
                    multi_row_waves += usize::from(wave.len() > 1);
                }
                let a = by_waves.process(input.clone(), &mut store_a);
                let b = by_rows.process(input.clone(), &mut store_b);
                let rows = |changes: &[Changes]| {
                    (
                        rows_of(changes),
                        changes.iter().map(|c| c.deleted.clone()).collect::<Vec<_>>(),
                    )
                };
                match (&a, &b) {
                    (Ok(a), Ok(b)) => assert_eq!(rows(a), rows(b), "seed {seed} step {step}: output"),
                    // The same error, after the same writes: the job stops here.
                    (Err(a), Err(b)) => {
                        assert_eq!(a.to_string(), b.to_string(), "seed {seed} step {step}: error");
                        assert_eq!(
                            state(&store_a, keys),
                            state(&store_b, keys),
                            "seed {seed} step {step}: state"
                        );
                        failed_runs += 1;
                        break;
                    }
                    _ => panic!(
                        "seed {seed} step {step}: only one failed: {} / {}",
                        a.is_err(),
                        b.is_err()
                    ),
                }
                assert_eq!(
                    state(&store_a, keys),
                    state(&store_b, keys),
                    "seed {seed} step {step}: state"
                );
                // The state is the same once checkpointed, too.
                if step % 7 == 0 {
                    store_a.checkpoint(&Default::default(), &[]).unwrap();
                    store_b.checkpoint(&Default::default(), &[]).unwrap();
                }
            }
        }
        assert!(
            multi_row_waves >= min_multi_row_waves,
            "waves of several rows ran: {multi_row_waves} of {waves_seen}"
        );
        failed_runs
    }

    #[tokio::test]
    async fn waves_give_the_result_of_one_row_at_a_time() {
        assert_eq!(
            assert_waves_equal_one_row_at_a_time(TABLES, IDENTITY_SHAPED, random_events, tables, 100).await,
            0
        );
    }

    /// Rows with event times, keys of another type than the tables' (INT events, BIGINT
    /// keys), an INNER JOIN lookup that drops rows and a WHERE between the MERGEs,
    /// UPDATEs that read the event time.
    const TIMED_TABLES: &str = "
        CREATE TABLE evt (k INT NOT NULL, v STRING, op STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
          WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE TABLE out2 (k BIGINT, a STRING, b STRING, t TIMESTAMP(3))
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE STATE TABLE nk (k BIGINT, v STRING NOT NULL, seen TIMESTAMP(3) NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        CREATE STATE TABLE nk2 (k BIGINT, v STRING NOT NULL, seen TIMESTAMP(3) NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
    ";

    const TIMED_CHAIN: &str = "
        CREATE VIEW looked AS SELECT e.k, e.v, e.op, e.ts, n.v AS prior, m.v AS prior2
          FROM evt e LEFT JOIN nk n ON n.k = e.k LEFT JOIN nk2 m ON m.k = e.k + 1;
        CREATE VIEW first_applied AS MERGE INTO nk AS target USING looked AS source ON target.k = source.k
          WHEN MATCHED AND source.op = 'del' THEN DELETE
          WHEN MATCHED THEN UPDATE SET seen = EVENT_TIMESTAMP()
          WHEN NOT MATCHED AND source.op <> 'skip' THEN INSERT (k, v, seen) VALUES (source.k, COALESCE(source.v, 'n'), EVENT_TIMESTAMP())
          RETURNING source AS source, old AS old, new AS new, action AS action;
        CREATE VIEW decided AS SELECT r.source.k AS k, r.source.op AS op, r.source.prior AS prior, r.source.prior2 AS prior2, n.v AS cur
          FROM first_applied r INNER JOIN nk n ON n.k = r.source.k WHERE r.action <> 'none';
        CREATE VIEW second_applied AS MERGE INTO nk2 AS target USING decided AS source ON target.k = source.k + 1
          WHEN MATCHED AND source.op = 'del' THEN DELETE
          WHEN MATCHED THEN UPDATE SET v = source.cur, seen = EVENT_TIMESTAMP()
          WHEN NOT MATCHED THEN INSERT (k, v, seen) VALUES (source.k + 1, source.cur, EVENT_TIMESTAMP())
          RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out2 SELECT r.source.k, r.action, COALESCE(r.source.prior, '-') || COALESCE(r.source.prior2, '-') || r.new.v, r.new.seen FROM second_applied r;
    ";

    fn random_timed_events(rng: &mut Random, rows: usize, keys: u64) -> Rows {
        use datafusion::arrow::array::{Int32Array, StringViewArray, TimestampMillisecondArray};
        use datafusion::arrow::datatypes::{Field, TimeUnit};
        const OPS: [&str; 5] = ["ins", "upd", "del", "skip", "ins"];
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Utf8View, true),
            Field::new("op", DataType::Utf8View, false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
        ]));
        let k: Vec<i32> = (0..rows).map(|_| rng.below(keys) as i32).collect();
        let v: Vec<Option<String>> = (0..rows)
            .map(|_| (rng.below(4) > 0).then(|| format!("v{}", rng.below(3))))
            .collect();
        let op: Vec<&str> = (0..rows).map(|_| OPS[rng.below(5) as usize]).collect();
        let times: Vec<i64> = (0..rows).map(|_| 1_000 + rng.below(50) as i64).collect();
        let mut high = i64::MIN;
        let watermarks: Vec<i64> = times
            .iter()
            .map(|t| {
                let before = high;
                high = high.max(*t);
                before
            })
            .collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(k)),
            Arc::new(v.iter().map(|v| v.as_deref()).collect::<StringViewArray>()),
            Arc::new(StringViewArray::from_iter_values(op)),
            Arc::new(TimestampMillisecondArray::from(times.clone())),
        ];
        Rows {
            batch: RecordBatch::try_new(schema, columns).unwrap(),
            times: Some(Int64Array::from(times)),
            watermarks: Some(Int64Array::from(watermarks)),
            judged: None,
            keys: None,
        }
    }

    fn timed_tables(store: &StateStore, keys: u64) -> Vec<Option<Vec<u8>>> {
        let mut out = Vec::new();
        for table in ["nk", "nk2"] {
            for k in 0..=keys + 1 {
                let key = state::encode(&[ScalarValue::Int64(Some(k as i64))]).unwrap();
                out.push(store.get(table, &key).unwrap());
            }
        }
        out
    }

    #[tokio::test]
    async fn waves_with_event_times_dropped_rows_and_converted_keys_give_the_result_of_one_row_at_a_time() {
        assert_eq!(
            assert_waves_equal_one_row_at_a_time(TIMED_TABLES, TIMED_CHAIN, random_timed_events, timed_tables, 100)
                .await,
            0
        );
    }

    /// A key that fails to compute on a row an earlier filter drops must not fail the
    /// job, as it does not row by row: the batch is then run one row at a time.
    #[tokio::test]
    async fn a_key_that_fails_only_on_rows_a_filter_drops_does_not_fail_the_batch() {
        let tables = "
            CREATE TABLE nums (k BIGINT NOT NULL, d BIGINT NOT NULL)
              WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
            CREATE TABLE out3 (k BIGINT, a STRING)
              WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
            CREATE STATE TABLE nk (k BIGINT, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
            CREATE STATE TABLE nk2 (k BIGINT, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        ";
        // The lookup of nk2 and the MERGE of it share a segment with the MERGE of nk.
        // The filter between the MERGEs keeps rows with d <> 0 only, and the second key divides by d.
        let mut chain = build_in(
            tables,
            "CREATE VIEW looked AS SELECT n.k, n.d, p.v AS prior FROM nums n LEFT JOIN nk2 p ON p.k = n.k;
             CREATE VIEW first_applied AS MERGE INTO nk AS target USING looked AS source ON target.k = source.k
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             CREATE VIEW kept AS SELECT r.source.k AS k, r.source.d AS d, r.new.v AS v FROM first_applied r WHERE r.source.d <> 0;
             CREATE VIEW second_applied AS MERGE INTO nk2 AS target USING kept AS source ON target.k = 100 / source.d
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (100 / source.d, source.v)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out3 SELECT r.source.k, r.action FROM second_applied r;",
        )
        .await;
        assert_eq!(chain.stage_ref().waves.len(), 1);
        let first = *chain.stage_ref().waves.keys().next().unwrap();
        let input = nums(&[(1, 5), (2, 0), (3, 20)]);
        assert_eq!(chain.stage_ref().waves_of(first, &input), vec![0..1, 1..2, 2..3]);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let out = chain.process(input, &mut store).unwrap();
        // The row with d = 0 is dropped before the second MERGE; the other two are applied.
        assert_eq!(out[0].batch.num_rows(), 2);
    }

    fn nums(rows: &[(i64, i64)]) -> Rows {
        use datafusion::arrow::array::Int64Array as Ints;
        use datafusion::arrow::datatypes::Field;
        Rows {
            batch: RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("k", DataType::Int64, false),
                    Field::new("d", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(Ints::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                    Arc::new(Ints::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                ],
            )
            .unwrap(),
            times: None,
            watermarks: None,
            judged: None,
            keys: None,
        }
    }

    const NUMS_TABLES: &str = "
        CREATE TABLE nums (k BIGINT NOT NULL, d BIGINT NOT NULL)
          WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE TABLE out3 (k BIGINT, a STRING, b STRING)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE STATE TABLE nk (k BIGINT, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        CREATE STATE TABLE nk2 (k BIGINT, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
    ";

    fn random_nums(rng: &mut Random, rows: usize, keys: u64) -> Rows {
        const DIVISORS: [i64; 6] = [0, 1, 2, 5, 20, 50];
        let rows: Vec<(i64, i64)> = (0..rows)
            .map(|_| (rng.below(keys) as i64, DIVISORS[rng.below(6) as usize]))
            .collect();
        nums(&rows)
    }

    fn nums_tables(store: &StateStore, keys: u64) -> Vec<Option<Vec<u8>>> {
        let mut out = Vec::new();
        for table in ["nk", "nk2"] {
            for k in 0..keys {
                let key = state::encode(&[ScalarValue::Int64(Some(k as i64))]).unwrap();
                out.push(store.get(table, &key).unwrap());
            }
        }
        out
    }

    /// Conditions, values and a filter between the MERGEs, all of which divide by `d`
    /// (zero in some rows), each guarded by `AND`, `OR` or `CASE`: row by row none of them
    /// ever divides by zero.
    fn guarded_chain(unguarded_condition: &str) -> String {
        format!(
            "CREATE VIEW looked AS SELECT n.k, n.d, p.v AS prior FROM nums n LEFT JOIN nk2 p ON p.k = n.k;
             CREATE VIEW first_applied AS MERGE INTO nk AS target USING looked AS source ON target.k = source.k
               WHEN MATCHED AND {unguarded_condition} THEN UPDATE SET v = CASE WHEN source.d = 0 THEN 'z' ELSE 'u' || CAST(100 / source.d AS STRING) END
               WHEN MATCHED AND source.d = 0 THEN DELETE
               WHEN NOT MATCHED AND (source.d = 0 OR 100 / source.d > 2) THEN INSERT (k, v) VALUES (source.k, 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             CREATE VIEW kept AS SELECT r.source.k AS k, r.source.d AS d, COALESCE(r.new.v, '-') AS v
               FROM first_applied r WHERE r.source.d = 0 OR 100 / r.source.d > 4;
             CREATE VIEW second_applied AS MERGE INTO nk2 AS target USING kept AS source ON target.k = source.k
               WHEN MATCHED AND source.d <> 0 AND 100 / source.d > 10 THEN UPDATE SET v = source.v
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, source.v)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out3 SELECT r.source.k, r.action, r.new.v FROM second_applied r;"
        )
    }

    #[tokio::test]
    async fn guarded_expressions_give_the_result_of_one_row_at_a_time_in_waves() {
        let failed = assert_waves_equal_one_row_at_a_time(
            NUMS_TABLES,
            &guarded_chain("source.d <> 0 AND 100 / source.d > 3"),
            random_nums,
            nums_tables,
            50,
        )
        .await;
        assert_eq!(failed, 0);
    }

    /// Where an expression does divide by zero in a row-by-row run, the wave run fails
    /// on the same batch, with the same error, after the same writes.
    #[tokio::test]
    async fn an_expression_that_fails_row_by_row_fails_the_same_way_in_waves() {
        let failed = assert_waves_equal_one_row_at_a_time(
            NUMS_TABLES,
            &guarded_chain("100 / source.d > 3"),
            random_nums,
            nums_tables,
            0,
        )
        .await;
        assert!(failed > 0);
    }

    /// A condition that guards its own division: row by row the division never runs for
    /// d = 0, and a batch must not fail because DataFusion evaluates the right side of an
    /// AND on rows the left side rejects.
    #[tokio::test]
    async fn a_self_guarding_condition_does_not_fail_in_a_wave() {
        let query = "CREATE VIEW applied AS MERGE INTO nk AS target USING nums AS source ON target.k = source.k
               WHEN MATCHED AND source.d <> 0 AND 100 / source.d > 3 THEN UPDATE SET v = 'big'
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out3 SELECT r.source.k, r.action, r.new.v FROM applied r;";
        let (mut by_waves, mut by_rows) = (build_in(NUMS_TABLES, query).await, build_in(NUMS_TABLES, query).await);
        assert_eq!(by_waves.stage0().waves.len(), 1);
        by_rows.clear_waves();
        let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (mut store_a, mut store_b) = (
            StateStore::open(dir_a.path()).unwrap(),
            StateStore::open(dir_b.path()).unwrap(),
        );
        for batch in [vec![(1, 5), (2, 5)], vec![(1, 0), (2, 5)]] {
            let a = by_waves.process(nums(&batch), &mut store_a).unwrap();
            let b = by_rows.process(nums(&batch), &mut store_b).unwrap();
            assert_eq!(rows_of(&a), rows_of(&b));
        }
    }

    #[tokio::test]
    async fn a_chain_whose_key_is_a_looked_up_value_runs_row_by_row() {
        // The first MERGE's key comes from the lookup of the table the second MERGE
        // writes (and the lookup is in the same segment as the MERGE), so which keys a
        // row touches is not known before the chain runs.
        let mut chain = build(
            "CREATE VIEW looked AS SELECT o.k, o.v, o.op, kv2.v AS prior FROM ops o LEFT JOIN kv2 ON kv2.k = o.k;
             CREATE VIEW first_applied AS MERGE INTO kv AS target USING looked AS source
               ON target.k = COALESCE(source.prior, source.k)
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (COALESCE(source.prior, source.k), 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             CREATE VIEW decided AS SELECT r.source.k AS k, r.source.prior AS prior FROM first_applied r;
             CREATE VIEW second_applied AS MERGE INTO kv2 AS target USING decided AS source ON target.k = source.k
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, source.k || '!')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.action, r.source.prior, r.new.v FROM second_applied r;",
        )
        .await;
        assert!(chain.stage_ref().waves.is_empty());
        let input = events_of(&[("a", Some("x"), "ins"), ("a", Some("y"), "ins"), ("b", None, "ins")]);
        let first = (0..chain.stage_ref().ops.len())
            .find(|&i| chain.stage_ref().ops[i].row_wise())
            .unwrap();
        assert_eq!(chain.stage_ref().waves_of(first, &input), vec![0..1, 1..2, 2..3]);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let out = chain.process(input, &mut store).unwrap();
        // The second row sees the row the first wrote: its prior value is 'a!'.
        let priors = out[0].batch.column(2).as_string_view();
        assert_eq!(
            (0..3)
                .map(|i| if priors.is_null(i) { "NULL" } else { priors.value(i) })
                .collect::<Vec<_>>(),
            ["NULL", "a!", "NULL"]
        );
    }

    #[tokio::test]
    async fn a_key_that_is_a_row_an_earlier_merge_of_the_chain_returned_runs_row_by_row() {
        // The lookup of kv2 keeps both MERGEs in one segment; the second key is the first
        // MERGE's new row.
        let chain = build(
            "CREATE VIEW looked AS SELECT o.k, o.v, o.op, kv2.v AS prior FROM ops o LEFT JOIN kv2 ON kv2.k = o.k;
             CREATE VIEW first_applied AS MERGE INTO kv AS target USING looked AS source ON target.k = source.k
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, source.k || '!')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             CREATE VIEW decided AS SELECT r.source.k AS k, r.new.v AS stored, r.source.prior AS prior FROM first_applied r;
             CREATE VIEW second_applied AS MERGE INTO kv2 AS target USING decided AS source ON target.k = source.stored
               WHEN NOT MATCHED AND source.stored IS NOT NULL THEN INSERT (k, v) VALUES (source.stored, source.k)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.action, r.source.prior, r.new.v FROM second_applied r;",
        )
        .await;
        assert!(chain.stage_ref().waves.is_empty());
    }

    /// The rows a window emits when the watermark closes it go through a MERGE chain
    /// in waves too, and match one row at a time.
    #[tokio::test]
    async fn rows_a_window_emits_run_through_a_merge_chain_in_waves() {
        let query = "CREATE VIEW w AS SELECT e.k AS k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n FROM evt e GROUP BY e.k, w;
             CREATE VIEW looked AS SELECT x.k, x.n, x.w, m.v AS prior FROM w x LEFT JOIN nk2 m ON m.k = x.k;
             CREATE VIEW applied AS MERGE INTO nk AS target USING looked AS source ON target.k = source.k
               WHEN MATCHED THEN UPDATE SET v = CAST(source.n AS STRING), seen = source.w.end
               WHEN NOT MATCHED THEN INSERT (k, v, seen) VALUES (source.k, CAST(source.n AS STRING), source.w.end)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             CREATE VIEW kept AS SELECT r.source.k AS k, r.new.v AS v, r.new.seen AS seen FROM applied r;
             CREATE VIEW second_applied AS MERGE INTO nk2 AS target USING kept AS source ON target.k = source.k
               WHEN MATCHED THEN UPDATE SET v = source.v
               WHEN NOT MATCHED THEN INSERT (k, v, seen) VALUES (source.k, source.v, source.seen)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out2 SELECT r.source.k, r.action, r.new.v, r.new.seen FROM second_applied r;";
        let (mut by_waves, mut by_rows) = (build_in(TIMED_TABLES, query).await, build_in(TIMED_TABLES, query).await);
        assert_eq!(by_waves.stage0().waves.len(), 1);
        by_rows.clear_waves();
        let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (mut store_a, mut store_b) = (
            StateStore::open(dir_a.path()).unwrap(),
            StateStore::open(dir_b.path()).unwrap(),
        );
        let mut rng = Random(7);
        let mut emitted = 0;
        for step in 0..60 {
            // Event times advance, so windows close and are emitted into the chain.
            let mut input = random_timed_events(&mut rng, 40, 5);
            let base = 1_000 * step;
            let times: Vec<i64> = (0..40).map(|i| base + i * 40).collect();
            input.times = Some(Int64Array::from(times.clone()));
            input.watermarks = Some(Int64Array::from(
                std::iter::once(i64::MIN)
                    .chain(times.iter().copied())
                    .take(40)
                    .map(|w| w.max(base - 1))
                    .collect::<Vec<_>>(),
            ));
            let a = by_waves.process(input.clone(), &mut store_a).unwrap();
            let b = by_rows.process(input, &mut store_b).unwrap();
            emitted += a.iter().map(|c| c.batch.num_rows()).sum::<usize>();
            assert_eq!(rows_of(&a), rows_of(&b), "step {step}");
            assert_eq!(timed_tables(&store_a, 5), timed_tables(&store_b, 5), "step {step}");
        }
        assert!(emitted > 20, "{emitted} rows came out of the windows");
    }

    #[tokio::test]
    async fn a_chain_with_an_unnest_between_its_stateful_operators_runs_row_by_row() {
        // The lookup and the last MERGE share kv2, so lookup, UNNEST and both MERGEs are one
        // segment. Both MERGE keys are columns that pass the UNNEST unchanged, so it alone
        // keeps the segment out of waves.
        let tables = "
            CREATE TABLE lists (k STRING NOT NULL, tags ARRAY<STRING>)
              WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
            CREATE TABLE out (k STRING, a STRING, b STRING, c STRING)
              WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
            CREATE STATE TABLE kv (k STRING, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
            CREATE STATE TABLE kv2 (k STRING, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        ";
        let chain = build_in(
            tables,
            "CREATE VIEW looked AS SELECT l.k, l.tags, p.v AS prior FROM lists l LEFT JOIN kv2 p ON p.k = l.k;
             CREATE VIEW expanded AS SELECT k, prior, unnest(tags) AS tag FROM looked;
             CREATE VIEW first_applied AS MERGE INTO kv AS target USING expanded AS source ON target.k = source.k
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, source.tag)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             CREATE VIEW decided AS SELECT r.source.k AS k, r.source.tag AS tag FROM first_applied r;
             CREATE VIEW second_applied AS MERGE INTO kv2 AS target USING decided AS source ON target.k = source.k
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, source.tag)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.action, r.source.tag, r.new.v FROM second_applied r;",
        )
        .await;
        assert!(chain.stage_ref().ops.iter().any(|op| matches!(op, Op::Unnest(_))));
        let (_, segments) = shape(&chain);
        assert_eq!(segments.len(), 1, "{segments:?}");
        assert!(chain.stage_ref().waves.is_empty());
    }

    #[tokio::test]
    async fn a_key_computed_in_a_projection_between_the_operators_runs_row_by_row() {
        // The lookup of kv2 keeps both MERGEs in one segment; the second key is computed by
        // a projection between them, so it is not one of the segment's input columns.
        let chain = build(
            "CREATE VIEW looked AS SELECT o.k, o.v, o.op, kv2.v AS prior FROM ops o LEFT JOIN kv2 ON kv2.k = o.k;
             CREATE VIEW first_applied AS MERGE INTO kv AS target USING looked AS source ON target.k = source.k
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             CREATE VIEW decided AS SELECT r.source.k AS k, UPPER(r.source.k) AS uk FROM first_applied r;
             CREATE VIEW second_applied AS MERGE INTO kv2 AS target USING decided AS source ON target.k = source.uk
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.uk, source.k)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM second_applied r;",
        )
        .await;
        assert!(chain.stage_ref().waves.is_empty());
    }

    #[tokio::test]
    async fn a_key_from_a_projection_or_a_function_of_the_input_runs_in_waves() {
        for key in ["source.k", "UPPER(source.k)", "source.k || source.op"] {
            let chain = build(&format!(
                "CREATE VIEW applied AS MERGE INTO kv AS target USING ops AS source ON target.k = {key}
                   WHEN NOT MATCHED THEN INSERT (k, v) VALUES ({key}, 'x')
                   RETURNING source AS source, old AS old, new AS new, action AS action;
                 INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM applied r;"
            ))
            .await;
            assert_eq!(chain.stage_ref().waves.len(), 1, "{key}");
        }
        // A volatile function is not the same value twice.
        let volatile = build(
            "CREATE VIEW applied AS MERGE INTO kv AS target USING ops AS source ON target.k = uuid()
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (uuid(), 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM applied r;",
        )
        .await;
        assert!(volatile.stage_ref().waves.is_empty());
    }

    #[tokio::test]
    async fn arcstreams_identity_job_runs_in_waves() {
        let job = crate::plan(include_str!("../examples/arcstream/identity.sql"))
            .await
            .unwrap();
        let insert = &job.inserts[0];
        let (pipeline, _) =
            Pipeline::build(&job.context.state(), &job, &insert.plan, &job.tables[&insert.sink]).unwrap();
        let (_, segments) = shape(&pipeline);
        assert_eq!(segments.len(), 1, "{segments:?}");
        assert_eq!(
            pipeline.stage_ref().waves.keys().copied().collect::<Vec<_>>(),
            [segments[0].0]
        );
        // Both MERGEs and the lookup of the table the second writes.
        assert_eq!(pipeline.stage_ref().waves[&segments[0].0].keys.len(), 3);
    }

    /// A calendar GROUP BY per user, on tumbling-free keys: the query idle-key tests use.
    const CALENDAR: &str = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json',
                 'properties.bootstrap.servers' = 'x');
         CREATE TABLE out (k STRING, today BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json',
                 'properties.bootstrap.servers' = 'x');";
    const TODAY: &str = "INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE())
             FROM events GROUP BY k;";
    /// 2026-12-10 00:00 UTC.
    const DAY0: i64 = 1_796_860_800_000;
    const ONE_DAY: i64 = 24 * 3_600_000;

    fn checkpoint(pipeline: &mut Pipeline, store: &mut StateStore) {
        let meta = pipeline.snapshot(store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }

    /// What is left of a list cut inside a row-wise segment resumes inside it, so the
    /// operators after the `UNNEST` take it a piece at a time.
    #[tokio::test]
    async fn the_rest_of_a_list_runs_through_its_segment_a_piece_at_a_time() {
        const EVENTS: &str = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (id STRING)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');";
        const QUERY: &str = "CREATE STATE TABLE seen (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
             CREATE VIEW first AS MERGE INTO seen AS t USING events AS s ON t.k = s.k
               WHEN MATCHED THEN UPDATE SET v = s.v
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)
               RETURNING source AS source;
             CREATE VIEW u AS SELECT f.source.k AS k, UNNEST(range(0, f.source.v)) AS x FROM first f;
             INSERT INTO out SELECT CONCAT(u.k, '-', CAST(u.x AS STRING)) FROM u LEFT JOIN seen t ON t.k = u.k;";
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut segments = build_in(EVENTS, QUERY).await.into_segments();
        let mut after = segments.pop().expect("two segments");
        let mut source = segments.pop().expect("two segments");
        let elements = 2 * SLICE_ROWS + 5_000;
        let rows = event_rows(&[("a", elements as i64, DAY0), ("b", elements as i64, DAY0)]);
        source.receive(Msg::Rows(rows), &mut store).unwrap();
        let mut message = source.take_exported().pop().expect("one message");
        let mut written = 0;
        loop {
            written += chunk_text(&after.receive(message, &mut store).unwrap()).len();
            let Some(stopped) = after.take_stopped() else { break };
            message = Msg::Resume(stopped.parts);
        }
        assert_eq!(written, 2 * elements);
        // Three pieces of each of the two lists.
        assert_eq!(after.stage_ref().lookup_runs.get(), 6);
    }

    /// A window after an `UNNEST` in one stage stops the batch several times inside one
    /// piece of the `UNNEST`'s rows, each stop leaving the rest of the piece and then the
    /// rest of the `UNNEST` to run. A restart at every stop writes the same rows in the same
    /// order as a run that never stops.
    #[tokio::test]
    async fn a_window_stopping_inside_an_unnest_s_piece_resumes_in_order_after_a_restart() {
        const EVENTS: &str = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (id STRING, n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');";
        const QUERY: &str = "CREATE STATE TABLE seen (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
             CREATE VIEW first AS MERGE INTO seen AS t USING events AS s ON t.k = s.k
               WHEN MATCHED THEN UPDATE SET v = s.v
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)
               RETURNING source AS source;
             CREATE VIEW u AS SELECT f.source.k AS k, UNNEST(range(0, f.source.v)) AS x FROM first f;
             CREATE VIEW l AS SELECT CONCAT(u.k, '-', CAST(u.x AS STRING)) AS id FROM u;
             CREATE VIEW w AS SELECT id, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n FROM l GROUP BY id, w;
             INSERT INTO out SELECT w.id, w.n FROM w LEFT JOIN seen t ON t.k = w.id;";
        // Each list's row raises the watermark past the windows of the list before it.
        let names: Vec<String> = (0..40).map(|i| format!("k{i:02}")).collect();
        let input: Vec<(&str, i64, i64)> = names
            .iter()
            .enumerate()
            .map(|(i, k)| (k.as_str(), 600, DAY0 + i as i64 * 1_000))
            .collect();
        let rows = || {
            let mut rows = event_rows(&input);
            rows.watermarks = rows.times.clone();
            rows
        };

        // The stage that the `UNNEST` and the window share, and the rows the source's stage
        // sends it for `input`.
        async fn stage(input: Rows, store: &mut StateStore) -> (Pipeline, Msg) {
            let mut segments = build_in(EVENTS, QUERY).await.into_segments();
            assert_eq!(segments.len(), 2, "the source's stage and the one after it");
            let after = segments.pop().expect("two segments");
            let mut source = segments.pop().expect("two segments");
            source.receive(Msg::Rows(input), store).unwrap();
            let mut sent = source.take_exported();
            assert_eq!(sent.len(), 1);
            (after, sent.pop().expect("one message"))
        }

        // The rows written, the stops that left two parts, and those among them that
        // stopped again in the piece the stop before it was in.
        async fn run(input: Rows, chunk: usize, restart: bool) -> (Vec<String>, usize, usize) {
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let (mut pipeline, first) = stage(input, &mut store).await;
            pipeline.set_chunk_keys(chunk);
            let mut out = Vec::new();
            let (mut nested, mut again) = (0, 0);
            let mut rest_before = None;
            let mut next = Some(first);
            while let Some(message) = next.take() {
                out.extend(chunk_text(&pipeline.receive(message, &mut store).unwrap()));
                let Some(stopped) = pipeline.take_stopped() else {
                    break;
                };
                if stopped.parts.len() == 2 {
                    nested += 1;
                    let rest = stopped.parts[1].rows.batch.clone();
                    again += usize::from(rest_before.as_ref() == Some(&rest));
                    rest_before = Some(rest);
                }
                let mut message = Msg::Resume(stopped.parts);
                if let Some(watermark) = stopped.watermark {
                    let mut step = pipeline.advance(watermark, &mut store).unwrap();
                    while let Some(chunk) = step.chunk().unwrap() {
                        out.extend(chunk_text(&chunk));
                    }
                }
                if restart {
                    let stored = crate::runtime::stash::encode(&message).unwrap();
                    checkpoint(&mut pipeline, &mut store);
                    drop(pipeline);
                    drop(store);
                    store = StateStore::open(dir.path()).unwrap();
                    pipeline = build_in(EVENTS, QUERY).await.into_segments().remove(1);
                    pipeline.set_chunk_keys(chunk);
                    pipeline.restore(&store).unwrap();
                    message = crate::runtime::stash::decode(&stored).unwrap();
                }
                next = Some(message);
            }
            let mut step = pipeline.advance(i64::MAX, &mut store).unwrap();
            while let Some(chunk) = step.chunk().unwrap() {
                out.extend(chunk_text(&chunk));
            }
            (out, nested, again)
        }

        let (want, stops, _) = run(rows(), 1_000_000, false).await;
        assert_eq!((want.len(), stops), (40 * 600, 0));
        for restart in [false, true] {
            let (got, nested, again) = run(rows(), 100, restart).await;
            assert!(
                nested >= 3 && again >= 2,
                "{nested} stops with two parts, {again} of them again"
            );
            assert_eq!(got, want, "restart: {restart}");
        }
    }

    /// A chunk never takes more timers than its limit: for every window of one key, and for
    /// a step whose result key the due rows do not give. The last row of each key is the
    /// one a step taken whole writes.
    #[tokio::test]
    async fn a_chunk_takes_at_most_its_limit_of_one_huge_key_or_of_a_one_batch_step() {
        const KEYS: usize = 500;
        const CHUNK: usize = 20;
        const TABLES: &str = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');";
        let one_key = "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n
                 FROM events GROUP BY k, w;
             INSERT INTO out SELECT k, SUM(n) FROM w GROUP BY k;";
        let one_batch = "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n
                 FROM events GROUP BY k, w;
             CREATE VIEW f AS SELECT k, n FROM w WHERE n > 0;
             INSERT INTO out SELECT SUBSTR(k, 1, 2), SUM(n) FROM f GROUP BY SUBSTR(k, 1, 2);";
        let keys: Vec<String> = (0..KEYS).map(|i| format!("x{}-{i}", i % 3)).collect();
        for (query, input) in [
            (
                one_key,
                (0..KEYS).map(|i| ("g", 1, DAY0 + i as i64 * 1_000)).collect::<Vec<_>>(),
            ),
            (
                one_batch,
                keys.iter()
                    .enumerate()
                    .map(|(i, k)| (k.as_str(), 1, DAY0 + i as i64 * 1_000))
                    .collect(),
            ),
        ] {
            let mut runs = Vec::new();
            for chunk in [1_000_000, CHUNK] {
                let dir = tempfile::tempdir().unwrap();
                let mut store = StateStore::open(dir.path()).unwrap();
                let mut pipeline = build_in(TABLES, query).await;
                pipeline.set_chunk_keys(chunk);
                pipeline.process(event_rows(&input), &mut store).unwrap();
                let chunks = step_chunks(&mut pipeline, &mut store, i64::MAX, None);
                runs.push((chunks, pipeline.largest_step_batch()));
            }
            let (whole, chunked) = (&runs[0], &runs[1]);
            assert!(whole.1 >= KEYS, "a step taken whole held {} rows", whole.1);
            assert!(chunked.1 <= CHUNK, "a chunk held {} rows", chunked.1);
            assert_eq!(last_of_each(chunked.0.concat()), last_of_each(whole.0.concat()));
        }
    }

    /// A query has to be valid for every intermediate total: the totals a step has written
    /// so far depend on where its chunks end. Dividing by a sum fails where a chunk ends on
    /// a total of zero, though the final total is not zero.
    #[tokio::test]
    async fn an_expression_is_judged_on_each_intermediate_total() {
        const TABLES: &str = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (k STRING, x BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');";
        const QUERY: &str = "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, SUM(v) AS n
                 FROM events GROUP BY k, w;
             CREATE VIEW q AS SELECT k, SUM(n) AS s FROM w GROUP BY k;
             INSERT INTO out SELECT k, 100 / s FROM q;";
        for (chunk, want) in [(3, Some("g|20")), (2, None)] {
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let mut pipeline = build_in(TABLES, QUERY).await;
            pipeline.set_chunk_keys(chunk);
            // Three windows, whose first two totals cancel out.
            let input = [("g", 1, DAY0), ("g", -1, DAY0 + 1_000), ("g", 5, DAY0 + 2_000)];
            pipeline.process(event_rows(&input), &mut store).unwrap();
            let mut step = pipeline.advance(i64::MAX, &mut store).unwrap();
            let got = step.chunk().map(|chunk| chunk_text(&chunk.expect("a chunk")));
            match want {
                Some(want) => assert_eq!(got.unwrap(), [want]),
                None => assert!(got.unwrap_err().to_string().contains("Divide by zero")),
            }
        }
    }

    /// A batch stops at a close once its `UNNEST`s have made a piece's worth of rows, and
    /// not before: closes whose lists are small run within the batch.
    #[tokio::test]
    async fn a_batch_stops_at_a_close_once_its_unnests_have_made_a_piece() {
        const EVENTS: &str = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (id STRING)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');";
        const QUERY: &str = "CREATE STATE TABLE seen (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
             CREATE VIEW first AS MERGE INTO seen AS t USING events AS s ON t.k = s.k
               WHEN MATCHED THEN UPDATE SET v = s.v
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)
               RETURNING source AS source;
             CREATE VIEW w AS SELECT f.source.k AS k, TUMBLE(INTERVAL '1' SECOND) AS w, MAX(f.source.v) AS n
               FROM first f GROUP BY f.source.k, w;
             CREATE VIEW u AS SELECT k, UNNEST(range(0, n)) AS x FROM w;
             INSERT INTO out SELECT CONCAT(u.k, '-', CAST(u.x AS STRING)) FROM u LEFT JOIN seen t ON t.k = u.k;";
        // Each row closes the window of the one before it, in the middle of the batch.
        for (lists, want) in [(3, 0), (13, 3)] {
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let mut segments = build_in(EVENTS, QUERY).await.into_segments();
            let mut after = segments.pop().expect("two segments");
            let mut source = segments.pop().expect("two segments");
            let names: Vec<String> = (0..lists).map(|i| format!("k{i:02}")).collect();
            let input: Vec<(&str, i64, i64)> = names
                .iter()
                .enumerate()
                .map(|(i, k)| (k.as_str(), 4_000, DAY0 + i as i64 * 1_000))
                .collect();
            let mut rows = event_rows(&input);
            rows.watermarks = rows.times.clone();
            source.receive(Msg::Rows(rows), &mut store).unwrap();
            let mut message = source.take_exported().pop().expect("one message");
            let mut stops = 0;
            loop {
                after.receive(message, &mut store).unwrap();
                let Some(stopped) = after.take_stopped() else { break };
                stops += 1;
                assert!(stopped.first.is_empty(), "no list is cut");
                let mut step = after.advance(stopped.watermark.expect("a close"), &mut store).unwrap();
                while step.chunk().unwrap().is_some() {}
                message = Msg::Resume(stopped.parts);
            }
            assert_eq!(stops, want, "{lists} lists");
        }
    }

    /// With no lookup or MERGE after the window, a batch's closes are merged and run
    /// together, and their `UNNEST` can stop inside them: at the batch's end, or before a
    /// close of more windows than a chunk. The rows, their order and the late rows are those
    /// of a run that never stops, with a restart at every stop.
    #[tokio::test]
    async fn a_stop_inside_merged_closes_resumes_with_the_unstopped_run_s_rows() {
        const EVENTS: &str = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (id STRING, n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');";
        const SINK: &str = "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, MAX(v) AS n
                 FROM events GROUP BY k, w;
             CREATE VIEW u AS SELECT k, UNNEST(range(0, n)) AS x FROM w;
             INSERT INTO out SELECT CONCAT(k, '-', CAST(x AS STRING)), x FROM u;";
        const GROUPED: &str = "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, MAX(v) AS n
                 FROM events GROUP BY k, w;
             CREATE VIEW u AS SELECT k, w, UNNEST(range(0, n)) AS x FROM w;
             CREATE VIEW g AS SELECT k, w, COUNT(*) AS n FROM u GROUP BY k, w;
             INSERT INTO out SELECT k, n FROM g;";
        // One long list a second, two that one row closes together, a late row, and one
        // whose window the batch leaves open.
        let input: [(&str, i64, i64); 7] = [
            ("a", 15_000, DAY0),
            ("b", 12_000, DAY0 + 1_000),
            ("c", 3, DAY0 + 1_000),
            ("d", 25_000, DAY0 + 2_000),
            ("late", 9, DAY0),
            ("e", 11_000, DAY0 + 4_000),
            ("f", 2, DAY0 + 5_000),
        ];
        let rows = || {
            let mut rows = event_rows(&input);
            let mut seen = i64::MIN;
            let watermarks: Vec<i64> = input
                .iter()
                .map(|row| {
                    seen = seen.max(row.2);
                    seen
                })
                .collect();
            rows.watermarks = Some(Int64Array::from(watermarks));
            rows
        };

        for query in [SINK, GROUPED] {
            // The reference: the whole pipeline, which nothing stops.
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let mut whole = build_in(EVENTS, query).await;
            let mut want = chunk_text(&whole.process(rows(), &mut store).unwrap());
            let mut step = whole.advance(i64::MAX, &mut store).unwrap();
            while let Some(chunk) = step.chunk().unwrap() {
                want.extend(chunk_text(&chunk));
            }
            let late = whole.late_rows();
            assert_eq!(late, 1);

            for (chunk, restart) in [(1, false), (1, true), (STEP_CHUNK_KEYS, false), (STEP_CHUNK_KEYS, true)] {
                let what = format!("chunks of {chunk}, restart: {restart}, {query}");
                let dir = tempfile::tempdir().unwrap();
                let mut store = StateStore::open(dir.path()).unwrap();
                let mut segments = build_in(EVENTS, query).await.into_segments();
                let mut source = segments.remove(0);
                source.receive(Msg::Rows(rows()), &mut store).unwrap();
                let mut next = source.take_exported().pop();
                segments.iter_mut().for_each(|s| s.set_chunk_keys(chunk));
                let mut got = Vec::new();
                let (mut within, mut stopped_late) = (0, 0);
                // What the first stage sends goes through those after it.
                fn onward(segments: &mut [Pipeline], sent: Vec<Msg>, store: &mut StateStore, got: &mut Vec<String>) {
                    let Some((then, rest)) = segments.split_first_mut() else {
                        return;
                    };
                    for message in sent {
                        got.extend(chunk_text(&then.receive(message, store).unwrap()));
                        onward(rest, then.take_exported(), store, got);
                    }
                }
                while let Some(message) = next.take() {
                    let (first, rest) = segments.split_first_mut().expect("a stage");
                    got.extend(chunk_text(&first.receive(message, &mut store).unwrap()));
                    onward(rest, first.take_exported(), &mut store, &mut got);
                    let Some(stopped) = first.take_stopped() else { break };
                    within += usize::from(!stopped.first.is_empty());
                    let watermark = stopped.watermark;
                    stopped_late += usize::from(watermark.is_some());
                    if !stopped.first.is_empty() {
                        first.restore_step_rest(stopped.first);
                    }
                    let mut message = (!stopped.parts.is_empty()).then_some(Msg::Resume(stopped.parts));
                    if let Some(watermark) = watermark {
                        let mut step = first.advance(watermark, &mut store).unwrap();
                        while let Some(chunk) = step.chunk().unwrap() {
                            got.extend(chunk_text(&chunk));
                        }
                        drop(step);
                        onward(rest, first.take_exported(), &mut store, &mut got);
                    }
                    if restart {
                        let stored = message.as_ref().map(|m| crate::runtime::stash::encode(m).unwrap());
                        let mut meta = Vec::new();
                        for segment in &mut segments {
                            meta.extend(segment.snapshot(&mut store).unwrap());
                        }
                        store.checkpoint(&Default::default(), &meta).unwrap();
                        drop(segments);
                        drop(store);
                        store = StateStore::open(dir.path()).unwrap();
                        segments = build_in(EVENTS, query).await.into_segments();
                        segments.remove(0);
                        for segment in &mut segments {
                            segment.set_chunk_keys(chunk);
                            segment.restore(&store).unwrap();
                        }
                        message = stored.map(|bytes| crate::runtime::stash::decode(&bytes).unwrap());
                    }
                    next = message;
                }
                let (first, rest) = segments.split_first_mut().expect("a stage");
                let mut step = first.advance(i64::MAX, &mut store).unwrap();
                while let Some(chunk) = step.chunk().unwrap() {
                    got.extend(chunk_text(&chunk));
                }
                drop(step);
                onward(rest, first.take_exported(), &mut store, &mut got);
                assert!(within > 0 && stopped_late > 0, "{what}: {within} stops inside a close");
                assert_eq!(got.len(), want.len(), "{what}");
                assert_eq!(got, want, "{what}");
            }
        }
    }

    /// A MERGE removes nothing, so where a `HAVING` turns false as a total grows, the row
    /// of a partial total stays: after a step cut into pieces as after two steps, though one
    /// step of the whole writes no row.
    #[tokio::test]
    async fn a_merge_keeps_the_row_of_a_partial_total_that_a_having_later_drops() {
        const TABLES: &str = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (k STRING, v BIGINT)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');";
        const QUERY: &str = "CREATE STATE TABLE totals (k STRING, v BIGINT, PRIMARY KEY (k)) PARTITION BY k;
             CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, SUM(v) AS n FROM events GROUP BY k, w;
             CREATE VIEW r AS SELECT k, SUM(n) AS s FROM w GROUP BY k HAVING SUM(n) < 3;
             CREATE VIEW m AS MERGE INTO totals AS t USING r AS s ON t.k = s.k
               WHEN MATCHED THEN UPDATE SET v = s.s
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.s)
               RETURNING source AS source;
             INSERT INTO out SELECT m.source.k, m.source.s FROM m;";
        // Five windows of one: a total of 2 satisfies the HAVING, the final 5 does not.
        let input: Vec<(&str, i64, i64)> = (0..5).map(|i| ("g", 1, DAY0 + i * 1_000)).collect();
        for (chunk, steps, kept) in [
            (STEP_CHUNK_KEYS, vec![i64::MAX], None),
            (2, vec![i64::MAX], Some("g|2")),
            (STEP_CHUNK_KEYS, vec![DAY0 + 2_000, i64::MAX], Some("g|2")),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let mut pipeline = build_in(TABLES, QUERY).await;
            pipeline.set_chunk_keys(chunk);
            pipeline.process(event_rows(&input), &mut store).unwrap();
            let mut written = Vec::new();
            for watermark in &steps {
                let mut step = pipeline.advance(*watermark, &mut store).unwrap();
                while let Some(changes) = step.chunk().unwrap() {
                    written.extend(chunk_text(&changes));
                }
            }
            let what = format!("chunks of {chunk}, {} steps", steps.len());
            assert_eq!(written.last().map(String::as_str), kept, "{what}");
            checkpoint(&mut pipeline, &mut store);
            let rows = store.scan("totals").unwrap();
            assert_eq!(rows.len(), usize::from(kept.is_some()), "{what}");
        }
    }

    /// Process `keys` keys of `events`-shaped rows, 10,000 to a batch and a checkpoint.
    fn fill(pipeline: &mut Pipeline, store: &mut StateStore, keys: usize) {
        for from in (0..keys).step_by(10_000) {
            let names: Vec<String> = (from..keys.min(from + 10_000)).map(|k| format!("k{k}")).collect();
            let rows: Vec<(&str, i64, i64)> = names.iter().map(|k| (k.as_str(), 1, DAY0 + 1)).collect();
            pipeline.process(event_rows(&rows), store).unwrap();
            checkpoint(pipeline, store);
        }
    }

    /// Keys that wait for a later time cost no memory: what is held is the timer buffer and
    /// the cache, at any number of keys, and a restart reads only to fill that buffer.
    #[tokio::test]
    async fn idle_keys_cost_no_memory_and_a_restore_reads_only_the_timer_buffer() {
        const CACHE: usize = 1_000;
        let mut restore_reads = Vec::new();
        for keys in [100_000, 1_000_000] {
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let mut pipeline = build_in(CALENDAR, TODAY).await;
            pipeline.set_group_cache(CACHE);
            fill(&mut pipeline, &mut store, keys);
            assert!(pipeline.groups_in_memory() <= CACHE, "{keys} keys");
            drop(pipeline);
            drop(store);

            let store = StateStore::open(dir.path()).unwrap();
            let mut again = build_in(CALENDAR, TODAY).await;
            again.set_group_cache(CACHE);
            let before = store.committed_reads();
            again.restore(&store).unwrap();
            restore_reads.push(store.committed_reads() - before);
            assert_eq!(again.groups_in_memory(), 0, "{keys} keys: a restore loads no group");
            let i = again
                .stage_ref()
                .ops
                .iter()
                .position(|op| matches!(op, Op::Group(_)))
                .unwrap();
            let Op::Group(group) = again.op_mut(i) else {
                unreachable!()
            };
            assert_eq!(group.timers_buffered(), crate::timers::BUFFERED, "{keys} keys");
        }
        assert_eq!(
            restore_reads[0], restore_reads[1],
            "a restore's reads do not grow with the keys"
        );
        assert!(restore_reads[0] <= RESTORE_READS, "{}", restore_reads[0]);
    }

    /// One read per timer block, and the few that are not of timers.
    const RESTORE_READS: u64 = crate::timers::BLOCKS as u64 + 8;

    /// A key with many windows due is read once, not once for each of them, whether the
    /// step takes its windows as they come or sorts them by another key first: a key's
    /// windows are one row, and copying it for each would take memory by their square.
    #[tokio::test]
    async fn a_key_with_many_windows_due_is_read_once() {
        const WINDOWS: usize = 3_000;
        let tables = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts - INTERVAL '2' HOUR)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');";
        let view = "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n
             FROM events GROUP BY k, w;";
        let direct = "CREATE TABLE out (k STRING, n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');
             INSERT INTO out SELECT k, n FROM w;";
        let sorted = "CREATE TABLE out (n BIGINT, c BIGINT, PRIMARY KEY (n) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');
             INSERT INTO out SELECT n, COUNT(*) FROM w GROUP BY n;";
        for (path, insert) in [("direct", direct), ("sorted", sorted)] {
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let insert = format!("{view}{insert}");
            let mut pipeline = build_in(tables, &insert).await;
            let rows: Vec<(&str, i64, i64)> = (0..WINDOWS as i64).map(|i| ("a", 1, DAY0 + i * 1_000)).collect();
            pipeline.process(event_rows(&rows), &mut store).unwrap();
            checkpoint(&mut pipeline, &mut store);
            drop(pipeline);
            let mut again = build_in(tables, &insert).await;
            again.restore(&store).unwrap();
            let before = store.ranged_rows_asked();
            let mut written = 0;
            let mut step = again.advance(DAY0 + ONE_DAY, &mut store).unwrap();
            while let Some(chunk) = step.chunk().unwrap() {
                written += chunk.iter().map(|c| c.batch.num_rows()).sum::<usize>();
            }
            assert!(written > 0, "{path}");
            let asked = store.ranged_rows_asked() - before;
            assert!(asked <= 2, "{path}: the key's row was asked for {asked} times");
        }
    }

    /// A session job reads its timers from the store only to fill its buffer again, not at
    /// each point where windows close.
    #[tokio::test]
    async fn a_session_job_reads_timers_from_the_store_only_to_refill_the_buffer() {
        const KEYS: usize = 4 * crate::timers::BUFFERED;
        const CLOSE_POINTS: i64 = 200;
        let tables = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (k STRING, n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');";
        let insert = "CREATE VIEW s AS SELECT k, SESSION(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n
             FROM events GROUP BY k, w;
             INSERT INTO out SELECT k, n FROM s;";
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut pipeline = build_in(tables, insert).await;
        // A key every millisecond, so the sessions end one after another.
        for from in (0..KEYS).step_by(10_000) {
            let names: Vec<String> = (from..from + 10_000).map(|k| format!("k{k}")).collect();
            let rows: Vec<(&str, i64, i64)> = (from..)
                .zip(&names)
                .map(|(i, k)| (k.as_str(), 1, DAY0 + i as i64))
                .collect();
            pipeline.process(event_rows(&rows), &mut store).unwrap();
            checkpoint(&mut pipeline, &mut store);
        }
        let mut closed = 0;
        for point in 1..=CLOSE_POINTS {
            let watermark = DAY0 + 60_000 + point * KEYS as i64 / CLOSE_POINTS;
            let mut step = pipeline.advance(watermark, &mut store).unwrap();
            while let Some(chunk) = step.chunk().unwrap() {
                closed += chunk.iter().map(|c| c.batch.num_rows()).sum::<usize>();
            }
        }
        assert_eq!(closed, KEYS);
        let i = pipeline
            .stage_ref()
            .ops
            .iter()
            .position(|op| matches!(op, Op::Window(_)))
            .unwrap();
        let Op::Window(window) = pipeline.op_mut(i) else {
            unreachable!()
        };
        // One refill for each buffer of timers, and a little over.
        let reads = window.closing.store_reads();
        assert!(
            (1..=8).contains(&reads),
            "{reads} reads of the stored timers at {CLOSE_POINTS} close points"
        );
    }

    /// Open windows are not loaded by a restore and are held only up to the cache.
    #[tokio::test]
    async fn open_windows_are_not_loaded_at_restore_and_memory_stays_within_the_cache() {
        const CACHE: usize = 100;
        const KEYS: usize = 20_000;
        let tables = "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (k STRING, n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json',
                     'properties.bootstrap.servers' = 'x');";
        let insert = "CREATE VIEW days AS SELECT k, TUMBLE(INTERVAL '1' DAY) AS w, COUNT(*) AS n
             FROM events GROUP BY k, w;
             INSERT INTO out SELECT k, n FROM days;";
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut pipeline = build_in(tables, insert).await;
        pipeline.set_group_cache(CACHE);
        fill(&mut pipeline, &mut store, KEYS);
        assert!(pipeline.groups_in_memory() <= CACHE);
        drop(pipeline);
        drop(store);

        let mut store = StateStore::open(dir.path()).unwrap();
        let mut again = build_in(tables, insert).await;
        again.set_group_cache(CACHE);
        let before = store.committed_reads();
        again.restore(&store).unwrap();
        assert!(
            store.committed_reads() - before <= RESTORE_READS,
            "one read per timer block"
        );
        assert_eq!(again.groups_in_memory(), 0, "a restore loads no window");

        // Closing them all: a chunk loads its own keys, and a closed window leaves memory.
        again.set_chunk_keys(1_000);
        let (mut rows, mut most) = (0, 0);
        let mut step = again.advance(DAY0 + 2 * ONE_DAY, &mut store).unwrap();
        while let Some(chunk) = step.chunk().unwrap() {
            rows += chunk.iter().map(|c| c.batch.num_rows()).sum::<usize>();
            most = most.max(step.groups_in_memory());
        }
        assert_eq!(rows, KEYS);
        assert!(most <= CACHE + 1_000, "{most} windows in memory");
    }

    /// Rows of each chunk of a step to `watermark`, as `user|total` text, and the step
    /// parked after `park_after` chunks and resumed.
    fn step_chunks(
        pipeline: &mut Pipeline,
        store: &mut StateStore,
        watermark: i64,
        park_after: Option<usize>,
    ) -> Vec<Vec<String>> {
        let mut chunks = Vec::new();
        let mut parked = false;
        loop {
            let mut step = pipeline.advance(watermark, store).unwrap();
            loop {
                let Some(chunk) = step.chunk().unwrap() else {
                    return chunks;
                };
                let rows = chunk_text(&chunk);
                if !rows.is_empty() {
                    chunks.push(rows);
                }
                if !parked && park_after == Some(chunks.len()) {
                    parked = true;
                    step.park().unwrap();
                    break;
                }
            }
        }
    }

    fn chunk_text(chunk: &[Changes]) -> Vec<String> {
        let options = datafusion::arrow::util::display::FormatOptions::default();
        chunk
            .iter()
            .flat_map(|change| {
                (0..change.batch.num_rows()).map(|row| {
                    change
                        .batch
                        .columns()
                        .iter()
                        .map(|column| {
                            datafusion::arrow::util::display::ArrayFormatter::try_new(column, &options)
                                .unwrap()
                                .value(row)
                                .to_string()
                        })
                        .collect::<Vec<_>>()
                        .join("|")
                })
            })
            .collect()
    }

    /// Each user's pages counted today, summed: the due keys are (user, page), and the
    /// result's key is the user, so a step sorts the due keys by user.
    const BY_USER: &str =
        "CREATE VIEW pages AS SELECT k, v, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n
             FROM events GROUP BY k, v;
         CREATE VIEW users AS SELECT k, SUM(n) AS today FROM pages GROUP BY k;
         INSERT INTO out SELECT k, today FROM users;";

    /// Seven users of twelve pages each, visited on the first day.
    async fn by_user(dir: &std::path::Path) -> (Pipeline, StateStore) {
        let mut store = StateStore::open(dir).unwrap();
        let mut pipeline = build_in(CALENDAR, BY_USER).await;
        let users: Vec<String> = (0..7).map(|u| format!("u{u}")).collect();
        let rows: Vec<(&str, i64, i64)> = users
            .iter()
            .flat_map(|u| (0..12).map(move |page| (u.as_str(), page, DAY0 + 1)))
            .collect();
        pipeline.process(event_rows(&rows), &mut store).unwrap();
        (pipeline, store)
    }

    fn all_zero() -> Vec<String> {
        (0..7).map(|u| format!("u{u}|0")).collect()
    }

    /// A result key whose due keys fit a chunk is in one chunk; one with more is split, a
    /// chunk's worth at a time. The last row of each key is the same either way.
    #[tokio::test]
    async fn a_result_key_is_split_only_where_its_due_keys_exceed_a_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let (mut whole, mut store) = by_user(dir.path()).await;
        let want: Vec<String> = step_chunks(&mut whole, &mut store, DAY0 + ONE_DAY, None).concat();
        assert_eq!(want, all_zero());

        // Twelve due keys a user: whole users to a chunk, and the same rows.
        for (keys, chunks_wanted) in [(12, 7), (13, 7), (25, 4), (84, 1)] {
            let dir = tempfile::tempdir().unwrap();
            let (mut pipeline, mut store) = by_user(dir.path()).await;
            pipeline.set_chunk_keys(keys);
            let chunks = step_chunks(&mut pipeline, &mut store, DAY0 + ONE_DAY, None);
            assert_eq!(chunks.len(), chunks_wanted, "{keys} keys a chunk");
            assert_eq!(chunks.concat(), want, "{keys} keys a chunk");
        }
        // Too many for a chunk: each user comes out in pieces of its own.
        for keys in [1, 2, 3, 5, 11] {
            let dir = tempfile::tempdir().unwrap();
            let (mut pipeline, mut store) = by_user(dir.path()).await;
            pipeline.set_chunk_keys(keys);
            let chunks = step_chunks(&mut pipeline, &mut store, DAY0 + ONE_DAY, None);
            assert_eq!(chunks.len(), 7 * 12_usize.div_ceil(keys), "{keys} keys a chunk");
            assert_eq!(last_of_each(chunks.concat()), want, "{keys} keys a chunk");
        }
    }

    /// The last row written for each key, in key order.
    fn last_of_each(rows: Vec<String>) -> Vec<String> {
        let last: BTreeMap<String, String> = rows
            .into_iter()
            .map(|row| (row.split('|').next().expect("a key").to_string(), row))
            .collect();
        last.into_values().collect()
    }

    /// A step parked between chunks, whether a chunk holds whole users or part of one,
    /// goes on to write what the unparked step writes.
    #[tokio::test]
    async fn a_parked_sorted_step_resumes_where_it_stopped() {
        for keys in [5, 12] {
            let dir = tempfile::tempdir().unwrap();
            let (mut unparked, mut store) = by_user(dir.path()).await;
            unparked.set_chunk_keys(keys);
            let want = step_chunks(&mut unparked, &mut store, DAY0 + ONE_DAY, None).concat();
            assert_eq!(last_of_each(want.clone()), all_zero());

            let dir = tempfile::tempdir().unwrap();
            let (mut pipeline, mut store) = by_user(dir.path()).await;
            pipeline.set_chunk_keys(keys);
            checkpoint(&mut pipeline, &mut store);
            let chunks = step_chunks(&mut pipeline, &mut store, DAY0 + ONE_DAY, Some(1));
            assert_eq!(chunks.concat(), want, "{keys} keys a chunk");
        }
    }

    /// The timer table alone says what is due: a crash between chunks, after a checkpoint,
    /// finds the rest of it, and nothing of the first chunk. So does one between two pieces
    /// of one user's due keys.
    #[tokio::test]
    async fn a_crash_between_sorted_chunks_recovers_from_the_timers() {
        for keys in [5, 12] {
            let dir = tempfile::tempdir().unwrap();
            let (mut uncrashed, mut store) = by_user(dir.path()).await;
            uncrashed.set_chunk_keys(keys);
            let want = step_chunks(&mut uncrashed, &mut store, DAY0 + ONE_DAY, None).concat();
            assert_eq!(last_of_each(want.clone()), all_zero());

            let dir = tempfile::tempdir().unwrap();
            let (mut pipeline, mut store) = by_user(dir.path()).await;
            pipeline.set_chunk_keys(keys);
            let mut got = {
                let mut step = pipeline.advance(DAY0 + ONE_DAY, &mut store).unwrap();
                let first = chunk_text(&step.chunk().unwrap().expect("a chunk"));
                step.park().unwrap();
                first
            };
            checkpoint(&mut pipeline, &mut store);
            drop(pipeline);
            drop(store);
            let mut store = StateStore::open(dir.path()).unwrap();
            let mut again = build_in(CALENDAR, BY_USER).await;
            again.set_chunk_keys(keys);
            again.restore(&store).unwrap();
            got.extend(step_chunks(&mut again, &mut store, DAY0 + ONE_DAY, None).concat());
            assert_eq!(got, want, "{keys} keys a chunk");
        }
    }
}
