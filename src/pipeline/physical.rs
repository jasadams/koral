//! The physical plan of an INSERT: where its rows can stay on one instance and where they
//! must be re-sorted by key, as Flink plans a job (KOR-83, section 2).
//!
//! [`plan`] cuts a built [`Stage`] into *stages*. A stage is a range of the pipeline's
//! operator list (nothing is renumbered, so stored state keeps its names) that one
//! instance runs as a chain. Stages are joined by edges:
//!
//! - **forward**: the next stage's instance reads the same key groups as the one before;
//! - **keyed**: a hash exchange by the next operator's own routing key (Flink's strict
//!   rule: an exchange unless the rows are already hashed by exactly that key);
//! - **half-changes**: a keyed edge between two GROUP BYs whose keys differ, which carries
//!   a GROUP BY's changes so that a change moving a key between two groups may be sent as
//!   two halves, one to each group's owner;
//! - **single**: every row to the one instance of a stage that has no usable key.
//!
//! The routing key of an operator is its own key; of a row-wise segment (a MERGE together
//! with the lookups of the tables its MERGEs write) the columns common to the keys of all
//! its operators, because the segment is one serial state owner: every state key it
//! touches contains them, so each key's events run in order on one instance. A join side's
//! interior GROUP BY whose key contains the join key runs in the join stage, routed by the
//! coarser join key: the join key determines each of its groups, so each group still lives
//! on one instance, and the side's changes reach the join in the same source batch as the
//! directly fed sides'. Stateless operators, lookups of tables nothing writes, a HAVING
//! after a keyed operator and the sink hand-off are chained onto the stage before them.
//!
//! A cut never separates a MERGE from a lookup of the table it writes: the two would
//! share one state table across stages. Such operators are fused into one stage that
//! runs at parallelism 1, with the reason printed.
//!
//! The plan describes how the job runs at `--cores` instances per stage: the source stage
//! at one instance per core, keyed stages at one instance per core by their key groups, and
//! a join's join stage (with each side's last GROUP BY and any interior GROUP BY whose key
//! contains the join key) and its other side stages as their own stages (windows and
//! row-wise state-table chains still run at one instance, with their reason printed). The executor
//! ([`super::Pipeline`]) builds one [`Stage`] per planned stage, each running its range of
//! the operator list; [`crate::runtime`] runs a stage's instances on threads of their own,
//! taking the messages the stage before them sends, in order.

use super::{Op, Stage, segment_end};
use crate::window;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

// A stage's pipeline moves to a thread of its own in the runtime that follows this plan.
const _: fn() = || {
    fn send<T: Send>() {}
    send::<Stage>();
    send::<super::Pipeline>();
};

/// The plan of one pipeline (one `INSERT`, or one branch of its `UNION ALL`).
#[derive(Debug)]
pub struct Plan {
    /// The position of the INSERT in the script and of its branch ("2.0").
    pub insert: String,
    pub sink: String,
    pub source: String,
    /// In order: a stage's inputs are earlier stages.
    pub stages: Vec<StagePlan>,
}

#[derive(Debug)]
pub struct StagePlan {
    pub id: usize,
    /// The operators the stage runs, by lane. The source stage's parts may be empty.
    pub parts: Vec<Part>,
    /// The operators in order, as the log prints them.
    pub description: String,
    pub parallelism: Parallelism,
    pub inputs: Vec<Edge>,
}

/// A range of one lane's operators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Part {
    pub lane: Lane,
    pub ops: Range<usize>,
}

/// Which operator list a [`Part`] is a range of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lane {
    /// The pipeline's own operators (after the join, for a join of results).
    Main,
    /// A side of a join of results.
    Side(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parallelism {
    /// One instance per core.
    Instances,
    /// One instance, for the reason given.
    One(String),
}

#[derive(Debug, Clone)]
pub struct Edge {
    /// The stage the rows come from; `None` is the source.
    pub from: Option<usize>,
    pub kind: EdgeKind,
}

#[derive(Debug, Clone)]
pub enum EdgeKind {
    Forward,
    Keyed(Key),
    HalfChanges(Key),
    Single,
}

/// A routing key: expressions over the rows entering the stage.
#[derive(Debug, Clone)]
pub struct Key {
    pub exprs: Vec<Arc<dyn PhysicalExpr>>,
}

impl Key {
    fn names(&self) -> Vec<String> {
        self.exprs.iter().map(expr_name).collect()
    }
}

pub(crate) fn expr_name(expr: &Arc<dyn PhysicalExpr>) -> String {
    match expr.downcast_ref::<Column>() {
        Some(column) => column.name().to_string(),
        None => expr.to_string(),
    }
}

/// What a stage's entry needs of its rows.
enum Need {
    /// Hashed by these columns of the rows entering (and these expressions, for display
    /// and later routing).
    Columns(Vec<usize>, Key),
    /// Hashed by a computed key: always an exchange.
    Computed(Key),
    /// No usable key.
    Single(String),
}

/// A keyed operator, or a row-wise segment, found at some position of a lane.
struct Keyed {
    end: usize,
    need: Need,
    /// A GROUP BY over another GROUP BY's changes.
    half_changes: bool,
    /// Which columns of the rows it hands on hold the key it is hashed by.
    out: Option<Vec<usize>>,
    /// Why a stage that runs it runs as one instance, until its kind runs on every core.
    one_instance: Option<&'static str>,
}

/// A stage of one lane before it has an id.
struct Cut {
    start: usize,
    end: usize,
    entry: Entry,
    parallelism: Parallelism,
}

enum Entry {
    Source,
    Keyed(Key),
    HalfChanges(Key),
    Single,
}

const WINDOWS_LATER: &str = "windows run on every core in a later milestone (KOR-91)";
const SEGMENTS_LATER: &str = "state-table chains run on every core in a later milestone (KOR-87)";

/// Plan one pipeline.
pub fn plan(pipeline: &Stage) -> Plan {
    let mut stages: Vec<StagePlan> = Vec::new();
    let mut tail = Vec::new();
    if let Some(merged) = &pipeline.merged {
        tail.push(format!("merge {}", merged.merge.target.name));
        tail.extend(merged.tail.iter().map(op_name));
    }
    match &pipeline.join {
        None => {
            let (cuts, _) = lane_cuts(pipeline, &pipeline.ops, pipeline.ops.len());
            let last = cuts.len() - 1;
            for (n, mut cut) in cuts.into_iter().enumerate() {
                // A MERGE of a result runs in the result's stage on every core only when
                // the target key is determined by that stage's routing key: the builder
                // proved the MERGE's ON key equates the target's primary key with the
                // result's GROUP BY keys, each selected as a plain column that keeps keys
                // distinct, and the stage's entry edge carries that result key. A stage
                // without such a key runs at one instance with its reason.
                if pipeline.merged.is_some()
                    && matches!(cut.parallelism, Parallelism::Instances)
                    && matches!(cut.entry, Entry::Single)
                {
                    cut.parallelism =
                        Parallelism::One("a MERGE of a result without a routing key runs at one instance".to_string());
                }
                let from = (n > 0).then(|| n - 1);
                let mut items = names(&pipeline.ops, &(cut.start..cut.end));
                if n == last {
                    items.extend(tail.iter().cloned());
                }
                stages.push(StagePlan {
                    id: n,
                    parts: vec![Part {
                        lane: Lane::Main,
                        ops: cut.start..cut.end,
                    }],
                    description: items.join(", "),
                    parallelism: cut.parallelism,
                    inputs: vec![Edge {
                        from,
                        kind: cut.entry.into_edge(),
                    }],
                });
            }
        }
        Some(join) => {
            // The source stage holds every side's leading stateless operators; each
            // side's later stages follow; the join stage runs every side's last GROUP BY,
            // the join, and what follows it.
            stages.push(StagePlan {
                id: 0,
                parts: Vec::new(),
                description: String::new(),
                parallelism: Parallelism::Instances,
                inputs: vec![Edge {
                    from: None,
                    kind: EdgeKind::Forward,
                }],
            });
            let mut inputs = Vec::new();
            let mut parts = Vec::new();
            let mut items_join: Vec<String> = Vec::new();
            for (s, side) in join.sides.iter().enumerate() {
                let terminal = side.terminal();
                let (cuts, _) = lane_cuts(side, &side.ops, terminal);
                let Op::Group(group) = &side.ops[terminal] else {
                    unreachable!("a side ends in a GROUP BY")
                };
                // The join key in the join's key order: the side's own keys may list the
                // same key in another order.
                let key = Key {
                    exprs: join
                        .side_key_order(s)
                        .iter()
                        .map(|&i| group.keys()[i].clone())
                        .collect(),
                };
                let join_names: Vec<String> = key.names();
                // A side's interior GROUP BY whose key contains the join key runs in the
                // join stage, routed by the join key: the join key determines its groups,
                // so every group still lives on one instance, and the side's changes then
                // reach the join in the same source batch as the direct sides'. Fuse the
                // contiguous suffix of interior stages whose key contains the join key.
                let mut first_fused = cuts.len();
                for n in (1..cuts.len()).rev() {
                    let cut = &cuts[n];
                    if !matches!(side.ops.get(cut.start), Some(Op::Group(_))) {
                        break;
                    }
                    let Some(inner) = (match &cut.entry {
                        Entry::Keyed(k) | Entry::HalfChanges(k) => Some(k),
                        _ => None,
                    }) else {
                        break;
                    };
                    let names: Vec<String> = inner.exprs.iter().map(expr_name).collect();
                    if join_names.iter().all(|name| names.contains(name)) {
                        first_fused = n;
                    } else {
                        break;
                    }
                }
                let fused_start = (first_fused < cuts.len()).then(|| {
                    let cut = &cuts[first_fused];
                    (cut.start, matches!(cut.entry, Entry::HalfChanges(_)))
                });
                let mut last = 0;
                for (n, cut) in cuts.into_iter().enumerate() {
                    let items = names(&side.ops, &(cut.start..cut.end));
                    if n == 0 {
                        stages[0].parts.push(Part {
                            lane: Lane::Side(s),
                            ops: cut.start..cut.end,
                        });
                        if !items.is_empty() {
                            let first = &mut stages[0].description;
                            if !first.is_empty() {
                                first.push_str("; ");
                            }
                            first.push_str(&format!("side {s}: {}", items.join(", ")));
                        }
                        continue;
                    }
                    if n >= first_fused {
                        continue;
                    }
                    let id = stages.len();
                    stages.push(StagePlan {
                        id,
                        parts: vec![Part {
                            lane: Lane::Side(s),
                            ops: cut.start..cut.end,
                        }],
                        description: format!("side {s}: {}", items.join(", ")),
                        parallelism: cut.parallelism,
                        inputs: vec![Edge {
                            from: Some(last),
                            kind: cut.entry.into_edge(),
                        }],
                    });
                    last = id;
                }
                // A join stage is keyed by the join key, which every side's last GROUP BY
                // produces; its exchange hashes by the join key order, not necessarily the
                // side's own order. A side stage's output is never assumed already hashed
                // by the join key (forward edges between stages are only for chains whose
                // key stays in the same order within one pipeline). When interior GROUP
                // BYs are fused into the join stage, the join stage's side starts at the
                // first fused one and is fed by its input kind, with the coarsened join key
                // (the key it is routed by).
                let (start, kind) = match fused_start {
                    Some((start, half)) => {
                        let kind = if half {
                            EdgeKind::HalfChanges(key.clone())
                        } else {
                            EdgeKind::Keyed(key.clone())
                        };
                        (start, kind)
                    }
                    None => {
                        let kind = if group.reads_changes() {
                            EdgeKind::HalfChanges(key.clone())
                        } else {
                            EdgeKind::Keyed(key.clone())
                        };
                        (terminal, kind)
                    }
                };
                inputs.push(Edge { from: Some(last), kind });
                parts.push(Part {
                    lane: Lane::Side(s),
                    ops: start..side.ops.len(),
                });
                items_join.push(format!(
                    "side {s}: {}",
                    names(&side.ops, &(start..side.ops.len())).join(", ")
                ));
            }
            items_join.push("join".to_string());
            items_join.extend(names(&pipeline.ops, &(0..pipeline.ops.len())));
            items_join.extend(tail);
            parts.push(Part {
                lane: Lane::Main,
                ops: 0..pipeline.ops.len(),
            });
            let id = stages.len();
            stages.push(StagePlan {
                id,
                parts,
                description: items_join.join("; "),
                parallelism: Parallelism::Instances,
                inputs,
            });
        }
    }
    Plan {
        insert: pipeline.insert.clone(),
        sink: pipeline.sink.clone(),
        source: pipeline.source.clone(),
        stages,
    }
}

impl Entry {
    fn into_edge(self) -> EdgeKind {
        match self {
            Entry::Source => EdgeKind::Forward,
            Entry::Keyed(key) => EdgeKind::Keyed(key),
            Entry::HalfChanges(key) => EdgeKind::HalfChanges(key),
            Entry::Single => EdgeKind::Single,
        }
    }
}

/// Cut one lane's operators `0..upto` into stages, and say which columns of the rows
/// after the last operator hold the key they are hashed by.
fn lane_cuts(owner: &Stage, ops: &[Op], upto: usize) -> (Vec<Cut>, Option<Vec<usize>>) {
    let fused = fused_boundaries(ops, upto);
    let mut cuts = vec![Cut {
        start: 0,
        end: upto,
        entry: Entry::Source,
        parallelism: Parallelism::Instances,
    }];
    let mut part: Option<Vec<usize>> = None;
    // An UNNEST since the last keyed operator: a batch may now hold many more rows than
    // entered the stage.
    let mut multiplied = false;
    let mut i = 0;
    while i < upto {
        let Some(keyed) = keyed_at(owner, ops, i, upto) else {
            multiplied |= matches!(ops[i], Op::Unnest(_));
            part = after(part, &ops[i]);
            i += 1;
            continue;
        };
        let moved = match &keyed.need {
            Need::Columns(columns, _) => !same(&part, columns),
            Need::Computed(_) | Need::Single(_) => true,
        };
        // A keyed operator is also fed through an edge when its rows were multiplied, even
        // on the same key: an edge carries a bounded number of rows in a message, and the
        // instance can stop for a checkpoint between messages.
        let exchange = moved || multiplied;
        // Where only that asks for the edge, the operator keeps running at as many
        // instances as the stage it leaves.
        let kept = (!moved).then(|| cuts.last().expect("a stage").parallelism.clone());
        if exchange {
            if let Some(table) = fused.get(&i) {
                // The operators on both sides use one state table: they stay together,
                // on one instance.
                let stage = cuts.last_mut().expect("a stage");
                stage.parallelism = Parallelism::One(format!(
                    "state table {table} is used by operators on both sides of a keyed operator"
                ));
                if !matches!(stage.entry, Entry::Source) {
                    stage.entry = Entry::Single;
                }
            } else {
                cuts.last_mut().expect("a stage").end = i;
                let (entry, parallelism) = match keyed.need {
                    Need::Columns(_, key) | Need::Computed(key) => (
                        if keyed.half_changes {
                            Entry::HalfChanges(key)
                        } else {
                            Entry::Keyed(key)
                        },
                        Parallelism::Instances,
                    ),
                    Need::Single(reason) => (Entry::Single, Parallelism::One(reason)),
                };
                cuts.push(Cut {
                    start: i,
                    end: upto,
                    entry,
                    parallelism: kept.unwrap_or(parallelism),
                });
            }
        }
        if let (Some(reason), Parallelism::Instances) = (keyed.one_instance, &cuts.last().expect("a stage").parallelism)
        {
            cuts.last_mut().expect("a stage").parallelism = Parallelism::One(reason.to_string());
        }
        part = keyed.out;
        multiplied = false;
        i = keyed.end;
    }
    (cuts, part)
}

/// Whether rows hashed by `part` are hashed by exactly `columns`: the same columns in the
/// same order, so that a key's group, which hashes its values in key order, is the same
/// for the operator before and the operator after.
fn same(part: &Option<Vec<usize>>, columns: &[usize]) -> bool {
    part.as_deref() == Some(columns)
}

/// The boundaries (an operator index a stage would start at) that may not be cut because
/// a state table is used by row-wise operators on both sides of it, with the table.
fn fused_boundaries(ops: &[Op], upto: usize) -> BTreeMap<usize, String> {
    let mut used: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    for (i, op) in ops.iter().enumerate().take(upto) {
        if op.row_wise()
            && let Some(table) = op.state_table()
        {
            let at = used.entry(table).or_insert((i, i));
            at.1 = i;
        }
    }
    let mut fused = BTreeMap::new();
    for (table, (first, last)) in used {
        for boundary in first + 1..=last {
            fused.entry(boundary).or_insert_with(|| table.to_string());
        }
    }
    fused
}

/// Which columns of the rows an operator hands on hold the key the rows entering it were
/// hashed by (`part`, over the rows entering).
fn after(part: Option<Vec<usize>>, op: &Op) -> Option<Vec<usize>> {
    let part = part?;
    match op {
        // A HAVING drops or deletes rows without moving a column, so the rows stay hashed
        // by the same columns (a step's key tracing, `trace_key_columns`, is stricter
        // because it must read keys back out of the rows).
        Op::Filter(_) | Op::Having(_) | Op::Lookup(_) => Some(part),
        Op::Project { exprs, .. } => part
            .into_iter()
            .map(|c| (0..exprs.len()).find(|&j| window::column_index(&exprs[j]) == Some(c)))
            .collect(),
        Op::Unnest(unnest) => part
            .into_iter()
            .map(|c| {
                unnest
                    .dependencies
                    .iter()
                    .enumerate()
                    .find(|&(j, &from)| j != unnest.column && from == c)
                    .map(|(j, _)| j)
            })
            .collect(),
        _ => None,
    }
}

/// The keyed operator or row-wise segment that starts at operator `i`, if one does.
fn keyed_at(owner: &Stage, ops: &[Op], i: usize, upto: usize) -> Option<Keyed> {
    match &ops[i] {
        Op::Window(window) => {
            let exprs = window.keys().to_vec();
            let width = exprs.len();
            let need = match window.key_columns() {
                _ if exprs.is_empty() => Need::Single("a window with no key".to_string()),
                Some(columns) => Need::Columns(columns, Key { exprs }),
                None => Need::Computed(Key { exprs }),
            };
            // The window column sits among the keys it emits.
            let at = window.window_at();
            Some(Keyed {
                end: i + 1,
                need,
                half_changes: false,
                out: Some((0..width).map(|k| if k < at { k } else { k + 1 }).collect()),
                one_instance: Some(WINDOWS_LATER),
            })
        }
        Op::GroupBy(group) => {
            let exprs = group.keys().to_vec();
            let need = match group.key_columns() {
                Some(columns) => Need::Columns(columns, Key { exprs }),
                None => Need::Computed(Key { exprs }),
            };
            Some(Keyed {
                end: i + 1,
                need,
                half_changes: false,
                out: Some((0..group.key_types().len()).collect()),
                one_instance: Some(WINDOWS_LATER),
            })
        }
        Op::Group(group) => {
            let exprs = group.keys().to_vec();
            let need = match group.key_columns() {
                Some(columns) => Need::Columns(columns, Key { exprs }),
                None => Need::Computed(Key { exprs }),
            };
            Some(Keyed {
                end: i + 1,
                need,
                half_changes: group.reads_changes(),
                out: Some((0..group.key_types().len()).collect()),
                one_instance: None,
            })
        }
        op if op.row_wise() => {
            let end = segment_end(ops, i).min(upto);
            let need = match owner.waves.get(&i) {
                None => Need::Single(
                    "the segment's keys do not all come from the rows that enter it (a key is a value an operator of the segment produced, or it calls a volatile function)"
                        .to_string(),
                ),
                Some(waves) => common_key(waves, &input_names(ops, i)),
            };
            Some(Keyed {
                end,
                need,
                half_changes: false,
                out: None,
                one_instance: Some(SEGMENTS_LATER),
            })
        }
        _ => None,
    }
}

/// The columns of the segment's input that every one of its row-wise operators' keys holds
/// unchanged.
fn common_key(waves: &super::Waves, names: &[String]) -> Need {
    let mut common: Option<BTreeMap<usize, Arc<dyn PhysicalExpr>>> = None;
    for operator in &waves.keys {
        let columns: BTreeMap<usize, Arc<dyn PhysicalExpr>> = operator
            .exprs
            .iter()
            .filter_map(|e| e.downcast_ref::<Column>().map(|c| (c.index(), e.clone())))
            .collect();
        common = Some(match common {
            None => columns,
            Some(common) => common.into_iter().filter(|(c, _)| columns.contains_key(c)).collect(),
        });
    }
    match common {
        Some(common) if !common.is_empty() => {
            let columns: Vec<usize> = common.keys().copied().collect();
            // The key's columns, named as the rows entering the segment name them.
            let exprs = columns
                .iter()
                .map(|&c| {
                    let name = names.get(c).cloned().unwrap_or_else(|| format!("#{c}"));
                    Arc::new(Column::new(&name, c)) as Arc<dyn PhysicalExpr>
                })
                .collect();
            Need::Columns(columns, Key { exprs })
        }
        _ => Need::Single("the keys of the segment's operators have no column in common".to_string()),
    }
}

/// The names of the columns of the rows entering operator `i`, read from the nearest
/// operator before it that says what its rows look like.
fn input_names(ops: &[Op], i: usize) -> Vec<String> {
    let of = |schema: &datafusion::arrow::datatypes::Schema| -> Vec<String> {
        schema.fields().iter().map(|f| f.name().clone()).collect()
    };
    for op in ops[..i].iter().rev() {
        match op {
            Op::Project { schema, .. } => return of(schema),
            Op::Lookup(lookup) => return of(&lookup.schema),
            Op::Unnest(unnest) => return of(&unnest.schema),
            Op::Window(window) => return of(window.schema()),
            Op::GroupBy(group) => return of(group.schema()),
            Op::Group(group) => return of(group.schema()),
            _ => {}
        }
    }
    match &ops[i] {
        Op::Lookup(lookup) => of(&lookup.schema)[..lookup.schema.fields().len() - lookup.columns.len()].to_vec(),
        Op::Merge(merge) => merge.source_names(),
        _ => Vec::new(),
    }
}

/// The names of a range of operators; a run of projections or filters is one name.
fn names(ops: &[Op], range: &Range<usize>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for name in ops[range.clone()].iter().map(op_name) {
        if matches!(name.as_str(), "project" | "filter") && out.last() == Some(&name) {
            continue;
        }
        out.push(name);
    }
    out
}

fn op_name(op: &Op) -> String {
    match op {
        Op::Filter(_) => "filter".to_string(),
        Op::Project { .. } => "project".to_string(),
        Op::Lookup(lookup) => format!("lookup {}", lookup.table.name),
        Op::Merge(merge) => format!("merge {}", merge.target.name),
        Op::Unnest(_) => "unnest".to_string(),
        Op::Window(window) => if window.is_session() {
            "session window"
        } else {
            "tumble window"
        }
        .to_string(),
        Op::GroupBy(_) => "group by window".to_string(),
        Op::Group(group) => if group.reads_changes() {
            "group by over changes"
        } else {
            "group by"
        }
        .to_string(),
        Op::Having(_) => "having".to_string(),
    }
}

impl Plan {
    /// The plan as the job logs it at start-up, one line per stage.
    pub fn lines(&self) -> Vec<String> {
        self.to_string().lines().map(str::to_string).collect()
    }
}

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "INSERT {} INTO {} reads {}", self.insert, self.sink, self.source)?;
        for stage in &self.stages {
            writeln!(f)?;
            write!(f, "  stage {}:", stage.id)?;
            if stage.description.is_empty() {
                write!(f, " (no operators)")?;
            } else {
                write!(f, " {}", stage.description)?;
            }
            let inputs: Vec<String> = stage.inputs.iter().map(|e| e.describe(&self.source)).collect();
            write!(f, "; {}", inputs.join(", "))?;
            match &stage.parallelism {
                Parallelism::Instances => write!(f, "; runs at one instance per core")?,
                Parallelism::One(reason) => write!(f, "; runs at 1 ({reason})")?,
            }
        }
        Ok(())
    }
}

impl Edge {
    fn describe(&self, source: &str) -> String {
        let from = match self.from {
            None => format!("source {source}"),
            Some(stage) => format!("stage {stage}"),
        };
        match &self.kind {
            EdgeKind::Forward if self.from.is_none() => from,
            EdgeKind::Forward => format!("forward from {from}"),
            EdgeKind::Keyed(key) => format!("hash({}) from {from}", key.names().join(", ")),
            EdgeKind::HalfChanges(key) => format!("half-changes hash({}) from {from}", key.names().join(", ")),
            EdgeKind::Single => format!("all rows from {from}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLES: &str = "
        CREATE TABLE events (tenant STRING NOT NULL, user_id STRING NOT NULL, page STRING NOT NULL,
                             session_id STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
                             WATERMARK FOR ts AS ts)
          WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE STATE TABLE customers (user_id STRING, name STRING NOT NULL, PRIMARY KEY (user_id)) PARTITION BY user_id;
    ";

    /// The plans of a script's INSERTs (a `UNION ALL` branch each), as the job logs them.
    async fn plans(script: &str) -> Vec<String> {
        let job = crate::plan(script).await.unwrap();
        let mut out = Vec::new();
        for (i, insert) in job.inserts.iter().enumerate() {
            for (b, branch) in crate::pipeline::branches(&insert.plan).unwrap().iter().enumerate() {
                let (mut pipeline, _) =
                    Stage::build_whole(&job.context.state(), &job, branch, &job.tables[&insert.sink]).unwrap();
                pipeline.set_insert(format!("{i}.{b}"));
                out.push(plan(&pipeline).to_string());
            }
        }
        out
    }

    async fn plan_of(script: &str) -> String {
        let mut all = plans(script).await;
        assert_eq!(all.len(), 1);
        all.remove(0)
    }

    const OUT: &str = "CREATE TABLE out (user_id STRING, n BIGINT, PRIMARY KEY (user_id) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'o', 'format' = 'json', 'properties.bootstrap.servers' = 'x');";

    /// The lines of a plan, for comparing with the design (KOR-83 section 2.3).
    fn lines(plan: &str) -> Vec<&str> {
        plan.lines().collect()
    }

    async fn plan_in(query: &str) -> String {
        plan_of(&format!("{TABLES}{OUT}{query}")).await
    }

    #[tokio::test]
    async fn identity_is_a_source_stage_then_one_serial_state_owner_hashed_by_tenant() {
        let plan = plan_of(include_str!("../../examples/arcstream/identity.sql")).await;
        assert_eq!(
            lines(&plan),
            [
                "INSERT 0.0 INTO identity_capture reads raw_events",
                "  stage 0: project; source raw_events; runs at one instance per core",
                // The lookup of anonymous_bindings and the two MERGEs share one state owner,
                // whose keys (tenant, anonymous), (tenant, user) and (tenant, anonymous) have
                // only the tenant in common.
                "  stage 1: lookup anonymous_bindings, project, merge user_bindings, project, merge anonymous_bindings, project; hash(tenant_id) from stage 0; runs at 1 (state-table chains run on every core in a later milestone (KOR-87))",
            ]
        );
    }

    #[tokio::test]
    async fn enrichment_is_one_chained_stage_with_no_exchange() {
        let plan = plan_in(
            "CREATE TABLE enriched (user_id STRING, name STRING, ts TIMESTAMP(3))
               WITH ('connector' = 'kafka', 'topic' = 'e', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             INSERT INTO enriched SELECT e.user_id, c.name, e.ts FROM events e LEFT JOIN customers c ON c.user_id = e.user_id;",
        )
        .await;
        assert_eq!(
            lines(&plan),
            [
                "INSERT 0.0 INTO enriched reads events",
                "  stage 0: project, lookup customers, project; source events; runs at one instance per core",
            ]
        );
    }

    #[tokio::test]
    async fn a_group_by_over_changes_on_the_same_key_is_chained_onto_the_group_by_below_it() {
        let plan = plan_in(
            "CREATE VIEW per AS SELECT user_id, COUNT(*) AS c FROM events GROUP BY user_id;
             INSERT INTO out SELECT user_id, SUM(c) FROM per GROUP BY user_id;",
        )
        .await;
        assert_eq!(
            lines(&plan),
            [
                "INSERT 0.0 INTO out reads events",
                "  stage 0: project; source events; runs at one instance per core",
                "  stage 1: group by, project, group by over changes, project; hash(user_id) from stage 0; runs at one instance per core",
            ]
        );
    }

    #[tokio::test]
    async fn a_group_by_over_changes_on_another_key_is_fed_half_changes() {
        let plan = plan_in(
            "CREATE VIEW per AS SELECT user_id, page, COUNT(*) AS c FROM events GROUP BY user_id, page;
             INSERT INTO out SELECT user_id, MAX(c) FROM per GROUP BY user_id;",
        )
        .await;
        assert_eq!(
            lines(&plan),
            [
                "INSERT 0.0 INTO out reads events",
                "  stage 0: project; source events; runs at one instance per core",
                "  stage 1: group by, project; hash(user_id, page) from stage 0; runs at one instance per core",
                "  stage 2: group by over changes, project; half-changes hash(user_id) from stage 1; runs at one instance per core",
            ]
        );
    }

    #[tokio::test]
    async fn sessions_then_a_group_by_window_are_hashed_by_user_then_by_window() {
        let plan = plan_of(&format!(
            "{TABLES}
             CREATE VIEW s AS SELECT user_id, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY user_id, w;
             CREATE TABLE out2 (w STRUCT<start TIMESTAMP(3), end TIMESTAMP(3)>, n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = 'o2', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             INSERT INTO out2 SELECT w, COUNT(*) FROM s GROUP BY w;"
        ))
        .await;
        assert_eq!(
            lines(&plan),
            [
                "INSERT 0.0 INTO out2 reads events",
                "  stage 0: project; source events; runs at one instance per core",
                "  stage 1: session window, project; hash(user_id) from stage 0; runs at one instance per core",
                "  stage 2: group by window, project; hash(w) from stage 1; runs at one instance per core",
            ]
        );
    }

    #[tokio::test]
    async fn the_profile_shape_runs_its_sides_in_stages_that_end_in_one_join_stage() {
        let plan = plan_in(
            "CREATE TABLE profile (tenant STRING, user_id STRING, visits BIGINT, top BIGINT, avg_n DOUBLE,
                      PRIMARY KEY (tenant, user_id) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'p', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE VIEW core AS SELECT tenant, user_id, COUNT(*) AS visits FROM events GROUP BY tenant, user_id;
             CREATE VIEW page_counts AS SELECT tenant, user_id, page, COUNT(*) AS n FROM events GROUP BY tenant, user_id, page;
             CREATE VIEW top_pages AS SELECT tenant, user_id, MAX(n) AS top FROM page_counts GROUP BY tenant, user_id;
             CREATE VIEW closed AS SELECT tenant, user_id, session_id, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
               FROM events GROUP BY tenant, user_id, session_id, w;
             CREATE VIEW session_average AS SELECT tenant, user_id, AVG(n) AS avg_n FROM closed GROUP BY tenant, user_id;
             INSERT INTO profile SELECT c.tenant, c.user_id, c.visits, t.top, s.avg_n FROM core c
               LEFT JOIN top_pages t ON t.tenant = c.tenant AND t.user_id = c.user_id
               LEFT JOIN session_average s ON s.tenant = c.tenant AND s.user_id = c.user_id;",
        )
        .await;
        assert_eq!(
            lines(&plan),
            [
                "INSERT 0.0 INTO profile reads events",
                "  stage 0: side 0: project; side 1: project; side 2: project; source events; runs at one instance per core",
                // top_pages' GROUP BY (tenant, user, page) contains the join key
                // (tenant, user), so it runs in the join stage, routed by that coarser key.
                // Its input rows and core's are hashed by (tenant, user) from the source.
                // closed sessions are hashed by (tenant, user, session), which the window keys on.
                "  stage 1: side 2: session window, project; hash(tenant, user_id, session_id) from stage 0; runs at one instance per core",
                // Each side's last GROUP BY runs in the join stage, hashed by (tenant, user):
                // core directly from the source, page_counts and top_pages together from the
                // source by the coarsened join key, the sessions' result rows from the window.
                "  stage 2: side 0: group by, project; side 1: group by, project, group by over changes, project; side 2: group by, project; join; project; hash(tenant, user_id) from stage 0, hash(tenant, user_id) from stage 0, hash(tenant, user_id) from stage 1; runs at one instance per core",
            ]
        );
    }

    #[tokio::test]
    async fn a_segment_whose_operators_share_no_key_column_runs_at_one_instance_with_its_reason() {
        let plan = plan_in(
            "CREATE STATE TABLE a (k STRING, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
             CREATE VIEW looked AS SELECT e.user_id, e.page, t.v AS prior FROM events e LEFT JOIN a t ON t.k = e.page;
             CREATE VIEW ma AS MERGE INTO a AS target USING looked AS source ON target.k = source.user_id
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.user_id, 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.page, 1 FROM ma r;",
        )
        .await;
        assert_eq!(
            lines(&plan),
            [
                "INSERT 0.0 INTO out reads events",
                "  stage 0: project; source events; runs at one instance per core",
                // It looks up `a` by page and writes it by user: no column in common.
                "  stage 1: lookup a, project, merge a, project; all rows from stage 0; runs at 1 (the keys of the segment's operators have no column in common)",
            ]
        );
    }

    #[tokio::test]
    async fn operators_that_share_a_state_table_across_a_keyed_operator_are_never_cut_apart() {
        let plan = plan_in(
            "CREATE STATE TABLE a (k STRING, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
             CREATE VIEW looked AS SELECT e.user_id, e.ts, t.v AS prior FROM events e LEFT JOIN a t ON t.k = e.user_id;
             CREATE VIEW sess AS SELECT user_id, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM looked GROUP BY user_id, w;
             CREATE VIEW ma AS MERGE INTO a AS target USING sess AS source ON target.k = source.user_id
               WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.user_id, 'x')
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.user_id, 1 FROM ma r;",
        )
        .await;
        assert_eq!(
            lines(&plan),
            [
                "INSERT 0.0 INTO out reads events",
                "  stage 0: project; source events; runs at one instance per core",
                // The lookup of `a` before the window and the MERGE into `a` after it stay one stage.
                "  stage 1: lookup a, project, session window, project, merge a, project; all rows from stage 0; runs at 1 (state table a is used by operators on both sides of a keyed operator)",
            ]
        );
    }

    #[tokio::test]
    async fn a_window_followed_by_a_merge_on_its_key_runs_at_one_instance_until_state_table_chains_do() {
        let plan = plan_in(
            "CREATE STATE TABLE a (user_id STRING, c BIGINT, PRIMARY KEY (user_id)) PARTITION BY user_id;
             CREATE VIEW sess AS SELECT user_id, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY user_id, w;
             CREATE VIEW ma AS MERGE INTO a AS target USING sess AS source ON target.user_id = source.user_id
               WHEN NOT MATCHED THEN INSERT (user_id, c) VALUES (source.user_id, source.c)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.source.user_id, r.source.c FROM ma r;",
        )
        .await;
        assert_eq!(
            lines(&plan),
            [
                "INSERT 0.0 INTO out reads events",
                "  stage 0: project; source events; runs at one instance per core",
                "  stage 1: session window, project, merge a, project; hash(user_id) from stage 0; runs at 1 (state-table chains run on every core in a later milestone (KOR-87))",
            ]
        );
    }

    #[tokio::test]
    async fn a_window_with_no_key_runs_at_one_instance() {
        let plan = plan_in(
            "CREATE VIEW t AS SELECT TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY w;
             CREATE TABLE out2 (c BIGINT) WITH ('connector' = 'kafka', 'topic' = 'o2', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             INSERT INTO out2 SELECT c FROM t;",
        )
        .await;
        assert!(plan.contains("runs at 1 (a window with no key)"), "{plan}");
    }

    #[tokio::test]
    async fn every_window_stage_of_the_sessions_job_runs_on_every_core() {
        let plan = plan_of(include_str!("../../examples/arcstream/sessions.sql")).await;
        assert!(plan.contains("session window"), "{plan}");
        assert!(!plan.contains("runs at 1 ("), "{plan}");
    }

    #[tokio::test]
    async fn the_log_has_a_line_for_the_insert_and_one_for_each_stage() {
        let plan = plan_in(
            "CREATE VIEW per AS SELECT user_id, page, COUNT(*) AS c FROM events GROUP BY user_id, page;
             INSERT INTO out SELECT user_id, MAX(c) FROM per GROUP BY user_id;",
        )
        .await;
        assert_eq!(plan.lines().count(), 4);
    }
}
