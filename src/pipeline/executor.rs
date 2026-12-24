//! The executor of one `INSERT`: [`Pipeline`] owns the INSERT's stages and drives them.
//!
//! A stage ([`Stage`]) runs a range of the operator list and sends what the operators after
//! it need as messages ([`Msg`]), in the order main would have run them: rows (a window's
//! closed rows carry `judged`), the watermark field set at every point main assigns its
//! single field, the advance of the watermark, and a GROUP BY's changes. The executor
//! delivers them, depth first and in order, to the next stage before the sending stage
//! goes on, so a single thread gives main's order of operator calls. No stage reads
//! another's state: each cuts its own input by its own operators' close times from the
//! messages it gets, and the executor owns what to take next in a step and what to give
//! back when a step is parked.

use super::*;

/// A join of results' source stage: each side's leading stateless operators, run on the
/// source instances for every batch, with the messages each side makes tagged by its side.
pub struct JoinSource {
    pub source: String,
    pub insert: String,
    /// The leading stateless stage of each side, in side order.
    pub sides: Vec<Stage>,
    exported: Vec<Vec<Msg>>,
}

impl JoinSource {
    /// Run one source batch through every side's leading operators, collecting the
    /// side-tagged messages they send on.
    pub(crate) fn process(&mut self, rows: Rows, store: &mut StateStore) -> Result<()> {
        for (side, stage) in self.sides.iter_mut().enumerate() {
            stage.run_from(0, rows.clone(), store)?;
            self.exported[side].extend(stage.take_outbox());
        }
        Ok(())
    }

    /// What each side sent on since the last call, for the sides that sent something.
    pub(crate) fn take_exported(&mut self) -> Vec<(usize, Vec<Msg>)> {
        self.exported
            .iter_mut()
            .enumerate()
            .filter(|(_, messages)| !messages.is_empty())
            .map(|(side, messages)| (side, std::mem::take(messages)))
            .collect()
    }

    /// The side-tagged watermark message each side's leading stage sends on at `watermark`.
    pub(crate) fn step_messages(&self, watermark: i64, unchunked: bool) -> Vec<(usize, Vec<Msg>)> {
        (0..self.sides.len())
            .map(|side| {
                let message = if unchunked {
                    Msg::Reach { watermark }
                } else {
                    Msg::Step {
                        watermark,
                        before: None,
                    }
                };
                (side, vec![message])
            })
            .collect()
    }

    /// Say which source instance this is (`index` of `parallelism`).
    pub(crate) fn set_instance(&mut self, index: usize, parallelism: usize) {
        for side in &mut self.sides {
            side.set_instance(index, parallelism);
        }
    }
}

/// The stages a join branch splits into for the runtime: its source stage, each side's
/// earlier keyed stage(s), and the join stage with each side's last GROUP BY.
pub(crate) struct RuntimeJoin {
    pub source: JoinSource,
    /// Each earlier stage of a side's lane, with its side and plan stage.
    pub lanes: Vec<(usize, usize, Pipeline)>,
    pub join: Pipeline,
}

/// Whose work a step's sort holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sorting {
    /// One operator of the stage at a depth.
    Operator { depth: usize, op: usize },
    /// Each side's last operator with timers, at a join.
    Join,
}

/// The executor of one INSERT.
pub struct Pipeline {
    pub source: String,
    pub sink: String,
    /// The position of its INSERT in the script and of its branch ("2.0").
    pub insert: String,
    /// The stages, in order. For a join of results there is one: the join stage, which
    /// holds the join, whose lanes hold the stages of each side.
    stages: Vec<Stage>,
    plan: Arc<physical::Plan>,
    /// What the last stage of the stages held sent on, for the stage after them, which runs
    /// elsewhere (see [`Self::into_segments`]); empty for a pipeline that holds every stage.
    exported: Vec<Msg>,
    /// A step's end is sent on as an advance (see [`Self::into_segments`]).
    sends_on: bool,
    /// The step in progress (to which watermark, from which), kept across a park.
    step: Option<(i64, i64)>,
    /// The sort the step in progress is reading, with the stage and operator it is of.
    sort: Option<(Sorting, StepSort)>,
    /// The same for each join side's lane.
    lane_steps: Vec<Option<(i64, i64)>>,
    /// What the last step message reported back: the watermark the step began from.
    began: Option<i64>,
}

impl Pipeline {
    /// Build the pipeline for `INSERT INTO sink <plan>`. Returns it with the names of the
    /// state tables and MERGE views it uses.
    pub fn build(
        state: &SessionState,
        job: &Job,
        plan: &LogicalPlan,
        sink: &TableDef,
    ) -> Result<(Pipeline, BTreeSet<String>)> {
        let (head, used) = Stage::build_whole(state, job, plan, sink)?;
        let mut head = Some(head);
        let planned = physical::plan(head.as_ref().expect("built above"));
        let mut stages = Vec::new();
        let join_sides = head
            .as_ref()
            .and_then(|head| head.join.as_ref())
            .map(|join| join.sides.len());
        if let Some(sides) = join_sides {
            let mut head = head.take().expect("built above");
            // Each side is cut into stages like any pipeline; the last stage of a side's lane
            // holds its last GROUP BY, which the join reads.
            let mut lanes = Vec::new();
            for s in 0..sides {
                let ranges: Vec<Range<usize>> = planned
                    .stages
                    .iter()
                    .flat_map(|stage| stage.parts.iter())
                    .filter(|part| part.lane == physical::Lane::Side(s))
                    .map(|part| part.ops.clone())
                    .collect();
                let last = ranges.len() - 1;
                let mut lane = Vec::new();
                for range in &ranges[..last] {
                    let (mut rebuilt, _) = Stage::build_whole(state, job, plan, sink)?;
                    let mut instance = rebuilt.join.take().expect("a join").sides.swap_remove(s);
                    instance.set_range(range.clone());
                    lane.push(instance);
                }
                head.join.as_mut().expect("a join").sides[s].set_range(ranges[last].clone());
                lanes.push(lane);
            }
            head.join.as_mut().expect("a join").lanes = lanes;
            stages.push(head);
        } else {
            for (k, stage) in planned.stages.iter().enumerate() {
                let range = stage.parts[0].ops.clone();
                let mut instance = match head.take() {
                    Some(first) if k == 0 => first,
                    _ => Stage::build_whole(state, job, plan, sink)?.0,
                };
                instance.set_range(range);
                stages.push(instance);
            }
        }
        let insert = stages[0].insert.clone();
        let sides = stages[0].join.as_ref().map_or(0, |join| join.sides.len());
        let mut pipeline = Pipeline {
            source: stages[0].source.clone(),
            sink: stages[0].sink.clone(),
            insert,
            stages,
            plan: Arc::new(planned),
            exported: Vec::new(),
            sends_on: false,
            step: None,
            sort: None,
            lane_steps: vec![None; sides],
            began: None,
        };
        pipeline.mark_time_driven();
        Ok((pipeline, used))
    }

    /// The pipeline as one stage, as main ran it: what the staged one is compared with.
    #[cfg(test)]
    pub(crate) fn build_single(
        state: &SessionState,
        job: &Job,
        plan: &LogicalPlan,
        sink: &TableDef,
    ) -> Result<Pipeline> {
        let (head, _) = Stage::build_whole(state, job, plan, sink)?;
        let planned = physical::plan(&head);
        let sides = head.join.as_ref().map_or(0, |join| join.sides.len());
        Ok(Pipeline {
            source: head.source.clone(),
            sink: head.sink.clone(),
            insert: head.insert.clone(),
            stages: vec![head],
            plan: Arc::new(planned),
            exported: Vec::new(),
            sends_on: false,
            step: None,
            sort: None,
            lane_steps: vec![None; sides],
            began: None,
        })
    }

    /// Tell each stage whether the stages after it have time-driven work (so it forwards
    /// the watermark's every rise to them).
    fn mark_time_driven(&mut self) {
        let mark = |stage: &mut Stage| {
            stage.time_driven = stage.time_driven_after();
            if stage.time_driven {
                // A stage that sends every rise of the watermark holds no closes to merge:
                // the stages after it need them as they come. (Merging cannot be on for
                // some operators of a stage and off for others: an operator that merges has
                // nothing after it that does not, so a stage that sends rises has none that merge.)
                for i in stage.stage_start..stage.stage_end {
                    stage.merge_closes[i] = false;
                }
            }
        };
        for stage in &mut self.stages {
            mark(stage);
        }
        if let Some(join) = &mut self.stages[0].join {
            for stage in join.all_stages_mut() {
                mark(stage);
            }
        }
    }

    /// The plan the pipeline was built from.
    pub fn plan(&self) -> &physical::Plan {
        &self.plan
    }

    /// The plan as a shared reference, for the runtime wiring that runs the stages apart.
    pub(crate) fn shared_plan(&self) -> Arc<physical::Plan> {
        self.plan.clone()
    }

    fn every_stage(&self) -> impl Iterator<Item = &Stage> {
        self.stages.iter()
    }

    fn every_stage_mut(&mut self) -> impl Iterator<Item = &mut Stage> {
        self.stages.iter_mut()
    }

    fn head(&self) -> &Stage {
        &self.stages[0]
    }

    /// Name the INSERT (and branch of its `UNION ALL`s) the pipeline belongs to, which
    /// names its stored state. Each side of a join has state of its own.
    pub fn set_insert(&mut self, insert: String) {
        if let Some(plan) = Arc::get_mut(&mut self.plan) {
            plan.insert = insert.clone();
        }
        for stage in self.every_stage_mut() {
            stage.set_insert(insert.clone());
        }
        self.insert = insert;
    }

    pub fn set_chunk_keys(&mut self, keys: usize) {
        for stage in self.every_stage_mut() {
            stage.set_chunk_keys(keys);
        }
    }

    pub fn set_group_cache(&mut self, groups: usize) {
        for stage in self.every_stage_mut() {
            stage.set_group_cache(groups);
        }
    }

    /// Say which instance of its stage this pipeline is (`index` of `parallelism`).
    pub fn set_instance(&mut self, index: usize, parallelism: usize) {
        for stage in self.every_stage_mut() {
            stage.set_instance(index, parallelism);
        }
    }

    /// How rows entering this stage are routed to the instance that owns their key's
    /// group: the key of the keyed operator that begins the stage.
    pub(crate) fn router_at_entry(&self) -> Result<crate::group::Router> {
        self.head().router_at_start()
    }

    /// The key groups of logged result keys, when the last stage's logged keys are
    /// exactly its own GROUP BY key and so can be routed by key group.
    pub(crate) fn logged_key_groups(&self, keys: &[Vec<u8>]) -> Result<Option<Vec<usize>>> {
        if let Some(join) = &self.stages[0].join {
            return Ok(Some(join.key_groups(keys)?));
        }
        self.stages.last().expect("a stage").logged_key_groups(keys)
    }

    /// Nanoseconds this stage spent filling its timer buffers when restored.
    pub(crate) fn restore_scan_nanos(&self) -> u64 {
        self.every_stage().map(Stage::restore_scan_nanos).sum()
    }

    /// The router of join side `side`'s rows to the join stage's instances: the join key,
    /// in the join's key order (a side may list its keys in another order). Its key
    /// expressions are taken from the GROUP BY that starts the side's stage: the terminal
    /// GROUP BY, or a fused interior GROUP BY whose input schema the stage receives.
    pub(crate) fn join_side_router(&self, side: usize) -> Result<crate::group::Router> {
        let join = self.stages[0]
            .join
            .as_ref()
            .ok_or_else(|| anyhow!("INSERT INTO {}: not a join of results", self.sink))?;
        let order = join.side_key_order(side);
        let side_stage = &join.sides[side];
        let terminal = side_stage.group();
        let join_names: Vec<String> = order
            .iter()
            .map(|&i| physical::expr_name(&terminal.keys()[i]))
            .collect();
        let entry = &side_stage.ops[side_stage.stage_start];
        let Op::Group(entry_group) = entry else {
            bail!(
                "INSERT INTO {}: join side {side} does not begin its stage with a GROUP BY",
                self.sink
            )
        };
        let names: Vec<String> = entry_group.keys().iter().map(physical::expr_name).collect();
        let keys = join_names
            .iter()
            .map(|name| {
                let at = names
                    .iter()
                    .position(|own| own == name)
                    .ok_or_else(|| anyhow!("INSERT INTO {}: join side {side} has no key column {name}", self.sink))?;
                Ok(entry_group.keys()[at].clone())
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(crate::group::Router::new(keys, join.key_types().to_vec()))
    }

    /// Tell each join side its key's order in the join's key, so restoring its scheduled
    /// changes keeps the key groups its join instance owns.
    pub(crate) fn set_join_key_orders(&mut self) {
        if let Some(join) = &mut self.stages[0].join {
            let orders: Vec<Vec<usize>> = (0..join.sides.len())
                .map(|side| join.side_key_order(side).to_vec())
                .collect();
            for (side, order) in orders.into_iter().enumerate() {
                join.sides[side].set_key_group_order(order);
            }
        }
    }

    /// Give a side of a join stage one of its messages.
    pub(crate) fn receive_side(&mut self, side: usize, message: Msg, store: &mut StateStore) -> Result<()> {
        ensure!(
            self.stages[0].join.is_some(),
            "a side's message arrived at a stage that is not a join"
        );
        self.feed(Some(side), message, store)?;
        Ok(())
    }

    /// Combine the sides of a join after their messages for one upstream item, run what
    /// follows the join, and apply a MERGE of the result.
    pub(crate) fn join_after_sides(&mut self, store: &mut StateStore) -> Result<Vec<Changes>> {
        let changes = self.stages[0].join_step(store)?;
        self.assert_watermarks();
        self.stages[0].merge(changes, store)
    }

    /// Split a join branch for the runtime: each side's leading stateless stage (for the
    /// source instances), each side's earlier keyed stages as pipelines of their own, and
    /// the join stage with each side's last GROUP BY and the operators after the join.
    pub(crate) fn into_join_parts(mut self, plan: &physical::Plan) -> Result<RuntimeJoin> {
        ensure!(
            self.stages.len() == 1 && self.stages[0].join.is_some(),
            "INSERT INTO {}: only a join pipeline splits into join parts",
            self.sink
        );
        let join_stage_id = plan
            .stages
            .iter()
            .rposition(|stage| stage.parts.iter().any(|part| part.lane == physical::Lane::Main))
            .ok_or_else(|| anyhow!("INSERT INTO {}: no join stage in its plan", self.sink))?;
        let mut head = self.stages.remove(0);
        let mut join = head.join.take().expect("a join");
        let sides = join.sides.len();
        let mut source_sides = Vec::with_capacity(sides);
        let mut lanes = Vec::new();
        for s in 0..sides {
            let mut side_lane = std::mem::take(&mut join.lanes[s]);
            ensure!(!side_lane.is_empty(), "side {s} of a join has no source stage");
            source_sides.push(side_lane.remove(0));
            for stage in side_lane {
                let plan_stage = plan
                    .stages
                    .iter()
                    .enumerate()
                    .find_map(|(id, planned)| {
                        (id != 0
                            && id != join_stage_id
                            && planned.parts.iter().any(|part| {
                                part.lane == physical::Lane::Side(s)
                                    && part.ops.start == stage.stage_start
                                    && part.ops.end == stage.stage_end
                            }))
                        .then_some(id)
                    })
                    .ok_or_else(|| {
                        anyhow!(
                            "INSERT INTO {}: no plan stage for side {s}'s stage {}..{}",
                            self.sink,
                            stage.stage_start,
                            stage.stage_end
                        )
                    })?;
                let pipeline = Pipeline {
                    source: self.source.clone(),
                    sink: self.sink.clone(),
                    insert: self.insert.clone(),
                    stages: vec![stage],
                    plan: self.plan.clone(),
                    exported: Vec::new(),
                    sends_on: true,
                    step: None,
                    sort: None,
                    lane_steps: Vec::new(),
                    began: None,
                };
                lanes.push((s, plan_stage, pipeline));
            }
            join.lanes[s] = Vec::new();
        }
        head.join = Some(join);
        let join_pipeline = Pipeline {
            source: self.source,
            sink: self.sink,
            insert: self.insert,
            stages: vec![head],
            plan: self.plan,
            exported: Vec::new(),
            sends_on: false,
            step: None,
            sort: None,
            lane_steps: vec![None; sides],
            began: None,
        };
        Ok(RuntimeJoin {
            source: JoinSource {
                source: join_pipeline.source.clone(),
                insert: join_pipeline.insert.clone(),
                sides: source_sides,
                exported: (0..sides).map(|_| Vec::new()).collect(),
            },
            lanes,
            join: join_pipeline,
        })
    }

    pub(crate) fn chunk_keys(&self) -> usize {
        self.head().chunk_keys
    }

    pub fn query(&self) -> &str {
        self.head().query()
    }

    pub fn unchunked_reason(&self) -> Option<&str> {
        self.head().unchunked_reason()
    }

    pub fn definition_keys(&self) -> Vec<String> {
        self.head().definition_keys()
    }

    /// The bytes of window state the checkpoints wrote since this was last called.
    pub fn take_window_bytes(&mut self) -> u64 {
        self.every_stage_mut().map(Stage::take_window_bytes).sum()
    }

    pub fn late_rows(&self) -> u64 {
        self.every_stage().map(Stage::late_rows).sum()
    }

    /// An operator holds half its cache or more in changes.
    pub fn over_capacity(&self) -> bool {
        self.every_stage().any(Stage::over_capacity)
    }

    /// Whether to ask for a checkpoint: changes fill half of an operator's cache, or the
    /// `pending` rows waiting for one come to one and a half times a cache's capacity.
    pub fn checkpoint_due(&self, pending: usize) -> bool {
        let rows = self.head().group_cache().saturating_mul(3) / 2;
        self.over_capacity() || (pending > 0 && pending >= rows)
    }

    /// Whether to take no more input until a checkpoint: changes fill an operator's cache,
    /// or the `pending` rows waiting for one come to three times a cache's capacity. A
    /// closed window or a moved timer leaves a row to write that no cache counts.
    pub fn input_full(&self, pending: usize) -> bool {
        let rows = self.head().group_cache().saturating_mul(3);
        self.every_stage().any(Stage::full) || (pending > 0 && pending >= rows)
    }

    /// The groups the pipeline holds in memory.
    pub fn groups_in_memory(&self) -> usize {
        self.every_stage().map(Stage::groups_in_memory).sum()
    }

    pub fn largest_step_batch(&self) -> usize {
        self.every_stage().map(Stage::largest_step_batch).max().unwrap_or(0)
    }

    /// The keys written to the sink (or applied by the MERGE) since the last call.
    pub fn take_written(&mut self) -> Vec<Vec<u8>> {
        let mut keys: Vec<Vec<u8>> = Vec::new();
        for stage in self.every_stage_mut() {
            keys.extend(stage.take_written());
        }
        keys.sort();
        keys.dedup();
        keys
    }

    /// Log, durably, those of `keys` not yet logged since the last checkpoint, before their
    /// rows are sent. Returns how many were new.
    pub fn log_written(&mut self, store: &mut StateStore, keys: Vec<Vec<u8>>) -> Result<usize> {
        self.stages[0].log_written(store, keys)
    }

    /// A checkpoint cleared the log: no key is logged any more.
    pub fn forget_logged(&mut self) {
        self.stages[0].forget_logged();
    }

    /// Write every operator's changed state into `store` and return the meta values to
    /// checkpoint with it.
    pub fn snapshot(&mut self, store: &mut StateStore) -> Result<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::new();
        for stage in self.stages.iter_mut().rev() {
            out.extend(stage.snapshot(store)?);
        }
        Ok(out)
    }

    /// Restore window state written by [`Self::snapshot`]. A changed query is refused.
    pub fn restore(&mut self, store: &StateStore) -> Result<()> {
        for stage in self.every_stage_mut() {
            stage.restore(store)?;
        }
        Ok(())
    }

    /// The stage at `depth` of the main chain, or of a join side's lane.
    fn stage_at(&mut self, lane: Option<usize>, depth: usize) -> &mut Stage {
        match lane {
            None => &mut self.stages[depth],
            Some(s) => self.stages[0].join.as_mut().expect("a join").lane_stage_mut(s, depth),
        }
    }

    fn depths(&self, lane: Option<usize>) -> usize {
        match lane {
            None => self.stages.len(),
            Some(s) => self.stages[0].join.as_ref().expect("a join").lane_len(s),
        }
    }

    /// Deliver what the stage at `depth` sent, in order, to the next stage, and what that
    /// sends in turn, depth first; what reaches the sink comes back.
    pub(crate) fn deliver(
        &mut self,
        lane: Option<usize>,
        depth: usize,
        store: &mut StateStore,
    ) -> Result<Vec<Changes>> {
        let messages = self.stage_at(lane, depth).take_outbox();
        let mut out = Vec::new();
        if depth + 1 >= self.depths(lane) {
            // The last stage of the pipeline sends nothing on; the last of a segment sends
            // to the segment after it.
            debug_assert!(
                lane.is_none() || messages.is_empty(),
                "the last stage of a lane sends nothing on"
            );
            self.exported.extend(messages);
            return Ok(out);
        }
        for message in messages {
            out.extend(self.apply_at(lane, depth + 1, message, store)?);
            out.extend(self.deliver(lane, depth + 1, store)?);
        }
        Ok(out)
    }

    /// Give a message to the first stage of a chain, as if the stage before it had sent it,
    /// and deliver what it sends on.
    fn feed(&mut self, lane: Option<usize>, message: Msg, store: &mut StateStore) -> Result<Vec<Changes>> {
        let mut out = self.apply_at(lane, 0, message, store)?;
        out.extend(self.deliver(lane, 0, store)?);
        Ok(out)
    }

    /// Give a message to a stage.
    fn apply_at(
        &mut self,
        lane: Option<usize>,
        depth: usize,
        message: Msg,
        store: &mut StateStore,
    ) -> Result<Vec<Changes>> {
        let applied = self.stage_at(lane, depth).apply(message, store)?;
        if applied.began.is_some() {
            self.began = applied.began;
        }
        Ok(applied.changes)
    }

    /// Run input rows through the pipeline. Returns rows for the sink.
    pub fn process(&mut self, rows: Rows, store: &mut StateStore) -> Result<Vec<Changes>> {
        let changes = if self.stages[0].join.is_some() {
            let sides = self.stages[0].join.as_ref().map_or(0, |join| join.sides.len());
            for s in 0..sides {
                self.stage_at(Some(s), 0).run_from(0, rows.clone(), store)?;
                self.deliver(Some(s), 0, store)?;
            }
            self.stages[0].join_step(store)?
        } else {
            let mut out = self.stages[0].run_from(0, rows, store)?;
            out.extend(self.deliver(None, 0, store)?);
            out
        };
        self.assert_watermarks();
        self.stages[0].merge(changes, store)
    }

    /// Every stage that holds a watermark (one that reads it), of a chain and of a join side's
    /// lane, holds the one main's single field would.
    pub(crate) fn assert_watermarks(&self) {
        if cfg!(debug_assertions) {
            for chain in self.watermark_fields() {
                if let Some(first) = chain.first() {
                    assert!(
                        chain.iter().all(|w| w == first),
                        "stages hold different watermarks: {chain:?}"
                    );
                }
            }
        }
    }

    /// The watermark every stage that holds one has: one list per chain (the stages of the
    /// main chain, or each side's lane).
    pub(crate) fn watermark_fields(&self) -> Vec<Vec<i64>> {
        match self.stages[0].join.as_ref() {
            Some(join) => (0..join.sides.len())
                .map(|s| {
                    (0..join.lane_len(s))
                        .filter_map(|d| join.lane_stage(s, d).watermark)
                        .collect()
                })
                .collect(),
            None => vec![self.stages.iter().filter_map(|stage| stage.watermark).collect()],
        }
    }

    /// Advance the watermark: window operators emit what it closes, their output continues
    /// through the operators after them, and a continuously updated GROUP BY re-evaluates
    /// the keys whose result the watermark changes. Returns the step's rows for the sink as
    /// a [`Step`], one chunk of at most `chunk_keys` keys at a time, so a watermark that
    /// makes many keys due never builds one batch for all of them.
    pub fn advance<'a>(&'a mut self, watermark: i64, store: &'a mut StateStore) -> Result<Step<'a>> {
        let one_chunk = self.stages[0].one_chunk.is_some()
            || self.stages[0]
                .join
                .as_ref()
                .is_some_and(|join| join.sides.iter().any(|side| side.one_chunk.is_some()));
        if one_chunk {
            return Ok(Step {
                pipeline: self,
                store,
                kind: Kind::One { watermark, done: false },
            });
        }
        if self.stages[0].join.is_some() {
            let kind = self.advance_join(watermark, store)?;
            return Ok(Step {
                pipeline: self,
                store,
                kind,
            });
        }
        let before = match self.step {
            Some((at, before)) => {
                ensure!(at == watermark, "a step to {at} was resumed at {watermark}");
                before
            }
            None => {
                self.sort = None;
                // The step begins in the first stage that reads the watermark, which gates on
                // its own and reports the watermark it began from; none, if there is nothing to do.
                match self.begin_step(watermark, None, store)? {
                    Some(before) => before,
                    None => return Ok(Step::nothing(self, store, watermark)),
                }
            }
        };
        Ok(Step {
            pipeline: self,
            store,
            kind: Kind::Ops {
                watermark,
                before,
                depth: 0,
                next: 0,
                current: None,
            },
        })
    }

    /// Sort the due work of operator `op` of the stage at `depth` by result key, or go on
    /// with the sort a parked step was reading. Says whether there is any.
    pub(crate) fn sort(&mut self, depth: usize, op: usize, watermark: i64, store: &mut StateStore) -> Result<bool> {
        let sorting = Sorting::Operator { depth, op };
        if matches!(&self.sort, Some((held, _)) if *held == sorting) {
            return Ok(true);
        }
        let stage = &self.stages[depth];
        let name = format!("{}/sort/{}", stage.op_table(op), stage.instance.0);
        let mut sort = None;
        self.add_to_sort(None, depth, op, watermark, store, &name, &mut sort)?;
        let Some(sort) = sort else {
            return Ok(false);
        };
        self.sort = Some((sorting, sort));
        Ok(true)
    }

    /// Add to `sort` (starting it, in the scratch table `name`, with the first) the due
    /// timers of operator `op`: of the stage at `depth`, or of join side `side`, whose
    /// result keys are then put in the join's key order.
    #[allow(clippy::too_many_arguments)]
    fn add_to_sort(
        &mut self,
        side: Option<usize>,
        depth: usize,
        op: usize,
        watermark: i64,
        store: &mut StateStore,
        name: &str,
        sort: &mut Option<StepSort>,
    ) -> Result<()> {
        let tag = side.map_or(0, |side| (side as u32) << 16 | op as u32);
        let mut reader = self.stages[depth]
            .lane_owner(side, op)
            .due_reader(op, watermark, store)?;
        loop {
            let (timers, mut keys) = self.stages[depth]
                .lane_owner(side, op)
                .result_keys(op, &mut reader, store)?;
            if timers.is_empty() {
                return Ok(());
            }
            if let Some(side) = side {
                let join = self.stages[depth].join.as_ref().expect("a join");
                keys = join.join_keys(side, &keys)?.into_iter().map(Key::from).collect();
            }
            let sort = match sort {
                Some(sort) => sort,
                None => sort.insert(StepSort::begin(name.to_string())),
            };
            sort.add(store, tag, keys.iter().map(|key| &key[..]).zip(&timers))?;
        }
    }

    /// The timers of the next `chunk_keys` result keys of the sort, which is dropped when
    /// there are none left.
    fn sorted(&mut self, chunk_keys: usize, store: &mut StateStore) -> Result<Vec<(u32, Timer)>> {
        let Some((_, sort)) = &mut self.sort else {
            bail!("a step's sort is gone");
        };
        let rows = sort.next(store, chunk_keys)?;
        if rows.is_empty()
            && let Some((_, sort)) = self.sort.take()
        {
            sort.finish(store)?;
        }
        Ok(rows)
    }

    /// The next chunk of the sort [`Self::sort`] made, or `None` when it is done.
    pub(crate) fn sorted_chunk(&mut self, depth: usize, op: usize, store: &mut StateStore) -> Result<Option<Work>> {
        ensure!(
            matches!(&self.sort, Some((held, _)) if *held == Sorting::Operator { depth, op }),
            "a step's sort is of another operator"
        );
        let timers = self.sorted(self.stages[depth].chunk_keys, store)?;
        let timers = timers.into_iter().map(|(_, timer)| timer).collect();
        self.stages[depth].work_of(op, timers, store)
    }

    /// Whether a step has begun and not ended.
    pub(crate) fn step_begun(&self) -> bool {
        self.step.is_some()
    }

    /// Begin a step to `watermark`: the stages set their watermarks and tell the stages
    /// after them. `before` is what a stage before this pipeline's gated on, or `None`
    /// when none did. Returns the watermark the step began from, `None` if no stage here
    /// has anything to do (a stage that reads the watermark gates on its own).
    pub fn begin_step(&mut self, watermark: i64, before: Option<i64>, store: &mut StateStore) -> Result<Option<i64>> {
        self.began = None;
        self.feed(None, Msg::Step { watermark, before }, store)?;
        let began = self.began.take();
        if let Some(before) = began {
            self.step = Some((watermark, before));
        }
        Ok(began)
    }

    /// The step of a join of results: each side's lane begins it with a message down the
    /// lane, and the chunks are then cut by the join's key, so each is the same keys on
    /// every side and the join writes a key once, as one batch would.
    fn advance_join(&mut self, watermark: i64, store: &mut StateStore) -> Result<Kind> {
        let count = self.stages[0].join.as_ref().map_or(0, |join| join.sides.len());
        if self.lane_steps.iter().all(Option::is_none) {
            self.sort = None;
        }
        let (mut sides, mut drain, mut last) = (Vec::new(), Vec::new(), Vec::new());
        for s in 0..count {
            let before = match self.lane_steps[s] {
                Some((at, before)) => {
                    ensure!(at == watermark, "a side's step to {at} was resumed at {watermark}");
                    before
                }
                None => {
                    self.began = None;
                    self.feed(
                        Some(s),
                        Msg::Step {
                            watermark,
                            before: None,
                        },
                        store,
                    )?;
                    match self.began.take() {
                        Some(before) => {
                            self.lane_steps[s] = Some((watermark, before));
                            before
                        }
                        None => continue,
                    }
                }
            };
            sides.push((s, before));
            let join = self.stages[0].join.as_mut().expect("a join");
            let mut timed: Vec<usize> = (0..join.sides[s].ops.len())
                .filter(|&i| join.lane_owner_mut(s, i).has_timers(i))
                .collect();
            if let Some(i) = timed.pop() {
                last.push((s, i));
                drain.extend(timed.into_iter().map(|i| (s, i)));
            }
        }
        drain.reverse();
        Ok(Kind::Join {
            watermark,
            sides,
            drain,
            last,
        })
    }

    /// The next chunk of a join's step after its earlier operators are drained: the work of
    /// the next `chunk_keys` join keys, by operator. The first call sorts the due work of
    /// each side's last operator with timers (`last`) by the join's key. `None` when done.
    pub(crate) fn join_chunk(
        &mut self,
        last: &[(usize, usize)],
        watermark: i64,
        store: &mut StateStore,
    ) -> Result<Option<Vec<(usize, usize, Work)>>> {
        if self.sort.is_none() {
            let name = format!("join/{}/sort/{}", self.insert, self.stages[0].instance.0);
            let mut sort = None;
            for &(side, op) in last {
                self.add_to_sort(Some(side), 0, op, watermark, store, &name, &mut sort)?;
            }
            let Some(sort) = sort else {
                return Ok(None);
            };
            self.sort = Some((Sorting::Join, sort));
        }
        let rows = self.sorted(self.stages[0].chunk_keys, store)?;
        if rows.is_empty() {
            return Ok(None);
        }
        let mut by_operator: BTreeMap<u32, Vec<Timer>> = BTreeMap::new();
        for (tag, timer) in rows {
            by_operator.entry(tag).or_default().push(timer);
        }
        let mut out = Vec::with_capacity(by_operator.len());
        for (tag, mut timers) in by_operator {
            // Each operator takes its keys in the order of its timers.
            timers.sort_by(|a, b| (a.due, a.group, &a.key).cmp(&(b.due, b.group, &b.key)));
            let (s, i) = ((tag >> 16) as usize, (tag & 0xFFFF) as usize);
            if let Some(work) = self.stages[0].lane_owner(Some(s), i).work_of(i, timers, store)? {
                out.push((s, i, work));
            }
        }
        Ok(Some(out))
    }

    /// The one-batch form of a step: reach the watermark in the first stage that reads it,
    /// which sends the advance on to the stages after it, each of which advances its own as it
    /// gets it.
    pub(crate) fn advance_one(&mut self, watermark: i64, store: &mut StateStore) -> Result<Vec<Changes>> {
        if self.stages[0].join.is_some() {
            let sides = self.stages[0].join.as_ref().map_or(0, |join| join.sides.len());
            for s in 0..sides {
                self.feed(Some(s), Msg::Reach { watermark }, store)?;
            }
            self.assert_watermarks();
            return self.stages[0].join_step(store);
        }
        let out = self.feed(None, Msg::Reach { watermark }, store)?;
        self.assert_watermarks();
        Ok(out)
    }

    /// The rows of `keys` as the last checkpoint holds them, for the sink, in chunks of the
    /// same size a step uses. Called before any input is processed, with the state
    /// restored, for the keys the crashed run may have written.
    pub fn reemit<'a>(&'a mut self, keys: Vec<Vec<u8>>, store: &'a mut StateStore) -> Result<Step<'a>> {
        Ok(Step {
            pipeline: self,
            store,
            kind: Kind::Reemit { keys, at: 0 },
        })
    }

    /// The rows of one chunk of a re-emit: the terminal GROUP BY, which holds the keys'
    /// rows, is in the last stage (or the join stage).
    pub(crate) fn reemit_chunk(&mut self, keys: &[Vec<u8>], store: &mut StateStore) -> Result<Vec<Changes>> {
        let last = self.stages.len() - 1;
        self.stages[last].reemit_chunk(keys, store)
    }

    /// The pipeline cut into one pipeline per stage, each to run on a thread of its own
    /// (see [`crate::runtime`]): a stage takes the messages the stage before it sends
    /// ([`Self::receive`]), and what its last stage sends on is collected
    /// ([`Self::take_exported`]) for the next. A join of results is split by the runtime
    /// with [`Self::into_join_parts`] into its source stage, each side's earlier keyed
    /// stages and the join stage.
    pub fn into_segments(self) -> Vec<Pipeline> {
        if self.stages[0].join.is_some() {
            return vec![self];
        }
        let Pipeline {
            source,
            sink,
            insert,
            stages,
            plan,
            ..
        } = self;
        let last = stages.len() - 1;
        stages
            .into_iter()
            .enumerate()
            .map(|(k, stage)| Pipeline {
                source: source.clone(),
                sink: sink.clone(),
                insert: insert.clone(),
                stages: vec![stage],
                plan: plan.clone(),
                exported: Vec::new(),
                sends_on: k < last,
                step: None,
                sort: None,
                lane_steps: Vec::new(),
                began: None,
            })
            .collect()
    }

    /// Take in a message the stage before this pipeline sent. What reaches the sink comes back.
    pub fn receive(&mut self, message: Msg, store: &mut StateStore) -> Result<Vec<Changes>> {
        // A batch of rows may stop at a large close, where a step can run in chunks; the
        // instance then takes it with [`Self::take_stopped`].
        self.stages[0].may_stop = matches!(message, Msg::Rows(_) | Msg::Resume { .. }) && !self.steps_unchunked();
        let changes = self.feed(None, message, store)?;
        self.stages[0].may_stop = false;
        self.assert_watermarks();
        self.stages[0].merge(changes, store)
    }

    /// Where the last batch received stopped, if it did.
    pub(crate) fn take_stopped(&mut self) -> Option<crate::pipeline::Stopped> {
        self.stages[0].stopped.take()
    }

    /// What the last stage sent on since the last call, in order.
    pub fn take_exported(&mut self) -> Vec<Msg> {
        std::mem::take(&mut self.exported)
    }

    /// Whether its steps run as one batch each instead of in chunks.
    pub fn steps_unchunked(&self) -> bool {
        self.stages[0].one_chunk.is_some()
            || self.stages[0]
                .join
                .as_ref()
                .is_some_and(|join| join.sides.iter().any(|side| side.one_chunk.is_some()))
    }

    /// Whether the pipeline is a join of results, whose sides are split into stages by the
    /// runtime with [`Self::into_join_parts`].
    pub fn is_join(&self) -> bool {
        self.stages[0].join.is_some()
    }

    pub(crate) fn merge(&self, changes: Vec<Changes>, store: &mut StateStore) -> Result<Vec<Changes>> {
        self.stages[0].merge(changes, store)
    }

    pub(crate) fn saw_changes(&mut self, changes: &[Changes]) {
        self.stages[0].saw_changes(changes);
    }

    pub(crate) fn set_stepping(&mut self, on: bool) {
        for stage in self.every_stage_mut() {
            stage.set_stepping(on);
        }
    }

    pub(crate) fn end_step(&mut self) {
        if let (Some((watermark, before)), true) = (self.step, self.sends_on) {
            // The stages after this one run their own work of the step now, with every row
            // this one made for them already sent.
            self.exported.push(Msg::Advance { watermark, before });
        }
        self.step = None;
        self.sort = None;
        self.lane_steps.iter_mut().for_each(|step| *step = None);
    }

    pub(crate) fn join_step(&mut self, store: &mut StateStore) -> Result<Vec<Changes>> {
        self.stages[0].join_step(store)
    }

    /// The stage of the main chain at `depth`.
    pub(crate) fn stage_mut(&mut self, depth: usize) -> &mut Stage {
        &mut self.stages[depth]
    }

    pub(crate) fn stage_count(&self) -> usize {
        self.stages.len()
    }

    pub(crate) fn lane_depth_of(&self, side: usize, op: usize) -> usize {
        self.stages[0].join.as_ref().expect("a join").lane_depth_of(side, op)
    }

    /// How often operators of any stage were asked for work.
    #[cfg(test)]
    pub(crate) fn take_calls_total(&self) -> u64 {
        self.every_stage().map(|stage| stage.take_calls).sum()
    }

    /// How many stages the pipeline runs: those of the chain, or of every side's lane.
    #[cfg(test)]
    pub(crate) fn stage_total(&self) -> usize {
        match self.stages[0].join.as_ref() {
            Some(join) => (0..join.sides.len()).map(|s| join.lane_len(s)).sum(),
            None => self.stages.len(),
        }
    }

    #[cfg(test)]
    pub(crate) fn wm(&self) -> i64 {
        self.watermark_fields()[0][0]
    }

    #[cfg(test)]
    pub(crate) fn group_table(&self, i: usize) -> String {
        self.stages[0].group_table(i)
    }

    /// Which stages send every rise of the watermark.
    #[cfg(test)]
    pub(crate) fn time_driven_stages(&self) -> Vec<bool> {
        self.stages.iter().map(|stage| stage.time_driven).collect()
    }

    /// Make every stage run its row-wise segments one row at a time.
    #[cfg(test)]
    pub(crate) fn clear_waves(&mut self) {
        for stage in &mut self.stages {
            stage.waves.clear();
            if let Some(join) = &mut stage.join {
                for lane in join.all_stages_mut() {
                    lane.waves.clear();
                }
            }
        }
    }

    /// The first stage, for tests that read a stage's internals.
    #[cfg(test)]
    pub(crate) fn stage_ref(&self) -> &Stage {
        &self.stages[0]
    }

    /// The first stage, for tests that set a stage's internals.
    #[cfg(test)]
    pub(crate) fn stage0(&mut self) -> &mut Stage {
        &mut self.stages[0]
    }

    /// Operator `i` of the list, in the stage that runs it.
    #[cfg(test)]
    pub(crate) fn op_mut(&mut self, i: usize) -> &mut Op {
        let stage = self
            .stages
            .iter_mut()
            .find(|stage| i < stage.stage_end)
            .expect("an operator of the list");
        &mut stage.ops[i]
    }
}
