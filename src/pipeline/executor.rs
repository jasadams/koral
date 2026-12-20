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

/// The executor of one INSERT.
pub struct Pipeline {
    pub source: String,
    pub sink: String,
    /// The position of its INSERT in the script and of its branch ("2.0").
    pub insert: String,
    /// The stages, in order. For a join of results there is one: the join stage, which
    /// holds the join, whose lanes hold the stages of each side.
    stages: Vec<Stage>,
    /// Further owners of a stage (a test setting): each takes the changes of its key groups.
    owners: Vec<Vec<Stage>>,
    /// Changes sent to two owners as two halves.
    halves: u64,
    plan: Arc<physical::Plan>,
    /// What the last stage of the stages held sent on, for the stage after them, which runs
    /// elsewhere (see [`Self::into_segments`]); empty for a pipeline that holds every stage.
    exported: Vec<Msg>,
    /// A step's end is sent on as an advance (see [`Self::into_segments`]).
    sends_on: bool,
    /// The step in progress (to which watermark, from which), kept across a park.
    step: Option<(i64, i64)>,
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
        Self::build_with_owners(state, job, plan, sink, 1)
    }

    /// Build a pipeline as its stages, a GROUP BY over changes that another GROUP BY of a
    /// different key feeds running as `owners` key-group owners (1 in production).
    pub fn build_with_owners(
        state: &SessionState,
        job: &Job,
        plan: &LogicalPlan,
        sink: &TableDef,
        owners: usize,
    ) -> Result<(Pipeline, BTreeSet<String>)> {
        ensure!(
            owners >= 1,
            "key_group_owners must be at least 1: a stage with 0 owners has nobody to run on"
        );
        let (head, used) = Stage::build_whole(state, job, plan, sink)?;
        let mut head = Some(head);
        let planned = physical::plan(head.as_ref().expect("built above"));
        let mut stages = Vec::new();
        let mut extra: Vec<Vec<Stage>> = Vec::new();
        let mut built_owners = false;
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
            extra.push(Vec::new());
        } else {
            let mut instances = Vec::new();
            for (k, stage) in planned.stages.iter().enumerate() {
                let range = stage.parts[0].ops.clone();
                let mut instance = match head.take() {
                    Some(first) if k == 0 => first,
                    _ => Stage::build_whole(state, job, plan, sink)?.0,
                };
                instance.set_range(range.clone());
                let mut more = Vec::new();
                if k > 0 && owners > 1 && matches!(stage.inputs[0].kind, physical::EdgeKind::HalfChanges(_)) {
                    // A GROUP BY over changes has no calendar or watch, so no step makes work
                    // due in it: the owners other than the first never need advancing. What
                    // they send on would have no one to deliver it, so the stage is the last.
                    ensure!(
                        k + 1 == planned.stages.len(),
                        "a stage run as several owners is the last stage of its INSERT"
                    );
                    built_owners = true;
                    ensure!(
                        matches!(&instance.ops[range.start], Op::Group(g) if g.reads_changes() && !g.can_be_due()),
                        "a stage run as several owners begins with a GROUP BY over changes that no watermark makes due"
                    );
                    for _ in 1..owners {
                        let mut owner = Stage::build_whole(state, job, plan, sink)?.0;
                        owner.set_range(range.clone());
                        more.push(owner);
                    }
                }
                instances.push((instance, more));
            }
            for (instance, more) in instances {
                stages.push(instance);
                extra.push(more);
            }
        }
        ensure!(
            owners == 1 || built_owners,
            "key_group_owners is {owners}, but INSERT INTO {} has no GROUP BY over another GROUP BY's changes on a different key to run as several owners",
            stages[0].sink
        );
        let insert = stages[0].insert.clone();
        let sides = stages[0].join.as_ref().map_or(0, |join| join.sides.len());
        let mut pipeline = Pipeline {
            source: stages[0].source.clone(),
            sink: stages[0].sink.clone(),
            insert,
            stages,
            owners: extra,
            halves: 0,
            plan: Arc::new(planned),
            exported: Vec::new(),
            sends_on: false,
            step: None,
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
            owners: vec![Vec::new()],
            halves: 0,
            plan: Arc::new(planned),
            exported: Vec::new(),
            sends_on: false,
            step: None,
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

    fn every_stage(&self) -> impl Iterator<Item = &Stage> {
        self.stages.iter().chain(self.owners.iter().flatten())
    }

    fn every_stage_mut(&mut self) -> impl Iterator<Item = &mut Stage> {
        self.stages.iter_mut().chain(self.owners.iter_mut().flatten())
    }

    fn head(&self) -> &Stage {
        &self.stages[0]
    }

    /// Name the INSERT (and branch of its `UNION ALL`s) the pipeline belongs to, which
    /// names its stored state. Each side of a join has state of its own.
    pub fn set_insert(&mut self, insert: String) {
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

    pub fn over_capacity(&self) -> bool {
        self.every_stage().any(Stage::over_capacity)
    }

    /// The groups the pipeline holds in memory.
    pub fn groups_in_memory(&self) -> usize {
        self.every_stage().map(Stage::groups_in_memory).sum()
    }

    pub fn largest_step_batch(&self) -> usize {
        self.every_stage().map(Stage::largest_step_batch).max().unwrap_or(0)
    }

    /// How many changes were sent to two owners as two halves.
    pub fn half_changes(&self) -> u64 {
        self.halves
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
        for owner in self.owners.iter_mut().flatten() {
            out.extend(owner.snapshot(store)?);
        }
        // The owners of a stage store the same operator keys: the arrival counter kept is
        // the highest, so none restarts below numbers its groups hold.
        if self.owners.iter().any(|owners| !owners.is_empty()) {
            let mut highest: BTreeMap<String, Vec<u8>> = BTreeMap::new();
            out.retain(|(key, value)| {
                if !key.ends_with("/arrivals") {
                    return true;
                }
                let number =
                    |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().expect("an arrival counter is eight bytes"));
                let entry = highest.entry(key.clone()).or_insert_with(|| value.clone());
                if number(value) > number(entry) {
                    *entry = value.clone();
                }
                false
            });
            out.extend(highest);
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

    /// Give a message to a stage; a stage run as several owners splits a GROUP BY's changes
    /// between them, in turn, and every owner follows the watermark.
    fn apply_at(
        &mut self,
        lane: Option<usize>,
        depth: usize,
        message: Msg,
        store: &mut StateStore,
    ) -> Result<Vec<Changes>> {
        if lane.is_some() || self.owners[depth].is_empty() {
            let applied = self.stage_at(lane, depth).apply(message, store)?;
            if applied.began.is_some() {
                self.began = applied.began;
            }
            return Ok(applied.changes);
        }
        match message {
            Msg::Updates(updates) => {
                let count = 1 + self.owners[depth].len();
                let Op::Group(over) = &self.stages[depth].ops[self.stages[depth].stage_start] else {
                    unreachable!("a stage entered by changes begins with a GROUP BY over them")
                };
                let (parts, halves) = over.split_updates(updates, count)?;
                self.halves += halves as u64;
                let mut out = Vec::new();
                for (owner, part) in parts.into_iter().enumerate() {
                    if part.is_empty() {
                        continue;
                    }
                    let stage = if owner == 0 {
                        &mut self.stages[depth]
                    } else {
                        &mut self.owners[depth][owner - 1]
                    };
                    out.extend(stage.enter_updates(part, store)?);
                }
                let Some(first) = out.first() else {
                    return Ok(Vec::new());
                };
                let batch = concat_batches(&first.batch.schema(), out.iter().map(|c| &c.batch))?;
                let deleted = BooleanArray::from_iter(out.iter().flat_map(|c| match &c.deleted {
                    Some(d) => d.iter().map(|v| Some(v == Some(true))).collect::<Vec<_>>(),
                    None => vec![Some(false); c.batch.num_rows()],
                }));
                Ok(vec![Changes {
                    batch,
                    deleted: Some(deleted),
                }])
            }
            message @ (Msg::Mark(_) | Msg::Rewind(_) | Msg::Reach { .. } | Msg::Advance { .. } | Msg::Step { .. }) => {
                for owner in &mut self.owners[depth] {
                    owner.apply(clone_message(&message), store)?;
                }
                let applied = self.stages[depth].apply(message, store)?;
                if applied.began.is_some() {
                    self.began = applied.began;
                }
                Ok(applied.changes)
            }
            Msg::Rows(_) => bail!("a stage run as several owners takes changes, not rows"),
        }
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
    /// lane, then every side's work is taken at once, so each chunk is the same range of keys
    /// on every side and the join writes a key once, as one batch would.
    fn advance_join(&mut self, watermark: i64, store: &mut StateStore) -> Result<Kind> {
        let sides = self.stages[0].join.as_ref().map_or(0, |join| join.sides.len());
        let mut taken: Vec<(usize, i64, Vec<TakenWork>)> = Vec::new();
        for s in 0..sides {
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
            // Every operator's work for the step, so the chunk loop can give a chunk's
            // share back and run the side's operators in order for its keys.
            let mut work = Vec::new();
            let join = self.stages[0].join.as_mut().expect("a join");
            for i in 0..join.sides[s].ops.len() {
                if let Some(taken) = join.lane_owner_mut(s, i).take_op(i, watermark)? {
                    work.push(taken);
                }
            }
            // Each side's items in its own result's key format.
            for taken in &mut work {
                taken.keys = join
                    .lane_owner_mut(s, taken.op)
                    .producer_keys(taken.op, &mut taken.taken, store)?;
            }
            taken.push((s, before, work));
        }
        // Order every key by the join's key, which orders the combined rows.
        let chunk_keys = self.stages[0].chunk_keys;
        let join = self.stages[0].join.as_ref().expect("a join");
        let mut all: Vec<Key> = Vec::new();
        for (side, _, work) in &mut taken {
            for taken in work {
                taken.order = join.join_keys(*side, &taken.keys)?.into_iter().map(Key::from).collect();
                all.extend(taken.order.iter().cloned());
            }
        }
        all.sort_unstable();
        all.dedup();
        // Each chunk starts at a whole key, so a key is never split between chunks.
        let bounds: Vec<Key> = all.iter().step_by(chunk_keys).cloned().collect();
        let mut lanes = Vec::with_capacity(taken.len());
        for (side, before, work) in taken {
            let mut producers = Vec::with_capacity(work.len());
            for work in work {
                producers.push(Producer {
                    op: work.op,
                    chunks: work.taken.chunks(&work.order, &bounds)?,
                });
            }
            lanes.push(Lane {
                side,
                before,
                producers,
            });
        }
        Ok(Kind::Join {
            watermark,
            lanes,
            bounds,
            at: 0,
        })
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
    /// ([`Self::take_exported`]) for the next. A join of results stays one pipeline: its
    /// sides' stages and the join share one thread.
    pub fn into_segments(self) -> Vec<Pipeline> {
        if self.stages[0].join.is_some() {
            return vec![self];
        }
        let Pipeline {
            source,
            sink,
            insert,
            stages,
            owners,
            plan,
            ..
        } = self;
        let last = stages.len() - 1;
        stages
            .into_iter()
            .zip(owners)
            .enumerate()
            .map(|(k, (stage, owners))| Pipeline {
                source: source.clone(),
                sink: sink.clone(),
                insert: insert.clone(),
                stages: vec![stage],
                owners: vec![owners],
                halves: 0,
                plan: plan.clone(),
                exported: Vec::new(),
                sends_on: k < last,
                step: None,
                lane_steps: Vec::new(),
                began: None,
            })
            .collect()
    }

    /// Take in a message the stage before this pipeline sent. What reaches the sink comes back.
    pub fn receive(&mut self, message: Msg, store: &mut StateStore) -> Result<Vec<Changes>> {
        let changes = self.feed(None, message, store)?;
        self.assert_watermarks();
        self.stages[0].merge(changes, store)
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

    /// Whether the pipeline is a join of results, which runs its sides' stages on one thread.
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

    /// Give work for a join's side back to its operator.
    pub(crate) fn give_back_to(&mut self, side: usize, op: usize, work: Work) -> Result<()> {
        self.stages[0].give_back_to(side, op, work)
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
        for owner in self.owners.iter_mut().flatten() {
            owner.waves.clear();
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

fn clone_message(message: &Msg) -> Msg {
    match message {
        Msg::Mark(w) => Msg::Mark(*w),
        Msg::Rewind(w) => Msg::Rewind(*w),
        Msg::Reach { watermark } => Msg::Reach { watermark: *watermark },
        Msg::Advance { watermark, before } => Msg::Advance {
            watermark: *watermark,
            before: *before,
        },
        Msg::Step { watermark, before } => Msg::Step {
            watermark: *watermark,
            before: *before,
        },
        _ => unreachable!("only watermark messages are shared between owners"),
    }
}
