//! Starting a planned job: its stages as instances, and the coordinator that runs them.
//!
//! A job runs as parallel instances on threads of their own ([`crate::runtime`]). One
//! reader task per source partition fetches compressed batches and unpacks one record batch
//! at a time, holding at most `--read-buffer-size` unpacked bytes per partition, decoding up
//! to `--cores` groups at once in the job, and puts the resulting slices in the inbox of the
//! *source instance* that owns the partition (`p % --cores`). A source instance stamps each row with the watermark the rows
//! before it set, keeps the offsets of its partitions and runs the first stage of every
//! `INSERT` on its table; each later stage runs as one instance per core (or one, with a
//! reason), each reading a channel from every instance before it. Every instance that hands
//! rows to a sink has a writer task of its own (`--cores` writers per sink), which encodes
//! rows into a Kafka producer's batches and sends those that are ready.
//!
//! An instance counts a batch's input as taken when it takes it, and checkpoints are
//! aligned barriers (see [`crate::runtime`]): an instance flushes its sinks before it
//! acknowledges a barrier, and one commit follows every acknowledgement, so a checkpoint
//! never records input whose output was not written: after a crash the job resumes from its
//! last checkpoint and may write some rows again (at-least-once delivery). A step that runs
//! while a checkpoint is pending is parked between chunks, and the input its instance reads
//! ahead is stored with the checkpoint.
//!
//! Each `INSERT` is run as its stages (see [`crate::pipeline::physical`]); the log prints
//! the plan at start. [`run`] opens the store and the topics, builds every instance, and
//! hands them to the coordinator, which starts them in phases: re-emit what a crashed run
//! may have written, finish a step the checkpoint left unfinished (the drain), and read.

use crate::connector::{Clients, Decoding, KafkaSink, KafkaSource, refuse_producer_options, wait_for_topic};
use crate::pipeline::physical::{self, EdgeKind, Parallelism};
use crate::pipeline::{JoinSource, Pipeline};
use crate::runtime::{
    Control, Dataflow, Exchange, Flags, Item, JoinSourceOut, KeyedInstance, Route, SourceInsert, SourceInstance,
    SourceSide, Wires, run_dataflow, stored_stash,
};
use crate::sql::Job;
use crate::state::{Offsets, Store};
use anyhow::{Context, Result, anyhow, bail, ensure};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// How to run a job.
#[derive(Debug, Clone)]
pub struct JobConfig {
    /// Where checkpoints are kept. A job resumes from the checkpoint found here.
    pub state_dir: PathBuf,
    pub checkpoint_interval: Duration,
    /// The state store's tuning settings; see the type for what one not given means.
    pub state_store: crate::state::options::StateStoreOptions,
    /// The keys of a continuously updated GROUP BY, or of a window, that are kept in
    /// memory, and that may change between two checkpoints; the rest stay in the state
    /// store. Divided among the instances of a stage that runs on every core (at least one
    /// each).
    pub group_cache: usize,
    /// The most unpacked bytes each source partition's reader may hold: the batch being
    /// unpacked, the records and rows being decoded, and the slices waiting for the
    /// source instance. 0 is refused.
    pub read_buffer_size: usize,
    /// How many cores the job may use: the source instances (and so the first stage's
    /// instances), the decoding groups run at once, the instances of keyed stages and the
    /// writers of each sink. 0 is refused.
    pub cores: usize,
    /// The due timers one chunk of a step takes, at most: [`crate::pipeline::STEP_CHUNK_KEYS`]
    /// in production. A test sets it above the work a step of its job has due to run each
    /// step as one unbounded batch, and compares the rows.
    pub chunk_keys: usize,
    /// The messages a channel between two instances holds, at most: 2 in production. A
    /// test sets 1 to stress the deadlock freedom of the instances' waits.
    pub channel_capacity: usize,
    /// A test setting, called at points of a checkpoint and a start-up with the point's
    /// name: `"reemit"` (an instance is about to re-emit), `"acks"` (every instance has
    /// cut checkpoint n, before it is committed), `"commit"` (in the commit, before the
    /// store is written: an `Err` is a failed commit), `"committed"` (after the commit,
    /// before the instances are told), `"stashed"` (after the commit of a checkpoint that
    /// holds input a parked step read ahead), `"parked-committed"` (after a commit whose
    /// checkpoint cut a parked step), `"parked"` (an instance parked a step and reads
    /// ahead to the barriers), `"batch"` (a source instance took a batch of input),
    /// `"rows-read:<n>"` (a source instance has read n rows of input so far),
    /// `"source-barrier"` (a source instance was triggered, before it sends the barrier) and
    /// `"source-cut"` (a source instance cut a checkpoint, before it acks). An `Err` ends
    /// the job. `None` in production.
    pub hook: Option<fn(&str) -> Result<()>>,
}

/// What a job did, returned when it stops.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct JobReport {
    pub rows_read: u64,
    pub rows_written: u64,
    pub checkpoints: u64,
    /// The most rows one batch of a step held on its way to the sink, across every pipeline
    /// (see [`crate::pipeline::Pipeline::largest_step_batch`]).
    pub largest_step_batch: usize,
    /// The most unpacked bytes any source partition's reader held at once, against
    /// `--read-buffer-size`.
    pub largest_read_held: usize,
    /// The most keys one instance held in memory after a message or a chunk of a step,
    /// before any checkpoint.
    pub most_groups_in_memory: usize,
    /// The most state writes one instance had pending after a message or a chunk of a
    /// step, before any checkpoint.
    pub most_pending_writes: usize,
    /// Changes sent to two key-group owners as two halves.
    pub half_changes: u64,
    /// The most rows of input one instance held stored at a checkpoint it cut inside a
    /// step: what it had read ahead of the barriers, and had not yet run (input stored by
    /// an earlier run counts when it is read back, not before).
    pub largest_stash: usize,
    /// Rows a parked step's instance read ahead before any checkpoint was triggered: none,
    /// as it waits for the trigger before it reads a channel.
    pub stashed_before_a_trigger: u64,
    /// The most rows of input one instance still had to run that an earlier checkpoint
    /// had stored.
    pub most_carried_rows: usize,
    /// The most of those still held in memory (they are read from the store as they run).
    pub most_carried_rows_in_memory: usize,
    /// The most rows one message held that a keyed instance ran.
    pub largest_message: usize,
    /// Rows windows dropped because their window had already closed.
    pub late_rows: u64,
    /// The most bytes of window state (keys and values, nothing else) one instance wrote
    /// at one checkpoint.
    pub largest_window_checkpoint_bytes: u64,
    /// The rows each source instance took, by instance name ("source events @2").
    pub source_rows: BTreeMap<String, u64>,
    /// The rows each keyed instance took in from the stage before it, by instance name.
    pub keyed_rows: BTreeMap<String, u64>,
    /// The rows each keyed instance wrote to its sink, by instance name (only instances
    /// that wrote a row). Used by `keyed::every_aggregate_kind_is_exact_per_key_at_four_cores_against_one`,
    /// `keyed::merge_from_a_joined_result_is_exact_per_key_at_four_cores` and
    /// `keyed::a_stream_sink_fed_by_a_keyed_stage_receives_rows_from_several_sink_instances`.
    pub keyed_written: BTreeMap<String, u64>,
    /// The logged keys each keyed instance re-emitted at start-up, by instance name (only
    /// instances that re-emitted a key). Used by
    /// `keyed::a_reemitted_key_reaches_its_owner_at_four_after_a_restart_from_two`.
    pub keyed_reemitted: BTreeMap<String, u64>,
    /// Nanoseconds spent filling the timer buffers of calendar GROUP BYs at start-up, summed over the
    /// instances (which restore one after another while the run is built).
    pub schedule_scan_nanos: u64,
}

/// What the start-up checks need to know of one INSERT (or branch of its `UNION ALL`).
#[derive(Clone)]
struct BranchInfo {
    insert: String,
    sink: String,
    source: String,
    query: String,
    definitions: Vec<String>,
}

/// Run a job until every source is finished (bounded sources) or `stop` is set.
pub async fn run(job: Job, config: &JobConfig, stop: watch::Receiver<bool>) -> Result<JobReport> {
    if config.cores == 0 {
        bail!("--cores must be at least 1: 0 cores leaves a job nothing to run on");
    }
    if config.read_buffer_size == 0 {
        bail!("--read-buffer-size must be at least 1: 0 bytes leaves a reader unable to hold a batch");
    }
    if config.cores > crate::keygroup::MAX_KEY_GROUPS {
        bail!(
            "--cores must be at most {}: there are only that many key groups",
            crate::keygroup::MAX_KEY_GROUPS
        );
    }
    if config.channel_capacity == 0 {
        bail!("the channel capacity must be at least 1: a channel that holds nothing cannot carry a message");
    }
    std::fs::create_dir_all(&config.state_dir)
        .with_context(|| format!("create state directory {}", config.state_dir.display()))?;
    let store = Arc::new(Store::open(&config.state_dir, &config.state_store)?);
    let restored = store.offsets()?;
    let format = check_store_format(&store, &restored)?;
    // A checkpoint holding a parked step or unrun input is recovered at its own parallelism first (so
    // every instance gets back its own stash and step), checkpointed, and then the job is
    // rebuilt at the parallelism asked for.
    if format.unfinished
        && let Some(old) = format.parallelism
        && old != config.cores
    {
        tracing::info!(stored_parallelism = old, "recovering at stored parallelism");
        let old_config = JobConfig {
            cores: old,
            ..config.clone()
        };
        let _ = run_once(
            &job,
            &old_config,
            stop.clone(),
            store.clone(),
            restored.clone(),
            true,
            format,
        )
        .await?;
        tracing::info!(parallelism = config.cores, "switching to the requested parallelism");
        let restored = store.offsets()?;
        let format = check_store_format(&store, &restored)?;
        return run_once(&job, config, stop, store, restored, false, format).await;
    }
    run_once(&job, config, stop, store, restored, false, format).await
}

/// One run of a job: at `config.cores`, against the open `store`. A recovery-only run
/// only re-emits, drains and checkpoints with no input read, then stops.
#[allow(clippy::too_many_arguments)]
async fn run_once(
    job: &Job,
    config: &JobConfig,
    mut stop: watch::Receiver<bool>,
    store: Arc<Store>,
    restored: Offsets,
    recover_only: bool,
    format: StoredFormat,
) -> Result<JobReport> {
    let state = job.context.state();
    let mut clients = Clients::default();
    let cores = config.cores;
    let stored_parallelism = format.parallelism;
    let stored_unfinished = format.unfinished;

    // Each INSERT's stages, built as the instances that will run them.
    let mut branches: Vec<Branch> = Vec::new();
    // A stored watermark that cannot be resumed from is reported after the job's stored
    // state has been checked against the job (a changed job is refused for the change it
    // made, not for state the changed job never wrote). Construction finishes with
    // placeholder watermarks, and nothing runs when this is set.
    let mut watermark_error: Option<anyhow::Error> = None;
    // State table or MERGE view -> (INSERT position, sink) of the INSERT using it.
    let mut owners: BTreeMap<String, (usize, String)> = BTreeMap::new();
    for (i, insert) in job.inserts.iter().enumerate() {
        for (b, branch) in crate::pipeline::branches(&insert.plan)?.iter().enumerate() {
            let build = || -> Result<(Pipeline, BTreeSet<String>)> {
                let (mut pipeline, used) = Pipeline::build(&state, job, branch, &job.tables[&insert.sink])?;
                pipeline.set_insert(format!("{i}.{b}"));
                pipeline.set_group_cache(config.group_cache);
                pipeline.set_chunk_keys(config.chunk_keys);
                Ok((pipeline, used))
            };
            let (base, used) = build()?;
            // Each state table and MERGE view belongs to one INSERT for now, so writes
            // happen in one order. Sharing them between INSERTs comes in a later milestone.
            for name in used {
                if let Some(other) = owners.insert(name.clone(), (i, insert.sink.clone())) {
                    if other.0 == i {
                        bail!(
                            "{name} is used by more than one branch of a UNION ALL in INSERT INTO {}; each state table may be used by one branch for now",
                            insert.sink
                        );
                    }
                    bail!(
                        "{name} is used by both INSERT INTO {} and INSERT INTO {}; one INSERT per state table is supported for now",
                        other.1,
                        insert.sink
                    );
                }
            }
            let plan = base.shared_plan();
            for line in plan.lines() {
                tracing::info!("{line}");
            }
            let join = base.is_join();
            let info = BranchInfo {
                insert: base.insert.clone(),
                sink: base.sink.clone(),
                source: base.source.clone(),
                query: base.query().to_string(),
                definitions: base.definition_keys(),
            };
            let local = !join && matches!(plan.stages[0].parallelism, Parallelism::Instances);
            let mut first = Vec::new();
            let mut join_sources = Vec::new();
            let mut keyed_stages = Vec::new();
            if join {
                // Split the join branch into its source stage, each side's earlier keyed
                // stages, and the join stage (with each side's last GROUP BY).
                let copies = cores;
                let mut built = Vec::with_capacity(copies);
                built.push(base);
                for _ in 1..copies {
                    built.push(build()?.0);
                }
                let join_stage_id = plan
                    .stages
                    .iter()
                    .rposition(|stage| stage.parts.iter().any(|part| part.lane == physical::Lane::Main))
                    .ok_or_else(|| anyhow!("INSERT INTO {}: no join stage in its plan", info.sink))?;
                let mut lane_instances: BTreeMap<usize, Vec<Pipeline>> = BTreeMap::new();
                let mut join_instances = Vec::with_capacity(copies);
                for pipeline in built {
                    let parts = pipeline.into_join_parts(&plan)?;
                    join_sources.push(parts.source);
                    for (_, plan_stage, lane) in parts.lanes {
                        lane_instances.entry(plan_stage).or_default().push(lane);
                    }
                    join_instances.push(parts.join);
                }
                for source in &mut join_sources {
                    source.set_instance(0, cores);
                }
                for (plan_stage, instances) in lane_instances {
                    let count = stage_instances(&plan.stages[plan_stage].parallelism, cores);
                    let mut instances = instances;
                    ensure!(
                        instances.len() >= count,
                        "INSERT INTO {} stage {plan_stage}: {count} instances planned, {} built",
                        info.sink,
                        instances.len()
                    );
                    instances.truncate(count);
                    for (index, pipeline) in instances.iter_mut().enumerate() {
                        pipeline.set_instance(index, count);
                        pipeline.set_group_cache(instance_group_cache(config.group_cache, count));
                    }
                    keyed_stages.push((plan_stage, instances));
                }
                let count = stage_instances(&plan.stages[join_stage_id].parallelism, cores);
                let mut instances = join_instances;
                ensure!(
                    instances.len() >= count,
                    "INSERT INTO {} join stage: {count} instances planned, {} built",
                    info.sink,
                    instances.len()
                );
                instances.truncate(count);
                for (index, pipeline) in instances.iter_mut().enumerate() {
                    pipeline.set_instance(index, count);
                    pipeline.set_group_cache(instance_group_cache(config.group_cache, count));
                    pipeline.set_join_key_orders();
                }
                keyed_stages.push((join_stage_id, instances));
            } else {
                let copies = cores;
                let mut built = Vec::with_capacity(copies);
                built.push(base);
                for _ in 1..copies {
                    built.push(build()?.0);
                }
                let m = plan.stages.len();
                let mut per_stage: Vec<Vec<Pipeline>> = (0..m).map(|_| Vec::new()).collect();
                for pipeline in built {
                    let segments = pipeline.into_segments();
                    ensure!(
                        segments.len() == m,
                        "INSERT INTO {}: the plan has {m} stages, but the executor built {}",
                        info.sink,
                        segments.len()
                    );
                    for (k, segment) in segments.into_iter().enumerate() {
                        per_stage[k].push(segment);
                    }
                }
                let start = if local {
                    let count = stage_instances(&plan.stages[0].parallelism, cores);
                    let mut instances: Vec<Pipeline> = per_stage[0].drain(..count).collect();
                    for (index, pipeline) in instances.iter_mut().enumerate() {
                        pipeline.set_instance(index, count);
                        pipeline.set_group_cache(instance_group_cache(config.group_cache, count));
                    }
                    first = instances;
                    1
                } else {
                    0
                };
                for (k, planned) in plan.stages.iter().enumerate().skip(start) {
                    let count = stage_instances(&planned.parallelism, cores);
                    let mut instances: Vec<Pipeline> = per_stage[k].drain(..count).collect();
                    ensure!(
                        instances.len() == count,
                        "INSERT INTO {} stage {k}: planned {count} instances, built {}",
                        info.sink,
                        instances.len()
                    );
                    for (index, pipeline) in instances.iter_mut().enumerate() {
                        pipeline.set_instance(index, count);
                        pipeline.set_group_cache(instance_group_cache(config.group_cache, count));
                    }
                    keyed_stages.push((k, instances));
                }
            }
            keyed_stages.sort_by_key(|(plan_stage, _)| *plan_stage);
            branches.push(Branch {
                info,
                plan,
                join,
                first,
                join_sources,
                keyed: keyed_stages
                    .into_iter()
                    .map(|(plan_stage, instances)| KeyedStage { plan_stage, instances })
                    .collect(),
            });
        }
    }
    for (name, table) in &job.tables {
        if let Some(key) = &table.primary_key
            && owners.contains_key(name)
        {
            store.check_layout(name, &table.schema, key)?;
        }
    }
    let infos: Vec<BranchInfo> = branches.iter().map(|b| b.info.clone()).collect();
    // Check logged keys against the job's queries before any stage reads them: a changed
    // query's logged keys may not even decode in the new query's key format.
    check_logged_queries(&infos, &store)?;
    // Producer settings on a table no INSERT writes to would be ignored.
    for branch in &branches {
        let source = &branch.info.source;
        if !branches.iter().any(|b| &b.info.sink == source) {
            refuse_producer_options(&job.tables[source])?;
        }
    }
    // Fetch limits on a table no INSERT reads would be ignored. A table both read and
    // written keeps them for its source side.
    let source_tables: BTreeSet<&str> = branches.iter().map(|b| b.info.source.as_str()).collect();
    let sink_tables: BTreeSet<&str> = branches.iter().map(|b| b.info.sink.as_str()).collect();
    for name in sink_tables {
        if !source_tables.contains(name) {
            let table = &job.tables[name];
            for key in ["properties.max.partition.fetch.bytes", "properties.fetch.max.bytes"] {
                if table.options.contains_key(key) {
                    bail!(
                        "table {}: '{key}' applies to sources, but this table is only written to",
                        table.name
                    );
                }
            }
        }
    }
    // Sinks first: opening one creates its topic, which another INSERT of this job may
    // read, and a source waits for its topic to exist. Each has a writer per instance that
    // hands it rows.
    let mut sinks: BTreeMap<String, Vec<Arc<KafkaSink>>> = BTreeMap::new();
    for branch in &branches {
        let name = &branch.info.sink;
        if !sinks.contains_key(name) {
            let writers = KafkaSink::open_instances(&job.tables[name], &mut clients, cores).await?;
            sinks.insert(name.clone(), writers.into_iter().map(Arc::new).collect());
        }
    }
    // One budget of decoding groups for the whole job: however many partitions fetch
    // together, at most `--cores` groups decode at once.
    let decoding = Arc::new(tokio::sync::Semaphore::new(cores));
    let mut sources: BTreeMap<String, Vec<KafkaSource>> = BTreeMap::new();
    for name in branches.iter().map(|b| b.info.source.clone()).collect::<BTreeSet<_>>() {
        let table = &job.tables[&name];
        let watermarks = store
            .meta(&watermark_key(&name))?
            .map(|bytes| serde_json::from_slice::<BTreeMap<i32, i64>>(&bytes))
            .transpose()?;
        if !wait_for_topic(table, &mut clients, &mut stop).await? {
            tracing::info!("job stopped while waiting for its source topics");
            return Ok(JobReport::default());
        }
        sources.insert(
            name.clone(),
            KafkaSource::open(
                table,
                &mut clients,
                restored.get(&name),
                watermarks.as_ref(),
                &state,
                Decoding {
                    budget: decoding.clone(),
                    instances: cores,
                    read_buffer_size: config.read_buffer_size,
                },
            )
            .await?,
        );
    }
    // Wire the instances. A stage restores the state its operators stored (and refuses a
    // query that changed since).
    let (cancel, cancel_rx) = crate::runtime::cancellation();
    let (events_tx, events) = tokio::sync::mpsc::unbounded_channel();
    let flags = Arc::new(Flags::default());
    let wires = Wires {
        cancel: cancel_rx,
        events: events_tx,
        flags: flags.clone(),
        hook: config.hook,
    };
    // Every instance's control channel and name, by id.
    let mut controls: Vec<crossbeam_channel::Sender<Control>> = Vec::new();
    let mut names: Vec<String> = Vec::new();
    let mut new_control = |name: String| -> (usize, crossbeam_channel::Receiver<Control>) {
        let (tx, rx) = crossbeam_channel::unbounded();
        controls.push(tx);
        names.push(name);
        (controls.len() - 1, rx)
    };
    let mut source_instances: Vec<SourceInstance> = Vec::new();
    // Per table: the position of its instances in `source_instances`.
    let mut at: BTreeMap<String, usize> = BTreeMap::new();
    for (name, instances) in sources {
        at.insert(name.clone(), source_instances.len());
        for source in instances {
            let (id, control) = new_control(format!("source {name} @{}", source.instance));
            let part = store.part(&format!("source-{name}-{}", source.instance));
            source_instances.push(SourceInstance {
                id,
                source,
                store: part,
                inserts: Vec::new(),
                control,
                wires: wires.clone(),
            });
        }
    }
    let mut keyed_instances: Vec<KeyedInstance> = Vec::new();
    let mut reemit: BTreeMap<usize, Vec<Vec<u8>>> = BTreeMap::new();
    let mut drain: BTreeMap<usize, Option<i64>> = BTreeMap::new();
    let capacity = config.channel_capacity;
    for branch in branches {
        let Branch {
            info,
            plan,
            join,
            first,
            join_sources,
            keyed,
        } = branch;
        let first_source = at[&info.source];
        let source_range = first_source..first_source + cores;
        // The watermark the checkpoint stored for the table, which a keyed stage drains to.
        let finished = source_instances[source_range.clone()]
            .iter()
            .all(|s| s.source.finished());
        let live = source_instances[source_range.clone()]
            .iter()
            .filter_map(|s| s.source.watermark())
            .min();
        let sink = sinks[&info.sink].clone();

        // Keyed stages of this branch, by their plan stage id, with the channels each
        // instance will read and (unless it is the last stage) write.
        let mut keyed: Vec<KeyedStage> = keyed;
        let by_plan: BTreeMap<usize, usize> = keyed
            .iter()
            .enumerate()
            .map(|(idx, stage)| (stage.plan_stage, idx))
            .collect();
        let mut inputs: Vec<Vec<Vec<crossbeam_channel::Receiver<Item>>>> = keyed
            .iter()
            .map(|stage| (0..stage.instances.len()).map(|_| Vec::new()).collect())
            .collect();
        let mut outs: Vec<Option<Vec<Exchange>>> = keyed.iter().map(|_| None).collect();

        let join_plan = if join {
            Some(
                plan.stages
                    .iter()
                    .rposition(|stage| stage.parts.iter().any(|part| part.lane == physical::Lane::Main))
                    .expect("a join stage"),
            )
        } else {
            None
        };
        let join_routers: Vec<crate::group::Router> = match join_plan {
            Some(jp) => {
                let idx = by_plan[&jp];
                let side_count = plan.stages[jp]
                    .parts
                    .iter()
                    .filter(|part| matches!(part.lane, physical::Lane::Side(_)))
                    .count();
                (0..side_count)
                    .map(|side| keyed[idx].instances[0].join_side_router(side))
                    .collect::<Result<_>>()?
            }
            None => Vec::new(),
        };

        // Source edges.
        if join {
            let sides = join_sources[0].sides.len();
            let join_plan = join_plan.expect("a join stage");
            let join_idx = by_plan[&join_plan];
            let join_count = keyed[join_idx].instances.len();
            let mut side_first = vec![join_plan; sides];
            for stage in &keyed {
                for part in &plan.stages[stage.plan_stage].parts {
                    if let physical::Lane::Side(side) = part.lane
                        && side_first[side] == join_plan
                    {
                        side_first[side] = stage.plan_stage;
                    }
                }
            }
            let mut sides_by_source: Vec<Vec<Option<SourceSide>>> =
                (0..cores).map(|_| (0..sides).map(|_| None).collect()).collect();
            let mut join_targets: Vec<Vec<crossbeam_channel::Sender<Item>>> = (0..cores).map(|_| Vec::new()).collect();
            let direct: Vec<usize> = (0..sides).filter(|&side| side_first[side] == join_plan).collect();
            if !direct.is_empty() {
                for (source, target) in join_targets.iter_mut().enumerate() {
                    let mut targets = Vec::with_capacity(join_count);
                    for input in &mut inputs[join_idx][..join_count] {
                        let (tx, rx) = crossbeam_channel::bounded(capacity);
                        targets.push(tx);
                        input.push(rx);
                    }
                    *target = targets;
                    for &side in &direct {
                        sides_by_source[source][side] = Some(SourceSide::Join(join_routers[side].clone()));
                    }
                }
            }
            for side in 0..sides {
                let first_plan = side_first[side];
                if first_plan == join_plan {
                    continue;
                }
                let idx = by_plan[&first_plan];
                let edge = plan.stages[first_plan].inputs[0].kind.clone();
                let (exchanges, stage_inputs) = wire_edge(cores, &keyed[idx].instances, &edge, capacity)?;
                for (instance, mut input) in stage_inputs.into_iter().enumerate() {
                    inputs[idx][instance].append(&mut input);
                }
                for (source, exchange) in exchanges.into_iter().enumerate() {
                    sides_by_source[source][side] = Some(SourceSide::Stage(exchange));
                }
            }
            let mut join_outs = Vec::with_capacity(cores);
            for source in 0..cores {
                let sides_vec: Vec<SourceSide> = sides_by_source[source]
                    .drain(..)
                    .map(|side| side.expect("every side starts at the source or its own stage"))
                    .collect();
                let targets = std::mem::take(&mut join_targets[source]);
                join_outs.push(JoinSourceOut::new(sides_vec, targets));
            }
            let mut source_iter = join_sources.into_iter();
            for s in 0..cores {
                let source = source_iter.next().expect("one join source per source instance");
                let instance = &mut source_instances[first_source + s];
                let out = join_outs.remove(0);
                instance.inserts.push(SourceInsert {
                    local: None,
                    join: Some(source),
                    out: None,
                    join_out: Some(out),
                    sink: None,
                });
            }
            ensure!(
                source_iter.next().is_none(),
                "INSERT INTO {}: more join source instances than cores",
                info.sink
            );
        } else {
            let (source_exchanges, stage_inputs) = match keyed.first() {
                Some(first_keyed) => {
                    let edge = if first_keyed.plan_stage == 0 {
                        EdgeKind::Single
                    } else {
                        plan.stages[first_keyed.plan_stage].inputs[0].kind.clone()
                    };
                    let (exchanges, inputs) = wire_edge(cores, &first_keyed.instances, &edge, capacity)?;
                    (Some(exchanges), Some(inputs))
                }
                None => (None, None),
            };
            if let (Some(stage_inputs), Some(first_keyed)) = (stage_inputs, keyed.first()) {
                let idx = by_plan[&first_keyed.plan_stage];
                for (instance, mut input) in stage_inputs.into_iter().enumerate() {
                    inputs[idx][instance].append(&mut input);
                }
            }
            let has_local = !first.is_empty();
            ensure!(
                !has_local || first.len() == cores,
                "INSERT INTO {}: the source stage has {} instances for {cores} cores",
                info.sink,
                first.len()
            );
            let mut first_iter = first.into_iter();
            let mut exchanges_iter = source_exchanges.unwrap_or_default().into_iter();
            for s in 0..cores {
                let instance = &mut source_instances[first_source + s];
                let mut local = if has_local {
                    Some(first_iter.next().expect("one source stage per instance"))
                } else {
                    None
                };
                if let Some(local) = &mut local {
                    local.restore(&instance.store)?;
                }
                let out = if keyed.is_empty() {
                    None
                } else {
                    Some(exchanges_iter.next().expect("one exchange per source instance"))
                };
                let sink_slot = if keyed.is_empty() { Some(sink[s].clone()) } else { None };
                instance.inserts.push(SourceInsert {
                    local,
                    join: None,
                    out,
                    join_out: None,
                    sink: sink_slot,
                });
            }
            ensure!(
                first_iter.next().is_none(),
                "INSERT INTO {}: more source stage instances than cores",
                info.sink
            );
        }

        // Edges between keyed stages, in plan order: each stage's inputs are earlier
        // stages, so every upstream stage's instances exist when its edges are made.
        for idx in 0..keyed.len() {
            let plan_stage = keyed[idx].plan_stage;
            let stage_inputs = plan.stages[plan_stage].inputs.clone();
            for (edge_index, edge) in stage_inputs.iter().enumerate() {
                let Some(up) = edge.from.filter(|&up| up != 0) else {
                    continue;
                };
                let upstream_idx = by_plan[&up];
                let upstream_count = keyed[upstream_idx].instances.len();
                let target_count = keyed[idx].instances.len();
                let is_join = join_plan == Some(plan_stage);
                let (exchanges, stage_inputs) = if is_join {
                    let side = edge_index;
                    let router = join_routers
                        .get(side)
                        .ok_or_else(|| anyhow!("INSERT INTO {}: join stage input {side} has no side", info.sink))?
                        .clone();
                    let route = match &edge.kind {
                        EdgeKind::HalfChanges(_) => Route::Halves(router),
                        EdgeKind::Keyed(_) => Route::Hash(router),
                        EdgeKind::Forward => {
                            bail!("INSERT INTO {}: a join stage input must be hashed", info.sink)
                        }
                        EdgeKind::Single => {
                            bail!("INSERT INTO {}: a join stage input cannot take all rows", info.sink)
                        }
                    };
                    wire_hashed(upstream_count, target_count, route, capacity, Some(side))?
                } else {
                    wire_edge(upstream_count, &keyed[idx].instances, &edge.kind, capacity)?
                };
                for (instance, mut input) in stage_inputs.into_iter().enumerate() {
                    inputs[idx][instance].append(&mut input);
                }
                ensure!(
                    outs[upstream_idx].is_none(),
                    "INSERT INTO {} stage {up}: more than one edge leaves it",
                    info.sink
                );
                outs[upstream_idx] = Some(exchanges);
            }
        }

        // Build the keyed instances of this branch.
        let last_plan = plan.stages.len() - 1;
        for idx in 0..keyed.len() {
            let plan_stage = keyed[idx].plan_stage;
            let mut instances = std::mem::take(&mut keyed[idx].instances);
            let count = instances.len();
            let last = plan_stage == last_plan;
            ensure!(
                last || outs[idx].is_some(),
                "INSERT INTO {} stage {plan_stage}: a stage before the last has no outgoing edge",
                info.sink
            );
            ensure!(
                last || outs[idx].as_ref().is_some_and(|o| o.len() == count),
                "INSERT INTO {} stage {plan_stage}: exchanges do not match its instances",
                info.sink
            );
            let source_fed = plan.stages[plan_stage]
                .inputs
                .iter()
                .any(|edge| edge.from.is_none() || edge.from == Some(0));
            // The stored watermark this stage resumes from. Outside a parked step every
            // instance of a stage stood at the same watermark at the last barrier: a
            // restart refuses unequal stored watermarks rather than guess. A stored run at
            // another parallelism maps all instances to that common watermark; a run with
            // a parked step recovers at its own parallelism and each instance keeps its
            // own watermark.
            let mut per_instance: Vec<Option<i64>> = vec![None; count];
            if let Some(stored_parallelism) = stored_parallelism {
                let old_count = match plan.stages[plan_stage].parallelism {
                    Parallelism::Instances => stored_parallelism,
                    Parallelism::One(_) => 1,
                };
                let mut present = Vec::with_capacity(old_count);
                let mut parsed = Vec::with_capacity(old_count);
                for i in 0..old_count {
                    let key = format!("watermarks/{}/{}/{}", info.insert, plan_stage, i);
                    match store.meta(&key)? {
                        Some(bytes) => {
                            present.push(true);
                            parsed.push(serde_json::from_slice::<Option<i64>>(&bytes)?);
                        }
                        None => {
                            present.push(false);
                            parsed.push(None);
                        }
                    }
                }
                // Windows ran as one instance before they ran on every core, and so stored
                // one watermark whatever the cores. Every checkpoint of this version
                // holds one for each instance.
                let one_window_instance =
                    old_count > 1 && instances[0].runs_windows() && present[0] && !present[1..].contains(&true);
                if one_window_instance {
                    watermark_error.get_or_insert_with(|| {
                        anyhow!(
                            "INSERT INTO {}: an earlier version of Koral wrote this state directory with --cores {stored_parallelism} and ran stage {plan_stage}'s windows as one instance. To keep its state, run that version once on this directory with --cores 1 while at least one new record arrives, then start this version; otherwise start with a new --state-dir",
                            info.sink
                        )
                    });
                    per_instance = vec![None; count];
                } else if !present.iter().all(|present| *present) {
                    watermark_error.get_or_insert_with(|| {
                        anyhow!(
                            "INSERT INTO {}: the stored watermarks of stage {plan_stage} are incomplete; it needs a new state directory",
                            info.sink
                        )
                    });
                    per_instance = vec![None; count];
                } else if stored_unfinished {
                    if old_count != count {
                        watermark_error.get_or_insert_with(|| {
                            anyhow!(
                                "INSERT INTO {}: stage {plan_stage} holds a parked step for {old_count} instances but would run as {count}",
                                info.sink
                            )
                        });
                        per_instance = vec![None; count];
                    } else {
                        per_instance = parsed;
                    }
                } else {
                    let first = parsed[0];
                    let first_value = first.unwrap_or(i64::MIN);
                    if parsed.iter().any(|value| value.unwrap_or(i64::MIN) != first_value) {
                        watermark_error.get_or_insert_with(|| {
                            anyhow!(
                                "INSERT INTO {}: the stored watermarks of stage {plan_stage} differ across its instances ({parsed:?}) without a parked step; the job cannot resume safely",
                                info.sink
                            )
                        });
                    }
                    per_instance = vec![first; count];
                }
            }
            // Restore the first instance before reading its logged keys, so a query
            // changed since its state was stored is refused before the keys are read
            // through the new query's key type.
            let mut restored_first = Some(store.part(&format!("insert-{}-{}@0", info.insert, plan_stage)));
            if last {
                instances[0].restore(restored_first.as_ref().expect("created above"))?;
            }
            let mut reemit_keys: Vec<Vec<Vec<u8>>> = vec![Vec::new(); count];
            if last {
                let keys = store.written(&info.insert)?;
                if !keys.is_empty() {
                    if count == 1 {
                        reemit_keys[0] = keys;
                    } else {
                        let groups = instances[0].logged_key_groups(&keys)?.ok_or_else(|| {
                            anyhow!(
                                "INSERT INTO {}: its last stage runs at {count} instances, but its logged keys are not its routing key and cannot be routed by key group",
                                info.sink
                            )
                        })?;
                        for (key, group) in keys.into_iter().zip(groups) {
                            reemit_keys[crate::keygroup::owner(group, count)].push(key);
                        }
                    }
                }
            }
            let mut instances_iter = instances.into_iter();
            let mut out_iter = outs[idx].take().map(|exchanges| exchanges.into_iter());
            for p in 0..count {
                let mut segment = instances_iter.next().expect("one pipeline per instance");
                let input = std::mem::take(&mut inputs[idx][p]);
                let out = out_iter
                    .as_mut()
                    .map(|iter| iter.next().expect("one exchange per instance"));
                let part_name = format!("insert-{}-{}@{}", info.insert, plan_stage, p);
                let part = match restored_first.take() {
                    Some(part) => part,
                    None => store.part(&part_name),
                };
                if p > 0 || !last {
                    segment.restore(&part)?;
                }
                let watermark_key = format!("watermarks/{}/{}/{}", info.insert, plan_stage, p);
                let stored = per_instance[p]
                    // A stored end of time is a bounded source that was finished; if records
                    // were added since, it is no longer finished and the drain must not pin
                    // the stage at MAX (no window would close again). The live watermark is
                    // then the target.
                    .filter(|watermark| *watermark != i64::MAX || finished);
                let (id, control) = new_control(format!("INSERT {} stage {} @{}", info.insert, plan_stage, p));
                // A source-fed stage resumes at its stored watermark before input is read;
                // a stage fed by another keyed stage only drains its own step when this
                // checkpoint parked that step, since otherwise its upstream's rows for the
                // stored watermark have not all arrived yet. A bounded source that was
                // finished and has records again drains by its live watermark.
                let parked = stored_unfinished
                    && store
                        .meta(&format!("parked/{}/{}/{}", info.insert, plan_stage, p))?
                        .is_some_and(|bytes| bytes.first() == Some(&1));
                let stash_prefix = format!("channel/{}/{}/{}/", info.insert, plan_stage, p);
                let stash = stored_stash(&part, &stash_prefix)?;
                // Input stored without a parked step has not run, so the stage runs it
                // before any step: a step now would close windows its rows belong to.
                let unrun = !stash.is_empty() && !parked;
                drain.insert(
                    id,
                    if drains_on_restart(source_fed, stored_unfinished, parked) && !unrun {
                        stored.or(live)
                    } else {
                        None
                    },
                );
                // Its channels start at the watermark it stored: rows after a restart are
                // judged against what the uninterrupted run had, not the beginning of time.
                let start = stored.unwrap_or(i64::MIN);
                if last && !reemit_keys[p].is_empty() {
                    reemit.insert(id, std::mem::take(&mut reemit_keys[p]));
                }
                keyed_instances.push(KeyedInstance {
                    id,
                    segment,
                    store: part,
                    inputs: input,
                    out,
                    sink: last.then(|| sink[p].clone()),
                    start,
                    watermark_key,
                    stash,
                    stash_prefix,
                    control,
                    wires: wires.clone(),
                });
            }
        }
    }
    check_state_matches(&infos, &store, &restored)?;
    if let Some(error) = watermark_error {
        return Err(error);
    }
    let flow = Dataflow {
        sources: source_instances,
        keyed: keyed_instances,
        names,
        controls,
        cancel,
        events,
        sinks: sinks.into_values().flatten().collect(),
        reemit,
        drain,
        store,
        flags,
        checkpoint_interval: config.checkpoint_interval,
        parallelism: cores,
        recover_only,
        hook: config.hook,
    };
    run_dataflow(flow, stop).await
}

/// The share of `--group-cache` one instance of a stage at `count` instances keeps: the
/// cache is shared, divided by the number of instances, at least one group each (0, a
/// test's cache of none, stays none).
fn instance_group_cache(cache: usize, count: usize) -> usize {
    if cache == 0 { 0 } else { (cache / count).max(1) }
}

/// The number of instances a stage created with `parallelism` runs as.
fn stage_instances(parallelism: &Parallelism, cores: usize) -> usize {
    match parallelism {
        Parallelism::Instances => cores,
        Parallelism::One(_) => 1,
    }
}

/// The channels of one edge between stages: an [`Exchange`] per upstream instance and the
/// inputs of each downstream instance. A forward edge pairs instance `i` with `i`; every
/// other edge reaches all downstream instances (or the one there is). When `tag` names a
/// join side, every message on the edge carries that side.
type ChannelInputs = Vec<Vec<crossbeam_channel::Receiver<Item>>>;

fn wire_hashed(
    upstream: usize,
    down: usize,
    route: Route,
    capacity: usize,
    tag: Option<usize>,
) -> Result<(Vec<Exchange>, ChannelInputs)> {
    ensure!(down > 0, "an edge leads to a stage with no instances");
    let mut exchanges = Vec::with_capacity(upstream);
    let mut inputs: ChannelInputs = (0..down).map(|_| Vec::new()).collect();
    for _ in 0..upstream {
        let mut targets = Vec::with_capacity(down);
        for input in &mut inputs {
            let (tx, rx) = crossbeam_channel::bounded(capacity);
            targets.push(tx);
            input.push(rx);
        }
        exchanges.push(match tag {
            Some(side) => Exchange::new_side(targets, route.clone(), side),
            None => Exchange::new(targets, route.clone()),
        });
    }
    Ok((exchanges, inputs))
}

fn wire_edge(
    upstream: usize,
    downstream: &[Pipeline],
    edge: &EdgeKind,
    capacity: usize,
) -> Result<(Vec<Exchange>, ChannelInputs)> {
    let down = downstream.len();
    ensure!(down > 0, "an edge leads to a stage with no instances");
    if matches!(edge, EdgeKind::Forward) && down > 1 {
        ensure!(
            upstream == down,
            "a forward edge needs the same number of instances on both sides ({upstream} and {down})"
        );
        let mut exchanges = Vec::with_capacity(upstream);
        let mut inputs: ChannelInputs = (0..down).map(|_| Vec::new()).collect();
        for input in &mut inputs {
            let (tx, rx) = crossbeam_channel::bounded(capacity);
            input.push(rx);
            exchanges.push(Exchange::new(vec![tx], Route::Forward(0)));
        }
        return Ok((exchanges, inputs));
    }
    let route = if down == 1 {
        Route::Single
    } else {
        match edge {
            EdgeKind::Keyed(_) => Route::Hash(downstream[0].router_at_entry()?),
            EdgeKind::HalfChanges(_) => Route::Halves(downstream[0].router_at_entry()?),
            EdgeKind::Single => bail!("a stage that takes all rows runs at one instance, but has {down}"),
            EdgeKind::Forward => unreachable!("a forward edge with several instances was handled above"),
        }
    };
    wire_hashed(upstream, down, route, capacity, None)
}

/// One INSERT (or branch of its `UNION ALL`) as the stages that make it.
struct Branch {
    info: BranchInfo,
    plan: Arc<physical::Plan>,
    join: bool,
    /// The first stage at every source instance, when it runs there.
    first: Vec<Pipeline>,
    /// For a join of results, its sides' leading stateless stages on each source instance.
    join_sources: Vec<JoinSource>,
    /// The stages after the source stage, each with its instances.
    keyed: Vec<KeyedStage>,
}

struct KeyedStage {
    /// Its position in the physical plan, which names its state part and metadata.
    plan_stage: usize,
    instances: Vec<Pipeline>,
}

fn watermark_key(table: &str) -> String {
    format!("watermarks/{table}")
}

/// Whether a keyed stage instance finishes a step before reading input on restart: a
/// source-fed stage drains to its stored watermark, and another stage only when the
/// checkpoint cut a parked step in it. A parked marker from an earlier, clean checkpoint
/// (or an earlier parallelism) must not make a stage drain early.
fn drains_on_restart(source_fed: bool, stored_unfinished: bool, parked: bool) -> bool {
    source_fed || (stored_unfinished && parked)
}

/// What a state directory records of the run that wrote it: the parallelism it ran at
/// and whether its last checkpoint holds a parked step (or a stash not yet run).
#[derive(Debug, Clone, Copy)]
struct StoredFormat {
    parallelism: Option<usize>,
    unfinished: bool,
}

/// Refuse a state directory that does not record the key-group count this Koral uses.
/// A store from before key groups (`koral/key-groups` absent) or with another count
/// cannot be resumed; an empty directory starts as a new store.
fn check_store_format(store: &Store, offsets: &Offsets) -> Result<StoredFormat> {
    let has_state = !offsets.is_empty() || !store.meta_keys("")?.is_empty();
    match store.meta("koral/key-groups")? {
        Some(bytes) => {
            let count =
                u64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| {
                    anyhow!("the koral/key-groups marker is damaged; the job needs a new state directory")
                })?);
            if count != crate::keygroup::MAX_KEY_GROUPS as u64 {
                bail!(
                    "the state directory stores {count} key groups, but this Koral uses {}; it needs a new state directory",
                    crate::keygroup::MAX_KEY_GROUPS
                );
            }
        }
        None => {
            if has_state {
                bail!(
                    "the state directory was written before Koral recorded key groups (no koral/key-groups marker); it needs a new state directory"
                );
            }
            return Ok(StoredFormat {
                parallelism: None,
                unfinished: false,
            });
        }
    }
    let parallelism = match store.meta("koral/parallelism")? {
        Some(bytes) => {
            let value =
                u64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| {
                    anyhow!("the koral/parallelism marker is damaged; the job needs a new state directory")
                })?) as usize;
            if !(1..=crate::keygroup::MAX_KEY_GROUPS).contains(&value) {
                bail!(
                    "the state directory records parallelism {value}, which is out of range; it needs a new state directory"
                );
            }
            Some(value)
        }
        None if has_state => {
            bail!("the state directory has no koral/parallelism marker; it needs a new state directory")
        }
        None => None,
    };
    let unfinished = match store.meta("koral/unfinished")? {
        Some(bytes) if bytes.len() == 1 => bytes[0] != 0,
        Some(_) => bail!("the koral/unfinished marker is damaged; the job needs a new state directory"),
        None if has_state => {
            bail!("the state directory has no koral/unfinished marker; it needs a new state directory")
        }
        None => false,
    };
    Ok(StoredFormat {
        parallelism,
        unfinished,
    })
}

/// Refuse keys logged for an INSERT whose query has changed (or that is gone).
fn check_logged_queries(branches: &[BranchInfo], store: &Store) -> Result<()> {
    let logged = store.written_queries()?;
    for (insert, query) in &logged {
        match branches.iter().find(|b| &b.insert == insert) {
            None => bail!(
                "the job's INSERTs changed since its state was stored (INSERT number {insert} is no longer there); it needs a new state directory"
            ),
            Some(branch) if &branch.query != query => bail!(
                "INSERT INTO {}: its query changed since its state was stored; it needs a new state directory",
                branch.sink
            ),
            Some(_) => {}
        }
    }
    Ok(())
}

/// Refuse to resume when the stored operator state does not belong to this job's
/// queries: state no query claims means the INSERTs changed, and a stateful query with
/// no stored state, in a job that has already run, would resume mid-stream without the
/// events before. Either way the job needs a new state directory. Logged keys were
/// already checked against the queries before the topics were opened.
fn check_state_matches(branches: &[BranchInfo], store: &Store, offsets: &Offsets) -> Result<()> {
    let claimed: BTreeSet<String> = branches.iter().flat_map(|b| b.definitions.iter().cloned()).collect();
    for key in store.meta_keys("window/")? {
        if key.ends_with("/definition") && !claimed.contains(&key) {
            bail!(
                "the job's INSERTs changed since its state was stored ({key} is no longer used); it needs a new state directory"
            );
        }
    }
    for branch in branches {
        if !offsets.contains_key(&branch.source) {
            continue;
        }
        for key in &branch.definitions {
            if store.meta(key)?.is_none() {
                bail!(
                    "INSERT INTO {}: its state did not exist when the job last ran, so it would miss the events before; it needs a new state directory",
                    branch.sink
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_clean_checkpoint_ignores_a_stale_parked_marker() {
        assert!(!drains_on_restart(false, false, true));
        assert!(drains_on_restart(false, true, true));
        assert!(!drains_on_restart(false, true, false));
        assert!(drains_on_restart(true, false, false));
    }
}
