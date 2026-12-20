//! Starting a planned job: its stages as instances, and the coordinator that runs them.
//!
//! A job runs as parallel instances on threads of their own ([`crate::runtime`]). One
//! reader task per source partition fetches and decodes (a fetch is decoded in chunks of
//! about `FETCH_MAX_BYTES / --cores` bytes of record values, at most `--cores` chunks at
//! once in the job) and puts the batches in the inbox of the *source instance* that owns the
//! partition (`p % --cores`). A source instance stamps each row with the watermark the rows
//! before it set, keeps the offsets of its partitions and runs the first stage of every
//! `INSERT` on its table; each later stage is one instance that reads a channel from each
//! instance before it. Every instance that hands rows to a sink has a writer task of its own
//! (`--cores` writers per sink), which encodes and sends, adding batches queued while a send
//! is in flight to its next send.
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

use crate::connector::{Clients, Decoding, KafkaSink, KafkaSource, wait_for_topic};
use crate::pipeline::Pipeline;
use crate::runtime::{
    Control, Dataflow, Flags, Item, KeyedInstance, SourceInsert, SourceInstance, Wires, run_dataflow, stored_stash,
};
use crate::sql::Job;
use crate::state::{Offsets, Store};
use anyhow::{Context, Result, bail};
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
    /// Groups of a continuously updated GROUP BY kept in memory, at most, beyond those
    /// changed since the last checkpoint; the rest stay in the state store.
    pub group_cache: usize,
    /// How many cores the job may use: the chunks of one fetch decoded at once, the source
    /// instances (and so the first stage's instances) and the writers of each sink. 0 is refused.
    pub cores: usize,
    /// The keys one chunk of a step carries, at most: [`crate::pipeline::STEP_CHUNK_KEYS`]
    /// in production. A test sets it above a job's key count to run the same job as one
    /// unbounded batch, and compares the rows.
    pub chunk_keys: usize,
    /// A test setting: how many key-group owners a GROUP BY over changes that another
    /// GROUP BY of a different key feeds runs as (in turn, in its stage's thread), so that a
    /// change moving a key between groups of different owners is sent as two halves.
    /// 1 in production: `koral` never sets it.
    pub key_group_owners: usize,
    /// The messages a channel between two instances holds, at most: 2 in production. A
    /// test sets 1 to stress the deadlock freedom of the instances' waits.
    pub channel_capacity: usize,
    /// A test setting, called at points of a checkpoint and a start-up with the point's
    /// name: `"reemit"` (an instance is about to re-emit), `"acks"` (every instance has
    /// cut checkpoint n, before it is committed), `"commit"` (in the commit, before the
    /// store is written: an `Err` is a failed commit), `"committed"` (after the commit,
    /// before the instances are told), `"stashed"` (after the commit of a checkpoint that
    /// holds input a parked step read ahead), `"parked"` (an instance parked a step and
    /// reads ahead to the barriers), `"batch"` (a source instance took a batch of input)
    /// and `"source-cut"` (a source instance cut a checkpoint, before it acks). An `Err`
    /// ends the job. `None` in production.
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
    /// The most GROUPs held in memory after a chunk of a step, before its hand-off and
    /// any checkpoint.
    pub most_groups_in_memory: usize,
    /// The most state writes pending after a chunk of a step, before its hand-off and
    /// any checkpoint.
    pub most_pending_writes: usize,
    /// Changes sent to two key-group owners as two halves (see
    /// [`JobConfig::key_group_owners`]).
    pub half_changes: u64,
    /// The most rows of input one instance held stored at a checkpoint it cut inside a
    /// step: what it had read ahead of the barriers, and had not yet run (input stored by
    /// an earlier run counts when it is read back, not before).
    pub largest_stash: usize,
    /// The most of those rows still held in memory (the rest are in the store, and are read
    /// from it when they run).
    pub largest_resident_stash: usize,
    /// Rows a parked step's instance read ahead before any checkpoint was triggered: none,
    /// as it waits for the trigger before it reads a channel.
    pub stashed_before_a_trigger: u64,
    /// Rows windows dropped because their window had already closed.
    pub late_rows: u64,
    /// The most bytes of window state (keys and values, nothing else) one instance wrote
    /// at one checkpoint.
    pub largest_window_checkpoint_bytes: u64,
    /// The rows each source instance took, by instance name ("source events @2").
    pub source_rows: BTreeMap<String, u64>,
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
pub async fn run(job: Job, config: &JobConfig, mut stop: watch::Receiver<bool>) -> Result<JobReport> {
    if config.cores == 0 {
        bail!("--cores must be at least 1: 0 cores leaves a job nothing to run on");
    }
    if config.channel_capacity == 0 {
        bail!("the channel capacity must be at least 1: a channel that holds nothing cannot carry a message");
    }
    std::fs::create_dir_all(&config.state_dir)
        .with_context(|| format!("create state directory {}", config.state_dir.display()))?;
    let store = Arc::new(Store::open(&config.state_dir)?);
    let restored = store.offsets()?;
    let state = job.context.state();
    let mut clients = Clients::default();
    let cores = config.cores;

    // Each INSERT's stages. The first runs at every source instance when its plan says
    // so; the others are one instance each.
    let mut branches: Vec<Branch> = Vec::new();
    // State table or MERGE view -> (INSERT position, sink) of the INSERT using it.
    let mut owners: BTreeMap<String, (usize, String)> = BTreeMap::new();
    for (i, insert) in job.inserts.iter().enumerate() {
        for (b, branch) in crate::pipeline::branches(&insert.plan)?.iter().enumerate() {
            let build = || -> Result<(Pipeline, BTreeSet<String>)> {
                let (mut pipeline, used) = Pipeline::build_with_owners(
                    &state,
                    &job,
                    branch,
                    &job.tables[&insert.sink],
                    config.key_group_owners,
                )?;
                pipeline.set_insert(format!("{i}.{b}"));
                pipeline.set_group_cache(config.group_cache);
                pipeline.set_chunk_keys(config.chunk_keys);
                Ok((pipeline, used))
            };
            let (pipeline, used) = build()?;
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
            for line in pipeline.plan().lines() {
                tracing::info!("{line}");
            }
            if pipeline.is_join() {
                tracing::info!(
                    "INSERT INTO {}: the join and the stages of its sides share one thread: the join reads its sides' stages in a fixed order, which separate threads would make depend on timing (each side's stages run apart when a join runs on every core)",
                    pipeline.sink
                );
            }
            if let Some(reason) = pipeline.unchunked_reason() {
                tracing::warn!("INSERT INTO {}: a step runs as one batch: {reason}", pipeline.sink);
            }
            let info = BranchInfo {
                insert: pipeline.insert.clone(),
                sink: pipeline.sink.clone(),
                source: pipeline.source.clone(),
                query: pipeline.query().to_string(),
                definitions: pipeline.definition_keys(),
            };
            let local = !pipeline.is_join()
                && matches!(
                    pipeline.plan().stages[0].parallelism,
                    crate::pipeline::physical::Parallelism::Instances
                );
            let unchunked = pipeline.steps_unchunked();
            let mut segments = pipeline.into_segments();
            let mut first = Vec::new();
            if local {
                first.push(segments.remove(0));
                for _ in 1..cores {
                    first.push(build()?.0.into_segments().remove(0));
                }
            }
            branches.push(Branch {
                info,
                first,
                keyed: segments,
                unchunked,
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
    // One budget of decoding chunks for the whole job: however many partitions fetch
    // together, at most `--cores` chunks decode at once.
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
                    cores,
                    budget: decoding.clone(),
                    instances: cores,
                },
            )
            .await?,
        );
    }
    // Wire the instances. A stage restores the state its operators stored (and refuses a
    // query that changed since).
    let infos: Vec<BranchInfo> = branches.iter().map(|b| b.info.clone()).collect();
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
    for branch in branches {
        let Branch {
            info,
            first,
            keyed,
            unchunked,
        } = branch;
        let first_source = at[&info.source];
        let table_sources = &source_instances[first_source..first_source + cores];
        // The watermark the checkpoint stored for the table, which a keyed stage drains to.
        let finished = table_sources.iter().all(|s| s.source.finished());
        let live = table_sources.iter().filter_map(|s| s.source.watermark()).min();
        let sink = sinks[&info.sink].clone();
        let mut inputs: Vec<crossbeam_channel::Receiver<Item>> = Vec::new();
        let mut locals = first.into_iter();
        let keyed_count = keyed.len();
        for (i, instance) in source_instances[first_source..first_source + cores]
            .iter_mut()
            .enumerate()
        {
            let mut local = locals.next();
            if let Some(local) = &mut local {
                local.restore(&instance.store)?;
            }
            let out = if keyed_count > 0 {
                let (tx, rx) = crossbeam_channel::bounded(config.channel_capacity);
                inputs.push(rx);
                Some(tx)
            } else {
                None
            };
            instance.inserts.push(SourceInsert {
                sink: (keyed_count == 0).then(|| sink[i].clone()),
                local,
                out,
                unchunked,
            });
        }
        let mut upstream = inputs;
        for (k, mut segment) in keyed.into_iter().enumerate() {
            let (id, control) = new_control(format!("INSERT {} stage {k}", info.insert));
            let part_name = format!("insert-{}-{k}", info.insert);
            let part = store.part(&part_name);
            segment.restore(&part)?;
            let watermark_key = format!("watermarks/{}/{k}", info.insert);
            let stored = part
                .meta(&watermark_key)?
                .map(|bytes| serde_json::from_slice::<Option<i64>>(&bytes))
                .transpose()?
                .flatten();
            // A stored end of time is a bounded source that was finished; if records were
            // added since, it is no longer finished and the drain must not pin the stage at
            // MAX (no window would close again). The live watermark is then the target.
            let stored = stored.filter(|watermark| *watermark != i64::MAX || finished);
            // Only the first keyed stage drains by the source's watermark. A stage fed by
            // another keyed stage runs what that stage sends, in its order: a step the stage
            // before it was parked in reaches it when that stage finishes it, and draining it
            // to the source's watermark first would close its work before the rows that
            // belong to it arrive.
            drain.insert(id, if k == 0 { stored.or(live) } else { None });
            // Its channels start at the watermark it stored: rows after a restart are judged
            // against what the uninterrupted run had, not the beginning of time. (What it had
            // read ahead of a parked step is stored with the step and raises the stage's own
            // watermark when it runs, so nothing more is needed for the channels.)
            let start = stored.unwrap_or(i64::MIN);
            let last = k + 1 == keyed_count;
            let (out, next_inputs) = if last {
                (None, Vec::new())
            } else {
                let (tx, rx) = crossbeam_channel::bounded(config.channel_capacity);
                (Some(tx), vec![rx])
            };
            if last {
                // The keys the crashed run logged were written by the last stage.
                let keys = store.written(&info.insert)?;
                if !keys.is_empty() {
                    reemit.insert(id, keys);
                }
            }
            // `channel/<stage>/<instance>/<sequence>`: a keyed stage is one instance for now.
            let stash_prefix = format!("channel/{}/{k}/0/", info.insert);
            keyed_instances.push(KeyedInstance {
                id,
                segment,
                stash: stored_stash(&part, &stash_prefix)?,
                stash_prefix,
                store: part,
                inputs: std::mem::replace(&mut upstream, next_inputs),
                out,
                sink: last.then(|| sink[0].clone()),
                start,
                watermark_key,
                control,
                wires: wires.clone(),
            });
        }
    }
    check_state_matches(&infos, &store, &restored)?;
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
        hook: config.hook,
    };
    run_dataflow(flow, stop).await
}

/// One INSERT (or branch of a `UNION ALL`) as the stages that make it.
struct Branch {
    info: BranchInfo,
    /// The first stage at every source instance, when it runs there.
    first: Vec<Pipeline>,
    /// The stages that are one instance each.
    keyed: Vec<Pipeline>,
    /// Its steps run as one batch each.
    unchunked: bool,
}

fn watermark_key(table: &str) -> String {
    format!("watermarks/{table}")
}

/// Refuse to resume when the stored operator state does not belong to this job's
/// queries: state no query claims means the INSERTs changed, and a stateful query with
/// no stored state, in a job that has already run, would resume mid-stream without the
/// events before. Either way the job needs a new state directory.
fn check_state_matches(branches: &[BranchInfo], store: &Store, offsets: &Offsets) -> Result<()> {
    let claimed: BTreeSet<String> = branches.iter().flat_map(|b| b.definitions.iter().cloned()).collect();
    for key in store.meta_keys("window/")? {
        if key.ends_with("/definition") && !claimed.contains(&key) {
            bail!(
                "the job's INSERTs changed since its state was stored ({key} is no longer used); it needs a new state directory"
            );
        }
    }
    // Keys logged for the sink belong to the query that logged them.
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
