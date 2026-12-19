//! Running a planned job: read, process, write, checkpoint.
//!
//! A job runs in three stages. One reader task per source partition fetches and decodes
//! (a fetch is decoded in chunks of about `FETCH_MAX_BYTES / --cores` bytes of record
//! values, at most `--cores` chunks at once in the job). The job loop takes the decoded
//! batches, stamps each row with the watermark the rows before it set, keeps the source
//! offsets, runs the pipelines and checkpoints. One writer task per sink encodes and
//! sends rows, adding batches queued while a send is in flight to its next send.
//!
//! The job loop counts a batch's input as taken only when it takes the batch, and the
//! sink acknowledges its output before a checkpoint records its offset, so a checkpoint
//! never records input whose output was not written: after a crash the job resumes from
//! its last checkpoint and may write some rows again (at-least-once delivery). A batch is
//! run through every `INSERT` on its source before any `INSERT`'s watermark step; the
//! rows each `INSERT` made are held until every one has run, so that phase's memory grows
//! with the number of INSERTs on the source, bounded by the fetch's batch.
//!
//! Each `INSERT` is run as its stages (see [`crate::pipeline::physical`]); the log prints
//! the plan at start. The job loop drives the first stage of each pipeline, which runs the
//! rest in turn, so the loop, its checkpoints and its recovery are those of a pipeline in
//! one list.

use crate::connector::{Clients, KafkaSink, KafkaSource, wait_for_topic};
use crate::pipeline::{Changes, Pipeline, Step};
use crate::sql::Job;
use crate::state::{Offsets, StateStore};
use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{BooleanArray, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use futures::stream::{FuturesUnordered, StreamExt};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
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
    /// How many cores the job may use: the chunks of one fetch decoded at once now,
    /// and the core threads later tickets run the pipelines on. 0 is refused.
    pub cores: usize,
    /// The keys one chunk of a step carries, at most: [`crate::pipeline::STEP_CHUNK_KEYS`]
    /// in production. A test sets it above a job's key count to run the same job as one
    /// unbounded batch, and compares the rows.
    pub chunk_keys: usize,
    /// A test setting: how many key-group owners a GROUP BY over changes that another
    /// GROUP BY of a different key feeds runs as (in turn, on the job loop), so that a
    /// change moving a key between groups of different owners is sent as two halves.
    /// 1 in production: `koral` never sets it.
    pub key_group_owners: usize,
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
}

/// The job's mutable progress between checkpoints.
struct Progress {
    report: JobReport,
    dirty: bool,
    last_checkpoint: Instant,
}

/// Run a job until every source is finished (bounded sources) or `stop` is set.
pub async fn run(job: Job, config: &JobConfig, mut stop: watch::Receiver<bool>) -> Result<JobReport> {
    if config.cores == 0 {
        bail!("--cores must be at least 1: 0 cores leaves a job nothing to run on");
    }
    if config.key_group_owners == 0 {
        bail!("key_group_owners must be at least 1: a stage with 0 owners has nobody to run on");
    }
    std::fs::create_dir_all(&config.state_dir)
        .with_context(|| format!("create state directory {}", config.state_dir.display()))?;
    let mut store = StateStore::open(&config.state_dir)?;
    let restored = store.offsets()?;
    let state = job.context.state();
    let mut clients = Clients::default();

    let mut pipelines = Vec::new();
    // State table or MERGE view -> (INSERT position, sink) of the INSERT using it.
    let mut owners: BTreeMap<String, (usize, String)> = BTreeMap::new();
    for (i, insert) in job.inserts.iter().enumerate() {
        for (b, branch) in crate::pipeline::branches(&insert.plan)?.iter().enumerate() {
            let (mut pipeline, used) =
                Pipeline::build_with_owners(&state, &job, branch, &job.tables[&insert.sink], config.key_group_owners)?;
            pipeline.set_insert(format!("{i}.{b}"));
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
            pipeline.set_group_cache(config.group_cache);
            pipeline.set_chunk_keys(config.chunk_keys);
            for line in crate::pipeline::physical::plan(&pipeline).lines() {
                tracing::info!("{line}");
            }
            if let Some(reason) = pipeline.unchunked_reason() {
                tracing::warn!("INSERT INTO {}: a step runs as one batch: {reason}", pipeline.sink);
            }
            pipelines.push(pipeline);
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
    // read, and a source waits for its topic to exist.
    let mut sinks = BTreeMap::new();
    for name in pipelines.iter().map(|p| p.sink.clone()) {
        if !sinks.contains_key(&name) {
            sinks.insert(name.clone(), KafkaSink::open(&job.tables[&name], &mut clients).await?);
        }
    }
    // One budget of decoding chunks for the whole job: however many partitions fetch
    // together, at most `--cores` chunks decode at once.
    let decoding = Arc::new(tokio::sync::Semaphore::new(config.cores));
    let mut sources = Vec::new();
    for name in pipelines
        .iter()
        .map(|p| p.source.clone())
        .collect::<std::collections::BTreeSet<_>>()
    {
        let table = &job.tables[&name];
        let watermarks = store
            .meta(&watermark_key(&name))?
            .map(|bytes| serde_json::from_slice::<BTreeMap<i32, i64>>(&bytes))
            .transpose()?;
        if !wait_for_topic(table, &mut clients, &mut stop).await? {
            tracing::info!("job stopped while waiting for its source topics");
            return Ok(JobReport::default());
        }
        sources.push(
            KafkaSource::open(
                table,
                &mut clients,
                restored.get(&name),
                watermarks.as_ref(),
                &state,
                config.cores,
                decoding.clone(),
            )
            .await?,
        );
    }
    // Restored windows resume under the restored watermarks: the first pass advances
    // each pipeline to its source's watermark, emitting what that closes.
    for pipeline in &mut pipelines {
        pipeline.restore(&store)?;
    }
    check_state_matches(&pipelines, &store, &restored)?;
    let mut progress = Progress {
        report: JobReport::default(),
        dirty: false,
        last_checkpoint: Instant::now(),
    };
    // The crashed run may have sent the sink rows after the last checkpoint, for the keys
    // it logged. Set the sink's rows for them to the checkpoint's before any input is
    // processed, so the replay starts from what the state says the sink holds.
    let mut logged = false;
    for pipeline in &mut pipelines {
        let keys = store.written(&pipeline.insert)?;
        if keys.is_empty() {
            continue;
        }
        logged = true;
        let sink = pipeline.sink.clone();
        let mut step = pipeline
            .reemit(keys, &mut store)
            .with_context(|| format!("INSERT INTO {sink}"))?;
        emit_step(&mut step, &sinks, &sink, &mut progress.report, &mut progress.dirty).await?;
    }
    if logged {
        for sink in sinks.values_mut() {
            sink.flush().await?;
        }
    }
    // Every log goes, valid keys or not: this run starts fresh files, and never appends
    // after the bad tail of a crashed run's.
    store.clear_written()?;
    // A checkpoint may have left a step unfinished: finish it before reading any input.
    // On state whose steps all finished, there is no work at or below the restored
    // watermark, so this only sets the watermarks.
    for source in &sources {
        // The checkpoint's own source watermark, so a partition added while the job was
        // down (which lowers the live watermark to MIN) does not skip the drain. State
        // written before this key existed falls back to the live watermark.
        let stored = store
            .meta(&source_watermark_key(&source.table))?
            .map(|bytes| serde_json::from_slice::<Option<i64>>(&bytes))
            .transpose()?
            .flatten();
        // A stored end of time is a bounded source that was finished; if records were
        // added since, it is no longer finished and the drain must not pin the pipeline
        // at MAX (no window would close again). The live watermark is then the target.
        let stored = stored.filter(|watermark| *watermark != i64::MAX || source.finished());
        let watermark = stored.or_else(|| source.watermark());
        let Some(watermark) = watermark else {
            continue;
        };
        for p in 0..pipelines.len() {
            if pipelines[p].source == source.table {
                run_step(
                    p,
                    watermark,
                    &mut pipelines,
                    &sources,
                    &mut store,
                    &sinks,
                    &mut progress,
                    config.checkpoint_interval,
                )
                .await?;
            }
        }
    }
    tracing::info!(sources = sources.len(), sinks = sinks.len(), "job started");
    // Which source partition the wait starts at, rotated each time so several ready
    // partitions are taken in turn rather than the lowest one always winning.
    let mut take_round = 0usize;
    // Sources whose end-of-time advance has run. A source that is already finished (a
    // resumed bounded source) gets it at once, not when every other source ends too.
    let mut ended = vec![false; sources.len()];
    loop {
        if *stop.borrow() {
            break;
        }
        // A checkpoint due while the job waits for more input must still happen on time:
        // a quiet source does not postpone it, and a sink that failed after the last
        // batch is found here, by the flush, instead of when the next batch arrives.
        let due = progress.last_checkpoint.elapsed() >= config.checkpoint_interval
            || pipelines.iter().any(Pipeline::over_capacity);
        if progress.dirty && due {
            checkpoint_now(&sources, &mut pipelines, &mut store, &sinks, &mut progress).await?;
        }
        // A source at its bounded end gets the end-of-time advance as soon as it is
        // there, even while another source is still running; a resumed source may
        // already be finished, and its restored windows must close without waiting.
        for (i, source) in sources.iter().enumerate() {
            if ended[i] || !source.finished() {
                continue;
            }
            ended[i] = true;
            let Some(watermark) = source.watermark() else {
                continue;
            };
            for p in 0..pipelines.len() {
                if pipelines[p].source == source.table {
                    run_step(
                        p,
                        watermark,
                        &mut pipelines,
                        &sources,
                        &mut store,
                        &sinks,
                        &mut progress,
                        config.checkpoint_interval,
                    )
                    .await?;
                }
            }
        }
        // Wait on every partition's reader at once and take the first batch to arrive.
        // The loop takes one batch at a time and processes it whole before taking the
        // next, so a batch's input, the order within its partition, the state and a
        // checkpoint's offsets all stay in step.
        let mut waiting = FuturesUnordered::new();
        let mut places = Vec::new();
        for (i, source) in sources.iter_mut().enumerate() {
            if source.finished() {
                continue;
            }
            for (partition, batches) in source.open_readers() {
                places.push((i, partition, batches));
            }
        }
        let places_len = places.len();
        if places_len > 0 {
            places.rotate_left(take_round % places_len);
        }
        take_round = take_round.wrapping_add(1);
        for (i, partition, batches) in places {
            waiting.push(async move { (i, partition, batches.recv().await) });
        }
        // Waking when a checkpoint is due is what keeps the interval while a source is
        // quiet; the loop then checkpoints before waiting again. Without anything taken
        // there is nothing to commit, so the loop waits for input instead of spinning.
        let checkpoint_in = config
            .checkpoint_interval
            .saturating_sub(progress.last_checkpoint.elapsed());
        let next = tokio::select! {
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    break;
                }
                continue;
            }
            _ = tokio::time::sleep(checkpoint_in), if progress.dirty => continue,
            next = waiting.next() => next,
        };
        drop(waiting);
        let Some((i, partition, batch)) = next else {
            // No reader is open. Every source has reached its end, and the loop's
            // end-of-time advance above has already emitted what that closes.
            if !sources.iter().all(KafkaSource::finished) {
                bail!("a source's readers stopped before its bounded end");
            }
            break;
        };
        let Some(batch) = batch else {
            // A reader ended its partition: every record of it was taken before, so the
            // loop's offset is at its end.
            if !sources[i].partition_finished(partition) {
                bail!(
                    "the reader for {} partition {partition} stopped before its end",
                    sources[i].table
                );
            }
            sources[i].close(partition);
            continue;
        };
        let source = &mut sources[i];
        let rows = match batch {
            Ok(batch) => source.take(partition, batch),
            Err(e) => return Err(e),
        };
        progress.report.rows_read += rows.batch.num_rows() as u64;
        // The batch changed state even when it writes no row (a group whose row the sink
        // already holds, or a key a HAVING keeps out): it must still reach a checkpoint,
        // or the cache and the offsets would wait for a later batch that writes one.
        progress.dirty = true;
        let watermark = source.watermark();
        let table = source.table.clone();
        // Every pipeline on the source runs the batch before any of their steps: a
        // checkpoint taken inside one pipeline's step then records offsets whose batch
        // every other pipeline has already processed.
        let indices: Vec<usize> = (0..pipelines.len()).filter(|&p| pipelines[p].source == table).collect();
        let mut outs = Vec::with_capacity(indices.len());
        for &p in &indices {
            let out = pipelines[p]
                .process(rows.clone(), &mut store)
                .with_context(|| format!("INSERT INTO {}", pipelines[p].sink))?;
            outs.push(out);
        }
        for (j, &p) in indices.iter().enumerate() {
            emit(
                &mut pipelines[p],
                &outs[j],
                &sinks,
                &mut store,
                &mut progress.report,
                &mut progress.dirty,
            )
            .await?;
        }
        // Each row was judged against the watermark before it; now the windows the
        // batch's last row closes are emitted and the keys the watermark makes due are
        // re-evaluated, in chunks that checkpoint between them when one is due.
        if let Some(watermark) = watermark {
            for &p in &indices {
                run_step(
                    p,
                    watermark,
                    &mut pipelines,
                    &sources,
                    &mut store,
                    &sinks,
                    &mut progress,
                    config.checkpoint_interval,
                )
                .await?;
            }
        }
    }
    for sink in sinks.values() {
        sink.flush().await?;
    }
    if progress.dirty {
        checkpoint_now(&sources, &mut pipelines, &mut store, &sinks, &mut progress).await?;
    }
    progress.report.largest_step_batch = pipelines.iter().map(Pipeline::largest_step_batch).max().unwrap_or(0);
    progress.report.half_changes = pipelines.iter().map(Pipeline::half_changes).sum();
    tracing::info!(?progress.report, "job stopped");
    Ok(progress.report)
}

/// Log the keys about to be written, then hand the pipeline's rows to its sink.
async fn emit(
    pipeline: &mut Pipeline,
    out: &[Changes],
    sinks: &BTreeMap<String, KafkaSink>,
    store: &mut StateStore,
    report: &mut JobReport,
    dirty: &mut bool,
) -> Result<()> {
    // Taken every step, so keys of rows nothing was sent for are not kept.
    let written = pipeline.take_written();
    let Some((batch, deleted)) = merged_batch(out)? else {
        return Ok(());
    };
    // The keys about to be sent are recorded durably first, so that after a crash the
    // sink's rows for them can be set to the checkpoint's.
    pipeline.log_written(store, written)?;
    hand(
        sinks.get(&pipeline.sink).expect("a sink per INSERT"),
        &batch,
        deleted.as_ref(),
        report,
        dirty,
    )
    .await
}

/// Drain a step's chunks, handing each to its sink before the next is computed. Each
/// chunk's keys were logged by the step, before it could leave.
async fn emit_step(
    step: &mut Step<'_>,
    sinks: &BTreeMap<String, KafkaSink>,
    sink: &str,
    report: &mut JobReport,
    dirty: &mut bool,
) -> Result<()> {
    while let Some(chunk) = step.chunk()? {
        let Some((batch, deleted)) = merged_batch(&chunk)? else {
            continue;
        };
        hand(
            sinks.get(sink).expect("a sink per INSERT"),
            &batch,
            deleted.as_ref(),
            report,
            dirty,
        )
        .await?;
    }
    Ok(())
}

/// Hand a batch of rows to a sink, and count it.
async fn hand(
    sink: &KafkaSink,
    batch: &RecordBatch,
    deleted: Option<&BooleanArray>,
    report: &mut JobReport,
    dirty: &mut bool,
) -> Result<()> {
    sink.write(batch, deleted).await?;
    report.rows_written += batch.num_rows() as u64;
    // A checkpoint must record what these rows belong to, even when no new input was
    // taken (a restored window emitted at the end of a source).
    *dirty = true;
    Ok(())
}

/// The rows of `out` as one batch for a sink, with which of them are deletes.
fn merged_batch(out: &[Changes]) -> Result<Option<(datafusion::arrow::array::RecordBatch, Option<BooleanArray>)>> {
    let Some(first) = out.first() else {
        return Ok(None);
    };
    let batch = concat_batches(&first.batch.schema(), out.iter().map(|c| &c.batch))?;
    let deleted = if out.iter().any(|c| c.deleted.is_some()) {
        let all: Vec<bool> = out
            .iter()
            .flat_map(|c| match &c.deleted {
                Some(d) => d.iter().map(|v| v == Some(true)).collect::<Vec<_>>(),
                None => vec![false; c.batch.num_rows()],
            })
            .collect();
        Some(BooleanArray::from(all))
    } else {
        None
    };
    Ok(Some((batch, deleted)))
}

/// Commit state, window state, source offsets and watermarks together.
fn checkpoint(sources: &[KafkaSource], pipelines: &mut [Pipeline], store: &mut StateStore) -> Result<()> {
    let offsets: Offsets = sources.iter().map(|s| (s.table.clone(), s.offsets.clone())).collect();
    let mut meta = Vec::new();
    for source in sources {
        meta.push((watermark_key(&source.table), serde_json::to_vec(&source.watermarks)?));
        // The step drain target: the highest source watermark a checkpoint has recorded.
        // It only moves up (except when a stored end of time is no longer the source's
        // end), so a checkpoint taken during a drain (whose live watermark a partition
        // added while the job was down holds at MIN) keeps the parked step's W.
        // A stored MAX is a finished bounded source's end of time; if records were added
        // since, the source is no longer finished and the live watermark is the one to
        // use, or the pipeline would stay advanced to MAX and never close a window again.
        let previous = store
            .meta(&source_watermark_key(&source.table))?
            .map(|bytes| serde_json::from_slice::<Option<i64>>(&bytes))
            .transpose()?
            .flatten();
        let at = match source.watermark() {
            None => previous,
            Some(live) => {
                let base = match previous {
                    Some(previous) if previous != i64::MAX || source.finished() => previous,
                    _ => live,
                };
                Some(base.max(live))
            }
        };
        meta.push((source_watermark_key(&source.table), serde_json::to_vec(&at)?));
    }
    for pipeline in pipelines.iter_mut() {
        meta.extend(pipeline.snapshot(store)?);
    }
    store.checkpoint(&offsets, &meta)?;
    for pipeline in pipelines {
        pipeline.forget_logged();
    }
    Ok(())
}

/// Flush every sink, commit the checkpoint, and count it.
async fn checkpoint_now(
    sources: &[KafkaSource],
    pipelines: &mut [Pipeline],
    store: &mut StateStore,
    sinks: &BTreeMap<String, KafkaSink>,
    progress: &mut Progress,
) -> Result<()> {
    for sink in sinks.values() {
        sink.flush().await?;
    }
    checkpoint(sources, pipelines, store)?;
    progress.report.checkpoints += 1;
    progress.last_checkpoint = Instant::now();
    progress.dirty = false;
    tracing::info!(checkpoint = progress.report.checkpoints, "checkpoint committed");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
/// Run pipeline `p`'s step to `watermark`: each chunk is handed to its sink before the
/// next is computed, and between chunks the job checkpoints when one is due (the interval
/// has passed, or a GROUP BY is over its cache), parking the step first and resuming it
/// after. The same function drains a checkpoint's unfinished step at start-up, before any
/// input is read; its caller gives it the source watermark the checkpoint stored, not the
/// live one, so a partition added while the job was down (which lowers the live watermark
/// to the beginning of time) does not skip the drain. A source whose state predates that
/// key falls back to its live watermark, and so does a stored end of time when the
/// bounded source is no longer finished.
async fn run_step(
    p: usize,
    watermark: i64,
    pipelines: &mut [Pipeline],
    sources: &[KafkaSource],
    store: &mut StateStore,
    sinks: &BTreeMap<String, KafkaSink>,
    progress: &mut Progress,
    interval: Duration,
) -> Result<()> {
    loop {
        let sink = pipelines[p].sink.clone();
        let mut step = pipelines[p]
            .advance(watermark, store)
            .with_context(|| format!("INSERT INTO {sink}"))?;
        let mut parked = false;
        while let Some(chunk) = step.chunk()? {
            progress.report.most_groups_in_memory = progress.report.most_groups_in_memory.max(step.groups_in_memory());
            progress.report.most_pending_writes = progress.report.most_pending_writes.max(step.pending_writes());
            progress.dirty = true;
            if let Some((batch, deleted)) = merged_batch(&chunk)? {
                hand(
                    sinks.get(&sink).expect("a sink per INSERT"),
                    &batch,
                    deleted.as_ref(),
                    &mut progress.report,
                    &mut progress.dirty,
                )
                .await?;
            }
            if step.can_park() && (progress.last_checkpoint.elapsed() >= interval || step.over_capacity()) {
                step.park()?;
                parked = true;
                tracing::info!(watermark, "a step is parked for a checkpoint");
                break;
            }
        }
        if !parked {
            return Ok(());
        }
        checkpoint_now(sources, pipelines, store, sinks, progress).await?;
    }
}

fn watermark_key(table: &str) -> String {
    format!("watermarks/{table}")
}

/// The source watermark a checkpoint recorded, which the start-up drain advances to.
fn source_watermark_key(table: &str) -> String {
    format!("watermarks/{table}/source")
}

/// Refuse to resume when the stored operator state does not belong to this job's
/// queries: state no query claims means the INSERTs changed, and a stateful query with
/// no stored state, in a job that has already run, would resume mid-stream without the
/// events before. Either way the job needs a new state directory.
fn check_state_matches(pipelines: &[Pipeline], store: &StateStore, offsets: &Offsets) -> Result<()> {
    let claimed: std::collections::BTreeSet<String> = pipelines.iter().flat_map(Pipeline::definition_keys).collect();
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
        match pipelines.iter().find(|p| &p.insert == insert) {
            None => bail!(
                "the job's INSERTs changed since its state was stored (INSERT number {insert} is no longer there); it needs a new state directory"
            ),
            Some(pipeline) if pipeline.query() != query => bail!(
                "INSERT INTO {}: its query changed since its state was stored; it needs a new state directory",
                pipeline.sink
            ),
            Some(_) => {}
        }
    }
    for pipeline in pipelines {
        if !offsets.contains_key(&pipeline.source) {
            continue;
        }
        for key in pipeline.definition_keys() {
            if store.meta(&key)?.is_none() {
                bail!(
                    "INSERT INTO {}: its state did not exist when the job last ran, so it would miss the events before; it needs a new state directory",
                    pipeline.sink
                );
            }
        }
    }
    Ok(())
}
