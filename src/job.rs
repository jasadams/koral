//! Running a planned job: read, process, write, checkpoint.
//!
//! A job runs in one task. Each loop reads a batch from a source, runs it
//! through every pipeline reading that source and waits for the sinks to
//! acknowledge the results. Only then does the source position count as done,
//! so a checkpoint never records input whose output was not written: after a
//! crash the job resumes from its last checkpoint and may write some rows again
//! (at-least-once delivery).

use crate::connector::{Clients, KafkaSink, KafkaSource, wait_for_topic};
use crate::pipeline::{Pipeline, Rows};
use crate::sql::Job;
use crate::state::{Offsets, StateStore};
use anyhow::{Context, Result, bail};
use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::compute::concat_batches;
use std::collections::BTreeMap;
use std::path::PathBuf;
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
}

/// What a job did, returned when it stops.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct JobReport {
    pub rows_read: u64,
    pub rows_written: u64,
    pub checkpoints: u64,
}

/// Run a job until every source is finished (bounded sources) or `stop` is set.
pub async fn run(job: Job, config: &JobConfig, mut stop: watch::Receiver<bool>) -> Result<JobReport> {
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
            let (mut pipeline, used) = Pipeline::build(&state, &job, branch, &job.tables[&insert.sink])?;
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
        sources.push(KafkaSource::open(table, &mut clients, restored.get(&name), watermarks.as_ref(), &state).await?);
    }
    // Restored windows resume under the restored watermarks: the first pass advances
    // each pipeline to its source's watermark, emitting what that closes.
    for pipeline in &mut pipelines {
        pipeline.restore(&store)?;
    }
    check_state_matches(&pipelines, &store, &restored)?;
    // The crashed run may have sent the sink rows after the last checkpoint, for the keys
    // it logged. Set the sink's rows for them to the checkpoint's before any input is
    // processed, so the replay starts from what the state says the sink holds.
    let mut report = JobReport::default();
    let mut logged = false;
    for pipeline in &mut pipelines {
        let keys = store.written(&pipeline.insert)?;
        if keys.is_empty() {
            continue;
        }
        logged = true;
        let out = pipeline
            .reemit(&keys, &mut store)
            .with_context(|| format!("INSERT INTO {}", pipeline.sink))?;
        if let Some((batch, deleted)) = merged_batch(&out)? {
            sinks
                .get_mut(&pipeline.sink)
                .unwrap()
                .write(&batch, deleted.as_ref())
                .await?;
            report.rows_written += batch.num_rows() as u64;
        }
    }
    if logged {
        for sink in sinks.values_mut() {
            sink.flush().await?;
        }
    }
    // Every log goes, valid keys or not: this run starts fresh files, and never appends
    // after the bad tail of a crashed run's.
    store.clear_written()?;
    tracing::info!(sources = sources.len(), sinks = sinks.len(), "job started");

    let mut last_checkpoint = Instant::now();
    let mut dirty = false;
    // Wait less per fetch when several partitions share the loop.
    let partitions: usize = sources.iter().map(|s| s.offsets.len()).sum();
    let max_wait = Duration::from_millis((500 / partitions.max(1)).max(20) as u64);
    loop {
        if *stop.borrow() {
            break;
        }
        for source in &mut sources {
            let polled = source.poll(max_wait).await?;
            if let Some(polled) = &polled {
                report.rows_read += polled.batch.num_rows() as u64;
                source.offsets.insert(polled.partition, polled.next);
                dirty = true;
            }
            let watermark = source.watermark();
            for pipeline in pipelines.iter_mut().filter(|p| p.source == source.table) {
                let mut out = Vec::new();
                if let Some(polled) = &polled {
                    let rows = Rows {
                        batch: polled.batch.clone(),
                        times: polled.times.clone(),
                        watermarks: polled.watermarks.clone(),
                        judged: None,
                    };
                    out = pipeline
                        .process(rows, &mut store)
                        .with_context(|| format!("INSERT INTO {}", pipeline.sink))?;
                }
                // Each row was judged against the watermark before it; now the windows
                // the batch's last row closes are emitted. A source reaching its bounded
                // end moves the watermark to the end of time, closing them all.
                if let Some(watermark) = watermark {
                    out.extend(
                        pipeline
                            .advance(watermark, &mut store)
                            .with_context(|| format!("INSERT INTO {}", pipeline.sink))?,
                    );
                }
                // One write per poll, however many windows closed.
                // Taken every step, so keys of rows nothing was sent for are not kept.
                let written = pipeline.take_written();
                if let Some(batch) = merged_batch(&out)? {
                    // The keys about to be sent are recorded durably first, so that after
                    // a crash the sink's rows for them can be set to the checkpoint's.
                    pipeline.log_written(&mut store, written)?;
                    sinks
                        .get_mut(&pipeline.sink)
                        .unwrap()
                        .write(&batch.0, batch.1.as_ref())
                        .await?;
                    let batch = batch.0;
                    report.rows_written += batch.num_rows() as u64;
                    dirty = true;
                }
            }
        }
        // A continuously updated GROUP BY over its cache checkpoints early, which saves
        // its groups and trims the cache, so its memory stays bounded.
        let due =
            last_checkpoint.elapsed() >= config.checkpoint_interval || pipelines.iter().any(Pipeline::over_capacity);
        if dirty && due {
            // Offsets count as done only once their output is acknowledged.
            for sink in sinks.values_mut() {
                sink.flush().await?;
            }
            checkpoint(&sources, &mut pipelines, &mut store)?;
            report.checkpoints += 1;
            last_checkpoint = Instant::now();
            dirty = false;
        }
        // Checked after a pass, so a source that is already finished still closes its
        // windows (its watermark is at the end of time).
        if !sources.is_empty() && sources.iter().all(|s| s.finished()) {
            break;
        }
        if stop.has_changed().unwrap_or(true) && *stop.borrow_and_update() {
            break;
        }
    }
    for sink in sinks.values_mut() {
        sink.flush().await?;
    }
    if dirty {
        checkpoint(&sources, &mut pipelines, &mut store)?;
        report.checkpoints += 1;
    }
    tracing::info!(?report, "job stopped");
    Ok(report)
}

/// The rows of `out` as one batch for a sink, with which of them are deletes.
fn merged_batch(
    out: &[crate::pipeline::Changes],
) -> Result<Option<(datafusion::arrow::array::RecordBatch, Option<BooleanArray>)>> {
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

fn watermark_key(table: &str) -> String {
    format!("watermarks/{table}")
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
