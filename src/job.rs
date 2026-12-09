//! Running a planned job: read, process, write, checkpoint.
//!
//! A job runs in one task. Each loop reads a batch from a source, runs it
//! through every pipeline reading that source and waits for the sinks to
//! acknowledge the results. Only then does the source position count as done,
//! so a checkpoint never records input whose output was not written: after a
//! crash the job resumes from its last checkpoint and may write some rows again
//! (at-least-once delivery).

use crate::connector::{Clients, KafkaSink, KafkaSource};
use crate::pipeline::Pipeline;
use crate::sql::Job;
use crate::state::{Offsets, StateStore};
use anyhow::{Context, Result, bail};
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
    let mut owners: BTreeMap<String, String> = BTreeMap::new();
    for insert in &job.inserts {
        let (pipeline, used) = Pipeline::build(&state, &job, &insert.plan, &job.tables[&insert.sink])?;
        // Each state table and MERGE view belongs to one INSERT for now, so writes
        // happen in one order. Sharing them between INSERTs comes in a later milestone.
        for name in used {
            if let Some(other) = owners.insert(name.clone(), insert.sink.clone()) {
                bail!(
                    "{name} is used by both INSERT INTO {other} and INSERT INTO {}; one INSERT per state table is supported for now",
                    insert.sink
                );
            }
        }
        pipelines.push(pipeline);
    }
    for (name, table) in &job.tables {
        if let Some(key) = &table.primary_key
            && owners.contains_key(name)
        {
            store.check_layout(name, &table.schema, key)?;
        }
    }
    let mut sources = Vec::new();
    for name in pipelines
        .iter()
        .map(|p| p.source.clone())
        .collect::<std::collections::BTreeSet<_>>()
    {
        let table = &job.tables[&name];
        sources.push(KafkaSource::open(table, &mut clients, restored.get(&name)).await?);
    }
    let mut sinks = BTreeMap::new();
    for name in pipelines.iter().map(|p| p.sink.clone()) {
        if !sinks.contains_key(&name) {
            sinks.insert(name.clone(), KafkaSink::open(&job.tables[&name], &mut clients).await?);
        }
    }
    tracing::info!(sources = sources.len(), sinks = sinks.len(), "job started");

    let mut report = JobReport::default();
    let mut last_checkpoint = Instant::now();
    let mut dirty = false;
    // Wait less per fetch when several partitions share the loop.
    let partitions: usize = sources.iter().map(|s| s.offsets.len()).sum();
    let max_wait = Duration::from_millis((500 / partitions.max(1)).max(20) as u64);
    loop {
        if *stop.borrow() || (!sources.is_empty() && sources.iter().all(|s| s.finished())) {
            break;
        }
        for source in &mut sources {
            let Some((batch, partition, next)) = source.poll(max_wait).await? else {
                continue;
            };
            report.rows_read += batch.num_rows() as u64;
            for pipeline in pipelines.iter().filter(|p| p.source == source.table) {
                let out = pipeline
                    .process(&batch, &mut store)
                    .with_context(|| format!("INSERT INTO {}", pipeline.sink))?;
                sinks.get_mut(&pipeline.sink).unwrap().write(&out).await?;
                report.rows_written += out.num_rows() as u64;
            }
            source.offsets.insert(partition, next);
            dirty = true;
        }
        if dirty && last_checkpoint.elapsed() >= config.checkpoint_interval {
            checkpoint(&sources, &mut store)?;
            report.checkpoints += 1;
            last_checkpoint = Instant::now();
            dirty = false;
        }
        if stop.has_changed().unwrap_or(true) && *stop.borrow_and_update() {
            break;
        }
    }
    if dirty {
        checkpoint(&sources, &mut store)?;
        report.checkpoints += 1;
    }
    tracing::info!(?report, "job stopped");
    Ok(report)
}

/// Commit state and source offsets together.
fn checkpoint(sources: &[KafkaSource], store: &mut StateStore) -> Result<()> {
    let offsets: Offsets = sources.iter().map(|s| (s.table.clone(), s.offsets.clone())).collect();
    store.checkpoint(&offsets)
}
