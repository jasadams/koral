//! The coordinator: starts the instances in phases, triggers and commits checkpoints,
//! and ends the job, normally or on the first error.
//!
//! It runs on the async runtime and never blocks: instances reach it through an unbounded
//! channel of events, the commit runs on the blocking pool, and joining a thread does too.

use super::{CancelSwitch, Control, Event, Flags, KeyedInstance, Report, SourceInstance};
use crate::connector::KafkaSink;
use crate::job::JobReport;
use crate::state::{Offsets, Overlay, Store};
use anyhow::{Result, anyhow, bail};
use crossbeam_channel::Sender;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc::UnboundedReceiver, watch};

/// Everything the coordinator runs: the instances and the wires to them.
pub(crate) struct Dataflow {
    pub sources: Vec<SourceInstance>,
    pub keyed: Vec<KeyedInstance>,
    /// The thread names, by instance id (sources first).
    pub names: Vec<String>,
    /// Each instance's control channel, by id.
    pub controls: Vec<Sender<Control>>,
    /// Dropped to tell every instance the job is stopping.
    pub cancel: CancelSwitch,
    pub events: UnboundedReceiver<Event>,
    pub sinks: Vec<Arc<KafkaSink>>,
    /// The keys the crashed run logged, for the instance that holds their INSERT's last stage.
    pub reemit: BTreeMap<usize, Vec<Vec<u8>>>,
    /// The watermark each keyed instance drains to.
    pub drain: BTreeMap<usize, Option<i64>>,
    pub store: Arc<Store>,
    pub flags: Arc<Flags>,
    pub checkpoint_interval: Duration,
    /// The number of instances the stages of this run use, stored with each checkpoint
    /// so a restart knows what parallelism the stored state was written at.
    pub parallelism: usize,
    /// Start-up recovery only: re-emit, drain, checkpoint once with no input read, and
    /// stop, so the job can then rebuild at the wanted parallelism.
    pub recover_only: bool,
    /// The test hook (see [`crate::JobConfig::hook`]).
    pub hook: Option<fn(&str) -> Result<()>>,
}

/// Run `body` as instance `id`'s thread: whatever ends it, an error or a panic, is reported
/// as the instance's exit, so the coordinator always learns that it is gone.
pub(crate) fn guarded(
    id: usize,
    events: &tokio::sync::mpsc::UnboundedSender<Event>,
    body: impl FnOnce() -> Result<Report>,
) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)).unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "a panic".to_string());
        Err(anyhow!("instance {id} panicked: {message}"))
    });
    let _ = events.send(Event::Exited(id, result));
}

/// What the coordinator's loop needs of the job.
#[derive(Clone, Copy)]
struct Drive<'a> {
    store: &'a Arc<Store>,
    flags: &'a Arc<Flags>,
    interval: Duration,
    hook: Option<fn(&str) -> Result<()>>,
}

struct Inflight {
    epoch: u64,
    acks: Vec<super::Ack>,
}

struct Coordinator {
    controls: Vec<Sender<Control>>,
    names: Vec<String>,
    events: UnboundedReceiver<Event>,
    exited: Vec<bool>,
    reports: Vec<(usize, Report)>,
    source_ids: Vec<usize>,
    keyed_ids: Vec<usize>,
    parallelism: usize,
    recover_only: bool,
}

pub(crate) async fn run_dataflow(flow: Dataflow, mut stop: watch::Receiver<bool>) -> Result<JobReport> {
    let Dataflow {
        sources,
        keyed,
        names,
        controls,
        cancel,
        events,
        sinks,
        reemit,
        drain,
        store,
        flags,
        checkpoint_interval,
        parallelism,
        recover_only,
        hook,
    } = flow;
    let total = controls.len();
    let mut coordinator = Coordinator {
        controls,
        names,
        events,
        exited: vec![false; total],
        reports: Vec::new(),
        source_ids: sources.iter().map(|s| s.id).collect(),
        keyed_ids: keyed.iter().map(|k| k.id).collect(),
        parallelism,
        recover_only,
    };
    let mut running = Running {
        cancel: Some(cancel),
        sinks,
        threads: Vec::with_capacity(total),
        commits: Vec::new(),
    };
    // An instance is dropped only after its exit is reported: its channels then close
    // after the reason, so the first error the coordinator sees is the cause, not the
    // instances that noticed it.
    for mut source in sources {
        let (id, events) = (source.id, source.wires.events.clone());
        let name = coordinator.names[id].clone();
        running
            .threads
            .push(spawn(name, move || guarded(id, &events, || source.run()))?);
    }
    for mut instance in keyed {
        let (id, events) = (instance.id, instance.wires.events.clone());
        let name = coordinator.names[id].clone();
        running
            .threads
            .push(spawn(name, move || guarded(id, &events, || instance.run()))?);
    }
    let driven = coordinator
        .drive(
            &Drive {
                store: &store,
                flags: &flags,
                interval: checkpoint_interval,
                hook,
            },
            &mut stop,
            &mut running,
            reemit,
            drain,
        )
        .await;
    if driven.is_err() {
        // No more commits: a step dropped mid-way must never be checkpointed. Stop the
        // writers and every instance, and wait for them all.
        running.stop();
        let cause = coordinator.wait_for_exits().await;
        // A control sent to an instance that had already failed reports it gone: the
        // error is the instance's own.
        if let (Err(error), Some(cause)) = (&driven, cause)
            && error.is::<InstanceGone>()
        {
            tokio::task::spawn_blocking(move || running.join())
                .await
                .map_err(|e| anyhow!("joining the instances failed: {e}"))?;
            return Err(cause);
        }
    }
    // Joining waits for threads that are already leaving: it runs where blocking is allowed.
    tokio::task::spawn_blocking(move || running.join())
        .await
        .map_err(|e| anyhow!("joining the instances failed: {e}"))?;
    driven
}

/// An instance whose thread has ended was sent a control.
#[derive(Debug)]
struct InstanceGone(String);

impl std::fmt::Display for InstanceGone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "instance {} is gone", self.0)
    }
}

impl std::error::Error for InstanceGone {}

/// The threads of a running job, and what stops them. Dropping it (the job's future is
/// dropped, as a test or a caller that gives up does) stops and joins them: the job's
/// state store is then closed when the drop returns, as it is when a job ends.
struct Running {
    cancel: Option<CancelSwitch>,
    sinks: Vec<Arc<KafkaSink>>,
    threads: Vec<std::thread::JoinHandle<()>>,
    /// The commit threads of checkpoints.
    commits: Vec<std::thread::JoinHandle<()>>,
}

impl Running {
    /// Tell every instance and writer the job is stopping.
    fn stop(&mut self) {
        drop(self.cancel.take());
        for sink in &self.sinks {
            sink.abort();
        }
    }

    /// Keep the thread of the commit now running. The one before it has ended (its result
    /// came before this checkpoint was triggered), so it is joined: a thread that ended
    /// but was never joined keeps its stack, one more for every checkpoint of a long job.
    fn keep_commit(&mut self, handle: std::thread::JoinHandle<()>) {
        for finished in self.commits.drain(..) {
            let _ = finished.join();
        }
        self.commits.push(handle);
    }

    fn join(&mut self) {
        for thread in self.threads.drain(..).chain(self.commits.drain(..)) {
            let _ = thread.join();
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.threads.is_empty() && self.commits.is_empty() {
            return;
        }
        self.stop();
        self.join();
    }
}

fn spawn(name: String, body: impl FnOnce() + Send + 'static) -> Result<std::thread::JoinHandle<()>> {
    Ok(std::thread::Builder::new().name(name).spawn(body)?)
}

impl Coordinator {
    fn send(&self, id: usize, control: Control) -> Result<()> {
        self.controls[id]
            .send(control)
            .map_err(|_| anyhow::Error::new(InstanceGone(self.names[id].clone())))
    }

    /// The next event; an instance that ended is an error unless the job is shutting down.
    async fn next(&mut self) -> Result<Event> {
        match self.events.recv().await {
            None => bail!("every instance is gone"),
            Some(Event::Exited(id, result)) => {
                self.exited[id] = true;
                match result {
                    Err(e) => Err(e.context(format!("instance {}", self.names[id]))),
                    Ok(_) => bail!("instance {} ended before the job did", self.names[id]),
                }
            }
            Some(event) => Ok(event),
        }
    }

    /// Wait for `count` events of one start-up phase. Others that arrive meanwhile (work
    /// that a later checkpoint must record) are not phase events.
    async fn wait_for(&mut self, count: usize, phase: fn(&Event) -> bool) -> Result<()> {
        let mut seen = 0;
        while seen < count {
            let event = self.next().await?;
            if phase(&event) {
                seen += 1;
            } else if !matches!(event, Event::Dirty | Event::Early | Event::CaughtUp) {
                bail!("an instance reported before it was asked to");
            }
        }
        Ok(())
    }

    /// Wait for every instance to exit; returns the first error one of them reported.
    async fn wait_for_exits(&mut self) -> Option<anyhow::Error> {
        let mut cause = None;
        while self.exited.iter().any(|done| !done) {
            match self.events.recv().await {
                Some(Event::Exited(id, result)) => {
                    self.exited[id] = true;
                    if let Err(e) = result {
                        cause.get_or_insert(e.context(format!("instance {}", self.names[id])));
                    }
                }
                Some(_) => {}
                None => break,
            }
        }
        cause
    }

    async fn drive(
        &mut self,
        job: &Drive<'_>,
        stop: &mut watch::Receiver<bool>,
        running: &mut Running,
        mut reemit: BTreeMap<usize, Vec<Vec<u8>>>,
        drain: BTreeMap<usize, Option<i64>>,
    ) -> Result<JobReport> {
        let Drive {
            store,
            flags,
            interval,
            hook,
        } = *job;
        // Phase 1: the instances that hold a stage that wrote keys the crashed run logged
        // send the sink those rows again, and flush.
        for id in self.keyed_ids.clone() {
            self.send(id, Control::Reemit(reemit.remove(&id).unwrap_or_default()))?;
        }
        self.wait_for(self.keyed_ids.len(), |event| matches!(event, Event::Reemitted))
            .await?;
        // Every log goes, valid keys or not: this run starts fresh files, and never
        // appends after the bad tail of a crashed run's.
        let clearing = store.clone();
        tokio::task::spawn_blocking(move || clearing.clear_written())
            .await
            .map_err(|e| anyhow!("removing the logs failed: {e}"))??;
        // Phase 2: a checkpoint may have left a step unfinished: each instance finishes it
        // before any input is read. It may checkpoint meanwhile, as a step does at any time.
        for id in self.keyed_ids.clone() {
            self.send(id, Control::Drain(drain.get(&id).copied().flatten()))?;
        }
        let mut report = JobReport::default();
        let mut drained = 0usize;
        let mut started = false;
        let mut epoch = 0u64;
        let mut inflight: Option<Inflight> = None;
        let mut committing: Option<tokio::sync::oneshot::Receiver<Result<()>>> = None;
        // The checkpoint being committed holds input a parked step read ahead.
        let mut committing_stashed = false;
        let mut last = Instant::now();
        let mut ended = 0usize;
        let mut finishing = false;
        // A checkpoint was triggered after every source had stopped.
        let mut closing = false;
        let mut stop_seen = *stop.borrow();
        // Source instances that have said they take no more input.
        let mut stopped = 0usize;
        let mut asked_to_stop = false;
        // The last checkpoint was cut inside a step, or before input it holds has run:
        // there is work it does not include.
        let mut unfinished = false;
        // The instances whose parked step the checkpoint being committed was cut in, and
        // whether it holds input each had read ahead.
        let mut committing_parked: Vec<(String, bool)> = Vec::new();
        loop {
            // Phase 3: read. A recovery-only run that has drained asks for its closing
            // checkpoint instead of reading input.
            if !started && drained == self.keyed_ids.len() {
                if self.recover_only {
                    finishing = true;
                } else {
                    started = true;
                    for id in self.source_ids.clone() {
                        self.send(id, Control::Start)?;
                    }
                    tracing::info!(
                        sources = self.source_ids.len(),
                        keyed = self.keyed_ids.len(),
                        "job started"
                    );
                }
            }
            if started && !finishing && (stop_seen || (ended == self.source_ids.len() && !self.source_ids.is_empty())) {
                finishing = true;
            }
            // The last checkpoint of a job whose sources ended waits for the steps that the end
            // made due; one that is stopped may park them.
            if ended == self.source_ids.len() && !self.source_ids.is_empty() {
                flags.ending.store(true, Ordering::Release);
            }
            if finishing && !asked_to_stop {
                asked_to_stop = true;
                for id in self.source_ids.clone() {
                    self.send(id, Control::Stop)?;
                }
            }
            // The last checkpoint is decided only once no source takes input any more.
            let quiet = finishing && stopped == self.source_ids.len();
            let dirty = flags.dirty.load(Ordering::Acquire);
            if inflight.is_none() && committing.is_none() {
                let early = flags.early.load(Ordering::Acquire);
                let due = last.elapsed() >= interval || early;
                // Once the job is finishing only an instance that asks (a step over its cache
                // share, waiting for a checkpoint with input blocked behind it) gets one
                // before those that close the job, which wait for every source to stop.
                //
                // The job ends only when a checkpoint triggered after that has committed
                // with nothing left dirty or unfinished, whether or not anything was marked:
                // a message may still be unread or its step running with no mark yet. A
                // checkpoint's barrier travels behind everything sent before it, so every
                // instance runs all of that before it cuts, and one with a step still to
                // finish then says so and gets another. A recovery-only run so also ends
                // with a checkpoint at the stored parallelism.
                if (quiet && (!closing || dirty || unfinished)) || ((!finishing || early) && dirty && due) {
                    epoch += 1;
                    closing |= quiet;
                    flags.dirty.store(false, Ordering::Release);
                    flags.early.store(false, Ordering::Release);
                    flags.pending.store(epoch, Ordering::Release);
                    // Sources cut at their next batch; a keyed instance that waits for the
                    // trigger (a parked step) wakes to read ahead.
                    for id in self
                        .source_ids
                        .iter()
                        .chain(&self.keyed_ids)
                        .copied()
                        .collect::<Vec<_>>()
                    {
                        self.send(id, Control::Trigger(epoch))?;
                    }
                    inflight = Some(Inflight {
                        epoch,
                        acks: Vec::new(),
                    });
                } else if quiet {
                    break;
                }
            }
            // Waking when a checkpoint is due is what keeps the interval while a source is
            // quiet; without anything taken there is nothing to commit, so wait for input.
            let wait = if inflight.is_none() && dirty {
                interval.saturating_sub(last.elapsed())
            } else {
                Duration::from_secs(3600)
            };
            tokio::select! {
                event = self.next() => match event? {
                    Event::Ack(ack) => {
                        let Some(current) = inflight.as_mut() else {
                            bail!("an ack arrived with no checkpoint under way");
                        };
                        if ack.epoch != current.epoch {
                            bail!("an ack for checkpoint {} arrived during checkpoint {}", ack.epoch, current.epoch);
                        }
                        current.acks.push(*ack);
                        if current.acks.len() == self.controls.len() {
                            let done = inflight.take().expect("checked above");
                            unfinished = done.acks.iter().any(|ack| ack.unfinished);
                            committing_stashed = done.acks.iter().any(|ack| ack.stashed);
                            committing_parked = done
                                .acks
                                .iter()
                                .filter_map(|ack| ack.parked.clone().map(|name| (name, ack.stashed)))
                                .collect();
                            tracing::info!(checkpoint = done.epoch, "every instance has cut the checkpoint");
                            if let Some(hook) = hook {
                                hook("acks")?;
                            }
                            let (handle, result) = commit(store.clone(), done, hook, self.parallelism);
                            running.keep_commit(handle);
                            committing = Some(result);
                        }
                    }
                    Event::Drained => drained += 1,
                    Event::Ended => ended += 1,
                    Event::Stopped => stopped += 1,
                    Event::Early | Event::Dirty => {}
                    Event::CaughtUp => {
                        for id in self.source_ids.clone() {
                            self.send(id, Control::Resume)?;
                        }
                    }
                    Event::Reemitted => bail!("an instance re-emitted twice"),
                    Event::Exited(..) => unreachable!("next() handles exits"),
                },
                result = async {
                    match committing.as_mut() {
                        Some(result) => result.await,
                        None => std::future::pending().await,
                    }
                } => {
                    committing = None;
                    result.map_err(|_| anyhow!("the commit thread ended without a result"))??;
                    let stashed = committing_stashed;
                    if let Some(hook) = hook {
                        hook("committed")?;
                        if stashed {
                            hook("stashed")?;
                        }
                        // A checkpoint cut inside a parked step: tests that kill at
                        // this point need it kept apart, and by instance.
                        for (name, stashed) in &committing_parked {
                            hook("parked-committed")?;
                            hook(&format!("parked-committed:{name}"))?;
                            if *stashed {
                                hook(&format!("parked-stashed:{name}"))?;
                            }
                        }
                    }
                    for id in 0..self.controls.len() {
                        self.send(id, Control::Complete(epoch))?;
                    }
                    report.checkpoints += 1;
                    last = Instant::now();
                    tracing::info!(checkpoint = report.checkpoints, "checkpoint committed");
                }
                changed = stop.changed(), if !stop_seen => {
                    if changed.is_err() || *stop.borrow() {
                        stop_seen = true;
                    }
                }
                _ = tokio::time::sleep(wait) => {}
            }
        }
        // Phase 4: every checkpoint is committed: the instances leave.
        for id in 0..self.controls.len() {
            self.send(id, Control::Shutdown)?;
        }
        while self.reports.len() < self.controls.len() {
            match self.events.recv().await {
                Some(Event::Exited(id, Ok(instance))) => {
                    self.exited[id] = true;
                    self.reports.push((id, instance));
                }
                Some(Event::Exited(id, Err(e))) => {
                    self.exited[id] = true;
                    return Err(e.context(format!("instance {}", self.names[id])));
                }
                Some(_) => {}
                None => bail!("every instance is gone"),
            }
        }
        for (id, instance) in &self.reports {
            if self.source_ids.contains(id) {
                report.source_rows.insert(self.names[*id].clone(), instance.rows_read);
            } else {
                report.keyed_rows.insert(self.names[*id].clone(), instance.rows_in);
                if instance.rows_written > 0 {
                    report
                        .keyed_written
                        .insert(self.names[*id].clone(), instance.rows_written);
                }
                if instance.rows_reemitted > 0 {
                    report
                        .keyed_reemitted
                        .insert(self.names[*id].clone(), instance.rows_reemitted);
                }
            }
            report.rows_read += instance.rows_read;
            report.rows_written += instance.rows_written;
            report.largest_step_batch = report.largest_step_batch.max(instance.largest_step_batch);
            report.largest_read_held = report.largest_read_held.max(instance.largest_read_held);
            report.most_groups_in_memory = report.most_groups_in_memory.max(instance.most_groups_in_memory);
            report.most_pending_writes = report.most_pending_writes.max(instance.most_pending_writes);
            report.half_changes += instance.half_changes;
            report.schedule_scan_nanos += instance.schedule_scan_nanos;
            report.largest_stash = report.largest_stash.max(instance.largest_stash);
            report.late_rows += instance.late_rows;
            report.largest_message = report.largest_message.max(instance.largest_message);
            report.most_carried_rows = report.most_carried_rows.max(instance.most_carried_rows);
            report.most_carried_rows_in_memory = report
                .most_carried_rows_in_memory
                .max(instance.most_carried_rows_in_memory);
            report.largest_window_checkpoint_bytes = report
                .largest_window_checkpoint_bytes
                .max(instance.largest_window_checkpoint_bytes);
            report.stashed_before_a_trigger += instance.stashed_before_a_trigger;
        }
        tracing::info!(?report, "job stopped");
        Ok(report)
    }
}

/// Store one arrival counter per operator: the highest value any instance of its stage
/// kept at this checkpoint. Arrival numbers order only one key's rows, and a key is on
/// one instance, so no instance may restart below a number its groups hold.
fn merge_arrivals(meta: Vec<(String, Vec<u8>)>) -> Result<Vec<(String, Vec<u8>)>> {
    let mut highest: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut merged = Vec::with_capacity(meta.len());
    for (key, value) in meta {
        let Some(prefix) = key.strip_suffix("/arrivals") else {
            merged.push((key, value));
            continue;
        };
        let number = i64::from_le_bytes(
            value
                .as_slice()
                .try_into()
                .map_err(|_| anyhow!("an arrival counter is not eight bytes"))?,
        );
        let entry = highest.entry(prefix.to_string()).or_insert_with(|| value.clone());
        let old = i64::from_le_bytes(entry.as_slice().try_into().expect("an arrival counter is eight bytes"));
        if number > old {
            *entry = value;
        }
    }
    for (prefix, value) in highest {
        merged.push((format!("{prefix}/arrivals"), value));
    }
    Ok(merged)
}

/// Commit checkpoint `inflight.epoch` on a thread of its own (which the job's drop joins):
/// every instance's frozen rows, offsets, partition watermarks and meta values, in one
/// batch. The result comes back on the channel.
fn commit(
    store: Arc<Store>,
    inflight: Inflight,
    hook: Option<fn(&str) -> Result<()>>,
    parallelism: usize,
) -> (std::thread::JoinHandle<()>, tokio::sync::oneshot::Receiver<Result<()>>) {
    let (done, result) = tokio::sync::oneshot::channel();
    let handle = std::thread::spawn(move || {
        let committed = (|| {
            let mut frozen: Vec<Arc<Overlay>> = Vec::new();
            let mut offsets = Offsets::new();
            let mut watermarks: BTreeMap<String, BTreeMap<i32, i64>> = BTreeMap::new();
            let mut meta: Vec<(String, Vec<u8>)> = Vec::new();
            let mut removed: Vec<String> = Vec::new();
            let mut unfinished = false;
            for ack in inflight.acks {
                unfinished |= ack.unfinished;
                frozen.push(ack.frozen);
                meta.extend(ack.meta);
                removed.extend(ack.removed);
                for positions in ack.positions {
                    offsets
                        .entry(positions.table.clone())
                        .or_default()
                        .extend(positions.offsets);
                    watermarks
                        .entry(positions.table)
                        .or_default()
                        .extend(positions.watermarks);
                }
            }
            let mut meta = merge_arrivals(meta)?;
            for (table, partitions) in watermarks {
                meta.push((format!("watermarks/{table}"), serde_json::to_vec(&partitions)?));
            }
            // Drop parked-step markers of instances that no longer exist at this
            // parallelism: a later restart at a higher parallelism must not see them.
            let current: std::collections::BTreeSet<String> = meta
                .iter()
                .filter(|(key, _)| key.starts_with("parked/"))
                .map(|(key, _)| key.clone())
                .collect();
            for key in store.meta_keys("parked/")? {
                if !current.contains(&key) {
                    removed.push(key);
                }
            }
            // The store's format and the run's parallelism are recorded in every
            // checkpoint: a store of the old layout is refused, and a switch phase knows
            // what parallelism the stored state was written at.
            meta.push((
                "koral/key-groups".to_string(),
                (crate::keygroup::MAX_KEY_GROUPS as u64).to_le_bytes().to_vec(),
            ));
            meta.push((
                "koral/parallelism".to_string(),
                (parallelism as u64).to_le_bytes().to_vec(),
            ));
            meta.push(("koral/unfinished".to_string(), vec![u8::from(unfinished)]));
            if let Some(hook) = hook {
                hook("commit")?;
            }
            store.commit(&frozen, &offsets, &meta, &removed)
        })();
        let _ = done.send(committed);
    });
    (handle, result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::Ack;

    /// Whatever ends an instance's thread, the coordinator hears of it as its exit.
    #[tokio::test]
    async fn a_panic_an_error_and_a_clean_end_are_each_reported_as_the_instances_exit() {
        let (events, mut heard) = tokio::sync::mpsc::unbounded_channel();
        guarded(1, &events, || panic!("a stage went wrong"));
        guarded(2, &events, || Err(anyhow!("a decode failed")));
        guarded(3, &events, || Ok(Report::default()));
        let mut exits = Vec::new();
        for _ in 0..3 {
            let Some(Event::Exited(id, result)) = heard.recv().await else {
                panic!("an exit comes first");
            };
            exits.push((id, result.map(|_| ()).map_err(|e| e.to_string())));
        }
        assert_eq!(exits[0].0, 1);
        assert!(
            exits[0]
                .1
                .as_ref()
                .unwrap_err()
                .contains("panicked: a stage went wrong"),
            "{exits:?}"
        );
        assert_eq!(exits[1].1.as_ref().unwrap_err(), "a decode failed");
        assert!(exits[2].1.is_ok());
    }

    #[test]
    fn arrival_counters_are_merged_to_the_highest_one_per_operator() {
        let meta = vec![
            ("window/0.0/1/arrivals".to_string(), 3i64.to_le_bytes().to_vec()),
            ("window/0.0/1/arrivals".to_string(), 7i64.to_le_bytes().to_vec()),
            ("window/0.0/1/arrivals".to_string(), 5i64.to_le_bytes().to_vec()),
            ("window/0.0/1/format".to_string(), b"4".to_vec()),
        ];
        let merged = merge_arrivals(meta).unwrap();
        assert_eq!(
            merged,
            vec![
                ("window/0.0/1/format".to_string(), b"4".to_vec()),
                ("window/0.0/1/arrivals".to_string(), 7i64.to_le_bytes().to_vec()),
            ]
        );
    }

    /// Run a job that is told to stop as it starts, with the test playing its one source and
    /// one keyed instance, and return the controls each was sent. `marked` says the job
    /// has work marked and asks for its checkpoint early before anything has started.
    async fn controls_of_a_job_stopped_as_it_starts(marked: bool) -> [Vec<String>; 2] {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path(), &Default::default()).unwrap());
        let (events, heard) = tokio::sync::mpsc::unbounded_channel();
        let (source, source_controls) = crossbeam_channel::unbounded();
        let (keyed, keyed_controls) = crossbeam_channel::unbounded();
        let mut parts = [store.part("source"), store.part("keyed")];
        let instances = std::thread::spawn(move || {
            let mut told = [Vec::new(), Vec::new()];
            let receivers = [source_controls, keyed_controls];
            let mut left = 0;
            while left < 2 {
                let mut select = crossbeam_channel::Select::new();
                for receiver in &receivers {
                    select.recv(receiver);
                }
                let operation = select.select();
                let id = operation.index();
                let control = operation.recv(&receivers[id]).expect("the coordinator is there");
                let (name, event) = match control {
                    Control::Reemit(_) => ("reemit".to_string(), Some(Event::Reemitted)),
                    Control::Drain(_) => ("drain".to_string(), Some(Event::Drained)),
                    Control::Start => ("start".to_string(), None),
                    Control::Stop => ("stop".to_string(), Some(Event::Stopped)),
                    Control::Trigger(epoch) => {
                        let ack = Ack {
                            epoch,
                            frozen: parts[id].freeze(epoch),
                            meta: Vec::new(),
                            removed: Vec::new(),
                            unfinished: false,
                            stashed: false,
                            parked: None,
                            positions: Vec::new(),
                        };
                        (format!("trigger {epoch}"), Some(Event::Ack(Box::new(ack))))
                    }
                    Control::Complete(epoch) => {
                        parts[id].complete(epoch).expect("the epoch completes");
                        (format!("complete {epoch}"), None)
                    }
                    Control::Resume => ("resume".to_string(), None),
                    Control::Shutdown => {
                        left += 1;
                        ("shutdown".to_string(), Some(Event::Exited(id, Ok(Report::default()))))
                    }
                };
                told[id].push(name);
                if let Some(event) = event {
                    events.send(event).expect("the coordinator listens");
                }
            }
            told
        });
        let mut coordinator = Coordinator {
            controls: vec![source, keyed],
            names: vec!["source".to_string(), "keyed".to_string()],
            events: heard,
            exited: vec![false; 2],
            reports: Vec::new(),
            source_ids: vec![0],
            keyed_ids: vec![1],
            parallelism: 1,
            recover_only: false,
        };
        let flags = Arc::new(Flags::default());
        flags.dirty.store(marked, Ordering::Release);
        flags.early.store(marked, Ordering::Release);
        let (_stop, mut stopped) = watch::channel(true);
        let mut running = Running {
            cancel: None,
            sinks: Vec::new(),
            threads: Vec::new(),
            commits: Vec::new(),
        };
        let job = Drive {
            store: &store,
            flags: &flags,
            interval: Duration::from_secs(3600),
            hook: None,
        };
        coordinator
            .drive(&job, &mut stopped, &mut running, BTreeMap::new(), BTreeMap::new())
            .await
            .unwrap();
        running.join();
        instances.join().unwrap()
    }

    /// A source's message sent before it stopped may still be unread when nothing is
    /// marked for a checkpoint, so the job takes one triggered after the sources stopped
    /// before it lets any instance leave.
    #[tokio::test]
    async fn a_stopped_job_commits_a_checkpoint_before_it_shuts_down_though_nothing_is_marked() {
        let [source, keyed] = controls_of_a_job_stopped_as_it_starts(false).await;
        assert_eq!(source, ["start", "stop", "trigger 1", "complete 1", "shutdown"]);
        assert_eq!(keyed, ["reemit", "drain", "trigger 1", "complete 1", "shutdown"]);
    }

    /// A checkpoint triggered before the sources stopped is not the one that closes the
    /// job: what a source sent afterwards is behind no barrier of it.
    #[tokio::test]
    async fn a_checkpoint_triggered_before_the_sources_stopped_does_not_close_the_job() {
        let [_, keyed] = controls_of_a_job_stopped_as_it_starts(true).await;
        assert_eq!(
            keyed,
            [
                "reemit",
                "drain",
                "trigger 1",
                "complete 1",
                "trigger 2",
                "complete 2",
                "shutdown"
            ]
        );
    }

    /// Commit threads are reaped as they end: after any number of checkpoints the job
    /// holds only the latest.
    #[test]
    fn only_the_latest_commit_thread_is_kept() {
        let mut running = Running {
            cancel: None,
            sinks: Vec::new(),
            threads: Vec::new(),
            commits: Vec::new(),
        };
        let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for _ in 0..50 {
            let ran = ran.clone();
            running.keep_commit(std::thread::spawn(move || {
                ran.fetch_add(1, Ordering::SeqCst);
            }));
            assert!(
                running.commits.len() <= 1,
                "{} commit threads kept",
                running.commits.len()
            );
        }
        running.join();
        assert_eq!(ran.load(Ordering::SeqCst), 50);
    }
}
