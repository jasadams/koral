//! A job as parallel instances of its stages, run on threads of their own.
//!
//! Each `INSERT` is cut into stages ([`crate::pipeline::physical`]); this module runs them.
//! A source stage runs as one *source instance* per core: instance `i` owns the partitions
//! `p % cores == i` of every source table, reads them, stamps their rows with its
//! watermark, and runs the first stage of every `INSERT` on the table in the same thread.
//! A keyed stage runs as one instance per core (or one, with its reason in the plan), each
//! a thread that reads one bounded channel from each upstream instance and sends what it
//! makes to the next stage's instances by key group. Each instance that hands rows to a
//! sink has a writer of its own.
//!
//! The *coordinator* ([`coordinator`]) is the async task that runs the job: it starts the
//! instances in phases (re-emit, drain, read), triggers checkpoints, commits them, and
//! stops everything on an error. A checkpoint is Flink's: sources cut their input at a
//! batch boundary and send a barrier on every channel; an instance aligns the barriers of
//! its channels, flushes its sinks, snapshots, freezes its overlay as the epoch, forwards
//! the barrier and acks; with every ack in, the coordinator commits once and tells every
//! instance the epoch is complete, which is when each removes its written-key logs.
//!
//! Instances never wait on the async runtime: readers put batches in a channel the source
//! thread selects on together with its control channel and the job's `cancel`, and sinks
//! take rows through their own channel. So the job runs on a current-thread runtime too.

mod coordinator;
mod exchange;
mod keyed;
mod source;
pub(crate) mod stash;
pub(crate) mod valve;

pub(crate) use coordinator::{Dataflow, run_dataflow};
pub(crate) use exchange::{Exchange, JoinSourceOut, Route, SourceSide};
pub(crate) use keyed::KeyedInstance;
pub(crate) use source::{SourceInsert, SourceInstance};
pub(crate) use stash::stored as stored_stash;

use crate::connector::KafkaSink;
use crate::pipeline::{Changes, Msg};
use crate::state::Overlay;
use anyhow::{Result, anyhow, bail};
use crossbeam_channel::{Receiver, Sender};
use datafusion::arrow::array::{BooleanArray, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};

/// What travels on a channel between two instances.
pub(crate) enum Item {
    /// The messages one upstream step made, in order.
    Msgs(Vec<Msg>),
    /// Messages for a join stage, each tagged with the side of the join it belongs to.
    /// All sides' messages of one upstream source batch arrive in one item.
    Sides(Vec<(usize, Msg)>),
    /// The barrier of a checkpoint (the epoch): everything before it on this channel is
    /// part of it, everything after belongs to the next.
    Barrier(u64),
    /// The upstream instance has no input and no watermark: it holds nobody back.
    Idle,
}

/// What the coordinator tells an instance.
pub(crate) enum Control {
    /// Start-up, phase 1: send the sink again the rows of these keys (the keys the
    /// crashed run logged, whose rows the checkpoint holds), flush, and report.
    Reemit(Vec<Vec<u8>>),
    /// Start-up, phase 2: finish the step the checkpoint left unfinished, up to this
    /// watermark, and report.
    Drain(Option<i64>),
    /// Start-up, phase 3: sources begin to read.
    Start,
    /// Sources: cut checkpoint `n` at the next batch boundary.
    Trigger(u64),
    /// Checkpoint `n` is committed: drop its frozen rows and remove its logs.
    Complete(u64),
    /// Sources: no instance holds input a checkpoint stored any more; read on.
    Resume,
    /// Sources: take no more input.
    Stop,
    /// The job is over: leave.
    Shutdown,
}

/// What an instance tells the coordinator.
pub(crate) enum Event {
    Reemitted,
    Drained,
    /// The instance cut checkpoint `n`.
    Ack(Box<Ack>),
    /// A source instance has read everything it will read.
    Ended,
    /// A source instance was told to stop: it takes no more input, and will send the
    /// stages after it nothing but barriers, which the job's closing checkpoint relies on.
    Stopped,
    /// An operator is over its cache share: checkpoint soon.
    Early,
    /// The last instance that held input a checkpoint stored has run it.
    CaughtUp,
    /// Work a checkpoint must record began after the last one was triggered.
    Dirty,
    /// The instance's thread is over.
    Exited(usize, Result<Report>),
}

/// An instance's part of a checkpoint.
pub(crate) struct Ack {
    pub epoch: u64,
    /// The rows it wrote since the last checkpoint, which it keeps reading until the epoch
    /// completes.
    pub frozen: Arc<Overlay>,
    /// Operator state and watermarks it stores.
    pub meta: Vec<(String, Vec<u8>)>,
    /// Meta keys it stored before and no longer needs.
    pub removed: Vec<String>,
    /// It cut the checkpoint inside a step, or with input it had read ahead still to run:
    /// work remains that this checkpoint does not include.
    pub unfinished: bool,
    /// The checkpoint holds input a parked step read ahead, stored beside the step.
    pub stashed: bool,
    /// The thread name of the instance, when it cut the checkpoint inside a parked step.
    pub parked: Option<String>,
    /// A source instance's next offsets and partition watermarks, by table.
    pub positions: Vec<Positions>,
}

pub(crate) struct Positions {
    pub table: String,
    pub offsets: BTreeMap<i32, i64>,
    pub watermarks: BTreeMap<i32, i64>,
}

/// What an instance counted, summed into the job's report.
#[derive(Debug, Default, Clone)]
pub(crate) struct Report {
    pub rows_read: u64,
    /// Rows a keyed instance took in from the stage before it.
    pub rows_in: u64,
    /// Logged keys a keyed instance re-emitted at start-up.
    pub rows_reemitted: u64,
    /// Time spent filling timer buffers at start-up, in nanoseconds.
    pub schedule_scan_nanos: u64,
    pub rows_written: u64,
    pub largest_step_batch: usize,
    pub most_groups_in_memory: usize,
    pub most_pending_writes: usize,
    pub half_changes: u64,
    pub largest_stash: usize,
    pub stashed_before_a_trigger: u64,
    pub largest_message: usize,
    pub most_carried_rows: usize,
    pub most_carried_rows_in_memory: usize,
    pub late_rows: u64,
    pub largest_window_checkpoint_bytes: u64,
    /// The most unpacked bytes any source partition's reader held at once.
    pub largest_read_held: usize,
}

/// Flags every instance may raise and the coordinator reads.
#[derive(Default)]
pub(crate) struct Flags {
    /// Input was taken, or rows were handed to a sink, since a checkpoint was triggered.
    pub dirty: AtomicBool,
    /// An instance asked for a checkpoint soon (see [`Event::Early`]).
    pub early: AtomicBool,
    /// The epoch of the last checkpoint triggered: an instance that has not cut it parks a
    /// step it is running, so the barriers can reach it.
    pub pending: AtomicU64,
    /// Every source has ended: the last checkpoint waits for the steps still running.
    pub ending: AtomicBool,
    /// How many keyed instances hold input that a checkpoint stored and have not run it.
    /// Sources take no input meanwhile, so it cannot pile up.
    pub backlog: AtomicUsize,
}

/// Dropping the switch tells every instance the job is stopping.
pub(crate) struct CancelSwitch {
    _channel: Sender<()>,
    _signal: tokio::sync::watch::Sender<()>,
}

/// The job is stopping when this is closed: threads select on [`Self::channel`], and
/// what they wait for from the writers (futures) on [`Self::signal`].
#[derive(Clone)]
pub(crate) struct Cancel {
    pub channel: Receiver<()>,
    signal: tokio::sync::watch::Receiver<()>,
}

pub(crate) fn cancellation() -> (CancelSwitch, Cancel) {
    let (channel_tx, channel) = crossbeam_channel::bounded(0);
    let (signal_tx, signal) = tokio::sync::watch::channel(());
    (
        CancelSwitch {
            _channel: channel_tx,
            _signal: signal_tx,
        },
        Cancel { channel, signal },
    )
}

/// What every instance thread holds.
#[derive(Clone)]
pub(crate) struct Wires {
    pub cancel: Cancel,
    pub events: tokio::sync::mpsc::UnboundedSender<Event>,
    pub flags: Arc<Flags>,
    /// The test hook (see [`crate::JobConfig::hook`]).
    pub hook: Option<fn(&str) -> Result<()>>,
}

impl Wires {
    /// Send on a bounded channel, giving up when the job is stopping.
    pub fn send(&self, to: &Sender<Item>, item: Item) -> Result<()> {
        crossbeam_channel::select! {
            send(to, item) -> sent => sent.map_err(|_| anyhow!("a downstream instance stopped")),
            recv(self.cancel.channel) -> _ => bail!("the job is stopping"),
        }
    }

    /// Wait, on this thread, for something a writer does: it ends when the job is stopping,
    /// whether or not the runtime is still running writers.
    pub fn wait<T>(&self, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        let mut signal = self.cancel.signal.clone();
        futures::executor::block_on(async {
            let stopping = async {
                // Ends when the switch is dropped (the sender is gone).
                let _ = signal.changed().await;
            };
            futures::pin_mut!(work, stopping);
            match futures::future::select(work, stopping).await {
                futures::future::Either::Left((result, _)) => result,
                futures::future::Either::Right(_) => bail!("the job is stopping"),
            }
        })
    }

    /// Tell the test hook a point has been reached.
    pub fn point(&self, name: &str) -> Result<()> {
        self.hook.map_or(Ok(()), |hook| hook(name))
    }

    /// Tell the test hook how many rows this source instance has read so far.
    pub fn point_rows_read(&self, rows: u64) -> Result<()> {
        match self.hook {
            Some(hook) => hook(&format!("rows-read:{rows}")),
            None => Ok(()),
        }
    }

    pub fn event(&self, event: Event) {
        // The coordinator ends after every instance has exited: a closed receiver only
        // means the job is already over.
        let _ = self.events.send(event);
    }

    /// Mark the job as having work a checkpoint must record.
    pub fn dirty(&self) {
        if !self.flags.dirty.swap(true, std::sync::atomic::Ordering::AcqRel) {
            // Wakes the coordinator to start the interval's wait.
            self.event(Event::Dirty);
        }
    }
}

/// Send what a stage sent on to the next stage's instances. A stage with none sends nothing.
pub(crate) fn send_on(wires: &Wires, out: &mut Option<Exchange>, messages: Vec<Msg>) -> Result<()> {
    if messages.is_empty() {
        return Ok(());
    }
    match out {
        Some(out) => out.send(wires, messages),
        None => bail!("the last stage of an INSERT sent messages on"),
    }
}

/// Hand a sink the rows of `changes`, and count them. Time spent hashing keys for
/// exchanges is reported separately (CPU line, KOR-86 point 5).
pub(crate) fn hand(sink: &KafkaSink, changes: &[Changes], report: &mut Report, wires: &Wires) -> Result<()> {
    let Some((batch, deleted)) = merged_batch(changes)? else {
        return Ok(());
    };
    wires.wait(sink.write(&batch, deleted.as_ref()))?;
    report.rows_written += batch.num_rows() as u64;
    // A checkpoint must record what these rows belong to, even when no new input was
    // taken (a restored window emitted at the end of a source).
    wires.dirty();
    Ok(())
}

/// The rows of `out` as one batch for a sink, with which of them are deletes.
pub(crate) fn merged_batch(out: &[Changes]) -> Result<Option<(RecordBatch, Option<BooleanArray>)>> {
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

/// Wait for the writers to acknowledge everything handed to them.
pub(crate) fn flush(wires: &Wires, sinks: &[Arc<KafkaSink>]) -> Result<()> {
    for sink in sinks {
        wires.wait(sink.flush())?;
    }
    Ok(())
}

/// Hand the sink the rows `pipeline` made from one message: the keys about to be sent are
/// logged first, durably, so that after a crash the sink's rows for them can be set to the
/// checkpoint's.
pub(crate) fn emit(
    pipeline: &mut crate::pipeline::Pipeline,
    sink: Option<&KafkaSink>,
    out: &[Changes],
    store: &mut crate::state::StateStore,
    report: &mut Report,
    wires: &Wires,
) -> Result<()> {
    // Taken every time, so keys of rows nothing was sent for are not kept.
    let written = pipeline.take_written();
    let Some(sink) = sink else {
        debug_assert!(out.is_empty(), "a stage with no sink sent rows to it");
        return Ok(());
    };
    if out.is_empty() {
        return Ok(());
    }
    pipeline.log_written(store, written)?;
    hand(sink, out, report, wires)
}
