//! A keyed stage instance: one thread that reads a channel from each upstream instance,
//! runs its stage's operators on what arrives, and sends what they make to the next
//! stage's channel or to a sink.
//!
//! What it reads goes through the watermark valve into a queue of *segment messages* (the
//! stash), which it runs in order. Normally the queue holds one channel item's messages
//! for a moment. A step can run for minutes, though, and while it runs the instance reads
//! no channel, so a checkpoint's barriers could not reach it: when one is pending, the
//! instance parks the step between chunks, reads every channel up to its barrier into the
//! same queue, and cuts the checkpoint with the queue stored. After the commit it resumes
//! the step and then runs the queue (see [`super::stash`]). What the step's last chunk left
//! of an `UNNEST` is stored too, and the resumed step runs it first.

use super::valve::Valve;
use super::{Ack, Control, Event, Exchange, Item, Report, Wires, emit, flush, hand, send_on, stash};
use crate::connector::KafkaSink;
use crate::pipeline::{Changes, Msg, Pipeline};
use crate::state::StateStore;
use anyhow::{Result, bail};
use crossbeam_channel::Receiver;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub(crate) struct KeyedInstance {
    pub id: usize,
    pub segment: Pipeline,
    pub store: StateStore,
    /// One channel from each upstream instance.
    pub inputs: Vec<Receiver<Item>>,
    /// The edge to the next stage's instances; none for the last stage of its INSERT.
    pub out: Option<Exchange>,
    /// The writer of the INSERT's sink this instance hands rows to: set for the last stage.
    pub sink: Option<Arc<KafkaSink>>,
    /// The instance watermark of the last checkpoint: its channels' watermarks start here.
    pub start: i64,
    /// Where a checkpoint stores the instance watermark.
    pub watermark_key: String,
    /// The sequence numbers of the input a parked step's instance read ahead, which the last
    /// checkpoint stored and which is still to run (read back from the store when it runs).
    pub stash: Vec<u64>,
    /// The meta key prefix of the stored stash: the sequence number follows.
    pub stash_prefix: String,
    pub control: Receiver<Control>,
    pub wires: Wires,
}

/// The number under which a checkpoint stores what a parked step had left of an UNNEST,
/// among the stored input but outside the queue's numbers: it runs within the step, before
/// anything queued.
const STEP_REST: u64 = u64::MAX;

/// A message waiting to run: in memory, or (once a checkpoint holds it) only in the store,
/// from which it is read when its turn comes.
enum Entry {
    Live(Box<Msg>),
    Stored { rows: usize },
}

impl Entry {
    fn rows(&self) -> usize {
        match self {
            Entry::Live(message) => rows_in(message),
            Entry::Stored { rows } => *rows,
        }
    }
}

/// The rows a message carries (for the stash's size report).
fn rows_in(message: &Msg) -> usize {
    match message {
        Msg::Rows(rows) => rows.batch.num_rows(),
        Msg::Resume(parts) => parts.iter().map(|part| part.rows.batch.num_rows()).sum(),
        Msg::Sides(entries) => entries.iter().map(|(_, message)| rows_in(message)).sum(),
        _ => 0,
    }
}

/// What the thread is doing with its inputs.
struct Run {
    valve: Valve,
    /// The highest instance watermark this instance has seen, which a checkpoint stores.
    seen: i64,
    /// Channels whose barrier of the checkpoint under way has arrived.
    blocked: Vec<bool>,
    /// Channels whose upstream instance has left. It leaves for the end of the job, or
    /// because it failed, which the coordinator learns from the instance itself.
    closed: Vec<bool>,
    /// The epoch of the barriers that have arrived.
    barrier: Option<u64>,
    /// What to run, in order: valve-judged messages for the segment, each with a sequence
    /// number that names it in a checkpoint.
    stash: VecDeque<(u64, Entry)>,
    /// The sequence numbers the last checkpoint stored.
    stored: BTreeSet<u64>,
    /// Those of them whose message has changed since: what is left of a batch that
    /// stopped part way.
    changed: BTreeSet<u64>,
    /// The entries the checkpoint last cut wrote: once it completes they are in the store
    /// and leave memory.
    written: Vec<u64>,
    next_seq: u64,
    /// The last epoch this instance cut.
    cut_epoch: u64,
    /// The highest watermark the stage has been run to: what a checkpoint that holds input
    /// still to run stores, as that input's watermarks are not reached yet.
    applied: i64,
    /// This instance is counted in [`super::Flags::backlog`].
    holding: bool,
    report: Report,
}

impl KeyedInstance {
    pub(crate) fn run(&mut self) -> Result<Report> {
        let stored: BTreeSet<u64> = std::mem::take(&mut self.stash).into_iter().collect();
        if stored.contains(&STEP_REST) {
            let Msg::Resume(parts) = self.load(STEP_REST)? else {
                bail!("a checkpoint's rest of a step is not rows to resume");
            };
            self.segment.restore_step_rest(parts);
            self.wires.point("restored-step-rest")?;
        }
        let stash: VecDeque<(u64, Entry)> = stored
            .iter()
            .copied()
            .filter(|seq| *seq != STEP_REST)
            .map(|seq| (seq, Entry::Stored { rows: 0 }))
            .collect();
        let mut run = Run {
            valve: Valve::new(self.inputs.len(), self.start),
            seen: self.start,
            blocked: vec![false; self.inputs.len()],
            closed: vec![false; self.inputs.len()],
            barrier: None,
            stored,
            written: Vec::new(),
            changed: BTreeSet::new(),
            next_seq: stash.back().map_or(0, |(seq, _)| seq + 1),
            stash,
            cut_epoch: 0,
            applied: self.start,
            holding: false,
            report: Report::default(),
        };
        self.hold(&mut run);
        // No input is read before this instance's Control::Drain: a parked step finishes
        // and its stash runs first, and an upstream instance's drain rows wait in the
        // channels until then.
        let mut accepting_input = false;
        loop {
            // Channels with a barrier in are not read until the checkpoint is cut.
            let mut select = crossbeam_channel::Select::new();
            let mut open = Vec::new();
            if accepting_input {
                for (c, input) in self.inputs.iter().enumerate() {
                    if !run.blocked[c] && !run.closed[c] {
                        select.recv(input);
                        open.push(c);
                    }
                }
            }
            let control_at = select.recv(&self.control);
            let cancel_at = select.recv(&self.wires.cancel.channel);
            let operation = select.select();
            let index = operation.index();
            if index == cancel_at {
                let _ = operation.recv(&self.wires.cancel.channel);
                bail!("the job is stopping");
            }
            if index == control_at {
                let Ok(control) = operation.recv(&self.control) else {
                    bail!("the coordinator is gone");
                };
                let drain = matches!(control, Control::Drain(_));
                if self.on_control(control, &mut run)? {
                    return Ok(run.report);
                }
                if drain {
                    accepting_input = true;
                }
                continue;
            }
            let c = open[index];
            let Ok(item) = operation.recv(&self.inputs[c]) else {
                run.closed[c] = true;
                continue;
            };
            self.on_item(c, item, &mut run)?;
        }
    }

    /// Returns true when the job is over.
    fn on_control(&mut self, control: Control, run: &mut Run) -> Result<bool> {
        match control {
            Control::Reemit(keys) => {
                if !keys.is_empty() {
                    self.wires.point("reemit")?;
                    let Some(sink) = self.sink.clone() else {
                        bail!("keys were logged for a stage that has no sink");
                    };
                    run.report.rows_reemitted += keys.len() as u64;
                    let mut step = self.segment.reemit(keys, &mut self.store)?;
                    while let Some(chunk) = step.chunk()? {
                        hand(&sink, &chunk, &mut run.report, &self.wires)?;
                    }
                    flush(&self.wires, &[sink])?;
                }
                self.wires.event(Event::Reemitted);
            }
            Control::Drain(target) => {
                // Finish the step the checkpoint left unfinished, then run the input it
                // stored.
                if let Some(watermark) = target {
                    run.seen = run.seen.max(watermark);
                    self.run_step(watermark, run)?;
                }
                self.run_stash(run)?;
                // The stage now stands where the input it stored took it: its channels do too,
                // or the next watermark message would set the stage back.
                run.valve.lift(run.seen);
                // Tell the stage after it the watermark it resumes at, even when it had no
                // step work to send: a restart can leave that stage at a lower stored
                // watermark while this one was ahead, and a multi-channel valve needs every
                // channel to reach the new watermark before it can advance.
                if self.out.is_some() && run.seen > i64::MIN {
                    send_on(
                        &self.wires,
                        &mut self.out,
                        vec![Msg::Step {
                            watermark: run.seen,
                            before: None,
                        }],
                    )?;
                }
                self.wires.event(Event::Drained);
            }
            Control::Complete(epoch) => self.completed(epoch, run)?,
            // A checkpoint was triggered: what an instance waiting for one needs to wake.
            Control::Trigger(_) => {}
            Control::Shutdown => {
                run.report.largest_step_batch = self.segment.largest_step_batch();
                run.report.half_changes = self.out.as_ref().map_or(0, Exchange::halves);
                run.report.schedule_scan_nanos = self.segment.restore_scan_nanos();
                run.report.late_rows = self.segment.late_rows();
                return Ok(true);
            }
            Control::Start | Control::Stop | Control::Resume => {
                bail!("a keyed instance was sent a control for sources")
            }
        }
        Ok(false)
    }

    fn on_item(&mut self, c: usize, item: Item, run: &mut Run) -> Result<()> {
        match item {
            Item::Msgs(messages) => {
                for message in messages {
                    self.read(c, message, run);
                }
                self.run_stash(run)?;
                self.export_and_check()?;
            }
            Item::Sides(entries) => {
                let mut transformed = Vec::with_capacity(entries.len());
                for (side, message) in entries {
                    for judged in self.judge(c, message, run) {
                        transformed.push((side, judged));
                    }
                }
                if !transformed.is_empty() {
                    self.push_stash(Msg::Sides(transformed), run);
                }
                self.run_stash(run)?;
                self.export_and_check()?;
            }
            Item::Barrier(epoch) => {
                run.blocked[c] = true;
                run.barrier = Some(epoch);
                if self.aligned(run) {
                    self.cut(epoch, None, run)?;
                }
            }
            Item::Idle => {
                let messages = self.idle(c, run);
                if !messages.is_empty() {
                    for message in messages {
                        self.push_stash(message, run);
                    }
                    self.run_stash(run)?;
                    self.export_and_check()?;
                }
            }
        }
        Ok(())
    }

    fn aligned(&self, run: &Run) -> bool {
        run.blocked.iter().zip(&run.closed).all(|(b, closed)| *b || *closed)
    }

    /// Take in a message of channel `c`: the valve updates, and the messages the segment
    /// will run are queued, judged as they stand now.
    fn read(&mut self, c: usize, message: Msg, run: &mut Run) {
        for message in self.judge(c, message, run) {
            self.push_stash(message, run);
        }
    }

    /// The message that raises the stage's watermark gate to `watermark` from `before`.
    fn gate(watermark: i64, before: i64) -> Msg {
        Msg::Step {
            watermark,
            before: Some(before),
        }
    }

    /// The gate and step trigger when the channel valve's watermark rose to `gate` from
    /// `old_gate`.
    fn rise(gate: i64, old_gate: i64, run: &mut Run) -> Vec<Msg> {
        run.seen = run.seen.max(gate);
        vec![
            Self::gate(gate, old_gate),
            Msg::Advance {
                watermark: gate,
                before: old_gate,
            },
        ]
    }

    /// Channel `c` is idle: its upstream holds nobody back, so the instance watermark can
    /// rise; settle it as a watermark rise.
    fn idle(&mut self, c: usize, run: &mut Run) -> Vec<Msg> {
        if run.valve.single() {
            run.valve.set_idle(c);
            return Vec::new();
        }
        let old_gate = run.valve.instance();
        run.valve.set_idle(c);
        let gate = run.valve.instance();
        if gate > old_gate {
            Self::rise(gate, old_gate, run)
        } else {
            Vec::new()
        }
    }

    /// Judge `message` as it enters channel `c` at the valve's standing. On a stage with
    /// several input channels a channel's watermark rises when its upstream has finished
    /// with it: a source's Step, or a keyed stage's Advance (after its step's rows).
    /// A Step with `before: Some` or a Mark only announces an upstream field before that
    /// stage's step rows, so it is not a channel watermark yet; a step of this instance
    /// starts when the lowest active channel's watermark rises.
    fn judge(&mut self, c: usize, message: Msg, run: &mut Run) -> Vec<Msg> {
        if run.valve.single() {
            return vec![self.judge_single(c, message, run)];
        }
        match message {
            Msg::Rows(mut rows) => {
                run.valve.judge(c, &mut rows);
                vec![Msg::Rows(rows)]
            }
            Msg::Mark(_) | Msg::Rewind(_) => Vec::new(),
            Msg::Step {
                watermark,
                before: None,
            } => {
                let old_gate = run.valve.instance();
                run.valve.reach(c, watermark);
                let gate = run.valve.instance();
                run.seen = run.seen.max(gate);
                if gate > old_gate {
                    vec![
                        Self::gate(gate, old_gate),
                        Msg::Advance {
                            watermark: gate,
                            before: old_gate,
                        },
                    ]
                } else {
                    Vec::new()
                }
            }
            Msg::Step {
                watermark: _,
                before: Some(_),
            } => Vec::new(),
            Msg::Advance { watermark, before: _ } => {
                let old_gate = run.valve.instance();
                run.valve.reach(c, watermark);
                let gate = run.valve.instance();
                run.seen = run.seen.max(gate);
                if gate > old_gate {
                    vec![
                        Self::gate(gate, old_gate),
                        Msg::Advance {
                            watermark: gate,
                            before: old_gate,
                        },
                    ]
                } else {
                    Vec::new()
                }
            }
            other => vec![other],
        }
    }

    /// The single-channel valve is the identity: watermarks pass through untouched.
    fn judge_single(&mut self, c: usize, message: Msg, run: &mut Run) -> Msg {
        match message {
            Msg::Rows(mut rows) => {
                run.valve.judge(c, &mut rows);
                Msg::Rows(rows)
            }
            Msg::Mark(w) | Msg::Rewind(w) if run.valve.single() => {
                // One channel: what the stage before sent, untouched.
                if matches!(message, Msg::Mark(_)) {
                    Msg::Mark(w)
                } else {
                    Msg::Rewind(w)
                }
            }
            Msg::Mark(w) | Msg::Rewind(w) => {
                let held = run.valve.instance();
                run.valve.set(c, w);
                let target = run.valve.instance();
                if target >= held {
                    Msg::Mark(target)
                } else {
                    Msg::Rewind(target)
                }
            }
            Msg::Step {
                watermark,
                before: None,
            } => {
                run.valve.reach(c, watermark);
                let target = run.valve.instance();
                run.seen = run.seen.max(target);
                Msg::Step {
                    watermark: target,
                    before: None,
                }
            }
            other => other,
        }
    }

    fn push_stash(&mut self, message: Msg, run: &mut Run) {
        let seq = run.next_seq;
        run.next_seq += 1;
        run.stash.push_back((seq, Entry::Live(Box::new(message))));
    }

    /// Run the queued messages in order. Between them, an instance whose changes fill its
    /// caches takes no more until a checkpoint has written them.
    fn run_stash(&mut self, run: &mut Run) -> Result<()> {
        while let Some((seq, entry)) = run.stash.pop_front() {
            let message = match entry {
                Entry::Live(message) => *message,
                Entry::Stored { .. } => self.load(seq)?,
            };
            run.report.largest_message = run.report.largest_message.max(rows_in(&message));
            self.apply(message, run)?;
            self.finish_stopped(seq, run)?;
            run.report.most_groups_in_memory = run.report.most_groups_in_memory.max(self.segment.groups_in_memory());
            run.report.most_pending_writes = run.report.most_pending_writes.max(self.store.pending_writes());
            if self.segment.input_full(self.store.pending_writes()) {
                self.stop_for_checkpoint(run)?;
            }
        }
        self.release(run);
        Ok(())
    }

    /// A batch that stopped part way (message `seq`): what is left of it goes back to the
    /// front of the queue, so a checkpoint taken now stores it ahead of everything read
    /// since. A stop at a close (one that takes the batch's closed windows past a chunk's
    /// worth, or one before an UNNEST's window once the batch's UNNESTs have made a piece's
    /// worth of rows) runs the close first as a step,
    /// in chunks. Where an UNNEST stopped within a close, what it had left
    /// ([`Stopped::first`](crate::pipeline::Stopped)) runs before the step that finishes it.
    fn finish_stopped(&mut self, seq: u64, run: &mut Run) -> Result<()> {
        let Some(stopped) = self.segment.take_stopped() else {
            return Ok(());
        };
        if !stopped.parts.is_empty() {
            // The store may hold the whole message under this number: it is written again.
            run.changed.insert(seq);
            run.written.retain(|written| *written != seq);
            let rest = Msg::Resume(stopped.parts);
            run.stash.push_front((seq, Entry::Live(Box::new(rest))));
        }
        // What runs before the step is the step's to run, as what one of its chunks leaves.
        let first = !stopped.first.is_empty();
        if first {
            self.segment.restore_step_rest(stopped.first);
        }
        if let Some(watermark) = stopped.watermark
            && (self.segment.begin_step(watermark, None, &mut self.store)?.is_some() || first)
        {
            self.run_step(watermark, run)?;
        }
        Ok(())
    }

    /// Ask for a checkpoint and take it before running anything more: what arrives before
    /// its barriers is queued, and stored with it.
    fn stop_for_checkpoint(&mut self, run: &mut Run) -> Result<()> {
        self.export()?;
        self.wires.point("stopped")?;
        // The checkpoint asked for early is triggered only when work is marked.
        self.wires.dirty();
        if !self.wires.flags.early.swap(true, Ordering::AcqRel) {
            self.wires.event(Event::Early);
        }
        self.wait_for_a_trigger(run)?;
        let epoch = self.read_ahead(run)?;
        self.cut(epoch, None, run)
    }

    /// Count this instance as holding input to run, so the sources take none meanwhile.
    fn hold(&self, run: &mut Run) {
        if !run.holding && !run.stash.is_empty() {
            run.holding = true;
            self.wires.flags.backlog.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// The queued input has run: once no instance holds any, the sources read on.
    fn release(&self, run: &mut Run) {
        if run.holding {
            run.holding = false;
            // What ran since the checkpoint that stored it is in no checkpoint yet, though
            // it may have written no row: one is due, or the job stays marked unfinished.
            self.wires.dirty();
            if self.wires.flags.backlog.fetch_sub(1, Ordering::AcqRel) == 1 {
                self.wires.event(Event::CaughtUp);
            }
        }
    }

    /// Read a stored message back from the checkpoint that holds it.
    fn load(&self, seq: u64) -> Result<Msg> {
        let key = format!("{}{seq:020}", self.stash_prefix);
        let bytes = self
            .store
            .meta(&key)?
            .ok_or_else(|| anyhow::anyhow!("stored input {key} is gone"))?;
        stash::decode(&bytes)
    }

    /// Checkpoint `epoch` is committed: its frozen rows are in the store, and so are the
    /// messages it wrote, which now leave memory.
    fn completed(&mut self, epoch: u64, run: &mut Run) -> Result<()> {
        self.store.complete(epoch)?;
        if epoch == run.cut_epoch && !run.written.is_empty() {
            let written: BTreeSet<u64> = std::mem::take(&mut run.written).into_iter().collect();
            for (seq, entry) in run.stash.iter_mut() {
                if written.contains(seq) {
                    *entry = Entry::Stored { rows: entry.rows() };
                }
            }
        }
        Ok(())
    }

    fn apply(&mut self, message: Msg, run: &mut Run) -> Result<()> {
        if let Msg::Sides(entries) = message {
            let mut joined = false;
            for (side, message) in entries {
                match message {
                    Msg::Rows(rows) => {
                        run.report.rows_in += rows.batch.num_rows() as u64;
                        self.segment.receive_side(side, Msg::Rows(rows), &mut self.store)?;
                        joined = true;
                    }
                    Msg::Updates(updates) => {
                        run.report.rows_in += updates.len() as u64;
                        self.segment
                            .receive_side(side, Msg::Updates(updates), &mut self.store)?;
                        joined = true;
                    }
                    other => {
                        if joined {
                            self.finish_join(run)?;
                            joined = false;
                        }
                        self.apply_plain(other, run)?;
                    }
                }
            }
            if joined {
                self.finish_join(run)?;
            }
            return self.export();
        }
        self.apply_plain(message, run)?;
        self.export()
    }

    /// Run what follows a join's sides after their messages for one upstream item.
    fn finish_join(&mut self, run: &mut Run) -> Result<()> {
        let out = self.segment.join_after_sides(&mut self.store)?;
        self.emit(&out, run)
    }

    fn apply_plain(&mut self, message: Msg, run: &mut Run) -> Result<()> {
        if let Msg::Step { watermark, .. } | Msg::Advance { watermark, .. } = &message {
            run.seen = run.seen.max(*watermark);
        }
        // A step announced ahead of its rows has not been run yet.
        let reaches = match &message {
            Msg::Step {
                watermark,
                before: None,
            }
            | Msg::Advance { watermark, .. } => Some(*watermark),
            _ => None,
        };
        match message {
            Msg::Rows(rows) => {
                // A join of results runs its sides' stages itself, from the source's rows.
                run.report.rows_in += rows.batch.num_rows() as u64;
                let out = if self.segment.is_join() {
                    self.segment.process(rows, &mut self.store)?
                } else {
                    self.segment.receive(Msg::Rows(rows), &mut self.store)?
                };
                self.emit(&out, run)?;
            }
            Msg::Step {
                watermark,
                before: None,
            } => {
                if self.segment.is_join() || self.segment.begin_step(watermark, None, &mut self.store)?.is_some() {
                    self.run_step(watermark, run)?;
                }
            }
            Msg::Step {
                watermark,
                before: Some(before),
            } => {
                self.segment.begin_step(watermark, Some(before), &mut self.store)?;
            }
            Msg::Advance { watermark, before } => {
                // The advance is run whether or not a mark ahead of its rows has already
                // set the stage's watermark there: a step begun from the stage's own
                // watermark would find nothing to do, and what `watermark` closes would
                // wait for a later one.
                if !self.segment.is_join() && !self.segment.step_begun() {
                    self.segment.begin_step(watermark, Some(before), &mut self.store)?;
                }
                self.run_step(watermark, run)?;
            }
            Msg::Sides(_) => unreachable!("nested side messages"),
            Msg::Updates(updates) => {
                run.report.rows_in += updates.len() as u64;
                let out = self.segment.receive(Msg::Updates(updates), &mut self.store)?;
                self.emit(&out, run)?;
            }
            // Its rows were counted when the batch was first taken.
            other => {
                let out = self.segment.receive(other, &mut self.store)?;
                self.emit(&out, run)?;
            }
        }
        if let Some(watermark) = reaches {
            run.applied = run.applied.max(watermark);
        }
        Ok(())
    }

    /// Hand a message's rows to the sink.
    fn emit(&mut self, out: &[Changes], run: &mut Run) -> Result<()> {
        emit(
            &mut self.segment,
            self.sink.as_deref(),
            out,
            &mut self.store,
            &mut run.report,
            &self.wires,
        )
    }

    /// Send what the segment sent on, and ask for a checkpoint if one is due.
    fn export_and_check(&mut self) -> Result<()> {
        self.export()?;
        if self.segment.checkpoint_due(self.store.pending_writes())
            && !self.wires.flags.early.swap(true, Ordering::AcqRel)
        {
            self.wires.event(Event::Early);
        }
        Ok(())
    }

    fn export(&mut self) -> Result<()> {
        let messages = self.segment.take_exported();
        send_on(&self.wires, &mut self.out, messages)
    }

    /// Run the step to `watermark` that has begun (or begin it), in chunks, each handed on
    /// before the next is computed. A pending checkpoint parks the step between chunks.
    fn run_step(&mut self, watermark: i64, run: &mut Run) -> Result<()> {
        let flags = self.wires.flags.clone();
        loop {
            let mut step = self.segment.advance(watermark, &mut self.store)?;
            let mut parked = false;
            while let Some(chunk) = step.chunk()? {
                run.report.most_groups_in_memory = run.report.most_groups_in_memory.max(step.groups_in_memory());
                run.report.most_pending_writes = run.report.most_pending_writes.max(step.pending_writes());
                self.wires.dirty();
                if let Some(sink) = &self.sink {
                    hand(sink, &chunk, &mut run.report, &self.wires)?;
                }
                let messages = step.take_exported();
                send_on(&self.wires, &mut self.out, messages)?;
                if step.can_park() {
                    // A checkpoint is asked for at half the cache's changes; a step that
                    // fills the cache before it is triggered parks at once. A checkpoint
                    // pending parks it too, except when the job is ending: its last
                    // checkpoint waits for the end of the step, as a stopped job's does not.
                    if step.checkpoint_due() && !flags.early.swap(true, Ordering::AcqRel) {
                        self.wires.event(Event::Early);
                    }
                    let over = step.full();
                    let pending = flags.pending.load(Ordering::Acquire) > run.cut_epoch;
                    // (Only the last stage skips it: an earlier one would send its whole step to a
                    // stage that can only queue it.)
                    let ending = flags.ending.load(Ordering::Acquire) && self.out.is_none();
                    if over || (pending && !ending) {
                        step.park()?;
                        parked = true;
                        break;
                    }
                }
            }
            if !parked {
                run.applied = run.applied.max(watermark);
                // The step's end is sent on as an advance.
                return self.export();
            }
            tracing::info!(watermark, "a step is parked for a checkpoint");
            self.wires.point("parked")?;
            self.wait_for_a_trigger(run)?;
            let epoch = self.read_ahead(run)?;
            self.cut(epoch, Some(watermark), run)?;
        }
    }

    /// A step or input stopped at its cache share reads nothing until a checkpoint is triggered: its
    /// barriers come only then, and what arrives before them is what the checkpoint holds.
    /// Input that waits meanwhile stays in the channels, which hold the instances before it.
    fn wait_for_a_trigger(&mut self, run: &mut Run) -> Result<()> {
        while self.wires.flags.pending.load(Ordering::Acquire) <= run.cut_epoch {
            let mut select = crossbeam_channel::Select::new();
            let control_at = select.recv(&self.control);
            let cancel_at = select.recv(&self.wires.cancel.channel);
            let operation = select.select();
            if operation.index() == cancel_at {
                let _ = operation.recv(&self.wires.cancel.channel);
                bail!("the job is stopping");
            }
            debug_assert_eq!(operation.index(), control_at);
            let Ok(control) = operation.recv(&self.control) else {
                bail!("the coordinator is gone");
            };
            match control {
                Control::Complete(epoch) => self.completed(epoch, run)?,
                Control::Trigger(_) => {}
                _ => bail!("an instance was sent a control that waits for the end of a checkpoint"),
            }
        }
        Ok(())
    }

    /// Read every channel up to its barrier, without running anything: what comes before
    /// the barriers is queued behind what is already waiting. Returns the checkpoint's epoch.
    fn read_ahead(&mut self, run: &mut Run) -> Result<u64> {
        while !self.aligned(run) {
            let mut select = crossbeam_channel::Select::new();
            let mut open = Vec::new();
            for (c, input) in self.inputs.iter().enumerate() {
                if !run.blocked[c] && !run.closed[c] {
                    select.recv(input);
                    open.push(c);
                }
            }
            let control_at = select.recv(&self.control);
            let cancel_at = select.recv(&self.wires.cancel.channel);
            let operation = select.select();
            let index = operation.index();
            if index == cancel_at {
                let _ = operation.recv(&self.wires.cancel.channel);
                bail!("the job is stopping");
            }
            if index == control_at {
                let Ok(control) = operation.recv(&self.control) else {
                    bail!("the coordinator is gone");
                };
                match control {
                    Control::Complete(epoch) => self.completed(epoch, run)?,
                    Control::Trigger(_) => {}
                    _ => bail!("an instance was sent a control that waits for the end of a checkpoint"),
                }
                continue;
            }
            let c = open[index];
            match operation.recv(&self.inputs[c]) {
                Err(_) => run.closed[c] = true,
                Ok(Item::Msgs(messages)) => {
                    // (Never true: the instance waits for a trigger first. It guards that.)
                    if self.wires.flags.pending.load(Ordering::Acquire) <= run.cut_epoch {
                        run.report.stashed_before_a_trigger += messages.iter().map(|m| rows_in(m) as u64).sum::<u64>();
                    }
                    for message in messages {
                        self.read(c, message, run);
                    }
                }
                Ok(Item::Sides(entries)) => {
                    if self.wires.flags.pending.load(Ordering::Acquire) <= run.cut_epoch {
                        run.report.stashed_before_a_trigger +=
                            entries.iter().map(|(_, m)| rows_in(m) as u64).sum::<u64>();
                    }
                    let mut transformed = Vec::with_capacity(entries.len());
                    for (side, message) in entries {
                        for judged in self.judge(c, message, run) {
                            transformed.push((side, judged));
                        }
                    }
                    if !transformed.is_empty() {
                        self.push_stash(Msg::Sides(transformed), run);
                    }
                }
                Ok(Item::Barrier(epoch)) => {
                    run.blocked[c] = true;
                    run.barrier = Some(epoch);
                }
                Ok(Item::Idle) => {
                    for message in self.idle(c, run) {
                        self.push_stash(message, run);
                    }
                }
            }
        }
        run.barrier
            .ok_or_else(|| anyhow::anyhow!("a checkpoint was pending, but no barrier came"))
    }

    /// Every barrier of checkpoint `epoch` is in: flush, snapshot, freeze, pass the barrier
    /// on and ack. `parked` is the watermark of the step it cut in the middle of, which the
    /// instance's stored watermark then is (what it read ahead is stored with it).
    fn cut(&mut self, epoch: u64, parked: Option<i64>, run: &mut Run) -> Result<()> {
        // The coordinator completes an epoch before it triggers the next, so its message
        // is already here when the next barrier is.
        while let Ok(control) = self.control.try_recv() {
            match control {
                Control::Complete(done) => self.completed(done, run)?,
                Control::Trigger(_) => {}
                _ => bail!("an instance was sent a control that waits for the end of a checkpoint"),
            }
        }
        if let Some(sink) = &self.sink {
            flush(&self.wires, std::slice::from_ref(sink))?;
        }
        let mut meta = self.segment.snapshot(&mut self.store)?;
        run.report.largest_window_checkpoint_bytes = run
            .report
            .largest_window_checkpoint_bytes
            .max(self.segment.take_window_bytes());
        // With input still to run, the stage stands where what it has run took it.
        let stored_watermark = parked.unwrap_or(if run.stash.is_empty() { run.seen } else { run.applied });
        meta.push((
            self.watermark_key.clone(),
            serde_json::to_vec(&Some(stored_watermark).filter(|w| *w > i64::MIN))?,
        ));
        // Whether this instance held a parked step at this checkpoint: on restart only
        // such an instance must finish a step before upstream stages send the rest of it.
        let parked_key = self
            .watermark_key
            .strip_prefix("watermarks/")
            .map(|rest| format!("parked/{rest}"))
            .expect("a keyed instance's watermark key");
        meta.push((parked_key, vec![u8::from(parked.is_some())]));
        // What is queued is stored: new entries are written, and those that were run since
        // the last checkpoint are removed.
        let mut queued: BTreeSet<u64> = run.stash.iter().map(|(seq, _)| *seq).collect();
        // So is what a parked step had left of an UNNEST, under its own number.
        if let Some(stopped) = self.segment.take_stopped() {
            let message = Msg::Resume(stopped.parts);
            meta.push((
                format!("{}{STEP_REST:020}", self.stash_prefix),
                stash::encode(&message)?,
            ));
            let Msg::Resume(parts) = message else { unreachable!() };
            self.segment.restore_step_rest(parts);
            queued.insert(STEP_REST);
        }
        run.report.largest_stash = run
            .report
            .largest_stash
            .max(run.stash.iter().map(|(_, entry)| entry.rows()).sum());
        let carried: Vec<&Entry> = run
            .stash
            .iter()
            .filter(|(seq, _)| run.stored.contains(seq) && !run.changed.contains(seq))
            .map(|(_, entry)| entry)
            .collect();
        run.report.most_carried_rows = run
            .report
            .most_carried_rows
            .max(carried.iter().map(|entry| entry.rows()).sum());
        run.report.most_carried_rows_in_memory = run.report.most_carried_rows_in_memory.max(
            carried
                .iter()
                .filter(|entry| matches!(entry, Entry::Live(_)))
                .map(|entry| entry.rows())
                .sum(),
        );
        run.written.clear();
        for (seq, entry) in &run.stash {
            if let (false, Entry::Live(message)) = (run.stored.contains(seq) && !run.changed.contains(seq), entry) {
                meta.push((format!("{}{seq:020}", self.stash_prefix), stash::encode(message)?));
                run.written.push(*seq);
            }
        }
        let removed: Vec<String> = run
            .stored
            .difference(&queued)
            .map(|seq| format!("{}{seq:020}", self.stash_prefix))
            .collect();
        run.stored = queued;
        run.changed.clear();
        self.segment.forget_logged();
        self.hold(run);
        let frozen = self.store.freeze(epoch);
        if let Some(out) = &self.out {
            out.barrier(&self.wires, epoch)?;
        }
        run.blocked.iter_mut().for_each(|b| *b = false);
        run.barrier = None;
        run.cut_epoch = epoch;
        self.wires.event(Event::Ack(Box::new(Ack {
            epoch,
            frozen,
            meta,
            removed,
            unfinished: parked.is_some() || !run.stash.is_empty(),
            stashed: !run.stash.is_empty(),
            parked: parked.map(|_| std::thread::current().name().unwrap_or_default().to_string()),
            positions: Vec::new(),
        })));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::Rows;
    use crate::runtime::{Cancel, CancelSwitch, Flags, Route, cancellation};
    use crossbeam_channel::{Sender, unbounded};
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringViewArray, TimestampMillisecondArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};

    /// A window stage as a keyed instance with two input channels, driven by hand: what a
    /// test sends on a channel is read in the order the test reads it.
    struct Harness {
        instance: KeyedInstance,
        run: Run,
        channels: Vec<Sender<Item>>,
        out: crossbeam_channel::Receiver<Item>,
        _control: Sender<Control>,
        _events: tokio::sync::mpsc::UnboundedReceiver<Event>,
        _cancel: CancelSwitch,
        _dir: tempfile::TempDir,
    }

    async fn window_stage() -> Harness {
        let job = crate::plan(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE TABLE out (s TIMESTAMP(3), n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
               FROM events GROUP BY k, w;
             INSERT INTO out SELECT w.start, SUM(n) FROM sessions GROUP BY w;",
        )
        .await
        .unwrap();
        let insert = &job.inserts[0];
        let (pipeline, _) =
            Pipeline::build(&job.context.state(), &job, &insert.plan, &job.tables[&insert.sink]).unwrap();
        let mut segments = pipeline.into_segments().into_iter();
        let mut source = segments.next().expect("a source stage");
        let segment = segments.next().expect("the window stage");

        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        // One row of the source, through its stage, is what the window stage is sent.
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            Field::new("v", DataType::Int64, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(vec!["a"])),
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(TimestampMillisecondArray::from(vec![0])),
            ],
        )
        .unwrap();
        let rows = Rows {
            batch,
            times: Some(Int64Array::from(vec![0])),
            watermarks: None,
            judged: None,
            keys: None,
        };
        source.receive(Msg::Rows(rows), &mut store).unwrap();
        let sent = source.take_exported();

        let (out, received) = unbounded();
        let (control, controls) = unbounded();
        let (events, event_receiver) = tokio::sync::mpsc::unbounded_channel();
        let (cancel_switch, cancel): (CancelSwitch, Cancel) = cancellation();
        let (channels, inputs): (Vec<_>, Vec<_>) = (0..2).map(|_| unbounded()).unzip();
        let instance = KeyedInstance {
            id: 0,
            segment,
            store,
            inputs,
            out: Some(Exchange::new(vec![out], Route::Single)),
            sink: None,
            start: i64::MIN,
            watermark_key: "watermarks/0.0/1/0".to_string(),
            stash: Vec::new(),
            stash_prefix: "channel/0.0/1/0/".to_string(),
            control: controls,
            wires: Wires {
                cancel,
                events,
                flags: Arc::new(Flags::default()),
                hook: None,
            },
        };
        let run = Run {
            valve: Valve::new(2, i64::MIN),
            seen: i64::MIN,
            blocked: vec![false; 2],
            closed: vec![false; 2],
            barrier: None,
            stored: BTreeSet::new(),
            written: Vec::new(),
            changed: BTreeSet::new(),
            next_seq: 0,
            stash: VecDeque::new(),
            cut_epoch: 0,
            applied: i64::MIN,
            holding: false,
            report: Report::default(),
        };
        let mut harness = Harness {
            instance,
            run,
            channels,
            out: received,
            _control: control,
            _events: event_receiver,
            _cancel: cancel_switch,
            _dir: dir,
        };
        // The window is open, and the end of time has come on one channel: the other still
        // holds the watermark back, so nothing is emitted.
        harness.read(0, Item::Msgs(sent));
        harness.read(
            0,
            Item::Msgs(vec![Msg::Step {
                watermark: i64::MAX,
                before: None,
            }]),
        );
        assert_eq!(harness.rows_sent(), 0, "the other channel holds the window open");
        harness
    }

    impl Harness {
        fn read(&mut self, channel: usize, item: Item) {
            self.instance.on_item(channel, item, &mut self.run).unwrap();
        }

        /// The rows the stage has sent on since the last call.
        fn rows_sent(&self) -> usize {
            self.out
                .try_iter()
                .map(|item| match item {
                    Item::Msgs(messages) => messages.iter().map(rows_in).sum(),
                    _ => 0,
                })
                .sum()
        }
    }

    /// The last channel going idle after the end of time was read on the other raises the
    /// watermark, and the step that closes the window runs.
    #[tokio::test]
    async fn a_channel_going_idle_after_the_final_step_emits_the_open_window() {
        let mut stage = window_stage().await;
        stage.read(1, Item::Idle);
        assert_eq!(stage.rows_sent(), 1, "the open window's row");
    }

    /// The same, where the idleness is read while reading ahead to a checkpoint's
    /// barriers: the step it starts is queued, and runs.
    #[tokio::test]
    async fn a_channel_going_idle_read_ahead_of_a_barrier_emits_the_open_window() {
        let mut stage = window_stage().await;
        stage.channels[0].send(Item::Barrier(1)).unwrap();
        stage.channels[1].send(Item::Idle).unwrap();
        stage.channels[1].send(Item::Barrier(1)).unwrap();
        assert_eq!(stage.instance.read_ahead(&mut stage.run).unwrap(), 1);
        stage.instance.run_stash(&mut stage.run).unwrap();
        stage.instance.export().unwrap();
        assert_eq!(stage.rows_sent(), 1, "the open window's row");
    }
}
