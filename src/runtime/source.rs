//! A source instance: one thread that reads the partitions it owns, stamps their rows with
//! its watermark, and runs the first stage of every `INSERT` on its table.

use super::{Ack, Control, Event, Item, Positions, Report, Wires, emit, flush, send_on};
use crate::connector::{Incoming, KafkaSink, KafkaSource};
use crate::pipeline::{Msg, Pipeline, Rows};
use crate::state::StateStore;
use anyhow::{Result, bail};
use crossbeam_channel::{Receiver, Sender};
use std::sync::Arc;

/// One `INSERT`'s part in a source instance.
pub(crate) struct SourceInsert {
    /// The INSERT's first stage, when it runs here at every instance; `None` when the
    /// instance only hands its rows on (the first stage is one instance of its own, or the
    /// INSERT is a join).
    pub local: Option<Pipeline>,
    /// The channel to the next stage's instance; `None` when the first stage here is the last.
    pub out: Option<Sender<Item>>,
    /// The writer this instance hands the INSERT's rows to, when the first stage is the last.
    pub sink: Option<Arc<KafkaSink>>,
    /// Its steps run as one batch each: `Reach` is sent, not `Step`.
    pub unchunked: bool,
}

pub(crate) struct SourceInstance {
    pub id: usize,
    pub source: KafkaSource,
    pub store: StateStore,
    pub inserts: Vec<SourceInsert>,
    pub control: Receiver<Control>,
    pub wires: Wires,
}

struct Run {
    report: Report,
    /// Stop reading: the job is stopping.
    stopped: bool,
    /// The end-of-time advance has run (a bounded source that is finished).
    ended: bool,
    /// The coordinator said start: the instance reads its partitions.
    started: bool,
}

impl SourceInstance {
    pub(crate) fn run(&mut self) -> Result<Report> {
        let mut run = Run {
            report: Report::default(),
            stopped: false,
            ended: false,
            started: false,
        };
        if self.source.idle() {
            // Nothing to hold the stages after it back.
            for insert in &self.inserts {
                if let Some(out) = &insert.out {
                    self.wires.send(out, Item::Idle)?;
                }
            }
        }
        // Until the coordinator says start, only checkpoints are served (a drain at
        // start-up may run long).
        let mut inbox = Some(self.source.inbox().clone());
        loop {
            if run.started && !run.ended && self.source.finished() {
                self.end(&mut run)?;
            }
            let reading = match (&inbox, run.started && !run.stopped) {
                (Some(inbox), true) => inbox.clone(),
                _ => crossbeam_channel::never(),
            };
            let wake = crossbeam_channel::select! {
                recv(reading) -> incoming => Wake::Input(incoming.map(Box::new)),
                recv(self.control) -> control => Wake::Control(control),
                recv(self.wires.cancel.channel) -> _ => bail!("the job is stopping"),
            };
            match wake {
                Wake::Input(Ok(incoming)) => self.on_input(*incoming, &mut run)?,
                // Every reader has delivered its last batch.
                Wake::Input(Err(_)) => {
                    self.source.readers_ended_cleanly()?;
                    inbox = None;
                }
                Wake::Control(Err(_)) => bail!("the coordinator is gone"),
                Wake::Control(Ok(control)) => match control {
                    Control::Start => run.started = true,
                    Control::Trigger(epoch) => self.cut(epoch, &mut run)?,
                    Control::Complete(epoch) => self.store.complete(epoch)?,
                    Control::Stop => {
                        run.stopped = true;
                        self.wires.event(Event::Stopped);
                    }
                    Control::Shutdown => {
                        for insert in &self.inserts {
                            if let Some(local) = &insert.local {
                                run.report.largest_step_batch =
                                    run.report.largest_step_batch.max(local.largest_step_batch());
                                run.report.half_changes += local.half_changes();
                                run.report.late_rows += local.late_rows();
                            }
                        }
                        return Ok(run.report);
                    }
                    Control::Reemit(_) | Control::Drain(_) => {
                        bail!("a source instance was sent a keyed instance's control")
                    }
                },
            }
        }
    }

    fn on_input(&mut self, incoming: Incoming, run: &mut Run) -> Result<()> {
        let partition = incoming.partition;
        self.source.taken(partition);
        let Some(batch) = incoming.batch else {
            // A reader ended its partition: every record of it was taken before, so the
            // instance's offset is at its end.
            if !self.source.partition_finished(partition) {
                bail!(
                    "the reader for {} partition {partition} stopped before its end",
                    self.source.table
                );
            }
            self.source.close(partition);
            return Ok(());
        };
        let rows = self.source.take(partition, batch?);
        self.wires.point("batch")?;
        run.report.rows_read += rows.batch.num_rows() as u64;
        // The batch changed state even when it writes no row (a group whose row the sink
        // already holds, or a key a HAVING keeps out): it must still reach a checkpoint,
        // or the offsets would wait for a later batch that writes one.
        self.wires.dirty();
        let watermark = self.source.watermark();
        // Every INSERT on the table runs the batch before any of their steps: a checkpoint
        // taken inside one INSERT's step then records offsets whose batch every other has
        // already processed.
        for p in 0..self.inserts.len() {
            self.process(p, rows.clone(), run)?;
        }
        if let Some(watermark) = watermark {
            for p in 0..self.inserts.len() {
                self.step(p, watermark, run)?;
            }
        }
        Ok(())
    }

    /// Run a batch through INSERT `p`'s first stage here, or hand it on whole.
    fn process(&mut self, p: usize, rows: Rows, run: &mut Run) -> Result<()> {
        let SourceInsert { local, out, sink, .. } = &mut self.inserts[p];
        let messages = match local {
            Some(local) => {
                let changes = local.process(rows, &mut self.store)?;
                emit(
                    local,
                    sink.as_deref(),
                    &changes,
                    &mut self.store,
                    &mut run.report,
                    &self.wires,
                )?;
                local.take_exported()
            }
            None => vec![Msg::Rows(rows)],
        };
        send_on(&self.wires, out, messages)?;
        if let Some(local) = &self.inserts[p].local
            && local.over_capacity()
            && !self.wires.flags.early.swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.wires.event(Event::Early);
        }
        Ok(())
    }

    /// Advance INSERT `p` to `watermark`: its first stage's step here, or the message that
    /// begins it where the next stage reads the watermark.
    fn step(&mut self, p: usize, watermark: i64, run: &mut Run) -> Result<()> {
        let SourceInsert {
            local,
            out,
            sink,
            unchunked,
        } = &mut self.inserts[p];
        match local {
            Some(local) => {
                let mut step = local.advance(watermark, &mut self.store)?;
                while let Some(changes) = step.chunk()? {
                    if let Some(sink) = sink {
                        super::hand(sink, &changes, &mut run.report, &self.wires)?;
                    }
                    send_on(&self.wires, out, step.take_exported())?;
                }
                drop(step);
                send_on(&self.wires, out, local.take_exported())
            }
            None => {
                let message = if *unchunked {
                    Msg::Reach { watermark }
                } else {
                    Msg::Step {
                        watermark,
                        before: None,
                    }
                };
                send_on(&self.wires, out, vec![message])
            }
        }
    }

    /// A bounded source has read everything: the end-of-time advance closes what it can.
    fn end(&mut self, run: &mut Run) -> Result<()> {
        run.ended = true;
        // What the end-of-time advance makes the stages after it write needs a checkpoint,
        // though no batch was taken.
        self.wires.dirty();
        if let Some(watermark) = self.source.watermark() {
            for p in 0..self.inserts.len() {
                self.step(p, watermark, run)?;
            }
        }
        self.wires.event(Event::Ended);
        Ok(())
    }

    /// Checkpoint `epoch`: cut the input here, pass the barrier on, flush, snapshot,
    /// freeze, ack.
    fn cut(&mut self, epoch: u64, run: &mut Run) -> Result<()> {
        // The coordinator completes an epoch before it triggers the next.
        while let Ok(control) = self.control.try_recv() {
            match control {
                Control::Complete(done) => self.store.complete(done)?,
                Control::Stop => {
                    run.stopped = true;
                    self.wires.event(Event::Stopped);
                }
                // A checkpoint may be triggered while the instance waits to start, and the
                // start sent before it is cut.
                Control::Start => run.started = true,
                _ => bail!("a source instance was sent a control while it cut a checkpoint"),
            }
        }
        for insert in &self.inserts {
            if let Some(out) = &insert.out {
                self.wires.send(out, Item::Barrier(epoch))?;
            }
        }
        let sinks: Vec<Arc<KafkaSink>> = self.inserts.iter().filter_map(|i| i.sink.clone()).collect();
        flush(&self.wires, &sinks)?;
        let mut meta = Vec::new();
        for insert in &mut self.inserts {
            if let Some(local) = &mut insert.local {
                meta.extend(local.snapshot(&mut self.store)?);
                run.report.largest_window_checkpoint_bytes = run
                    .report
                    .largest_window_checkpoint_bytes
                    .max(local.take_window_bytes());
                local.forget_logged();
            }
        }
        let frozen = self.store.freeze(epoch);
        self.wires.point("source-cut")?;
        self.wires.event(Event::Ack(Box::new(Ack {
            epoch,
            frozen,
            meta,
            removed: Vec::new(),
            unfinished: false,
            stashed: false,
            positions: vec![Positions {
                table: self.source.table.clone(),
                offsets: self.source.offsets.clone(),
                watermarks: self.source.watermarks.clone(),
            }],
        })));
        Ok(())
    }
}

enum Wake {
    Input(std::result::Result<Box<Incoming>, crossbeam_channel::RecvError>),
    Control(std::result::Result<Control, crossbeam_channel::RecvError>),
}
