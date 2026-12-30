//! A source instance: one thread that reads the partitions it owns, stamps their rows with
//! its watermark, and runs the first stage of every `INSERT` on its table.

use super::{Ack, Control, Event, Exchange, JoinSourceOut, Positions, Report, Wires, emit, flush, send_on};
use crate::connector::{Incoming, KafkaSink, KafkaSource};
use crate::pipeline::{JoinSource, Msg, Pipeline, Rows};
use crate::state::StateStore;
use anyhow::{Result, bail};
use crossbeam_channel::Receiver;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// One `INSERT`'s part in a source instance.
pub(crate) struct SourceInsert {
    /// The INSERT's first stage, when it runs here at every instance; `None` when the
    /// instance only hands its rows on (the first stage is one instance of its own, or the
    /// INSERT is a join).
    pub local: Option<Pipeline>,
    /// The channel to the next stage's instance; `None` when the first stage here is the last.
    pub out: Option<Exchange>,
    /// For a join of results, its sides' leading stateless stages on this source instance.
    pub join: Option<JoinSource>,
    /// Its edges to the join stage and each side's next keyed stage.
    pub join_out: Option<JoinSourceOut>,
    /// The writer this instance hands the INSERT's rows to, when the first stage is the last.
    pub sink: Option<Arc<KafkaSink>>,
    /// Run each input record through this INSERT alone and step to its watermark after it.
    pub per_row: bool,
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
                    out.idle(&self.wires)?;
                }
                if let Some(out) = &insert.join_out {
                    out.idle(&self.wires)?;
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
            // While a keyed instance still has stored input to run, none is taken.
            let held = self.wires.flags.backlog.load(Ordering::Acquire) > 0;
            let reading = match (&inbox, run.started && !run.stopped && !held) {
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
                    Control::Start => {
                        run.started = true;
                        // After a restart, tell the stages after it the watermark the source
                        // resumes at, so a stage that stored a lower watermark (waiting on a
                        // parked upstream) can advance without new input.
                        if !self.source.finished()
                            && let Some(watermark) = self.source.watermark()
                            && watermark > i64::MIN
                        {
                            for p in 0..self.inserts.len() {
                                self.step(p, watermark, &mut run)?;
                            }
                        }
                    }
                    Control::Trigger(epoch) => self.cut(epoch, &mut run)?,
                    // What it waits for is read at the top of the loop.
                    Control::Resume => {}
                    Control::Complete(epoch) => self.store.complete(epoch)?,
                    Control::Stop => {
                        run.stopped = true;
                        self.wires.event(Event::Stopped);
                    }
                    Control::Shutdown => {
                        run.report.largest_read_held = run.report.largest_read_held.max(self.source.peak_read_held());
                        for insert in &self.inserts {
                            if let Some(local) = &insert.local {
                                run.report.largest_step_batch =
                                    run.report.largest_step_batch.max(local.largest_step_batch());
                                run.report.late_rows += local.late_rows();
                            }
                            if let Some(out) = &insert.out {
                                run.report.half_changes += out.halves();
                            }
                            if let Some(out) = &insert.join_out {
                                run.report.half_changes += out.halves();
                            }
                        }
                        return Ok(run.report);
                    }
                    Control::Drain(_) => {
                        bail!("a source instance was sent a keyed instance's control")
                    }
                },
            }
        }
    }

    fn on_input(&mut self, incoming: Incoming, run: &mut Run) -> Result<()> {
        let Incoming { partition, batch, held } = incoming;
        // The rows are handed to this instance now, so they no longer count against the
        // partition's read buffer.
        drop(held);
        let Some(batch) = batch else {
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
        self.wires.point_rows_read(run.report.rows_read)?;
        // The batch changed state even when it writes no row (a group whose row the sink
        // already holds, or a key a HAVING keeps out): it must still reach a checkpoint,
        // or the offsets would wait for a later batch that writes one.
        self.wires.dirty();
        let watermark = self.source.watermark();
        let rows_in = rows.batch.num_rows();
        // Checkpoints are taken between calls of this function, so the offsets they record
        // cover whole batches. An INSERT that runs per record takes each record and steps
        // to the watermark after it before the next; this is the one place a batch is cut
        // for it.
        if self.inserts.iter().any(|insert| insert.per_row) {
            for r in 0..rows_in {
                let after = watermark.map(|last| match &rows.watermarks {
                    Some(watermarks) if r + 1 < rows_in => watermarks.value(r + 1),
                    _ => last,
                });
                self.run_inserts(true, &rows.slice(r, 1), after, run)?;
            }
        }
        self.run_inserts(false, &rows, watermark, run)
    }

    /// Run `rows` through the INSERTs that run per record, or through the others, then
    /// step them to `watermark`: every one of them takes the rows before any steps.
    fn run_inserts(&mut self, per_row: bool, rows: &Rows, watermark: Option<i64>, run: &mut Run) -> Result<()> {
        for p in 0..self.inserts.len() {
            if self.inserts[p].per_row == per_row {
                self.process(p, rows.clone(), run)?;
            }
        }
        if let Some(watermark) = watermark {
            for p in 0..self.inserts.len() {
                if self.inserts[p].per_row == per_row {
                    self.step(p, watermark, run)?;
                }
            }
        }
        Ok(())
    }

    /// Run a batch through INSERT `p`'s first stage here, or hand it on whole.
    fn process(&mut self, p: usize, rows: Rows, run: &mut Run) -> Result<()> {
        let SourceInsert {
            local,
            join,
            out,
            join_out,
            sink,
            ..
        } = &mut self.inserts[p];
        if let Some(join) = join {
            join.process(rows, &mut self.store)?;
            let messages = join.take_exported();
            join_out
                .as_mut()
                .expect("a join source instance has its edges")
                .send_batch(&self.wires, messages)?;
            return Ok(());
        }
        let messages = match local {
            Some(local) => {
                let changes = local.process(rows, &mut self.store)?;
                emit(sink.as_deref(), &changes, &mut run.report, &self.wires)?;
                local.take_exported()
            }
            None => vec![Msg::Rows(rows)],
        };
        send_on(&self.wires, out, messages)?;
        if let Some(local) = &self.inserts[p].local
            && local.over_capacity()
            && !self.wires.flags.early.swap(true, Ordering::AcqRel)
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
            join,
            out,
            join_out,
            sink,
            ..
        } = &mut self.inserts[p];
        if let Some(join) = join {
            let messages = join.step_messages(watermark);
            join_out
                .as_mut()
                .expect("a join source instance has its edges")
                .send_batch(&self.wires, messages)?;
            return Ok(());
        }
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
                let message = Msg::Step {
                    watermark,
                    before: None,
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
        // No control is read here. The coordinator's completion of the epoch before came
        // ahead of this trigger; what is queued behind it (a start, a stop) is the main
        // loop's, after the barrier: so a start always tells the watermark it resumes at,
        // and a source says it has stopped only when nothing but barriers is left to send.
        self.wires.point("source-barrier")?;
        for insert in &self.inserts {
            if let Some(out) = &insert.out {
                out.barrier(&self.wires, epoch)?;
            }
            if let Some(out) = &insert.join_out {
                out.barrier(&self.wires, epoch)?;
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
            parked: None,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{Flags, Item, Route, cancellation};

    /// What a source instance did with `controls`, all queued before it ran: what it sent
    /// downstream and what it told the coordinator, each in order.
    fn drive(source: KafkaSource, controls: Vec<Control>) -> (Vec<String>, Vec<String>) {
        let dir = tempfile::tempdir().unwrap();
        let (control, control_receiver) = crossbeam_channel::unbounded();
        let (out, downstream) = crossbeam_channel::unbounded();
        let (events, mut heard) = tokio::sync::mpsc::unbounded_channel();
        let (_cancel_switch, cancel) = cancellation();
        for message in controls {
            control.send(message).unwrap();
        }
        let mut instance = SourceInstance {
            id: 0,
            source,
            store: StateStore::open(dir.path()).unwrap(),
            inserts: vec![SourceInsert {
                local: None,
                out: Some(Exchange::new(vec![out], Route::Single)),
                join: None,
                join_out: None,
                sink: None,
                per_row: false,
            }],
            control: control_receiver,
            wires: Wires {
                cancel,
                events,
                flags: Arc::new(Flags::default()),
                hook: None,
            },
        };
        let thread = std::thread::spawn(move || instance.run().map(|_| ()));
        // As the coordinator does: nothing more is sent until the checkpoint is acked.
        let mut told = Vec::new();
        while let Some(event) = heard.blocking_recv() {
            match event {
                Event::Ack(ack) => {
                    told.push(format!("ack {}", ack.epoch));
                    break;
                }
                Event::Ended => told.push("ended".to_string()),
                Event::Stopped => told.push("stopped".to_string()),
                _ => {}
            }
        }
        control.send(Control::Shutdown).unwrap();
        thread.join().unwrap().unwrap();
        let sent = downstream
            .try_iter()
            .flat_map(|item| match item {
                Item::Barrier(epoch) => vec![format!("barrier {epoch}")],
                Item::Msgs(messages) => messages
                    .iter()
                    .map(|message| match message {
                        Msg::Step { watermark, .. } => format!("step {watermark}"),
                        _ => "another message".to_string(),
                    })
                    .collect(),
                _ => vec!["another item".to_string()],
            })
            .collect();
        told.extend(
            std::iter::from_fn(|| heard.try_recv().ok()).filter_map(|event| match event {
                Event::Ended => Some("ended".to_string()),
                Event::Stopped => Some("stopped".to_string()),
                _ => None,
            }),
        );
        (sent, told)
    }

    /// The start that follows a checkpoint's trigger in the control channel is still the
    /// start: the stages after the source are told the watermark it resumes at.
    #[test]
    fn a_start_queued_behind_a_trigger_still_sends_the_watermark_it_resumes_at() {
        let (source, _inbox) = KafkaSource::without_readers(10, 5_000, None);
        let (sent, _) = drive(source, vec![Control::Trigger(1), Control::Start]);
        assert_eq!(sent, ["barrier 1", "step 5000"]);
    }

    /// A source says it has stopped only when it will send nothing more but barriers: one
    /// that was finished when it started has run its end first.
    #[test]
    fn a_finished_source_stopped_behind_a_trigger_ends_before_it_says_stopped() {
        let (source, _inbox) = KafkaSource::without_readers(10, 5_000, Some(10));
        let (sent, told) = drive(source, vec![Control::Trigger(1), Control::Start, Control::Stop]);
        assert_eq!(told, ["ack 1", "ended", "stopped"]);
        assert_eq!(sent, ["barrier 1", &format!("step {}", i64::MAX)]);
    }
}
