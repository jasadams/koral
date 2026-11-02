#![forbid(unsafe_code)]
use koral_checkpoint::{Frontier, Storage};
use koral_operator_api::{Operator, Sink, Source};
use koral_state_api::State;
use koral_types::Result;
pub struct Runner {
    source: Box<dyn Source>,
    sink: Box<dyn Sink>,
    state: Box<dyn State>,
    operator: Box<dyn Operator>,
    storage: Box<dyn Storage>,
    interval: u64,
    unavailable: bool,
}

impl Runner {
    pub fn new(
        source: Box<dyn Source>,
        sink: Box<dyn Sink>,
        state: Box<dyn State>,
        operator: Box<dyn Operator>,
        storage: Box<dyn Storage>,
        interval: u64,
    ) -> Self {
        Self {
            source,
            sink,
            state,
            operator,
            storage,
            interval,
            unavailable: false,
        }
    }
    pub fn checkpoint(&mut self, frontier: &mut Frontier) -> Result<()> {
        if self.unavailable {
            return Err("attempt is poisoned or finished".into());
        }
        self.unavailable = true;
        let result = self.checkpoint_inner(frontier);
        if result.is_ok() {
            self.unavailable = false;
        }
        result
    }
    fn checkpoint_inner(&mut self, frontier: &mut Frontier) -> Result<()> {
        self.source.verify()?;
        let (len, digest) = self.sink.flush()?;
        frontier.output_len = len;
        frontier.output_digest = digest;
        frontier.checkpoint = format!(
            "c-{}-{}-{}",
            frontier.generation,
            frontier.sequence,
            u8::from(frontier.completed)
        );
        let path = self.storage.capture_path(&frontier.checkpoint);
        self.state.capture(&path)?;
        self.storage.fault_point("captured", frontier.sequence)?;
        self.storage.publish(frontier)?;
        self.storage.fault_point("published", frontier.sequence)?;
        Ok(())
    }
    /// Execution is single-use. Any error permanently poisons the owned attempt;
    /// resources cannot be extracted to construct a second runner over dirty state.
    pub fn run(&mut self, mut frontier: Frontier) -> Result<Frontier> {
        if self.unavailable {
            return Err("attempt is poisoned or finished".into());
        }
        self.unavailable = true;
        self.run_inner(&mut frontier)?;
        Ok(frontier)
    }
    fn run_inner(&mut self, frontier: &mut Frontier) -> Result<()> {
        if self.interval == 0 {
            return Err("checkpoint interval must be positive".into());
        }
        self.source.seek(frontier.offset)?;
        if frontier.completed {
            return Ok(());
        }
        while let Some(record) = self.source.next()? {
            let next = frontier
                .sequence
                .checked_add(1)
                .ok_or("sequence overflow")?;
            self.operator.accept(
                self.state.as_mut(),
                self.sink.as_mut(),
                &record,
                &frontier.job,
                next,
            )?;
            frontier.offset = record.end;
            frontier.sequence = next;
            self.storage.fault_point("accepted", frontier.sequence)?;
            if frontier.sequence.is_multiple_of(self.interval) {
                self.checkpoint_inner(frontier)?;
            }
        }
        frontier.completed = true;
        self.checkpoint_inner(frontier)?;
        Ok(())
    }
}
