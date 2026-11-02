use koral_checkpoint::{Capture, Frontier, Storage};
use koral_operator_api::{Operator, Sink, Source};
use koral_runtime::Runner;
use koral_state_api::State;
use koral_types::{Change, Record, Result};
use std::path::{Path, PathBuf};
struct Input(bool);
impl Source for Input {
    fn next(&mut self) -> Result<Option<Record>> {
        if self.0 {
            return Ok(None);
        }
        self.0 = true;
        Ok(Some(Record {
            start: 0,
            end: 1,
            values: vec![],
        }))
    }
    fn seek(&mut self, _: u64) -> Result<()> {
        self.0 = false;
        Ok(())
    }
    fn verify(&mut self) -> Result<()> {
        Ok(())
    }
}
struct Memory;
impl Capture for Memory {
    fn capture(&mut self, _: &Path) -> Result<()> {
        Ok(())
    }
}
impl State for Memory {
    fn get(&self, _: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn replace(&mut self, _: &[u8], _: &[u8]) -> Result<()> {
        Ok(())
    }
}
struct Output(bool);
impl Sink for Output {
    fn stage(&self, _: &Change) -> Result<Vec<u8>> {
        Ok(vec![])
    }
    fn write(&mut self, _: &[u8]) -> Result<()> {
        if self.0 {
            self.0 = false;
            return Err("sink failure".into());
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<(u64, String)> {
        Ok((0, String::new()))
    }
}
struct Apply;
impl Operator for Apply {
    fn accept(
        &self,
        state: &mut dyn State,
        sink: &mut dyn Sink,
        _: &Record,
        _: &str,
        _: u64,
    ) -> Result<()> {
        state.replace(b"k", b"v")?;
        sink.write(b"v")
    }
}
struct Published(bool);
impl Storage for Published {
    fn capture_path(&self, _: &str) -> PathBuf {
        PathBuf::new()
    }
    fn publish(&mut self, _: &Frontier) -> Result<()> {
        if self.0 {
            self.0 = false;
            return Err("ambiguous publication".into());
        }
        Ok(())
    }
}
#[test]
fn review_sink_and_ambiguous_publication_errors_permanently_poison_attempt() {
    for sink_error in [true, false] {
        let mut runner = Runner::new(
            Box::new(Input(false)),
            Box::new(Output(sink_error)),
            Box::new(Memory),
            Box::new(Apply),
            Box::new(Published(!sink_error)),
            1,
        );
        let f = Frontier {
            version: 1,
            job: "j".into(),
            fingerprint: "p".into(),
            generation: 1,
            checkpoint: "initial".into(),
            offset: 0,
            sequence: 0,
            output_len: 0,
            output_digest: String::new(),
            completed: false,
        };
        assert!(runner.run(f.clone()).is_err());
        assert!(
            runner.run(f.clone()).is_err(),
            "failed attempt was reusable"
        );
        let mut f = f;
        assert!(
            runner.checkpoint(&mut f).is_err(),
            "failed attempt could checkpoint"
        );
    }
}
