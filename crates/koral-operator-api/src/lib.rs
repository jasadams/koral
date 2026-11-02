#![forbid(unsafe_code)]
use koral_state_api::State;
use koral_types::{Change, Record, Result};
pub trait Source {
    fn next(&mut self) -> Result<Option<Record>>;
    fn seek(&mut self, offset: u64) -> Result<()>;
    fn verify(&mut self) -> Result<()>;
}
pub trait Sink {
    /// Must encode and enforce output bounds without writing any bytes.
    fn stage(&self, change: &Change) -> Result<Vec<u8>>;
    fn write(&mut self, bytes: &[u8]) -> Result<()>;
    fn flush(&mut self) -> Result<(u64, String)>;
}
pub trait Operator {
    /// Stage all output before atomic state mutation; errors poison the attempt.
    fn accept(
        &self,
        state: &mut dyn State,
        sink: &mut dyn Sink,
        record: &Record,
        job: &str,
        sequence: u64,
    ) -> Result<()>;
}
