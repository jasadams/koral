#![forbid(unsafe_code)]
pub use koral_checkpoint::Capture;
use koral_types::Result;
/// A serial owner: reads and one bounded atomic replacement, no hidden RAM mirror.
pub trait State: Capture {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn replace(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
}
