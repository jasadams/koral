#![forbid(unsafe_code)]
use koral_types::Result;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectId {
    pub device: u64,
    pub inode: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Identity {
    pub version: u32,
    pub job: String,
    pub fingerprint: String,
    pub input: ObjectId,
    pub output: Option<ObjectId>,
    pub generation: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Frontier {
    pub version: u32,
    pub job: String,
    pub fingerprint: String,
    pub generation: u64,
    pub checkpoint: String,
    pub offset: u64,
    pub sequence: u64,
    pub output_len: u64,
    pub output_digest: String,
    pub completed: bool,
}
impl Frontier {
    pub fn validate(&self, id: &Identity) -> Result<()> {
        if self.version != 1
            || id.version != 1
            || self.job != id.job
            || self.fingerprint != id.fingerprint
            || self.generation > id.generation
            || self.checkpoint.is_empty()
            || !self
                .checkpoint
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err("incompatible selected frontier".into());
        }
        Ok(())
    }
}
pub trait Storage {
    fn capture_path(&self, checkpoint: &str) -> PathBuf;
    /// Sync all capture files/directories and manifest, then rename frontier and
    /// sync its parent. Any error is fatal, including an ambiguous publication.
    fn publish(&mut self, frontier: &Frontier) -> Result<()>;
    fn fault_point(&self, _point: &str, _sequence: u64) -> Result<()> {
        Ok(())
    }
}
pub trait Capture {
    fn capture(&mut self, destination: &Path) -> Result<()>;
}

#[derive(Debug, PartialEq, Eq)]
pub enum Startup {
    Bootstrap,
    ResumeBootstrap,
    Restore,
}
/// Pure startup decision, evaluated before bootstrap performs filesystem writes.
pub fn startup(
    identity: bool,
    frontier: bool,
    output_owned_empty: bool,
    clean: bool,
) -> Result<Startup> {
    match (identity, frontier) {
        (false, false) if clean => Ok(Startup::Bootstrap),
        (true, false) if output_owned_empty => Ok(Startup::ResumeBootstrap),
        (true, true) => Ok(Startup::Restore),
        _ => Err("incomplete or foreign job directory".into()),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bootstrap_crash_sequences_fail_closed() {
        assert_eq!(
            startup(false, false, false, true).unwrap(),
            Startup::Bootstrap
        );
        assert!(startup(false, false, true, false).is_err());
        assert_eq!(
            startup(true, false, true, false).unwrap(),
            Startup::ResumeBootstrap
        );
        assert!(startup(true, false, false, false).is_err());
        assert!(startup(false, true, true, true).is_err());
        assert_eq!(startup(true, true, false, false).unwrap(), Startup::Restore);
    }
    #[test]
    fn generation_fence_is_not_logical_identity() {
        let id = Identity {
            version: 1,
            job: "j".into(),
            fingerprint: "p".into(),
            input: ObjectId {
                device: 1,
                inode: 1,
            },
            output: None,
            generation: 2,
        };
        let mut f = Frontier {
            version: 1,
            job: "j".into(),
            fingerprint: "p".into(),
            generation: 1,
            checkpoint: "c-1".into(),
            offset: 0,
            sequence: 0,
            output_len: 0,
            output_digest: "".into(),
            completed: false,
        };
        f.validate(&id).unwrap();
        f.generation = 3;
        assert!(f.validate(&id).is_err());
        f.generation = 1;
        f.fingerprint = "wrong".into();
        assert!(f.validate(&id).is_err());
    }
}
