//! The Koral composition root: reads a SQL script, binds it through `koral-sql` into the
//! `koral-plan` graph, constructs the source and sink the plan names through the frozen
//! connector registrations, and runs the job in this process at parallelism one.
//!
//! See the [README](https://github.com/jasadams/koral/blob/main/crates/koral/README.md) for
//! the job directory, the checkpoint protocol and what is not covered.

#![forbid(unsafe_code)]

mod adapt;
mod block;
pub mod cli;
mod engine;
mod error;
mod job_dir;
mod runner;
mod sink_stage;
mod source_stage;
mod task;
mod time;

pub use engine::{Engine, EngineBuilder, SourceBuilder};
pub use error::{OwnershipError, RunError};
pub use job_dir::{JobDirectory, JobIdentity};
pub use runner::{JobConfig, JobReport, Outcome, StopHandle, plan_fingerprint, run};
pub use source_stage::{SourceStage, SourceStep, StageContext, TypedSourceStage};
pub use time::{LoopExecutor, LoopProcessingTime, LoopTimer};

/// The engine this build links. No concrete connector is registered yet, so every script
/// fails binding with the factory registry's own "no factory" error; a connector adds its
/// registrations here (see [`EngineBuilder`]).
pub fn builtin_engine() -> Engine {
    EngineBuilder::new()
        .freeze()
        .expect("an empty registry freezes")
}
