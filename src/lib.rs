//! Koral: a simple streaming SQL engine.
//!
//! A job is a SQL script of table definitions and `INSERT INTO ... SELECT`
//! statements. DataFusion parses and plans the SQL; Koral runs the plans
//! continuously over Kafka, keeping its source positions in checkpoints.

mod absence;
mod cache;
pub mod clock;
mod codec;
pub mod connector;
pub mod distinct;
pub mod event_time;
pub mod group;
pub mod job;
pub mod join;
pub mod json;
pub mod kafka;
pub mod keygroup;
pub mod merge;
pub mod native;
pub mod pipeline;
mod retract;
mod runtime;
pub mod sql;
pub mod state;
mod step_sort;
pub mod timers;
pub mod window;

pub use job::{JobConfig, JobReport, run};
pub use sql::plan;

/// The result type used throughout Koral.
pub type Result<T> = anyhow::Result<T>;
