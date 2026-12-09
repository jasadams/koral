//! Koral: a simple streaming SQL engine.
//!
//! A job is a SQL script of table definitions and `INSERT INTO ... SELECT`
//! statements. DataFusion parses and plans the SQL; Koral runs the plans
//! continuously over Kafka, keeping its source positions in checkpoints.

pub mod connector;
pub mod job;
pub mod kafka;
pub mod pipeline;
pub mod sql;

pub use job::{JobConfig, JobReport, run};
pub use sql::plan;
