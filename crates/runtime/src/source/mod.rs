//! Flink `flink-runtime` source output port. Source operator and coordinator
//! drivers are added with their own steps.

pub mod output;

pub use output::{RecordOutput, SourceOutputWithWatermarks};
