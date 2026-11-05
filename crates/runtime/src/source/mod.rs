//! Flink `flink-runtime` source output, events and coordinator ports.

pub mod coordinator;
pub mod event;
pub mod output;
pub mod tracker;

#[cfg(test)]
mod coordinator_tests;

pub use coordinator::{SourceCoordinator, SourceCoordinatorContext};
pub use output::{RecordOutput, SourceOutputWithWatermarks};
