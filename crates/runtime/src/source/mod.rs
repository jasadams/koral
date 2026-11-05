//! Flink `flink-runtime` source output, events and coordinator ports.

pub mod coordinator;
pub mod event;
pub mod output;
pub mod provider;
pub mod timestamps;
pub mod tracker;

#[cfg(test)]
mod coordinator_tests;

pub use coordinator::{SourceCoordinator, SourceCoordinatorContext};
pub use output::{
    DataOutput, SharedDataOutput, SharedTimestampAssigner, SharedWatermarkOutput,
    SourceOutputWithWatermarks, WatermarkToDataOutput,
};
pub use provider::{CoordinatorServices, SourceCoordinatorProvider};
pub use timestamps::{
    NoOpWatermarkUpdateListener, TimestampsAndWatermarks, WatermarkGeneratorFactory,
    WatermarkUpdateListener,
};
