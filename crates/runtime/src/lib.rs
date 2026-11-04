//! Serialized connector operator drivers and source-coordinator executor
//! notifications; not an executor or checkpoint coordinator.
#![forbid(unsafe_code)]

pub mod committable;
pub mod committer;
pub mod executor_notifier;
pub mod sink_writer;
