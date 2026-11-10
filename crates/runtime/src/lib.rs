//! Serialized connector operator drivers, the reader-side source output and
//! event-time carriers, source events, assignment tracking, source coordination
//! and its provider, coordinator contracts, processing-time timers, the
//! hand-rolled future and executor notifications, checkpoint coordination and
//! storage, task-side barrier and operator-state hooks, and subtask
//! checkpointing. Executors, timers and schedulers are injected; the crate
//! creates no threads.
#![forbid(unsafe_code)]

pub mod availability;
pub mod chain;
pub mod checkpoint;
pub mod checkpointing;
pub mod committable;
pub mod committer;
pub mod concurrent;
pub mod coordination;
pub mod core;
pub mod executor_notifier;
pub mod graph;
pub mod jobgraph;
pub mod operators;
pub mod options;
pub mod processing_time;
pub mod sink_writer;
pub mod source;
pub mod state;
pub mod stream_task;
pub mod streamrecord;
pub mod tasks;
pub mod util;
pub mod watermarkstatus;

/// Reusable test collaborators for this crate and cross-crate conformance tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
