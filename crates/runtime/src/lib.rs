//! Serialized connector operator drivers, the reader-side source output and
//! event-time carriers, source events, assignment tracking, source coordination
//! and its provider, coordinator contracts, processing-time timers, the
//! hand-rolled future and executor notifications; not an executor, scheduler or
//! checkpoint coordinator. Checkpoint value types and the coordinator
//! configuration live in `checkpoint`.
#![forbid(unsafe_code)]

pub mod checkpoint;
pub mod committable;
pub mod committer;
pub mod concurrent;
pub mod coordination;
pub mod executor_notifier;
pub mod jobgraph;
pub mod processing_time;
pub mod sink_writer;
pub mod source;
pub mod state;
pub mod stream_task;
pub mod streamrecord;
pub mod watermarkstatus;

/// Reusable test collaborators for this crate and cross-crate conformance tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
