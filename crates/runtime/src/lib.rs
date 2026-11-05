//! Serialized connector operator drivers, the reader-side source output, source
//! events, assignment tracking, source coordination and its provider, coordinator contracts,
//! the hand-rolled future and executor notifications; not an executor, scheduler
//! or checkpoint coordinator.
#![forbid(unsafe_code)]

pub mod committable;
pub mod committer;
pub mod concurrent;
pub mod coordination;
pub mod executor_notifier;
pub mod jobgraph;
pub mod sink_writer;
pub mod source;

/// Reusable test collaborators for this crate and cross-crate conformance tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
