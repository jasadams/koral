//! Serialized connector operator drivers, the reader-side source output and
//! source-coordinator executor notifications; not an executor or checkpoint
//! coordinator.
#![forbid(unsafe_code)]

pub mod committable;
pub mod committer;
pub mod executor_notifier;
pub mod sink_writer;
pub mod source;

/// Reusable test collaborators for this crate and cross-crate conformance tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
