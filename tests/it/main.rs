//! Integration tests, in one binary so DataFusion is linked once.
//!
//! The broker tests need KORAL_TEST_BROKER set to a Kafka-compatible broker.

mod allocator;
mod arrival_order;
mod audit;
mod calendar;
mod checkpoint_kill;
mod distinct;
mod enrichment;
mod event_time;
mod formats;
mod group_by;
mod group_by_batching;
mod identity;
mod join;
mod kafka;
mod keyed;
mod kill;
mod merge;
mod merge_changes;
mod nth_value;
mod replay;
mod resume;
mod runtime;
mod sessions;
mod stages;
mod step_kill;
mod steps;
mod window_batching;
mod window_state;
mod windows;

/// The current time in milliseconds, for produced records. Records stamped long ago
/// would be deleted by the broker's time-based retention while a test runs.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
