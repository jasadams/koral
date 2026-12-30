//! Integration tests, in one binary so DataFusion is linked once.
//!
//! The broker tests need KORAL_TEST_BROKER set to a Kafka-compatible broker.

mod allocator;
mod arrival_order;
mod audit;
mod bounds;
mod calendar;
mod checkpoint_kill;
mod cli;
mod distinct;
mod enrichment;
mod event_time;
mod formats;
mod group_by;
mod group_by_batching;
mod identity;
mod instances;
mod join;
mod kafka;
mod keyed;
mod keyless;
mod kill;
mod merge;
mod merge_changes;
mod nth_value;
mod per_record;
mod pieces;
mod replay;
mod resume;
mod runtime;
mod sessions;
mod stages;
mod step_kill;
mod steps;
mod volatile_keys;
mod window_batching;
mod window_cores;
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

/// The due times of the GROUP BY timers a store holds for the INSERT `insert`.
pub(crate) fn timers(store: &koral::state::StateStore, insert: &str) -> Vec<i64> {
    (0..8)
        .flat_map(|i| {
            store
                .cursor_ranged(&format!("group/{insert}/{i}/timers"), &[], None)
                .unwrap()
                .map(|row| row.unwrap())
                .collect::<Vec<_>>()
        })
        .map(|(key, _)| {
            // A timer's key is its block, then its due time with the sign bit flipped.
            let time: [u8; 8] = key[2..10].try_into().expect("an 8-byte due time");
            (u64::from_be_bytes(time) ^ (1 << 63)) as i64
        })
        .collect()
}
