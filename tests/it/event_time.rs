//! `EVENT_TIMESTAMP()` and `EVENT_DATE()`, run directly on rows (no broker).

use crate::windows::{MIN, SOURCE, pipeline, rows, text};
use koral::state::StateStore;

const OUT: &str = "CREATE TABLE out (k STRING, at TIMESTAMP(3), day DATE)
      WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";

/// 2026-12-09 23:59 UTC, one minute before midnight.
const LATE_EVENING: i64 = 1_796_860_740_000;

#[tokio::test]
async fn the_triggering_events_time_and_utc_date() {
    let script = format!(
        "{SOURCE}{OUT}
         INSERT INTO out SELECT k, EVENT_TIMESTAMP(), EVENT_DATE() FROM events
           WHERE EVENT_TIMESTAMP() >= TIMESTAMP '2026-12-09 23:59:30';"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(
            rows(&[
                ("a", 1, LATE_EVENING),
                ("b", 2, LATE_EVENING + MIN),
                ("c", 3, LATE_EVENING + MIN / 2),
            ]),
            &mut store,
        )
        .unwrap();
    assert_eq!(
        text(&out),
        ["b|2026-12-10T00:00:00|2026-12-10", "c|2026-12-09T23:59:30|2026-12-09"]
    );
}

#[tokio::test]
async fn a_merge_stores_the_triggering_events_time() {
    let script = format!(
        "{SOURCE}{OUT}
         CREATE STATE TABLE last_seen (k STRING, at TIMESTAMP(3) NOT NULL, PRIMARY KEY (k));
         CREATE VIEW seen AS MERGE INTO last_seen AS target USING events AS source ON target.k = source.k
           WHEN MATCHED THEN UPDATE SET at = EVENT_TIMESTAMP()
           WHEN NOT MATCHED THEN INSERT (k, at) VALUES (source.k, EVENT_TIMESTAMP())
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.source.k, r.old.at, EVENT_DATE() FROM seen r;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(
            rows(&[("a", 1, LATE_EVENING), ("a", 2, LATE_EVENING + MIN)]),
            &mut store,
        )
        .unwrap();
    assert_eq!(text(&out), ["a|NULL|2026-12-09", "a|2026-12-09T23:59:00|2026-12-10"]);
}

#[tokio::test]
async fn a_window_aggregates_its_events_times() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, days BIGINT) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '1 hour') AS w, COUNT(DISTINCT EVENT_DATE()) AS days
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, days FROM w;"
    );
    let dir = tempfile::tempdir().unwrap();
    {
        // Distinct values seen before a restart still count after it.
        let mut pipeline = pipeline(&script).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[("a", 1, LATE_EVENING)]), &mut store).unwrap();
        let meta = pipeline.snapshot().unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&script).await.unwrap();
    pipeline.restore(&store).unwrap();
    pipeline
        .process(
            rows(&[("a", 2, LATE_EVENING + MIN / 2), ("a", 3, LATE_EVENING + 2 * MIN)]),
            &mut store,
        )
        .unwrap();
    // One session over both days: COUNT(DISTINCT) does not split it by date.
    assert_eq!(text(&pipeline.advance(i64::MAX, &mut store).unwrap()), ["a|2"]);
}

#[tokio::test]
async fn refused_without_a_triggering_event() {
    let no_watermark = format!(
        "CREATE TABLE events (k STRING) WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
         {OUT}
         INSERT INTO out SELECT k, EVENT_TIMESTAMP(), EVENT_DATE() FROM events;"
    );
    let err = pipeline(&no_watermark).await.err().unwrap().to_string();
    assert!(err.contains("WATERMARK FOR"), "{err}");

    let after_window = format!(
        "{SOURCE}{OUT}
         CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1 hour') AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, EVENT_TIMESTAMP(), EVENT_DATE() FROM w;"
    );
    let err = pipeline(&after_window).await.err().unwrap().to_string();
    assert!(err.contains("window's output"), "{err}");
}
