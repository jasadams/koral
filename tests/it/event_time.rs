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
        let meta = pipeline.snapshot(&mut store).unwrap();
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

/// The calls behave as columns, also where only some rows are evaluated (CASE, COALESCE).
#[tokio::test]
async fn event_time_works_inside_conditional_expressions() {
    let script = format!(
        "{SOURCE}{OUT}
         INSERT INTO out SELECT k,
           CASE WHEN v > 1 THEN EVENT_TIMESTAMP() END,
           COALESCE(CASE WHEN v > 2 THEN DATE '2000-01-01' END, EVENT_DATE())
         FROM events;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(
            rows(&[
                ("a", 1, LATE_EVENING),
                ("b", 2, LATE_EVENING + MIN),
                ("c", 3, LATE_EVENING),
            ]),
            &mut store,
        )
        .unwrap();
    assert_eq!(
        text(&out),
        [
            "a|NULL|2026-12-09",
            "b|2026-12-10T00:00:00|2026-12-10",
            "c|2026-12-09T23:59:00|2000-01-01"
        ]
    );
}

#[tokio::test]
async fn a_sources_own_columns_may_not_use_event_time() {
    for column in [
        "k STRING, ts TIMESTAMP(3), e TIMESTAMP(3) GENERATED ALWAYS AS (EVENT_TIMESTAMP()) STORED, WATERMARK FOR ts AS ts",
        "k STRING, ts TIMESTAMP(3), WATERMARK FOR ts AS EVENT_TIMESTAMP()",
    ] {
        let script = format!(
            "CREATE TABLE events ({column}) WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
             CREATE TABLE out (k STRING) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             INSERT INTO out SELECT k FROM events;"
        );
        let err = koral::plan(&script).await.err().map(|e| format!("{e:#}"));
        let err = err.unwrap_or_else(|| panic!("{column} should be refused"));
        assert!(err.contains("use the column itself"), "{column}: {err}");
    }
}

/// A MERGE reading another MERGE view still sees the triggering event's time.
#[tokio::test]
async fn a_merge_over_a_merge_view_sees_event_time() {
    let script = format!(
        "{SOURCE}{OUT}
         CREATE STATE TABLE first_seen (k STRING, at TIMESTAMP(3) NOT NULL, PRIMARY KEY (k));
         CREATE STATE TABLE counts (k STRING, n BIGINT NOT NULL, last TIMESTAMP(3) NOT NULL, PRIMARY KEY (k));
         CREATE VIEW seen AS MERGE INTO first_seen AS t USING events AS s ON t.k = s.k
           WHEN NOT MATCHED THEN INSERT (k, at) VALUES (s.k, EVENT_TIMESTAMP())
           RETURNING source AS source, old AS old, new AS new, action AS action;
         CREATE VIEW counted AS MERGE INTO counts AS t
           USING (SELECT r.source.k AS k, r.new.at AS first FROM seen r) AS s ON t.k = s.k
           WHEN MATCHED THEN UPDATE SET n = t.n + 1, last = EVENT_TIMESTAMP()
           WHEN NOT MATCHED THEN INSERT (k, n, last) VALUES (s.k, 1, EVENT_TIMESTAMP())
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.source.k, r.new.last, CAST(r.source.first AS DATE) FROM counted r;"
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
    assert_eq!(
        text(&out),
        ["a|2026-12-09T23:59:00|2026-12-09", "a|2026-12-10T00:00:00|2026-12-09"]
    );
}

#[tokio::test]
async fn the_hidden_column_name_is_reserved() {
    let script = "CREATE TABLE events (k STRING, __koral_event_time BIGINT)
           WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
         CREATE TABLE out (k STRING) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k FROM events;";
    let err = koral::plan(script).await.err().unwrap().to_string();
    assert!(err.contains("reserved"), "{err}");
    let state = "CREATE STATE TABLE s (k STRING, __koral_event_time BIGINT, PRIMARY KEY (k));";
    let err = koral::plan(state).await.err().unwrap().to_string();
    assert!(err.contains("reserved"), "{err}");
}
