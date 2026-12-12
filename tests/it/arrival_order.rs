//! `NTH_VALUE`, `ARRAY_AGG` and `STRING_AGG` without an `ORDER BY` take a window's rows
//! in arrival order (SQL.md "Grouped first and last values"), also when a late row
//! bridges two sessions: the merged window's rows are in arrival order, whatever the
//! batches and across a restart.

use crate::windows::{MIN, SOURCE, pipeline, rows, text};
use koral::state::StateStore;

/// The operator definition says its aggregates are ordered by arrival, so state stored
/// before they were is refused rather than misread.
const MARKER: &str = "\naggregates ordered by arrival last";

fn script() -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, second BIGINT, vs STRING, joined STRING, s TIMESTAMP(3), e TIMESTAMP(3))
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
          NTH_VALUE(v, 2) AS second,
          ARRAY_TO_STRING(ARRAY_AGG(v), ',') AS vs,
          STRING_AGG(CAST(v AS STRING), ',') AS joined
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, second, vs, joined, w.start, w.end FROM w;"
    )
}

/// The ticket's three rows: v=1 at 45 minutes, v=2 at 10, v=3 at 30. The third falls
/// within the gap of the other two sessions and merges them; in arrival order the rows
/// are 1, 2, 3, so the second is 2 and the session spans 10 to 75 minutes.
const BRIDGE: &[(&str, i64, i64)] = &[("a", 1, 45 * MIN), ("a", 2, 10 * MIN), ("a", 3, 30 * MIN)];

fn expected() -> &'static str {
    "a|2|1,2,3|1,2,3|1970-01-01T00:10:00|1970-01-01T01:15:00"
}

/// The three rows in one batch.
#[tokio::test]
async fn a_session_bridged_by_a_late_row_lists_its_rows_in_arrival_order() {
    let mut pipeline = pipeline(&script()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    pipeline.process(rows(BRIDGE), &mut store).unwrap();
    assert_eq!(text(&pipeline.advance(i64::MAX, &mut store).unwrap()), [expected()]);
}

/// The same rows one at a time, and in the batches `[2, 1]` and `[1, 2]`.
#[tokio::test]
async fn a_bridged_session_lists_its_rows_in_arrival_order_however_it_was_batched() {
    for batches in [vec![3], vec![1, 1, 1], vec![2, 1], vec![1, 2]] {
        let mut pipeline = pipeline(&script()).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut out = Vec::new();
        let mut at = 0;
        for size in batches {
            out.extend(text(
                &pipeline.process(rows(&BRIDGE[at..at + size]), &mut store).unwrap(),
            ));
            at += size;
        }
        out.extend(text(&pipeline.advance(i64::MAX, &mut store).unwrap()));
        assert_eq!(out, [expected()]);
    }
}

/// A checkpoint taken before the bridging row: the merged session lists the rows in
/// arrival order after the restart too.
#[tokio::test]
async fn a_bridged_session_lists_its_rows_in_arrival_order_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut first = pipeline(&script()).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        first.process(rows(&BRIDGE[..2]), &mut store).unwrap();
        let meta = first.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut restored = pipeline(&script()).await.unwrap();
    restored.restore(&store).unwrap();
    restored.process(rows(&BRIDGE[2..]), &mut store).unwrap();
    assert_eq!(text(&restored.advance(i64::MAX, &mut store).unwrap()), [expected()]);
}

/// A continuously updated `GROUP BY` over the same rows orders its collections by arrival
/// too, across a restart.
#[tokio::test]
async fn a_group_by_lists_a_collections_rows_in_arrival_order() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, second BIGINT, vs STRING, joined STRING, PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT k, NTH_VALUE(v, 2), ARRAY_TO_STRING(ARRAY_AGG(v), ','),
          STRING_AGG(CAST(v AS STRING), ',') FROM events GROUP BY k;"
    );
    let dir = tempfile::tempdir().unwrap();
    {
        let mut first = pipeline(&script).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        first.process(rows(&BRIDGE[..2]), &mut store).unwrap();
        let meta = first.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut restored = pipeline(&script).await.unwrap();
    restored.restore(&store).unwrap();
    let out = restored.process(rows(&BRIDGE[2..]), &mut store).unwrap();
    assert_eq!(text(&out), ["a|2|1,2,3|1,2,3"]);
}

/// State stored before collections took the arrival key has a different aggregate state
/// (no ordering values); it is refused with the earlier-version message, not misread.
#[tokio::test]
async fn state_stored_before_the_arrival_key_is_refused() {
    let grouped = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, vs STRING, joined STRING, second BIGINT,
          PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT k, ARRAY_TO_STRING(ARRAY_AGG(v), ','),
          STRING_AGG(CAST(v AS STRING), ','), NTH_VALUE(v, 2) FROM events GROUP BY k;"
    );
    for script in [script(), grouped] {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut pipeline = pipeline(&script).await.unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            pipeline.process(rows(&BRIDGE[..2]), &mut store).unwrap();
            let mut meta = pipeline.snapshot(&mut store).unwrap();
            let mut stripped = false;
            for (key, value) in &mut meta {
                if !key.ends_with("/definition") {
                    continue;
                }
                let definition = String::from_utf8(value.clone()).unwrap();
                if definition.contains(MARKER) {
                    *value = definition.replacen(MARKER, "", 1).into_bytes();
                    stripped = true;
                }
            }
            assert!(stripped, "the definition says its aggregates are ordered by arrival");
            store.checkpoint(&Default::default(), &meta).unwrap();
        }
        let store = StateStore::open(dir.path()).unwrap();
        let mut pipeline = pipeline(&script).await.unwrap();
        let error = pipeline.restore(&store).unwrap_err().to_string();
        assert!(error.contains("earlier version of Koral"), "{error}");
        assert!(error.contains("needs a new state directory"), "{error}");
    }
}
