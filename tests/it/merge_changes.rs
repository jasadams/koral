//! MERGE INTO a state table from a continuously updated result: a GROUP BY, a GROUP BY
//! over changes, or a join of them. Run directly on rows (no broker), then end to end.

use crate::windows::{MIN, SOURCE, pipeline, rows, text};
use koral::state::{self, StateStore};
use std::collections::BTreeMap;

const OUT: &str = "CREATE TABLE out (k STRING, action STRING, old_n BIGINT, new_n BIGINT, new_total BIGINT)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
    CREATE STATE TABLE snap (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k));";

/// `core` leaves the result once a key has four events; `sums` holds the sum of the
/// values above 1; `low` holds the keys whose values add up to less than 10, so a key
/// leaves and returns as values come in.
const VIEWS: &str = "
    CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k HAVING COUNT(*) < 4;
    CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events WHERE v > 1 GROUP BY k;
    CREATE VIEW low AS SELECT k, SUM(v) AS n, SUM(v) * 2 AS total FROM events GROUP BY k HAVING SUM(v) < 10;";

const JOINED: &str = "SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k";
/// The same, but the row does not hold the count, so a key's count can change under it.
const JOINED_WITHOUT_COUNT: &str = "SELECT c.k, s.total AS n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k";
const PLAIN: &str = "SELECT k, n, total FROM low";
const ON: &str = "previous.k = latest.k";
const SET: &str = "n = latest.n, total = latest.total";

/// A job that merges the result of `cur` into `snap` and writes what the MERGE returns,
/// `after` being what follows `FROM applied r`.
fn script_with(cur: &str, merge_on: &str, set: &str, select: &str, after: &str) -> String {
    format!(
        "{SOURCE}{OUT}{VIEWS}
         CREATE VIEW cur AS {cur};
         CREATE VIEW applied AS MERGE INTO snap AS previous USING cur AS latest
           ON {merge_on}
           WHEN MATCHED THEN UPDATE SET {set}
           WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (latest.k, latest.n, latest.total)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out {select} FROM applied r {after};"
    )
}

const SELECT: &str = "SELECT r.source.k, CASE r.action WHEN 'insert' THEN 'create' ELSE 'update' END,
    r.old.n, r.new.n, r.new.total";

fn script(cur: &str) -> String {
    script_with(cur, ON, SET, SELECT, "")
}

#[tokio::test]
async fn a_merge_of_a_join_creates_once_and_updates_on_each_change() {
    let mut pipeline = pipeline(&script(JOINED)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut step = |batch: &[(&str, i64, i64)]| text(&pipeline.process(rows(batch), &mut store).unwrap());
    // Each changed key is one row, in key order, whatever order its events came in.
    assert_eq!(
        step(&[("b", 5, MIN), ("a", 1, MIN), ("b", 7, 2 * MIN)]),
        ["a|create|NULL|1|NULL", "b|create|NULL|2|12"]
    );
    // The right side appears for a.
    assert_eq!(step(&[("a", 4, 3 * MIN)]), ["a|update|1|2|4"]);
    // A key with two events in one step is merged once, at its last row.
    assert_eq!(step(&[("a", 1, 4 * MIN), ("a", 3, 5 * MIN)]), Vec::<String>::new());
    // a has four events and has left the result: no row, and the target is not deleted.
    assert_eq!(step(&[("c", 1, 6 * MIN)]), ["c|create|NULL|1|NULL"]);
}

#[tokio::test]
async fn a_row_the_result_did_not_change_is_not_merged() {
    let mut pipeline = pipeline(&script(JOINED_WITHOUT_COUNT)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut step = |batch: &[(&str, i64, i64)]| text(&pipeline.process(rows(batch), &mut store).unwrap());
    assert_eq!(step(&[("a", 5, MIN)]), ["a|create|NULL|5|5"]);
    // The count changes under the row, which holds only the sum.
    assert_eq!(step(&[("a", 1, 2 * MIN)]), Vec::<String>::new());
    assert_eq!(step(&[("a", 2, 3 * MIN)]), ["a|update|5|7|7"]);
}

#[tokio::test]
async fn a_merge_of_a_plain_group_by_keeps_the_last_row_of_a_key_that_left_and_returns_as_an_update() {
    let mut pipeline = pipeline(&script(PLAIN)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut step = |batch: &[(&str, i64, i64)]| text(&pipeline.process(rows(batch), &mut store).unwrap());
    assert_eq!(step(&[("a", 4, MIN)]), ["a|create|NULL|4|8"]);
    assert_eq!(step(&[("a", 3, 2 * MIN)]), ["a|update|4|7|14"]);
    // The sum reaches 10: a leaves the result. It is not a row, and the target keeps 7.
    assert_eq!(step(&[("a", 5, 3 * MIN)]), Vec::<String>::new());
    assert_eq!(step(&[("a", 1, 4 * MIN)]), Vec::<String>::new());
    // It returns with a sum under 10: an update of the row the target kept.
    assert_eq!(step(&[("a", -4, 5 * MIN)]), ["a|update|7|9|18"]);
    assert_eq!(step(&[("b", 2, 6 * MIN)]), ["b|create|NULL|2|4"]);
    // What follows the MERGE can filter its rows.
    let filtered = script_with(PLAIN, ON, SET, SELECT, "WHERE r.action = 'insert'");
    let mut pipeline = crate::windows::pipeline(&filtered).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut step = |batch: &[(&str, i64, i64)]| text(&pipeline.process(rows(batch), &mut store).unwrap());
    assert_eq!(step(&[("a", 4, MIN)]), ["a|create|NULL|4|8"]);
    assert!(step(&[("a", 3, 2 * MIN)]).is_empty());
}

/// What the target table holds, as text rows of its columns.
fn target(store: &StateStore) -> BTreeMap<String, Vec<String>> {
    use datafusion::arrow::datatypes::DataType;
    let types = [DataType::Utf8, DataType::Int64, DataType::Int64];
    store
        .scan("snap")
        .unwrap()
        .into_iter()
        .map(|(_, row)| {
            let row: Vec<String> = state::decode(&row, &types)
                .unwrap()
                .iter()
                .map(|v| v.to_string())
                .collect();
            (row[0].clone(), row)
        })
        .collect()
}

/// Events of 12 keys, a value in -3..=6 each, so sums of `low` rise and fall.
fn events() -> Vec<(String, i64, i64)> {
    let mut state = 11u64;
    let mut next = |m: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % m
    };
    (0..300)
        .map(|i| (format!("k{}", next(12)), next(10) as i64 - 3, i * MIN))
        .collect()
}

/// The target table after `events` run one at a time, as an independent model computes
/// it: each key's last row while in `low`, kept when the key leaves.
fn model(events: &[(String, i64, i64)]) -> BTreeMap<String, Vec<String>> {
    let mut sums: BTreeMap<&str, i64> = BTreeMap::new();
    let mut table = BTreeMap::new();
    for (k, v, _) in events {
        let sum = sums.entry(k).or_default();
        *sum += v;
        if *sum < 10 {
            table.insert(k.clone(), vec![k.clone(), sum.to_string(), (*sum * 2).to_string()]);
        }
    }
    table
}

/// The rows of the target table whose keys are in `low` at the end, which are the same
/// whatever the batching. A key that has left keeps the last row merged, which is the
/// last one a batch ended with while it was in the result, and so depends on the batches.
fn in_result(events: &[(String, i64, i64)], table: &BTreeMap<String, Vec<String>>) -> BTreeMap<String, Vec<String>> {
    let mut sums: BTreeMap<&str, i64> = BTreeMap::new();
    for (k, v, _) in events {
        *sums.entry(k).or_default() += v;
    }
    table
        .iter()
        .filter(|(k, _)| sums[k.as_str()] < 10)
        .map(|(k, row)| (k.clone(), row.clone()))
        .collect()
}

/// Run `events` in batches of `size`, with a group cache of `cache` and, if `restart`, a
/// new pipeline restored from a checkpoint after each batch. Returns the target table
/// and the rows the MERGE returned.
async fn run(
    script: &str,
    events: &[(String, i64, i64)],
    size: usize,
    cache: usize,
    restart: bool,
) -> (BTreeMap<String, Vec<String>>, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(script).await.unwrap();
    pipeline.set_group_cache(cache);
    let mut returned = Vec::new();
    for batch in events.chunks(size) {
        let batch: Vec<(&str, i64, i64)> = batch.iter().map(|(k, v, t)| (k.as_str(), *v, *t)).collect();
        returned.extend(text(&pipeline.process(rows(&batch), &mut store).unwrap()));
        if restart {
            let meta = pipeline.snapshot(&mut store).unwrap();
            store.checkpoint(&Default::default(), &meta).unwrap();
            pipeline = crate::windows::pipeline(script).await.unwrap();
            pipeline.set_group_cache(cache);
            pipeline.restore(&store).unwrap();
        }
    }
    let meta = pipeline.snapshot(&mut store).unwrap();
    store.checkpoint(&Default::default(), &meta).unwrap();
    (target(&store), returned)
}

#[tokio::test]
async fn the_target_is_the_same_whatever_the_batching_cache_or_restarts() {
    let events = events();
    let expected = model(&events);
    assert!(expected.len() >= 6, "{expected:?}");
    for cur in [
        PLAIN,
        "SELECT c.k, c.n, c.total FROM low c LEFT JOIN sums s ON s.k = c.k",
    ] {
        let script = script(cur);
        // One event a batch: the whole table is the model's, event by event, with the rows
        // of keys that left as they were when they left.
        let (table, returned) = run(&script, &events, 1, koral::group::CACHE_GROUPS, false).await;
        assert_eq!(table, expected, "{cur}");
        assert!(in_result(&events, &expected).len() < expected.len(), "no key has left");
        assert!(returned.iter().any(|r| r.contains("|create|")) && returned.iter().any(|r| r.contains("|update|")));
        for (size, cache, restart) in [
            (7, koral::group::CACHE_GROUPS, false),
            (300, koral::group::CACHE_GROUPS, false),
            (7, 0, false),
            (1, 3, false),
            (50, 0, true),
            (13, koral::group::CACHE_GROUPS, true),
        ] {
            let (table, _) = run(&script, &events, size, cache, restart).await;
            assert_eq!(
                in_result(&events, &table),
                in_result(&events, &expected),
                "{cur}, batches of {size}, cache {cache}, restarting: {restart}"
            );
        }
    }
}

#[tokio::test]
async fn a_replayed_change_gives_the_action_it_gave_the_first_time() {
    let script = script(JOINED);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut first = pipeline(&script).await.unwrap();
    first.process(rows(&[("a", 5, MIN)]), &mut store).unwrap();
    let meta = first.snapshot(&mut store).unwrap();
    store.checkpoint(&Default::default(), &meta).unwrap();
    // Written after the checkpoint, then the process dies.
    let once = text(&first.process(rows(&[("a", 2, 2 * MIN)]), &mut store).unwrap());
    assert_eq!(once, ["a|update|1|2|7"]);
    drop(store);
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut second = pipeline(&script).await.unwrap();
    second.restore(&store).unwrap();
    let again = text(&second.process(rows(&[("a", 2, 2 * MIN)]), &mut store).unwrap());
    assert_eq!(again, once);
}

async fn refusal(script: &str) -> String {
    match pipeline(script).await {
        Ok(_) => panic!("accepted:\n{script}"),
        Err(e) => format!("{e:#}"),
    }
}

#[tokio::test]
async fn what_a_merge_of_a_changing_result_cannot_do_is_refused() {
    let with = |cur: &str, on: &str, select: &str, after: &str| script_with(cur, on, SET, select, after);
    // The ON key must be the result's whole GROUP BY key, as it is.
    let pairs = "SELECT k, COUNT(*) AS n, SUM(v) AS total FROM events GROUP BY k, v";
    for (script, expected) in [
        (
            with(pairs, ON, SELECT, ""),
            "must equate snap's primary key with all 2 of the result's GROUP BY keys",
        ),
        (
            with(PLAIN, "previous.k = UPPER(latest.k)", SELECT, ""),
            "must equate snap's primary key with the result's GROUP BY key columns",
        ),
        (
            with(PLAIN, "previous.k = CAST(latest.n AS STRING)", SELECT, ""),
            "must equate snap's primary key with the result's GROUP BY key columns",
        ),
        (
            with(
                "SELECT v AS k, COUNT(*) AS n, SUM(v) AS total FROM events GROUP BY v",
                ON,
                SELECT,
                "",
            ),
            "key column k of snap is Utf8View, but the result's key is Int64",
        ),
        // The clock cannot be read by the MERGE, or by what follows it.
        (
            script_with(PLAIN, ON, "n = EXTRACT(EPOCH FROM EVENT_TIMESTAMP())", SELECT, ""),
            "EVENT_TIMESTAMP() and EVENT_DATE() cannot be used in a MERGE of a continuously updated result",
        ),
        (
            with(
                PLAIN,
                ON,
                "SELECT r.source.k, 'x', CAST(EXTRACT(EPOCH FROM EVENT_TIMESTAMP()) AS BIGINT), r.new.n, r.new.total",
                "",
            ),
            "not available after a MERGE of a continuously updated result",
        ),
        // Only projections and conditions follow it.
        (
            with(
                PLAIN,
                ON,
                "SELECT r.source.k, 'x', COUNT(*), CAST(0 AS BIGINT) AS a, CAST(1 AS BIGINT) AS b",
                "GROUP BY r.source.k",
            ),
            "after a MERGE of a continuously updated result is not supported yet",
        ),
    ] {
        let error = refusal(&script).await;
        assert!(error.contains(expected), "expected {expected:?}, got {error}");
    }
}

/// Run `before`, checkpoint, and restore a pipeline built from `after`: it is refused,
/// as its stored state would be misread.
async fn assert_refused_at_restore(before: &str, after: &str, what: &str) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut first = pipeline(before).await.unwrap();
    first
        .process(rows(&[("a", 1, MIN), ("b", 5, MIN), ("b", 7, 2 * MIN)]), &mut store)
        .unwrap();
    let meta = first.snapshot(&mut store).unwrap();
    store.checkpoint(&Default::default(), &meta).unwrap();
    let mut changed = pipeline(after).await.unwrap();
    let err = changed.restore(&store).expect_err(what).to_string();
    assert!(err.contains("changed since its state was stored"), "{what}: {err}");
}

#[tokio::test]
async fn a_merge_changed_after_its_state_was_stored_is_refused() {
    let base = script(JOINED);
    for (after, what) in [
        (
            script_with(JOINED, ON, "n = latest.n + 1, total = latest.total", SELECT, ""),
            "an UPDATE SET",
        ),
        (
            script_with(JOINED, ON, "n = latest.n", SELECT, ""),
            "fewer columns in UPDATE SET",
        ),
        (
            base.replace(
                "WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (latest.k, latest.n, latest.total)",
                "WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (latest.k, latest.n, 0)",
            ),
            "an INSERT",
        ),
        (
            base.replace("WHEN MATCHED THEN", "WHEN MATCHED AND latest.n > 1 THEN"),
            "a condition",
        ),
        (
            script("SELECT c.k, c.n + 100 AS n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k"),
            "the result's projection",
        ),
    ] {
        assert_refused_at_restore(&base, &after, what).await;
    }
    // A merge changed after a plain GROUP BY's state was stored.
    assert_refused_at_restore(
        &script(PLAIN),
        &script_with(PLAIN, ON, "n = latest.n + 1, total = latest.total", SELECT, ""),
        "an UPDATE SET after a plain GROUP BY",
    )
    .await;
    // The unchanged script restores.
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut first = pipeline(&base).await.unwrap();
    first.process(rows(&[("a", 1, MIN)]), &mut store).unwrap();
    let meta = first.snapshot(&mut store).unwrap();
    store.checkpoint(&Default::default(), &meta).unwrap();
    pipeline(&base).await.unwrap().restore(&store).unwrap();
}
