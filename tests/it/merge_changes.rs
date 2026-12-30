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
    pipeline.set_mini_batch_enabled(true);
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

/// The rows a MERGE applies are in key order, so the rows it returns do not depend on the
/// order the events came in: for a plain GROUP BY, a GROUP BY over changes and a join.
#[tokio::test]
async fn rows_are_merged_in_key_order_whatever_the_order_of_the_events() {
    let over_changes = "SELECT k, SUM(v * c) AS n, SUM(v * c) * 2 AS total FROM
        (SELECT k, v, COUNT(*) AS c FROM events GROUP BY k, v) g GROUP BY k";
    let joined = "SELECT c.k, c.n, s.total FROM low c LEFT JOIN sums s ON s.k = c.k";
    for cur in [PLAIN, over_changes, joined] {
        let events = [
            ("c", 1, MIN),
            ("a", 2, MIN),
            ("b", 3, MIN),
            ("a", 4, MIN),
            ("d", 5, MIN),
        ];
        let mut reversed = events;
        reversed.reverse();
        let mut returned = Vec::new();
        for order in [events, reversed] {
            let mut pipeline = pipeline(&script(cur)).await.unwrap();
            pipeline.set_mini_batch_enabled(true);
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            returned.push(text(&pipeline.process(rows(&order), &mut store).unwrap()));
        }
        assert_eq!(returned[0].len(), 4, "{cur}");
        assert_eq!(returned[0], returned[1], "{cur}");
        let keys: Vec<_> = returned[0].iter().map(|r| r.split('|').next().unwrap()).collect();
        assert_eq!(keys, ["a", "b", "c", "d"], "{cur}");
    }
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
async fn a_merge_that_counts_each_change_advances_once_per_real_change_whatever_the_cache_or_a_restart() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, n BIGINT)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE STATE TABLE snap (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k));
         CREATE VIEW cur AS SELECT k, MAX(v) AS n FROM events GROUP BY k;
         CREATE VIEW applied AS MERGE INTO snap AS t USING cur AS s ON t.k = s.k
           WHEN MATCHED THEN UPDATE SET n = t.n + 1
           WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (s.k, 1, 0)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.source.k, r.new.n FROM applied r;"
    );
    // Each batch's events; a value below the key's maximum leaves its result unchanged.
    let batches: &[&[(&str, i64, i64)]] = &[
        &[("a", 5, MIN), ("b", 2, MIN)],
        &[("a", 3, 2 * MIN), ("b", 7, 2 * MIN), ("c", 1, 2 * MIN)],
        &[("a", 9, 3 * MIN), ("b", 7, 3 * MIN), ("c", 1, 3 * MIN)],
        &[("a", 9, 4 * MIN), ("b", 8, 4 * MIN), ("c", 0, 4 * MIN)],
    ];
    // The number of real changes of each key's row: its first value, then each new
    // maximum. Each is one MERGE application, so `n = t.n + 1` ends at that count.
    let expected: BTreeMap<String, Vec<String>> = [
        ("a".to_string(), vec!["a".to_string(), "2".to_string(), "0".to_string()]),
        ("b".to_string(), vec!["b".to_string(), "3".to_string(), "0".to_string()]),
        ("c".to_string(), vec!["c".to_string(), "1".to_string(), "0".to_string()]),
    ]
    .into_iter()
    .collect();
    for cache in [0, koral::group::CACHE_GROUPS] {
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut first = pipeline(&script).await.unwrap();
        first.set_group_cache(cache);
        for (b, batch) in batches.iter().enumerate() {
            first.process(rows(batch), &mut store).unwrap();
            if b == 1 {
                // A clean restart in the middle: checkpoint, then continue in a new run.
                let meta = first.snapshot(&mut store).unwrap();
                store.checkpoint(&Default::default(), &meta).unwrap();
                first = crate::windows::pipeline(&script).await.unwrap();
                first.set_group_cache(cache);
                first.restore(&store).unwrap();
            }
        }
        let meta = first.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        assert_eq!(target(&store), expected, "cache {cache}");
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

/// The tables and views every refusal below starts from, then `rest`.
fn head(rest: &str) -> String {
    format!(
        "{SOURCE}{OUT}{VIEWS}
         CREATE STATE TABLE snap2 (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k));
         {rest}"
    )
}

/// `MERGE INTO snap USING {view}`, returning what `SELECT` of `applied` needs.
fn merge_into_snap(view: &str) -> String {
    format!(
        "CREATE VIEW applied AS MERGE INTO snap AS previous USING {view} AS latest ON previous.k = latest.k
           WHEN MATCHED THEN UPDATE SET n = latest.n, total = latest.total
           WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (latest.k, latest.n, latest.total)
           RETURNING source AS source, old AS old, new AS new, action AS action;"
    )
}

/// A MERGE target that its own source reads or writes would see its own earlier writes
/// only as the batches fall, so the result would depend on the batching.
#[tokio::test]
async fn a_merge_target_cannot_feed_its_own_source() {
    // A lookup of the target before the GROUP BY.
    let lookup = head(&format!(
        "CREATE VIEW cur AS SELECT e.k, COUNT(*) AS n, SUM(COALESCE(s.n, 0)) AS total
           FROM events e LEFT JOIN snap s ON s.k = e.k GROUP BY e.k;
         {}
         INSERT INTO out {SELECT} FROM applied r;",
        merge_into_snap("cur")
    ));
    // Another MERGE into the target upstream of the GROUP BY.
    let writer = head(&format!(
        "CREATE VIEW first AS MERGE INTO snap AS p USING events AS e ON p.k = e.k
           WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (e.k, 1, 0)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         CREATE VIEW cur AS SELECT f.source.k AS k, COUNT(*) AS n, SUM(f.new.n) AS total
           FROM first f GROUP BY f.source.k;
         {}
         INSERT INTO out {SELECT} FROM applied r;",
        merge_into_snap("cur")
    ));
    for script in [lookup, writer] {
        let error = refusal(&script).await;
        assert!(
            error.contains(
                "is read or written before the result that MERGEs into it; a MERGE target cannot feed its own source"
            ),
            "{error}"
        );
    }
}

/// What may not follow a MERGE of a changing result, or be built from one.
#[tokio::test]
async fn a_lookup_a_second_merge_and_a_join_side_over_a_merge_of_a_changing_result_are_refused() {
    let merged = merge_into_snap("low");
    let lookup = head(&format!(
        "{merged}
         INSERT INTO out SELECT r.source.k, r.action, r.old.n, s.n, s.total
           FROM applied r LEFT JOIN snap2 s ON s.k = r.source.k;"
    ));
    let second = head(&format!(
        "{merged}
         CREATE VIEW again AS MERGE INTO snap2 AS p USING applied AS r2 ON p.k = r2.source.k
           WHEN NOT MATCHED THEN INSERT (k, n, total) VALUES (r2.source.k, r2.new.n, r2.new.total)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT a.source.source.k, a.action, a.old.n, a.new.n, a.new.total FROM again a;"
    ));
    let side = head(&format!(
        "{merged}
         CREATE VIEW counted AS SELECT r.source.k AS k, COUNT(*) AS n FROM applied r GROUP BY r.source.k;
         CREATE TABLE joined (k STRING, n BIGINT, c BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'joined', 'format' = 'json');
         INSERT INTO joined SELECT l.k, l.n, c.n FROM low l LEFT JOIN counted c ON c.k = l.k;"
    ));
    for (script, expected) in [
        (
            lookup,
            "a JOIN after a MERGE of a continuously updated result is not supported yet",
        ),
        (
            second,
            "a MERGE after a MERGE of a continuously updated result is not supported yet",
        ),
        (side, "inside a side of a join is not supported"),
    ] {
        let error = refusal(&script).await;
        assert!(error.contains(expected), "expected {expected:?}, got {error}");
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

/// Arcstream's profile snapshot, end to end: a join of changing results (each user's
/// score, and their top pages, a GROUP BY over another GROUP BY's changes) MERGEd into a
/// snapshot table, and what the MERGE returns written to a sink as "create" or "update".
mod profiles {
    use crate::kafka::{broker, config, create_topic, produce_json, read_all, topic};
    use koral::kafka::Client;
    use koral::state::{self, StateStore};
    use std::collections::BTreeMap;
    use std::time::Duration;

    /// A user whose scores add up to this or more leaves the result, and returns if they
    /// fall under it again.
    const LIMIT: i64 = 10;
    const MARKER: &str = "marker";

    #[derive(Clone)]
    struct Event {
        u: String,
        page: String,
        v: i64,
    }

    /// A profile as the snapshot holds it: the score and the top two pages.
    type Row = (i64, String);

    /// What one change did to a user's snapshot row: the action, the row before, the row
    /// after.
    #[derive(Debug, Clone, PartialEq)]
    struct Transition {
        action: String,
        old: Option<Row>,
        new: Row,
    }

    /// Waves of events, each with at most one event a user, the marker last. A wave is read
    /// before the next is written, so every wave is one step of the job whatever its
    /// batching. The marker's score rises every wave, so every wave writes a row.
    fn waves() -> Vec<Vec<Event>> {
        let mut state = 5u64;
        let mut next = |m: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % m
        };
        (0..9)
            .map(|_| {
                let mut wave = Vec::new();
                for u in 0..10 {
                    if next(10) < 6 {
                        wave.push(Event {
                            u: format!("u{u}"),
                            page: format!("/p{}", next(4)),
                            v: [0, 0, 3, 1, -2, 5, -1, 4, 2][next(9) as usize],
                        });
                    }
                }
                wave.push(Event {
                    u: MARKER.to_string(),
                    page: "/p0".to_string(),
                    v: 1,
                });
                wave
            })
            .collect()
    }

    /// The job as an independent model runs it, wave by wave.
    #[derive(Default)]
    struct Model {
        scores: BTreeMap<String, i64>,
        uses: BTreeMap<String, BTreeMap<String, i64>>,
        /// The profile each user last sent to the MERGE (None once they left the result).
        sent: BTreeMap<String, Option<Row>>,
        /// The snapshot table.
        table: BTreeMap<String, Row>,
        transitions: BTreeMap<String, Vec<Transition>>,
        /// How often each case happened.
        creates: usize,
        updates: usize,
        unchanged: usize,
        left: usize,
        returned: usize,
    }

    impl Model {
        fn wave(&mut self, wave: &[Event]) {
            let mut touched = std::collections::BTreeSet::new();
            for e in wave {
                *self.scores.entry(e.u.clone()).or_default() += e.v;
                *self
                    .uses
                    .entry(e.u.clone())
                    .or_default()
                    .entry(e.page.clone())
                    .or_default() += 1;
                touched.insert(e.u.clone());
            }
            for u in touched {
                let score = self.scores[&u];
                let current = (score < LIMIT).then(|| {
                    let mut pages: Vec<_> = self.uses[&u].iter().collect();
                    pages.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
                    (
                        score,
                        pages.iter().take(2).map(|p| p.0.as_str()).collect::<Vec<_>>().join(","),
                    )
                });
                let before = self.sent.insert(u.clone(), current.clone()).flatten();
                let Some(row) = current else {
                    self.left += usize::from(before.is_some());
                    continue;
                };
                if before.as_ref() == Some(&row) {
                    self.unchanged += 1;
                    continue;
                }
                let old = self.table.insert(u.clone(), row.clone());
                self.returned += usize::from(before.is_none() && old.is_some());
                let action = if old.is_none() { "create" } else { "update" };
                *(if old.is_none() {
                    &mut self.creates
                } else {
                    &mut self.updates
                }) += 1;
                self.transitions.entry(u).or_default().push(Transition {
                    action: action.to_string(),
                    old,
                    new: row,
                });
            }
        }
    }

    fn job(input: &str, output: &str) -> String {
        let b = broker();
        format!(
            "CREATE TABLE events (u STRING NOT NULL, page STRING NOT NULL, v BIGINT NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
             CREATE TABLE profile_updates (u STRING, action STRING, old_score BIGINT, old_top STRING,
                 new_score BIGINT, new_top STRING)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE STATE TABLE profile_snapshot (u STRING, score BIGINT, top_pages STRING, PRIMARY KEY (u));
             CREATE VIEW core AS SELECT u, SUM(v) AS score FROM events GROUP BY u HAVING SUM(v) < {LIMIT};
             CREATE VIEW page_counts AS SELECT u, page, COUNT(*) AS uses FROM events GROUP BY u, page;
             CREATE VIEW top_pages AS SELECT u, ARRAY_SLICE(ARRAY_AGG(page ORDER BY uses DESC, page), 1, 2) AS pages
               FROM page_counts GROUP BY u;
             CREATE VIEW profile_current AS
               SELECT c.u, c.score, COALESCE(ARRAY_TO_STRING(p.pages, ','), '') AS top_pages
               FROM core c LEFT JOIN top_pages p ON p.u = c.u;
             CREATE VIEW applied AS MERGE INTO profile_snapshot AS previous
               USING profile_current AS next_profile
               ON previous.u = next_profile.u
               WHEN MATCHED THEN UPDATE SET score = next_profile.score, top_pages = next_profile.top_pages
               WHEN NOT MATCHED THEN INSERT (u, score, top_pages)
                 VALUES (next_profile.u, next_profile.score, next_profile.top_pages)
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO profile_updates
               SELECT r.source.u, CASE r.action WHEN 'insert' THEN 'create' ELSE 'update' END,
                 r.old.score, r.old.top_pages, r.new.score, r.new.top_pages
               FROM applied r;"
        )
    }

    async fn produce(client: &Client, input: &str, wave: &[Event]) {
        let values: Vec<_> = wave
            .iter()
            .map(|e| serde_json::json!({"u": e.u, "page": e.page, "v": e.v}))
            .collect();
        produce_json(client, input, &values).await;
    }

    /// The rows the sink holds, per user, in order.
    async fn written(client: &Client, output: &str) -> BTreeMap<String, Vec<Transition>> {
        let mut out: BTreeMap<String, Vec<Transition>> = BTreeMap::new();
        for row in read_all(client, output).await {
            let pair = |score: &str, top: &str| Some((row[score].as_i64()?, row[top].as_str()?.to_string()));
            out.entry(row["u"].as_str().unwrap().to_string())
                .or_default()
                .push(Transition {
                    action: row["action"].as_str().unwrap().to_string(),
                    old: pair("old_score", "old_top"),
                    new: pair("new_score", "new_top").expect("a row always has a new profile"),
                });
        }
        out
    }

    /// Wait until the sink holds `rows` rows for the marker, which every wave writes one of.
    async fn until_marker(client: &Client, output: &str, rows: usize) {
        for _ in 0..600 {
            if written(client, output).await.get(MARKER).map_or(0, Vec::len) >= rows {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the marker never reached {rows} rows");
    }

    /// The snapshot table in the state directory of a job that has stopped.
    fn snapshot(dir: &std::path::Path) -> BTreeMap<String, Row> {
        use datafusion::arrow::datatypes::DataType;
        let store = StateStore::open(dir).unwrap();
        store
            .scan("profile_snapshot")
            .unwrap()
            .into_iter()
            .map(|(_, row)| {
                let row = state::decode(&row, &[DataType::Utf8, DataType::Int64, DataType::Utf8]).unwrap();
                let text = |i: usize| row[i].to_string();
                (text(0), (text(1).parse().unwrap(), text(2)))
            })
            .collect()
    }

    async fn start_on(
        script: &str,
        dir: &std::path::Path,
        cores: usize,
        interval_ms: u64,
        cache: usize,
    ) -> (
        tokio::sync::watch::Sender<bool>,
        tokio::task::JoinHandle<koral::Result<koral::JobReport>>,
    ) {
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(script).await.unwrap();
        let mut config = config(dir, interval_ms);
        config.cores = cores;
        config.group_cache = cache;
        let running = tokio::spawn(async move { koral::run(plan, &config, stopped).await });
        (stop, running)
    }

    async fn start(
        script: &str,
        dir: &std::path::Path,
        interval_ms: u64,
        cache: usize,
    ) -> (
        tokio::sync::watch::Sender<bool>,
        tokio::task::JoinHandle<koral::Result<koral::JobReport>>,
    ) {
        start_on(script, dir, crate::kafka::test_cores(), interval_ms, cache).await
    }

    /// Wait until every row the model reaches after a wave has reached the sink: through
    /// the join's re-keying steps a wave is over when every profile it changes is at its row.
    async fn until_table(client: &Client, output: &str, table: &BTreeMap<String, Row>) {
        let mut rows = BTreeMap::new();
        for _ in 0..600 {
            rows = written(client, output).await;
            if table
                .iter()
                .all(|(u, row)| rows.get(u).and_then(|rows| rows.last()).is_some_and(|t| &t.new == row))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let mut diffs = Vec::new();
        for (u, row) in table {
            let got = rows.get(u).map(|r| r.last().map(|t| (&t.action, &t.new)));
            if got.and_then(|g| g.map(|g| g.1)) != Some(row) {
                diffs.push(format!("{u}: want {row:?}, got {got:?}, all {:?}", rows.get(u)));
            }
        }
        panic!("the sink did not reach the wave's rows: {}", diffs.join("; "));
    }

    /// The model after every wave, with every case this test is about.
    fn model(waves: &[Vec<Event>]) -> Model {
        let mut model = Model::default();
        for wave in waves {
            model.wave(wave);
        }
        assert!(model.creates >= 8, "creates: {}", model.creates);
        assert!(model.updates >= 20, "updates: {}", model.updates);
        assert!(model.unchanged >= 1, "no event leaves a row as it was");
        assert!(model.left >= 1, "no user leaves the result");
        assert!(model.returned >= 1, "no user leaves and returns");
        // The sequences below are compared once replays are removed, which is exact only
        // if a user never makes the same change twice.
        for (u, transitions) in &model.transitions {
            for (i, t) in transitions.iter().enumerate() {
                assert!(!transitions[..i].contains(t), "{u} repeats {t:?}");
            }
        }
        model
    }

    /// Each user's rows with a replayed row (one already seen for the user) left out.
    fn without_replays(written: BTreeMap<String, Vec<Transition>>) -> BTreeMap<String, Vec<Transition>> {
        written
            .into_iter()
            .map(|(u, rows)| {
                let mut seen: Vec<Transition> = Vec::new();
                for row in rows {
                    if !seen.contains(&row) {
                        seen.push(row);
                    }
                }
                (u, seen)
            })
            .collect()
    }

    #[tokio::test]
    async fn the_snapshot_and_its_creates_and_updates_match_the_model() {
        let waves = waves();
        let model = model(&waves);
        // With the default cache, and with none: every group is read back from the store.
        for cache in [koral::group::CACHE_GROUPS, 0] {
            let client = Client::new(&broker());
            let (input, output) = (topic("events"), topic("profile-updates"));
            create_topic(&input, 1).await;
            create_topic(&output, 1).await;
            let dir = tempfile::tempdir().unwrap();
            let (stop, running) = start(&job(&input, &output), dir.path(), 300, cache).await;
            for (w, wave) in waves.iter().enumerate() {
                produce(&client, &input, wave).await;
                until_marker(&client, &output, w + 1).await;
            }
            stop.send(true).unwrap();
            running.await.unwrap().unwrap();
            let rows = written(&client, &output).await;
            assert_eq!(rows, model.transitions, "cache {cache}");
            assert_eq!(snapshot(dir.path()), model.table, "cache {cache}");
        }
    }

    /// Delivery is at-least-once: rows written after the last checkpoint are written again
    /// by the restart, with the same action, and the snapshot and each user's changes end
    /// as the model has them.
    #[tokio::test]
    async fn the_snapshot_and_its_changes_match_the_model_across_a_crash() {
        let waves = waves();
        let model = model(&waves);
        // With the default cache only: a run with no cache checkpoints whenever it holds a
        // group, so the run that dies would have checkpointed its fifth wave and nothing
        // would be replayed. (No cache with restarts is covered in the tests above.)
        let cache = koral::group::CACHE_GROUPS;
        {
            let client = Client::new(&broker());
            let (input, output) = (topic("events"), topic("profile-updates"));
            create_topic(&input, 1).await;
            create_topic(&output, 1).await;
            let dir = tempfile::tempdir().unwrap();
            let script = job(&input, &output);

            // Four waves, then a clean stop with a checkpoint.
            let (stop, running) = start(&script, dir.path(), 300, cache).await;
            for (w, wave) in waves[..4].iter().enumerate() {
                produce(&client, &input, wave).await;
                until_marker(&client, &output, w + 1).await;
            }
            stop.send(true).unwrap();
            running.await.unwrap().unwrap();

            // The fifth is written by a run that never checkpoints, which then dies.
            let (_stop, running) = start(&script, dir.path(), 3_600_000, cache).await;
            produce(&client, &input, &waves[4]).await;
            until_marker(&client, &output, 5).await;
            running.abort();
            let _ = running.await;

            // The restart reads the fifth again, writing the marker's row once more
            // (the marker's sixth), then the rest, a wave at a time. The next wave waits
            // for the replayed row, so it is read after the fifth.
            let (stop, running) = start(&script, dir.path(), 300, cache).await;
            until_marker(&client, &output, 6).await;
            for (w, wave) in waves[5..].iter().enumerate() {
                produce(&client, &input, wave).await;
                until_marker(&client, &output, 7 + w).await;
            }
            stop.send(true).unwrap();
            running.await.unwrap().unwrap();

            let rows = written(&client, &output).await;
            assert_eq!(rows[MARKER].len(), waves.len() + 1, "only the fifth wave is replayed");
            assert_eq!(without_replays(rows), model.transitions, "cache {cache}");
            assert_eq!(snapshot(dir.path()), model.table, "cache {cache}");
        }
    }
    /// The profile shape at one and four cores: the join's page_counts side runs in the
    /// join stage by the coarsened join key, so a user's leave and page change from one
    /// wave reach the join together and the MERGE target equals the model's.
    #[tokio::test]
    async fn the_profile_snapshot_and_last_rows_match_the_model_at_one_and_four_cores() {
        let waves = waves();
        let model = model(&waves);
        for cores in [1, 4] {
            let client = Client::new(&broker());
            let (input, output) = (topic("events"), topic("profile-updates"));
            create_topic(&input, 1).await;
            create_topic(&output, 1).await;
            let dir = tempfile::tempdir().unwrap();
            let (stop, running) = start_on(&job(&input, &output), dir.path(), cores, 300, 0).await;
            let mut partial = Model::default();
            for wave in waves.iter() {
                produce(&client, &input, wave).await;
                partial.wave(wave);
                until_table(&client, &output, &partial.table).await;
            }
            stop.send(true).unwrap();
            running.await.unwrap().unwrap();
            let rows = written(&client, &output).await;
            assert_eq!(snapshot(dir.path()), model.table, "cores {cores}");
            for (u, transitions) in &model.transitions {
                let got = rows.get(u).unwrap_or_else(|| panic!("{u}: no row written"));
                assert_eq!(
                    got.last().expect("a transition").new,
                    transitions.last().expect("a transition").new,
                    "{u}: cores {cores}: the last row"
                );
            }
        }
    }
}

/// A job that merges a join of changing results into `snap`, whose `b` is NOT NULL.
/// `INSERT` and `UPDATE` write what `insert` and `update` say. `windowed` joins two
/// windowed totals of one source, so that one key has several due timers on each side.
fn not_null_job(windowed: bool, insert: &str, update: &str) -> String {
    let views = if windowed {
        "CREATE VIEW l AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, SUM(v) AS n FROM events GROUP BY k, w;
         CREATE VIEW r AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         CREATE VIEW ls AS SELECT k, SUM(n) AS a FROM l GROUP BY k;
         CREATE VIEW rs AS SELECT k, SUM(n) AS b FROM r GROUP BY k;"
    } else {
        "CREATE VIEW ls AS SELECT k, COUNT(*) AS a FROM events GROUP BY k;
         CREATE VIEW rs AS SELECT k, SUM(v) AS b FROM events WHERE v > 1 GROUP BY k;"
    };
    format!(
        "{SOURCE}
         CREATE TABLE out (action STRING) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE STATE TABLE snap (k STRING, a BIGINT, b BIGINT NOT NULL, PRIMARY KEY (k));
         {views}
         CREATE VIEW cur AS SELECT ls.k, ls.a, rs.b FROM ls LEFT JOIN rs ON rs.k = ls.k;
         CREATE VIEW applied AS MERGE INTO snap AS t USING cur AS s ON t.k = s.k
           WHEN MATCHED THEN UPDATE SET a = s.a, b = {update}
           WHEN NOT MATCHED THEN INSERT (k, a, b) VALUES (s.k, s.a, {insert})
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.action FROM applied r;"
    )
}

/// The job must be refused before it runs. Were it accepted, `batches` (in chunks of one
/// timer where `split`) show what the missing side then does to it.
async fn assert_missing_side_refused(script: &str, split: bool, batches: &[&[(&str, i64, i64)]]) {
    match pipeline(script).await {
        Err(e) => {
            let message = format!("{e:#}");
            assert!(message.contains("column b of snap is NOT NULL"), "{message}");
        }
        Ok(mut pipeline) => {
            if split {
                pipeline.set_chunk_keys(1);
            }
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            for batch in batches {
                if let Err(e) = pipeline.process(rows(batch), &mut store) {
                    panic!("accepted, and then: {e:#}");
                }
                if split && let Err(e) = crate::windows::try_advance(&mut pipeline, i64::MAX, &mut store) {
                    panic!("accepted, and then: {e:#}");
                }
            }
            panic!("accepted, and ran without the NULL");
        }
    }
}

#[tokio::test]
async fn a_merge_that_inserts_a_missing_side_s_null_is_refused() {
    let script = not_null_job(false, "s.b", "0");
    assert_missing_side_refused(&script, false, &[&[("a", 1, MIN)]]).await;
}

#[tokio::test]
async fn a_merge_that_updates_to_a_missing_side_s_null_is_refused() {
    let script = not_null_job(false, "0", "s.b");
    assert_missing_side_refused(&script, false, &[&[("a", 1, MIN)], &[("a", 1, 2 * MIN)]]).await;
}

/// Every key is on both sides, but its timers are split between chunks.
#[tokio::test]
async fn a_merge_that_inserts_a_split_key_s_missing_side_is_refused() {
    let script = not_null_job(true, "s.b", "0");
    assert_missing_side_refused(&script, true, &[&[("a", 1, 1000), ("a", 1, 2000), ("a", 1, 3000)]]).await;
}

#[tokio::test]
async fn a_merge_that_updates_to_a_split_key_s_missing_side_is_refused() {
    let script = not_null_job(true, "0", "s.b");
    assert_missing_side_refused(&script, true, &[&[("a", 1, 1000), ("a", 1, 2000), ("a", 1, 3000)]]).await;
}

/// Three sides of one key, merged into `snap`, whose `b` is NOT NULL and `a` is not:
/// `ls` is each key's count, `rs` its sum of values above 1 as `b`, `ts` its count of
/// values above 2 as `c`. `join` joins the others to `ls`; `clauses` are the MERGE's.
fn guarded_job(join: &str, clauses: &str) -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (action STRING) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE STATE TABLE snap (k STRING, a BIGINT, b BIGINT NOT NULL, PRIMARY KEY (k));
         CREATE VIEW ls AS SELECT k, COUNT(*) AS a FROM events GROUP BY k;
         CREATE VIEW rs AS SELECT k, SUM(v) AS b FROM events WHERE v > 1 GROUP BY k;
         CREATE VIEW ts AS SELECT k, COUNT(*) AS c FROM events WHERE v > 2 GROUP BY k;
         CREATE VIEW cur AS SELECT ls.k, ls.a, rs.b, ts.c FROM ls {join} rs ON rs.k = ls.k {join} ts ON ts.k = ls.k;
         CREATE VIEW applied AS MERGE INTO snap AS t USING cur AS s ON t.k = s.k
           {clauses}
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.action FROM applied r;"
    )
}

const INSERT_ZERO: &str = "WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, 0)";

/// Events whose rows reach each side's absence, its arrival, and an update of each.
const ARRIVALS: &[&[(&str, i64, i64)]] = &[
    &[("a", 1, MIN), ("b", 5, MIN)],
    &[("a", 1, 2 * MIN), ("b", 1, 2 * MIN)],
    &[("a", 2, 3 * MIN)],
    &[("a", 4, 4 * MIN), ("c", 3, 4 * MIN)],
];

#[tokio::test]
async fn a_merge_clause_that_cannot_write_a_missing_side_s_null_is_accepted_and_runs() {
    let cases = [
        // A clause that writes nothing while the side is missing.
        "WHEN NOT MATCHED AND s.b IS NOT NULL THEN INSERT (k, b) VALUES (s.k, s.b)".to_string(),
        format!("WHEN MATCHED AND s.b IS NOT NULL THEN UPDATE SET b = s.b {INSERT_ZERO}"),
        format!("WHEN MATCHED AND s.b > 0 THEN UPDATE SET b = s.b {INSERT_ZERO}"),
        format!("WHEN MATCHED AND s.b IS NULL THEN DO NOTHING WHEN MATCHED THEN UPDATE SET b = s.b {INSERT_ZERO}"),
        format!("WHEN MATCHED AND s.b IS NULL THEN DELETE WHEN MATCHED THEN UPDATE SET b = s.b {INSERT_ZERO}"),
        "WHEN NOT MATCHED AND s.b IS NULL THEN DO NOTHING WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, s.b)"
            .to_string(),
        // Values that hold one.
        format!("WHEN MATCHED THEN UPDATE SET b = COALESCE(s.b, t.b) {INSERT_ZERO}"),
        "WHEN MATCHED THEN UPDATE SET b = COALESCE(s.b, 0)
         WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, COALESCE(s.b, s.c, s.a))"
            .to_string(),
        // A column that allows NULL, the first side's, and one an UPDATE leaves alone.
        format!("WHEN MATCHED THEN UPDATE SET a = s.b, b = s.a {INSERT_ZERO}"),
        format!("WHEN MATCHED THEN UPDATE SET a = s.c {INSERT_ZERO}"),
        // The last assignment of a column is the one written.
        format!("WHEN MATCHED THEN UPDATE SET b = s.b, b = 0 {INSERT_ZERO}"),
        "WHEN NOT MATCHED THEN INSERT (k, b, b) VALUES (s.k, s.b, 0)".to_string(),
        // One part of a condition is enough to rule the NULL out.
        format!("WHEN MATCHED AND s.b > 0 AND t.a > 0 THEN UPDATE SET b = s.b {INSERT_ZERO}"),
        "WHEN NOT MATCHED AND s.a > 0 AND s.b > 0 AND s.c > 0 THEN INSERT (k, b) VALUES (s.k, s.b + s.c)".to_string(),
        // The default a refusal offers where only a condition leads to the NULL.
        format!(
            "WHEN MATCHED AND s.b IS NOT NULL THEN DO NOTHING
             WHEN MATCHED THEN UPDATE SET b = COALESCE(t.a, 0) {INSERT_ZERO}"
        ),
    ];
    for clauses in cases {
        let script = guarded_job("LEFT JOIN", &clauses);
        let mut pipeline = pipeline(&script)
            .await
            .unwrap_or_else(|e| panic!("refused: {clauses}\n=> {e:#}"));
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        for batch in ARRIVALS {
            pipeline
                .process(rows(batch), &mut store)
                .unwrap_or_else(|e| panic!("{clauses}\n=> {e:#}"));
        }
    }
}

/// Accepted MERGEs over a key whose due timers are split between chunks, so that the join
/// sees one side alone.
#[tokio::test]
async fn an_accepted_merge_runs_over_a_key_split_between_chunks() {
    for (insert, update) in [("0", "COALESCE(s.b, t.b)"), ("COALESCE(s.b, 0)", "COALESCE(s.b, 0)")] {
        let mut pipeline = pipeline(&not_null_job(true, insert, update)).await.unwrap();
        pipeline.set_chunk_keys(1);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let batch = [("a", 1, 1000), ("a", 1, 2000), ("a", 1, 3000)];
        let mut out = text(&pipeline.process(rows(&batch), &mut store).unwrap());
        out.extend(crate::windows::advance(&mut pipeline, i64::MAX, &mut store));
        // One insert, and an update for each later row of the join that differs.
        assert_eq!(
            out,
            ["insert", "update", "update", "update", "update", "update"],
            "{update}"
        );
    }
}

#[tokio::test]
async fn an_inner_join_merges_each_side_s_value() {
    let clauses = "WHEN MATCHED THEN UPDATE SET b = s.b WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, s.c)";
    let mut pipeline = pipeline(&guarded_job("INNER JOIN", clauses)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    for batch in ARRIVALS {
        pipeline.process(rows(batch), &mut store).unwrap();
    }
}

#[tokio::test]
async fn a_merge_clause_that_would_write_a_missing_side_s_null_is_refused() {
    for (clauses, expected) in [
        // The clauses the other way round: the first takes every matched row.
        (
            format!("WHEN MATCHED THEN UPDATE SET b = s.b WHEN MATCHED AND s.b IS NULL THEN DO NOTHING {INSERT_ZERO}"),
            "WHEN clause 1 (WHEN MATCHED ... THEN UPDATE) would write NULL to it while rs has no row",
        ),
        // The last assignment of a column is the one written.
        (
            format!("WHEN MATCHED THEN UPDATE SET b = 0, b = s.b {INSERT_ZERO}"),
            "while rs has no row",
        ),
        (
            "WHEN NOT MATCHED THEN INSERT (k, b, b) VALUES (s.k, 0, s.b)".to_string(),
            "while rs has no row",
        ),
        // No part of the condition rules out the missing side.
        (
            "WHEN NOT MATCHED AND s.a > 0 AND s.c > 0 THEN INSERT (k, b) VALUES (s.k, s.b)".to_string(),
            "while rs has no row",
        ),
        // A guard on one side does not cover another's value.
        (
            format!("WHEN MATCHED AND s.c IS NOT NULL THEN UPDATE SET b = s.b {INSERT_ZERO}"),
            "while rs has no row",
        ),
        (
            "WHEN NOT MATCHED AND s.b IS NOT NULL THEN INSERT (k, b) VALUES (s.k, s.c)".to_string(),
            "while ts has no row",
        ),
        // Nothing is stored for an INSERT to keep.
        (
            "WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, COALESCE(s.b, t.b))".to_string(),
            "WHEN clause 1 (WHEN NOT MATCHED ... THEN INSERT)",
        ),
        // A stored column that allows NULL may hold one.
        (
            format!("WHEN MATCHED THEN UPDATE SET b = COALESCE(s.b, t.a) {INSERT_ZERO}"),
            "while rs has no row",
        ),
        // The condition leads to a NULL that the value does not read.
        (
            format!("WHEN MATCHED AND s.b IS NULL THEN UPDATE SET b = NULL {INSERT_ZERO}"),
            "give the value a constant default, for example COALESCE(<the new value>, <constant>)",
        ),
        (
            format!(
                "WHEN MATCHED AND s.b IS NOT NULL THEN DO NOTHING WHEN MATCHED THEN UPDATE SET b = t.a {INSERT_ZERO}"
            ),
            "give the value a constant default",
        ),
        // A later clause is at fault, past one that is safe.
        (
            format!(
                "WHEN MATCHED AND s.a > 1 THEN UPDATE SET b = COALESCE(s.b, 0)
                 WHEN MATCHED THEN UPDATE SET b = s.b + 1 {INSERT_ZERO}"
            ),
            "WHEN clause 2 (WHEN MATCHED ... THEN UPDATE)",
        ),
        (
            "WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, COALESCE(s.b, s.c))".to_string(),
            // A SUM may be NULL where the absence leads to it, so `ts` alone does it.
            "while ts has no row",
        ),
    ] {
        let script = guarded_job("LEFT JOIN", &clauses);
        let message = refusal(&script).await;
        assert!(
            message.contains("MERGE view applied: column b of snap is NOT NULL"),
            "{message}"
        );
        assert!(message.contains(expected), "{clauses}\n=> {message}");
    }
}

/// The column a source with event time carries for `EVENT_TIMESTAMP()` can be typed by
/// name: the refusal of a clause that reads it is still a message.
#[tokio::test]
async fn a_refused_merge_that_names_the_event_time_column_is_an_error() {
    let message = refusal(&guarded_job(
        "LEFT JOIN",
        "WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, COALESCE(__koral_event_time, s.b))",
    ))
    .await;
    assert!(message.contains("column b of snap is NOT NULL"), "{message}");
}

/// The ways out are those that fit the clause at fault.
#[tokio::test]
async fn a_refused_merge_names_the_ways_out() {
    let update = refusal(&guarded_job(
        "LEFT JOIN",
        &format!("WHEN MATCHED THEN UPDATE SET b = s.b {INSERT_ZERO}"),
    ))
    .await;
    for part in [
        "Use INNER JOIN",
        "COALESCE(s.b, <value>)",
        "keep the stored value with COALESCE(<the new value>, t.b)",
        "add AND s.b IS NOT NULL to that clause's condition",
        "drop NOT NULL from b of snap",
        "needs a new --state-dir",
    ] {
        assert!(update.contains(part), "{part}: {update}");
    }
    let insert = refusal(&guarded_job(
        "LEFT JOIN",
        "WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, s.b)",
    ))
    .await;
    assert!(insert.contains("COALESCE(s.b, <value>)"), "{insert}");
    assert!(!insert.contains("stored value"), "{insert}");
    // Where only a condition leads to the NULL, the value reads no missing column to name.
    let led = refusal(&guarded_job(
        "LEFT JOIN",
        &format!("WHEN MATCHED AND s.b IS NULL THEN UPDATE SET b = NULL {INSERT_ZERO}"),
    ))
    .await;
    assert!(led.contains("Use INNER JOIN"), "{led}");
    assert!(!led.contains("IS NOT NULL to that"), "{led}");
    // A function Koral knows nothing about needs its default around the whole of it.
    let function = refusal(&guarded_job(
        "LEFT JOIN",
        "WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, array_element(make_array(s.a), COALESCE(s.b, 9)))",
    ))
    .await;
    assert!(function.contains("COALESCE(array_element(...), <value>)"), "{function}");
    // A side's key column has the first side's to stand for it.
    let key = refusal(
        &guarded_job(
            "LEFT JOIN",
            "WHEN NOT MATCHED THEN INSERT (k, b) VALUES (s.k, CHARACTER_LENGTH(s.rk))",
        )
        .replace("ls.a, rs.b,", "ls.a, rs.k AS rk, rs.b,"),
    )
    .await;
    assert!(key.contains("rs.k is the join key: select ls.k instead."), "{key}");
}

/// An INSERT that leaves a NOT NULL column out writes NULL to it whatever the sides hold:
/// that is the running job's check to find, as before.
#[tokio::test]
async fn a_column_an_insert_leaves_out_is_not_a_missing_side_s() {
    for condition in ["s.b IS NULL", "s.b IS NOT NULL"] {
        let clauses = format!("WHEN NOT MATCHED AND {condition} THEN INSERT (k, a) VALUES (s.k, s.a)");
        let mut pipeline = pipeline(&guarded_job("LEFT JOIN", &clauses)).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let error = pipeline
            .process(rows(&[("a", 1, MIN), ("b", 5, MIN)]), &mut store)
            .err()
            .map(|e| format!("{e:#}"));
        assert_eq!(
            error.as_deref(),
            Some("MERGE view applied: column b of snap is NOT NULL"),
            "{condition}"
        );
    }
}

/// The job of the ticket, run against the broker.
mod not_null {
    use crate::join::not_null::{EVENTS, RUNS, input, run};
    use crate::kafka::{broker, config, create_topic, read_all, topic};
    use koral::kafka::Client;

    /// Merge the join of two windowed totals into `snap` and write what the MERGE returns.
    fn job(input: &str, output: &str, join: &str, not_null: &str, clauses: &str) -> String {
        let b = broker();
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts - INTERVAL '30' DAY)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             CREATE TABLE out (k STRING, a BIGINT, b BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE STATE TABLE snap (k STRING, a BIGINT, b BIGINT{not_null}, PRIMARY KEY (k));
             CREATE VIEW l AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, SUM(v) AS n FROM events GROUP BY k, w;
             CREATE VIEW r AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
             CREATE VIEW ls AS SELECT k, SUM(n) AS a FROM l GROUP BY k;
             CREATE VIEW rs AS SELECT k, SUM(n) AS b FROM r GROUP BY k;
             CREATE VIEW cur AS SELECT ls.k, ls.a, rs.b FROM ls {join} rs ON rs.k = ls.k;
             CREATE VIEW applied AS MERGE INTO snap AS t USING cur AS s ON t.k = s.k
               {clauses}
               RETURNING source AS source, old AS old, new AS new, action AS action;
             INSERT INTO out SELECT r.new.k, r.new.a, r.new.b FROM applied r WHERE r.action <> 'none';"
        )
    }

    const PLAIN: &str = "WHEN MATCHED THEN UPDATE SET a = s.a, b = s.b
        WHEN NOT MATCHED THEN INSERT (k, a, b) VALUES (s.k, s.a, s.b)";

    #[tokio::test(flavor = "multi_thread")]
    async fn the_merge_of_a_left_join_is_refused_before_the_job_starts() {
        let client = Client::new(&broker());
        let input = input(&client, "merge-not-null-in").await;
        let out = topic("merge-not-null-refused");
        create_topic(&out, 1).await;
        for (clauses, clause) in [
            (PLAIN, "WHEN clause 1 (WHEN MATCHED ... THEN UPDATE)"),
            (
                "WHEN NOT MATCHED THEN INSERT (k, a, b) VALUES (s.k, s.a, s.b)",
                "WHEN clause 1 (WHEN NOT MATCHED ... THEN INSERT)",
            ),
        ] {
            let script = job(&input, &out, "LEFT JOIN", " NOT NULL", clauses);
            let error = format!("{:#}", run(&script).await.expect_err("refused"));
            for part in [
                "column b of snap is NOT NULL",
                clause,
                "while rs has no row",
                "INNER JOIN",
            ] {
                assert!(error.contains(part), "{part}: {error}");
            }
        }
        assert!(read_all(&client, &out).await.is_empty());
    }

    /// Dropping NOT NULL from a state table's column, which the message offers, changes
    /// what was stored.
    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_not_null_from_a_stored_state_table_needs_a_new_state_directory() {
        let client = Client::new(&broker());
        let input = input(&client, "merge-not-null-in").await;
        let out = topic("merge-not-null-dropped");
        create_topic(&out, 1).await;
        let dir = tempfile::tempdir().unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let inner = |not_null| job(&input, &out, "INNER JOIN", not_null, PLAIN);
        let first = koral::plan(&inner(" NOT NULL")).await.unwrap();
        koral::run(first, &config(dir.path(), 100), stopped.clone())
            .await
            .unwrap();
        let changed = koral::plan(&inner("")).await.unwrap();
        let error = koral::run(changed, &config(dir.path(), 100), stopped)
            .await
            .expect_err("refused");
        let error = format!("{error:#}");
        assert!(error.contains("needs a new state directory"), "{error}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_accepted_merges_run_whichever_side_arrives_first() {
        let client = Client::new(&broker());
        let input = input(&client, "merge-not-null-in").await;
        for (name, join, not_null, clauses) in [
            ("inner", "INNER JOIN", " NOT NULL", PLAIN),
            (
                "coalesce",
                "LEFT JOIN",
                " NOT NULL",
                "WHEN MATCHED THEN UPDATE SET a = s.a, b = COALESCE(s.b, t.b)
                 WHEN NOT MATCHED THEN INSERT (k, a, b) VALUES (s.k, s.a, COALESCE(s.b, 0))",
            ),
            (
                "condition",
                "LEFT JOIN",
                " NOT NULL",
                "WHEN MATCHED AND s.b IS NOT NULL THEN UPDATE SET a = s.a, b = s.b
                 WHEN NOT MATCHED AND s.b IS NOT NULL THEN INSERT (k, a, b) VALUES (s.k, s.a, s.b)",
            ),
            ("nullable", "LEFT JOIN", "", PLAIN),
        ] {
            for i in 0..RUNS {
                let out = topic(&format!("merge-not-null-{name}"));
                create_topic(&out, 1).await;
                run(&job(&input, &out, join, not_null, clauses))
                    .await
                    .unwrap_or_else(|e| panic!("{name}, run {i}: {e:#}"));
                let last = read_all(&client, &out).await.pop().expect("a row");
                assert_eq!(
                    last,
                    serde_json::json!({"k": "only", "a": EVENTS, "b": EVENTS}),
                    "{name}, run {i}"
                );
            }
        }
    }
}
