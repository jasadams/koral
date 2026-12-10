//! Joins of continuously updated results on their shared key, run directly on rows
//! (no broker).

use crate::windows::{MIN, SOURCE, pipeline, rows, text};
use koral::pipeline::Changes;
use koral::state::StateStore;
use std::collections::BTreeMap;

const DAY: i64 = 24 * 60 * MIN;
/// 2026-12-10 00:00 UTC.
const D0: i64 = 1_796_860_800_000;

const OUT: &str = "CREATE TABLE out (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";

/// `core` leaves the result once a key has four events; `sums` holds the keys whose
/// values above 1 add up to less than 100.
fn script(join: &str) -> String {
    format!(
        "{SOURCE}{OUT}
         CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k HAVING COUNT(*) < 4;
         CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events WHERE v > 1 GROUP BY k HAVING SUM(v) < 100;
         INSERT INTO out SELECT c.k, c.n, s.total FROM core c {join} sums s ON s.k = c.k;"
    )
}

/// What a sink holds after `changes`: each key's latest row, a deleted key gone. Rows
/// are text, columns joined by '|', the key first.
fn apply(sink: &mut BTreeMap<String, String>, changes: &[Changes]) {
    for row in text(changes) {
        match row.strip_prefix('-') {
            Some(deleted) => {
                sink.remove(deleted.split('|').next().unwrap());
            }
            None => {
                sink.insert(row.split('|').next().unwrap().to_string(), row);
            }
        }
    }
}

#[tokio::test]
async fn a_left_join_follows_each_side_and_an_inner_join_needs_both() {
    for inner in [false, true] {
        let mut pipeline = pipeline(&script(if inner { "INNER JOIN" } else { "LEFT JOIN" }))
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut step = |batch: &[(&str, i64, i64)]| text(&pipeline.process(rows(batch), &mut store).unwrap());
        // a is on the left only (its value is not above 1); b is on both sides.
        let out = step(&[("a", 1, MIN), ("b", 5, MIN), ("b", 7, 2 * MIN)]);
        assert_eq!(
            out,
            if inner {
                vec!["b|2|12"]
            } else {
                vec!["a|1|NULL", "b|2|12"]
            }
        );
        // The right side appears for a.
        assert_eq!(step(&[("a", 4, 3 * MIN)]), ["a|2|4"]);
        // a's row changes on both sides.
        assert_eq!(step(&[("a", 6, 4 * MIN)]), ["a|3|10"]);
        // a's core row leaves (four events): a delete either way. b's sum leaves the
        // right side (100 or more): NULLs on a LEFT join, a delete on an INNER join.
        let out = step(&[("a", 1, 5 * MIN), ("b", 90, 5 * MIN)]);
        assert_eq!(
            out,
            if inner {
                vec!["-a|NULL|10", "-b|3|NULL"]
            } else {
                vec!["-a|NULL|10", "b|3|NULL"]
            },
            "inner: {inner}"
        );
        // b's sum is back under 100 only if it could fall, which it cannot: it stays out.
        assert!(step(&[("c", 1, 6 * MIN)]).len() == usize::from(!inner));
    }
}

#[tokio::test]
async fn a_right_side_that_leaves_and_returns_gives_nulls_and_then_its_row_again() {
    let mut pipeline = pipeline(&script("LEFT JOIN")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    assert_eq!(
        text(&pipeline.process(rows(&[("a", 60, MIN)]), &mut store).unwrap()),
        ["a|1|60"]
    );
    // 60 + 50 = 110: the right side leaves. The left side's row changed too.
    assert_eq!(
        text(&pipeline.process(rows(&[("a", 50, 2 * MIN)]), &mut store).unwrap()),
        ["a|2|NULL"]
    );
}

#[tokio::test]
async fn a_combined_row_the_sink_already_holds_is_not_written_again() {
    // Only the sum is selected, and core's count changes under it.
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
         CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events WHERE v > 1 GROUP BY k;
         INSERT INTO out SELECT c.k, s.total FROM core c LEFT JOIN sums s ON s.k = c.k;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    assert_eq!(
        text(&pipeline.process(rows(&[("a", 5, MIN)]), &mut store).unwrap()),
        ["a|5"]
    );
    // a's count changes, its sum does not: nothing to write.
    assert!(
        text(&pipeline.process(rows(&[("a", 1, 2 * MIN)]), &mut store).unwrap()).is_empty(),
        "an unchanged row is rewritten"
    );
    assert_eq!(
        text(&pipeline.process(rows(&[("a", 2, 3 * MIN)]), &mut store).unwrap()),
        ["a|7"]
    );
}

/// Three sides: a count, a sum that can leave, and a maximum.
fn three_sides(join: &str) -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, n BIGINT, total BIGINT, top BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k HAVING COUNT(*) < 32;
         CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events WHERE v > 3 GROUP BY k HAVING SUM(v) < 340;
         CREATE VIEW tops AS SELECT k, MAX(v) AS top FROM events WHERE v > 22 GROUP BY k;
         INSERT INTO out SELECT c.k, c.n, s.total, t.top FROM core c {join} sums s ON s.k = c.k
           {join} tops t ON t.k = c.k;"
    )
}

/// 360 events of 12 keys, in order of time.
fn events() -> Vec<(String, i64, i64)> {
    let mut state = 7u64;
    let mut next = |m: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % m
    };
    (0..360)
        .map(|i| (format!("k{}", next(12)), next(25) as i64, i * MIN))
        .collect()
}

/// The three-sided join of `events`, as an independent model computes it.
fn model(events: &[(String, i64, i64)], inner: bool) -> BTreeMap<String, String> {
    // (events, sum of values above 3, maximum above 22)
    let mut keys: BTreeMap<&str, (i64, Option<i64>, Option<i64>)> = BTreeMap::new();
    for (k, v, _) in events {
        let e = keys.entry(k).or_default();
        e.0 += 1;
        if *v > 3 {
            *e.1.get_or_insert(0) += v;
        }
        if *v > 22 {
            e.2 = Some(e.2.map_or(*v, |m| m.max(*v)));
        }
    }
    let show = |v: Option<i64>| v.map_or("NULL".to_string(), |v| v.to_string());
    keys.into_iter()
        .filter(|(_, (n, total, top))| *n < 32 && (!inner || (total.is_some_and(|t| t < 340) && top.is_some())))
        .map(|(k, (n, total, top))| {
            let total = total.filter(|t| *t < 340);
            (k.to_string(), format!("{k}|{n}|{}|{}", show(total), show(top)))
        })
        .collect()
}

/// Run `events` in batches of `size`, with every group read back from the store (a cache
/// of none) and, if `restart`, a new pipeline restored from a checkpoint after each batch.
async fn run(
    script: &str,
    events: &[(String, i64, i64)],
    size: usize,
    cache: usize,
    restart: bool,
) -> BTreeMap<String, String> {
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(script).await.unwrap();
    pipeline.set_group_cache(cache);
    let mut held = BTreeMap::new();
    for batch in events.chunks(size) {
        let batch: Vec<(&str, i64, i64)> = batch.iter().map(|(k, v, t)| (k.as_str(), *v, *t)).collect();
        apply(&mut held, &pipeline.process(rows(&batch), &mut store).unwrap());
        if restart {
            let meta = pipeline.snapshot(&mut store).unwrap();
            store.checkpoint(&Default::default(), &meta).unwrap();
            pipeline = crate::windows::pipeline(script).await.unwrap();
            pipeline.set_group_cache(cache);
            pipeline.restore(&store).unwrap();
        }
    }
    held
}

#[tokio::test]
async fn the_result_is_the_same_whatever_the_batching_cache_or_restarts() {
    let events = events();
    for (join, inner) in [("LEFT JOIN", false), ("INNER JOIN", true)] {
        let script = three_sides(join);
        let expected = model(&events, inner);
        // The model has every case: keys that leave on each side, and keys that stay.
        assert!(expected.len() >= 3 && expected.len() < 12, "{expected:?}");
        for (size, cache, restart) in [
            (1, koral::group::CACHE_GROUPS, false),
            (7, koral::group::CACHE_GROUPS, false),
            (360, koral::group::CACHE_GROUPS, false),
            (7, 0, false),
            (1, 3, false),
            (50, 0, true),
            (13, koral::group::CACHE_GROUPS, true),
        ] {
            assert_eq!(
                run(&script, &events, size, cache, restart).await,
                expected,
                "{join}, batches of {size}, cache {cache}, restarting: {restart}"
            );
        }
    }
}

#[tokio::test]
async fn rows_are_written_in_key_order_whatever_the_batching() {
    let script = three_sides("LEFT JOIN");
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = text(
        &pipeline
            .process(
                rows(&[("c", 1, MIN), ("a", 2, MIN), ("b", 3, MIN), ("a", 4, MIN)]),
                &mut store,
            )
            .unwrap(),
    );
    assert_eq!(out, ["a|2|4|NULL", "b|1|NULL|NULL", "c|1|NULL|NULL"]);
}

#[tokio::test]
async fn a_null_key_matches_nothing_on_the_other_sides() {
    let script = "CREATE TABLE events (k STRING, v BIGINT, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
         CREATE TABLE out (k STRING, n BIGINT, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
         CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events GROUP BY k;
         INSERT INTO out SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k;";
    let mut pipeline = pipeline(script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let batch = crate::windows::rows_with_null_key(&[(Some("a"), 1, MIN), (None, 5, MIN), (None, 6, 2 * MIN)]);
    // The NULL key's group exists on both sides, but `NULL = NULL` is not true.
    assert_eq!(
        text(&pipeline.process(batch, &mut store).unwrap()),
        // (A NULL key sorts first.)
        ["NULL|2|NULL", "a|1|1"]
    );
}

/// The day's count rolls over without a new event, and the join carries it.
#[tokio::test]
async fn calendar_maintenance_on_one_side_updates_the_combined_row() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, today BIGINT, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW core AS SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS today
           FROM events GROUP BY k;
         CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events GROUP BY k;
         INSERT INTO out SELECT c.k, c.today, s.total FROM core c LEFT JOIN sums s ON s.k = c.k;"
    );
    for cache in [koral::group::CACHE_GROUPS, 0] {
        let mut pipeline = pipeline(&script).await.unwrap();
        pipeline.set_group_cache(cache);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let out = pipeline
            .process(
                rows(&[("a", 1, D0 + MIN), ("a", 2, D0 + 2 * MIN), ("b", 5, D0 + 3 * MIN)]),
                &mut store,
            )
            .unwrap();
        assert_eq!(text(&out), ["a|2|3", "b|1|5"]);
        assert!(text(&pipeline.advance(D0 + 20 * MIN, &mut store).unwrap()).is_empty());
        // Past midnight, with no new event: today's count falls to 0 for both.
        assert_eq!(
            text(&pipeline.advance(D0 + DAY + MIN, &mut store).unwrap()),
            ["a|0|3", "b|0|5"]
        );
        // The other side changes later and the maintained side's row is current.
        let out = pipeline
            .process(rows(&[("a", 10, D0 + DAY + 2 * MIN)]), &mut store)
            .unwrap();
        assert_eq!(text(&out), ["a|1|13"]);
    }
}

async fn refusal(script: &str) -> String {
    match pipeline(script).await {
        Ok(_) => panic!("accepted:\n{script}"),
        Err(e) => format!("{e:#}"),
    }
}

#[tokio::test]
async fn what_a_join_of_changing_results_cannot_do_is_refused() {
    let views = "CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
         CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events GROUP BY k;
         CREATE VIEW pairs AS SELECT k, v, COUNT(*) AS n FROM events GROUP BY k, v;
         CREATE VIEW by_value AS SELECT v, COUNT(*) AS n FROM events GROUP BY v;
         CREATE VIEW small AS SELECT CAST(v AS INT) AS v, COUNT(*) AS n FROM events GROUP BY CAST(v AS INT);
         CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n FROM events GROUP BY k, w;";
    let other = "CREATE TABLE other (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = 'in2', 'format' = 'json');
         CREATE VIEW elsewhere AS SELECT k, SUM(v) AS total FROM other GROUP BY k;";
    let out = "CREATE TABLE out (k STRING, a BIGINT, b BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";
    let job = |query: &str| format!("{SOURCE}{other}{out}{views}INSERT INTO out {query};");
    for (query, expected) in [
        (
            "SELECT c.k, c.n, e.total FROM core c LEFT JOIN elsewhere e ON e.k = c.k",
            "the same source table",
        ),
        (
            "SELECT s.k, s.total, c.n FROM events e LEFT JOIN sums s ON s.k = e.k LEFT JOIN core c ON c.k = e.k",
            "not a continuously updated GROUP BY",
        ),
        (
            "SELECT c.k, c.n, s.n FROM core c LEFT JOIN sessions s ON s.k = c.k",
            "not a continuously updated GROUP BY",
        ),
        (
            "SELECT c.k, c.n, s.total FROM core c RIGHT JOIN sums s ON s.k = c.k",
            "LEFT or INNER",
        ),
        (
            "SELECT c.k, c.n, s.total FROM core c FULL JOIN sums s ON s.k = c.k",
            "LEFT or INNER",
        ),
        (
            "SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k AND s.total > c.n",
            "other conditions in ON",
        ),
        (
            "SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k OR s.total > c.n",
            "other conditions in ON",
        ),
        (
            "SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.total = c.n",
            "GROUP BY key columns of its sides",
        ),
        (
            "SELECT c.k, c.n, p.n FROM core c LEFT JOIN pairs p ON p.k = c.k",
            "GROUP BY keys but the first has 1",
        ),
        (
            "SELECT p.k, p.n, c.n FROM pairs p LEFT JOIN core c ON c.k = p.k",
            "GROUP BY keys but the first has 2",
        ),
        (
            "SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON UPPER(s.k) = UPPER(c.k)",
            "key columns directly",
        ),
        (
            "SELECT b.v, b.n, s.n FROM by_value b LEFT JOIN small s ON s.v = b.v",
            "key columns directly, and of identical types",
        ),
        (
            // A condition on both sides is part of the join's.
            "SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k WHERE c.n > s.total",
            "other conditions in ON",
        ),
        (
            "SELECT c.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k WHERE s.total IS NULL",
            "on the result of a join of changing results",
        ),
        (
            // Read from both sides, so it stays after the join.
            "SELECT c.k, c.n, CAST(CONCAT(EVENT_DATE(), c.k, s.k) AS BIGINT) FROM core c LEFT JOIN sums s ON s.k = c.k",
            "after a join of changing results",
        ),
        (
            // Alone it moves into the first side, where it is not kept current.
            "SELECT c.k, c.n, EVENT_TIMESTAMP() FROM core c LEFT JOIN sums s ON s.k = c.k",
            "EVENT_TIMESTAMP()",
        ),
        (
            "SELECT c.k, c.n, s.m FROM core c LEFT JOIN (SELECT s2.k, c2.n AS m FROM sums s2 LEFT JOIN core c2 ON c2.k = s2.k) s ON s.k = c.k",
            "inside a side",
        ),
        (
            "SELECT c.k, COUNT(*), SUM(s.total) FROM core c LEFT JOIN sums s ON s.k = c.k GROUP BY c.k",
            "GROUP BY over a join of changing results",
        ),
        (
            // The sink's key must be the join key.
            "SELECT s.k, c.n, s.total FROM core c LEFT JOIN sums s ON s.k = c.k",
            "PRIMARY KEY must be exactly the GROUP BY's keys",
        ),
    ] {
        let message = refusal(&job(query)).await;
        assert!(message.contains(expected), "{query}\n=> {message}");
    }
}
