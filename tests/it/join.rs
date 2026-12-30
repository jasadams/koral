//! Joins of continuously updated results on their shared key, run directly on rows
//! (no broker).

use crate::windows::{MIN, SOURCE, advance, pipeline, rows, text, try_advance};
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
        pipeline.set_mini_batch_enabled(true);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut step = |batch: &[(&str, i64, i64)]| text(&pipeline.process(rows(batch), &mut store).unwrap());
        // a is on the left only (its value is not above 1); b is on both sides.
        let out = step(&[("a", 1, MIN), ("b", 5, MIN), ("b", 7, 2 * MIN)]);
        assert_eq!(
            out,
            if inner {
                vec!["-a|1|NULL", "b|2|12"]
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
        // A new key that is on the left only: a row on a LEFT join, and the delete of a
        // key whose first result in the run is not in an INNER join's result.
        assert_eq!(
            step(&[("c", 1, 6 * MIN)]),
            if inner { vec!["-c|1|NULL"] } else { vec!["c|1|NULL"] },
            "inner: {inner}"
        );
    }
}

#[tokio::test]
async fn a_side_that_changes_twice_in_one_run_writes_the_change_each_time() {
    let mut pipeline = pipeline(&script("LEFT JOIN")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut step = |batch: &[(&str, i64, i64)]| text(&pipeline.process(rows(batch), &mut store).unwrap());
    assert_eq!(step(&[("a", 1, MIN)]), ["a|1|NULL"]);
    // The right side appears for a, changing its combined row once.
    assert_eq!(step(&[("a", 4, 2 * MIN)]), ["a|2|4"]);
    // The same side changes again in the same run: the second combined row is written.
    assert_eq!(step(&[("a", 6, 3 * MIN)]), ["a|3|10"]);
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
    pipeline.set_mini_batch_enabled(true);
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
    pipeline.set_mini_batch_enabled(true);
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
        pipeline.set_mini_batch_enabled(true);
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
        assert!(advance(&mut pipeline, D0 + 20 * MIN, &mut store).is_empty());
        // Past midnight, with no new event: today's count falls to 0 for both.
        assert_eq!(advance(&mut pipeline, D0 + DAY + MIN, &mut store), ["a|0|3", "b|0|5"]);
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
            // A join of streams is still not a lookup.
            "SELECT e.k, e.v, o.v FROM events e LEFT JOIN other o ON o.k = e.k",
            "a join must be a stream LEFT or INNER JOIN a state table",
        ),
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

fn edited(sums: &str, join: &str, total: &str) -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, n BIGINT, total {total}, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
         CREATE VIEW sums AS {sums};
         INSERT INTO out SELECT c.k, c.n, s.total FROM core c {join} sums s ON s.k = c.k;"
    )
}

#[tokio::test]
async fn a_join_changed_after_its_state_was_stored_is_refused() {
    let sums = "SELECT k, SUM(v) AS total FROM events GROUP BY k";
    let base = edited(sums, "LEFT JOIN", "BIGINT");
    for (after, what) in [
        (
            edited(
                "SELECT k, SUM(v) + 1000 AS total FROM events GROUP BY k",
                "LEFT JOIN",
                "BIGINT",
            ),
            "a side's projection",
        ),
        (
            edited(
                "SELECT k, SUM(v) AS total FROM events GROUP BY k HAVING SUM(v) > 1000",
                "LEFT JOIN",
                "BIGINT",
            ),
            "a side's HAVING",
        ),
        (
            edited(
                "SELECT k, CAST(SUM(v) AS DOUBLE) AS total FROM events GROUP BY k",
                "LEFT JOIN",
                "DOUBLE",
            ),
            "a side's type to DOUBLE",
        ),
        (
            edited(
                "SELECT k, CAST(SUM(v) AS STRING) AS total FROM events GROUP BY k",
                "LEFT JOIN",
                "STRING",
            ),
            "a side's type to STRING",
        ),
        (edited(sums, "INNER JOIN", "BIGINT"), "LEFT to INNER"),
    ] {
        assert_refused_at_restore(&base, &after, what).await;
    }
    // The unchanged script restores.
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut first = pipeline(&base).await.unwrap();
    first.process(rows(&[("a", 1, MIN)]), &mut store).unwrap();
    let meta = first.snapshot(&mut store).unwrap();
    store.checkpoint(&Default::default(), &meta).unwrap();
    pipeline(&base).await.unwrap().restore(&store).unwrap();
}

/// Two sides with the same GROUP BY, told apart only by what follows it.
#[tokio::test]
async fn sides_swapped_after_their_state_was_stored_are_refused() {
    let script = |first: &str, second: &str| {
        format!(
            "{SOURCE}
             CREATE TABLE out (k STRING, n BIGINT, a BIGINT, b BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             CREATE VIEW core AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
             CREATE VIEW one AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
             CREATE VIEW two AS SELECT k, COUNT(*) + 1000 AS n FROM events GROUP BY k;
             INSERT INTO out SELECT c.k, c.n, one.n, two.n FROM core c
               LEFT JOIN {first} ON {first}.k = c.k LEFT JOIN {second} ON {second}.k = c.k;"
        )
    };
    assert_refused_at_restore(&script("one", "two"), &script("two", "one"), "swapped sides").await;
}

#[tokio::test]
async fn a_group_by_changed_after_its_state_was_stored_is_refused() {
    let script = |having: &str| {
        format!(
            "{SOURCE}
             CREATE TABLE out (k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             INSERT INTO out SELECT k, COUNT(*) AS n FROM events GROUP BY k {having};"
        )
    };
    assert_refused_at_restore(&script(""), &script("HAVING COUNT(*) > 1"), "a changed HAVING").await;
}

/// A profile per user, as Arcstream's query API wants it: core figures LEFT JOINed with
/// the user's top pages (a GROUP BY over another GROUP BY's changes) and the average length
/// of their closed sessions (a GROUP BY over SESSION windows), all from one source.
mod profiles {
    use crate::kafka::{broker, config, create_topic, topic};
    use bytes::Bytes;
    use koral::kafka::{Client, Record, StartOffset};
    use std::collections::BTreeMap;
    use std::time::Duration;

    /// A user with more events than this leaves the core side (and so the profiles).
    const BUSY: usize = 400;
    /// A page counts for the top pages only while it has been used this often or less, so
    /// a user whose pages all pass it has no top pages.
    const CAP: usize = 30;
    const GAP_MS: i64 = 45_000;

    #[derive(Clone)]
    struct Event {
        u: String,
        page: String,
        ts: i64,
    }

    /// 40 users: a third of the events go to the first eight. Every fourth user has two
    /// pages, which pass the cap and leave the top pages entirely; the rest have twelve.
    fn events(from: usize, n: usize, seed: u64) -> Vec<Event> {
        let mut state = seed;
        let mut next = |m: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % m
        };
        (from..from + n)
            .map(|i| {
                let user = if next(3) == 0 { next(8) } else { next(40) };
                let pages = if user % 4 == 0 { 2 } else { 12 };
                Event {
                    u: format!("u{user:02}"),
                    page: format!("/p{:02}", next(pages)),
                    ts: 1_800_000_000_000 + i as i64 * 1000 + next(120_000) as i64 - 60_000,
                }
            })
            .collect()
    }

    /// One user's profile: events, last seen, top three pages, average session length in
    /// ms. An absent figure is `None`.
    #[derive(Debug, Clone, PartialEq)]
    struct Profile {
        events: i64,
        last_seen: i64,
        top_pages: Vec<String>,
        avg_session_ms: Option<f64>,
    }

    /// The profiles of `events` once every session has closed (`closed`), or with sessions
    /// left out (`!closed`: the figures that do not wait for the watermark). With `inner`,
    /// only users with top pages and a session.
    fn model(events: &[Event], inner: bool, closed: bool) -> BTreeMap<String, Profile> {
        let mut users: BTreeMap<&str, Vec<&Event>> = BTreeMap::new();
        for e in events {
            users.entry(&e.u).or_default().push(e);
        }
        let mut out = BTreeMap::new();
        for (u, mut mine) in users {
            if mine.len() > BUSY {
                continue;
            }
            let mut pages: BTreeMap<&str, usize> = BTreeMap::new();
            for e in &mine {
                *pages.entry(&e.page).or_default() += 1;
            }
            let mut few: Vec<_> = pages.into_iter().filter(|p| p.1 <= CAP).collect();
            few.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
            let top_pages: Vec<String> = few.iter().take(3).map(|p| p.0.to_string()).collect();
            mine.sort_by_key(|e| e.ts);
            let mut durations = Vec::new();
            let mut start = mine[0].ts;
            for pair in mine.windows(2) {
                if pair[1].ts - pair[0].ts >= GAP_MS {
                    durations.push(pair[0].ts - start);
                    start = pair[1].ts;
                }
            }
            durations.push(mine.last().unwrap().ts - start);
            let avg_session_ms = closed.then(|| durations.iter().sum::<i64>() as f64 / durations.len() as f64);
            if inner && (top_pages.is_empty() || avg_session_ms.is_none()) {
                continue;
            }
            out.insert(
                u.to_string(),
                Profile {
                    events: mine.len() as i64,
                    last_seen: mine.iter().map(|e| e.ts).max().unwrap(),
                    top_pages,
                    avg_session_ms,
                },
            );
        }
        out
    }

    async fn produce(client: &Client, topic: &str, events: &[Event]) {
        for p in 0..3 {
            let records: Vec<Record> = events
                .iter()
                .enumerate()
                .filter(|(i, _)| i % 3 == p)
                .map(|(_, e)| Record {
                    offset: 0,
                    timestamp: crate::now_ms(),
                    key: None,
                    value: Some(Bytes::from(
                        serde_json::json!({"u": e.u, "page": e.page, "ts": e.ts}).to_string(),
                    )),
                })
                .collect();
            for chunk in records.chunks(1000) {
                client.produce(topic, p as i32, chunk).await.unwrap();
            }
        }
    }

    /// The latest profile per user in the sink; a user whose last record has no value is gone.
    async fn latest(client: &Client, topic: &str) -> BTreeMap<String, Profile> {
        let mut out = BTreeMap::new();
        for p in 0..2 {
            let end = client.resolve_offset(topic, p, StartOffset::Latest).await.unwrap();
            let mut offset = 0;
            while offset < end {
                let fetched = client
                    .fetch(topic, p, offset, 8 << 20, Duration::from_millis(200))
                    .await
                    .unwrap();
                if let Some(next) = fetched.next_offset {
                    offset = next;
                }
                for r in fetched.records {
                    let key: serde_json::Value = serde_json::from_slice(r.key.as_ref().unwrap()).unwrap();
                    let u = key["u"].as_str().unwrap().to_string();
                    match r.value {
                        Some(value) => {
                            let row: serde_json::Value = serde_json::from_slice(&value).unwrap();
                            out.insert(
                                u,
                                Profile {
                                    events: row["events"].as_i64().unwrap(),
                                    last_seen: row["last_seen"].as_i64().unwrap(),
                                    top_pages: row["top_pages"]
                                        .as_array()
                                        .unwrap()
                                        .iter()
                                        .map(|v| v.as_str().unwrap().to_string())
                                        .collect(),
                                    avg_session_ms: row["avg_session_ms"].as_f64(),
                                },
                            );
                        }
                        None => {
                            out.remove(&u);
                        }
                    }
                }
            }
        }
        out
    }

    /// The profiles without their session figure, which waits for the watermark.
    fn without_sessions(profiles: BTreeMap<String, Profile>) -> BTreeMap<String, Profile> {
        profiles
            .into_iter()
            .map(|(u, p)| {
                (
                    u,
                    Profile {
                        avg_session_ms: None,
                        ..p
                    },
                )
            })
            .collect()
    }

    fn job(input: &str, output: &str, join: &str, bounded: bool) -> String {
        let b = broker();
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE events (u STRING NOT NULL, page STRING NOT NULL, ts BIGINT NOT NULL,
                 at TIMESTAMP(3) GENERATED ALWAYS AS (CAST(ts AS TIMESTAMP(3))) STORED,
                 WATERMARK FOR at AS at - INTERVAL '2' MINUTE)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE profiles (u STRING, events BIGINT, last_seen BIGINT, top_pages ARRAY<STRING>,
                 avg_session_ms DOUBLE, PRIMARY KEY (u) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE VIEW core AS SELECT u, COUNT(*) AS events, MAX(ts) AS last_seen FROM events
               GROUP BY u HAVING COUNT(*) <= {BUSY};
             CREATE VIEW page_counts AS SELECT u, page, COUNT(*) AS uses FROM events GROUP BY u, page;
             CREATE VIEW top_pages AS SELECT u, ARRAY_SLICE(ARRAY_AGG(page ORDER BY uses DESC, page), 1, 3) AS pages
               FROM page_counts WHERE uses <= {CAP} GROUP BY u;
             CREATE VIEW sessions AS SELECT u, SESSION(INTERVAL '45' SECOND) AS w, MAX(ts) - MIN(ts) AS duration
               FROM events GROUP BY u, w;
             CREATE VIEW session_avg AS SELECT u, AVG(duration) AS avg_session_ms FROM sessions GROUP BY u;
             INSERT INTO profiles
               SELECT c.u, c.events, c.last_seen, COALESCE(p.pages, ARRAY[]), s.avg_session_ms
               FROM core c
               {join} top_pages p ON p.u = c.u
               {join} session_avg s ON s.u = c.u;"
        )
    }

    async fn bounded(script: &str, dir: &std::path::Path, cache: usize) {
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(script).await.unwrap();
        let mut config = config(dir, 100);
        config.group_cache = cache;
        // A join takes one record at a time in the default mode, which is slow.
        tokio::time::timeout(Duration::from_secs(600), koral::run(plan, &config, stopped))
            .await
            .expect("bounded job should finish")
            .unwrap();
    }

    /// The model has every case this test is about, for LEFT and INNER joins alike.
    fn check_cases(events: &[Event]) {
        let left = model(events, false, true);
        let inner = model(events, true, true);
        let users: std::collections::BTreeSet<_> = events.iter().map(|e| &e.u).collect();
        // Users that left the core side, users with no top pages, and users with all.
        assert!(left.len() < users.len(), "no user leaves the core side");
        assert!(
            left.values().any(|p| p.top_pages.is_empty()),
            "no user has no top pages"
        );
        assert!(left.values().any(|p| p.top_pages.len() == 3), "no user has top pages");
        assert!(
            inner.len() < left.len() && !inner.is_empty(),
            "inner and left do not differ"
        );
    }

    #[tokio::test]
    async fn left_and_inner_joins_match_the_model_over_a_whole_run() {
        let events = events(0, 9000, 3);
        check_cases(&events);
        let client = Client::new(&broker());
        let input = topic("events");
        create_topic(&input, 3).await;
        produce(&client, &input, &events).await;
        for (join, inner, cache) in [
            ("LEFT JOIN", false, koral::group::CACHE_GROUPS),
            ("INNER JOIN", true, koral::group::CACHE_GROUPS),
            ("LEFT JOIN", false, 0),
            ("INNER JOIN", true, 0),
        ] {
            let output = topic("profiles");
            create_topic(&output, 2).await;
            let dir = tempfile::tempdir().unwrap();
            bounded(&job(&input, &output, join, true), dir.path(), cache).await;
            assert_eq!(
                latest(&client, &output).await,
                model(&events, inner, true),
                "{join}, cache {cache}"
            );
        }
    }

    /// With a crash between checkpoints: the events after the last one are read again.
    #[tokio::test]
    async fn profiles_match_the_model_across_a_crash() {
        // With the default cache, and with none: every group is read back from the store.
        for cache in [koral::group::CACHE_GROUPS, 0] {
            across_a_crash(cache).await;
        }
    }

    async fn across_a_crash(cache: usize) {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("profiles"));
        create_topic(&input, 3).await;
        create_topic(&output, 2).await;
        let first = events(0, 6000, 1);
        produce(&client, &input, &first).await;
        let second = events(6000, 3000, 2);
        let all: Vec<Event> = first.iter().chain(&second).cloned().collect();
        check_cases(&all);
        let dir = tempfile::tempdir().unwrap();
        let join = "LEFT JOIN";

        // Until the first events are all in, then a clean stop. Their sessions are open:
        // the watermark has not closed them, and they wait in the state.
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&job(&input, &output, join, false)).await.unwrap();
        let mut checkpointing = config(dir.path(), 300);
        checkpointing.group_cache = cache;
        let running = tokio::spawn(async move { koral::run(plan, &checkpointing, stopped).await });
        let figures = model(&first, false, false);
        while without_sessions(latest(&client, &output).await) != figures {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();

        // A second run, which never checkpoints, writes results for new events and dies.
        produce(&client, &input, &second).await;
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&job(&input, &output, join, false)).await.unwrap();
        let mut never = config(dir.path(), 3_600_000);
        never.group_cache = cache;
        let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
        while without_sessions(latest(&client, &output).await) == figures {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        running.abort();
        let _ = running.await;

        // The restart reads the new events again from the last checkpoint.
        bounded(&job(&input, &output, join, true), dir.path(), cache).await;
        assert_eq!(
            latest(&client, &output).await,
            model(&all, false, true),
            "cache {cache}"
        );
    }
}

mod changed_jobs {
    use crate::kafka::{broker, config, produce_json, topic};
    use koral::kafka::Client;

    async fn run(script: &str, dir: &std::path::Path) -> koral::Result<koral::JobReport> {
        let job = koral::plan(script).await?;
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        koral::run(job, &config(dir, 100), stopped).await
    }

    fn tables(input: &str, output: &str) -> String {
        let b = broker();
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT, at TIMESTAMP(3) NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             CREATE TABLE out (k STRING, n BIGINT, total BIGINT, top BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE TABLE plain (k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}-plain', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE VIEW sums AS SELECT k, SUM(v) AS total FROM events GROUP BY k;
             CREATE VIEW tops AS SELECT k, MAX(v) AS top FROM events GROUP BY k;"
        )
    }

    fn joined(core: &str, third: bool) -> String {
        let third = if third { "LEFT JOIN tops t ON t.k = c.k" } else { "" };
        format!(
            "CREATE VIEW core AS SELECT k, {core} AS n FROM events GROUP BY k;
             INSERT INTO out SELECT c.k, c.n, s.total, {} FROM core c LEFT JOIN sums s ON s.k = c.k {third};",
            if third.is_empty() {
                "CAST(NULL AS BIGINT)"
            } else {
                "t.top"
            }
        )
    }

    /// A joined job's stored state is never silently lost or misread when its script changes.
    #[tokio::test]
    async fn a_changed_join_is_refused_rather_than_losing_or_misreading_its_sides() {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("out"));
        produce_json(
            &client,
            &input,
            &[serde_json::json!({"k": "a", "v": 1, "at": "2026-12-10T00:00:00"})],
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let tables = tables(&input, &output);
        run(&format!("{tables}{}", joined("COUNT(*)", false)), dir.path())
            .await
            .unwrap();
        // The same job runs again from its stored state.
        run(&format!("{tables}{}", joined("COUNT(*)", false)), dir.path())
            .await
            .unwrap();

        // A side's query changed.
        let err = run(&format!("{tables}{}", joined("SUM(v)", false)), dir.path())
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("query changed"), "{err}");

        // A side added: the stored sides were joined differently.
        let err = run(&format!("{tables}{}", joined("COUNT(*)", true)), dir.path())
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("changed since its state was stored"), "{err}");

        // The join replaced by one GROUP BY: the sides' state is no longer claimed.
        let err = run(
            &format!("{tables}INSERT INTO plain SELECT k, COUNT(*) FROM events GROUP BY k;"),
            dir.path(),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("INSERTs changed"), "{err}");
    }
}

/// Sides may list the same key columns in another order, and the key may have several.
#[tokio::test]
async fn keys_of_several_columns_join_whatever_their_order() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, v BIGINT, n BIGINT, m BIGINT, PRIMARY KEY (k, v) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW core AS SELECT k, v, COUNT(*) AS n FROM events GROUP BY k, v;
         CREATE VIEW flipped AS SELECT v, k, MAX(ts) AS last FROM events GROUP BY v, k HAVING COUNT(*) > 1;
         INSERT INTO out SELECT c.k, c.v, c.n, CAST(f.last AS BIGINT) FROM core c
           LEFT JOIN flipped f ON f.k = c.k AND f.v = c.v;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    pipeline.set_mini_batch_enabled(true);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(rows(&[("a", 1, MIN), ("b", 1, MIN), ("a", 2, MIN)]), &mut store)
        .unwrap();
    assert_eq!(text(&out), ["a|1|1|NULL", "a|2|1|NULL", "b|1|1|NULL"]);
    // Only a's (1) has a second event: its other side's row appears, and b's stays.
    let out = pipeline.process(rows(&[("a", 1, 2 * MIN)]), &mut store).unwrap();
    assert_eq!(text(&out), ["a|1|2|120000"]);
}

/// The rows a job writes for `batch` and then for the end-of-time advance, with the
/// chunk size given: the job's step rows.
async fn stepped(script: &str, batch: &[(&str, i64, i64)], chunk: usize) -> Vec<String> {
    let mut pipeline = pipeline(script).await.unwrap();
    pipeline.set_chunk_keys(chunk);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = text(&pipeline.process(rows(batch), &mut store).unwrap());
    out.extend(try_advance(&mut pipeline, i64::MAX, &mut store).unwrap());
    out
}

/// A window side whose key is reached through a projection that reorders the columns: the
/// step cuts the side's closes by the GROUP BY's key, as one batch does.
#[tokio::test]
async fn a_window_side_keyed_through_a_projection_steps_like_one_batch() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, mx BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         CREATE VIEW per AS SELECT k, MAX(n) AS mx FROM (SELECT n, k FROM sessions) GROUP BY k;
         CREATE VIEW core AS SELECT k, COUNT(*) AS c FROM events GROUP BY k;
         INSERT INTO out SELECT c.k, p.mx FROM core c LEFT JOIN per p ON p.k = c.k;"
    );
    let batch = [("a", 1, MIN), ("b", 2, MIN), ("a", 2, 2 * MIN)];
    let chunks = stepped(&script, &batch, 1).await;
    assert_eq!(chunks, stepped(&script, &batch, 1_000_000).await);
    assert!(chunks.iter().any(|row| row == "a|2"), "the step wrote {chunks:?}");
}

/// A side with two windows in a row still takes the second window's closes at the step: a
/// window the first one's closes opened, closed by the same step, reaches the GROUP BY.
#[tokio::test]
async fn a_window_over_a_window_side_closes_its_groups_at_one_step() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         CREATE VIEW second AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w2, SUM(n) AS m
           FROM first GROUP BY k, w2;
         CREATE VIEW per AS SELECT k, SUM(m) AS total FROM second GROUP BY k;
         CREATE VIEW core AS SELECT k, COUNT(*) AS c FROM events GROUP BY k;
         INSERT INTO out SELECT c.k, p.total FROM core c LEFT JOIN per p ON p.k = c.k;"
    );
    let batch = [("a", 1, MIN), ("b", 2, MIN), ("a", 2, 20 * MIN)];
    let chunks = stepped(&script, &batch, 1).await;
    assert_eq!(chunks, stepped(&script, &batch, 1_000_000).await);
    assert!(chunks.iter().any(|row| row == "a|2"), "the step wrote {chunks:?}");
}

/// A window side whose GROUP BY key is computed, not a column of the window's row: the
/// key is evaluated on the closes and the step matches one batch.
#[tokio::test]
async fn a_window_side_keyed_by_a_computed_column_steps_like_one_batch() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (uk STRING, n BIGINT, PRIMARY KEY (uk) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         CREATE VIEW per AS SELECT UPPER(k) AS uk, COUNT(*) AS n FROM sessions GROUP BY UPPER(k);
         CREATE VIEW core AS SELECT UPPER(k) AS uk, COUNT(*) AS c FROM events GROUP BY UPPER(k);
         INSERT INTO out SELECT c.uk, p.n FROM core c LEFT JOIN per p ON p.uk = c.uk;"
    );
    let batch = [("a", 1, MIN), ("b", 2, MIN), ("a", 2, 2 * MIN)];
    let chunks = stepped(&script, &batch, 1).await;
    assert_eq!(chunks, stepped(&script, &batch, 1_000_000).await);
    assert!(chunks.iter().any(|row| row == "A|1"), "the step wrote {chunks:?}");
}

/// A window side keyed after a state-table lookup: the lookup keeps the left row's
/// columns where they were, so the step still reads the GROUP BY's key from it.
#[tokio::test]
async fn a_window_side_keyed_through_a_state_table_lookup_steps_like_one_batch() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, sessions BIGINT, region STRING, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE STATE TABLE dim (k STRING, region STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
         CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         CREATE VIEW enriched AS SELECT s.k, s.n, d.region FROM sessions s LEFT JOIN dim d ON d.k = s.k;
         CREATE VIEW per AS SELECT k, COUNT(*) AS sessions, MAX(region) AS region FROM enriched GROUP BY k;
         INSERT INTO out SELECT k, sessions, region FROM per;"
    );
    let batch = [("a", 1, MIN), ("b", 2, MIN), ("a", 2, 2 * MIN)];
    let chunks = stepped(&script, &batch, 1).await;
    assert_eq!(chunks, stepped(&script, &batch, 1_000_000).await);
    assert!(chunks.iter().any(|row| row == "a|1|NULL"), "the step wrote {chunks:?}");
}

/// A computed key evaluated through a WHERE: a close the filter drops is dropped before
/// the key's expression runs, so an expression that only holds for the rows the query
/// keeps does not fail.
#[tokio::test]
async fn a_computed_key_through_a_filter_evaluates_only_the_rows_the_query_keeps() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (uk STRING, md BIGINT, PRIMARY KEY (uk) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         CREATE VIEW filtered AS SELECT k, 1 / (n - 1) AS d FROM sessions WHERE n > 1;
         CREATE VIEW per AS SELECT UPPER(k) AS uk, MAX(d) AS md FROM filtered GROUP BY UPPER(k);
         CREATE VIEW core AS SELECT UPPER(k) AS uk, COUNT(*) AS c FROM events GROUP BY UPPER(k);
         INSERT INTO out SELECT c.uk, p.md FROM core c LEFT JOIN per p ON p.uk = c.uk;"
    );
    // a's single event is one session; 1 / (n - 1) is only valid after the filter.
    let batch = [("a", 1, MIN), ("b", 2, MIN), ("b", 3, 2 * MIN)];
    let chunks = stepped(&script, &batch, 1).await;
    assert_eq!(chunks, stepped(&script, &batch, 1_000_000).await);
    assert!(chunks.iter().any(|row| row == "B|1"), "the step wrote {chunks:?}");
}

/// Two windowed totals of one source, joined into `b BIGINT{not_null}` by `query`. The
/// watermark trails by 30 days, so every window closes in the step at the end.
fn windowed_totals(not_null: &str, query: &str) -> String {
    format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
             WATERMARK FOR ts AS ts - INTERVAL '30' DAY)
           WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
         CREATE TABLE out (k STRING, a BIGINT, b BIGINT{not_null}, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW l AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, SUM(v) AS n FROM events GROUP BY k, w;
         CREATE VIEW r AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
         CREATE VIEW ls AS SELECT k, SUM(n) AS a FROM l GROUP BY k;
         CREATE VIEW rs AS SELECT k, SUM(n) AS b FROM r GROUP BY k;
         INSERT INTO out {query};"
    )
}

/// A key with more due timers than a chunk holds is split between chunks, the first side's
/// first, so the join sees one side alone. A nullable column shows the NULL that reaches
/// the sink; INNER JOIN and a default never give one to a NOT NULL column.
#[tokio::test]
async fn a_key_split_between_chunks_joins_one_side_first() {
    let cases = [
        (
            "",
            "SELECT ls.k, ls.a, rs.b FROM ls LEFT JOIN rs ON rs.k = ls.k",
            vec!["a|1|NULL", "a|2|NULL", "a|3|NULL", "a|3|1", "a|3|2", "a|3|3"],
        ),
        (
            " NOT NULL",
            "SELECT ls.k, ls.a, rs.b FROM ls INNER JOIN rs ON rs.k = ls.k",
            vec!["-a|1|NULL", "a|3|1", "a|3|2", "a|3|3"],
        ),
        (
            " NOT NULL",
            "SELECT ls.k, ls.a, COALESCE(rs.b, 0) FROM ls LEFT JOIN rs ON rs.k = ls.k",
            vec!["a|1|0", "a|2|0", "a|3|0", "a|3|1", "a|3|2", "a|3|3"],
        ),
    ];
    for (not_null, query, expected) in cases {
        let mut pipeline = pipeline(&windowed_totals(not_null, query)).await.unwrap();
        pipeline.set_chunk_keys(1);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let batch = [("a", 1, D0), ("a", 1, D0 + 1000), ("a", 1, D0 + 2000)];
        let mut out = text(&pipeline.process(rows(&batch), &mut store).unwrap());
        out.extend(crate::windows::advance(&mut pipeline, i64::MAX, &mut store));
        assert_eq!(out, expected, "{query}");
    }
}

/// `l` is each key's count, `r` its sum of `v` (nullable) and count, and `t` its count of
/// values above 1, which can leave a key out.
fn three(query: &str) -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, x BIGINT NOT NULL, y BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW l AS SELECT k, COUNT(*) AS a FROM events GROUP BY k;
         CREATE VIEW r AS SELECT k, SUM(v) AS b, COUNT(*) AS n FROM events GROUP BY k;
         CREATE VIEW t AS SELECT k, COUNT(*) AS c FROM events WHERE v > 1 GROUP BY k;
         CREATE VIEW joined AS SELECT l.k AS k, l.a AS a, r.b AS b, t.c AS c
           FROM l LEFT JOIN r ON r.k = l.k LEFT JOIN t ON t.k = l.k;
         INSERT INTO out {query};"
    )
}

const ALL: &str = "FROM l LEFT JOIN r ON r.k = l.k LEFT JOIN t ON t.k = l.k";

#[tokio::test]
async fn a_not_null_column_a_missing_side_would_leave_null_is_refused() {
    for (query, expected) in [
        (
            format!("SELECT l.k, r.b, t.c {ALL}"),
            "column x is NOT NULL, but it would be NULL while r has no row",
        ),
        (
            format!("SELECT l.k, t.c, r.b {ALL}"),
            "column x is NOT NULL, but it would be NULL while t has no row",
        ),
        (
            format!("SELECT l.k, COALESCE(r.n, t.c), r.b {ALL}"),
            "while r and t have no row",
        ),
        (
            "SELECT l.k, t.c, r.b FROM l LEFT JOIN r ON r.k = l.k INNER JOIN t ON t.k = l.k".into(),
            "",
        ),
        (
            "SELECT l.k, r.b, t.c FROM l LEFT JOIN r ON r.k = l.k INNER JOIN t ON t.k = l.k".into(),
            "while r has no row",
        ),
        (
            "SELECT k, b, c FROM joined".into(),
            "column x is NOT NULL, but it would be NULL while r has no row",
        ),
        (
            "SELECT k, c, b FROM joined".into(),
            "give a default, for example COALESCE(t.c, <value>)",
        ),
        (
            "SELECT l.k, CASE WHEN l.a > 0 THEN r.b ELSE 0 END, r.b FROM l LEFT JOIN r ON r.k = l.k".into(),
            "while r has no row",
        ),
        (
            "SELECT l.k, CHARACTER_LENGTH(r.k), r.b FROM l LEFT JOIN r ON r.k = l.k".into(),
            "r.k is the join key: select l.k instead.",
        ),
        (
            "SELECT l.k, x.b, x.b AS y FROM l LEFT JOIN (SELECT k, COUNT(*) AS b FROM events GROUP BY k) x ON x.k = l.k"
                .into(),
            "while x has no row",
        ),
        (
            "SELECT l.k, q.b, q.b AS y FROM l LEFT JOIN r AS q ON q.k = l.k".into(),
            "while r (as q) has no row",
        ),
    ] {
        let refused = pipeline(&three(&query)).await.err().map(|e| format!("{e:#}"));
        match refused {
            // An INNER JOINed side is never missing.
            None => assert_eq!(expected, "", "accepted: {query}"),
            Some(message) => assert!(
                !expected.is_empty() && message.contains(expected),
                "{query}\n=> {message}"
            ),
        }
    }
}

#[tokio::test]
async fn a_not_null_column_no_missing_side_can_leave_null_is_accepted() {
    for query in [
        format!("SELECT l.k, l.a, r.b {ALL}"),
        format!("SELECT l.k, COALESCE(r.b, 0), t.c {ALL}"),
        format!("SELECT l.k, COALESCE(r.b, t.c, 0), t.c {ALL}"),
        format!("SELECT l.k, CASE WHEN t.c IS NULL THEN 0 ELSE t.c END, r.b {ALL}"),
        "SELECT k, a, b FROM joined".into(),
        "SELECT k, COALESCE(c, a), b FROM joined".into(),
        "SELECT l.k, t.c, r.b FROM l INNER JOIN r ON r.k = l.k INNER JOIN t ON t.k = l.k".into(),
        // A condition that drops the missing rows makes the join INNER.
        "SELECT l.k, r.b, r.b AS y FROM l LEFT JOIN r ON r.k = l.k WHERE r.b IS NOT NULL".into(),
        "SELECT k, b, b AS y FROM joined WHERE b > 0".into(),
    ] {
        if let Err(e) = pipeline(&three(&query)).await {
            panic!("refused: {query}\n=> {e:#}");
        }
    }
}

/// A function Koral knows nothing about needs its default around the whole of it: the
/// message says so, and doing that gets the query accepted.
#[tokio::test]
async fn a_default_goes_around_the_whole_of_an_unlisted_function() {
    for (call, function) in [
        ("array_element(make_array(l.a), r.b)", "array_element"),
        ("array_element(make_array(l.a), COALESCE(r.b, l.a))", "array_element"),
        ("TRY_CAST(COALESCE(CAST(r.b AS VARCHAR), l.k) AS BIGINT)", "TRY_CAST"),
        ("COALESCE(r.b, array_element(make_array(l.a), 99))", "array_element"),
    ] {
        let query = format!("SELECT l.k, {call}, t.c {ALL}");
        let message = pipeline(&three(&query))
            .await
            .err()
            .map(|e| format!("{e:#}"))
            .unwrap_or_else(|| panic!("accepted: {query}"));
        let advice =
            format!("and around the whole of {function}, not only around a column: COALESCE({function}(...), <value>)");
        assert!(message.contains(&advice), "{query}\n=> {message}");
        let around = match call.strip_prefix("COALESCE(r.b, ") {
            Some(rest) => format!("COALESCE(r.b, COALESCE({}, 0))", rest.strip_suffix(')').unwrap()),
            None => format!("COALESCE({call}, 0)"),
        };
        let query = format!("SELECT l.k, {around}, COALESCE(t.c, 0) {ALL}");
        if let Err(e) = pipeline(&three(&query)).await {
            panic!("refused: {query}\n=> {e:#}");
        }
    }
    // A listed one passes a default's value on.
    for call in ["ABS(COALESCE(r.b, l.a))", "CHARACTER_LENGTH(UPPER(COALESCE(r.k, l.k)))"] {
        let query = format!("SELECT l.k, {call}, COALESCE(t.c, 0) {ALL}");
        if let Err(e) = pipeline(&three(&query)).await {
            panic!("refused: {query}\n=> {e:#}");
        }
    }
}

/// The message suggests the first side's column of the same key, whatever order each side
/// lists its keys in.
#[tokio::test]
async fn the_first_side_s_key_column_is_suggested_for_a_side_s() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, v BIGINT, n BIGINT NOT NULL, PRIMARY KEY (k, v) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW core AS SELECT k, v, COUNT(*) AS n FROM events GROUP BY k, v;
         CREATE VIEW flipped AS SELECT v, k, COUNT(*) AS n FROM events GROUP BY v, k;
         INSERT INTO out SELECT c.k, c.v, f.v FROM core c LEFT JOIN flipped f ON f.k = c.k AND f.v = c.v;"
    );
    let message = refusal(&script).await;
    assert!(
        message.contains("f.v is the join key: select c.v instead."),
        "{message}"
    );
}

/// The job of the ticket, run against the broker.
pub(crate) mod not_null {
    use crate::kafka::{broker, config, create_topic, read_all, topic};
    use bytes::Bytes;
    use koral::kafka::{Client, Record};
    use std::time::Duration;

    pub(crate) const EVENTS: usize = 4_000;
    const D0: i64 = 1_796_860_800_000;
    /// Which side's rows reach the join first is a race of two threads, which a run in
    /// ten lost when this was found.
    pub(crate) const RUNS: usize = 20;

    fn job(input: &str, output: &str, not_null: &str, select: &str) -> String {
        let b = broker();
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts - INTERVAL '30' DAY)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             CREATE TABLE out (k STRING, a BIGINT, b BIGINT{not_null}, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE VIEW l AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, SUM(v) AS n FROM events GROUP BY k, w;
             CREATE VIEW r AS SELECT k, TUMBLE(INTERVAL '1' SECOND) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
             CREATE VIEW ls AS SELECT k, SUM(n) AS a FROM l GROUP BY k;
             CREATE VIEW rs AS SELECT k, SUM(n) AS b FROM r GROUP BY k;
             INSERT INTO out SELECT {select};"
        )
    }

    pub(crate) async fn run(script: &str) -> koral::Result<koral::JobReport> {
        let dir = tempfile::tempdir().unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let job = koral::plan(script).await?;
        tokio::time::timeout(
            Duration::from_secs(60),
            koral::run(job, &config(dir.path(), 100), stopped),
        )
        .await
        .expect("bounded job should finish")
    }

    /// A topic of [`EVENTS`] events of one key, a second apart.
    pub(crate) async fn input(client: &Client, name: &str) -> String {
        let input = topic(name);
        create_topic(&input, 1).await;
        let records: Vec<Record> = (0..EVENTS)
            .map(|i| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(format!(
                    r#"{{"k":"only","v":1,"ts":{}}}"#,
                    D0 + i as i64 * 1000
                ))),
            })
            .collect();
        client.produce(&input, 0, &records).await.unwrap();
        input
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_left_join_is_refused_before_the_job_starts() {
        let client = Client::new(&broker());
        let input = input(&client, "join-not-null-in").await;
        let out = topic("join-not-null-refused");
        create_topic(&out, 1).await;
        let script = job(
            &input,
            &out,
            " NOT NULL",
            "ls.k, ls.a, rs.b FROM ls LEFT JOIN rs ON rs.k = ls.k",
        );
        let error = format!("{:#}", run(&script).await.expect_err("refused"));
        for part in [
            "column b is NOT NULL",
            "while rs has no row",
            "INNER JOIN",
            "COALESCE(rs.b, <value>)",
            "drop NOT NULL from b",
        ] {
            assert!(error.contains(part), "{part}: {error}");
        }
        assert!(read_all(&client, &out).await.is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn inner_join_a_default_and_a_nullable_column_run_whichever_side_arrives_first() {
        let client = Client::new(&broker());
        let input = input(&client, "join-not-null-in").await;
        for (name, not_null, select) in [
            (
                "inner",
                " NOT NULL",
                "ls.k, ls.a, rs.b FROM ls INNER JOIN rs ON rs.k = ls.k",
            ),
            (
                "coalesce",
                " NOT NULL",
                "ls.k, ls.a, COALESCE(rs.b, 0) AS b FROM ls LEFT JOIN rs ON rs.k = ls.k",
            ),
            ("nullable", "", "ls.k, ls.a, rs.b FROM ls LEFT JOIN rs ON rs.k = ls.k"),
        ] {
            for i in 0..RUNS {
                let out = topic(&format!("join-not-null-{name}"));
                create_topic(&out, 1).await;
                run(&job(&input, &out, not_null, select))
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
