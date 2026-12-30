//! Continuously updated GROUP BY, run directly on rows (no broker).

use crate::windows::{MIN, SOURCE, advance, pipeline, rows, text};
use koral::state::StateStore;

const OUT: &str = "CREATE TABLE out (
      k STRING, n BIGINT, big_sum BIGINT, distinct_v BIGINT, first_v BIGINT, last_v BIGINT,
      avg_v DOUBLE, ordered STRING, PRIMARY KEY (k) NOT ENFORCED)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";

fn script() -> String {
    format!(
        "{SOURCE}{OUT}
         INSERT INTO out SELECT k, COUNT(*), SUM(v) FILTER (WHERE v > 1), COUNT(DISTINCT v),
           FIRST_VALUE(v), LAST_VALUE(v), AVG(v), ARRAY_TO_STRING(ARRAY_AGG(v ORDER BY v), ',')
         FROM events GROUP BY k;"
    )
}

#[tokio::test]
async fn each_batch_emits_each_changed_group_once() {
    let mut pipeline = pipeline(&script()).await.unwrap();
    pipeline.set_mini_batch_enabled(true);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // FIRST_VALUE/LAST_VALUE go by event time: a's earliest is v=3 (at 3), latest v=1 (at 10).
    let out = pipeline
        .process(
            rows(&[("a", 1, 10 * MIN), ("b", 2, 5 * MIN), ("a", 3, 3 * MIN)]),
            &mut store,
        )
        .unwrap();
    assert_eq!(text(&out), ["a|2|3|2|3|1|2.0|1,3", "b|1|2|1|2|2|2.0|2"]);
    // Only the groups this batch changes are emitted.
    let out = pipeline
        .process(rows(&[("a", 3, 20 * MIN), ("a", 0, MIN)]), &mut store)
        .unwrap();
    assert_eq!(text(&out), ["a|4|6|3|0|3|1.75|0,1,3,3"]);
}

#[tokio::test]
async fn groups_survive_eviction_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&script()).await.unwrap();
        // One group in memory at most: the others are read back from the store.
        pipeline.set_group_cache(1);
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline
            .process(rows(&[("a", 1, MIN), ("b", 2, MIN), ("c", 3, MIN)]), &mut store)
            .unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        let out = pipeline
            .process(rows(&[("a", 5, 2 * MIN), ("b", 6, 2 * MIN)]), &mut store)
            .unwrap();
        assert_eq!(text(&out), ["a|2|5|2|1|5|3.0|1,5", "b|2|8|2|2|6|4.0|2,6"]);
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        // Written after the last checkpoint, then the process stops: not kept.
        pipeline.process(rows(&[("c", 100, 3 * MIN)]), &mut store).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&script()).await.unwrap();
    pipeline.restore(&store).unwrap();
    let out = pipeline
        .process(rows(&[("c", 4, 4 * MIN), ("a", 7, 4 * MIN)]), &mut store)
        .unwrap();
    assert_eq!(
        text(&out),
        ["c|2|7|2|3|4|3.5|3,4", "a|3|12|3|1|7|4.333333333333333|1,5,7"]
    );
}

#[tokio::test]
async fn state_stored_in_another_format_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&script()).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[("a", 1, MIN)]), &mut store).unwrap();
        let mut meta = pipeline.snapshot(&mut store).unwrap();
        // As a Koral that stored its groups in another format would have left it.
        let format = meta
            .iter_mut()
            .find(|(k, _)| k.ends_with("/format"))
            .expect("a format is stored");
        format.1 = b"1".to_vec();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    assert_refused(dir.path()).await;
}

/// State from before formats were recorded (no format entry at all) is refused too.
#[tokio::test]
async fn state_stored_without_a_format_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&script()).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[("a", 1, MIN)]), &mut store).unwrap();
        let mut meta = pipeline.snapshot(&mut store).unwrap();
        meta.retain(|(k, _)| !k.ends_with("/format"));
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    assert_refused(dir.path()).await;
}

async fn assert_refused(dir: &std::path::Path) {
    let store = StateStore::open(dir).unwrap();
    let mut pipeline = pipeline(&script()).await.unwrap();
    let error = pipeline.restore(&store).unwrap_err().to_string();
    assert!(
        error.contains("stored by an earlier version of Koral") && error.contains("needs a new state directory"),
        "{error}"
    );
}

#[tokio::test]
async fn refuses_what_an_upsert_stream_cannot_do_yet() {
    let sink = |columns: &str| {
        format!("CREATE TABLE out ({columns}) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');")
    };
    for (columns, insert, reason) in [
        (
            "k STRING, n BIGINT",
            "SELECT k, COUNT(*) FROM events GROUP BY k",
            "needs PRIMARY KEY",
        ),
        (
            "k STRING, n BIGINT, PRIMARY KEY (n) NOT ENFORCED",
            "SELECT k, COUNT(*) FROM events GROUP BY k",
            "exactly the GROUP BY's keys",
        ),
        (
            "k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED",
            "SELECT UPPER(k), COUNT(*) FROM events GROUP BY k",
            "exactly the GROUP BY's keys",
        ),
        (
            "n BIGINT, PRIMARY KEY (n) NOT ENFORCED",
            "SELECT COUNT(*) FROM events",
            "at least one key",
        ),
        // A cast into the key would merge groups (v 1 and v 1.5 would both be key 1).
        (
            "v BIGINT, n BIGINT, PRIMARY KEY (v) NOT ENFORCED",
            "SELECT v, n FROM (SELECT CAST(v AS DOUBLE) / 2 AS v, COUNT(*) AS n FROM events GROUP BY CAST(v AS DOUBLE) / 2)",
            "could merge keys",
        ),
        (
            "v INT, n BIGINT, PRIMARY KEY (v) NOT ENFORCED",
            "SELECT v, COUNT(*) FROM events GROUP BY v",
            "could merge keys",
        ),
    ] {
        let script = format!("{SOURCE}{}INSERT INTO out {insert};", sink(columns));
        let err = pipeline(&script).await.err().map(|e| format!("{e:#}"));
        let err = err.unwrap_or_else(|| panic!("{insert} should be refused"));
        assert!(err.contains(reason), "{insert}: {err}");
    }
    // Conversions that keep every key distinct are accepted: a string function's result
    // into a STRING key, an INT key into a BIGINT one.
    for (columns, insert) in [
        (
            "k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED",
            "SELECT JSON_VALUE(k, '$.a'), COUNT(*) FROM events GROUP BY JSON_VALUE(k, '$.a')",
        ),
        (
            "v BIGINT, n BIGINT, PRIMARY KEY (v) NOT ENFORCED",
            "SELECT CAST(v AS INT), COUNT(*) FROM events GROUP BY CAST(v AS INT)",
        ),
    ] {
        let script = format!("{SOURCE}{}INSERT INTO out {insert};", sink(columns));
        pipeline(&script).await.map_err(|e| format!("{insert}: {e:#}")).unwrap();
    }
    // A key must be NOT ENFORCED, as Flink requires.
    let enforced = format!(
        "{SOURCE}{}INSERT INTO out SELECT k FROM events;",
        sink("k STRING, PRIMARY KEY (k)")
    );
    assert!(pipeline(&enforced).await.is_err());
    // Without event time, FIRST_VALUE needs an explicit order.
    let untimed = "CREATE TABLE events (k STRING NOT NULL, v BIGINT) WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
         CREATE TABLE out (k STRING, f BIGINT, PRIMARY KEY (k) NOT ENFORCED) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, FIRST_VALUE(v) FROM events GROUP BY k;";
    let err = pipeline(untimed).await.err().unwrap().to_string();
    assert!(err.contains("needs ORDER BY"), "{err}");
}

#[tokio::test]
async fn a_group_by_after_a_lookup_still_takes_whole_batches() {
    let script = format!(
        "{SOURCE}
         CREATE STATE TABLE names (k STRING, name STRING NOT NULL, PRIMARY KEY (k));
         CREATE TABLE out (name STRING, n BIGINT, PRIMARY KEY (name) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT COALESCE(n.name, e.k) AS name, COUNT(*) FROM events e
           LEFT JOIN names n ON n.k = e.k GROUP BY COALESCE(n.name, e.k);"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    pipeline.set_mini_batch_enabled(true);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // Rows go through the lookup one at a time, then into the GROUP BY together: one
    // row per key for the batch, not one per input row.
    let out = pipeline
        .process(
            rows(&[("a", 1, MIN), ("a", 2, MIN), ("b", 3, MIN), ("a", 4, MIN)]),
            &mut store,
        )
        .unwrap();
    assert_eq!(text(&out), ["a|3", "b|1"]);
}

#[tokio::test]
async fn memory_stays_within_the_cache() {
    for cache in [0, 2] {
        let mut pipeline = pipeline(&script()).await.unwrap();
        pipeline.set_group_cache(cache);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline
            .process(
                rows(&[("a", 1, MIN), ("b", 2, MIN), ("c", 3, MIN), ("d", 4, MIN)]),
                &mut store,
            )
            .unwrap();
        // Over the cache: the job checkpoints, which saves the groups and trims it.
        assert!(pipeline.over_capacity(), "cache {cache}");
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        assert!(!pipeline.over_capacity(), "cache {cache}");
        let out = pipeline
            .process(rows(&[("a", 10, 2 * MIN), ("d", 20, 2 * MIN)]), &mut store)
            .unwrap();
        assert_eq!(
            text(&out),
            ["a|2|10|2|1|10|5.5|1,10", "d|2|24|2|4|20|12.0|4,20"],
            "cache {cache}"
        );
    }
}

/// A GROUP BY over another GROUP BY's changing result (KOR-50), run directly on rows.
mod over_changes {
    use super::*;

    const COUNTS: &str = "CREATE VIEW counts AS SELECT k, v, COUNT(*) AS uses FROM events GROUP BY k, v;";

    /// Each key's two most used values (most used first, then lowest), and how many
    /// values it has.
    fn ranking(between: &str) -> String {
        format!(
            "{SOURCE}{COUNTS}
             CREATE TABLE out (k STRING, top STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             INSERT INTO out SELECT k, ARRAY_TO_STRING(ARRAY_SLICE(ARRAY_AGG(v ORDER BY uses DESC, v), 1, 2), ','),
               COUNT(*) FROM counts {between} GROUP BY k;"
        )
    }

    /// How many values were used each number of times: values move between groups.
    fn histogram() -> String {
        format!(
            "{SOURCE}{COUNTS}
             CREATE TABLE out (uses BIGINT, pages BIGINT, PRIMARY KEY (uses) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             INSERT INTO out SELECT uses, COUNT(*) FROM counts GROUP BY uses;"
        )
    }

    async fn run(script: &str, batches: &[&[(&str, i64, i64)]]) -> Vec<Vec<String>> {
        let mut pipeline = pipeline(script).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        batches
            .iter()
            .map(|b| text(&pipeline.process(rows(b), &mut store).unwrap()))
            .collect()
    }

    /// [`run`] in mini-batch mode, for the tests of what one batch emits.
    async fn run_batched(script: &str, batches: &[&[(&str, i64, i64)]]) -> Vec<Vec<String>> {
        let mut pipeline = pipeline(script).await.unwrap();
        pipeline.set_mini_batch_enabled(true);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        batches
            .iter()
            .map(|b| text(&pipeline.process(rows(b), &mut store).unwrap()))
            .collect()
    }

    #[tokio::test]
    async fn counts_changing_rank_and_values_crossing_the_top_boundary() {
        let out = run_batched(
            &ranking(""),
            &[
                &[("a", 1, MIN), ("a", 2, MIN), ("a", 2, MIN), ("b", 5, MIN)],
                // 1 overtakes 2.
                &[("a", 1, 2 * MIN), ("a", 1, 2 * MIN)],
                // 3 ties with 1 and wins the tie by value, pushing 2 out of the top two.
                &[("a", 3, 3 * MIN), ("a", 3, 3 * MIN), ("a", 3, 3 * MIN)],
                // A change below the top two, which changes only the count of values.
                &[("a", 4, 4 * MIN)],
            ],
        )
        .await;
        assert_eq!(out[0], ["a|2,1|2", "b|5|1"]);
        assert_eq!(out[1], ["a|1,2|2"]);
        assert_eq!(out[2], ["a|1,3|3"]);
        assert_eq!(out[3], ["a|1,3|4"]);
    }

    #[tokio::test]
    async fn a_condition_between_turns_updates_into_deletes_and_a_group_can_empty() {
        let out = run_batched(
            &ranking("WHERE uses < 3"),
            &[
                &[("a", 1, MIN), ("a", 1, MIN), ("a", 2, MIN)],
                // 1 reaches 3 uses: it fails the condition, so the update of its row is
                // a delete, and a ranks one value.
                &[("a", 1, 2 * MIN)],
                // 2 reaches 3 uses too: a has no values left and leaves the result.
                &[("a", 2, 3 * MIN), ("a", 2, 3 * MIN)],
                // 1 is used again but still fails the condition: nothing changes. A new
                // value brings a back.
                &[("a", 1, 4 * MIN), ("a", 9, 4 * MIN)],
            ],
        )
        .await;
        assert_eq!(out[0], ["a|1,2|2"]);
        assert_eq!(out[1], ["a|2|1"]);
        assert_eq!(out[2], ["-a|NULL|0"]);
        assert_eq!(out[3], ["a|9|1"]);
    }

    #[tokio::test]
    async fn a_key_moves_between_groups() {
        let out = run_batched(
            &histogram(),
            &[
                &[("a", 1, MIN), ("a", 1, MIN), ("b", 1, MIN)],
                // b's value goes from one use to two: group 1 empties, group 2 grows.
                &[("b", 1, 2 * MIN)],
                &[("a", 1, 3 * MIN), ("c", 7, 3 * MIN)],
            ],
        )
        .await;
        assert_eq!(out[0], ["2|1", "1|1"]);
        assert_eq!(out[1], ["2|2", "-1|0"]);
        assert_eq!(out[2], ["3|1", "1|1", "2|1"]);
    }

    /// Changes the first GROUP BY makes as time passes, for keys with no new events, reach
    /// the second like any other.
    #[tokio::test]
    async fn calendar_maintenance_changes_flow_down() {
        const DAY: i64 = 86_400_000;
        let script = format!(
            "{SOURCE}
             CREATE TABLE out (k STRING, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             CREATE VIEW recent AS SELECT k, v, COUNT(*) FILTER (WHERE CAST(ts AS DATE)
               BETWEEN EVENT_DATE() - INTERVAL '1' DAY AND EVENT_DATE()) AS days FROM events GROUP BY k, v;
             INSERT INTO out SELECT k, SUM(days) FROM recent GROUP BY k;"
        );
        let mut pipeline = pipeline(&script).await.unwrap();
        pipeline.set_mini_batch_enabled(true);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let out = pipeline
            .process(rows(&[("a", 1, DAY), ("a", 2, DAY), ("a", 2, DAY)]), &mut store)
            .unwrap();
        assert_eq!(text(&out), ["a|3"]);
        // Day 1's events count through day 2 and not on day 3: both of a's values change.
        assert!(advance(&mut pipeline, 2 * DAY, &mut store).is_empty());
        assert_eq!(advance(&mut pipeline, 3 * DAY, &mut store), ["a|0"]);
    }

    /// The results of `select` over `counts` for each key, after each way of feeding the
    /// same events: one at a time, in one batch, and one at a time with no cache and a
    /// restart after every checkpoint. All must agree (ties go by the upstream keys).
    async fn same_whichever_way(
        select: &str,
        events: &[(&str, i64, i64)],
    ) -> std::collections::BTreeMap<String, String> {
        let script = format!(
            "{SOURCE}{COUNTS}
             CREATE TABLE out (k STRING, x STRING, y STRING, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             INSERT INTO out SELECT {select} FROM counts GROUP BY k;"
        );
        let latest = |out: Vec<Vec<String>>| {
            let mut latest = std::collections::BTreeMap::new();
            for row in out.into_iter().flatten() {
                latest.insert(row.trim_start_matches('-').split('|').next().unwrap().to_string(), row);
            }
            latest
        };
        let singly: Vec<&[(&str, i64, i64)]> = events.chunks(1).collect();
        let expected = latest(run(&script, &singly).await);
        assert_eq!(latest(run(&script, &[events]).await), expected, "one batch");
        for cache in [koral::group::CACHE_GROUPS, 0] {
            let dir = tempfile::tempdir().unwrap();
            let mut pipeline = pipeline(&script).await.unwrap();
            pipeline.set_group_cache(cache);
            let mut store = StateStore::open(dir.path()).unwrap();
            let mut out = Vec::new();
            for event in events {
                out.push(text(&pipeline.process(rows(&[*event]), &mut store).unwrap()));
                let meta = pipeline.snapshot(&mut store).unwrap();
                store.checkpoint(&Default::default(), &meta).unwrap();
                drop(store);
                pipeline = super::pipeline(&script).await.unwrap();
                pipeline.set_group_cache(cache);
                store = StateStore::open(dir.path()).unwrap();
                pipeline.restore(&store).unwrap();
            }
            assert_eq!(latest(out), expected, "cache {cache}, restarted after every event");
        }
        expected
    }

    /// Ties in FIRST_VALUE/LAST_VALUE go by the upstream keys, however the events arrive.
    #[tokio::test]
    async fn ties_go_by_the_upstream_keys_whatever_the_batching() {
        let got = same_whichever_way(
            "k, CAST(FIRST_VALUE(v ORDER BY 1) AS STRING), CAST(LAST_VALUE(v ORDER BY 1) AS STRING)",
            &[("a", 1, MIN), ("a", 2, 2 * MIN), ("a", 1, 3 * MIN)],
        )
        .await;
        // The upstream keys are (a, 1) and (a, 2): first is 1, last is 2.
        assert_eq!(got["a"], "a|1|2");
    }

    /// A third GROUP BY over the second's changes, with ARRAY_AGG and no ORDER BY.
    #[tokio::test]
    async fn collections_without_order_by_follow_the_upstream_keys_at_three_levels() {
        let script = format!(
            "{SOURCE}{COUNTS}
             CREATE TABLE out (n BIGINT, ks STRING, PRIMARY KEY (n) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             CREATE VIEW per_key AS SELECT k, COUNT(*) AS values_used FROM counts GROUP BY k;
             INSERT INTO out SELECT values_used, ARRAY_TO_STRING(ARRAY_AGG(k), ',') FROM per_key GROUP BY values_used;"
        );
        let events = [("a", 1, MIN), ("b", 1, 2 * MIN), ("a", 2, 3 * MIN)];
        let singly: Vec<&[(&str, i64, i64)]> = events.chunks(1).collect();
        // Each count's latest row (a deleted one starts with "-").
        let latest = |out: Vec<Vec<String>>| {
            let mut latest = std::collections::BTreeMap::new();
            for row in out.into_iter().flatten() {
                latest.insert(row.trim_start_matches('-').split('|').next().unwrap().to_string(), row);
            }
            latest
        };
        let expected = latest(run_batched(&script, &singly).await);
        // After the third event a has two values and b one: 1 -> b, 2 -> a.
        assert_eq!(expected["1"], "1|b");
        assert_eq!(expected["2"], "2|a");
        assert_eq!(latest(run_batched(&script, &[&events]).await), expected);
        // Both keys with one value each: the keys in order, whichever arrived first.
        let both = run_batched(&script, &[&[("b", 1, MIN)], &[("a", 1, 2 * MIN)]]).await;
        assert_eq!(both.last().unwrap(), &["1|a,b"]);
        assert_eq!(
            run_batched(&script, &[&[("b", 1, MIN), ("a", 1, 2 * MIN)]]).await[0],
            ["1|a,b"]
        );
    }

    /// Tied keys re-evaluated at one watermark are taken in key order, with any cache.
    #[tokio::test]
    async fn maintained_keys_tie_by_upstream_key_with_any_cache() {
        const DAY: i64 = 86_400_000;
        let script = format!(
            "{SOURCE}
             CREATE TABLE out (k STRING, first_v BIGINT, last_v BIGINT, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             CREATE VIEW recent AS SELECT k, v, COUNT(*) FILTER (WHERE CAST(ts AS DATE)
               BETWEEN EVENT_DATE() - INTERVAL '1' DAY AND EVENT_DATE()) AS days FROM events GROUP BY k, v;
             INSERT INTO out SELECT k, FIRST_VALUE(v ORDER BY 1), LAST_VALUE(v ORDER BY 1), SUM(days)
               FROM recent GROUP BY k;"
        );
        for cache in [koral::group::CACHE_GROUPS, 0] {
            let mut pipeline = pipeline(&script).await.unwrap();
            pipeline.set_mini_batch_enabled(true);
            pipeline.set_group_cache(cache);
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let out = pipeline
                .process(rows(&[("a", 2, DAY), ("a", 1, DAY)]), &mut store)
                .unwrap();
            assert_eq!(text(&out), ["a|1|2|2"], "cache {cache}");
            let meta = pipeline.snapshot(&mut store).unwrap();
            store.checkpoint(&Default::default(), &meta).unwrap();
            assert_eq!(
                advance(&mut pipeline, 3 * DAY, &mut store),
                ["a|1|2|0"],
                "cache {cache}"
            );
        }
    }

    #[tokio::test]
    async fn members_survive_eviction_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut pipeline = pipeline(&ranking("")).await.unwrap();
            pipeline.set_mini_batch_enabled(true);
            // One group in memory at most, in each GROUP BY.
            pipeline.set_group_cache(1);
            let mut store = StateStore::open(dir.path()).unwrap();
            let out = pipeline
                .process(rows(&[("a", 1, MIN), ("b", 1, MIN), ("c", 1, MIN)]), &mut store)
                .unwrap();
            assert_eq!(text(&out), ["a|1|1", "b|1|1", "c|1|1"]);
            let meta = pipeline.snapshot(&mut store).unwrap();
            store.checkpoint(&Default::default(), &meta).unwrap();
            // b's row is unchanged (the same value, used twice), but with one group in
            // memory it was read back from the store after it left the cache and counts as
            // not sent, so it repeats once.
            let out = pipeline
                .process(
                    rows(&[("a", 2, 2 * MIN), ("a", 2, 2 * MIN), ("b", 1, 2 * MIN)]),
                    &mut store,
                )
                .unwrap();
            assert_eq!(text(&out), ["a|2,1|2", "b|1|1"]);
            let meta = pipeline.snapshot(&mut store).unwrap();
            store.checkpoint(&Default::default(), &meta).unwrap();
            // After the last checkpoint, then the process stops: not kept.
            pipeline.process(rows(&[("c", 5, 3 * MIN)]), &mut store).unwrap();
        }
        let mut store = StateStore::open(dir.path()).unwrap();
        let mut pipeline = pipeline(&ranking("")).await.unwrap();
        pipeline.set_mini_batch_enabled(true);
        pipeline.set_group_cache(1);
        pipeline.restore(&store).unwrap();
        let out = pipeline
            .process(
                rows(&[
                    ("c", 3, 4 * MIN),
                    ("a", 1, 4 * MIN),
                    ("a", 1, 4 * MIN),
                    ("a", 1, 4 * MIN),
                ]),
                &mut store,
            )
            .unwrap();
        assert_eq!(text(&out), ["c|1,3|2", "a|1,2|2"]);
    }

    #[tokio::test]
    async fn what_cannot_be_evaluated_from_a_changing_result_is_refused() {
        let sink = "CREATE TABLE out (k STRING, x BIGINT, PRIMARY KEY (k) NOT ENFORCED)
            WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";
        for (select, reason) in [
            (
                "k, MAX(CAST(EVENT_TIMESTAMP() AS BIGINT)) FROM counts GROUP BY k",
                "cannot be used in a GROUP BY over",
            ),
            (
                "k, COUNT(*) FILTER (WHERE CAST(EVENT_DATE() AS STRING) > 'a') FROM counts GROUP BY k",
                "cannot be used in a GROUP BY over",
            ),
            (
                "k, COUNT(*) FILTER (WHERE CAST(EVENT_TIMESTAMP() AS BIGINT) > uses) FROM counts GROUP BY k",
                "cannot be used in a GROUP BY over",
            ),
            (
                "k, FIRST_VALUE(v) FROM counts GROUP BY k",
                "FIRST_VALUE(...) needs ORDER BY",
            ),
            (
                "k, LAST_VALUE(v) FROM counts GROUP BY k",
                "LAST_VALUE(...) needs ORDER BY",
            ),
            (
                "k, MAX(last) FROM counts GROUP BY k HAVING MAX(last) > EVENT_TIMESTAMP() - INTERVAL '30' MINUTE",
                "after a GROUP BY over another GROUP BY's changes",
            ),
        ] {
            let script = format!(
                "{SOURCE}{sink}
                 CREATE VIEW counts AS SELECT k, v, COUNT(*) AS uses, MAX(ts) AS last FROM events GROUP BY k, v;
                 INSERT INTO out SELECT {select};"
            );
            let err = pipeline(&script).await.err().map(|e| format!("{e:#}"));
            let err = err.unwrap_or_else(|| panic!("{select} should be refused"));
            assert!(err.contains(reason), "{select}: {err}");
        }
        // An explicit order is accepted, and a window after the first GROUP BY is not.
        let ordered = format!(
            "{SOURCE}{sink}{COUNTS}
             INSERT INTO out SELECT k, FIRST_VALUE(uses ORDER BY uses DESC, v) FROM counts GROUP BY k;"
        );
        pipeline(&ordered).await.unwrap();
        let window = format!(
            "{SOURCE}{sink}{COUNTS}
             INSERT INTO out SELECT k, COUNT(*) FROM counts GROUP BY k, TUMBLE(INTERVAL '1' HOUR);"
        );
        let err = pipeline(&window).await.err().unwrap().to_string();
        assert!(err.contains("window after a continuously updated GROUP BY"), "{err}");
    }
}

mod broker {
    use crate::kafka::{broker, config, timed, topic};
    use bytes::Bytes;
    use koral::kafka::{Client, Record, StartOffset};
    use std::collections::{BTreeMap, HashMap};
    use std::time::Duration;

    fn job(input: &str, output: &str, bounded: bool) -> String {
        let b = broker();
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE totals (k STRING, n BIGINT, total BIGINT, top BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             INSERT INTO totals SELECT k, COUNT(*), SUM(v), MAX(v) FROM events GROUP BY k;"
        )
    }

    /// Produce `n` events over `keys` keys across eight partitions, in batches, updating
    /// the independent model: per key, (count, sum, max).
    async fn produce(client: &Client, topic: &str, n: usize, keys: usize) -> BTreeMap<String, (i64, i64, i64)> {
        crate::kafka::create_topic(topic, 8).await;
        let names: Vec<String> = (0..keys).map(|k| format!("key-{k}")).collect();
        let mut model: std::collections::HashMap<String, (i64, i64, i64)> = std::collections::HashMap::new();
        for from in (0..n).step_by(20_000) {
            let end = (from + 20_000).min(n);
            let mut parts: Vec<Vec<Record>> = (0..8).map(|_| Vec::new()).collect();
            for i in from..end {
                let k = &names[(i * 7919) % keys];
                let v = (i % 1000) as i64;
                let e = model.entry(k.clone()).or_insert((0, 0, i64::MIN));
                e.0 += 1;
                e.1 += v;
                e.2 = e.2.max(v);
                parts[i % 8].push(Record {
                    offset: 0,
                    timestamp: crate::now_ms(),
                    key: None,
                    value: Some(Bytes::from(format!(r#"{{"k":"{k}","v":{v}}}"#))),
                });
            }
            for (p, records) in parts.into_iter().enumerate() {
                if !records.is_empty() {
                    client.produce(topic, p as i32, &records).await.unwrap();
                }
            }
        }
        model.into_iter().collect()
    }

    /// The latest row per key across all partitions, checking each key stays in one
    /// partition and that the record key is the row's key.
    async fn latest(client: &Client, topic: &str, partitions: i32) -> BTreeMap<String, (i64, i64, i64)> {
        let mut out = BTreeMap::new();
        let mut partition_of: HashMap<String, i32> = HashMap::new();
        for p in 0..partitions {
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
                    let row: serde_json::Value = serde_json::from_slice(r.value.as_ref().unwrap()).unwrap();
                    let key: serde_json::Value = serde_json::from_slice(r.key.as_ref().unwrap()).unwrap();
                    let k = row["k"].as_str().unwrap().to_string();
                    assert_eq!(key, serde_json::json!({"k": k}));
                    assert_eq!(
                        *partition_of.entry(k.clone()).or_insert(p),
                        p,
                        "{k} is in one partition"
                    );
                    out.insert(
                        k,
                        (
                            row["n"].as_i64().unwrap(),
                            row["total"].as_i64().unwrap(),
                            row["top"].as_i64().unwrap(),
                        ),
                    );
                }
            }
        }
        out
    }

    /// Throughput, for the PR: `cargo test --release --test it group_by::broker::throughput -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn throughput() {
        let client = Client::new(&broker());
        let input = topic("events");
        let (n, keys) = (10_000_000, 100_000);
        let model = produce(&client, &input, n, keys).await;
        // Every group in memory; then a cache a tenth of the keys with a checkpoint every
        // 200 ms, so groups are written back, evicted and read again throughout.
        for (cache, interval_ms) in [(koral::group::CACHE_GROUPS, 10_000), (keys / 10, 200)] {
            let output = topic("totals");
            let dir = tempfile::tempdir().unwrap();
            let job = koral::plan(&job(&input, &output, true)).await.unwrap();
            let (_stop, stopped) = tokio::sync::watch::channel(false);
            let mut config = config(dir.path(), interval_ms);
            config.group_cache = cache;
            let (report, timed) = timed(koral::run(job, &config, stopped)).await;
            let report = report.unwrap();
            let busy = report.keyed_rows.len();
            let with_rows = report.keyed_rows.values().filter(|n| **n > 0).count();
            eprintln!(
                "GROUP BY, cache {cache}, checkpoint every {interval_ms} ms, cores {}: {} events over {keys} keys and 8 partitions in {:?}: {:.0} events/s, CPU/wall {:.2} ({:?} CPU, {:?} wall), steady-state CPU/wall {:.2} (load average {:.1}), {} of {} keyed instances took rows, {} rows written, {} checkpoints",
                config.cores,
                report.rows_read,
                timed.wall,
                report.rows_read as f64 / timed.wall.as_secs_f64(),
                timed.cores(),
                timed.cpu,
                timed.wall,
                timed.steady_cores(),
                timed.load,
                with_rows,
                busy,
                report.rows_written,
                report.checkpoints
            );
            // The benchmark reports its load average with the CPU line: on a shared machine
            // other sessions can take cores, so the line (min(cores, 8) / 2) is checked in
            // the comparison recorded in README, not asserted against a noisy machine.
            assert_eq!(
                with_rows, busy,
                "not every keyed instance took rows: {:?}",
                report.keyed_rows
            );
            assert_eq!(latest(&client, &output, 1).await, model);
        }
    }
}

mod random {
    use crate::kafka::{broker, config, create_topic, run_bounded, topic};
    use bytes::Bytes;
    use koral::kafka::{Client, Record, StartOffset};
    use std::collections::{BTreeMap, BTreeSet};
    use std::time::Duration;

    #[derive(Clone)]
    struct Event {
        k: String,
        v: i64,
        page: String,
        /// Unique, so FIRST_VALUE/LAST_VALUE by event time have one answer.
        ts: i64,
    }

    fn events(from: usize, n: usize, seed: u64) -> Vec<Event> {
        let mut state = seed;
        let mut next = |m: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % m
        };
        (from..from + n)
            .map(|i| Event {
                k: format!("k{}", next(300)),
                v: next(100) as i64,
                page: format!("/p{}", next(20)),
                // Not in order: up to a minute either side of the event's position.
                ts: 1_800_000_000_000 + i as i64 * 1000 + next(120_000) as i64 - 60_000 + (i as i64 % 997),
            })
            .collect()
    }

    #[derive(Debug, PartialEq)]
    struct Row {
        n: i64,
        big_sum: Option<i64>,
        pages: i64,
        first_page: String,
        last_page: String,
        all_pages: String,
    }

    fn model(events: &[Event]) -> BTreeMap<String, Row> {
        let mut by_key: BTreeMap<String, Vec<&Event>> = BTreeMap::new();
        for e in events {
            by_key.entry(e.k.clone()).or_default().push(e);
        }
        by_key
            .into_iter()
            .map(|(k, mut es)| {
                es.sort_by_key(|e| e.ts);
                let big: Vec<i64> = es.iter().map(|e| e.v).filter(|v| *v > 50).collect();
                let row = Row {
                    n: es.len() as i64,
                    big_sum: (!big.is_empty()).then(|| big.iter().sum()),
                    pages: es.iter().map(|e| &e.page).collect::<BTreeSet<_>>().len() as i64,
                    first_page: es[0].page.clone(),
                    last_page: es[es.len() - 1].page.clone(),
                    all_pages: es.iter().map(|e| e.page.as_str()).collect::<Vec<_>>().join(","),
                };
                (k, row)
            })
            .collect()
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
                        serde_json::json!({"k": e.k, "v": e.v, "page": e.page, "ts": e.ts}).to_string(),
                    )),
                })
                .collect();
            for chunk in records.chunks(1000) {
                client.produce(topic, p as i32, chunk).await.unwrap();
            }
        }
    }

    /// The latest row per key, checking each record's key is its row's key and that a
    /// key's updates all go to one partition.
    async fn latest(client: &Client, topic: &str) -> BTreeMap<String, Row> {
        let mut out = BTreeMap::new();
        let mut partition_of: std::collections::HashMap<String, i32> = std::collections::HashMap::new();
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
                    let row: serde_json::Value = serde_json::from_slice(r.value.as_ref().unwrap()).unwrap();
                    let k = row["k"].as_str().unwrap().to_string();
                    let key: serde_json::Value = serde_json::from_slice(r.key.as_ref().unwrap()).unwrap();
                    assert_eq!(key, serde_json::json!({"k": k}));
                    assert_eq!(
                        *partition_of.entry(k.clone()).or_insert(p),
                        p,
                        "{k} is in one partition"
                    );
                    out.insert(
                        k,
                        Row {
                            n: row["n"].as_i64().unwrap(),
                            big_sum: row["big_sum"].as_i64(),
                            pages: row["pages"].as_i64().unwrap(),
                            first_page: row["first_page"].as_str().unwrap().to_string(),
                            last_page: row["last_page"].as_str().unwrap().to_string(),
                            all_pages: row["all_pages"].as_str().unwrap().to_string(),
                        },
                    );
                }
            }
        }
        out
    }

    fn job(input: &str, output: &str, bounded: bool) -> String {
        let b = broker();
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL, page STRING NOT NULL,
                 ts BIGINT NOT NULL, at TIMESTAMP(3) GENERATED ALWAYS AS (CAST(ts AS TIMESTAMP(3))) STORED,
                 WATERMARK FOR at AS at - INTERVAL '2' MINUTE)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE out (k STRING, n BIGINT, big_sum BIGINT, pages BIGINT, first_page STRING,
                 last_page STRING, all_pages STRING, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             INSERT INTO out SELECT k, COUNT(*), SUM(v) FILTER (WHERE v > 50), COUNT(DISTINCT page),
                 FIRST_VALUE(page), LAST_VALUE(page), STRING_AGG(page, ',' ORDER BY at)
               FROM events GROUP BY k;"
        )
    }

    /// Random traffic over three partitions, out of event-time order, with a crash
    /// between checkpoints (so events after the last one are read again), against an
    /// independent model of every aggregate.
    #[tokio::test]
    async fn every_aggregate_matches_the_model_across_a_crash() {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("totals"));
        create_topic(&input, 3).await;
        create_topic(&output, 2).await;
        let first = events(0, 6000, 1);
        produce(&client, &input, &first).await;
        let dir = tempfile::tempdir().unwrap();

        // A first run processes the first events and stops cleanly, checkpointing them.
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&job(&input, &output, false)).await.unwrap();
        let checkpointing = config(dir.path(), 300);
        let running = tokio::spawn(async move { koral::run(plan, &checkpointing, stopped).await });
        while latest(&client, &output).await != model(&first) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();

        // A second run, which never checkpoints, writes results for new events and dies.
        let second = events(6000, 3000, 2);
        produce(&client, &input, &second).await;
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&job(&input, &output, false)).await.unwrap();
        let never = config(dir.path(), 3_600_000);
        let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
        while latest(&client, &output).await == model(&first) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        running.abort();
        let _ = running.await;

        // The restart reads the new events again from the last checkpoint.
        run_bounded(&job(&input, &output, true), dir.path()).await;
        let all: Vec<Event> = first.iter().chain(&second).cloned().collect();
        assert_eq!(latest(&client, &output).await, model(&all));
    }
}

/// A GROUP BY over another GROUP BY's changing result, on a broker: each user's top pages
/// (count each page per user, then rank each user's pages), against a model computed from
/// the events.
mod ranking {
    use crate::kafka::{broker, config, create_topic, topic};
    use bytes::Bytes;
    use koral::kafka::{Client, Record, StartOffset};
    use std::collections::BTreeMap;
    use std::time::Duration;

    /// A page counts for the second job only while it has been used this often or less.
    const CAP: usize = 20;

    #[derive(Clone)]
    struct Event {
        k: String,
        page: String,
        ts: i64,
    }

    /// Every fourth user has two pages, which pass the cap and leave the second job's
    /// result entirely; the rest have twelve, some of which pass it.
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
                let user = next(40);
                let pages = if user % 4 == 0 { 2 } else { 12 };
                Event {
                    k: format!("u{user}"),
                    page: format!("/p{:02}", next(pages)),
                    ts: 1_800_000_000_000 + i as i64 * 1000 + next(120_000) as i64 - 60_000,
                }
            })
            .collect()
    }

    /// Each user's pages by use, most used first, then by name.
    fn ranked(events: &[Event]) -> BTreeMap<String, Vec<(String, usize)>> {
        let mut counts: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
        for e in events {
            *counts
                .entry(e.k.clone())
                .or_default()
                .entry(e.page.clone())
                .or_default() += 1;
        }
        counts
            .into_iter()
            .map(|(k, pages)| {
                let mut pages: Vec<_> = pages.into_iter().collect();
                pages.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                (k, pages)
            })
            .collect()
    }

    /// (top five pages) per user, and (pages used at most CAP times, the two most used
    /// of them) per user that has any.
    type Results = (BTreeMap<String, Vec<String>>, BTreeMap<String, (i64, Vec<String>)>);

    fn model(events: &[Event]) -> Results {
        let mut top = BTreeMap::new();
        let mut capped = BTreeMap::new();
        for (k, pages) in ranked(events) {
            top.insert(k.clone(), pages.iter().take(5).map(|p| p.0.clone()).collect());
            let few: Vec<_> = pages.iter().filter(|p| p.1 <= CAP).collect();
            if !few.is_empty() {
                capped.insert(k, (few.len() as i64, few.iter().take(2).map(|p| p.0.clone()).collect()));
            }
        }
        (top, capped)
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
                        serde_json::json!({"k": e.k, "page": e.page, "ts": e.ts}).to_string(),
                    )),
                })
                .collect();
            for chunk in records.chunks(1000) {
                client.produce(topic, p as i32, chunk).await.unwrap();
            }
        }
    }

    /// The latest row per key of a sink topic; a key whose last record has no value is gone.
    async fn latest(client: &Client, topic: &str) -> BTreeMap<String, serde_json::Value> {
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
                    let k = key["k"].as_str().unwrap().to_string();
                    match r.value {
                        Some(value) => {
                            out.insert(k, serde_json::from_slice(&value).unwrap());
                        }
                        None => {
                            out.remove(&k);
                        }
                    }
                }
            }
        }
        out
    }

    fn strings(value: &serde_json::Value) -> Vec<String> {
        value
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    }

    async fn results(client: &Client, tops: &str, cappeds: &str) -> Results {
        let top = latest(client, tops)
            .await
            .into_iter()
            .map(|(k, row)| (k, strings(&row["top_pages"])))
            .collect();
        let capped = latest(client, cappeds)
            .await
            .into_iter()
            .map(|(k, row)| (k, (row["pages"].as_i64().unwrap(), strings(&row["best"]))))
            .collect();
        (top, capped)
    }

    fn job(input: &str, tops: &str, cappeds: &str, bounded: bool) -> String {
        let b = broker();
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE events (k STRING NOT NULL, page STRING NOT NULL, ts BIGINT NOT NULL,
                 at TIMESTAMP(3) GENERATED ALWAYS AS (CAST(ts AS TIMESTAMP(3))) STORED,
                 WATERMARK FOR at AS at - INTERVAL '2' MINUTE)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE top (k STRING, top_pages ARRAY<STRING>, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{tops}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE TABLE capped (k STRING, pages BIGINT, best ARRAY<STRING>, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{cappeds}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE VIEW page_counts AS SELECT k, page, COUNT(*) AS uses FROM events GROUP BY k, page;
             INSERT INTO top SELECT k, ARRAY_SLICE(ARRAY_AGG(page ORDER BY uses DESC, page), 1, 5) AS top_pages
               FROM page_counts GROUP BY k;
             INSERT INTO capped SELECT k, COUNT(*) AS pages, ARRAY_SLICE(ARRAY_AGG(page ORDER BY uses DESC, page), 1, 2) AS best
               FROM page_counts WHERE uses <= {CAP} GROUP BY k;"
        )
    }

    /// Random traffic with counts that change rank, tie, cross the top five and the cap
    /// (an update that becomes a delete, a user that leaves the second result), with a
    /// crash between checkpoints: the events after the last one are read again.
    #[tokio::test]
    async fn rankings_match_the_model_across_a_crash() {
        // With the default cache, and with none: every group is read back from the store.
        for cache in [koral::group::CACHE_GROUPS, 0] {
            across_a_crash(cache).await;
        }
    }

    async fn across_a_crash(cache: usize) {
        let client = Client::new(&broker());
        let input = topic("events");
        let (tops, cappeds) = (topic("top"), topic("capped"));
        create_topic(&input, 3).await;
        create_topic(&tops, 2).await;
        create_topic(&cappeds, 2).await;
        let first = events(0, 6000, 1);
        produce(&client, &input, &first).await;
        let dir = tempfile::tempdir().unwrap();
        // The model has every case this test is about.
        let (top, capped) = model(&first);
        assert!(top.len() == 40 && capped.len() < 40 && capped.len() > 20);

        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&job(&input, &tops, &cappeds, false)).await.unwrap();
        let mut checkpointing = config(dir.path(), 300);
        checkpointing.group_cache = cache;
        let running = tokio::spawn(async move { koral::run(plan, &checkpointing, stopped).await });
        while results(&client, &tops, &cappeds).await != model(&first) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();

        // A second run, which never checkpoints, writes results for new events and dies.
        let second = events(6000, 3000, 2);
        produce(&client, &input, &second).await;
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&job(&input, &tops, &cappeds, false)).await.unwrap();
        let mut never = config(dir.path(), 3_600_000);
        never.group_cache = cache;
        let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
        while results(&client, &tops, &cappeds).await == model(&first) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        running.abort();
        let _ = running.await;

        // The restart reads the new events again from the last checkpoint.
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&job(&input, &tops, &cappeds, true)).await.unwrap();
        let mut finishing = config(dir.path(), 100);
        finishing.group_cache = cache;
        tokio::time::timeout(Duration::from_secs(600), koral::run(plan, &finishing, stopped))
            .await
            .expect("bounded job should finish")
            .unwrap();
        let all: Vec<Event> = first.iter().chain(&second).cloned().collect();
        assert_eq!(results(&client, &tops, &cappeds).await, model(&all));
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

    fn tables(input: &str, output: &str, watermark: bool) -> String {
        let b = broker();
        let watermark = if watermark { ", WATERMARK FOR at AS at" } else { "" };
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT, at TIMESTAMP(3) NOT NULL{watermark})
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                     'scan.bounded.mode' = 'latest-offset');
             CREATE TABLE out (k STRING, f BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE TABLE copy (k STRING)
               WITH ('connector' = 'kafka', 'topic' = '{output}-copy', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');"
        )
    }

    const GROUPED: &str = "INSERT INTO out SELECT k, FIRST_VALUE(v ORDER BY v) FROM events GROUP BY k;";
    const COPY: &str = "INSERT INTO copy SELECT k FROM events;";

    /// A job's stored aggregates are never silently lost when its script changes.
    #[tokio::test]
    async fn a_changed_job_is_refused_rather_than_losing_its_aggregates() {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("out"));
        produce_json(
            &client,
            &input,
            &[serde_json::json!({"k": "a", "v": 1, "at": "2026-12-10T00:00:00"})],
        )
        .await;

        // An INSERT moved ahead of the GROUP BY: its state is no longer claimed.
        let dir = tempfile::tempdir().unwrap();
        run(
            &format!("{}{GROUPED}{COPY}", tables(&input, &output, false)),
            dir.path(),
        )
        .await
        .unwrap();
        let err = run(
            &format!("{}{COPY}{GROUPED}", tables(&input, &output, false)),
            dir.path(),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("INSERTs changed"), "{err}");

        // A GROUP BY added to a job that has already run would miss the events before.
        let dir = tempfile::tempdir().unwrap();
        run(&format!("{}{COPY}", tables(&input, &output, false)), dir.path())
            .await
            .unwrap();
        let err = run(
            &format!("{}{COPY}{GROUPED}", tables(&input, &output, false)),
            dir.path(),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("would miss the events before"), "{err}");

        // Event time changes how FIRST_VALUE stores its state.
        let dir = tempfile::tempdir().unwrap();
        run(&format!("{}{GROUPED}", tables(&input, &output, false)), dir.path())
            .await
            .unwrap();
        let err = run(&format!("{}{GROUPED}", tables(&input, &output, true)), dir.path())
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("query changed"), "{err}");
    }
}

/// State written by the previous format (generic values for every state) is refused.
#[tokio::test]
async fn state_stored_in_the_previous_format_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&script()).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[("a", 1, MIN)]), &mut store).unwrap();
        let mut meta = pipeline.snapshot(&mut store).unwrap();
        let format = meta
            .iter_mut()
            .find(|(k, _)| k.ends_with("/format"))
            .expect("a format is stored");
        assert_eq!(format.1, b"5", "the current format");
        format.1 = b"4".to_vec();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    assert_refused(dir.path()).await;
}

/// A group's stored bytes: the time it was evaluated as of, when it is next due, the row last in its result, then each
/// aggregate's state, all fixed-width numbers, big-endian (a native state is two `u64`s:
/// the value, then the count).
#[tokio::test]
async fn a_group_is_stored_as_fixed_width_numbers() {
    let script = format!(
        "{SOURCE}CREATE TABLE out (k STRING, n BIGINT, total BIGINT, lo BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, COUNT(*), SUM(v), MIN(v) FROM events GROUP BY k;"
    );
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&script).await.unwrap();
    pipeline
        .process(rows(&[("a", 5, MIN), ("a", -3, 2 * MIN)]), &mut store)
        .unwrap();
    let meta = pipeline.snapshot(&mut store).unwrap();
    store.checkpoint(&Default::default(), &meta).unwrap();
    let stored: Vec<_> = (0..4)
        .flat_map(|i| store.scan(&format!("group/0.0/{i}")).unwrap())
        .collect();
    let [(_, bytes)] = stored.as_slice() else {
        panic!("one group is stored, found {}", stored.len());
    };
    // The last row's time, no change due (a flag), then a row was sent (a flag, its length
    // and its bytes).
    assert_eq!(bytes[..8], (2 * MIN).to_be_bytes());
    assert_eq!(bytes[8], 0);
    assert_eq!(bytes[9], 1);
    let row = u32::from_be_bytes(bytes[10..14].try_into().unwrap()) as usize;
    let mut expected = Vec::new();
    for (value, count) in [(0u64, 2u64), (2, 2), (-3i64 as u64, 2)] {
        expected.extend_from_slice(&value.to_be_bytes());
        expected.extend_from_slice(&count.to_be_bytes());
    }
    assert_eq!(bytes[14 + row..], expected);
}
