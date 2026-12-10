//! After a crash, the sink's final state is right, whatever the sink was sent after the
//! last checkpoint: a key's row is written again when the sink is not known to hold it,
//! even if the replay computes the row the checkpoint holds.
//!
//! The broker tests run three jobs on one state directory: a first, stopped cleanly (so
//! its work is checkpointed); a second, which never checkpoints and is aborted once the
//! sink holds what it wrote; and a restart, which reads the second's input again together
//! with new input that undoes it, so a key's row at the end of the replay is the row the
//! checkpoint holds while the sink holds another.

use crate::kafka::{broker, config, create_topic, produce_json, run_bounded, topic};
use koral::kafka::{Client, StartOffset};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

/// The latest row of each key of a one-partition upsert topic; a tombstone removes it.
async fn sink_state(client: &Client, topic: &str) -> BTreeMap<String, Value> {
    client.partitions(topic, true).await.unwrap();
    let end = client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap();
    let mut out = BTreeMap::new();
    let mut offset = 0;
    while offset < end {
        let fetched = client
            .fetch(topic, 0, offset, 1 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        for r in fetched.records {
            let key: Value = serde_json::from_slice(r.key.as_ref().unwrap()).unwrap();
            let key = key["k"].as_str().unwrap().to_string();
            match &r.value {
                Some(value) => out.insert(key, serde_json::from_slice(value).unwrap()),
                None => out.remove(&key),
            };
        }
    }
    out
}

/// Wait until the sink holds exactly `expected`.
async fn until(client: &Client, topic: &str, expected: &BTreeMap<String, Value>) {
    let mut last = BTreeMap::new();
    for _ in 0..600 {
        last = sink_state(client, topic).await;
        if &last == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the sink never held {expected:?}; it holds {last:?}");
}

fn event(k: &str, page: &str, v: i64) -> Value {
    json!({"k": k, "page": page, "v": v})
}

fn state(rows: &[(&str, Value)]) -> BTreeMap<String, Value> {
    rows.iter().map(|(k, row)| (k.to_string(), row.clone())).collect()
}

/// The job: `out_columns` is the sink's, `views` and `insert` the query.
fn script(input: &str, output: &str, bounded: bool, out_columns: &str, views: &str, insert: &str) -> String {
    let b = broker();
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TABLE events (k STRING NOT NULL, page STRING NOT NULL, v BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         CREATE TABLE out ({out_columns}, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         {views}
         INSERT INTO out {insert};"
    )
}

/// One crash: `before` is checkpointed and `during` is written to the sink but not
/// checkpointed (the job is aborted); `after` is new input the restart reads with
/// `during`. The sink ends holding `expected`, and held `at_checkpoint` and `at_crash`
/// before.
struct Crash<'a> {
    out_columns: &'a str,
    views: &'a str,
    insert: &'a str,
    before: Vec<Value>,
    at_checkpoint: BTreeMap<String, Value>,
    during: Vec<Value>,
    at_crash: BTreeMap<String, Value>,
    after: Vec<Value>,
    expected: BTreeMap<String, Value>,
}

impl Crash<'_> {
    async fn run(self) {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("totals"));
        create_topic(&input, 1).await;
        create_topic(&output, 1).await;
        let script = |bounded| script(&input, &output, bounded, self.out_columns, self.views, self.insert);
        let dir = tempfile::tempdir().unwrap();

        produce_json(&client, &input, &self.before).await;
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&script(false)).await.unwrap();
        let checkpointing = config(dir.path(), 100);
        let running = tokio::spawn(async move { koral::run(plan, &checkpointing, stopped).await });
        until(&client, &output, &self.at_checkpoint).await;
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();

        produce_json(&client, &input, &self.during).await;
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&script(false)).await.unwrap();
        let never = config(dir.path(), 3_600_000);
        let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
        until(&client, &output, &self.at_crash).await;
        running.abort();
        let _ = running.await;

        // The restart reads `during` again, in the same batch as `after`.
        produce_json(&client, &input, &self.after).await;
        run_bounded(&script(true), dir.path()).await;
        assert_eq!(sink_state(&client, &output).await, self.expected);
    }
}

/// a: 10, then 15 (not checkpointed), then 10 again in the replay. b: no row, then a row
/// (not checkpointed), then no row again in the replay (b has a group, c has none).
#[tokio::test]
async fn a_group_by_replays_to_the_row_the_checkpoint_holds() {
    Crash {
        out_columns: "k STRING, total BIGINT",
        views: "",
        insert: "SELECT k, SUM(v) AS total FROM events GROUP BY k HAVING SUM(v) > 0",
        before: vec![event("a", "p", 10), event("b", "p", 3), event("b", "p", -3)],
        at_checkpoint: state(&[("a", json!({"k": "a", "total": 10}))]),
        during: vec![event("a", "p", 5), event("b", "p", 5), event("c", "p", 4)],
        at_crash: state(&[
            ("a", json!({"k": "a", "total": 15})),
            ("b", json!({"k": "b", "total": 5})),
            ("c", json!({"k": "c", "total": 4})),
        ]),
        after: vec![event("a", "p", -5), event("b", "p", -5), event("c", "p", -4)],
        expected: state(&[("a", json!({"k": "a", "total": 10}))]),
    }
    .run()
    .await;
}

/// The same, one GROUP BY on top of another's changes: a's page total returns to 10, so
/// the upstream row is the one the checkpoint holds, and the downstream group must still
/// be written (once: not 20, not 15).
#[tokio::test]
async fn a_group_by_over_changes_replays_to_the_row_the_checkpoint_holds() {
    Crash {
        out_columns: "k STRING, pages BIGINT, total BIGINT",
        views: "CREATE VIEW per_page AS SELECT k, page, SUM(v) AS s FROM events GROUP BY k, page;",
        insert: "SELECT k, COUNT(*) AS pages, SUM(s) AS total FROM per_page GROUP BY k HAVING SUM(s) > 0",
        before: vec![event("a", "p", 10), event("b", "p", 3), event("b", "p", -3)],
        at_checkpoint: state(&[("a", json!({"k": "a", "pages": 1, "total": 10}))]),
        during: vec![event("a", "p", 5), event("b", "p", 5), event("c", "p", 4)],
        at_crash: state(&[
            ("a", json!({"k": "a", "pages": 1, "total": 15})),
            ("b", json!({"k": "b", "pages": 1, "total": 5})),
            ("c", json!({"k": "c", "pages": 1, "total": 4})),
        ]),
        after: vec![event("a", "p", -5), event("b", "p", -5), event("c", "p", -4)],
        expected: state(&[("a", json!({"k": "a", "pages": 1, "total": 10}))]),
    }
    .run()
    .await;
}

/// A join: a's left row, d's right row, b's and c's (leaving) left rows return to what
/// the checkpoint holds.
#[tokio::test]
async fn a_join_replays_to_the_row_the_checkpoint_holds() {
    Crash {
        out_columns: "k STRING, l BIGINT, r BIGINT",
        views: "CREATE VIEW lhs AS SELECT k, SUM(v) AS l FROM events WHERE page = 'l' GROUP BY k HAVING SUM(v) > 0;
                CREATE VIEW rhs AS SELECT k, SUM(v) AS r FROM events WHERE page = 'r' GROUP BY k;",
        insert: "SELECT a.k, a.l, b.r FROM lhs a LEFT JOIN rhs b ON b.k = a.k",
        before: vec![
            event("a", "l", 10),
            event("d", "l", 1),
            event("d", "r", 10),
            event("b", "l", 3),
            event("b", "l", -3),
        ],
        at_checkpoint: state(&[
            ("a", json!({"k": "a", "l": 10, "r": null})),
            ("d", json!({"k": "d", "l": 1, "r": 10})),
        ]),
        during: vec![
            event("a", "l", 5),
            event("d", "r", 5),
            event("b", "l", 5),
            event("c", "l", 4),
        ],
        at_crash: state(&[
            ("a", json!({"k": "a", "l": 15, "r": null})),
            ("d", json!({"k": "d", "l": 1, "r": 15})),
            ("b", json!({"k": "b", "l": 5, "r": null})),
            ("c", json!({"k": "c", "l": 4, "r": null})),
        ]),
        after: vec![
            event("a", "l", -5),
            event("d", "r", -5),
            event("b", "l", -5),
            event("c", "l", -4),
        ],
        expected: state(&[
            ("a", json!({"k": "a", "l": 10, "r": null})),
            ("d", json!({"k": "d", "l": 1, "r": 10})),
        ]),
    }
    .run()
    .await;
}

/// A crash before the job's first checkpoint: the restart reads everything again, and a
/// key the sink holds a row for (b, which the replay finds absent, and a, whose sum
/// returns to what the sink held first) must not stay stale.
#[tokio::test]
async fn a_crash_before_the_first_checkpoint_leaves_no_stale_row() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("totals"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    let script = |bounded| {
        script(
            &input,
            &output,
            bounded,
            "k STRING, total BIGINT",
            "",
            "SELECT k, SUM(v) AS total FROM events GROUP BY k HAVING SUM(v) > 0",
        )
    };
    let dir = tempfile::tempdir().unwrap();

    // Never checkpoints: the sink holds a and b, and the job dies.
    produce_json(&client, &input, &[event("a", "p", 10), event("b", "p", 5)]).await;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let plan = koral::plan(&script(false)).await.unwrap();
    let never = config(dir.path(), 3_600_000);
    let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
    until(
        &client,
        &output,
        &state(&[
            ("a", json!({"k": "a", "total": 10})),
            ("b", json!({"k": "b", "total": 5})),
        ]),
    )
    .await;
    running.abort();
    let _ = running.await;

    // The restart has no checkpoint, so it reads from the start: b ends absent.
    produce_json(&client, &input, &[event("b", "p", -5)]).await;
    run_bounded(&script(true), dir.path()).await;
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[("a", json!({"k": "a", "total": 10}))])
    );
}

/// A job's first run, with no earlier run of it, writes nothing extra: a key that is
/// never in the result is not deleted.
#[tokio::test]
async fn a_first_run_writes_no_deletes_for_keys_that_were_never_in_the_result() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("totals"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    produce_json(&client, &input, &[event("a", "p", 10), event("b", "p", -5)]).await;
    let script = script(
        &input,
        &output,
        true,
        "k STRING, total BIGINT",
        "",
        "SELECT k, SUM(v) AS total FROM events GROUP BY k HAVING SUM(v) > 0",
    );
    let dir = tempfile::tempdir().unwrap();
    let report = run_bounded(&script, dir.path()).await;
    assert_eq!(report.rows_written, 1, "only a is written");
}
/// the upstream row returns to the checkpoint's, but in the crashed run it moved
/// to another downstream group, which the replay never touches.
#[tokio::test]
async fn an_upstream_row_moved_to_another_group_is_restored_on_both_groups() {
    Crash {
        out_columns: "k STRING, users BIGINT",
        views: "CREATE VIEW latest AS SELECT page AS u, CASE WHEN SUM(v) > 0 THEN 'r2' ELSE 'r1' END AS region FROM events GROUP BY page;",
        insert: "SELECT region AS k, COUNT(*) AS users FROM latest GROUP BY region",
        before: vec![event("x", "u1", 0)],
        at_checkpoint: state(&[("r1", json!({"k": "r1", "users": 1}))]),
        during: vec![event("x", "u1", 5)],
        at_crash: state(&[("r2", json!({"k": "r2", "users": 1}))]),
        after: vec![event("x", "u1", -5)],
        expected: state(&[("r1", json!({"k": "r1", "users": 1}))]),
    }
    .run()
    .await;
}

/// upstream key absent at the checkpoint, present after it, absent on replay.
#[tokio::test]
async fn an_upstream_key_absent_present_absent_restores_the_downstream_row() {
    Crash {
        out_columns: "k STRING, pages BIGINT, total BIGINT",
        views: "CREATE VIEW per_page AS SELECT k, page, SUM(v) AS s FROM events GROUP BY k, page HAVING SUM(v) > 0;",
        insert: "SELECT k, COUNT(*) AS pages, SUM(s) AS total FROM per_page GROUP BY k",
        before: vec![event("a", "p", 10), event("a", "q", 3), event("a", "q", -3)],
        at_checkpoint: state(&[("a", json!({"k": "a", "pages": 1, "total": 10}))]),
        during: vec![event("a", "q", 5)],
        at_crash: state(&[("a", json!({"k": "a", "pages": 2, "total": 15}))]),
        after: vec![event("a", "q", -5)],
        expected: state(&[("a", json!({"k": "a", "pages": 1, "total": 10}))]),
    }
    .run()
    .await;
}

/// a join side's row changes (a column the join does not output), so it is not
/// forced, but the combined row equals the checkpoint's while the sink holds another.
#[tokio::test]
async fn a_join_side_that_changed_under_an_equal_combined_row_is_restored() {
    Crash {
        out_columns: "k STRING, l BIGINT, r BIGINT",
        views: "CREATE VIEW lhs AS SELECT k, SUM(v) AS l, COUNT(*) AS n FROM events WHERE page = 'l' GROUP BY k;
                CREATE VIEW rhs AS SELECT k, SUM(v) AS r FROM events WHERE page = 'r' GROUP BY k;",
        insert: "SELECT a.k, CASE WHEN a.n > 0 THEN a.l END AS l, b.r FROM lhs a LEFT JOIN rhs b ON b.k = a.k",
        before: vec![event("a", "l", 10)],
        at_checkpoint: state(&[("a", json!({"k": "a", "l": 10, "r": null}))]),
        during: vec![event("a", "l", 5)],
        at_crash: state(&[("a", json!({"k": "a", "l": 15, "r": null}))]),
        after: vec![event("a", "l", -5)],
        expected: state(&[("a", json!({"k": "a", "l": 10, "r": null}))]),
    }
    .run()
    .await;
}

/// A clean stop checkpoints, which forgets what was logged: the restart rewrites nothing.
#[tokio::test]
async fn a_clean_stop_causes_no_rewrites_on_restart() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("totals"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    let script = |bounded| {
        script(
            &input,
            &output,
            bounded,
            "k STRING, total BIGINT",
            "",
            "SELECT k, SUM(v) AS total FROM events GROUP BY k HAVING SUM(v) > 0",
        )
    };
    let dir = tempfile::tempdir().unwrap();
    produce_json(&client, &input, &[event("a", "p", 10), event("b", "p", -5)]).await;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let plan = koral::plan(&script(false)).await.unwrap();
    let checkpointing = config(dir.path(), 3_600_000);
    let running = tokio::spawn(async move { koral::run(plan, &checkpointing, stopped).await });
    until(&client, &output, &state(&[("a", json!({"k": "a", "total": 10}))])).await;
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();

    let report = run_bounded(&script(true), dir.path()).await;
    assert_eq!(report.rows_written, 0);
    assert_eq!(report.rows_read, 0);
}

/// After a crash the restart writes the logged keys' checkpoint rows once, and no others:
/// b was not touched after the checkpoint.
#[tokio::test]
async fn a_restart_rewrites_exactly_the_keys_written_after_the_checkpoint() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("totals"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    let script = |bounded| {
        script(
            &input,
            &output,
            bounded,
            "k STRING, total BIGINT",
            "",
            "SELECT k, SUM(v) AS total FROM events GROUP BY k",
        )
    };
    let dir = tempfile::tempdir().unwrap();
    produce_json(&client, &input, &[event("a", "p", 10), event("b", "p", 1)]).await;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let plan = koral::plan(&script(false)).await.unwrap();
    let checkpointing = config(dir.path(), 100);
    let running = tokio::spawn(async move { koral::run(plan, &checkpointing, stopped).await });
    until(
        &client,
        &output,
        &state(&[
            ("a", json!({"k": "a", "total": 10})),
            ("b", json!({"k": "b", "total": 1})),
        ]),
    )
    .await;
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();

    produce_json(&client, &input, &[event("a", "p", 5), event("c", "p", 4)]).await;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let plan = koral::plan(&script(false)).await.unwrap();
    let never = config(dir.path(), 3_600_000);
    let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
    until(
        &client,
        &output,
        &state(&[
            ("a", json!({"k": "a", "total": 15})),
            ("b", json!({"k": "b", "total": 1})),
            ("c", json!({"k": "c", "total": 4})),
        ]),
    )
    .await;
    running.abort();
    let _ = running.await;

    // The restart sets a and c to the checkpoint's (a's row, a delete of c), then the
    // replay writes a and c again.
    let report = run_bounded(&script(true), dir.path()).await;
    assert_eq!(report.rows_written, 4);
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[
            ("a", json!({"k": "a", "total": 15})),
            ("b", json!({"k": "b", "total": 1})),
            ("c", json!({"k": "c", "total": 4})),
        ])
    );
}
