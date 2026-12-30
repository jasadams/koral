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
        self.run_with(false).await;
    }

    async fn run_with(self, mini_batch: bool) {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("totals"));
        create_topic(&input, 1).await;
        create_topic(&output, 1).await;
        let script = |bounded| script(&input, &output, bounded, self.out_columns, self.views, self.insert);
        let dir = tempfile::tempdir().unwrap();

        produce_json(&client, &input, &self.before).await;
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&script(false)).await.unwrap();
        let mut checkpointing = config(dir.path(), 100);
        checkpointing.mini_batch_enabled = mini_batch;
        let running = tokio::spawn(async move { koral::run(plan, &checkpointing, stopped).await });
        until(&client, &output, &self.at_checkpoint).await;
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();

        produce_json(&client, &input, &self.during).await;
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&script(false)).await.unwrap();
        let mut never = config(dir.path(), 3_600_000);
        never.mini_batch_enabled = mini_batch;
        let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
        until(&client, &output, &self.at_crash).await;
        running.abort();
        let _ = running.await;

        // The restart reads `during` again, in the same batch as `after`.
        produce_json(&client, &input, &self.after).await;
        let mut finishing = config(dir.path(), 100);
        finishing.mini_batch_enabled = mini_batch;
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&script(true)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(30), koral::run(plan, &finishing, stopped))
            .await
            .expect("bounded job should finish")
            .unwrap();
        assert_eq!(sink_state(&client, &output).await, self.expected);
    }
}

/// 1a: a result equal to the one last in the result at the checkpoint is sent again on
/// the first work of a run, because the sink may hold another row from the crash.
#[tokio::test]
async fn a_crash_resends_a_group_by_result_equal_to_the_checkpoint() {
    Crash {
        out_columns: "k STRING, total BIGINT",
        views: "",
        insert: "SELECT k, SUM(v) AS total FROM events GROUP BY k",
        before: vec![event("a", "p", 10)],
        at_checkpoint: state(&[("a", json!({"k": "a", "total": 10}))]),
        during: vec![event("a", "p", 5)],
        at_crash: state(&[("a", json!({"k": "a", "total": 15}))]),
        after: vec![event("a", "p", -5)],
        expected: state(&[("a", json!({"k": "a", "total": 10}))]),
    }
    .run()
    .await;
}

/// 2: a join resends a combined row equal to the checkpoint's when the replay works the
/// key out first in the run, even though a side changed only under the output row.
#[tokio::test]
async fn a_crash_resends_a_join_combined_row_equal_to_the_checkpoint() {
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

/// 2: a join sends a delete on the first work of a run for a key that is in the result
/// neither at the checkpoint nor after the replay, since the crash may have left its row
/// in the sink.
#[tokio::test]
async fn a_crash_deletes_a_join_key_absent_at_the_checkpoint_and_in_the_replay() {
    Crash {
        out_columns: "k STRING, l BIGINT, r BIGINT",
        views: "CREATE VIEW lhs AS SELECT k, SUM(v) AS l FROM events WHERE page = 'l' GROUP BY k HAVING SUM(v) > 0;
                CREATE VIEW rhs AS SELECT k, SUM(v) AS r FROM events WHERE page = 'r' GROUP BY k;",
        insert: "SELECT a.k, a.l, b.r FROM lhs a LEFT JOIN rhs b ON b.k = a.k",
        before: vec![event("a", "l", 0), event("z", "l", 1)],
        at_checkpoint: state(&[("z", json!({"k": "z", "l": 1, "r": null}))]),
        during: vec![event("a", "l", 5)],
        at_crash: state(&[
            ("z", json!({"k": "z", "l": 1, "r": null})),
            ("a", json!({"k": "a", "l": 5, "r": null})),
        ]),
        after: vec![event("a", "l", -5)],
        expected: state(&[("z", json!({"k": "z", "l": 1, "r": null}))]),
    }
    .run()
    .await;
}

/// 3: a side whose result equals the checkpoint's still reports its key to the join on the
/// first work of a run, so the join hears the key and resends the combined row.
#[tokio::test]
async fn a_crash_resends_a_join_row_when_a_side_equals_the_checkpoint() {
    Crash {
        out_columns: "k STRING, l BIGINT, r BIGINT",
        views: "CREATE VIEW lhs AS SELECT k, SUM(v) AS l FROM events WHERE page = 'l' GROUP BY k;
                CREATE VIEW rhs AS SELECT k, SUM(v) AS r FROM events WHERE page = 'r' GROUP BY k;",
        insert: "SELECT a.k, a.l, b.r FROM lhs a LEFT JOIN rhs b ON b.k = a.k",
        before: vec![event("a", "l", 10), event("a", "r", 1)],
        at_checkpoint: state(&[("a", json!({"k": "a", "l": 10, "r": 1}))]),
        during: vec![event("a", "l", 5)],
        at_crash: state(&[("a", json!({"k": "a", "l": 15, "r": 1}))]),
        after: vec![event("a", "l", -5)],
        expected: state(&[("a", json!({"k": "a", "l": 10, "r": 1}))]),
    }
    .run()
    .await;
}

/// 4, and the known gap until transactions with a `MERGE`: the result changed and
/// changed back since the checkpoint, and the replay reads both changes in one batch, so
/// the MERGE returns no row for the key. Its table is back at the checkpoint's 10, but
/// the last row it sent before the crash stays the latest in the sink.
#[tokio::test]
async fn a_crash_with_a_merged_result_changed_and_changed_back_leaves_the_sink_at_the_crashed_row() {
    Crash {
        out_columns: "k STRING, n BIGINT",
        views: "CREATE STATE TABLE snap (k STRING, n BIGINT, PRIMARY KEY (k));
                CREATE VIEW cur AS SELECT k, SUM(v) AS n FROM events GROUP BY k;
                CREATE VIEW applied AS MERGE INTO snap AS previous USING cur AS latest ON previous.k = latest.k
                  WHEN MATCHED THEN UPDATE SET n = latest.n
                  WHEN NOT MATCHED THEN INSERT (k, n) VALUES (latest.k, latest.n)
                  RETURNING source AS source, old AS old, new AS new, action AS action;",
        insert: "SELECT r.source.k, r.new.n FROM applied r",
        before: vec![event("a", "p", 10)],
        at_checkpoint: state(&[("a", json!({"k": "a", "n": 10}))]),
        during: vec![event("a", "p", 5)],
        at_crash: state(&[("a", json!({"k": "a", "n": 15}))]),
        after: vec![event("a", "p", -5)],
        expected: state(&[("a", json!({"k": "a", "n": 15}))]),
    }
    .run_with(true)
    .await;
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

/// A job's first run assumes it has sent nothing: a key whose result is worked out and
/// is not in the result is deleted, since the sink may hold its row from a crash before
/// the first checkpoint.
#[tokio::test]
async fn a_first_run_sends_a_delete_for_a_key_not_in_the_result() {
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
    assert_eq!(report.rows_written, 2, "a's row and b's delete are written");
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[("a", json!({"k": "a", "total": 10}))])
    );
}
/// Known gap until transactions: the upstream row returns to the checkpoint's group, so
/// that group is written from the checkpoint's state, but the group it moved to in the
/// crashed run is not touched by the replay, so its row in the sink stays out of date
/// until that group next changes.
#[tokio::test]
async fn an_upstream_row_moved_to_another_group_and_back_leaves_that_groups_row_stale() {
    Crash {
        out_columns: "k STRING, users BIGINT",
        views: "CREATE VIEW latest AS SELECT page AS u, CASE WHEN SUM(v) > 0 THEN 'r2' ELSE 'r1' END AS region FROM events GROUP BY page;",
        insert: "SELECT region AS k, COUNT(*) AS users FROM latest GROUP BY region",
        before: vec![event("x", "u1", 0)],
        at_checkpoint: state(&[("r1", json!({"k": "r1", "users": 1}))]),
        during: vec![event("x", "u1", 5)],
        at_crash: state(&[("r2", json!({"k": "r2", "users": 1}))]),
        after: vec![event("x", "u1", -5)],
        expected: state(&[
            ("r1", json!({"k": "r1", "users": 1})),
            ("r2", json!({"k": "r2", "users": 1})),
        ]),
    }
    .run_with(true)
    .await;
}

/// Known gap until transactions: an upstream key absent at the checkpoint, present after
/// it and absent on replay touches neither its old nor new group, so its downstream
/// group's row in the sink stays as the crashed run left it until that group next changes.
#[tokio::test]
async fn an_upstream_key_absent_present_absent_leaves_the_downstream_row_stale() {
    Crash {
        out_columns: "k STRING, pages BIGINT, total BIGINT",
        views: "CREATE VIEW per_page AS SELECT k, page, SUM(v) AS s FROM events GROUP BY k, page HAVING SUM(v) > 0;",
        insert: "SELECT k, COUNT(*) AS pages, SUM(s) AS total FROM per_page GROUP BY k",
        before: vec![event("a", "p", 10), event("a", "q", 3), event("a", "q", -3)],
        at_checkpoint: state(&[("a", json!({"k": "a", "pages": 1, "total": 10}))]),
        during: vec![event("a", "q", 5)],
        at_crash: state(&[("a", json!({"k": "a", "pages": 2, "total": 15}))]),
        after: vec![event("a", "q", -5)],
        expected: state(&[("a", json!({"k": "a", "pages": 2, "total": 15}))]),
    }
    .run_with(true)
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

/// A clean stop checkpoints, and the restart has no input to work out: it writes nothing.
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

/// After a crash the restart sends the keys the replay touches (a and c) once, and does
/// not touch b, which the checkpoint and sink already agree on.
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

    let report = run_bounded(&script(true), dir.path()).await;
    assert_eq!(report.rows_written, 2);
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[
            ("a", json!({"k": "a", "total": 15})),
            ("b", json!({"k": "b", "total": 1})),
            ("c", json!({"k": "c", "total": 4})),
        ])
    );
}

/// A file where 0.2.0 left a log of keys about to be sent: `written/<insert>/<owner>.<epoch>.log`.
fn leftover_written(dir: &std::path::Path) -> (std::path::PathBuf, Vec<u8>) {
    let path = dir.join("written").join("0.0").join("insert-0.0-0.1.log");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    // 0.2.0's log held a query header and key records; the new version reads none of it.
    let bytes = b"Koral 0.2.0 written keys\0not a readable record by this version".to_vec();
    std::fs::write(&path, &bytes).unwrap();
    (path, bytes)
}

/// A leftover `written/` folder from 0.2.0 is ignored: a clean stop carries on, writes
/// nothing when there is no input, and still reads new input.
#[tokio::test]
async fn a_leftover_written_folder_is_ignored() {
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
    produce_json(&client, &input, &[event("a", "p", 10)]).await;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let plan = koral::plan(&script(false)).await.unwrap();
    let checkpointing = config(dir.path(), 100);
    let running = tokio::spawn(async move { koral::run(plan, &checkpointing, stopped).await });
    until(&client, &output, &state(&[("a", json!({"k": "a", "total": 10}))])).await;
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();

    let (leftover, bytes) = leftover_written(dir.path());
    let written = client.resolve_offset(&output, 0, StartOffset::Latest).await.unwrap();
    let report = run_bounded(&script(true), dir.path()).await;
    assert_eq!((report.rows_read, report.rows_written), (0, 0));
    assert_eq!(
        client.resolve_offset(&output, 0, StartOffset::Latest).await.unwrap(),
        written,
        "nothing was sent from the leftover log"
    );
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[("a", json!({"k": "a", "total": 10}))])
    );
    assert!(leftover.exists(), "the leftover folder is left alone");
    assert_eq!(std::fs::read(&leftover).unwrap(), bytes);

    produce_json(&client, &input, &[event("a", "p", 5)]).await;
    run_bounded(&script(true), dir.path()).await;
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[("a", json!({"k": "a", "total": 15}))])
    );
}

/// A state directory written by 0.2.0 (same stored state format) carries on after a
/// crash, with its leftover `written/` folder present.
#[tokio::test]
async fn a_state_directory_written_by_0_2_0_carries_on_after_a_crash() {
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
    produce_json(&client, &input, &[event("a", "p", 10)]).await;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let plan = koral::plan(&script(false)).await.unwrap();
    let checkpointing = config(dir.path(), 100);
    let running = tokio::spawn(async move { koral::run(plan, &checkpointing, stopped).await });
    until(&client, &output, &state(&[("a", json!({"k": "a", "total": 10}))])).await;
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();

    let (leftover, bytes) = leftover_written(dir.path());
    produce_json(&client, &input, &[event("a", "p", 5)]).await;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let plan = koral::plan(&script(false)).await.unwrap();
    let never = config(dir.path(), 3_600_000);
    let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
    until(&client, &output, &state(&[("a", json!({"k": "a", "total": 15}))])).await;
    running.abort();
    let _ = running.await;

    produce_json(&client, &input, &[event("a", "p", -5)]).await;
    run_bounded(&script(true), dir.path()).await;
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[("a", json!({"k": "a", "total": 10}))])
    );
    assert!(leftover.exists());
    assert_eq!(std::fs::read(&leftover).unwrap(), bytes);
}

/// Run `script` (bounded) on the state in `dir` and return why the job failed.
async fn refusal(script: &str, dir: &std::path::Path) -> String {
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(30), koral::run(job, &config(dir, 100), stopped))
        .await
        .expect("a refused job fails at once");
    format!("{:#}", result.expect_err("the job must be refused"))
}

/// Wait until a one-partition topic holds `n` records.
async fn records(topic: &str, n: usize) {
    let client = Client::new(&broker());
    for _ in 0..600 {
        client.partitions(topic, true).await.unwrap();
        if client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap() as usize >= n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{topic} never reached {n} records");
}

/// A MERGE step whose returned rows a trailing WHERE all filters out sends nothing to its
/// sink, and its keys are not carried into a later step that does send.
#[tokio::test]
async fn a_merge_step_that_sends_nothing_sends_nothing() {
    let client = Client::new(&broker());
    let (input, changes, copy) = (topic("events"), topic("changes"), topic("copy"));
    for t in [&input, &changes, &copy] {
        create_topic(t, 1).await;
    }
    let b = broker();
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL, page STRING NOT NULL, v BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
         CREATE TABLE changes (k STRING, n BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{changes}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         CREATE TABLE copy (k STRING, v BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{copy}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE snap (k STRING, n BIGINT, PRIMARY KEY (k));
         CREATE VIEW cur AS SELECT k, SUM(v) AS n FROM events GROUP BY k;
         CREATE VIEW applied AS MERGE INTO snap AS previous USING cur AS latest ON previous.k = latest.k
           WHEN MATCHED THEN UPDATE SET n = latest.n
           WHEN NOT MATCHED THEN INSERT (k, n) VALUES (latest.k, latest.n)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO changes SELECT r.source.k, r.new.n FROM applied r WHERE r.new.n > 100;
         INSERT INTO copy SELECT k, v FROM events;"
    );
    let dir = tempfile::tempdir().unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let plan = koral::plan(&script).await.unwrap();
    let never = config(dir.path(), 3_600_000);
    let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
    // a's sum is 1: the MERGE returns a row, which the WHERE filters out.
    produce_json(&client, &input, &[event("a", "p", 1)]).await;
    records(&copy, 1).await;
    // b's sum is 200: sent.
    produce_json(&client, &input, &[event("b", "p", 200)]).await;
    records(&copy, 2).await;
    records(&changes, 1).await;
    running.abort();
    let _ = running.await;
    let at = client.resolve_offset(&changes, 0, StartOffset::Latest).await.unwrap();
    assert_eq!(at, 1, "only b was sent");
}

/// Two INSERTs of one stateful query into different sinks, in either order.
fn two_sinks(input: &str, first: (&str, &str), second: (&str, &str), bounded: bool) -> String {
    let b = broker();
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    let sink = |name: &str, topic: &str| {
        format!(
            "CREATE TABLE {name} (k STRING, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{topic}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');"
        )
    };
    format!(
        "CREATE TABLE events (k STRING NOT NULL, page STRING NOT NULL, v BIGINT NOT NULL)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
         {} {}
         INSERT INTO {} SELECT k, SUM(v) AS total FROM events GROUP BY k;
         INSERT INTO {} SELECT k, SUM(v) AS total FROM events GROUP BY k;",
        sink("x", first.1),
        sink("y", second.1),
        first.0,
        second.0
    )
}

/// INSERTs whose queries are the same but whose sinks are swapped are not the INSERTs
/// that stored the state: refused after a checkpoint, and after a crash that wrote rows
/// after that checkpoint.
#[tokio::test]
async fn swapped_inserts_with_identical_queries_are_refused() {
    for crashed in [false, true] {
        let client = Client::new(&broker());
        let (input, x, y) = (topic("events"), topic("x"), topic("y"));
        for t in [&input, &x, &y] {
            create_topic(t, 1).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        produce_json(&client, &input, &[event("a", "p", 10)]).await;
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&two_sinks(&input, ("x", &x), ("y", &y), false))
            .await
            .unwrap();
        let first_config = config(&path, 100);
        let running = tokio::spawn(async move { koral::run(plan, &first_config, stopped).await });
        let first = state(&[("a", json!({"k": "a", "total": 10}))]);
        until(&client, &x, &first).await;
        until(&client, &y, &first).await;
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();
        if crashed {
            produce_json(&client, &input, &[event("b", "p", 5)]).await;
            let (_stop, stopped) = tokio::sync::watch::channel(false);
            let plan = koral::plan(&two_sinks(&input, ("x", &x), ("y", &y), false))
                .await
                .unwrap();
            let crashed_config = config(&path, 3_600_000);
            let running = tokio::spawn(async move { koral::run(plan, &crashed_config, stopped).await });
            let both = state(&[
                ("a", json!({"k": "a", "total": 10})),
                ("b", json!({"k": "b", "total": 5})),
            ]);
            until(&client, &x, &both).await;
            until(&client, &y, &both).await;
            running.abort();
            let _ = running.await;
        }
        let error = refusal(&two_sinks(&input, ("y", &y), ("x", &x), true), dir.path()).await;
        assert!(
            error.contains("its query changed since its state was stored")
                && error.contains("needs a new state directory"),
            "crashed {crashed}: {error}"
        );
    }
}
