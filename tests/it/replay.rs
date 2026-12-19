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
use crate::windows::{MIN, SOURCE, pipeline, rows};
use koral::kafka::{Client, StartOffset};
use koral::state::StateStore;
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

/// Run `script` (bounded) on the state in `dir` and return why the job failed.
async fn refusal(script: &str, dir: &std::path::Path) -> String {
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(30), koral::run(job, &config(dir, 100), stopped))
        .await
        .expect("a refused job fails at once");
    format!("{:#}", result.expect_err("the job must be refused"))
}

/// Run `first` on a fresh state directory until its sink holds two keys (a and b, the
/// keys it logged), and abort it before it checkpoints.
async fn crashed_before_a_checkpoint(first: &str, input: &str, output: &str) -> tempfile::TempDir {
    let client = Client::new(&broker());
    let dir = tempfile::tempdir().unwrap();
    produce_json(&client, input, &[event("a", "p", 10), event("b", "p", 5)]).await;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let plan = koral::plan(first).await.unwrap();
    let never = config(dir.path(), 3_600_000);
    let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
    for _ in 0..600 {
        if sink_state(&client, output).await.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    running.abort();
    let _ = running.await;
    dir
}

async fn topics() -> (String, String) {
    let (input, output) = (topic("events"), topic("totals"));
    create_topic(&input, 1).await;
    create_topic(&output, 1).await;
    (input, output)
}

/// Keys logged by a query that has changed are refused with a clear error, not re-emitted
/// through the new query (which would panic, or misread the keys).
#[tokio::test]
async fn logged_keys_of_a_changed_query_are_refused() {
    let (input, output) = topics().await;
    let grouped = script(
        &input,
        &output,
        false,
        "k STRING, total BIGINT",
        "",
        "SELECT k, SUM(v) AS total FROM events GROUP BY k",
    );
    let dir = crashed_before_a_checkpoint(&grouped, &input, &output).await;
    let plain = script(
        &input,
        &output,
        true,
        "k STRING, total BIGINT",
        "",
        "SELECT k, v AS total FROM events",
    );
    let error = refusal(&plain, dir.path()).await;
    assert!(
        error.contains("its query changed since its state was stored") && error.contains("needs a new state directory"),
        "{error}"
    );
}

/// The same GROUP BY with keys of another type: the logged keys cannot be read as the new
/// ones.
#[tokio::test]
async fn logged_keys_of_changed_group_by_keys_are_refused() {
    let (input, output) = topics().await;
    let by_name = script(
        &input,
        &output,
        false,
        "k STRING, total BIGINT",
        "",
        "SELECT k, SUM(v) AS total FROM events GROUP BY k",
    );
    let dir = crashed_before_a_checkpoint(&by_name, &input, &output).await;
    let by_value = script(
        &input,
        &output,
        true,
        "k BIGINT, total BIGINT",
        "",
        "SELECT v AS k, COUNT(*) AS total FROM events GROUP BY v",
    );
    let error = refusal(&by_value, dir.path()).await;
    assert!(
        error.contains("its query changed since its state was stored"),
        "{error}"
    );
}

/// An INSERT that logged keys and is no longer in the job.
#[tokio::test]
async fn logged_keys_of_a_removed_insert_are_refused() {
    let (input, output) = topics().await;
    let other = topic("other");
    create_topic(&other, 1).await;
    let b = broker();
    let tables = |bounded: &str| {
        format!(
            "CREATE TABLE events (k STRING NOT NULL, page STRING NOT NULL, v BIGINT NOT NULL)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE copy (k STRING, v BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{other}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE TABLE out (k STRING, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');"
        )
    };
    let both = format!(
        "{} INSERT INTO copy SELECT k, v FROM events;
         INSERT INTO out SELECT k, SUM(v) AS total FROM events GROUP BY k;",
        tables("")
    );
    let dir = crashed_before_a_checkpoint(&both, &input, &output).await;
    let only_the_first = format!(
        "{} INSERT INTO copy SELECT k, v FROM events;",
        tables(", 'scan.bounded.mode' = 'latest-offset'")
    );
    let error = refusal(&only_the_first, dir.path()).await;
    assert!(
        error.contains("INSERTs changed since its state was stored") && error.contains("needs a new state directory"),
        "{error}"
    );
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

/// A MERGE step whose returned rows a trailing WHERE all filters out sends nothing, so it
/// logs nothing, and its keys are not carried into a later step that does send.
#[tokio::test]
async fn a_merge_step_that_sends_nothing_logs_nothing() {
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
    let store = koral::state::StateStore::open(dir.path()).unwrap();
    assert_eq!(store.written("0.0").unwrap().len(), 1, "only b was sent");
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
/// that stored the state (or logged the keys): refused, after a checkpoint and after a
/// crash that logged keys.
#[tokio::test]
async fn swapped_inserts_with_identical_queries_are_refused() {
    for clean in [true, false] {
        let client = Client::new(&broker());
        let (input, x, y) = (topic("events"), topic("x"), topic("y"));
        for t in [&input, &x, &y] {
            create_topic(t, 1).await;
        }
        let dir = tempfile::tempdir().unwrap();
        produce_json(&client, &input, &[event("a", "p", 10)]).await;
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&two_sinks(&input, ("x", &x), ("y", &y), false))
            .await
            .unwrap();
        let config = config(dir.path(), if clean { 100 } else { 3_600_000 });
        let running = tokio::spawn(async move { koral::run(plan, &config, stopped).await });
        let held = state(&[("a", json!({"k": "a", "total": 10}))]);
        until(&client, &x, &held).await;
        until(&client, &y, &held).await;
        if clean {
            stop.send(true).unwrap();
            running.await.unwrap().unwrap();
        } else {
            running.abort();
            let _ = running.await;
        }
        let error = refusal(&two_sinks(&input, ("y", &y), ("x", &x), true), dir.path()).await;
        assert!(
            error.contains("its query changed since its state was stored")
                && error.contains("needs a new state directory"),
            "clean {clean}: {error}"
        );
    }
}

/// A key written in many steps between checkpoints is logged once, and a step whose keys
/// are all logged commits nothing; after a checkpoint the key is logged again.
#[tokio::test]
async fn a_key_written_in_many_steps_is_logged_once_per_checkpoint() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, SUM(v) AS total FROM events GROUP BY k;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let step = |pipeline: &mut koral::pipeline::Pipeline, store: &mut StateStore, batch: &[(&str, i64, i64)]| {
        pipeline.process(rows(batch), store).unwrap();
        let written = pipeline.take_written();
        pipeline.log_written(store, written).unwrap()
    };
    // Each step changes a's total, so a is written every step.
    assert_eq!(step(&mut pipeline, &mut store, &[("a", 1, MIN)]), 1);
    assert_eq!(
        step(&mut pipeline, &mut store, &[("a", 1, 2 * MIN)]),
        0,
        "no new key: no commit"
    );
    assert_eq!(step(&mut pipeline, &mut store, &[("a", 1, 3 * MIN)]), 0);
    // A new key is logged, a again is not.
    assert_eq!(
        step(&mut pipeline, &mut store, &[("a", 1, 4 * MIN), ("b", 1, 4 * MIN)]),
        1
    );
    assert_eq!(store.written("0.0").unwrap().len(), 2);
    // A checkpoint clears the log, and the set with it.
    let meta = pipeline.snapshot(&mut store).unwrap();
    store.checkpoint(&Default::default(), &meta).unwrap();
    pipeline.forget_logged();
    assert!(store.written("0.0").unwrap().is_empty());
    assert_eq!(step(&mut pipeline, &mut store, &[("a", 1, 5 * MIN)]), 1);
    assert_eq!(store.written("0.0").unwrap().len(), 1);
}

/// Run a one-key GROUP BY job on `dir` (never checkpointing unless `clean`) until the sink
/// holds a=10, then abort it, or stop it cleanly. Returns the path of its log.
async fn run_to_a_row(input: &str, output: &str, dir: &std::path::Path, clean: bool) -> std::path::PathBuf {
    let client = Client::new(&broker());
    let plan = koral::plan(&script(
        input,
        output,
        false,
        "k STRING, total BIGINT",
        "",
        "SELECT k, SUM(v) AS total FROM events GROUP BY k",
    ))
    .await
    .unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let config = config(dir, 3_600_000);
    let running = tokio::spawn(async move { koral::run(plan, &config, stopped).await });
    until(&client, output, &state(&[("a", json!({"k": "a", "total": 10}))])).await;
    // The one log the run's instance wrote for INSERT 0.0.
    let log = std::fs::read_dir(dir.join("written").join("0.0"))
        .unwrap()
        .next()
        .expect("the run logged keys")
        .unwrap()
        .path();
    if clean {
        // The log, as a crash just before the checkpoint's clearing would leave it.
        let kept = dir.join("kept.log");
        std::fs::copy(&log, &kept).unwrap();
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();
        assert!(!log.exists(), "a checkpoint removes the log");
        std::fs::create_dir_all(log.parent().unwrap()).unwrap();
        std::fs::rename(&kept, &log).unwrap();
    } else {
        running.abort();
        let _ = running.await;
    }
    log
}

/// A last record cut short (the process died writing it, before its sync and so before its
/// rows were sent) is ignored: the restart still sets the keys before it.
#[tokio::test]
async fn a_torn_trailing_record_in_the_log_is_ignored() {
    let (input, output) = topics().await;
    let client = Client::new(&broker());
    produce_json(&client, &input, &[event("a", "p", 10)]).await;
    let dir = tempfile::tempdir().unwrap();
    let log = run_to_a_row(&input, &output, dir.path(), false).await;
    // A record that says it is 100 bytes long, with 3 of them.
    let mut file = std::fs::OpenOptions::new().append(true).open(&log).unwrap();
    std::io::Write::write_all(&mut file, &[100, 0, 0, 0, 1, 2, 3]).unwrap();
    drop(file);
    // Before its first checkpoint, the crashed job's rows are all taken back (a's is
    // deleted), then the replay writes a's row again.
    let report = run_bounded(
        &script(
            &input,
            &output,
            true,
            "k STRING, total BIGINT",
            "",
            "SELECT k, SUM(v) AS total FROM events GROUP BY k",
        ),
        dir.path(),
    )
    .await;
    assert_eq!(report.rows_written, 2);
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[("a", json!({"k": "a", "total": 10}))])
    );
    assert!(!log.exists(), "the restart removes the log");
}

/// A crash between a checkpoint's store commit and the removal of the log leaves keys
/// whose checkpoint rows are what the sink holds: re-emitting them changes nothing.
#[tokio::test]
async fn a_log_left_after_a_checkpoint_re_emits_only_the_checkpoints_rows() {
    let (input, output) = topics().await;
    let client = Client::new(&broker());
    produce_json(&client, &input, &[event("a", "p", 10)]).await;
    let dir = tempfile::tempdir().unwrap();
    run_to_a_row(&input, &output, dir.path(), true).await;
    let report = run_bounded(
        &script(
            &input,
            &output,
            true,
            "k STRING, total BIGINT",
            "",
            "SELECT k, SUM(v) AS total FROM events GROUP BY k",
        ),
        dir.path(),
    )
    .await;
    // Only a's checkpoint row again, and nothing is read.
    assert_eq!(report.rows_written, 1);
    assert_eq!(report.rows_read, 0);
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[("a", json!({"k": "a", "total": 10}))])
    );
}

fn grouped(input: &str, output: &str, bounded: bool) -> String {
    script(
        input,
        output,
        bounded,
        "k STRING, total BIGINT",
        "",
        "SELECT k, SUM(v) AS total FROM events GROUP BY k",
    )
}

/// Run `grouped` on `dir` to its end (bounded) and return the result, whatever it was.
async fn restart(input: &str, output: &str, dir: &std::path::Path) -> koral::Result<koral::JobReport> {
    let plan = koral::plan(&grouped(input, output, true)).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let config = config(dir, 100);
    tokio::spawn(async move { koral::run(plan, &config, stopped).await })
        .await
        .expect("the restart did not panic")
}

/// A log torn after its header: the next run must not append after the partial record,
/// or its own keys are lost to the next restart.
#[tokio::test]
async fn a_log_torn_after_its_header_is_not_appended_to() {
    let (input, output) = topics().await;
    let client = Client::new(&broker());
    produce_json(&client, &input, &[event("a", "p", 10)]).await;
    let dir = tempfile::tempdir().unwrap();
    let log = run_to_a_row(&input, &output, dir.path(), false).await;
    // The header, and 6 bytes of what follows.
    let bytes = std::fs::read(&log).unwrap();
    let header = 8 + u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    std::fs::write(&log, &bytes[..header + 6]).unwrap();

    // The next run replays from the start, writes a and b, and crashes.
    produce_json(&client, &input, &[event("b", "p", 5)]).await;
    let plan = koral::plan(&grouped(&input, &output, false)).await.unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let never = config(dir.path(), 3_600_000);
    let running = tokio::spawn(async move { koral::run(plan, &never, stopped).await });
    let both = state(&[
        ("a", json!({"k": "a", "total": 10})),
        ("b", json!({"k": "b", "total": 5})),
    ]);
    until(&client, &output, &both).await;
    running.abort();
    let _ = running.await;
    assert_eq!(
        StateStore::open(dir.path()).unwrap().written("0.0").unwrap().len(),
        2,
        "the second run's keys a and b are readable"
    );

    // Its crash is recovered: b's row, which the crash left at 5, ends at 0.
    produce_json(&client, &input, &[event("b", "p", -5)]).await;
    restart(&input, &output, dir.path()).await.unwrap();
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[
            ("a", json!({"k": "a", "total": 10})),
            ("b", json!({"k": "b", "total": 0}))
        ])
    );
    assert!(!log.exists());
}

/// What a crash leaves after the last synced append: the restart reads what came before,
/// does not panic, and removes the log.
async fn a_bad_tail_is_dropped(tail: &[u8]) {
    let (input, output) = topics().await;
    let client = Client::new(&broker());
    produce_json(&client, &input, &[event("a", "p", 10)]).await;
    let dir = tempfile::tempdir().unwrap();
    let log = run_to_a_row(&input, &output, dir.path(), false).await;
    let mut file = std::fs::OpenOptions::new().append(true).open(&log).unwrap();
    std::io::Write::write_all(&mut file, tail).unwrap();
    drop(file);
    produce_json(&client, &input, &[event("a", "p", -10)]).await;
    restart(&input, &output, dir.path()).await.unwrap();
    // a's events add up to 0.
    assert_eq!(
        sink_state(&client, &output).await,
        state(&[("a", json!({"k": "a", "total": 0}))])
    );
    assert!(!log.exists());
}

#[tokio::test]
async fn a_zero_filled_tail_in_the_log_is_dropped() {
    a_bad_tail_is_dropped(&[0u8; 8]).await;
}

#[tokio::test]
async fn a_garbage_tail_in_the_log_is_dropped() {
    // A length that fits, with a checksum that does not match.
    a_bad_tail_is_dropped(&[4, 0, 0, 0, 9, 9, 9, 9, 1, 2, 3, 4]).await;
    // And a length that does not.
    a_bad_tail_is_dropped(&[0xAB; 40]).await;
}
