//! `NTH_VALUE(x, n ORDER BY y)` keeps its ordering: the nth value in `y` order, ties in
//! arrival order, in session and tumbling windows and in a continuously updated `GROUP BY`.

use crate::windows::{MIN, advance, pipeline, text};
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use koral::pipeline::Rows;
use koral::state::StateStore;
use std::sync::Arc;

const SOURCE: &str = "
    CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL, y BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
      WATERMARK FOR ts AS ts)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
";

/// Rows of (key, value, order key, event time in ms).
fn events(rows: &[(&str, i64, i64, i64)]) -> Rows {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        Field::new("v", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
    ]));
    let keys = StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let keys = datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            keys,
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            Arc::new(TimestampMillisecondArray::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Rows {
        batch,
        times: Some(Int64Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
        watermarks: None,
        judged: None,
        keys: None,
    }
}

/// Four events whose order key is not their arrival order, and whose two smallest order
/// keys tie. The second in ascending order is the last to arrive (v=400); the second in
/// descending order is v=300; the second to arrive is v=200.
const OUT_OF_ORDER: &[(&str, i64, i64, i64)] = &[
    ("a", 100, 30, 0),
    ("a", 200, 10, MIN),
    ("a", 300, 20, 2 * MIN),
    ("a", 400, 10, 3 * MIN),
];

const EXPECTED: &str = "a|400|300|200|100";

fn script(window: &str) -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, n2 BIGINT, n2_desc BIGINT, no_order BIGINT, last_by_y BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW w AS SELECT k, {window} AS w,
          NTH_VALUE(v, 2 ORDER BY y) AS n2,
          NTH_VALUE(v, 2 ORDER BY y DESC) AS n2_desc,
          NTH_VALUE(v, 2) AS no_order,
          NTH_VALUE(v, -1 ORDER BY y) AS last_by_y
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, n2, n2_desc, no_order, last_by_y FROM w;"
    )
}

#[tokio::test]
async fn session_windows_take_the_nth_value_in_order_by_order() {
    let mut pipeline = pipeline(&script("SESSION(INTERVAL '30 minutes')")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // A batch's rows are added as a run; the order keys decide, not arrival.
    pipeline.process(events(OUT_OF_ORDER), &mut store).unwrap();
    assert_eq!(advance(&mut pipeline, i64::MAX, &mut store), [EXPECTED]);
}

#[tokio::test]
async fn tumbling_windows_take_the_nth_value_in_order_by_order() {
    let mut pipeline = pipeline(&script("TUMBLE(INTERVAL '10 minutes')")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    pipeline.process(events(OUT_OF_ORDER), &mut store).unwrap();
    assert_eq!(advance(&mut pipeline, i64::MAX, &mut store), [EXPECTED]);
}

/// A checkpointed window keeps the ordering of the rows it already holds.
#[tokio::test]
async fn window_nth_value_with_order_by_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&script("SESSION(INTERVAL '30 minutes')")).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(events(&OUT_OF_ORDER[..2]), &mut store).unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&script("SESSION(INTERVAL '30 minutes')")).await.unwrap();
    pipeline.restore(&store).unwrap();
    pipeline.process(events(&OUT_OF_ORDER[2..]), &mut store).unwrap();
    assert_eq!(advance(&mut pipeline, i64::MAX, &mut store), [EXPECTED]);
}

const GROUPED: &str = "CREATE TABLE out (k STRING, n BIGINT, n2 BIGINT, n2_desc BIGINT, no_order BIGINT,
      PRIMARY KEY (k) NOT ENFORCED)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";

fn grouped() -> String {
    format!(
        "{SOURCE}{GROUPED}
        INSERT INTO out SELECT k, COUNT(*), NTH_VALUE(v, 2 ORDER BY y), NTH_VALUE(v, 2 ORDER BY y DESC),
          NTH_VALUE(v, 2) FROM events GROUP BY k;"
    )
}

/// A continuously updated `GROUP BY` with one aggregate expression.
fn single(expr: &str) -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, x BIGINT, PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT k, {expr} FROM events GROUP BY k;"
    )
}

#[tokio::test]
async fn a_group_by_takes_the_nth_value_in_order_by_order() {
    let mut pipeline = pipeline(&grouped()).await.unwrap();
    pipeline.set_mini_batch_enabled(true);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    pipeline.process(events(&OUT_OF_ORDER[..2]), &mut store).unwrap();
    let out = pipeline.process(events(&OUT_OF_ORDER[2..]), &mut store).unwrap();
    assert_eq!(text(&out), ["a|4|400|300|200"]);
}

#[tokio::test]
async fn group_nth_value_with_order_by_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&grouped()).await.unwrap();
        pipeline.set_mini_batch_enabled(true);
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(events(&OUT_OF_ORDER[..2]), &mut store).unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&grouped()).await.unwrap();
    pipeline.set_mini_batch_enabled(true);
    pipeline.restore(&store).unwrap();
    let out = pipeline.process(events(&OUT_OF_ORDER[2..]), &mut store).unwrap();
    assert_eq!(text(&out), ["a|4|400|300|200"]);
}

/// A checkpoint written before a collection or unordered `NTH_VALUE` took the arrival key
/// has no arrival numbers in its state; it is refused as stored by an earlier version, not
/// misread. KOR-71 wrote the ordered `NTH_VALUE`'s marker, which strips too.
#[tokio::test]
async fn state_stored_before_nth_value_was_ordered_is_refused() {
    const MARKER: &str = "\naggregates ordered by arrival last";
    const KOR_71_MARKER: &str = "\nNTH_VALUE ordered: arrival last";
    for script in [script("SESSION(INTERVAL '30 minutes')"), grouped()] {
        // KOR-71's definition: its ordered NTH_VALUE's marker stayed, the arrival marker
        // was not written. Before KOR-71: neither marker.
        for older in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            {
                let mut pipeline = pipeline(&script).await.unwrap();
                let mut store = StateStore::open(dir.path()).unwrap();
                pipeline.process(events(&OUT_OF_ORDER[..2]), &mut store).unwrap();
                let mut meta = pipeline.snapshot(&mut store).unwrap();
                let mut stripped = false;
                for (key, value) in &mut meta {
                    if !key.ends_with("/definition") {
                        continue;
                    }
                    let definition = String::from_utf8(value.clone()).unwrap();
                    if definition.contains(MARKER) {
                        let mut definition = definition.replacen(MARKER, "", 1);
                        if older {
                            definition = definition.replacen(KOR_71_MARKER, "", 1);
                        }
                        *value = definition.into_bytes();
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
}

/// An ordered `NTH_VALUE`'s state is the one KOR-71 stored: its definition keeps KOR-71's
/// marker and does not gain the arrival marker, so a checkpoint written then is still read.
#[tokio::test]
async fn an_ordered_nth_values_kor_71_marker_still_describes_its_state() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, second BIGINT, PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT k, NTH_VALUE(v, 2 ORDER BY y) FROM events GROUP BY k;"
    );
    let dir = tempfile::tempdir().unwrap();
    let mut first = pipeline(&script).await.unwrap();
    first.set_mini_batch_enabled(true);
    let mut store = StateStore::open(dir.path()).unwrap();
    first.process(events(&OUT_OF_ORDER[..2]), &mut store).unwrap();
    let meta = first.snapshot(&mut store).unwrap();
    let definition = meta
        .iter()
        .find(|(key, _)| key.ends_with("/definition"))
        .map(|(_, value)| String::from_utf8(value.clone()).unwrap())
        .expect("the operator stores its definition");
    assert!(
        definition.contains("\nNTH_VALUE ordered: arrival last"),
        "KOR-71's marker is kept"
    );
    assert!(
        !definition.contains("\naggregates ordered by arrival last"),
        "an ordered NTH_VALUE did not gain an ordering: {definition}"
    );
    // The checkpoint is read: the same definition means the same ordering state.
    store.checkpoint(&Default::default(), &meta).unwrap();
    drop(store);
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut restored = pipeline(&script).await.unwrap();
    restored.set_mini_batch_enabled(true);
    restored.restore(&store).unwrap();
    let out = restored.process(events(&OUT_OF_ORDER[2..]), &mut store).unwrap();
    assert_eq!(text(&out), ["a|400"]);
}

/// DataFusion's `NTH_VALUE` accumulator ignores `DISTINCT`; Koral refuses it before the
/// job runs rather than return the non-distinct answer.
#[tokio::test]
async fn nth_value_with_distinct_is_refused() {
    let error = pipeline(&single("NTH_VALUE(DISTINCT v, 2 ORDER BY y)"))
        .await
        .err()
        .expect("NTH_VALUE(DISTINCT ...) is refused")
        .to_string();
    assert!(error.contains("NTH_VALUE(DISTINCT ...) is not supported"), "{error}");
}

/// `NTH_VALUE`'s `n` is refused when it cannot be evaluated, before the job runs.
#[tokio::test]
async fn nth_value_refuses_an_n_it_cannot_evaluate() {
    for (expr, message) in [
        ("NTH_VALUE(v, 0)", "NTH_VALUE's n must not be 0"),
        ("NTH_VALUE(v, v + 1)", "NTH_VALUE's n must be a constant integer"),
        (
            "NTH_VALUE(v, v + 1 ORDER BY y)",
            "NTH_VALUE's n must be a constant integer",
        ),
    ] {
        let error = pipeline(&single(expr))
            .await
            .err()
            .unwrap_or_else(|| panic!("{expr} is refused"))
            .to_string();
        assert!(error.contains(message), "{expr}: {error}");
    }
}

/// A `GROUP BY` over another `GROUP BY`'s changing result rebuilds each group's
/// aggregate from its members; the ordered `nth` is the same whichever way they arrive.
#[tokio::test]
async fn a_group_by_over_changes_takes_the_nth_value_in_order_by_order() {
    let script = format!(
        "{SOURCE}
        CREATE VIEW counts AS SELECT k, v, COUNT(*) AS uses FROM events GROUP BY k, v;
        CREATE TABLE out (k STRING, second STRING, PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT k, CAST(NTH_VALUE(v, 2 ORDER BY uses DESC) AS STRING) FROM counts GROUP BY k;"
    );
    // v=1 is used three times, v=3 twice and v=2 once: the second is v=3.
    let values = [1, 3, 1, 2, 1, 3];
    let dir = tempfile::tempdir().unwrap();
    let mut one_by_one = pipeline(&script).await.unwrap();
    let mut one_store = StateStore::open(dir.path()).unwrap();
    let mut out = Vec::new();
    for (i, value) in values.iter().enumerate() {
        out.extend(text(
            &one_by_one
                .process(events(&[("a", *value, 0, i as i64 * MIN)]), &mut one_store)
                .unwrap(),
        ));
    }
    assert_eq!(out.last().unwrap(), "a|3");
    let rows: Vec<(&str, i64, i64, i64)> = values
        .iter()
        .enumerate()
        .map(|(i, value)| ("a", *value, 0, i as i64 * MIN))
        .collect();
    let mut batched = pipeline(&script).await.unwrap();
    batched.set_mini_batch_enabled(true);
    let dir = tempfile::tempdir().unwrap();
    let mut batch_store = StateStore::open(dir.path()).unwrap();
    let out = batched.process(events(&rows), &mut batch_store).unwrap();
    assert_eq!(text(&out), ["a|3"]);
}

/// A rolling range shares panes by day; its ordered `nth` combines them by the `ORDER BY`,
/// and losing a pane to expiry can change it.
#[tokio::test]
async fn a_rolling_range_takes_the_nth_value_in_order_by_order() {
    const DAY: i64 = 86_400_000;
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, second BIGINT, PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT k, NTH_VALUE(v, 2 ORDER BY y) FILTER (WHERE CAST(ts AS DATE)
            BETWEEN EVENT_DATE() - INTERVAL '1' DAY AND EVENT_DATE())
          FROM events GROUP BY k;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    pipeline.set_mini_batch_enabled(true);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // Yesterday's v=100 (y=30) and today's v=200 (y=10): the second by y is v=100.
    let out = pipeline
        .process(events(&[("a", 100, 30, DAY), ("a", 200, 10, 2 * DAY)]), &mut store)
        .unwrap();
    assert_eq!(text(&out), ["a|100"]);
    // On the third day yesterday's pane is out of range: only one row is left.
    assert_eq!(advance(&mut pipeline, 3 * DAY, &mut store), ["a|NULL"]);
}

mod broker {
    use super::{EXPECTED, OUT_OF_ORDER};
    use crate::kafka::{broker, config, run_bounded, run_then_stop, topic};
    use bytes::Bytes;
    use koral::kafka::{Client, Record, StartOffset};
    use std::time::Duration;

    fn events() -> Vec<serde_json::Value> {
        OUT_OF_ORDER
            .iter()
            .map(|(k, v, y, ts)| {
                serde_json::json!({
                    "k": k, "v": v, "y": y,
                    "ts": format!("2026-12-09T10:{:02}:00", ts / 60_000),
                })
            })
            .collect()
    }

    async fn produce(client: &Client, topic: &str, events: &[serde_json::Value]) {
        client.partitions(topic, true).await.unwrap();
        let records: Vec<Record> = events
            .iter()
            .map(|event| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(event.to_string())),
            })
            .collect();
        client.produce(topic, 0, &records).await.unwrap();
    }

    async fn read_all(client: &Client, topic: &str) -> Vec<serde_json::Value> {
        client.partitions(topic, true).await.unwrap();
        let end = client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap();
        let mut out = Vec::new();
        let mut offset = 0;
        while offset < end {
            let fetched = client
                .fetch(topic, 0, offset, 8 << 20, Duration::from_millis(200))
                .await
                .unwrap();
            if let Some(next) = fetched.next_offset {
                offset = next;
            }
            for record in fetched.records {
                out.push(serde_json::from_slice(record.value.as_ref().unwrap()).unwrap());
            }
        }
        out
    }

    fn job(input: &str, session: &str, tumble: &str, bounded: bool) -> String {
        let b = broker();
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL, y BIGINT NOT NULL,
                 ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE session_out (k STRING, n2 BIGINT, n2_desc BIGINT, no_order BIGINT, last_by_y BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{session}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE TABLE tumble_out (k STRING, n2 BIGINT, n2_desc BIGINT, no_order BIGINT, last_by_y BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{tumble}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
               NTH_VALUE(v, 2 ORDER BY y) AS n2, NTH_VALUE(v, 2 ORDER BY y DESC) AS n2_desc,
               NTH_VALUE(v, 2) AS no_order, NTH_VALUE(v, -1 ORDER BY y) AS last_by_y
               FROM events GROUP BY k, w;
             CREATE VIEW tumbles AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w,
               NTH_VALUE(v, 2 ORDER BY y) AS n2, NTH_VALUE(v, 2 ORDER BY y DESC) AS n2_desc,
               NTH_VALUE(v, 2) AS no_order, NTH_VALUE(v, -1 ORDER BY y) AS last_by_y
               FROM events GROUP BY k, w;
             INSERT INTO session_out SELECT k, n2, n2_desc, no_order, last_by_y FROM sessions;
             INSERT INTO tumble_out SELECT k, n2, n2_desc, no_order, last_by_y FROM tumbles;"
        )
    }

    fn expected() -> Vec<serde_json::Value> {
        let rest: Vec<i64> = EXPECTED
            .split('|')
            .skip(1)
            .map(|value| value.parse().unwrap())
            .collect();
        vec![serde_json::json!({
            "k": "a", "n2": rest[0], "n2_desc": rest[1], "no_order": rest[2], "last_by_y": rest[3],
        })]
    }

    /// Out-of-order `y` in session and tumbling windows, run against a broker.
    #[tokio::test]
    async fn nth_value_follows_its_order_by_in_session_and_tumbling_windows() {
        let client = Client::new(&broker());
        let (input, session, tumble) = (topic("events"), topic("sessions"), topic("tumbles"));
        produce(&client, &input, &events()).await;
        let dir = tempfile::tempdir().unwrap();
        run_bounded(&job(&input, &session, &tumble, true), dir.path()).await;
        assert_eq!(read_all(&client, &session).await, expected());
        assert_eq!(read_all(&client, &tumble).await, expected());
    }

    /// A window's ordered `NTH_VALUE` state survives a clean stop and restart.
    #[tokio::test]
    async fn nth_value_order_by_survives_a_restart_on_a_broker() {
        let client = Client::new(&broker());
        let (input, session, tumble) = (topic("events"), topic("sessions"), topic("tumbles"));
        let events = events();
        produce(&client, &input, &events[..2]).await;
        let dir = tempfile::tempdir().unwrap();
        run_then_stop(&job(&input, &session, &tumble, false), dir.path(), 2).await;
        assert!(
            read_all(&client, &session).await.is_empty(),
            "the session is still open"
        );
        assert!(read_all(&client, &tumble).await.is_empty(), "the tumble is still open");
        produce(&client, &input, &events[2..]).await;
        run_bounded(&job(&input, &session, &tumble, true), dir.path()).await;
        assert_eq!(read_all(&client, &session).await, expected());
        assert_eq!(read_all(&client, &tumble).await, expected());
    }

    /// A continuously updated `GROUP BY` keeps the ordered `nth` across batches and a
    /// restart.
    #[tokio::test]
    async fn a_group_by_takes_the_nth_value_in_order_by_order_on_a_broker() {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("totals"));
        let b = broker();
        let script = |bounded: bool| {
            let bounded = if bounded {
                ", 'scan.bounded.mode' = 'latest-offset'"
            } else {
                ""
            };
            format!(
                "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL, y BIGINT NOT NULL,
                     ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
                   WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                         'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
                 CREATE TABLE out (k STRING, n BIGINT, n2 BIGINT, n2_desc BIGINT, no_order BIGINT,
                     PRIMARY KEY (k) NOT ENFORCED)
                   WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
                 INSERT INTO out SELECT k, COUNT(*), NTH_VALUE(v, 2 ORDER BY y), NTH_VALUE(v, 2 ORDER BY y DESC),
                     NTH_VALUE(v, 2) FROM events GROUP BY k;"
            )
        };
        let events = events();
        produce(&client, &input, &events[..2]).await;
        let dir = tempfile::tempdir().unwrap();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let plan = koral::plan(&script(false)).await.unwrap();
        let job_config = config(dir.path(), 300);
        let running = tokio::spawn(async move { koral::run(plan, &job_config, stopped).await });
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while read_all(&client, &output).await.is_empty() {
            assert!(std::time::Instant::now() < deadline, "the first batch was not written");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();

        produce(&client, &input, &events[2..]).await;
        run_bounded(&script(true), dir.path()).await;
        let rows = read_all(&client, &output).await;
        assert_eq!(rows.len(), 4, "one row per record");
        assert_eq!(
            rows.last().unwrap(),
            &serde_json::json!({"k": "a", "n": 4, "n2": 400, "n2_desc": 300, "no_order": 200})
        );
    }
}
