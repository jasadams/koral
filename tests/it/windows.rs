//! Event-time windows, driven through a pipeline without a broker.

use datafusion::arrow::array::{Array, AsArray, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use datafusion::arrow::datatypes::DataType;
use koral::pipeline::{Changes, Pipeline, Rows};
use koral::state::StateStore;
use std::sync::Arc;

pub(crate) const SOURCE: &str = "
    CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
";

pub(crate) const MIN: i64 = 60_000;

pub(crate) async fn pipeline(script: &str) -> koral::Result<Pipeline> {
    let job = koral::plan(script).await?;
    let insert = &job.inserts[0];
    let (pipeline, _) = Pipeline::build(&job.context.state(), &job, &insert.plan, &job.tables[&insert.sink])?;
    Ok(pipeline)
}

/// Rows of (key, value, event time in ms).
pub(crate) fn rows(rows: &[(&str, i64, i64)]) -> Rows {
    let job_schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
        datafusion::arrow::datatypes::Field::new("k", DataType::Utf8View, false),
        datafusion::arrow::datatypes::Field::new("v", DataType::Int64, true),
        datafusion::arrow::datatypes::Field::new(
            "ts",
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let keys = StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let keys = datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap();
    let batch = RecordBatch::try_new(
        job_schema,
        vec![
            keys,
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(TimestampMillisecondArray::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Rows {
        batch,
        times: Some(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        watermarks: None,
        judged: None,
    }
}

/// Rows of (key or NULL, value, event time in ms), for a source whose key may be NULL.
pub(crate) fn rows_with_null_key(rows: &[(Option<&str>, i64, i64)]) -> Rows {
    let job_schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
        datafusion::arrow::datatypes::Field::new("k", DataType::Utf8View, true),
        datafusion::arrow::datatypes::Field::new("v", DataType::Int64, true),
        datafusion::arrow::datatypes::Field::new(
            "ts",
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let keys = StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let keys = datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap();
    let batch = RecordBatch::try_new(
        job_schema,
        vec![
            keys,
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(TimestampMillisecondArray::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Rows {
        batch,
        times: Some(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        watermarks: None,
        judged: None,
    }
}

/// Each output row as text, columns joined by '|'; a deleted key's row starts with "-".
pub(crate) fn text(changes: &[Changes]) -> Vec<String> {
    let mut out = Vec::new();
    for change in changes {
        let batch = &change.batch;
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| datafusion::arrow::compute::cast(c, &DataType::Utf8).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let deleted = change.deleted.as_ref().is_some_and(|d| d.value(row));
            out.push(
                if deleted { "-" } else { "" }.to_string()
                    + &columns
                        .iter()
                        .map(|c| {
                            let c = c.as_string::<i32>();
                            if c.is_null(row) {
                                "NULL".to_string()
                            } else {
                                c.value(row).to_string()
                            }
                        })
                        .collect::<Vec<_>>()
                        .join("|"),
            );
        }
    }
    out
}

/// Every chunk of a step, as text: an error in any chunk is the step's.
pub(crate) fn try_advance(pipe: &mut Pipeline, watermark: i64, store: &mut StateStore) -> koral::Result<Vec<String>> {
    let mut step = pipe.advance(watermark, store)?;
    let mut out = Vec::new();
    while let Some(chunk) = step.chunk()? {
        out.extend(text(&chunk));
    }
    Ok(out)
}

/// Every chunk of a step, as text.
pub(crate) fn advance(pipe: &mut Pipeline, watermark: i64, store: &mut StateStore) -> Vec<String> {
    try_advance(pipe, watermark, store).unwrap()
}

#[tokio::test]
async fn sessions_close_when_the_watermark_passes_their_end() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, n BIGINT, total BIGINT, first_v BIGINT, s TIMESTAMP(3), e TIMESTAMP(3))
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n, SUM(v) AS total,
          FIRST_VALUE(v ORDER BY ts) AS first_v FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, n, total, first_v, w.start, w.end FROM sessions;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // a: 0 and 20 min (one session); b: 5 min. Nothing closes yet.
    let out = pipeline
        .process(rows(&[("a", 1, 0), ("b", 10, 5 * MIN), ("a", 2, 20 * MIN)]), &mut store)
        .unwrap();
    assert!(text(&out).is_empty());
    // b's session ends at 35 min: closed when the watermark reaches 35 min - 1 ms.
    assert!(advance(&mut pipeline, 35 * MIN - 2, &mut store).is_empty());
    assert_eq!(
        advance(&mut pipeline, 35 * MIN - 1, &mut store),
        ["b|1|10|10|1970-01-01T00:05:00|1970-01-01T00:35:00"]
    );
    // a ends at 50 min.
    assert_eq!(
        advance(&mut pipeline, 50 * MIN, &mut store),
        ["a|2|3|1|1970-01-01T00:00:00|1970-01-01T00:50:00"]
    );
}

/// Closed sessions only ever append, so a GROUP BY over them, not grouped by the window,
/// keeps each key's figures current as sessions close.
#[tokio::test]
async fn a_group_by_over_closed_sessions_keeps_per_key_figures_current() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, sessions BIGINT, avg_events DOUBLE, total BIGINT, longest TIMESTAMP(3),
          PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n, SUM(v) AS total
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, COUNT(*), AVG(n), SUM(total), MAX(w.end) FROM sessions GROUP BY k;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    assert!(
        text(
            &pipeline
                .process(rows(&[("a", 1, 0), ("b", 10, 5 * MIN), ("a", 2, 20 * MIN)]), &mut store)
                .unwrap()
        )
        .is_empty()
    );
    // b's session closes at 35 min, a's at 50 min.
    assert_eq!(
        advance(&mut pipeline, 35 * MIN - 1, &mut store),
        ["b|1|1.0|10|1970-01-01T00:35:00"]
    );
    assert_eq!(
        advance(&mut pipeline, 50 * MIN, &mut store),
        ["a|1|2.0|3|1970-01-01T00:50:00"]
    );
    // A second session of a, one event, closes at 130 min: two sessions of 2 and 1 events.
    pipeline.process(rows(&[("a", 4, 100 * MIN)]), &mut store).unwrap();
    assert_eq!(
        advance(&mut pipeline, 130 * MIN, &mut store),
        ["a|2|1.5|7|1970-01-01T02:10:00"]
    );
}

#[tokio::test]
async fn a_row_between_two_sessions_merges_them_and_only_rows_of_closed_windows_are_late() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, n BIGINT, total BIGINT, s TIMESTAMP(3), e TIMESTAMP(3))
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n, SUM(v) AS total
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, n, total, w.start, w.end FROM sessions;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // Two sessions 40 minutes apart, then a row 20 minutes in that bridges them.
    pipeline
        .process(
            rows(&[("a", 1, 0), ("a", 2, 40 * MIN), ("a", 4, 20 * MIN), ("b", 1000, 0)]),
            &mut store,
        )
        .unwrap();
    // b's session (0 to 30 min) closes; a's (0 to 70 min) stays open.
    assert_eq!(
        advance(&mut pipeline, 40 * MIN, &mut store),
        ["b|1|1000|1970-01-01T00:00:00|1970-01-01T00:30:00"]
    );
    // Both rows are behind the watermark. a's joins its open session, as in Flink; b's
    // session has been emitted, so b's row is late and dropped.
    pipeline
        .process(rows(&[("a", 100, 5 * MIN), ("b", 2000, 2 * MIN)]), &mut store)
        .unwrap();
    assert_eq!(
        advance(&mut pipeline, i64::MAX, &mut store),
        ["a|4|107|1970-01-01T00:00:00|1970-01-01T01:10:00"]
    );
}

#[tokio::test]
async fn tumbling_windows_and_a_second_group_by_on_the_window() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), keys BIGINT, total BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW per_key AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w, SUM(v) AS total
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT 'all', w.start, COUNT(*), SUM(total) FROM per_key GROUP BY w;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    pipeline
        .process(
            rows(&[("a", 1, 0), ("b", 2, 9 * MIN), ("a", 4, 10 * MIN), ("a", 8, 3 * MIN)]),
            &mut store,
        )
        .unwrap();
    assert_eq!(
        advance(&mut pipeline, 10 * MIN, &mut store),
        ["all|1970-01-01T00:00:00|2|11"]
    );
    assert_eq!(
        advance(&mut pipeline, i64::MAX, &mut store),
        ["all|1970-01-01T00:10:00|1|4"]
    );
}

#[tokio::test]
async fn window_state_is_restored_and_a_changed_query_is_refused() {
    let script = |gap: &str| {
        format!(
            "{SOURCE}
            CREATE TABLE out (k STRING, n BIGINT)
              WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
            CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '{gap}') AS w, COUNT(*) AS n
              FROM events GROUP BY k, w;
            INSERT INTO out SELECT k, n FROM sessions;"
        )
    };
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&script("30 minutes")).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline
            .process(rows(&[("a", 1, 0), ("a", 1, MIN)]), &mut store)
            .unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let store = StateStore::open(dir.path()).unwrap();
    let mut restored = pipeline(&script("30 minutes")).await.unwrap();
    restored.restore(&store).unwrap();
    let mut store = store;
    restored.process(rows(&[("a", 1, 2 * MIN)]), &mut store).unwrap();
    assert_eq!(advance(&mut restored, i64::MAX, &mut store), ["a|3"]);

    let mut changed = pipeline(&script("20 minutes")).await.unwrap();
    let err = changed.restore(&store).unwrap_err().to_string();
    assert!(err.contains("query changed"), "{err}");
}

#[tokio::test]
async fn refuses_windows_it_cannot_run() {
    let no_watermark = "
        CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL)
          WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
        CREATE TABLE out (k STRING, n BIGINT) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW s AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, n FROM s;";
    let err = pipeline(no_watermark).await.err().unwrap().to_string();
    assert!(err.contains("WATERMARK"), "{err}");

    // Without a window, a GROUP BY is continuously updated, so its sink needs a key.
    let unwindowed = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, n BIGINT) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT k, COUNT(*) FROM events GROUP BY k;"
    );
    let err = pipeline(&unwindowed).await.err().unwrap().to_string();
    assert!(err.contains("PRIMARY KEY (...) NOT ENFORCED"), "{err}");

    let months = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, n BIGINT) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW s AS SELECT k, TUMBLE(INTERVAL '1 month') AS w, COUNT(*) AS n FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, n FROM s;"
    );
    assert!(pipeline(&months).await.is_err());

    // Calendar maintenance reads the event time, which a window's output does not have;
    // a continuously updated GROUP BY after a window cannot be maintained as time passes.
    let calendar = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, n BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW s AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE w.end > EVENT_TIMESTAMP() - INTERVAL '1' DAY) FROM s GROUP BY k;"
    );
    let err = pipeline(&calendar).await.err().unwrap().to_string();
    assert!(err.contains("not available on a window's output"), "{err}");
}

/// SQL.md "Grouped first and last values": event time orders first, the function's own
/// ORDER BY breaks ties, then FIRST keeps the first arrival and LAST the latest, across
/// a restart too.
#[tokio::test]
async fn grouped_first_and_last_values_order_by_event_time_then_arrival() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, first_v BIGINT, last_v BIGINT, first_by_v_desc BIGINT, arrived_first BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW s AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, FIRST_VALUE(v) AS first_v,
          LAST_VALUE(v) AS last_v, FIRST_VALUE(v ORDER BY v DESC) AS first_by_v_desc,
          ARRAY_AGG(v)[1] AS arrived_first
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, first_v, last_v, first_by_v_desc, arrived_first FROM s;"
    );
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&script).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline
            .process(rows(&[("a", 1, 10 * MIN), ("a", 2, 5 * MIN)]), &mut store)
            .unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&script).await.unwrap();
    pipeline.restore(&store).unwrap();
    pipeline
        .process(rows(&[("a", 3, 10 * MIN), ("a", 4, 5 * MIN)]), &mut store)
        .unwrap();
    // Earliest event time 5 min: rows 2 and 4, first arrival 2. Latest 10 min: rows 1 and
    // 3, latest arrival 3. Among rows 2 and 4, v DESC picks 4. ARRAY_AGG keeps arrival order.
    assert_eq!(advance(&mut pipeline, i64::MAX, &mut store), ["a|2|3|4|1"]);
}

/// A checkpoint in the middle of a window does not disturb it: DataFusion lets an
/// accumulator's `state()` give up its contents (COUNT(DISTINCT) of strings, STRING_AGG).
#[tokio::test]
async fn a_checkpoint_does_not_disturb_open_windows() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, n BIGINT, joined STRING)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW s AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
          COUNT(DISTINCT CAST(v AS STRING)) AS n, STRING_AGG(CAST(v AS STRING), ',') AS joined
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, n, joined FROM s;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    pipeline
        .process(rows(&[("a", 1, 0), ("a", 2, MIN)]), &mut store)
        .unwrap();
    let meta = pipeline.snapshot(&mut store).unwrap();
    store.checkpoint(&Default::default(), &meta).unwrap();
    pipeline.process(rows(&[("a", 3, 2 * MIN)]), &mut store).unwrap();
    assert_eq!(advance(&mut pipeline, i64::MAX, &mut store), ["a|3|1,2,3"]);
}

/// A window's closes are held only where batching gives the same rows; with a window after
/// it the ordinary advances run, so the second window still closes in the batch whose cut
/// reaches its end even when the first window has nothing else open.
#[tokio::test]
async fn a_window_after_a_window_closes_when_only_it_is_due() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (a TIMESTAMP(3), b TIMESTAMP(3), n BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
          FROM events GROUP BY k, w;
        CREATE VIEW second AS SELECT w, SESSION(INTERVAL '30 minutes') AS w2, SUM(n) AS n
          FROM first GROUP BY w, w2;
        INSERT INTO out SELECT w.start, w2.start, n FROM second;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // One row opens a first window [0, 30 min); advancing closes it, and the second
    // window over its emitted row [30 min - 1, 60 min - 1) stays open.
    pipeline.process(rows(&[("a", 1, 0)]), &mut store).unwrap();
    assert!(advance(&mut pipeline, 30 * MIN - 1, &mut store).is_empty());
    // A row whose watermark has reached the end of time is a cut; the first window has
    // nothing left to close, so the second window must still be closed now.
    let mut batch = rows(&[("a", 2, 0)]);
    batch.watermarks = Some(datafusion::arrow::array::Int64Array::from(vec![i64::MAX - 1]));
    let emitted = text(&pipeline.process(batch, &mut store).unwrap());
    assert_eq!(emitted, ["1970-01-01T00:00:00|1970-01-01T00:29:59.999|1"]);
}

/// A window's closes reach the window after it as the rows arrive, so a downstream window
/// whose end the batch's later watermarks reach is closed in that batch; holding the first
/// window's closes until the batch ends must not delay it.
#[tokio::test]
async fn a_window_over_a_window_closes_as_its_rows_arrive() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
          FROM events GROUP BY k, w;
        CREATE VIEW second AS SELECT k, SESSION(INTERVAL '30 minutes') AS w2, SUM(n) AS n
          FROM first GROUP BY k, w2;
        INSERT INTO out SELECT k, w2.start, w2.end, n FROM second;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let watermarked = |events: &[(&str, i64, i64)], watermarks: Vec<i64>| {
        let mut batch = rows(events);
        batch.watermarks = Some(datafusion::arrow::array::Int64Array::from(watermarks));
        batch
    };
    // a's first window [0, 30 min) is open; b's [40 min, 70 min) sets the cut watermark.
    pipeline
        .process(
            watermarked(&[("a", 1, 0), ("b", 1, 40 * MIN)], vec![i64::MIN, 0]),
            &mut store,
        )
        .unwrap();
    assert!(advance(&mut pipeline, 0, &mut store).is_empty());
    // The cut at 40 min closes a's first window, whose row opens a second window
    // [30 min - 1, 60 min - 1); the cut at 60 min must close that one in this batch.
    let out = pipeline
        .process(
            watermarked(
                &[("c", 1, 59 * MIN), ("d", 1, 65 * MIN), ("e", 1, 50 * MIN)],
                vec![40 * MIN, 60 * MIN, 65 * MIN],
            ),
            &mut store,
        )
        .unwrap();
    assert_eq!(text(&out), ["a|1970-01-01T00:29:59.999|1970-01-01T00:59:59.999|1"]);
}

/// One poll of a source: the events, the watermark before each of them, and the source's
/// watermark after the poll, which the job advances the pipeline to. Returns the sink's
/// rows from the poll's process and its following advance.
fn poll(
    pipeline: &mut Pipeline,
    store: &mut StateStore,
    events: &[(&str, i64, i64)],
    watermarks: &[i64],
    after: i64,
) -> Vec<String> {
    let mut batch = rows(events);
    batch.watermarks = Some(Int64Array::from(watermarks.to_vec()));
    let mut out = text(&pipeline.process(batch, store).unwrap());
    out.extend(advance(pipeline, after, store));
    out
}

/// The last row emitted for each key of a keyed result, in key order.
fn latest(out: &[String]) -> Vec<String> {
    let mut latest: std::collections::BTreeMap<&str, &String> = std::collections::BTreeMap::new();
    for line in out {
        latest.insert(line.split('|').next().expect("a column"), line);
    }
    latest.into_values().cloned().collect()
}

/// A bounded input's last windows must flow through a second window: the first window's
/// rows reach the operators after it before the advance that closed them, so the second
/// window judges them at the earlier watermark and closes them too. The result is the same
/// as when the input is followed by events far enough in the future to close every window.
#[tokio::test]
async fn a_bounded_input_closes_a_window_over_a_window_through_the_second_window() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
          FROM events WHERE k <> 'tick' GROUP BY k, w;
        CREATE VIEW second AS SELECT k, SESSION(INTERVAL '30 minutes') AS w2, SUM(n) AS n
          FROM first GROUP BY k, w2;
        INSERT INTO out SELECT k, w2.start, w2.end, n FROM second;"
    );
    // Two keys, two sessions each: a's first session is three events, the others one.
    let events = [
        ("a", 1, 0),
        ("b", 1, 0),
        ("a", 1, MIN),
        ("a", 1, 2 * MIN),
        ("b", 1, 45 * MIN),
        ("a", 1, 60 * MIN),
    ];
    // The watermark before each row, and the source's watermark (60 min) after the poll.
    let marks = [i64::MIN, 0, 0, MIN, 2 * MIN, 45 * MIN];
    // b's first window closes while the input runs (at 60 min); the rest are open when it
    // ends, and the second window's sessions are all closed by the final advance.
    let expected = [
        "b|1970-01-01T00:29:59.999|1970-01-01T00:59:59.999|1",
        "a|1970-01-01T00:31:59.999|1970-01-01T01:01:59.999|3",
        "b|1970-01-01T01:14:59.999|1970-01-01T01:44:59.999|1",
        "a|1970-01-01T01:29:59.999|1970-01-01T01:59:59.999|1",
    ];

    let mut bounded = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = poll(&mut bounded, &mut store, &events, &marks, 60 * MIN);
    out.extend(advance(&mut bounded, i64::MAX, &mut store));
    assert_eq!(
        bounded.late_rows(),
        0,
        "no row of the input or of a closed window is late"
    );
    assert_eq!(out, expected);

    // The same input, followed by events far enough in the future to close every window:
    // one filtered tick per close moves the watermark the way a running input does, so
    // each window closes at its own end and its rows reach the window after it in time.
    let mut carried_on = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut reference = poll(&mut carried_on, &mut store, &events, &marks, 60 * MIN);
    for (at, before) in [
        (90 * MIN, 60 * MIN),
        (104 * MIN + 59_999, 90 * MIN),
        (119 * MIN + 59_999, 104 * MIN + 59_999),
    ] {
        reference.extend(poll(&mut carried_on, &mut store, &[("tick", 0, at)], &[before], at));
    }
    reference.extend(advance(&mut carried_on, i64::MAX, &mut store));
    assert_eq!(carried_on.late_rows(), 0);
    assert_eq!(
        reference, expected,
        "the bounded input gives the carried-on input's windows"
    );
}

/// A session's last row falls on a tumbling window's own close: the session [30 min, 1 h)
/// emits at 59:59.999, which belongs to the tumble [0, 1 h) whose close is that same
/// instant. The row reaches the tumble before the watermark that closed the session, so
/// the tumble takes it and is emitted instead of dropping it as late.
#[tokio::test]
async fn a_session_flowing_into_a_tumbling_window_at_its_end_is_not_late() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
          FROM events GROUP BY k, w;
        CREATE VIEW second AS SELECT k, TUMBLE(INTERVAL '60 minutes') AS w2, SUM(n) AS n
          FROM first GROUP BY k, w2;
        INSERT INTO out SELECT w2.start, w2.end, n FROM second;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = poll(&mut pipeline, &mut store, &[("a", 1, 30 * MIN)], &[i64::MIN], 30 * MIN);
    assert!(out.is_empty());
    assert_eq!(
        advance(&mut pipeline, i64::MAX, &mut store),
        ["1970-01-01T00:00:00|1970-01-01T01:00:00|1"]
    );
    assert_eq!(pipeline.late_rows(), 0);
}

/// Equal-size tumbling windows: the first window's row at 9:59.999 belongs to the second
/// window [0, 10 min) whose close is the same instant. It reaches the second window before
/// the watermark that closed the first, so the second window opens and is emitted, both as
/// the input runs and when it ends.
#[tokio::test]
async fn equal_size_tumbling_windows_flow_through_each_other() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT, total BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW first AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w, COUNT(*) AS n, SUM(v) AS total
          FROM events GROUP BY k, w;
        CREATE VIEW second AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w2, SUM(n) AS n, SUM(total) AS total
          FROM first GROUP BY k, w2;
        INSERT INTO out SELECT w2.start, w2.end, n, total FROM second;"
    );
    let events = [
        ("a", 1, 0),
        ("a", 1, MIN),
        ("a", 1, 10 * MIN),
        ("a", 1, 11 * MIN),
        ("a", 1, 20 * MIN),
    ];
    let marks = [i64::MIN, 0, MIN, 10 * MIN, 11 * MIN];
    let expected = [
        "1970-01-01T00:00:00|1970-01-01T00:10:00|2|2",
        "1970-01-01T00:10:00|1970-01-01T00:20:00|2|2",
        "1970-01-01T00:20:00|1970-01-01T00:30:00|1|1",
    ];

    // Each event's poll moves the watermark to its time, so the windows close as the input
    // runs: [0, 10 min) at 10 min, [10, 20 min) at 20 min, then the last at the end.
    let mut running = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = Vec::new();
    for (row, &mark) in events.iter().zip(&marks) {
        let at = row.2;
        out.extend(poll(&mut running, &mut store, &[*row], &[mark], at));
    }
    out.extend(advance(&mut running, i64::MAX, &mut store));
    assert_eq!(out, expected);
    assert_eq!(running.late_rows(), 0);

    // The same input in one poll, closed by its watermark and the end of input, gives the
    // same windows.
    let mut bounded = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = poll(&mut bounded, &mut store, &events, &marks, 20 * MIN);
    out.extend(advance(&mut bounded, i64::MAX, &mut store));
    assert_eq!(out, expected);
    assert_eq!(bounded.late_rows(), 0);
}

/// A bounded input followed by one far-future event gives the same final windows as the
/// bounded input alone: both close the first window's last rows against the watermark from
/// before the advance, so the second window gets them either way.
#[tokio::test]
async fn a_bounded_input_gives_the_same_windows_as_one_far_future_event() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
          FROM events WHERE k <> 'tick' GROUP BY k, w;
        CREATE VIEW second AS SELECT k, SESSION(INTERVAL '30 minutes') AS w2, SUM(n) AS n
          FROM first GROUP BY k, w2;
        INSERT INTO out SELECT k, w2.start, w2.end, n FROM second;"
    );
    let events = [
        ("a", 1, 0),
        ("b", 1, 0),
        ("a", 1, MIN),
        ("a", 1, 2 * MIN),
        ("b", 1, 45 * MIN),
        ("a", 1, 60 * MIN),
    ];
    let marks = [i64::MIN, 0, 0, MIN, 2 * MIN, 45 * MIN];
    let expected = [
        "b|1970-01-01T00:29:59.999|1970-01-01T00:59:59.999|1",
        "a|1970-01-01T00:31:59.999|1970-01-01T01:01:59.999|3",
        "b|1970-01-01T01:14:59.999|1970-01-01T01:44:59.999|1",
        "a|1970-01-01T01:29:59.999|1970-01-01T01:59:59.999|1",
    ];

    let mut bounded = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = poll(&mut bounded, &mut store, &events, &marks, 60 * MIN);
    out.extend(advance(&mut bounded, i64::MAX, &mut store));
    assert_eq!(out, expected);
    assert_eq!(bounded.late_rows(), 0);

    let mut followed = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut after = poll(&mut followed, &mut store, &events, &marks, 60 * MIN);
    after.extend(poll(
        &mut followed,
        &mut store,
        &[("tick", 0, 600 * MIN)],
        &[60 * MIN],
        600 * MIN,
    ));
    after.extend(advance(&mut followed, i64::MAX, &mut store));
    assert_eq!(after, expected);
    assert_eq!(followed.late_rows(), 0);
}

/// An aligned 5-to-10 minute tumble cascade: the first upstream window [5 min, 10 min)
/// emits its row at 9:59.999, which opens the downstream [0, 10 min) window whose close is
/// the same instant. The row arrives before that window closes, so the downstream window
/// opens and is emitted rather than being lost as late.
#[tokio::test]
async fn an_aligned_tumble_opens_the_window_after_it() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW first AS SELECT k, TUMBLE(INTERVAL '5 minutes') AS w, COUNT(*) AS n
          FROM events GROUP BY k, w;
        CREATE VIEW second AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w2, SUM(n) AS n
          FROM first GROUP BY k, w2;
        INSERT INTO out SELECT w2.start, w2.end, n FROM second;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // No events in [0, 5 min), so nothing opened the downstream [0, 10 min) before the
    // upstream [5 min, 10 min) row arrives at its own close.
    let out = poll(
        &mut pipeline,
        &mut store,
        &[("a", 1, 6 * MIN), ("a", 1, 7 * MIN)],
        &[i64::MIN, 6 * MIN],
        7 * MIN,
    );
    assert!(out.is_empty());
    assert_eq!(
        advance(&mut pipeline, 10 * MIN, &mut store),
        ["1970-01-01T00:00:00|1970-01-01T00:10:00|2"]
    );
    assert_eq!(pipeline.late_rows(), 0);
}

/// A window feeding a continuously updated GROUP BY: the input's last windows still reach
/// the group when the input is bounded, so its final rows count every closed window.
#[tokio::test]
async fn a_bounded_input_closes_windows_through_a_continuously_updated_group_by() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, sessions BIGINT, events BIGINT, total BIGINT, latest TIMESTAMP(3),
          PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n, SUM(v) AS total
          FROM events WHERE k <> 'tick' GROUP BY k, w;
        INSERT INTO out SELECT k, COUNT(*), SUM(n), SUM(total), MAX(w.end) FROM sessions GROUP BY k;"
    );
    let events = [
        ("a", 1, 0),
        ("b", 1, 0),
        ("a", 1, MIN),
        ("a", 1, 2 * MIN),
        ("b", 1, 45 * MIN),
        ("a", 1, 60 * MIN),
    ];
    let marks = [i64::MIN, 0, 0, MIN, 2 * MIN, 45 * MIN];
    let expected = ["a|2|4|4|1970-01-01T01:30:00", "b|2|2|2|1970-01-01T01:15:00"];

    let mut bounded = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = poll(&mut bounded, &mut store, &events, &marks, 60 * MIN);
    out.extend(advance(&mut bounded, i64::MAX, &mut store));
    assert_eq!(latest(&out), expected);
    assert_eq!(bounded.late_rows(), 0);

    // The same input carried on past every window's end gives the same final rows.
    let mut carried_on = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut reference = poll(&mut carried_on, &mut store, &events, &marks, 60 * MIN);
    for (at, before) in [
        (90 * MIN, 60 * MIN),
        (104 * MIN + 59_999, 90 * MIN),
        (119 * MIN + 59_999, 104 * MIN + 59_999),
    ] {
        reference.extend(poll(&mut carried_on, &mut store, &[("tick", 0, at)], &[before], at));
    }
    reference.extend(advance(&mut carried_on, i64::MAX, &mut store));
    assert_eq!(latest(&reference), expected);
    assert_eq!(latest(&out), latest(&reference));
    assert_eq!(carried_on.late_rows(), 0);
}

/// A window feeding a GROUP BY on the window column: the input's last windows are still
/// grouped and emitted when the input is bounded.
#[tokio::test]
async fn a_bounded_input_closes_windows_through_a_window_group_by() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (s TIMESTAMP(3), keys BIGINT, total BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW per_key AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w, COUNT(*) AS n, SUM(v) AS total
          FROM events WHERE k <> 'tick' GROUP BY k, w;
        INSERT INTO out SELECT w.start, COUNT(*), SUM(total) FROM per_key GROUP BY w;"
    );
    let events = [
        ("a", 1, 0),
        ("b", 1, 0),
        ("a", 1, MIN),
        ("a", 1, 2 * MIN),
        ("b", 1, 45 * MIN),
        ("a", 1, 60 * MIN),
    ];
    let marks = [i64::MIN, 0, 0, MIN, 2 * MIN, 45 * MIN];
    let mut bounded = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = poll(&mut bounded, &mut store, &events, &marks, 60 * MIN);
    out.extend(advance(&mut bounded, i64::MAX, &mut store));
    assert_eq!(
        out,
        [
            "1970-01-01T00:00:00|2|4",
            "1970-01-01T00:40:00|1|1",
            "1970-01-01T01:00:00|1|1",
        ]
    );
    assert_eq!(bounded.late_rows(), 0);
}

/// Rows that are genuinely late (their window was emitted before the row arrived) are
/// still dropped and counted, whatever a later window does with what the window emits.
#[tokio::test]
async fn late_input_rows_are_still_dropped_and_counted() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
          FROM events GROUP BY k, w;
        CREATE VIEW second AS SELECT k, SESSION(INTERVAL '30 minutes') AS w2, SUM(n) AS n
          FROM first GROUP BY k, w2;
        INSERT INTO out SELECT k, w2.start, w2.end, n FROM second;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    assert!(text(&pipeline.process(rows(&[("a", 1, 0)]), &mut store).unwrap()).is_empty());
    // a's session [0, 30 min) closes at 30 min.
    assert!(advance(&mut pipeline, 30 * MIN, &mut store).is_empty());
    // A row whose session has already been emitted is late: dropped and counted.
    let mut late = rows(&[("a", 2, 0)]);
    late.watermarks = Some(Int64Array::from(vec![30 * MIN]));
    assert!(text(&pipeline.process(late, &mut store).unwrap()).is_empty());
    assert_eq!(pipeline.late_rows(), 1);
    // The second window still closes the session the first window emitted.
    assert_eq!(
        advance(&mut pipeline, i64::MAX, &mut store),
        ["a|1970-01-01T00:29:59.999|1970-01-01T00:59:59.999|1"]
    );
}

/// A cut with no window of its own to close does not raise the pipeline's watermark: the
/// rows after it are judged each against its own watermark, so both rows here (which would
/// open windows) are late against the end of time. The window is followed by a window
/// GROUP BY, so its closes are held and replayed.
#[tokio::test]
async fn a_cut_with_nothing_to_close_judges_each_row_against_its_own_watermark() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (s TIMESTAMP(3), keys BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW per_key AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w, COUNT(*) AS n
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT w.start, COUNT(*) FROM per_key GROUP BY w;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut batch = rows(&[("a", 1, 0), ("b", 1, 0)]);
    batch.watermarks = Some(datafusion::arrow::array::Int64Array::from(vec![
        i64::MAX - 1,
        i64::MAX - 1,
    ]));
    // The first cut finds the window index empty and advances to the end of time; both
    // rows would have opened 10-minute windows, and are late against that watermark.
    let out = pipeline.process(batch, &mut store).unwrap();
    assert!(text(&out).is_empty());
    assert_eq!(pipeline.late_rows(), 2);
    assert!(advance(&mut pipeline, i64::MAX, &mut store).is_empty());
}

/// A GROUP BY over closed sessions, keyed by the session's user: two sessions of one user
/// closing at the same step are one chunk, so the group writes one row for the user, as
/// one unbounded batch does.
#[tokio::test]
async fn a_group_by_over_closed_sessions_chunks_by_the_sink_key() {
    let script = "
        CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL,
            WATERMARK FOR ts AS ts - INTERVAL '2' HOUR)
          WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
        CREATE TABLE out (k STRING, sessions BIGINT, PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, COUNT(*) FROM sessions GROUP BY k;";
    // Each user has two sessions (a 40-minute gap), both still open at the end of time.
    let batch = [("a", 1, 0), ("b", 2, 0), ("a", 2, 40 * MIN), ("b", 3, 40 * MIN)];
    let mut chunked = pipeline(script).await.unwrap();
    chunked.set_chunk_keys(1);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut step = text(&chunked.process(rows(&batch), &mut store).unwrap());
    step.extend(advance(&mut chunked, i64::MAX, &mut store));
    let mut one = pipeline(script).await.unwrap();
    one.set_chunk_keys(1_000_000);
    let dir2 = tempfile::tempdir().unwrap();
    let mut store2 = StateStore::open(dir2.path()).unwrap();
    let mut whole = text(&one.process(rows(&batch), &mut store2).unwrap());
    whole.extend(advance(&mut one, i64::MAX, &mut store2));
    assert_eq!(step, whole, "the chunked step's rows");
    assert_eq!(step, ["a|2", "b|2"], "one row per user, not one per session");
}
