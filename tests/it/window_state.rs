//! Window state stored by key under its key group: aggregate state round trips, the
//! order keys closing together come out in, only changed keys are rewritten, and the
//! old whole-snapshot format is refused.

use crate::windows::{MIN, SOURCE, advance, pipeline, rows};
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray, StructArray, TimestampMillisecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use koral::pipeline::Rows;
use koral::state::StateStore;
use std::sync::Arc;

/// Rows whose key and value may each be NULL.
fn nullable_rows(rows: &[(Option<&str>, Option<i64>, i64)]) -> Rows {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, true),
        Field::new("v", DataType::Int64, true),
        Field::new(
            "ts",
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let keys = StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let keys = datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap();
    let batch = RecordBatch::try_new(
        schema,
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
        keys: None,
    }
}

/// The output of `script` over the rows, uninterrupted, equals the output when the same
/// rows are split by a checkpoint, a reopen and a restore after the first batch.
async fn assert_same_after_restore(
    name: &str,
    script: &str,
    before: impl Fn() -> Rows,
    after: impl Fn() -> Rows,
) -> Vec<String> {
    let expected = {
        let mut pipeline = pipeline(script).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(before(), &mut store).unwrap();
        pipeline.process(after(), &mut store).unwrap();
        advance(&mut pipeline, i64::MAX, &mut store)
    };
    assert!(!expected.is_empty(), "{name}: the windows emitted no row");
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(script).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(before(), &mut store).unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        assert!(
            pipeline.take_window_bytes() > 0,
            "{name}: opening windows wrote no window state"
        );
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut restored = pipeline(script).await.unwrap();
    restored.restore(&store).unwrap();
    restored.process(after(), &mut store).unwrap();
    let got = advance(&mut restored, i64::MAX, &mut store);
    assert_eq!(got, expected, "{name}: rows after restoring the ranged window state");
    expected
}

/// The stored key of a string window key: its key group (big-endian) and the 16-byte
/// XXH3-128 hash of its encoded key, the hash state-table rows and GROUP BY groups use.
fn stored_string_key(key: &str) -> Vec<u8> {
    let encoded = koral::state::encode(&[ScalarValue::Utf8(Some(key.into()))]).unwrap();
    let group = u16::try_from(koral::keygroup::key_group_of_encoded(&encoded)).unwrap();
    let mut stored = group.to_be_bytes().to_vec();
    stored.extend_from_slice(&xxhash_rust::xxh3::xxh3_128(&encoded).to_be_bytes());
    stored
}

fn out(columns: &str) -> String {
    format!(
        "CREATE TABLE out ({columns})
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');"
    )
}

#[tokio::test]
async fn array_agg_list_states_round_trip() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
           ARRAY_TO_STRING(ARRAY_AGG(CAST(v AS STRING)), ',') AS arrived,
           ARRAY_TO_STRING(ARRAY_AGG(CAST(v AS STRING) ORDER BY v DESC), ',') AS ordered
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, arrived, ordered FROM w;",
        out("k STRING, arrived STRING, ordered STRING")
    );
    let expected = assert_same_after_restore(
        "array_agg",
        &script,
        || rows(&[("a", 1, 0), ("a", 2, MIN)]),
        || rows(&[("a", 3, 2 * MIN)]),
    )
    .await;
    assert_eq!(expected, ["a|1,2,3|3,2,1"]);
}

#[tokio::test]
async fn string_agg_list_states_round_trip() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
           STRING_AGG(CAST(v AS STRING), ',') AS joined,
           STRING_AGG(CAST(v AS STRING), ';' ORDER BY v DESC) AS ordered
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, joined, ordered FROM w;",
        out("k STRING, joined STRING, ordered STRING")
    );
    let expected = assert_same_after_restore(
        "string_agg",
        &script,
        || rows(&[("a", 1, 0), ("a", 2, MIN)]),
        || rows(&[("a", 3, 2 * MIN)]),
    )
    .await;
    assert_eq!(expected, ["a|1,2,3|3;2;1"]);
}

#[tokio::test]
async fn distinct_set_states_round_trip() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
           COUNT(DISTINCT v) AS distinct_v,
           SUM(DISTINCT CAST(v AS DOUBLE)) AS dsum,
           AVG(DISTINCT CAST(v AS DOUBLE)) AS davg,
           ARRAY_TO_STRING(ARRAY_AGG(DISTINCT CAST(v AS STRING)), ',') AS ds,
           STRING_AGG(DISTINCT CAST(v AS STRING), ',') AS dstr
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, distinct_v, dsum, davg, ds, dstr FROM w;",
        out("k STRING, distinct_v BIGINT, dsum DOUBLE, davg DOUBLE, ds STRING, dstr STRING")
    );
    let expected = assert_same_after_restore(
        "distinct",
        &script,
        || rows(&[("a", 2, 0), ("a", 1, MIN), ("a", 2, 2 * MIN)]),
        || rows(&[("a", 1, 3 * MIN), ("a", 3, 4 * MIN)]),
    )
    .await;
    assert_eq!(expected, ["a|3|6.0|2.0|1,2,3|1,2,3"]);
}

#[tokio::test]
async fn decimal256_window_states_round_trip() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
           SUM(CAST(v AS DECIMAL(40, 2))) AS total
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, total FROM w;",
        out("k STRING, total DECIMAL(40, 2)")
    );
    let expected = assert_same_after_restore(
        "decimal256",
        &script,
        || rows(&[("a", 1, 0)]),
        || rows(&[("a", 2, MIN)]),
    )
    .await;
    assert_eq!(expected.len(), 1, "{expected:?}");
    assert!(expected[0].starts_with("a|"), "{expected:?}");
}

#[tokio::test]
async fn first_and_last_value_states_round_trip() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
           FIRST_VALUE(v) AS first_arrived, LAST_VALUE(v) AS last_arrived,
           FIRST_VALUE(v ORDER BY v DESC) AS first_by_value, LAST_VALUE(v ORDER BY v DESC) AS last_by_value
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, first_arrived, last_arrived, first_by_value, last_by_value FROM w;",
        out("k STRING, first_arrived BIGINT, last_arrived BIGINT, first_by_value BIGINT, last_by_value BIGINT")
    );
    let expected = assert_same_after_restore(
        "first/last",
        &script,
        || rows(&[("a", 10, 0), ("a", 1, 0), ("a", 7, 0)]),
        || rows(&[("a", 4, 0), ("a", 12, 0)]),
    )
    .await;
    assert_eq!(expected, ["a|10|12|12|1"]);
}

#[tokio::test]
async fn nth_value_states_round_trip() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
           NTH_VALUE(v, 2) AS second, NTH_VALUE(v, 2 ORDER BY v % 3, ts) AS second_by_order
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, second, second_by_order FROM w;",
        out("k STRING, second BIGINT, second_by_order BIGINT")
    );
    let expected = assert_same_after_restore(
        "nth_value",
        &script,
        || rows(&[("a", 5, 0), ("a", 2, MIN)]),
        || rows(&[("a", 9, 2 * MIN), ("a", 3, 3 * MIN)]),
    )
    .await;
    assert_eq!(expected.len(), 1);
    assert!(expected[0].starts_with("a|"), "{expected:?}");
}

#[tokio::test]
async fn null_states_round_trip() {
    let source = "CREATE TABLE events (k STRING, v BIGINT, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');";
    let script = format!(
        "{source}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
           COUNT(v) AS counted, SUM(v) AS summed, MIN(v) AS least,
           FIRST_VALUE(v) AS first_v, LAST_VALUE(v) AS last_v,
           NTH_VALUE(v, 2) AS second, ARRAY_AGG(v) AS vals,
           STRING_AGG(CAST(v AS STRING), ',') AS joined
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, counted, summed, least, first_v, last_v, second, vals, joined FROM w;",
        out(
            "k STRING, counted BIGINT, summed BIGINT, least BIGINT, first_v BIGINT, last_v BIGINT, second BIGINT, vals ARRAY<BIGINT>, joined STRING"
        )
    );
    let expected = assert_same_after_restore(
        "null states",
        &script,
        || nullable_rows(&[(None, None, 0), (Some("a"), None, 0)]),
        || nullable_rows(&[(None, Some(5), MIN), (Some("a"), None, 2 * MIN)]),
    )
    .await;
    assert_eq!(expected.len(), 2, "{expected:?}");
    assert!(expected.iter().any(|line| line.contains("NULL")), "{expected:?}");
}

#[tokio::test]
async fn keys_closing_at_one_end_close_in_key_group_order_after_restore() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, n, w.start, w.end FROM w;",
        out("k STRING, n BIGINT, s TIMESTAMP(3), e TIMESTAMP(3)")
    );
    let mut keys: Vec<&str> = vec!["alpha", "beta", "gamma", "delta", "epsilon"];
    // The keys arrive in the reverse of their key-group order, the order windows that end
    // together close in, whether or not a restart is in between.
    keys.sort_by_key(|key| {
        std::cmp::Reverse(koral::keygroup::key_group(&[ScalarValue::Utf8(Some((*key).to_string()))]).unwrap())
    });
    let before: Vec<(&str, i64, i64)> = keys.iter().enumerate().map(|(i, k)| (*k, i as i64, 0)).collect();
    let after: Vec<(&str, i64, i64)> = keys.iter().map(|k| (*k, 100, MIN)).collect();
    let keys_owned: Vec<&str> = keys.iter().rev().copied().collect();
    let expected = assert_same_after_restore("key group order", &script, || rows(&before), || rows(&after)).await;
    let got_order: Vec<&str> = expected.iter().map(|line| line.split('|').next().unwrap()).collect();
    assert_eq!(got_order, keys_owned, "keys close in key group order");
}

/// The window scalar `w` of a TUMBLE over `start..end`.
fn window_scalar(start: i64, end: i64) -> ScalarValue {
    let DataType::Struct(fields) = koral::window::window_type() else {
        unreachable!("a window is a struct")
    };
    let arrays: Vec<Arc<dyn datafusion::arrow::array::Array>> = vec![
        Arc::new(TimestampMillisecondArray::from(vec![start])),
        Arc::new(TimestampMillisecondArray::from(vec![end])),
    ];
    ScalarValue::Struct(Arc::new(StructArray::new(fields, arrays, None)))
}

#[tokio::test]
async fn window_group_by_closes_in_key_group_order_after_restore() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW per_key AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         CREATE VIEW grouped AS SELECT k, w, SUM(n) AS total FROM per_key GROUP BY k, w;
         INSERT INTO out SELECT k, total FROM grouped;",
        out("k STRING, total BIGINT")
    );
    let window = window_scalar(0, 10 * MIN);
    let mut keys: Vec<&str> = vec!["alpha", "beta", "gamma", "delta"];
    keys.sort_by_key(|key| {
        std::cmp::Reverse(
            koral::keygroup::key_group(&[ScalarValue::Utf8(Some((*key).to_string())), window.clone()]).unwrap(),
        )
    });
    let before: Vec<(&str, i64, i64)> = keys.iter().enumerate().map(|(i, k)| (*k, i as i64, 0)).collect();
    let after: Vec<(&str, i64, i64)> = keys.iter().map(|k| (*k, 1, MIN)).collect();
    let keys_owned: Vec<&str> = keys.iter().rev().copied().collect();
    let expected = assert_same_after_restore(
        "window group by key group order",
        &script,
        || rows(&before),
        || rows(&after),
    )
    .await;
    let got_order: Vec<&str> = expected.iter().map(|line| line.split('|').next().unwrap()).collect();
    assert_eq!(got_order, keys_owned, "groups close in key group order");
}

#[tokio::test]
async fn window_state_in_the_old_format_is_refused() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, n FROM w;",
        out("k STRING, n BIGINT")
    );
    for damage in ["missing", "wrong"] {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut pipeline = pipeline(&script).await.unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            pipeline.process(rows(&[("a", 1, 0)]), &mut store).unwrap();
            let mut meta = pipeline.snapshot(&mut store).unwrap();
            if damage == "missing" {
                meta.retain(|(key, _)| !key.ends_with("/format"));
            } else {
                let format = meta
                    .iter_mut()
                    .find(|(key, _)| key.ends_with("/format"))
                    .expect("a window format is stored");
                assert_eq!(format.1, b"3");
                format.1 = b"2".to_vec();
            }
            store.checkpoint(&Default::default(), &meta).unwrap();
        }
        let store = StateStore::open(dir.path()).unwrap();
        let mut pipeline = pipeline(&script).await.unwrap();
        let error = pipeline.restore(&store).unwrap_err().to_string();
        assert!(
            error.contains("its window state was stored by an earlier version of Koral")
                && error.contains("needs a new state directory"),
            "{damage}: {error}"
        );
    }
}

#[tokio::test]
async fn window_keys_are_stored_under_their_key_group_and_read_by_range() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, n FROM w;",
        out("k STRING, n BIGINT")
    );
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&script).await.unwrap();
    let keys = ["a", "b", "c"];
    let events: Vec<(&str, i64, i64)> = keys.iter().enumerate().map(|(i, k)| (*k, i as i64, 0)).collect();
    pipeline.process(rows(&events), &mut store).unwrap();
    let meta = pipeline.snapshot(&mut store).unwrap();
    let table = meta
        .iter()
        .find_map(|(key, _)| key.strip_suffix("/definition"))
        .expect("a window operator stores its definition")
        .to_string();
    store.checkpoint(&Default::default(), &meta).unwrap();
    let stored = store
        .cursor_ranged(&table, &[], None)
        .unwrap()
        .map(|row| row.unwrap())
        .collect::<Vec<_>>();
    assert_eq!(stored.len(), keys.len());
    let mut names = std::collections::BTreeSet::new();
    for (key, value) in &stored {
        assert_eq!(key.len(), 18, "a stored key is its key group and a 16-byte key hash");
        let mut bytes = value.as_slice();
        let decoded = koral::state::decode_one(&mut bytes, &DataType::Utf8View).unwrap();
        let name = decoded.try_as_str().unwrap().unwrap().to_string();
        let encoded = koral::state::encode(&[ScalarValue::Utf8(Some(name.clone()))]).unwrap();
        assert_eq!(key, &stored_string_key(&name));
        assert_eq!(&value[..encoded.len()], &encoded[..], "the encoded key is at the front");
        assert!(
            bytes.len() < value.len(),
            "an open window has window state after its key"
        );
        names.insert(name);
        let group = u16::from_be_bytes([key[0], key[1]]) as usize;
        let one = store
            .cursor_ranged(
                &table,
                &(group as u16).to_be_bytes(),
                Some(&(group as u16 + 1).to_be_bytes()),
            )
            .unwrap()
            .map(|row| row.unwrap())
            .collect::<Vec<_>>();
        assert!(one.iter().any(|(k, _)| k == key), "a key is in its own group's range");
        assert!(
            one.iter()
                .all(|(k, _)| u16::from_be_bytes([k[0], k[1]]) as usize == group)
        );
    }
    assert_eq!(names, keys.iter().map(|k| k.to_string()).collect());
}

/// A checkpoint writes only the windows opened, changed or closed since the last one; its
/// window-bytes figure counts the keys and values of those windows alone.
#[tokio::test]
async fn a_checkpoint_writes_only_the_windows_that_changed() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, n FROM w;",
        out("k STRING, n BIGINT")
    );
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&script).await.unwrap();
    // a's session ends at 30 minutes; b's at 70.
    pipeline
        .process(rows(&[("a", 1, 0), ("b", 2, 40 * MIN)]), &mut store)
        .unwrap();
    let meta = pipeline.snapshot(&mut store).unwrap();
    let table = meta
        .iter()
        .find_map(|(key, _)| key.strip_suffix("/definition"))
        .expect("a window operator stores its definition")
        .to_string();
    let opened = pipeline.take_window_bytes();
    store.checkpoint(&Default::default(), &meta).unwrap();
    assert_eq!(
        store
            .cursor_ranged(&table, &[], None)
            .unwrap()
            .map(|row| row.unwrap())
            .collect::<Vec<_>>()
            .len(),
        2
    );

    // Only a changed (a row at its own start); its session still ends at 30 minutes. One
    // key is written, not the two open windows.
    pipeline.process(rows(&[("a", 3, 0)]), &mut store).unwrap();
    let meta = pipeline.snapshot(&mut store).unwrap();
    let changed = pipeline.take_window_bytes();
    store.checkpoint(&Default::default(), &meta).unwrap();
    assert!(opened > 0 && changed > 0, "{opened} bytes opened, {changed} changed");
    assert_eq!(opened, 2 * changed, "one of the two open windows changed");

    // a's session closes at 30 minutes; b's (at 40 minutes) stays open. The close writes
    // a delete for a's key alone.
    advance(&mut pipeline, 30 * MIN, &mut store);
    let meta = pipeline.snapshot(&mut store).unwrap();
    let closed = pipeline.take_window_bytes();
    store.checkpoint(&Default::default(), &meta).unwrap();
    assert_eq!(
        closed,
        stored_string_key("a").len() as u64,
        "a closed key is deleted by its stored key alone"
    );
    let left = store
        .cursor_ranged(&table, &[], None)
        .unwrap()
        .map(|row| row.unwrap())
        .collect::<Vec<_>>();
    assert_eq!(left.len(), 1, "only the open window remains");
    assert_eq!(left[0].0, stored_string_key("b"), "the key that stayed open is b's");
}

mod broker_test {
    use bytes::Bytes;
    use koral::kafka::{Client, Record, StartOffset};
    use std::time::Duration;

    const TOTAL_KEYS: usize = 100_000;
    const CHANGED_KEYS: usize = 5;

    fn script(input: &str, output: &str, marker: &str) -> String {
        format!(
            "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
             CREATE TABLE out (k STRING, n BIGINT, start_at STRING)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE TABLE marker (k STRING)
               WITH ('connector' = 'kafka', 'topic' = '{marker}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
               FROM events GROUP BY k, w;
             INSERT INTO out SELECT k, n, CAST(w.start AS STRING) FROM w;
             INSERT INTO marker SELECT k FROM events;",
            b = crate::kafka::broker()
        )
    }

    async fn produce(client: &Client, topic: &str, start: usize, count: usize) {
        client.partitions(topic, true).await.unwrap();
        let ts = "2026-12-09T10:12:00";
        for chunk in (start..start + count).collect::<Vec<_>>().chunks(500) {
            let records: Vec<Record> = chunk
                .iter()
                .map(|i| Record {
                    offset: 0,
                    timestamp: crate::now_ms(),
                    key: None,
                    value: Some(Bytes::from(
                        serde_json::json!({"k": format!("k{i:06}"), "ts": ts}).to_string(),
                    )),
                })
                .collect();
            client.produce(topic, 0, &records).await.unwrap();
        }
    }

    /// Run the unbounded job until the marker topic holds `rows` records, then stop it
    /// cleanly so its final checkpoint commits.
    async fn run_until(script: &str, dir: &std::path::Path, marker: &str, rows: usize) -> koral::JobReport {
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let job = koral::plan(script).await.unwrap();
        // A long interval: the clean stop's final checkpoint is the only one, so its
        // window bytes are the whole state the job has open.
        let config = crate::kafka::config(dir, 60_000);
        let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
        let client = Client::new(&crate::kafka::broker());
        let deadline = std::time::Instant::now() + Duration::from_secs(180);
        loop {
            client.partitions(marker, true).await.unwrap();
            let end = client.resolve_offset(marker, 0, StartOffset::Latest).await.unwrap();
            if end >= rows as i64 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the job wrote {end} of {rows} marker rows"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = stop.send(true);
        running.await.unwrap().unwrap()
    }

    /// The open window keys the state directory holds.
    fn open_windows(dir: &std::path::Path) -> usize {
        let store = koral::state::StateStore::open(dir).unwrap();
        (0..8)
            .map(|i| {
                store
                    .cursor_ranged(&format!("window/0.0/{i}"), &[], None)
                    .unwrap()
                    .map(|row| row.unwrap())
                    .collect::<Vec<_>>()
                    .len()
            })
            .sum()
    }

    /// After a checkpoint holds 100,000 open sessions, a later checkpoint that changes a
    /// few of them writes only those keys' window state.
    #[tokio::test]
    async fn a_large_session_job_writes_only_the_windows_that_changed() {
        let client = Client::new(&crate::kafka::broker());
        let input = crate::kafka::topic("state-events");
        let output = crate::kafka::topic("state-windows");
        let marker = crate::kafka::topic("state-marker");
        produce(&client, &input, 0, TOTAL_KEYS).await;
        let script = script(&input, &output, &marker);
        let dir = tempfile::tempdir().unwrap();
        let first = run_until(&script, dir.path(), &marker, TOTAL_KEYS).await;
        assert_eq!(first.rows_read, TOTAL_KEYS as u64);
        assert!(
            first.largest_window_checkpoint_bytes > 100_000,
            "the first checkpoint wrote all {TOTAL_KEYS} open sessions: {} bytes",
            first.largest_window_checkpoint_bytes
        );
        assert_eq!(
            open_windows(dir.path()),
            TOTAL_KEYS,
            "the checkpoint holds every open session"
        );

        // Restart on the same state: all 100,000 sessions restore, and only five change.
        produce(&client, &input, 0, CHANGED_KEYS).await;
        let second = run_until(&script, dir.path(), &marker, TOTAL_KEYS + CHANGED_KEYS).await;
        assert_eq!(second.rows_read, CHANGED_KEYS as u64);
        assert_eq!(
            open_windows(dir.path()),
            TOTAL_KEYS,
            "restoring and changing five sessions kept all 100,000 open"
        );
        eprintln!(
            "window checkpoint bytes: opening {TOTAL_KEYS} keys = {}, changing {CHANGED_KEYS} = {}",
            first.largest_window_checkpoint_bytes, second.largest_window_checkpoint_bytes
        );
        assert!(
            second.largest_window_checkpoint_bytes > 0,
            "the five changed windows wrote nothing"
        );
        assert!(
            second.largest_window_checkpoint_bytes * 1000 < first.largest_window_checkpoint_bytes,
            "changing {CHANGED_KEYS} of {TOTAL_KEYS} keys wrote {} bytes, against {} for all of them",
            second.largest_window_checkpoint_bytes,
            first.largest_window_checkpoint_bytes
        );
    }
}

/// A session key larger than the state store's 65,535-byte key limit checkpoints and
/// restores: the stored key is its key group plus a 16-byte key hash, with the full
/// encoded key at the front of the value.
#[tokio::test]
async fn a_session_key_longer_than_the_state_store_allows_round_trips() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, n FROM w;",
        out("k STRING, n BIGINT")
    );
    let key = "k".repeat(70_000);
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&script).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[(&key, 1, 0)]), &mut store).unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut restored = pipeline(&script).await.unwrap();
    restored.restore(&store).unwrap();
    restored.process(rows(&[(&key, 2, MIN)]), &mut store).unwrap();
    assert_eq!(advance(&mut restored, i64::MAX, &mut store), [format!("{key}|2")]);
}

/// A direct dictionary-of-dictionary failed to store on main (Arrow IPC refused it), so
/// it is refused before a window job runs, not left to fail at a checkpoint.
#[tokio::test]
async fn a_nested_dictionary_window_state_is_refused_before_the_job_runs() {
    let script = format!(
        "{SOURCE}{}
         CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
           FIRST_VALUE(arrow_cast(CAST(v AS STRING), 'Dictionary(Int32, Dictionary(Int32, Utf8))')) AS d
           FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, d FROM w;",
        out("k STRING, d STRING")
    );
    let error = pipeline(&script)
        .await
        .err()
        .expect("the query must be refused")
        .to_string();
    assert!(error.contains("cannot be stored yet"), "{error}");
}
