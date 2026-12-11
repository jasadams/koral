//! A continuously updated GROUP BY must give the same result for the same input however
//! Kafka cut it into batches, and whether it was restarted: the values of a float total,
//! an average and an approximate percentile must not change in their last bits because a
//! slice of rows happened to be added to an accumulator in one call instead of one at a
//! time. These tests feed one stream whole, one row at a time, in fixed chunks and in
//! random chunks, compare every key's final row byte for byte, and recover from a
//! checkpoint after each chunk to compare every emitted row with a run that never stopped.

use crate::windows::{MIN, pipeline, text};
use datafusion::arrow::array::{Date32Array, Float64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use koral::pipeline::Rows;
use koral::state::StateStore;
use std::collections::BTreeMap;
use std::sync::Arc;

const SOURCE: &str = "
    CREATE TABLE events (k STRING NOT NULL, d DOUBLE, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
";

fn script() -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, n BIGINT, total DOUBLE, avg DOUBLE, p50 DOUBLE,
           PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, COUNT(*), SUM(d), AVG(d), APPROX_PERCENTILE_CONT(d, 0.5)
           FROM events GROUP BY k;"
    )
}

/// Rows of (key, value, event time in ms), as a source with a DOUBLE value.
fn rows(rows: &[(&str, f64, i64)]) -> Rows {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        Field::new("d", DataType::Float64, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
    ]));
    let keys = StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let keys = datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            keys,
            Arc::new(Float64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(TimestampMillisecondArray::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Rows {
        batch,
        times: Some(datafusion::arrow::array::Int64Array::from(
            rows.iter().map(|r| r.2).collect::<Vec<_>>(),
        )),
        watermarks: None,
    }
}

/// The events all tests feed: three keys. `a`'s rows alternate values of very different
/// magnitudes, so adding them in one slice and adding them one at a time round
/// differently (the association of `+` decides the last bits); `b` is a long tail of
/// 0.1-like values whose sum depends on the same; `p`'s values are deliberately out of
/// order and skewed, so an approximate percentile's digest is fed differently by a
/// sorted batch than by the arrival order.
fn events() -> Vec<(&'static str, f64, i64)> {
    let mut out = Vec::new();
    let mut at = 0;
    let mut push = |k: &'static str, d: f64, out: &mut Vec<(&'static str, f64, i64)>| {
        out.push((k, d, at));
        at += MIN;
    };
    let magnitudes = [1e16, -1e16, 1.0, 1.0, 1.0, 3.25, -1e16, 0.5, 1e16, 2.0, -1e16, 7.0];
    for round in 0..12 {
        for v in magnitudes.iter() {
            let v = if round % 3 == 0 {
                *v
            } else {
                *v * (1.0 + round as f64 / 17.0)
            };
            push("a", v, &mut out);
        }
    }
    for i in 0..400 {
        let v = match i % 40 {
            0 => 0.1,
            1 => 1e-9,
            2 => 12345.6789,
            _ => (i as f64 % 7.0) * 0.3,
        };
        push("b", v, &mut out);
    }
    // Out of order and skewed: many small values, a few far away.
    let value = |i: usize| match i % 37 {
        0 => 1e9,
        1 => -1e9,
        2 => 5e8,
        _ => ((i * 7919) % 1000) as f64 / 7.0,
    };
    for i in (0..500).step_by(2) {
        push("p", value(i), &mut out);
    }
    for i in (1..500).step_by(2) {
        push("p", value(i), &mut out);
    }
    out
}

/// The final row of each key: what the sink holds at the end, deletions dropped.
fn latest(out: &[String]) -> BTreeMap<String, String> {
    let mut latest = BTreeMap::new();
    for row in out {
        if let Some(row) = row.strip_prefix('-') {
            latest.remove(row.split('|').next().unwrap());
        } else {
            latest.insert(row.split('|').next().unwrap().to_string(), row.clone());
        }
    }
    latest
}

/// Process `events` cut into batches of `sizes` (cycled), checkpointing after each batch
/// and, when `restart` is true, starting again from the store as a recovering job does;
/// `cache` bounds the groups kept in memory. Then let time pass to the end. Returns every
/// emitted row.
async fn run(events: &[(&'static str, f64, i64)], sizes: &[usize], cache: usize, restart: bool) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let mut pipe = pipeline(&script()).await.unwrap();
    pipe.set_group_cache(cache);
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = Vec::new();
    let (mut at, mut size) = (0, sizes.iter().cycle());
    while at < events.len() {
        let end = (at + size.next().unwrap()).min(events.len());
        out.extend(text(&pipe.process(rows(&events[at..end]), &mut store).unwrap()));
        at = end;
        let meta = pipe.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        if restart {
            drop(store);
            pipe = pipeline(&script()).await.unwrap();
            pipe.set_group_cache(cache);
            store = StateStore::open(dir.path()).unwrap();
            pipe.restore(&store).unwrap();
        }
    }
    out.extend(text(&pipe.advance(i64::MAX, &mut store).unwrap()));
    out
}

/// Deterministic random chunk sizes, 1 to 200 rows, long enough for the stream.
fn random_sizes(seed: u64, rows: usize) -> Vec<usize> {
    let mut state = seed;
    let mut sizes = Vec::new();
    let mut total = 0;
    while total < rows {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let size = 1 + (state % 200) as usize;
        sizes.push(size);
        total += size;
    }
    sizes
}

/// The same events give every key the same final row, byte for byte, whether they arrive
/// whole, one at a time or in fixed and random chunks.
#[tokio::test]
async fn the_result_does_not_depend_on_how_the_input_was_batched() {
    let events = events();
    let expected = latest(&run(&events, &[events.len()], koral::group::CACHE_GROUPS, false).await);
    for sizes in [
        vec![1],
        vec![7],
        vec![64, 3, 1, 200],
        random_sizes(0x9e37_79b9_7f4a_7c15, events.len()),
    ] {
        let got = latest(&run(&events, &sizes, koral::group::CACHE_GROUPS, false).await);
        assert_eq!(got, expected, "batches {sizes:?}");
    }
}

/// A restart across a checkpoint after every chunk gives the same rows as a run that was
/// never stopped, in the same order, and the same final rows: with every group in memory,
/// and with none, where every chunk is written, evicted and read back.
#[tokio::test]
async fn a_restart_gives_the_rows_of_an_uninterrupted_run() {
    let events = events();
    for cache in [koral::group::CACHE_GROUPS, 0] {
        for sizes in [vec![7], vec![64, 3, 1, 200]] {
            let uninterrupted = run(&events, &sizes, cache, false).await;
            let restarted = run(&events, &sizes, cache, true).await;
            assert_eq!(
                restarted, uninterrupted,
                "cache {cache}, batches {sizes:?}: rows and order"
            );
            assert_eq!(
                latest(&restarted),
                latest(&uninterrupted),
                "cache {cache}, batches {sizes:?}: final rows"
            );
        }
    }
}

const DAY: i64 = 86_400_000;

const ROLLING_SOURCE: &str = "
    CREATE TABLE events (k STRING NOT NULL, d DOUBLE, day DATE, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
";

fn rolling_script() -> String {
    format!(
        "{ROLLING_SOURCE}
         CREATE TABLE out (k STRING, n BIGINT, recent DOUBLE, recent_avg DOUBLE,
           PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, COUNT(*),
           SUM(d) FILTER (WHERE day BETWEEN EVENT_DATE() - INTERVAL '2' DAY AND EVENT_DATE()),
           AVG(d) FILTER (WHERE day BETWEEN EVENT_DATE() - INTERVAL '2' DAY AND EVENT_DATE())
           FROM events GROUP BY k;"
    )
}

/// Rows of (key, value, contribution day (days since the epoch), event time in ms).
fn rolling_rows(rows: &[(&str, f64, i32, i64)]) -> Rows {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        Field::new("d", DataType::Float64, true),
        Field::new("day", DataType::Date32, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
    ]));
    let keys = StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let keys = datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            keys,
            Arc::new(Float64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Date32Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            Arc::new(TimestampMillisecondArray::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Rows {
        batch,
        times: Some(datafusion::arrow::array::Int64Array::from(
            rows.iter().map(|r| r.3).collect::<Vec<_>>(),
        )),
        watermarks: None,
    }
}

/// Process the rolling events cut into batches of `sizes`, checkpointing after each batch
/// and, when `restart` is true, starting again from the store; `cache` bounds the groups
/// kept in memory. No watermark is advanced: the rows' own times decide their triggers, so
/// the last row the events gave is the final one. Returns every emitted row.
async fn rolling_run(
    events: &[(&'static str, f64, i32, i64)],
    sizes: &[usize],
    cache: usize,
    restart: bool,
) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let mut pipe = pipeline(&rolling_script()).await.unwrap();
    pipe.set_group_cache(cache);
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = Vec::new();
    let (mut at, mut size) = (0, sizes.iter().cycle());
    while at < events.len() {
        let end = (at + size.next().unwrap()).min(events.len());
        out.extend(text(&pipe.process(rolling_rows(&events[at..end]), &mut store).unwrap()));
        at = end;
        let meta = pipe.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        if restart {
            drop(store);
            pipe = pipeline(&rolling_script()).await.unwrap();
            pipe.set_group_cache(cache);
            store = StateStore::open(dir.path()).unwrap();
            pipe.restore(&store).unwrap();
        }
    }
    out
}

/// A rolling range's float SUM/AVG shares one state over the panes in range, and a batch
/// adds a batch's panes in day order while single rows arrive in event order. The events
/// tie on the event date (so the same trigger) but have different contribution days, and
/// values whose sums round differently in the two orders: the result must be the same
/// whichever way they are batched, and across restarts, with every group in memory and
/// with none.
#[tokio::test]
async fn a_rolling_float_sum_does_not_depend_on_how_the_input_was_batched() {
    let day = 10 * DAY;
    let events = [
        // day 10: the trigger date, so the evaluation point does not move.
        ("r", 1.0, 10, day),
        ("r", 1e16, 8, day + MIN),
        ("r", -1e16, 9, day + 2 * MIN),
        // A day already out of range narrows the valid interval of the combination.
        ("r", 5e15, 7, day + 3 * MIN),
        ("r", 0.5, 10, day + 4 * MIN),
        ("r", -0.5, 10, day + 5 * MIN),
    ];
    for cache in [koral::group::CACHE_GROUPS, 0] {
        let expected = latest(&rolling_run(&events, &[events.len()], cache, false).await);
        for sizes in [vec![1], vec![3], random_sizes(0x5d5d_5d5d_5d5d_5d5d, events.len())] {
            let batched = rolling_run(&events, &sizes, cache, false).await;
            assert_eq!(latest(&batched), expected, "cache {cache}, batches {sizes:?}");
            let restarted = rolling_run(&events, &sizes, cache, true).await;
            assert_eq!(restarted, batched, "cache {cache}, batches {sizes:?}: restarted rows");
            assert_eq!(
                latest(&restarted),
                expected,
                "cache {cache}, batches {sizes:?}: restarted final rows"
            );
        }
    }
}
