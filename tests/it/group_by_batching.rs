//! A continuously updated GROUP BY must give the same result for the same input however
//! Kafka cut it into batches, and whether it was restarted: the values of a float total,
//! an average, an approximate percentile and a DISTINCT set, and a rolling collection's
//! order, must not depend on where a batch happened to end. These tests feed one stream whole, one row at
//! a time, in fixed chunks and in random chunks, compare every key's final row byte for
//! byte, and recover from a checkpoint after each chunk (with different chunks before and
//! after the restart) to compare the final rows with a run that never stopped.

use crate::windows::{MIN, pipeline, text};
use datafusion::arrow::array::{
    Date32Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
};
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
        times: Some(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        watermarks: None,
        judged: None,
        keys: None,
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

/// Process `events` through `script` (rows built by `rows_of`), cut into batches of `sizes`
/// (cycled), checkpointing after each batch and, when `restart` is true, starting again
/// from the store and continuing with `then_sizes` (cycled), so the batches before and
/// after a restart differ; `cache` bounds the groups kept in memory. `advance` ends the run
/// by moving the watermark to the end of time. Returns every emitted row.
#[allow(clippy::too_many_arguments)]
async fn process_batches<E, F>(
    script: &str,
    rows_of: F,
    events: &[E],
    sizes: &[usize],
    then_sizes: &[usize],
    cache: usize,
    restart: bool,
    advance: bool,
) -> Vec<String>
where
    F: Fn(&[E]) -> Rows,
{
    let dir = tempfile::tempdir().unwrap();
    let mut pipe = pipeline(script).await.unwrap();
    pipe.set_group_cache(cache);
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = Vec::new();
    let (mut before, mut after) = (sizes.iter().cycle(), then_sizes.iter().cycle());
    let mut restarted = false;
    let mut at = 0;
    while at < events.len() {
        let size = if restarted {
            after.next().unwrap()
        } else {
            before.next().unwrap()
        };
        let end = (at + size).min(events.len());
        out.extend(text(&pipe.process(rows_of(&events[at..end]), &mut store).unwrap()));
        at = end;
        let meta = pipe.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        if restart {
            drop(store);
            pipe = pipeline(script).await.unwrap();
            pipe.set_group_cache(cache);
            store = StateStore::open(dir.path()).unwrap();
            pipe.restore(&store).unwrap();
            restarted = true;
        }
    }
    if advance {
        out.extend(crate::windows::advance(&mut pipe, i64::MAX, &mut store));
    }
    out
}

/// The lifetime script through [`process_batches`], ending at the end of time.
async fn run(
    events: &[(&'static str, f64, i64)],
    sizes: &[usize],
    then_sizes: &[usize],
    cache: usize,
    restart: bool,
) -> Vec<String> {
    process_batches(&script(), rows, events, sizes, then_sizes, cache, restart, true).await
}

/// The same events give every key the same final row, byte for byte, whether they arrive
/// whole, one at a time or in fixed and random chunks.
#[tokio::test]
async fn the_result_does_not_depend_on_how_the_input_was_batched() {
    let events = events();
    let expected = latest(
        &run(
            &events,
            &[events.len()],
            &[events.len()],
            koral::group::CACHE_GROUPS,
            false,
        )
        .await,
    );
    for sizes in [
        vec![1],
        vec![7],
        vec![64, 3, 1, 200],
        random_sizes(0x9e37_79b9_7f4a_7c15, events.len()),
    ] {
        let got = latest(&run(&events, &sizes, &sizes, koral::group::CACHE_GROUPS, false).await);
        assert_eq!(got, expected, "batches {sizes:?}");
    }
}

/// A restart across a checkpoint after every chunk gives the whole input's final rows,
/// whatever the batches before and after the restart; with every group in memory and with
/// none, where every chunk is written, evicted and read back. Restarting with the same
/// batches throughout adds no rows to an uninterrupted run.
#[tokio::test]
async fn a_restart_gives_the_rows_of_an_uninterrupted_run() {
    let events = events();
    for cache in [koral::group::CACHE_GROUPS, 0] {
        let whole = latest(&run(&events, &[events.len()], &[events.len()], cache, false).await);
        for (sizes, then_sizes) in [(vec![31], vec![64, 3, 1, 200]), (vec![64, 3, 1, 200], vec![31])] {
            let uninterrupted = latest(&run(&events, &sizes, &sizes, cache, false).await);
            assert_eq!(uninterrupted, whole, "cache {cache}, batches {sizes:?}");
            let restarted = latest(&run(&events, &sizes, &then_sizes, cache, true).await);
            assert_eq!(
                restarted, whole,
                "cache {cache}, batches {sizes:?} then {then_sizes:?}: restarted final rows"
            );
        }
        let uninterrupted = run(&events, &[31], &[31], cache, false).await;
        let restarted = run(&events, &[31], &[31], cache, true).await;
        assert_eq!(restarted, uninterrupted, "cache {cache}: rows and order");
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
        times: Some(Int64Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
        watermarks: None,
        judged: None,
        keys: None,
    }
}

/// The rolling script through [`process_batches`], without advancing time: the rows' own
/// times decide their triggers, so the last row the events gave is the final one.
async fn rolling_run(
    events: &[(&'static str, f64, i32, i64)],
    sizes: &[usize],
    then_sizes: &[usize],
    cache: usize,
    restart: bool,
) -> Vec<String> {
    process_batches(
        &rolling_script(),
        rolling_rows,
        events,
        sizes,
        then_sizes,
        cache,
        restart,
        false,
    )
    .await
}

/// A rolling range's float SUM/AVG shares one state over the panes in range, and a batch
/// adds a batch's panes in day order while single rows arrive in event order. The events
/// tie on the event date (so the same trigger) but have different contribution days, and
/// values whose sums round differently in the two orders: the result must be the same
/// whichever way they are batched, and across restarts with different batches.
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
        let expected = latest(&rolling_run(&events, &[events.len()], &[events.len()], cache, false).await);
        for (before, after) in [
            (vec![1], vec![3]),
            (vec![3], vec![1]),
            (random_sizes(0x5d5d_5d5d_5d5d_5d5d, events.len()), vec![2]),
        ] {
            let batched = latest(&rolling_run(&events, &before, &before, cache, false).await);
            assert_eq!(batched, expected, "cache {cache}, batches {before:?}");
            let restarted = latest(&rolling_run(&events, &before, &after, cache, true).await);
            assert_eq!(
                restarted, expected,
                "cache {cache}, batches {before:?} then {after:?}: restarted final rows"
            );
        }
        // Restarting with the same batches throughout adds no rows to an uninterrupted run.
        let uninterrupted = rolling_run(&events, &[3], &[3], cache, false).await;
        let restarted = rolling_run(&events, &[3], &[3], cache, true).await;
        assert_eq!(restarted, uninterrupted, "cache {cache}: rows and order");
    }
}

const COLLECTION_SOURCE: &str = "
    CREATE TABLE events (k STRING NOT NULL, d DOUBLE, tie BIGINT, day DATE, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
";

fn collection_script() -> String {
    let range = "day BETWEEN EVENT_DATE() - INTERVAL '2' DAY AND EVENT_DATE()";
    format!(
        "{COLLECTION_SOURCE}
         CREATE TABLE out (k STRING, n BIGINT, arrival STRING, tied STRING, s_arrival STRING,
           s_tied STRING, nth STRING, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, COUNT(*),
           ARRAY_TO_STRING(ARRAY_AGG(CAST(d AS STRING)) FILTER (WHERE {range}), ',') AS arrival,
           ARRAY_TO_STRING(ARRAY_AGG(CAST(d AS STRING) ORDER BY tie) FILTER (WHERE {range}), ',') AS tied,
           STRING_AGG(CAST(d AS STRING), ',') FILTER (WHERE {range}) AS s_arrival,
           STRING_AGG(CAST(d AS STRING), ',' ORDER BY tie) FILTER (WHERE {range}) AS s_tied,
           NTH_VALUE(CAST(d AS STRING), 2) FILTER (WHERE {range}) AS nth
           FROM events GROUP BY k;"
    )
}

/// Rows of (key, value, tie, contribution day, event time in ms).
fn collection_rows(rows: &[(&str, f64, i64, i32, i64)]) -> Rows {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        Field::new("d", DataType::Float64, true),
        Field::new("tie", DataType::Int64, false),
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
            Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            Arc::new(Date32Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
            Arc::new(TimestampMillisecondArray::from(
                rows.iter().map(|r| r.4).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Rows {
        batch,
        times: Some(Int64Array::from(rows.iter().map(|r| r.4).collect::<Vec<_>>())),
        watermarks: None,
        judged: None,
        keys: None,
    }
}

/// The collection script through [`process_batches`], without advancing time.
async fn collection_run(
    events: &[(&'static str, f64, i64, i32, i64)],
    sizes: &[usize],
    then_sizes: &[usize],
    cache: usize,
    restart: bool,
) -> Vec<String> {
    process_batches(
        &collection_script(),
        collection_rows,
        events,
        sizes,
        then_sizes,
        cache,
        restart,
        false,
    )
    .await
}

/// A rolling collection without an `ORDER BY` takes its rows in arrival order, and its
/// combination is rebuilt from its panes rather than appended to as rows arrive: the
/// elements must be in arrival order whatever the batching, including across restarts. The
/// `ORDER BY tie` variants tie on every row, so their order is the bucket order (day by
/// day). `NTH_VALUE` picks the nth row in arrival order.
#[tokio::test]
async fn a_rolling_collection_does_not_depend_on_how_the_input_was_batched() {
    let day = 10 * DAY;
    let events = [
        // day 10: the trigger date, so the evaluation point does not move.
        ("c", 1.1, 0, 10, day),
        ("c", 1.2, 0, 8, day + MIN),
        ("c", 1.3, 0, 9, day + 2 * MIN),
        // A day already out of range narrows the valid interval of the combination.
        ("c", 1.4, 0, 7, day + 3 * MIN),
        ("c", 1.5, 0, 10, day + 4 * MIN),
        ("c", 1.6, 0, 10, day + 5 * MIN),
    ];
    for cache in [koral::group::CACHE_GROUPS, 0] {
        let expected = latest(&collection_run(&events, &[events.len()], &[events.len()], cache, false).await);
        // In arrival order the rows of days 8, 9 and 10 are 1.1, 1.2, 1.3, 1.5 and 1.6
        // (day 7's 1.4 is out of range); an `ORDER BY tie` whose keys all tie keeps the
        // bucket order, day by day.
        assert!(
            expected["c"].starts_with("c|6|1.1,1.2,1.3,1.5,1.6|1.2,1.3,1.1,1.5,1.6|"),
            "{}",
            expected["c"]
        );
        assert!(expected["c"].ends_with("|1.2"), "{}", expected["c"]);
        for (before, after) in [(vec![1], vec![3]), (vec![3], vec![1]), (vec![2], vec![4, 1])] {
            let batched = latest(&collection_run(&events, &before, &before, cache, false).await);
            assert_eq!(batched, expected, "cache {cache}, batches {before:?}");
            let restarted = latest(&collection_run(&events, &before, &after, cache, true).await);
            assert_eq!(
                restarted, expected,
                "cache {cache}, batches {before:?} then {after:?}: restarted final rows"
            );
        }
    }
}

fn distinct_script() -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, dsum DOUBLE, davg DOUBLE, dvar DOUBLE, dvar_pop DOUBLE,
           ds STRING, dstr STRING, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, SUM(DISTINCT d), AVG(DISTINCT d),
           VAR_SAMP(DISTINCT d), VAR_POP(DISTINCT d),
           ARRAY_TO_STRING(ARRAY_AGG(DISTINCT CAST(d AS STRING)), ','),
           STRING_AGG(DISTINCT CAST(d AS STRING), ',') FROM events GROUP BY k;"
    )
}

/// The distinct script through [`process_batches`], ending at the end of time.
async fn distinct_run(
    events: &[(&'static str, f64, i64)],
    sizes: &[usize],
    then_sizes: &[usize],
    cache: usize,
    restart: bool,
) -> Vec<String> {
    process_batches(
        &distinct_script(),
        rows,
        events,
        sizes,
        then_sizes,
        cache,
        restart,
        true,
    )
    .await
}

/// A `DISTINCT` aggregate's values are combined in one fixed order, so every key's final
/// row is the uninterrupted run's, byte for byte, whatever the batches and the cache,
/// including across a restart. (Before KOR-77, DataFusion's hash-set order made a float
/// `SUM` differ in its last digits and listed `ARRAY_AGG(DISTINCT ...)` differently.)
#[tokio::test]
async fn distinct_aggregates_give_the_rows_of_an_uninterrupted_run() {
    let events = events();
    for cache in [koral::group::CACHE_GROUPS, 0] {
        let whole = latest(&distinct_run(&events, &[events.len()], &[events.len()], cache, false).await);
        for sizes in [
            vec![1],
            vec![7],
            vec![64, 3, 1, 200],
            random_sizes(0x5eed_5eed, events.len()),
        ] {
            let batched = latest(&distinct_run(&events, &sizes, &sizes, cache, false).await);
            assert_eq!(batched, whole, "cache {cache}, batches {sizes:?}");
            let restarted = latest(&distinct_run(&events, &sizes, &[31], cache, true).await);
            assert_eq!(
                restarted, whole,
                "cache {cache}, batches {sizes:?} then [31]: restarted final rows"
            );
        }
    }
}

fn rolling_distinct_script() -> String {
    format!(
        "{ROLLING_SOURCE}
         CREATE TABLE out (k STRING, dsum DOUBLE, davg DOUBLE, dvar DOUBLE, dstr STRING,
           PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k,
           SUM(DISTINCT d) FILTER (WHERE day BETWEEN EVENT_DATE() - INTERVAL '2' DAY AND EVENT_DATE()),
           AVG(DISTINCT d) FILTER (WHERE day BETWEEN EVENT_DATE() - INTERVAL '2' DAY AND EVENT_DATE()),
           VAR_SAMP(DISTINCT d) FILTER (WHERE day BETWEEN EVENT_DATE() - INTERVAL '2' DAY AND EVENT_DATE()),
           STRING_AGG(DISTINCT CAST(d AS STRING), ',') FILTER (WHERE day BETWEEN EVENT_DATE() - INTERVAL '2' DAY AND EVENT_DATE())
           FROM events GROUP BY k;"
    )
}

/// The rolling distinct script through [`process_batches`], without advancing time.
async fn rolling_distinct_run(
    events: &[(&'static str, f64, i32, i64)],
    sizes: &[usize],
    then_sizes: &[usize],
    cache: usize,
    restart: bool,
) -> Vec<String> {
    process_batches(
        &rolling_distinct_script(),
        rolling_rows,
        events,
        sizes,
        then_sizes,
        cache,
        restart,
        false,
    )
    .await
}

/// A rolling range's DISTINCT sums and averages are rebuilt from its per-day panes in the
/// values' fixed order, so they are the same whatever the batching, after a restart and
/// with every group evicted and read back: the panes' state restores into the same set.
#[tokio::test]
async fn a_rolling_distinct_aggregate_gives_the_rows_of_an_uninterrupted_run() {
    let day = 10 * DAY;
    let events = [
        // day 10: the trigger date, so the evaluation point does not move.
        ("r", 1.0, 10, day),
        ("r", 1e16, 8, day + MIN),
        ("r", -1e16, 9, day + 2 * MIN),
        ("r", 0.5, 10, day + 3 * MIN),
        ("r", -0.5, 10, day + 4 * MIN),
        // A day already out of range narrows the valid interval of the combination.
        ("r", 5e15, 7, day + 5 * MIN),
    ];
    for cache in [koral::group::CACHE_GROUPS, 0] {
        let whole = latest(&rolling_distinct_run(&events, &[events.len()], &[events.len()], cache, false).await);
        for (before, after) in [(vec![1], vec![3]), (vec![3], vec![1]), (vec![2], vec![4, 1])] {
            let batched = latest(&rolling_distinct_run(&events, &before, &before, cache, false).await);
            assert_eq!(batched, whole, "cache {cache}, batches {before:?}");
            let restarted = latest(&rolling_distinct_run(&events, &before, &after, cache, true).await);
            assert_eq!(
                restarted, whole,
                "cache {cache}, batches {before:?} then {after:?}: restarted final rows"
            );
        }
    }
}

/// Summing a `DISTINCT` float set in the order a hash set iterates changes the result's
/// last digits: these magnitudes make the addition order matter, so this fails if a
/// restart or an eviction rebuilds the set in another order.
#[tokio::test]
async fn distinct_float_sums_survive_a_restart_and_eviction() {
    let values = [
        1e16, -1e16, 1e15, -1e15, 1.0, 2.0, 3.25, 0.1, 0.3, -0.5, 7.0, 1e-9, 11.5, 0.7, 1.1, 4.4, 5.5, 6.6, 8.8, 9.9,
        1.0, 2.0, 3.25,
    ];
    let events: Vec<(&'static str, f64, i64)> = values
        .iter()
        .enumerate()
        .map(|(i, d)| ("s", *d, i as i64 * MIN))
        .collect();
    for cache in [koral::group::CACHE_GROUPS, 0] {
        let whole = latest(&distinct_run(&events, &[events.len()], &[events.len()], cache, false).await);
        for (before, after) in [(vec![1], vec![3]), (vec![3], vec![1]), (vec![2], vec![4, 1])] {
            let batched = latest(&distinct_run(&events, &before, &before, cache, false).await);
            assert_eq!(batched, whole, "cache {cache}, batches {before:?}");
            let restarted = latest(&distinct_run(&events, &before, &after, cache, true).await);
            assert_eq!(
                restarted, whole,
                "cache {cache}, batches {before:?} then {after:?}: restarted final rows"
            );
        }
    }
}

fn variance_script() -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, dvar DOUBLE, dvarp DOUBLE, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, VAR_SAMP(DISTINCT d), VAR_POP(DISTINCT d) FROM events GROUP BY k;"
    )
}

async fn variance_run(
    events: &[(&'static str, f64, i64)],
    sizes: &[usize],
    then_sizes: &[usize],
    cache: usize,
    restart: bool,
) -> Vec<String> {
    process_batches(
        &variance_script(),
        rows,
        events,
        sizes,
        then_sizes,
        cache,
        restart,
        true,
    )
    .await
}

/// A `DISTINCT` variance's last digits depend on the order its mean and squared distances
/// are summed in: these magnitudes make that order matter, so this fails if a restart or
/// an eviction rebuilds the set in another order.
#[tokio::test]
async fn distinct_variances_survive_a_restart_and_eviction() {
    let values = [1e8, -1e8, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0];
    let events: Vec<(&'static str, f64, i64)> = values
        .iter()
        .enumerate()
        .map(|(i, d)| ("v", *d, i as i64 * MIN))
        .collect();
    for cache in [koral::group::CACHE_GROUPS, 0] {
        let whole = latest(&variance_run(&events, &[events.len()], &[events.len()], cache, false).await);
        for (before, after) in [(vec![1], vec![3]), (vec![3], vec![1]), (vec![2], vec![4, 1])] {
            let batched = latest(&variance_run(&events, &before, &before, cache, false).await);
            assert_eq!(batched, whole, "cache {cache}, batches {before:?}");
            let restarted = latest(&variance_run(&events, &before, &after, cache, true).await);
            assert_eq!(
                restarted, whole,
                "cache {cache}, batches {before:?} then {after:?}: restarted final rows"
            );
        }
    }
}

fn variance_and_string_script() -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, dvar DOUBLE, dvarp DOUBLE, dstr STRING, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, VAR_SAMP(DISTINCT d), VAR_POP(DISTINCT d),
           STRING_AGG(DISTINCT CAST(d AS STRING), ',') FROM events GROUP BY k;"
    )
}

async fn variance_and_string_run(
    events: &[(&'static str, f64, i64)],
    sizes: &[usize],
    then_sizes: &[usize],
    cache: usize,
    restart: bool,
) -> Vec<String> {
    process_batches(
        &variance_and_string_script(),
        rows,
        events,
        sizes,
        then_sizes,
        cache,
        restart,
        true,
    )
    .await
}

/// A `DISTINCT` variance sums its values in the order the set holds them and a `DISTINCT`
/// `STRING_AGG` joins them in it: a restart, or every group evicted and read back, must
/// give the uninterrupted run's row.
#[tokio::test]
async fn distinct_variance_and_string_aggregate_survive_a_restart_and_eviction() {
    // The joined strings follow the set's order, so a hash-set order changes them; the
    // variance columns ride along, and `distinct_variances_survive_a_restart_and_eviction`
    // uses magnitudes whose last digits depend on the summation order.
    let values = [
        1e16, -1e16, 1e15, -1e15, 1.0, 2.0, 3.25, 0.1, 0.3, -0.5, 7.0, 1e-9, 11.5, 0.7, 1.1, 4.4, 5.5, 6.6, 8.8, 9.9,
        1.0, 2.0, 3.25,
    ];
    let events: Vec<(&'static str, f64, i64)> = values
        .iter()
        .enumerate()
        .map(|(i, d)| ("s", *d, i as i64 * MIN))
        .collect();
    for cache in [koral::group::CACHE_GROUPS, 0] {
        let whole = latest(&variance_and_string_run(&events, &[events.len()], &[events.len()], cache, false).await);
        for (before, after) in [(vec![1], vec![3]), (vec![3], vec![1]), (vec![2], vec![4, 1])] {
            let batched = latest(&variance_and_string_run(&events, &before, &before, cache, false).await);
            assert_eq!(batched, whole, "cache {cache}, batches {before:?}");
            let restarted = latest(&variance_and_string_run(&events, &before, &after, cache, true).await);
            assert_eq!(
                restarted, whole,
                "cache {cache}, batches {before:?} then {after:?}: restarted final rows"
            );
        }
    }
}
