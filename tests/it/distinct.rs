//! `DISTINCT` is computed by DataFusion's accumulator (Koral's own fixed-order one for a
//! float `SUM` or `AVG` and `ARRAY_AGG` without `ORDER BY`, see `src/distinct.rs`), except for the aggregates
//! DataFusion says it cannot make distinct (`DistinctHandling::Unsupported`) and
//! `FIRST_VALUE`/`LAST_VALUE`: those are refused before the job runs rather than fail at
//! the first row or return the non-distinct answer. The first and last values are tagged
//! `Sensitive` although their accumulators ignore `DISTINCT`; deduplication could drop the
//! row Koral's ordering would pick, so both are refused. `ANY_VALUE` keeps its DISTINCT:
//! any of the values is a valid answer.
//!
//! Before this refusal, `STDDEV(DISTINCT d)`, `STDDEV_POP`, `COVAR_SAMP`, `COVAR_POP`,
//! `CORR`, every `REGR_*`, `APPROX_MEDIAN` and `APPROX_PERCENTILE_CONT_WITH_WEIGHT` failed
//! with DataFusion's "aggregations are not available" error when the first row reached the
//! accumulator, and `APPROX_PERCENTILE_CONT(DISTINCT v, 0.5)` silently returned the plain
//! median: over rows 1, 1, 2 and 3 it gave 1.5 where the distinct median of 1, 2 and 3 is
//! 2. `NTH_VALUE(DISTINCT ...)` was already refused by hand; it is now refused by the same
//! check.

use crate::windows::{MIN, pipeline, text};
use datafusion::arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use koral::pipeline::Rows;
use koral::state::StateStore;
use std::sync::Arc;

const SOURCE: &str = "
    CREATE TABLE events (k STRING NOT NULL, v BIGINT, d DOUBLE, ts TIMESTAMP(3) NOT NULL,
      WATERMARK FOR ts AS ts)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
";

/// A script computing `expr` over one session window per key.
fn window_script(expr: &str, column: &str) -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, x {column})
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT k, {expr} FROM events GROUP BY k, SESSION(INTERVAL '30 minutes');"
    )
}

/// A script computing `expr` in a continuously updated GROUP BY.
fn group_script(expr: &str, column: &str) -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, x {column}, PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT k, {expr} FROM events GROUP BY k;"
    )
}

/// Rows of (key, value, double value, event time in ms).
fn events() -> Rows {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        Field::new("v", DataType::Int64, true),
        Field::new("d", DataType::Float64, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
    ]));
    let values = [
        ("a", 1, 1.5, 0),
        ("a", 1, 1.5, MIN),
        ("a", 2, 2.5, 2 * MIN),
        ("a", 3, 4.0, 3 * MIN),
    ];
    let keys = StringArray::from(values.iter().map(|r| r.0).collect::<Vec<_>>());
    let keys = datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            keys,
            Arc::new(Int64Array::from(values.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(values.iter().map(|r| r.2).collect::<Vec<_>>())),
            Arc::new(TimestampMillisecondArray::from(
                values.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Rows {
        batch,
        times: Some(Int64Array::from(values.iter().map(|r| r.3).collect::<Vec<_>>())),
        watermarks: None,
        judged: None,
    }
}

/// Aggregates over (`v` BIGINT, `d` DOUBLE) that DataFusion 56 tags
/// `DistinctHandling::Unsupported`, or whose accumulator ignores DISTINCT and whose row
/// deduplication could change (FIRST_VALUE, LAST_VALUE), with the name each is refused by.
const REFUSED: &[&str] = &[
    "STDDEV(DISTINCT d)",
    "STDDEV_POP(DISTINCT d)",
    "COVAR_SAMP(DISTINCT d, d)",
    "COVAR_POP(DISTINCT d, d)",
    "CORR(DISTINCT d, d)",
    "REGR_SLOPE(DISTINCT d, d)",
    "REGR_INTERCEPT(DISTINCT d, d)",
    "REGR_R2(DISTINCT d, d)",
    "REGR_COUNT(DISTINCT d, d)",
    "REGR_AVGX(DISTINCT d, d)",
    "REGR_AVGY(DISTINCT d, d)",
    "REGR_SXX(DISTINCT d, d)",
    "REGR_SYY(DISTINCT d, d)",
    "REGR_SXY(DISTINCT d, d)",
    "APPROX_MEDIAN(DISTINCT v)",
    "APPROX_PERCENTILE_CONT(DISTINCT v, 0.5)",
    "APPROX_PERCENTILE_CONT_WITH_WEIGHT(DISTINCT d, d, 0.5)",
    "NTH_VALUE(DISTINCT v, 2)",
    // Tagged Sensitive, but deduplication could drop the row Koral's ordering picks.
    "FIRST_VALUE(DISTINCT v)",
    "LAST_VALUE(DISTINCT v)",
];

/// Every aggregate whose accumulator does not read `DISTINCT`, and whose answer would
/// differ for the rows deduplication drops, is refused by its name before any row is added,
/// in a window and in a continuously updated `GROUP BY`. `ANY_VALUE` is not refused: any of
/// the values is a valid answer, deduplicated or not.
#[tokio::test]
async fn an_aggregate_whose_distinct_result_would_differ_is_refused() {
    for expr in REFUSED {
        let name = expr.split('(').next().expect("an aggregate call");
        let expected = format!("{name}(DISTINCT ...) is not supported");
        for script in [window_script(expr, "DOUBLE"), group_script(expr, "DOUBLE")] {
            let error = pipeline(&script)
                .await
                .err()
                .unwrap_or_else(|| panic!("{expr} is refused"))
                .to_string();
            assert!(error.contains(&expected), "{expr}: {error}");
        }
    }
}

/// The aggregates DataFusion does make distinct still run, so the refusal is not wider
/// than the functions it is about.
#[tokio::test]
async fn an_aggregate_datafusion_makes_distinct_still_runs() {
    // Expression, and the type of the sink's column holding its result.
    let allowed = [
        ("COUNT(DISTINCT v)", "BIGINT"),
        ("SUM(DISTINCT v)", "BIGINT"),
        ("AVG(DISTINCT v)", "DOUBLE"),
        ("MIN(DISTINCT v)", "BIGINT"),
        ("MAX(DISTINCT v)", "BIGINT"),
        ("ARRAY_AGG(DISTINCT v)", "ARRAY<BIGINT>"),
        ("ARRAY_AGG(DISTINCT v ORDER BY v)", "ARRAY<BIGINT>"),
        ("STRING_AGG(DISTINCT CAST(v AS STRING), ',')", "STRING"),
        // Tagged Sensitive and ignoring DISTINCT, but any of the values is a valid answer.
        ("ANY_VALUE(DISTINCT v)", "BIGINT"),
        ("VAR_SAMP(DISTINCT d)", "DOUBLE"),
        ("VAR_POP(DISTINCT d)", "DOUBLE"),
        ("MEDIAN(DISTINCT d)", "DOUBLE"),
        ("PERCENTILE_CONT(DISTINCT d, 0.5)", "DOUBLE"),
        ("APPROX_DISTINCT(v)", "BIGINT"),
        ("BOOL_AND(DISTINCT v > 1)", "BOOLEAN"),
        ("BIT_OR(DISTINCT v)", "BIGINT"),
    ];
    for (expr, column) in allowed {
        for (what, script) in [
            ("window", window_script(expr, column)),
            ("GROUP BY", group_script(expr, column)),
        ] {
            let mut pipeline = pipeline(&script)
                .await
                .unwrap_or_else(|e| panic!("{expr} in a {what} runs: {e}"));
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let mut emitted = text(
                &pipeline
                    .process(events(), &mut store)
                    .unwrap_or_else(|e| panic!("{expr} in a {what} runs: {e}")),
            );
            emitted.extend(text(&pipeline.advance(i64::MAX, &mut store).unwrap()));
            assert!(!emitted.is_empty(), "{expr} in a {what} produced a row");
        }
    }
}

/// A `DISTINCT` collection's `ORDER BY` must be the collected value itself, as DataFusion
/// requires; anything else is refused before the job runs rather than failing on the
/// first batch.
#[tokio::test]
async fn a_distinct_collections_order_by_must_be_its_value() {
    for (expr, column) in [
        ("ARRAY_AGG(DISTINCT v ORDER BY ts)", "ARRAY<BIGINT>"),
        ("STRING_AGG(DISTINCT CAST(v AS STRING), ',' ORDER BY ts)", "STRING"),
    ] {
        for script in [window_script(expr, column), group_script(expr, column)] {
            let error = pipeline(&script)
                .await
                .err()
                .unwrap_or_else(|| panic!("{expr} is refused"))
                .to_string();
            assert!(
                error.contains("with DISTINCT, ORDER BY must be the argument itself"),
                "{expr}: {error}"
            );
        }
    }
}
