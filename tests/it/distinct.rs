//! `DISTINCT` is computed by DataFusion's accumulator (Koral's own fixed-order one for a
//! float `SUM`, `AVG` or variance and `ARRAY_AGG`/`STRING_AGG` without `ORDER BY`, see
//! `src/distinct.rs`), except for the aggregates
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

use crate::windows::{MIN, advance, pipeline, text};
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
        keys: None,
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
            emitted.extend(advance(&mut pipeline, i64::MAX, &mut store));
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

/// A `STRING_AGG` with a computed delimiter is refused before the job runs: DataFusion
/// needs a literal separator and would fail on the first batch.
#[tokio::test]
async fn a_string_aggs_delimiter_must_be_a_literal() {
    for expr in [
        "STRING_AGG(CAST(v AS STRING), CAST(v AS STRING))",
        "STRING_AGG(DISTINCT CAST(v AS STRING), CAST(v AS STRING))",
    ] {
        for script in [window_script(expr, "STRING"), group_script(expr, "STRING")] {
            let error = pipeline(&script)
                .await
                .err()
                .unwrap_or_else(|| panic!("{expr} is refused"))
                .to_string();
            assert!(error.contains("delimiter must be a string literal"), "{expr}: {error}");
        }
    }
}

/// A NULL delimiter is DataFusion's empty string, not a refusal: the values are joined
/// with nothing between them.
#[tokio::test]
async fn a_string_aggs_null_delimiter_joins_with_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut pipeline = pipeline(&group_script("STRING_AGG(DISTINCT CAST(v AS STRING), NULL)", "STRING"))
        .await
        .unwrap();
    pipeline.set_mini_batch_enabled(true);
    let mut store = StateStore::open(dir.path()).unwrap();
    let emitted = text(&pipeline.process(events(), &mut store).unwrap());
    assert_eq!(emitted, ["a|123"]);
}

/// What DataFusion's accumulator returned for these aggregates before Koral refused them,
/// on the rows Koral's tests use: over 1, 1, 2 and 3 the approximate median is 1.5 with or
/// without DISTINCT (the distinct median of 1, 2 and 3 is 2), and `STDDEV(DISTINCT ...)`
/// fails when its first row arrives. Koral removes DataFusion's single-DISTINCT rewrite, as this
/// test does, so the accumulator sees the flag; Koral then refuses these before the job
/// runs.
#[tokio::test]
async fn datafusion_alone_ignores_distinct_for_the_refused_aggregates() {
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    let context = SessionContext::new();
    assert!(context.remove_optimizer_rule("single_distinct_aggregation_to_group_by"));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from(vec![1, 1, 2, 3]))],
    )
    .unwrap();
    context
        .register_table(
            "t",
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap()),
        )
        .unwrap();
    let collect = |sql: &'static str| {
        let context = context.clone();
        async move {
            let batches = context.sql(sql).await?.collect().await?;
            let mut values = Vec::new();
            for batch in batches {
                for row in 0..batch.num_rows() {
                    values.push(datafusion::common::ScalarValue::try_from_array(batch.column(0), row)?);
                }
            }
            Ok::<_, datafusion::common::DataFusionError>(values)
        }
    };
    let plain = collect("SELECT APPROX_PERCENTILE_CONT(v, 0.5) FROM t").await.unwrap();
    let distinct = collect("SELECT APPROX_PERCENTILE_CONT(DISTINCT v, 0.5) FROM t")
        .await
        .unwrap();
    assert_eq!(plain, distinct, "DataFusion ignores DISTINCT here");
    assert_eq!(plain, [datafusion::common::ScalarValue::Float64(Some(1.5))]);
    let error = collect("SELECT STDDEV(DISTINCT v) FROM t")
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("not available"), "{error}");
}
