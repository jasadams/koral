//! Application scalar functions, registered with Koral and called from SQL.

use crate::kafka::{broker, produce_json, read_all, topic};
use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};
use koral::kafka::Client;
use std::sync::Arc;

/// A made-up application function: keeps the first `n` characters, masks the rest.
fn mask() -> ScalarUDF {
    create_udf(
        "mask",
        vec![DataType::Utf8, DataType::Int64],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let text = arrays[0].as_string::<i32>();
            let keep = arrays[1].as_primitive::<datafusion::arrow::datatypes::Int64Type>();
            let out: StringArray = text
                .iter()
                .zip(keep.iter())
                .map(|(t, n)| {
                    let (t, n) = (t?, n? as usize);
                    Some(
                        t.chars()
                            .enumerate()
                            .map(|(i, c)| if i < n { c } else { '*' })
                            .collect::<String>(),
                    )
                })
                .collect();
            Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
        }),
    )
}

#[tokio::test]
async fn jobs_call_application_functions_in_queries_and_merges() {
    let client = Client::new(&broker());
    let (input, output) = (topic("events"), topic("masked"));
    produce_json(
        &client,
        &input,
        &[
            serde_json::json!({"k": "a", "secret": "hunter2"}),
            serde_json::json!({"k": "b", "secret": "swordfish"}),
            serde_json::json!({"k": "a", "secret": "correct horse"}),
        ],
    )
    .await;
    let b = broker();
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL, secret STRING)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out (k STRING, masked STRING, previous STRING)
           WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         CREATE STATE TABLE last_secret (k STRING, masked STRING NOT NULL, PRIMARY KEY (k));
         CREATE VIEW applied AS MERGE INTO last_secret AS target USING events AS source
           ON target.k = source.k
           WHEN MATCHED THEN UPDATE SET masked = mask(source.secret, 2)
           WHEN NOT MATCHED THEN INSERT (k, masked) VALUES (source.k, mask(source.secret, 2))
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.source.k, r.new.masked, mask(r.old.masked, 1) FROM applied r
           WHERE mask(r.source.secret, 0) <> '';"
    );
    let job = koral::plan_with(&script, &[mask()]).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let config = koral::JobConfig {
        state_dir: dir.path().to_path_buf(),
        checkpoint_interval: std::time::Duration::from_millis(100),
    };
    koral::run(job, &config, stopped).await.unwrap();
    assert_eq!(
        read_all(&client, &output).await,
        [
            serde_json::json!({"k": "a", "masked": "hu*****", "previous": null}),
            serde_json::json!({"k": "b", "masked": "sw*******", "previous": null}),
            serde_json::json!({"k": "a", "masked": "co***********", "previous": "h******"}),
        ]
    );
}

#[tokio::test]
async fn a_job_without_the_function_is_refused_and_names_cannot_be_taken() {
    let script = "CREATE TABLE events (k STRING) WITH ('connector' = 'kafka', 'topic' = 't', 'format' = 'json');
         CREATE TABLE out (k STRING) WITH ('connector' = 'kafka', 'topic' = 'o', 'format' = 'json');
         INSERT INTO out SELECT mask(k, 1) FROM events;";
    let err = koral::plan(script).await.err().unwrap();
    assert!(format!("{err:#}").contains("mask"), "{err:#}");
    assert!(koral::plan_with(script, &[mask()]).await.is_ok());
    let clash = create_udf(
        "upper",
        vec![DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
    );
    let err = koral::plan_with(script, &[mask(), clash]).await.err().unwrap();
    assert!(err.to_string().contains("already provided"), "{err}");
}

#[tokio::test]
async fn application_functions_cannot_shadow_built_ins_or_each_other() {
    let script = "CREATE TABLE events (k STRING) WITH ('connector' = 'kafka', 'topic' = 't', 'format' = 'json');
         CREATE TABLE out (k STRING) WITH ('connector' = 'kafka', 'topic' = 'o', 'format' = 'json');
         INSERT INTO out SELECT upper(k) FROM events;";
    let named = |name: &str| {
        create_udf(
            name,
            vec![DataType::Utf8],
            DataType::Utf8,
            Volatility::Immutable,
            Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
        )
    };
    for (functions, reason) in [
        (vec![named("mine").with_aliases(["upper"])], "already provided"),
        (vec![named("UPPER")], "already provided"),
        (vec![named("mine"), named("MINE")], "more than once"),
    ] {
        let err = koral::plan_with(script, &functions).await.err().unwrap().to_string();
        assert!(err.contains(reason), "{err}");
    }
}
