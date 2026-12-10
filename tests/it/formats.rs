//! Record formats: `json` (see kafka.rs) and `raw`.

use crate::kafka::{broker, config, topic};
use bytes::Bytes;
use koral::kafka::{Client, Record, StartOffset};
use std::time::Duration;

async fn produce_raw(client: &Client, topic: &str, values: &[Option<&str>]) {
    client.partitions(topic, true).await.unwrap();
    let records: Vec<Record> = values
        .iter()
        .map(|v| Record {
            offset: 0,
            timestamp: crate::now_ms(),
            key: None,
            value: v.map(|v| Bytes::copy_from_slice(v.as_bytes())),
        })
        .collect();
    client.produce(topic, 0, &records).await.unwrap();
}

async fn read_raw(client: &Client, topic: &str) -> Vec<Option<String>> {
    client.partitions(topic, true).await.unwrap();
    let end = client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap();
    let (mut out, mut offset) = (Vec::new(), 0);
    while offset < end {
        let fetched = client
            .fetch(topic, 0, offset, 1 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        out.extend(
            fetched
                .records
                .into_iter()
                .map(|r| r.value.map(|v| String::from_utf8(v.to_vec()).unwrap())),
        );
    }
    out
}

fn raw_job(input: &str, output: &str, columns: &str, select: &str) -> String {
    let b = broker();
    format!(
        "CREATE TABLE lines ({columns}) WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'raw',
           'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
           'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE shouted (line STRING) WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'raw',
           'properties.bootstrap.servers' = '{b}');
         INSERT INTO shouted {select};"
    )
}

async fn run(script: &str) -> koral::Result<koral::JobReport> {
    let job = koral::plan(script).await?;
    let dir = tempfile::tempdir().unwrap();
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    koral::run(job, &config(dir.path(), 100), stopped).await
}

#[tokio::test]
async fn raw_values_are_one_column_each_way() {
    let client = Client::new(&broker());
    let (input, output) = (topic("lines"), topic("shouted"));
    produce_raw(&client, &input, &[Some("hello"), None, Some("{\"not\": \"parsed\"}")]).await;
    let script = raw_job(
        &input,
        &output,
        "line STRING, loud STRING GENERATED ALWAYS AS (UPPER(line)) STORED",
        "SELECT loud FROM lines",
    );
    run(&script).await.unwrap();
    assert_eq!(
        read_raw(&client, &output).await,
        [
            Some("HELLO".to_string()),
            None,
            Some("{\"NOT\": \"PARSED\"}".to_string())
        ]
    );
}

#[tokio::test]
async fn raw_refuses_what_it_cannot_hold() {
    let client = Client::new(&broker());
    let (input, output) = (topic("lines"), topic("shouted"));
    client.partitions(&input, true).await.unwrap();
    for (columns, reason) in [
        ("a STRING, b STRING", "exactly one column"),
        ("n BIGINT", "must be STRING or BYTES"),
    ] {
        let err = run(&raw_job(&input, &output, columns, "SELECT 'x' FROM lines"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains(reason), "{columns}: {err}");
    }
    // Not valid UTF-8 for a STRING column.
    client
        .produce(
            &input,
            0,
            &[Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from_static(&[0xff, 0xfe])),
            }],
        )
        .await
        .unwrap();
    let err = run(&raw_job(&input, &output, "line STRING", "SELECT line FROM lines"))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("not valid UTF-8"), "{err:#}");
}

#[tokio::test]
async fn raw_json_lines_are_read_with_json_value_and_json_query() {
    let client = Client::new(&broker());
    let (input, output) = (topic("lines"), topic("shouted"));
    produce_raw(
        &client,
        &input,
        &[
            Some(r#"{"tenant": "acme", "user": {"id": 7, "tags": ["a", "b"]}}"#),
            Some(r#"{"tenant": "globex", "user": null}"#),
            Some("not json"),
        ],
    )
    .await;
    let script = raw_job(
        &input,
        &output,
        "line STRING, tenant STRING GENERATED ALWAYS AS (JSON_VALUE(line, '$.tenant')) STORED",
        "SELECT CONCAT_WS('|', tenant, JSON_VALUE(line, '$.user.id'), JSON_QUERY(line, '$.user.tags'),
                JSON_VALUE(line, '$.user.tags[1]')) FROM lines",
    );
    run(&script).await.unwrap();
    assert_eq!(
        read_raw(&client, &output).await,
        [
            Some(r#"acme|7|["a","b"]|b"#.to_string()),
            Some("globex".to_string()),
            Some(String::new())
        ]
    );
}

#[tokio::test]
async fn json_clauses_and_paths_koral_cannot_run_are_refused() {
    for (select, reason) in [
        (
            "SELECT JSON_VALUE(line, '$.items[*]') FROM lines",
            "only [index] and ['name']",
        ),
        ("SELECT JSON_VALUE(line, '$.a' RETURNING INT) FROM lines", "RETURNING"),
        ("SELECT JSON_QUERY(line, 'strict $.a') FROM lines", "strict mode"),
    ] {
        let script = raw_job("in", "out", "line STRING", select);
        let err = crate::windows::pipeline(&script).await.err().map(|e| format!("{e:#}"));
        let err = err.unwrap_or_else(|| panic!("{select} should be refused"));
        assert!(err.contains(reason), "{select}: {err}");
    }
}

#[tokio::test]
async fn json_paths_are_checked_in_merges_and_source_columns() {
    let merge = "CREATE TABLE lines (line STRING) WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'raw');
         CREATE TABLE out (k STRING) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'raw');
         CREATE STATE TABLE kv (k STRING, v STRING NOT NULL, PRIMARY KEY (k));
         CREATE VIEW m AS MERGE INTO kv AS t USING lines AS s ON t.k = s.line
           WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.line, JSON_VALUE(s.line, '$.*'))
           RETURNING source AS source, old AS old, new AS new, action AS action;
         INSERT INTO out SELECT r.action FROM m r;";
    let err = koral::plan(merge).await.err().map(|e| format!("{e:#}")).unwrap();
    assert!(err.contains("wildcards are not supported"), "{err}");
    let generated = "CREATE TABLE lines (line STRING, t STRING GENERATED ALWAYS AS (JSON_VALUE(line, '$[*]')) STORED)
           WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'raw');
         CREATE TABLE out (k STRING) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'raw');
         INSERT INTO out SELECT t FROM lines;";
    let err = koral::plan(generated).await.err().map(|e| format!("{e:#}")).unwrap();
    assert!(err.contains("only [index]"), "{err}");
}
