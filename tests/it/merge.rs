//! State tables, key lookups and MERGE ... RETURNING, run directly on rows (no broker).

use datafusion::arrow::array::{Array, AsArray, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use koral::pipeline::{Changes, Pipeline, Rows};
use koral::state::StateStore;
use std::sync::Arc;

const TABLES: &str = "
    CREATE TABLE ops (k STRING NOT NULL, v STRING, op STRING NOT NULL)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
    CREATE TABLE out (k STRING, action STRING, old_v STRING, new_v STRING)
      WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
    CREATE STATE TABLE kv (k STRING, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
";

/// Upsert on 'put', delete on 'del', nothing otherwise.
const MERGE: &str = "
    CREATE VIEW applied AS MERGE INTO kv AS target USING ops AS source
    ON target.k = source.k
    WHEN MATCHED AND source.op = 'del' THEN DELETE
    WHEN MATCHED AND source.op = 'put' THEN UPDATE SET v = source.v
    WHEN NOT MATCHED AND source.op = 'put' THEN INSERT (k, v) VALUES (source.k, source.v)
    RETURNING source AS source, old AS old, new AS new, action AS action;
    INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM applied r;
";

/// Input rows, typed as the `ops` table declares them.
fn rows(ops: &[(&str, Option<&str>, &str)]) -> Rows {
    let plain = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        plain,
        vec![
            Arc::new(StringArray::from(ops.iter().map(|o| o.0).collect::<Vec<_>>())),
            Arc::new(StringArray::from(ops.iter().map(|o| o.1).collect::<Vec<_>>())),
            Arc::new(StringArray::from(ops.iter().map(|o| o.2).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let schema = OPS_SCHEMA.get().expect("plan a job first").clone();
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(c, f)| datafusion::arrow::compute::cast(c, f.data_type()).unwrap())
        .collect();
    Rows {
        batch: RecordBatch::try_new(schema, columns).unwrap(),
        times: None,
        watermarks: None,
    }
}

static OPS_SCHEMA: std::sync::OnceLock<datafusion::arrow::datatypes::SchemaRef> = std::sync::OnceLock::new();

async fn pipeline(script: &str) -> koral::Result<Pipeline> {
    let job = koral::plan(script).await?;
    let _ = OPS_SCHEMA.set(job.tables["ops"].schema.clone());
    let insert = &job.inserts[0];
    let (pipeline, _) = Pipeline::build(&job.context.state(), &job, &insert.plan, &job.tables[&insert.sink])?;
    Ok(pipeline)
}

fn text(changes: &[Changes], column: usize) -> Vec<Option<String>> {
    let mut out = Vec::new();
    for batch in changes.iter().map(|c| &c.batch) {
        let col = datafusion::arrow::compute::cast(batch.column(column), &DataType::Utf8).unwrap();
        let col = col.as_string::<i32>();
        out.extend((0..col.len()).map(|i| col.is_valid(i).then(|| col.value(i).to_string())));
    }
    out
}

fn s(v: &str) -> Option<String> {
    Some(v.to_string())
}

#[tokio::test]
async fn merge_returns_one_row_per_input_with_streamr_semantics() {
    let mut pipeline = pipeline(&format!("{TABLES}{MERGE}")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(
            rows(&[
                ("a", Some("1"), "put"), // insert
                ("a", Some("2"), "put"), // update: the second row sees the first's write
                ("a", None, "get"),      // no action on a stored row: old = new = the row
                ("b", None, "get"),      // no action, nothing stored: old = new = NULL
                ("a", None, "del"),      // delete
                ("a", None, "get"),      // gone
            ]),
            &mut store,
        )
        .unwrap();
    assert_eq!(
        text(&out, 1),
        [s("insert"), s("update"), s("none"), s("none"), s("delete"), s("none")]
    );
    assert_eq!(text(&out, 2), [None, s("1"), s("2"), None, s("2"), None]);
    assert_eq!(text(&out, 3), [s("1"), s("2"), s("2"), None, None, None]);
}

#[tokio::test]
async fn merge_state_persists_only_through_a_checkpoint() {
    let mut pipeline = pipeline(&format!("{TABLES}{MERGE}")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    {
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[("a", Some("1"), "put")]), &mut store).unwrap();
        store.checkpoint(&Default::default(), &[]).unwrap();
        // Written after the checkpoint, then the process dies.
        pipeline.process(rows(&[("b", Some("2"), "put")]), &mut store).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(rows(&[("a", None, "get"), ("b", None, "get")]), &mut store)
        .unwrap();
    assert_eq!(text(&out, 3), [s("1"), None]);
}

#[tokio::test]
async fn lookups_see_writes_of_earlier_rows() {
    // Read kv by key, then upsert it: a later row with the same key sees the earlier write.
    let script = format!(
        "{TABLES}
        CREATE VIEW looked AS SELECT o.k, o.v, o.op, kv.v AS stored FROM ops o LEFT JOIN kv ON kv.k = o.k;
        CREATE VIEW applied AS MERGE INTO kv AS target USING looked AS source ON target.k = source.k
        WHEN MATCHED THEN UPDATE SET v = source.v
        WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, source.v)
        RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT r.source.k, r.action, r.source.stored, r.new.v FROM applied r;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(
            rows(&[("a", Some("1"), "x"), ("a", Some("2"), "x"), ("b", Some("3"), "x")]),
            &mut store,
        )
        .unwrap();
    assert_eq!(
        text(&out, 2),
        [None, s("1"), None],
        "the lookup sees the earlier row's write"
    );
}

#[tokio::test]
async fn a_merge_that_breaks_not_null_fails() {
    let mut pipeline = pipeline(&format!("{TABLES}{MERGE}")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let err = pipeline.process(rows(&[("a", None, "put")]), &mut store).unwrap_err();
    assert!(format!("{err:#}").contains("column v of kv is NOT NULL"), "{err:#}");
}

#[tokio::test]
async fn refuses_state_and_merge_forms_it_cannot_run() {
    // (tables, body, the reason the error must give)
    let refused = [
        (
            TABLES.replace(", PRIMARY KEY (k)", ""),
            MERGE.to_string(),
            "PRIMARY KEY",
        ),
        (
            TABLES.replace("v STRING NOT NULL", "v DECIMAL(10, 2) NOT NULL"),
            MERGE.to_string(),
            "do not support",
        ),
        (
            TABLES.to_string(),
            MERGE.replace("ON target.k = source.k", "ON target.v = source.v"),
            "primary-key columns",
        ),
        (
            TABLES.to_string(),
            MERGE.replace(
                "ON target.k = source.k",
                "ON target.k = source.k AND target.v = source.v",
            ),
            "primary-key columns",
        ),
        (
            TABLES.to_string(),
            MERGE.replace(
                "WHEN MATCHED AND source.op = 'del' THEN DELETE",
                "WHEN NOT MATCHED BY SOURCE THEN DELETE",
            ),
            "NOT MATCHED BY SOURCE",
        ),
        (
            TABLES.to_string(),
            MERGE.replace("UPDATE SET v = source.v", "UPDATE SET k = source.k"),
            "primary-key column",
        ),
        (
            TABLES.to_string(),
            MERGE.replace(
                "RETURNING source AS source, old AS old",
                "RETURNING source.k AS k, old AS old",
            ),
            "RETURNING",
        ),
        (
            TABLES.to_string(),
            "INSERT INTO out SELECT k, v, v AS v2, v AS v3 FROM kv;".to_string(),
            "key lookup",
        ),
        (
            TABLES.to_string(),
            "INSERT INTO kv SELECT k, v FROM ops;".to_string(),
            "written with MERGE",
        ),
        (
            TABLES.to_string(),
            "INSERT INTO out SELECT o.k, o.op, kv.v, kv.v AS v2 FROM ops o LEFT JOIN kv ON kv.v = o.v;".to_string(),
            "whole primary key",
        ),
        (
            TABLES.to_string(),
            "INSERT INTO out SELECT o.k, o.op, kv.v, kv.v AS v2 FROM ops o RIGHT JOIN kv ON kv.k = o.k;".to_string(),
            "whole primary key",
        ),
    ];
    for (tables, body, reason) in refused {
        let script = format!("{tables}{body}");
        let err = match pipeline(&script).await {
            Ok(_) => panic!("should be refused:\n{script}"),
            Err(e) => format!("{e:#}"),
        };
        assert!(err.contains(reason), "refused for the wrong reason ({err}):\n{script}");
    }
}

#[tokio::test]
async fn a_state_table_shared_by_two_inserts_is_refused() {
    let script =
        format!("{TABLES}{MERGE} INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM applied r;");
    let job = koral::plan(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let config = koral::JobConfig {
        state_dir: dir.path().to_path_buf(),
        checkpoint_interval: std::time::Duration::from_secs(1),
        group_cache: koral::group::CACHE_GROUPS,
    };
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let err = koral::run(job, &config, stopped).await.unwrap_err();
    assert!(format!("{err:#}").contains("one INSERT per state table"), "{err:#}");
}

#[tokio::test]
async fn a_key_of_a_narrower_type_matches_the_primary_key() {
    // The stream's key is a string; the stored key is the same string. Use a BIGINT key
    // fed by an INT expression to check that keys are cast to the primary key's type.
    let script = "
        CREATE TABLE ops (k STRING NOT NULL, v STRING, op STRING NOT NULL)
          WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE TABLE out (k STRING, action STRING, old_v STRING, new_v STRING)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE STATE TABLE nums (id BIGINT, v STRING NOT NULL, PRIMARY KEY (id));
        CREATE VIEW src AS SELECT CAST(LENGTH(k) AS INT) AS id, v, op FROM ops;
        CREATE VIEW looked AS SELECT s.id, s.v, nums.v AS stored FROM src s LEFT JOIN nums ON nums.id = s.id;
        CREATE VIEW applied AS MERGE INTO nums AS t USING looked AS s ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET v = s.v
        WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)
        RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT CAST(r.source.id AS STRING), r.action, r.source.stored, r.new.v FROM applied r;";
    let mut pipeline = pipeline(script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(rows(&[("aa", Some("1"), "x"), ("bb", Some("2"), "x")]), &mut store)
        .unwrap();
    assert_eq!(text(&out, 1), [s("insert"), s("update")]);
    assert_eq!(
        text(&out, 2),
        [None, s("1")],
        "the lookup finds the row the MERGE inserted"
    );
}

#[tokio::test]
async fn names_resolve_like_datafusion_and_tokens_not_text_decide_extensions() {
    // Upper-case names for lower-case columns, an upper-case alias, and a view whose
    // name contains "merge".
    let script = format!(
        "{}
        CREATE VIEW account_merge AS MERGE INTO kv AS T USING ops AS S ON T.K = S.K
        WHEN MATCHED THEN UPDATE SET T.V = S.V
        WHEN NOT MATCHED THEN INSERT (K, V) VALUES (S.K, S.V)
        RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM account_merge r;",
        TABLES.replace("PRIMARY KEY (k)) PARTITION BY k", "PRIMARY KEY (K)) PARTITION BY K")
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(rows(&[("a", Some("1"), "x"), ("a", Some("2"), "x")]), &mut store)
        .unwrap();
    assert_eq!(text(&out, 3), [s("1"), s("2")]);
}

#[tokio::test]
async fn a_lookup_with_a_condition_on_its_key_is_correct() {
    // DataFusion infers `kv.k = 'a'` from the WHERE and pushes it onto the state table.
    let script = format!(
        "{TABLES}
        CREATE VIEW applied AS MERGE INTO kv AS target USING ops AS source ON target.k = source.k
        WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, source.v)
        RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM applied r;"
    );
    let mut writer = pipeline(&script).await.unwrap();
    let mut reader = pipeline(&format!(
        "{TABLES} INSERT INTO out SELECT o.k, o.op, kv.v, kv.v AS v2 FROM ops o LEFT JOIN kv ON kv.k = o.k WHERE o.k = 'a';"
    ))
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    writer
        .process(rows(&[("a", Some("1"), "x"), ("b", Some("2"), "x")]), &mut store)
        .unwrap();
    let out = reader
        .process(rows(&[("a", None, "x"), ("b", None, "x")]), &mut store)
        .unwrap();
    assert_eq!(text(&out, 0), [s("a")]);
    assert_eq!(text(&out, 2), [s("1")]);
}

#[tokio::test]
async fn refuses_aliases_and_qualifiers_it_would_misread() {
    for body in [
        // A column alias list on the source would rename columns; it is refused, not ignored.
        MERGE.replace("USING ops AS source", "USING ops AS source(k2, v2, op2)"),
        // UPDATE SET may only name target columns.
        MERGE.replace("UPDATE SET v = source.v", "UPDATE SET source.v = source.v"),
    ] {
        let script = format!("{TABLES}{body}");
        assert!(pipeline(&script).await.is_err(), "should be refused:\n{script}");
    }
}

#[tokio::test]
async fn string_literals_keep_their_meaning() {
    // A doubled quote inside a literal must stay part of the literal, in an INSERT's
    // WHERE and inside a MERGE condition (where `--` inside the literal is not a comment).
    let mut filter = pipeline(&format!(
        "{TABLES} INSERT INTO out SELECT k, op, v, v AS v2 FROM ops WHERE v = 'x'' OR k = ''y';"
    ))
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = filter
        .process(
            rows(&[("y", Some("other"), "x"), ("z", Some("x' OR k = 'y"), "x")]),
            &mut store,
        )
        .unwrap();
    assert_eq!(text(&out, 0), [s("z")]);

    let mut merge = pipeline(&format!(
        "{TABLES}
        CREATE VIEW applied AS MERGE INTO kv AS target USING ops AS source ON target.k = source.k
        WHEN NOT MATCHED AND source.v = 'it''s -- not a comment' THEN INSERT (k, v) VALUES (source.k, source.v)
        RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM applied r;"
    ))
    .await
    .unwrap();
    let out = merge
        .process(
            rows(&[("a", Some("it's -- not a comment"), "x"), ("b", Some("it"), "x")]),
            &mut store,
        )
        .unwrap();
    assert_eq!(text(&out, 1), [s("insert"), s("none")]);
}

#[tokio::test]
async fn a_key_that_changes_when_converted_matches_nothing() {
    let script = "
        CREATE TABLE ops (k STRING NOT NULL, v STRING, op STRING NOT NULL)
          WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE TABLE out (k STRING, action STRING, old_v STRING, new_v STRING)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
        CREATE STATE TABLE nums (id BIGINT, v STRING NOT NULL, PRIMARY KEY (id));
        CREATE VIEW src AS SELECT CAST(k AS DOUBLE) AS x, v FROM ops;
        CREATE VIEW applied AS MERGE INTO nums t USING src s ON t.id = s.x
        WHEN MATCHED THEN UPDATE SET v = s.v
        WHEN NOT MATCHED AND s.x = 1 THEN INSERT (id, v) VALUES (s.x, s.v)
        RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT CAST(r.source.x AS STRING), r.action, r.old.v, r.new.v FROM applied r;";
    let mut pipeline = pipeline(script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    // 1.0 inserts row 1 and 1.0 again updates it; 1.5 is not 1 and matches nothing.
    let out = pipeline
        .process(
            rows(&[
                ("1.0", Some("a"), "x"),
                ("1.5", Some("b"), "x"),
                ("1.0", Some("c"), "x"),
            ]),
            &mut store,
        )
        .unwrap();
    assert_eq!(text(&out, 1), [s("insert"), s("none"), s("update")]);
    assert_eq!(text(&out, 3), [s("a"), None, s("c")]);
}

#[tokio::test]
async fn aliases_with_or_without_as_and_quoted_aliases_work() {
    let script = format!(
        "{TABLES}
        CREATE VIEW applied AS MERGE INTO kv t USING ops \"S\" ON t.k = \"S\".k
        WHEN NOT MATCHED THEN INSERT (k, v) VALUES (\"S\".k, \"S\".v)
        RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM applied r;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline.process(rows(&[("a", Some("1"), "x")]), &mut store).unwrap();
    assert_eq!(text(&out, 1), [s("insert")]);
}
