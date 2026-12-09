//! State tables, key lookups and MERGE ... RETURNING, run directly on rows (no broker).

use datafusion::arrow::array::{Array, AsArray, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use koral::pipeline::Pipeline;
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
fn rows(ops: &[(&str, Option<&str>, &str)]) -> RecordBatch {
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
    RecordBatch::try_new(schema, columns).unwrap()
}

static OPS_SCHEMA: std::sync::OnceLock<datafusion::arrow::datatypes::SchemaRef> = std::sync::OnceLock::new();

async fn pipeline(script: &str) -> koral::Result<Pipeline> {
    let job = koral::plan(script).await?;
    let _ = OPS_SCHEMA.set(job.tables["ops"].schema.clone());
    let insert = &job.inserts[0];
    let (pipeline, _) = Pipeline::build(&job.context.state(), &job, &insert.plan, &job.tables[&insert.sink])?;
    Ok(pipeline)
}

fn text(batch: &RecordBatch, column: usize) -> Vec<Option<String>> {
    let col = datafusion::arrow::compute::cast(batch.column(column), &DataType::Utf8).unwrap();
    let col = col.as_string::<i32>();
    (0..col.len())
        .map(|i| col.is_valid(i).then(|| col.value(i).to_string()))
        .collect()
}

fn s(v: &str) -> Option<String> {
    Some(v.to_string())
}

#[tokio::test]
async fn merge_returns_one_row_per_input_with_streamr_semantics() {
    let pipeline = pipeline(&format!("{TABLES}{MERGE}")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(
            &rows(&[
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
    let pipeline = pipeline(&format!("{TABLES}{MERGE}")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    {
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(&rows(&[("a", Some("1"), "put")]), &mut store).unwrap();
        store.checkpoint(&Default::default()).unwrap();
        // Written after the checkpoint, then the process dies.
        pipeline.process(&rows(&[("b", Some("2"), "put")]), &mut store).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(&rows(&[("a", None, "get"), ("b", None, "get")]), &mut store)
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
    let pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(
            &rows(&[("a", Some("1"), "x"), ("a", Some("2"), "x"), ("b", Some("3"), "x")]),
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
    let pipeline = pipeline(&format!("{TABLES}{MERGE}")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let err = pipeline.process(&rows(&[("a", None, "put")]), &mut store).unwrap_err();
    assert!(format!("{err:#}").contains("column v of kv is NOT NULL"), "{err:#}");
}

#[tokio::test]
async fn refuses_state_and_merge_forms_it_cannot_run() {
    let refused = [
        // A state table needs a primary key.
        (TABLES.replace(", PRIMARY KEY (k)", ""), MERGE.to_string()),
        // Unsupported column types.
        (
            TABLES.replace("v STRING NOT NULL", "v INT ARRAY NOT NULL"),
            MERGE.to_string(),
        ),
        // ON must cover the whole primary key and only it.
        (
            TABLES.to_string(),
            MERGE.replace("ON target.k = source.k", "ON target.v = source.v"),
        ),
        (
            TABLES.to_string(),
            MERGE.replace(
                "ON target.k = source.k",
                "ON target.k = source.k AND target.v = source.v",
            ),
        ),
        // Clauses that are not supported.
        (
            TABLES.to_string(),
            MERGE.replace(
                "WHEN MATCHED AND source.op = 'del' THEN DELETE",
                "WHEN NOT MATCHED BY SOURCE THEN DELETE",
            ),
        ),
        (
            TABLES.to_string(),
            MERGE.replace("UPDATE SET v = source.v", "UPDATE SET k = source.k"),
        ),
        (
            TABLES.to_string(),
            MERGE.replace(
                "RETURNING source AS source, old AS old",
                "RETURNING source.k AS k, old AS old",
            ),
        ),
        // A state table is not a source and not an INSERT target.
        (
            TABLES.to_string(),
            "INSERT INTO out SELECT k, v, v, v FROM kv;".to_string(),
        ),
        (TABLES.to_string(), "INSERT INTO kv SELECT k, v FROM ops;".to_string()),
        // A join on a state table must use its whole primary key.
        (
            TABLES.to_string(),
            "INSERT INTO out SELECT o.k, o.op, kv.v, kv.v FROM ops o LEFT JOIN kv ON kv.v = o.v;".to_string(),
        ),
        (
            TABLES.to_string(),
            "INSERT INTO out SELECT o.k, o.op, kv.v, kv.v FROM ops o RIGHT JOIN kv ON kv.k = o.k;".to_string(),
        ),
    ];
    for (tables, body) in refused {
        let script = format!("{tables}{body}");
        assert!(pipeline(&script).await.is_err(), "should be refused:\n{script}");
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
    };
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let err = koral::run(job, &config, stopped).await.unwrap_err();
    assert!(format!("{err:#}").contains("one INSERT per state table"), "{err:#}");
}
