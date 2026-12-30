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
        judged: None,
        keys: None,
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
        state_store: Default::default(),
        group_cache: koral::group::CACHE_GROUPS,
        read_buffer_size: koral::connector::DEFAULT_READ_BUFFER_SIZE,
        mini_batch_enabled: false,
        cores: crate::kafka::test_cores(),
        chunk_keys: koral::pipeline::STEP_CHUNK_KEYS,
        channel_capacity: 2,
        hook: None,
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

// ---- Lookups of a table no MERGE of the pipeline writes run on whole batches ----------

const EXTRA: &str = "
    CREATE STATE TABLE u (k STRING, w STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
    CREATE STATE TABLE kv2 (k STRING, v STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
    CREATE STATE TABLE nums2 (a BIGINT, b STRING, n BIGINT NOT NULL, f DOUBLE, PRIMARY KEY (a, b)) PARTITION BY b;
";

type Op3 = (String, Option<String>, String);

/// Deterministic input over a few keys, so rows collide: `n` rows of put, del and get.
fn random_ops(n: usize, seed: u64) -> Vec<Op3> {
    let mut state = seed;
    let mut next = move |bound: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % bound
    };
    (0..n)
        .map(|i| {
            let op = ["put", "put", "del", "get"][next(4) as usize];
            let v = (next(5) > 0).then(|| format!("v{i}"));
            (format!("k{}", next(8)), v, op.to_string())
        })
        .collect()
}

fn input(ops: &[Op3]) -> Rows {
    let refs: Vec<(&str, Option<&str>, &str)> = ops
        .iter()
        .map(|(k, v, op)| (k.as_str(), v.as_deref(), op.as_str()))
        .collect();
    rows(&refs)
}

/// Fill `u` as a job that only reads it finds it: k0, k2, k4 and k6 are there.
fn fill_u(store: &mut StateStore) {
    use datafusion::common::ScalarValue;
    for i in [0, 2, 4, 6] {
        let key = koral::state::encode(&[ScalarValue::Utf8(Some(format!("k{i}")))]).unwrap();
        let row = koral::state::encode(&[
            ScalarValue::Utf8(Some(format!("k{i}"))),
            ScalarValue::Utf8(Some(format!("w{i}"))),
        ])
        .unwrap();
        store.put("u", key, Some(row));
    }
    // nums2 holds (a, b) for a in 0..3 and b in k0, k1 (not k2).
    for a in 0..3i64 {
        for (j, b) in ["k0", "k1"].into_iter().enumerate() {
            let key = koral::state::encode(&[ScalarValue::Int64(Some(a)), ScalarValue::Utf8(Some(b.into()))]).unwrap();
            let n = a * 10 + j as i64;
            let row = koral::state::encode(&[
                ScalarValue::Int64(Some(a)),
                ScalarValue::Utf8(Some(b.into())),
                ScalarValue::Int64(Some(n)),
                ScalarValue::Float64(Some(n as f64 + 0.5)),
            ])
            .unwrap();
            store.put("nums2", key, Some(row));
        }
    }
}

/// Every output column of every row, as text.
fn all_text(changes: &[Changes], columns: usize) -> Vec<Vec<Option<String>>> {
    let per_column: Vec<_> = (0..columns).map(|c| text(changes, c)).collect();
    (0..per_column[0].len())
        .map(|r| per_column.iter().map(|c| c[r].clone()).collect())
        .collect()
}

/// Run `ops` through a fresh job in chunks of the given sizes (cycled), as separate
/// `process` calls over one store, and return all its rows.
async fn run_chunked(script: &str, ops: &[Op3], chunks: &[usize], columns: usize) -> Vec<Vec<Option<String>>> {
    let mut pipeline = pipeline(script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    fill_u(&mut store);
    let (mut out, mut at, mut c) = (Vec::new(), 0, 0);
    while at < ops.len() {
        let len = chunks[c % chunks.len()].min(ops.len() - at);
        out.extend(pipeline.process(input(&ops[at..at + len]), &mut store).unwrap());
        at += len;
        c += 1;
    }
    all_text(&out, columns)
}

/// Whole batch, one row at a time, and uneven chunks must all give the same rows.
async fn run_all_ways(script: &str, ops: &[Op3], columns: usize) -> Vec<Vec<Option<String>>> {
    let whole = run_chunked(script, ops, &[ops.len()], columns).await;
    for chunks in [&[1][..], &[3, 1, 7, 2][..], &[16][..]] {
        assert_eq!(
            run_chunked(script, ops, chunks, columns).await,
            whole,
            "chunks {chunks:?}"
        );
    }
    whole
}

fn w_of(k: &str) -> Option<String> {
    let n: usize = k[1..].parse().unwrap();
    (n.is_multiple_of(2) && n < 8).then(|| format!("w{n}"))
}

#[tokio::test]
async fn a_lookup_of_a_table_nothing_writes_gives_the_same_rows_however_it_is_batched() {
    let ops = random_ops(300, 7);
    let left =
        format!("{TABLES}{EXTRA} INSERT INTO out SELECT o.k, o.op, u.w, o.v FROM ops o LEFT JOIN u ON u.k = o.k;");
    let inner = format!("{TABLES}{EXTRA} INSERT INTO out SELECT o.k, o.op, u.w, o.v FROM ops o JOIN u ON u.k = o.k;");
    // DataFusion pushes `u.k = 'k2'` onto the state table's side.
    let pushed = format!(
        "{TABLES}{EXTRA} INSERT INTO out SELECT o.k, o.op, u.w, o.v FROM ops o LEFT JOIN u ON u.k = o.k WHERE o.k = 'k2';"
    );
    // A stored row that fails a condition on the state side is no match: a LEFT JOIN gives
    // NULLs, an INNER JOIN drops the row.
    let on_side_left = format!(
        "{TABLES}{EXTRA} INSERT INTO out SELECT o.k, o.op, s.w, o.v FROM ops o LEFT JOIN (SELECT * FROM u WHERE w <> 'w2') s ON s.k = o.k;"
    );
    let on_side_inner = format!(
        "{TABLES}{EXTRA} INSERT INTO out SELECT o.k, o.op, s.w, o.v FROM ops o JOIN (SELECT * FROM u WHERE w <> 'w2') s ON s.k = o.k;"
    );
    let model = |keep: &dyn Fn(&str) -> bool, inner: bool| -> Vec<Vec<Option<String>>> {
        ops.iter()
            .filter_map(|(k, v, op)| {
                let w = w_of(k).filter(|_| keep(k.as_str()));
                (w.is_some() || !inner).then(|| vec![Some(k.clone()), Some(op.clone()), w, v.clone()])
            })
            .collect()
    };
    let always = |_: &str| true;
    assert_eq!(run_all_ways(&left, &ops, 4).await, model(&always, false));
    assert_eq!(run_all_ways(&inner, &ops, 4).await, model(&always, true));
    let rows_k2: Vec<_> = model(&always, false).into_iter().filter(|r| r[0] == s("k2")).collect();
    assert!(!rows_k2.is_empty());
    assert_eq!(run_all_ways(&pushed, &ops, 4).await, rows_k2);
    // The state side's condition: `w <> 'w2'` leaves out k2's row.
    let not_k2 = |k: &str| k != "k2";
    assert_eq!(run_all_ways(&on_side_left, &ops, 4).await, model(&not_k2, false));
    assert_eq!(run_all_ways(&on_side_inner, &ops, 4).await, model(&not_k2, true));
}

#[tokio::test]
async fn a_mixed_chain_of_two_merges_and_a_lookup_between_them_equals_one_row_at_a_time() {
    // MERGE on kv, a lookup of u (which no MERGE writes), then a MERGE on kv2 whose rows
    // depend on the rows before.
    let script = format!(
        "{TABLES}{EXTRA}
        CREATE VIEW first AS MERGE INTO kv AS target USING ops AS source ON target.k = source.k
        WHEN MATCHED AND source.op = 'del' THEN DELETE
        WHEN MATCHED AND source.op = 'put' THEN UPDATE SET v = COALESCE(source.v, 'none')
        WHEN NOT MATCHED AND source.op = 'put' THEN INSERT (k, v) VALUES (source.k, COALESCE(source.v, 'none'))
        RETURNING source AS source, old AS old, new AS new, action AS action;
        CREATE VIEW enriched AS SELECT r.source.k AS k, r.action AS action, r.new.v AS v, u.w AS w
        FROM first r LEFT JOIN u ON u.k = r.source.k;
        CREATE VIEW second AS MERGE INTO kv2 AS target USING enriched AS source ON target.k = source.k
        WHEN MATCHED THEN UPDATE SET v = COALESCE(source.w, '-') || '/' || source.action || '/' || COALESCE(source.v, '-')
        WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, COALESCE(source.w, '-') || '/' || source.action)
        RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT r.source.k, r.action, r.old.v, r.new.v FROM second r;"
    );
    let ops = random_ops(400, 11);
    let out = run_all_ways(&script, &ops, 4).await;
    assert_eq!(out.len(), ops.len());
    // The rows are not all alike: both MERGEs' state carried across rows.
    let updates = out.iter().filter(|r| r[1] == s("update")).count();
    assert!(updates > 50, "{updates} updates");
    assert!(
        out.iter()
            .any(|r| r[3].as_deref().is_some_and(|v| v.starts_with("w0/")))
    );
}

#[tokio::test]
async fn a_lookup_of_a_merge_target_stays_row_wise_and_exact_beside_a_batch_lookup() {
    // `kv` is read, then another table, then MERGEd: a row must see the writes of the
    // rows before it, so nothing between the kv lookup and its MERGE may be batched.
    let script = format!(
        "{TABLES}{EXTRA}
        CREATE VIEW looked AS SELECT o.k, o.v, o.op, kv.v AS stored, u.w AS w
        FROM ops o LEFT JOIN kv ON kv.k = o.k LEFT JOIN u ON u.k = o.k;
        CREATE VIEW applied AS MERGE INTO kv AS target USING looked AS source ON target.k = source.k
        WHEN MATCHED THEN UPDATE SET v = COALESCE(source.v, 'none')
        WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, COALESCE(source.v, 'none'))
        RETURNING source AS source, old AS old, new AS new, action AS action;
        INSERT INTO out SELECT r.source.k, r.action, r.source.stored, r.source.w FROM applied r;"
    );
    let ops = random_ops(300, 5);
    let mut kv: std::collections::HashMap<String, String> = Default::default();
    let expected: Vec<Vec<Option<String>>> = ops
        .iter()
        .map(|(k, v, _)| {
            let stored = kv.insert(k.clone(), v.clone().unwrap_or("none".into()));
            vec![
                Some(k.clone()),
                Some(if stored.is_some() { "update" } else { "insert" }.to_string()),
                stored,
                w_of(k),
            ]
        })
        .collect();
    assert_eq!(run_all_ways(&script, &ops, 4).await, expected);
}

#[tokio::test]
async fn a_batch_lookup_casts_keys_skips_null_keys_and_keeps_typed_columns() {
    // The key is two columns: a BIGINT fed by an INT expression (NULL when `v` is NULL)
    // and a string. The stored row has BIGINT and DOUBLE columns.
    let query = |join: &str| {
        format!(
            "{TABLES}{EXTRA} INSERT INTO out SELECT o.k, o.v, CAST(n.n AS STRING), CAST(n.f AS STRING)
             FROM ops o {join} JOIN nums2 n ON n.a = CAST(o.v AS INT) AND n.b = o.k;"
        )
    };
    let mut state = 21u64;
    let mut next = move |bound: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % bound
    };
    let ops: Vec<Op3> = (0..300)
        .map(|_| {
            let v = (next(5) > 0).then(|| next(5).to_string());
            (format!("k{}", next(3)), v, "get".to_string())
        })
        .collect();
    let model = |inner: bool| -> Vec<Vec<Option<String>>> {
        ops.iter()
            .filter_map(|(k, v, _)| {
                let a: Option<i64> = v.as_ref().map(|v| v.parse().unwrap());
                let j = ["k0", "k1"].iter().position(|b| b == k);
                let stored = a.zip(j).filter(|(a, _)| *a < 3).map(|(a, j)| a * 10 + j as i64);
                (stored.is_some() || !inner).then(|| {
                    vec![
                        Some(k.clone()),
                        v.clone(),
                        stored.map(|n| n.to_string()),
                        stored.map(|n| format!("{}", n as f64 + 0.5)),
                    ]
                })
            })
            .collect()
    };
    assert!(model(false).iter().any(|r| r[1].is_none()), "NULL keys occur");
    assert!(model(true).len() < model(false).len() && model(true).len() > 50);
    assert_eq!(run_all_ways(&query("LEFT"), &ops, 4).await, model(false));
    assert_eq!(run_all_ways(&query("INNER"), &ops, 4).await, model(true));
}

#[tokio::test]
async fn a_lookup_key_that_is_not_a_number_for_a_bigint_key_fails_the_job() {
    // A string stream key against a BIGINT primary key: a value that is not a number must
    // not silently match nothing. DataFusion's plan converts the stream side (so the error
    // comes from the plan's cast; Lookup::run's own cast only ever widens what the plan
    // already made the key's type, and cannot fail from SQL).
    let script = format!(
        "{TABLES}{EXTRA} INSERT INTO out SELECT o.k, o.op, CAST(n.n AS STRING), o.v FROM ops o LEFT JOIN nums2 n ON n.a = o.v AND n.b = o.k;"
    );
    let ops = vec![("k0".to_string(), Some("1".to_string()), "get".to_string())];
    let ok = run_chunked(&script, &ops, &[1], 4).await;
    assert_eq!(ok[0][2], s("10"));
    let bad = vec![("k0".to_string(), Some("not a number".to_string()), "get".to_string())];
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    fill_u(&mut store);
    let err = pipeline.process(input(&bad), &mut store).unwrap_err();
    assert!(format!("{err:#}").contains("not a number"), "{err:#}");
}
