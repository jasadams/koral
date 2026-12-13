//! KOR-89 acceptance audit: every query main (`4ad064b`) builds and runs must build and
//! give main's rows here, and a join of a window over a window must write main's step.
//! The expected rows are main's, not another chunk size's.

use crate::windows::{MIN, SOURCE, pipeline, rows, text, try_advance};
use koral::pipeline::Pipeline;
use koral::state::StateStore;
use std::collections::BTreeMap;

const DAY: i64 = 24 * 60 * MIN;
/// 2025-12-10.
const D0: i64 = 1_765_324_800_000;

const OUT: &str = "CREATE TABLE out (a STRING, n BIGINT, PRIMARY KEY (a) NOT ENFORCED)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";
const OUTN: &str = "CREATE TABLE out (a BIGINT, n BIGINT, PRIMARY KEY (a) NOT ENFORCED)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";

/// The last row written for each key: main's rows for a key, whatever their order.
fn latest(rows: &[String]) -> BTreeMap<String, String> {
    let mut latest = BTreeMap::new();
    for row in rows {
        latest.insert(row.split('|').next().unwrap().to_string(), row.clone());
    }
    latest
}

const INPUT: &[(&str, i64, i64)] = &[("a", 1, D0), ("b", 2, D0 + MIN), ("a", 3, D0 + 2 * MIN)];

async fn shape(script: &str) -> (Pipeline, BTreeMap<String, String>) {
    let mut pipeline = pipeline(script).await.expect("main runs it");
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = text(&pipeline.process(rows(INPUT), &mut store).unwrap());
    out.extend(try_advance(&mut pipeline, D0 + DAY + MIN, &mut store).expect("main's first step"));
    out.extend(try_advance(&mut pipeline, i64::MAX, &mut store).expect("main's last step"));
    (pipeline, latest(&out))
}

/// P1: a calendar GROUP BY followed by a GROUP BY on its aggregate. Main runs it; the
/// step is not chunked (the outer key is not on the due key row) and the job says so.
#[tokio::test]
async fn p1_calendar_group_by_an_aggregate_gives_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUTN}
        CREATE VIEW counts AS SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS uses FROM events GROUP BY k;
        CREATE VIEW top AS SELECT uses, COUNT(*) AS n FROM counts GROUP BY uses;
        INSERT INTO out SELECT uses, n FROM top;"
    ))
    .await;
    let expected = BTreeMap::from([
        ("2".to_string(), "2|1".to_string()),
        ("1".to_string(), "1|1".to_string()),
        ("0".to_string(), "0|2".to_string()),
        ("-2".to_string(), "-2|0".to_string()),
        ("-1".to_string(), "-1|0".to_string()),
    ]);
    assert_eq!(rows, expected);
    assert!(
        pipeline.unchunked_reason().is_some(),
        "a key computed from an aggregate must run as one batch, logged at start"
    );
}

/// P3: a calendar GROUP BY followed by a GROUP BY on `UPPER(key)`: the key is computed
/// from the due keys, so the step is chunked, and the rows are main's.
#[tokio::test]
async fn p3_calendar_group_by_a_computed_key_gives_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT}
        CREATE VIEW counts AS SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS uses FROM events GROUP BY k;
        CREATE VIEW top AS SELECT UPPER(k) AS uk, SUM(uses) AS n FROM counts GROUP BY UPPER(k);
        INSERT INTO out SELECT uk, n FROM top;"
    ))
    .await;
    assert_eq!(
        rows,
        BTreeMap::from([
            ("A".to_string(), "A|0".to_string()),
            ("B".to_string(), "B|0".to_string())
        ])
    );
    assert!(pipeline.unchunked_reason().is_none(), "P3 is chunked");
}

/// P2: a window enriched by a state-table lookup, grouped by the looked-up column: the
/// lookup is run on the closes to read the key, so the step is chunked.
#[tokio::test]
async fn p2_a_looked_up_group_key_gives_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT}
        CREATE STATE TABLE dim (k STRING, region STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, w;
        CREATE VIEW enriched AS SELECT s.k, s.c, d.region FROM sessions s LEFT JOIN dim d ON d.k = s.k;
        CREATE VIEW per AS SELECT region, COUNT(*) AS n FROM enriched GROUP BY region;
        INSERT INTO out SELECT region, n FROM per;"
    ))
    .await;
    assert_eq!(rows, BTreeMap::from([("NULL".to_string(), "NULL|2".to_string())]));
    assert!(pipeline.unchunked_reason().is_none(), "P2 is chunked");
}

/// P7: a window over a window, grouped by a computed key carried through both: the key is
/// read from the closes of the later window, so the step is chunked.
#[tokio::test]
async fn p7_a_window_over_a_window_computed_key_gives_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT}
        CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, w;
        CREATE VIEW second AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w2, SUM(c) AS m FROM first GROUP BY k, w2;
        CREATE VIEW per AS SELECT UPPER(k) AS uk, SUM(m) AS n FROM second GROUP BY UPPER(k);
        INSERT INTO out SELECT uk, n FROM per;"
    ))
    .await;
    assert_eq!(
        rows,
        BTreeMap::from([
            ("B".to_string(), "B|1".to_string()),
            ("A".to_string(), "A|2".to_string())
        ])
    );
    assert!(pipeline.unchunked_reason().is_none(), "P7 is chunked");
}

/// P9: a window enriched by a lookup, grouped by a computed key carried through it: the
/// key is read from the closes, so the step is chunked.
#[tokio::test]
async fn p9_a_lookup_and_computed_key_gives_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT}
        CREATE STATE TABLE dim (k STRING, region STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, w;
        CREATE VIEW enriched AS SELECT s.k, s.c, d.region FROM sessions s LEFT JOIN dim d ON d.k = s.k;
        CREATE VIEW per AS SELECT UPPER(k) AS uk, COUNT(*) AS n FROM enriched GROUP BY UPPER(k);
        INSERT INTO out SELECT uk, n FROM per;"
    ))
    .await;
    assert_eq!(
        rows,
        BTreeMap::from([
            ("B".to_string(), "B|1".to_string()),
            ("A".to_string(), "A|1".to_string())
        ])
    );
    assert!(pipeline.unchunked_reason().is_none(), "P9 is chunked");
}

/// A join side that is a window over a window: main writes `a|1|2` after the three
/// watermarks; the same query without the join writes `a|1|2` on both.
#[tokio::test]
async fn a_join_of_a_window_over_a_window_writes_main_s_rows() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, hours BIGINT, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW tens AS SELECT k, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
        CREATE VIEW hrs AS SELECT k, TUMBLE(INTERVAL '60' MINUTE) AS w2, SUM(n) AS m FROM tens GROUP BY k, w2;
        CREATE VIEW per AS SELECT k, COUNT(*) AS hours, SUM(m) AS total FROM hrs GROUP BY k;
        CREATE VIEW core AS SELECT k, COUNT(*) AS c FROM events GROUP BY k;
        INSERT INTO out SELECT c.k, p.hours, p.total FROM core c LEFT JOIN per p ON p.k = c.k;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = text(&pipeline.process(rows(&[("a", 1, D0 + 5 * MIN)]), &mut store).unwrap());
    out.extend(try_advance(&mut pipeline, D0 + 15 * MIN, &mut store).unwrap());
    out.extend(text(
        &pipeline.process(rows(&[("a", 1, D0 + 50 * MIN)]), &mut store).unwrap(),
    ));
    out.extend(try_advance(&mut pipeline, D0 + 51 * MIN, &mut store).unwrap());
    out.extend(try_advance(&mut pipeline, D0 + 2 * 60 * MIN, &mut store).unwrap());
    assert_eq!(out, ["a|NULL|NULL", "a|1|2"], "main's rows");
}

/// The same join with more than one key and one key per chunk: the second window's closes
/// span chunks, so the step must run as one batch (as main does) rather than fail.
#[tokio::test]
async fn a_join_of_a_window_over_a_window_across_chunks_writes_main_s_rows() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, hours BIGINT, total BIGINT, PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW tens AS SELECT k, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
        CREATE VIEW hrs AS SELECT k, TUMBLE(INTERVAL '60' MINUTE) AS w2, SUM(n) AS m FROM tens GROUP BY k, w2;
        CREATE VIEW per AS SELECT k, COUNT(*) AS hours, SUM(m) AS total FROM hrs GROUP BY k;
        CREATE VIEW core AS SELECT k, COUNT(*) AS c FROM events GROUP BY k;
        INSERT INTO out SELECT c.k, p.hours, p.total FROM core c LEFT JOIN per p ON p.k = c.k;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    pipeline.set_chunk_keys(1);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = text(
        &pipeline
            .process(rows(&[("a", 1, D0 + 5 * MIN), ("b", 1, D0 + 5 * MIN)]), &mut store)
            .unwrap(),
    );
    out.extend(try_advance(&mut pipeline, D0 + 15 * MIN, &mut store).unwrap());
    out.extend(text(
        &pipeline
            .process(rows(&[("a", 1, D0 + 50 * MIN), ("b", 1, D0 + 50 * MIN)]), &mut store)
            .unwrap(),
    ));
    out.extend(try_advance(&mut pipeline, D0 + 51 * MIN, &mut store).unwrap());
    out.extend(try_advance(&mut pipeline, D0 + 2 * 60 * MIN, &mut store).unwrap());
    assert_eq!(
        latest(&out),
        BTreeMap::from([
            ("a".to_string(), "a|1|2".to_string()),
            ("b".to_string(), "b|1|2".to_string())
        ]),
        "main's rows"
    );
}
