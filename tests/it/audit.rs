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
const OUT3: &str = "CREATE TABLE out (a STRING, n BIGINT, t BIGINT, PRIMARY KEY (a) NOT ENFORCED)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";
const OUT4: &str =
    "CREATE TABLE out (uk STRING, hours BIGINT, total BIGINT, strs STRING, PRIMARY KEY (uk) NOT ENFORCED)
    WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');";
const OUT5: &str =
    "CREATE TABLE out (uk STRING, today BIGINT, hours BIGINT, total BIGINT, strs STRING, PRIMARY KEY (uk) NOT ENFORCED)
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
/// span chunks, so a chunk holds one key's work in every operator of its side, and the join
/// writes each key once, as main does.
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
    assert_eq!(
        pipeline.largest_step_batch(),
        1,
        "a chunk held both keys' rows, so the join's step was not run a key at a time"
    );
}

/// A join side with a window over a window whose two windows close at one watermark,
/// joined with a calendar GROUP BY whose day rollover falls at the same watermark: the
/// step's chunks write main's rows, a key at a time.
#[tokio::test]
async fn a_join_side_with_window_and_calendar_work_at_one_watermark_runs_in_chunks_with_main_s_rows() {
    let script = format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, today BIGINT, hours BIGINT, total BIGINT, strs STRING, arr STRING,
             first BIGINT, second BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         CREATE VIEW tens AS SELECT k, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n,
             STRING_AGG(CAST(v AS STRING), ',' ORDER BY v) AS str
           FROM events GROUP BY k, w;
         CREATE VIEW hrs AS SELECT k, TUMBLE(INTERVAL '60' MINUTE) AS w2, SUM(n) AS m,
             STRING_AGG(str, ';' ORDER BY w) AS strs,
             ARRAY_TO_STRING(ARRAY_AGG(CAST(n AS STRING) ORDER BY w), '/') AS arr,
             FIRST_VALUE(n) AS first, NTH_VALUE(n, 2) AS second
           FROM tens GROUP BY k, w2;
         CREATE VIEW per AS SELECT k, COUNT(*) AS hours, SUM(m) AS total, MIN(strs) AS strs,
             MIN(arr) AS arr, SUM(first) AS first, SUM(second) AS second FROM hrs GROUP BY k;
         CREATE VIEW core AS SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS today
           FROM events GROUP BY k;
         CREATE VIEW combined AS SELECT c.k, c.today, p.hours, p.total, p.strs, p.arr, p.first, p.second
           FROM core c LEFT JOIN per p ON p.k = c.k;
         INSERT INTO out SELECT k, today, hours, total, strs, arr, first, second FROM combined;"
    );
    let keys: Vec<String> = (0..20).map(|i| format!("k{i:02}")).collect();
    let batch = |values: &dyn Fn(usize) -> i64, ts: i64| -> Vec<(String, i64, i64)> {
        keys.iter()
            .enumerate()
            .map(|(i, k)| (k.clone(), values(i), ts))
            .collect()
    };
    fn input(batch: &[(String, i64, i64)]) -> Vec<(&str, i64, i64)> {
        batch.iter().map(|(k, v, t)| (k.as_str(), *v, *t)).collect()
    }
    // Main's rows (4ad064b): each key's two batches, then the rollover step that closes
    // both tens windows, the hour, and the day at once.
    let want: Vec<String> = [
        "k00|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k01|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k02|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k03|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k04|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k05|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k06|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k07|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k08|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k09|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k10|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k11|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k12|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k13|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k14|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k15|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k16|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k17|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k18|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k19|1|NULL|NULL|NULL|NULL|NULL|NULL",
        "k00|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k01|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k02|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k03|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k04|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k05|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k06|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k07|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k08|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k09|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k10|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k11|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k12|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k13|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k14|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k15|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k16|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k17|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k18|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k19|2|NULL|NULL|NULL|NULL|NULL|NULL",
        "k00|0|1|2|10;1|1/1|1|1",
        "k01|0|1|2|11;4|1/1|1|1",
        "k02|0|1|2|12;7|1/1|1|1",
        "k03|0|1|2|13;3|1/1|1|1",
        "k04|0|1|2|14;6|1/1|1|1",
        "k05|0|1|2|10;2|1/1|1|1",
        "k06|0|1|2|11;5|1/1|1|1",
        "k07|0|1|2|12;1|1/1|1|1",
        "k08|0|1|2|13;4|1/1|1|1",
        "k09|0|1|2|14;7|1/1|1|1",
        "k10|0|1|2|10;3|1/1|1|1",
        "k11|0|1|2|11;6|1/1|1|1",
        "k12|0|1|2|12;2|1/1|1|1",
        "k13|0|1|2|13;5|1/1|1|1",
        "k14|0|1|2|14;1|1/1|1|1",
        "k15|0|1|2|10;4|1/1|1|1",
        "k16|0|1|2|11;7|1/1|1|1",
        "k17|0|1|2|12;3|1/1|1|1",
        "k18|0|1|2|13;6|1/1|1|1",
        "k19|0|1|2|14;2|1/1|1|1",
    ]
    .iter()
    .map(|row| row.to_string())
    .collect();

    // One batch: main's rows.
    let mut one = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let a = batch(&|i| 10 + (i as i64 % 5), D0 + 5 * MIN);
    let first = one.process(rows(&input(&a)), &mut store).unwrap();
    let mut out = text(&first);
    let b = batch(&|i| 1 + (i as i64 * 3 % 7), D0 + 50 * MIN);
    let second = one.process(rows(&input(&b)), &mut store).unwrap();
    out.extend(text(&second));
    out.extend(try_advance(&mut one, D0 + DAY + 2 * 60 * MIN, &mut store).unwrap());
    assert_eq!(out, want, "main's rows, one batch");
    assert!(
        one.largest_step_batch() >= 20,
        "the one-batch step held only {} rows",
        one.largest_step_batch()
    );

    // A key per chunk, a few keys per chunk, and seven, parking after every chunk: each
    // key's rows and their order are main's.
    fn per_key(rows: &[String]) -> std::collections::BTreeMap<String, Vec<String>> {
        let mut map: std::collections::BTreeMap<String, Vec<String>> = std::collections::BTreeMap::new();
        for row in rows {
            map.entry(row.split('|').next().unwrap().to_string())
                .or_default()
                .push(row.clone());
        }
        map
    }
    for chunk in [1, 3, 7] {
        let mut pipe = pipeline(&script).await.unwrap();
        pipe.set_chunk_keys(chunk);
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        let a = batch(&|i| 10 + (i as i64 % 5), D0 + 5 * MIN);
        let first = pipe.process(rows(&input(&a)), &mut store).unwrap();
        let mut got = text(&first);
        let b = batch(&|i| 1 + (i as i64 * 3 % 7), D0 + 50 * MIN);
        let second = pipe.process(rows(&input(&b)), &mut store).unwrap();
        got.extend(text(&second));
        let watermark = D0 + DAY + 2 * 60 * MIN;
        loop {
            let step = pipe.advance(watermark, &mut store).unwrap();
            let mut step = step;
            match step.chunk().unwrap() {
                Some(chunk_rows) => got.extend(text(&chunk_rows)),
                None => break,
            }
            step.park().unwrap();
            let meta = pipe.snapshot(&mut store).unwrap();
            store.checkpoint(&Default::default(), &meta).unwrap();
        }
        assert_eq!(
            per_key(&got),
            per_key(&want),
            "chunk {chunk}: every key's rows, in order"
        );
        if chunk == 1 {
            assert!(
                pipe.largest_step_batch() <= 8,
                "a chunk of one key held {} rows",
                pipe.largest_step_batch()
            );
        }
    }
}

/// A filter after a window reads its aggregate, which a key-only batch does not carry:
/// main runs it, and the step runs as one batch (logged), with main's rows (not the empty
/// result a filter on the key batch's missing column gave).
#[tokio::test]
async fn a_filter_after_a_window_runs_as_one_batch_with_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT3}
        CREATE VIEW tens AS SELECT k, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
        CREATE VIEW hrs AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w2, SUM(n) AS m FROM tens GROUP BY k, w2;
        CREATE VIEW small AS SELECT k, m FROM hrs WHERE m < 3;
        CREATE VIEW per AS SELECT SUBSTR(k, 1, 2) AS uk, COUNT(*) AS c, SUM(m) AS t FROM small GROUP BY SUBSTR(k, 1, 2);
        INSERT INTO out SELECT uk, c, t FROM per;"
    ))
    .await;
    assert_eq!(
        rows,
        BTreeMap::from([
            ("a".to_string(), "a|1|2".to_string()),
            ("b".to_string(), "b|1|1".to_string())
        ]),
        "main's rows"
    );
    let reason = pipeline
        .unchunked_reason()
        .expect("the filter makes the step one batch");
    assert!(reason.contains("filter"), "{reason}");
}

/// A projection after a later window reads its aggregates; the key is only a key column, so
/// the key batch is padded with typed nulls for the rest and the step stays chunked. Main's
/// rows (the old key-only batch made the projection read past its 3-column schema and fail).
#[tokio::test]
async fn a_key_through_a_later_window_s_projection_keeps_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT4}
        CREATE VIEW tens AS SELECT k, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n,
            STRING_AGG(CAST(v AS STRING), ',' ORDER BY v) AS str FROM events GROUP BY k, w;
        CREATE VIEW hrs AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w2, SUM(n) AS m,
            STRING_AGG(str, ';' ORDER BY w) AS strs FROM tens GROUP BY k, w2;
        CREATE VIEW per AS SELECT SUBSTR(k, 1, 2) AS uk, COUNT(*) AS hours, SUM(m) AS total,
            MAX(strs) AS strs FROM hrs GROUP BY SUBSTR(k, 1, 2);
        INSERT INTO out SELECT uk, hours, total, strs FROM per;"
    ))
    .await;
    assert_eq!(
        rows,
        BTreeMap::from([
            ("a".to_string(), "a|1|2|1,3".to_string()),
            ("b".to_string(), "b|1|1|2".to_string())
        ]),
        "main's rows"
    );
    assert!(
        pipeline.unchunked_reason().is_none(),
        "the projection's key is a key column, so it chunks"
    );
}

/// The join version of the filter-after-a-window shape: the side's key is a column of
/// the producer's rows, so the side stays chunked (the filter runs on the real rows) and
/// the join writes main's rows.
#[tokio::test]
async fn a_join_with_a_filter_after_a_window_stays_chunked_with_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT5}
        CREATE VIEW core AS SELECT k AS uk, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS today
          FROM events GROUP BY k;
        CREATE VIEW tens AS SELECT k, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n,
            STRING_AGG(CAST(v AS STRING), ',' ORDER BY v) AS str FROM events GROUP BY k, w;
        CREATE VIEW big AS SELECT k, w, n, str FROM tens WHERE n > 1 OR k > 'k10';
        CREATE VIEW hrs AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w2, SUM(n) AS m,
            STRING_AGG(str, ';' ORDER BY w) AS strs FROM big GROUP BY k, w2;
        CREATE VIEW per AS SELECT k AS uk, COUNT(*) AS hours, SUM(m) AS total,
            MAX(strs) AS strs FROM hrs GROUP BY k;
        INSERT INTO out SELECT c.uk, c.today, p.hours, p.total, p.strs
          FROM core c LEFT JOIN per p ON p.uk = c.uk;"
    ))
    .await;
    assert_eq!(
        rows,
        BTreeMap::from([
            ("a".to_string(), "a|0|1|2|1,3".to_string()),
            ("b".to_string(), "b|0|NULL|NULL|NULL".to_string())
        ]),
        "main's rows"
    );
    // The side's key is a column of the producer's rows, read from its own key columns:
    // the filter is applied to the real rows when the chunk runs, so the step stays
    // chunked (narrowing the one-batch rule to evaluated keys).
    assert!(
        pipeline.unchunked_reason().is_none(),
        "a column key with a filter still chunks"
    );
}

/// The filter on a key evaluated from a GROUP BY's rows: `uses` is an aggregate, so the
/// key-only batch cannot evaluate the filter; the step runs as one batch (logged) and
/// writes main's rows, including the deletes when the day's `uses` falls to zero.
#[tokio::test]
async fn a_filter_after_a_group_by_before_an_evaluated_key_runs_as_one_batch_with_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT}
        CREATE VIEW counts AS SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS uses
          FROM events GROUP BY k;
        CREATE VIEW active AS SELECT k, uses FROM counts WHERE uses > 0;
        CREATE VIEW top AS SELECT UPPER(k) AS uk, SUM(uses) AS n FROM active GROUP BY UPPER(k);
        INSERT INTO out SELECT uk, n FROM top;"
    ))
    .await;
    assert_eq!(
        rows,
        BTreeMap::from([
            ("A".to_string(), "A|2".to_string()),
            ("B".to_string(), "B|1".to_string()),
            ("-A".to_string(), "-A|NULL".to_string()),
            ("-B".to_string(), "-B|NULL".to_string())
        ]),
        "main's rows"
    );
    // The planner turns `WHERE uses > 0` on a GROUP BY's output into a HAVING; either
    // way the step cannot read the selected keys from the due rows, so it is one batch.
    let reason = pipeline
        .unchunked_reason()
        .expect("the filter before an evaluated key is one batch");
    assert!(reason.contains("filter") || reason.contains("HAVING"), "{reason}");
}

/// A lookup after a later window, whose COUNT column is padded with a null on the key
/// walk: the walk's lookup builds its output fields nullable (as the projection does), so
/// the step stays chunked and writes main's rows (an empty dim leaves one NULL-key group).
#[tokio::test]
async fn a_lookup_after_a_later_window_keeps_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT}
        CREATE STATE TABLE dim (k STRING, region STRING NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
        CREATE VIEW tens AS SELECT k, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
        CREATE VIEW hrs AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w2, COUNT(*) AS c FROM tens GROUP BY k, w2;
        CREATE VIEW enriched AS SELECT h.k, h.c, d.region FROM hrs h LEFT JOIN dim d ON d.k = h.k;
        CREATE VIEW per AS SELECT region, SUM(c) AS n FROM enriched GROUP BY region;
        INSERT INTO out SELECT region, n FROM per;"
    ))
    .await;
    assert_eq!(
        rows,
        BTreeMap::from([("NULL".to_string(), "NULL|2".to_string())]),
        "main's rows"
    );
    assert!(
        pipeline.unchunked_reason().is_none(),
        "a looked-up key evaluated through a later window is chunked"
    );
}

/// The join version of the projection shape: the side's key is read through a later
/// window's projection, the step stays chunked, and the join writes main's rows.
#[tokio::test]
async fn a_join_side_keyed_through_a_later_window_s_projection_keeps_main_s_rows() {
    let (pipeline, rows) = shape(&format!(
        "{SOURCE} {OUT5}
        CREATE VIEW core AS SELECT SUBSTR(k, 1, 2) AS uk, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS today
          FROM events GROUP BY SUBSTR(k, 1, 2);
        CREATE VIEW tens AS SELECT k, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n,
            STRING_AGG(CAST(v AS STRING), ',' ORDER BY v) AS str FROM events GROUP BY k, w;
        CREATE VIEW hrs AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w2, SUM(n) AS m,
            STRING_AGG(str, ';' ORDER BY w) AS strs FROM tens GROUP BY k, w2;
        CREATE VIEW per AS SELECT SUBSTR(k, 1, 2) AS uk, COUNT(*) AS hours, SUM(m) AS total,
            MAX(strs) AS strs FROM hrs GROUP BY SUBSTR(k, 1, 2);
        INSERT INTO out SELECT c.uk, c.today, p.hours, p.total, p.strs
          FROM core c LEFT JOIN per p ON p.uk = c.uk;"
    ))
    .await;
    assert_eq!(
        rows,
        BTreeMap::from([
            ("a".to_string(), "a|0|1|2|1,3".to_string()),
            ("b".to_string(), "b|0|1|1|2".to_string())
        ]),
        "main's rows"
    );
    assert!(
        pipeline.unchunked_reason().is_none(),
        "the join side's key is a key column, so it chunks"
    );
}
