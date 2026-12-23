//! Windows add a batch's rows in runs between the rows where the watermark may close a
//! window. This feeds random event streams, with out-of-order and late events, session
//! merges and many keys, to a pipeline one row at a time and in batches of several
//! sizes, and requires identical windows (and order) and identical late-drop counts.

use super::windows::{MIN, SOURCE, advance, pipeline, rows, text};
use koral::pipeline::Rows;
use koral::state::StateStore;

/// A small deterministic generator, so a failure names the seed that reproduces it.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Events (key, value, event time) and the watermark before each, as a source with
/// `WATERMARK FOR ts AS ts - lag` gives them.
struct Stream {
    events: Vec<(String, i64, i64)>,
    watermarks: Vec<i64>,
}

fn stream(seed: u64, count: usize, keys: u64, jitter: i64, lag: i64) -> Stream {
    let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut events = Vec::new();
    let mut watermarks = Vec::new();
    let mut now = 0;
    let mut highest = i64::MIN;
    for _ in 0..count {
        now += random.below(8 * 6) as i64 * 10_000;
        // Event times are in whole 10 s steps, so rows tie on time.
        let behind = if jitter == 0 {
            0
        } else {
            random.below(jitter as u64 / 10_000) as i64 * 10_000
        };
        let time = (now - behind).max(0);
        watermarks.push(if highest == i64::MIN { i64::MIN } else { highest - lag });
        highest = highest.max(time);
        events.push((format!("k{}", random.below(keys)), random.below(20) as i64, time));
    }
    Stream { events, watermarks }
}

/// The rows `events[range]` with their watermarks.
fn batch(stream: &Stream, range: std::ops::Range<usize>) -> Rows {
    let events: Vec<(&str, i64, i64)> = stream.events[range.clone()]
        .iter()
        .map(|(k, v, t)| (k.as_str(), *v, *t))
        .collect();
    Rows {
        watermarks: Some(datafusion::arrow::array::Int64Array::from(
            stream.watermarks[range].to_vec(),
        )),
        ..rows(&events)
    }
}

/// The (keys, out-of-order jitter, watermark lag) of the stream with this seed: few keys
/// with long out-of-order stretches, and many keys; no lag (rows behind the watermark
/// are late) and a lag that keeps most rows on time.
fn shape(seed: u64) -> (u64, i64, i64) {
    [
        (3, 2 * 60 * MIN, 0),
        (40, 45 * MIN, 20 * MIN),
        (400, 5 * MIN, 0),
        (1, 3 * 60 * MIN, 10 * MIN),
        (40, 0, 0),
        (12, 60 * MIN, 5 * MIN),
    ][seed as usize - 1]
}

/// Run `script` over the stream cut into batches of `sizes` (cycled), then let every
/// window close. Returns what it emitted, in order, and how many rows were late.
async fn run(script: &str, stream: &Stream, sizes: &[usize]) -> (Vec<String>, u64) {
    let mut pipeline = pipeline(script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = Vec::new();
    let (mut at, mut size) = (0, sizes.iter().cycle());
    while at < stream.events.len() {
        let end = (at + size.next().unwrap()).min(stream.events.len());
        out.extend(text(&pipeline.process(batch(stream, at..end), &mut store).unwrap()));
        at = end;
    }
    out.extend(advance(&mut pipeline, i64::MAX, &mut store));
    (out, pipeline.late_rows())
}

fn script(window: &str) -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT, total BIGINT, first_v BIGINT,
          last_v BIGINT, first_arrived BIGINT, last_arrived BIGINT, distinct_v BIGINT, big BIGINT, vs ARRAY<BIGINT>, dsum DOUBLE, davg DOUBLE, p50 BIGINT,
          joined STRING, joined_by_time STRING, med BIGINT, all_big BOOLEAN, any_big BOOLEAN, bit_a BIGINT,
          bit_o BIGINT, bit_x BIGINT, second BIGINT, dec_sum DECIMAL(18, 3), ties ARRAY<BIGINT>, dmin DOUBLE,
          second_by_y BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW windows AS SELECT k, {window} AS w, COUNT(*) AS n, SUM(v) AS total,
          FIRST_VALUE(v ORDER BY ts) AS first_v, LAST_VALUE(v ORDER BY ts) AS last_v,
          FIRST_VALUE(v) AS first_arrived, LAST_VALUE(v) AS last_arrived,
          COUNT(DISTINCT v) AS distinct_v, MAX(v) FILTER (WHERE v > 5) AS big, ARRAY_AGG(v) AS vs,
          SUM(CAST(v AS DOUBLE) / 7) AS dsum, AVG(CAST(v AS DOUBLE) / 3) AS davg, APPROX_PERCENTILE_CONT(CAST(ts AS BIGINT), 0.5) AS p50,
          STRING_AGG(CAST(v AS STRING), ',') AS joined,
          STRING_AGG(CAST(v AS STRING), ',' ORDER BY v % 3, ts) AS joined_by_time, MEDIAN(v) AS med,
          BOOL_AND(v > 3) AS all_big, BOOL_OR(v > 18) AS any_big, BIT_AND(v + 1) AS bit_a, BIT_OR(v) AS bit_o,
          BIT_XOR(v) AS bit_x, NTH_VALUE(v, 2) AS second, SUM(CAST(v AS DECIMAL(18, 3)) + CAST(0.125 AS DECIMAL(18, 3))) AS dec_sum,
          ARRAY_AGG(v ORDER BY v % 3) AS ties, MIN(CAST(v AS DOUBLE) / 7) AS dmin,
          NTH_VALUE(v, 2 ORDER BY v % 7, ts) AS second_by_y
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, w.start, w.end, n, total, first_v, last_v, first_arrived, last_arrived,
          distinct_v, big, vs, dsum, davg, p50, joined, joined_by_time, med, all_big, any_big, bit_a, bit_o, bit_x,
          second, dec_sum, ties, dmin, second_by_y FROM windows;"
    )
}

/// A session a late row bridges: `NTH_VALUE`, `ARRAY_AGG` and `STRING_AGG` without an
/// `ORDER BY` list its rows in arrival order, the same for every batching.
#[tokio::test]
async fn a_bridged_session_lists_its_rows_in_arrival_order_for_every_batching() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, n BIGINT, second BIGINT, vs STRING, joined STRING)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n,
          NTH_VALUE(v, 2) AS second, ARRAY_TO_STRING(ARRAY_AGG(v), ',') AS vs,
          STRING_AGG(CAST(v AS STRING), ',') AS joined
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, n, second, vs, joined FROM w;"
    );
    // A row at 45 minutes, then one at 10, then one at 30 that bridges them.
    let stream = Stream {
        events: vec![
            ("k0".to_string(), 1, 45 * MIN),
            ("k0".to_string(), 2, 10 * MIN),
            ("k0".to_string(), 3, 30 * MIN),
        ],
        // No row is late: the watermark stays before them until the end.
        watermarks: vec![i64::MIN, i64::MIN, i64::MIN],
    };
    for sizes in [&[1][..], &[3], &[2, 1], &[1, 2]] {
        let (out, late) = run(&script, &stream, sizes).await;
        assert_eq!(out, ["k0|3|2|1,2,3|1,2,3"], "batches {sizes:?}");
        assert_eq!(late, 0, "batches {sizes:?}");
    }
}

/// A continuously updated GROUP BY over the windows as they close.
fn closed(window: &str) -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, windows BIGINT, avg_events DOUBLE, total BIGINT, latest TIMESTAMP(3),
          PRIMARY KEY (k) NOT ENFORCED)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW windows AS SELECT k, {window} AS w, COUNT(*) AS n, SUM(v) AS total
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, COUNT(*), AVG(n), SUM(total), MAX(w.end) FROM windows GROUP BY k;"
    )
}

/// A window over the rows another window emits.
fn windows_over_windows() -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW first AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n
          FROM events GROUP BY k, w;
        CREATE VIEW second AS SELECT k, SESSION(INTERVAL '30 minutes') AS w2, SUM(n) AS n
          FROM first GROUP BY k, w2;
        INSERT INTO out SELECT k, w2.start, w2.end, n FROM second;"
    )
}

/// A GROUP BY over a window column, fed by the windows emitted below it.
fn regrouped() -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (s TIMESTAMP(3), keys BIGINT, total BIGINT, first_v BIGINT, vs ARRAY<BIGINT>, second BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW per_key AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w, SUM(v) AS total,
          FIRST_VALUE(v) AS first_v FROM events GROUP BY k, w;
        INSERT INTO out SELECT w.start, COUNT(*), SUM(total), FIRST_VALUE(first_v), ARRAY_AGG(total),
          NTH_VALUE(total, 2 ORDER BY total DESC) FROM per_key GROUP BY w;"
    )
}

#[tokio::test]
async fn windows_added_in_runs_equal_windows_added_a_row_at_a_time() {
    let scripts = [
        ("session", script("SESSION(INTERVAL '30 minutes')")),
        ("short session", script("SESSION(INTERVAL '90 seconds')")),
        ("tumble", script("TUMBLE(INTERVAL '10 minutes')")),
        ("regrouped", regrouped()),
        ("closed sessions", closed("SESSION(INTERVAL '30 minutes')")),
        ("closed tumbles", closed("TUMBLE(INTERVAL '10 minutes')")),
        ("window over window", windows_over_windows()),
    ];
    let (mut late, mut windows) = (0, 0);
    for (name, script) in &scripts {
        for seed in 1..=6u64 {
            let (keys, jitter, lag) = shape(seed);
            let events = stream(seed, 1500, keys, jitter, lag);
            let one_by_one = run(script, &events, &[1]).await;
            for sizes in [&[1500][..], &[7], &[64, 3, 1, 200], &[1000, 1]] {
                let batched = run(script, &events, sizes).await;
                assert_eq!(
                    batched.1, one_by_one.1,
                    "{name}, seed {seed}, batches {sizes:?}: late rows"
                );
                assert_eq!(
                    batched.0, one_by_one.0,
                    "{name}, seed {seed}, batches {sizes:?}: windows"
                );
            }
            late += one_by_one.1;
            windows += one_by_one.0.len();
        }
    }
    // The streams do exercise late rows and many windows.
    assert!(late > 1000, "late rows: {late}");
    assert!(windows > 5000, "windows: {windows}");
}

/// Variances, covariances and DISTINCT sums of floats of sessions that extend and merge,
/// pinned to what the engine gave when it added rows to windows one at a time: the
/// variances and covariances rebuild their state when an empty one is merged into them,
/// which changes the last digits of their results some of the time, so a window's results
/// are only the same if the same merges are made; a DISTINCT float sum is taken in its
/// values' own order (KOR-77), so it is the same whatever the merges. Each stream's output
/// is pinned as the FNV-1a hash of its lines.
#[tokio::test]
async fn float_statistics_of_sessions_are_those_of_adding_rows_one_at_a_time() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), n BIGINT, var DOUBLE, dev DOUBLE, cov DOUBLE, corr DOUBLE,
          slope DOUBLE, dsum DOUBLE)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW windows AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n,
          VAR_SAMP(CAST(v AS DOUBLE) / 7) AS var, STDDEV(CAST(v AS DOUBLE) / 3) AS dev,
          COVAR_SAMP(CAST(v AS DOUBLE) / 7, CAST(ts AS DOUBLE)) AS cov,
          CORR(CAST(v AS DOUBLE) / 7, CAST(ts AS DOUBLE)) AS corr,
          REGR_SLOPE(CAST(v AS DOUBLE) / 7, CAST(ts AS DOUBLE)) AS slope,
          SUM(DISTINCT CAST(v AS DOUBLE) / 7) AS dsum
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, w.start, n, var, dev, cov, corr, slope, dsum FROM windows;"
    );
    pinned(&script, EXPECTED_STATISTICS).await;
    // A DISTINCT set of floats is summed in the values' own order (KOR-77), so it is the
    // same whatever order a merge rebuilds it in.
    let distinct = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), dsum DOUBLE, davg DOUBLE)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW windows AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
          SUM(DISTINCT CAST(v AS DOUBLE) / 7) AS dsum, AVG(DISTINCT CAST(v AS DOUBLE) / 7) AS davg
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, w.start, dsum, davg FROM windows;"
    );
    pinned(&distinct, EXPECTED_DISTINCT).await;
}

/// Run `script` over the streams of `shape` in several batchings, and require each
/// stream's number of windows and hash of their lines to be those pinned.
async fn pinned(script: &str, pins: &[(u64, (usize, u64))]) {
    for (seed, expected) in pins {
        let (keys, jitter, lag) = shape(*seed);
        let events = stream(*seed, 1500, keys, jitter, lag);
        for sizes in [&[1][..], &[1500], &[37]] {
            let (out, _) = run(script, &events, sizes).await;
            let hash = out
                .iter()
                .flat_map(|line| line.bytes().chain(*b"\n"))
                .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
                    (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
                });
            assert_eq!((out.len(), hash), *expected, "seed {seed}, batches {sizes:?}");
        }
    }
}

/// Per stream seed: the number of windows and the hash of their lines.
const EXPECTED_DISTINCT: &[(u64, (usize, u64))] = &[
    (1, (295, 4_166_038_274_167_311_884)),
    (2, (1264, 16_301_202_992_997_613_174)),
    (3, (1473, 8_191_901_767_166_063_679)),
    (4, (45, 16_282_916_018_414_396_576)),
    (5, (1256, 159_063_185_336_873_098)),
    (6, (868, 16_222_954_671_010_382_457)),
];

const EXPECTED_STATISTICS_WITHOUT_DISTINCT: &[(u64, (usize, u64))] = &[
    (1, (295, 14_205_321_863_676_632_565)),
    (2, (1264, 10_991_758_435_659_291_114)),
    (3, (1473, 10_184_029_957_777_349_346)),
    (4, (45, 15_347_214_262_109_764_965)),
    (5, (1256, 14_244_200_460_925_839_689)),
    (6, (868, 11_988_888_159_170_650_416)),
];

const EXPECTED_STATISTICS: &[(u64, (usize, u64))] = &[
    (1, (295, 12_386_175_286_981_454_149)),
    (2, (1264, 17_122_900_000_587_871_605)),
    (3, (1473, 7_621_490_115_520_073_268)),
    (4, (45, 13_248_448_728_539_430_255)),
    (5, (1256, 7_200_038_392_063_416_507)),
    (6, (868, 6_268_076_119_406_708_820)),
];

/// A GROUP BY over a window column refuses a NULL one, before adding any of its rows.
#[tokio::test]
async fn a_group_by_over_a_null_window_column_is_refused() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (keys BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW per_key AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w, SUM(v) AS total
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT COUNT(*) FROM per_key GROUP BY CASE WHEN total > 5 THEN w END;"
    );
    let mut pipeline = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    pipeline.process(rows(&[("a", 1, 0), ("b", 9, 1)]), &mut store).unwrap();
    let error = crate::windows::try_advance(&mut pipeline, i64::MAX, &mut store).unwrap_err();
    assert!(error.to_string().contains("window column is NULL"), "{error:#}");
}

/// Approximate percentiles of sessions that extend and merge, pinned to what the
/// engine gave when it added rows to windows one at a time (commit 498f8c6), which
/// rounds its digests in a particular way.
#[tokio::test]
async fn approximate_percentiles_of_sessions_are_those_of_adding_rows_one_at_a_time() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), n BIGINT, p10 BIGINT, p50 BIGINT, p90 BIGINT, med BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW windows AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n,
          APPROX_PERCENTILE_CONT(CAST(ts AS BIGINT) + v, 0.1) AS p10,
          APPROX_PERCENTILE_CONT(CAST(ts AS BIGINT) + v, 0.5) AS p50,
          APPROX_PERCENTILE_CONT(CAST(ts AS BIGINT) + v, 0.9) AS p90,
          APPROX_MEDIAN(CAST(ts AS BIGINT) * 3 + v) AS med
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, w.start, n, p10, p50, p90, med FROM windows;"
    );
    // One key, rows up to 40 minutes out of order and a close pace: long sessions that
    // extend and bridge each other, with far more rows than a digest keeps.
    let events = stream(11, 2500, 1, 40 * MIN, 5 * MIN);
    let expected = EXPECTED_PERCENTILES;
    for sizes in [&[1][..], &[2500], &[37]] {
        let (out, _) = run(&script, &events, sizes).await;
        assert_eq!(out, expected, "batches {sizes:?}");
    }
}

const EXPECTED_PERCENTILES: &[&str] = &[
    "k0|1970-01-01T00:00:00|527|12184709|63454093|111444644|190362265",
    "k0|1970-01-02T10:51:40|1419|158869691|296897171|434586056|890691492",
    "k0|1970-01-06T10:07:30|554|480932761|528774293|579629388|1586322865",
];

/// A checkpoint taken after the same rows holds the same state, whatever the batches.
#[tokio::test]
async fn window_state_after_runs_equals_state_after_a_row_at_a_time() {
    for (name, script) in [
        ("session", script("SESSION(INTERVAL '30 minutes')")),
        ("tumble", script("TUMBLE(INTERVAL '10 minutes')")),
    ] {
        let events = stream(7, 1400, 25, 45 * MIN, 5 * MIN);
        let (mut one, mut many) = (pipeline(&script).await.unwrap(), pipeline(&script).await.unwrap());
        let dir = tempfile::tempdir().unwrap();
        let (one_dir, many_dir) = (dir.path().join("one"), dir.path().join("many"));
        std::fs::create_dir_all(&one_dir).unwrap();
        std::fs::create_dir_all(&many_dir).unwrap();
        let (mut store_one, mut store_many) = (
            StateStore::open(&one_dir).unwrap(),
            StateStore::open(&many_dir).unwrap(),
        );
        for at in (0..events.events.len()).step_by(70) {
            let end = (at + 70).min(events.events.len());
            let mut singly = Vec::new();
            for row in at..end {
                singly.extend(text(
                    &one.process(batch(&events, row..row + 1), &mut store_one).unwrap(),
                ));
            }
            let together = text(&many.process(batch(&events, at..end), &mut store_many).unwrap());
            assert_eq!(together, singly, "{name}: emitted by rows {at}..{end}");
            // Rows are in the same order, as are the stored arrival numbers and every
            // open window's stored key and value.
            let many_meta = many.snapshot(&mut store_many).unwrap();
            let one_meta = one.snapshot(&mut store_one).unwrap();
            assert_eq!(many_meta, one_meta, "{name}: meta after row {end}");
            store_many.checkpoint(&Default::default(), &many_meta).unwrap();
            store_one.checkpoint(&Default::default(), &one_meta).unwrap();
            let ranged = |store: &StateStore| -> Vec<(Vec<u8>, Vec<u8>)> {
                (0..8)
                    .flat_map(|i| {
                        store
                            .cursor_ranged(&format!("window/0.0/{i}"), &[], None)
                            .unwrap()
                            .map(|row| row.unwrap())
                            .collect::<Vec<_>>()
                    })
                    .collect()
            };
            assert_eq!(
                ranged(&store_many),
                ranged(&store_one),
                "{name}: window state after row {end}"
            );
        }
    }
}

/// A checkpoint taken between closes, restored, gives the same windows in the same order,
/// and the same late rows, as a run that was never stopped: the windows' closing points
/// are found again from the state they were stored with.
#[tokio::test]
async fn restored_windows_close_as_they_would_without_the_restart() {
    for (name, script) in [
        ("session", script("SESSION(INTERVAL '30 minutes')")),
        ("tumble", script("TUMBLE(INTERVAL '10 minutes')")),
        ("regrouped", regrouped()),
        ("closed sessions", closed("SESSION(INTERVAL '30 minutes')")),
    ] {
        let (keys, jitter, lag) = shape(2);
        let events = stream(2, 1500, keys, jitter, lag);
        let sizes = [7usize, 64, 3, 1, 200];
        let dir = tempfile::tempdir().unwrap();
        let first_dir = dir.path().join("first");
        let restart_dir = dir.path().join("restart");
        std::fs::create_dir_all(&first_dir).unwrap();
        std::fs::create_dir_all(&restart_dir).unwrap();
        let mut first_store = StateStore::open(&first_dir).unwrap();
        let mut restart_store = StateStore::open(&restart_dir).unwrap();
        let mut first = pipeline(&script).await.unwrap();
        let mut restart = pipeline(&script).await.unwrap();
        let (mut out_first, mut out_restart) = (Vec::new(), Vec::new());
        let (mut at, mut step) = (0, 0);
        while at < 700 {
            let end = (at + sizes[step % sizes.len()]).min(700);
            step += 1;
            let batch = batch(&events, at..end);
            out_first.extend(text(&first.process(batch.clone(), &mut first_store).unwrap()));
            out_restart.extend(text(&restart.process(batch, &mut restart_store).unwrap()));
            at = end;
        }
        // A restart resumes under the source watermark it stored, before any more input;
        // its late count starts again, so compare what each drops from here on.
        let watermark = events.watermarks[at];
        let late_before = first.late_rows();
        out_first.extend(advance(&mut first, watermark, &mut first_store));
        let meta = restart.snapshot(&mut restart_store).unwrap();
        restart_store.checkpoint(&Default::default(), &meta).unwrap();
        drop(restart_store);
        let mut restart_store = StateStore::open(&restart_dir).unwrap();
        let mut restored = pipeline(&script).await.unwrap();
        restored.restore(&restart_store).unwrap();
        out_restart.extend(advance(&mut restored, watermark, &mut restart_store));
        while at < events.events.len() {
            let end = (at + sizes[step % sizes.len()]).min(events.events.len());
            step += 1;
            let batch = batch(&events, at..end);
            out_first.extend(text(&first.process(batch.clone(), &mut first_store).unwrap()));
            out_restart.extend(text(&restored.process(batch, &mut restart_store).unwrap()));
            at = end;
        }
        out_first.extend(advance(&mut first, i64::MAX, &mut first_store));
        out_restart.extend(advance(&mut restored, i64::MAX, &mut restart_store));
        assert_eq!(
            restored.late_rows(),
            first.late_rows() - late_before,
            "{name}: late rows"
        );
        assert_eq!(out_restart, out_first, "{name}: windows and order");
    }
}

/// A window's DISTINCT aggregates keep their fixed-order state (a list of the values)
/// across a checkpoint and restart, so the window's row is the uninterrupted run's.
#[tokio::test]
async fn a_windows_distinct_aggregates_are_the_same_after_a_restart() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, n BIGINT, dsum DOUBLE, davg DOUBLE, dvar DOUBLE, ds STRING, dstr STRING)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n,
          SUM(DISTINCT CAST(v AS DOUBLE) / 7) AS dsum, AVG(DISTINCT CAST(v AS DOUBLE) / 7) AS davg,
          VAR_SAMP(DISTINCT CAST(v AS DOUBLE) / 7) AS dvar,
          ARRAY_TO_STRING(ARRAY_AGG(DISTINCT CAST(v AS STRING)), ',') AS ds,
          STRING_AGG(DISTINCT CAST(v AS STRING), ',') AS dstr
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, n, dsum, davg, dvar, ds, dstr FROM w;"
    );
    let first = [("a", 1, 0), ("a", 3, MIN)];
    let second = [("a", 5, 2 * MIN), ("a", 7, 3 * MIN)];
    let mut whole = pipeline(&script).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    whole.process(rows(&[first, second].concat()), &mut store).unwrap();
    let expected = advance(&mut whole, i64::MAX, &mut store);
    let dir = tempfile::tempdir().unwrap();
    {
        let mut first_run = pipeline(&script).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        first_run.process(rows(&first), &mut store).unwrap();
        let meta = first_run.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut restored = pipeline(&script).await.unwrap();
    restored.restore(&store).unwrap();
    restored.process(rows(&second), &mut store).unwrap();
    assert_eq!(
        advance(&mut restored, i64::MAX, &mut store),
        expected,
        "the restarted window's DISTINCT aggregates"
    );
}

mod broker {
    use crate::kafka::{broker, produce_json, read_all, run_bounded, run_then_stop, topic};
    use koral::kafka::Client;

    fn job(input: &str, output: &str, bounded: bool) -> String {
        let b = broker();
        let bounded = if bounded {
            ", 'scan.bounded.mode' = 'latest-offset'"
        } else {
            ""
        };
        format!(
            "CREATE TABLE events (k STRING NOT NULL, d DOUBLE, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
             CREATE TABLE out (k STRING, dsum DOUBLE, davg DOUBLE, dvar DOUBLE, dvarp DOUBLE,
               ds STRING, dstr STRING)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}');
             CREATE VIEW w AS SELECT k, SESSION(INTERVAL '30 minutes') AS w,
               SUM(DISTINCT d) AS dsum, AVG(DISTINCT d) AS davg,
               VAR_SAMP(DISTINCT d) AS dvar, VAR_POP(DISTINCT d) AS dvarp,
               ARRAY_TO_STRING(ARRAY_AGG(DISTINCT CAST(d AS STRING)), ',') AS ds,
               STRING_AGG(DISTINCT CAST(d AS STRING), ',') AS dstr
               FROM events GROUP BY k, w;
             INSERT INTO out SELECT k, dsum, davg, dvar, dvarp, ds, dstr FROM w;"
        )
    }

    fn event(d: f64, minute: u32) -> serde_json::Value {
        serde_json::json!({
            "k": "a", "d": d,
            "ts": format!("2026-12-09T10:{minute:02}:00"),
        })
    }

    /// A window's DISTINCT aggregates give the row an uninterrupted run gives after the
    /// job stops with the session open and resumes.
    #[tokio::test]
    async fn a_windows_distinct_aggregates_survive_a_broker_restart() {
        let client = Client::new(&broker());
        let events = [event(0.1, 0), event(1e16, 10), event(-1e16, 20), event(3.25, 30)];
        // The uninterrupted run.
        let (whole_input, whole_output) = (topic("events"), topic("windows"));
        produce_json(&client, &whole_input, &events).await;
        let dir = tempfile::tempdir().unwrap();
        run_bounded(&job(&whole_input, &whole_output, true), dir.path()).await;
        let whole = read_all(&client, &whole_output).await;
        assert_eq!(whole.len(), 1, "one session");
        // Stopped with the session open after two rows, restarted for the rest.
        let (input, output) = (topic("events"), topic("windows"));
        produce_json(&client, &input, &events[..2]).await;
        let dir = tempfile::tempdir().unwrap();
        run_then_stop(&job(&input, &output, false), dir.path(), 2).await;
        assert!(read_all(&client, &output).await.is_empty(), "the session is still open");
        produce_json(&client, &input, &events[2..]).await;
        run_bounded(&job(&input, &output, true), dir.path()).await;
        assert_eq!(read_all(&client, &output).await, whole);
    }
}

/// The variance, covariance, correlation and regression columns of the statistics script
/// are the ones the engine has always given: re-pinning the DISTINCT sum above must not
/// hide a change in them.
#[tokio::test]
async fn float_statistics_without_the_distinct_sum_are_unchanged() {
    let script = format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), n BIGINT, var DOUBLE, dev DOUBLE, cov DOUBLE,
          corr DOUBLE, slope DOUBLE)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW windows AS SELECT k, SESSION(INTERVAL '30 minutes') AS w, COUNT(*) AS n,
          VAR_SAMP(CAST(v AS DOUBLE) / 7) AS var, STDDEV(CAST(v AS DOUBLE) / 3) AS dev,
          COVAR_SAMP(CAST(v AS DOUBLE) / 7, CAST(ts AS DOUBLE)) AS cov,
          CORR(CAST(v AS DOUBLE) / 7, CAST(ts AS DOUBLE)) AS corr,
          REGR_SLOPE(CAST(v AS DOUBLE) / 7, CAST(ts AS DOUBLE)) AS slope
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, w.start, n, var, dev, cov, corr, slope FROM windows;"
    );
    pinned(&script, EXPECTED_STATISTICS_WITHOUT_DISTINCT).await;
}
