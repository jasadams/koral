//! Windows add a batch's rows in runs between the rows where the watermark may close a
//! window. This feeds random event streams, with out-of-order and late events, session
//! merges and many keys, to a pipeline one row at a time and in batches of several
//! sizes, and requires identical windows (and order) and identical late-drop counts.

use super::windows::{MIN, SOURCE, pipeline, rows, text};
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
    out.extend(text(&pipeline.advance(i64::MAX, &mut store).unwrap()));
    (out, pipeline.late_rows())
}

fn script(window: &str) -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (k STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT, total BIGINT, first_v BIGINT,
          last_v BIGINT, first_arrived BIGINT, last_arrived BIGINT, distinct_v BIGINT, big BIGINT, vs ARRAY<BIGINT>, dsum DOUBLE, davg DOUBLE, p50 BIGINT)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW windows AS SELECT k, {window} AS w, COUNT(*) AS n, SUM(v) AS total,
          FIRST_VALUE(v ORDER BY ts) AS first_v, LAST_VALUE(v ORDER BY ts) AS last_v,
          FIRST_VALUE(v) AS first_arrived, LAST_VALUE(v) AS last_arrived,
          COUNT(DISTINCT v) AS distinct_v, MAX(v) FILTER (WHERE v > 5) AS big, ARRAY_AGG(v) AS vs,
          SUM(CAST(v AS DOUBLE) / 7) AS dsum, AVG(CAST(v AS DOUBLE) / 3) AS davg, APPROX_PERCENTILE_CONT(CAST(ts AS BIGINT), 0.5) AS p50
          FROM events GROUP BY k, w;
        INSERT INTO out SELECT k, w.start, w.end, n, total, first_v, last_v, first_arrived, last_arrived,
          distinct_v, big, vs, dsum, davg, p50 FROM windows;"
    )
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

/// A GROUP BY over a window column, fed by the windows emitted below it.
fn regrouped() -> String {
    format!(
        "{SOURCE}
        CREATE TABLE out (s TIMESTAMP(3), keys BIGINT, total BIGINT, first_v BIGINT, vs ARRAY<BIGINT>)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        CREATE VIEW per_key AS SELECT k, TUMBLE(INTERVAL '10 minutes') AS w, SUM(v) AS total,
          FIRST_VALUE(v) AS first_v FROM events GROUP BY k, w;
        INSERT INTO out SELECT w.start, COUNT(*), SUM(total), FIRST_VALUE(first_v), ARRAY_AGG(total)
          FROM per_key GROUP BY w;"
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
    ];
    let (mut late, mut windows) = (0, 0);
    for (name, script) in &scripts {
        for seed in 1..=6u64 {
            // Few keys with long out-of-order stretches, and many keys; no lag (rows
            // behind the watermark are late) and a lag that keeps most rows on time.
            let (keys, jitter, lag) = [
                (3, 2 * 60 * MIN, 0),
                (40, 45 * MIN, 20 * MIN),
                (400, 5 * MIN, 0),
                (1, 3 * 60 * MIN, 10 * MIN),
                (40, 0, 0),
                (12, 60 * MIN, 5 * MIN),
            ][seed as usize - 1];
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
            // Rows are in the same order, as are the stored arrival numbers.
            assert_eq!(
                many.snapshot(&mut store_many).unwrap(),
                one.snapshot(&mut store_one).unwrap(),
                "{name}: state after row {end}"
            );
        }
    }
}
