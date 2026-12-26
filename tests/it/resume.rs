//! A step that is parked between chunks, checkpointed, and resumed (in the same run or
//! after a restart) writes the rows of an uninterrupted run: the work the checkpoint left
//! in the operators (a GROUP BY's due keys, a window's closed windows) is the rest of the
//! step.
//!
//! Each shape is run three ways over the same timeline: as one batch (no park), with a
//! park, a snapshot and a checkpoint after every chunk, and with a stop, a checkpoint and
//! a restart after every chunk of the timeline's largest step. A keyed sink's rows are
//! compared per key and in order; a stream sink's whole sequence is compared.

use crate::windows::{MIN, SOURCE, rows, text};
use koral::pipeline::Pipeline;
use koral::sql::Job;
use koral::state::StateStore;
use std::collections::BTreeMap;

const HOUR: i64 = 60 * MIN;
const DAY: i64 = 24 * HOUR;
/// 2026-12-10 00:00 UTC.
const D0: i64 = 1_796_860_800_000;
/// The keys every shape has.
const KEYS: usize = 20;
/// A chunk size above every key count: the same job as one batch.
const ONE_BATCH: usize = 1_000_000;

/// One thing the timeline does: a batch of events, or a watermark to advance to.
enum Action {
    Batch(Vec<(String, i64, i64)>),
    Advance(i64),
}

/// The same timeline for every shape: two days of one batch each, with watermarks that
/// close the sessions and windows they open, and a final watermark on the next day whose
/// rollover changes every calendar key at one step, closes the sessions and windows, and
/// clears the day counts.
///
/// The values are chosen so that arrival order and value order differ within a session:
/// an order-sensitive aggregate that loses its order changes the result.
fn timeline() -> Vec<Action> {
    let keys: Vec<String> = (0..KEYS).map(|i| format!("k{i:02}")).collect();
    let batch = |values: &dyn Fn(usize) -> i64, ts: i64| {
        Action::Batch(
            keys.iter()
                .enumerate()
                .map(|(i, k)| (k.clone(), values(i), ts))
                .collect(),
        )
    };
    vec![
        batch(&|i| 10 + (i as i64 % 5), D0 + 5 * MIN),
        Action::Advance(D0 + 15 * MIN),
        batch(&|i| 1 + (i as i64 * 3 % 7), D0 + 50 * MIN),
        Action::Advance(D0 + 51 * MIN),
        Action::Advance(D0 + 2 * HOUR),
        batch(&|i| 2 + (i as i64 % 5), D0 + DAY + 5 * MIN),
        // The next day's rollover: the day counts fall, the sessions close, both windows
        // close, and every key's result changes.
        Action::Advance(D0 + DAY + 2 * HOUR),
        Action::Advance(D0 + 2 * DAY),
    ]
}

/// A script whose sink is keyed, or a stream, and its name for failure messages.
struct Shape {
    name: &'static str,
    script: String,
    keyed: bool,
}

fn out(keyed: bool, columns: &str) -> String {
    let primary = if keyed { ", PRIMARY KEY (k) NOT ENFORCED" } else { "" };
    format!(
        "CREATE TABLE out ({columns}{primary})
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');"
    )
}

/// The shapes a step can be parked in: a calendar GROUP BY; a GROUP BY over changes; a
/// session window feeding a GROUP BY (whose key is evaluated from the window's rows); a
/// window over a window; a join of a calendar GROUP BY and a window over a window, MERGEd
/// into a state table with its RETURNING rows going to a stream; and a stream after a
/// window.
fn shapes() -> Vec<Shape> {
    vec![
        Shape {
            name: "calendar GROUP BY",
            keyed: true,
            script: format!(
                "{SOURCE}{}
                 INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS today,
                     COUNT(*) AS total FROM events GROUP BY k;",
                out(true, "k STRING, today BIGINT, total BIGINT")
            ),
        },
        Shape {
            name: "GROUP BY over changes",
            keyed: true,
            script: format!(
                "{SOURCE}{}
                 CREATE VIEW per_page AS SELECT k, v, COUNT(*) AS n, SUM(v) AS total,
                     COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS today
                   FROM events GROUP BY k, v;
                 INSERT INTO out SELECT k, COUNT(*) AS pages, SUM(n) AS n, SUM(total) AS total,
                     SUM(today) AS today FROM per_page GROUP BY k;",
                out(true, "k STRING, pages BIGINT, n BIGINT, total BIGINT, today BIGINT")
            ),
        },
        Shape {
            name: "session window to GROUP BY",
            keyed: true,
            script: format!(
                "{SOURCE}{}
                 CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n,
                     SUM(v) AS total, STRING_AGG(CAST(v AS STRING), ',' ORDER BY v) AS str,
                     FIRST_VALUE(v) AS first, NTH_VALUE(v, 2) AS second
                   FROM events GROUP BY k, w;
                 CREATE VIEW per AS SELECT k, COUNT(*) AS sessions, SUM(total) AS total, MIN(str) AS str,
                     SUM(first) AS first, SUM(second) AS second FROM sessions GROUP BY k;
                 INSERT INTO out SELECT k, sessions, total, str, first, second FROM per;",
                out(
                    true,
                    "k STRING, sessions BIGINT, total BIGINT, str STRING, first BIGINT, second BIGINT"
                )
            ),
        },
        Shape {
            name: "session window to GROUP BY on a computed key",
            keyed: true,
            script: format!(
                "{SOURCE}{}
                 CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n,
                     SUM(v) AS total, STRING_AGG(CAST(v AS STRING), ',' ORDER BY v) AS str,
                     FIRST_VALUE(v) AS first, NTH_VALUE(v, 2) AS second
                   FROM events GROUP BY k, w;
                 CREATE VIEW per AS SELECT UPPER(k) AS uk, COUNT(*) AS sessions, SUM(total) AS total,
                     MIN(str) AS str, SUM(first) AS first, SUM(second) AS second
                   FROM sessions GROUP BY UPPER(k);
                 INSERT INTO out SELECT uk, sessions, total, str, first, second FROM per;",
                "CREATE TABLE out (uk STRING, sessions BIGINT, total BIGINT, str STRING, first BIGINT, second BIGINT,
                     PRIMARY KEY (uk) NOT ENFORCED)
                   WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');"
            ),
        },
        Shape {
            name: "window over window",
            keyed: true,
            script: format!(
                "{SOURCE}{}
                 CREATE VIEW tens AS SELECT k, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n,
                     STRING_AGG(CAST(v AS STRING), ',' ORDER BY v) AS str
                   FROM events GROUP BY k, w;
                 CREATE VIEW hrs AS SELECT k, TUMBLE(INTERVAL '60' MINUTE) AS w2, SUM(n) AS m,
                     STRING_AGG(str, ';' ORDER BY w) AS strs
                   FROM tens GROUP BY k, w2;
                 CREATE VIEW per AS SELECT k, COUNT(*) AS hours, SUM(m) AS total, MIN(strs) AS strs
                   FROM hrs GROUP BY k;
                 INSERT INTO out SELECT k, hours, total, strs FROM per;",
                out(true, "k STRING, hours BIGINT, total BIGINT, strs STRING")
            ),
        },
        Shape {
            name: "join with a MERGE and RETURNING",
            keyed: false,
            script: format!(
                "{SOURCE}{}
                 CREATE STATE TABLE profile (k STRING, today BIGINT, total BIGINT, hours BIGINT,
                     strs STRING, arr STRING, first BIGINT, second BIGINT, PRIMARY KEY (k));
                 CREATE VIEW daily AS SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) AS n,
                     COUNT(*) AS total FROM events GROUP BY k;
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
                 CREATE VIEW combined AS SELECT d.k, d.n, d.total, p.hours, p.strs, p.arr, p.first, p.second
                   FROM daily d LEFT JOIN per p ON p.k = d.k;
                 CREATE VIEW applied AS MERGE INTO profile AS target USING combined AS source
                   ON target.k = source.k
                   WHEN MATCHED THEN UPDATE SET today = source.n, total = source.total, hours = source.hours,
                     strs = source.strs, arr = source.arr, first = source.first, second = source.second
                   WHEN NOT MATCHED THEN INSERT (k, today, total, hours, strs, arr, first, second)
                     VALUES (source.k, source.n, source.total, source.hours, source.strs, source.arr,
                       source.first, source.second)
                   RETURNING source AS source, old AS old, new AS new, action AS action;
                 INSERT INTO out SELECT r.source.k, r.action, r.new.today, r.new.total, r.new.hours,
                     r.new.strs, r.new.arr, r.new.first, r.new.second FROM applied r;",
                out(
                    false,
                    "k STRING, action STRING, today BIGINT, total BIGINT, hours BIGINT, strs STRING, arr STRING, first BIGINT, second BIGINT"
                )
            ),
        },
        Shape {
            name: "stream after a window",
            keyed: false,
            script: format!(
                "{SOURCE}{}
                 CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n,
                     SUM(v) AS total, STRING_AGG(CAST(v AS STRING), ',' ORDER BY v) AS str
                   FROM events GROUP BY k, w;
                 INSERT INTO out SELECT k, n, total, str FROM sessions;",
                out(false, "k STRING, n BIGINT, total BIGINT, str STRING")
            ),
        },
    ]
}

/// How a run treats the chunks of a step.
#[derive(Clone, Copy)]
enum Mode {
    /// The whole step as one batch.
    One,
    /// Chunked, with no park: the run a restart must match, and where its chunks count.
    Chunked,
    /// Park, snapshot and checkpoint after every chunk, then resume the step.
    Parked,
    /// Like `Parked` for the step at this timeline index, stopping after this many chunks,
    /// then reopening the store, restoring a new pipeline, and finishing the step and the
    /// run.
    Restart(usize, usize),
}

/// What a run did: its rows, whether a restart's checkpoint held unfinished work, and how
/// many chunks each timeline step had.
struct Ran {
    rows: Vec<String>,
    held: bool,
    chunks: Vec<usize>,
}

/// A pipeline of `job`'s INSERT, as the job builds it.
fn build(job: &Job) -> Pipeline {
    let insert = &job.inserts[0];
    Pipeline::build(&job.context.state(), job, &insert.plan, &job.tables[&insert.sink])
        .unwrap()
        .0
}

/// Run a shape's timeline in `mode`, with chunks of `chunk` keys.
fn run(job: &Job, mode: Mode, chunk: usize) -> Ran {
    let mut pipeline = build(job);
    pipeline.set_chunk_keys(match mode {
        Mode::One => ONE_BATCH,
        Mode::Chunked | Mode::Parked | Mode::Restart(..) => chunk,
    });
    let cut = match mode {
        Mode::Restart(a, k) => Some((a, k)),
        _ => None,
    };
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut ran = Ran {
        rows: Vec::new(),
        held: false,
        chunks: vec![0; timeline().len()],
    };
    for (a, action) in timeline().into_iter().enumerate() {
        match action {
            Action::Batch(batch) => {
                let r: Vec<(&str, i64, i64)> = batch.iter().map(|(k, v, t)| (k.as_str(), *v, *t)).collect();
                ran.rows.extend(text(&pipeline.process(rows(&r), &mut store).unwrap()));
            }
            Action::Advance(w) => {
                let mut step = pipeline.advance(w, &mut store).unwrap();
                let mut chunks = 0usize;
                loop {
                    let Some(chunk_rows) = step.chunk().unwrap() else {
                        break;
                    };
                    ran.rows.extend(text(&chunk_rows));
                    chunks += 1;
                    let restart = cut == Some((a, chunks));
                    let park = matches!(mode, Mode::Parked) || restart;
                    if !park {
                        continue;
                    }
                    step.park().unwrap();
                    let meta = pipeline.snapshot(&mut store).unwrap();
                    store.checkpoint(&Default::default(), &meta).unwrap();
                    if restart {
                        // The checkpoint must hold the work the step had not done, so the
                        // restart's drain can finish it.
                        ran.held |= stored_work(&store, w) > 0;
                        drop(store);
                        store = StateStore::open(dir.path()).unwrap();
                        pipeline = build(job);
                        pipeline.set_chunk_keys(chunk);
                        pipeline.restore(&store).unwrap();
                    }
                    step = pipeline.advance(w, &mut store).unwrap();
                }
                ran.chunks[a] = chunks;
            }
        }
    }
    ran
}

/// The unfinished work a checkpointed store holds at a step to `watermark`: due keys at
/// or below it (a finished step's next changes are all above it), here in any of the job's
/// group tables, and any open window keys in the ranged window tables.
fn stored_work(store: &StateStore, watermark: i64) -> usize {
    let mut due = 0;
    for insert in ["0.0", "0.0.s0", "0.0.s1", "0.0.s2"] {
        due += crate::timers(store, insert)
            .iter()
            .filter(|&&time| time <= watermark)
            .count();
    }
    let mut windows = 0;
    for insert in ["0.0", "0.0.s0", "0.0.s1", "0.0.s2"] {
        for i in 0..8 {
            windows += store
                .cursor_ranged(&format!("window/{insert}/{i}"), &[], None)
                .unwrap()
                .map(|row| row.unwrap())
                .collect::<Vec<_>>()
                .len();
        }
    }
    due + windows
}

/// A keyed sink's rows by key, in the order they were written; a delete is a row of its own.
fn per_key(rows: &[String]) -> BTreeMap<String, Vec<String>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in rows {
        let key = row
            .strip_prefix('-')
            .unwrap_or(row)
            .split('|')
            .next()
            .unwrap()
            .to_string();
        out.entry(key).or_default().push(row.clone());
    }
    out
}

/// The rows equal the one-batch run's: per key and in order for a keyed sink, whole
/// sequence for a stream.
fn assert_same(shape: &Shape, mode: &str, got: &[String], want: &[String]) {
    if shape.keyed {
        assert_eq!(
            per_key(got),
            per_key(want),
            "{}: {mode}: every key's rows, in order",
            shape.name
        );
    } else {
        assert_eq!(got, want, "{}: {mode}: the stream's rows, in order", shape.name);
    }
}

/// The last row written for each key; a stream's rows are all of them.
fn assert_same_at_the_end(shape: &Shape, mode: &str, got: &[String], want: &[String]) {
    if shape.keyed {
        let last = |rows: &[String]| -> Vec<String> {
            per_key(rows)
                .into_values()
                .map(|rows| rows.last().expect("a row").clone())
                .collect()
        };
        assert_eq!(last(got), last(want), "{}: {mode}: every key's last row", shape.name);
    } else {
        assert_same(shape, mode, got, want);
    }
}

/// More due timers than any key of these shapes has in a step: no key is split.
const WHOLE_KEYS: usize = 1_000;

#[tokio::test]
async fn a_step_parked_after_every_chunk_writes_the_unparked_step_s_rows() {
    for shape in shapes() {
        let job = koral::plan(&shape.script).await.unwrap();
        let one = run(&job, Mode::One, ONE_BATCH);
        assert!(!one.rows.is_empty(), "{}: the shape wrote no rows", shape.name);
        for chunk in [1, 3, 7] {
            // A key with more due timers than the chunk is written once for each chunk of
            // them, ending at the one batch's row.
            let chunked = run(&job, Mode::Chunked, chunk);
            assert_same_at_the_end(&shape, &format!("{chunk} a chunk"), &chunked.rows, &one.rows);
            let parked = run(&job, Mode::Parked, chunk);
            assert_same(
                &shape,
                &format!("parked every {chunk} keys"),
                &parked.rows,
                &chunked.rows,
            );
        }
        let whole = run(&job, Mode::Parked, WHOLE_KEYS);
        assert_same(&shape, "parked with whole keys", &whole.rows, &one.rows);
    }
}

#[tokio::test]
async fn a_step_resumed_from_a_mid_step_checkpoint_after_a_restart_finishes_with_the_same_rows() {
    for shape in shapes() {
        let job = koral::plan(&shape.script).await.unwrap();
        let one = run(&job, Mode::One, ONE_BATCH);
        for chunk in [1, 3] {
            // The run whose step has the most chunks: every cut of it leaves work behind.
            let chunked = run(&job, Mode::Chunked, chunk);
            assert_same_at_the_end(&shape, &format!("{chunk} a chunk"), &chunked.rows, &one.rows);
            let step = (0..chunked.chunks.len()).max_by_key(|&a| chunked.chunks[a]).unwrap();
            assert!(
                chunked.chunks[step] > 1,
                "{}: no step had more than one chunk",
                shape.name
            );
            for k in 1..chunked.chunks[step] {
                let restarted = run(&job, Mode::Restart(step, k), chunk);
                assert!(
                    restarted.held,
                    "{}: the checkpoint after chunk {k} of {chunk} keys held no unfinished work",
                    shape.name
                );
                assert_same(
                    &shape,
                    &format!("restarted after chunk {k} of {chunk} keys"),
                    &restarted.rows,
                    &chunked.rows,
                );
            }
        }
    }
}
