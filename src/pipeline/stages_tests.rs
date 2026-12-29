//! A pipeline cut into stages gives the rows of the same pipeline in one list, whatever
//! the chunk size, with a step parked and checkpointed after every chunk or not.

use super::tests::Random;
use super::*;
use datafusion::arrow::array::{StringArray, TimestampMillisecondArray};
use datafusion::arrow::datatypes::{Field, TimeUnit};

const TABLES: &str = "
    CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
    CREATE TABLE out (k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED)
      WITH ('connector' = 'kafka', 'topic' = 'o', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
    CREATE TABLE outc (c BIGINT, n BIGINT, PRIMARY KEY (c) NOT ENFORCED)
      WITH ('connector' = 'kafka', 'topic' = 'oc', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
    CREATE TABLE outw (w STRUCT<start TIMESTAMP(3), end TIMESTAMP(3)>, n BIGINT)
      WITH ('connector' = 'kafka', 'topic' = 'ow', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
";

const MIN: i64 = 60_000;
const D0: i64 = 1_796_860_800_000;

/// What a script does to a pipeline.
enum Act {
    /// An input batch of source rows, each with the watermark the rows before it set.
    Rows(Vec<(String, i64, i64)>),
    /// Rows with no watermark stamps (as a stage after the source sees them).
    Bare(Vec<(String, i64, i64)>),
    /// A watermark step, drained.
    Advance(i64),
    /// A watermark step that is parked, checkpointed and resumed after every chunk.
    AdvanceParked(i64),
    Checkpoint,
}

fn source_rows(rows: &[(String, i64, i64)], seen: &mut i64) -> Rows {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        Field::new("v", DataType::Int64, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
    ]));
    let keys = StringArray::from(rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>());
    let keys = datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            keys,
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(TimestampMillisecondArray::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let mut before = Vec::new();
    for row in rows {
        before.push(*seen);
        *seen = (*seen).max(row.2);
    }
    Rows {
        batch,
        times: Some(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        watermarks: Some(Int64Array::from(before)),
        judged: None,
        keys: None,
    }
}

type Output = (RecordBatch, Option<Vec<bool>>);

fn collect(out: &mut Vec<Output>, changes: Vec<Changes>) {
    out.extend(
        changes
            .into_iter()
            .map(|c| (c.batch, c.deleted.map(|d| d.iter().map(|v| v == Some(true)).collect()))),
    );
}

/// Run `acts` on a pipeline, returning every batch it handed to the sink, in order.
fn run(pipeline: &mut Pipeline, acts: &[Act]) -> Vec<Output> {
    run_traced(pipeline, acts).0
}

/// The same, with the watermark every stage held after each act.
fn run_traced(pipeline: &mut Pipeline, acts: &[Act]) -> (Vec<Output>, Vec<Vec<Vec<i64>>>) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = Vec::new();
    let mut seen = i64::MIN;
    let mut fields = Vec::new();
    for act in acts {
        match act {
            Act::Rows(rows) => {
                let rows = source_rows(rows, &mut seen);
                collect(&mut out, pipeline.process(rows, &mut store).unwrap());
            }
            Act::Bare(rows) => {
                let mut rows = source_rows(rows, &mut i64::MIN.clone());
                rows.watermarks = None;
                collect(&mut out, pipeline.process(rows, &mut store).unwrap());
            }
            Act::Advance(w) => {
                let mut step = pipeline.advance(*w, &mut store).unwrap();
                while let Some(chunk) = step.chunk().unwrap() {
                    collect(&mut out, chunk);
                }
            }
            Act::AdvanceParked(w) => loop {
                let mut step = pipeline.advance(*w, &mut store).unwrap();
                let mut parked = false;
                while let Some(chunk) = step.chunk().unwrap() {
                    collect(&mut out, chunk);
                    if step.can_park() {
                        step.park().unwrap();
                        parked = true;
                        break;
                    }
                }
                if !parked {
                    break;
                }
                let meta = pipeline.snapshot(&mut store).unwrap();
                store.checkpoint(&Default::default(), &meta).unwrap();
            },
            Act::Checkpoint => {
                let meta = pipeline.snapshot(&mut store).unwrap();
                store.checkpoint(&Default::default(), &meta).unwrap();
            }
        }
        fields.push(pipeline.watermark_fields());
    }
    (out, fields)
}

/// Every stage of the staged pipeline held, after every act, the one watermark the
/// single-stage pipeline held (main's single field).
fn assert_fields_equal_main(staged: &[Vec<Vec<i64>>], whole: &[Vec<Vec<i64>>], context: &str) {
    assert_eq!(staged.len(), whole.len());
    for (act, (staged, whole)) in staged.iter().zip(whole).enumerate() {
        for (chain, (staged, whole)) in staged.iter().zip(whole).enumerate() {
            for field in staged {
                assert_eq!(
                    *field, whole[0],
                    "{context}: act {act}, chain {chain}: {staged:?} against {whole:?}"
                );
            }
        }
    }
}

/// Random batches of events over a few keys, with some rows behind the watermark, and a
/// step after most batches.
fn script(seed: u64, parked: bool) -> Vec<Act> {
    script_with(seed, parked, 9 * MIN)
}

/// The same, with rows up to `gap` ms apart.
fn script_with(seed: u64, parked: bool, gap: i64) -> Vec<Act> {
    let mut rng = Random(seed);
    let mut acts = Vec::new();
    let mut now = D0;
    for batch in 0..14 {
        let mut rows = Vec::new();
        for _ in 0..(5 + rng.below(25)) {
            now += rng.below(gap as u64) as i64;
            // One row in eight is up to forty minutes behind.
            let late = if rng.below(8) == 0 {
                rng.below(40 * MIN as u64) as i64
            } else {
                0
            };
            rows.push((format!("k{}", rng.below(7)), rng.below(5) as i64, now - late));
        }
        acts.push(Act::Rows(rows));
        if batch % 3 == 2 {
            acts.push(if parked {
                Act::AdvanceParked(now - 5 * MIN)
            } else {
                Act::Advance(now - 5 * MIN)
            });
        }
        if batch % 5 == 4 {
            acts.push(Act::Checkpoint);
        }
    }
    acts.push(if parked {
        Act::AdvanceParked(now + 240 * MIN)
    } else {
        Act::Advance(now + 240 * MIN)
    });
    acts
}

async fn pair(query: &str, sink: &str, chunk_keys: usize) -> (Pipeline, Pipeline) {
    let job = crate::plan(&format!("{TABLES}{query}")).await.unwrap();
    let insert = job.inserts.iter().find(|i| i.sink == sink).expect("the INSERT");
    let plan = crate::pipeline::branches(&insert.plan).unwrap().remove(0);
    let state = job.context.state();
    let mut whole = Pipeline::build_single(&state, &job, &plan, &job.tables[sink]).unwrap();
    let (mut staged, _) = Pipeline::build(&state, &job, &plan, &job.tables[sink]).unwrap();
    for pipeline in [&mut whole, &mut staged] {
        pipeline.set_insert("0.0".to_string());
        pipeline.set_chunk_keys(chunk_keys);
    }
    (whole, staged)
}

/// The staged pipeline has more than one stage, and gives the whole one's rows.
async fn staged_equals_whole(query: &str, sink: &str, stages: usize) {
    for chunk_keys in [1, 2, 3, 1000] {
        for seed in 0..5u64 {
            for parked in [false, true] {
                let (mut whole, mut staged) = pair(query, sink, chunk_keys).await;
                assert_eq!(staged.stage_total(), stages, "the pipeline is cut into {stages} stages");
                let acts = script(seed, parked);
                // The rows in one list never park; the staged one is compared with them.
                let reference = script(seed, false);
                let (want, want_fields) = run_traced(&mut whole, &reference);
                let (got, got_fields) = run_traced(&mut staged, &acts);
                if !parked {
                    assert_fields_equal_main(
                        &got_fields,
                        &want_fields,
                        &format!("seed {seed}, chunk_keys {chunk_keys}"),
                    );
                }
                assert!(!want.is_empty(), "the script writes rows");
                assert_eq!(
                    got, want,
                    "seed {seed}, chunk_keys {chunk_keys}, parked {parked}: the rows differ from one list's"
                );
                assert_eq!(staged.late_rows(), whole.late_rows(), "seed {seed}: late rows");
            }
        }
    }
}

#[tokio::test]
async fn sessions_into_a_group_by_run_in_two_stages_as_in_one_list() {
    // The closes are run one at a time: a GROUP BY follows the window.
    staged_equals_whole(
        "CREATE VIEW sessions AS SELECT k, v, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, v, w;
         INSERT INTO out SELECT k, SUM(c) FROM sessions GROUP BY k;",
        "out",
        3,
    )
    .await;
}

#[tokio::test]
async fn tumbling_windows_into_a_group_by_window_run_in_stages_as_in_one_list() {
    // The window's closes are held until the batch's rows are added, then run downstream
    // together: every grouped operator after it keys on the window.
    staged_equals_whole(
        "CREATE VIEW hours AS SELECT k, TUMBLE(INTERVAL '1' HOUR) AS w, COUNT(*) AS c FROM events GROUP BY k, w;
         INSERT INTO outw SELECT w, SUM(c) FROM hours GROUP BY w;",
        "outw",
        3,
    )
    .await;
}

#[tokio::test]
async fn a_group_by_over_changes_on_another_key_runs_in_two_stages_as_in_one_list() {
    staged_equals_whole(
        "CREATE VIEW per AS SELECT k, v, COUNT(*) AS c FROM events GROUP BY k, v;
         INSERT INTO out SELECT k, MAX(c) FROM per GROUP BY k;",
        "out",
        3,
    )
    .await;
}

#[tokio::test]
async fn a_step_whose_key_the_due_rows_do_not_give_runs_stage_by_stage_as_in_one_list() {
    // The key is a window's aggregate, behind a filter: the step takes its closes in timer
    // order.
    staged_equals_whole(
        "CREATE VIEW sessions AS SELECT k, v, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, v, w;
         INSERT INTO outc SELECT c, COUNT(*) FROM sessions WHERE c > 1 GROUP BY c;",
        "outc",
        3,
    )
    .await;
}

const PROFILE: &str = "
    CREATE TABLE profile (k STRING, visits BIGINT, top BIGINT, avg_n DOUBLE, PRIMARY KEY (k) NOT ENFORCED)
      WITH ('connector' = 'kafka', 'topic' = 'p', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
    CREATE VIEW core AS SELECT k, COUNT(*) AS visits FROM events GROUP BY k;
    CREATE VIEW per AS SELECT k, v, COUNT(*) AS n FROM events GROUP BY k, v;
    CREATE VIEW top_pages AS SELECT k, MAX(n) AS top FROM per GROUP BY k;
    CREATE VIEW closed AS SELECT k, v, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, v, w;
    CREATE VIEW session_average AS SELECT k, AVG(n) AS avg_n FROM closed GROUP BY k;
";

/// The profile job's shape: a calendar-free core, a GROUP BY over changes on another key,
/// and a session window then a GROUP BY, joined on the key.
const PROFILE_JOIN: &str = "INSERT INTO profile SELECT c.k, c.visits, t.top, s.avg_n FROM core c
    LEFT JOIN top_pages t ON t.k = c.k LEFT JOIN session_average s ON s.k = c.k;";

#[tokio::test]
async fn a_join_whose_sides_are_cut_into_stages_gives_the_rows_of_one_list() {
    let query = format!("{PROFILE}{PROFILE_JOIN}");
    for chunk_keys in [1, 2, 3, 1000] {
        for seed in 0..4u64 {
            for parked in [false, true] {
                let (mut whole, mut staged) = pair(&query, "profile", chunk_keys).await;
                assert!(
                    staged.stage_total() > 3,
                    "the sides are cut into stages: {}",
                    staged.stage_total()
                );
                let (want, want_fields) = run_traced(&mut whole, &script(seed, false));
                let (got, got_fields) = run_traced(&mut staged, &script(seed, parked));
                if !parked {
                    assert_fields_equal_main(
                        &got_fields,
                        &want_fields,
                        &format!("seed {seed}, chunk_keys {chunk_keys}"),
                    );
                }
                assert!(!want.is_empty(), "the script writes rows");
                assert_eq!(
                    got, want,
                    "seed {seed}, chunk_keys {chunk_keys}, parked {parked}: the rows differ from one list's"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_merge_of_a_cut_join_returns_the_rows_of_one_list() {
    // The RETURNING stream of a MERGE from the join's result: its rows are the same, at
    // a chunk of one key and at one chunk, and after a parked join step resumed.
    let query = format!(
        "{PROFILE}
         CREATE STATE TABLE snapshot (k STRING, visits BIGINT NOT NULL, top BIGINT, avg_n DOUBLE, PRIMARY KEY (k)) PARTITION BY k;
         CREATE VIEW joined AS SELECT c.k, c.visits, t.top, s.avg_n FROM core c
           LEFT JOIN top_pages t ON t.k = c.k LEFT JOIN session_average s ON s.k = c.k;
         CREATE VIEW applied AS MERGE INTO snapshot AS target USING joined AS source ON target.k = source.k
           WHEN MATCHED THEN UPDATE SET visits = source.visits, top = source.top, avg_n = source.avg_n
           WHEN NOT MATCHED THEN INSERT (k, visits, top, avg_n) VALUES (source.k, source.visits, source.top, source.avg_n)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         CREATE TABLE updates (k STRING, action STRING, visits BIGINT)
           WITH ('connector' = 'kafka', 'topic' = 'u', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
         INSERT INTO updates SELECT r.source.k, r.action, r.new.visits FROM applied r;"
    );
    for chunk_keys in [1, 3, 1000] {
        for seed in 0..3u64 {
            for parked in [false, true] {
                let (mut whole, mut staged) = pair(&query, "updates", chunk_keys).await;
                let (want, want_fields) = run_traced(&mut whole, &script(seed, false));
                let (got, got_fields) = run_traced(&mut staged, &script(seed, parked));
                if !parked {
                    assert_fields_equal_main(
                        &got_fields,
                        &want_fields,
                        &format!("seed {seed}, chunk_keys {chunk_keys}"),
                    );
                }
                assert!(!want.is_empty(), "the script writes rows");
                assert_eq!(got, want, "seed {seed}, chunk_keys {chunk_keys}, parked {parked}");
            }
        }
    }
}

#[tokio::test]
async fn a_step_with_nothing_due_asks_no_stage_for_work() {
    // Rows leave the first stage for a GROUP BY after a session window; the watermark has
    // not moved since the last step, so the step is empty: no operator of any stage is
    // asked for work (one list asks none).
    let (_, mut staged) = pair(
        "CREATE VIEW sessions AS SELECT k, v, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, v, w;
         INSERT INTO out SELECT k, SUM(c) FROM sessions GROUP BY k;",
        "out",
        1000,
    )
    .await;
    assert!(staged.stage_total() > 1);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut seen = i64::MIN;
    let rows = vec![("a".to_string(), 1, D0), ("b".to_string(), 2, D0 + MIN)];
    staged.process(source_rows(&rows, &mut seen), &mut store).unwrap();
    let unasked = staged.take_calls_total();
    let mut step = staged.advance(D0 + 5 * MIN, &mut store).unwrap();
    while step.chunk().unwrap().is_some() {}
    let before = staged.take_calls_total();
    assert!(before > unasked, "a step with work due asks operators for it");
    let mut step = staged.advance(D0 + 5 * MIN, &mut store).unwrap();
    assert!(step.chunk().unwrap().is_none());
    let mut step = staged.advance(D0, &mut store).unwrap();
    assert!(step.chunk().unwrap().is_none());
    assert_eq!(staged.take_calls_total(), before, "no operator was asked for work");
}

#[tokio::test]
async fn a_window_over_a_window_on_another_key_runs_in_stages_as_in_one_list() {
    // The second window closes by its own clock, often before the first closes anything:
    // the stage before it must send it the watermark's rises (main split the batch at the
    // second window's close). A stage that sends rises does not merge its closes (the plan
    // turns it off where it is built), so there are no held closes to flush before one.
    staged_equals_whole(
        "CREATE VIEW tens AS SELECT k, v, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, v, w;
         CREATE VIEW hrs AS SELECT k, TUMBLE(INTERVAL '60' MINUTE) AS w2, SUM(n) AS m FROM tens GROUP BY k, w2;
         INSERT INTO out SELECT k, SUM(m) FROM hrs GROUP BY k;",
        "out",
        3,
    )
    .await;
}

#[tokio::test]
async fn a_calendar_group_by_after_the_source_stage_is_made_due_mid_batch_as_in_one_list() {
    // The source stage holds no window, so it sends no rises: its rows carry their stamps and
    // the GROUP BY reads them. Rows hours apart cross midnight in the middle of batches, so
    // the keys' "today" counts are due at stamps inside a batch. (A calendar GROUP BY after
    // a window is refused: see `a_calendar_group_by_after_a_window_is_refused`.)
    let query =
        "INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) FROM events GROUP BY k;";
    for chunk_keys in [1, 3, 1000] {
        for seed in 0..4u64 {
            for parked in [false, true] {
                let (mut whole, mut staged) = pair(query, "out", chunk_keys).await;
                assert!(staged.stage_total() > 1);
                let want = run(&mut whole, &script_with(seed, false, 150 * MIN));
                let got = run(&mut staged, &script_with(seed, parked, 150 * MIN));
                assert!(!want.is_empty(), "the script writes rows");
                assert_eq!(got, want, "seed {seed}, chunk_keys {chunk_keys}, parked {parked}");
            }
        }
    }
}

#[tokio::test]
async fn sessions_unnested_into_a_group_by_window_run_in_stages_as_in_one_list() {
    // The window column reaches the GROUP BY through a projection and an UNNEST, which
    // lineage (not names) follows: the sending of every rise of the watermark is off, and
    // the closes are merged as in one list.
    staged_equals_whole(
        "CREATE VIEW sessions AS SELECT k, v, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, v, w;
         CREATE VIEW expanded AS SELECT k, w, UNNEST(make_array(c, c + 1)) AS x FROM sessions;
         INSERT INTO outw SELECT w, SUM(x) FROM expanded GROUP BY w;",
        "outw",
        3,
    )
    .await;
}

#[tokio::test]
async fn a_group_by_of_windows_that_closes_with_its_window_has_no_rise_sent() {
    // With the sending off, a stage whose windows hold only such operators sends nothing
    // between its own advances; with a calendar or a window of another key after it, it does.
    let (_, quiet) = pair(
        "CREATE VIEW hours AS SELECT k, TUMBLE(INTERVAL '1' HOUR) AS w, COUNT(*) AS c FROM events GROUP BY k, w;
         INSERT INTO outw SELECT w, SUM(c) FROM hours GROUP BY w;",
        "outw",
        1000,
    )
    .await;
    assert!(
        !quiet.stage_ref().time_driven_after(),
        "closes merge: no rise needs sending"
    );
    let (_, busy) = pair(
        "CREATE VIEW tens AS SELECT k, v, TUMBLE(INTERVAL '10' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, v, w;
         CREATE VIEW hrs AS SELECT k, TUMBLE(INTERVAL '60' MINUTE) AS w2, SUM(n) AS m FROM tens GROUP BY k, w2;
         INSERT INTO out SELECT k, SUM(m) FROM hrs GROUP BY k;",
        "out",
        1000,
    )
    .await;
    assert!(
        busy.time_driven_stages()[1],
        "a second window of another key is time-driven"
    );
}

#[tokio::test]
async fn a_step_below_the_watermark_a_later_stage_holds_changes_nothing() {
    // Rows raise the watermark in the stage that buffers them, not in the empty first
    // stage; a step to a lower watermark must be a no-op as in one list, and rows with no
    // stamps that follow are judged at the higher one (the late window stays closed).
    let query =
        "CREATE VIEW hours AS SELECT k, TUMBLE(INTERVAL '1' HOUR) AS w, COUNT(*) AS c FROM events GROUP BY k, w;
         INSERT INTO outw SELECT w, SUM(c) FROM hours GROUP BY w;";
    for chunk_keys in [1, 1000] {
        let (mut whole, mut staged) = pair(query, "outw", chunk_keys).await;
        let at = |minutes: i64| D0 + minutes * MIN;
        let acts = vec![
            Act::Rows(vec![
                ("a".into(), 1, at(5)),
                ("b".into(), 1, at(70)),
                ("a".into(), 1, at(200)),
            ]),
            Act::Advance(at(10)),
            // A row of the hour that closed long ago, with no stamp: judged at the held watermark.
            Act::Bare(vec![("a".into(), 1, at(20))]),
            Act::Advance(at(500)),
        ];
        let want = run(&mut whole, &acts);
        let got = run(&mut staged, &acts);
        assert_eq!(got, want, "chunk_keys {chunk_keys}");
        assert_eq!(staged.late_rows(), whole.late_rows(), "the late row is dropped in both");
    }
}

#[tokio::test]
async fn a_calendar_group_by_after_a_window_is_refused() {
    let script = format!(
        "{TABLES}CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, w;
         INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(w.end AS DATE) = EVENT_DATE()) FROM sessions GROUP BY k;"
    );
    let job = crate::plan(&script).await.unwrap();
    let plan = crate::pipeline::branches(&job.inserts[0].plan).unwrap().remove(0);
    let Err(err) = Pipeline::build(&job.context.state(), &job, &plan, &job.tables["out"]) else {
        panic!("a calendar GROUP BY after a window was accepted");
    };
    assert!(format!("{err:#}").to_lowercase().contains("event"), "{err:#}");
}

#[tokio::test]
async fn a_join_step_below_the_watermark_a_window_lane_holds_changes_nothing() {
    // The key of the first side is a window's aggregate behind a filter, so its step takes its
    // closes in timer order; the lane's first stage holds no window, yet its watermark must be the one the
    // window stage has (rows raise it), or the step lowers the window's.
    let query = "CREATE VIEW sessions AS SELECT k, v, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, v, w;
         CREATE VIEW by_count AS SELECT c, COUNT(*) AS n FROM sessions WHERE c > 0 GROUP BY c;
         CREATE VIEW other AS SELECT v AS c, COUNT(*) AS m FROM events GROUP BY v;
         CREATE TABLE outj (c BIGINT, n BIGINT, m BIGINT, PRIMARY KEY (c) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'oj', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
         INSERT INTO outj SELECT a.c, a.n, o.m FROM by_count a LEFT JOIN other o ON o.c = a.c;";
    for chunk_keys in [1, 1000] {
        let (mut whole, mut staged) = pair(query, "outj", chunk_keys).await;
        let at = |minutes: i64| D0 + minutes * MIN;
        let acts = vec![
            Act::Rows(vec![
                ("a".into(), 1, at(5)),
                ("b".into(), 1, at(70)),
                ("a".into(), 2, at(200)),
            ]),
            Act::Advance(at(10)),
            Act::Bare(vec![("a".into(), 1, at(20))]),
            Act::Advance(at(500)),
        ];
        let (want, want_fields) = run_traced(&mut whole, &acts);
        let (got, got_fields) = run_traced(&mut staged, &acts);
        assert_fields_equal_main(&got_fields, &want_fields, &format!("chunk_keys {chunk_keys}"));
        assert_eq!(got, want, "chunk_keys {chunk_keys}");
    }
}

#[tokio::test]
async fn a_window_after_a_group_by_is_refused() {
    // A window needs the rows' event time, which a GROUP BY's output does not carry, so a
    // GROUP BY before a window is refused: no stage before a window reads the watermark
    // mid-batch except a stage that holds a calendar GROUP BY, which no window follows.
    let script = format!(
        "{TABLES}CREATE VIEW per AS SELECT k, COUNT(*) AS c FROM events GROUP BY k;
         CREATE VIEW late AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, SUM(c) AS s FROM per GROUP BY k, w;
         INSERT INTO out SELECT k, SUM(s) FROM late GROUP BY k;"
    );
    let refused = match crate::plan(&script).await {
        Err(_) => true,
        Ok(job) => {
            let plan = crate::pipeline::branches(&job.inserts[0].plan).unwrap().remove(0);
            Pipeline::build(&job.context.state(), &job, &plan, &job.tables["out"]).is_err()
        }
    };
    assert!(refused, "a window after a GROUP BY was accepted");
}

#[tokio::test]
async fn rows_dropped_before_the_window_do_not_raise_the_stages_before_it() {
    // A stage before the window cannot tell which rows a later stage drops: main's single
    // field is raised only by the rows that reach the window, and every stage must hold it.
    let query = "CREATE STATE TABLE kv (k STRING, n BIGINT NOT NULL, PRIMARY KEY (k)) PARTITION BY k;
         CREATE VIEW applied AS MERGE INTO kv AS target USING events AS source ON target.k = source.k
           WHEN MATCHED THEN UPDATE SET n = target.n + 1
           WHEN NOT MATCHED THEN INSERT (k, n) VALUES (source.k, 1)
           RETURNING source AS source, old AS old, new AS new, action AS action;
         CREATE VIEW kept AS SELECT r.source.k AS k, r.source.v AS v, r.source.ts AS ts FROM applied r WHERE r.source.v < 3;
         CREATE VIEW sessions AS SELECT k, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM kept GROUP BY k, w;
         INSERT INTO out SELECT k, SUM(c) FROM sessions GROUP BY k;";
    for chunk_keys in [1, 1000] {
        for seed in 0..6u64 {
            let (mut whole, mut staged) = pair(query, "out", chunk_keys).await;
            assert!(staged.stage_total() > 2, "the window is in a stage after the MERGE's");
            let (want, want_fields) = run_traced(&mut whole, &script(seed, false));
            let (got, got_fields) = run_traced(&mut staged, &script(seed, false));
            assert_fields_equal_main(
                &got_fields,
                &want_fields,
                &format!("seed {seed}, chunk_keys {chunk_keys}"),
            );
            assert_eq!(got, want, "seed {seed}, chunk_keys {chunk_keys}");
        }
    }
}

/// A join stage takes its sides' changes one message at a time, in whichever order they
/// arrive, and writes what it has: a side not heard from is NULL.
#[tokio::test]
async fn one_side_s_message_alone_is_joined_without_the_other() {
    let script = |not_null: &str, select: &str| {
        format!(
            "{TABLES}
             CREATE TABLE totals (k STRING, n BIGINT, s BIGINT{not_null}, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 't', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
             CREATE VIEW l AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
             CREATE VIEW r AS SELECT k, SUM(v) AS s FROM events GROUP BY k;
             INSERT INTO totals SELECT {select};"
        )
    };
    // The query, what the join writes after the first of the two messages when that is
    // the left side's, and when it is the right side's. A key whose first combined result
    // in a run is not in the result is written as a delete (shown with "-").
    for (not_null, select, left_alone, right_alone) in [
        (
            "",
            "l.k, l.n, r.s FROM l LEFT JOIN r ON r.k = l.k",
            Some("a|1|NULL"),
            Some("-a|NULL|5"),
        ),
        (
            " NOT NULL",
            "l.k, l.n, r.s FROM l INNER JOIN r ON r.k = l.k",
            Some("-a|1|NULL"),
            Some("-a|NULL|5"),
        ),
        (
            " NOT NULL",
            "l.k, l.n, COALESCE(r.s, 0) FROM l LEFT JOIN r ON r.k = l.k",
            Some("a|1|0"),
            Some("-a|NULL|5"),
        ),
    ] {
        for order in [[0, 1], [1, 0]] {
            let script = script(not_null, select);
            let job = crate::plan(&script).await.unwrap();
            let insert = &job.inserts[0];
            let mut pipeline =
                Pipeline::build_single(&job.context.state(), &job, &insert.plan, &job.tables["totals"]).unwrap();
            pipeline.set_insert("0.0".to_string());
            let dir = tempfile::tempdir().unwrap();
            let mut store = StateStore::open(dir.path()).unwrap();
            let rows = vec![("a".to_string(), 5, MIN)];
            let out: Vec<Vec<String>> = order
                .iter()
                .map(|&side| {
                    pipeline
                        .receive_side(side, Msg::Rows(source_rows(&rows, &mut i64::MIN.clone())), &mut store)
                        .unwrap();
                    text(pipeline.join_after_sides(&mut store).unwrap())
                })
                .collect();
            let first = match order {
                [0, 1] => left_alone,
                _ => right_alone,
            };
            assert_eq!(out[0], first.into_iter().collect::<Vec<_>>(), "{select}, {order:?}");
            assert_eq!(out[1], ["a|1|5"], "{select}, {order:?}");
        }
    }
}

/// Each row as text, its columns joined by '|'; a deleted key's row starts with "-".
fn text(changes: Vec<Changes>) -> Vec<String> {
    let mut out = Vec::new();
    for Changes { batch, deleted } in changes {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| datafusion::arrow::compute::cast(c, &DataType::Utf8).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let values: Vec<&str> = columns
                .iter()
                .map(|c| {
                    let c = c.as_any().downcast_ref::<StringArray>().unwrap();
                    if c.is_null(row) { "NULL" } else { c.value(row) }
                })
                .collect();
            let deleted = deleted.as_ref().is_some_and(|d| d.value(row));
            out.push(format!("{}{}", if deleted { "-" } else { "" }, values.join("|")));
        }
    }
    out
}
