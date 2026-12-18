//! A pipeline cut into stages gives the rows of the same pipeline in one list, whatever
//! the chunk size, with a step parked and checkpointed after every chunk or not.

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

struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

/// What a script does to a pipeline.
enum Act {
    /// An input batch of source rows, each with the watermark the rows before it set.
    Rows(Vec<(String, i64, i64)>),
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
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut out = Vec::new();
    let mut seen = i64::MIN;
    for act in acts {
        match act {
            Act::Rows(rows) => {
                let rows = source_rows(rows, &mut seen);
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
    }
    out
}

/// Random batches of events over a few keys, with some rows behind the watermark, and a
/// step after most batches.
fn script(seed: u64, parked: bool) -> Vec<Act> {
    let mut rng = Random(seed);
    let mut acts = Vec::new();
    let mut now = D0;
    for batch in 0..14 {
        let mut rows = Vec::new();
        for _ in 0..(5 + rng.below(25)) {
            now += rng.below(9 * MIN as u64) as i64;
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
    let (mut whole, _) = Pipeline::build_whole(&state, &job, &plan, &job.tables[sink]).unwrap();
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
                assert_eq!(staged.stages(), stages, "the pipeline is cut into {stages} stages");
                let acts = script(seed, parked);
                // The rows in one list never park; the staged one is compared with them.
                let reference = script(seed, false);
                let want = run(&mut whole, &reference);
                let got = run(&mut staged, &acts);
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
async fn a_step_that_runs_as_one_batch_runs_stage_by_stage_as_in_one_list() {
    // The key is a window's aggregate, behind a filter: the step is one batch.
    let (whole, _) = pair(
        "CREATE VIEW sessions AS SELECT k, v, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, v, w;
         INSERT INTO outc SELECT c, COUNT(*) FROM sessions WHERE c > 1 GROUP BY c;",
        "outc",
        2,
    )
    .await;
    assert!(whole.unchunked_reason().is_some(), "the step is one batch");
    staged_equals_whole(
        "CREATE VIEW sessions AS SELECT k, v, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS c FROM events GROUP BY k, v, w;
         INSERT INTO outc SELECT c, COUNT(*) FROM sessions WHERE c > 1 GROUP BY c;",
        "outc",
        3,
    )
    .await;
}
