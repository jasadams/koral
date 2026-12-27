//! A GROUP BY over changes against a fresh computation from the input: keys changing,
//! moving between groups and leaving, groups emptying and refilling, restarts, and crashes
//! replayed from the last checkpoint.

use super::tests::Random;
use super::*;
use datafusion::arrow::array::{StringArray, TimestampMillisecondArray};
use datafusion::arrow::datatypes::{Field, TimeUnit};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use std::collections::BTreeMap;

const EVENTS: &str = "
    CREATE TABLE events (k STRING NOT NULL, v BIGINT, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
      WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
";

/// One input row: its key, value and time.
type Event = (String, Option<i64>, i64);

fn batch(events: &[Event]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        Field::new("v", DataType::Int64, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
    ]));
    let keys = StringArray::from(events.iter().map(|e| e.0.as_str()).collect::<Vec<_>>());
    RecordBatch::try_new(
        schema,
        vec![
            datafusion::arrow::compute::cast(&keys, &DataType::Utf8View).unwrap(),
            Arc::new(Int64Array::from(events.iter().map(|e| e.1).collect::<Vec<_>>())),
            Arc::new(TimestampMillisecondArray::from(
                events.iter().map(|e| e.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// The rows of `batch` as text, its first column apart.
fn text(batch: &RecordBatch) -> Vec<(String, String)> {
    let options = FormatOptions::default().with_null("NULL");
    let columns: Vec<_> = batch
        .columns()
        .iter()
        .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
        .collect();
    (0..batch.num_rows())
        .map(|r| {
            let rest = columns[1..].iter().map(|c| c.value(r).to_string());
            (columns[0].value(r).to_string(), rest.collect::<Vec<_>>().join(" | "))
        })
        .collect()
}

/// A pipeline over a state directory, and the result it has written there.
struct Run {
    query: String,
    dir: tempfile::TempDir,
    cache: usize,
    running: Option<(Pipeline, StateStore)>,
    seen: i64,
    /// The result: each group's row, as the sink would hold it.
    result: BTreeMap<String, String>,
}

impl Run {
    async fn new(query: &str, cache: usize) -> Run {
        let mut run = Run {
            query: query.to_string(),
            dir: tempfile::tempdir().unwrap(),
            cache,
            running: None,
            seen: i64::MIN,
            result: BTreeMap::new(),
        };
        run.start().await;
        run
    }

    async fn start(&mut self) {
        self.running = None;
        let job = crate::plan(&format!("{EVENTS}{}", self.query)).await.unwrap();
        let insert = &job.inserts[0];
        let plan = crate::pipeline::branches(&insert.plan).unwrap().remove(0);
        let mut pipeline =
            Pipeline::build_single(&job.context.state(), &job, &plan, &job.tables[&insert.sink]).unwrap();
        pipeline.set_insert("0.0".to_string());
        pipeline.set_group_cache(self.cache);
        let store = StateStore::open(self.dir.path()).unwrap();
        pipeline.restore(&store).unwrap();
        self.running = Some((pipeline, store));
    }

    fn process(&mut self, events: &[Event]) {
        let (pipeline, store) = self.running.as_mut().unwrap();
        let mut before = Vec::new();
        for event in events {
            before.push(self.seen);
            self.seen = self.seen.max(event.2);
        }
        let rows = Rows {
            batch: batch(events),
            times: Some(Int64Array::from(events.iter().map(|e| e.2).collect::<Vec<_>>())),
            watermarks: Some(Int64Array::from(before)),
            judged: None,
            keys: None,
        };
        for changes in pipeline.process(rows, store).unwrap() {
            for (r, (key, row)) in text(&changes.batch).into_iter().enumerate() {
                if changes.deleted.as_ref().is_some_and(|d| d.value(r)) {
                    self.result.remove(&key);
                } else {
                    self.result.insert(key, row);
                }
            }
        }
    }

    fn checkpoint(&mut self) {
        let (pipeline, store) = self.running.as_mut().unwrap();
        let meta = pipeline.snapshot(store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }

    /// The tables of the GROUP BY over changes: its groups, and what it keeps beside them.
    fn stored_rows(&self) -> usize {
        self.stored_groups() + self.stored_in("values") + self.stored_in("members")
    }

    fn over_table(&self) -> String {
        let (pipeline, _) = self.running.as_ref().unwrap();
        let over = pipeline
            .stage_ref()
            .ops
            .iter()
            .position(|op| matches!(op, Op::Group(g) if g.reads_changes()))
            .expect("a GROUP BY over changes");
        pipeline.group_table(over)
    }

    fn stored_groups(&self) -> usize {
        let (_, store) = self.running.as_ref().unwrap();
        store.scan(&self.over_table()).unwrap().len()
    }

    /// The rows of the ranged table `kind`.
    fn stored_in(&self, kind: &str) -> usize {
        let (_, store) = self.running.as_ref().unwrap();
        let table = format!("{}/{kind}", self.over_table());
        let rows = store.cursor_ranged(&table, &[], None).unwrap();
        rows.map(Result::unwrap).count()
    }
}

/// What DataFusion makes of all of `events` at once, with `over` reading a table `per` of
/// each key's latest value.
async fn fresh(events: &[Event], over: &str) -> BTreeMap<String, String> {
    let context = SessionContext::new();
    let all = batch(events);
    let table = MemTable::try_new(all.schema(), vec![vec![all]]).unwrap();
    context.register_table("events", Arc::new(table)).unwrap();
    let sql = over.replace(
        "FROM per",
        "FROM (SELECT k, last_value(v ORDER BY ts) AS v FROM events GROUP BY k) AS per",
    );
    let batches = context.sql(&sql).await.unwrap().collect().await.unwrap();
    batches.iter().flat_map(text).collect()
}

/// A job: each key's latest value, then `over` on that.
fn job(columns: &str, over: &str) -> String {
    format!(
        "CREATE TABLE out ({columns}, PRIMARY KEY (g) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'o', 'format' = 'json', 'properties.bootstrap.servers' = 'x');
         CREATE VIEW per AS SELECT k, LAST_VALUE(v ORDER BY ts) AS v FROM events GROUP BY k;
         INSERT INTO out {over};"
    )
}

/// A key, `pad` bytes longer than its number.
fn key(number: u64, pad: usize) -> String {
    format!("key{}{number}", "-".repeat(pad))
}

/// Batches of events over `keys` keys: values that put a key in another group, leave it
/// out (a multiple of seven), or are NULL.
fn events(random: &mut Random, keys: u64, pad: usize, now: &mut i64) -> Vec<Event> {
    (0..1 + random.below(40))
        .map(|_| {
            *now += 1;
            let value = match random.below(10) {
                0 => None,
                1 => Some(7 * random.below(5) as i64),
                _ => Some(random.below(60) as i64 - 20),
            };
            (key(random.below(keys), pad), value, *now)
        })
        .collect()
}

/// Run `over` on random changes, with checkpoints, restarts and crashes, comparing the
/// result with a fresh computation as it goes; then take every key out of the result and
/// see that nothing is left stored, and bring them back.
async fn matches_fresh(columns: &str, over: &str) {
    // The long keys make a group's members pass what it holds itself, and the longest
    // are cut where they are keys of the store.
    for (seed, keys, pad, cache) in [
        (1u64, 5u64, 0, 1_000_000),
        (2, 30, 0, 3),
        (3, 200, 0, 8),
        (4, 12, 0, 1),
        (5, 60, 600, 2),
        (6, 12, 33_000, 1_000_000),
    ] {
        let mut random = Random(seed);
        let mut run = Run::new(&job(columns, over), cache).await;
        let mut now = 0;
        let mut input: Vec<Event> = Vec::new();
        // What was fed since the last checkpoint, which a crash replays.
        let mut since = 0;
        for step in 0..120 {
            let more = events(&mut random, keys, pad, &mut now);
            run.process(&more);
            input.extend(more);
            match random.below(8) {
                0 | 1 => {
                    run.checkpoint();
                    since = input.len();
                }
                2 => {
                    run.checkpoint();
                    since = input.len();
                    run.start().await;
                }
                // A crash: what was not checkpointed is lost, and read again.
                3 => {
                    run.start().await;
                    let lost = input[since..].to_vec();
                    run.process(&lost);
                }
                _ => {}
            }
            if step % 10 == 9 {
                assert_eq!(run.result, fresh(&input, over).await, "seed {seed}, step {step}");
            }
        }
        let gone: Vec<Event> = (0..keys)
            .map(|k| {
                now += 1;
                (key(k, pad), Some(0), now)
            })
            .collect();
        run.process(&gone);
        input.extend(gone);
        run.checkpoint();
        assert_eq!(run.result, BTreeMap::new(), "seed {seed}: every group emptied");
        assert_eq!(
            run.stored_rows(),
            0,
            "seed {seed}: nothing is stored for an emptied group"
        );
        run.start().await;
        for _ in 0..10 {
            let more = events(&mut random, keys, pad, &mut now);
            run.process(&more);
            input.extend(more);
        }
        run.checkpoint();
        assert_eq!(run.result, fresh(&input, over).await, "seed {seed}: refilled");
    }
}

#[tokio::test]
async fn totals_match_a_fresh_computation() {
    matches_fresh(
        "g BIGINT, c BIGINT, cv BIGINT, s BIGINT, a DOUBLE, fs DOUBLE, fa DOUBLE, ds DECIMAL(22, 2), da DECIMAL(16, 6),
         cf BIGINT",
        "SELECT v % 4 AS g, COUNT(*) AS c, COUNT(v) AS cv, SUM(v) AS s, AVG(v) AS a, SUM(CAST(v AS DOUBLE) / 4) AS fs,
                AVG(CAST(v AS DOUBLE) / 4) AS fa, SUM(CAST(v AS DECIMAL(12, 2)) * 1) AS ds,
                AVG(CAST(v AS DECIMAL(12, 2)) * 1) AS da, COUNT(*) FILTER (WHERE v > 3) AS cf
           FROM per WHERE v IS NULL OR v % 7 <> 0 GROUP BY v % 4",
    )
    .await;
}

#[tokio::test]
async fn extremes_match_a_fresh_computation() {
    matches_fresh(
        "g BIGINT, lo BIGINT, hi BIGINT, lk STRING, hk STRING, lf DOUBLE, hf DOUBLE, long_lo STRING, long_hi STRING,
         c BIGINT, some BIGINT",
        // The long strings share their first 1,200 bytes.
        "SELECT v % 3 AS g, MIN(v), MAX(v), MIN(k), MAX(k), MIN(CAST(v AS DOUBLE) / 4), MAX(CAST(v AS DOUBLE) / 4),
                MIN(REPEAT('x', 1200) || CAST(v AS VARCHAR)), MAX(REPEAT('x', 1200) || CAST(v AS VARCHAR)), COUNT(*),
                MIN(v) FILTER (WHERE v > 3)
           FROM per WHERE v IS NULL OR v % 7 <> 0 GROUP BY v % 3",
    )
    .await;
}

#[tokio::test]
async fn members_match_a_fresh_computation() {
    matches_fresh(
        "g BIGINT, d BIGINT, names STRING, c BIGINT, s DOUBLE, lo BIGINT",
        "SELECT v % 3 AS g, COUNT(DISTINCT v), STRING_AGG(k, ',' ORDER BY k), COUNT(*),
                SUM(CAST(v AS DOUBLE) / 4), MIN(v)
           FROM per WHERE v IS NULL OR v % 7 <> 0 GROUP BY v % 3",
    )
    .await;
}

/// Values of very different sizes that cancel, NaN and the infinities leave no trace once
/// their keys have left: the sum is the exact sum of the values there now.
#[tokio::test]
async fn a_float_sum_holds_no_trace_of_what_left() {
    let value = "CASE v WHEN 1 THEN 1e300 WHEN 2 THEN -1e300 WHEN 3 THEN 1.0 WHEN 4 THEN 1e-300
                        WHEN 5 THEN CAST('NaN' AS DOUBLE) WHEN 6 THEN CAST('Infinity' AS DOUBLE)
                        WHEN 8 THEN CAST('-Infinity' AS DOUBLE) WHEN 9 THEN 0.1 END";
    let query = job(
        "g BIGINT, s DOUBLE, a DOUBLE",
        &format!("SELECT v * 0 AS g, SUM({value}), AVG({value}) FROM per WHERE v <> 0 GROUP BY v * 0"),
    );
    let mut run = Run::new(&query, 1_000_000).await;
    let mut now = 0;
    let mut set = |run: &mut Run, key: &str, v: i64| {
        now += 1;
        run.process(&[(key.to_string(), Some(v), now)]);
        run.checkpoint();
        run.result.get("0").cloned()
    };
    let row = |s: &str, a: &str| Some(format!("{s} | {a}"));
    assert_eq!(set(&mut run, "a", 1), row("1e300", "1e300"));
    assert_eq!(set(&mut run, "b", 3), row("1e300", "5e299"));
    assert_eq!(set(&mut run, "c", 2), row("1.0", "0.3333333333333333"));
    assert_eq!(set(&mut run, "d", 5), row("NaN", "NaN"));
    assert_eq!(set(&mut run, "e", 6), row("NaN", "NaN"));
    assert_eq!(set(&mut run, "d", 0), row("inf", "inf"));
    assert_eq!(set(&mut run, "f", 8), row("NaN", "NaN"));
    assert_eq!(set(&mut run, "e", 0), row("-inf", "-inf"));
    assert_eq!(set(&mut run, "f", 0), row("1.0", "0.3333333333333333"));
    run.start().await;
    assert_eq!(set(&mut run, "a", 4), row("-1e300", "-3.3333333333333335e299"));
    assert_eq!(set(&mut run, "c", 0), row("1.0", "0.5"));
    assert_eq!(set(&mut run, "b", 0), row("1e-300", "1e-300"));
    assert_eq!(set(&mut run, "a", 9), row("0.1", "0.1"));
    assert_eq!(set(&mut run, "a", 0), None);
}

/// MIN and MAX of floats order NaN of either sign, the infinities and the two zeros as
/// evaluating a group from its members does, which is what every group did before.
#[tokio::test]
async fn float_extremes_are_those_of_the_members() {
    let value = "CASE v WHEN 1 THEN CAST('NaN' AS DOUBLE) WHEN 2 THEN CAST('-NaN' AS DOUBLE)
                        WHEN 3 THEN CAST('-0.0' AS DOUBLE) WHEN 4 THEN CAST('0.0' AS DOUBLE)
                        WHEN 5 THEN CAST('Infinity' AS DOUBLE) WHEN 6 THEN CAST('-Infinity' AS DOUBLE)
                        WHEN 8 THEN -1.5 WHEN 9 THEN 1.5 END";
    let over = |extra: &str| {
        format!("SELECT v % 2 AS g, MIN({value}) AS lo, MAX({value}) AS hi{extra} FROM per GROUP BY v % 2")
    };
    let indexed = job("g BIGINT, lo DOUBLE, hi DOUBLE", &over(""));
    // COUNT(DISTINCT ...) has its groups evaluated from their members.
    let members = job(
        "g BIGINT, lo DOUBLE, hi DOUBLE, d BIGINT",
        &over(", COUNT(DISTINCT k) AS d"),
    );
    for seed in 1..30u64 {
        let mut random = Random(seed);
        let mut with_index = Run::new(&indexed, 1_000_000).await;
        let mut with_members = Run::new(&members, 1_000_000).await;
        for now in 0..300 {
            let event = [(format!("key{}", random.below(6)), Some(random.below(10) as i64), now)];
            with_index.process(&event);
            with_members.process(&event);
            if random.below(10) == 0 {
                with_index.checkpoint();
            }
            let expected: BTreeMap<String, String> = with_members
                .result
                .iter()
                .map(|(g, row)| (g.clone(), row.rsplit_once(" | ").unwrap().0.to_string()))
                .collect();
            assert_eq!(with_index.result, expected, "seed {seed}, row {now}");
        }
    }
}

/// A group that outgrows what it holds keeps a row per member until it empties, its
/// members still in their keys' order, and then starts small again.
#[tokio::test]
async fn a_large_group_keeps_its_members_as_rows_until_it_empties() {
    let query = job(
        "g BIGINT, names STRING, c BIGINT",
        "SELECT v * 0 AS g, STRING_AGG(k, ',') AS names, COUNT(DISTINCT k) AS c FROM per WHERE v > 0 GROUP BY v * 0",
    );
    let mut run = Run::new(&query, 1_000_000).await;
    let mut now = 0;
    let mut set = |run: &mut Run, numbers: &[u64], v: i64| {
        let events: Vec<Event> = numbers
            .iter()
            .map(|&n| {
                now += 1;
                (format!("{n:03}{}", "-".repeat(400)), Some(v), now)
            })
            .collect();
        run.process(&events);
        run.checkpoint();
    };
    let expected = |numbers: &[u64]| {
        let mut numbers = numbers.to_vec();
        numbers.sort_unstable();
        let names: Vec<String> = numbers.iter().map(|n| format!("{n:03}{}", "-".repeat(400))).collect();
        Some(format!("{} | {}", names.join(","), numbers.len()))
    };
    set(&mut run, &[5, 3, 1], 1);
    assert_eq!(run.stored_in("members"), 0, "a small group holds its members");
    assert_eq!(run.result.get("0").cloned(), expected(&[5, 3, 1]));

    let many: Vec<u64> = (0..100).map(|i| (i * 37) % 100).collect();
    set(&mut run, &many, 1);
    assert_eq!(run.stored_in("members"), 100, "a large group's members are rows");
    assert_eq!(run.result.get("0").cloned(), expected(&many));

    run.start().await;
    let gone: Vec<u64> = (2..100).collect();
    set(&mut run, &gone, 0);
    assert_eq!(run.stored_in("members"), 2, "it stays as rows");
    assert_eq!(run.result.get("0").cloned(), expected(&[0, 1]));

    set(&mut run, &[0, 1], 0);
    assert_eq!(run.result, BTreeMap::new());
    assert_eq!(run.stored_rows(), 0);

    set(&mut run, &[7, 2], 1);
    assert_eq!(run.stored_in("members"), 0, "it starts small again");
    assert_eq!(run.result.get("0").cloned(), expected(&[7, 2]));
}

/// Keys too long for a store key, alike as far as one holds them, keep their own order as
/// rows (a group holds no member that long).
#[tokio::test]
async fn long_keys_that_start_alike_keep_their_order() {
    let query = job(
        "g BIGINT, list STRING, first STRING, c BIGINT",
        "SELECT v * 0 AS g, STRING_AGG(SUBSTR(k, 33001, 2), ',') AS list, FIRST_VALUE(SUBSTR(k, 33001, 2) ORDER BY v) AS first,
                COUNT(DISTINCT k) AS c FROM per GROUP BY v * 0",
    );
    let mut run = Run::new(&query, 1_000_000).await;
    let long = "a".repeat(33_000);
    // Several times what is sorted at a time, of very different sizes, added in no order:
    // a key too large for a pass is followed, in the store's order, by smaller ones.
    let numbers: Vec<String> = (0..48).map(|i| format!("{:02}", (i * 29) % 48)).collect();
    let key = |n: &str| {
        let size = if n.parse::<u32>().unwrap() % 3 == 0 { 30_000 } else { 10 };
        format!("{long}{n}{}", "b".repeat(size))
    };
    for (now, n) in numbers.iter().enumerate() {
        run.process(&[(key(n), Some(1), now as i64)]);
        assert_eq!(
            run.stored_in("members"),
            now + 1,
            "each long member is past what a group holds"
        );
    }
    run.checkpoint();
    run.process(&[("Z".to_string(), Some(1), 48), ("b".to_string(), Some(1), 49)]);
    let mut sorted = numbers.clone();
    sorted.sort();
    // The short keys, each shorter than the part cut off, list nothing of themselves.
    let row = |first: &str| format!(",{}, | {first} | {}", sorted.join(","), sorted.len() + 2);
    assert_eq!(run.result["0"], row(""));
    // A changing member stays where it was.
    run.process(&[(key("00"), Some(2), 50)]);
    assert_eq!(run.result["0"], row(""));
}

/// The extremes of values too long for a store key, alike as far as one holds them, as
/// each in turn stops being the extreme.
#[tokio::test]
async fn long_values_that_start_alike_give_their_extremes() {
    let long = "a".repeat(33_000);
    let query = job(
        "g BIGINT, lo STRING, hi STRING",
        "SELECT v * 0 AS g, SUBSTR(MIN(k), 33001) AS lo, SUBSTR(MAX(k), 33001) AS hi FROM per WHERE v > 0 GROUP BY v * 0",
    );
    let mut run = Run::new(&query, 1_000_000).await;
    let numbers = [5, 2, 7, 0, 6, 1, 4, 3];
    for (now, n) in numbers.into_iter().enumerate() {
        run.process(&[(format!("{long}{n}"), Some(1), now as i64)]);
        run.checkpoint();
    }
    let mut held: std::collections::BTreeSet<u64> = numbers.into_iter().collect();
    for (now, n) in [0, 7, 3, 1, 6, 2, 5].into_iter().enumerate() {
        run.process(&[(format!("{long}{n}"), Some(0), 8 + now as i64)]);
        run.checkpoint();
        held.remove(&n);
        let expected = format!("{} | {}", held.first().unwrap(), held.last().unwrap());
        assert_eq!(run.result["0"], expected, "after {n} left");
    }
}

/// A GROUP BY over changes on a constant whose aggregates read no column: nothing of the
/// rows below is needed, so what passes between the two GROUP BYs has no columns. Each way
/// a group is kept, emptied by a WHERE, filled again and restarted.
#[tokio::test]
async fn a_group_by_a_constant_reads_no_column_of_the_changes() {
    for (columns, aggregates, two, three) in [
        ("g STRING, n BIGINT", "COUNT(*) AS n", "2", "3"),
        (
            "g STRING, lo BIGINT, hi BIGINT",
            "MIN(7) AS lo, MAX(7) AS hi",
            "7 | 7",
            "7 | 7",
        ),
        ("g STRING, x STRING", "STRING_AGG('x', ',') AS x", "x,x", "x,x,x"),
    ] {
        for filter in ["", "WHERE v > 0"] {
            let over = format!("SELECT 'all' AS g, {aggregates} FROM per {filter} GROUP BY 1");
            let mut run = Run::new(&job(columns, &over), 1_000_000).await;
            let mut now = 0;
            let mut set = |run: &mut Run, rows: &[(&str, i64)]| {
                let events: Vec<Event> = rows
                    .iter()
                    .map(|&(k, v)| {
                        now += 1;
                        (k.to_string(), Some(v), now)
                    })
                    .collect();
                run.process(&events);
                run.checkpoint();
                run.result.get("all").cloned()
            };
            assert_eq!(set(&mut run, &[("a", 1), ("b", 2)]).as_deref(), Some(two), "{over}");
            // A key that changes and stays, and one more.
            assert_eq!(set(&mut run, &[("a", 3), ("c", 4)]).as_deref(), Some(three), "{over}");
            run.start().await;
            assert_eq!(set(&mut run, &[("b", 5)]).as_deref(), Some(three), "{over}");
            if !filter.is_empty() {
                assert_eq!(set(&mut run, &[("a", 0), ("b", 0), ("c", 0)]), None, "{over}");
                assert_eq!(run.stored_rows(), 0, "{over}");
                run.start().await;
                assert_eq!(set(&mut run, &[("b", 1), ("c", 1)]).as_deref(), Some(two), "{over}");
            }
        }
    }
}

/// Only a job with a GROUP BY over changes is refused the state of the version before.
#[tokio::test]
async fn only_state_over_changes_is_refused_in_the_earlier_format() {
    let query = job("g BIGINT, c BIGINT", "SELECT v AS g, COUNT(*) FROM per GROUP BY v");
    let mut run = Run::new(&query, 1_000_000).await;
    run.process(&[("a".to_string(), Some(1), 1)]);
    let (pipeline, store) = run.running.as_mut().unwrap();
    let meta = pipeline.snapshot(store).unwrap();
    let formats: Vec<(String, String)> = meta
        .iter()
        .filter(|(key, _)| key.ends_with("/format"))
        .map(|(key, value)| (key.clone(), String::from_utf8(value.clone()).unwrap()))
        .collect();
    assert_eq!(
        formats.iter().map(|(_, f)| f.as_str()).collect::<Vec<_>>(),
        ["5", "6"],
        "the GROUP BY keeps its format, the one over changes has its own"
    );
    // As the earlier version stored both.
    let earlier: Vec<_> = meta
        .into_iter()
        .map(|(key, value)| match key.ends_with("/format") {
            true => (key, b"5".to_vec()),
            false => (key, value),
        })
        .collect();
    store.checkpoint(&Default::default(), &earlier).unwrap();
    let error = pipeline.restore(store).unwrap_err().to_string();
    assert!(error.contains("needs a new state directory"), "{error}");
}
