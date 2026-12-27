//! A key worked out from `random()`, `uuid()` or the event time gives the same totals at
//! one instance and at four (KOR-103).
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, config, create_topic, produce_json, topic};
use koral::kafka::{Client, StartOffset};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

const DAY: i64 = 86_400_000;
const DAY0: i64 = 1_796_860_800_000;
const ROWS: usize = 30_000;
const KEYS: usize = 3_000;

const RANDOM: &str = "CAST(floor(random() * 3) AS BIGINT)";
const UUID: &str = "SUBSTR(uuid(), 1, 1)";

/// The last row of each key of a keyed sink's topic (a record with no value deletes it).
async fn last_rows(client: &Client, topic: &str) -> BTreeMap<String, Value> {
    client.partitions(topic, true).await.unwrap();
    let end = client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap();
    let (mut out, mut offset) = (BTreeMap::new(), 0);
    while offset < end {
        let fetched = client
            .fetch(topic, 0, offset, 1 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        for record in fetched.records {
            let key = String::from_utf8(record.key.unwrap().to_vec()).unwrap();
            match record.value {
                Some(bytes) => out.insert(key, serde_json::from_slice(&bytes).unwrap()),
                None => out.remove(&key),
            };
        }
    }
    out
}

/// `ROWS` events of `KEYS` keys (each key ten times), at ten times over three days, in
/// order.
async fn input(client: &Client) -> String {
    let input = topic("volatile");
    create_topic(&input, 1).await;
    let rows: Vec<Value> = (0..ROWS)
        .map(|i| {
            let ts = DAY0 + (i / KEYS) as i64 * (DAY / 4);
            json!({"k": format!("k{}", i % KEYS), "ts": crate::kafka::iso(ts)})
        })
        .collect();
    for chunk in rows.chunks(5_000) {
        produce_json(client, &input, chunk).await;
    }
    input
}

/// Run `queries` over `input` into an upsert sink of `columns` at `cores`, and return the
/// last row of each of its keys.
async fn run(client: &Client, input: &str, columns: &str, queries: &str, cores: usize) -> BTreeMap<String, Value> {
    let output = topic("volatile-out");
    create_topic(&output, 1).await;
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
           WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE out ({columns}) WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
           'properties.bootstrap.servers' = '{b}');
         {queries}",
        b = broker()
    );
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path(), 100);
    settings.cores = cores;
    let job = koral::plan(&script).await.unwrap_or_else(|e| panic!("planning: {e:#}"));
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    tokio::time::timeout(Duration::from_secs(60), koral::run(job, &settings, stopped))
        .await
        .expect("bounded job should finish")
        .unwrap_or_else(|e| panic!("at {cores} cores: {e:#}"));
    last_rows(client, &output).await
}

fn total(rows: &BTreeMap<String, Value>, column: &str) -> i64 {
    rows.values().map(|row| row[column].as_i64().unwrap_or(0)).sum()
}

async fn group_by(key: &str, key_type: &str) {
    let client = Client::new(&broker());
    let input = input(&client).await;
    for cores in [1, 4] {
        let rows = run(
            &client,
            &input,
            &format!("b {key_type}, n BIGINT, PRIMARY KEY (b) NOT ENFORCED"),
            &format!("INSERT INTO out SELECT {key} AS b, COUNT(*) FROM events GROUP BY 1;"),
            cores,
        )
        .await;
        assert_eq!(total(&rows, "n"), ROWS as i64, "rows counted at {cores} cores");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_keyed_by_random_counts_every_row() {
    group_by(RANDOM, "BIGINT").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_keyed_by_uuid_counts_every_row() {
    group_by(UUID, "STRING").await;
}

async fn join(key: &str, key_type: &str) {
    let client = Client::new(&broker());
    let input = input(&client).await;
    for cores in [1, 4] {
        let rows = run(
            &client,
            &input,
            &format!("b {key_type}, n BIGINT, m BIGINT, PRIMARY KEY (b) NOT ENFORCED"),
            &format!(
                "CREATE VIEW x AS SELECT {key} AS b, COUNT(*) AS n FROM events GROUP BY 1;
                 CREATE VIEW y AS SELECT {key} AS b, COUNT(*) AS m FROM events GROUP BY 1;
                 INSERT INTO out SELECT x.b, x.n, y.m FROM x LEFT JOIN y ON y.b = x.b;"
            ),
            cores,
        )
        .await;
        assert_eq!(total(&rows, "n"), ROWS as i64, "left rows counted at {cores} cores");
        assert_eq!(total(&rows, "m"), ROWS as i64, "right rows counted at {cores} cores");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_join_keyed_by_random_counts_every_row() {
    join(RANDOM, "BIGINT").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_join_keyed_by_uuid_counts_every_row() {
    join(UUID, "STRING").await;
}

/// Every upstream row counts ten events once the input is read, so a group of `keys`
/// upstream rows sums to `10 * keys` whichever rows it holds. A row taken from a group it
/// was not in breaks that.
async fn group_by_over_changes(key: &str, key_type: &str) {
    let client = Client::new(&broker());
    let input = input(&client).await;
    for cores in [1, 4] {
        let rows = run(
            &client,
            &input,
            &format!("b {key_type}, keys BIGINT, n BIGINT, PRIMARY KEY (b) NOT ENFORCED"),
            &format!(
                "CREATE VIEW x AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;
                 INSERT INTO out SELECT {key} AS b, COUNT(*), SUM(n) FROM x GROUP BY 1;"
            ),
            cores,
        )
        .await;
        assert_eq!(total(&rows, "keys"), KEYS as i64, "keys counted at {cores} cores");
        assert_eq!(total(&rows, "n"), ROWS as i64, "rows counted at {cores} cores");
        for (b, row) in &rows {
            assert_eq!(
                row["n"].as_i64().unwrap(),
                10 * row["keys"].as_i64().unwrap(),
                "group {b} at {cores} cores"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_over_changes_keyed_by_random_keeps_each_group_right() {
    group_by_over_changes(RANDOM, "BIGINT").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_over_changes_keyed_by_uuid_keeps_each_group_right() {
    group_by_over_changes(UUID, "STRING").await;
}

async fn same_at_one_and_four(columns: &str, queries: &str, expected: &[&str]) {
    let client = Client::new(&broker());
    let input = input(&client).await;
    let one = run(&client, &input, columns, queries, 1).await;
    for column in expected {
        assert_eq!(total(&one, column), ROWS as i64, "{column} at 1 core");
    }
    let four = run(&client, &input, columns, queries, 4).await;
    assert_eq!(four, one);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_event_date_gives_the_same_rows_at_one_instance_and_at_four() {
    same_at_one_and_four(
        "b STRING, n BIGINT, PRIMARY KEY (b) NOT ENFORCED",
        "INSERT INTO out SELECT CAST(EVENT_DATE() AS STRING) AS b, COUNT(*) FROM events GROUP BY 1;",
        &["n"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_event_timestamp_gives_the_same_rows_at_one_instance_and_at_four() {
    same_at_one_and_four(
        "b STRING, n BIGINT, PRIMARY KEY (b) NOT ENFORCED",
        "INSERT INTO out SELECT CAST(EVENT_TIMESTAMP() AS STRING) AS b, COUNT(*) FROM events GROUP BY 1;",
        &["n"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_join_keyed_by_event_date_gives_the_same_rows_at_one_instance_and_at_four() {
    same_at_one_and_four(
        "b STRING, n BIGINT, m BIGINT, PRIMARY KEY (b) NOT ENFORCED",
        "CREATE VIEW x AS SELECT CAST(EVENT_DATE() AS STRING) AS b, COUNT(*) AS n FROM events GROUP BY 1;
         CREATE VIEW y AS SELECT CAST(EVENT_DATE() AS STRING) AS b, COUNT(*) AS m FROM events GROUP BY 1;
         INSERT INTO out SELECT x.b, x.n, y.m FROM x LEFT JOIN y ON y.b = x.b;",
        &["n", "m"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_join_keyed_by_event_timestamp_gives_the_same_rows_at_one_instance_and_at_four() {
    same_at_one_and_four(
        "b STRING, n BIGINT, m BIGINT, PRIMARY KEY (b) NOT ENFORCED",
        "CREATE VIEW x AS SELECT CAST(EVENT_TIMESTAMP() AS STRING) AS b, COUNT(*) AS n FROM events GROUP BY 1;
         CREATE VIEW y AS SELECT CAST(EVENT_TIMESTAMP() AS STRING) AS b, COUNT(*) AS m FROM events GROUP BY 1;
         INSERT INTO out SELECT x.b, x.n, y.m FROM x LEFT JOIN y ON y.b = x.b;",
        &["n", "m"],
    )
    .await;
}

/// `x` is each key's count of events: it changes as they are read, so a GROUP BY over it
/// takes each row away and adds its replacement.
const X: &str = "CREATE VIEW x AS SELECT k, COUNT(*) AS n FROM events GROUP BY k;";

/// Whatever stands between `x` and the GROUP BY by a random key, and however often its rows
/// change, each row is counted once, in the group it was last drawn into.
async fn over(views: &str, from: &str, keys: usize, rows_counted: usize) {
    let client = Client::new(&broker());
    let input = input(&client).await;
    for cores in [1, 4] {
        let rows = run(
            &client,
            &input,
            "b BIGINT, keys BIGINT, n BIGINT, PRIMARY KEY (b) NOT ENFORCED",
            &format!("{X} {views} INSERT INTO out SELECT {RANDOM} AS b, COUNT(*), SUM(n) FROM {from} GROUP BY 1;"),
            cores,
        )
        .await;
        assert_eq!(total(&rows, "keys"), keys as i64, "keys counted at {cores} cores");
        assert_eq!(total(&rows, "n"), rows_counted as i64, "rows counted at {cores} cores");
        for (b, row) in &rows {
            assert_eq!(
                row["n"].as_i64().unwrap(),
                10 * row["keys"].as_i64().unwrap(),
                "group {b} at {cores} cores"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_random_key_over_changes_follows_a_having_that_removes_and_returns_rows() {
    // Every key leaves the result at its fifth event and returns at its sixth.
    over(
        "CREATE VIEW y AS SELECT k, COUNT(*) AS n FROM events GROUP BY k HAVING COUNT(*) <> 5;",
        "y",
        KEYS,
        ROWS,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_random_key_over_changes_drops_the_rows_that_leave_for_good() {
    // Every key leaves the result at its eighth event: nothing is left in any group.
    over(
        "CREATE VIEW y AS SELECT k, COUNT(*) AS n FROM events GROUP BY k HAVING COUNT(*) < 8;",
        "y",
        0,
        0,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_random_key_over_changes_follows_a_views_projection() {
    over("CREATE VIEW y AS SELECT k, n * 1 AS n FROM x;", "y", KEYS, ROWS).await;
}

/// A random key over a GROUP BY by a random key: both keep what they drew.
#[tokio::test(flavor = "multi_thread")]
async fn random_keys_one_over_another_count_every_row() {
    let client = Client::new(&broker());
    let input = input(&client).await;
    for cores in [1, 4] {
        let rows = run(
            &client,
            &input,
            "c BIGINT, n BIGINT, PRIMARY KEY (c) NOT ENFORCED",
            &format!(
                "{X} CREATE VIEW y AS SELECT {RANDOM} AS b, SUM(n) AS n FROM x GROUP BY 1;
                 INSERT INTO out SELECT {RANDOM} AS c, SUM(n) FROM y GROUP BY 1;"
            ),
            cores,
        )
        .await;
        assert_eq!(total(&rows, "n"), ROWS as i64, "rows counted at {cores} cores");
    }
}

/// One group per upstream key, so what an aggregate draws for its one row must be all the
/// group holds: a value taken away that was never added would take it out of range.
#[tokio::test(flavor = "multi_thread")]
async fn aggregates_that_call_random_or_uuid_take_away_what_they_added() {
    let client = Client::new(&broker());
    let input = input(&client).await;
    let value = "CAST(floor(random() * 1000) AS BIGINT)";
    for cores in [1, 4] {
        // Totals: every aggregate takes a row away.
        let rows = run(
            &client,
            &input,
            "k STRING, c BIGINT, f BIGINT, s BIGINT, m STRING, PRIMARY KEY (k) NOT ENFORCED",
            &format!(
                "{X} INSERT INTO out SELECT k, COUNT(*), COUNT(*) FILTER (WHERE random() < 0.5),
                   SUM({value}), MAX(uuid()) FROM x GROUP BY k;"
            ),
            cores,
        )
        .await;
        assert_eq!(rows.len(), KEYS, "keys at {cores} cores");
        for row in rows.values() {
            assert_eq!(row["c"], 1, "{row} at {cores} cores");
            assert!((0..=1).contains(&row["f"].as_i64().unwrap()), "{row} at {cores} cores");
            assert!(
                (0..1000).contains(&row["s"].as_i64().unwrap()),
                "{row} at {cores} cores"
            );
            assert_eq!(row["m"].as_str().unwrap().len(), 36, "{row} at {cores} cores");
        }
        // Members: each group is evaluated again from the rows it keeps.
        let rows = run(
            &client,
            &input,
            "k STRING, s STRING, f BIGINT, PRIMARY KEY (k) NOT ENFORCED",
            &format!(
                "{X} INSERT INTO out SELECT k, STRING_AGG(CAST({value} AS STRING), ','),
                   FIRST_VALUE(n ORDER BY random()) FROM x GROUP BY k;"
            ),
            cores,
        )
        .await;
        assert_eq!(rows.len(), KEYS, "keys at {cores} cores");
        for row in rows.values() {
            let s: i64 = row["s"].as_str().unwrap().parse().unwrap_or_else(|_| panic!("{row}"));
            assert!((0..1000).contains(&s), "{row} at {cores} cores");
            assert_eq!(row["f"], 10, "{row} at {cores} cores");
        }
    }
}

/// A `WHERE` on a changing row is judged on each new row alone, and the group counts the
/// row only while the last one passed.
#[tokio::test(flavor = "multi_thread")]
async fn a_random_condition_on_changing_rows_counts_each_row_once_at_most() {
    let client = Client::new(&broker());
    let input = input(&client).await;
    for cores in [1, 4] {
        let rows = run(
            &client,
            &input,
            "k STRING, c BIGINT, PRIMARY KEY (k) NOT ENFORCED",
            &format!("{X} INSERT INTO out SELECT k, COUNT(*) FROM x WHERE random() < 0.5 GROUP BY k;"),
            cores,
        )
        .await;
        assert!(
            !rows.is_empty() && rows.len() < KEYS,
            "{} keys at {cores} cores",
            rows.len()
        );
        for row in rows.values() {
            assert_eq!(row["c"], 1, "{row} at {cores} cores");
        }
    }
}

/// Windows that all close in one step, more than a chunk of them, into a GROUP BY by a
/// random key at four instances.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_of_more_than_a_chunk_of_rows_into_a_random_key_counts_every_row() {
    const WINDOWS: usize = 25_000;
    let client = Client::new(&broker());
    let input = topic("volatile");
    create_topic(&input, 1).await;
    let rows: Vec<Value> = (0..WINDOWS)
        .map(|i| json!({"k": format!("k{i}"), "ts": crate::kafka::iso(DAY0)}))
        .collect();
    for chunk in rows.chunks(5_000) {
        produce_json(&client, &input, chunk).await;
    }
    for cores in [1, 4] {
        let rows = run(
            &client,
            &input,
            "b BIGINT, n BIGINT, PRIMARY KEY (b) NOT ENFORCED",
            &format!(
                "CREATE VIEW w AS SELECT k, TUMBLE(INTERVAL '1' MINUTE) AS w, COUNT(*) AS n FROM events GROUP BY k, w;
                 INSERT INTO out SELECT {RANDOM} AS b, COUNT(*) FROM w GROUP BY 1;"
            ),
            cores,
        )
        .await;
        assert_eq!(total(&rows, "n"), WINDOWS as i64, "windows counted at {cores} cores");
    }
}

/// Set while the job is to fail at its next checkpoint, after it has written what the
/// checkpoint would have covered.
static FAIL_AT_COMMIT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn fail_at_commit(point: &str) -> anyhow::Result<()> {
    if point == "commit" && FAIL_AT_COMMIT.load(std::sync::atomic::Ordering::SeqCst) {
        anyhow::bail!("the test stops the job here");
    }
    Ok(())
}

/// A job that fails between two changes of its rows, with rows written that no checkpoint
/// holds, draws again for what it reads again, and its totals come out right.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_between_two_changes_keeps_each_group_right() {
    use std::sync::atomic::Ordering;
    let client = Client::new(&broker());
    let events = |from: usize, to: usize| -> Vec<Value> {
        (from..to)
            .flat_map(|round| {
                (0..KEYS).map(move |k| json!({"k": format!("k{k}"), "ts": crate::kafka::iso(DAY0 + round as i64)}))
            })
            .collect()
    };
    for (cores, key, key_type) in [(1, RANDOM, "BIGINT"), (4, RANDOM, "BIGINT"), (4, "uuid()", "STRING")] {
        let (input, output) = (topic("volatile"), topic("volatile-out"));
        create_topic(&input, 1).await;
        create_topic(&output, 1).await;
        let script = |bounded: &str| {
            format!(
                "CREATE TABLE events (k STRING NOT NULL, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts)
                   WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                         'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
                 CREATE TABLE out (b {key_type}, keys BIGINT, n BIGINT, PRIMARY KEY (b) NOT ENFORCED)
                   WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                         'properties.bootstrap.servers' = '{b}');
                 {X} INSERT INTO out SELECT {key} AS b, COUNT(*), SUM(n) FROM x GROUP BY 1;",
                b = broker()
            )
        };
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config(dir.path(), 100);
        settings.cores = cores;
        settings.hook = Some(fail_at_commit);
        for chunk in events(0, 3).chunks(3_000) {
            produce_json(&client, &input, chunk).await;
        }
        let job = koral::plan(&script("")).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let running_settings = settings.clone();
        let running = tokio::spawn(async move { koral::run(job, &running_settings, stopped).await });
        // Every key counted, with its first three events, and a checkpoint of them.
        let started = std::time::Instant::now();
        while total(&last_rows(&client, &output).await, "n") != 3 * KEYS as i64 {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "the first rows never arrived"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        FAIL_AT_COMMIT.store(true, Ordering::SeqCst);
        for chunk in events(3, 7).chunks(3_000) {
            produce_json(&client, &input, chunk).await;
        }
        tokio::time::timeout(Duration::from_secs(30), running)
            .await
            .expect("the job fails")
            .unwrap()
            .expect_err("the job fails at its checkpoint");
        FAIL_AT_COMMIT.store(false, Ordering::SeqCst);
        for chunk in events(7, 10).chunks(3_000) {
            produce_json(&client, &input, chunk).await;
        }
        let job = koral::plan(&script(", 'scan.bounded.mode' = 'latest-offset'"))
            .await
            .unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        tokio::time::timeout(Duration::from_secs(60), koral::run(job, &settings, stopped))
            .await
            .expect("bounded job should finish")
            .unwrap();
        let rows = last_rows(&client, &output).await;
        assert_eq!(
            total(&rows, "keys"),
            KEYS as i64,
            "keys counted at {cores} cores, {key}"
        );
        assert_eq!(total(&rows, "n"), ROWS as i64, "rows counted at {cores} cores, {key}");
        for (b, row) in &rows {
            assert_eq!(
                row["n"].as_i64().unwrap(),
                10 * row["keys"].as_i64().unwrap(),
                "group {b} at {cores} cores, {key}"
            );
        }
    }
}

async fn built(queries: &str, columns: &str) -> koral::pipeline::Pipeline {
    let script = format!(
        "{}
         CREATE TABLE out ({columns}) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         {queries}",
        crate::windows::SOURCE
    );
    crate::windows::pipeline(&script).await.unwrap()
}

/// Rows with no key value, as an earlier version of Koral queued them, are not given a new
/// one by an instance that was chosen by the old.
#[tokio::test]
async fn a_row_without_its_random_key_stops_an_instance_that_shares_the_keys() {
    for queries in [
        format!("INSERT INTO out SELECT {RANDOM} AS b, COUNT(*) FROM events GROUP BY 1;"),
        "INSERT INTO out SELECT CAST(floor(random() * 3) AS BIGINT) + v AS b, COUNT(*) FROM events GROUP BY 1;"
            .to_string(),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut store = koral::state::StateStore::open(dir.path()).unwrap();
        let mut pipeline = built(&queries, "b BIGINT, n BIGINT, PRIMARY KEY (b) NOT ENFORCED").await;
        let input = || crate::windows::rows(&[("a", 1, 0)]);
        // The one instance of a job at one core draws it here, as before.
        pipeline.process(input(), &mut store).unwrap();
        pipeline.set_instance(0, 4);
        let error = pipeline.process(input(), &mut store).unwrap_err().to_string();
        assert!(error.contains("needs a new state directory"), "{error}");
    }
}

/// State of a GROUP BY over changes by a random key, stored before the drawn values were
/// kept, is refused with the reason.
#[tokio::test]
async fn old_state_of_a_random_key_over_changes_is_refused_with_the_reason() {
    let queries = format!("{X} INSERT INTO out SELECT {RANDOM} AS b, COUNT(*), SUM(n) FROM x GROUP BY 1;");
    let columns = "b BIGINT, keys BIGINT, n BIGINT, PRIMARY KEY (b) NOT ENFORCED";
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = built(&queries, columns).await;
        let mut store = koral::state::StateStore::open(dir.path()).unwrap();
        pipeline
            .process(crate::windows::rows(&[("a", 1, 0)]), &mut store)
            .unwrap();
        let mut meta = pipeline.snapshot(&mut store).unwrap();
        // As an earlier version stored the definition.
        let mut marked = 0;
        for (key, value) in &mut meta {
            if key.ends_with("/definition") {
                let text = String::from_utf8(value.clone()).unwrap();
                marked += text.matches("\nrandom values kept with the rows below").count();
                *value = text
                    .replace("\nrandom values kept with the rows below", "")
                    .into_bytes();
            }
        }
        assert_eq!(marked, 1, "one GROUP BY over changes keeps drawn values");
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let store = koral::state::StateStore::open(dir.path()).unwrap();
    let error = built(&queries, columns).await.restore(&store).unwrap_err().to_string();
    assert!(
        error.contains("random() or uuid()") && error.contains("needs a new state directory"),
        "{error}"
    );
}
