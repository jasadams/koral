//! Calendar maintenance: rolling time ranges in a continuously updated GROUP BY, kept
//! current as event time passes, including for keys with no new events (no broker).

use crate::windows::{MIN, SOURCE, advance, pipeline, rows, text};
use koral::state::StateStore;

const HOUR: i64 = 60 * MIN;
const DAY: i64 = 24 * HOUR;
/// 2026-12-10 00:00 UTC.
const D0: i64 = 1_796_860_800_000;

fn days() -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, total BIGINT, today BIGINT, week BIGINT, week_sum BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, COUNT(*),
             COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()),
             COUNT(*) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '6' DAY AND EVENT_DATE()),
             SUM(v) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '6' DAY AND EVENT_DATE())
           FROM events GROUP BY k;"
    )
}

#[tokio::test]
async fn day_ranges_age_for_keys_with_no_new_events() {
    let mut pipeline = pipeline(&days()).await.unwrap();
    pipeline.set_mini_batch_enabled(true);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline
        .process(
            rows(&[("a", 1, D0 + HOUR), ("a", 2, D0 + 2 * HOUR), ("b", 5, D0 + 3 * HOUR)]),
            &mut store,
        )
        .unwrap();
    assert_eq!(text(&out), ["a|2|2|2|3", "b|1|1|1|5"]);
    // Nothing changes before midnight.
    assert!(advance(&mut pipeline, D0 + 20 * HOUR, &mut store).is_empty());
    // Past midnight, without any new event: "today" falls to 0 for both. Keys due at the
    // same time come out in key group order, b's before a's.
    assert_eq!(
        advance(&mut pipeline, D0 + DAY + 5 * HOUR, &mut store),
        ["b|1|0|1|5", "a|2|0|2|3"]
    );
    // A week on, the week is empty too: COUNT is 0, SUM of no rows is NULL.
    assert_eq!(
        advance(&mut pipeline, D0 + 7 * DAY, &mut store),
        ["b|1|0|0|NULL", "a|2|0|0|NULL"]
    );
    // The lifetime total stays; a new event counts in its own day.
    let out = pipeline.process(rows(&[("a", 10, D0 + 8 * DAY)]), &mut store).unwrap();
    assert_eq!(text(&out), ["a|3|1|1|10"]);
}

#[tokio::test]
async fn scheduled_changes_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut pipeline = pipeline(&days()).await.unwrap();
        pipeline.set_group_cache(0);
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[("a", 1, D0 + HOUR)]), &mut store).unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    }
    let mut store = StateStore::open(dir.path()).unwrap();
    let mut pipeline = pipeline(&days()).await.unwrap();
    pipeline.restore(&store).unwrap();
    assert_eq!(advance(&mut pipeline, D0 + DAY, &mut store), ["a|1|0|1|1"]);
}

#[tokio::test]
async fn keys_out_of_memory_keep_their_scheduled_changes() {
    let mut pipeline = pipeline(&days()).await.unwrap();
    pipeline.set_group_cache(0);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let checkpoint = |pipeline: &mut koral::pipeline::Pipeline, store: &mut StateStore| {
        let meta = pipeline.snapshot(store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    };
    pipeline
        .process(rows(&[("a", 1, D0 + HOUR), ("b", 2, D0 + HOUR)]), &mut store)
        .unwrap();
    // Both leave memory; b comes back before its change, with its schedule.
    checkpoint(&mut pipeline, &mut store);
    pipeline.process(rows(&[("b", 3, D0 + 2 * HOUR)]), &mut store).unwrap();
    checkpoint(&mut pipeline, &mut store);
    // Each changes once at midnight: a read back for it, b with the schedule it kept.
    // Both are due at midnight, so they come out in key group order, b's before a's.
    assert_eq!(advance(&mut pipeline, D0 + DAY, &mut store), ["b|2|0|2|5", "a|1|0|1|1"]);
    checkpoint(&mut pipeline, &mut store);
    assert!(advance(&mut pipeline, D0 + DAY + HOUR, &mut store).is_empty());
}

/// A crash after a key is rescheduled but before the next checkpoint leaves the stored
/// due time, so the restart makes the change again and then sets the next one.
#[tokio::test]
async fn a_crash_after_a_reschedule_recovers_the_stored_due_time() {
    let dir = tempfile::tempdir().unwrap();
    let first = {
        let mut pipeline = pipeline(&days()).await.unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[("a", 1, D0 + HOUR)]), &mut store).unwrap();
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        // Rescheduled to the end of the week, and not saved.
        advance(&mut pipeline, D0 + DAY + HOUR, &mut store)
    };
    assert_eq!(first, ["a|1|0|1|1"]);
    let mut pipeline = pipeline(&days()).await.unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    pipeline.restore(&store).unwrap();
    assert_eq!(stored_changes(&store), 1);
    assert_eq!(advance(&mut pipeline, D0 + DAY + HOUR, &mut store), first);
    let meta = pipeline.snapshot(&mut store).unwrap();
    store.checkpoint(&Default::default(), &meta).unwrap();
    assert_eq!(advance(&mut pipeline, D0 + 8 * DAY, &mut store), ["a|1|0|0|NULL"]);
}

/// The scheduled changes the store holds, over every GROUP BY of the job.
fn stored_changes(store: &StateStore) -> usize {
    crate::timers(store, "0.0").len()
}

/// A change that comes due while its key is out of memory leaves the store's schedule
/// too, so the schedule holds only changes still to come.
#[tokio::test]
async fn changes_taken_for_keys_out_of_memory_leave_the_stored_schedule() {
    let mut pipeline = pipeline(&days()).await.unwrap();
    pipeline.set_group_cache(0);
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let checkpoint = |pipeline: &mut koral::pipeline::Pipeline, store: &mut StateStore| {
        let meta = pipeline.snapshot(store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
    };
    pipeline.process(rows(&[("a", 1, D0 + HOUR)]), &mut store).unwrap();
    checkpoint(&mut pipeline, &mut store);
    assert_eq!(stored_changes(&store), 1);
    // Today ends: the next change is when the week ends.
    advance(&mut pipeline, D0 + DAY + HOUR, &mut store);
    checkpoint(&mut pipeline, &mut store);
    assert_eq!(stored_changes(&store), 1);
    // The week ends: nothing is left to change.
    assert_eq!(advance(&mut pipeline, D0 + 8 * DAY, &mut store), ["a|1|0|0|NULL"]);
    checkpoint(&mut pipeline, &mut store);
    assert_eq!(stored_changes(&store), 0);
}

fn activity() -> String {
    format!(
        "{SOURCE}
         CREATE TABLE out (k STRING, last_seen TIMESTAMP(3), active BOOLEAN, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
         INSERT INTO out SELECT k, MAX(ts), MAX(ts) > EVENT_TIMESTAMP() - INTERVAL '30' MINUTE
           FROM events GROUP BY k HAVING MAX(ts) > EVENT_TIMESTAMP() - INTERVAL '1' HOUR;"
    )
}

/// Keys rescheduled again and again leave entries behind in the schedule; once those
/// are the majority it is rebuilt, and each key still changes exactly once.
#[tokio::test]
async fn a_schedule_rebuilt_keeps_each_change_once() {
    let mut pipeline = pipeline(&activity()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let keys: Vec<String> = (0..2000).map(|k| format!("k{k}")).collect();
    for minute in 0..3 {
        let batch: Vec<(&str, i64, i64)> = keys.iter().map(|k| (k.as_str(), 1, D0 + minute * MIN)).collect();
        pipeline.process(rows(&batch), &mut store).unwrap();
    }
    let out = advance(&mut pipeline, D0 + 45 * MIN, &mut store);
    assert_eq!(out.len(), keys.len());
    let distinct: std::collections::BTreeSet<&String> = out.iter().collect();
    assert_eq!(distinct.len(), keys.len());
    assert!(out.iter().all(|row| row.ends_with("|false")), "{:?}", &out[..3]);
}

#[tokio::test]
async fn conditions_on_results_flip_as_time_passes_and_having_deletes() {
    let mut pipeline = pipeline(&activity()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    let out = pipeline.process(rows(&[("a", 1, D0)]), &mut store).unwrap();
    assert_eq!(text(&out), ["a|2026-12-10T00:00:00|true"]);
    assert!(advance(&mut pipeline, D0 + 29 * MIN, &mut store).is_empty());
    // Thirty minutes after its last event, the key is no longer active...
    assert_eq!(
        advance(&mut pipeline, D0 + 45 * MIN, &mut store),
        ["a|2026-12-10T00:00:00|false"]
    );
    // ...and after an hour it leaves the result: the sink deletes it.
    assert_eq!(
        advance(&mut pipeline, D0 + 2 * HOUR, &mut store),
        ["-a|2026-12-10T00:00:00|false"]
    );
    assert!(advance(&mut pipeline, D0 + 3 * HOUR, &mut store).is_empty());
    // It comes back with its next event.
    let out = pipeline.process(rows(&[("a", 1, D0 + 4 * HOUR)]), &mut store).unwrap();
    assert_eq!(text(&out), ["a|2026-12-10T04:00:00|true"]);
}

#[tokio::test]
async fn a_late_event_counts_in_its_own_day_as_of_the_watermark() {
    let mut pipeline = pipeline(&days()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::open(dir.path()).unwrap();
    pipeline.process(rows(&[("a", 1, D0 + 2 * DAY)]), &mut store).unwrap();
    advance(&mut pipeline, D0 + 2 * DAY, &mut store);
    // An event two days behind the watermark: it counts in its own day (inside the
    // week), and the key is evaluated as of the watermark's day, not the event's.
    let mut late = rows(&[("a", 4, D0 + 10 * MIN)]);
    late.watermarks = Some(datafusion::arrow::array::Int64Array::from(vec![D0 + 2 * DAY]));
    let out = pipeline.process(late, &mut store).unwrap();
    assert_eq!(text(&out), ["a|2|1|2|5"]);
}

#[tokio::test]
async fn refuses_conditions_on_the_event_time_it_cannot_keep_current() {
    for (filter, reason) in [
        ("CAST(ts AS DATE) = EVENT_DATE() OR v > 1", "joined by AND"),
        ("NOT (CAST(ts AS DATE) = EVENT_DATE())", "may only be compared"),
        ("EXTRACT(DOW FROM EVENT_DATE()) = 1", "is not one"),
        ("CAST(ts AS DATE) > EVENT_DATE() - INTERVAL '1' MONTH", "is not one"),
        (
            "ts > EVENT_TIMESTAMP() - INTERVAL '1' MINUTE AND EVENT_DATE() = EVENT_DATE()",
            "with itself",
        ),
    ] {
        let script = format!(
            "{SOURCE}
             CREATE TABLE out (k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
             INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE {filter}) FROM events GROUP BY k;"
        );
        let err = pipeline(&script).await.err().map(|e| format!("{e:#}"));
        let err = err.unwrap_or_else(|| panic!("{filter} should be refused"));
        assert!(err.contains(reason), "{filter}: {err}");
    }
}

mod broker {
    use super::{DAY, HOUR, MIN};
    use crate::kafka::{broker, config, create_topic, timed, topic};
    use bytes::Bytes;
    use koral::kafka::{Client, Record, StartOffset};
    use std::collections::{BTreeMap, HashMap};
    use std::time::Duration;

    /// 2026-11-01 00:00 UTC.
    const START: i64 = 1_793_491_200_000;
    const LAG: i64 = HOUR;

    #[derive(Clone)]
    struct Event {
        k: String,
        v: i64,
        ts: i64,
    }

    /// Mostly in order over `span` from `from`, up to 50 minutes out of order (within
    /// the watermark's hour), and now and then an event days late.
    fn events(n: usize, from: i64, span: i64, seed: u64) -> Vec<Event> {
        let mut state = seed;
        let mut next = |m: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % m
        };
        (0..n)
            .map(|i| {
                let base = from + span * i as i64 / n as i64;
                let ts = if next(40) == 0 {
                    base - (1 + next(5) as i64) * DAY
                } else {
                    base - next(50) as i64 * MIN
                };
                Event {
                    k: format!("k{}", next(150)),
                    v: next(100) as i64,
                    ts,
                }
            })
            .collect()
    }

    #[derive(Debug, PartialEq)]
    struct Row {
        total: i64,
        today: i64,
        week: i64,
        week_sum: Option<i64>,
        last: i64,
        active: bool,
    }

    /// What the query means, evaluated directly: each key as of the later of its last
    /// trigger (an event's own time, or the watermark before it when it was behind) and
    /// the final watermark; present while its HAVING holds.
    fn model(events: &[Event], watermark: i64) -> BTreeMap<String, Row> {
        let mut by_key: BTreeMap<String, Vec<&Event>> = BTreeMap::new();
        let mut trigger: HashMap<String, i64> = HashMap::new();
        let mut mark = i64::MIN;
        for e in events {
            trigger.insert(e.k.clone(), e.ts.max(mark));
            mark = mark.max(e.ts - LAG);
            by_key.entry(e.k.clone()).or_default().push(e);
        }
        let day = |t: i64| t.div_euclid(DAY);
        let mut out = BTreeMap::new();
        for (k, es) in by_key {
            let t = trigger[&k].max(watermark);
            let last = es.iter().map(|e| e.ts).max().unwrap();
            if last <= t - 3 * DAY {
                continue;
            }
            let week: Vec<&&Event> = es
                .iter()
                .filter(|e| (day(t) - 6..=day(t)).contains(&day(e.ts)))
                .collect();
            out.insert(
                k,
                Row {
                    total: es.len() as i64,
                    today: es.iter().filter(|e| day(e.ts) == day(t)).count() as i64,
                    week: week.len() as i64,
                    week_sum: (!week.is_empty()).then(|| week.iter().map(|e| e.v).sum()),
                    last,
                    active: last > t - 30 * MIN,
                },
            );
        }
        out
    }

    fn job(input: &str, output: &str) -> String {
        let b = broker();
        format!(
            "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
                 WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
               WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset');
             CREATE TABLE out (k STRING, total BIGINT, today BIGINT, week BIGINT, week_sum BIGINT,
                 last_seen TIMESTAMP(3), active BOOLEAN, PRIMARY KEY (k) NOT ENFORCED)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
             INSERT INTO out SELECT k, COUNT(*),
                 COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()),
                 COUNT(*) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '6' DAY AND EVENT_DATE()),
                 SUM(v) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '6' DAY AND EVENT_DATE()),
                 MAX(ts), MAX(ts) > EVENT_TIMESTAMP() - INTERVAL '30' MINUTE
               FROM events GROUP BY k
               HAVING MAX(ts) > EVENT_TIMESTAMP() - INTERVAL '3' DAY;"
        )
    }

    async fn produce(client: &Client, topic: &str, events: &[Event]) {
        let records: Vec<Record> = events
            .iter()
            .map(|e| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(
                    serde_json::json!({"k": e.k, "v": e.v, "ts": e.ts}).to_string(),
                )),
            })
            .collect();
        for chunk in records.chunks(1000) {
            client.produce(topic, 0, chunk).await.unwrap();
        }
    }

    /// The sink's current table: the latest record per key, a key with no value being
    /// a deleted key. Checks keys stay in one partition.
    async fn table(client: &Client, topic: &str) -> BTreeMap<String, Row> {
        let mut latest: BTreeMap<String, Option<Row>> = BTreeMap::new();
        let mut partition_of: HashMap<String, i32> = HashMap::new();
        for p in 0..2 {
            let end = client.resolve_offset(topic, p, StartOffset::Latest).await.unwrap();
            let mut offset = 0;
            while offset < end {
                let fetched = client
                    .fetch(topic, p, offset, 8 << 20, Duration::from_millis(200))
                    .await
                    .unwrap();
                if let Some(next) = fetched.next_offset {
                    offset = next;
                }
                for r in fetched.records {
                    let key: serde_json::Value = serde_json::from_slice(r.key.as_ref().unwrap()).unwrap();
                    let k = key["k"].as_str().unwrap().to_string();
                    assert_eq!(
                        *partition_of.entry(k.clone()).or_insert(p),
                        p,
                        "{k} is in one partition"
                    );
                    let row = r.value.map(|v| {
                        let row: serde_json::Value = serde_json::from_slice(&v).unwrap();
                        let ts = |s: &str| {
                            let s = row[s].as_str().unwrap();
                            chrono_ms(s)
                        };
                        Row {
                            total: row["total"].as_i64().unwrap(),
                            today: row["today"].as_i64().unwrap(),
                            week: row["week"].as_i64().unwrap(),
                            week_sum: row["week_sum"].as_i64(),
                            last: ts("last_seen"),
                            active: row["active"].as_bool().unwrap(),
                        }
                    });
                    latest.insert(k, row);
                }
            }
        }
        latest.into_iter().filter_map(|(k, r)| r.map(|r| (k, r))).collect()
    }

    /// "2026-11-01T05:00:00.123" (JSON's form of a TIMESTAMP(3)) to milliseconds.
    fn chrono_ms(s: &str) -> i64 {
        let (date, time) = s.split_once('T').unwrap();
        let d: Vec<i64> = date.split('-').map(|p| p.parse().unwrap()).collect();
        let (hms, ms) = time.split_once('.').unwrap_or((time, "0"));
        let t: Vec<i64> = hms.split(':').map(|p| p.parse().unwrap()).collect();
        let ms: i64 = format!("{ms:0<3}")[..3].parse().unwrap();
        // Days from civil (Howard Hinnant's algorithm).
        let (y, m) = if d[1] <= 2 {
            (d[0] - 1, d[1] + 9)
        } else {
            (d[0], d[1] - 3)
        };
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let doy = (153 * m + 2) / 5 + d[2] - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        let days = era * 146097 + doe - 719468;
        days * DAY + t[0] * HOUR + t[1] * MIN + t[2] * 1000 + ms
    }

    async fn run_until(
        client: &Client,
        output: &str,
        expected: &BTreeMap<String, Row>,
        config: koral::JobConfig,
        input: &str,
        abort: bool,
    ) {
        let job = koral::plan(&job(input, output)).await.unwrap();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let running = tokio::spawn(async move { koral::run(job, &config, stopped).await });
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            let now = table(client, output).await;
            if abort && now != *expected {
                break;
            }
            if !abort && now == *expected {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "the sink did not reach the model");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if abort {
            running.abort();
            let _ = running.await;
        } else {
            stop.send(true).unwrap();
            running.await.unwrap().unwrap();
        }
    }

    /// Random keys over weeks of event time, out of order and sometimes days late, with
    /// a clean stop, a crash between checkpoints and a restart: the sink's table always
    /// ends equal to an independent evaluation of the query.
    #[tokio::test]
    async fn the_sink_matches_the_model_through_a_crash() {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("profiles"));
        create_topic(&output, 2).await;
        client.partitions(&input, true).await.unwrap();
        let first = events(3000, START, 20 * DAY, 3);
        let second = events(3000, START + 20 * DAY, 20 * DAY, 4);
        let all: Vec<Event> = first.iter().chain(&second).cloned().collect();
        let watermark = |es: &[Event]| es.iter().map(|e| e.ts).max().unwrap() - LAG;
        let dir = tempfile::tempdir().unwrap();

        produce(&client, &input, &first).await;
        let expected = model(&first, watermark(&first));
        assert!(expected.len() > 50, "{} keys present", expected.len());
        run_until(&client, &output, &expected, config(dir.path(), 300), &input, false).await;

        produce(&client, &input, &second).await;
        // Runs that never checkpoint, aborted once they have changed the sink.
        run_until(&client, &output, &expected, config(dir.path(), 3_600_000), &input, true).await;
        let expected = model(&all, watermark(&all));
        run_until(&client, &output, &expected, config(dir.path(), 300), &input, false).await;
    }

    /// Throughput, for the PR: `cargo test --release --test it calendar_throughput -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn calendar_throughput() {
        let client = Client::new(&broker());
        let (input, output) = (topic("events"), topic("profiles"));
        create_topic(&input, 8).await;
        let (n, keys) = (10_000_000usize, 100_000u64);
        let mut state = 7u64;
        let mut next = |m: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % m
        };
        for from in (0..n).step_by(20_000) {
            let end = (from + 20_000).min(n);
            let mut parts: Vec<Vec<Record>> = (0..8).map(|_| Vec::new()).collect();
            for i in from..end {
                let ts = START + 90 * DAY * i as i64 / n as i64 - next(30) as i64 * MIN;
                let key = next(keys);
                let v = next(100);
                let record = Record {
                    offset: 0,
                    timestamp: crate::now_ms(),
                    key: None,
                    value: Some(Bytes::from(format!(r#"{{"k":"k{key}","v":{v},"ts":{ts}}}"#))),
                };
                parts[i % 8].push(record);
            }
            for (p, records) in parts.into_iter().enumerate() {
                if !records.is_empty() {
                    client.produce(&input, p as i32, &records).await.unwrap();
                }
            }
        }
        let b = broker();
        let make_script = |input: &str, output: &str, bounded: bool| {
            let bounded = if bounded {
                ",\n                     'scan.bounded.mode' = 'latest-offset'"
            } else {
                ""
            };
            format!(
                "CREATE TABLE events (k STRING NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP(3) NOT NULL,
                     WATERMARK FOR ts AS ts - INTERVAL '1' HOUR)
                   WITH ('connector' = 'kafka', 'topic' = '{input}', 'format' = 'json',
                         'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset'{bounded});
                 CREATE TABLE out (k STRING, total BIGINT, d1 BIGINT, d7 BIGINT, d30 BIGINT, d90 BIGINT,
                     last_seen TIMESTAMP(3), active BOOLEAN, PRIMARY KEY (k) NOT ENFORCED)
                   WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
                 INSERT INTO out SELECT k, COUNT(*),
                     COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()),
                     COUNT(*) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '6' DAY AND EVENT_DATE()),
                     COUNT(*) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '29' DAY AND EVENT_DATE()),
                     COUNT(*) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '89' DAY AND EVENT_DATE()),
                     MAX(ts), MAX(ts) > EVENT_TIMESTAMP() - INTERVAL '30' MINUTE
                   FROM events GROUP BY k;"
            )
        };
        let script = make_script(&input, &output, true);
        let dir = tempfile::tempdir().unwrap();
        let job = koral::plan(&script).await.unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let settings = config(dir.path(), 10_000);
        let (report, timed) = timed(koral::run(job, &settings, stopped)).await;
        let report = report.unwrap();
        let busy = report.keyed_rows.len();
        let with_rows = report.keyed_rows.values().filter(|n| **n > 0).count();
        eprintln!(
            "calendar GROUP BY, 8 partitions, cores {}: {} events over {keys} keys and 90 days in {:?}: {:.0} events/s, CPU/wall {:.2} ({:?} CPU, {:?} wall), steady-state CPU/wall {:.2} (load average {:.1}), {} of {} keyed instances took rows, {} rows written, {} checkpoints",
            settings.cores,
            report.rows_read,
            timed.wall,
            report.rows_read as f64 / timed.wall.as_secs_f64(),
            timed.cores(),
            timed.cpu,
            timed.wall,
            timed.steady_cores(),
            timed.load,
            with_rows,
            busy,
            report.rows_written,
            report.checkpoints
        );
        // The benchmark reports its load average with the CPU line: on a shared machine
        // other sessions can take cores, so the line (min(cores, 8) / 2) is checked in the
        // comparison recorded in README, not asserted against a noisy machine.
        assert_eq!(
            with_rows, busy,
            "not every keyed instance took rows: {:?}",
            report.keyed_rows
        );

        // Measure the start-up scan of a populated calendar schedule: run an unbounded
        // calendar job over one day for every key (leaving a scheduled change at the
        // next midnight), stop it cleanly, then restart from that checkpoint.
        let (scan_input, scan_output) = (topic("events"), topic("profiles"));
        create_topic(&scan_input, 8).await;
        create_topic(&scan_output, 1).await;
        for from in (0..keys as usize).step_by(20_000) {
            let end = (from + 20_000).min(keys as usize);
            let mut parts: Vec<Vec<Record>> = (0..8).map(|_| Vec::new()).collect();
            for i in from..end {
                let record = Record {
                    offset: 0,
                    timestamp: crate::now_ms(),
                    key: None,
                    value: Some(Bytes::from(format!(
                        r#"{{"k":"k{i}","v":1,"ts":{}}}"#,
                        START + 5 * HOUR
                    ))),
                };
                parts[i % 8].push(record);
            }
            for (p, records) in parts.into_iter().enumerate() {
                if !records.is_empty() {
                    client.produce(&scan_input, p as i32, &records).await.unwrap();
                }
            }
        }
        let scan_script = make_script(&scan_input, &scan_output, false);
        let scan_dir = tempfile::tempdir().unwrap();
        let scan_job = koral::plan(&scan_script).await.unwrap();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let scan_settings = config(scan_dir.path(), 10_000);
        let running = tokio::spawn(async move { koral::run(scan_job, &scan_settings, stopped).await });
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        loop {
            let written = client
                .resolve_offset(&scan_output, 0, StartOffset::Latest)
                .await
                .unwrap();
            if written >= keys as i64 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the schedule-seeding job wrote only {written} of {keys} rows"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();
        let due: usize = {
            let store = koral::state::StateStore::open(scan_dir.path()).unwrap();
            crate::timers(&store, "0.0").len()
        };
        assert!(
            due >= keys as usize,
            "the checkpoint holds only {due} scheduled changes"
        );
        let (stop, stopped) = tokio::sync::watch::channel(true);
        let scan_job = koral::plan(&scan_script).await.unwrap();
        let scan_settings = config(scan_dir.path(), 3_600_000);
        let report = koral::run(scan_job, &scan_settings, stopped).await.unwrap();
        let scan_ms = report.schedule_scan_nanos as f64 / 1e6;
        eprintln!(
            "calendar schedule start-up scan: {:.2} ms over {due} scheduled changes on {} instances (cores {})",
            scan_ms,
            report.keyed_rows.len(),
            scan_settings.cores
        );
        assert!(report.schedule_scan_nanos > 0, "no calendar schedule scan was timed");
        let _ = stop;
    }
}

mod review {
    use super::{D0, DAY};
    use crate::windows::{SOURCE, advance, pipeline, rows, text};
    use koral::state::StateStore;

    fn sink(columns: &str) -> String {
        format!(
            "CREATE TABLE out ({columns}, PRIMARY KEY (k) NOT ENFORCED) WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');"
        )
    }

    /// A key HAVING removes is a delete, even when its values break the sink's NOT NULL.
    #[tokio::test]
    async fn a_deleted_key_is_not_checked_against_not_null() {
        let script = format!(
            "{SOURCE}{}
             INSERT INTO out SELECT k, SUM(v) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) FROM events GROUP BY k
               HAVING COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) > 0;",
            sink("k STRING, today_sum BIGINT NOT NULL")
        );
        let mut pipeline = pipeline(&script).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        assert_eq!(
            text(&pipeline.process(rows(&[("a", 1, D0)]), &mut store).unwrap()),
            ["a|1"]
        );
        assert_eq!(advance(&mut pipeline, D0 + DAY, &mut store), ["-a|NULL"]);

        // A key still in the result with a NULL there fails clearly.
        let kept = script.replace(
            "HAVING COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) > 0",
            "HAVING COUNT(*) >= 0",
        );
        let mut pipeline = crate::windows::pipeline(&kept).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[("a", 1, D0)]), &mut store).unwrap();
        let err = crate::windows::try_advance(&mut pipeline, D0 + DAY, &mut store)
            .unwrap_err()
            .to_string();
        assert!(err.contains("NOT NULL"), "{err}");
    }

    /// The event time after a GROUP BY is only kept current inside comparisons Koral
    /// can analyse; anything else would go stale, so it is refused.
    #[tokio::test]
    async fn uses_of_the_event_time_it_cannot_keep_current_are_refused_after_a_group_by() {
        for select in [
            "MAX(CAST(ts AS DATE)) <> EVENT_DATE()",
            "CASE MAX(CAST(ts AS DATE)) WHEN EVENT_DATE() THEN 'today' ELSE 'earlier' END",
            "CAST(EVENT_DATE() - MAX(CAST(ts AS DATE)) AS STRING)",
        ] {
            let script = format!(
                "{SOURCE}{}INSERT INTO out SELECT k, {select} FROM events GROUP BY k;",
                sink("k STRING, x STRING")
            );
            let err = pipeline(&script).await.err().map(|e| format!("{e:#}"));
            let err = err.unwrap_or_else(|| panic!("{select} should be refused"));
            assert!(err.contains("kept current"), "{select}: {err}");
        }
        // BETWEEN with one bound on the event time is kept current.
        let script = format!(
            "{SOURCE}{}INSERT INTO out SELECT k, CAST(MAX(ts) BETWEEN EVENT_TIMESTAMP() - INTERVAL '1' HOUR AND MAX(ts) AS STRING) FROM events GROUP BY k;",
            sink("k STRING, x STRING")
        );
        pipeline(&script).await.map_err(|e| format!("{e:#}")).unwrap();
    }

    /// A key with no contributions left is forgotten only once it is out of the result:
    /// otherwise a later HAVING exit would leave its row in the sink.
    #[tokio::test]
    async fn a_key_in_the_result_is_not_forgotten() {
        let script = format!(
            "{SOURCE}{}
             INSERT INTO out SELECT k, SUM(v) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) FROM events GROUP BY k
               HAVING COALESCE(SUM(v) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()), 0) < 100;",
            sink("k STRING, today_sum BIGINT")
        );
        let mut pipeline = pipeline(&script).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        pipeline.process(rows(&[("a", 1, D0)]), &mut store).unwrap();
        assert_eq!(advance(&mut pipeline, D0 + DAY, &mut store), ["a|NULL"]);
        let meta = pipeline.snapshot(&mut store).unwrap();
        store.checkpoint(&Default::default(), &meta).unwrap();
        assert_eq!(
            text(&pipeline.process(rows(&[("a", 500, D0 + DAY)]), &mut store).unwrap()),
            ["-a|500"]
        );
    }

    /// At the end of bounded input (the watermark at its end), ranges with no end still count.
    #[tokio::test]
    async fn open_ended_ranges_count_at_the_end_of_input() {
        let script = format!(
            "{SOURCE}{}
             INSERT INTO out SELECT k, COUNT(*) FILTER (WHERE CAST(ts AS DATE) <= EVENT_DATE()),
               COUNT(*) FILTER (WHERE CAST(ts AS DATE) = EVENT_DATE()) FROM events GROUP BY k;",
            sink("k STRING, so_far BIGINT, today BIGINT")
        );
        let mut pipeline = pipeline(&script).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut store = StateStore::open(dir.path()).unwrap();
        assert_eq!(
            text(&pipeline.process(rows(&[("a", 1, D0)]), &mut store).unwrap()),
            ["a|1|1"]
        );
        assert_eq!(advance(&mut pipeline, i64::MAX, &mut store), ["a|1|0"]);
    }
}
