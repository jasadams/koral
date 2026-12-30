//! An end-to-end sessionization job: the example in examples/arcstream/sessions.sql,
//! run on a broker and checked against an independent model of what its SQL means.
//!
//! The model: per (tenant, session ID), session windows of event time with a
//! 30-minute gap; grouped FIRST_VALUE/LAST_VALUE by event time, then arrival
//! (SQL.md); a row whose session was already emitted is late and dropped.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use bytes::Bytes;
use koral::kafka::{Client, Record, StartOffset};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

const GAP_MS: i64 = 30 * 60 * 1000;

fn broker() -> String {
    std::env::var("KORAL_TEST_BROKER").expect("set KORAL_TEST_BROKER to a Kafka-compatible broker")
}

#[derive(Clone, Debug)]
struct Event {
    id: String,
    tenant: String,
    session: Option<String>,
    canonical: String,
    kind: String,
    page: Option<String>,
    device: Option<String>,
    browser: Option<String>,
    country: Option<String>,
    /// Event time, ms since the epoch.
    time: i64,
}

/// One closed session as Arcstream reports it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Session {
    tenant: String,
    session: String,
    start: String,
    end: String,
    canonical: String,
    duration_sec: i64,
    event_count: i64,
    pages: BTreeSet<String>,
    event_types: BTreeMap<String, i64>,
    device: String,
    browser: String,
    country: String,
}

fn format_ms(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let (y, m, d) = civil(secs.div_euclid(86400));
    let rem = secs.rem_euclid(86400);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{:03}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        ms.rem_euclid(1000)
    )
}

/// Days since 1970-01-01 to (year, month, day), proleptic Gregorian.
fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// The sessions the SQL means, per (tenant, session ID) and session window of event time.
fn model(events: &[Event]) -> Vec<Session> {
    let mut by_key: BTreeMap<(String, String), Vec<&Event>> = BTreeMap::new();
    for e in events {
        // Events without a session ID are not sessionized.
        let Some(session) = e.session.clone().filter(|s| !s.is_empty()) else {
            continue;
        };
        by_key.entry((e.tenant.clone(), session)).or_default().push(e);
    }
    let mut out = Vec::new();
    for ((tenant, session), events) in by_key {
        // Group into windows: an event within GAP of a window's span joins it.
        let mut sorted = events.clone();
        sorted.sort_by_key(|e| e.time);
        let mut clusters: Vec<Vec<&Event>> = Vec::new();
        for e in sorted {
            match clusters.last_mut() {
                Some(c) if e.time < c.iter().map(|x| x.time).max().unwrap() + GAP_MS => c.push(e),
                _ => clusters.push(vec![e]),
            }
        }
        for mut cluster in clusters {
            // Arrival order is the order events were produced in.
            let arrival = |e: &Event| events.iter().position(|x| std::ptr::eq(*x, e)).unwrap();
            // First and last by event time, then arrival.
            cluster.sort_by_key(|e| (e.time, arrival(e)));
            let first = cluster[0];
            let last_time = cluster.iter().map(|e| e.time).max().unwrap();
            let last_non_empty = |f: fn(&Event) -> &Option<String>| {
                cluster
                    .iter()
                    .filter_map(|e| f(e).clone().filter(|v| !v.is_empty()))
                    .next_back()
                    .unwrap_or_default()
            };
            let mut event_types = BTreeMap::new();
            for e in &cluster {
                *event_types.entry(e.kind.clone()).or_insert(0) += 1;
            }
            out.push(Session {
                tenant: tenant.clone(),
                session: session.clone(),
                start: format_ms(first.time),
                end: format_ms(last_time),
                canonical: first.canonical.clone(),
                duration_sec: (last_time - first.time) / 1000,
                event_count: cluster.len() as i64,
                pages: cluster
                    .iter()
                    .filter_map(|e| e.page.clone().filter(|p| !p.is_empty()))
                    .collect(),
                event_types,
                device: last_non_empty(|e| &e.device),
                browser: last_non_empty(|e| &e.browser),
                country: last_non_empty(|e| &e.country),
            });
        }
    }
    out.sort();
    out
}

fn json(e: &Event) -> serde_json::Value {
    serde_json::json!({
        "event_id": e.id, "event_type": e.kind, "tenant_id": e.tenant,
        "event_time": format_ms(e.time), "canonical_id": e.canonical, "anonymous_id": "a",
        "user_id": null, "session_id": e.session, "page_url": e.page, "referrer": null,
        "element_id": null, "feature_name": null, "device_type": e.device, "browser": e.browser,
        "os": "linux", "country": e.country, "properties": "{}"
    })
}

fn session_of(row: &serde_json::Value) -> Session {
    let text = |k: &str| row[k].as_str().unwrap_or_else(|| panic!("{k} in {row}")).to_string();
    Session {
        tenant: text("tenant_id"),
        session: text("session_id"),
        start: text("start_time"),
        end: text("end_time"),
        canonical: text("canonical_id"),
        duration_sec: row["duration_sec"].as_i64().unwrap(),
        event_count: row["event_count"].as_i64().unwrap(),
        pages: row["pages"]
            .as_array()
            .map(|a| a.iter().map(|p| p.as_str().unwrap().to_string()).collect())
            .unwrap_or_default(),
        event_types: row["event_types"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.as_i64().unwrap()))
            .collect(),
        device: text("device_type"),
        browser: text("browser"),
        country: text("country"),
    }
}

async fn produce(client: &Client, topic: &str, events: &[Event]) {
    client.partitions(topic, true).await.unwrap();
    for chunk in events.chunks(500) {
        let records: Vec<Record> = chunk
            .iter()
            .map(|e| Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(json(e).to_string())),
            })
            .collect();
        client.produce(topic, 0, &records).await.unwrap();
    }
}

async fn read_all(client: &Client, topic: &str) -> Vec<serde_json::Value> {
    client.partitions(topic, true).await.unwrap();
    let end = client.resolve_offset(topic, 0, StartOffset::Latest).await.unwrap();
    let (mut out, mut offset) = (Vec::new(), 0);
    while offset < end {
        let fetched = client
            .fetch(topic, 0, offset, 8 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        out.extend(
            fetched
                .records
                .iter()
                .map(|r| serde_json::from_slice(r.value.as_ref().unwrap()).unwrap()),
        );
    }
    out
}

async fn sessions(client: &Client, topic: &str) -> Vec<Session> {
    let mut out: Vec<Session> = read_all(client, topic).await.iter().map(session_of).collect();
    out.sort();
    out
}

fn job(input: &str, output: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    std::fs::read_to_string("examples/arcstream/sessions.sql")
        .unwrap()
        .replace("redpanda:9092", &broker())
        .replace("'unified-events'", &format!("'{input}'"))
        .replace("'session-events'", &format!("'{output}'"))
        .replace("'earliest-offset'", &format!("'earliest-offset'{bounded}"))
}

fn config(dir: &std::path::Path) -> koral::JobConfig {
    koral::JobConfig {
        state_dir: dir.to_path_buf(),
        checkpoint_interval: Duration::from_millis(200),
        state_store: Default::default(),
        group_cache: koral::group::CACHE_GROUPS,
        read_buffer_size: koral::connector::DEFAULT_READ_BUFFER_SIZE,
        mini_batch_enabled: false,
        cores: crate::kafka::test_cores(),
        chunk_keys: koral::pipeline::STEP_CHUNK_KEYS,
        channel_capacity: 2,
        hook: Some(crate::kafka::note_a_batch),
    }
}

async fn run_bounded(script: &str, dir: &std::path::Path) -> koral::JobReport {
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(script).await.unwrap();
    tokio::time::timeout(Duration::from_secs(120), koral::run(job, &config(dir), stopped))
        .await
        .expect("bounded job should finish")
        .unwrap()
}

fn topic(name: &str) -> String {
    format!("{name}-{}", uuid::Uuid::new_v4().simple())
}

/// 2026-12-09 10:00:00 UTC.
const T0: i64 = 1_796_810_400_000;

#[allow(clippy::too_many_arguments)]
fn event(
    id: usize,
    tenant: &str,
    session: Option<&str>,
    kind: &str,
    page: Option<&str>,
    device: Option<&str>,
    country: Option<&str>,
    time: i64,
) -> Event {
    Event {
        id: format!("e{id}"),
        tenant: tenant.into(),
        session: session.map(Into::into),
        canonical: format!("c-{}", session.unwrap_or("none")),
        kind: kind.into(),
        page: page.map(Into::into),
        device: device.map(Into::into),
        browser: Some("firefox".into()),
        country: country.map(Into::into),
        time,
    }
}

fn scenario() -> Vec<Event> {
    let min = 60_000;
    let mut n = 0;
    let mut e = |tenant, session, kind, page, device, country, time| {
        n += 1;
        event(n, tenant, session, kind, page, device, country, time)
    };
    vec![
        // s1: three events, a repeated page, device changes, then an empty device.
        e(
            "acme",
            Some("s1"),
            "page_view",
            Some("/a"),
            Some("desktop"),
            Some("AU"),
            T0,
        ),
        // s2 interleaves with s1.
        e("acme", Some("s2"), "page_view", Some("/x"), None, None, T0 + 1000),
        e(
            "acme",
            Some("s1"),
            "click",
            Some("/a"),
            Some("mobile"),
            Some(""),
            T0 + 2 * min,
        ),
        // Up to 5 seconds out of order is not late.
        e(
            "acme",
            Some("s1"),
            "page_view",
            Some("/b"),
            Some(""),
            None,
            T0 + 2 * min - 4000,
        ),
        // The same session ID in another tenant is another session.
        e(
            "globex",
            Some("s1"),
            "click",
            None,
            Some("tablet"),
            Some("NZ"),
            T0 + 3 * min,
        ),
        // Events without a session ID are not sessionized.
        e("acme", None, "page_view", Some("/z"), None, None, T0 + 3 * min),
        e("acme", Some(""), "page_view", Some("/z"), None, None, T0 + 3 * min),
        // s2 again after 29 minutes: the same session.
        e(
            "acme",
            Some("s2"),
            "click",
            Some(""),
            None,
            Some("US"),
            T0 + 1000 + 29 * min,
        ),
        // Time moves on 40 minutes: s1 and globex s1 close.
        e("other", Some("tick"), "page_view", None, None, None, T0 + 80 * min),
        // s1 resumes after the gap: a new session.
        e(
            "acme",
            Some("s1"),
            "page_view",
            Some("/c"),
            None,
            None,
            T0 + 80 * min + 1000,
        ),
        // 10 minutes behind the watermark, but within the open session's gap: it joins
        // it, and as the earliest event by event time it starts the session.
        e("acme", Some("s1"), "click", Some("/d"), Some("tv"), None, T0 + 70 * min),
        // Its session (s2, ended at 30 minutes) was already emitted: dropped.
        e("acme", Some("s2"), "purchase", None, None, None, T0 + 5 * min),
    ]
}

/// The scenario's event that arrives after its session was emitted.
const TOO_LATE: &str = "e12";

/// Random traffic: many interleaved sessions, mostly in order, up to 5s out of order,
/// with occasional long pauses that split sessions.
fn random_events(n: usize, seed: u64) -> Vec<Event> {
    let mut state = seed;
    let mut next = |m: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % m
    };
    let mut clock = T0;
    let kinds = ["page_view", "click", "scroll", "purchase"];
    let pick = |v: u64, values: &[&str]| -> Option<String> {
        match v {
            0 => None,
            1 => Some(String::new()),
            v => Some(values[(v as usize) % values.len()].to_string()),
        }
    };
    (0..n)
        .map(|i| {
            clock += next(20_000) as i64;
            if next(200) == 0 {
                clock += GAP_MS; // a pause that closes everything open
            }
            let jitter = next(5_000) as i64;
            let session = format!("s{}", next(25));
            Event {
                id: format!("r{i}"),
                tenant: format!("t{}", next(2)),
                canonical: format!("c-{session}"),
                session: if next(30) == 0 { None } else { Some(session) },
                kind: kinds[next(4) as usize].to_string(),
                page: pick(next(6), &["/", "/pricing", "/docs", "/blog"]),
                device: pick(next(5), &["desktop", "mobile", "tablet"]),
                browser: pick(next(5), &["firefox", "chrome", "safari"]),
                country: pick(next(5), &["AU", "NZ", "US"]),
                time: clock - jitter,
            }
        })
        .collect()
}

#[tokio::test]
async fn sessions_job_matches_the_model_on_every_case() {
    let client = Client::new(&broker());
    let (input, output) = (topic("unified"), topic("sessions"));
    let events = scenario();
    produce(&client, &input, &events).await;
    let dir = tempfile::tempdir().unwrap();
    run_bounded(&job(&input, &output, true), dir.path()).await;
    let got = sessions(&client, &output).await;
    let on_time: Vec<Event> = events.iter().filter(|e| e.id != TOO_LATE).cloned().collect();
    assert_eq!(on_time.len(), events.len() - 1);
    let expected = model(&on_time);
    assert_eq!(expected.len(), 5, "the scenario has five sessions");
    assert_eq!(got, expected);
    // The late event that joined an open session starts it.
    let resumed = got.iter().find(|s| s.session == "s1" && s.event_count == 2).unwrap();
    assert_eq!(
        (resumed.start.as_str(), resumed.device.as_str()),
        ("2026-12-09 11:10:00.000", "tv")
    );
}

#[tokio::test]
async fn sessions_job_matches_the_model_on_random_events() {
    let client = Client::new(&broker());
    let (input, output) = (topic("unified"), topic("sessions"));
    let events = random_events(5000, 3);
    produce(&client, &input, &events).await;
    let dir = tempfile::tempdir().unwrap();
    let started = std::time::Instant::now();
    let report = run_bounded(&job(&input, &output, true), dir.path()).await;
    eprintln!(
        "sessions: {} events in {:?} ({:.0} events/s)",
        report.rows_read,
        started.elapsed(),
        report.rows_read as f64 / started.elapsed().as_secs_f64()
    );
    let expected = model(&events);
    assert!(expected.len() > 100, "{} sessions", expected.len());
    assert_eq!(sessions(&client, &output).await, expected);
}

/// Sessions close as the watermark passes them, not only at the end of input, and
/// open sessions survive a restart.
#[tokio::test]
async fn open_sessions_survive_a_restart() {
    let client = Client::new(&broker());
    let (input, output) = (topic("unified"), topic("sessions"));
    let events = random_events(2000, 5);
    let dir = tempfile::tempdir().unwrap();
    produce(&client, &input, &events[..1000]).await;

    // Unbounded: runs until stopped, emitting only the sessions the watermark closed.
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let unbounded = koral::plan(&job(&input, &output, false)).await.unwrap();
    let config = config(dir.path());
    let running = tokio::spawn(async move { koral::run(unbounded, &config, stopped).await });
    let watermark = events[..1000].iter().map(|e| e.time).max().unwrap() - 5000;
    let closed_before: usize = model(&events[..1000])
        .iter()
        .filter(|s| {
            // Closed when the watermark passed end + gap.
            let end = events[..1000]
                .iter()
                .filter(|e| e.tenant == s.tenant && e.session.as_deref() == Some(s.session.as_str()))
                .map(|e| e.time)
                .filter(|t| format_ms(*t) == s.end)
                .max()
                .unwrap();
            end + GAP_MS - 1 <= watermark
        })
        .count();
    assert!(closed_before > 0, "some sessions close mid-stream");
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while read_all(&client, &output).await.len() < closed_before {
        assert!(std::time::Instant::now() < deadline, "closed sessions were not emitted");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();
    assert_eq!(read_all(&client, &output).await.len(), closed_before);

    produce(&client, &input, &events[1000..]).await;
    run_bounded(&job(&input, &output, true), dir.path()).await;
    assert_eq!(sessions(&client, &output).await, model(&events));
}

mod broker {
    use super::*;
    use crate::kafka::timed;

    /// Realistic traffic: 500 sessions open at a time, each ending after about 40 events and
    /// replaced by a new one, events a second apart on average and up to 4 seconds out of
    /// order, both to the millisecond, and now and then a visitor returning to a session that ended over 30 minutes earlier, which opens a second window for the same session ID.
    fn traffic(n: usize, seed: u64) -> (Vec<Event>, usize) {
        let mut state = seed;
        let mut next = |m: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % m
        };
        let kinds = ["page_view", "click", "scroll", "purchase"];
        let pick = |v: u64, values: &[&str]| -> Option<String> {
            match v {
                0 => None,
                1 => Some(String::new()),
                v => Some(values[(v as usize) % values.len()].to_string()),
            }
        };
        let mut ids = 0;
        let mut open: Vec<(String, String)> = Vec::new();
        // Sessions that ended, with the time of their last event.
        let mut ended: std::collections::VecDeque<(String, String, i64)> = Default::default();
        let mut clock = T0;
        let mut returns = 0;
        let events = (0..n)
            .map(|i| {
                clock += next(2000) as i64;
                let (tenant, session) = if next(500) == 0 && ended.front().is_some_and(|e| e.2 + GAP_MS + 5000 < clock)
                {
                    let (tenant, session, _) = ended.pop_front().unwrap();
                    returns += 1;
                    (tenant, session)
                } else {
                    if open.len() < 500 {
                        ids += 1;
                        open.push((format!("t{}", next(10)), format!("s{ids}")));
                    }
                    let slot = next(open.len() as u64) as usize;
                    let current = open[slot].clone();
                    if next(40) == 0 {
                        ids += 1;
                        open[slot] = (format!("t{}", next(10)), format!("s{ids}"));
                        // The clock is never before an event's time, so this is not before its last event.
                        ended.push_back((current.0.clone(), current.1.clone(), clock));
                    }
                    current
                };
                let time = clock - next(4000) as i64;
                Event {
                    id: format!("e{i}"),
                    tenant,
                    canonical: format!("c-{session}"),
                    session: Some(session),
                    kind: kinds[next(4) as usize].to_string(),
                    page: pick(next(6), &["/", "/pricing", "/docs", "/blog"]),
                    device: pick(next(5), &["desktop", "mobile", "tablet"]),
                    browser: pick(next(5), &["firefox", "chrome", "safari"]),
                    country: pick(next(5), &["AU", "NZ", "US"]),
                    time,
                }
            })
            .collect::<Vec<_>>();
        (events, returns)
    }

    /// The sessions job's three window stages at one core and at four write the model's
    /// sessions, with no row late.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_sessions_job_is_exact_at_four_cores_with_no_row_late() {
        let client = Client::new(&broker());
        let input = topic("unified");
        let (events, _) = traffic(20_000, 5);
        produce(&client, &input, &events).await;
        for cores in [1, 4] {
            let output = topic("sessions");
            let dir = tempfile::tempdir().unwrap();
            let mut config = config(dir.path());
            config.cores = cores;
            let (_stop, stopped) = tokio::sync::watch::channel(false);
            let job = koral::plan(&job(&input, &output, true)).await.unwrap();
            let report = tokio::time::timeout(Duration::from_secs(120), koral::run(job, &config, stopped))
                .await
                .expect("bounded job should finish")
                .unwrap();
            assert_eq!(report.late_rows, 0, "at {cores} cores");
            assert_eq!(sessions(&client, &output).await, model(&events), "at {cores} cores");
            if cores == 4 {
                for stage in [1, 2, 3] {
                    let prefix = format!("INSERT 0.0 stage {stage} @");
                    let took = report
                        .keyed_rows
                        .iter()
                        .filter(|(name, rows)| name.starts_with(&prefix) && **rows > 0)
                        .count();
                    assert_eq!(took, 4, "{prefix}: {:?}", report.keyed_rows);
                }
            }
        }
    }

    /// Throughput, for the PR: `cargo test --release --test it session_throughput -- --ignored --nocapture`.
    /// The sessions written must equal the model's for every event, so a broken run cannot
    /// report a fast number.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn session_throughput() {
        let client = Client::new(&broker());
        let (input, output) = (topic("unified"), topic("sessions"));
        let (events, returns) = traffic(500_000, 23);
        produce(&client, &input, &events).await;
        let expected = model(&events);
        assert!(expected.len() > 5_000, "{} sessions", expected.len());
        let resumed = expected
            .iter()
            .map(|s| (&s.tenant, &s.session))
            .collect::<BTreeSet<_>>();
        // Every return opens another window for its session ID, and the traffic has returns.
        assert!(returns > 100, "{returns} returns to ended sessions");
        assert!(expected.len() - resumed.len() >= returns, "returns open second windows");
        let dir = tempfile::tempdir().unwrap();
        let (report, timed) = timed(run_bounded(&job(&input, &output, true), dir.path())).await;
        eprintln!(
            "sessions: {} events into {} sessions in {:?}: {:.0} events/s, CPU/wall {:.2} ({:?} CPU, {:?} wall), {} rows written, {} checkpoints",
            report.rows_read,
            expected.len(),
            timed.wall,
            report.rows_read as f64 / timed.wall.as_secs_f64(),
            timed.cores(),
            timed.cpu,
            timed.wall,
            report.rows_written,
            report.checkpoints
        );
        assert_eq!(report.rows_read, events.len() as u64);
        assert_eq!(sessions(&client, &output).await, expected);
    }
}

/// `duration_sec` is exact to the millisecond: 59.999 s is 59, not 60. A start time of
/// T0 + 2 ms and an end of T0 + 60,001 ms are the kind of pair a float epoch gets wrong.
#[tokio::test]
async fn duration_is_exact_for_millisecond_times() {
    let client = Client::new(&broker());
    let (input, output) = (topic("unified"), topic("sessions"));
    let at = |id, time| event(id, "acme", Some("s1"), "click", None, None, None, time);
    let events = vec![at(1, T0 + 2), at(2, T0 + 60_001)];
    produce(&client, &input, &events).await;
    let dir = tempfile::tempdir().unwrap();
    run_bounded(&job(&input, &output, true), dir.path()).await;
    let got = sessions(&client, &output).await;
    assert_eq!(got, model(&events));
    assert_eq!(got[0].duration_sec, 59);
}
