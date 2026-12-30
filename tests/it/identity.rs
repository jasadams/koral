//! Arcstream's identity job (examples/arcstream/identity.sql, queries unchanged)
//! against an independent copy of the Flink job's logic (IdentityResolutionFunction).
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use bytes::Bytes;
use koral::kafka::{Client, Record, StartOffset};
use std::collections::HashMap;
use std::time::Duration;

fn broker() -> String {
    std::env::var("KORAL_TEST_BROKER").expect("set KORAL_TEST_BROKER to a Kafka-compatible broker")
}

#[derive(Clone, Debug)]
struct Event {
    id: String,
    tenant: String,
    anon: String,
    user: Option<String>,
}

/// The Flink job: per tenant, anonymous ID -> canonical and user ID -> canonical.
/// Returns (canonical ID, merge as (loser, winner)) per event.
fn flink_oracle(events: &[Event]) -> Vec<(String, Option<(String, String)>)> {
    let mut anon: HashMap<(String, String), String> = HashMap::new();
    let mut user: HashMap<(String, String), String> = HashMap::new();
    let mut next = 0;
    let mut fresh = || {
        next += 1;
        format!("oracle-{next}")
    };
    let mut out = Vec::new();
    for e in events {
        let a = (e.tenant.clone(), e.anon.clone());
        let anon_canonical = anon.get(&a).cloned();
        let user_id = e.user.clone().filter(|u| !u.is_empty());
        let mut merge = None;
        let canonical = match user_id {
            Some(u) => {
                let k = (e.tenant.clone(), u);
                match (anon_canonical, user.get(&k).cloned()) {
                    (Some(ac), Some(uc)) if ac != uc => {
                        anon.insert(a, uc.clone());
                        merge = Some((ac, uc.clone()));
                        uc
                    }
                    (Some(ac), Some(_)) => ac,
                    (Some(ac), None) => {
                        user.insert(k, ac.clone());
                        ac
                    }
                    (None, Some(uc)) => {
                        anon.insert(a, uc.clone());
                        uc
                    }
                    (None, None) => {
                        let c = fresh();
                        anon.insert(a, c.clone());
                        user.insert(k, c.clone());
                        c
                    }
                }
            }
            None => match anon_canonical {
                Some(ac) => ac,
                None => {
                    let c = fresh();
                    anon.insert(a, c.clone());
                    c
                }
            },
        };
        out.push((canonical, merge));
    }
    out
}

fn raw(e: &Event) -> serde_json::Value {
    serde_json::json!({
        "event_id": e.id, "event_type": "page_view", "tenant_id": e.tenant,
        "event_time": "2026-12-09T10:00:00Z", "anonymous_id": e.anon, "user_id": e.user,
        "session_id": "s", "page_url": "/", "referrer": null, "element_id": null, "feature_name": null,
        "device_type": "desktop", "browser": "firefox", "os": "linux", "country": "AU", "properties": "{}"
    })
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
                value: Some(Bytes::from(raw(e).to_string())),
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

fn job(input: &str, output: &str, bounded: bool) -> String {
    let bounded = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    std::fs::read_to_string("examples/arcstream/identity.sql")
        .unwrap()
        .replace("redpanda:9092", &broker())
        .replace("'raw-events'", &format!("'{input}'"))
        .replace("'identity-capture'", &format!("'{output}'"))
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

/// Koral's output must equal the oracle's up to renaming generated IDs.
fn assert_matches_oracle(events: &[Event], output: &[serde_json::Value]) {
    let expected = flink_oracle(events);
    assert_eq!(output.len(), events.len(), "one output row per input event");
    let mut rename: HashMap<String, String> = HashMap::new();
    let mut rename_back: HashMap<String, String> = HashMap::new();
    let mut same = |koral: &str, oracle: &str| {
        let a = rename
            .entry(koral.to_string())
            .or_insert_with(|| oracle.to_string())
            .clone();
        let b = rename_back
            .entry(oracle.to_string())
            .or_insert_with(|| koral.to_string())
            .clone();
        a == oracle && b == koral
    };
    for ((event, row), (canonical, merge)) in events.iter().zip(output).zip(&expected) {
        assert_eq!(row["event_id"], event.id.as_str());
        let got = row["canonical_id"].as_str().unwrap();
        assert!(
            same(got, canonical),
            "event {}: canonical {got} vs oracle {canonical}",
            event.id
        );
        match (merge, row["merge_old"].as_str()) {
            (None, None) => {}
            (Some((loser, winner)), Some(old)) => {
                assert!(
                    same(old, loser) && same(got, winner),
                    "event {}: merge differs",
                    event.id
                );
            }
            (m, got) => panic!("event {}: merge {m:?} vs merge_old {got:?}", event.id),
        }
    }
}

fn scenario() -> Vec<Event> {
    let e = |id: &str, tenant: &str, anon: &str, user: Option<&str>| Event {
        id: id.into(),
        tenant: tenant.into(),
        anon: anon.into(),
        user: user.map(Into::into),
    };
    vec![
        e("1", "acme", "a1", None),          // new visitor
        e("2", "acme", "a1", None),          // return visit
        e("3", "acme", "a1", Some("u1")),    // first sign-in links u1 to a1's identity
        e("4", "acme", "a2", Some("u1")),    // new device for a known user
        e("5", "acme", "a3", None),          // another visitor
        e("6", "acme", "a3", Some("u1")),    // a3 signs in as u1: merge a3's identity into u1's
        e("7", "acme", "a3", None),          // a3 now resolves to u1's identity
        e("8", "acme", "a4", Some("")),      // empty user ID is anonymous
        e("9", "globex", "a1", None),        // same anonymous ID, other tenant: a new identity
        e("10", "globex", "a5", Some("u1")), // same user ID, other tenant: new
        e("11", "acme", "a6", Some("u2")),   // brand-new signed-in visitor
        e("12", "acme", "a6", Some("u2")),
    ]
}

/// Random events over a few IDs, so identities collide and merge often.
fn random_events(n: usize, seed: u64) -> Vec<Event> {
    let mut state = seed;
    let mut next = |m: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % m
    };
    (0..n)
        .map(|i| Event {
            id: format!("r{i}"),
            tenant: format!("t{}", next(2)),
            anon: format!("a{}", next(40)),
            user: match next(3) {
                0 => None,
                1 => Some(String::new()),
                _ => Some(format!("u{}", next(15))),
            },
        })
        .collect()
}

fn topic(name: &str) -> String {
    format!("{name}-{}", uuid::Uuid::new_v4().simple())
}

#[tokio::test]
async fn identity_job_matches_flink_on_every_case() {
    let client = Client::new(&broker());
    let (input, output) = (topic("raw"), topic("capture"));
    let events = scenario();
    produce(&client, &input, &events).await;
    let dir = tempfile::tempdir().unwrap();
    run_bounded(&job(&input, &output, true), dir.path()).await;
    assert_matches_oracle(&events, &read_all(&client, &output).await);
}

#[tokio::test]
async fn identity_job_matches_flink_on_random_events() {
    let client = Client::new(&broker());
    let (input, output) = (topic("raw"), topic("capture"));
    let events = random_events(3000, 7);
    produce(&client, &input, &events).await;
    let dir = tempfile::tempdir().unwrap();
    let started = std::time::Instant::now();
    let report = run_bounded(&job(&input, &output, true), dir.path()).await;
    eprintln!(
        "identity: {} events in {:?} ({:.0} events/s)",
        report.rows_read,
        started.elapsed(),
        report.rows_read as f64 / started.elapsed().as_secs_f64()
    );
    assert_matches_oracle(&events, &read_all(&client, &output).await);
}

#[tokio::test]
async fn identity_state_survives_a_restart() {
    let client = Client::new(&broker());
    let (input, output) = (topic("raw"), topic("capture"));
    let events = random_events(1000, 11);
    let dir = tempfile::tempdir().unwrap();
    // First half, then a clean stop; second half on a fresh job with the same state directory.
    produce(&client, &input, &events[..500]).await;
    run_bounded(&job(&input, &output, true), dir.path()).await;
    produce(&client, &input, &events[500..]).await;
    run_bounded(&job(&input, &output, true), dir.path()).await;
    assert_matches_oracle(&events, &read_all(&client, &output).await);
}

mod broker {
    use super::*;
    use crate::kafka::timed;

    /// Realistic traffic: a few tenants, visitors that return (70% of events), a quarter of
    /// visitors with an account, a fifth of those accounts also used from a second device, and
    /// signed-in events only some of the time.
    fn traffic(n: usize, seed: u64) -> Vec<Event> {
        let mut state = seed;
        let mut next = |m: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % m
        };
        #[derive(Default)]
        struct Tenant {
            visitors: Vec<(String, Option<String>)>,
            users: Vec<String>,
        }
        let mut tenants: Vec<Tenant> = (0..8).map(|_| Tenant::default()).collect();
        let mut ids = 0;
        (0..n)
            .map(|i| {
                // Busier tenants first.
                let busy = next(8) + 1;
                let t = next(busy) as usize;
                let tenant = &mut tenants[t];
                let new_visitor = tenant.visitors.is_empty() || next(100) < 30;
                if new_visitor {
                    ids += 1;
                    let user = if next(4) > 0 {
                        None
                    } else if !tenant.users.is_empty() && next(5) == 0 {
                        Some(tenant.users[next(tenant.users.len() as u64) as usize].clone())
                    } else {
                        let user = format!("user-{ids}");
                        tenant.users.push(user.clone());
                        Some(user)
                    };
                    tenant.visitors.push((format!("anon-{ids}"), user));
                }
                let (anon, user) = if new_visitor {
                    tenant.visitors.last().unwrap()
                } else {
                    &tenant.visitors[next(tenant.visitors.len() as u64) as usize]
                };
                Event {
                    id: format!("e{i}"),
                    tenant: format!("tenant-{t}"),
                    anon: anon.clone(),
                    user: user.clone().filter(|_| next(100) < 40),
                }
            })
            .collect()
    }

    /// Throughput, for the PR: `cargo test --release --test it identity_throughput -- --ignored --nocapture`.
    /// The output must equal the Flink job's model for every event, so a broken run cannot
    /// report a fast number.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn identity_throughput() {
        let client = Client::new(&broker());
        let (input, output) = (topic("raw"), topic("capture"));
        let events = traffic(200_000, 17);
        // The traffic must exercise the chain: repeat visits and identity merges.
        let expected = flink_oracle(&events);
        let canonical: std::collections::HashSet<_> = expected.iter().map(|(c, _)| c).collect();
        let merges = expected.iter().filter(|(_, m)| m.is_some()).count();
        assert!(canonical.len() < events.len() / 2, "{} identities", canonical.len());
        assert!(merges > 100, "{merges} merges");
        produce(&client, &input, &events).await;
        let dir = tempfile::tempdir().unwrap();
        let (report, timed) = timed(run_bounded(&job(&input, &output, true), dir.path())).await;
        eprintln!(
            "identity: {} events in {:?}: {:.0} events/s, CPU/wall {:.2} ({:?} CPU, {:?} wall), {} rows written, {} checkpoints",
            report.rows_read,
            timed.wall,
            report.rows_read as f64 / timed.wall.as_secs_f64(),
            timed.cores(),
            timed.cpu,
            timed.wall,
            report.rows_written,
            report.checkpoints
        );
        assert_eq!(report.rows_read, events.len() as u64);
        assert_eq!(report.rows_written, events.len() as u64);
        assert_matches_oracle(&events, &read_all(&client, &output).await);
    }
}

/// The identity job with a session window per `canonical_id` after it, in place of its
/// capture sink: the state-table chain stays one instance and the windows run on every
/// core. Generated IDs differ between runs, so the sessions are compared without them.
#[tokio::test]
async fn sessions_per_canonical_id_after_identity_are_the_same_at_one_core_and_at_four() {
    let client = Client::new(&broker());
    let input = topic("raw");
    let mut state = 7u64;
    let mut next = |m: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % m
    };
    client.partitions(&input, true).await.unwrap();
    let records: Vec<Record> = (0..10_000i64)
        .map(|i| {
            let event = Event {
                id: format!("r{i}"),
                tenant: format!("t{}", next(2)),
                anon: format!("a{}", next(600)),
                user: (next(3) == 0).then(|| format!("u{}", next(200))),
            };
            let mut row = raw(&event);
            row["ts"] = crate::kafka::iso(1_796_810_400_000 + i * 5_000).into();
            Record {
                offset: 0,
                timestamp: crate::now_ms(),
                key: None,
                value: Some(Bytes::from(row.to_string())),
            }
        })
        .collect();
    for chunk in records.chunks(500) {
        client.produce(&input, 0, chunk).await.unwrap();
    }
    let mut results = Vec::new();
    for cores in [1, 4] {
        let output = topic("per-canonical");
        let whole = job(&input, "unused", true);
        let whole = whole
            .replace(
                "properties STRING\n)",
                "properties STRING, ts TIMESTAMP(3) NOT NULL, WATERMARK FOR ts AS ts\n)",
            )
            .replace("e.country, e.properties,", "e.country, e.properties, e.ts,")
            .replace(
                "r.source.properties AS properties,",
                "r.source.properties AS properties, r.source.ts AS ts,",
            );
        let (chain, _) = whole
            .split_once("INSERT INTO identity_capture")
            .expect("the job ends in its capture sink");
        let script = format!(
            "{chain}
             CREATE VIEW resolved AS SELECT r.source.tenant_id AS tenant_id, r.new.canonical_id AS canonical_id,
               r.source.ts AS ts FROM anonymous_applied r;
             CREATE TABLE per_canonical (tenant_id STRING, s TIMESTAMP(3), e TIMESTAMP(3), n BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{output}', 'format' = 'json',
                     'properties.bootstrap.servers' = '{}');
             INSERT INTO per_canonical SELECT tenant_id, w.start, w.end, n FROM
               (SELECT tenant_id, canonical_id, SESSION(INTERVAL '30' MINUTE) AS w, COUNT(*) AS n
                  FROM resolved GROUP BY tenant_id, canonical_id, w);",
            broker()
        );
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config(dir.path());
        settings.cores = cores;
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let job = koral::plan(&script).await.unwrap();
        let report = tokio::time::timeout(Duration::from_secs(120), koral::run(job, &settings, stopped))
            .await
            .expect("bounded job should finish")
            .unwrap();
        assert_eq!(report.late_rows, 0, "at {cores} cores");
        if cores == 4 {
            let took = report
                .keyed_rows
                .iter()
                .filter(|(name, rows)| name.starts_with("INSERT 0.0 stage 2 @") && **rows > 0)
                .count();
            assert_eq!(took, 4, "{:?}", report.keyed_rows);
        }
        let mut rows: Vec<String> = read_all(&client, &output)
            .await
            .iter()
            .map(serde_json::Value::to_string)
            .collect();
        rows.sort();
        assert!(!rows.is_empty());
        results.push(rows);
    }
    assert_eq!(results[1].len(), results[0].len());
    assert!(results[1] == results[0], "the sessions differ");
}
