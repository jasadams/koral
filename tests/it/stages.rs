//! A job runs each INSERT as its stages. With the two-owner test setting, a GROUP BY over
//! changes that another GROUP BY of a different key feeds takes its changes as two
//! key-group owners do, in turn, and a change that moves a key between owners' groups is
//! sent as two halves. Its rows are the rows of the same job on one owner.
//!
//! Set KORAL_TEST_BROKER to a Kafka-compatible broker.

use crate::kafka::{broker, config, produce_json, topic};
use koral::kafka::{Client, StartOffset};
use std::collections::BTreeMap;
use std::time::Duration;

fn script(events: &str, out: &str) -> String {
    format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{events}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE counts (c BIGINT, n BIGINT, PRIMARY KEY (c) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{out}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         CREATE VIEW per AS SELECT k, COUNT(*) AS c FROM events GROUP BY k;
         INSERT INTO counts SELECT c, COUNT(*) FROM per GROUP BY c;",
        b = broker()
    )
}

fn events_of(range: std::ops::Range<i64>) -> Vec<serde_json::Value> {
    range
        .map(|i| serde_json::json!({"k": format!("k{}", (i * i) % 41), "v": i}))
        .collect()
}

/// What a keyed sink holds: each key's last row, a delete (no value) removing it.
async fn sink_of(client: &Client, out: &str) -> BTreeMap<i64, i64> {
    client.partitions(out, true).await.unwrap();
    let end = client.resolve_offset(out, 0, StartOffset::Latest).await.unwrap();
    let (mut sink, mut offset) = (BTreeMap::new(), 0);
    while offset < end {
        let fetched = client
            .fetch(out, 0, offset, 1 << 20, Duration::from_millis(200))
            .await
            .unwrap();
        if let Some(next) = fetched.next_offset {
            offset = next;
        }
        for record in fetched.records {
            let key: serde_json::Value = serde_json::from_slice(&record.key.expect("a keyed sink")).unwrap();
            let c = key["c"].as_i64().unwrap();
            match record.value {
                Some(value) => {
                    let row: serde_json::Value = serde_json::from_slice(&value).unwrap();
                    sink.insert(c, row["n"].as_i64().unwrap());
                }
                None => {
                    sink.remove(&c);
                }
            }
        }
    }
    sink
}

/// Run the job over a first batch of events and then, resuming from its checkpoint, over
/// a second, so the counts of keys the first batch counted move between groups. Returns
/// what the sink holds per key and how many changes were halved.
async fn run(owners: usize) -> (BTreeMap<i64, i64>, u64) {
    let (events, out) = (topic("events"), topic("counts"));
    let client = Client::new(&broker());
    for chunk in events_of(0..200).chunks(50) {
        produce_json(&client, &events, chunk).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path(), 100);
    settings.key_group_owners = owners;
    let mut halves = 0;
    for second in [false, true] {
        if second {
            produce_json(&client, &events, &events_of(200..400)).await;
        }
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let job = koral::plan(&script(&events, &out)).await.unwrap();
        let report = tokio::time::timeout(Duration::from_secs(60), koral::run(job, &settings, stopped))
            .await
            .expect("a bounded job finishes")
            .unwrap();
        halves += report.half_changes;
    }
    (sink_of(&client, &out).await, halves)
}

#[tokio::test]
async fn two_key_group_owners_get_halves_and_give_the_sink_of_one() {
    let (one, halves_one) = run(1).await;
    let (two, halves_two) = run(2).await;
    assert!(!one.is_empty());
    assert_eq!(two, one, "the sink holds the same rows");
    assert_eq!(halves_one, 0, "one owner halves nothing");
    assert!(halves_two > 0, "some changes were sent as two halves: {halves_two}");
}

#[tokio::test]
async fn zero_key_group_owners_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path(), 100);
    settings.key_group_owners = 0;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let job = koral::plan(&script(&topic("events"), &topic("counts"))).await.unwrap();
    let err = koral::run(job, &settings, stopped).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("key_group_owners must be at least 1"),
        "{err:#}"
    );
}

#[tokio::test]
async fn owners_with_nothing_to_split_are_refused_not_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path(), 100);
    settings.key_group_owners = 2;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    // One INSERT with a single GROUP BY: no GROUP BY over another GROUP BY's changes.
    let (events, out) = (topic("events"), topic("out"));
    let script = format!(
        "CREATE TABLE events (k STRING NOT NULL, v BIGINT)
           WITH ('connector' = 'kafka', 'topic' = '{events}', 'format' = 'json',
                 'properties.bootstrap.servers' = '{b}', 'scan.startup.mode' = 'earliest-offset',
                 'scan.bounded.mode' = 'latest-offset');
         CREATE TABLE counts (k STRING, n BIGINT, PRIMARY KEY (k) NOT ENFORCED)
           WITH ('connector' = 'kafka', 'topic' = '{out}', 'format' = 'json', 'properties.bootstrap.servers' = '{b}');
         INSERT INTO counts SELECT k, COUNT(*) FROM events GROUP BY k;",
        b = broker()
    );
    let job = koral::plan(&script).await.unwrap();
    let err = koral::run(job, &settings, stopped).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("no GROUP BY over another GROUP BY's changes"),
        "{err:#}"
    );
}
