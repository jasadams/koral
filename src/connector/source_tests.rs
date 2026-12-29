//! A job whose source cannot be read, against the scripted cluster.

use crate::job::{JobConfig, JobReport, run};
use crate::kafka::test_broker::FakeCluster;
use std::time::{Duration, Instant};

/// Run a job that copies two records, stop it once its reader has been at what follows
/// them for `stuck`, and return its report and how long it took to stop.
async fn stopped_while_reading(cluster: &mut FakeCluster, stuck: Duration) -> (JobReport, Duration) {
    let table = |name: &str| {
        format!(
            "CREATE TABLE {name} (k STRING NOT NULL) WITH ('connector' = 'kafka', 'topic' = '{name}', \
             'format' = 'json', 'properties.bootstrap.servers' = '{}');",
            cluster.bootstrap()
        )
    };
    let script = format!(
        "{}{} INSERT INTO out SELECT k FROM events;",
        table("events"),
        table("out")
    );
    let dir = tempfile::tempdir().unwrap();
    let config = JobConfig {
        state_dir: dir.path().to_path_buf(),
        checkpoint_interval: Duration::from_millis(100),
        state_store: Default::default(),
        group_cache: 1000,
        cores: 1,
        chunk_keys: crate::pipeline::STEP_CHUNK_KEYS,
        channel_capacity: 2,
        hook: None,
    };
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let job = crate::sql::plan(&script).await.unwrap();
    // Not spawned: the two run side by side here.
    let running = async { (run(job, &config, stopped).await.unwrap(), Instant::now()) };
    let driving = async {
        let mut written = 0;
        while written < 2 {
            let call = cluster.call().await;
            written += call.records();
            call.ack();
        }
        tokio::time::sleep(stuck).await;
        stop.send(true).unwrap();
        Instant::now()
    };
    let ((report, finished), asked) =
        tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(running, driving) })
            .await
            .expect("the job stops");
    assert!(finished >= asked, "the job stopped by itself");
    (report, finished - asked)
}

/// A job retrying a fetch checkpoints as one with an idle source does, and stops when told.
#[tokio::test]
async fn a_job_whose_fetches_fail_checkpoints_as_an_idle_one_does_and_stops_when_told() {
    let mut idle = FakeCluster::start(1, 1).await;
    idle.answer_fetches_after(0);
    let (quiet, _) = stopped_while_reading(&mut idle, Duration::from_secs(1)).await;

    let mut cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    let not_leader = kafka_protocol::ResponseError::NotLeaderOrFollower.code();
    cluster.fail_fetches_past_the_records(not_leader);
    let (report, took) = stopped_while_reading(&mut cluster, Duration::from_secs(1)).await;
    assert!(cluster.fetches() > 3, "{}", cluster.fetches());
    assert!(took < Duration::from_secs(2), "{took:?}");
    assert_eq!((report.rows_read, report.rows_written), (2, 2));
    // One or two for what was read (the interval may fall inside its one batch) and the one
    // that closes the job: neither takes more while there is nothing new.
    assert!(
        (2..=3).contains(&report.checkpoints) && (2..=3).contains(&quiet.checkpoints),
        "{} {}",
        report.checkpoints,
        quiet.checkpoints
    );
}

/// Told to stop while a request is waiting for an answer that does not come, the job does
/// not wait for it.
#[tokio::test]
async fn a_job_waiting_for_a_fetch_that_is_not_answered_stops_when_told() {
    let mut cluster = FakeCluster::start(1, 1).await;
    cluster.answer_fetches_after(0);
    cluster.fail_fetches_past_the_records(kafka_protocol::ResponseError::NotLeaderOrFollower.code());
    cluster.leave_fetches_unanswered_after(1);
    let (report, took) = stopped_while_reading(&mut cluster, Duration::from_millis(500)).await;
    assert!(took < Duration::from_secs(2), "{took:?}");
    assert_eq!(report.rows_written, 2);
}
