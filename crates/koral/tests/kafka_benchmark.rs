//! The benchmark of the passthrough job, `INSERT INTO sink SELECT attr_1, attr_2 FROM source`,
//! Kafka to Kafka, through the engine this build links, with the exactly-once sink.
//!
//! Two measurements, each on a fresh broker container (log flush left to the operating system,
//! as a throughput measurement means a broker) and each ending with a check that the sink holds
//! exactly what was produced, so a fast run that lost records is a failure, not a result:
//!
//! * **Throughput.** `KORAL_BENCH_RECORDS` records (default 200 000, 85-byte values, one
//!   source partition) are produced first; the bounded job then reads them all. The clock covers
//!   `Engine::run_script`: startup, the source and sink, the records and the final checkpoint's
//!   commit. Records per second and megabytes of source payload per second.
//! * **End-to-end latency.** `KORAL_BENCH_LATENCY_RECORDS` records (default 3 000) are produced
//!   at `KORAL_BENCH_LATENCY_RATE` per second (default 500) into a running job whose checkpoint
//!   interval is `KORAL_BENCH_CHECKPOINT_MS` (default 1 000). Each record carries the wall-clock
//!   time it was produced at; two consumers report when it arrived in the sink topic: one
//!   `read_committed` (the latency an exactly-once consumer sees, which includes waiting for the
//!   checkpoint that commits the record) and one `read_uncommitted` (the latency of the pipeline
//!   alone, before the commit).
//!
//! Run (needs podman and the `apache/kafka` image; takes a few minutes the first time because it
//! builds in release mode):
//!
//! ```text
//! scripts/check test --release -p koral --test kafka_benchmark -- --ignored --nocapture --test-threads=1
//! ```

mod kafka_support;

use koral::{JobConfig, Outcome, StopHandle, builtin_engine};
use koral_connector_kafka::test_utils::Broker;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn env_number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .map(|v| {
            v.parse()
                .unwrap_or_else(|_| panic!("{name} is not a number"))
        })
        .unwrap_or(default)
}

/// The job measured: the passthrough, or the same job through a Calc with a filter and a
/// computed column (`UPPER` and a comparison over the id and a NULL test per row).
#[derive(Clone, Copy)]
enum Variant {
    Passthrough,
    Calc,
}

impl Variant {
    fn query(self) -> &'static str {
        match self {
            Variant::Passthrough => "SELECT attr_1, attr_2 FROM source",
            Variant::Calc => {
                "SELECT UPPER(attr_1), attr_2 FROM source WHERE id >= 0 AND attr_3 IS NOT NULL"
            }
        }
    }

    /// The first output column of the record produced for `i`.
    fn first(self, i: usize) -> String {
        match self {
            Variant::Passthrough => format!("a1-{i}"),
            Variant::Calc => format!("A1-{i}"),
        }
    }
}

fn script(broker: &Broker, source: &str, sink: &str, bounded: bool, variant: Variant) -> String {
    kafka_support::script_with_query(
        &broker.bootstrap_servers(),
        source,
        sink,
        &format!("bench-{sink}"),
        bounded,
        variant.query(),
    )
}

/// Stops the job when the test ends, however it ends, so a failed assertion does not leave a
/// running job behind.
struct StopOnDrop(StopHandle);
impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.request_stop();
    }
}

fn micros_now() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros()
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    sorted[(((sorted.len() - 1) as f64) * p).round() as usize]
}

fn report(label: &str, mut latencies: Vec<Duration>) {
    latencies.sort();
    let mean = latencies.iter().sum::<Duration>() / latencies.len() as u32;
    println!(
        "latency {label}: n={} mean={:.1}ms p50={:.1}ms p90={:.1}ms p99={:.1}ms max={:.1}ms",
        latencies.len(),
        mean.as_secs_f64() * 1e3,
        percentile(&latencies, 0.50).as_secs_f64() * 1e3,
        percentile(&latencies, 0.90).as_secs_f64() * 1e3,
        percentile(&latencies, 0.99).as_secs_f64() * 1e3,
        latencies.last().unwrap().as_secs_f64() * 1e3,
    );
}

#[test]
#[ignore = "a benchmark: needs podman and the apache/kafka image"]
fn throughput() {
    throughput_of(Variant::Passthrough);
}

#[test]
#[ignore = "a benchmark: needs podman and the apache/kafka image"]
fn throughput_through_a_calc() {
    throughput_of(Variant::Calc);
}

fn throughput_of(variant: Variant) {
    let records = env_number("KORAL_BENCH_RECORDS", 200_000) as usize;
    let broker = Broker::start_for_throughput();
    let (source, sink) = ("bench-in", "bench-out");
    broker.create_topic(source, 1);
    broker.create_topic(sink, 1);
    let producer = broker.producer(&[("linger.ms", "20"), ("batch.num.messages", "10000")]);
    let padding = "x".repeat(60);
    let mut payload_bytes = 0usize;
    for i in 0..records {
        let value = format!("{i},a1-{i},a2-{i},{padding}");
        payload_bytes += value.len();
        broker.produce_unflushed(&producer, source, 0, None, None, value.as_bytes());
    }
    broker.flush(&producer);

    let directory = tempfile::tempdir().unwrap();
    let script = script(&broker, source, sink, true, variant);
    let started = Instant::now();
    let job = builtin_engine()
        .run_script(
            &script,
            &JobConfig::new(directory.path().join("job")),
            &StopHandle::new(),
        )
        .expect("the job runs");
    let elapsed = started.elapsed();
    assert_eq!(job.outcome, Outcome::Finished);

    let written = broker.drain_topic(sink, true);
    assert_eq!(written.len(), records, "the sink holds every record once");
    for (i, record) in written.iter().enumerate() {
        assert_eq!(
            record.value.as_deref(),
            Some(format!("{},a2-{i}", variant.first(i)).as_bytes()),
            "record {i}"
        );
    }
    println!(
        "throughput ({}): {records} records ({:.1} MB of source payload) in {:.2}s = {:.0} records/s, \
         {:.1} MB/s; {} checkpoints, {} records",
        match variant {
            Variant::Passthrough => "passthrough",
            Variant::Calc => "calc",
        },
        payload_bytes as f64 / 1e6,
        elapsed.as_secs_f64(),
        records as f64 / elapsed.as_secs_f64(),
        payload_bytes as f64 / 1e6 / elapsed.as_secs_f64(),
        job.checkpoint_count,
        job.records,
    );
}

#[test]
#[ignore = "a benchmark: needs podman and the apache/kafka image"]
fn end_to_end_latency() {
    latency_of(Variant::Passthrough);
}

#[test]
#[ignore = "a benchmark: needs podman and the apache/kafka image"]
fn end_to_end_latency_through_a_calc() {
    latency_of(Variant::Calc);
}

fn latency_of(variant: Variant) {
    let records = env_number("KORAL_BENCH_LATENCY_RECORDS", 3_000) as usize;
    let rate = env_number("KORAL_BENCH_LATENCY_RATE", 500);
    let checkpoint = Duration::from_millis(env_number("KORAL_BENCH_CHECKPOINT_MS", 1_000));
    let broker = Broker::start_for_throughput();
    let (source, sink) = ("lat-in", "lat-out");
    broker.create_topic(source, 1);
    broker.create_topic(sink, 1);

    let directory = tempfile::tempdir().unwrap();
    let script = script(&broker, source, sink, false, variant);
    let stop = StopHandle::new();
    let job = {
        let stop = stop.clone();
        let mut config = JobConfig::new(directory.path().join("job"));
        config.checkpoint_interval = checkpoint;
        std::thread::spawn(move || builtin_engine().run_script(&script, &config, &stop))
    };

    let _stop_on_failure = StopOnDrop(stop.clone());

    let consumer = |read_committed: bool| {
        let tail = broker.tail(sink, read_committed);
        move |expected: usize| {
            let mut latencies = Vec::with_capacity(expected);
            let deadline = Instant::now() + Duration::from_secs(120);
            while latencies.len() < expected {
                assert!(
                    Instant::now() < deadline,
                    "the sink delivered {} of {expected}",
                    latencies.len()
                );
                if let Some(record) = tail.next(Duration::from_millis(100)) {
                    let arrived = micros_now();
                    let value = String::from_utf8(record.value.unwrap()).unwrap();
                    let (index, produced) = value.split_once(',').unwrap();
                    assert_eq!(index, variant.first(latencies.len()), "in order, once");
                    let produced: u128 = produced.parse().unwrap();
                    latencies.push(Duration::from_micros((arrived - produced) as u64));
                }
            }
            latencies
        }
    };
    let committed = std::thread::scope(|scope| {
        let uncommitted = {
            let follow = consumer(false);
            scope.spawn(move || follow(records))
        };
        let committed = {
            let follow = consumer(true);
            scope.spawn(move || follow(records))
        };
        let producer = broker.producer(&[]);
        let started = Instant::now();
        for i in 0..records {
            let due = started + Duration::from_secs_f64(i as f64 / rate as f64);
            std::thread::sleep(due.saturating_duration_since(Instant::now()));
            let value = format!("{i},a1-{i},{},pad", micros_now());
            broker.produce_unflushed(&producer, source, 0, None, None, value.as_bytes());
            broker.poll(&producer);
            assert!(!job.is_finished(), "the job ended early");
        }
        broker.flush(&producer);
        report(
            "produced to visible, read_uncommitted",
            uncommitted.join().unwrap(),
        );
        committed.join().unwrap()
    });
    report(
        &format!(
            "produced to visible, read_committed (checkpoint every {} ms, {rate} records/s)",
            checkpoint.as_millis()
        ),
        committed,
    );
    stop.request_stop();
    let job = job.join().unwrap().expect("the job runs");
    assert_eq!(job.outcome, Outcome::Stopped);
}
