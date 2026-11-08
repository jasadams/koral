//! The engine this build links registers the Kafka connector with the CSV format, so the
//! first real query binds without any test-only registration. No broker is contacted: planning
//! builds the source and the sink but does not connect them.

use koral::{RunError, builtin_engine};

const SCRIPT: &str = "\
CREATE TEMPORARY TABLE source (id BIGINT NOT NULL, attr_1 STRING, attr_2 STRING, attr_3 STRING) \
WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'csv', \
      'properties.bootstrap.servers' = '127.0.0.1:1', 'properties.group.id' = 'g', \
      'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset'); \
CREATE TEMPORARY TABLE sink (attr_1 STRING, attr_2 STRING) \
WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'csv', \
      'properties.bootstrap.servers' = '127.0.0.1:1', \
      'sink.delivery-guarantee' = 'exactly-once', 'sink.transactional-id-prefix' = 'p'); \
INSERT INTO sink SELECT attr_1, attr_2 FROM source;";

#[test]
fn the_built_in_engine_binds_a_kafka_passthrough() {
    builtin_engine()
        .plan(SCRIPT)
        .expect("kafka and csv are registered");
}

#[test]
fn a_sink_that_needs_a_transactional_prefix_is_refused_at_planning() {
    let script = SCRIPT.replace(", 'sink.transactional-id-prefix' = 'p'", "");
    let error = builtin_engine().plan(&script).unwrap_err();
    assert!(matches!(error, RunError::Script(_)), "{error}");
    assert!(
        error.to_string().contains("no usable sink factory"),
        "{error}"
    );
}

#[test]
fn an_unknown_connector_still_fails_binding() {
    let script = SCRIPT.replace(
        "'connector' = 'kafka', 'topic' = 'in'",
        "'connector' = 'nope'",
    );
    let error = builtin_engine().plan(&script).unwrap_err();
    assert!(error.to_string().contains("nope"), "{error}");
}
