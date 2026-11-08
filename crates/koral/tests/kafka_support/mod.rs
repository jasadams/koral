//! The passthrough script both Kafka tests run.
#![allow(dead_code)]

/// `INSERT INTO sink SELECT attr_1, attr_2 FROM source`, Kafka to Kafka with CSV and the
/// exactly-once sink. A bounded source ends at the latest offsets when the job starts.
pub fn script(bootstrap: &str, source: &str, sink: &str, prefix: &str, bounded: bool) -> String {
    let bound = if bounded {
        ", 'scan.bounded.mode' = 'latest-offset'"
    } else {
        ""
    };
    format!(
        "CREATE TEMPORARY TABLE source (id BIGINT NOT NULL, attr_1 STRING, attr_2 STRING, \
         attr_3 STRING) WITH ('connector' = 'kafka', 'topic' = '{source}', 'format' = 'csv', \
         'properties.bootstrap.servers' = '{bootstrap}', 'properties.group.id' = 'passthrough', \
         'scan.startup.mode' = 'earliest-offset'{bound});\n\
         CREATE TEMPORARY TABLE sink (attr_1 STRING, attr_2 STRING) WITH ('connector' = 'kafka', \
         'topic' = '{sink}', 'format' = 'csv', 'properties.bootstrap.servers' = '{bootstrap}', \
         'sink.delivery-guarantee' = 'exactly-once', 'sink.transactional-id-prefix' = '{prefix}');\n\
         INSERT INTO sink SELECT attr_1, attr_2 FROM source;\n"
    )
}
