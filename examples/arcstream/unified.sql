-- Arcstream: unified events from the identity job's output.
-- Ported from the Streamr version; the query is unchanged, only the table options differ.
CREATE TABLE identity_capture (
  event_id STRING NOT NULL, event_type STRING NOT NULL,
  tenant_id STRING NOT NULL, event_time STRING NOT NULL,
  canonical_id STRING NOT NULL, anonymous_id STRING NOT NULL,
  user_id STRING, session_id STRING, page_url STRING, referrer STRING,
  element_id STRING, feature_name STRING, device_type STRING, browser STRING,
  os STRING, country STRING, properties STRING, merge_old STRING, user_binding STRING
) WITH ('connector' = 'kafka', 'topic' = 'identity-capture', 'format' = 'json',
        'properties.bootstrap.servers' = 'redpanda:9092', 'scan.startup.mode' = 'earliest-offset');

CREATE TABLE unified_events (
  event_id STRING NOT NULL, event_type STRING NOT NULL,
  tenant_id STRING NOT NULL, event_time STRING NOT NULL,
  canonical_id STRING NOT NULL, anonymous_id STRING NOT NULL,
  user_id STRING, session_id STRING, page_url STRING, referrer STRING,
  element_id STRING, feature_name STRING, device_type STRING, browser STRING,
  os STRING, country STRING, properties STRING
) WITH ('connector' = 'kafka', 'topic' = 'unified-events', 'format' = 'json',
        'properties.bootstrap.servers' = 'redpanda:9092');

INSERT INTO unified_events
SELECT event_id, event_type, tenant_id, event_time, canonical_id,
  anonymous_id, user_id, session_id, page_url, referrer, element_id,
  feature_name, device_type, browser, os, country, properties
FROM identity_capture;
