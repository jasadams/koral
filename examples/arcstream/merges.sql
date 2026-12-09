-- Arcstream: directed identity merges from the identity job's output.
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

CREATE TABLE identity_merges (
  old_canonical_id STRING NOT NULL, canonical_id STRING NOT NULL,
  tenant_id STRING NOT NULL, merged_at STRING NOT NULL
) WITH ('connector' = 'kafka', 'topic' = 'identity-merges', 'format' = 'json',
        'properties.bootstrap.servers' = 'redpanda:9092');

INSERT INTO identity_merges
SELECT merge_old AS old_canonical_id, canonical_id, tenant_id,
  event_time AS merged_at
FROM identity_capture
WHERE merge_old IS NOT NULL;
