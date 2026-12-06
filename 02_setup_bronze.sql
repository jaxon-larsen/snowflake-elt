USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;
USE SCHEMA BRONZE;

CREATE TABLE IF NOT EXISTS bronze_github_events (
    event_id STRING NOT NULL,
    event_type STRING NOT NULL,
    event_timestamp TIMESTAMP_NTZ NOT NULL,
    repo_id NUMBER,
    repo_name STRING,
    actor_id NUMBER,
    actor_login STRING,
    payload VARIANT,
    source_batch_id STRING,
    ingested_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Captures data changes, only tracking inserts
-- Allows Silver intake to avoid re-scanning
CREATE STREAM IF NOT EXISTS bronze_events_stream 
ON TABLE bronze_github_events
APPEND_ONLY = TRUE;
