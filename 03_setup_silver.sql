USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;
USE SCHEMA SILVER;

CREATE TABLE IF NOT EXISTS silver_github_events (
    event_id STRING NOT NULL,
    event_type STRING NOT NULL,
    event_timestamp TIMESTAMP_NTZ NOT NULL,
    repo_id NUMBER,
    repo_name STRING,
    -- Extract the owner from repo_name so events can be grouped by owner.
    repo_org STRING,
    actor_id NUMBER,
    -- If Bronze has no account name, look for it in the original event.
    actor_login STRING,
    -- Copy useful details out of the original event for easier reporting.
    action STRING,
    -- Count the commits the event lists. Leave this blank if there is no list.
    commit_count NUMBER,
    source_batch_id STRING,
    -- Keep the time the event reached Bronze and record when it reached Silver.
    ingested_at TIMESTAMP_NTZ,
    silver_processed_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    -- The task that fills Silver uses the event ID to keep one row per event.
    CONSTRAINT pk_silver_events PRIMARY KEY (event_id)
);

CREATE STREAM IF NOT EXISTS silver_events_stream
ON TABLE silver_github_events
APPEND_ONLY = TRUE;
