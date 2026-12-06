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
    repo_org STRING,
    actor_id NUMBER,
    actor_login STRING,
    action STRING,
    commit_count NUMBER,
    source_batch_id STRING,
    ingested_at TIMESTAMP_NTZ,
    silver_processed_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_silver_events PRIMARY KEY (event_id)
);

-- Append-only CDC stream capturing conformed records for Gold
CREATE STREAM IF NOT EXISTS silver_events_stream 
ON TABLE silver_github_events
APPEND_ONLY = TRUE;